//! AST parsing and static semantic validation for `#[derive(Protocol)]`.

use std::collections::{HashMap, HashSet};

use proc_macro2::Span;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Data, DeriveInput, Error, Fields, Ident, LitInt, LitStr, Path, Result, Token, Type, Visibility,
};

use crate::hash::stable_variant_id;

/// Codec selection parsed from `#[protocol(codec = ...)]`.
#[derive(Clone, Debug)]
pub(crate) enum CodecSpec {
    Wincode,
    SerdeWincode,
    RafBinary,
    Custom(u16),
}

/// Compile-time mailbox backend policy parsed from `#[protocol(mailbox = ...)]`.
#[derive(Clone, Copy, Debug)]
pub(crate) enum MailboxPolicySpec {
    StrictFifo,
    BoundedRing(usize),
    UnorderedSharded,
}

/// Resolved protocol-wide dispatch mode computed during `#[derive(Protocol)]` parsing.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DispatchModeSpec {
    AllSync,
    Mixed,
    AllAsync,
}

/// Remote protocol codegen mode parsed from `#[protocol(remote)]` or
/// `#[protocol(remote = "manual")]`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RemoteMode {
    /// Local-only protocol (no remote dispatch bridge emitted).
    None,
    /// Automatically derives `RemoteProtocol`, `RemoteRequestMessage`, and the
    /// `Protocol::encode_remote_variant` / `RequestMessage::decode_remote_reply`
    /// bridge methods (valid for `wincode`, `wincode_serde` and `raf_binary`).
    Auto,
    /// Emits `Protocol::encode_remote_variant` and
    /// `RequestMessage::decode_remote_reply` delegating to user-implemented
    /// `RemoteProtocol` / `RemoteRequestMessage` (required for custom numeric
    /// `codec = N` protocols, `G17-BUG-12`).
    Manual,
}

/// Parsed protocol-level configuration from `#[protocol(...)]`.
#[derive(Clone, Debug)]
pub(crate) struct ProtocolSpec {
    pub(crate) vis: Visibility,
    pub(crate) ident: Ident,
    pub(crate) crate_path: Path,
    pub(crate) wire_name: Option<String>,
    pub(crate) version: u32,
    pub(crate) min_compatible_version: u32,
    pub(crate) codec: CodecSpec,
    pub(crate) mailbox_policy: MailboxPolicySpec,
    pub(crate) dispatch_mode: DispatchModeSpec,
    pub(crate) remote_mode: RemoteMode,
    pub(crate) max_inline_size: Option<usize>,
    pub(crate) variants: Vec<VariantSpec>,
}

/// Kind of a protocol enum variant.
#[derive(Clone, Debug)]
pub(crate) enum VariantKind {
    /// `#[request(reply = R)]` or `#[request(reply = R, deferred)]` wrapping a single struct.
    Request {
        req_ty: Box<Type>,
        reply_ty: Box<Type>,
        deferred: bool,
    },
    /// `#[broadcast]` one-way variant (unit or single-element tuple).
    Broadcast {
        /// `Some(inner_ty)` for `Variant(Inner)`, `None` for unit `Variant`.
        inner_ty: Option<Box<Type>>,
    },
    /// Regular one-way (`tell`) variant.
    OneWay { fields: OneWayFields },
}

/// Field shape of a regular one-way variant.
#[derive(Clone, Debug)]
pub(crate) enum OneWayFields {
    Unit,
    SingleTuple(Box<Type>),
    MultiTuple(Vec<Type>),
    Named(Vec<(Ident, Type)>),
}

/// Resolved variant wire tag.
#[derive(Clone, Debug)]
pub(crate) enum VariantIdSpec {
    /// Known concrete `u32` (either explicit `#[variant(id = N)]` or hashed from explicit wire name).
    Fixed(u32),
    /// Derived at const-eval time from `Self::WIRE_NAME` (`module_path!()`) + variant ident.
    DerivedFromWireName,
}

/// Parsed variant specification.
#[derive(Clone, Debug)]
pub(crate) struct VariantSpec {
    pub(crate) ident: Ident,
    pub(crate) span: Span,
    pub(crate) variant_id: VariantIdSpec,
    pub(crate) kind: VariantKind,
    /// `true` when this variant generates an AFIT async `handle_*` method
    /// (via protocol-wide `#[protocol(async)]`, `#[variant(async)]`, or `#[request(..., async)]`).
    pub(crate) is_async: bool,
    /// `true` if this variant's single payload type is unique among all single-tuple
    /// variants of this protocol and is eligible for `OneWayMessage<P>` + `From<T> for P`.
    pub(crate) unique_one_way_struct: bool,
}

/// Parses and validates a `DeriveInput` annotated with `#[derive(Protocol)]`.
pub(crate) fn parse_protocol(input: &DeriveInput) -> Result<ProtocolSpec> {
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &input.generics,
            "#[derive(Protocol)] does not support generic parameters; implement `raf::Protocol` manually for generic protocols",
        ));
    }

    let data_enum = match &input.data {
        Data::Enum(e) => e,
        _ => {
            return Err(Error::new_spanned(
                &input.ident,
                "#[derive(Protocol)] can only be derived on an enum",
            ));
        }
    };

    let mut crate_path: Option<Path> = None;
    let mut wire_name: Option<String> = None;
    let mut version: Option<u32> = None;
    let mut min_compatible_version: Option<(u32, Span)> = None;
    let mut codec: Option<CodecSpec> = None;
    let mut mailbox_policy: Option<MailboxPolicySpec> = None;
    let mut is_async = false;
    let mut remote_mode: Option<RemoteMode> = None;
    let mut max_inline_size: Option<usize> = None;

    for attr in &input.attrs {
        if attr.path().is_ident("protocol") {
            let args: ProtocolAttrArgs = attr.parse_args()?;
            for item in args.items {
                match item {
                    ProtocolAttrItem::Name(s) => {
                        if wire_name.replace(s).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `name` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::Version(v) => {
                        if version.replace(v).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `version` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::MinCompatibleVersion(v, span) => {
                        if min_compatible_version.replace((v, span)).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `min_compatible_version` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::Codec(c) => {
                        if codec.replace(c).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `codec` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::Mailbox(m) => {
                        if mailbox_policy.replace(m).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `mailbox` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::Async => {
                        if is_async {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `async` option in #[protocol(...)]",
                            ));
                        }
                        is_async = true;
                    }
                    ProtocolAttrItem::Remote(mode) => {
                        if remote_mode.replace(mode).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `remote` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::MaxInlineSize(sz) => {
                        if max_inline_size.replace(sz).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `max_inline_size` option in #[protocol(...)]",
                            ));
                        }
                    }
                    ProtocolAttrItem::Crate(p) => {
                        if crate_path.replace(p).is_some() {
                            return Err(Error::new_spanned(
                                attr,
                                "duplicate `crate` option in #[protocol(...)]",
                            ));
                        }
                    }
                }
            }
        }
    }

    let crate_path = crate_path.unwrap_or_else(|| syn::parse_quote!(::raf));
    let version = version.unwrap_or(1);
    let min_compatible_version = match min_compatible_version {
        Some((min_v, span)) => {
            if min_v > version {
                return Err(Error::new(
                    span,
                    format!(
                        "#[protocol(min_compatible_version = {min_v})] cannot exceed `version = {version}`"
                    ),
                ));
            }
            min_v
        }
        None => version,
    };
    let codec = codec.unwrap_or(CodecSpec::SerdeWincode);
    let mailbox_policy = mailbox_policy.unwrap_or(MailboxPolicySpec::StrictFifo);
    let remote_mode = remote_mode.unwrap_or(RemoteMode::None);

    if remote_mode == RemoteMode::Auto
        && let CodecSpec::Custom(id) = codec
    {
        return Err(Error::new_spanned(
            &input.ident,
            format!(
                "#[protocol(remote, codec = {id})] cannot auto-derive `RemoteProtocol` for a custom numeric codec ID; use `#[protocol(remote = \"manual\", codec = {id})]` and implement `raf::RemoteProtocol` / `raf::RemoteRequestMessage` manually, or use `codec = \"wincode_serde\"` / `codec = \"raf_binary\"`"
            ),
        ));
    }

    let mut variants = Vec::with_capacity(data_enum.variants.len());
    let mut request_types: HashSet<Type> = HashSet::new();
    let mut broadcast_types: HashSet<Type> = HashSet::new();
    let mut single_tuple_counts: HashMap<Type, usize> = HashMap::new();
    let mut seen_fixed_ids: HashMap<u32, (String, Span)> = HashMap::new();

    for variant in &data_enum.variants {
        let mut req_attr: Option<RequestAttr> = None;
        let mut broadcast_span: Option<Span> = None;
        let mut explicit_variant_id: Option<(u32, Span)> = None;
        let mut variant_attr_async: Option<Span> = None;

        for attr in &variant.attrs {
            if attr.path().is_ident("request") {
                if req_attr.is_some() {
                    return Err(Error::new_spanned(
                        attr,
                        "duplicate #[request(...)] attribute on variant",
                    ));
                }
                req_attr = Some(RequestAttr::parse_from_attr(attr)?);
            } else if attr.path().is_ident("broadcast") {
                if broadcast_span.is_some() {
                    return Err(Error::new_spanned(
                        attr,
                        "duplicate #[broadcast] attribute on variant",
                    ));
                }
                if !matches!(attr.meta, syn::Meta::Path(_)) {
                    return Err(Error::new_spanned(
                        attr,
                        "#[broadcast] does not take arguments",
                    ));
                }
                broadcast_span = Some(attr.span());
            } else if attr.path().is_ident("variant") {
                let va: VariantAttr = attr.parse_args()?;
                if let Some(id) = va.id {
                    if explicit_variant_id.is_some() {
                        return Err(Error::new_spanned(
                            attr,
                            "duplicate `id` in #[variant(...)] attribute on variant",
                        ));
                    }
                    explicit_variant_id = Some((id, attr.span()));
                }
                if va.is_async {
                    if variant_attr_async.is_some() {
                        return Err(Error::new_spanned(
                            attr,
                            "duplicate `async` in #[variant(...)] attribute on variant",
                        ));
                    }
                    variant_attr_async = Some(attr.span());
                }
            }
        }

        // Reject duplicate `async` between #[variant(async)] and #[request(..., async)]
        if let (Some(req), Some(v_span)) = (&req_attr, variant_attr_async)
            && req.is_async
        {
            return Err(Error::new(
                v_span,
                "duplicate `async` annotation on variant; specify `async` either in `#[request(..., async)]` or `#[variant(async)]`, not both",
            ));
        }
        let variant_is_async = is_async
            || variant_attr_async.is_some()
            || req_attr.as_ref().is_some_and(|r| r.is_async);

        // Enforce #[request] and #[broadcast] mutual exclusion
        if let (Some(_), Some(b_span)) = (&req_attr, broadcast_span) {
            return Err(Error::new(
                b_span,
                "#[request] and #[broadcast] are mutually exclusive on the same variant",
            ));
        }

        // Compute / check VariantId
        let variant_id = match (explicit_variant_id, &wire_name) {
            (Some((id, span)), _) => {
                check_variant_id_collision(&mut seen_fixed_ids, id, &variant.ident, span)?;
                VariantIdSpec::Fixed(id)
            }
            (None, Some(proto_name)) => {
                let id = stable_variant_id(proto_name, &variant.ident.to_string());
                check_variant_id_collision(
                    &mut seen_fixed_ids,
                    id,
                    &variant.ident,
                    variant.ident.span(),
                )?;
                VariantIdSpec::Fixed(id)
            }
            (None, None) => VariantIdSpec::DerivedFromWireName,
        };

        // Parse & validate variant fields against kind
        let kind = if let Some(req) = req_attr {
            let req_ty = extract_single_tuple_type(
                &variant.fields,
                variant.span(),
                "#[request] variants must be single-element tuple variants `Variant(ReqStruct)`",
            )?;
            if !request_types.insert(req_ty.clone()) {
                return Err(Error::new_spanned(
                    &req_ty,
                    "duplicate #[request] payload struct within the same Protocol; each request struct may appear in at most one #[request] variant",
                ));
            }
            *single_tuple_counts.entry(req_ty.clone()).or_insert(0) += 1;
            VariantKind::Request {
                req_ty: Box::new(req_ty),
                reply_ty: Box::new(req.reply_ty),
                deferred: req.deferred,
            }
        } else if let Some(b_span) = broadcast_span {
            match &variant.fields {
                Fields::Unit => VariantKind::Broadcast { inner_ty: None },
                Fields::Unnamed(unnamed) if unnamed.unnamed.len() == 1 => {
                    let inner_ty = unnamed.unnamed.first().unwrap().ty.clone();
                    if !broadcast_types.insert(inner_ty.clone()) {
                        return Err(Error::new_spanned(
                            &inner_ty,
                            "duplicate #[broadcast] payload struct within the same Protocol",
                        ));
                    }
                    *single_tuple_counts.entry(inner_ty.clone()).or_insert(0) += 1;
                    VariantKind::Broadcast {
                        inner_ty: Some(Box::new(inner_ty)),
                    }
                }
                _ => {
                    return Err(Error::new(
                        b_span,
                        "#[broadcast] variants must be either unit variants `Variant` or single-element tuple variants `Variant(MsgStruct)`",
                    ));
                }
            }
        } else {
            let fields = match &variant.fields {
                Fields::Unit => OneWayFields::Unit,
                Fields::Unnamed(unnamed) if unnamed.unnamed.len() == 1 => {
                    let ty = unnamed.unnamed.first().unwrap().ty.clone();
                    *single_tuple_counts.entry(ty.clone()).or_insert(0) += 1;
                    OneWayFields::SingleTuple(Box::new(ty))
                }
                Fields::Unnamed(unnamed) => {
                    let tys = unnamed.unnamed.iter().map(|f| f.ty.clone()).collect();
                    OneWayFields::MultiTuple(tys)
                }
                Fields::Named(named) => {
                    let fields = named
                        .named
                        .iter()
                        .map(|f| {
                            (
                                f.ident.clone().expect("named field has ident"),
                                f.ty.clone(),
                            )
                        })
                        .collect();
                    OneWayFields::Named(fields)
                }
            };
            VariantKind::OneWay { fields }
        };

        if remote_mode == RemoteMode::Auto
            && matches!(codec, CodecSpec::Wincode)
            && matches!(
                &kind,
                VariantKind::OneWay {
                    fields: OneWayFields::Named(_) | OneWayFields::MultiTuple(_)
                }
            )
        {
            return Err(Error::new_spanned(
                variant,
                "native wincode variants must be unit variants or wrap a single WincodePayload struct",
            ));
        }

        variants.push(VariantSpec {
            ident: variant.ident.clone(),
            span: variant.span(),
            variant_id,
            kind,
            is_async: variant_is_async,
            unique_one_way_struct: false,
        });
    }

    // Second pass: determine which non-request single-tuple structs are unique and
    // never shared with any #[request] variant (preserving the invariant that
    // request structs NEVER implement OneWayMessage<P>).
    for variant in &mut variants {
        let maybe_ty: Option<&Type> = match &variant.kind {
            VariantKind::OneWay {
                fields: OneWayFields::SingleTuple(ty),
            } => Some(ty.as_ref()),
            VariantKind::Broadcast { inner_ty: Some(ty) } => Some(ty.as_ref()),
            VariantKind::Request { .. }
            | VariantKind::Broadcast { inner_ty: None }
            | VariantKind::OneWay { .. } => None,
        };
        if let Some(ty) = maybe_ty {
            let is_request_ty = request_types.contains(ty);
            if is_request_ty {
                return Err(Error::new_spanned(
                    ty,
                    "a struct used in a #[request] variant cannot also be reused as a one-way or #[broadcast] payload in the same Protocol",
                ));
            }
            let count = single_tuple_counts.get(ty).copied().unwrap_or(0);
            let is_self_enum = is_same_ident_type(ty, &input.ident);
            variant.unique_one_way_struct = count == 1 && !is_self_enum;
        }
    }

    let dispatch_mode = if is_async {
        DispatchModeSpec::AllAsync
    } else if !variants.iter().any(|v| v.is_async) {
        DispatchModeSpec::AllSync
    } else if variants.iter().all(|v| v.is_async) {
        DispatchModeSpec::AllAsync
    } else {
        DispatchModeSpec::Mixed
    };

    Ok(ProtocolSpec {
        vis: input.vis.clone(),
        ident: input.ident.clone(),
        crate_path,
        wire_name,
        version,
        min_compatible_version,
        codec,
        mailbox_policy,
        dispatch_mode,
        remote_mode,
        max_inline_size,
        variants,
    })
}

fn check_variant_id_collision(
    seen: &mut HashMap<u32, (String, Span)>,
    id: u32,
    ident: &Ident,
    span: Span,
) -> Result<()> {
    if let Some((prev_name, _)) = seen.get(&id) {
        return Err(Error::new(
            span,
            format!(
                "VariantId collision (0x{id:08x}) between `{prev_name}` and `{ident}`; assign a distinct explicit id with `#[variant(id = N)]`"
            ),
        ));
    }
    seen.insert(id, (ident.to_string(), span));
    Ok(())
}

fn extract_single_tuple_type(fields: &Fields, span: Span, msg: &str) -> Result<Type> {
    match fields {
        Fields::Unnamed(unnamed) if unnamed.unnamed.len() == 1 => {
            Ok(unnamed.unnamed.first().unwrap().ty.clone())
        }
        _ => Err(Error::new(span, msg)),
    }
}

/// Checks whether `ty` directly names the protocol enum itself (either as a
/// bare identifier `MyProto` or a module-qualified path like `self::MyProto`).
/// Note: opaque `type Alias = MyProto;` aliases cannot be resolved syntactically
/// by a proc macro.
fn is_same_ident_type(ty: &Type, enum_ident: &Ident) -> bool {
    if let Type::Path(tp) = ty
        && tp.qself.is_none()
        && let Some(last) = tp.path.segments.last()
        && last.arguments.is_empty()
    {
        return last.ident == *enum_ident;
    }
    false
}

// ── Attribute Parsers ────────────────────────────────────────────────────────

enum ProtocolAttrItem {
    Name(String),
    Version(u32),
    MinCompatibleVersion(u32, Span),
    Codec(CodecSpec),
    Mailbox(MailboxPolicySpec),
    Async,
    Remote(RemoteMode),
    MaxInlineSize(usize),
    Crate(Path),
}

struct ProtocolAttrArgs {
    items: Punctuated<ProtocolAttrItem, Token![,]>,
}

impl Parse for ProtocolAttrArgs {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        Ok(Self {
            items: Punctuated::parse_terminated(input)?,
        })
    }
}

impl Parse for ProtocolAttrItem {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        if input.peek(Token![async]) {
            let _: Token![async] = input.parse()?;
            return Ok(Self::Async);
        }
        if input.peek(Token![crate]) {
            let _: Token![crate] = input.parse()?;
            let _: Token![=] = input.parse()?;
            let path: Path = input.parse()?;
            return Ok(Self::Crate(path));
        }

        let key: Ident = input.parse()?;
        match key.to_string().as_str() {
            "name" => {
                let _: Token![=] = input.parse()?;
                let lit: LitStr = input.parse()?;
                let val = lit.value();
                if val.is_empty() {
                    return Err(Error::new_spanned(
                        lit,
                        "#[protocol(name = ...)] cannot be empty",
                    ));
                }
                Ok(Self::Name(val))
            }
            "version" => {
                let _: Token![=] = input.parse()?;
                let lit: LitInt = input.parse()?;
                Ok(Self::Version(lit.base10_parse()?))
            }
            "min_compatible_version" => {
                let _: Token![=] = input.parse()?;
                let lit: LitInt = input.parse()?;
                Ok(Self::MinCompatibleVersion(lit.base10_parse()?, lit.span()))
            }
            "codec" => {
                let _: Token![=] = input.parse()?;
                if input.peek(LitStr) {
                    let lit: LitStr = input.parse()?;
                    match lit.value().as_str() {
                        "wincode" => Ok(Self::Codec(CodecSpec::Wincode)),
                        "wincode_serde" => Ok(Self::Codec(CodecSpec::SerdeWincode)),
                        "raf_binary" => Ok(Self::Codec(CodecSpec::RafBinary)),
                        other => Err(Error::new_spanned(
                            lit,
                            format!(
                                "unknown codec `{other}`; expected \"wincode\", \"wincode_serde\", \"raf_binary\", or a u16 numeric id"
                            ),
                        )),
                    }
                } else if input.peek(LitInt) {
                    let lit: LitInt = input.parse()?;
                    Ok(Self::Codec(CodecSpec::Custom(lit.base10_parse()?)))
                } else {
                    Err(input.error("expected string literal (\"wincode\" | \"wincode_serde\" | \"raf_binary\") or u16 literal for codec"))
                }
            }
            "mailbox" => {
                let _: Token![=] = input.parse()?;
                let lit: LitStr = input.parse()?;
                let raw = lit.value();
                let trimmed = raw.trim();
                if trimmed == "strict_fifo" {
                    Ok(Self::Mailbox(MailboxPolicySpec::StrictFifo))
                } else if trimmed == "unordered_sharded" {
                    Ok(Self::Mailbox(MailboxPolicySpec::UnorderedSharded))
                } else if let Some(inner) = trimmed
                    .strip_prefix("bounded_ring(")
                    .and_then(|s| s.strip_suffix(')'))
                {
                    let cleaned: String = inner.trim().chars().filter(|&c| c != '_').collect();
                    let cap: usize = cleaned.parse().map_err(|_| {
                        Error::new_spanned(
                            &lit,
                            format!(
                                "invalid bounded_ring capacity `{inner}`; expected a positive integer such as \"bounded_ring(4096)\""
                            ),
                        )
                    })?;
                    if cap == 0 {
                        return Err(Error::new_spanned(
                            &lit,
                            "#[protocol(mailbox = \"bounded_ring(...)\")] capacity must be >= 1",
                        ));
                    }
                    const MAX_BOUNDED_RING_CAPACITY: usize = 1usize << 26;
                    if cap > MAX_BOUNDED_RING_CAPACITY {
                        return Err(Error::new_spanned(
                            &lit,
                            "#[protocol(mailbox = \"bounded_ring(...)\")] capacity exceeds maximum supported ring size (67108864)",
                        ));
                    }
                    Ok(Self::Mailbox(MailboxPolicySpec::BoundedRing(cap)))
                } else {
                    Err(Error::new_spanned(
                        lit,
                        format!(
                            "unknown mailbox policy `{raw}`; expected \"strict_fifo\", \"unordered_sharded\", or \"bounded_ring(<capacity>)\""
                        ),
                    ))
                }
            }
            "remote" => {
                if input.peek(Token![=]) {
                    let _: Token![=] = input.parse()?;
                    let lit: LitStr = input.parse()?;
                    match lit.value().as_str() {
                        "manual" => Ok(Self::Remote(RemoteMode::Manual)),
                        "auto" => Ok(Self::Remote(RemoteMode::Auto)),
                        other => Err(Error::new_spanned(
                            lit,
                            format!(
                                "unknown `remote` mode `{other}`; expected `remote`, `remote = \"auto\"`, or `remote = \"manual\"`"
                            ),
                        )),
                    }
                } else {
                    Ok(Self::Remote(RemoteMode::Auto))
                }
            }
            "max_inline_size" => {
                let _: Token![=] = input.parse()?;
                let lit: LitInt = input.parse()?;
                let size: usize = lit.base10_parse()?;
                if size == 0 {
                    return Err(Error::new_spanned(
                        lit,
                        "#[protocol(max_inline_size = ...)] must be >= 1",
                    ));
                }
                Ok(Self::MaxInlineSize(size))
            }
            other => Err(Error::new_spanned(
                key,
                format!(
                    "unknown #[protocol(...)] option `{other}`; expected one of: name, version, min_compatible_version, codec, mailbox, async, remote, max_inline_size, crate"
                ),
            )),
        }
    }
}

struct RequestAttr {
    reply_ty: Type,
    deferred: bool,
    is_async: bool,
}

struct RawRequestAttr {
    reply_ty: Option<Type>,
    deferred: bool,
    is_async: bool,
}

impl Parse for RawRequestAttr {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let mut reply_ty: Option<Type> = None;
        let mut deferred = false;
        let mut is_async = false;

        while !input.is_empty() {
            if input.peek(Token![async]) {
                let tok: Token![async] = input.parse()?;
                if is_async {
                    return Err(Error::new_spanned(
                        tok,
                        "duplicate `async` in #[request(...)]",
                    ));
                }
                is_async = true;
            } else {
                let key: Ident = input.parse()?;
                match key.to_string().as_str() {
                    "reply" => {
                        if reply_ty.is_some() {
                            return Err(Error::new_spanned(
                                key,
                                "duplicate `reply` in #[request(...)]",
                            ));
                        }
                        let _: Token![=] = input.parse()?;
                        reply_ty = Some(input.parse()?);
                    }
                    "deferred" => {
                        if deferred {
                            return Err(Error::new_spanned(
                                key,
                                "duplicate `deferred` in #[request(...)]",
                            ));
                        }
                        deferred = true;
                    }
                    other => {
                        return Err(Error::new_spanned(
                            key,
                            format!(
                                "unknown #[request(...)] option `{other}`; expected `reply = Type`, `deferred`, or `async`"
                            ),
                        ));
                    }
                }
            }
            if !input.is_empty() {
                let _: Token![,] = input.parse()?;
            }
        }

        Ok(Self {
            reply_ty,
            deferred,
            is_async,
        })
    }
}

impl RequestAttr {
    fn parse_from_attr(attr: &syn::Attribute) -> Result<Self> {
        let raw = attr.parse_args::<RawRequestAttr>()?;
        let reply_ty = raw.reply_ty.ok_or_else(|| {
            Error::new_spanned(attr, "#[request(...)] requires `reply = <ReplyType>`")
        })?;
        Ok(Self {
            reply_ty,
            deferred: raw.deferred,
            is_async: raw.is_async,
        })
    }
}

struct VariantAttr {
    id: Option<u32>,
    is_async: bool,
}

impl Parse for VariantAttr {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        if input.is_empty() {
            return Err(input.error("expected `id = <u32>` and/or `async` inside #[variant(...)]"));
        }
        let mut id: Option<u32> = None;
        let mut is_async = false;

        while !input.is_empty() {
            if input.peek(Token![async]) {
                let tok: Token![async] = input.parse()?;
                if is_async {
                    return Err(Error::new_spanned(
                        tok,
                        "duplicate `async` in #[variant(...)]",
                    ));
                }
                is_async = true;
            } else {
                let key: Ident = input.parse()?;
                if key != "id" {
                    return Err(Error::new_spanned(
                        key,
                        "expected `id = <u32>` or `async` inside #[variant(...)]",
                    ));
                }
                if id.is_some() {
                    return Err(Error::new_spanned(key, "duplicate `id` in #[variant(...)]"));
                }
                let _: Token![=] = input.parse()?;
                let lit: LitInt = input.parse()?;
                id = Some(lit.base10_parse()?);
            }
            if !input.is_empty() {
                let _: Token![,] = input.parse()?;
            }
        }
        Ok(Self { id, is_async })
    }
}
