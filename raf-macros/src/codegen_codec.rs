//! Code generation for `#[derive(WireCodec)]` implementing first-class
//! handwritten binary `raf::WireEncode` and `raf::WireDecode` directly over
//! `&mut BytesMut` + `EncodeCtx`/`DecodeCtx` (zero Serde, zero thread-local,
//! single upfront `BytesMut::reserve`, strict `DecodeCtx::enter_nested` bounds).

use std::collections::HashSet;

use proc_macro2::TokenStream;
use quote::{ToTokens, format_ident, quote};
use syn::{
    Data, DeriveInput, Fields, GenericParam, Generics, Ident, Index, LitStr, Path, Type,
    WherePredicate, parse_quote,
};

struct WireCodecAttrs {
    crate_path: Path,
    custom_bounds: Vec<WherePredicate>,
    variable_only: bool,
}

/// Parses optional `#[wire_codec(crate = my_raf, bound = "P: raf::Protocol", variable_only)]` attributes.
fn parse_wire_codec_attrs(input: &DeriveInput) -> syn::Result<WireCodecAttrs> {
    let mut crate_path: Path = parse_quote!(::raf);
    let mut custom_bounds = Vec::new();
    let mut variable_only_opt: Option<bool> = None;
    for attr in &input.attrs {
        if !attr.path().is_ident("wire_codec") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("crate") {
                let value = meta.value()?;
                let path: Path = value.parse()?;
                crate_path = path;
                Ok(())
            } else if meta.path.is_ident("bound") {
                let value = meta.value()?;
                let lit: LitStr = value.parse()?;
                let pred: WherePredicate = lit.parse()?;
                custom_bounds.push(pred);
                Ok(())
            } else if meta.path.is_ident("variable_only") || meta.path.is_ident("recursive") {
                if let Some(prev) = variable_only_opt {
                    return Err(meta.error(if prev {
                        "duplicate #[wire_codec(variable_only / recursive / fixed = false)] option"
                    } else {
                        "conflicting #[wire_codec(...)] options: cannot combine `fixed = true` with `variable_only` / `recursive`"
                    }));
                }
                variable_only_opt = Some(true);
                Ok(())
            } else if meta.path.is_ident("fixed") {
                let value = meta.value()?;
                let lit: syn::LitBool = value.parse()?;
                let next = !lit.value;
                if let Some(prev) = variable_only_opt {
                    return Err(meta.error(if prev == next {
                        "duplicate #[wire_codec(fixed = ...)] / `variable_only` option"
                    } else {
                        "conflicting #[wire_codec(...)] options: cannot combine `fixed = true` with `fixed = false` / `variable_only` / `recursive`"
                    }));
                }
                variable_only_opt = Some(next);
                Ok(())
            } else {
                Err(meta.error(
                    "unsupported #[wire_codec(...)] option; expected `crate = ...`, `bound = \"...\"`, `variable_only`, `recursive`, or `fixed = true|false`",
                ))
            }
        })?;
    }
    Ok(WireCodecAttrs {
        crate_path,
        custom_bounds,
        variable_only: variable_only_opt.unwrap_or(false),
    })
}

fn type_token_idents(ty: &Type) -> HashSet<String> {
    fn walk(stream: TokenStream, out: &mut HashSet<String>) {
        for tt in stream {
            match tt {
                proc_macro2::TokenTree::Ident(id) => {
                    out.insert(id.to_string());
                }
                proc_macro2::TokenTree::Group(g) => walk(g.stream(), out),
                _ => {}
            }
        }
    }
    let mut out = HashSet::new();
    walk(ty.to_token_stream(), &mut out);
    out
}

fn collect_all_field_types(data: &Data) -> Vec<&Type> {
    let mut tys = Vec::new();
    match data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Named(n) => tys.extend(n.named.iter().map(|f| &f.ty)),
            Fields::Unnamed(u) => tys.extend(u.unnamed.iter().map(|f| &f.ty)),
            Fields::Unit => {}
        },
        Data::Enum(de) => {
            for v in &de.variants {
                match &v.fields {
                    Fields::Named(n) => tys.extend(n.named.iter().map(|f| &f.ty)),
                    Fields::Unnamed(u) => tys.extend(u.unnamed.iter().map(|f| &f.ty)),
                    Fields::Unit => {}
                }
            }
        }
        Data::Union(_) => {}
    }
    tys
}

/// Checks whether `ty` directly or transitively passes through a `Box<...>`
/// without first hitting a dynamic collection (`Vec`/`Option`/`Result`/`HashMap`
/// /`BTreeMap`) whose `MIN_WIRE_BYTES` does not depend on its element type.
///
/// Used to prevent `E0391` const-evaluation cycles across mutually recursive
/// boxed enums (`enum A { B(Box<B>) }` <-> `enum B { A(Box<A>) }`, `R2-BUG-08`).
fn contains_direct_box(ty: &Type) -> bool {
    match ty {
        Type::Path(tp) if tp.qself.is_none() => {
            let Some(last) = tp.path.segments.last() else {
                return false;
            };
            let name = last.ident.to_string();
            if name == "Box" {
                return true;
            }
            if matches!(
                name.as_str(),
                "Vec" | "Option" | "Result" | "HashMap" | "BTreeMap" | "PhantomData"
            ) {
                return false;
            }
            if let syn::PathArguments::AngleBracketed(ab) = &last.arguments {
                for arg in &ab.args {
                    if let syn::GenericArgument::Type(inner) = arg
                        && contains_direct_box(inner)
                    {
                        return true;
                    }
                }
            }
            false
        }
        Type::Tuple(tt) => tt.elems.iter().any(contains_direct_box),
        Type::Array(ta) => contains_direct_box(&ta.elem),
        Type::Group(tg) => contains_direct_box(&tg.elem),
        Type::Paren(tp) => contains_direct_box(&tp.elem),
        _ => false,
    }
}

/// Walks a field `syn::Type` containing a self-reference (`Self` or `self_name`)
/// and extracts only non-self sub-types that mention type parameters, so
/// recursive generics like `enum RouteTree<P: Protocol> { Hop(ActorRef<P>),
/// Branch(Vec<RouteTree<P>>) }` do NOT spuriously require `P: WireEncode/WireDecode`
/// (`R2-BUG-08`).
fn collect_non_self_bound_types(
    ty: &Type,
    self_name: &str,
    type_param_names: &HashSet<String>,
    out: &mut Vec<Type>,
) {
    let idents = type_token_idents(ty);
    if !idents.iter().any(|id| type_param_names.contains(id)) {
        return;
    }
    let has_self = idents.contains(self_name) || idents.contains("Self");
    if !has_self {
        out.push(ty.clone());
        return;
    }
    match ty {
        Type::Path(tp) if tp.qself.is_none() => {
            if let Some(last) = tp.path.segments.last() {
                let seg_name = last.ident.to_string();
                if seg_name == "Self" {
                    return;
                }
                if seg_name == self_name {
                    // For `SelfType<P, ...>`, bare declaration type parameters
                    // inherit `Self`'s own impl bounds; only recurse into non-bare
                    // nested type arguments (polymorphic recursion such as `SelfType<Vec<T>>`).
                    if let syn::PathArguments::AngleBracketed(ab) = &last.arguments {
                        for arg in &ab.args {
                            if let syn::GenericArgument::Type(inner) = arg {
                                let is_bare_param = matches!(
                                    inner,
                                    Type::Path(itp)
                                        if itp.qself.is_none()
                                            && itp.path.segments.len() == 1
                                            && itp.path.segments[0].arguments.is_empty()
                                            && type_param_names
                                                .contains(&itp.path.segments[0].ident.to_string())
                                );
                                if !is_bare_param {
                                    collect_non_self_bound_types(
                                        inner,
                                        self_name,
                                        type_param_names,
                                        out,
                                    );
                                }
                            }
                        }
                    }
                    return;
                }
                if let syn::PathArguments::AngleBracketed(ab) = &last.arguments {
                    for arg in &ab.args {
                        if let syn::GenericArgument::Type(inner) = arg {
                            collect_non_self_bound_types(inner, self_name, type_param_names, out);
                        }
                    }
                }
            }
        }
        Type::Tuple(tt) => {
            for elem in &tt.elems {
                collect_non_self_bound_types(elem, self_name, type_param_names, out);
            }
        }
        Type::Array(ta) => {
            collect_non_self_bound_types(&ta.elem, self_name, type_param_names, out);
        }
        Type::Group(tg) => {
            collect_non_self_bound_types(&tg.elem, self_name, type_param_names, out);
        }
        Type::Paren(tp) => {
            collect_non_self_bound_types(&tp.elem, self_name, type_param_names, out);
        }
        _ => {}
    }
}

/// Builds `Generics` with field-level `where FieldTy: WireEncode/WireDecode`
/// bounds (instead of blindly constraining every type parameter `T`), allowing
/// generic structs and recursive generic enums containing `ActorRef<P>` or
/// `PhantomData<T>` to compile cleanly while avoiding recursive trait-cycle bounds.
fn build_codec_generics(
    input: &DeriveInput,
    trait_bound: TokenStream,
    custom_bounds: &[WherePredicate],
) -> Generics {
    let mut g = input.generics.clone();
    if !custom_bounds.is_empty() {
        let wc = g.make_where_clause();
        for pred in custom_bounds {
            wc.predicates.push(pred.clone());
        }
        return g;
    }

    let type_params: Vec<&Ident> = input
        .generics
        .params
        .iter()
        .filter_map(|p| match p {
            GenericParam::Type(tp) => Some(&tp.ident),
            _ => None,
        })
        .collect();
    if type_params.is_empty() {
        return g;
    }

    let type_param_names: HashSet<String> = type_params.iter().map(|i| i.to_string()).collect();
    let self_name = input.ident.to_string();
    let mut seen_predicates: HashSet<String> = HashSet::new();
    let mut predicates: Vec<WherePredicate> = Vec::new();

    let mut bound_tys = Vec::new();
    for fty in collect_all_field_types(&input.data) {
        collect_non_self_bound_types(fty, &self_name, &type_param_names, &mut bound_tys);
    }
    for bty in bound_tys {
        let pred: WherePredicate = parse_quote!(#bty: #trait_bound);
        let key = pred.to_token_stream().to_string();
        if seen_predicates.insert(key) {
            predicates.push(pred);
        }
    }

    if !predicates.is_empty() {
        let wc = g.make_where_clause();
        for pred in predicates {
            wc.predicates.push(pred);
        }
    }
    g
}

fn fold_fixed_size_expr(raf: &Path, item_exprs: &[TokenStream]) -> TokenStream {
    match item_exprs.split_first() {
        None => quote! { ::core::option::Option::Some(0usize) },
        Some((first, [])) => first.clone(),
        Some((first, rest)) => quote! {
            {
                let mut __acc = #first;
                #(
                    __acc = #raf::internal::wire_buf::sum_fixed_size(__acc, #rest);
                )*
                __acc
            }
        },
    }
}

/// Expands `#[derive(WireCodec)]` for structs (named, tuple, unit) and enums.
pub(crate) fn expand_wire_codec(input: &DeriveInput) -> syn::Result<TokenStream> {
    let attrs = parse_wire_codec_attrs(input)?;
    let raf = attrs.crate_path;
    let ident = &input.ident;

    let enc_generics = build_codec_generics(input, quote!(#raf::WireEncode), &attrs.custom_bounds);
    let dec_generics = build_codec_generics(input, quote!(#raf::WireDecode), &attrs.custom_bounds);
    let (enc_impl_g, ty_g, enc_where) = enc_generics.split_for_impl();
    let (dec_impl_g, _, dec_where) = dec_generics.split_for_impl();

    struct WireCodecExpansion {
        enc_min_wire_bytes: TokenStream,
        enc_fixed_size: TokenStream,
        enc_fixed_depth: TokenStream,
        enc_zst_work_units: TokenStream,
        dec_fixed_size: TokenStream,
        dec_fixed_depth: TokenStream,
        zst_work_units: TokenStream,
        size_hint_body: TokenStream,
        encode_body: TokenStream,
        encode_fixed_body: Option<TokenStream>,
        decode_body: TokenStream,
        decode_fixed_body: Option<TokenStream>,
        min_wire_bytes: TokenStream,
    }

    let self_name = ident.to_string();
    let exp = match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Unit => WireCodecExpansion {
                enc_min_wire_bytes: quote! { 0usize },
                enc_fixed_size: quote! { ::core::option::Option::Some(0usize) },
                enc_fixed_depth: quote! { 0u8 },
                enc_zst_work_units: quote! { 1usize },
                dec_fixed_size: quote! { ::core::option::Option::Some(0usize) },
                dec_fixed_depth: quote! { 0u8 },
                zst_work_units: quote! { 1usize },
                size_hint_body: quote! { 0usize },
                encode_body: quote! {
                    __raf_ctx.consume_zst_budget(1usize)
                },
                encode_fixed_body: Some(quote! {}),
                decode_body: quote! {
                    __raf_ctx.consume_zst_budget(1usize)?;
                    ::core::result::Result::Ok(Self)
                },
                decode_fixed_body: Some(quote! { ::core::result::Result::Ok(Self) }),
                min_wire_bytes: quote! { 0usize },
            },
            Fields::Named(named) => {
                let mut hint_exprs = Vec::with_capacity(named.named.len());
                let mut enc_stmts = Vec::with_capacity(named.named.len());
                let mut enc_fixed_stmts = Vec::with_capacity(named.named.len());
                let mut dec_stmts = Vec::with_capacity(named.named.len());
                let mut dec_fixed_stmts = Vec::with_capacity(named.named.len());
                let mut enc_min_exprs = Vec::with_capacity(named.named.len());
                let mut min_exprs = Vec::with_capacity(named.named.len());
                let mut enc_fixed_acc = Vec::with_capacity(named.named.len());
                let mut dec_fixed_acc = Vec::with_capacity(named.named.len());
                let mut enc_depth_acc = Vec::with_capacity(named.named.len());
                let mut depth_acc = Vec::with_capacity(named.named.len());
                let mut enc_zst_acc = Vec::with_capacity(named.named.len());
                let mut zst_acc = Vec::with_capacity(named.named.len());
                let mut field_inits = Vec::with_capacity(named.named.len());

                for (i, f) in named.named.iter().enumerate() {
                    let fname = f.ident.as_ref().expect("named field ident");
                    let bind = format_ident!("__raf_f_{i}");
                    let fty = &f.ty;
                    field_inits.push(quote! { #fname: #bind });
                    hint_exprs.push(quote! { #raf::WireEncode::wire_size_hint(&self.#fname) });
                    enc_stmts.push(quote! {
                        #raf::WireEncode::wire_encode(&self.#fname, __raf_dst, __raf_ctx)?;
                    });
                    enc_fixed_stmts.push(quote! {
                        <#fty as #raf::WireEncode>::wire_encode_fixed(&self.#fname, __raf_w);
                    });
                    dec_stmts.push(quote! {
                        let #bind = <#fty as #raf::WireDecode>::wire_decode(__raf_src, __raf_ctx)?;
                    });
                    dec_fixed_stmts.push(quote! {
                        let #bind = <#fty as #raf::WireDecode>::wire_decode_fixed(__raf_r)?;
                    });
                    let idents = type_token_idents(fty);
                    let maybe_cyclic_box = attrs.variable_only
                        || idents.contains(&self_name)
                        || idents.contains("Self")
                        || contains_direct_box(fty);
                    if maybe_cyclic_box {
                        // Break E0391 const-eval cycles on mutually recursive
                        // `struct Node { child: Box<Expr> } <-> enum Expr { Sub(Node) }` (`R3-BUG-08`).
                        enc_min_exprs.push(quote! { 0usize });
                        min_exprs.push(quote! { 0usize });
                        enc_fixed_acc.push(quote! { ::core::option::Option::None });
                        dec_fixed_acc.push(quote! { ::core::option::Option::None });
                    } else {
                        enc_min_exprs
                            .push(quote! { <#fty as #raf::WireEncode>::ENCODE_MIN_WIRE_BYTES });
                        min_exprs.push(quote! { <#fty as #raf::WireDecode>::MIN_WIRE_BYTES });
                        enc_fixed_acc.push(quote! { <#fty as #raf::WireEncode>::FIXED_WIRE_SIZE });
                        dec_fixed_acc.push(quote! { <#fty as #raf::WireDecode>::FIXED_WIRE_SIZE });
                        enc_depth_acc.push(quote! {
                            __d = #raf::internal::wire_buf::max_depth(
                                __d,
                                <#fty as #raf::WireEncode>::ENCODE_FIXED_WIRE_DEPTH,
                            );
                        });
                        depth_acc.push(quote! {
                            __d = #raf::internal::wire_buf::max_depth(
                                __d,
                                <#fty as #raf::WireDecode>::FIXED_WIRE_DEPTH,
                            );
                        });
                        enc_zst_acc.push(quote! {
                            let __fu = <#fty as #raf::WireEncode>::ENCODE_ZST_WORK_UNITS;
                            __u = __u.saturating_add(if __fu == 0 { 1usize } else { __fu });
                        });
                        zst_acc.push(quote! {
                            let __fu = <#fty as #raf::WireDecode>::ZST_WORK_UNITS;
                            __u = __u.saturating_add(if __fu == 0 { 1usize } else { __fu });
                        });
                    }
                }

                WireCodecExpansion {
                    enc_min_wire_bytes: quote! { 0usize #(.saturating_add(#enc_min_exprs))* },
                    enc_fixed_size: fold_fixed_size_expr(&raf, &enc_fixed_acc),
                    enc_fixed_depth: if enc_depth_acc.is_empty() {
                        quote! { 1u8 }
                    } else {
                        quote! {
                            {
                                let mut __d = 0u8;
                                #(#enc_depth_acc)*
                                #raf::internal::wire_buf::inc_depth(__d)
                            }
                        }
                    },
                    enc_zst_work_units: quote! {
                        if ::core::matches!(
                            <Self as #raf::WireEncode>::FIXED_WIRE_SIZE,
                            ::core::option::Option::Some(0usize)
                        ) {
                            let mut __u = 0usize;
                            #(#enc_zst_acc)*
                            if __u == 0usize { 1usize } else { __u }
                        } else {
                            0usize
                        }
                    },
                    dec_fixed_size: fold_fixed_size_expr(&raf, &dec_fixed_acc),
                    dec_fixed_depth: if depth_acc.is_empty() {
                        quote! { 1u8 }
                    } else {
                        quote! {
                            {
                                let mut __d = 0u8;
                                #(#depth_acc)*
                                #raf::internal::wire_buf::inc_depth(__d)
                            }
                        }
                    },
                    zst_work_units: quote! {
                        if ::core::matches!(
                            <Self as #raf::WireDecode>::FIXED_WIRE_SIZE,
                            ::core::option::Option::Some(0usize)
                        ) {
                            let mut __u = 0usize;
                            #(#zst_acc)*
                            if __u == 0usize { 1usize } else { __u }
                        } else {
                            0usize
                        }
                    },
                    size_hint_body: quote! {
                        if let ::core::option::Option::Some(__fixed) =
                            <Self as #raf::WireEncode>::FIXED_WIRE_SIZE
                        {
                            return __fixed;
                        }
                        0usize #(.saturating_add(#hint_exprs))*
                    },
                    encode_body: quote! {
                        if let ::core::option::Option::Some(__fixed) =
                            <Self as #raf::WireEncode>::FIXED_WIRE_SIZE
                        {
                            if __fixed == 0usize {
                                let __units = <Self as #raf::WireEncode>::ENCODE_ZST_WORK_UNITS;
                                __raf_ctx.consume_zst_budget(
                                    if __units == 0usize { 1usize } else { __units },
                                )?;
                            }
                            __raf_ctx.check_fixed_depth(
                                <Self as #raf::WireEncode>::ENCODE_FIXED_WIRE_DEPTH,
                            )?;
                            __raf_ctx.check_additional_budget(__raf_dst, __fixed)?;
                            #raf::internal::wire_buf::write_fixed_with(
                                __raf_dst,
                                __fixed,
                                |__raf_w| {
                                    <Self as #raf::WireEncode>::wire_encode_fixed(self, __raf_w);
                                },
                            );
                            return ::core::result::Result::Ok(());
                        }
                        __raf_ctx.enter_nested(|__raf_ctx| {
                            let __hint = #raf::WireEncode::wire_size_hint(self);
                            __raf_ctx.reserve_bounded(__raf_dst, __hint);
                            #(#enc_stmts)*
                            __raf_ctx.check_frame_budget(__raf_dst)
                        })
                    },
                    encode_fixed_body: Some(quote! {
                        let _ = __raf_w;
                        #(#enc_fixed_stmts)*
                    }),
                    decode_body: quote! {
                        if let ::core::option::Option::Some(__fixed) =
                            <Self as #raf::WireDecode>::FIXED_WIRE_SIZE
                        {
                            if __fixed == 0usize {
                                let __units = <Self as #raf::WireDecode>::ZST_WORK_UNITS;
                                __raf_ctx.consume_zst_budget(
                                    if __units == 0usize { 1usize } else { __units },
                                )?;
                            }
                            __raf_ctx.check_fixed_depth(
                                <Self as #raf::WireDecode>::FIXED_WIRE_DEPTH,
                            )?;
                            let mut __raf_r =
                                #raf::internal::wire_buf::FixedBufReader::take(__raf_src, __fixed)?;
                            return <Self as #raf::WireDecode>::wire_decode_fixed(&mut __raf_r);
                        }
                        __raf_ctx.enter_nested(|__raf_ctx| {
                            #(#dec_stmts)*
                            ::core::result::Result::Ok(Self { #(#field_inits,)* })
                        })
                    },
                    decode_fixed_body: Some(quote! {
                        let _ = __raf_r;
                        #(#dec_fixed_stmts)*
                        ::core::result::Result::Ok(Self { #(#field_inits,)* })
                    }),
                    min_wire_bytes: quote! { 0usize #(.saturating_add(#min_exprs))* },
                }
            }
            Fields::Unnamed(unnamed) => {
                let mut hint_exprs = Vec::with_capacity(unnamed.unnamed.len());
                let mut enc_stmts = Vec::with_capacity(unnamed.unnamed.len());
                let mut enc_fixed_stmts = Vec::with_capacity(unnamed.unnamed.len());
                let mut dec_stmts = Vec::with_capacity(unnamed.unnamed.len());
                let mut dec_fixed_stmts = Vec::with_capacity(unnamed.unnamed.len());
                let mut enc_min_exprs = Vec::with_capacity(unnamed.unnamed.len());
                let mut min_exprs = Vec::with_capacity(unnamed.unnamed.len());
                let mut enc_fixed_acc = Vec::with_capacity(unnamed.unnamed.len());
                let mut dec_fixed_acc = Vec::with_capacity(unnamed.unnamed.len());
                let mut enc_depth_acc = Vec::with_capacity(unnamed.unnamed.len());
                let mut depth_acc = Vec::with_capacity(unnamed.unnamed.len());
                let mut enc_zst_acc = Vec::with_capacity(unnamed.unnamed.len());
                let mut zst_acc = Vec::with_capacity(unnamed.unnamed.len());
                let mut bindings = Vec::with_capacity(unnamed.unnamed.len());

                for (i, f) in unnamed.unnamed.iter().enumerate() {
                    let idx = Index::from(i);
                    let bind = format_ident!("__raf_f_{i}");
                    let fty = &f.ty;
                    bindings.push(bind.clone());
                    hint_exprs.push(quote! { #raf::WireEncode::wire_size_hint(&self.#idx) });
                    enc_stmts.push(quote! {
                        #raf::WireEncode::wire_encode(&self.#idx, __raf_dst, __raf_ctx)?;
                    });
                    enc_fixed_stmts.push(quote! {
                        <#fty as #raf::WireEncode>::wire_encode_fixed(&self.#idx, __raf_w);
                    });
                    dec_stmts.push(quote! {
                        let #bind = <#fty as #raf::WireDecode>::wire_decode(__raf_src, __raf_ctx)?;
                    });
                    dec_fixed_stmts.push(quote! {
                        let #bind = <#fty as #raf::WireDecode>::wire_decode_fixed(__raf_r)?;
                    });
                    let idents = type_token_idents(fty);
                    let maybe_cyclic_box = attrs.variable_only
                        || idents.contains(&self_name)
                        || idents.contains("Self")
                        || contains_direct_box(fty);
                    if maybe_cyclic_box {
                        enc_min_exprs.push(quote! { 0usize });
                        min_exprs.push(quote! { 0usize });
                        enc_fixed_acc.push(quote! { ::core::option::Option::None });
                        dec_fixed_acc.push(quote! { ::core::option::Option::None });
                    } else {
                        enc_min_exprs
                            .push(quote! { <#fty as #raf::WireEncode>::ENCODE_MIN_WIRE_BYTES });
                        min_exprs.push(quote! { <#fty as #raf::WireDecode>::MIN_WIRE_BYTES });
                        enc_fixed_acc.push(quote! { <#fty as #raf::WireEncode>::FIXED_WIRE_SIZE });
                        dec_fixed_acc.push(quote! { <#fty as #raf::WireDecode>::FIXED_WIRE_SIZE });
                        enc_depth_acc.push(quote! {
                            __d = #raf::internal::wire_buf::max_depth(
                                __d,
                                <#fty as #raf::WireEncode>::ENCODE_FIXED_WIRE_DEPTH,
                            );
                        });
                        depth_acc.push(quote! {
                            __d = #raf::internal::wire_buf::max_depth(
                                __d,
                                <#fty as #raf::WireDecode>::FIXED_WIRE_DEPTH,
                            );
                        });
                        enc_zst_acc.push(quote! {
                            let __fu = <#fty as #raf::WireEncode>::ENCODE_ZST_WORK_UNITS;
                            __u = __u.saturating_add(if __fu == 0 { 1usize } else { __fu });
                        });
                        zst_acc.push(quote! {
                            let __fu = <#fty as #raf::WireDecode>::ZST_WORK_UNITS;
                            __u = __u.saturating_add(if __fu == 0 { 1usize } else { __fu });
                        });
                    }
                }

                WireCodecExpansion {
                    enc_min_wire_bytes: quote! { 0usize #(.saturating_add(#enc_min_exprs))* },
                    enc_fixed_size: fold_fixed_size_expr(&raf, &enc_fixed_acc),
                    enc_fixed_depth: if enc_depth_acc.is_empty() {
                        quote! { 1u8 }
                    } else {
                        quote! {
                            {
                                let mut __d = 0u8;
                                #(#enc_depth_acc)*
                                #raf::internal::wire_buf::inc_depth(__d)
                            }
                        }
                    },
                    enc_zst_work_units: quote! {
                        if ::core::matches!(
                            <Self as #raf::WireEncode>::FIXED_WIRE_SIZE,
                            ::core::option::Option::Some(0usize)
                        ) {
                            let mut __u = 0usize;
                            #(#enc_zst_acc)*
                            if __u == 0usize { 1usize } else { __u }
                        } else {
                            0usize
                        }
                    },
                    dec_fixed_size: fold_fixed_size_expr(&raf, &dec_fixed_acc),
                    dec_fixed_depth: if depth_acc.is_empty() {
                        quote! { 1u8 }
                    } else {
                        quote! {
                            {
                                let mut __d = 0u8;
                                #(#depth_acc)*
                                #raf::internal::wire_buf::inc_depth(__d)
                            }
                        }
                    },
                    zst_work_units: quote! {
                        if ::core::matches!(
                            <Self as #raf::WireDecode>::FIXED_WIRE_SIZE,
                            ::core::option::Option::Some(0usize)
                        ) {
                            let mut __u = 0usize;
                            #(#zst_acc)*
                            if __u == 0usize { 1usize } else { __u }
                        } else {
                            0usize
                        }
                    },
                    size_hint_body: quote! {
                        if let ::core::option::Option::Some(__fixed) =
                            <Self as #raf::WireEncode>::FIXED_WIRE_SIZE
                        {
                            return __fixed;
                        }
                        0usize #(.saturating_add(#hint_exprs))*
                    },
                    encode_body: quote! {
                        if let ::core::option::Option::Some(__fixed) =
                            <Self as #raf::WireEncode>::FIXED_WIRE_SIZE
                        {
                            if __fixed == 0usize {
                                let __units = <Self as #raf::WireEncode>::ENCODE_ZST_WORK_UNITS;
                                __raf_ctx.consume_zst_budget(
                                    if __units == 0usize { 1usize } else { __units },
                                )?;
                            }
                            __raf_ctx.check_fixed_depth(
                                <Self as #raf::WireEncode>::ENCODE_FIXED_WIRE_DEPTH,
                            )?;
                            __raf_ctx.check_additional_budget(__raf_dst, __fixed)?;
                            #raf::internal::wire_buf::write_fixed_with(
                                __raf_dst,
                                __fixed,
                                |__raf_w| {
                                    <Self as #raf::WireEncode>::wire_encode_fixed(self, __raf_w);
                                },
                            );
                            return ::core::result::Result::Ok(());
                        }
                        __raf_ctx.enter_nested(|__raf_ctx| {
                            let __hint = #raf::WireEncode::wire_size_hint(self);
                            __raf_ctx.reserve_bounded(__raf_dst, __hint);
                            #(#enc_stmts)*
                            __raf_ctx.check_frame_budget(__raf_dst)
                        })
                    },
                    encode_fixed_body: Some(quote! {
                        let _ = __raf_w;
                        #(#enc_fixed_stmts)*
                    }),
                    decode_body: quote! {
                        if let ::core::option::Option::Some(__fixed) =
                            <Self as #raf::WireDecode>::FIXED_WIRE_SIZE
                        {
                            if __fixed == 0usize {
                                let __units = <Self as #raf::WireDecode>::ZST_WORK_UNITS;
                                __raf_ctx.consume_zst_budget(
                                    if __units == 0usize { 1usize } else { __units },
                                )?;
                            }
                            __raf_ctx.check_fixed_depth(
                                <Self as #raf::WireDecode>::FIXED_WIRE_DEPTH,
                            )?;
                            let mut __raf_r =
                                #raf::internal::wire_buf::FixedBufReader::take(__raf_src, __fixed)?;
                            return <Self as #raf::WireDecode>::wire_decode_fixed(&mut __raf_r);
                        }
                        __raf_ctx.enter_nested(|__raf_ctx| {
                            #(#dec_stmts)*
                            ::core::result::Result::Ok(Self(#(#bindings,)*))
                        })
                    },
                    decode_fixed_body: Some(quote! {
                        let _ = __raf_r;
                        #(#dec_fixed_stmts)*
                        ::core::result::Result::Ok(Self(#(#bindings,)*))
                    }),
                    min_wire_bytes: quote! { 0usize #(.saturating_add(#min_exprs))* },
                }
            }
        },
        Data::Enum(de) => {
            if de.variants.is_empty() {
                return Err(syn::Error::new_spanned(
                    ident,
                    "#[derive(WireCodec)] does not support uninhabited empty enums",
                ));
            }
            for variant in &de.variants {
                if let Some((_, expr)) = &variant.discriminant {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "#[derive(WireCodec)] encodes enum variants by declaration ordinal and does not support explicit discriminants",
                    ));
                }
            }
            let use_u8_tag = de.variants.len() <= 256;
            let tag_bytes: usize = if use_u8_tag { 1 } else { 4 };
            let all_unit = de.variants.iter().all(|v| matches!(v.fields, Fields::Unit));

            let mut hint_arms = Vec::with_capacity(de.variants.len());
            let mut enc_arms = Vec::with_capacity(de.variants.len());
            let mut enc_fixed_arms = Vec::with_capacity(de.variants.len());
            let mut dec_arms = Vec::with_capacity(de.variants.len());
            let mut variant_min_wire_exprs = Vec::with_capacity(de.variants.len());

            for (v_idx, variant) in de.variants.iter().enumerate() {
                let field_min_expr = |fty: &Type| -> TokenStream {
                    let idents = type_token_idents(fty);
                    if attrs.variable_only
                        || idents.contains(&self_name)
                        || idents.contains("Self")
                        || contains_direct_box(fty)
                    {
                        // Avoid const-eval cycles on self-recursive or mutually
                        // recursive boxed enums (`Box<Self>`, `Box<Other>`, `R2-BUG-08`).
                        quote! { 0usize }
                    } else {
                        quote! { <#fty as #raf::WireDecode>::MIN_WIRE_BYTES }
                    }
                };
                match &variant.fields {
                    Fields::Unit => variant_min_wire_exprs.push(quote! { 0usize }),
                    Fields::Unnamed(u) => {
                        let fmins = u
                            .unnamed
                            .iter()
                            .map(|f| field_min_expr(&f.ty))
                            .collect::<Vec<_>>();
                        variant_min_wire_exprs.push(quote! { 0usize #(.saturating_add(#fmins))* });
                    }
                    Fields::Named(n) => {
                        let fmins = n
                            .named
                            .iter()
                            .map(|f| field_min_expr(&f.ty))
                            .collect::<Vec<_>>();
                        variant_min_wire_exprs.push(quote! { 0usize #(.saturating_add(#fmins))* });
                    }
                }
                let v_ident = &variant.ident;
                let tag_u8 = v_idx as u8;
                let tag_u32 = v_idx as u32;
                let put_tag = if use_u8_tag {
                    quote! { #raf::internal::wire_buf::put_u8(__raf_dst, #tag_u8); }
                } else {
                    quote! { #raf::internal::wire_buf::put_u32_le(__raf_dst, #tag_u32); }
                };
                let put_tag_fixed = if use_u8_tag {
                    quote! { __raf_w.put_u8(#tag_u8); }
                } else {
                    quote! { __raf_w.put_u32_le(#tag_u32); }
                };
                let tag_pat = if use_u8_tag {
                    quote! { #tag_u8 }
                } else {
                    quote! { #tag_u32 }
                };

                match &variant.fields {
                    Fields::Unit => {
                        hint_arms.push(quote! { Self::#v_ident => #tag_bytes });
                        enc_arms.push(quote! {
                            Self::#v_ident => {
                                __raf_ctx.check_additional_budget(__raf_dst, #tag_bytes)?;
                                #put_tag
                            }
                        });
                        if all_unit {
                            enc_fixed_arms.push(quote! {
                                Self::#v_ident => {
                                    #put_tag_fixed
                                }
                            });
                        }
                        dec_arms.push(quote! {
                            #tag_pat => ::core::result::Result::Ok(Self::#v_ident)
                        });
                    }
                    Fields::Unnamed(unnamed) => {
                        let mut binds = Vec::with_capacity(unnamed.unnamed.len());
                        let mut hints = Vec::with_capacity(unnamed.unnamed.len());
                        let mut encs = Vec::with_capacity(unnamed.unnamed.len());
                        let mut enc_fixed = Vec::with_capacity(unnamed.unnamed.len());
                        let mut decs = Vec::with_capacity(unnamed.unnamed.len());
                        let mut dec_fixed = Vec::with_capacity(unnamed.unnamed.len());
                        let mut enc_fixed_acc = Vec::with_capacity(unnamed.unnamed.len());
                        let mut dec_fixed_acc = Vec::with_capacity(unnamed.unnamed.len());
                        let mut enc_depth_acc = Vec::with_capacity(unnamed.unnamed.len());
                        let mut depth_acc = Vec::with_capacity(unnamed.unnamed.len());

                        for (fi, f) in unnamed.unnamed.iter().enumerate() {
                            let bind = format_ident!("__raf_v_{fi}");
                            let fty = &f.ty;
                            binds.push(bind.clone());
                            hints.push(quote! { #raf::WireEncode::wire_size_hint(#bind) });
                            encs.push(quote! { #raf::WireEncode::wire_encode(#bind, __raf_dst, __raf_ctx)?; });
                            enc_fixed.push(quote! {
                                <#fty as #raf::WireEncode>::wire_encode_fixed(#bind, __raf_w);
                            });
                            decs.push(quote! {
                                let #bind = <#fty as #raf::WireDecode>::wire_decode(__raf_src, __raf_ctx)?;
                            });
                            dec_fixed.push(quote! {
                                let #bind = <#fty as #raf::WireDecode>::wire_decode_fixed(&mut __raf_r)?;
                            });
                            let __v_ids = type_token_idents(fty);
                            if attrs.variable_only
                                || __v_ids.contains(&self_name)
                                || __v_ids.contains("Self")
                                || contains_direct_box(fty)
                            {
                                enc_fixed_acc
                                    .push(quote! { __acc = ::core::option::Option::None; });
                                dec_fixed_acc
                                    .push(quote! { __acc = ::core::option::Option::None; });
                            } else {
                                enc_fixed_acc.push(quote! {
                                    __acc = #raf::internal::wire_buf::sum_fixed_size(
                                        __acc,
                                        <#fty as #raf::WireEncode>::FIXED_WIRE_SIZE,
                                    );
                                });
                                dec_fixed_acc.push(quote! {
                                    __acc = #raf::internal::wire_buf::sum_fixed_size(
                                        __acc,
                                        <#fty as #raf::WireDecode>::FIXED_WIRE_SIZE,
                                    );
                                });
                                enc_depth_acc.push(quote! {
                                    __d = #raf::internal::wire_buf::max_depth(
                                        __d,
                                        <#fty as #raf::WireEncode>::ENCODE_FIXED_WIRE_DEPTH,
                                    );
                                });
                                depth_acc.push(quote! {
                                    __d = #raf::internal::wire_buf::max_depth(
                                        __d,
                                        <#fty as #raf::WireDecode>::FIXED_WIRE_DEPTH,
                                    );
                                });
                            }
                        }

                        hint_arms.push(quote! {
                            Self::#v_ident(#(#binds),*) => #tag_bytes #(.saturating_add(#hints))*
                        });
                        enc_arms.push(quote! {
                            Self::#v_ident(#(#binds),*) => {
                                let __fixed_opt: ::core::option::Option<usize> = {
                                    let mut __acc = ::core::option::Option::Some(0usize);
                                    #(#enc_fixed_acc)*
                                    __acc
                                };
                                if let ::core::option::Option::Some(__payload_fixed) = __fixed_opt
                                    && __payload_fixed > 0usize
                                {
                                    let __depth: u8 = {
                                        let mut __d = 0u8;
                                        #(#enc_depth_acc)*
                                        __d
                                    };
                                    __raf_ctx.check_fixed_depth(__depth)?;
                                    let __total = (#tag_bytes).saturating_add(__payload_fixed);
                                    __raf_ctx.check_additional_budget(__raf_dst, __total)?;
                                    #raf::internal::wire_buf::write_fixed_with(
                                        __raf_dst,
                                        __total,
                                        |__raf_w| {
                                            #put_tag_fixed
                                            #(#enc_fixed)*
                                        },
                                    );
                                } else {
                                    __raf_ctx.check_additional_budget(__raf_dst, #tag_bytes)?;
                                    let __hint = #tag_bytes #(.saturating_add(#hints))*;
                                    __raf_ctx.reserve_bounded(__raf_dst, __hint);
                                    #put_tag
                                    #(#encs)*
                                    __raf_ctx.check_frame_budget(__raf_dst)?;
                                }
                            }
                        });
                        dec_arms.push(quote! {
                            #tag_pat => {
                                let __fixed_opt: ::core::option::Option<usize> = {
                                    let mut __acc = ::core::option::Option::Some(0usize);
                                    #(#dec_fixed_acc)*
                                    __acc
                                };
                                if let ::core::option::Option::Some(__fixed) = __fixed_opt
                                    && __fixed > 0usize
                                {
                                    let __depth: u8 = {
                                        let mut __d = 0u8;
                                        #(#depth_acc)*
                                        __d
                                    };
                                    __raf_ctx.check_fixed_depth(__depth)?;
                                    let mut __raf_r = #raf::internal::wire_buf::FixedBufReader::take(
                                        __raf_src,
                                        __fixed,
                                    )?;
                                    #(#dec_fixed)*
                                    ::core::result::Result::Ok(Self::#v_ident(#(#binds),*))
                                } else {
                                    #(#decs)*
                                    ::core::result::Result::Ok(Self::#v_ident(#(#binds),*))
                                }
                            }
                        });
                    }
                    Fields::Named(named) => {
                        let mut pat_fields = Vec::with_capacity(named.named.len());
                        let mut init_fields = Vec::with_capacity(named.named.len());
                        let mut hints = Vec::with_capacity(named.named.len());
                        let mut encs = Vec::with_capacity(named.named.len());
                        let mut enc_fixed = Vec::with_capacity(named.named.len());
                        let mut decs = Vec::with_capacity(named.named.len());
                        let mut dec_fixed = Vec::with_capacity(named.named.len());
                        let mut enc_fixed_acc = Vec::with_capacity(named.named.len());
                        let mut dec_fixed_acc = Vec::with_capacity(named.named.len());
                        let mut enc_depth_acc = Vec::with_capacity(named.named.len());
                        let mut depth_acc = Vec::with_capacity(named.named.len());

                        for (fi, f) in named.named.iter().enumerate() {
                            let fname = f.ident.as_ref().expect("named field");
                            let bind = format_ident!("__raf_f_{fi}");
                            let fty = &f.ty;
                            pat_fields.push(quote! { #fname: #bind });
                            init_fields.push(quote! { #fname: #bind });
                            hints.push(quote! { #raf::WireEncode::wire_size_hint(#bind) });
                            encs.push(quote! { #raf::WireEncode::wire_encode(#bind, __raf_dst, __raf_ctx)?; });
                            enc_fixed.push(quote! {
                                <#fty as #raf::WireEncode>::wire_encode_fixed(#bind, __raf_w);
                            });
                            decs.push(quote! {
                                let #bind = <#fty as #raf::WireDecode>::wire_decode(__raf_src, __raf_ctx)?;
                            });
                            dec_fixed.push(quote! {
                                let #bind = <#fty as #raf::WireDecode>::wire_decode_fixed(&mut __raf_r)?;
                            });
                            let __v_ids = type_token_idents(fty);
                            if attrs.variable_only
                                || __v_ids.contains(&self_name)
                                || __v_ids.contains("Self")
                                || contains_direct_box(fty)
                            {
                                enc_fixed_acc
                                    .push(quote! { __acc = ::core::option::Option::None; });
                                dec_fixed_acc
                                    .push(quote! { __acc = ::core::option::Option::None; });
                            } else {
                                enc_fixed_acc.push(quote! {
                                    __acc = #raf::internal::wire_buf::sum_fixed_size(
                                        __acc,
                                        <#fty as #raf::WireEncode>::FIXED_WIRE_SIZE,
                                    );
                                });
                                dec_fixed_acc.push(quote! {
                                    __acc = #raf::internal::wire_buf::sum_fixed_size(
                                        __acc,
                                        <#fty as #raf::WireDecode>::FIXED_WIRE_SIZE,
                                    );
                                });
                                enc_depth_acc.push(quote! {
                                    __d = #raf::internal::wire_buf::max_depth(
                                        __d,
                                        <#fty as #raf::WireEncode>::ENCODE_FIXED_WIRE_DEPTH,
                                    );
                                });
                                depth_acc.push(quote! {
                                    __d = #raf::internal::wire_buf::max_depth(
                                        __d,
                                        <#fty as #raf::WireDecode>::FIXED_WIRE_DEPTH,
                                    );
                                });
                            }
                        }

                        hint_arms.push(quote! {
                            Self::#v_ident { #(#pat_fields),* } => #tag_bytes #(.saturating_add(#hints))*
                        });
                        enc_arms.push(quote! {
                            Self::#v_ident { #(#pat_fields),* } => {
                                let __fixed_opt: ::core::option::Option<usize> = {
                                    let mut __acc = ::core::option::Option::Some(0usize);
                                    #(#enc_fixed_acc)*
                                    __acc
                                };
                                if let ::core::option::Option::Some(__payload_fixed) = __fixed_opt
                                    && __payload_fixed > 0usize
                                {
                                    let __depth: u8 = {
                                        let mut __d = 0u8;
                                        #(#enc_depth_acc)*
                                        __d
                                    };
                                    __raf_ctx.check_fixed_depth(__depth)?;
                                    let __total = (#tag_bytes).saturating_add(__payload_fixed);
                                    __raf_ctx.check_additional_budget(__raf_dst, __total)?;
                                    #raf::internal::wire_buf::write_fixed_with(
                                        __raf_dst,
                                        __total,
                                        |__raf_w| {
                                            #put_tag_fixed
                                            #(#enc_fixed)*
                                        },
                                    );
                                } else {
                                    __raf_ctx.check_additional_budget(__raf_dst, #tag_bytes)?;
                                    let __hint = #tag_bytes #(.saturating_add(#hints))*;
                                    __raf_ctx.reserve_bounded(__raf_dst, __hint);
                                    #put_tag
                                    #(#encs)*
                                    __raf_ctx.check_frame_budget(__raf_dst)?;
                                }
                            }
                        });
                        dec_arms.push(quote! {
                            #tag_pat => {
                                let __fixed_opt: ::core::option::Option<usize> = {
                                    let mut __acc = ::core::option::Option::Some(0usize);
                                    #(#dec_fixed_acc)*
                                    __acc
                                };
                                if let ::core::option::Option::Some(__fixed) = __fixed_opt
                                    && __fixed > 0usize
                                {
                                    let __depth: u8 = {
                                        let mut __d = 0u8;
                                        #(#depth_acc)*
                                        __d
                                    };
                                    __raf_ctx.check_fixed_depth(__depth)?;
                                    let mut __raf_r = #raf::internal::wire_buf::FixedBufReader::take(
                                        __raf_src,
                                        __fixed,
                                    )?;
                                    #(#dec_fixed)*
                                    ::core::result::Result::Ok(Self::#v_ident { #(#init_fields),* })
                                } else {
                                    #(#decs)*
                                    ::core::result::Result::Ok(Self::#v_ident { #(#init_fields),* })
                                }
                            }
                        });
                    }
                }
            }

            let read_tag = if use_u8_tag {
                quote! { #raf::internal::wire_buf::get_u8(__raf_src)? }
            } else {
                quote! { #raf::internal::wire_buf::get_u32_le(__raf_src)? }
            };
            let read_tag_fixed = if use_u8_tag {
                quote! { __raf_r.get_u8() }
            } else {
                quote! { __raf_r.get_u32_le() }
            };

            let tag_exhaustive = use_u8_tag && de.variants.len() == 256;
            let fallback_arm = if tag_exhaustive {
                quote! {}
            } else {
                quote! {
                    __other => ::core::result::Result::Err(#raf::ActorError::with_message(
                        #raf::ErrorCode::SerializationFailed,
                        ::std::format!("unknown wire enum discriminant: {__other}"),
                    )),
                }
            };

            if all_unit && !attrs.variable_only {
                WireCodecExpansion {
                    enc_min_wire_bytes: quote! { #tag_bytes },
                    enc_fixed_size: quote! { ::core::option::Option::Some(#tag_bytes) },
                    enc_fixed_depth: quote! { 1u8 },
                    enc_zst_work_units: quote! { 0usize },
                    dec_fixed_size: quote! { ::core::option::Option::Some(#tag_bytes) },
                    dec_fixed_depth: quote! { 1u8 },
                    zst_work_units: quote! { 0usize },
                    size_hint_body: quote! { #tag_bytes },
                    encode_body: quote! {
                        __raf_ctx.check_fixed_depth(1u8)?;
                        __raf_ctx.check_additional_budget(__raf_dst, #tag_bytes)?;
                        #raf::internal::wire_buf::write_fixed_with(
                            __raf_dst,
                            #tag_bytes,
                            |__raf_w| {
                                <Self as #raf::WireEncode>::wire_encode_fixed(self, __raf_w);
                            },
                        );
                        ::core::result::Result::Ok(())
                    },
                    encode_fixed_body: Some(quote! {
                        match self {
                            #(#enc_fixed_arms)*
                        }
                    }),
                    decode_body: quote! {
                        __raf_ctx.check_fixed_depth(1u8)?;
                        let mut __raf_r =
                            #raf::internal::wire_buf::FixedBufReader::take(__raf_src, #tag_bytes)?;
                        <Self as #raf::WireDecode>::wire_decode_fixed(&mut __raf_r)
                    },
                    decode_fixed_body: Some(quote! {
                        let __tag = #read_tag_fixed;
                        match __tag {
                            #(#dec_arms,)*
                            #fallback_arm
                        }
                    }),
                    min_wire_bytes: quote! { #tag_bytes },
                }
            } else {
                WireCodecExpansion {
                    enc_min_wire_bytes: quote! { #tag_bytes },
                    enc_fixed_size: quote! { ::core::option::Option::None },
                    enc_fixed_depth: quote! { 0u8 },
                    enc_zst_work_units: quote! { 0usize },
                    dec_fixed_size: quote! { ::core::option::Option::None },
                    dec_fixed_depth: quote! { 0u8 },
                    zst_work_units: quote! { 0usize },
                    size_hint_body: quote! { match self { #(#hint_arms,)* } },
                    encode_body: quote! {
                        __raf_ctx.enter_nested(|__raf_ctx| {
                            match self {
                                #(#enc_arms)*
                            }
                            ::core::result::Result::Ok(())
                        })
                    },
                    encode_fixed_body: None,
                    decode_body: quote! {
                        __raf_ctx.enter_nested(|__raf_ctx| {
                            let __tag = #read_tag;
                            match __tag {
                                #(#dec_arms,)*
                                #fallback_arm
                            }
                        })
                    },
                    decode_fixed_body: None,
                    min_wire_bytes: quote! {
                        {
                            let mut __min = usize::MAX;
                            #(
                                let __v: usize = #variant_min_wire_exprs;
                                if __v < __min {
                                    __min = __v;
                                }
                            )*
                            (#tag_bytes).saturating_add(__min)
                        }
                    },
                }
            }
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                ident,
                "#[derive(WireCodec)] does not support unions",
            ));
        }
    };

    let WireCodecExpansion {
        enc_min_wire_bytes,
        mut enc_fixed_size,
        mut enc_fixed_depth,
        mut enc_zst_work_units,
        mut dec_fixed_size,
        mut dec_fixed_depth,
        mut zst_work_units,
        size_hint_body,
        encode_body,
        mut encode_fixed_body,
        decode_body,
        mut decode_fixed_body,
        min_wire_bytes,
    } = exp;
    if attrs.variable_only {
        enc_fixed_size = quote! { ::core::option::Option::None };
        enc_fixed_depth = quote! { 0u8 };
        enc_zst_work_units = quote! { 0usize };
        dec_fixed_size = quote! { ::core::option::Option::None };
        dec_fixed_depth = quote! { 0u8 };
        zst_work_units = quote! { 0usize };
        encode_fixed_body = None;
        decode_fixed_body = None;
    }

    let encode_fixed_method = encode_fixed_body.map(|body| {
        quote! {
            #[inline]
            fn wire_encode_fixed(&self, __raf_w: &mut #raf::internal::wire_buf::FixedBufWriter<'_>) {
                #body
            }
        }
    });
    let decode_fixed_method = decode_fixed_body.map(|body| {
        quote! {
            #[inline]
            fn wire_decode_fixed(
                __raf_r: &mut #raf::internal::wire_buf::FixedBufReader<'_>,
            ) -> ::core::result::Result<Self, #raf::ActorError> {
                #body
            }
        }
    });

    Ok(quote! {
        impl #enc_impl_g #raf::WireEncode for #ident #ty_g #enc_where {
            const ENCODE_MIN_WIRE_BYTES: usize = #enc_min_wire_bytes;
            const FIXED_WIRE_SIZE: ::core::option::Option<usize> = #enc_fixed_size;
            const ENCODE_FIXED_WIRE_DEPTH: u8 = #enc_fixed_depth;
            const ENCODE_ZST_WORK_UNITS: usize = #enc_zst_work_units;

            #[inline]
            fn wire_size_hint(&self) -> usize {
                #size_hint_body
            }

            #[inline]
            fn wire_encode(
                &self,
                __raf_dst: &mut #raf::internal::BytesMut,
                __raf_ctx: &mut #raf::EncodeCtx<'_>,
            ) -> ::core::result::Result<(), #raf::ActorError> {
                #encode_body
            }

            #encode_fixed_method
        }

        impl #dec_impl_g #raf::WireDecode for #ident #ty_g #dec_where {
            const MIN_WIRE_BYTES: usize = #min_wire_bytes;
            const FIXED_WIRE_SIZE: ::core::option::Option<usize> = #dec_fixed_size;
            const FIXED_WIRE_DEPTH: u8 = #dec_fixed_depth;
            const ZST_WORK_UNITS: usize = #zst_work_units;

            #[inline]
            fn wire_decode(
                __raf_src: &mut &[u8],
                __raf_ctx: &mut #raf::DecodeCtx<'_>,
            ) -> ::core::result::Result<Self, #raf::ActorError> {
                #decode_body
            }

            #decode_fixed_method
        }
    })
}
