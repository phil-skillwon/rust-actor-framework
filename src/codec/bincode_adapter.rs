//! Default [`BincodeCodec`] bridge adapter (`CodecId::BINCODE`) with safe RAII
//! thread-local scope guards (`CURRENT_ENCODE_SCOPE` / `CURRENT_DECODE_SCOPE`)
//! allowing `serde`-serialized messages containing embedded [`ActorRef<P>`]
//! handles to reuse the exact same export verification and proxy resolution as
//! handwritten [`crate::codec::WireEncode`] / [`crate::codec::WireDecode`].

use std::cell::{Cell, RefCell};
use std::io::{Read, Write};
use std::rc::Rc;
use std::sync::Arc;

use bincode::{BincodeRead, Options};
use bytes::BytesMut;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::actor::ActorRef;
use crate::codec::{ActorRefWireResolver, DecodeCtx, EncodeCtx, WireActorRef};
use crate::error::{ActorError, ErrorCode};
use crate::protocol::Protocol;
use crate::runtime::ActorSystem;

struct ActiveEncodeScope {
    sys: ActorSystem,
    resolver: Option<Arc<dyn ActorRefWireResolver>>,
    remaining_actor_refs: Rc<Cell<usize>>,
    recorded_error: Rc<RefCell<Option<ActorError>>>,
}

struct ActiveDecodeScope {
    sys: ActorSystem,
    resolver: Option<Arc<dyn ActorRefWireResolver>>,
    remaining_actor_refs: Rc<Cell<usize>>,
    recorded_error: Rc<RefCell<Option<ActorError>>>,
}

thread_local! {
    static CURRENT_ENCODE_SCOPE: RefCell<Option<ActiveEncodeScope>> = const { RefCell::new(None) };
    static CURRENT_DECODE_SCOPE: RefCell<Option<ActiveDecodeScope>> = const { RefCell::new(None) };
}

struct EncodeScopeGuard {
    prev: Option<ActiveEncodeScope>,
}

impl EncodeScopeGuard {
    fn enter(
        ctx: &EncodeCtx<'_>,
        remaining_actor_refs: Rc<Cell<usize>>,
        recorded_error: Rc<RefCell<Option<ActorError>>>,
    ) -> Self {
        let scope = ActiveEncodeScope {
            sys: ctx.system().internal_view(),
            resolver: ctx.resolver_arc(),
            remaining_actor_refs,
            recorded_error,
        };
        let prev = CURRENT_ENCODE_SCOPE.with(|slot| slot.borrow_mut().replace(scope));
        Self { prev }
    }
}

impl Drop for EncodeScopeGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT_ENCODE_SCOPE.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

struct DecodeScopeGuard {
    prev: Option<ActiveDecodeScope>,
}

impl DecodeScopeGuard {
    fn enter(
        ctx: &DecodeCtx<'_>,
        remaining_actor_refs: Rc<Cell<usize>>,
        recorded_error: Rc<RefCell<Option<ActorError>>>,
    ) -> Self {
        let scope = ActiveDecodeScope {
            sys: ctx.system().internal_view(),
            resolver: ctx.resolver_arc(),
            remaining_actor_refs,
            recorded_error,
        };
        let prev = CURRENT_DECODE_SCOPE.with(|slot| slot.borrow_mut().replace(scope));
        Self { prev }
    }
}

impl Drop for DecodeScopeGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT_DECODE_SCOPE.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

/// Invoked by `serde::Serialize for ActorRef<P>` inside a synchronous
/// [`BincodeCodec::encode`] scope. Rejects bare serialization outside RAF
/// `RemoteCodec` context and private unexported local actors.
pub(crate) fn serde_encode_actor_ref<P: Protocol>(
    actor: &ActorRef<P>,
) -> Result<WireActorRef, ActorError> {
    // Clone scope fields and drop the thread-local `RefCell` borrow BEFORE
    // invoking resolver callbacks so nested/re-entrant codec calls cannot panic.
    let (sys, resolver, budget_cell, error_cell) = CURRENT_ENCODE_SCOPE.with(|slot| {
        let borrow = slot.borrow();
        let Some(scope) = borrow.as_ref() else {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                "ActorRef<P> cannot be serialized outside RAF RemoteCodec context",
            ));
        };
        Ok((
            scope.sys.internal_view(),
            scope.resolver.clone(),
            Rc::clone(&scope.remaining_actor_refs),
            Rc::clone(&scope.recorded_error),
        ))
    })?;
    let rem = budget_cell.get();
    if rem == 0 {
        let err = ActorError::with_message(
            ErrorCode::CollectionTooLarge,
            format!(
                "frame exceeded max embedded ActorRef encode quota ({})",
                crate::codec::MAX_ACTOR_REFS_PER_DECODE
            ),
        );
        let mut slot = error_cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(err.clone());
        }
        return Err(err);
    }
    budget_cell.set(rem - 1);

    let mut ctx = EncodeCtx::new(&sys);
    if let Some(resolver) = resolver {
        ctx = ctx.with_resolver(resolver);
    }
    match ctx.resolve_wire_actor_ref(actor) {
        Ok(wire) => Ok(wire),
        Err(err) => {
            let mut slot = error_cell.borrow_mut();
            if slot.is_none() {
                *slot = Some(err.clone());
            }
            Err(err)
        }
    }
}

/// Invoked by `serde::Deserialize for ActorRef<P>` inside a synchronous
/// [`BincodeCodec::decode`] scope. Rejects bare deserialization outside RAF
/// `RemoteCodec` context.
pub(crate) fn serde_decode_actor_ref<P: Protocol>(
    wire: WireActorRef,
) -> Result<ActorRef<P>, ActorError> {
    let (sys, resolver, budget_cell, error_cell) = CURRENT_DECODE_SCOPE.with(|slot| {
        let borrow = slot.borrow();
        let Some(scope) = borrow.as_ref() else {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                "ActorRef<P> cannot be deserialized outside RAF RemoteCodec context",
            ));
        };
        Ok((
            scope.sys.internal_view(),
            scope.resolver.clone(),
            Rc::clone(&scope.remaining_actor_refs),
            Rc::clone(&scope.recorded_error),
        ))
    })?;
    let rem = budget_cell.get();
    if rem == 0 {
        let err = ActorError::with_message(
            ErrorCode::CollectionTooLarge,
            format!(
                "frame exceeded max embedded ActorRef decode quota ({})",
                crate::codec::MAX_ACTOR_REFS_PER_DECODE
            ),
        );
        let mut slot = error_cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(err.clone());
        }
        return Err(err);
    }
    budget_cell.set(rem - 1);

    let mut ctx = DecodeCtx::new(&sys);
    if let Some(resolver) = resolver {
        ctx = ctx.with_resolver(resolver);
    }
    match ctx.resolve_decoded_actor_ref::<P>(wire) {
        Ok(actor) => Ok(actor),
        Err(err) => {
            let mut slot = error_cell.borrow_mut();
            if slot.is_none() {
                *slot = Some(err.clone());
            }
            Err(err)
        }
    }
}

/// Zero-copy [`BincodeRead`] slice reader tracking exact bytes consumed so
/// `BoundedSeqAccess` / `BoundedMapAccess` detect and bound ANY zero-byte wire
/// element (`()`, `struct Empty;`, `struct Empty {}`, etc.) WITHOUT `bincode::IoReader`'s
/// pre-validation buffer allocation/copy!
struct TrackedSliceReader<'de, 'c> {
    slice: &'de [u8],
    bytes_read: &'c Cell<usize>,
    remaining_elements: &'c Cell<usize>,
    recorded_error: &'c RefCell<Option<ActorError>>,
}

impl<'de> TrackedSliceReader<'de, '_> {
    #[inline]
    fn check_len_budget(&self, length: usize) -> bincode::Result<()> {
        let rem = self.remaining_elements.get();
        if length > crate::constants::MAX_COLLECTION_LEN || length > rem {
            let err = ActorError::with_message(
                ErrorCode::CollectionTooLarge,
                format!(
                    "bincode byte/str length {length} exceeds remaining collection budget ({rem}, max {})",
                    crate::constants::MAX_COLLECTION_LEN
                ),
            );
            let mut slot = self.recorded_error.borrow_mut();
            if slot.is_none() {
                *slot = Some(err);
            }
            return Err(Box::new(bincode::ErrorKind::Custom(
                "raf collection length exceeded".to_owned(),
            )));
        }
        Ok(())
    }

    #[inline]
    fn take_slice(&mut self, length: usize) -> bincode::Result<&'de [u8]> {
        if length > self.slice.len() {
            return Err(Box::new(bincode::ErrorKind::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF in bincode payload",
            ))));
        }
        let (head, rest) = self.slice.split_at(length);
        self.slice = rest;
        self.bytes_read.set(self.bytes_read.get() + length);
        Ok(head)
    }
}

impl Read for TrackedSliceReader<'_, '_> {
    #[inline]
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = buf.len().min(self.slice.len());
        buf[..n].copy_from_slice(&self.slice[..n]);
        self.slice = &self.slice[n..];
        self.bytes_read.set(self.bytes_read.get() + n);
        Ok(n)
    }

    #[inline]
    fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        if self.slice.len() < buf.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF in bincode payload",
            ));
        }
        let n = buf.len();
        buf.copy_from_slice(&self.slice[..n]);
        self.slice = &self.slice[n..];
        self.bytes_read.set(self.bytes_read.get() + n);
        Ok(())
    }
}

impl<'de> BincodeRead<'de> for &mut TrackedSliceReader<'de, '_> {
    fn forward_read_str<V>(&mut self, length: usize, visitor: V) -> bincode::Result<V::Value>
    where
        V: serde::de::Visitor<'de>,
    {
        self.check_len_budget(length)?;
        let bytes = self.take_slice(length)?;
        let s = std::str::from_utf8(bytes)
            .map_err(|e| Box::new(bincode::ErrorKind::InvalidUtf8Encoding(e)))?;
        visitor.visit_borrowed_str(s)
    }

    fn get_byte_buffer(&mut self, length: usize) -> bincode::Result<Vec<u8>> {
        self.check_len_budget(length)?;
        let bytes = self.take_slice(length)?;
        Ok(bytes.to_vec())
    }

    fn forward_read_bytes<V>(&mut self, length: usize, visitor: V) -> bincode::Result<V::Value>
    where
        V: serde::de::Visitor<'de>,
    {
        self.check_len_budget(length)?;
        let bytes = self.take_slice(length)?;
        visitor.visit_borrowed_bytes(bytes)
    }
}

#[inline]
fn record_and_fail<E: serde::de::Error>(ctx: &mut DecodeCtx<'_>, err: ActorError) -> E {
    let msg = err.to_string();
    ctx.record_error(err);
    E::custom(msg)
}

#[inline]
fn consume_collection_budget_synced(
    ctx: &mut DecodeCtx<'_>,
    remaining_elements: &Cell<usize>,
    count: usize,
) -> Result<(), ActorError> {
    let res = ctx.consume_collection_budget(count);
    remaining_elements.set(ctx.remaining_elements());
    res
}

struct BoundedDeserializer<'a, 'b, D> {
    inner: D,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
}

struct BoundedVisitor<'a, 'b, V> {
    inner: V,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
    /// True ONLY when invoked from `deserialize_seq` / `deserialize_map`
    /// (variable-length collections); false for fixed-size structs/tuples so
    /// struct field counts never consume `MAX_COLLECTION_LEN`.
    is_collection: bool,
    /// Set to `Some(offset_before_discriminant)` ONLY for direct tuple/struct
    /// enum variants so zero-byte fields inside a 4-byte-discriminant enum
    /// variant are not mischarged as zero-byte wire elements (`G17-BUG-14`).
    variant_start: Option<usize>,
}

struct BoundedSeed<'a, 'b, S> {
    inner: S,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
}

struct BoundedSeqAccess<'a, 'b, A> {
    inner: A,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
    /// True for variable-length collections (`Vec`, `HashSet`, etc.); false for
    /// fixed-size structs, tuples, and arrays where individual `PhantomData<T>`
    /// fields must NOT consume ZST budget if the enclosing struct reads bytes
    /// (`R2-BUG-08`).
    is_collection: bool,
    /// Byte offset when this sequence started; shared with `BoundedVisitor::visit_seq`
    /// so non-collection sequences commit ZST budget ONLY if the entire sequence
    /// consumed 0 bytes.
    seq_start: usize,
    zero_elems: &'a Cell<usize>,
    /// Whether per-element charging is still needed (only true for variable-length
    /// sequences whose `size_hint()` was `None`).
    charge_per_elem: bool,
}

struct BoundedMapAccess<'a, 'b, A> {
    inner: A,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
    charge_per_elem: bool,
    last_key_start: usize,
}

struct BoundedEnumAccess<'a, 'b, A> {
    inner: A,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
}

struct BoundedVariantAccess<'a, 'b, A> {
    inner: A,
    ctx: &'a mut DecodeCtx<'b>,
    bytes_read: &'a Cell<usize>,
    remaining_elements: &'a Cell<usize>,
    variant_start: usize,
}

impl<'de, S: serde::de::DeserializeSeed<'de>> serde::de::DeserializeSeed<'de>
    for BoundedSeed<'_, '_, S>
{
    type Value = S::Value;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        self.inner.deserialize(BoundedDeserializer {
            inner: deserializer,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })
    }
}

impl<'de, A: serde::de::SeqAccess<'de>> serde::de::SeqAccess<'de> for BoundedSeqAccess<'_, '_, A> {
    type Error = A::Error;

    fn next_element_seed<T: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        let before = self.bytes_read.get();
        let item = self.inner.next_element_seed(BoundedSeed {
            inner: seed,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })?;
        if item.is_some() {
            if self.bytes_read.get() == before {
                if self.is_collection {
                    if let Err(err) = self.ctx.consume_zst_budget(1) {
                        return Err(record_and_fail(self.ctx, err));
                    }
                } else {
                    let next_zero = self.zero_elems.get().saturating_add(1);
                    self.zero_elems.set(next_zero);
                    // Bound single-sequence consecutive zero-byte work against
                    // the hard per-message ceiling (`MAX_ZST_ELEMENTS_PER_DECODE`)
                    // so huge fixed arrays (e.g. `[(); 100_000]`) fail fast, while
                    // deferring remaining-budget accounting to end-of-sequence so
                    // non-empty tuples/structs carrying `PhantomData<T>` are 100%
                    // field-order independent even when remaining ZST budget == 0 (`R10`).
                    if self.bytes_read.get() == self.seq_start
                        && next_zero > crate::codec::MAX_ZST_ELEMENTS_PER_DECODE
                    {
                        let err = ActorError::with_message(
                            ErrorCode::CollectionTooLarge,
                            format!(
                                "zero-byte element count {next_zero} exceeds max decode-wide ZST cap ({})",
                                crate::codec::MAX_ZST_ELEMENTS_PER_DECODE
                            ),
                        );
                        return Err(record_and_fail(self.ctx, err));
                    }
                }
            }
            if self.charge_per_elem
                && let Err(err) =
                    consume_collection_budget_synced(self.ctx, self.remaining_elements, 1)
            {
                return Err(record_and_fail(self.ctx, err));
            }
        }
        Ok(item)
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner
            .size_hint()
            .map(|n| n.min(self.ctx.bincode_size_hint_cap()))
    }
}

impl<'de, A: serde::de::MapAccess<'de>> serde::de::MapAccess<'de> for BoundedMapAccess<'_, '_, A> {
    type Error = A::Error;

    fn next_key_seed<K: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        self.last_key_start = self.bytes_read.get();
        let key = self.inner.next_key_seed(BoundedSeed {
            inner: seed,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })?;
        if key.is_some()
            && self.charge_per_elem
            && let Err(err) = consume_collection_budget_synced(self.ctx, self.remaining_elements, 1)
        {
            return Err(record_and_fail(self.ctx, err));
        }
        Ok(key)
    }

    fn next_value_seed<V: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let val = self.inner.next_value_seed(BoundedSeed {
            inner: seed,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })?;
        // Charge ZST budget ONLY if BOTH key and value consumed 0 wire bytes
        // (`HashMap<(), ()>` caught; `HashMap<PhantomKey, u64>` exempt).
        if self.bytes_read.get() == self.last_key_start
            && let Err(err) = self.ctx.consume_zst_budget(1)
        {
            return Err(record_and_fail(self.ctx, err));
        }
        Ok(val)
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner
            .size_hint()
            .map(|n| n.min(self.ctx.bincode_size_hint_cap()))
    }
}

impl<'de, 'a, 'b, A: serde::de::EnumAccess<'de>> serde::de::EnumAccess<'de>
    for BoundedEnumAccess<'a, 'b, A>
{
    type Error = A::Error;
    type Variant = BoundedVariantAccess<'a, 'b, A::Variant>;

    fn variant_seed<V: serde::de::DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let variant_start = self.bytes_read.get();
        let (val, variant) = self.inner.variant_seed(BoundedSeed {
            inner: seed,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })?;
        Ok((
            val,
            BoundedVariantAccess {
                inner: variant,
                ctx: self.ctx,
                bytes_read: self.bytes_read,
                remaining_elements: self.remaining_elements,
                variant_start,
            },
        ))
    }
}

impl<'de, A: serde::de::VariantAccess<'de>> serde::de::VariantAccess<'de>
    for BoundedVariantAccess<'_, '_, A>
{
    type Error = A::Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        self.inner.unit_variant()
    }

    fn newtype_variant_seed<T: serde::de::DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        self.inner.newtype_variant_seed(BoundedSeed {
            inner: seed,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })
    }

    fn tuple_variant<V: serde::de::Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.inner.tuple_variant(
            len,
            BoundedVisitor {
                inner: visitor,
                ctx: self.ctx,
                bytes_read: self.bytes_read,
                remaining_elements: self.remaining_elements,
                is_collection: false,
                variant_start: Some(self.variant_start),
            },
        )
    }

    fn struct_variant<V: serde::de::Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.inner.struct_variant(
            fields,
            BoundedVisitor {
                inner: visitor,
                ctx: self.ctx,
                bytes_read: self.bytes_read,
                remaining_elements: self.remaining_elements,
                is_collection: false,
                variant_start: Some(self.variant_start),
            },
        )
    }
}

impl<'de, V: serde::de::Visitor<'de>> serde::de::Visitor<'de> for BoundedVisitor<'_, '_, V> {
    type Value = V::Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.expecting(formatter)
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
        self.inner.visit_bool(v)
    }
    fn visit_i8<E: serde::de::Error>(self, v: i8) -> Result<Self::Value, E> {
        self.inner.visit_i8(v)
    }
    fn visit_i16<E: serde::de::Error>(self, v: i16) -> Result<Self::Value, E> {
        self.inner.visit_i16(v)
    }
    fn visit_i32<E: serde::de::Error>(self, v: i32) -> Result<Self::Value, E> {
        self.inner.visit_i32(v)
    }
    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
        self.inner.visit_i64(v)
    }
    fn visit_i128<E: serde::de::Error>(self, v: i128) -> Result<Self::Value, E> {
        self.inner.visit_i128(v)
    }
    fn visit_u8<E: serde::de::Error>(self, v: u8) -> Result<Self::Value, E> {
        self.inner.visit_u8(v)
    }
    fn visit_u16<E: serde::de::Error>(self, v: u16) -> Result<Self::Value, E> {
        self.inner.visit_u16(v)
    }
    fn visit_u32<E: serde::de::Error>(self, v: u32) -> Result<Self::Value, E> {
        self.inner.visit_u32(v)
    }
    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
        self.inner.visit_u64(v)
    }
    fn visit_u128<E: serde::de::Error>(self, v: u128) -> Result<Self::Value, E> {
        self.inner.visit_u128(v)
    }
    fn visit_f32<E: serde::de::Error>(self, v: f32) -> Result<Self::Value, E> {
        self.inner.visit_f32(v)
    }
    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
        self.inner.visit_f64(v)
    }
    fn visit_char<E: serde::de::Error>(self, v: char) -> Result<Self::Value, E> {
        self.inner.visit_char(v)
    }
    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        if let Err(err) =
            consume_collection_budget_synced(self.ctx, self.remaining_elements, v.len())
        {
            return Err(record_and_fail(self.ctx, err));
        }
        self.inner.visit_str(v)
    }
    fn visit_borrowed_str<E: serde::de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
        if let Err(err) =
            consume_collection_budget_synced(self.ctx, self.remaining_elements, v.len())
        {
            return Err(record_and_fail(self.ctx, err));
        }
        self.inner.visit_borrowed_str(v)
    }
    fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
        if let Err(err) =
            consume_collection_budget_synced(self.ctx, self.remaining_elements, v.len())
        {
            return Err(record_and_fail(self.ctx, err));
        }
        self.inner.visit_string(v)
    }
    fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
        if let Err(err) =
            consume_collection_budget_synced(self.ctx, self.remaining_elements, v.len())
        {
            return Err(record_and_fail(self.ctx, err));
        }
        self.inner.visit_bytes(v)
    }
    fn visit_borrowed_bytes<E: serde::de::Error>(self, v: &'de [u8]) -> Result<Self::Value, E> {
        if let Err(err) =
            consume_collection_budget_synced(self.ctx, self.remaining_elements, v.len())
        {
            return Err(record_and_fail(self.ctx, err));
        }
        self.inner.visit_borrowed_bytes(v)
    }
    fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
        if let Err(err) =
            consume_collection_budget_synced(self.ctx, self.remaining_elements, v.len())
        {
            return Err(record_and_fail(self.ctx, err));
        }
        self.inner.visit_byte_buf(v)
    }
    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        self.inner.visit_none()
    }
    fn visit_some<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        self.inner.visit_some(BoundedDeserializer {
            inner: deserializer,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        self.inner.visit_unit()
    }
    fn visit_newtype_struct<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        self.inner.visit_newtype_struct(BoundedDeserializer {
            inner: deserializer,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        let charge_per_elem = if self.is_collection {
            if let Some(len) = seq.size_hint() {
                if let Err(err) =
                    consume_collection_budget_synced(self.ctx, self.remaining_elements, len)
                {
                    return Err(record_and_fail(self.ctx, err));
                }
                false
            } else {
                true
            }
        } else {
            false
        };
        let seq_start = self.variant_start.unwrap_or_else(|| self.bytes_read.get());
        let zero_elems = Cell::new(0usize);
        let ctx = self.ctx;
        let bytes_read = self.bytes_read;
        let remaining_elements = self.remaining_elements;
        let is_collection = self.is_collection;
        let val = self.inner.visit_seq(BoundedSeqAccess {
            inner: seq,
            ctx,
            bytes_read,
            remaining_elements,
            is_collection,
            seq_start,
            zero_elems: &zero_elems,
            charge_per_elem,
        })?;
        if !is_collection && bytes_read.get() == seq_start {
            let z = zero_elems.get();
            if z > 0
                && let Err(err) = ctx.consume_zst_budget(z)
            {
                return Err(record_and_fail(ctx, err));
            }
        }
        Ok(val)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        let charge_per_elem = if self.is_collection {
            if let Some(len) = map.size_hint() {
                if let Err(err) =
                    consume_collection_budget_synced(self.ctx, self.remaining_elements, len)
                {
                    return Err(record_and_fail(self.ctx, err));
                }
                false
            } else {
                true
            }
        } else {
            false
        };
        self.inner.visit_map(BoundedMapAccess {
            inner: map,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
            charge_per_elem,
            last_key_start: self.bytes_read.get(),
        })
    }
    fn visit_enum<A: serde::de::EnumAccess<'de>>(self, data: A) -> Result<Self::Value, A::Error> {
        self.inner.visit_enum(BoundedEnumAccess {
            inner: data,
            ctx: self.ctx,
            bytes_read: self.bytes_read,
            remaining_elements: self.remaining_elements,
        })
    }
}

macro_rules! forward_bounded_primitive {
    ($($method:ident),* $(,)?) => {
        $(
            fn $method<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
                self.inner.$method(BoundedVisitor {
                    inner: visitor,
                    ctx: self.ctx,
                    bytes_read: self.bytes_read,
                    remaining_elements: self.remaining_elements,
                    is_collection: false,
                    variant_start: None,
                })
            }
        )*
    };
}

macro_rules! forward_bounded_nested {
    ($($method:ident => $is_coll:expr),* $(,)?) => {
        $(
            fn $method<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
                let bytes_read = self.bytes_read;
                let remaining_elements = self.remaining_elements;
                match self.ctx.enter_nested(|ctx| {
                    Ok(self.inner.$method(BoundedVisitor {
                        inner: visitor,
                        ctx,
                        bytes_read,
                        remaining_elements,
                        is_collection: $is_coll,
                        variant_start: None,
                    }))
                }) {
                    Ok(res) => res,
                    Err(err) => Err(record_and_fail(self.ctx, err)),
                }
            }
        )*
    };
}

impl<'de, D: serde::Deserializer<'de>> serde::Deserializer<'de> for BoundedDeserializer<'_, '_, D> {
    type Error = D::Error;

    #[inline]
    fn is_human_readable(&self) -> bool {
        self.inner.is_human_readable()
    }

    forward_bounded_primitive!(
        deserialize_any,
        deserialize_bool,
        deserialize_i8,
        deserialize_i16,
        deserialize_i32,
        deserialize_i64,
        deserialize_i128,
        deserialize_u8,
        deserialize_u16,
        deserialize_u32,
        deserialize_u64,
        deserialize_u128,
        deserialize_f32,
        deserialize_f64,
        deserialize_char,
        deserialize_str,
        deserialize_string,
        deserialize_bytes,
        deserialize_byte_buf,
        deserialize_unit,
        deserialize_identifier,
        deserialize_ignored_any,
    );

    forward_bounded_nested!(
        deserialize_option => false,
        deserialize_seq => true,
        deserialize_map => true,
    );

    fn deserialize_unit_struct<V: serde::de::Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.inner.deserialize_unit_struct(
            name,
            BoundedVisitor {
                inner: visitor,
                ctx: self.ctx,
                bytes_read: self.bytes_read,
                remaining_elements: self.remaining_elements,
                is_collection: false,
                variant_start: None,
            },
        )
    }

    fn deserialize_newtype_struct<V: serde::de::Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        let bytes_read = self.bytes_read;
        let remaining_elements = self.remaining_elements;
        match self.ctx.enter_nested(|ctx| {
            Ok(self.inner.deserialize_newtype_struct(
                name,
                BoundedVisitor {
                    inner: visitor,
                    ctx,
                    bytes_read,
                    remaining_elements,
                    is_collection: false,
                    variant_start: None,
                },
            ))
        }) {
            Ok(res) => res,
            Err(err) => Err(record_and_fail(self.ctx, err)),
        }
    }

    fn deserialize_tuple<V: serde::de::Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        let bytes_read = self.bytes_read;
        let remaining_elements = self.remaining_elements;
        match self.ctx.enter_nested(|ctx| {
            Ok(self.inner.deserialize_tuple(
                len,
                BoundedVisitor {
                    inner: visitor,
                    ctx,
                    bytes_read,
                    remaining_elements,
                    is_collection: false,
                    variant_start: None,
                },
            ))
        }) {
            Ok(res) => res,
            Err(err) => Err(record_and_fail(self.ctx, err)),
        }
    }

    fn deserialize_tuple_struct<V: serde::de::Visitor<'de>>(
        self,
        name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        let bytes_read = self.bytes_read;
        let remaining_elements = self.remaining_elements;
        match self.ctx.enter_nested(|ctx| {
            Ok(self.inner.deserialize_tuple_struct(
                name,
                len,
                BoundedVisitor {
                    inner: visitor,
                    ctx,
                    bytes_read,
                    remaining_elements,
                    is_collection: false,
                    variant_start: None,
                },
            ))
        }) {
            Ok(res) => res,
            Err(err) => Err(record_and_fail(self.ctx, err)),
        }
    }

    fn deserialize_struct<V: serde::de::Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        let bytes_read = self.bytes_read;
        let remaining_elements = self.remaining_elements;
        match self.ctx.enter_nested(|ctx| {
            Ok(self.inner.deserialize_struct(
                name,
                fields,
                BoundedVisitor {
                    inner: visitor,
                    ctx,
                    bytes_read,
                    remaining_elements,
                    is_collection: false,
                    variant_start: None,
                },
            ))
        }) {
            Ok(res) => res,
            Err(err) => Err(record_and_fail(self.ctx, err)),
        }
    }

    fn deserialize_enum<V: serde::de::Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        let bytes_read = self.bytes_read;
        let remaining_elements = self.remaining_elements;
        match self.ctx.enter_nested(|ctx| {
            Ok(self.inner.deserialize_enum(
                name,
                variants,
                BoundedVisitor {
                    inner: visitor,
                    ctx,
                    bytes_read,
                    remaining_elements,
                    is_collection: false,
                    variant_start: None,
                },
            ))
        }) {
            Ok(res) => res,
            Err(err) => Err(record_and_fail(self.ctx, err)),
        }
    }
}

struct TrackedBytesWriter<'a> {
    budget: usize,
    overflowed: bool,
    dst: &'a mut BytesMut,
    bytes_written: &'a Cell<usize>,
}

impl Write for TrackedBytesWriter<'_> {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // bincode's streaming Serializer does not run its size preflight.
        // Check before extending: truncation on failure cannot undo a reallocation.
        let written = self.bytes_written.get();
        if buf.len() > self.budget - written {
            self.overflowed = true;
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.dst.extend_from_slice(buf);
        self.bytes_written.set(written + buf.len());
        Ok(buf.len())
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[inline]
fn record_encode_and_fail<E: serde::ser::Error>(
    recorded_error: &RefCell<Option<ActorError>>,
    err: ActorError,
) -> E {
    let msg = err.to_string();
    let mut slot = recorded_error.borrow_mut();
    if slot.is_none() {
        *slot = Some(err);
    }
    E::custom(msg)
}

/// Wrapper implementing `serde::Serialize` that threads [`BoundedSerializer`]
/// through nested calls when delegating to an inner serializer.
struct BoundedSerializeVal<'v, 'a, 'b, T: ?Sized> {
    value: &'v T,
    ctx: &'a RefCell<&'a mut EncodeCtx<'b>>,
    bytes_written: &'a Cell<usize>,
    recorded_error: &'a RefCell<Option<ActorError>>,
}

impl<T: ?Sized + Serialize> Serialize for BoundedSerializeVal<'_, '_, '_, T> {
    #[inline]
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(BoundedSerializer {
            inner: serializer,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })
    }
}

/// Symmetrical counterpart to [`BoundedDeserializer`] enforcing all 4 `EncodeCtx`
/// quotas (`depth <= 32`, `remaining_elements <= 1_000_000`, `remaining_zst_elements
/// <= 4_096`, and `remaining_actor_refs <= 256` via `CURRENT_ENCODE_SCOPE`) before
/// any bytes leave the local node (`GLM-BUG-13`).
struct BoundedSerializer<'a, 'b, S> {
    inner: S,
    ctx: &'a RefCell<&'a mut EncodeCtx<'b>>,
    bytes_written: &'a Cell<usize>,
    recorded_error: &'a RefCell<Option<ActorError>>,
}

struct BoundedSerializeCompound<'a, 'b, C> {
    inner: Option<C>,
    ctx: &'a RefCell<&'a mut EncodeCtx<'b>>,
    bytes_written: &'a Cell<usize>,
    recorded_error: &'a RefCell<Option<ActorError>>,
    is_collection: bool,
    charge_per_elem: bool,
    seq_start: usize,
    zero_elems: usize,
    last_key_start: usize,
    depth_active: bool,
}

impl<C> Drop for BoundedSerializeCompound<'_, '_, C> {
    #[inline]
    fn drop(&mut self) {
        // Ensure `inner` drops before popping depth, and always pop depth even on
        // early `Err` or panic unwind so `EncodeCtx::depth` can never leak.
        self.inner.take();
        if self.depth_active {
            self.depth_active = false;
            self.ctx.borrow_mut().pop_depth();
        }
    }
}

impl<C> BoundedSerializeCompound<'_, '_, C> {
    fn account_seq_element<E: serde::ser::Error>(&mut self, before: usize) -> Result<(), E> {
        if self.bytes_written.get() == before {
            if self.is_collection {
                if let Err(err) = self.ctx.borrow_mut().consume_zst_budget(1) {
                    return Err(record_encode_and_fail(self.recorded_error, err));
                }
            } else {
                self.zero_elems = self.zero_elems.saturating_add(1);
                // Guard against runaway fixed zero-byte arrays (`[(); 100_000]`)
                // against the hard per-message ceiling while deferring remaining
                // ZST budget commit to `finish_non_collection_zst`, making
                // non-empty tuples/structs with `PhantomData<T>` field-order
                // independent even when remaining ZST budget == 0 (`R10`).
                if self.bytes_written.get() == self.seq_start
                    && self.zero_elems > crate::codec::MAX_ZST_ELEMENTS_PER_DECODE
                {
                    let err = ActorError::with_message(
                        ErrorCode::CollectionTooLarge,
                        format!(
                            "zero-byte element count {} exceeds max encode-wide ZST cap ({})",
                            self.zero_elems,
                            crate::codec::MAX_ZST_ELEMENTS_PER_DECODE
                        ),
                    );
                    return Err(record_encode_and_fail(self.recorded_error, err));
                }
            }
        }
        if self.charge_per_elem
            && let Err(err) = self.ctx.borrow_mut().consume_collection_elements(1)
        {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        Ok(())
    }

    fn finish_non_collection_zst<E: serde::ser::Error>(&mut self) -> Result<(), E> {
        if !self.is_collection
            && self.zero_elems > 0
            && self.bytes_written.get() == self.seq_start
            && let Err(err) = self.ctx.borrow_mut().consume_zst_budget(self.zero_elems)
        {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        Ok(())
    }
}

impl<C: serde::ser::SerializeSeq> serde::ser::SerializeSeq for BoundedSerializeCompound<'_, '_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let before = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeSeq inner active before end");
        inner.serialize_element(&BoundedSerializeVal {
            value,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })?;
        self.account_seq_element(before)
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        self.finish_non_collection_zst()?;
        let inner = self.inner.take().expect("SerializeSeq inner active on end");
        inner.end()
    }
}

impl<C: serde::ser::SerializeTuple> serde::ser::SerializeTuple
    for BoundedSerializeCompound<'_, '_, C>
{
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let before = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeTuple inner active before end");
        inner.serialize_element(&BoundedSerializeVal {
            value,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })?;
        self.account_seq_element(before)
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        self.finish_non_collection_zst()?;
        let inner = self
            .inner
            .take()
            .expect("SerializeTuple inner active on end");
        inner.end()
    }
}

impl<C: serde::ser::SerializeTupleStruct> serde::ser::SerializeTupleStruct
    for BoundedSerializeCompound<'_, '_, C>
{
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let before = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeTupleStruct inner active before end");
        inner.serialize_field(&BoundedSerializeVal {
            value,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })?;
        self.account_seq_element(before)
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        self.finish_non_collection_zst()?;
        let inner = self
            .inner
            .take()
            .expect("SerializeTupleStruct inner active on end");
        inner.end()
    }
}

impl<C: serde::ser::SerializeTupleVariant> serde::ser::SerializeTupleVariant
    for BoundedSerializeCompound<'_, '_, C>
{
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let before = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeTupleVariant inner active before end");
        inner.serialize_field(&BoundedSerializeVal {
            value,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })?;
        self.account_seq_element(before)
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        self.finish_non_collection_zst()?;
        let inner = self
            .inner
            .take()
            .expect("SerializeTupleVariant inner active on end");
        inner.end()
    }
}

impl<C: serde::ser::SerializeMap> serde::ser::SerializeMap for BoundedSerializeCompound<'_, '_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        self.last_key_start = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeMap inner active before end");
        inner.serialize_key(&BoundedSerializeVal {
            value: key,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })?;
        if self.charge_per_elem
            && let Err(err) = self.ctx.borrow_mut().consume_collection_elements(1)
        {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeMap inner active before end");
        inner.serialize_value(&BoundedSerializeVal {
            value,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })?;
        if self.bytes_written.get() == self.last_key_start
            && let Err(err) = self.ctx.borrow_mut().consume_zst_budget(1)
        {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        Ok(())
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        let inner = self.inner.take().expect("SerializeMap inner active on end");
        inner.end()
    }
}

impl<C: serde::ser::SerializeStruct> serde::ser::SerializeStruct
    for BoundedSerializeCompound<'_, '_, C>
{
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        let before = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeStruct inner active before end");
        inner.serialize_field(
            key,
            &BoundedSerializeVal {
                value,
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
            },
        )?;
        self.account_seq_element(before)
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        self.finish_non_collection_zst()?;
        let inner = self
            .inner
            .take()
            .expect("SerializeStruct inner active on end");
        inner.end()
    }
}

impl<C: serde::ser::SerializeStructVariant> serde::ser::SerializeStructVariant
    for BoundedSerializeCompound<'_, '_, C>
{
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        let before = self.bytes_written.get();
        let inner = self
            .inner
            .as_mut()
            .expect("SerializeStructVariant inner active before end");
        inner.serialize_field(
            key,
            &BoundedSerializeVal {
                value,
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
            },
        )?;
        self.account_seq_element(before)
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        self.finish_non_collection_zst()?;
        let inner = self
            .inner
            .take()
            .expect("SerializeStructVariant inner active on end");
        inner.end()
    }
}

impl<'a, 'b, S: serde::Serializer> serde::Serializer for BoundedSerializer<'a, 'b, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = BoundedSerializeCompound<'a, 'b, S::SerializeSeq>;
    type SerializeTuple = BoundedSerializeCompound<'a, 'b, S::SerializeTuple>;
    type SerializeTupleStruct = BoundedSerializeCompound<'a, 'b, S::SerializeTupleStruct>;
    type SerializeTupleVariant = BoundedSerializeCompound<'a, 'b, S::SerializeTupleVariant>;
    type SerializeMap = BoundedSerializeCompound<'a, 'b, S::SerializeMap>;
    type SerializeStruct = BoundedSerializeCompound<'a, 'b, S::SerializeStruct>;
    type SerializeStructVariant = BoundedSerializeCompound<'a, 'b, S::SerializeStructVariant>;

    #[inline]
    fn is_human_readable(&self) -> bool {
        self.inner.is_human_readable()
    }

    #[inline]
    fn serialize_bool(self, v: bool) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_bool(v)
    }
    #[inline]
    fn serialize_i8(self, v: i8) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_i8(v)
    }
    #[inline]
    fn serialize_i16(self, v: i16) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_i16(v)
    }
    #[inline]
    fn serialize_i32(self, v: i32) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_i32(v)
    }
    #[inline]
    fn serialize_i64(self, v: i64) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_i64(v)
    }
    #[inline]
    fn serialize_i128(self, v: i128) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_i128(v)
    }
    #[inline]
    fn serialize_u8(self, v: u8) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_u8(v)
    }
    #[inline]
    fn serialize_u16(self, v: u16) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_u16(v)
    }
    #[inline]
    fn serialize_u32(self, v: u32) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_u32(v)
    }
    #[inline]
    fn serialize_u64(self, v: u64) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_u64(v)
    }
    #[inline]
    fn serialize_u128(self, v: u128) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_u128(v)
    }
    #[inline]
    fn serialize_f32(self, v: f32) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_f32(v)
    }
    #[inline]
    fn serialize_f64(self, v: f64) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_f64(v)
    }
    #[inline]
    fn serialize_char(self, v: char) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_char(v)
    }
    #[inline]
    fn serialize_str(self, v: &str) -> Result<Self::Ok, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().consume_collection_elements(v.len()) {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        self.inner.serialize_str(v)
    }
    #[inline]
    fn serialize_bytes(self, v: &[u8]) -> Result<Self::Ok, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().consume_collection_elements(v.len()) {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        self.inner.serialize_bytes(v)
    }
    #[inline]
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        // The decoder enters deserialize_option even for a leaf. No child
        // runs here, so we only need to check the peak depth.
        if let Err(err) = self.ctx.borrow().check_fixed_depth(1) {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        self.inner.serialize_none()
    }
    #[inline]
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        struct PopOnDrop<'a, 'b>(&'a RefCell<&'a mut EncodeCtx<'b>>);
        impl Drop for PopOnDrop<'_, '_> {
            #[inline]
            fn drop(&mut self) {
                self.0.borrow_mut().pop_depth();
            }
        }
        let _guard = PopOnDrop(self.ctx);
        self.inner.serialize_some(&BoundedSerializeVal {
            value,
            ctx: self.ctx,
            bytes_written: self.bytes_written,
            recorded_error: self.recorded_error,
        })
    }
    #[inline]
    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_unit()
    }
    #[inline]
    fn serialize_unit_struct(self, name: &'static str) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_unit_struct(name)
    }
    #[inline]
    fn serialize_unit_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        if let Err(err) = self.ctx.borrow().check_fixed_depth(1) {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        self.inner
            .serialize_unit_variant(name, variant_index, variant)
    }
    #[inline]
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        struct PopOnDrop<'a, 'b>(&'a RefCell<&'a mut EncodeCtx<'b>>);
        impl Drop for PopOnDrop<'_, '_> {
            #[inline]
            fn drop(&mut self) {
                self.0.borrow_mut().pop_depth();
            }
        }
        let _guard = PopOnDrop(self.ctx);
        self.inner.serialize_newtype_struct(
            name,
            &BoundedSerializeVal {
                value,
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
            },
        )
    }
    #[inline]
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        struct PopOnDrop<'a, 'b>(&'a RefCell<&'a mut EncodeCtx<'b>>);
        impl Drop for PopOnDrop<'_, '_> {
            #[inline]
            fn drop(&mut self) {
                self.0.borrow_mut().pop_depth();
            }
        }
        let _guard = PopOnDrop(self.ctx);
        self.inner.serialize_newtype_variant(
            name,
            variant_index,
            variant,
            &BoundedSerializeVal {
                value,
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
            },
        )
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        if let Some(n) = len
            && let Err(err) = self.ctx.borrow_mut().consume_collection_elements(n)
        {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        match self.inner.serialize_seq(len) {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: true,
                charge_per_elem: len.is_none(),
                seq_start: self.bytes_written.get(),
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        match self.inner.serialize_tuple(len) {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: false,
                charge_per_elem: false,
                seq_start: self.bytes_written.get(),
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        match self.inner.serialize_tuple_struct(name, len) {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: false,
                charge_per_elem: false,
                seq_start: self.bytes_written.get(),
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        let variant_start = self.bytes_written.get();
        match self
            .inner
            .serialize_tuple_variant(name, variant_index, variant, len)
        {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: false,
                charge_per_elem: false,
                seq_start: variant_start,
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        if let Some(n) = len
            && let Err(err) = self.ctx.borrow_mut().consume_collection_elements(n)
        {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        match self.inner.serialize_map(len) {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: true,
                charge_per_elem: len.is_none(),
                seq_start: self.bytes_written.get(),
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        match self.inner.serialize_struct(name, len) {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: false,
                charge_per_elem: false,
                seq_start: self.bytes_written.get(),
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        if let Err(err) = self.ctx.borrow_mut().push_depth() {
            return Err(record_encode_and_fail(self.recorded_error, err));
        }
        let variant_start = self.bytes_written.get();
        match self
            .inner
            .serialize_struct_variant(name, variant_index, variant, len)
        {
            Ok(inner) => Ok(BoundedSerializeCompound {
                inner: Some(inner),
                ctx: self.ctx,
                bytes_written: self.bytes_written,
                recorded_error: self.recorded_error,
                is_collection: false,
                charge_per_elem: false,
                seq_start: variant_start,
                zero_elems: 0,
                last_key_start: 0,
                depth_active: true,
            }),
            Err(err) => {
                self.ctx.borrow_mut().pop_depth();
                Err(err)
            }
        }
    }
}

/// Default `serde` + `bincode` bridge codec (`CodecId::BINCODE`) writing
/// directly into `&mut BytesMut` via `TrackedBytesWriter` with zero intermediate
/// `Vec<u8>` buffer and symmetric 4-quota [`EncodeCtx`] enforcement (`GLM-BUG-13`).
pub struct BincodeCodec;

impl BincodeCodec {
    /// Encodes a `serde::Serialize` value directly into `dst` under an RAII
    /// thread-local `CURRENT_ENCODE_SCOPE` guard, `BoundedSerializer` (depth,
    /// collection, ZST, and ActorRef quotas), and `ctx.remaining_frame_budget(dst)`.
    pub fn encode<T: Serialize>(
        value: &T,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        let start_len = dst.len();
        let remaining_budget = ctx.remaining_frame_budget(dst);
        let opts = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(remaining_budget as u64);

        let bytes_written = Cell::new(0usize);
        let actor_ref_budget = Rc::new(Cell::new(ctx.remaining_actor_refs()));
        let scope_error = Rc::new(RefCell::new(None));

        struct TruncateOnError<'a> {
            dst: &'a mut BytesMut,
            start_len: usize,
            committed: bool,
        }
        impl Drop for TruncateOnError<'_> {
            fn drop(&mut self) {
                if !self.committed {
                    self.dst.truncate(self.start_len);
                }
            }
        }

        struct EncodeCtxSyncGuard<'a, 'b> {
            ctx_cell: &'a RefCell<&'a mut EncodeCtx<'b>>,
            actor_ref_budget: &'a Cell<usize>,
        }
        impl Drop for EncodeCtxSyncGuard<'_, '_> {
            #[inline]
            fn drop(&mut self) {
                self.ctx_cell
                    .borrow_mut()
                    .set_remaining_actor_refs(self.actor_ref_budget.get());
            }
        }

        let _guard =
            EncodeScopeGuard::enter(ctx, Rc::clone(&actor_ref_budget), Rc::clone(&scope_error));
        let ctx_cell = RefCell::new(ctx);
        let _sync_guard = EncodeCtxSyncGuard {
            ctx_cell: &ctx_cell,
            actor_ref_budget: &actor_ref_budget,
        };
        let mut rollback = TruncateOnError {
            dst,
            start_len,
            committed: false,
        };
        let (ser_res, overflowed) = {
            let mut writer = TrackedBytesWriter {
                budget: remaining_budget,
                overflowed: false,
                dst: rollback.dst,
                bytes_written: &bytes_written,
            };
            let mut ser = bincode::Serializer::new(&mut writer, opts);
            let result = value.serialize(BoundedSerializer {
                inner: &mut ser,
                ctx: &ctx_cell,
                bytes_written: &bytes_written,
                recorded_error: &scope_error,
            });
            (result, writer.overflowed)
        };
        drop(_sync_guard);
        let ctx_ref = ctx_cell.borrow();
        if overflowed {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                "bincode output exceeds remaining frame budget",
            ));
        }
        match ser_res {
            Ok(()) => {
                let budget_res = ctx_ref.check_frame_budget(rollback.dst);
                if budget_res.is_ok() {
                    rollback.committed = true;
                }
                budget_res
            }
            Err(err) => {
                if let Some(exact) = scope_error.borrow_mut().take() {
                    Err(exact)
                } else {
                    Err(map_bincode_error(*err, true))
                }
            }
        }
    }

    /// Decodes a `serde::DeserializeOwned` value from `src` (advancing `src` by
    /// the exact bytes consumed) under an RAII thread-local `CURRENT_DECODE_SCOPE`
    /// guard AND strict [`DecodeCtx`] nesting depth (`<= 32`) + collection cap
    /// (`<= 1,000,000`) + byte limit enforcement.
    pub fn decode<T: DeserializeOwned>(
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<T, ActorError> {
        if src.len() > ctx.max_frame_bytes() {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!(
                    "bincode input length {} exceeds max_frame_size {}",
                    src.len(),
                    ctx.max_frame_bytes()
                ),
            ));
        }

        let opts = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(src.len() as u64);

        let _ = ctx.take_recorded_error();
        let prev_hint_cap = ctx.set_bincode_size_hint_cap(src.len());
        let bytes_read = Cell::new(0usize);
        let remaining_elements = Cell::new(ctx.remaining_elements());
        let actor_ref_budget = Rc::new(Cell::new(ctx.remaining_actor_refs()));
        let scope_error = Rc::new(RefCell::new(None));

        struct DecodeCtxRestoreGuard<'a, 'b> {
            ctx: &'a mut DecodeCtx<'b>,
            prev_hint_cap: usize,
            actor_ref_budget: &'a Cell<usize>,
        }
        impl Drop for DecodeCtxRestoreGuard<'_, '_> {
            #[inline]
            fn drop(&mut self) {
                self.ctx
                    .set_remaining_actor_refs(self.actor_ref_budget.get());
                let _ = self.ctx.set_bincode_size_hint_cap(self.prev_hint_cap);
            }
        }

        let _guard =
            DecodeScopeGuard::enter(ctx, Rc::clone(&actor_ref_budget), Rc::clone(&scope_error));
        let restore = DecodeCtxRestoreGuard {
            ctx,
            prev_hint_cap,
            actor_ref_budget: &actor_ref_budget,
        };
        let mut reader = TrackedSliceReader {
            slice: src,
            bytes_read: &bytes_read,
            remaining_elements: &remaining_elements,
            recorded_error: &scope_error,
        };
        let mut de = bincode::Deserializer::with_bincode_read(&mut reader, opts);
        let res: Result<T, _> = T::deserialize(BoundedDeserializer {
            inner: &mut de,
            ctx: restore.ctx,
            bytes_read: &bytes_read,
            remaining_elements: &remaining_elements,
        });
        drop(restore);
        drop(_guard);

        match res {
            Ok(val) => {
                *src = reader.slice;
                Ok(val)
            }
            Err(err) => {
                if let Some(exact) = ctx
                    .take_recorded_error()
                    .or_else(|| scope_error.borrow_mut().take())
                {
                    return Err(exact);
                }
                Err(map_bincode_error(*err, false))
            }
        }
    }
}

fn map_bincode_error(err: bincode::ErrorKind, encoding: bool) -> ActorError {
    match err {
        bincode::ErrorKind::SizeLimit => ActorError::with_message(
            if encoding {
                ErrorCode::FrameTooLarge
            } else {
                ErrorCode::SerializationFailed
            },
            "bincode size limit exceeded",
        ),
        other => ActorError::with_message(
            ErrorCode::SerializationFailed,
            format!("bincode codec error: {other}"),
        ),
    }
}
