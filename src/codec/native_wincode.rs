#![forbid(unsafe_code)]
//! Native, schema-specific wincode adapter for typed RAF protocols.
//!
//! A payload is a complete request or reply body. Its variant ID lives in the
//! RAF header. No other codec or wire version is implicitly accepted.

use crate::{ActorError, DecodeCtx, EncodeCtx, ErrorCode};
use bytes::{Bytes, BytesMut};
use wincode::{SchemaRead, SchemaWrite, config::DefaultConfig, io};

/// Validation for one reviewed, finite wincode schema.
///
/// Implementations must charge every variable length to the supplied RAF context
/// and check the available bytes before allowing wincode to allocate. The
/// maximum depth must include all containers and their nested fields. Recursive
/// types, actor handles, and containers of zero-width elements are outside this
/// schema profile. A wincode derive alone cannot establish these properties.
pub trait WincodePayload: SchemaWrite<DefaultConfig, Src = Self> + Sized {
    /// Inbound schema. Its layout must match the outbound schema exactly.
    type View<'de>: SchemaRead<'de, DefaultConfig, Dst = Self::View<'de>>;

    /// Turn a decoded view into an owned message, optionally sharing frame storage.
    fn from_view(view: Self::View<'_>, ctx: &DecodeCtx<'_>) -> Self;

    /// Maximum nesting depth of this schema.
    const DEPTH: u8;

    /// Validate outbound collection sizes before reserving frame space.
    fn check_encode(&self, ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError>;

    /// Validate inbound length prefixes and their byte ranges before decoding.
    fn check_decode(body: &[u8], ctx: &mut DecodeCtx<'_>) -> Result<(), ActorError>;
}

macro_rules! scalar_payload {
    ($($ty:ty),+) => {$(
        impl WincodePayload for $ty {
            type View<'de> = Self;
            const DEPTH: u8 = 0;
            fn from_view(view: Self, _: &DecodeCtx<'_>) -> Self { view }
            fn check_encode(&self, _: &mut EncodeCtx<'_>) -> Result<(), ActorError> { Ok(()) }
            fn check_decode(_: &[u8], _: &mut DecodeCtx<'_>) -> Result<(), ActorError> { Ok(()) }
        }
    )+};
}

scalar_payload!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    u128,
    i8,
    i16,
    i32,
    i64,
    i128,
    f32,
    f64
);

macro_rules! collection_payload {
    ($($ty:ty => $width:expr),+) => {$(
        impl WincodePayload for $ty {
            type View<'de> = Self;
            const DEPTH: u8 = 1;
            fn from_view(view: Self, _: &DecodeCtx<'_>) -> Self { view }
            fn check_encode(&self, ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
                ctx.consume_collection_elements(self.len())
            }
            fn check_decode(mut body: &[u8], ctx: &mut DecodeCtx<'_>) -> Result<(), ActorError> {
                WincodeCodec::check_collection(&mut body, $width, ctx)
            }
        }
    )+};
}

collection_payload!(
    String => 1, Vec<u8> => 1, Vec<u16> => 2, Vec<u32> => 4, Vec<u64> => 8, Vec<u128> => 16,
    Vec<i8> => 1, Vec<i16> => 2, Vec<i32> => 4, Vec<i64> => 8, Vec<i128> => 16,
    Vec<f32> => 4, Vec<f64> => 8
);

impl WincodePayload for Bytes {
    type View<'de> = &'de [u8];
    const DEPTH: u8 = 1;
    fn from_view(view: &[u8], ctx: &DecodeCtx<'_>) -> Self {
        ctx.slice_or_copy(view)
    }
    fn check_encode(&self, ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
        ctx.consume_collection_elements(self.len())
    }
    fn check_decode(mut body: &[u8], ctx: &mut DecodeCtx<'_>) -> Result<(), ActorError> {
        WincodeCodec::check_collection(&mut body, 1, ctx)
    }
}

/// Direct frame adapter for a native `codec = "wincode"` protocol.
pub struct WincodeCodec;

impl WincodeCodec {
    /// Validate and skip a default-format length-prefixed collection of fixed-width
    /// elements during schema preflight. Width is the wire width, excluding padding.
    #[inline]
    pub fn check_collection(
        src: &mut &[u8],
        width: usize,
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<(), ActorError> {
        let mut rest = *src;
        let count = usize::try_from(super::wire_buf::get_u64_le(&mut rest)?)
            .map_err(|_| ActorError::new(ErrorCode::CollectionTooLarge))?;
        ctx.check_collection_len(count, rest.len(), width)?;
        let bytes = count
            .checked_mul(width)
            .ok_or_else(|| ActorError::new(ErrorCode::CollectionTooLarge))?;
        super::wire_buf::take_slice(&mut rest, bytes)?;
        *src = rest;
        Ok(())
    }

    /// Append one body and roll back partial output on error or unwind.
    #[inline]
    pub fn encode<T: WincodePayload>(
        value: &T,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        ctx.check_fixed_depth(T::DEPTH)?;
        value.check_encode(ctx)?;
        let size = wincode::serialized_size(value).map_err(codec_error)?;
        let size = usize::try_from(size).map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        ctx.check_and_reserve(dst, size)?;
        let mut writer = FrameWriter {
            start: dst.len(),
            remaining: size,
            dst,
            committed: false,
        };
        wincode::serialize_into(&mut writer, value).map_err(codec_error)?;
        if writer.remaining != 0 {
            return Err(ActorError::new(ErrorCode::SerializationFailed));
        }
        writer.committed = true;
        Ok(())
    }

    /// Consume exactly one complete body. On failure the input cursor stays put.
    #[inline]
    pub fn decode<T: WincodePayload>(
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<T, ActorError> {
        if src.len() > ctx.max_frame_bytes() {
            return Err(ActorError::new(ErrorCode::FrameTooLarge));
        }
        ctx.check_fixed_depth(T::DEPTH)?;
        T::check_decode(src, ctx)?;
        let view = wincode::deserialize_exact::<T::View<'_>>(src).map_err(codec_error)?;
        let value = T::from_view(view, ctx);
        *src = &[];
        Ok(value)
    }
}

#[cold]
fn codec_error(error: impl std::fmt::Display) -> ActorError {
    ActorError::with_message(ErrorCode::SerializationFailed, error.to_string())
}

// Avoid a staging Vec and avoid zero-filling a large destination before copying.
struct FrameWriter<'a> {
    start: usize,
    remaining: usize,
    dst: &'a mut BytesMut,
    committed: bool,
}

impl io::Writer for FrameWriter<'_> {
    #[inline]
    fn write(&mut self, bytes: &[u8]) -> io::WriteResult<()> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or(io::WriteError::WriteSizeLimit(bytes.len()))?;
        self.dst.extend_from_slice(bytes);
        Ok(())
    }
}

impl Drop for FrameWriter<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.dst.truncate(self.start);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;
    use wincode::io::Writer;

    #[test]
    fn partial_writes_restore_the_frame_prefix_on_error_and_unwind() {
        let mut dst = BytesMut::from(&b"prefix"[..]);
        for panic_after_write in [false, true] {
            let result = catch_unwind(AssertUnwindSafe(|| {
                let mut writer = FrameWriter {
                    start: dst.len(),
                    remaining: 4,
                    dst: &mut dst,
                    committed: false,
                };
                writer.write(b"ab").unwrap();
                if panic_after_write {
                    panic!("simulate a schema panic");
                }
                writer.write(b"cde")
            }));
            if panic_after_write {
                assert!(result.is_err());
            } else {
                assert!(matches!(
                    result.unwrap(),
                    Err(io::WriteError::WriteSizeLimit(3))
                ));
            }
            assert_eq!(&dst[..], b"prefix");
        }
    }
}
