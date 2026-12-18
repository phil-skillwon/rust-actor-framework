#![forbid(unsafe_code)]
//! Experimental, schema-specific wincode adapter for RAF manual protocols.
//!
//! A payload is a complete request or reply body. Its variant ID lives in the
//! RAF header. No other codec or wire version is implicitly accepted.

use bytes::BytesMut;
use raf::{ActorError, DecodeCtx, EncodeCtx, ErrorCode};
use wincode::{SchemaRead, SchemaWrite, config::DefaultConfig, io};

/// Validation for one reviewed, finite wincode schema.
///
/// Implementations must charge every variable length to the supplied RAF context
/// and check the available bytes before allowing wincode to allocate. The
/// maximum depth must include all containers and their nested fields. Recursive
/// types, actor handles, and containers of zero-width elements are outside the
/// experiment. A wincode derive alone cannot establish these properties.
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

/// Direct frame adapter for an explicitly selected manual protocol.
pub struct WincodeCodec;

impl WincodeCodec {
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
