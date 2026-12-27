//! Compact little-endian wire [`FrameHeader`], 17 [`FrameKind`] opcodes (plus
//! `0xFF ReservedRouted`), in-place `BytesMut` frame serialization via
//! `skip_header` + `backpatch_header`, and progressive-growth / auto-shrinking
//! bounded streaming [`FrameDecoder`].

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::codec::{DecodeCtx, EncodeCtx, WireDecode, WireEncode, wire_buf};
use crate::constants::{
    DEFAULT_MAX_FRAME_SIZE, HARD_MAX_FRAME_SIZE, MAX_HANDSHAKE_FRAME_SIZE, WIRE_PROTOCOL_VERSION,
};
use crate::error::{ActorError, ErrorCode, ExitReason, RequestError};
use crate::id::{
    ActorAddr, ActorId, ApplicationId, CodecId, ExportGeneration, InstanceNonce, NodeId,
    ProtocolId, ProtocolVersion, VariantId,
};
use crate::mailbox::Priority;
use crate::remote::AdvertisedEndpoint;
use crate::request::MessageId;

/// Fixed 8-byte wire frame header prefix length.
pub const FRAME_HEADER_LEN: usize = 8;

/// High-byte magic marker distinguishing RAF wire frames (`0xAF`).
pub const FRAME_MAGIC_HIGH: u8 = 0xAF;

/// Combined 16-bit `magic_and_wire_version` field for v1 (`0xAF01`).
pub const FRAME_MAGIC_AND_VERSION_V1: u16 =
    ((FRAME_MAGIC_HIGH as u16) << 8) | (WIRE_PROTOCOL_VERSION & 0x00FF);

/// Compact initial streaming read buffer capacity (`2 KiB`, `S3P-12`) reducing
/// idle per-connection RSS while growing progressively up to `64 KiB` chunks.
const INITIAL_DECODER_CAP: usize = 2 * 1024;

/// Fixed 23-byte `RoutedFrame` header length following the outer 8-byte `FrameHeader` (`S59`).
pub const ROUTED_ENVELOPE_HEADER_LEN: usize = 23;

/// Maximum progressive chunk read per `read_buf` syscall (64 KiB) so untrusted
/// `payload_len` headers NEVER trigger multi-megabyte upfront allocations.
const PROGRESSIVE_READ_CHUNK: usize = 64 * 1024;

/// Default capacity threshold above which an emptied decoder buffer is shrunk
/// back to its initial 8 KiB capacity after consuming a large frame (256 KiB).
pub const DEFAULT_DECODER_SHRINK_THRESHOLD: usize = 256 * 1024;

/// Bit flags packed into [`FrameHeader::flags`].
pub mod frame_flags {
    /// Message / response carries [`crate::Priority::High`].
    pub const URGENT: u8 = 1 << 0;
    /// One-way message originated via multicast fan-out (carries `broadcaster: ActorAddr`).
    pub const MULTICAST: u8 = 1 << 1;
    /// Frame carries an explicit `source_actor: ActorId` (`0` = anonymous `None`).
    pub const HAS_SENDER: u8 = 1 << 2;
    /// One-way frame carries an explicit `source_node: NodeId` (set when a relay
    /// such as `BroadcastActor` forwards a message whose original sender lives on
    /// a third node different from the direct transport peer).
    pub const HAS_SOURCE_NODE: u8 = 1 << 3;
    /// `LinkRemove` revokes both the peer's inbound half AND any active peer
    /// outbound half (`R3-BUG-05`), distinguishing symmetric `unlink` from
    /// 1-direction `cancel_my_outbound` cleanup.
    pub const LINK_REVOKE_BOTH: u8 = 1 << 4;
    /// `LinkExited` carries an optional trailing `export_gen: u32` (set on
    /// `ActorUnpublished` revocations so clients discard stale unpublish
    /// notifications for a superseded `ExportGeneration`, `W2-B9`).
    pub const LINK_HAS_EXPORT_GEN: u8 = 1 << 5;
    /// `LinkEstablish`, `LinkRemove`, and `LinkExited` carry an optional
    /// trailing monotonic per-edge sender `link_seq: u64` (`W2R9-B2`) so
    /// cross-socket same-session reordering between a draining socket and a
    /// promoted socket never resurrects zombie links, drops `Exit` signals, or
    /// revokes newer links.
    pub const LINK_HAS_SEQ: u8 = 1 << 6;
    /// `ProxyWatch` and `ProxyUnwatch` carry an optional trailing monotonic
    /// client `watch_seq: u64` (`W2R9-B4`) so routed and direct watcher
    /// subscriptions remain strictly monotonic across any hop's same-session
    /// dedup or TLS upgrade.
    pub const WATCH_HAS_SEQ: u8 = 1 << 7;
}

/// Wire protocol frame opcodes (17 active kinds + `0xFF ReservedRouted`, SPEC §12.2 / Q76).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[repr(u8)]
pub enum FrameKind {
    ServerHandshake = 0x01,
    ClientHandshake = 0x02,
    OneWay = 0x03,
    Request = 0x04,
    ResponseOk = 0x05,
    ResponseErr = 0x06,
    Ping = 0x07,
    Pong = 0x08,
    ProxyWatch = 0x09,
    ProxyUnwatch = 0x0A,
    ProxyDown = 0x0B,
    ActorUnpublished = 0x0C,
    LinkEstablish = 0x0D,
    LinkRemove = 0x0E,
    LinkExited = 0x0F,
    KillActor = 0x10,
    CancelSpawn = 0x11,
    /// Reserved opcode for future indirect multi-hop routing extensions.
    ReservedRouted = 0xFF,
}

impl FrameKind {
    /// Decodes a raw wire byte into a [`FrameKind`].
    pub const fn from_u8(raw: u8) -> Result<Self, u8> {
        match raw {
            0x01 => Ok(Self::ServerHandshake),
            0x02 => Ok(Self::ClientHandshake),
            0x03 => Ok(Self::OneWay),
            0x04 => Ok(Self::Request),
            0x05 => Ok(Self::ResponseOk),
            0x06 => Ok(Self::ResponseErr),
            0x07 => Ok(Self::Ping),
            0x08 => Ok(Self::Pong),
            0x09 => Ok(Self::ProxyWatch),
            0x0A => Ok(Self::ProxyUnwatch),
            0x0B => Ok(Self::ProxyDown),
            0x0C => Ok(Self::ActorUnpublished),
            0x0D => Ok(Self::LinkEstablish),
            0x0E => Ok(Self::LinkRemove),
            0x0F => Ok(Self::LinkExited),
            0x10 => Ok(Self::KillActor),
            0x11 => Ok(Self::CancelSpawn),
            0xFF => Ok(Self::ReservedRouted),
            other => Err(other),
        }
    }

    /// Returns `true` if this frame is a handshake control frame subject to the
    /// tighter `64 KiB` [`MAX_HANDSHAKE_FRAME_SIZE`] limit.
    #[inline]
    pub const fn is_handshake(self) -> bool {
        matches!(self, Self::ServerHandshake | Self::ClientHandshake)
    }

    /// Returns `true` if this frame belongs on the dedicated non-blocking
    /// control/response writer lane (everything except `OneWay`, `Request`, and
    /// outer `ReservedRouted` envelopes, whose inner `FrameKind` determines the
    /// actual lane — `REM-B14`).
    #[inline]
    pub const fn is_control_or_response(self) -> bool {
        !matches!(self, Self::OneWay | Self::Request | Self::ReservedRouted)
    }
}

/// Fixed 8-byte compact little-endian wire frame header.
///
/// Layout:
/// - `[0..2]`: `magic_and_wire_version: u16` (`0xAF01` for v1)
/// - `[2]`: `kind: u8` (`FrameKind`)
/// - `[3]`: `flags: u8` (`frame_flags::*`)
/// - `[4..8]`: `payload_len: u32` (body length immediately following these 8 bytes)
///
/// # Examples
///
/// ```
/// use raf::remote::frame::{FRAME_HEADER_LEN, FrameHeader, FrameKind};
///
/// let hdr = FrameHeader::new(FrameKind::Ping, 0, 8);
/// let raw = hdr.to_bytes();
/// let decoded = FrameHeader::decode_and_validate(&raw, 64 * 1024)?;
/// assert_eq!(decoded, hdr);
/// assert_eq!(decoded.total_frame_len(), FRAME_HEADER_LEN + 8);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FrameHeader {
    pub wire_version: u16,
    pub kind: FrameKind,
    pub flags: u8,
    pub payload_len: u32,
}

impl FrameHeader {
    /// Creates a v1 [`FrameHeader`] with the given kind, flags, and payload length.
    #[inline]
    pub const fn new(kind: FrameKind, flags: u8, payload_len: u32) -> Self {
        Self {
            wire_version: WIRE_PROTOCOL_VERSION,
            kind,
            flags,
            payload_len,
        }
    }

    /// Encodes this header into an exact 8-byte little-endian array.
    #[inline]
    pub const fn to_bytes(self) -> [u8; FRAME_HEADER_LEN] {
        let magic_ver = ((FRAME_MAGIC_HIGH as u16) << 8) | (self.wire_version & 0x00FF);
        let mv = magic_ver.to_le_bytes();
        let pl = self.payload_len.to_le_bytes();
        [
            mv[0],
            mv[1],
            self.kind as u8,
            self.flags,
            pl[0],
            pl[1],
            pl[2],
            pl[3],
        ]
    }

    /// Decodes and validates an 8-byte wire frame header against `max_frame_size`.
    pub fn decode_and_validate(
        bytes: &[u8; FRAME_HEADER_LEN],
        max_frame_size: usize,
    ) -> Result<Self, ActorError> {
        let magic_ver = u16::from_le_bytes([bytes[0], bytes[1]]);
        let magic = (magic_ver >> 8) as u8;
        let wire_version = magic_ver & 0x00FF;
        if magic != FRAME_MAGIC_HIGH {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                format!("invalid RAF wire magic byte: 0x{magic:02X}"),
            ));
        }
        if wire_version != WIRE_PROTOCOL_VERSION {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "unsupported RAF wire protocol version {wire_version} (expected {WIRE_PROTOCOL_VERSION})"
                ),
            ));
        }

        let kind = FrameKind::from_u8(bytes[2]).map_err(|raw| {
            ActorError::with_message(
                ErrorCode::SerializationFailed,
                format!("unknown RAF FrameKind opcode: 0x{raw:02X}"),
            )
        })?;

        let flags = bytes[3];
        let payload_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        let Some(total_len) = FRAME_HEADER_LEN.checked_add(payload_len as usize) else {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!("{kind:?} frame payload_len {payload_len} overflows usize"),
            ));
        };

        let effective_limit = if kind.is_handshake() {
            MAX_HANDSHAKE_FRAME_SIZE.min(max_frame_size)
        } else {
            max_frame_size.min(HARD_MAX_FRAME_SIZE)
        };

        if total_len > effective_limit {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!("{kind:?} frame total size {total_len} exceeds limit {effective_limit}"),
            ));
        }

        Ok(Self {
            wire_version,
            kind,
            flags,
            payload_len,
        })
    }

    /// Returns the total wire frame size (`8 + payload_len`), checked against
    /// `usize` overflow (relevant on 32-bit targets for unvalidated headers).
    #[inline]
    pub const fn checked_total_frame_len(self) -> Option<usize> {
        FRAME_HEADER_LEN.checked_add(self.payload_len as usize)
    }

    /// Returns the total wire frame size (`8 + payload_len`), saturating on
    /// `usize` overflow instead of wrapping.
    #[inline]
    pub const fn total_frame_len(self) -> usize {
        FRAME_HEADER_LEN.saturating_add(self.payload_len as usize)
    }

    /// Extracts [`Priority`] from `flags`.
    #[inline]
    pub const fn priority(self) -> Priority {
        if (self.flags & frame_flags::URGENT) != 0 {
            Priority::High
        } else {
            Priority::Normal
        }
    }
}

// ── Structured Wire Frame Payloads (All 17 Active FrameKinds) ────────────────

/// Shared payload carried by both `ServerHandshake` and `ClientHandshake`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct HandshakeFrame {
    pub wire_version: u16,
    pub application_id: ApplicationId,
    pub node_id: NodeId,
    pub instance_nonce: InstanceNonce,
    pub attempt_id: u64,
    pub advertised_endpoint: Option<AdvertisedEndpoint>,
}

/// Payload carried by `FrameKind::OneWay`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct OneWayFrame {
    pub source_actor: Option<ActorId>,
    /// Original sender's `NodeId` when different from the direct transport peer
    /// (e.g. 3-node `BroadcastActor` multicast relay). `None` on the common
    /// 2-node direct path (0 wire overhead).
    pub source_node: Option<NodeId>,
    pub dest_actor: ActorId,
    pub export_gen: ExportGeneration,
    pub protocol_id: ProtocolId,
    pub protocol_version: ProtocolVersion,
    pub codec_id: CodecId,
    pub variant_id: VariantId,
    pub priority: Priority,
    pub broadcaster: Option<ActorAddr>,
    pub payload: Bytes,
}

/// Payload carried by `FrameKind::Request`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RequestFrame {
    pub source_actor: Option<ActorId>,
    pub dest_actor: ActorId,
    pub export_gen: ExportGeneration,
    pub protocol_id: ProtocolId,
    pub protocol_version: ProtocolVersion,
    pub codec_id: CodecId,
    pub variant_id: VariantId,
    pub message_id: MessageId,
    pub priority: Priority,
    pub payload: Bytes,
}

/// Payload carried by `FrameKind::ResponseOk`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ResponseOkFrame {
    pub source_actor: Option<ActorId>,
    pub dest_actor: ActorId,
    pub message_id: MessageId,
    pub priority: Priority,
    pub payload: Bytes,
}

/// Payload carried by `FrameKind::ResponseErr`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ResponseErrFrame {
    pub source_actor: Option<ActorId>,
    pub dest_actor: ActorId,
    pub message_id: MessageId,
    pub priority: Priority,
    pub error: RequestError,
}

/// Payload carried by `FrameKind::ReservedRouted (0xFF)` for opt-in multi-hop
/// indirect relay routing (`S59`).
///
/// Wire layout immediately following the outer 8-byte [`FrameHeader`]:
/// `[1B flags=0][8B origin_node: u64 LE][8B final_node: u64 LE][1B hop_ttl: u8]`
/// `[1B inner_kind: u8][4B inner_len: u32 LE][inner_payload: bytes]`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RoutedFrame {
    pub origin_node: NodeId,
    pub final_node: NodeId,
    pub hop_ttl: u8,
    pub inner_kind: FrameKind,
    pub inner_flags: u8,
    pub inner_payload: Bytes,
}

impl RoutedFrame {
    /// Extracts [`Priority`] from `inner_flags`.
    #[inline]
    pub const fn priority(&self) -> Priority {
        if (self.inner_flags & frame_flags::URGENT) != 0 {
            Priority::High
        } else {
            Priority::Normal
        }
    }

    /// Decodes the encapsulated inner [`WireFrame`] at the final destination
    /// (or when a relay bounces an undeliverable `Request` frame).
    pub fn decode_inner(&self, ctx: &mut DecodeCtx<'_>) -> Result<WireFrame, ActorError> {
        if self.inner_kind == FrameKind::ReservedRouted
            || self.inner_kind.is_handshake()
            || matches!(self.inner_kind, FrameKind::Ping | FrameKind::Pong)
        {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!("forbidden routed inner FrameKind {:?}", self.inner_kind),
            ));
        }
        let inner_len = u32::try_from(self.inner_payload.len())
            .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let inner_hdr = FrameHeader::new(self.inner_kind, self.inner_flags, inner_len);
        let _ = FrameHeader::decode_and_validate(
            &inner_hdr.to_bytes(),
            ctx.system().config().max_frame_size,
        )?;
        let raw = RawFrame {
            header: inner_hdr,
            body: self.inner_payload.clone(),
        };
        WireFrame::decode_raw(raw, ctx)
    }
}

/// Complete typed representation of all 17 RAF wire protocol frames plus
/// opt-in `0xFF` [`WireFrame::Routed`] (`S59`).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum WireFrame {
    ServerHandshake(HandshakeFrame),
    ClientHandshake(HandshakeFrame),
    OneWay(OneWayFrame),
    Request(RequestFrame),
    ResponseOk(ResponseOkFrame),
    ResponseErr(ResponseErrFrame),
    Ping {
        seq: u64,
    },
    Pong {
        seq: u64,
    },
    ProxyWatch {
        target: ActorId,
        export_gen: ExportGeneration,
        /// Optional monotonic client watch sequence (`frame_flags::WATCH_HAS_SEQ`, `W2R9-B4`).
        watch_seq: Option<u64>,
    },
    ProxyUnwatch {
        target: ActorId,
        export_gen: ExportGeneration,
        /// Optional monotonic client watch sequence (`frame_flags::WATCH_HAS_SEQ`, `W2R9-B4`).
        watch_seq: Option<u64>,
    },
    ProxyDown {
        source: ActorId,
        export_gen: ExportGeneration,
        reason: ExitReason,
    },
    ActorUnpublished {
        source: ActorId,
        export_gen: ExportGeneration,
    },
    LinkEstablish {
        local_actor: ActorId,
        target_exported: ActorId,
        export_gen: ExportGeneration,
        /// Optional monotonic per-edge sender sequence (`frame_flags::LINK_HAS_SEQ`, `W2R9-B2`).
        link_seq: Option<u64>,
    },
    LinkRemove {
        local_actor: ActorId,
        target_exported: ActorId,
        revoke_both: bool,
        /// Optional monotonic per-edge sender sequence (`frame_flags::LINK_HAS_SEQ`, `W2R9-B2`).
        link_seq: Option<u64>,
    },
    LinkExited {
        source_actor: ActorId,
        target_actor: ActorId,
        reason: ExitReason,
        /// Optional `ExportGeneration` carried on `ActorUnpublished` revocations
        /// (encoded iff `frame_flags::LINK_HAS_EXPORT_GEN` is set, `W2-B9`).
        export_gen: Option<ExportGeneration>,
        /// Optional monotonic per-edge sender sequence (`frame_flags::LINK_HAS_SEQ`, `W2R9-B2`).
        link_seq: Option<u64>,
    },
    KillActor {
        target_exported: ActorId,
        export_gen: ExportGeneration,
    },
    CancelSpawn {
        spawn_id: u64,
    },
    Routed(RoutedFrame),
}

impl WireFrame {
    /// Returns the [`FrameKind`] opcode of this frame.
    #[inline]
    pub const fn kind(&self) -> FrameKind {
        match self {
            Self::ServerHandshake(_) => FrameKind::ServerHandshake,
            Self::ClientHandshake(_) => FrameKind::ClientHandshake,
            Self::OneWay(_) => FrameKind::OneWay,
            Self::Request(_) => FrameKind::Request,
            Self::ResponseOk(_) => FrameKind::ResponseOk,
            Self::ResponseErr(_) => FrameKind::ResponseErr,
            Self::Ping { .. } => FrameKind::Ping,
            Self::Pong { .. } => FrameKind::Pong,
            Self::ProxyWatch { .. } => FrameKind::ProxyWatch,
            Self::ProxyUnwatch { .. } => FrameKind::ProxyUnwatch,
            Self::ProxyDown { .. } => FrameKind::ProxyDown,
            Self::ActorUnpublished { .. } => FrameKind::ActorUnpublished,
            Self::LinkEstablish { .. } => FrameKind::LinkEstablish,
            Self::LinkRemove { .. } => FrameKind::LinkRemove,
            Self::LinkExited { .. } => FrameKind::LinkExited,
            Self::KillActor { .. } => FrameKind::KillActor,
            Self::CancelSpawn { .. } => FrameKind::CancelSpawn,
            Self::Routed(_) => FrameKind::ReservedRouted,
        }
    }

    /// Encodes `self` directly into `dst` in place using `skip_header` +
    /// `backpatch_header` with zero intermediate frame allocation.
    pub fn encode_into(
        &self,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        let flags = self.compute_flags();
        encode_frame_in_place(dst, self.kind(), flags, ctx, |dst, ctx| {
            self.encode_body(dst, ctx)
        })
    }

    /// Single-buffer zero-payload-copy `OneWay` wire encoder: writes the frame
    /// header and metadata directly into `dst`, invokes `encode_payload` directly
    /// into `dst`, and backpatches `variant_id` + 8-byte `FrameHeader` in place.
    #[allow(dead_code, clippy::too_many_arguments)]
    pub(crate) fn encode_one_way_in_place<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        source_actor: Option<ActorId>,
        source_node: Option<NodeId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        priority: Priority,
        broadcaster: Option<ActorAddr>,
        encode_payload: F,
    ) -> Result<(), ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>,
    {
        Self::encode_one_way_inner(
            dst,
            ctx,
            false,
            source_actor,
            source_node,
            dest_actor,
            export_gen,
            protocol_id,
            protocol_version,
            codec_id,
            priority,
            broadcaster,
            encode_payload,
        )
        .map(|_| ())
    }

    /// Segmented-capable `OneWay` wire encoder returning `Ok(Some(tail))` when
    /// a trailing `>= 16 KiB` [`Bytes`] field was detached zero-copy from `dst`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_one_way_segmented_in_place<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        source_actor: Option<ActorId>,
        source_node: Option<NodeId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        priority: Priority,
        broadcaster: Option<ActorAddr>,
        encode_payload: F,
    ) -> Result<Option<Bytes>, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>,
    {
        Self::encode_one_way_inner(
            dst,
            ctx,
            true,
            source_actor,
            source_node,
            dest_actor,
            export_gen,
            protocol_id,
            protocol_version,
            codec_id,
            priority,
            broadcaster,
            encode_payload,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_one_way_inner<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        allow_detached_tail: bool,
        source_actor: Option<ActorId>,
        source_node: Option<NodeId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        priority: Priority,
        broadcaster: Option<ActorAddr>,
        encode_payload: F,
    ) -> Result<Option<Bytes>, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>,
    {
        let mut flags = 0u8;
        if priority.is_high() {
            flags |= frame_flags::URGENT;
        }
        if broadcaster.is_some() {
            flags |= frame_flags::MULTICAST;
        }
        let eff_source_node = if source_actor.is_some() {
            flags |= frame_flags::HAS_SENDER;
            if source_node.is_some() {
                flags |= frame_flags::HAS_SOURCE_NODE;
            }
            source_node
        } else {
            None
        };
        encode_frame_segmented_in_place(
            dst,
            FrameKind::OneWay,
            flags,
            ctx,
            allow_detached_tail,
            |dst, ctx| {
                let fixed_hdr_len = if eff_source_node.is_some() { 46 } else { 38 };
                let variant_pos = wire_buf::write_fixed_with(dst, fixed_hdr_len, |w| {
                    w.put_u64_le(source_actor.map_or(0, ActorId::as_u64));
                    if let Some(sn) = eff_source_node {
                        w.put_u64_le(sn.as_u64());
                    }
                    w.put_u64_le(dest_actor.as_u64());
                    w.put_u32_le(export_gen.as_u32());
                    w.put_u64_le(protocol_id.as_u64());
                    w.put_u32_le(protocol_version.as_u32());
                    w.put_u16_le(codec_id.as_u16());
                    let vpos_rel = w.written();
                    w.put_u32_le(0);
                    vpos_rel
                });
                let variant_abs = dst.len() - (fixed_hdr_len - variant_pos);
                if let Some(bc) = broadcaster {
                    bc.wire_encode(dst, ctx)?;
                }
                let variant_id = encode_payload(dst, ctx)?;
                dst[variant_abs..variant_abs + 4]
                    .copy_from_slice(&variant_id.as_u32().to_le_bytes());
                Ok(())
            },
        )
    }

    /// Encodes `[8 B FrameHeader][OneWay metadata header][optional inline_bytes]`
    /// in a single exact-capacity pass without `FrameEncodeGuard` or backpatching
    /// (`S3P-10`, `MC-P1`, `MC-P2`), setting `FrameHeader::payload_len` to cover
    /// the metadata prefix plus `total_payload_len` (`inline_bytes.len() + detached_len`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_one_way_preencoded(
        max_frame_size: usize,
        source_actor: Option<ActorId>,
        source_node: Option<NodeId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        priority: Priority,
        broadcaster: Option<ActorAddr>,
        variant_id: VariantId,
        total_payload_len: usize,
        inline_bytes: &[u8],
    ) -> Result<Bytes, ActorError> {
        let mut flags = 0u8;
        if priority.is_high() {
            flags |= frame_flags::URGENT;
        }
        if broadcaster.is_some() {
            flags |= frame_flags::MULTICAST;
        }
        let eff_source_node = if source_actor.is_some() {
            flags |= frame_flags::HAS_SENDER;
            if source_node.is_some() {
                flags |= frame_flags::HAS_SOURCE_NODE;
            }
            source_node
        } else {
            None
        };
        let fixed_hdr_len = if eff_source_node.is_some() { 46 } else { 38 };
        let bc_len = if broadcaster.is_some() { 16 } else { 0 };
        let meta_len: usize = fixed_hdr_len + bc_len;
        let body_len = meta_len
            .checked_add(total_payload_len)
            .ok_or_else(|| ActorError::new(ErrorCode::FrameTooLarge))?;
        let total_len = FRAME_HEADER_LEN
            .checked_add(body_len)
            .ok_or_else(|| ActorError::new(ErrorCode::FrameTooLarge))?;
        let effective_limit = max_frame_size.min(HARD_MAX_FRAME_SIZE);
        if total_len > effective_limit {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!("encoded OneWay frame size {total_len} exceeds limit {effective_limit}"),
            ));
        }
        let body_len_u32 =
            u32::try_from(body_len).map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let exact_buf_len = FRAME_HEADER_LEN + meta_len + inline_bytes.len();
        let mut dst = BytesMut::with_capacity(exact_buf_len);
        let hdr = FrameHeader::new(FrameKind::OneWay, flags, body_len_u32);
        wire_buf::write_fixed_with(&mut dst, exact_buf_len, |w| {
            w.put_fixed(&hdr.to_bytes());
            w.put_u64_le(source_actor.map_or(0, ActorId::as_u64));
            if let Some(sn) = eff_source_node {
                w.put_u64_le(sn.as_u64());
            }
            w.put_u64_le(dest_actor.as_u64());
            w.put_u32_le(export_gen.as_u32());
            w.put_u64_le(protocol_id.as_u64());
            w.put_u32_le(protocol_version.as_u32());
            w.put_u16_le(codec_id.as_u16());
            w.put_u32_le(variant_id.as_u32());
            if let Some(bc) = broadcaster {
                bc.wire_encode_fixed(w);
            }
            if !inline_bytes.is_empty() {
                w.put_bytes(inline_bytes);
            }
        });
        Ok(dst.freeze())
    }

    /// Encodes `[31 B outer Routed header][inner OneWay metadata header][optional inline_bytes]`
    /// into a single exact-sized `Bytes` buffer, supporting both `< 1 KiB` inline
    /// frames, `>= 1 KiB` segmented contiguous bodies, and zero-copy detached-tail
    /// prefixes (`GP3`, `G4`, `MC-P1`, `MC-P2`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_routed_one_way_preencoded(
        max_frame_size: usize,
        origin_node: NodeId,
        final_node: NodeId,
        hop_ttl: u8,
        source_actor: Option<ActorId>,
        source_node: Option<NodeId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        priority: Priority,
        broadcaster: Option<ActorAddr>,
        variant_id: VariantId,
        total_payload_len: usize,
        inline_bytes: &[u8],
    ) -> Result<Bytes, ActorError> {
        let mut flags = 0u8;
        if priority.is_high() {
            flags |= frame_flags::URGENT;
        }
        if broadcaster.is_some() {
            flags |= frame_flags::MULTICAST;
        }
        let eff_source_node = if source_actor.is_some() {
            flags |= frame_flags::HAS_SENDER;
            if source_node.is_some() {
                flags |= frame_flags::HAS_SOURCE_NODE;
            }
            source_node
        } else {
            None
        };
        let fixed_hdr_len = if eff_source_node.is_some() { 46 } else { 38 };
        let bc_len = if broadcaster.is_some() { 16 } else { 0 };
        let meta_len: usize = fixed_hdr_len + bc_len;
        let inner_body_len = meta_len
            .checked_add(total_payload_len)
            .ok_or_else(|| ActorError::new(ErrorCode::FrameTooLarge))?;
        let outer_hdr = Self::encode_routed_outer_header(
            origin_node,
            final_node,
            hop_ttl,
            FrameKind::OneWay,
            flags,
            inner_body_len,
            max_frame_size,
        )?;
        let exact_buf_len = Self::ROUTED_OUTER_HEADER_LEN + meta_len + inline_bytes.len();
        let mut dst = BytesMut::with_capacity(exact_buf_len);
        wire_buf::write_fixed_with(&mut dst, exact_buf_len, |w| {
            w.put_fixed(&outer_hdr);
            w.put_u64_le(source_actor.map_or(0, ActorId::as_u64));
            if let Some(sn) = eff_source_node {
                w.put_u64_le(sn.as_u64());
            }
            w.put_u64_le(dest_actor.as_u64());
            w.put_u32_le(export_gen.as_u32());
            w.put_u64_le(protocol_id.as_u64());
            w.put_u32_le(protocol_version.as_u32());
            w.put_u16_le(codec_id.as_u16());
            w.put_u32_le(variant_id.as_u32());
            if let Some(bc) = broadcaster {
                bc.wire_encode_fixed(w);
            }
            if !inline_bytes.is_empty() {
                w.put_bytes(inline_bytes);
            }
        });
        Ok(dst.freeze())
    }

    /// Reconstructs and decodes an inner [`WireFrame`] encapsulated inside a
    /// [`RoutedFrame`] (`S59`), zero-copy slicing `routed.inner_payload`.
    /// Decodes the inner frame wrapped inside a `FrameKind::ReservedRouted` (`0xFF`)
    /// envelope, enforcing `max_frame_size` and rejecting nested routed frames.
    pub fn decode_routed_inner(
        routed: RoutedFrame,
        ctx: &mut DecodeCtx<'_>,
        max_frame_size: usize,
    ) -> Result<Self, ActorError> {
        if routed.inner_kind == FrameKind::ReservedRouted
            || routed.inner_kind.is_handshake()
            || matches!(routed.inner_kind, FrameKind::Ping | FrameKind::Pong)
        {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "forbidden inner frame kind {:?} in RoutedFrame",
                    routed.inner_kind
                ),
            ));
        }
        let payload_len = u32::try_from(routed.inner_payload.len())
            .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let hdr = FrameHeader::new(routed.inner_kind, routed.inner_flags, payload_len);
        let _ = FrameHeader::decode_and_validate(&hdr.to_bytes(), max_frame_size)?;
        Self::decode_raw(
            RawFrame {
                header: hdr,
                body: routed.inner_payload,
            },
            ctx,
        )
    }

    /// Peeks the `(source_actor, dest_actor, message_id, priority)` metadata of an
    /// inner `FrameKind::Request` payload inside a `RoutedFrame` so intermediate
    /// relays can bounce `ResponseErr(NoRouteToReceivingNode / WriteQueueFull)`
    /// back to `origin_node` without decoding user protocol payloads (`S59`).
    pub(crate) fn peek_routed_request_bounce_meta(
        routed: &RoutedFrame,
    ) -> Option<(Option<ActorId>, ActorId, MessageId, Priority)> {
        if routed.inner_kind != FrameKind::Request || routed.inner_payload.len() < 46 {
            return None;
        }
        let b = &routed.inner_payload;
        let has_sender = (routed.inner_flags & frame_flags::HAS_SENDER) != 0;
        let raw_src = u64::from_le_bytes(b[0..8].try_into().ok()?);
        let source_actor = if has_sender && raw_src != 0 {
            Some(ActorId::new(raw_src))
        } else {
            None
        };
        let dest_actor = ActorId::new(u64::from_le_bytes(b[8..16].try_into().ok()?));
        let msg_id_raw = u64::from_le_bytes(b[38..46].try_into().ok()?);
        if msg_id_raw == 0 {
            return None;
        }
        let prio = if (routed.inner_flags & frame_flags::URGENT) != 0 {
            Priority::High
        } else {
            Priority::Normal
        };
        Some((
            source_actor,
            dest_actor,
            MessageId::from_raw(msg_id_raw),
            prio,
        ))
    }

    /// Single-buffer zero-payload-copy `Request` wire encoder.
    #[allow(dead_code, clippy::too_many_arguments)]
    pub(crate) fn encode_request_in_place<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        source_actor: Option<ActorId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        message_id: MessageId,
        priority: Priority,
        encode_payload: F,
    ) -> Result<(), ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>,
    {
        Self::encode_request_inner(
            dst,
            ctx,
            false,
            source_actor,
            dest_actor,
            export_gen,
            protocol_id,
            protocol_version,
            codec_id,
            message_id,
            priority,
            encode_payload,
        )
        .map(|_| ())
    }

    /// Segmented-capable `Request` wire encoder returning `Ok(Some(tail))` when
    /// a trailing `>= 16 KiB` [`Bytes`] field was detached zero-copy from `dst`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_request_segmented_in_place<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        source_actor: Option<ActorId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        message_id: MessageId,
        priority: Priority,
        encode_payload: F,
    ) -> Result<Option<Bytes>, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>,
    {
        Self::encode_request_inner(
            dst,
            ctx,
            true,
            source_actor,
            dest_actor,
            export_gen,
            protocol_id,
            protocol_version,
            codec_id,
            message_id,
            priority,
            encode_payload,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_request_inner<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        allow_detached_tail: bool,
        source_actor: Option<ActorId>,
        dest_actor: ActorId,
        export_gen: ExportGeneration,
        protocol_id: ProtocolId,
        protocol_version: ProtocolVersion,
        codec_id: CodecId,
        message_id: MessageId,
        priority: Priority,
        encode_payload: F,
    ) -> Result<Option<Bytes>, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>,
    {
        let mut flags = 0u8;
        if priority.is_high() {
            flags |= frame_flags::URGENT;
        }
        if source_actor.is_some() {
            flags |= frame_flags::HAS_SENDER;
        }
        encode_frame_segmented_in_place(
            dst,
            FrameKind::Request,
            flags,
            ctx,
            allow_detached_tail,
            |dst, ctx| {
                let hdr_start = dst.len();
                wire_buf::write_fixed_with(dst, 46, |w| {
                    w.put_u64_le(source_actor.map_or(0, ActorId::as_u64));
                    w.put_u64_le(dest_actor.as_u64());
                    w.put_u32_le(export_gen.as_u32());
                    w.put_u64_le(protocol_id.as_u64());
                    w.put_u32_le(protocol_version.as_u32());
                    w.put_u16_le(codec_id.as_u16());
                    w.put_u32_le(0);
                    w.put_u64_le(message_id.as_raw());
                });
                let variant_pos = hdr_start + 34;
                let variant_id = encode_payload(dst, ctx)?;
                dst[variant_pos..variant_pos + 4]
                    .copy_from_slice(&variant_id.as_u32().to_le_bytes());
                Ok(())
            },
        )
    }

    /// Single-buffer zero-payload-copy `ResponseOk` wire encoder.
    #[allow(dead_code, clippy::too_many_arguments)]
    pub(crate) fn encode_response_ok_in_place<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        source_actor: Option<ActorId>,
        dest_actor: ActorId,
        message_id: MessageId,
        priority: Priority,
        encode_payload: F,
    ) -> Result<(), ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>,
    {
        Self::encode_response_ok_inner(
            dst,
            ctx,
            false,
            source_actor,
            dest_actor,
            message_id,
            priority,
            encode_payload,
        )
        .map(|_| ())
    }

    /// Segmented-capable `ResponseOk` wire encoder returning `Ok(Some(tail))`
    /// when a trailing `>= 16 KiB` [`Bytes`] reply field was detached zero-copy.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_response_ok_segmented_in_place<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        source_actor: Option<ActorId>,
        dest_actor: ActorId,
        message_id: MessageId,
        priority: Priority,
        encode_payload: F,
    ) -> Result<Option<Bytes>, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>,
    {
        Self::encode_response_ok_inner(
            dst,
            ctx,
            true,
            source_actor,
            dest_actor,
            message_id,
            priority,
            encode_payload,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_response_ok_inner<F>(
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
        allow_detached_tail: bool,
        source_actor: Option<ActorId>,
        dest_actor: ActorId,
        message_id: MessageId,
        priority: Priority,
        encode_payload: F,
    ) -> Result<Option<Bytes>, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>,
    {
        let mut flags = 0u8;
        if priority.is_high() {
            flags |= frame_flags::URGENT;
        }
        if source_actor.is_some() {
            flags |= frame_flags::HAS_SENDER;
        }
        encode_frame_segmented_in_place(
            dst,
            FrameKind::ResponseOk,
            flags,
            ctx,
            allow_detached_tail,
            |dst, ctx| {
                wire_buf::write_fixed_with(dst, 24, |w| {
                    w.put_u64_le(source_actor.map_or(0, ActorId::as_u64));
                    w.put_u64_le(dest_actor.as_u64());
                    w.put_u64_le(message_id.as_raw());
                });
                encode_payload(dst, ctx)
            },
        )
    }

    const fn compute_flags(&self) -> u8 {
        match self {
            Self::OneWay(f) => {
                let mut fl = 0u8;
                if f.priority.is_high() {
                    fl |= frame_flags::URGENT;
                }
                if f.broadcaster.is_some() {
                    fl |= frame_flags::MULTICAST;
                }
                if f.source_actor.is_some() {
                    fl |= frame_flags::HAS_SENDER;
                    if f.source_node.is_some() {
                        fl |= frame_flags::HAS_SOURCE_NODE;
                    }
                }
                fl
            }
            Self::Request(f) => {
                let mut fl = 0u8;
                if f.priority.is_high() {
                    fl |= frame_flags::URGENT;
                }
                if f.source_actor.is_some() {
                    fl |= frame_flags::HAS_SENDER;
                }
                fl
            }
            Self::ResponseOk(f) => {
                let mut fl = 0u8;
                if f.priority.is_high() {
                    fl |= frame_flags::URGENT;
                }
                if f.source_actor.is_some() {
                    fl |= frame_flags::HAS_SENDER;
                }
                fl
            }
            Self::ResponseErr(f) => {
                let mut fl = 0u8;
                if f.priority.is_high() {
                    fl |= frame_flags::URGENT;
                }
                if f.source_actor.is_some() {
                    fl |= frame_flags::HAS_SENDER;
                }
                fl
            }
            Self::ProxyWatch { watch_seq, .. } | Self::ProxyUnwatch { watch_seq, .. } => {
                if watch_seq.is_some() {
                    frame_flags::WATCH_HAS_SEQ
                } else {
                    0
                }
            }
            Self::LinkEstablish { link_seq, .. } => {
                if link_seq.is_some() {
                    frame_flags::LINK_HAS_SEQ
                } else {
                    0
                }
            }
            Self::LinkRemove {
                revoke_both,
                link_seq,
                ..
            } => {
                let mut fl = 0u8;
                if *revoke_both {
                    fl |= frame_flags::LINK_REVOKE_BOTH;
                }
                if link_seq.is_some() {
                    fl |= frame_flags::LINK_HAS_SEQ;
                }
                fl
            }
            Self::LinkExited {
                export_gen,
                link_seq,
                ..
            } => {
                let mut fl = 0u8;
                if export_gen.is_some() {
                    fl |= frame_flags::LINK_HAS_EXPORT_GEN;
                }
                if link_seq.is_some() {
                    fl |= frame_flags::LINK_HAS_SEQ;
                }
                fl
            }
            Self::Routed(r) => r.inner_flags,
            _ => 0,
        }
    }

    fn encode_body(&self, dst: &mut BytesMut, ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
        match self {
            Self::ServerHandshake(h) | Self::ClientHandshake(h) => {
                wire_buf::write_fixed_with(dst, 34, |w| {
                    w.put_u16_le(h.wire_version);
                    w.put_u64_le(h.application_id.as_u64());
                    w.put_u64_le(h.node_id.as_u64());
                    w.put_u64_le(h.instance_nonce.as_u64());
                    w.put_u64_le(h.attempt_id);
                });
                h.advertised_endpoint.wire_encode(dst, ctx)?;
            }
            Self::OneWay(f) => {
                let has_sn = f.source_actor.is_some() && f.source_node.is_some();
                let fixed_hdr_len = if has_sn { 46 } else { 38 };
                wire_buf::write_fixed_with(dst, fixed_hdr_len, |w| {
                    w.put_u64_le(f.source_actor.map_or(0, ActorId::as_u64));
                    if has_sn && let Some(sn) = f.source_node {
                        w.put_u64_le(sn.as_u64());
                    }
                    w.put_u64_le(f.dest_actor.as_u64());
                    w.put_u32_le(f.export_gen.as_u32());
                    w.put_u64_le(f.protocol_id.as_u64());
                    w.put_u32_le(f.protocol_version.as_u32());
                    w.put_u16_le(f.codec_id.as_u16());
                    w.put_u32_le(f.variant_id.as_u32());
                });
                if let Some(bc) = f.broadcaster {
                    bc.wire_encode(dst, ctx)?;
                }
                ctx.check_additional_budget(dst, f.payload.len())?;
                wire_buf::put_bytes(dst, &f.payload);
            }
            Self::Request(f) => {
                wire_buf::write_fixed_with(dst, 46, |w| {
                    w.put_u64_le(f.source_actor.map_or(0, ActorId::as_u64));
                    w.put_u64_le(f.dest_actor.as_u64());
                    w.put_u32_le(f.export_gen.as_u32());
                    w.put_u64_le(f.protocol_id.as_u64());
                    w.put_u32_le(f.protocol_version.as_u32());
                    w.put_u16_le(f.codec_id.as_u16());
                    w.put_u32_le(f.variant_id.as_u32());
                    w.put_u64_le(f.message_id.as_raw());
                });
                ctx.check_additional_budget(dst, f.payload.len())?;
                wire_buf::put_bytes(dst, &f.payload);
            }
            Self::ResponseOk(f) => {
                wire_buf::write_fixed_with(dst, 24, |w| {
                    w.put_u64_le(f.source_actor.map_or(0, ActorId::as_u64));
                    w.put_u64_le(f.dest_actor.as_u64());
                    w.put_u64_le(f.message_id.as_raw());
                });
                ctx.check_additional_budget(dst, f.payload.len())?;
                wire_buf::put_bytes(dst, &f.payload);
            }
            Self::ResponseErr(f) => {
                wire_buf::write_fixed_with(dst, 24, |w| {
                    w.put_u64_le(f.source_actor.map_or(0, ActorId::as_u64));
                    w.put_u64_le(f.dest_actor.as_u64());
                    w.put_u64_le(f.message_id.as_raw());
                });
                f.error.wire_encode(dst, ctx)?;
            }
            Self::Ping { seq } | Self::Pong { seq } => {
                wire_buf::put_u64_le(dst, *seq);
            }
            Self::ProxyWatch {
                target,
                export_gen,
                watch_seq,
            }
            | Self::ProxyUnwatch {
                target,
                export_gen,
                watch_seq,
            } => {
                if let Some(seq) = watch_seq {
                    wire_buf::write_fixed_with(dst, 20, |w| {
                        w.put_u64_le(target.as_u64());
                        w.put_u32_le(export_gen.as_u32());
                        w.put_u64_le(*seq);
                    });
                } else {
                    wire_buf::write_fixed_with(dst, 12, |w| {
                        w.put_u64_le(target.as_u64());
                        w.put_u32_le(export_gen.as_u32());
                    });
                }
            }
            Self::ProxyDown {
                source,
                export_gen,
                reason,
            } => {
                wire_buf::write_fixed_with(dst, 12, |w| {
                    w.put_u64_le(source.as_u64());
                    w.put_u32_le(export_gen.as_u32());
                });
                reason.wire_encode(dst, ctx)?;
            }
            Self::ActorUnpublished { source, export_gen } => {
                wire_buf::write_fixed_with(dst, 12, |w| {
                    w.put_u64_le(source.as_u64());
                    w.put_u32_le(export_gen.as_u32());
                });
            }
            Self::LinkEstablish {
                local_actor,
                target_exported,
                export_gen,
                link_seq,
            } => {
                if let Some(seq) = link_seq {
                    wire_buf::write_fixed_with(dst, 28, |w| {
                        w.put_u64_le(local_actor.as_u64());
                        w.put_u64_le(target_exported.as_u64());
                        w.put_u32_le(export_gen.as_u32());
                        w.put_u64_le(*seq);
                    });
                } else {
                    wire_buf::write_fixed_with(dst, 20, |w| {
                        w.put_u64_le(local_actor.as_u64());
                        w.put_u64_le(target_exported.as_u64());
                        w.put_u32_le(export_gen.as_u32());
                    });
                }
            }
            Self::LinkRemove {
                local_actor,
                target_exported,
                link_seq,
                ..
            } => {
                if let Some(seq) = link_seq {
                    wire_buf::write_fixed_with(dst, 24, |w| {
                        w.put_u64_le(local_actor.as_u64());
                        w.put_u64_le(target_exported.as_u64());
                        w.put_u64_le(*seq);
                    });
                } else {
                    wire_buf::write_fixed_with(dst, 16, |w| {
                        w.put_u64_le(local_actor.as_u64());
                        w.put_u64_le(target_exported.as_u64());
                    });
                }
            }
            Self::LinkExited {
                source_actor,
                target_actor,
                reason,
                export_gen,
                link_seq,
            } => {
                wire_buf::write_fixed_with(dst, 16, |w| {
                    w.put_u64_le(source_actor.as_u64());
                    w.put_u64_le(target_actor.as_u64());
                });
                reason.wire_encode(dst, ctx)?;
                if let Some(eg) = export_gen {
                    ctx.check_additional_budget(dst, 4)?;
                    wire_buf::put_u32_le(dst, eg.as_u32());
                }
                if let Some(seq) = link_seq {
                    ctx.check_additional_budget(dst, 8)?;
                    wire_buf::put_u64_le(dst, *seq);
                }
            }
            Self::KillActor {
                target_exported,
                export_gen,
            } => {
                wire_buf::write_fixed_with(dst, 12, |w| {
                    w.put_u64_le(target_exported.as_u64());
                    w.put_u32_le(export_gen.as_u32());
                });
            }
            Self::CancelSpawn { spawn_id } => {
                wire_buf::put_u64_le(dst, *spawn_id);
            }
            Self::Routed(r) => {
                if r.origin_node == NodeId::INVALID || r.final_node == NodeId::INVALID {
                    return Err(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        "RoutedFrame origin_node and final_node must not be NodeId::INVALID",
                    ));
                }
                if r.inner_kind == FrameKind::ReservedRouted
                    || r.inner_kind.is_handshake()
                    || matches!(r.inner_kind, FrameKind::Ping | FrameKind::Pong)
                {
                    return Err(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        "cannot encapsulate handshake, ping/pong, or nested ReservedRouted inside 0xFF",
                    ));
                }
                if !(1..=8).contains(&r.hop_ttl) {
                    return Err(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        format!("RoutedFrame hop_ttl {} out of valid range 1..=8", r.hop_ttl),
                    ));
                }
                let inner_len = u32::try_from(r.inner_payload.len())
                    .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
                ctx.check_additional_budget(
                    dst,
                    ROUTED_ENVELOPE_HEADER_LEN.saturating_add(r.inner_payload.len()),
                )?;
                wire_buf::write_fixed_with(dst, ROUTED_ENVELOPE_HEADER_LEN, |w| {
                    w.put_u8(0);
                    w.put_u64_le(r.origin_node.as_u64());
                    w.put_u64_le(r.final_node.as_u64());
                    w.put_u8(r.hop_ttl);
                    w.put_u8(r.inner_kind as u8);
                    w.put_u32_le(inner_len);
                });
                wire_buf::put_bytes(dst, &r.inner_payload);
            }
        }
        Ok(())
    }

    /// Total outer header length of a `ReservedRouted (0xFF)` wire frame:
    /// `8B FrameHeader + 23B ROUTED_ENVELOPE_HEADER_LEN = 31B` (`R4-PERF-02`).
    pub(crate) const ROUTED_OUTER_HEADER_LEN: usize = FRAME_HEADER_LEN + ROUTED_ENVELOPE_HEADER_LEN;

    /// Encodes ONLY the 31-byte outer `ReservedRouted (0xFF)` header directly
    /// onto the stack (`0` heap allocations, `0` payload copies, `R4-PERF-02`).
    pub(crate) fn encode_routed_outer_header(
        origin_node: NodeId,
        final_node: NodeId,
        hop_ttl: u8,
        inner_kind: FrameKind,
        inner_flags: u8,
        inner_body_len: usize,
        max_frame_size: usize,
    ) -> Result<[u8; Self::ROUTED_OUTER_HEADER_LEN], ActorError> {
        if origin_node == NodeId::INVALID || final_node == NodeId::INVALID {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                "routed origin_node and final_node must not be NodeId::INVALID",
            ));
        }
        if inner_kind == FrameKind::ReservedRouted
            || inner_kind.is_handshake()
            || matches!(inner_kind, FrameKind::Ping | FrameKind::Pong)
        {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!("cannot route {inner_kind:?} inside ReservedRouted (0xFF)"),
            ));
        }
        if !(1..=8).contains(&hop_ttl) {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!("hop_ttl {hop_ttl} out of valid range 1..=8"),
            ));
        }
        let total_len = Self::ROUTED_OUTER_HEADER_LEN.saturating_add(inner_body_len);
        let effective_limit = max_frame_size.min(HARD_MAX_FRAME_SIZE);
        if total_len > effective_limit {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!("routed frame size {total_len} exceeds limit {effective_limit}"),
            ));
        }
        let inner_len_u32 =
            u32::try_from(inner_body_len).map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let outer_payload_len = u32::try_from(ROUTED_ENVELOPE_HEADER_LEN + inner_body_len)
            .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let outer_hdr = FrameHeader::new(FrameKind::ReservedRouted, inner_flags, outer_payload_len);

        let mut out = [0u8; Self::ROUTED_OUTER_HEADER_LEN];
        out[..FRAME_HEADER_LEN].copy_from_slice(&outer_hdr.to_bytes());
        out[8] = 0; // routed_flags
        out[9..17].copy_from_slice(&origin_node.as_u64().to_le_bytes());
        out[17..25].copy_from_slice(&final_node.as_u64().to_le_bytes());
        out[25] = hop_ttl;
        out[26] = inner_kind as u8;
        out[27..31].copy_from_slice(&inner_len_u32.to_le_bytes());
        Ok(out)
    }

    /// Splits an already-encoded inner wire frame (`[8B FrameHeader][inner_body]`)
    /// into a stack 31-byte outer `ReservedRouted (0xFF)` header and a zero-copy
    /// `Bytes` subslice of `inner_body` (`R4-PERF-02`).
    #[allow(clippy::type_complexity)]
    pub(crate) fn split_encoded_for_routed(
        origin_node: NodeId,
        final_node: NodeId,
        hop_ttl: u8,
        encoded_inner: Bytes,
        max_frame_size: usize,
    ) -> Result<
        (
            FrameKind,
            Priority,
            [u8; Self::ROUTED_OUTER_HEADER_LEN],
            Bytes,
        ),
        (ActorError, Bytes),
    > {
        if encoded_inner.len() < FRAME_HEADER_LEN {
            return Err((
                ActorError::new(ErrorCode::SerializationFailed),
                encoded_inner,
            ));
        }
        let mut hdr_arr = [0u8; FRAME_HEADER_LEN];
        hdr_arr.copy_from_slice(&encoded_inner[..FRAME_HEADER_LEN]);
        let inner_hdr = match FrameHeader::decode_and_validate(&hdr_arr, max_frame_size) {
            Ok(h) => h,
            Err(e) => return Err((e, encoded_inner)),
        };
        let body_len = encoded_inner.len() - FRAME_HEADER_LEN;
        if body_len != inner_hdr.payload_len as usize {
            return Err((
                ActorError::with_message(
                    ErrorCode::SerializationFailed,
                    format!(
                        "split_encoded_for_routed inner payload length mismatch: header={}, actual={body_len}",
                        inner_hdr.payload_len,
                    ),
                ),
                encoded_inner,
            ));
        }
        let outer_hdr = match Self::encode_routed_outer_header(
            origin_node,
            final_node,
            hop_ttl,
            inner_hdr.kind,
            inner_hdr.flags,
            body_len,
            max_frame_size,
        ) {
            Ok(h) => h,
            Err(e) => return Err((e, encoded_inner)),
        };
        let body_slice = encoded_inner.slice(FRAME_HEADER_LEN..);
        Ok((inner_hdr.kind, inner_hdr.priority(), outer_hdr, body_slice))
    }

    /// Wraps an already-encoded segmented inner wire frame
    /// (`header = [8B FrameHeader][inner_body_prefix]`, `tail = detached Bytes`)
    /// into a zero-copy `ReservedRouted (0xFF)` segmented pair
    /// `(routed_header, tail)` without copying `tail` (`W2-P4`).
    #[allow(clippy::type_complexity)]
    pub(crate) fn split_segmented_for_routed(
        origin_node: NodeId,
        final_node: NodeId,
        hop_ttl: u8,
        header: Bytes,
        tail: Bytes,
        max_frame_size: usize,
    ) -> Result<(FrameKind, Priority, Bytes, Bytes), (ActorError, Bytes, Bytes)> {
        if header.len() < FRAME_HEADER_LEN {
            return Err((
                ActorError::new(ErrorCode::SerializationFailed),
                header,
                tail,
            ));
        }
        let mut hdr_arr = [0u8; FRAME_HEADER_LEN];
        hdr_arr.copy_from_slice(&header[..FRAME_HEADER_LEN]);
        let inner_hdr = match FrameHeader::decode_and_validate(&hdr_arr, max_frame_size) {
            Ok(h) => h,
            Err(e) => return Err((e, header, tail)),
        };
        let prefix_len = header.len() - FRAME_HEADER_LEN;
        let Some(body_len) = prefix_len.checked_add(tail.len()) else {
            return Err((ActorError::new(ErrorCode::FrameTooLarge), header, tail));
        };
        if body_len != inner_hdr.payload_len as usize {
            return Err((
                ActorError::with_message(
                    ErrorCode::SerializationFailed,
                    format!(
                        "split_segmented_for_routed inner payload length mismatch: header={}, actual={body_len}",
                        inner_hdr.payload_len,
                    ),
                ),
                header,
                tail,
            ));
        }
        let outer_hdr = match Self::encode_routed_outer_header(
            origin_node,
            final_node,
            hop_ttl,
            inner_hdr.kind,
            inner_hdr.flags,
            body_len,
            max_frame_size,
        ) {
            Ok(h) => h,
            Err(e) => return Err((e, header, tail)),
        };
        let mut routed_hdr = BytesMut::with_capacity(Self::ROUTED_OUTER_HEADER_LEN + prefix_len);
        routed_hdr.extend_from_slice(&outer_hdr);
        routed_hdr.extend_from_slice(&header[FRAME_HEADER_LEN..]);
        Ok((
            inner_hdr.kind,
            inner_hdr.priority(),
            routed_hdr.freeze(),
            tail,
        ))
    }

    /// Returns `true` if `routed` carries a control/response frame OR a
    /// `Request`/`OneWay` targeting reserved local system services
    /// (`REGISTRY_SERV` / `SPAWN_SERV`), so intermediate relays forward it on
    /// the unbounded control lane (`W2-B13`).
    #[inline]
    pub(crate) fn peek_routed_is_control(routed: &RoutedFrame) -> bool {
        if routed.inner_kind.is_control_or_response() {
            return true;
        }
        let b = routed.inner_payload.as_ref();
        let dest_off = match routed.inner_kind {
            FrameKind::Request => 8,
            FrameKind::OneWay => {
                if (routed.inner_flags & frame_flags::HAS_SOURCE_NODE) != 0 {
                    16
                } else {
                    8
                }
            }
            _ => return false,
        };
        if b.len() < dest_off + 8 {
            return false;
        }
        let Ok(raw) = b[dest_off..dest_off + 8].try_into() else {
            return false;
        };
        let dest_actor = ActorId::new(u64::from_le_bytes(raw));
        dest_actor == ActorId::REGISTRY_SERV || dest_actor == ActorId::SPAWN_SERV
    }

    /// Peeks `(source_actor, dest_actor, business_payload_len)` from a final-hop
    /// [`RoutedFrame`] carrying `OneWay` or non-system `Request` (`R4-BUG-07`).
    pub(crate) fn peek_routed_offload_meta(
        routed: &RoutedFrame,
    ) -> Option<(Option<ActorId>, ActorId, usize)> {
        let b = routed.inner_payload.as_ref();
        let has_sender = (routed.inner_flags & frame_flags::HAS_SENDER) != 0;
        match routed.inner_kind {
            FrameKind::OneWay => {
                let has_sn = (routed.inner_flags & frame_flags::HAS_SOURCE_NODE) != 0;
                let fixed_len = if has_sn { 46 } else { 38 };
                let extra_mc = if (routed.inner_flags & frame_flags::MULTICAST) != 0 {
                    16
                } else {
                    0
                };
                if b.len() < fixed_len + extra_mc {
                    return None;
                }
                let raw_src = u64::from_le_bytes(b[0..8].try_into().ok()?);
                let src_actor = (has_sender && raw_src != 0).then(|| ActorId::new(raw_src));
                let dst_off = if has_sn { 16 } else { 8 };
                let dst_actor =
                    ActorId::new(u64::from_le_bytes(b[dst_off..dst_off + 8].try_into().ok()?));
                if dst_actor == ActorId::REGISTRY_SERV || dst_actor == ActorId::SPAWN_SERV {
                    return None;
                }
                // For multicast `OneWay` frames emitted by a remote `BroadcastActor`
                // on `origin_node`, key offload FIFO by `broadcaster.actor_id` so
                // `ProxyDown` / `ActorUnpublished` for that broadcaster drains its
                // in-flight deliveries causally (`REM-B5`).
                let eff_src = if extra_mc == 16 {
                    let bc_node = NodeId::new(u64::from_le_bytes(
                        b[fixed_len..fixed_len + 8].try_into().ok()?,
                    ));
                    let bc_actor = ActorId::new(u64::from_le_bytes(
                        b[fixed_len + 8..fixed_len + 16].try_into().ok()?,
                    ));
                    (bc_node == routed.origin_node
                        && bc_actor != ActorId::INVALID
                        && !bc_actor.is_reserved_system())
                    .then_some(bc_actor)
                    .or(src_actor)
                } else {
                    src_actor
                };
                Some((eff_src, dst_actor, b.len() - fixed_len - extra_mc))
            }
            FrameKind::Request => {
                if b.len() < 46 {
                    return None;
                }
                let raw_src = u64::from_le_bytes(b[0..8].try_into().ok()?);
                let src_actor = (has_sender && raw_src != 0).then(|| ActorId::new(raw_src));
                let dst_actor = ActorId::new(u64::from_le_bytes(b[8..16].try_into().ok()?));
                if dst_actor == ActorId::REGISTRY_SERV || dst_actor == ActorId::SPAWN_SERV {
                    return None;
                }
                Some((src_actor, dst_actor, b.len() - 46))
            }
            _ => None,
        }
    }

    /// Peeks pair-scoped causal-ordering key `(source_actor, dest_actor)` from a
    /// final-hop [`RoutedFrame`] (`ResponseOk`, `ResponseErr`, `Link*`) (`R4-BUG-07`).
    pub(crate) fn peek_routed_causal_pair(
        routed: &RoutedFrame,
    ) -> Option<(Option<ActorId>, ActorId)> {
        let b = routed.inner_payload.as_ref();
        let has_sender = (routed.inner_flags & frame_flags::HAS_SENDER) != 0;
        match routed.inner_kind {
            FrameKind::ResponseOk | FrameKind::ResponseErr if b.len() >= 24 => {
                let raw_src = u64::from_le_bytes(b[0..8].try_into().ok()?);
                let src_actor = (has_sender && raw_src != 0).then(|| ActorId::new(raw_src));
                let dst_actor = ActorId::new(u64::from_le_bytes(b[8..16].try_into().ok()?));
                Some((src_actor, dst_actor))
            }
            FrameKind::LinkExited | FrameKind::LinkRemove if b.len() >= 16 => {
                let src_actor = ActorId::new(u64::from_le_bytes(b[0..8].try_into().ok()?));
                let dst_actor = ActorId::new(u64::from_le_bytes(b[8..16].try_into().ok()?));
                Some((Some(src_actor), dst_actor))
            }
            FrameKind::LinkEstablish if b.len() >= 20 => {
                let src_actor = ActorId::new(u64::from_le_bytes(b[0..8].try_into().ok()?));
                let dst_actor = ActorId::new(u64::from_le_bytes(b[8..16].try_into().ok()?));
                Some((Some(src_actor), dst_actor))
            }
            _ => None,
        }
    }

    /// Peeks actor-scoped causal-drain target from a final-hop [`RoutedFrame`]:
    /// `Ok(remote_source)` for `ProxyDown`/`ActorUnpublished`, or
    /// `Err(local_target)` for `KillActor` (`R4-BUG-07`).
    pub(crate) fn peek_routed_causal_actor_drain(
        routed: &RoutedFrame,
    ) -> Option<Result<ActorId, ActorId>> {
        let b = routed.inner_payload.as_ref();
        if b.len() < 12 {
            return None;
        }
        let id = ActorId::new(u64::from_le_bytes(b[0..8].try_into().ok()?));
        match routed.inner_kind {
            FrameKind::ProxyDown | FrameKind::ActorUnpublished => Some(Ok(id)),
            FrameKind::KillActor => Some(Err(id)),
            _ => None,
        }
    }

    /// Wraps an already-encoded inner wire frame (`[8B FrameHeader][inner_body]`)
    /// into a `FrameKind::ReservedRouted (0xFF)` wire buffer (`S59`).
    pub fn wrap_encoded_routed(
        origin_node: NodeId,
        final_node: NodeId,
        hop_ttl: u8,
        encoded_inner: &[u8],
        max_frame_size: usize,
    ) -> Result<(FrameKind, Priority, Bytes), ActorError> {
        if origin_node == NodeId::INVALID || final_node == NodeId::INVALID {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                "wrap_encoded_routed origin_node and final_node must not be NodeId::INVALID",
            ));
        }
        if encoded_inner.len() < FRAME_HEADER_LEN {
            return Err(ActorError::new(ErrorCode::SerializationFailed));
        }
        let mut hdr_arr = [0u8; FRAME_HEADER_LEN];
        hdr_arr.copy_from_slice(&encoded_inner[..FRAME_HEADER_LEN]);
        let inner_hdr = FrameHeader::decode_and_validate(&hdr_arr, max_frame_size)?;
        if encoded_inner.len() - FRAME_HEADER_LEN != inner_hdr.payload_len as usize {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                format!(
                    "wrap_encoded_routed inner payload length mismatch: header={}, actual={}",
                    inner_hdr.payload_len,
                    encoded_inner.len() - FRAME_HEADER_LEN
                ),
            ));
        }
        if inner_hdr.kind == FrameKind::ReservedRouted
            || inner_hdr.kind.is_handshake()
            || matches!(inner_hdr.kind, FrameKind::Ping | FrameKind::Pong)
        {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "cannot route {:?} inside ReservedRouted (0xFF)",
                    inner_hdr.kind
                ),
            ));
        }
        if !(1..=8).contains(&hop_ttl) {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!("hop_ttl {hop_ttl} out of valid range 1..=8"),
            ));
        }
        let inner_body = &encoded_inner[FRAME_HEADER_LEN..];
        let total_len = FRAME_HEADER_LEN
            .saturating_add(ROUTED_ENVELOPE_HEADER_LEN)
            .saturating_add(inner_body.len());
        let effective_limit = max_frame_size.min(HARD_MAX_FRAME_SIZE);
        if total_len > effective_limit {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!("routed frame size {total_len} exceeds limit {effective_limit}"),
            ));
        }
        let inner_len_u32 = u32::try_from(inner_body.len())
            .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let outer_payload_len = u32::try_from(ROUTED_ENVELOPE_HEADER_LEN + inner_body.len())
            .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
        let outer_hdr = FrameHeader::new(
            FrameKind::ReservedRouted,
            inner_hdr.flags,
            outer_payload_len,
        );
        let mut out = BytesMut::with_capacity(total_len);
        out.extend_from_slice(&outer_hdr.to_bytes());
        wire_buf::write_fixed_with(&mut out, ROUTED_ENVELOPE_HEADER_LEN, |w| {
            w.put_u8(0);
            w.put_u64_le(origin_node.as_u64());
            w.put_u64_le(final_node.as_u64());
            w.put_u8(hop_ttl);
            w.put_u8(inner_hdr.kind as u8);
            w.put_u32_le(inner_len_u32);
        });
        out.extend_from_slice(inner_body);
        Ok((inner_hdr.kind, inner_hdr.priority(), out.freeze()))
    }

    /// Decodes a [`RawFrame`] (produced by [`FrameDecoder`]) into a typed [`WireFrame`],
    /// slicing business payloads zero-copy from `raw.body`.
    pub fn decode_raw(raw: RawFrame, ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
        let header = raw.header;
        let body_bytes = raw.body;
        let total_body_len = body_bytes.len();
        let mut src: &[u8] = &body_bytes;

        let slice_remaining_zero_copy = |remaining: &[u8]| -> Bytes {
            let consumed = total_body_len - remaining.len();
            body_bytes.slice(consumed..)
        };

        let frame = match header.kind {
            FrameKind::ServerHandshake | FrameKind::ClientHandshake => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 34)?;
                let h = HandshakeFrame {
                    wire_version: r.get_u16_le(),
                    application_id: ApplicationId::new(r.get_u64_le()),
                    node_id: NodeId::new(r.get_u64_le()),
                    instance_nonce: InstanceNonce::new(r.get_u64_le()),
                    attempt_id: r.get_u64_le(),
                    advertised_endpoint: Option::<AdvertisedEndpoint>::wire_decode(&mut src, ctx)?,
                };
                ensure_no_trailing_bytes(src, header.kind)?;
                if header.kind == FrameKind::ServerHandshake {
                    Self::ServerHandshake(h)
                } else {
                    Self::ClientHandshake(h)
                }
            }
            FrameKind::OneWay => {
                let has_sn = (header.flags & frame_flags::HAS_SOURCE_NODE) != 0;
                let fixed_len = if has_sn { 46 } else { 38 };
                let mut r = wire_buf::FixedBufReader::take(&mut src, fixed_len)?;
                let raw_src = r.get_u64_le();
                let source_actor = if (header.flags & frame_flags::HAS_SENDER) != 0 && raw_src != 0
                {
                    Some(ActorId::new(raw_src))
                } else {
                    None
                };
                let source_node = if has_sn {
                    let raw_node = r.get_u64_le();
                    source_actor.map(|_| NodeId::new(raw_node))
                } else {
                    None
                };
                let dest_actor = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                let protocol_id = ProtocolId::new(r.get_u64_le());
                let protocol_version = ProtocolVersion::new(r.get_u32_le());
                let codec_id = CodecId::new(r.get_u16_le());
                let variant_id = VariantId::new(r.get_u32_le());
                let broadcaster = if (header.flags & frame_flags::MULTICAST) != 0 {
                    Some(ActorAddr::wire_decode(&mut src, ctx)?)
                } else {
                    None
                };
                let payload = slice_remaining_zero_copy(src);
                Self::OneWay(OneWayFrame {
                    source_actor,
                    source_node,
                    dest_actor,
                    export_gen,
                    protocol_id,
                    protocol_version,
                    codec_id,
                    variant_id,
                    priority: header.priority(),
                    broadcaster,
                    payload,
                })
            }
            FrameKind::Request => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 46)?;
                let raw_src = r.get_u64_le();
                let source_actor = if (header.flags & frame_flags::HAS_SENDER) != 0 && raw_src != 0
                {
                    Some(ActorId::new(raw_src))
                } else {
                    None
                };
                let dest_actor = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                let protocol_id = ProtocolId::new(r.get_u64_le());
                let protocol_version = ProtocolVersion::new(r.get_u32_le());
                let codec_id = CodecId::new(r.get_u16_le());
                let variant_id = VariantId::new(r.get_u32_le());
                let message_id = MessageId::from_raw(r.get_u64_le());
                let payload = slice_remaining_zero_copy(src);
                Self::Request(RequestFrame {
                    source_actor,
                    dest_actor,
                    export_gen,
                    protocol_id,
                    protocol_version,
                    codec_id,
                    variant_id,
                    message_id,
                    priority: header.priority(),
                    payload,
                })
            }
            FrameKind::ResponseOk => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 24)?;
                let raw_src = r.get_u64_le();
                let source_actor = if (header.flags & frame_flags::HAS_SENDER) != 0 && raw_src != 0
                {
                    Some(ActorId::new(raw_src))
                } else {
                    None
                };
                let dest_actor = ActorId::new(r.get_u64_le());
                let message_id = MessageId::from_raw(r.get_u64_le());
                let payload = slice_remaining_zero_copy(src);
                Self::ResponseOk(ResponseOkFrame {
                    source_actor,
                    dest_actor,
                    message_id,
                    priority: header.priority(),
                    payload,
                })
            }
            FrameKind::ResponseErr => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 24)?;
                let raw_src = r.get_u64_le();
                let source_actor = if (header.flags & frame_flags::HAS_SENDER) != 0 && raw_src != 0
                {
                    Some(ActorId::new(raw_src))
                } else {
                    None
                };
                let dest_actor = ActorId::new(r.get_u64_le());
                let message_id = MessageId::from_raw(r.get_u64_le());
                let error = RequestError::wire_decode(&mut src, ctx)?;
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::ResponseErr(ResponseErrFrame {
                    source_actor,
                    dest_actor,
                    message_id,
                    priority: header.priority(),
                    error,
                })
            }
            FrameKind::Ping => {
                let seq = wire_buf::get_u64_le(&mut src)?;
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::Ping { seq }
            }
            FrameKind::Pong => {
                let seq = wire_buf::get_u64_le(&mut src)?;
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::Pong { seq }
            }
            FrameKind::ProxyWatch => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 12)?;
                let target = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                let watch_seq = if (header.flags & frame_flags::WATCH_HAS_SEQ) != 0 {
                    Some(wire_buf::get_u64_le(&mut src)?)
                } else {
                    None
                };
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::ProxyWatch {
                    target,
                    export_gen,
                    watch_seq,
                }
            }
            FrameKind::ProxyUnwatch => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 12)?;
                let target = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                let watch_seq = if (header.flags & frame_flags::WATCH_HAS_SEQ) != 0 {
                    Some(wire_buf::get_u64_le(&mut src)?)
                } else {
                    None
                };
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::ProxyUnwatch {
                    target,
                    export_gen,
                    watch_seq,
                }
            }
            FrameKind::ProxyDown => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 12)?;
                let source = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                let reason = ExitReason::wire_decode(&mut src, ctx)?;
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::ProxyDown {
                    source,
                    export_gen,
                    reason,
                }
            }
            FrameKind::ActorUnpublished => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 12)?;
                let source = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::ActorUnpublished { source, export_gen }
            }
            FrameKind::LinkEstablish => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 20)?;
                let local_actor = ActorId::new(r.get_u64_le());
                let target_exported = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                let link_seq = if (header.flags & frame_flags::LINK_HAS_SEQ) != 0 {
                    Some(wire_buf::get_u64_le(&mut src)?)
                } else {
                    None
                };
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::LinkEstablish {
                    local_actor,
                    target_exported,
                    export_gen,
                    link_seq,
                }
            }
            FrameKind::LinkRemove => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 16)?;
                let local_actor = ActorId::new(r.get_u64_le());
                let target_exported = ActorId::new(r.get_u64_le());
                let link_seq = if (header.flags & frame_flags::LINK_HAS_SEQ) != 0 {
                    Some(wire_buf::get_u64_le(&mut src)?)
                } else {
                    None
                };
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::LinkRemove {
                    local_actor,
                    target_exported,
                    revoke_both: (header.flags & frame_flags::LINK_REVOKE_BOTH) != 0,
                    link_seq,
                }
            }
            FrameKind::LinkExited => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 16)?;
                let source_actor = ActorId::new(r.get_u64_le());
                let target_actor = ActorId::new(r.get_u64_le());
                let reason = ExitReason::wire_decode(&mut src, ctx)?;
                let export_gen = if (header.flags & frame_flags::LINK_HAS_EXPORT_GEN) != 0 {
                    Some(ExportGeneration::new(wire_buf::get_u32_le(&mut src)?))
                } else {
                    None
                };
                let link_seq = if (header.flags & frame_flags::LINK_HAS_SEQ) != 0 {
                    Some(wire_buf::get_u64_le(&mut src)?)
                } else {
                    None
                };
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::LinkExited {
                    source_actor,
                    target_actor,
                    reason,
                    export_gen,
                    link_seq,
                }
            }
            FrameKind::KillActor => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, 12)?;
                let target_exported = ActorId::new(r.get_u64_le());
                let export_gen = ExportGeneration::new(r.get_u32_le());
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::KillActor {
                    target_exported,
                    export_gen,
                }
            }
            FrameKind::CancelSpawn => {
                let spawn_id = wire_buf::get_u64_le(&mut src)?;
                ensure_no_trailing_bytes(src, header.kind)?;
                Self::CancelSpawn { spawn_id }
            }
            FrameKind::ReservedRouted => {
                let mut r = wire_buf::FixedBufReader::take(&mut src, ROUTED_ENVELOPE_HEADER_LEN)?;
                let routed_flags = r.get_u8();
                if routed_flags != 0 {
                    return Err(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        format!("unsupported ReservedRouted flags: 0x{routed_flags:02X}"),
                    ));
                }
                let origin_raw = r.get_u64_le();
                let final_raw = r.get_u64_le();
                if origin_raw == 0 || final_raw == 0 {
                    return Err(ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        "ReservedRouted origin_node / final_node must be non-zero",
                    ));
                }
                let hop_ttl = r.get_u8();
                if !(1..=8).contains(&hop_ttl) {
                    return Err(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        format!("ReservedRouted hop_ttl {hop_ttl} out of valid range 1..=8"),
                    ));
                }
                let raw_inner_kind = r.get_u8();
                let inner_kind = FrameKind::from_u8(raw_inner_kind).map_err(|k| {
                    ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        format!("unknown ReservedRouted inner_kind opcode: 0x{k:02X}"),
                    )
                })?;
                if inner_kind == FrameKind::ReservedRouted
                    || inner_kind.is_handshake()
                    || matches!(inner_kind, FrameKind::Ping | FrameKind::Pong)
                {
                    return Err(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        format!("forbidden ReservedRouted inner_kind: {inner_kind:?}"),
                    ));
                }
                let inner_len = r.get_u32_le() as usize;
                if src.len() != inner_len {
                    return Err(ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        format!(
                            "ReservedRouted inner_len mismatch: declared {inner_len}, remaining {}",
                            src.len()
                        ),
                    ));
                }
                let inner_payload = slice_remaining_zero_copy(src);
                Self::Routed(RoutedFrame {
                    origin_node: NodeId::new(origin_raw),
                    final_node: NodeId::new(final_raw),
                    hop_ttl,
                    inner_kind,
                    inner_flags: header.flags,
                    inner_payload,
                })
            }
        };

        Ok(frame)
    }
}

fn ensure_no_trailing_bytes(remaining: &[u8], kind: FrameKind) -> Result<(), ActorError> {
    if !remaining.is_empty() {
        return Err(ActorError::with_message(
            ErrorCode::SerializationFailed,
            format!(
                "{kind:?} frame has {} unexpected trailing bytes",
                remaining.len()
            ),
        ));
    }
    Ok(())
}

/// Zero-intermediate-copy in-place frame encoder using `wire_buf::skip_header`
/// and `wire_buf::backpatch_header`.
///
/// Rolls back `dst` to its starting length if `encode_body` fails or the
/// resulting frame exceeds the effective size bound (`64 KiB` for handshakes,
/// `ctx.max_frame_bytes()` for all other frames).
pub fn encode_frame_in_place<F>(
    dst: &mut BytesMut,
    kind: FrameKind,
    flags: u8,
    ctx: &mut EncodeCtx<'_>,
    encode_body: F,
) -> Result<(), ActorError>
where
    F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>,
{
    encode_frame_segmented_in_place(dst, kind, flags, ctx, false, encode_body).map(|_| ())
}

pub(crate) fn encode_frame_segmented_in_place<F>(
    dst: &mut BytesMut,
    kind: FrameKind,
    flags: u8,
    ctx: &mut EncodeCtx<'_>,
    allow_detached_tail: bool,
    encode_body: F,
) -> Result<Option<Bytes>, ActorError>
where
    F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>,
{
    struct FrameEncodeGuard<'a> {
        dst: &'a mut BytesMut,
        start: usize,
        committed: bool,
    }
    impl Drop for FrameEncodeGuard<'_> {
        fn drop(&mut self) {
            if !self.committed {
                self.dst.truncate(self.start);
            }
        }
    }

    let reservation = wire_buf::skip_header(dst, FRAME_HEADER_LEN);
    let mut guard = FrameEncodeGuard {
        dst,
        start: reservation.start(),
        committed: false,
    };
    let mut detached = None;
    {
        let mut frame_ctx =
            ctx.for_frame(guard.start, allow_detached_tail.then_some(&mut detached));
        encode_body(guard.dst, &mut frame_ctx)?;
    }

    let payload_len = match &detached {
        Some((tail, end_pos)) => {
            if guard.dst.len() != *end_pos {
                return Err(ActorError::with_message(
                    ErrorCode::SerializationFailed,
                    "unexpected bytes after a detached frame payload",
                ));
            }
            reservation
                .payload_len(guard.dst)
                .checked_add(tail.len())
                .ok_or_else(|| ActorError::new(ErrorCode::FrameTooLarge))?
        }
        None => reservation.payload_len(guard.dst),
    };
    let total_len = FRAME_HEADER_LEN.saturating_add(payload_len);
    let effective_limit = if kind.is_handshake() {
        MAX_HANDSHAKE_FRAME_SIZE.min(ctx.max_frame_bytes())
    } else {
        ctx.max_frame_bytes().min(HARD_MAX_FRAME_SIZE)
    };

    if total_len > effective_limit {
        return Err(ActorError::with_message(
            ErrorCode::FrameTooLarge,
            format!("encoded {kind:?} frame size {total_len} exceeds limit {effective_limit}"),
        ));
    }

    let payload_len_u32 =
        u32::try_from(payload_len).map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
    let header = FrameHeader::new(kind, flags, payload_len_u32);
    wire_buf::backpatch_header(guard.dst, reservation, &header.to_bytes());
    guard.committed = true;
    Ok(detached.map(|(tail, _)| tail))
}

// ── Bounded Progressive-Growth / Auto-Shrinking Streaming FrameDecoder ───────

/// Validated raw wire frame emitted by [`FrameDecoder`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RawFrame {
    pub header: FrameHeader,
    pub body: Bytes,
}

#[derive(Clone, Copy, Debug)]
enum DecoderState {
    WaitingHeader,
    ReadingBody(FrameHeader),
}

/// Bounded streaming wire frame decoder (SPEC §12.2):
/// - Strictly validates the 8-byte [`FrameHeader`] and size ceiling (`64 KiB`
///   handshake / `16 MiB` default / `64 MiB` hard cap) **before** buffering the
///   frame body.
/// - **Never** pre-allocates `payload_len` bytes upfront from untrusted headers;
///   instead grows progressively in `<= 64 KiB` chunks as bytes arrive.
/// - Automatically shrinks/replaces oversized `BytesMut` allocations once a
///   large frame has been consumed and the buffer is empty.
///
/// # Examples
///
/// ```
/// use bytes::BytesMut;
/// use raf::{ActorSystem, ActorSystemConfig};
/// use raf::codec::{DecodeCtx, EncodeCtx};
/// use raf::remote::frame::{FrameDecoder, WireFrame};
///
/// let sys = ActorSystem::new(ActorSystemConfig {
///     worker_threads: Some(1),
///     ..Default::default()
/// })?;
///
/// let mut wire = BytesMut::new();
/// let mut enc = EncodeCtx::new(&sys);
/// WireFrame::Ping { seq: 7 }.encode_into(&mut wire, &mut enc)?;
///
/// let mut decoder = FrameDecoder::new(64 * 1024);
/// decoder.push_bytes(&wire);
/// let raw = decoder.try_decode_next()?.expect("complete Ping frame");
/// let mut dec = DecodeCtx::new(&sys);
/// assert_eq!(WireFrame::decode_raw(raw, &mut dec)?, WireFrame::Ping { seq: 7 });
///
/// sys.shutdown_blocking()?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct FrameDecoder {
    buf: BytesMut,
    state: DecoderState,
    /// Tracks whether `buf`'s underlying backing allocation ever grew beyond
    /// `INITIAL_DECODER_CAP` since the last reset to a fresh `2 KiB` slab.
    /// Packed alongside `active_read_cap: u32` so `FrameDecoder` remains
    /// exactly 64 bytes (one cache line) on 64-bit targets while `can_shrink_on_idle`
    /// and `shrink_if_idle()` reliably detach oversized `KIND_ARC` slabs even
    /// when `split_to` exhausted tail capacity to `<= INITIAL_DECODER_CAP` or
    /// `buf` is non-unique (`W1R4-B1`).
    backing_oversized: bool,
    /// Adaptive read chunk size while `WaitingHeader` (`INITIAL_DECODER_CAP`..=`PROGRESSIVE_READ_CHUNK`):
    /// preserves 2 KiB idle RSS while doubling up to 64 KiB on back-to-back full
    /// reads to eliminate 32x syscall amplification on pipelined links (`G17-PERF-03`).
    active_read_cap: u32,
    max_frame_size: usize,
    shrink_threshold: usize,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<FrameDecoder>() == 64);

impl FrameDecoder {
    /// Creates a new `FrameDecoder` with `max_frame_size` (clamped to
    /// `HARD_MAX_FRAME_SIZE`) and default auto-shrink threshold (`256 KiB`).
    pub fn new(max_frame_size: usize) -> Self {
        Self::with_shrink_threshold(
            max_frame_size.clamp(FRAME_HEADER_LEN, HARD_MAX_FRAME_SIZE),
            DEFAULT_DECODER_SHRINK_THRESHOLD,
        )
    }

    /// Creates a new `FrameDecoder` with an explicit shrink threshold.
    pub fn with_shrink_threshold(max_frame_size: usize, shrink_threshold: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(INITIAL_DECODER_CAP),
            state: DecoderState::WaitingHeader,
            backing_oversized: false,
            active_read_cap: INITIAL_DECODER_CAP as u32,
            max_frame_size: max_frame_size.clamp(FRAME_HEADER_LEN, HARD_MAX_FRAME_SIZE),
            shrink_threshold: shrink_threshold.max(INITIAL_DECODER_CAP),
        }
    }

    /// Updates `max_frame_size` (e.g. from the 64 KiB handshake ceiling to the
    /// configured post-handshake limit) without discarding already-buffered bytes.
    #[inline]
    pub fn set_max_frame_size(&mut self, max_frame_size: usize) {
        self.max_frame_size = max_frame_size.clamp(FRAME_HEADER_LEN, HARD_MAX_FRAME_SIZE);
    }

    /// Returns the current allocated capacity of the internal `BytesMut`
    /// (useful for verifying progressive growth and post-large-frame shrinking).
    #[inline]
    pub fn buffer_capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Returns the number of unread buffered bytes currently held.
    #[inline]
    pub fn buffered_len(&self) -> usize {
        self.buf.len()
    }

    /// Appends received network bytes into the decoder's buffer.
    #[inline]
    pub fn push_bytes(&mut self, chunk: &[u8]) {
        self.buf.extend_from_slice(chunk);
        if self.buf.capacity() > INITIAL_DECODER_CAP {
            self.backing_oversized = true;
        }
    }

    /// Attempts to extract the next complete, validated [`RawFrame`] from the
    /// buffered bytes without blocking.
    ///
    /// Returns:
    /// - `Ok(Some(frame))`: a full frame was extracted and its header validated.
    /// - `Ok(None)`: more bytes are needed.
    /// - `Err(err)`: protocol/size violation (`FrameTooLarge`, `ProtocolMismatch`,
    ///   `SerializationFailed`); the connection must be closed immediately.
    pub fn try_decode_next(&mut self) -> Result<Option<RawFrame>, ActorError> {
        loop {
            match self.state {
                DecoderState::WaitingHeader => {
                    if self.buf.len() < FRAME_HEADER_LEN {
                        return Ok(None);
                    }
                    let mut hdr_bytes = [0u8; FRAME_HEADER_LEN];
                    hdr_bytes.copy_from_slice(&self.buf[..FRAME_HEADER_LEN]);
                    let header = FrameHeader::decode_and_validate(&hdr_bytes, self.max_frame_size)?;
                    self.state = DecoderState::ReadingBody(header);
                }
                DecoderState::ReadingBody(header) => {
                    let total_len = header.total_frame_len();
                    if self.buf.len() < total_len {
                        return Ok(None);
                    }
                    if self.buf.capacity() > INITIAL_DECODER_CAP {
                        self.backing_oversized = true;
                    }
                    let frame_bytes = self.buf.split_to(total_len).freeze();
                    self.state = DecoderState::WaitingHeader;
                    // Also detach if `total_len` itself exceeded `shrink_threshold`,
                    // because `split_to` reduces remaining `self.buf.capacity()` while
                    // keeping the backing `BytesMut` allocation alive for reclamation on
                    // the next `reserve()`!
                    self.maybe_shrink_buffer(total_len);
                    return Ok(Some(RawFrame {
                        header,
                        body: frame_bytes.slice(FRAME_HEADER_LEN..),
                    }));
                }
            }
        }
    }

    /// Reads progressively from an async byte stream `reader` until the next
    /// complete [`RawFrame`] arrives, EOF occurs, or a frame violation is detected.
    ///
    /// Clean EOF (or partial truncated frame at abrupt peer disconnect) returns
    /// `Ok(None)` per SPEC §12.2: incomplete trailing frames are discarded.
    pub async fn read_next_frame<R>(
        &mut self,
        reader: &mut R,
    ) -> Result<Option<RawFrame>, ActorError>
    where
        R: AsyncRead + Unpin,
    {
        self.read_next_frame_with_progress(reader, || {}).await
    }

    /// Like [`Self::read_next_frame`], additionally invoking `on_progress()`
    /// whenever a non-zero body chunk is read after a valid [`FrameHeader`]
    /// has been parsed. This prevents large valid frames (16–64 MiB) transferred
    /// over slower links from triggering false idle `ConnectionTimeout`s while
    /// still letting incomplete/invalid-header slowloris peers time out.
    pub async fn read_next_frame_with_progress<R, F>(
        &mut self,
        reader: &mut R,
        mut on_progress: F,
    ) -> Result<Option<RawFrame>, ActorError>
    where
        R: AsyncRead + Unpin,
        F: FnMut(),
    {
        loop {
            if let Some(frame) = self.try_decode_next()? {
                return Ok(Some(frame));
            }

            // Compute a strictly progressive read chunk (NEVER reserving the
            // full untrusted `payload_len` upfront, while scaling `active_read_cap`
            // from `INITIAL_DECODER_CAP` up to `PROGRESSIVE_READ_CHUNK` on
            // back-to-back full reads so pipelined streams drain in O(1) reads, `G17-PERF-03`).
            let active_cap = self.active_read_cap as usize;
            let (desired_cap, min_needed, oversized_total) = match self.state {
                DecoderState::WaitingHeader => (
                    active_cap,
                    FRAME_HEADER_LEN.saturating_sub(self.buf.len()).max(1),
                    None,
                ),
                DecoderState::ReadingBody(hdr) => {
                    let total_len = hdr.total_frame_len();
                    let remaining = total_len.saturating_sub(self.buf.len());
                    if total_len > self.shrink_threshold {
                        // Oversized frame (`REM-B3`): never over-read past the
                        // frame boundary. Prevents 16->32 MiB / 64->128 MiB
                        // doubling on the tail chunk and guarantees `buf` is
                        // empty upon extraction so `maybe_shrink_buffer` always
                        // releases the multi-MiB slab even under pipelining!
                        let cap = remaining.min(PROGRESSIVE_READ_CHUNK);
                        (cap, cap, Some(total_len))
                    } else {
                        let cap = remaining.clamp(active_cap, PROGRESSIVE_READ_CHUNK);
                        (cap, remaining.min(PROGRESSIVE_READ_CHUNK), None)
                    }
                }
            };
            // Rewind an empty `BytesMut` in-place when remaining slab space falls
            // to half the target chunk (reusing healthy `> desired_cap / 2` slabs
            // across multiple small frames without per-frame `try_reclaim` atomic
            // checks, while preventing buffer doubling on burst drain, `REM-P1`).
            if self.buf.is_empty() && self.buf.capacity() <= desired_cap / 2 {
                let _ = self.buf.try_reclaim(desired_cap);
            }
            let can_shrink_on_idle = self.buf.is_empty()
                && matches!(self.state, DecoderState::WaitingHeader)
                && (self.backing_oversized
                    || self.buf.capacity() > INITIAL_DECODER_CAP
                    || active_cap > INITIAL_DECODER_CAP);

            let (n, used_read_cap) = if can_shrink_on_idle {
                // Only reserve up to `desired_cap` when existing remaining slab
                // capacity cannot satisfy > half the target chunk (preserving
                // `2K->4K->...->64K` burst ramp-up without abandoning healthy
                // slabs on hot pipelines, `REM-P1`).
                let probe_cap = if self.buf.capacity() > desired_cap / 2 {
                    desired_cap.min(self.buf.capacity())
                } else {
                    self.buf.reserve(desired_cap);
                    desired_cap
                };
                let first_poll = {
                    let mut limited = reader.take(probe_cap as u64);
                    let mut read_fut = std::pin::pin!(limited.read_buf(&mut self.buf));
                    std::future::poll_fn(|cx| match read_fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(res) => std::task::Poll::Ready(Some(res)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await
                };
                match first_poll {
                    Some(res) => (res, probe_cap),
                    None => {
                        self.shrink_if_idle();
                        let idle_cap = INITIAL_DECODER_CAP.min(self.buf.capacity());
                        let mut idle_limited = reader.take(idle_cap as u64);
                        (idle_limited.read_buf(&mut self.buf).await, idle_cap)
                    }
                }
            } else {
                let spare = self.buf.capacity() - self.buf.len();
                let read_cap = if !self.buf.is_empty() {
                    if spare >= min_needed {
                        desired_cap.min(spare)
                    } else if let Some(total_len) = oversized_total
                        && self.buf.len() >= (total_len / 2).saturating_sub(total_len / 16)
                    {
                        // Once >= ~44% of an oversized frame has been received on
                        // the wire, reserve the exact remaining frame bytes so
                        // `BytesMut` grows via in-place `realloc`/`mremap`
                        // straight to `~total_len` in one step instead of
                        // undershooting and exponentially doubling to `~2x total_len`
                        // on the tail chunk (`REM-B3` / `REM-P1`).
                        self.buf.reserve(total_len.saturating_sub(self.buf.len()));
                        desired_cap
                    } else {
                        self.buf.reserve(desired_cap);
                        desired_cap
                    }
                } else if spare > desired_cap / 2 {
                    desired_cap.min(spare)
                } else {
                    self.buf.reserve(desired_cap);
                    desired_cap
                };
                let mut limited = reader.take(read_cap as u64);
                (limited.read_buf(&mut self.buf).await, read_cap)
            };
            if self.buf.capacity() > INITIAL_DECODER_CAP {
                self.backing_oversized = true;
            }
            let n = n.map_err(|io_err| {
                ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    format!("connection read error: {io_err}"),
                )
            })?;
            if n == 0 {
                // Peer closed stream: discard any incomplete trailing frame cleanly.
                self.buf.clear();
                self.state = DecoderState::WaitingHeader;
                self.shrink_if_idle();
                return Ok(None);
            }
            if n >= used_read_cap {
                self.active_read_cap = self
                    .active_read_cap
                    .saturating_mul(2)
                    .min(PROGRESSIVE_READ_CHUNK as u32);
            } else if n < used_read_cap / 2 && self.active_read_cap > INITIAL_DECODER_CAP as u32 {
                self.active_read_cap = (self.active_read_cap / 2).max(INITIAL_DECODER_CAP as u32);
            }
            // Refresh progress once a valid frame header has been parsed and
            // bytes continue to stream in for its body.
            if let Some(frame) = self.try_decode_next()? {
                on_progress();
                return Ok(Some(frame));
            }
            if matches!(self.state, DecoderState::ReadingBody(_)) {
                on_progress();
            }
        }
    }

    /// Reclaims excess read buffer capacity and resets `active_read_cap` back to
    /// `2 KiB` when the decoder is idle with no buffered partial frame (`PERF-03`).
    #[inline]
    pub fn shrink_if_idle(&mut self) {
        if self.buf.is_empty() && matches!(self.state, DecoderState::WaitingHeader) {
            if self.backing_oversized {
                // Backing `Shared` slab exceeded `INITIAL_DECODER_CAP`: detach
                // unconditionally even when `!is_unique()` and remaining tail
                // capacity happens to equal `INITIAL_DECODER_CAP` (`W1R4-B1`).
                self.buf = BytesMut::with_capacity(INITIAL_DECODER_CAP);
                self.backing_oversized = false;
            } else {
                // Probe `INITIAL_DECODER_CAP + 1` first for callers/tests that
                // grew `buf` externally, then attempt a zero-alloc rewind of a
                // unique 2 KiB slab before replacing `self.buf` (`W1R3-B5`).
                let _ = self.buf.try_reclaim(INITIAL_DECODER_CAP + 1);
                if self.buf.capacity() < INITIAL_DECODER_CAP {
                    let _ = self.buf.try_reclaim(INITIAL_DECODER_CAP);
                }
                if self.buf.capacity() != INITIAL_DECODER_CAP {
                    self.buf = BytesMut::with_capacity(INITIAL_DECODER_CAP);
                }
            }
            self.active_read_cap = INITIAL_DECODER_CAP as u32;
        }
    }

    #[inline]
    fn maybe_shrink_buffer(&mut self, just_extracted_len: usize) {
        // Also shrink when a small pipelined next-frame prefix (<= 1 KiB)
        // remains after a multi-MiB frame (`R2-PERF-04`), preventing sustained
        // pipelining from pinning a huge backing allocation indefinitely.
        const PIPELINED_SHRINK_COPY_MAX: usize = 1024;
        if self.buf.len() <= PIPELINED_SHRINK_COPY_MAX
            && (self.buf.capacity() > self.shrink_threshold
                || just_extracted_len > self.shrink_threshold)
        {
            let mut fresh = BytesMut::with_capacity(INITIAL_DECODER_CAP.max(self.buf.len()));
            fresh.extend_from_slice(&self.buf);
            self.buf = fresh;
            self.backing_oversized = self.buf.capacity() > INITIAL_DECODER_CAP;
            self.active_read_cap = INITIAL_DECODER_CAP as u32;
        }
    }
}

impl Default for FrameDecoder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_FRAME_SIZE)
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use super::*;
    use crate::config::ActorSystemConfig;
    use crate::error::PanicError;
    use crate::runtime::ActorSystem;

    #[tokio::test]
    async fn segmented_tail_belongs_to_the_frame_across_scoped_threads_and_context_replacement() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let mut parent = EncodeCtx::new(&sys);
        let payload = Bytes::from(vec![37; crate::codec::UNICAST_SEGMENTED_BYTES_THRESHOLD]);
        for threaded in [false, true] {
            let mut buf = BytesMut::from(&b"prefix"[..]);
            let detached = encode_frame_segmented_in_place(
                &mut buf,
                FrameKind::ResponseOk,
                0,
                &mut parent,
                true,
                |dst, ctx| {
                    if threaded {
                        std::thread::scope(|scope| {
                            scope
                                .spawn(|| payload.wire_encode_tail(dst, ctx))
                                .join()
                                .unwrap()
                        })?;
                    } else {
                        payload.wire_encode_tail(dst, ctx)?;
                        *ctx = EncodeCtx::new(ctx.system());
                    }
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
            assert_eq!(detached.as_ptr(), payload.as_ptr());
            let mut expected = BytesMut::from(&b"prefix"[..]);
            encode_frame_in_place(
                &mut expected,
                FrameKind::ResponseOk,
                0,
                &mut parent,
                |dst, ctx| payload.wire_encode(dst, ctx),
            )
            .unwrap();
            buf.extend_from_slice(&detached);
            assert_eq!(buf, expected);
            assert!(!parent.can_detach_tail());
        }
        assert!(payload.is_unique());
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn nested_frame_error_does_not_consume_outer_tail_or_budget() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let mut ctx = EncodeCtx::new(&sys);
        let outer = Bytes::from(vec![1; 16 * 1024]);
        let inner = Bytes::from(vec![2; 16 * 1024]);
        let mut dst = BytesMut::new();
        let tail = encode_frame_segmented_in_place(
            &mut dst,
            FrameKind::ResponseOk,
            0,
            &mut ctx,
            true,
            |dst, ctx| {
                outer.wire_encode_tail(dst, ctx)?;
                let left = ctx.remaining_frame_budget(dst);
                let mut nested = BytesMut::from(&b"keep"[..]);
                let err = encode_frame_segmented_in_place(
                    &mut nested,
                    FrameKind::ResponseOk,
                    0,
                    ctx,
                    true,
                    |buf, ctx| {
                        inner.wire_encode_tail(buf, ctx)?;
                        1u8.wire_encode(buf, ctx)
                    },
                )
                .unwrap_err();
                assert_eq!(err.code, ErrorCode::SerializationFailed);
                assert_eq!(&nested[..], b"keep");
                assert!(inner.is_unique());
                assert_eq!(ctx.remaining_frame_budget(dst), left);
                assert!(!ctx.can_detach_tail());
                Ok(())
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(tail.as_ptr(), outer.as_ptr());
        assert_eq!(ctx.max_frame_bytes(), sys.config().max_frame_size);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn planned_variable_collection_estimates_once_and_accepts_underestimates() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static CALLS: AtomicUsize = AtomicUsize::new(0);
        struct Item(u32);
        impl WireEncode for Item {
            fn wire_size_hint(&self) -> usize {
                CALLS.fetch_add(1, Ordering::Relaxed);
                0
            }

            fn wire_encode(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                self.0.wire_encode(dst, ctx)
            }
        }
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let values: Vec<_> = (0..128).map(Item).collect();
        let plan = values.wire_encode_plan();
        assert_eq!(CALLS.load(Ordering::Relaxed), 32);
        let mut buf = BytesMut::with_capacity(FRAME_HEADER_LEN + plan.contiguous_hint.unwrap());
        let tail = encode_frame_segmented_in_place(
            &mut buf,
            FrameKind::ResponseOk,
            0,
            &mut EncodeCtx::new(&sys),
            true,
            |dst, ctx| values.wire_encode(dst, ctx),
        )
        .unwrap();
        assert!(tail.is_none());
        assert_eq!(CALLS.load(Ordering::Relaxed), 32);
        let mut src = &buf[FRAME_HEADER_LEN..];
        assert_eq!(
            Vec::<u32>::wire_decode(&mut src, &mut DecodeCtx::new(&sys)).unwrap(),
            (0..128).collect::<Vec<_>>()
        );
        assert!(src.is_empty());
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn all_17_frame_kinds_roundtrip_via_in_place_skip_backpatch_and_streaming_decoder() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let ep = AdvertisedEndpoint::tcp(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7000));

        let frames = vec![
            WireFrame::ServerHandshake(HandshakeFrame {
                wire_version: WIRE_PROTOCOL_VERSION,
                application_id: ApplicationId::new(42),
                node_id: NodeId::new(100),
                instance_nonce: InstanceNonce::new(999),
                attempt_id: 1,
                advertised_endpoint: Some(ep),
            }),
            WireFrame::ClientHandshake(HandshakeFrame {
                wire_version: WIRE_PROTOCOL_VERSION,
                application_id: ApplicationId::new(42),
                node_id: NodeId::new(200),
                instance_nonce: InstanceNonce::new(888),
                attempt_id: 2,
                advertised_endpoint: None,
            }),
            WireFrame::OneWay(OneWayFrame {
                source_actor: Some(ActorId::new(16)),
                source_node: Some(NodeId::new(300)),
                dest_actor: ActorId::new(20),
                export_gen: ExportGeneration::new(3),
                protocol_id: ProtocolId::new(0x1111_2222),
                protocol_version: ProtocolVersion::V1,
                codec_id: CodecId::WINCODE_SERDE,
                variant_id: VariantId::new(7),
                priority: Priority::High,
                broadcaster: Some(ActorAddr::new(NodeId(100), ActorId(99))),
                payload: Bytes::from_static(b"broadcast-oneway"),
            }),
            WireFrame::Request(RequestFrame {
                source_actor: Some(ActorId::new(17)),
                dest_actor: ActorId::new(21),
                export_gen: ExportGeneration::new(1),
                protocol_id: ProtocolId::new(0x3333_4444),
                protocol_version: ProtocolVersion::V1,
                codec_id: CodecId::RAF_BINARY,
                variant_id: VariantId::new(8),
                message_id: MessageId::from_raw(55),
                priority: Priority::Normal,
                payload: Bytes::from_static(b"req-payload"),
            }),
            WireFrame::ResponseOk(ResponseOkFrame {
                source_actor: Some(ActorId::new(21)),
                dest_actor: ActorId::new(17),
                message_id: MessageId::from_raw(55),
                priority: Priority::High,
                payload: Bytes::from_static(b"ok-reply"),
            }),
            WireFrame::ResponseErr(ResponseErrFrame {
                source_actor: None,
                dest_actor: ActorId::new(17),
                message_id: MessageId::from_raw(56),
                priority: Priority::Normal,
                error: RequestError::Failed(ActorError::with_message(
                    ErrorCode::Custom { domain: 2, code: 5 },
                    "boom",
                )),
            }),
            WireFrame::Ping { seq: 101 },
            WireFrame::Pong { seq: 101 },
            WireFrame::ProxyWatch {
                target: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                watch_seq: None,
            },
            WireFrame::ProxyWatch {
                target: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                watch_seq: Some(1001),
            },
            WireFrame::ProxyUnwatch {
                target: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                watch_seq: None,
            },
            WireFrame::ProxyUnwatch {
                target: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                watch_seq: Some(1002),
            },
            WireFrame::ProxyDown {
                source: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                reason: ExitReason::Panic(PanicError::new("crashed")),
            },
            WireFrame::ActorUnpublished {
                source: ActorId::new(30),
                export_gen: ExportGeneration::new(3),
            },
            WireFrame::LinkEstablish {
                local_actor: ActorId::new(40),
                target_exported: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                link_seq: None,
            },
            WireFrame::LinkEstablish {
                local_actor: ActorId::new(40),
                target_exported: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
                link_seq: Some(42),
            },
            WireFrame::LinkRemove {
                local_actor: ActorId::new(40),
                target_exported: ActorId::new(30),
                revoke_both: true,
                link_seq: None,
            },
            WireFrame::LinkRemove {
                local_actor: ActorId::new(40),
                target_exported: ActorId::new(30),
                revoke_both: true,
                link_seq: Some(43),
            },
            WireFrame::Routed(RoutedFrame {
                origin_node: NodeId::new(100),
                final_node: NodeId::new(300),
                hop_ttl: 4,
                inner_kind: FrameKind::CancelSpawn,
                inner_flags: 0,
                inner_payload: Bytes::copy_from_slice(&77u64.to_le_bytes()),
            }),
            WireFrame::LinkExited {
                source_actor: ActorId::new(30),
                target_actor: ActorId::new(40),
                reason: ExitReason::RemoteLinkUnreachable,
                export_gen: None,
                link_seq: None,
            },
            WireFrame::LinkExited {
                source_actor: ActorId::new(30),
                target_actor: ActorId::new(40),
                reason: ExitReason::RemoteLinkUnreachable,
                export_gen: None,
                link_seq: Some(44),
            },
            WireFrame::LinkExited {
                source_actor: ActorId::new(30),
                target_actor: ActorId::new(40),
                reason: ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                export_gen: Some(ExportGeneration::new(7)),
                link_seq: None,
            },
            WireFrame::LinkExited {
                source_actor: ActorId::new(30),
                target_actor: ActorId::new(40),
                reason: ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                export_gen: Some(ExportGeneration::new(7)),
                link_seq: Some(45),
            },
            WireFrame::KillActor {
                target_exported: ActorId::new(30),
                export_gen: ExportGeneration::new(2),
            },
            WireFrame::CancelSpawn { spawn_id: 987_654 },
        ];
        assert_eq!(frames.len(), 25);

        // Encode all 17 frames back-to-back into a single wire byte stream
        let mut wire = BytesMut::new();
        let mut enc = EncodeCtx::new(&sys);
        for f in &frames {
            f.encode_into(&mut wire, &mut enc).unwrap();
        }

        // Feed byte-by-byte / tiny 7-byte chunks through streaming FrameDecoder!
        let mut decoder = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
        let mut decoded = Vec::new();
        for chunk in wire.chunks(7) {
            decoder.push_bytes(chunk);
            while let Some(raw) = decoder.try_decode_next().unwrap() {
                let mut dec = DecodeCtx::new(&sys);
                decoded.push(WireFrame::decode_raw(raw, &mut dec).unwrap());
            }
        }
        assert_eq!(decoded, frames);
        assert_eq!(decoder.buffered_len(), 0);

        // Verify control/response lane separation
        assert!(!FrameKind::OneWay.is_control_or_response());
        assert!(!FrameKind::Request.is_control_or_response());
        assert!(!FrameKind::ReservedRouted.is_control_or_response());
        assert!(FrameKind::ResponseOk.is_control_or_response());
        assert!(FrameKind::Ping.is_control_or_response());
        assert!(FrameKind::KillActor.is_control_or_response());

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn decoder_enforces_limits_no_upfront_prealloc_and_shrinks_after_large_frame() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. Handshake frame exceeding 64 KiB immediately fails FrameTooLarge!
        let mut dec = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
        let huge_hs = FrameHeader::new(
            FrameKind::ClientHandshake,
            0,
            (MAX_HANDSHAKE_FRAME_SIZE as u32) + 1,
        );
        dec.push_bytes(&huge_hs.to_bytes());
        assert_eq!(
            dec.try_decode_next().unwrap_err().code,
            ErrorCode::FrameTooLarge
        );

        // 2. Data frame exceeding max_frame_size immediately fails FrameTooLarge!
        let mut dec2 = FrameDecoder::new(1024);
        let huge_data = FrameHeader::new(FrameKind::OneWay, 0, 2000);
        dec2.push_bytes(&huge_data.to_bytes());
        assert_eq!(
            dec2.try_decode_next().unwrap_err().code,
            ErrorCode::FrameTooLarge
        );

        // 3. Nested ReservedRouted (0xFF -> 0xFF) and hop_ttl=0/9 fail cleanly with ProtocolMismatch!
        let mut bad_nested_body = Vec::with_capacity(ROUTED_ENVELOPE_HEADER_LEN);
        bad_nested_body.push(0); // routed_flags
        bad_nested_body.extend_from_slice(&100u64.to_le_bytes());
        bad_nested_body.extend_from_slice(&200u64.to_le_bytes());
        bad_nested_body.push(4); // hop_ttl
        bad_nested_body.push(FrameKind::ReservedRouted as u8); // forbidden nested 0xFF!
        bad_nested_body.extend_from_slice(&0u32.to_le_bytes());
        let nested_raw = RawFrame {
            header: FrameHeader::new(FrameKind::ReservedRouted, 0, bad_nested_body.len() as u32),
            body: Bytes::from(bad_nested_body),
        };
        let mut dctx = DecodeCtx::new(&sys);
        assert_eq!(
            WireFrame::decode_raw(nested_raw, &mut dctx)
                .unwrap_err()
                .code,
            ErrorCode::ProtocolMismatch
        );

        // 4. Progressive growth (NO 16 MiB pre-allocation!) + auto-shrink after large frame!
        let mut dec4 = FrameDecoder::with_shrink_threshold(DEFAULT_MAX_FRAME_SIZE, 64 * 1024);
        let big_payload = vec![0xABu8; 512 * 1024]; // 512 KiB frame
        let big_frame = WireFrame::OneWay(OneWayFrame {
            source_actor: None,
            source_node: None,
            dest_actor: ActorId::new(16),
            export_gen: ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: Priority::Normal,
            broadcaster: None,
            payload: Bytes::from(big_payload),
        });
        let mut encoded = BytesMut::new();
        let mut enc = EncodeCtx::new(&sys);
        big_frame.encode_into(&mut encoded, &mut enc).unwrap();

        // Feed ONLY the 8-byte header first -> buffer capacity must stay tiny (NOT 512 KiB!)
        dec4.push_bytes(&encoded[..FRAME_HEADER_LEN]);
        assert!(dec4.try_decode_next().unwrap().is_none());
        assert!(
            dec4.buffer_capacity() <= 64 * 1024,
            "decoder must NOT pre-allocate 512 KiB from header alone! cap={}",
            dec4.buffer_capacity()
        );

        // Now read entire 512 KiB frame via async `read_next_frame` over an in-memory cursor
        let mut cursor = std::io::Cursor::new(encoded[FRAME_HEADER_LEN..].to_vec());
        let raw = dec4.read_next_frame(&mut cursor).await.unwrap().unwrap();
        assert_eq!(raw.header.kind, FrameKind::OneWay);
        assert_eq!(raw.body.len(), encoded.len() - FRAME_HEADER_LEN);

        // After consuming the 512 KiB frame with empty remaining buffer, capacity MUST shrink back!
        assert!(
            dec4.buffer_capacity() <= 64 * 1024,
            "decoder must shrink oversized buffer after consuming large frame! cap={}",
            dec4.buffer_capacity()
        );

        // 5. Truncated trailing frame on EOF is discarded cleanly as Ok(None)
        let mut trunc_cursor = std::io::Cursor::new(encoded[..20].to_vec());
        assert!(
            dec4.read_next_frame(&mut trunc_cursor)
                .await
                .unwrap()
                .is_none()
        );

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn frame_kind_helpers_in_place_encoder_and_dynamic_max_frame_size() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // FrameKind::from_u8 & is_handshake
        assert_eq!(FrameKind::from_u8(1), Ok(FrameKind::ServerHandshake));
        assert_eq!(FrameKind::from_u8(2), Ok(FrameKind::ClientHandshake));
        assert_eq!(FrameKind::from_u8(0xFF), Ok(FrameKind::ReservedRouted));
        assert_eq!(FrameKind::from_u8(0xEE), Err(0xEE));
        assert!(FrameKind::ServerHandshake.is_handshake());
        assert!(FrameKind::ClientHandshake.is_handshake());
        assert!(!FrameKind::OneWay.is_handshake());

        // FrameHeader::total_frame_len
        let hdr = FrameHeader {
            wire_version: WIRE_PROTOCOL_VERSION,
            kind: FrameKind::Ping,
            flags: 0,
            payload_len: 8,
        };
        assert_eq!(hdr.total_frame_len(), FRAME_HEADER_LEN + 8);

        // Free `encode_frame_in_place`
        let mut buf = BytesMut::new();
        let mut enc = EncodeCtx::new(&sys);
        encode_frame_in_place(&mut buf, FrameKind::Ping, 0, &mut enc, |b, _| {
            wire_buf::put_u64_le(b, 0xCAFE_BABE_1234_5678);
            Ok(())
        })
        .unwrap();

        // FrameDecoder::set_max_frame_size (dynamic shrink rejects previously valid size)
        let mut dec = FrameDecoder::new(1024);
        dec.set_max_frame_size(12);
        dec.push_bytes(&buf);
        assert_eq!(
            dec.try_decode_next().unwrap_err().code,
            ErrorCode::FrameTooLarge
        );

        let mut dec2 = FrameDecoder::new(12);
        dec2.set_max_frame_size(1024);
        dec2.push_bytes(&buf);
        let raw = dec2.try_decode_next().unwrap().unwrap();
        assert_eq!(raw.header.kind, FrameKind::Ping);
        let mut dec_ctx = DecodeCtx::new(&sys);
        let decoded = WireFrame::decode_raw(raw, &mut dec_ctx).unwrap();
        assert_eq!(
            decoded,
            WireFrame::Ping {
                seq: 0xCAFE_BABE_1234_5678
            }
        );

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn g17_perf03_adaptive_decoder_grows_read_chunk_for_large_stream_and_shrinks_back() {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, ReadBuf};

        struct CountingStream {
            data: Vec<u8>,
            offset: usize,
            reads: usize,
            max_requested: usize,
        }

        impl AsyncRead for CountingStream {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                self.reads += 1;
                let cap = buf.remaining();
                if cap > self.max_requested {
                    self.max_requested = cap;
                }
                let avail = self.data.len() - self.offset;
                if avail == 0 {
                    return Poll::Ready(Ok(()));
                }
                let n = cap.min(avail);
                buf.put_slice(&self.data[self.offset..self.offset + n]);
                self.offset += n;
                Poll::Ready(Ok(()))
            }
        }

        // Build a single 64 KiB frame (`FRAME_HEADER_LEN + 65536`).
        let payload = vec![0xABu8; 64 * 1024];
        let hdr = FrameHeader::new(FrameKind::Pong, 0, payload.len() as u32);
        let mut wire = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
        wire.extend_from_slice(&hdr.to_bytes());
        wire.extend_from_slice(&payload);

        let mut stream = CountingStream {
            data: wire,
            offset: 0,
            reads: 0,
            max_requested: 0,
        };
        let mut dec = FrameDecoder::new(128 * 1024);
        assert_eq!(dec.active_read_cap, INITIAL_DECODER_CAP as u32);

        let raw = dec.read_next_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(raw.body.len(), 64 * 1024);
        assert!(
            stream.reads <= 8,
            "adaptive read_frame should double chunk size (2K->4K->8K->16K->32K->64K) in <= 8 reads, took {}",
            stream.reads
        );
        assert!(
            stream.max_requested >= 32 * 1024,
            "expected adaptive read chunk to grow >= 32 KiB, saw {}",
            stream.max_requested
        );

        // Subsequent small reads MUST halve `active_read_cap` back toward `INITIAL_DECODER_CAP`.
        let small_hdr = FrameHeader::new(FrameKind::Ping, 0, 8);
        let mut small_wire = Vec::new();
        small_wire.extend_from_slice(&small_hdr.to_bytes());
        small_wire.extend_from_slice(&42u64.to_le_bytes());
        for _ in 0..8 {
            let mut small_stream = CountingStream {
                data: small_wire.clone(),
                offset: 0,
                reads: 0,
                max_requested: 0,
            };
            let _ = dec
                .read_next_frame(&mut small_stream)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(dec.active_read_cap, INITIAL_DECODER_CAP as u32);
    }

    #[tokio::test]
    async fn rem_b3_and_rem_p1_oversized_pipelined_shrink_no_split_realloc_and_wakeup_ramp() {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, ReadBuf};

        struct PatternReader {
            data: Vec<u8>,
            pos: usize,
            pattern: Vec<usize>,
            pat_idx: usize,
            pending_once_at: Option<usize>,
        }
        impl AsyncRead for PatternReader {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                if self.pending_once_at == Some(self.pos) {
                    self.pending_once_at = None;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                if self.pos >= self.data.len() {
                    return Poll::Ready(Ok(()));
                }
                let step = self.pattern[self.pat_idx % self.pattern.len()];
                self.pat_idx += 1;
                let n = buf.remaining().min(step).min(self.data.len() - self.pos);
                buf.put_slice(&self.data[self.pos..self.pos + n]);
                self.pos += n;
                Poll::Ready(Ok(()))
            }
        }

        // 1. Oversized frame (1 MiB, shrink_threshold = 256 KiB) followed by
        //    32 pipelined 64 B frames (2 KiB > 1 KiB copy threshold):
        //    never over-reads into trailing frames and immediately shrinks back
        //    to 2 KiB after extracting the oversized frame (`REM-B3`).
        let mut small = FrameHeader::new(FrameKind::OneWay, 0, 56)
            .to_bytes()
            .to_vec();
        small.resize(64, 0xCC);
        let big_total = 1024 * 1024usize;
        let mut big = FrameHeader::new(FrameKind::OneWay, 0, (big_total - FRAME_HEADER_LEN) as u32)
            .to_bytes()
            .to_vec();
        big.resize(big_total, 0xAA);

        let mut stream = Vec::with_capacity(big_total + 32 * 64);
        stream.extend_from_slice(&big);
        for _ in 0..32 {
            stream.extend_from_slice(&small);
        }

        let mut dec = FrameDecoder::with_shrink_threshold(16 * 1024 * 1024, 256 * 1024);
        // Warm decoder up to 64 KiB first.
        let mut warm = PatternReader {
            data: small.repeat(2016),
            pos: 0,
            pattern: vec![65_536],
            pat_idx: 0,
            pending_once_at: None,
        };
        for _ in 0..2016 {
            assert!(dec.read_next_frame(&mut warm).await.unwrap().is_some());
        }
        assert_eq!(dec.active_read_cap, PROGRESSIVE_READ_CHUNK as u32);

        let mut reader = PatternReader {
            data: stream,
            pos: 0,
            pattern: vec![65_536 - 128, 65_536],
            pat_idx: 0,
            pending_once_at: None,
        };
        let raw_big = dec.read_next_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!(raw_big.body.len(), big_total - FRAME_HEADER_LEN);
        assert_eq!(
            dec.buffer_capacity(),
            INITIAL_DECODER_CAP,
            "REM-B3: oversized pipelined frame must not over-read and must shrink back to 2 KiB"
        );
        assert_eq!(dec.buffered_len(), 0);
        for _ in 0..32 {
            let f = dec.read_next_frame(&mut reader).await.unwrap().unwrap();
            assert_eq!(f.body.len(), 56);
        }

        // 2. Fragmented small frames (100 B + 156 B) must NOT reallocate 2 KiB -> 4 KiB
        //    when existing spare capacity already fits the remaining bytes (`REM-P1`).
        let mut f256 = FrameHeader::new(FrameKind::OneWay, 0, 248)
            .to_bytes()
            .to_vec();
        f256.resize(256, 0x55);
        let mut dec_small = FrameDecoder::new(16 * 1024 * 1024);
        let mut split_reader = PatternReader {
            data: f256.repeat(32),
            pos: 0,
            pattern: vec![100, 156],
            pat_idx: 0,
            pending_once_at: None,
        };
        for _ in 0..32 {
            let f = dec_small
                .read_next_frame(&mut split_reader)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(f.body.len(), 248);
            assert!(
                dec_small.buffer_capacity() <= INITIAL_DECODER_CAP,
                "REM-P1: fragmented 256B frames must stay within 2 KiB slab, got {}",
                dec_small.buffer_capacity()
            );
        }

        // 3. Idle-shrink wakeup scaling (`REM-P1`): after `can_shrink_on_idle` hits
        //    `Poll::Pending` and shrinks `active_read_cap` from 64 KiB -> 2 KiB,
        //    waking up with a full 2 KiB chunk must immediately ramp `active_read_cap`
        //    to 4 KiB (not compare against stale pre-shrink 64 KiB!).
        let mut dec_wake = FrameDecoder::new(16 * 1024 * 1024);
        dec_wake.active_read_cap = PROGRESSIVE_READ_CHUNK as u32;
        dec_wake.buf = BytesMut::with_capacity(PROGRESSIVE_READ_CHUNK);
        let mut wake_reader = PatternReader {
            data: small.repeat(64), // 4 KiB ready after one Pending
            pos: 0,
            pattern: vec![4096],
            pat_idx: 0,
            pending_once_at: Some(0),
        };
        let first = dec_wake
            .read_next_frame(&mut wake_reader)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.body.len(), 56);
        assert_eq!(
            dec_wake.active_read_cap,
            (INITIAL_DECODER_CAP * 2) as u32,
            "REM-P1: full 2 KiB wakeup read after idle shrink must ramp active_read_cap to 4 KiB"
        );
    }

    #[tokio::test]
    async fn rem_b5_and_rem_b14_routed_broadcaster_offload_key_and_decode_inner_limit() {
        let sys = ActorSystem::new(ActorSystemConfig {
            max_frame_size: 256,
            ..Default::default()
        })
        .unwrap();
        let origin = NodeId::new(10);
        let foreign = NodeId::new(20);
        let final_node = NodeId::new(30);
        let bc_actor = ActorId::new(777);
        let orig_sender = ActorId::new(555);
        let dst_actor = ActorId::new(888);

        // 1. Multicast routed `OneWay` from `origin`'s BroadcastActor keys on `broadcaster.actor_id`.
        let encode_one_way = |broadcaster: Option<ActorAddr>| {
            let mut inner = BytesMut::new();
            let mut enc = EncodeCtx::new(&sys);
            WireFrame::OneWay(OneWayFrame {
                source_actor: Some(orig_sender),
                source_node: Some(foreign),
                dest_actor: dst_actor,
                export_gen: ExportGeneration::INITIAL,
                protocol_id: ProtocolId::new(1),
                protocol_version: ProtocolVersion::V1,
                codec_id: CodecId::RAF_BINARY,
                variant_id: VariantId::new(1),
                priority: Priority::Normal,
                broadcaster,
                payload: Bytes::from_static(b"hello-mc"),
            })
            .encode_into(&mut inner, &mut enc)
            .unwrap();
            let raw_hdr = FrameHeader::decode_and_validate(
                inner[..FRAME_HEADER_LEN].try_into().unwrap(),
                256,
            )
            .unwrap();
            RoutedFrame {
                origin_node: origin,
                final_node,
                hop_ttl: 3,
                inner_kind: raw_hdr.kind,
                inner_flags: raw_hdr.flags,
                inner_payload: inner.freeze().slice(FRAME_HEADER_LEN..),
            }
        };

        let routed_origin_bc = encode_one_way(Some(ActorAddr::new(origin, bc_actor)));
        assert_eq!(
            WireFrame::peek_routed_offload_meta(&routed_origin_bc),
            Some((Some(bc_actor), dst_actor, 8))
        );

        let routed_foreign_bc = encode_one_way(Some(ActorAddr::new(foreign, bc_actor)));
        assert_eq!(
            WireFrame::peek_routed_offload_meta(&routed_foreign_bc),
            Some((Some(orig_sender), dst_actor, 8))
        );

        // `W1R2-B5`: `broadcaster.actor_id == ActorId::INVALID` must fall back to `source_actor`.
        let routed_invalid_bc = encode_one_way(Some(ActorAddr::new(origin, ActorId::INVALID)));
        assert_eq!(
            WireFrame::peek_routed_offload_meta(&routed_invalid_bc),
            Some((Some(orig_sender), dst_actor, 8))
        );

        // 2. `RoutedFrame::decode_inner` enforces `ctx.system().config().max_frame_size` (`REM-B14`).
        let oversized_routed = RoutedFrame {
            origin_node: origin,
            final_node,
            hop_ttl: 2,
            inner_kind: FrameKind::OneWay,
            inner_flags: 0,
            inner_payload: Bytes::from(vec![0u8; 300]),
        };
        let mut dctx = DecodeCtx::new(&sys);
        assert_eq!(
            oversized_routed.decode_inner(&mut dctx).unwrap_err().code,
            ErrorCode::FrameTooLarge
        );

        // 3. `W1R2-P4`: `WireFrame::encode_into` rejects oversized payloads BEFORE
        //    allocating/copying the payload bytes into `dst`.
        let oversized_one_way = WireFrame::OneWay(OneWayFrame {
            source_actor: None,
            source_node: None,
            dest_actor: dst_actor,
            export_gen: ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: Priority::Normal,
            broadcaster: None,
            payload: Bytes::from(vec![0x77u8; 64 * 1024]),
        });
        let mut dst = BytesMut::with_capacity(64);
        let mut enc = EncodeCtx::new(&sys);
        assert_eq!(
            oversized_one_way
                .encode_into(&mut dst, &mut enc)
                .unwrap_err()
                .code,
            ErrorCode::FrameTooLarge
        );
        assert!(dst.is_empty());
        assert!(
            dst.capacity() < 1024,
            "W1R2-P4: oversized WireFrame::encode_into must not allocate 64 KiB before rejecting, cap={}",
            dst.capacity()
        );

        sys.shutdown().await.unwrap();
    }

    #[test]
    fn w1r3_b5_shrink_if_idle_releases_exhausted_kind_arc_slabs() {
        let make_frame_bytes = |payload_len: usize| -> Vec<u8> {
            let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload_len);
            let hdr = FrameHeader::new(FrameKind::OneWay, 0, payload_len as u32);
            out.extend_from_slice(&hdr.to_bytes());
            out.resize(FRAME_HEADER_LEN + payload_len, 0xAB);
            out
        };

        // 1. Live-connection-style 256 KiB slab split down to exact `cap == 2048`:
        //    `shrink_if_idle()` must rewind-probe and release the 256 KiB backing
        //    instead of keeping it pinned because `2048 > 2048` is false!
        let mut dec = FrameDecoder::new(32 * 1024 * 1024);
        dec.buf = BytesMut::with_capacity(256 * 1024);
        let exact_tail_frame =
            make_frame_bytes(256 * 1024 - INITIAL_DECODER_CAP - FRAME_HEADER_LEN);
        dec.buf.extend_from_slice(&exact_tail_frame);
        let extracted = dec
            .try_decode_next()
            .unwrap()
            .expect("decoded 254 KiB frame");
        assert_eq!(dec.buffer_capacity(), INITIAL_DECODER_CAP);
        drop(extracted); // `dec.buf` is now sole owner of the 256 KiB `KIND_ARC` slab.
        dec.shrink_if_idle();
        assert_eq!(dec.buffer_capacity(), INITIAL_DECODER_CAP);
        assert!(
            !dec.buf.try_reclaim(INITIAL_DECODER_CAP + 1),
            "W1R3-B5: 256 KiB backing slab must have been freed by shrink_if_idle()"
        );

        // 2. Public `push_bytes`: oversized frame (> 256 KiB shrink_threshold)
        //    followed by 32 x 64 B pipelined frames (`2048 B > PIPELINED_SHRINK_COPY_MAX`)
        //    drains `cap` to `0` while pinning the oversized `KIND_ARC`.
        //    `shrink_if_idle()` must release it!
        #[cfg(miri)]
        const BIG_FRAME_BYTES: usize = 512 * 1024;
        #[cfg(not(miri))]
        const BIG_FRAME_BYTES: usize = 16 * 1024 * 1024;
        let mut dec_big = FrameDecoder::new(32 * 1024 * 1024);
        let big_frame = make_frame_bytes(BIG_FRAME_BYTES - FRAME_HEADER_LEN);
        let small_frame = make_frame_bytes(64 - FRAME_HEADER_LEN);
        dec_big.push_bytes(&big_frame);
        for _ in 0..32 {
            dec_big.push_bytes(&small_frame);
        }
        let mut frames = Vec::with_capacity(33);
        while let Some(f) = dec_big.try_decode_next().unwrap() {
            frames.push(f);
        }
        assert_eq!(frames.len(), 33);
        assert!(dec_big.buffer_capacity() < INITIAL_DECODER_CAP);
        drop(frames);
        dec_big.shrink_if_idle();
        assert_eq!(dec_big.buffer_capacity(), INITIAL_DECODER_CAP);
        assert!(
            !dec_big.buf.try_reclaim(INITIAL_DECODER_CAP + 1),
            "W1R3-B5: 16 MiB backing slab must have been freed by shrink_if_idle()"
        );

        // 3. Normal 2 KiB slab after one 64 B frame rewinds in-place with ZERO
        //    reallocation when idle and unique.
        let mut dec_small = FrameDecoder::new(64 * 1024);
        let orig_ptr = dec_small.buf.as_ptr();
        dec_small.push_bytes(&small_frame);
        let f = dec_small.try_decode_next().unwrap().expect("decoded 64B");
        drop(f);
        assert_eq!(dec_small.buffer_capacity(), INITIAL_DECODER_CAP - 64);
        dec_small.shrink_if_idle();
        assert_eq!(dec_small.buffer_capacity(), INITIAL_DECODER_CAP);
        assert_eq!(
            dec_small.buf.as_ptr(),
            orig_ptr,
            "W1R3-B5: unique 2 KiB slab must rewind in place with zero heap allocation"
        );

        // 4. `W1R4-B1` (part 1a): non-unique oversized `KIND_ARC` slab with exact
        //    `cap == INITIAL_DECODER_CAP` must STILL detach immediately on
        //    `shrink_if_idle()` while the extracted `RawFrame` is still alive!
        let mut dec_non_unique = FrameDecoder::new(32 * 1024 * 1024);
        dec_non_unique.buf = BytesMut::with_capacity(256 * 1024);
        dec_non_unique.buf.extend_from_slice(&exact_tail_frame);
        let held_frame = dec_non_unique
            .try_decode_next()
            .unwrap()
            .expect("decoded 254 KiB frame");
        assert_eq!(dec_non_unique.buffer_capacity(), INITIAL_DECODER_CAP);
        let old_tail_ptr = dec_non_unique.buf.as_ptr();
        // Keep `held_frame` alive (`!is_unique()`) while shrinking!
        dec_non_unique.shrink_if_idle();
        assert_eq!(dec_non_unique.buffer_capacity(), INITIAL_DECODER_CAP);
        assert_ne!(
            dec_non_unique.buf.as_ptr(),
            old_tail_ptr,
            "W1R4-B1: non-unique oversized KIND_ARC at exact 2048 tail cap must detach on shrink_if_idle()"
        );
        drop(held_frame);
        assert!(
            !dec_non_unique.buf.try_reclaim(INITIAL_DECODER_CAP + 1),
            "W1R4-B1: detached buffer must be a fresh 2 KiB slab"
        );

        // 5. `W1R4-B1` (part 1b): TLS-sized 16 KiB chunk reads of a ~132 KiB frame
        //    (`<= 256 KiB` shrink_threshold) can leave `cap in 1025..=2048` with
        //    `active_read_cap == 2048`. Re-entering `read_next_frame` when the peer
        //    goes idle (`Poll::Pending`) must still trigger `can_shrink_on_idle`!
        struct ChunkedThenPendingReader {
            data: Vec<u8>,
            pos: usize,
            chunks: Vec<usize>,
            chunk_idx: usize,
        }
        impl tokio::io::AsyncRead for ChunkedThenPendingReader {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                if self.chunk_idx >= self.chunks.len() {
                    return std::task::Poll::Pending;
                }
                let want = self.chunks[self.chunk_idx]
                    .min(self.data.len() - self.pos)
                    .min(buf.remaining());
                buf.put_slice(&self.data[self.pos..self.pos + want]);
                self.pos += want;
                if want == self.chunks[self.chunk_idx] || self.pos == self.data.len() {
                    self.chunk_idx += 1;
                }
                std::task::Poll::Ready(Ok(()))
            }
        }
        let tls_frame = make_frame_bytes(133_668 - FRAME_HEADER_LEN);
        let mut reader = ChunkedThenPendingReader {
            data: tls_frame,
            pos: 0,
            chunks: vec![
                2048, 16384, 16384, 16384, 16384, 16384, 16384, 16384, 16384, 548,
            ],
            chunk_idx: 0,
        };
        let mut dec_tls = FrameDecoder::new(16 * 1024 * 1024);
        let noop_waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(noop_waker);
        {
            let mut fut = std::pin::pin!(dec_tls.read_next_frame(&mut reader));
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(Ok(Some(raw))) => {
                    assert_eq!(raw.header.total_frame_len(), 133_668);
                    drop(raw);
                }
                other => panic!("expected complete 133_668 B frame, got {other:?}"),
            }
        }
        assert_eq!(dec_tls.active_read_cap, INITIAL_DECODER_CAP as u32);
        assert!(dec_tls.buffer_capacity() <= INITIAL_DECODER_CAP);
        // Poll next frame once -> hits `Poll::Pending` -> `can_shrink_on_idle` must shrink!
        {
            let mut fut = std::pin::pin!(dec_tls.read_next_frame(&mut reader));
            assert!(matches!(
                fut.as_mut().poll(&mut cx),
                std::task::Poll::Pending
            ));
        }
        assert_eq!(dec_tls.buffer_capacity(), INITIAL_DECODER_CAP);
        assert!(
            !dec_tls.buf.try_reclaim(INITIAL_DECODER_CAP + 1),
            "W1R4-B1: TLS-chunked 132 KiB slab must shrink immediately on idle poll"
        );
    }

    /// `W2R9-B2`: Verifies `frame_flags::LINK_HAS_SEQ` optional trailing `u64`
    /// is 100% backward-compatible with legacy frames omitting the flag bit,
    /// preserves exact wire sizes, and rejects truncated `LINK_HAS_SEQ` frames.
    #[test]
    fn w2r9_b2_link_has_seq_backward_compat_and_truncated_rejection() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let mut enc = EncodeCtx::new(&sys);

        let legacy_est = WireFrame::LinkEstablish {
            local_actor: ActorId::new(11),
            target_exported: ActorId::new(22),
            export_gen: ExportGeneration::new(3),
            link_seq: None,
        };
        let mut buf = BytesMut::new();
        legacy_est.encode_into(&mut buf, &mut enc).unwrap();
        assert_eq!(buf.len(), FRAME_HEADER_LEN + 20);
        // FrameHeader wire layout: [0..2] magic_ver, [2] kind, [3] flags, [4..8] payload_len.
        assert_eq!(buf[3] & frame_flags::LINK_HAS_SEQ, 0);

        let seq_est = WireFrame::LinkEstablish {
            local_actor: ActorId::new(11),
            target_exported: ActorId::new(22),
            export_gen: ExportGeneration::new(3),
            link_seq: Some(0x0102_0304_0506_0708),
        };
        let mut buf_seq = BytesMut::new();
        seq_est.encode_into(&mut buf_seq, &mut enc).unwrap();
        assert_eq!(buf_seq.len(), FRAME_HEADER_LEN + 28);
        assert_ne!(buf_seq[3] & frame_flags::LINK_HAS_SEQ, 0);

        // Truncated `LINK_HAS_SEQ` payload (flag bit set, but only 20 B body) must fail!
        let mut trunc_est = buf.clone();
        trunc_est[3] |= frame_flags::LINK_HAS_SEQ;
        let mut dec_stream = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
        dec_stream.push_bytes(&trunc_est);
        let raw = dec_stream.try_decode_next().unwrap().unwrap();
        let mut dec_ctx = DecodeCtx::new(&sys);
        assert_eq!(
            WireFrame::decode_raw(raw, &mut dec_ctx).unwrap_err().code,
            ErrorCode::SerializationFailed
        );

        let legacy_rm = WireFrame::LinkRemove {
            local_actor: ActorId::new(11),
            target_exported: ActorId::new(22),
            revoke_both: true,
            link_seq: None,
        };
        let mut rm_buf = BytesMut::new();
        legacy_rm.encode_into(&mut rm_buf, &mut enc).unwrap();
        assert_eq!(rm_buf.len(), FRAME_HEADER_LEN + 16);
        assert_eq!(rm_buf[3], frame_flags::LINK_REVOKE_BOTH);
        rm_buf[3] |= frame_flags::LINK_HAS_SEQ;
        dec_stream.push_bytes(&rm_buf);
        let raw_rm = dec_stream.try_decode_next().unwrap().unwrap();
        assert_eq!(
            WireFrame::decode_raw(raw_rm, &mut dec_ctx)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed
        );

        let legacy_ex = WireFrame::LinkExited {
            source_actor: ActorId::new(11),
            target_actor: ActorId::new(22),
            reason: ExitReason::Normal,
            export_gen: Some(ExportGeneration::new(5)),
            link_seq: None,
        };
        let mut ex_buf = BytesMut::new();
        legacy_ex.encode_into(&mut ex_buf, &mut enc).unwrap();
        assert_eq!(ex_buf[3], frame_flags::LINK_HAS_EXPORT_GEN);
        ex_buf[3] |= frame_flags::LINK_HAS_SEQ;
        dec_stream.push_bytes(&ex_buf);
        let raw_ex = dec_stream.try_decode_next().unwrap().unwrap();
        assert_eq!(
            WireFrame::decode_raw(raw_ex, &mut dec_ctx)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed
        );

        // `W2R9-B4`: `WATCH_HAS_SEQ` backward compatibility (12 B legacy vs 20 B seq)
        // and truncated rejection on both `ProxyWatch` and `ProxyUnwatch`.
        for (legacy_w, seq_w) in [
            (
                WireFrame::ProxyWatch {
                    target: ActorId::new(33),
                    export_gen: ExportGeneration::new(4),
                    watch_seq: None,
                },
                WireFrame::ProxyWatch {
                    target: ActorId::new(33),
                    export_gen: ExportGeneration::new(4),
                    watch_seq: Some(0x1122_3344_5566_7788),
                },
            ),
            (
                WireFrame::ProxyUnwatch {
                    target: ActorId::new(33),
                    export_gen: ExportGeneration::new(4),
                    watch_seq: None,
                },
                WireFrame::ProxyUnwatch {
                    target: ActorId::new(33),
                    export_gen: ExportGeneration::new(4),
                    watch_seq: Some(0x8877_6655_4433_2211),
                },
            ),
        ] {
            let mut leg = BytesMut::new();
            legacy_w.encode_into(&mut leg, &mut enc).unwrap();
            assert_eq!(leg.len(), FRAME_HEADER_LEN + 12);
            assert_eq!(leg[3] & frame_flags::WATCH_HAS_SEQ, 0);

            let mut with_seq = BytesMut::new();
            seq_w.encode_into(&mut with_seq, &mut enc).unwrap();
            assert_eq!(with_seq.len(), FRAME_HEADER_LEN + 20);
            assert_ne!(with_seq[3] & frame_flags::WATCH_HAS_SEQ, 0);

            dec_stream.push_bytes(&with_seq);
            let raw_ok = dec_stream.try_decode_next().unwrap().unwrap();
            assert_eq!(WireFrame::decode_raw(raw_ok, &mut dec_ctx).unwrap(), seq_w);

            leg[3] |= frame_flags::WATCH_HAS_SEQ;
            dec_stream.push_bytes(&leg);
            let raw_trunc = dec_stream.try_decode_next().unwrap().unwrap();
            assert_eq!(
                WireFrame::decode_raw(raw_trunc, &mut dec_ctx)
                    .unwrap_err()
                    .code,
                ErrorCode::SerializationFailed
            );
        }
    }
}
