//! Phased RAF node handshake protocol (`ServerHandshake` / `ClientHandshake`),
//! `WireProtocolVersion` & `ApplicationId` verification, self-connect
//! short-circuit, and `NodeIdCollision` detection.

use std::time::Duration;

use bytes::BytesMut;
use tokio::io::AsyncWriteExt;

use crate::codec::{DecodeCtx, EncodeCtx};
use crate::constants::{MAX_HANDSHAKE_FRAME_SIZE, WIRE_PROTOCOL_VERSION};
use crate::error::{ActorError, ErrorCode};
use crate::id::{ApplicationId, InstanceNonce, NodeId};
use crate::remote::AdvertisedEndpoint;
use crate::remote::frame::{FrameDecoder, FrameKind, HandshakeFrame, WireFrame};
use crate::remote::transport::TransportStream;
use crate::runtime::ActorSystem;

/// Local node identity advertised during handshake.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LocalHandshakeIdentity {
    pub(crate) application_id: ApplicationId,
    pub(crate) node_id: NodeId,
    pub(crate) instance_nonce: InstanceNonce,
    pub(crate) attempt_id: u64,
    pub(crate) advertised_endpoint: Option<AdvertisedEndpoint>,
}

/// Verified remote peer identity returned after a successful handshake.
pub(crate) struct VerifiedPeerHandshake {
    pub(crate) peer_node_id: NodeId,
    pub(crate) peer_nonce: InstanceNonce,
    pub(crate) peer_attempt_id: u64,
    pub(crate) peer_advertised: Option<AdvertisedEndpoint>,
    /// Preserved streaming decoder (upgraded to `config.max_frame_size`) so any
    /// frames pipelined behind the handshake byte stream are never dropped.
    pub(crate) decoder: FrameDecoder,
}

/// Outcome of a completed client or server handshake.
pub(crate) enum HandshakeOutcome {
    /// Connected to a distinct remote peer instance.
    Peer(VerifiedPeerHandshake),
    /// Connected to our own `ActorSystem` (`same NodeId + same InstanceNonce`).
    SelfConnect,
}

async fn write_handshake_frame(
    stream: &mut TransportStream,
    frame: &WireFrame,
    sys: &ActorSystem,
    timeout: Duration,
) -> Result<(), ActorError> {
    let mut buf = BytesMut::with_capacity(128);
    let mut enc = EncodeCtx::new(sys);
    frame.encode_into(&mut buf, &mut enc)?;

    tokio::time::timeout(timeout, async {
        stream.write_all(&buf).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| {
        ActorError::with_message(
            ErrorCode::ConnectionTimeout,
            format!("RAF handshake write timed out after {timeout:?}"),
        )
    })?
    .map_err(|err| {
        ActorError::with_message(
            ErrorCode::RemoteLinkUnreachable,
            format!("RAF handshake write failed: {err}"),
        )
    })
}

async fn read_handshake_frame(
    stream: &mut TransportStream,
    decoder: &mut FrameDecoder,
    expected_kind: FrameKind,
    sys: &ActorSystem,
    timeout: Duration,
) -> Result<HandshakeFrame, ActorError> {
    let raw = tokio::time::timeout(timeout, decoder.read_next_frame(stream))
        .await
        .map_err(|_| {
            ActorError::with_message(
                ErrorCode::ConnectionTimeout,
                format!("RAF handshake read timed out after {timeout:?}"),
            )
        })??
        .ok_or_else(|| {
            ActorError::with_message(
                ErrorCode::RemoteLinkUnreachable,
                "peer closed connection before completing RAF handshake",
            )
        })?;

    if raw.header.kind != expected_kind {
        return Err(ActorError::with_message(
            ErrorCode::ProtocolMismatch,
            format!(
                "expected {expected_kind:?} during RAF handshake, got {:?}",
                raw.header.kind
            ),
        ));
    }

    let mut dec = DecodeCtx::new(sys);
    match WireFrame::decode_raw(raw, &mut dec)? {
        WireFrame::ServerHandshake(h) | WireFrame::ClientHandshake(h) => Ok(h),
        other => Err(ActorError::with_message(
            ErrorCode::ProtocolMismatch,
            format!("unexpected frame during handshake: {:?}", other.kind()),
        )),
    }
}

fn validate_peer_handshake(
    local: &LocalHandshakeIdentity,
    peer: HandshakeFrame,
    decoder: FrameDecoder,
) -> Result<HandshakeOutcome, ActorError> {
    if peer.wire_version != WIRE_PROTOCOL_VERSION {
        return Err(ActorError::with_message(
            ErrorCode::ProtocolMismatch,
            format!(
                "peer wire protocol version {} != local {}",
                peer.wire_version, WIRE_PROTOCOL_VERSION
            ),
        ));
    }
    if peer.application_id != local.application_id {
        return Err(ActorError::with_message(
            ErrorCode::ApplicationIdMismatch,
            format!(
                "peer ApplicationId {} != local {}",
                peer.application_id, local.application_id
            ),
        ));
    }
    if peer.node_id == local.node_id {
        if peer.instance_nonce == local.instance_nonce {
            return Ok(HandshakeOutcome::SelfConnect);
        }
        return Err(ActorError::with_message(
            ErrorCode::NodeIdCollision,
            format!(
                "NodeId collision detected for {} (local nonce={}, peer nonce={})",
                local.node_id, local.instance_nonce, peer.instance_nonce
            ),
        ));
    }
    Ok(HandshakeOutcome::Peer(VerifiedPeerHandshake {
        peer_node_id: peer.node_id,
        peer_nonce: peer.instance_nonce,
        peer_attempt_id: peer.attempt_id,
        peer_advertised: peer.advertised_endpoint,
        decoder,
    }))
}

/// Runs the outbound client-side RAF handshake (`ClientHandshake` -> `ServerHandshake`).
pub(crate) async fn perform_client_handshake(
    stream: &mut TransportStream,
    local: LocalHandshakeIdentity,
    sys: &ActorSystem,
    timeout: Duration,
) -> Result<HandshakeOutcome, ActorError> {
    let client_frame = WireFrame::ClientHandshake(HandshakeFrame {
        wire_version: WIRE_PROTOCOL_VERSION,
        application_id: local.application_id,
        node_id: local.node_id,
        instance_nonce: local.instance_nonce,
        attempt_id: local.attempt_id,
        advertised_endpoint: local.advertised_endpoint,
    });
    write_handshake_frame(stream, &client_frame, sys, timeout).await?;

    let mut decoder = FrameDecoder::new(MAX_HANDSHAKE_FRAME_SIZE);
    let peer = read_handshake_frame(
        stream,
        &mut decoder,
        FrameKind::ServerHandshake,
        sys,
        timeout,
    )
    .await?;

    let upgraded = upgrade_decoder_limit(decoder, sys.config().max_frame_size);
    validate_peer_handshake(&local, peer, upgraded)
}

/// Runs the inbound server-side RAF handshake (`ClientHandshake` -> `ServerHandshake`).
pub(crate) async fn perform_server_handshake(
    stream: &mut TransportStream,
    local: LocalHandshakeIdentity,
    sys: &ActorSystem,
    timeout: Duration,
) -> Result<HandshakeOutcome, ActorError> {
    let mut decoder = FrameDecoder::new(MAX_HANDSHAKE_FRAME_SIZE);
    let peer = read_handshake_frame(
        stream,
        &mut decoder,
        FrameKind::ClientHandshake,
        sys,
        timeout,
    )
    .await?;

    // Always reply with ServerHandshake so the client receives structured identity
    // (enabling clean ApplicationIdMismatch / NodeIdCollision / SelfConnect diagnosis).
    let server_frame = WireFrame::ServerHandshake(HandshakeFrame {
        wire_version: WIRE_PROTOCOL_VERSION,
        application_id: local.application_id,
        node_id: local.node_id,
        instance_nonce: local.instance_nonce,
        attempt_id: local.attempt_id,
        advertised_endpoint: local.advertised_endpoint,
    });
    let write_res = write_handshake_frame(stream, &server_frame, sys, timeout).await;

    let upgraded = upgrade_decoder_limit(decoder, sys.config().max_frame_size);
    let outcome = validate_peer_handshake(&local, peer, upgraded)?;
    write_res?;
    Ok(outcome)
}

/// Upgrades a post-handshake [`FrameDecoder`] from the 64 KiB handshake limit to
/// `max_frame_size` while preserving any already-buffered pipelined bytes.
#[inline]
fn upgrade_decoder_limit(mut decoder: FrameDecoder, max_frame_size: usize) -> FrameDecoder {
    decoder.set_max_frame_size(max_frame_size);
    decoder
}
