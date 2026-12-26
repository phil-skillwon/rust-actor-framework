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
use crate::remote::frame::{FrameDecoder, FrameKind, HandshakeFrame, WireFrame};
use crate::remote::transport::TransportStream;
use crate::remote::{AdvertisedEndpoint, TransportKind};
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
    #[allow(dead_code)]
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

fn remaining_handshake_budget(
    deadline: Option<tokio::time::Instant>,
    total_timeout: Duration,
    phase: &str,
) -> Result<Duration, ActorError> {
    match deadline {
        Some(d) => {
            let rem = d.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return Err(ActorError::with_message(
                    ErrorCode::ConnectionTimeout,
                    format!("RAF handshake {phase} timed out after {total_timeout:?}"),
                ));
            }
            Ok(rem)
        }
        None => Ok(total_timeout),
    }
}

fn validate_peer_handshake(
    local: &LocalHandshakeIdentity,
    actual_transport: TransportKind,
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
    if peer.node_id == NodeId::INVALID {
        return Err(ActorError::with_message(
            ErrorCode::ProtocolMismatch,
            "peer handshake carried invalid NodeId(0)",
        ));
    }
    if peer.instance_nonce.as_u64() == 0 {
        return Err(ActorError::with_message(
            ErrorCode::ProtocolMismatch,
            "peer handshake carried invalid InstanceNonce(0)",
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
    // Strip unroutable/forbidden peer advertised endpoints (`0.0.0.0`, `::`,
    // `::ffff:0.0.0.0`, multicast, broadcast, port 0) AND any endpoint whose
    // advertised transport disagrees with the established stream transport
    // (preventing silent TLS downgrade via plain-TCP handshake, `REM-B2` / `W1R2-B3`).
    let peer_advertised = peer.advertised_endpoint.filter(|ep| {
        ep.transport == actual_transport
            && ep.addr.port() != 0
            && !crate::remote::dns::is_forbidden_ip(ep.addr.ip())
    });
    Ok(HandshakeOutcome::Peer(VerifiedPeerHandshake {
        peer_node_id: peer.node_id,
        peer_nonce: peer.instance_nonce,
        peer_attempt_id: peer.attempt_id,
        peer_advertised,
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
    let actual_transport = stream.transport_kind();
    let deadline = tokio::time::Instant::now().checked_add(timeout);
    let client_frame = WireFrame::ClientHandshake(HandshakeFrame {
        wire_version: WIRE_PROTOCOL_VERSION,
        application_id: local.application_id,
        node_id: local.node_id,
        instance_nonce: local.instance_nonce,
        attempt_id: local.attempt_id,
        advertised_endpoint: local.advertised_endpoint,
    });
    let write_budget = remaining_handshake_budget(deadline, timeout, "write")?;
    write_handshake_frame(stream, &client_frame, sys, write_budget).await?;

    let handshake_limit = MAX_HANDSHAKE_FRAME_SIZE.min(sys.config().max_frame_size);
    let mut decoder = FrameDecoder::new(handshake_limit);
    let read_budget = remaining_handshake_budget(deadline, timeout, "read")?;
    let peer = read_handshake_frame(
        stream,
        &mut decoder,
        FrameKind::ServerHandshake,
        sys,
        read_budget,
    )
    .await?;

    let upgraded = upgrade_decoder_limit(decoder, sys.config().max_frame_size);
    validate_peer_handshake(&local, actual_transport, peer, upgraded)
}

/// Runs the inbound server-side RAF handshake (`ClientHandshake` -> `ServerHandshake`).
pub(crate) async fn perform_server_handshake(
    stream: &mut TransportStream,
    local: LocalHandshakeIdentity,
    sys: &ActorSystem,
    timeout: Duration,
) -> Result<HandshakeOutcome, ActorError> {
    let actual_transport = stream.transport_kind();
    let deadline = tokio::time::Instant::now().checked_add(timeout);
    let handshake_limit = MAX_HANDSHAKE_FRAME_SIZE.min(sys.config().max_frame_size);
    let mut decoder = FrameDecoder::new(handshake_limit);
    let read_budget = remaining_handshake_budget(deadline, timeout, "read")?;
    let peer = read_handshake_frame(
        stream,
        &mut decoder,
        FrameKind::ClientHandshake,
        sys,
        read_budget,
    )
    .await?;

    // Always reply with ServerHandshake so the client receives structured identity
    // (enabling clean ApplicationIdMismatch / NodeIdCollision / SelfConnect diagnosis),
    // bounded by the single shared handshake deadline (`REM-B13`).
    let server_frame = WireFrame::ServerHandshake(HandshakeFrame {
        wire_version: WIRE_PROTOCOL_VERSION,
        application_id: local.application_id,
        node_id: local.node_id,
        instance_nonce: local.instance_nonce,
        attempt_id: local.attempt_id,
        advertised_endpoint: local.advertised_endpoint,
    });
    let write_res = match remaining_handshake_budget(deadline, timeout, "write") {
        Ok(write_budget) => write_handshake_frame(stream, &server_frame, sys, write_budget).await,
        Err(err) => Err(err),
    };

    let upgraded = upgrade_decoder_limit(decoder, sys.config().max_frame_size);
    let outcome = validate_peer_handshake(&local, actual_transport, peer, upgraded)?;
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

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Instant;

    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::config::ActorSystemConfig;
    use crate::remote::frame::FrameHeader;
    use crate::remote::transport::{bind_tcp_listener, configure_tcp_stream, connect_tcp};

    fn local_identity() -> LocalHandshakeIdentity {
        LocalHandshakeIdentity {
            application_id: ApplicationId::new(0x1234),
            node_id: NodeId::new(100),
            instance_nonce: InstanceNonce::new(1001),
            attempt_id: 1,
            advertised_endpoint: None,
        }
    }

    #[test]
    fn rem_b2_validate_peer_handshake_rejects_zero_identity_and_sanitizes_advertised() {
        let local = local_identity();

        // 1. NodeId::INVALID rejected as ProtocolMismatch.
        let bad_node = HandshakeFrame {
            wire_version: WIRE_PROTOCOL_VERSION,
            application_id: local.application_id,
            node_id: NodeId::INVALID,
            instance_nonce: InstanceNonce::new(2002),
            attempt_id: 2,
            advertised_endpoint: None,
        };
        assert_eq!(
            validate_peer_handshake(
                &local,
                TransportKind::Tcp,
                bad_node,
                FrameDecoder::new(4096)
            )
            .err()
            .unwrap()
            .code,
            ErrorCode::ProtocolMismatch
        );

        // 2. InstanceNonce(0) rejected as ProtocolMismatch.
        let bad_nonce = HandshakeFrame {
            wire_version: WIRE_PROTOCOL_VERSION,
            application_id: local.application_id,
            node_id: NodeId::new(200),
            instance_nonce: InstanceNonce::new(0),
            attempt_id: 2,
            advertised_endpoint: None,
        };
        assert_eq!(
            validate_peer_handshake(
                &local,
                TransportKind::Tcp,
                bad_nonce,
                FrameDecoder::new(4096)
            )
            .err()
            .unwrap()
            .code,
            ErrorCode::ProtocolMismatch
        );

        // 3. Unroutable / port-0 / IPv4-mapped unspecified advertised endpoints are stripped.
        for bad_addr in [
            "0.0.0.0:9000",
            "[::]:9000",
            "[::ffff:0.0.0.0]:9000",
            "224.0.0.1:9000",
            "255.255.255.255:9000",
            "127.0.0.1:0",
        ] {
            let peer = HandshakeFrame {
                wire_version: WIRE_PROTOCOL_VERSION,
                application_id: local.application_id,
                node_id: NodeId::new(200),
                instance_nonce: InstanceNonce::new(2002),
                attempt_id: 2,
                advertised_endpoint: Some(AdvertisedEndpoint::tcp(bad_addr.parse().unwrap())),
            };
            match validate_peer_handshake(&local, TransportKind::Tcp, peer, FrameDecoder::new(4096))
                .unwrap()
            {
                HandshakeOutcome::Peer(verified) => {
                    assert!(
                        verified.peer_advertised.is_none(),
                        "expected `{bad_addr}` to be stripped from peer_advertised"
                    );
                }
                HandshakeOutcome::SelfConnect => panic!("unexpected SelfConnect"),
            }
        }

        // 4. Mismatched transport (e.g. TLS endpoint advertised inside plain TCP handshake)
        //    MUST be stripped to prevent silent TLS downgrade (`W1R2-B3`).
        let tls_ep = AdvertisedEndpoint::tls("127.0.0.1:9443".parse().unwrap());
        let tcp_ep = AdvertisedEndpoint::tcp("127.0.0.1:9000".parse().unwrap());
        for (actual, advertised) in [(TransportKind::Tcp, tls_ep), (TransportKind::Tls, tcp_ep)] {
            let peer = HandshakeFrame {
                wire_version: WIRE_PROTOCOL_VERSION,
                application_id: local.application_id,
                node_id: NodeId::new(200),
                instance_nonce: InstanceNonce::new(2002),
                attempt_id: 2,
                advertised_endpoint: Some(advertised),
            };
            match validate_peer_handshake(&local, actual, peer, FrameDecoder::new(4096)).unwrap() {
                HandshakeOutcome::Peer(verified) => {
                    assert!(
                        verified.peer_advertised.is_none(),
                        "W1R2-B3: mismatched advertised transport {advertised} on {actual} stream must be stripped"
                    );
                }
                HandshakeOutcome::SelfConnect => panic!("unexpected SelfConnect"),
            }
        }

        // 5. Valid routable advertised endpoint with matching transport is preserved.
        let valid_ep = tcp_ep;
        let good_peer = HandshakeFrame {
            wire_version: WIRE_PROTOCOL_VERSION,
            application_id: local.application_id,
            node_id: NodeId::new(200),
            instance_nonce: InstanceNonce::new(2002),
            attempt_id: 2,
            advertised_endpoint: Some(valid_ep),
        };
        match validate_peer_handshake(
            &local,
            TransportKind::Tcp,
            good_peer,
            FrameDecoder::new(4096),
        )
        .unwrap()
        {
            HandshakeOutcome::Peer(verified) => {
                assert_eq!(verified.peer_advertised, Some(valid_ep));
            }
            HandshakeOutcome::SelfConnect => panic!("unexpected SelfConnect"),
        }
    }

    #[tokio::test]
    async fn rem_b13_handshake_enforces_shared_deadline_and_tighter_max_frame_size() {
        let sys = ActorSystem::new(ActorSystemConfig {
            max_frame_size: 4096,
            ..Default::default()
        })
        .unwrap();
        let local = local_identity();

        // 1. Server handshake enforces `max_frame_size < 64 KiB` immediately on header.
        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_sys = sys.clone();
        let srv_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            configure_tcp_stream(&tcp).unwrap();
            let mut stream = TransportStream::Plain(tcp);
            perform_server_handshake(&mut stream, local, &srv_sys, Duration::from_secs(2)).await
        });
        let mut cli = connect_tcp(addr, Duration::from_secs(2)).await.unwrap();
        let oversized_hdr = FrameHeader::new(FrameKind::ClientHandshake, 0, 5000);
        cli.write_all(&oversized_hdr.to_bytes()).await.unwrap();
        let err = srv_task.await.unwrap().err().unwrap();
        assert_eq!(err.code, ErrorCode::FrameTooLarge);
        drop(cli);

        // 2. Client handshake shares a single deadline across write + read.
        let listener2 =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let hold_task = tokio::spawn(async move {
            let (_sock, _) = listener2.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(600)).await;
        });
        let cli_tcp = connect_tcp(addr2, Duration::from_secs(2)).await.unwrap();
        let mut cli_stream = TransportStream::Plain(cli_tcp);
        let t0 = Instant::now();
        let timeout_err =
            perform_client_handshake(&mut cli_stream, local, &sys, Duration::from_millis(120))
                .await
                .err()
                .unwrap();
        let elapsed = t0.elapsed();
        assert_eq!(timeout_err.code, ErrorCode::ConnectionTimeout);
        assert!(
            elapsed < Duration::from_millis(450),
            "handshake exceeded single shared deadline: {elapsed:?}"
        );
        hold_task.abort();

        sys.shutdown().await.unwrap();
    }
}
