//! Reserved system service `RegistryServ (ActorId = 1)` handling remote
//! `remote_actor` default-slot queries and `remote_lookup` named-export queries
//! with full protocol 4-tuple validation (SPEC §10.1, §12.3, §14.3).

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};

use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireActorRef, WireDecode, WireEncode};
use crate::config::ConnectConfig;
use crate::error::{ActorError, ErrorCode, RequestError};
use crate::id::{
    ActorId, CodecId, ExportGeneration, InstanceNonce, NodeId, ProtocolId, ProtocolVersion,
    VariantId,
};
use crate::lockfree::CachePadded;
use crate::mailbox::Priority;
use crate::protocol::stable_protocol_id;
use crate::remote::frame::{FRAME_HEADER_LEN, RequestFrame, ResponseErrFrame, WireFrame};
use crate::remote::{AdvertisedEndpoint, RemoteTarget};
use crate::request::MessageId;
use crate::request::pending::{InternalQuotaPermit, SlotGenSlab};
use crate::runtime::ActorSystem;

/// Internal protocol ID for reserved system service `RegistryServ (ActorId = 1)`.
pub(crate) const REGISTRY_SERV_PROTOCOL_ID: ProtocolId =
    stable_protocol_id("raf.internal.registry_serv");
pub(crate) const REGISTRY_SERV_PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
pub(crate) const REGISTRY_SERV_CODEC_ID: CodecId = CodecId::RAF_BINARY;

const VARIANT_GET_DEFAULT: VariantId = VariantId::new(1);
const VARIANT_LOOKUP_NAMED: VariantId = VariantId::new(2);

type ServiceReply = Result<Bytes, ActorError>;
type ServiceTable = Mutex<SlotGenSlab<ServiceSlot>>;
// Keep the per-system footprint at the minimum AsyncClient shard count.
const SERVICE_SHARDS: usize = crate::constants::MIN_ASYNC_CLIENT_SHARDS;
type ServiceShards = [CachePadded<ServiceTable>; SERVICE_SHARDS];

struct Registration {
    peer: NodeId,
    expected_nonce: Option<InstanceNonce>,
    expected_service: ActorId,
    permit: InternalQuotaPermit,
}

enum ServiceState {
    Waiting(Registration),
    // Claimed under the peer table lock. Only the corresponding teardown
    // may publish a result, after releasing the peer table lock.
    Disconnecting,
    Ready(ServiceReply),
}

struct ServiceSlot {
    state: ServiceState,
    waker: Option<Waker>,
}

/// Detached by the manager while it still owns the old peer incarnation.
/// Only disconnects need a table reference independent of the calling future.
pub(crate) struct PendingServiceWaiter {
    shards: Arc<ServiceShards>,
    id: MessageId,
    permit: Option<InternalQuotaPermit>,
}

impl PendingServiceWaiter {
    fn fail(&mut self, error: ActorError) {
        let waker = {
            let mut slots = self.shards[self.id.shard_index()]
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            slots.get_mut(self.id).and_then(|slot| {
                debug_assert!(matches!(slot.state, ServiceState::Disconnecting));
                slot.state = ServiceState::Ready(Err(error));
                slot.waker.take()
            })
        };
        drop(self.permit.take());
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl Drop for PendingServiceWaiter {
    fn drop(&mut self) {
        if self.permit.is_some() {
            self.fail(ActorError::new(ErrorCode::RemoteLinkUnreachable));
        }
    }
}

/// Cancellation owns the slot until the reply has been consumed. Neither a
/// ready reply nor a stale cancellation can address a recycled generation.
pub(crate) struct ServiceResponse<'a> {
    table: &'a ServiceTable,
    reserved: &'a AtomicUsize,
    id: MessageId,
}

impl Future for ServiceResponse<'_> {
    type Output = ServiceReply;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // RawWaker methods may execute arbitrary code, including re-entering
        // this table. Clone, drop and wake strictly outside the mutex.
        let waker = cx.waker().clone();
        let mut slots = self.table.lock().unwrap_or_else(|p| p.into_inner());
        let slot = slots.get_mut(self.id).expect("live service response slot");
        if !matches!(slot.state, ServiceState::Ready(_)) {
            let old = slot.waker.replace(waker);
            drop(slots);
            drop(old);
            return Poll::Pending;
        }
        let slot = slots.remove(self.id).expect("ready service response slot");
        drop(slots);
        self.id = MessageId::NONE;
        self.reserved.fetch_sub(1, Ordering::Release);
        let ServiceState::Ready(result) = slot.state else {
            unreachable!()
        };
        Poll::Ready(result)
    }
}

impl Drop for ServiceResponse<'_> {
    fn drop(&mut self) {
        if !self.id.is_none() {
            let removed = self
                .table
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(self.id);
            self.reserved.fetch_sub(1, Ordering::Release);
            drop(removed);
        }
    }
}

/// Isolated pending table for RegistryServ and SpawnServ. Reuse RAF's
/// generational slots with unboxed wire replies, one allocation per table
/// growth instead of one channel allocation per RPC.
pub(crate) struct SystemServiceClient {
    shards: Arc<ServiceShards>,
    reserved: CachePadded<AtomicUsize>,
}

impl SystemServiceClient {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn new() -> Self {
        Self::with_nonce(InstanceNonce::new(1))
    }

    /// Creates a service client whose per-shard generational slabs are seeded
    /// from `local_nonce` so restarted incarnations of the same `NodeId` start
    /// from disjoint `MessageId` / `SpawnId` spaces (`R08`).
    pub(crate) fn with_nonce(local_nonce: InstanceNonce) -> Self {
        // SplitMix64 avalanche fold to a non-zero 31-bit initial generation
        // (`1..=0x7FFF_FFFF`), preserving 2.14B randomized cross-incarnation seeds
        // while guaranteeing at least 2.14B slot reuses before `u32::MAX`
        // retirement (`R08`, `REQ-B2`).
        let mut z = local_nonce.as_u64().wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let base_gen = (((z as u32) ^ ((z >> 32) as u32)) & 0x7FFF_FFFF).max(1);
        Self {
            shards: Arc::new(std::array::from_fn(|idx| {
                let shard_gen = (base_gen.wrapping_add((idx as u32).wrapping_mul(0x0101_0101))
                    & 0x7FFF_FFFF)
                    .max(1);
                CachePadded::new(Mutex::new(SlotGenSlab::with_initial_gen(
                    idx as u8, shard_gen,
                )))
            })),
            reserved: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    pub(crate) fn register_waiter(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_service: ActorId,
    ) -> Result<(MessageId, ServiceResponse<'_>), ActorError> {
        let permit = sys
            .pending_quota()
            .try_acquire_internal_permit()
            .map_err(|_| {
                ActorError::with_message(
                    ErrorCode::TooManyPendingRequests,
                    "system internal pending-request quota exhausted",
                )
            })?;
        let max_service_pending = sys.config().max_system_pending_requests.max(1);
        let idx = crate::request::pending::local_shard_index(SERVICE_SHARDS - 1);
        let table = &self.shards[idx];
        let mut slots = table.lock().unwrap_or_else(|p| p.into_inner());
        // Pair with fail_all's scan so shutdown cannot strand a late registration.
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        // Bound retained, unconsumed replies across all shards, independently
        // of the shared internal quota released on completion.
        if self.reserved.fetch_add(1, Ordering::AcqRel) >= max_service_pending {
            self.reserved.fetch_sub(1, Ordering::Release);
            return Err(ActorError::with_message(
                ErrorCode::TooManyPendingRequests,
                format!(
                    "system service client exceeded max_system_pending_requests ({max_service_pending})"
                ),
            ));
        }
        let id = slots.insert(ServiceSlot {
            state: ServiceState::Waiting(Registration {
                peer,
                expected_nonce,
                expected_service,
                permit,
            }),
            waker: None,
        });
        drop(slots);
        let id = id.map_err(|_| {
            self.reserved.fetch_sub(1, Ordering::Release);
            ActorError::new(ErrorCode::TooManyPendingRequests)
        })?;
        Ok((
            id,
            ServiceResponse {
                table,
                reserved: &self.reserved,
                id,
            },
        ))
    }

    fn complete(
        &self,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        dest_actor: ActorId,
        msg_id: MessageId,
        result: ServiceReply,
    ) {
        let (registration, waker) = {
            let Some(table) = self.shards.get(msg_id.shard_index()) else {
                return;
            };
            let mut slots = table.lock().unwrap_or_else(|p| p.into_inner());
            let Some(slot) = slots.get_mut(msg_id) else {
                return;
            };
            let ServiceState::Waiting(r) = &slot.state else {
                return;
            };
            if r.peer != peer
                || r.expected_service != dest_actor
                || r.expected_nonce.is_some_and(|exp| peer_nonce != Some(exp))
            {
                return;
            }
            let old = std::mem::replace(&mut slot.state, ServiceState::Ready(result));
            (old, slot.waker.take())
        };
        drop(registration);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn complete_ok(
        &self,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        dest_actor: ActorId,
        msg_id: MessageId,
        payload: Bytes,
    ) {
        self.complete(peer, peer_nonce, dest_actor, msg_id, Ok(payload));
    }

    pub(crate) fn complete_err(
        &self,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        dest_actor: ActorId,
        msg_id: MessageId,
        error: RequestError,
    ) {
        let actor_err = match error {
            RequestError::Failed(e) => e,
            RequestError::Timeout => ActorError::new(ErrorCode::RequestTimeout),
            RequestError::ReceiverDown => ActorError::new(ErrorCode::RequestReceiverDown),
            RequestError::BrokenPromise => ActorError::new(ErrorCode::BrokenPromise),
            RequestError::MailboxFull => ActorError::new(ErrorCode::MailboxFull),
            RequestError::TooManyPendingRequests => {
                ActorError::new(ErrorCode::TooManyPendingRequests)
            }
            RequestError::SystemShutdown => ActorError::new(ErrorCode::ActorSystemShutdown),
            RequestError::RemoteLinkUnreachable => {
                ActorError::new(ErrorCode::RemoteLinkUnreachable)
            }
            RequestError::WriteQueueFull => ActorError::new(ErrorCode::WriteQueueFull),
            RequestError::NoRouteToReceivingNode => {
                ActorError::new(ErrorCode::NoRouteToReceivingNode)
            }
            RequestError::ActorUnpublished => ActorError::new(ErrorCode::ActorUnpublished),
        };
        self.complete(peer, peer_nonce, dest_actor, msg_id, Err(actor_err));
    }

    fn detach(&self, matches: impl Fn(&Registration) -> bool) -> Vec<PendingServiceWaiter> {
        let mut detached = Vec::new();
        for table in self.shards.iter() {
            let mut slots = table.lock().unwrap_or_else(|p| p.into_inner());
            for (id, slot) in slots.iter_mut() {
                if !matches!(&slot.state, ServiceState::Waiting(r) if matches(r)) {
                    continue;
                }
                let ServiceState::Waiting(r) =
                    std::mem::replace(&mut slot.state, ServiceState::Disconnecting)
                else {
                    unreachable!()
                };
                detached.push(PendingServiceWaiter {
                    shards: Arc::clone(&self.shards),
                    id,
                    permit: Some(r.permit),
                });
            }
        }
        detached
    }

    pub(crate) fn take_all_for_peer_incarnation(
        &self,
        peer: NodeId,
        old_nonce: Option<InstanceNonce>,
    ) -> Vec<PendingServiceWaiter> {
        self.detach(|r| {
            r.peer == peer && old_nonce.is_none_or(|n| r.expected_nonce.is_none_or(|en| en == n))
        })
    }

    pub(crate) fn dispatch_failed_waiters(waiters: Vec<PendingServiceWaiter>, error: ActorError) {
        for mut w in waiters {
            w.fail(error.clone());
        }
    }

    pub(crate) fn fail_all(&self, error: ActorError) {
        Self::dispatch_failed_waiters(self.detach(|_| true), error);
    }
}

/// Built-in reserved system service `RegistryServ (ActorId = 1)`.
pub(crate) struct RegistryServ;

impl RegistryServ {
    /// Handles an inbound `WireFrame::Request` targeting `ActorId::REGISTRY_SERV`.
    pub(crate) fn handle_inbound_request(
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        ingress_session_id: Option<u64>,
        req: RequestFrame,
    ) {
        let dest_actor = req.source_actor.unwrap_or(ActorId::REGISTRY_SERV);
        let reply_err = match Self::execute_request(sys, &req) {
            Ok(wire) => {
                let exact_resp_len = FRAME_HEADER_LEN
                    .saturating_add(24)
                    .saturating_add(wire.encoded_len());
                if exact_resp_len > sys.config().max_frame_size {
                    ActorError::new(ErrorCode::FrameTooLarge)
                } else {
                    // `W3R2-P1`: Encode `ResponseOk` directly into a single pre-sized
                    // frame buffer without an intermediate payload `BytesMut`.
                    let mut frame_buf = BytesMut::with_capacity(exact_resp_len);
                    let mut enc = EncodeCtx::new(sys);
                    match WireFrame::encode_response_ok_in_place(
                        &mut frame_buf,
                        &mut enc,
                        Some(ActorId::REGISTRY_SERV),
                        dest_actor,
                        req.message_id,
                        req.priority,
                        |dst, ctx| {
                            ctx.check_additional_budget(dst, wire.encoded_len())?;
                            wire.encode_wire(dst);
                            Ok(())
                        },
                    ) {
                        Ok(()) => match sys.remote_manager().send_control_bytes_or_routed_session(
                            sys,
                            peer,
                            peer_nonce,
                            ingress_session_id,
                            frame_buf.freeze(),
                        ) {
                            Ok(()) => return,
                            // `W3R3-B1`: Routed `ResponseOk` may exceed `max_frame_size`
                            // after adding the 23B `ReservedRouted` header; bounce a
                            // compact `ResponseErr(FrameTooLarge)` immediately instead of
                            // leaving the caller hanging until `remote_lookup_timeout`.
                            Err(err) if err.code == ErrorCode::FrameTooLarge => {
                                ActorError::new(ErrorCode::FrameTooLarge)
                            }
                            Err(_) => return,
                        },
                        Err(err) if err.code == ErrorCode::FrameTooLarge => {
                            ActorError::new(ErrorCode::FrameTooLarge)
                        }
                        Err(err) => err,
                    }
                }
            }
            Err(error) => error,
        };

        let err_code = reply_err.code;
        let has_msg = reply_err.message.is_some();
        let response_frame = WireFrame::ResponseErr(ResponseErrFrame {
            source_actor: Some(ActorId::REGISTRY_SERV),
            dest_actor,
            message_id: req.message_id,
            priority: req.priority,
            error: RequestError::Failed(reply_err),
        });
        // `W2R7-B7` & `W3R4-B1`: Enforce session_id isolation on RegistryServ
        // replies; if an oversized diagnostic message exceeds `max_frame_size`
        // (direct or routed), retry once with the diagnostic text stripped so
        // callers fail fast with the exact `ErrorCode` instead of hanging until
        // `remote_lookup_timeout`.
        if sys
            .remote_manager()
            .send_control_frame_or_routed_session(
                sys,
                peer,
                peer_nonce,
                ingress_session_id,
                &response_frame,
            )
            .is_err()
            && has_msg
        {
            let stripped = WireFrame::ResponseErr(ResponseErrFrame {
                source_actor: Some(ActorId::REGISTRY_SERV),
                dest_actor,
                message_id: req.message_id,
                priority: req.priority,
                error: RequestError::Failed(ActorError::new(err_code)),
            });
            let _ = sys.remote_manager().send_control_frame_or_routed_session(
                sys,
                peer,
                peer_nonce,
                ingress_session_id,
                &stripped,
            );
        }
    }

    fn execute_request(sys: &ActorSystem, req: &RequestFrame) -> Result<WireActorRef, ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if req.protocol_id != REGISTRY_SERV_PROTOCOL_ID
            || req.protocol_version != REGISTRY_SERV_PROTOCOL_VERSION
            || req.codec_id != REGISTRY_SERV_CODEC_ID
        {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                "invalid RegistryServ protocol metadata",
            ));
        }

        let mut src: &[u8] = &req.payload;
        let mut dec = DecodeCtx::new(sys);
        let export_table = sys.remote_manager().export_table();

        let resolved = match req.variant_id {
            VARIANT_GET_DEFAULT => {
                let endpoint = AdvertisedEndpoint::wire_decode(&mut src, &mut dec)?;
                let proto_id = ProtocolId::new(u64::wire_decode(&mut src, &mut dec)?);
                let proto_ver = ProtocolVersion::new(u32::wire_decode(&mut src, &mut dec)?);
                let codec_id = CodecId::new(u16::wire_decode(&mut src, &mut dec)?);
                if !src.is_empty() {
                    return Err(ActorError::new(ErrorCode::SerializationFailed));
                }
                export_table.lookup_default(endpoint, proto_id, proto_ver, codec_id)?
            }
            VARIANT_LOOKUP_NAMED => {
                let endpoint = Option::<AdvertisedEndpoint>::wire_decode(&mut src, &mut dec)?;
                // Borrow `&str` directly from the wire buffer without allocating a temporary `String` (`W3-B4`).
                let name_len = crate::codec::wire_buf::get_u32_le(&mut src)? as usize;
                dec.check_collection_len(name_len, src.len(), 1)?;
                let name_raw = crate::codec::wire_buf::take_slice(&mut src, name_len)?;
                let name = crate::codec::wire_buf::validate_utf8(name_raw).map_err(|e| {
                    ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        format!("invalid UTF-8 in RegistryServ name: {e}"),
                    )
                })?;
                let proto_id = ProtocolId::new(u64::wire_decode(&mut src, &mut dec)?);
                let proto_ver = ProtocolVersion::new(u32::wire_decode(&mut src, &mut dec)?);
                let codec_id = CodecId::new(u16::wire_decode(&mut src, &mut dec)?);
                if !src.is_empty() {
                    return Err(ActorError::new(ErrorCode::SerializationFailed));
                }
                export_table.lookup_named(endpoint, name, proto_id, proto_ver, codec_id)?
            }
            other => {
                return Err(ActorError::with_message(
                    ErrorCode::ProtocolMismatch,
                    format!("unknown RegistryServ variant {other}"),
                ));
            }
        };

        Ok(resolved.wire)
    }

    /// Queries the default published actor at `config` (`remote_actor`).
    pub(crate) async fn query_default<P: RemoteProtocol>(
        sys: &ActorSystem,
        config: ConnectConfig,
    ) -> Result<WireActorRef, ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        let overall = config
            .overall_timeout
            .unwrap_or(sys.config().remote_lookup_timeout);
        let target_label = config.target.to_string();

        tokio::time::timeout(overall, async {
            let (peer_node_id, endpoint) =
                sys.remote_manager().connect_resolved(sys, &config).await?;
            if peer_node_id == sys.node_id() {
                let resolved = sys.remote_manager().export_table().lookup_default(
                    endpoint,
                    P::PROTOCOL_ID,
                    P::PROTOCOL_VERSION,
                    P::CODEC_ID,
                )?;
                return Ok(resolved.wire);
            }

            let payload_hint = endpoint.wire_size_hint() + 14;
            Self::send_registry_rpc(
                sys,
                peer_node_id,
                VARIANT_GET_DEFAULT,
                payload_hint,
                |dst, enc| {
                    endpoint.wire_encode(dst, enc)?;
                    P::PROTOCOL_ID.as_u64().wire_encode(dst, enc)?;
                    P::PROTOCOL_VERSION.as_u32().wire_encode(dst, enc)?;
                    P::CODEC_ID.as_u16().wire_encode(dst, enc)?;
                    Ok(())
                },
            )
            .await
        })
        .await
        .map_err(|_| {
            ActorError::with_message(
                ErrorCode::ConnectionTimeout,
                format!("remote_actor({target_label}) timed out after {overall:?}"),
            )
        })?
    }

    /// Queries a named exported actor on `target` (`remote_lookup`), supporting
    /// `ConnectConfig`, `AdvertisedEndpoint`, `SocketAddr`, or already-connected
    /// `NodeId` (Q77).
    pub(crate) async fn query_named<P: RemoteProtocol>(
        sys: &ActorSystem,
        target: RemoteTarget,
        name: &str,
    ) -> Result<WireActorRef, ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        let overall = match &target {
            RemoteTarget::Connect(cfg) => cfg
                .overall_timeout
                .unwrap_or(sys.config().remote_lookup_timeout),
            _ => sys.config().remote_lookup_timeout,
        };

        tokio::time::timeout(overall, async {
            let (peer_node_id, bound_endpoint) = match target {
                RemoteTarget::Node(nid) => (nid, None),
                RemoteTarget::Connect(cfg) => {
                    let (nid, ep) = sys.remote_manager().connect_resolved(sys, &cfg).await?;
                    (nid, Some(ep))
                }
                RemoteTarget::Advertised(ep) => {
                    let nid = sys.remote_manager().connect_to_advertised(sys, ep).await?;
                    (nid, Some(ep))
                }
                RemoteTarget::Host {
                    host,
                    port,
                    transport,
                } => {
                    let (nid, ep) = sys
                        .remote_manager()
                        .connect_to_host(sys, host, port, transport)
                        .await?;
                    (nid, Some(ep))
                }
            };

            if peer_node_id == sys.node_id() {
                let resolved = sys.remote_manager().export_table().lookup_named(
                    bound_endpoint,
                    name,
                    P::PROTOCOL_ID,
                    P::PROTOCOL_VERSION,
                    P::CODEC_ID,
                )?;
                return Ok(resolved.wire);
            }

            if name.len() > crate::constants::MAX_COLLECTION_LEN {
                return Err(ActorError::with_message(
                    ErrorCode::CollectionTooLarge,
                    format!(
                        "remote_lookup name length {} exceeds MAX_COLLECTION_LEN ({})",
                        name.len(),
                        crate::constants::MAX_COLLECTION_LEN
                    ),
                ));
            }
            let payload_hint = bound_endpoint
                .wire_size_hint()
                .saturating_add(4)
                .saturating_add(name.len())
                .saturating_add(14);
            Self::send_registry_rpc(
                sys,
                peer_node_id,
                VARIANT_LOOKUP_NAMED,
                payload_hint,
                |dst, enc| {
                    bound_endpoint.wire_encode(dst, enc)?;
                    // Encode `&str` directly without allocating a temporary `String` (`P6`).
                    enc.consume_collection_elements(name.len())?;
                    let str_bytes = 4usize.saturating_add(name.len());
                    enc.check_additional_budget(dst, str_bytes)?;
                    crate::codec::wire_buf::put_u32_le(dst, name.len() as u32);
                    crate::codec::wire_buf::put_bytes(dst, name.as_bytes());
                    P::PROTOCOL_ID.as_u64().wire_encode(dst, enc)?;
                    P::PROTOCOL_VERSION.as_u32().wire_encode(dst, enc)?;
                    P::CODEC_ID.as_u16().wire_encode(dst, enc)?;
                    Ok(())
                },
            )
            .await
        })
        .await
        .map_err(|_| {
            ActorError::with_message(
                ErrorCode::ConnectionTimeout,
                format!("remote_lookup(`{name}`) timed out after {overall:?}"),
            )
        })?
    }

    async fn send_registry_rpc<F>(
        sys: &ActorSystem,
        peer: NodeId,
        variant_id: VariantId,
        payload_hint: usize,
        encode_payload: F,
    ) -> Result<WireActorRef, ActorError>
    where
        F: FnOnce(&mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>,
    {
        let mgr = sys.remote_manager();
        // `W2R2-B9`: Single atomic direct-vs-indirect resolution so a
        // concurrent direct connect preserves exact `peer_nonce` pinning.
        let (direct_conn, peer_nonce) = match mgr.resolve_direct_or_indirect_hop(sys, peer) {
            Some(crate::remote::manager::HopTarget::Direct(conn)) => {
                let nonce = conn.peer_nonce();
                (Some(conn), Some(nonce))
            }
            Some(crate::remote::manager::HopTarget::Indirect(_)) => (None, None),
            None => {
                return Err(ActorError::with_message(
                    ErrorCode::NoRouteToReceivingNode,
                    format!("no active connection or static route to peer node {peer}"),
                ));
            }
        };

        // `W3R3-B2`: Validate exact total frame length BEFORE acquiring a
        // waiter slot or pre-allocating `req_buf` so oversized requests never
        // allocate unbounded heap buffers or churn `SystemServiceClient`.
        let exact_frame_len = FRAME_HEADER_LEN
            .saturating_add(46)
            .saturating_add(payload_hint);
        if exact_frame_len > sys.config().max_frame_size {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!(
                    "RegistryServ request frame size {exact_frame_len} exceeds max_frame_size ({})",
                    sys.config().max_frame_size
                ),
            ));
        }

        let (msg_id, rx) = mgr.system_service_client().register_waiter(
            sys,
            peer,
            peer_nonce,
            ActorId::REGISTRY_SERV,
        )?;
        // `W3R2-B2` & `W3R2-P1`: Encode the full `Request` wire frame directly
        // into one pre-sized buffer so total frame length enforces
        // `max_frame_size` (preserving exact `FrameTooLarge`) with zero
        // intermediate payload copy.
        let mut req_buf = BytesMut::with_capacity(exact_frame_len);
        let mut enc = EncodeCtx::new(sys);
        WireFrame::encode_request_in_place(
            &mut req_buf,
            &mut enc,
            Some(ActorId::REGISTRY_SERV),
            ActorId::REGISTRY_SERV,
            ExportGeneration::INITIAL,
            REGISTRY_SERV_PROTOCOL_ID,
            REGISTRY_SERV_PROTOCOL_VERSION,
            REGISTRY_SERV_CODEC_ID,
            msg_id,
            Priority::High,
            |dst, ctx| {
                encode_payload(dst, ctx)?;
                Ok(variant_id)
            },
        )?;
        let encoded_req = req_buf.freeze();

        if let Some(ref conn) = direct_conn {
            match conn.send_control_bytes_or_return(encoded_req) {
                Ok(()) => {}
                Err((_, returned)) if conn.is_writes_retired() => {
                    mgr.send_control_bytes_or_routed_session(
                        sys,
                        peer,
                        Some(peer_nonce.expect("direct nonce present")),
                        conn.session_id(),
                        returned,
                    )?;
                }
                Err((err, _)) => {
                    let code = if err == crate::error::SendError::NoRouteToReceivingNode {
                        ErrorCode::NoRouteToReceivingNode
                    } else {
                        ErrorCode::RemoteLinkUnreachable
                    };
                    return Err(ActorError::with_message(
                        code,
                        format!("failed to send RegistryServ request to {peer}: {err}"),
                    ));
                }
            }
        } else {
            mgr.send_control_bytes_or_routed_session(sys, peer, None, None, encoded_req)?;
        }

        let reply_bytes = rx.await?;
        let mut rd: &[u8] = &reply_bytes;
        let wire = WireActorRef::decode_wire(&mut rd)?;
        if !rd.is_empty() {
            return Err(ActorError::new(ErrorCode::SerializationFailed));
        }
        if wire.addr.node_id != peer {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "RegistryServ on {peer} returned spoofed actor address {} belonging to another node",
                    wire.addr
                ),
            ));
        }
        Ok(wire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn service_response_is_generation_bound_and_cancel_safe() {
        let sys = ActorSystem::new(Default::default()).unwrap();
        let client = SystemServiceClient::new();
        let peer = NodeId::new(2);
        let nonce = Some(InstanceNonce::new(3));
        let service = ActorId::REGISTRY_SERV;
        let register = || client.register_waiter(&sys, peer, nonce, service).unwrap();
        let (stale, cancelled) = register();
        drop(cancelled);
        assert_eq!(sys.pending_quota().active_internal(), 0);

        let (id, mut rx) = register();
        assert_ne!(stale, id);
        assert_eq!(stale.slot_index(), id.slot_index());
        let wrong = Bytes::from_static(b"wrong");
        client.complete_ok(peer, nonce, service, stale, wrong.clone());
        client.complete_ok(NodeId::new(4), nonce, service, id, wrong.clone());
        client.complete_ok(peer, None, service, id, wrong.clone());
        client.complete_ok(peer, nonce, ActorId::SPAWN_SERV, id, wrong);
        assert_eq!(sys.pending_quota().active_internal(), 1);
        std::future::poll_fn(|cx| {
            assert!(Pin::new(&mut rx).poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        client.complete_ok(peer, nonce, service, id, Bytes::from_static(b"right"));
        client.complete_err(peer, nonce, service, id, RequestError::Timeout);
        assert_eq!(sys.pending_quota().active_internal(), 0);
        assert_eq!(rx.await.unwrap(), "right");

        let (_, aborted) = register();
        let snapshot = client.take_all_for_peer_incarnation(peer, nonce);
        drop(aborted);
        let (live_id, live) = register();
        SystemServiceClient::dispatch_failed_waiters(
            snapshot,
            ActorError::new(ErrorCode::RemoteLinkUnreachable),
        );
        assert_eq!(sys.pending_quota().active_internal(), 1);
        client.complete_err(peer, nonce, service, live_id, RequestError::Timeout);
        assert_eq!(live.await.unwrap_err().code, ErrorCode::RequestTimeout);
        assert_eq!(sys.pending_quota().active_internal(), 0);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn service_slot_capacity_spans_threads_and_tracks_unconsumed_replies() {
        const LIMIT: usize = 8;
        let sys = ActorSystem::new(crate::config::ActorSystemConfig {
            max_system_pending_requests: LIMIT,
            ..Default::default()
        })
        .unwrap();
        let client = SystemServiceClient::new();
        let peer = NodeId::new(2);
        let service = ActorId::REGISTRY_SERV;
        let register = || client.register_waiter(&sys, peer, None, service);
        let pending: Vec<_> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..LIMIT).map(|_| scope.spawn(register)).collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap().unwrap())
                .collect()
        });
        assert_eq!(sys.pending_quota().active_internal(), LIMIT);
        assert_eq!(
            register().err().unwrap().code,
            ErrorCode::TooManyPendingRequests
        );
        for (id, _) in &pending {
            client.complete_ok(peer, None, service, *id, Bytes::new());
        }
        assert_eq!(sys.pending_quota().active_internal(), 0);
        assert_eq!(
            register().err().unwrap().code,
            ErrorCode::TooManyPendingRequests
        );
        drop(pending);
        let (id, rx) = register().unwrap();
        client.complete_ok(peer, None, service, id, Bytes::new());
        rx.await.unwrap();
        assert_eq!(client.reserved.load(Ordering::Acquire), 0);
        sys.shutdown().await.unwrap();
        assert_eq!(
            register().err().unwrap().code,
            ErrorCode::ActorSystemShutdown
        );
        assert_eq!(sys.pending_quota().active_internal(), 0);
    }

    #[tokio::test]
    async fn service_disconnect_claims_only_the_old_incarnation_and_wakes_the_waiter() {
        let sys = ActorSystem::new(Default::default()).unwrap();
        let client = SystemServiceClient::new();
        let peer = NodeId::new(2);
        let service = ActorId::SPAWN_SERV;
        let old = Some(InstanceNonce::new(3));
        let (id, rx) = client.register_waiter(&sys, peer, old, service).unwrap();
        let (_, next) = client
            .register_waiter(&sys, peer, Some(InstanceNonce::new(4)), service)
            .unwrap();
        let snapshot = client.take_all_for_peer_incarnation(peer, old);
        assert_eq!(snapshot.len(), 1);
        client.complete_ok(peer, old, service, id, Bytes::new());
        let finish = async {
            SystemServiceClient::dispatch_failed_waiters(
                snapshot,
                ActorError::new(ErrorCode::NoRouteToReceivingNode),
            );
        };
        let (answer, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(biased; rx, finish)
        })
        .await
        .unwrap();
        assert_eq!(answer.unwrap_err().code, ErrorCode::NoRouteToReceivingNode);
        assert_eq!(sys.pending_quota().active_internal(), 1);
        client.fail_all(ActorError::new(ErrorCode::ActorSystemShutdown));
        assert_eq!(next.await.unwrap_err().code, ErrorCode::ActorSystemShutdown);
        assert_eq!(sys.pending_quota().active_internal(), 0);
        assert_eq!(client.reserved.load(Ordering::Acquire), 0);
        assert!(client.shards.iter().all(|t| t.lock().unwrap().len() == 0));
        sys.shutdown().await.unwrap();
    }

    #[test]
    fn req_b2_system_service_client_with_nonce_never_seeds_saturated_gen() {
        let mut nonces: Vec<u64> = vec![
            0,
            1,
            2,
            42,
            0x7FFF_FFFF,
            0x8000_0000,
            u32::MAX as u64,
            u64::MAX - 1,
            u64::MAX,
        ];
        nonces.extend(100u64..600u64);

        for raw in nonces {
            let client = SystemServiceClient::with_nonce(InstanceNonce::new(raw));
            for (shard_idx, shard) in client.shards.iter().enumerate() {
                let mut slab = shard.lock().unwrap();
                let id1 = slab
                    .insert(ServiceSlot {
                        state: ServiceState::Disconnecting,
                        waker: None,
                    })
                    .ok()
                    .expect("fresh slab insert");
                assert_eq!(id1.shard_index(), shard_idx);
                assert_eq!(id1.slot_index(), 0);
                assert!(
                    (1..=0x7FFF_FFFF).contains(&id1.generation()),
                    "nonce {raw} shard {shard_idx} seeded out-of-range gen {}",
                    id1.generation()
                );
                assert!(slab.remove(id1).is_some());
                let id2 = slab
                    .insert(ServiceSlot {
                        state: ServiceState::Disconnecting,
                        waker: None,
                    })
                    .ok()
                    .expect("reused slab insert");
                assert_eq!(
                    id2.slot_index(),
                    0,
                    "nonce {raw} shard {shard_idx} unexpectedly retired slot 0 on first use"
                );
                assert_eq!(id2.generation(), id1.generation() + 1);
                assert!(slab.remove(id2).is_some());
            }
        }
    }

    #[tokio::test]
    async fn w3_b4_registry_serv_borrowed_name_lookup_and_invalid_utf8_rejection() {
        use crate::config::{ActorSystemConfig, ListenConfig};
        use crate::id::{ApplicationId, ExportGeneration};
        use crate::mailbox::Priority;
        use crate::remote::AdvertisedEndpoint;
        use crate::remote::frame::RequestFrame;
        use crate::request::MessageId;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let sys = ActorSystem::new(ActorSystemConfig {
            application_id: ApplicationId::new(310),
            ..Default::default()
        })
        .unwrap();
        let ep = sys
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let make_req = |raw_name_bytes: &[u8], trailing: &[u8]| {
            let mut payload = BytesMut::new();
            let mut enc = EncodeCtx::new(&sys);
            Option::<AdvertisedEndpoint>::Some(ep)
                .wire_encode(&mut payload, &mut enc)
                .unwrap();
            crate::codec::wire_buf::put_u32_le(&mut payload, raw_name_bytes.len() as u32);
            crate::codec::wire_buf::put_bytes(&mut payload, raw_name_bytes);
            1u64.wire_encode(&mut payload, &mut enc).unwrap();
            1u32.wire_encode(&mut payload, &mut enc).unwrap();
            1u16.wire_encode(&mut payload, &mut enc).unwrap();
            payload.extend_from_slice(trailing);
            RequestFrame {
                source_actor: Some(ActorId::REGISTRY_SERV),
                dest_actor: ActorId::REGISTRY_SERV,
                export_gen: ExportGeneration::INITIAL,
                protocol_id: REGISTRY_SERV_PROTOCOL_ID,
                protocol_version: REGISTRY_SERV_PROTOCOL_VERSION,
                codec_id: REGISTRY_SERV_CODEC_ID,
                variant_id: VARIANT_LOOKUP_NAMED,
                message_id: MessageId::from_raw(1),
                priority: Priority::High,
                payload: payload.freeze(),
            }
        };

        // 1. Valid multi-byte UTF-8 name passes borrowed UTF-8 decode and reaches ExportTable.
        let valid_err = RegistryServ::execute_request(&sys, &make_req("svc_αβγ".as_bytes(), &[]))
            .expect_err("unknown valid UTF-8 name must return ActorNotExported");
        assert_eq!(valid_err.code, ErrorCode::ActorNotExported);

        // 2. Invalid UTF-8 bytes are rejected with SerializationFailed before ExportTable lookup.
        let utf8_err = RegistryServ::execute_request(&sys, &make_req(&[0xFF, 0xFE], &[]))
            .expect_err("invalid UTF-8 name must fail with SerializationFailed");
        assert_eq!(utf8_err.code, ErrorCode::SerializationFailed);

        // 3. Trailing bytes after codec_id are rejected with SerializationFailed.
        let trail_err = RegistryServ::execute_request(&sys, &make_req(b"svc", &[0xAA]))
            .expect_err("trailing bytes must fail with SerializationFailed");
        assert_eq!(trail_err.code, ErrorCode::SerializationFailed);

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w3r2_b2_remote_lookup_frame_too_large_direct_and_routed_preserves_error_and_link() {
        use crate::actor::{Actor, Context, HandlerDispatch};
        use crate::codec::RemoteProtocol;
        use crate::config::{ActorSystemConfig, ListenConfig};
        use crate::id::{
            ApplicationId, CodecId, DeterministicIdentityGenerator, ProtocolId, ProtocolVersion,
            VariantId,
        };
        use crate::protocol::{Payload, Protocol, RequestMessage, stable_protocol_id};
        use crate::request::promise::RawReplyRoute;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};
        use std::time::Duration;

        #[derive(Clone, Debug)]
        struct PingReq(u32);
        #[derive(Clone, Debug)]
        enum MiniProto {
            Ping(PingReq),
        }
        impl Protocol for MiniProto {
            const WIRE_NAME: &'static str = "raf.test.registry_serv.w3r2_b2";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Ping(PingReq(0)),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
            fn is_request_variant(&self) -> Option<bool> {
                Some(true)
            }
        }
        impl RequestMessage<MiniProto> for PingReq {
            type Reply = u32;
            const VARIANT_ID: VariantId = VariantId::new(1);
            fn into_protocol(self) -> MiniProto {
                MiniProto::Ping(self)
            }
            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<u32, ActorError> {
                u32::wire_decode(src, ctx)
            }
        }
        impl RemoteProtocol for MiniProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                let Self::Ping(PingReq(v)) = msg;
                v.wire_encode(dst, ctx)?;
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(PingReq(u32::wire_decode(src, ctx)?)))
            }
            fn encode_reply_for_variant(
                variant_id: VariantId,
                reply: &dyn std::any::Any,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                reply
                    .downcast_ref::<u32>()
                    .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?
                    .wire_encode(dst, ctx)
            }
        }
        struct MiniActor;
        impl Actor for MiniActor {
            type Protocol = MiniProto;
        }
        impl HandlerDispatch for MiniActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                payload: Payload<MiniProto>,
                reply: Option<RawReplyRoute>,
            ) {
                if let Payload::Owned(MiniProto::Ping(PingReq(v))) = payload
                    && let Some(r) = reply
                {
                    r.deliver(v + 1);
                }
            }
            fn dispatch_async(
                &mut self,
                ctx: &mut Context<Self>,
                payload: Payload<MiniProto>,
                reply: Option<RawReplyRoute>,
            ) -> impl std::future::Future<Output = ()> + Send {
                self.dispatch_sync(ctx, payload, reply);
                std::future::ready(())
            }
        }

        let mk_sys = |node: u64| {
            let mut cfg = ActorSystemConfig {
                application_id: ApplicationId::new(311),
                max_frame_size: 256,
                max_write_queue_bytes: 64 * 1024,
                allow_indirect_routing: true,
                ..Default::default()
            };
            cfg.node_id_generator = Some(Arc::new(DeterministicIdentityGenerator::new(
                node,
                node * 100,
            )));
            ActorSystem::new(cfg).unwrap()
        };
        let srv = mk_sys(1);
        let relay = mk_sys(2);
        let cli = mk_sys(3);
        let lo = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let ep_srv = srv.open(ListenConfig::tcp(lo)).await.unwrap();
        let ep_relay = relay.open(ListenConfig::tcp(lo)).await.unwrap();

        let actor = srv.spawn_ready(MiniActor).await.unwrap();
        srv.publish_named("ok_svc", actor.clone(), ep_srv)
            .await
            .unwrap();

        // `W3R3-B1`: Listener with 175-byte DNS host -> `wire.encoded_len() = 215`,
        // direct `ResponseOk` = `8 + 24 + 215 = 247 <= 256`,
        // routed `ResponseOk` = `247 + 23 = 270 > 256` (must bounce `FrameTooLarge` fast!).
        let routed_overflow_host =
            format!("{}.{}.{}", "a".repeat(55), "b".repeat(55), "c".repeat(63));
        assert_eq!(routed_overflow_host.len(), 175);
        let ep_long_routed = srv
            .open(ListenConfig::tcp(lo).with_advertised_host(routed_overflow_host, 0))
            .await
            .unwrap();
        srv.publish_named("long_host_rt", actor.clone(), ep_long_routed)
            .await
            .unwrap();

        // Listener with 187-byte DNS host -> `wire.encoded_len() = 227`,
        // direct `ResponseOk` = `8 + 24 + 227 = 259 > 256` (must bounce compact `FrameTooLarge`!).
        let direct_overflow_host = format!(
            "{}.{}.{}.test",
            "a".repeat(60),
            "b".repeat(60),
            "c".repeat(60)
        );
        assert_eq!(direct_overflow_host.len(), 187);
        let ep_long_direct = srv
            .open(ListenConfig::tcp(lo).with_advertised_host(direct_overflow_host, 0))
            .await
            .unwrap();
        srv.publish_named("long_host_dir", actor, ep_long_direct)
            .await
            .unwrap();

        // 1. Direct link: `name` of 200 bytes fits inner payload (< 256 B),
        //    but full `FrameHeader(8) + RequestFrame(46) + payload(219) = 273 > 256`!
        //    Must return `FrameTooLarge` (NOT `RemoteLinkUnreachable`) and keep link healthy.
        let srv_nid = cli.connect(ep_srv.addr).await.unwrap();
        assert_eq!(srv_nid, srv.node_id());
        let direct_too_big = "d".repeat(200);
        let err = cli
            .remote_lookup::<MiniProto>(srv_nid, &direct_too_big)
            .await
            .expect_err("direct oversized lookup must return FrameTooLarge");
        assert_eq!(err.code, ErrorCode::FrameTooLarge);

        // `W3R3-B2`: Lookup name > MAX_COLLECTION_LEN is rejected upfront before pre-allocation.
        let huge_name = "x".repeat(crate::constants::MAX_COLLECTION_LEN + 1);
        let huge_err = cli
            .remote_lookup::<MiniProto>(srv_nid, &huge_name)
            .await
            .expect_err("lookup name exceeding MAX_COLLECTION_LEN must return CollectionTooLarge");
        assert_eq!(huge_err.code, ErrorCode::CollectionTooLarge);

        // `W3R3-B1` (direct): `long_host_rt` fits direct `ResponseOk` (247 <= 256),
        // while `long_host_dir` overflows direct `ResponseOk` (259 > 256) and bounces fast!
        let _dir_long_ok = cli
            .remote_lookup::<MiniProto>(srv_nid, "long_host_rt")
            .await
            .expect("175B advertised_host fits direct ResponseOk");
        let dir_resp_err = tokio::time::timeout(
            Duration::from_secs(2),
            cli.remote_lookup::<MiniProto>(srv_nid, "long_host_dir"),
        )
        .await
        .expect("direct oversized ResponseOk must bounce fast without hanging")
        .expect_err("direct oversized ResponseOk must return FrameTooLarge");
        assert_eq!(dir_resp_err.code, ErrorCode::FrameTooLarge);

        // `W3R4-B1` (direct): Valid 170-byte unknown lookup name fits request
        // (243 <= 256 B), but server `ActorNotExported` message (`222 B`) makes
        // full `ResponseErr` `262 > 256 B`; stripped retry must deliver
        // `ActorNotExported` immediately instead of hanging 10s!
        let long_missing_dir = "n".repeat(170);
        let missing_dir_err = tokio::time::timeout(
            Duration::from_secs(2),
            cli.remote_lookup::<MiniProto>(srv_nid, &long_missing_dir),
        )
        .await
        .expect("W3R4-B1: direct oversized ResponseErr must strip message and reply fast")
        .expect_err("unknown 170B name must fail with ActorNotExported");
        assert_eq!(missing_dir_err.code, ErrorCode::ActorNotExported);

        // Link remains completely healthy and serves normal lookup immediately.
        let proxy = cli
            .remote_lookup::<MiniProto>(srv_nid, "ok_svc")
            .await
            .unwrap();
        let reply = cli
            .async_client()
            .mail(PingReq(41))
            .request(&proxy, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(reply, 42);
        drop(proxy);
        cli.shutdown().await.unwrap();

        // 2. Routed link (`cli_r -> relay -> srv`):
        //    `name` of 175 bytes produces direct frame `8 + 46 + (1 + 4 + 175 + 14) = 248 <= 256`,
        //    but wrapping in `ReservedRouted (+23 B)` produces `271 > 256`!
        let cli_r = mk_sys(4);
        let _ = relay.connect(ep_srv.addr).await.unwrap();
        let relay_nid = cli_r.connect(ep_relay.addr).await.unwrap();
        cli_r.add_route(srv.node_id(), relay_nid).unwrap();
        srv.add_route(cli_r.node_id(), relay_nid).unwrap();

        let routed_too_big = "r".repeat(175);
        let err = cli_r
            .remote_lookup::<MiniProto>(srv.node_id(), &routed_too_big)
            .await
            .expect_err("routed oversized lookup must return FrameTooLarge");
        assert_eq!(err.code, ErrorCode::FrameTooLarge);

        // `W3R3-B1` (routed): `long_host_rt` fits direct `ResponseOk` (247 <= 256),
        // but wrapping in `ReservedRouted (+23 B = 270 > 256)` must immediately bounce
        // compact `ResponseErr(FrameTooLarge)` instead of hanging until timeout!
        let rt_resp_err = tokio::time::timeout(
            Duration::from_secs(2),
            cli_r.remote_lookup::<MiniProto>(srv.node_id(), "long_host_rt"),
        )
        .await
        .expect("W3R3-B1: routed oversized ResponseOk must bounce immediately without hanging")
        .expect_err("W3R3-B1: routed oversized ResponseOk must return FrameTooLarge");
        assert_eq!(rt_resp_err.code, ErrorCode::FrameTooLarge);

        // `W3R4-B1` (routed): Valid 150-byte unknown lookup name fits routed
        // request (`223 + 23 = 246 <= 256 B`), but server `ActorNotExported`
        // message makes routed `ResponseErr` `242 + 23 = 265 > 256 B`; stripped
        // retry must deliver `ActorNotExported` immediately!
        let long_missing_rt = "q".repeat(150);
        let missing_rt_err = tokio::time::timeout(
            Duration::from_secs(2),
            cli_r.remote_lookup::<MiniProto>(srv.node_id(), &long_missing_rt),
        )
        .await
        .expect("W3R4-B1: routed oversized ResponseErr must strip message and reply fast")
        .expect_err("unknown 150B routed name must fail with ActorNotExported");
        assert_eq!(missing_rt_err.code, ErrorCode::ActorNotExported);

        // Routed path remains healthy and resolves `ok_svc` cleanly.
        let routed_proxy = cli_r
            .remote_lookup::<MiniProto>(srv.node_id(), "ok_svc")
            .await
            .unwrap();
        let r_reply = cli_r
            .async_client()
            .mail(PingReq(99))
            .request(&routed_proxy, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(r_reply, 100);

        drop(routed_proxy);
        cli_r.shutdown().await.unwrap();
        relay.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }
}
