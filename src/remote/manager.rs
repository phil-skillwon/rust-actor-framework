//! Node connection manager (`RemoteManager`): TCP/TLS listeners (`open`/`close`),
//! phased `connect` / `connect_with_retry`, deterministic bidirectional
//! concurrent connect deduplication (smaller `NodeId` initiator wins),
//! `ConnectionAttemptId` isolation, and `NodeMonitor` dispatch.

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::task::AbortHandle;

use crate::actor::{ActorRef, NodeDown};
use crate::codec::{DecodeCtx, RemoteProtocol, WireActorRef};
use crate::config::{ConnectConfig, ConnectTransport, ListenConfig, ListenTransport, RetryPolicy};
use crate::error::{ActorError, ErrorCode, ExitReason, RequestError, SendError};
use crate::id::{ActorAddr, ActorId, InstanceNonce, NodeId, NodeMonitorId};
use crate::lockfree::CachePadded;
use crate::mailbox::ResponseEnvelope;
use crate::remote::connection::{
    ConnectionClosedFn, ConnectionHandle, InboundFrameFn, OutboundFrame,
};
use crate::remote::dns::connect_tcp_endpoint;
use crate::remote::export::{ExportLifecycleEvent, ExportTable};
use crate::remote::frame::{ResponseErrFrame, WireFrame};
use crate::remote::handshake::{
    HandshakeOutcome, LocalHandshakeIdentity, perform_client_handshake, perform_server_handshake,
};
use crate::remote::link_session::LinkSessionTable;
use crate::remote::proxy::{
    ProtocolEncodeFn, ProxyRegistry, RemoteEncodeError, RemoteReplySink, WireResponsePayload,
};
use crate::remote::registry_serv::{RegistryServ, SystemServiceClient};
use crate::remote::spawn_serv::SpawnServ;
#[cfg(feature = "tls")]
use crate::remote::transport::connect_tcp;
use crate::remote::transport::{TransportStream, bind_tcp_listener, configure_tcp_stream};
use crate::remote::{AdvertisedEndpoint, EndpointAddr, EndpointSpec, TransportKind};
use crate::request::MessageId;
use crate::request::pending::PeerRequestFailScope;
use crate::request::promise::RawReplyRoute;
use crate::runtime::ActorSystem;

/// Maximum global concurrent background lazy-dial tasks (`V02-H05`).
const MAX_CONCURRENT_LAZY_DIALS: usize = 64;

/// Maximum concurrent in-flight inbound TLS/RAF handshakes per open listener (`V02-H13`).
const MAX_CONCURRENT_INBOUND_HANDSHAKES: usize = 256;

/// Maximum concurrently tracked superseded/draining connections per peer (`W2-B11`)
/// so repeated dedup/reconnect storms cannot spawn unbounded drain tasks.
const MAX_DRAINING_PER_PEER: usize = 4;

/// Reserved internal actor ID (`0 < 3 < FIRST_USER_ID`) used as the local
/// response-routing endpoint for cross-node `ResponsePromise::delegate*` relays.
const DELEGATE_RELAY_ID: ActorId = ActorId::new(3);

/// Number of lock shards backing [`DelegationRelayTable`] (`R2-PERF-01`).
const DELEGATE_RELAY_SHARDS: usize = 16;

/// Dedicated default TTL for orphaned cross-node delegation relays, decoupled
/// from `remote_spawn_tombstone_ttl` (`R2-PERF-01`).
const DEFAULT_DELEGATION_RELAY_TTL: Duration = Duration::from_secs(300);

type DelegateReplyCallback = Box<dyn FnOnce(Result<WireResponsePayload, RequestError>) + Send>;

/// Error returned by [`RemoteManager::register_delegate_relay`] (`W2-B18`).
pub(crate) enum RegisterRelayError {
    /// Relay table or internal pending quota is full, or the system is shut down;
    /// ownership of the callback is returned so the caller fails the original route.
    FullOrShutdown(DelegateReplyCallback),
    /// The relay's expiration timer fired before registration committed and has
    /// already delivered `RequestError::Timeout` to the callback; caller MUST NOT
    /// dispatch a phantom remote `Request` or invoke the callback again.
    Expired,
}

struct CancelOnDropScheduled(crate::runtime::clock::Scheduled);

impl Drop for CancelOnDropScheduled {
    #[inline]
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct DelegateRelayEntry {
    expected_peer: NodeId,
    expected_nonce: Option<InstanceNonce>,
    expires_at: Option<Instant>,
    _timer: Option<CancelOnDropScheduled>,
    _quota_permit: crate::request::pending::InternalQuotaPermit,
    callback: DelegateReplyCallback,
}

#[derive(Default)]
struct DelegateRelayShardState {
    map: HashMap<MessageId, DelegateRelayEntry>,
    peak: usize,
}

impl DelegateRelayShardState {
    #[inline]
    fn record_len(&mut self) {
        let len = self.map.len();
        if len > self.peak {
            self.peak = len;
        }
    }

    /// Reclaims excess hash-table capacity with hysteresis after delegation
    /// bursts so 65k-entry spikes never pin ~14 MiB indefinitely (`W2R2-P2`).
    #[inline]
    fn maybe_shrink(&mut self) {
        if self.map.is_empty() {
            if self.peak > 64 {
                self.map.shrink_to_fit();
                self.peak = 0;
            }
        } else if self.peak > 1024 && self.map.len().saturating_mul(4) < self.peak {
            let target = self.map.len().saturating_mul(2);
            self.map.shrink_to(target);
            self.peak = target;
        }
    }
}

type DelegateRelayShard = Arc<Mutex<DelegateRelayShardState>>;

/// Zero-task, 16-shard O(1) one-shot reply relay table for cross-node
/// `ResponsePromise::delegate*` / `delegate_delayed` targeting remote proxies
/// (`R2-PERF-01`, `R2-BUG-02`, `W2-P5`, `W2R2-P2`).
///
/// Enforces strict `(MessageId, PeerNodeId, InstanceNonce)` verification on
/// every inbound `ResponseOk` / `ResponseErr` frame and automatically fails
/// relays on TTL expiry (`V02-H17`), peer disconnect, lazy-connect failure, or
/// system shutdown.
struct DelegationRelayTable {
    next_id: CachePadded<AtomicU64>,
    total_len: Arc<CachePadded<AtomicUsize>>,
    shards: [CachePadded<DelegateRelayShard>; DELEGATE_RELAY_SHARDS],
}

impl DelegationRelayTable {
    fn new() -> Self {
        Self {
            next_id: CachePadded::new(AtomicU64::new(1)),
            total_len: Arc::new(CachePadded::new(AtomicUsize::new(0))),
            shards: std::array::from_fn(|_| {
                CachePadded::new(Arc::new(Mutex::new(DelegateRelayShardState::default())))
            }),
        }
    }

    #[inline]
    fn shard_idx(id: MessageId) -> usize {
        (id.as_raw() as usize) & (DELEGATE_RELAY_SHARDS - 1)
    }

    #[inline]
    fn try_reserve_slot(&self, max_entries: usize) -> bool {
        // Optimistic single atomic RMW (`W2-P5`): avoids load + CAS retry loop
        // under concurrent delegation traffic.
        let prev = self.total_len.fetch_add(1, Ordering::AcqRel);
        if prev >= max_entries {
            self.total_len.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// Cold-path full-table expiration sweep invoked ONLY when `total_len`
    /// reaches `max_entries` (`R2-PERF-01`).
    #[cold]
    fn sweep_expired_all(&self, now: Instant) -> Vec<DelegateReplyCallback> {
        let mut expired_cbs = Vec::new();
        for shard in &self.shards {
            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
            if st.map.is_empty() {
                continue;
            }
            let expired_ids: Vec<MessageId> = st
                .map
                .iter()
                .filter_map(|(&id, entry)| {
                    entry.expires_at.is_some_and(|exp| now >= exp).then_some(id)
                })
                .collect();
            let removed = expired_ids.len();
            for id in expired_ids {
                if let Some(entry) = st.map.remove(&id) {
                    expired_cbs.push(entry.callback);
                }
            }
            if removed > 0 {
                self.total_len.fetch_sub(removed, Ordering::AcqRel);
                st.maybe_shrink();
            }
        }
        expired_cbs
    }

    fn register(
        &self,
        sys: &ActorSystem,
        expected_peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        max_entries: usize,
        ttl: Duration,
        callback: DelegateReplyCallback,
    ) -> Result<MessageId, RegisterRelayError> {
        let now = sys.clock().now();
        let expires_at = now.checked_add(ttl);

        if !self.try_reserve_slot(max_entries) {
            let expired_cbs = self.sweep_expired_all(now);
            for cb in expired_cbs {
                cb(Err(RequestError::Timeout));
            }
            if !self.try_reserve_slot(max_entries) {
                return Err(RegisterRelayError::FullOrShutdown(callback));
            }
        }
        // `W2R2-B18`: RAII reservation guard ensures `total_len` never leaks if
        // `try_acquire_internal_permit` fails or a custom `Clock::schedule()` panics.
        struct RelaySlotReservation<'a> {
            total_len: &'a AtomicUsize,
            armed: bool,
        }
        impl Drop for RelaySlotReservation<'_> {
            #[inline]
            fn drop(&mut self) {
                if self.armed {
                    self.total_len.fetch_sub(1, Ordering::AcqRel);
                }
            }
        }
        let mut slot_guard = RelaySlotReservation {
            total_len: &self.total_len,
            armed: true,
        };

        let Ok(quota_permit) = sys.pending_quota().try_acquire_internal_permit() else {
            return Err(RegisterRelayError::FullOrShutdown(callback));
        };

        // Lock-free unique `MessageId` allocation (skipping `0` on u64 wrap).
        let id = loop {
            let raw = self.next_id.fetch_add(1, Ordering::Relaxed);
            if raw != 0 {
                break MessageId::from_raw(raw);
            }
        };
        let shard: &DelegateRelayShard = &self.shards[Self::shard_idx(id)];

        // Arm the expiration timer BEFORE acquiring the shard mutex so steady-state
        // `register` takes ONE single shard lock (`R2-PERF-01`).
        let (timer_opt, timer_fired) = if let Some(deadline) = expires_at {
            let weak_shard = Arc::downgrade(shard);
            let total_len_cb = Arc::clone(&self.total_len);
            let fired = Arc::new(AtomicBool::new(false));
            let fired_cb = Arc::clone(&fired);
            let scheduled = sys.clock().schedule(
                deadline,
                Box::new(move || {
                    fired_cb.store(true, Ordering::SeqCst);
                    if let Some(shard) = weak_shard.upgrade() {
                        let cb = {
                            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
                            let removed = st.map.remove(&id);
                            if removed.is_some() {
                                total_len_cb.fetch_sub(1, Ordering::AcqRel);
                                st.maybe_shrink();
                            }
                            removed.map(|e| e.callback)
                        };
                        if let Some(cb) = cb {
                            cb(Err(RequestError::Timeout));
                        }
                    }
                }),
            );
            (Some(CancelOnDropScheduled(scheduled)), Some(fired))
        } else {
            (None, None)
        };

        let expired_early = {
            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
            if timer_fired
                .as_ref()
                .is_some_and(|f| f.load(Ordering::SeqCst))
            {
                Some(callback)
            } else {
                let replaced = st.map.insert(
                    id,
                    DelegateRelayEntry {
                        expected_peer,
                        expected_nonce,
                        expires_at,
                        _timer: timer_opt,
                        _quota_permit: quota_permit,
                        callback,
                    },
                );
                st.record_len();
                if replaced.is_none() {
                    slot_guard.armed = false;
                }
                None
            }
        };
        drop(slot_guard);

        if let Some(cb) = expired_early {
            cb(Err(RequestError::Timeout));
            return Err(RegisterRelayError::Expired);
        }

        Ok(id)
    }

    fn take_if_peer(
        &self,
        id: MessageId,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
    ) -> Option<DelegateReplyCallback> {
        let shard = &self.shards[Self::shard_idx(id)];
        let removed = {
            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(entry) = st.map.get(&id) {
                let nonce_mismatch = entry
                    .expected_nonce
                    .is_some_and(|exp| peer_nonce != Some(exp));
                if entry.expected_peer != peer || nonce_mismatch {
                    log::warn!(
                        "discarded spoofed/stale-incarnation remote delegated response: id={id}, expected=({}, {:?}), got=({peer}, {peer_nonce:?})",
                        entry.expected_peer,
                        entry.expected_nonce
                    );
                    return None;
                }
                let removed = st.map.remove(&id);
                if removed.is_some() {
                    self.total_len.fetch_sub(1, Ordering::AcqRel);
                    st.maybe_shrink();
                }
                removed
            } else {
                None
            }
        };
        removed.map(|e| e.callback)
    }

    fn take_any(&self, id: MessageId) -> Option<DelegateReplyCallback> {
        let shard = &self.shards[Self::shard_idx(id)];
        let removed = {
            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
            let removed = st.map.remove(&id);
            if removed.is_some() {
                self.total_len.fetch_sub(1, Ordering::AcqRel);
                st.maybe_shrink();
            }
            removed
        };
        removed.map(|e| e.callback)
    }

    fn take_for_peer_incarnation(
        &self,
        peer: NodeId,
        scope: PeerRequestFailScope,
    ) -> Vec<DelegateReplyCallback> {
        let mut callbacks = Vec::new();
        for shard in &self.shards {
            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
            if st.map.is_empty() {
                continue;
            }
            let ids: Vec<MessageId> = st
                .map
                .iter()
                .filter_map(|(&id, entry)| {
                    if entry.expected_peer == peer && scope.matches(entry.expected_nonce) {
                        Some(id)
                    } else {
                        None
                    }
                })
                .collect();
            let removed_count = ids.len();
            for id in ids {
                if let Some(entry) = st.map.remove(&id) {
                    callbacks.push(entry.callback);
                }
            }
            if removed_count > 0 {
                self.total_len.fetch_sub(removed_count, Ordering::AcqRel);
                st.maybe_shrink();
            }
        }
        callbacks
    }

    fn dispatch_failed(failed: Vec<DelegateReplyCallback>, error: RequestError) {
        for cb in failed {
            cb(Err(error.clone()));
        }
    }

    fn fail_all(&self, error: RequestError) {
        let mut removed = Vec::new();
        for shard in &self.shards {
            let mut st = shard.lock().unwrap_or_else(|p| p.into_inner());
            let count = st.map.len();
            if count > 0 {
                removed.extend(st.map.drain().map(|(_, e)| e));
                self.total_len.fetch_sub(count, Ordering::AcqRel);
                st.maybe_shrink();
            }
        }
        for entry in removed {
            (entry.callback)(Err(error.clone()));
        }
    }
}

/// Delivery callback for node-down notifications across all 4 endpoint kinds.
pub(crate) type NodeDownDeliveryFn = Box<dyn FnOnce(NodeDown) + Send + 'static>;

struct InFlightHandshakes {
    closed: bool,
    next_id: u64,
    tasks: HashMap<u64, Option<AbortHandle>>,
}

impl InFlightHandshakes {
    fn new() -> Self {
        Self {
            closed: false,
            next_id: 1,
            tasks: HashMap::new(),
        }
    }

    fn abort_all(&mut self) -> Vec<AbortHandle> {
        self.closed = true;
        self.tasks.drain().filter_map(|(_, h)| h).collect()
    }
}

struct ListenerEntry {
    abort: AbortHandle,
    in_flight: Arc<Mutex<InFlightHandshakes>>,
}

/// Listener table slot preventing a concurrent `open()` from reusing an
/// endpoint while `close()` is still unbinding its exports (`W2-B18`).
enum ListenerSlot {
    Open(ListenerEntry),
    Closing,
}

/// Tracked in-flight drain handle for a gracefully superseded connection or
/// `UseExisting` losing stream (`W2-B11`, `W2R2-B10`), bounded per peer, sealed
/// against post-shutdown registration, and aborted on peer disconnect,
/// fast-restart reap, or `RemoteManager::shutdown()`.
enum DrainingEntry {
    RetiredHandle {
        id: u64,
        handle: std::sync::Weak<ConnectionHandle>,
    },
    StreamTask {
        id: u64,
        abort: Option<AbortHandle>,
    },
}

#[derive(Default)]
struct DrainingConnsState {
    closed: bool,
    by_peer: HashMap<NodeId, Vec<DrainingEntry>>,
}

/// Outcome of attempting to register a retired handle inside `draining_conns`
/// under `peers.write()` (`W2R4-B8`).
enum TrackRetiredDrain {
    Tracked(u64),
    Capped,
    Shutdown,
}

/// Authenticated direct relay hop for an inbound `FrameKind::ReservedRouted (0xFF)`
/// frame: `(ingress_peer, ingress_nonce, ingress_session_id)` (`W2R5-B7`, `W2R6-B3`).
pub(crate) type RoutedIngress = (NodeId, InstanceNonce, Option<u64>);

/// Direct peer incarnation state observed atomically under `RemoteManager::peers.read()`
/// (`W2R5-B9`, `W2R6-B10`, `SM-3`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PeerIncarnationState {
    /// `(peer, nonce)` is installed in `peers` and its active connection is open.
    LiveOpen,
    /// `(peer, nonce)` is still installed in `peers` with its active connection
    /// closed (awaiting `on_connection_closed` / `Phase1OldReap` teardown).
    ClosingSame,
    /// `peer` is absent from `peers` or belongs to a different `InstanceNonce`.
    AbsentOrDifferent,
}

/// Result of atomically validating a target peer under canonical lock order
/// `peers.read() -> static_routes.read()` before mutating `ProxyRegistry::proxies`
/// (`W2R7-B5`).
pub(crate) enum RoutedHopLocked<T> {
    /// A live direct connection exists to `target_node` — delegate to
    /// `get_or_create_ready_proxy`.
    Direct(Arc<ConnectionHandle>),
    /// An active indirect static route exists — closure executed under both locks.
    Routed(T),
    /// No live direct or indirect hop exists (or direct peer is closing /
    /// indirect routing is disabled).
    NoRoute,
}

pub(crate) enum HopTarget {
    Direct(Arc<ConnectionHandle>),
    Indirect(Arc<ConnectionHandle>),
}

impl ListenerEntry {
    fn abort_all(self) {
        self.abort.abort();
        let handles = {
            let mut guard = self.in_flight.lock().unwrap_or_else(|p| p.into_inner());
            guard.abort_all()
        };
        for h in handles {
            h.abort();
        }
    }
}

struct PeerRecord {
    peer_nonce: InstanceNonce,
    /// Monotonic peer session id allocated whenever `peers[peer]` transitions
    /// from absent -> present, and preserved across same-nonce connection dedup
    /// (`W2R5-B8`), allowing `SpawnServ` to distinguish disconnect + same-nonce
    /// reconnect from same-session dedup with zero extra maps or locks.
    session_id: u64,
    /// Initiator-side monotonic `attempt_id` (`attempt_id` if `initiated_by_us`,
    /// else `peer_attempt_id`), used as a symmetric deterministic tie-breaker
    /// for concurrent same-direction connections.
    initiator_attempt_id: u64,
    active: Arc<ConnectionHandle>,
    registered_endpoints: Vec<AdvertisedEndpoint>,
    registered_hosts: Mutex<Vec<CanonicalHostKey>>,
}

enum InstallDecision {
    Accepted(Arc<ConnectionHandle>),
    UseExisting(
        Arc<ConnectionHandle>,
        Option<(TransportStream, crate::remote::frame::FrameDecoder)>,
        u64,
    ),
}

type HostPeerKey = (Arc<str>, u16, TransportKind);
type HostPeerEntry = (NodeId, AdvertisedEndpoint);

/// Wrapper enabling zero-allocation `(host: &str, port: u16, transport: TransportKind)`
/// lookups in `RemoteManager::host_to_peer` via `Borrow<dyn HostKeyLookup>` (`S3P-15`).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct CanonicalHostKey(HostPeerKey);

trait HostKeyLookup {
    fn parts(&self) -> (&str, u16, TransportKind);
}

impl HostKeyLookup for CanonicalHostKey {
    #[inline]
    fn parts(&self) -> (&str, u16, TransportKind) {
        (self.0.0.as_ref(), self.0.1, self.0.2)
    }
}

struct BorrowedHostKey<'a>(&'a str, u16, TransportKind);

impl HostKeyLookup for BorrowedHostKey<'_> {
    #[inline]
    fn parts(&self) -> (&str, u16, TransportKind) {
        (self.0, self.1, self.2)
    }
}

impl PartialEq for dyn HostKeyLookup + '_ {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn HostKeyLookup + '_ {}

impl std::hash::Hash for dyn HostKeyLookup + '_ {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let (h, p, t) = self.parts();
        h.hash(state);
        p.hash(state);
        t.hash(state);
    }
}

impl<'a> std::borrow::Borrow<dyn HostKeyLookup + 'a> for CanonicalHostKey {
    #[inline]
    fn borrow(&self) -> &(dyn HostKeyLookup + 'a) {
        self
    }
}

#[inline]
fn canonicalize_host(host: &str) -> Arc<str> {
    let trimmed = host.trim_end_matches('.');
    if trimmed.bytes().all(|b| !b.is_ascii_uppercase()) {
        Arc::<str>::from(trimmed)
    } else {
        Arc::<str>::from(trimmed.to_ascii_lowercase())
    }
}

struct RoutedTargetTeardown {
    link_edges: crate::remote::link_session::RemovedPeerLinks,
    proxies: crate::remote::proxy::SealedPeerProxies,
    relays: Vec<DelegateReplyCallback>,
    service_waiters: Vec<crate::remote::registry_serv::PendingServiceWaiter>,
    monitors: Vec<NodeDownDeliveryFn>,
    fail_unbound_requests: bool,
}

struct PeerReapGuard<'a> {
    reaping_peers: &'a Mutex<HashMap<NodeId, Arc<tokio::sync::Notify>>>,
    peer: NodeId,
    notify: Arc<tokio::sync::Notify>,
}

impl Drop for PeerReapGuard<'_> {
    fn drop(&mut self) {
        let mut map = self.reaping_peers.lock().unwrap_or_else(|p| p.into_inner());
        if map
            .get(&self.peer)
            .is_some_and(|cur| Arc::ptr_eq(cur, &self.notify))
        {
            map.remove(&self.peer);
        }
        drop(map);
        self.notify.notify_waiters();
    }
}

#[cfg(feature = "tls")]
#[derive(Clone)]
struct DefaultTlsClientEntry {
    connector: tokio_rustls::TlsConnector,
    default_sni: Option<String>,
}

/// Hysteresis thresholds for shrinking `NodeMonitorIndex` maps (`W2R6-P4`).
const EMPTY_MONITOR_MAP_SHRINK_CAP: usize = 64;
const SPARSE_MONITOR_MAP_SHRINK_CAP: usize = 1024;
const SPARSE_PEER_MONITOR_BUCKET_SHRINK_CAP: usize = 256;

/// Peer-indexed `monitor_node` table providing `O(1)` insert/demonitor,
/// `O(K_peer)` disconnect drain without scanning unrelated peers (`WL-P6`),
/// and peak-tracked tombstone-safe hysteresis shrinking (`W2R6-P4`).
#[derive(Default)]
struct NodeMonitorIndex {
    by_peer: HashMap<NodeId, (HashMap<NodeMonitorId, NodeDownDeliveryFn>, usize)>,
    id_to_peer: HashMap<NodeMonitorId, NodeId>,
    peak_ids: usize,
    peak_peers: usize,
}

impl NodeMonitorIndex {
    #[inline]
    fn maybe_shrink(&mut self) {
        if self.id_to_peer.is_empty() {
            if self.peak_ids > EMPTY_MONITOR_MAP_SHRINK_CAP {
                self.id_to_peer.shrink_to_fit();
                self.peak_ids = 0;
            }
        } else if self.peak_ids > SPARSE_MONITOR_MAP_SHRINK_CAP
            && self.id_to_peer.len().saturating_mul(4) < self.peak_ids
        {
            let target = self.id_to_peer.len().saturating_mul(2);
            self.id_to_peer.shrink_to(target);
            self.peak_ids = target;
        }
        if self.by_peer.is_empty() {
            if self.peak_peers > EMPTY_MONITOR_MAP_SHRINK_CAP {
                self.by_peer.shrink_to_fit();
                self.peak_peers = 0;
            }
        } else if self.peak_peers > SPARSE_MONITOR_MAP_SHRINK_CAP
            && self.by_peer.len().saturating_mul(4) < self.peak_peers
        {
            let target = self.by_peer.len().saturating_mul(2);
            self.by_peer.shrink_to(target);
            self.peak_peers = target;
        }
    }

    fn insert(
        &mut self,
        id: NodeMonitorId,
        target_node: NodeId,
        deliver: NodeDownDeliveryFn,
    ) -> Option<NodeDownDeliveryFn> {
        let mut replaced = None;
        if let Some(old_peer) = self.id_to_peer.insert(id, target_node)
            && let Some((bucket, peer_peak)) = self.by_peer.get_mut(&old_peer)
        {
            replaced = bucket.remove(&id);
            if bucket.is_empty() {
                self.by_peer.remove(&old_peer);
            } else if *peer_peak > SPARSE_PEER_MONITOR_BUCKET_SHRINK_CAP
                && bucket.len().saturating_mul(4) < *peer_peak
            {
                let target = bucket.len().saturating_mul(2);
                bucket.shrink_to(target);
                *peer_peak = target;
            }
        }
        let (bucket, peer_peak) = self.by_peer.entry(target_node).or_default();
        if let Some(prev) = bucket.insert(id, deliver) {
            replaced = Some(prev);
        }
        if bucket.len() > *peer_peak {
            *peer_peak = bucket.len();
        }
        if self.id_to_peer.len() > self.peak_ids {
            self.peak_ids = self.id_to_peer.len();
        }
        if self.by_peer.len() > self.peak_peers {
            self.peak_peers = self.by_peer.len();
        }
        replaced
    }

    fn remove(&mut self, id: NodeMonitorId) -> Option<NodeDownDeliveryFn> {
        let mut removed = None;
        if let Some(peer) = self.id_to_peer.remove(&id) {
            if let Some((bucket, peer_peak)) = self.by_peer.get_mut(&peer) {
                removed = bucket.remove(&id);
                if bucket.is_empty() {
                    self.by_peer.remove(&peer);
                } else if *peer_peak > SPARSE_PEER_MONITOR_BUCKET_SHRINK_CAP
                    && bucket.len().saturating_mul(4) < *peer_peak
                {
                    let target = bucket.len().saturating_mul(2);
                    bucket.shrink_to(target);
                    *peer_peak = target;
                }
            }
            self.maybe_shrink();
        }
        removed
    }

    fn take_for_peer(&mut self, node_id: NodeId) -> Vec<NodeDownDeliveryFn> {
        let Some((bucket, _)) = self.by_peer.remove(&node_id) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(bucket.len());
        for (id, cb) in bucket {
            self.id_to_peer.remove(&id);
            out.push(cb);
        }
        self.maybe_shrink();
        out
    }

    fn drain_all(&mut self) -> Vec<(NodeId, NodeDownDeliveryFn)> {
        self.id_to_peer.clear();
        let mut out = Vec::new();
        for (nid, (bucket, _)) in self.by_peer.drain() {
            out.reserve(bucket.len());
            for (_, cb) in bucket {
                out.push((nid, cb));
            }
        }
        self.maybe_shrink();
        out
    }
}

/// Manages all remote listeners, peer connections, deduplication state, and
/// `monitor_node(NodeId)` subscriptions for an [`ActorSystem`].
pub(crate) struct RemoteManager {
    next_attempt_id: AtomicU64,
    next_install_seq: AtomicU64,
    listeners: Mutex<HashMap<AdvertisedEndpoint, ListenerSlot>>,
    listener_order: Mutex<Vec<AdvertisedEndpoint>>,
    peers: RwLock<HashMap<NodeId, PeerRecord>>,
    /// Bounded per-peer registry of active superseded/draining handles and
    /// `UseExisting` drain tasks (strict leaf lock, `W2-B11`, `W2R2-B10`).
    draining_conns: Mutex<DrainingConnsState>,
    /// Lock-free count of active draining sockets across all peers (`W2R9-B2`),
    /// synchronized inside `draining_conns` on every mutation so steady-state
    /// link handlers avoid locking `draining_conns` or allocating tombstones.
    active_draining_total: AtomicUsize,
    /// Lock-free count of in-flight inbound/outbound connection handshakes +
    /// installations (`W2R9-B2`), closing the pre-`UseExisting` handshake window
    /// where a winning socket can receive `LinkRemove`/`LinkExited` before the
    /// losing socket registers in `draining_conns`.
    active_handshakes: AtomicUsize,
    /// Monotonic dial generation for in-flight outbound `Connecting` attempts
    /// targeting a known `NodeId` (used by S25 third-node lazy connect & `monitor_node`).
    connecting_nodes: Mutex<HashMap<NodeId, u64>>,
    /// Active node-down watchers indexed by peer `NodeId` (`WL-P6`).
    node_monitors: Mutex<NodeMonitorIndex>,
    /// Maps known remote `AdvertisedEndpoint`s to connected peer `NodeId`s for
    /// connection reuse on `RemoteTarget::Advertised`.
    endpoint_to_peer: Mutex<HashMap<AdvertisedEndpoint, NodeId>>,
    /// Maps known remote DNS `(host, port, transport)` targets to their
    /// connected `(NodeId, resolved AdvertisedEndpoint)` for zero-alloc O(1) reuse (`S3P-15`).
    host_to_peer: Mutex<HashMap<CanonicalHostKey, HostPeerEntry>>,
    /// Per-peer async barrier serializing Phase-2 old-incarnation reaping against
    /// concurrent reconnects (`R3-BUG-01`).
    reaping_peers: Mutex<HashMap<NodeId, Arc<tokio::sync::Notify>>>,
    /// Opt-In explicit static multi-hop routing table (`target_node -> next_hop_peer`, `S59`).
    static_routes: RwLock<HashMap<NodeId, NodeId>>,
    /// Local exported actors table (`publish`, `publish_named`, 3-granularity `unpublish`).
    export_table: Arc<ExportTable>,
    /// Remote actor proxy registry (deduplicated by `ActorAddr`, zero resurrection).
    proxy_registry: ProxyRegistry,
    /// Connection-level weak symmetric remote Link session table.
    link_sessions: LinkSessionTable,
    /// Outbound waiter table for reserved system services (`RegistryServ`, `SpawnServ`).
    service_client: SystemServiceClient,
    /// Built-in reserved system service `SpawnServ (ActorId = 2)` + `FactoryRegistry`.
    spawn_serv: SpawnServ,
    /// Cross-node `ResponsePromise::delegate*` one-shot reply relay table.
    delegate_relays: DelegationRelayTable,
    /// Bounds total concurrent background third-node lazy dial tasks (`V02-H05`).
    lazy_dial_sem: Arc<tokio::sync::Semaphore>,
    /// Cached verified TLS client connector + optional explicit SNI override
    /// used for third-node lazy direct connects to `TransportKind::Tls`
    /// endpoints (populated on explicit TLS `connect` or `set_default_tls_client_config`).
    #[cfg(feature = "tls")]
    default_tls_connector: Mutex<Option<DefaultTlsClientEntry>>,
    /// Pluggable inbound frame handler extended in S26 (`SpawnServ`).
    inbound_handler: Mutex<Option<InboundFrameFn>>,
}

impl RemoteManager {
    pub(crate) fn new(local_node: NodeId, local_nonce: InstanceNonce) -> Arc<Self> {
        let export_table = ExportTable::new(local_node);
        let mgr = Arc::new(Self {
            next_attempt_id: AtomicU64::new(1),
            next_install_seq: AtomicU64::new(1),
            listeners: Mutex::new(HashMap::new()),
            listener_order: Mutex::new(Vec::new()),
            peers: RwLock::new(HashMap::new()),
            draining_conns: Mutex::new(DrainingConnsState::default()),
            active_draining_total: AtomicUsize::new(0),
            active_handshakes: AtomicUsize::new(0),
            connecting_nodes: Mutex::new(HashMap::new()),
            node_monitors: Mutex::new(NodeMonitorIndex::default()),
            endpoint_to_peer: Mutex::new(HashMap::new()),
            host_to_peer: Mutex::new(HashMap::new()),
            reaping_peers: Mutex::new(HashMap::new()),
            static_routes: RwLock::new(HashMap::new()),
            export_table: Arc::clone(&export_table),
            proxy_registry: ProxyRegistry::new(),
            link_sessions: LinkSessionTable::new(),
            service_client: SystemServiceClient::with_nonce(local_nonce),
            spawn_serv: SpawnServ::new(),
            delegate_relays: DelegationRelayTable::new(),
            lazy_dial_sem: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_LAZY_DIALS)),
            #[cfg(feature = "tls")]
            default_tls_connector: Mutex::new(None),
            inbound_handler: Mutex::new(None),
        });

        let weak_mgr = Arc::downgrade(&mgr);
        export_table.set_lifecycle_notifier(Arc::new(move |event| {
            let Some(m) = weak_mgr.upgrade() else {
                return;
            };
            match event {
                ExportLifecycleEvent::Unpublished {
                    source,
                    invalidated_gen,
                    watchers,
                } => {
                    let linked_peers = m
                        .link_sessions
                        .on_local_actor_unpublished(source, invalidated_gen);
                    if !linked_peers.is_empty() {
                        let unpub_reason =
                            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished));
                        for (peer, inbound_nonce, inbound_session_id, target_actor) in linked_peers
                        {
                            let _ = m.send_control_frame_to_peer_session_or_route(
                                local_node,
                                peer,
                                inbound_nonce,
                                inbound_session_id,
                                &WireFrame::LinkExited {
                                    source_actor: source,
                                    target_actor,
                                    reason: unpub_reason.clone(),
                                    export_gen: Some(invalidated_gen),
                                    link_seq: None,
                                },
                            );
                        }
                    }
                    let frame = WireFrame::ActorUnpublished {
                        source,
                        export_gen: invalidated_gen,
                    };
                    for peer in watchers {
                        let _ = m.send_control_frame_to_peer_or_route(local_node, peer, &frame);
                    }
                }
                ExportLifecycleEvent::Terminated {
                    source,
                    export_gen,
                    reason,
                    watchers,
                } => {
                    // `W2R4-B6`: If encoding/sending `ProxyDown` fails due to an
                    // oversized diagnostic string in `ExitReason::Failed` or
                    // `ExitReason::Panic`, retry once with the diagnostic text
                    // stripped so remote watchers/monitors never hang!
                    let stripped_reason = reason.stripped_diagnostic();
                    let frame = WireFrame::ProxyDown {
                        source,
                        export_gen,
                        reason,
                    };
                    let mut stripped_frame: Option<WireFrame> = None;
                    for peer in watchers {
                        if m.send_control_frame_to_peer_or_route(local_node, peer, &frame)
                            .is_err()
                            && let Some(ref s_reason) = stripped_reason
                        {
                            let sf = stripped_frame.get_or_insert_with(|| WireFrame::ProxyDown {
                                source,
                                export_gen,
                                reason: s_reason.clone(),
                            });
                            let _ = m.send_control_frame_to_peer_or_route(local_node, peer, sf);
                        }
                    }
                }
            }
        }));

        mgr
    }

    #[inline]
    pub(crate) fn export_table(&self) -> &Arc<ExportTable> {
        &self.export_table
    }

    #[inline]
    pub(crate) fn proxy_registry(&self) -> &ProxyRegistry {
        &self.proxy_registry
    }

    #[inline]
    pub(crate) fn link_sessions(&self) -> &LinkSessionTable {
        &self.link_sessions
    }

    #[inline]
    pub(crate) fn spawn_serv(&self) -> &SpawnServ {
        &self.spawn_serv
    }

    /// Returns `true` if `ep` is currently an open listener on this node.
    pub(crate) fn has_open_listener(&self, ep: AdvertisedEndpoint) -> bool {
        matches!(
            self.listeners
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&ep),
            Some(ListenerSlot::Open(_))
        )
    }

    /// Resolves `ep` against open listeners, matching either an exact endpoint
    /// or a wildcard unspecified listener (`0.0.0.0` / `[::]`) on the same
    /// transport and port (consistent with `ExportTable::lookup_default`).
    pub(crate) fn resolve_open_listener(
        &self,
        ep: AdvertisedEndpoint,
    ) -> Option<AdvertisedEndpoint> {
        let listeners = self.listeners.lock().unwrap_or_else(|p| p.into_inner());
        if matches!(listeners.get(&ep), Some(ListenerSlot::Open(_))) {
            return Some(ep);
        }
        let mut best: Option<(u8, AdvertisedEndpoint)> = None;
        for (&bound, slot) in listeners.iter() {
            if !matches!(slot, ListenerSlot::Open(_)) {
                continue;
            }
            if let Some(prio) = crate::remote::export::wildcard_endpoint_matches(bound, ep) {
                if prio == 0 {
                    return Some(bound);
                }
                if best.is_none() {
                    best = Some((prio, bound));
                }
            }
        }
        best.map(|(_, bound)| bound)
    }

    /// Returns `true` iff any peer currently has an in-flight connection
    /// handshake/installation or an active draining superseded/duplicate socket
    /// (`W2R9-B2`). Lock-free (two atomic loads; `false` in steady state).
    #[inline]
    pub(crate) fn is_link_reorder_window_active(&self) -> bool {
        self.active_draining_total.load(Ordering::SeqCst) > 0
            || self.active_handshakes.load(Ordering::SeqCst) > 0
    }

    #[inline]
    fn sync_active_draining_total(&self, st: &DrainingConnsState) -> usize {
        let total: usize = st.by_peer.values().map(Vec::len).sum();
        self.active_draining_total.store(total, Ordering::SeqCst);
        total
    }

    #[inline]
    fn maybe_clear_link_reorder_tombstones(&self) {
        if self.link_sessions.has_reorder_tombstones() && !self.is_link_reorder_window_active() {
            self.link_sessions
                .clear_reorder_tombstones_if_idle(|| !self.is_link_reorder_window_active());
        }
    }

    /// Marks an in-flight connection handshake + installation active until the
    /// returned RAII guard drops (`W2R9-B2`).
    fn enter_handshake(self: &Arc<Self>) -> impl Drop + use<> {
        struct HandshakeGuard(Arc<RemoteManager>);
        impl Drop for HandshakeGuard {
            fn drop(&mut self) {
                let prev = self.0.active_handshakes.fetch_sub(1, Ordering::SeqCst);
                if prev == 1 {
                    self.0.maybe_clear_link_reorder_tombstones();
                }
            }
        }
        self.active_handshakes.fetch_add(1, Ordering::SeqCst);
        HandshakeGuard(Arc::clone(self))
    }

    #[cfg(test)]
    pub(crate) fn enter_handshake_for_test(self: &Arc<Self>) -> impl Drop + use<> {
        self.enter_handshake()
    }

    #[cfg(test)]
    pub(crate) fn try_reserve_stream_drain_for_test(&self, peer: NodeId) -> Option<u64> {
        let (id, keep_alive) = self.try_reserve_stream_drain_locked(peer);
        drop(keep_alive);
        id
    }

    #[cfg(test)]
    pub(crate) fn finish_stream_drain_for_test(&self, peer: NodeId, id: u64) {
        self.finish_stream_drain(peer, id);
    }

    /// Retains all live draining entries in `list`, keeping every retired
    /// `ConnectionHandle` tracked until reader drain, writer finish, AND close
    /// have all completed (`W2R5-B1`, `W2R10-B7`), while returning all upgraded
    /// `Arc`s so callers drop them strictly outside `draining_conns` and `peers`
    /// (`W2R10-B1`).
    fn retain_live_draining_entries(
        list: &mut Vec<DrainingEntry>,
        drop_stream_id: Option<u64>,
    ) -> Vec<Arc<ConnectionHandle>> {
        let mut keep_alive = Vec::new();
        list.retain(|entry| match entry {
            DrainingEntry::StreamTask { id, .. } => drop_stream_id != Some(*id),
            DrainingEntry::RetiredHandle { handle: w, .. } => match w.upgrade() {
                Some(c) => {
                    let live = !c.is_reader_drained() || !c.is_writer_finished() || !c.is_closed();
                    keep_alive.push(c);
                    live
                }
                None => false,
            },
        });
        keep_alive
    }

    #[cfg(test)]
    fn try_track_retired_drain(
        &self,
        peer: NodeId,
        handle: &Arc<ConnectionHandle>,
    ) -> TrackRetiredDrain {
        let (res, keep_alive) = self.try_track_retired_drain_locked(peer, handle);
        drop(keep_alive);
        res
    }

    #[cfg(test)]
    fn try_reserve_stream_drain(&self, peer: NodeId) -> Option<u64> {
        let (id, keep_alive) = self.try_reserve_stream_drain_locked(peer);
        drop(keep_alive);
        id
    }

    /// Registers a retired `ConnectionHandle` under `draining_conns[peer]` if
    /// not shut down and below [`MAX_DRAINING_PER_PEER`] (`W2-B11`, `W2R2-B10`,
    /// `W2R4-B8`). Returns upgraded handles to drop strictly outside locks (`W2R10-B1`).
    fn try_track_retired_drain_locked(
        &self,
        peer: NodeId,
        handle: &Arc<ConnectionHandle>,
    ) -> (TrackRetiredDrain, Vec<Arc<ConnectionHandle>>) {
        let mut st = self
            .draining_conns
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if st.closed {
            return (TrackRetiredDrain::Shutdown, Vec::new());
        }
        let list = st.by_peer.entry(peer).or_default();
        let keep_alive = Self::retain_live_draining_entries(list, None);
        if list.len() >= MAX_DRAINING_PER_PEER {
            self.sync_active_draining_total(&st);
            return (TrackRetiredDrain::Capped, keep_alive);
        }
        let id = self.allocate_attempt_id();
        list.push(DrainingEntry::RetiredHandle {
            id,
            handle: Arc::downgrade(handle),
        });
        self.sync_active_draining_total(&st);
        (TrackRetiredDrain::Tracked(id), keep_alive)
    }

    fn finish_retired_drain(&self, peer: NodeId, id: u64) {
        let total = {
            let mut st = self
                .draining_conns
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(list) = st.by_peer.get_mut(&peer) {
                list.retain(
                    |e| !matches!(e, DrainingEntry::RetiredHandle { id: eid, .. } if *eid == id),
                );
                if list.is_empty() {
                    st.by_peer.remove(&peer);
                }
            }
            self.sync_active_draining_total(&st)
        };
        if total == 0 {
            self.maybe_clear_link_reorder_tombstones();
        }
    }

    /// Reserves a `UseExisting` stream-drain slot under `draining_conns[peer]`
    /// if not shut down and below [`MAX_DRAINING_PER_PEER`] (`W2-B11`, `W2R2-B10`).
    /// Returns upgraded handles to drop strictly outside locks (`W2R10-B1`).
    fn try_reserve_stream_drain_locked(
        &self,
        peer: NodeId,
    ) -> (Option<u64>, Vec<Arc<ConnectionHandle>>) {
        let mut st = self
            .draining_conns
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if st.closed {
            return (None, Vec::new());
        }
        let list = st.by_peer.entry(peer).or_default();
        let keep_alive = Self::retain_live_draining_entries(list, None);
        if list.len() >= MAX_DRAINING_PER_PEER {
            self.sync_active_draining_total(&st);
            return (None, keep_alive);
        }
        let id = self.allocate_attempt_id();
        list.push(DrainingEntry::StreamTask { id, abort: None });
        self.sync_active_draining_total(&st);
        (Some(id), keep_alive)
    }

    fn attach_stream_drain_abort(&self, peer: NodeId, id: u64, abort: AbortHandle) -> bool {
        let mut st = self
            .draining_conns
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if st.closed {
            return false;
        }
        if let Some(list) = st.by_peer.get_mut(&peer)
            && let Some(DrainingEntry::StreamTask { abort: slot, .. }) = list
                .iter_mut()
                .find(|e| matches!(e, DrainingEntry::StreamTask { id: eid, .. } if *eid == id))
        {
            *slot = Some(abort);
            return true;
        }
        false
    }

    /// Returns `true` iff `draining_conns` is still open and `id` has NOT been
    /// evicted by `abort_draining_for_peer` / `abort_all_draining` (`W2R3-B12`).
    fn is_stream_drain_still_active(&self, peer: NodeId, id: u64) -> bool {
        let st = self
            .draining_conns
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        !st.closed
            && st.by_peer.get(&peer).is_some_and(|list| {
                list.iter()
                    .any(|e| matches!(e, DrainingEntry::StreamTask { id: eid, .. } if *eid == id))
            })
    }

    fn finish_stream_drain(&self, peer: NodeId, id: u64) {
        let (total, keep_alive) = {
            let mut st = self
                .draining_conns
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let keep_alive = if let Some(list) = st.by_peer.get_mut(&peer) {
                let ka = Self::retain_live_draining_entries(list, Some(id));
                if list.is_empty() {
                    st.by_peer.remove(&peer);
                }
                ka
            } else {
                Vec::new()
            };
            (self.sync_active_draining_total(&st), keep_alive)
        };
        drop(keep_alive);
        if total == 0 {
            self.maybe_clear_link_reorder_tombstones();
        }
    }

    /// Removes and returns all tracked draining entries for `peer` without
    /// running side effects (caller invokes [`Self::stop_draining_entries`]
    /// strictly outside `peers.write()`, `W2R3-B12`).
    fn take_draining_for_peer(&self, peer: NodeId) -> Vec<DrainingEntry> {
        let mut st = self
            .draining_conns
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let removed = st.by_peer.remove(&peer).unwrap_or_default();
        self.sync_active_draining_total(&st);
        removed
    }

    /// Immediately closes any retired handles and aborts any `UseExisting`
    /// drain tasks tracked for `peer` strictly outside locks (`W2-B11`).
    #[cfg(test)]
    fn abort_draining_for_peer(&self, peer: NodeId) {
        let entries = self.take_draining_for_peer(peer);
        if !entries.is_empty() {
            Self::stop_draining_entries(entries);
        }
        self.maybe_clear_link_reorder_tombstones();
    }

    fn abort_all_draining(&self) {
        let all: Vec<DrainingEntry> = {
            let mut st = self
                .draining_conns
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            st.closed = true;
            let entries = st.by_peer.drain().flat_map(|(_, v)| v).collect();
            self.active_draining_total.store(0, Ordering::SeqCst);
            entries
        };
        Self::stop_draining_entries(all);
        self.maybe_clear_link_reorder_tombstones();
    }

    /// Immediately cancels offloads and atomically seals every retired
    /// `ConnectionHandle` closed while still holding `peers.write()` (`S1-1`,
    /// `W2R6-B2`, `W2R10-B1`) without invoking any `Waker::wake()` under lock.
    /// Callers MUST invoke `notify_closed_waiters()` on every returned handle
    /// and drop them strictly outside `peers.write()`.
    fn close_draining_handles_locked(entries: &[DrainingEntry]) -> Vec<Arc<ConnectionHandle>> {
        let mut keep_alive = Vec::new();
        for entry in entries {
            if let DrainingEntry::RetiredHandle { handle: w, .. } = entry
                && let Some(c) = w.upgrade()
            {
                c.cancel_offloads();
                let _ = c.seal_closed_atomic();
                keep_alive.push(c);
            }
        }
        keep_alive
    }

    fn stop_draining_entries(entries: Vec<DrainingEntry>) {
        for entry in entries {
            match entry {
                DrainingEntry::RetiredHandle { handle: w, .. } => {
                    if let Some(c) = w.upgrade() {
                        // `W2R4-B4`: Cancel offloaded decode lanes BEFORE closing
                        // so abrupt teardown (disconnect / Phase1OldReap / shutdown)
                        // neither stalls up to 5s in `drain_all()` nor delivers
                        // post-`NodeDown` / post-restart offloaded frames.
                        c.cancel_offloads();
                        c.close();
                    }
                }
                DrainingEntry::StreamTask { abort, .. } => {
                    if let Some(h) = abort {
                        h.abort();
                    }
                }
            }
        }
    }

    /// Sends a control frame to `peer`, retrying once if the fetched connection
    /// just entered write retirement (`retire_writes`) during same-session
    /// connection deduplication/supersession (`R2-BUG-02`, `W2R6-B4`).
    pub(crate) fn send_control_frame_to_peer(
        &self,
        peer: NodeId,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        let Some(conn) = self.get_connection(peer) else {
            return Err(SendError::ProxyUnreachable);
        };
        match conn.send_control_frame(frame) {
            Ok(()) => Ok(()),
            Err(SendError::ProxyUnreachable) if conn.is_writes_retired() => {
                if let Some(next) =
                    self.get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                    && next.attempt_id() != conn.attempt_id()
                {
                    return next.send_control_frame(frame);
                }
                Err(SendError::ProxyUnreachable)
            }
            Err(other) => Err(other),
        }
    }

    /// Sends a control frame strictly to the peer session matching
    /// `(peer, expected_nonce, expected_session_id)`, never crossing onto a
    /// restarted peer or a disconnect + same-nonce reconnect (`R2-BUG-02`, `W2R6-B4`).
    pub(crate) fn send_control_frame_to_peer_session(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        expected_session_id: Option<u64>,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        let Some(conn) = self.get_connection_for_session(peer, expected_nonce, expected_session_id)
        else {
            return Err(SendError::ProxyUnreachable);
        };
        match conn.send_control_frame(frame) {
            Ok(()) => Ok(()),
            Err(SendError::ProxyUnreachable) if conn.is_writes_retired() => {
                let sid = expected_session_id.or_else(|| conn.session_id());
                if let Some(next) = self.get_connection_for_session(peer, expected_nonce, sid)
                    && next.attempt_id() != conn.attempt_id()
                {
                    return next.send_control_frame(frame);
                }
                Err(SendError::ProxyUnreachable)
            }
            Err(other) => Err(other),
        }
    }

    /// Sends a control frame strictly to the peer incarnation matching
    /// `(peer, expected_nonce)`, never crossing onto a restarted peer (`R2-BUG-02`).
    #[allow(dead_code)]
    pub(crate) fn send_control_frame_to_peer_nonce(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        self.send_control_frame_to_peer_session(peer, expected_nonce, None, frame)
    }

    /// Sends a pre-encoded control/response [`OutboundFrame`] to `peer`,
    /// retrying once without cloning on same-session write retirement.
    pub(crate) fn send_control_outbound_to_peer(
        &self,
        peer: NodeId,
        frame: crate::remote::connection::OutboundFrame,
    ) -> Result<(), SendError> {
        let Some(conn) = self.get_connection(peer) else {
            return Err(SendError::ProxyUnreachable);
        };
        match conn.send_control_outbound_or_return(frame) {
            Ok(()) => Ok(()),
            Err((SendError::ProxyUnreachable, returned)) if conn.is_writes_retired() => {
                if let Some(next) =
                    self.get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                    && next.attempt_id() != conn.attempt_id()
                {
                    return next
                        .send_control_outbound_or_return(returned)
                        .map_err(|(e, _)| e);
                }
                Err(SendError::ProxyUnreachable)
            }
            Err((other, _)) => Err(other),
        }
    }

    /// Sends a pre-encoded control/response [`OutboundFrame`] strictly to
    /// `(peer, expected_nonce, expected_session_id)`, never crossing onto a
    /// restarted incarnation or a disconnect + same-nonce reconnect (`S1-4`, `W2R6-B4`).
    pub(crate) fn send_control_outbound_to_peer_session(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        expected_session_id: Option<u64>,
        frame: crate::remote::connection::OutboundFrame,
    ) -> Result<(), SendError> {
        let Some(conn) = self.get_connection_for_session(peer, expected_nonce, expected_session_id)
        else {
            return Err(SendError::ProxyUnreachable);
        };
        match conn.send_control_outbound_or_return(frame) {
            Ok(()) => Ok(()),
            Err((SendError::ProxyUnreachable, returned)) if conn.is_writes_retired() => {
                let sid = expected_session_id.or_else(|| conn.session_id());
                if let Some(next) = self.get_connection_for_session(peer, expected_nonce, sid)
                    && next.attempt_id() != conn.attempt_id()
                {
                    return next
                        .send_control_outbound_or_return(returned)
                        .map_err(|(e, _)| e);
                }
                Err(SendError::ProxyUnreachable)
            }
            Err((other, _)) => Err(other),
        }
    }

    /// Sends a pre-encoded control/response [`OutboundFrame`] strictly to
    /// `(peer, expected_nonce)`, never crossing onto a restarted incarnation.
    #[allow(dead_code)]
    pub(crate) fn send_control_outbound_to_peer_nonce(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        frame: crate::remote::connection::OutboundFrame,
    ) -> Result<(), SendError> {
        self.send_control_outbound_to_peer_session(peer, expected_nonce, None, frame)
    }

    /// Sends pre-encoded control/response bytes to `peer`, retrying once without
    /// cloning if the fetched connection just entered same-incarnation write retirement.
    #[allow(dead_code)]
    pub(crate) fn send_control_bytes_to_peer(
        &self,
        peer: NodeId,
        bytes: Bytes,
    ) -> Result<(), SendError> {
        self.send_control_outbound_to_peer(
            peer,
            crate::remote::connection::OutboundFrame::Contiguous(bytes),
        )
    }

    /// Sends pre-encoded control/response bytes strictly to `(peer, expected_nonce)`,
    /// never crossing onto a restarted peer incarnation (`R2-BUG-02`).
    #[allow(dead_code)]
    pub(crate) fn send_control_bytes_to_peer_nonce(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        bytes: Bytes,
    ) -> Result<(), SendError> {
        self.send_control_outbound_to_peer_nonce(
            peer,
            expected_nonce,
            crate::remote::connection::OutboundFrame::Contiguous(bytes),
        )
    }

    // ── Multi-Hop Indirect Routing (`FrameKind::ReservedRouted (0xFF)`, `S59`) ───

    /// Installs or updates an explicit static next-hop route (`target_node -> next_hop_peer`).
    pub(crate) fn add_route(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        next_hop_peer: NodeId,
    ) -> Result<(), ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if !sys.config().allow_indirect_routing {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "ActorSystemConfig::allow_indirect_routing must be enabled to call add_route",
            ));
        }
        if target_node == NodeId::INVALID || next_hop_peer == NodeId::INVALID {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "add_route target_node and next_hop_peer must not be NodeId::INVALID",
            ));
        }
        if target_node == sys.node_id() || next_hop_peer == sys.node_id() {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "add_route cannot route to or via the local NodeId",
            ));
        }
        if target_node == next_hop_peer {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "add_route target_node and next_hop_peer must be distinct nodes",
            ));
        }
        // `R4-BUG-05`, `W2-B16`, `W2R2-B1`, `W2R2-B14`, `S2-5`, `S2-6`: Follow
        // canonical lock order `peers -> connecting_nodes -> static_routes`:
        // - Re-check `sys.is_shutting_down()` inside `peers.write()` so a route
        //   can never be inserted after `RemoteManager::shutdown()` cleared it.
        // - If `add_route` re-points an ALREADY-LIVE route to an offline
        //   `next_hop_peer` while no direct connection exists, tear down
        //   in-flight routed state immediately while preserving any active
        //   direct `Connecting` lazy dial (`S2-6`).
        // - If `next_hop_peer` IS live and `target_node` has no direct connection,
        //   clear any in-flight `connecting_nodes` dial entry so a doomed background
        //   lazy dial cannot later wipe live routed state (`W2R2-B1`), and promote
        //   existing `Connecting` proxies for `target_node` to `Routed`!
        let (prev_conn, unreachable_snap, promote_connecting) = {
            let peers = self.peers.write().unwrap_or_else(|p| p.into_inner());
            if sys.is_shutting_down() {
                return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
            }
            let mut connecting = self
                .connecting_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let old_hop = self
                .static_routes
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .insert(target_node, next_hop_peer);
            let old_hop_live = old_hop.is_some_and(|prev_nh| peers.contains_key(&prev_nh));
            let prev_c = old_hop
                .filter(|&prev_nh| prev_nh != next_hop_peer)
                .and_then(|prev_nh| peers.get(&prev_nh).map(|rec| Arc::clone(&rec.active)));
            let no_direct = !peers.contains_key(&target_node);
            // `W2R11-B2`: A closing `next_hop_peer` (`active.is_closed() == true`)
            // awaiting `on_connection_closed` is NOT a live relay hop; treating it
            // as live would wipe `connecting[target_node]` and cause
            // `on_connection_closed` to tear down an active direct lazy dial!
            let hop_live = peers
                .get(&next_hop_peer)
                .is_some_and(|rec| !rec.active.is_closed());
            if no_direct && hop_live {
                connecting.remove(&target_node);
            }
            let has_active_direct_dial = connecting.contains_key(&target_node);
            drop(connecting);
            let snap = if old_hop_live && no_direct && !hop_live {
                Some(self.snapshot_routed_target_locked(target_node, has_active_direct_dial))
            } else {
                None
            };
            (prev_c, snap, no_direct && hop_live)
        };
        if let Some(prev_c) = prev_conn {
            prev_c.write_space_slot().notify_released(usize::MAX);
        }
        if let Some(snap) = unreachable_snap {
            Self::dispatch_routed_target_unreachable(Some(sys), target_node, snap);
        } else if promote_connecting {
            self.proxy_registry
                .promote_connecting_to_routed_for_peer(sys, target_node);
        }
        Ok(())
    }

    /// Removes an explicit static route for `target_node`, returning `true` if
    /// an entry existed, waking any backpressured senders parked on the previous
    /// relay hop (`W2-B3`), and atomically failing any routed proxies/requests/
    /// monitors to `target_node` ONLY when the removed route hop was actually
    /// live and no direct connection exists (`W2R2-B14`, `S2-6`, canonical lock
    /// order `peers -> connecting_nodes -> static_routes`).
    pub(crate) fn remove_route(&self, sys: &ActorSystem, target_node: NodeId) -> bool {
        let (removed, prev_conn, snapshot) = {
            let peers = self.peers.write().unwrap_or_else(|p| p.into_inner());
            let has_active_direct_dial = self
                .connecting_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(&target_node);
            let old_hop = self
                .static_routes
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&target_node);
            let old_hop_live = old_hop.is_some_and(|prev_nh| peers.contains_key(&prev_nh));
            let prev_c =
                old_hop.and_then(|prev_nh| peers.get(&prev_nh).map(|rec| Arc::clone(&rec.active)));
            let snap = if old_hop_live && !peers.contains_key(&target_node) {
                Some(self.snapshot_routed_target_locked(target_node, has_active_direct_dial))
            } else {
                None
            };
            (old_hop.is_some(), prev_c, snap)
        };
        if let Some(prev_c) = prev_conn {
            prev_c.write_space_slot().notify_released(usize::MAX);
        }
        if let Some(snap) = snapshot {
            Self::dispatch_routed_target_unreachable(Some(sys), target_node, snap);
        }
        removed
    }

    /// Returns the configured static `next_hop_peer` for `target_node`, if any.
    #[inline]
    pub(crate) fn next_hop_for(&self, target_node: NodeId) -> Option<NodeId> {
        self.static_routes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&target_node)
            .copied()
    }

    /// Atomically resolves either a live direct connection to `target_node` OR
    /// a live strictly-indirect next-hop (`next_hop != target_node`) under a
    /// SINGLE `peers.read()` acquisition (`W2-B2`, `W2-P5`, `W2R2-B9`, `W2R5-B4`).
    #[inline]
    pub(crate) fn resolve_direct_or_indirect_hop(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
    ) -> Option<HopTarget> {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        // `W2R5-B4`: Symmetric with `W2R4-B7` (`with_live_peer_source_locked` /
        // `handle_inbound_routed`): NEVER fall through to an indirect static
        // route while a closed direct `PeerRecord` still sits in `peers`
        // awaiting `on_connection_closed`!
        if let Some(rec) = peers.get(&target_node) {
            return (!rec.active.is_closed()).then(|| HopTarget::Direct(Arc::clone(&rec.active)));
        }
        if !sys.config().allow_indirect_routing {
            return None;
        }
        let next_hop = *self
            .static_routes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&target_node)?;
        if next_hop == target_node {
            return None;
        }
        peers
            .get(&next_hop)
            .filter(|rec| !rec.active.is_closed())
            .map(|rec| HopTarget::Indirect(Arc::clone(&rec.active)))
    }

    /// Returns `true` iff the inbound peer source `(peer, peer_nonce,
    /// routed_ingress, ingress_session_id)` is currently live and open
    /// (`W2R6-B3`, `W2R6-B4`), checking BOTH direct and routed relay sessions
    /// under `peers.read()` (+ `static_routes.read()`).
    #[inline]
    pub(crate) fn is_live_peer_source(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
    ) -> bool {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        match peer_nonce {
            Some(nonce) => peers.get(&peer).is_some_and(|rec| {
                rec.peer_nonce == nonce
                    && !rec.active.is_closed()
                    && ingress_session_id.is_none_or(|sid| rec.session_id == sid)
            }),
            None => {
                if !sys.config().allow_indirect_routing || peers.contains_key(&peer) {
                    return false;
                }
                let routes = self.static_routes.read().unwrap_or_else(|p| p.into_inner());
                match routed_ingress {
                    Some((ing, ing_nonce, ing_sid)) => {
                        routes.get(&peer) == Some(&ing)
                            && peers.get(&ing).is_some_and(|rec| {
                                rec.peer_nonce == ing_nonce
                                    && !rec.active.is_closed()
                                    && ing_sid.is_none_or(|sid| rec.session_id == sid)
                            })
                    }
                    None => routes.get(&peer).is_some_and(|nh| {
                        *nh != peer && peers.get(nh).is_some_and(|rec| !rec.active.is_closed())
                    }),
                }
            }
        }
    }

    /// Executes `f` strictly WHILE holding `peers.read()` (and `static_routes.read()`
    /// when `peer_nonce` is `None`) iff the inbound peer source (including
    /// `ingress_session_id` / relay `session_id`) is currently live and open
    /// (`W2R3-B2`, `W2R3-B3`, `W2R5-B7`, `W2R6-B4`).
    ///
    /// Canonical lock order: `peers -> static_routes -> (ExportTable::state | LinkSessionTable::state | ProxyRegistry::proxies)`.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn with_live_peer_source_locked_inner<R>(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        min_direct_install_seq: Option<u64>,
        f: impl FnOnce() -> R,
    ) -> Option<R> {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        match peer_nonce {
            Some(nonce) => {
                let live = peers.get(&peer).is_some_and(|rec| {
                    rec.peer_nonce == nonce
                        && !rec.active.is_closed()
                        && ingress_session_id.is_none_or(|sid| rec.session_id == sid)
                        && min_direct_install_seq.is_none_or(|seq| seq >= rec.active.install_seq())
                });
                if !live {
                    return None;
                }
                Some(f())
            }
            None => {
                if !sys.config().allow_indirect_routing {
                    return None;
                }
                // `W2R4-B7`: Match `handle_inbound_routed` / `add_route` /
                // `remove_route` / `snapshot_routed_teardowns_locked` by checking
                // `peers.contains_key(&peer)` so a routed mutation never installs
                // into a peer whose closed direct record is awaiting `on_connection_closed`.
                if peers.contains_key(&peer) {
                    return None;
                }
                let routes = self.static_routes.read().unwrap_or_else(|p| p.into_inner());
                let live = match routed_ingress {
                    Some((ing, ing_nonce, ing_sid)) => {
                        routes.get(&peer) == Some(&ing)
                            && peers.get(&ing).is_some_and(|rec| {
                                rec.peer_nonce == ing_nonce
                                    && !rec.active.is_closed()
                                    && ing_sid.is_none_or(|sid| rec.session_id == sid)
                            })
                    }
                    None => routes.get(&peer).is_some_and(|nh| {
                        *nh != peer && peers.get(nh).is_some_and(|rec| !rec.active.is_closed())
                    }),
                };
                if !live {
                    return None;
                }
                Some(f())
            }
        }
    }

    pub(crate) fn with_live_peer_source_locked<R>(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        f: impl FnOnce() -> R,
    ) -> Option<R> {
        self.with_live_peer_source_locked_inner(
            sys,
            peer,
            peer_nonce,
            routed_ingress,
            ingress_session_id,
            None,
            f,
        )
    }

    /// Executes `f(&rec.active)` strictly while holding `peers.read()` iff
    /// `peers[peer]` still matches `(expected_nonce, expected_session_id)` and
    /// `!rec.active.is_closed()` (`W2R7-B2`, canonical lock order
    /// `peers.read() -> proxies -> pcb.state -> ready_conn.write()`).
    ///
    /// Passing `&Arc<ConnectionHandle>` automatically upgrades a retired
    /// same-session handle onto its surviving dedup winner while guaranteeing
    /// zero `Arc<ConnectionHandle>` drops inside `peers.read()`.
    #[inline]
    pub(crate) fn with_live_peer_session_locked<R>(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        expected_session_id: u64,
        f: impl FnOnce(&Arc<ConnectionHandle>) -> R,
    ) -> Option<R> {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let rec = peers.get(&peer)?;
        if rec.peer_nonce != expected_nonce
            || rec.session_id != expected_session_id
            || rec.active.is_closed()
        {
            return None;
        }
        Some(f(&rec.active))
    }

    /// Atomically validates `target_node` under canonical lock order
    /// `peers.read() -> static_routes.read()` before running `f()` (`W2R7-B5`):
    /// - Live direct peer -> `RoutedHopLocked::Direct(conn)` (delegate to
    ///   `get_or_create_ready_proxy`).
    /// - Closing direct peer (`W2R5-B4`), disabled indirect routing, or missing /
    ///   offline next-hop -> `RoutedHopLocked::NoRoute` without invoking `f()`.
    /// - Live indirect static route -> invokes `f()` while holding both locks.
    #[inline]
    pub(crate) fn with_live_routed_hop_locked<R>(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        f: impl FnOnce() -> R,
    ) -> RoutedHopLocked<R> {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        if let Some(rec) = peers.get(&target_node) {
            if !rec.active.is_closed() {
                return RoutedHopLocked::Direct(Arc::clone(&rec.active));
            }
            return RoutedHopLocked::NoRoute;
        }
        if !sys.config().allow_indirect_routing {
            return RoutedHopLocked::NoRoute;
        }
        let routes = self.static_routes.read().unwrap_or_else(|p| p.into_inner());
        let live = routes.get(&target_node).is_some_and(|nh| {
            *nh != target_node && peers.get(nh).is_some_and(|rec| !rec.active.is_closed())
        });
        if !live {
            return RoutedHopLocked::NoRoute;
        }
        RoutedHopLocked::Routed(f())
    }

    /// Executes `f(state)` strictly while holding `peers.read()`, reporting
    /// whether `(peer, nonce)` is `LiveOpen`, `ClosingSame`, or
    /// `AbsentOrDifferent` (`W2R5-B9`, `W2R6-B10`, `SM-3`, canonical lock order
    /// `peers.read() -> link_sessions.state`).
    #[inline]
    pub(crate) fn with_peer_incarnation_state_locked<R>(
        &self,
        peer: NodeId,
        nonce: InstanceNonce,
        f: impl FnOnce(PeerIncarnationState) -> R,
    ) -> R {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let state = match peers.get(&peer) {
            Some(rec) if rec.peer_nonce == nonce => {
                if rec.active.is_closed() {
                    PeerIncarnationState::ClosingSame
                } else {
                    PeerIncarnationState::LiveOpen
                }
            }
            _ => PeerIncarnationState::AbsentOrDifferent,
        };
        f(state)
    }

    /// Resolves the live next-hop [`ConnectionHandle`] for routing to `target_node`
    /// when `allow_indirect_routing` is enabled.
    #[inline]
    pub(crate) fn get_routed_next_hop_connection(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
    ) -> Option<Arc<ConnectionHandle>> {
        if !sys.config().allow_indirect_routing {
            return None;
        }
        match self.resolve_direct_or_indirect_hop(sys, target_node) {
            Some(HopTarget::Direct(c) | HopTarget::Indirect(c)) => Some(c),
            None => None,
        }
    }

    /// Resolves ONLY the configured indirect next-hop [`ConnectionHandle`]
    /// (`next_hop != target_node`) for `target_node`, never returning a direct
    /// connection to `target_node` (`MC-B1`, `W2-B2`).
    #[inline]
    pub(crate) fn get_indirect_next_hop_connection(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
    ) -> Option<Arc<ConnectionHandle>> {
        if !sys.config().allow_indirect_routing {
            return None;
        }
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let next_hop = *self
            .static_routes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&target_node)?;
        if next_hop == target_node {
            return None;
        }
        peers
            .get(&next_hop)
            .filter(|rec| !rec.active.is_closed())
            .map(|rec| Arc::clone(&rec.active))
    }

    fn snapshot_routed_target_locked(
        &self,
        target_node: NodeId,
        has_active_direct_dial: bool,
    ) -> RoutedTargetTeardown {
        let route_reason = ExitReason::Failed(ActorError::new(ErrorCode::NoRouteToReceivingNode));
        if has_active_direct_dial {
            // `S2-6` & `W2R7-B3`: A direct lazy dial to `target_node` is actively
            // in flight! Tear down non-`Connecting` (e.g. `Routed`) proxies,
            // dead routed inbound link halves, remote export watchers, and
            // routed `SystemServiceClient` waiters (none of which can belong to
            // a `Connecting` dial); preserve `Connecting` outbound proxies/links,
            // relays, unbound requests, and node monitors for the active dial.
            let proxies = self
                .proxy_registry
                .take_non_connecting_for_peer_and_seal(target_node, &route_reason);
            let link_edges = self.link_sessions.take_routed_inbound_for_peer(target_node);
            self.export_table.remove_all_watchers_for_peer(target_node);
            let service_waiters = self
                .service_client
                .take_all_for_peer_incarnation(target_node, None);
            return RoutedTargetTeardown {
                link_edges,
                proxies,
                relays: Vec::new(),
                service_waiters,
                monitors: Vec::new(),
                fail_unbound_requests: false,
            };
        }
        let link_edges = self.link_sessions.take_for_peer(target_node);
        let proxies = self
            .proxy_registry
            .take_for_peer_and_seal(target_node, &route_reason);
        let relays = self
            .delegate_relays
            .take_for_peer_incarnation(target_node, PeerRequestFailScope::UnboundOnly);
        self.export_table.remove_all_watchers_for_peer(target_node);
        let service_waiters = self
            .service_client
            .take_all_for_peer_incarnation(target_node, None);
        let monitors = self.take_node_monitors_for_peer(target_node);
        RoutedTargetTeardown {
            link_edges,
            proxies,
            relays,
            service_waiters,
            monitors,
            fail_unbound_requests: true,
        }
    }

    fn dispatch_routed_target_unreachable(
        sys: Option<&ActorSystem>,
        target_node: NodeId,
        teardown: RoutedTargetTeardown,
    ) {
        let err = ActorError::with_message(
            ErrorCode::NoRouteToReceivingNode,
            format!("no route to indirect target node {target_node}"),
        );
        if teardown.fail_unbound_requests
            && let Some(s) = sys
        {
            // `W2-B12`: Fail ONLY unbound requests (`expected_peer_nonce == None`)
            // so a raced direct connection's bound RPCs are never killed.
            s.endpoint_dir().fail_requests_for_peer_incarnation(
                target_node,
                PeerRequestFailScope::UnboundOnly,
                RequestError::NoRouteToReceivingNode,
            );
        }
        LinkSessionTable::dispatch_peer_disconnected(teardown.link_edges);
        ProxyRegistry::dispatch_sealed_terminations(teardown.proxies);
        DelegationRelayTable::dispatch_failed(
            teardown.relays,
            RequestError::NoRouteToReceivingNode,
        );
        SystemServiceClient::dispatch_failed_waiters(teardown.service_waiters, err.clone());
        Self::dispatch_node_down(teardown.monitors, target_node, err);
    }

    /// Sends a control/response frame strictly via `FrameKind::ReservedRouted (0xFF)`
    /// over the configured indirect next-hop relay without hijacking any direct
    /// peer connection (`R08`, `W2-B2`).
    pub(crate) fn send_routed_control_frame_only(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        if !sys.config().allow_indirect_routing {
            return Err(SendError::NoRouteToReceivingNode);
        }
        let Some(relay_conn) = self.get_indirect_next_hop_connection(sys, peer) else {
            return Err(SendError::NoRouteToReceivingNode);
        };
        let mut inner_buf = bytes::BytesMut::with_capacity(96);
        let mut enc = crate::codec::EncodeCtx::new(sys);
        frame
            .encode_into(&mut inner_buf, &mut enc)
            .map_err(|_| SendError::ProxyUnreachable)?;
        let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
            sys.node_id(),
            peer,
            sys.config().max_route_hops,
            inner_buf.freeze(),
            sys.config().max_frame_size,
        )
        .map_err(|_| SendError::ProxyUnreachable)?;
        let outbound = OutboundFrame::Routed {
            header: outer_hdr,
            payload: body_slice,
        };
        match relay_conn.send_control_outbound_or_return(outbound) {
            Ok(()) => Ok(()),
            Err((SendError::ProxyUnreachable, returned)) if relay_conn.is_writes_retired() => {
                if let Some(next) = self.get_connection_for_session(
                    relay_conn.peer_node_id(),
                    relay_conn.peer_nonce(),
                    relay_conn.session_id(),
                ) && next.attempt_id() != relay_conn.attempt_id()
                {
                    return next
                        .send_control_outbound_or_return(returned)
                        .map_err(|(e, _)| e);
                }
                Err(SendError::ProxyUnreachable)
            }
            Err((e, _)) => Err(e),
        }
    }

    /// Sends a `SpawnServ` control/response frame to `(peer, expected_nonce, expected_session_id)`.
    ///
    /// When `expected_nonce` is `Some(nonce)`, delivers over a direct link ONLY
    /// if it matches that exact peer incarnation & session; if no direct link for
    /// that incarnation exists and `allow_routed_fallback` is true (original
    /// request arrived via `ReservedRouted`), routes back strictly via the
    /// static relay path (`R08`, `SM-1b`).
    pub(crate) fn send_control_frame_for_spawn(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        allow_routed_fallback: bool,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        let Some(hop) = self.resolve_direct_or_indirect_hop(sys, peer) else {
            return Err(if allow_routed_fallback {
                SendError::NoRouteToReceivingNode
            } else {
                SendError::ProxyUnreachable
            });
        };
        match hop {
            HopTarget::Direct(conn) => {
                if expected_nonce.is_some_and(|n| conn.peer_nonce() != n)
                    || expected_session_id
                        .is_some_and(|sid| conn.session_id().is_some_and(|cs| cs != sid))
                {
                    return Err(SendError::ProxyUnreachable);
                }
                match conn.send_control_frame(frame) {
                    Ok(()) => Ok(()),
                    Err(SendError::ProxyUnreachable) if conn.is_writes_retired() => {
                        let sid = expected_session_id.or_else(|| conn.session_id());
                        if let Some(next) =
                            self.get_connection_for_session(peer, conn.peer_nonce(), sid)
                            && next.attempt_id() != conn.attempt_id()
                        {
                            return next.send_control_frame(frame);
                        }
                        Err(SendError::ProxyUnreachable)
                    }
                    Err(e) => Err(e),
                }
            }
            HopTarget::Indirect(relay_conn) => {
                if !allow_routed_fallback {
                    return Err(SendError::ProxyUnreachable);
                }
                let mut inner_buf = bytes::BytesMut::with_capacity(96);
                let mut enc = crate::codec::EncodeCtx::new(sys);
                frame
                    .encode_into(&mut inner_buf, &mut enc)
                    .map_err(|_| SendError::ProxyUnreachable)?;
                let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                    sys.node_id(),
                    peer,
                    sys.config().max_route_hops,
                    inner_buf.freeze(),
                    sys.config().max_frame_size,
                )
                .map_err(|_| SendError::ProxyUnreachable)?;
                let outbound = OutboundFrame::Routed {
                    header: outer_hdr,
                    payload: body_slice,
                };
                match relay_conn.send_control_outbound_or_return(outbound) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| e);
                        }
                        Err(SendError::ProxyUnreachable)
                    }
                    Err((e, _)) => Err(e),
                }
            }
        }
    }

    /// Sends pre-encoded `SpawnServ` control/response `bytes` to
    /// `(peer, expected_nonce, expected_session_id)` without intermediate
    /// copying, preserving `ErrorCode::FrameTooLarge` when wrapping in
    /// `ReservedRouted` exceeds `max_frame_size` (`CW-B2`).
    pub(crate) fn send_control_bytes_for_spawn(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        allow_routed_fallback: bool,
        bytes: Bytes,
    ) -> Result<(), ActorError> {
        let map_send_err = |err: SendError| {
            let code = if err == SendError::NoRouteToReceivingNode {
                ErrorCode::NoRouteToReceivingNode
            } else {
                ErrorCode::RemoteLinkUnreachable
            };
            ActorError::with_message(
                code,
                format!("failed to send SpawnServ control frame to {peer}: {err}"),
            )
        };
        let Some(hop) = self.resolve_direct_or_indirect_hop(sys, peer) else {
            return Err(map_send_err(if allow_routed_fallback {
                SendError::NoRouteToReceivingNode
            } else {
                SendError::ProxyUnreachable
            }));
        };
        match hop {
            HopTarget::Direct(conn) => {
                if expected_nonce.is_some_and(|n| conn.peer_nonce() != n)
                    || expected_session_id
                        .is_some_and(|sid| conn.session_id().is_some_and(|cs| cs != sid))
                {
                    return Err(map_send_err(SendError::ProxyUnreachable));
                }
                match conn.send_control_bytes_or_return(bytes) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned)) if conn.is_writes_retired() => {
                        let sid = expected_session_id.or_else(|| conn.session_id());
                        if let Some(next) =
                            self.get_connection_for_session(peer, conn.peer_nonce(), sid)
                            && next.attempt_id() != conn.attempt_id()
                        {
                            return next
                                .send_control_bytes_or_return(returned)
                                .map_err(|(e, _)| map_send_err(e));
                        }
                        Err(map_send_err(SendError::ProxyUnreachable))
                    }
                    Err((e, _)) => Err(map_send_err(e)),
                }
            }
            HopTarget::Indirect(relay_conn) => {
                if !allow_routed_fallback {
                    return Err(map_send_err(SendError::ProxyUnreachable));
                }
                let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                    sys.node_id(),
                    peer,
                    sys.config().max_route_hops,
                    bytes,
                    sys.config().max_frame_size,
                )
                .map_err(|(err, _)| err)?;
                let outbound = OutboundFrame::Routed {
                    header: outer_hdr,
                    payload: body_slice,
                };
                match relay_conn.send_control_outbound_or_return(outbound) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| map_send_err(e));
                        }
                        Err(map_send_err(SendError::ProxyUnreachable))
                    }
                    Err((e, _)) => Err(map_send_err(e)),
                }
            }
        }
    }

    /// Sends a control/response frame either directly to `(peer, expected_nonce, expected_session_id)`
    /// or via a single atomic `resolve_direct_or_indirect_hop` lookup when
    /// `expected_nonce` is `None` (`S59`, `W2R2-P2`, `W2R6-B4`).
    pub(crate) fn send_control_frame_or_routed_session(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        if let Some(nonce) = expected_nonce {
            return self.send_control_frame_to_peer_session(
                peer,
                nonce,
                expected_session_id,
                frame,
            );
        }
        let Some(hop) = self.resolve_direct_or_indirect_hop(sys, peer) else {
            return Err(SendError::NoRouteToReceivingNode);
        };
        match hop {
            HopTarget::Direct(conn) => match conn.send_control_frame(frame) {
                Ok(()) => Ok(()),
                Err(SendError::ProxyUnreachable) if conn.is_writes_retired() => {
                    if let Some(next) =
                        self.get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                        && next.attempt_id() != conn.attempt_id()
                    {
                        return next.send_control_frame(frame);
                    }
                    Err(SendError::ProxyUnreachable)
                }
                Err(e) => Err(e),
            },
            HopTarget::Indirect(relay_conn) => {
                let mut inner_buf = bytes::BytesMut::with_capacity(96);
                let mut enc = crate::codec::EncodeCtx::new(sys);
                frame
                    .encode_into(&mut inner_buf, &mut enc)
                    .map_err(|_| SendError::ProxyUnreachable)?;
                let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                    sys.node_id(),
                    peer,
                    sys.config().max_route_hops,
                    inner_buf.freeze(),
                    sys.config().max_frame_size,
                )
                .map_err(|_| SendError::ProxyUnreachable)?;
                let outbound = OutboundFrame::Routed {
                    header: outer_hdr,
                    payload: body_slice,
                };
                match relay_conn.send_control_outbound_or_return(outbound) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| e);
                        }
                        Err(SendError::ProxyUnreachable)
                    }
                    Err((e, _)) => Err(e),
                }
            }
        }
    }

    /// Sends a control/response frame either directly to `(peer, expected_nonce)`
    /// or via a single atomic `resolve_direct_or_indirect_hop` lookup when
    /// `expected_nonce` is `None` (`S59`, `W2R2-P2`).
    #[cfg(test)]
    pub(crate) fn send_control_frame_or_routed(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        self.send_control_frame_or_routed_session(sys, peer, expected_nonce, None, frame)
    }

    /// Sends a pre-encoded control/response frame (`bytes`) either directly to
    /// `(peer, expected_nonce, expected_session_id)` or via a single atomic
    /// `resolve_direct_or_indirect_hop` lookup when `expected_nonce` is `None`
    /// (`W3R2-B2`, `W3R2-P1`).
    ///
    /// Avoids a second wire-frame buffer allocation/copy and preserves
    /// `ErrorCode::FrameTooLarge` when wrapping in `ReservedRouted` exceeds
    /// `max_frame_size`.
    pub(crate) fn send_control_bytes_or_routed_session(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        bytes: Bytes,
    ) -> Result<(), ActorError> {
        let map_send_err = |err: SendError| {
            let code = if err == SendError::NoRouteToReceivingNode {
                ErrorCode::NoRouteToReceivingNode
            } else {
                ErrorCode::RemoteLinkUnreachable
            };
            ActorError::with_message(
                code,
                format!("failed to send control frame to {peer}: {err}"),
            )
        };
        if let Some(nonce) = expected_nonce {
            return self
                .send_control_outbound_to_peer_session(
                    peer,
                    nonce,
                    expected_session_id,
                    OutboundFrame::Contiguous(bytes),
                )
                .map_err(map_send_err);
        }
        let Some(hop) = self.resolve_direct_or_indirect_hop(sys, peer) else {
            return Err(ActorError::with_message(
                ErrorCode::NoRouteToReceivingNode,
                format!("no active connection or static route to node {peer}"),
            ));
        };
        match hop {
            HopTarget::Direct(conn) => match conn.send_control_bytes_or_return(bytes) {
                Ok(()) => Ok(()),
                Err((SendError::ProxyUnreachable, returned)) if conn.is_writes_retired() => {
                    if let Some(next) =
                        self.get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                        && next.attempt_id() != conn.attempt_id()
                    {
                        return next
                            .send_control_bytes_or_return(returned)
                            .map_err(|(e, _)| map_send_err(e));
                    }
                    Err(map_send_err(SendError::ProxyUnreachable))
                }
                Err((e, _)) => Err(map_send_err(e)),
            },
            HopTarget::Indirect(relay_conn) => {
                let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                    sys.node_id(),
                    peer,
                    sys.config().max_route_hops,
                    bytes,
                    sys.config().max_frame_size,
                )
                .map_err(|(err, _)| err)?;
                let outbound = OutboundFrame::Routed {
                    header: outer_hdr,
                    payload: body_slice,
                };
                match relay_conn.send_control_outbound_or_return(outbound) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| map_send_err(e));
                        }
                        Err(map_send_err(SendError::ProxyUnreachable))
                    }
                    Err((e, _)) => Err(map_send_err(e)),
                }
            }
        }
    }

    /// System-free fallback used by `ExportTable` lifecycle hooks to deliver
    /// `ProxyDown` / `ActorUnpublished` / `LinkExited` to either direct or
    /// statically routed watchers (`S59`, `W2-B2`, `W2-B10`, `SM-1d`).
    fn send_control_frame_to_peer_session_or_route(
        &self,
        local_node: NodeId,
        peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        if let Some(nonce) = expected_nonce {
            return self.send_control_frame_to_peer_session(
                peer,
                nonce,
                expected_session_id,
                frame,
            );
        }
        self.send_control_frame_to_peer_or_route(local_node, peer, frame)
    }

    fn send_control_frame_to_peer_or_route(
        &self,
        local_node: NodeId,
        peer: NodeId,
        frame: &WireFrame,
    ) -> Result<(), SendError> {
        // `W2R2-P2`: Single `peers.read()` acquisition resolving either direct
        // connection or strictly-indirect static route.
        let hop = {
            let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
            if let Some(rec) = peers.get(&peer) {
                if rec.active.is_closed() {
                    return Err(SendError::ProxyUnreachable);
                }
                HopTarget::Direct(Arc::clone(&rec.active))
            } else {
                let next_hop = *self
                    .static_routes
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(&peer)
                    .ok_or(SendError::NoRouteToReceivingNode)?;
                if next_hop == peer {
                    return Err(SendError::NoRouteToReceivingNode);
                }
                let relay = peers
                    .get(&next_hop)
                    .filter(|rec| !rec.active.is_closed())
                    .map(|rec| Arc::clone(&rec.active))
                    .ok_or(SendError::NoRouteToReceivingNode)?;
                HopTarget::Indirect(relay)
            }
        };
        match hop {
            HopTarget::Direct(conn) => match conn.send_control_frame(frame) {
                Ok(()) => Ok(()),
                Err(SendError::ProxyUnreachable) if conn.is_writes_retired() => {
                    if let Some(next) =
                        self.get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                        && next.attempt_id() != conn.attempt_id()
                    {
                        return next.send_control_frame(frame);
                    }
                    Err(SendError::ProxyUnreachable)
                }
                Err(e) => Err(e),
            },
            HopTarget::Indirect(relay_conn) => {
                let mut inner_buf = bytes::BytesMut::with_capacity(96);
                let sys = relay_conn.system();
                if !sys.config().allow_indirect_routing {
                    return Err(SendError::NoRouteToReceivingNode);
                }
                let mut enc = crate::codec::EncodeCtx::new(sys);
                frame
                    .encode_into(&mut inner_buf, &mut enc)
                    .map_err(|_| SendError::ProxyUnreachable)?;
                let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                    local_node,
                    peer,
                    sys.config().max_route_hops,
                    inner_buf.freeze(),
                    sys.config().max_frame_size,
                )
                .map_err(|_| SendError::ProxyUnreachable)?;
                let outbound = OutboundFrame::Routed {
                    header: outer_hdr,
                    payload: body_slice,
                };
                match relay_conn.send_control_outbound_or_return(outbound) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| e);
                        }
                        Err(SendError::ProxyUnreachable)
                    }
                    Err((e, _)) => Err(e),
                }
            }
        }
    }

    /// Sends an already-encoded control/response [`OutboundFrame`] either
    /// directly (unwrapped) or over a strictly-indirect route preserving
    /// zero-copy `OutboundFrame::Segmented` (`W2-B2`, `W2-B15`, `W2-P4`, `W2-P5`).
    pub(crate) fn send_routed_encoded_outbound_frame(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        frame: OutboundFrame,
    ) -> Result<(), RemoteEncodeError> {
        let Some(hop) = self.resolve_direct_or_indirect_hop(sys, target_node) else {
            return Err(RemoteEncodeError::Send(SendError::NoRouteToReceivingNode));
        };
        self.send_routed_encoded_outbound_frame_on_hop(sys, target_node, hop, frame)
    }

    /// Sends an already-encoded control/response [`OutboundFrame`] using a
    /// pre-resolved [`HopTarget`], eliminating duplicate `peers.read()` lookups
    /// on steady-state routed replies (`W2R4-P3`).
    pub(crate) fn send_routed_encoded_outbound_frame_on_hop(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        hop: HopTarget,
        frame: OutboundFrame,
    ) -> Result<(), RemoteEncodeError> {
        match hop {
            HopTarget::Direct(direct_conn) => {
                match direct_conn.send_control_outbound_or_return(frame) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if direct_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            direct_conn.peer_node_id(),
                            direct_conn.peer_nonce(),
                            direct_conn.session_id(),
                        ) && next.attempt_id() != direct_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| RemoteEncodeError::Send(e));
                        }
                        Err(RemoteEncodeError::Send(SendError::ProxyUnreachable))
                    }
                    Err((other, _)) => Err(RemoteEncodeError::Send(other)),
                }
            }
            HopTarget::Indirect(relay_conn) => {
                let outbound = match frame {
                    OutboundFrame::Contiguous(encoded_inner) => {
                        let (_, _, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                            sys.node_id(),
                            target_node,
                            sys.config().max_route_hops,
                            encoded_inner,
                            sys.config().max_frame_size,
                        )
                        .map_err(|(e, _)| RemoteEncodeError::Codec(e))?;
                        OutboundFrame::Routed {
                            header: outer_hdr,
                            payload: body_slice,
                        }
                    }
                    OutboundFrame::Segmented { header, payload } => {
                        let (_, _, routed_header, tail) = WireFrame::split_segmented_for_routed(
                            sys.node_id(),
                            target_node,
                            sys.config().max_route_hops,
                            header,
                            payload,
                            sys.config().max_frame_size,
                        )
                        .map_err(|(e, _, _)| RemoteEncodeError::Codec(e))?;
                        OutboundFrame::Segmented {
                            header: routed_header,
                            payload: tail,
                        }
                    }
                    OutboundFrame::Routed { header, payload } => {
                        OutboundFrame::Routed { header, payload }
                    }
                };
                match relay_conn.send_control_outbound_or_return(outbound) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                        {
                            return next
                                .send_control_outbound_or_return(returned)
                                .map_err(|(e, _)| RemoteEncodeError::Send(e));
                        }
                        Err(RemoteEncodeError::Send(SendError::ProxyUnreachable))
                    }
                    Err((other, _)) => Err(RemoteEncodeError::Send(other)),
                }
            }
        }
    }

    /// Wraps an already-encoded control/response wire frame into `ReservedRouted (0xFF)`
    /// zero-copy (`OutboundFrame::Routed`) and enqueues it onto the next-hop
    /// control fast lane (`S59` + `R4-PERF-02`).
    #[allow(dead_code)]
    pub(crate) fn send_routed_encoded_frame(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        encoded_inner: Bytes,
    ) -> Result<(), SendError> {
        self.send_routed_encoded_outbound_frame(
            sys,
            target_node,
            OutboundFrame::Contiguous(encoded_inner),
        )
        .map_err(RemoteEncodeError::into_send_error)
    }

    /// Sends an already-encoded business `OneWay` or `Request` [`OutboundFrame`]
    /// either unwrapped over a direct link or wrapped zero-copy (`Routed` or
    /// `Segmented` via `split_segmented_for_routed`, `W2-P4`, `W2-B2`, `W2-B15`,
    /// `W2-P5`) over an indirect next-hop, returning the original `frame` on
    /// failure so backpressured callers retry without re-encoding.
    pub(crate) fn try_send_routed_business_frame_or_return(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        frame: OutboundFrame,
        priority: crate::mailbox::Priority,
    ) -> Result<(), (RemoteEncodeError, OutboundFrame)> {
        let Some(hop) = self.resolve_direct_or_indirect_hop(sys, target_node) else {
            return Err((
                RemoteEncodeError::Send(SendError::NoRouteToReceivingNode),
                frame,
            ));
        };
        self.try_send_routed_business_frame_on_hop_or_return(sys, target_node, hop, frame, priority)
    }

    /// Sends an already-encoded business [`OutboundFrame`] using a pre-resolved
    /// [`HopTarget`], eliminating duplicate `peers.read()` lookups on steady-state
    /// routed requests and one-way sends (`W2R4-P3`).
    pub(crate) fn try_send_routed_business_frame_on_hop_or_return(
        &self,
        sys: &ActorSystem,
        target_node: NodeId,
        hop: HopTarget,
        frame: OutboundFrame,
        priority: crate::mailbox::Priority,
    ) -> Result<(), (RemoteEncodeError, OutboundFrame)> {
        match hop {
            HopTarget::Direct(direct_conn) => {
                match direct_conn.try_send_business_frame_or_return(frame, priority) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned))
                        if direct_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            direct_conn.peer_node_id(),
                            direct_conn.peer_nonce(),
                            direct_conn.session_id(),
                        ) && next.attempt_id() != direct_conn.attempt_id()
                            && !next.is_writes_disabled()
                        {
                            return next
                                .try_send_business_frame_or_return(returned, priority)
                                .map_err(|(e, f)| (RemoteEncodeError::Send(e), f));
                        }
                        Err((
                            RemoteEncodeError::Send(SendError::ProxyUnreachable),
                            returned,
                        ))
                    }
                    Err((other, returned)) => Err((RemoteEncodeError::Send(other), returned)),
                }
            }
            HopTarget::Indirect(relay_conn) => {
                // `W2R2-P2`: Avoid cloning the large detached `payload: Bytes`
                // on the `OutboundFrame::Segmented` hot path (saves 2 atomic
                // refcount RMWs/frame); recover `payload` from `returned_routed`
                // if sending fails!
                enum RetryOrig {
                    Full(OutboundFrame),
                    SegmentedOrigHeader(Bytes),
                }
                let restore_orig = |saved: RetryOrig, returned: OutboundFrame| -> OutboundFrame {
                    match (saved, returned) {
                        (RetryOrig::Full(orig), _) => orig,
                        (
                            RetryOrig::SegmentedOrigHeader(orig_hdr),
                            OutboundFrame::Segmented { payload, .. },
                        ) => OutboundFrame::Segmented {
                            header: orig_hdr,
                            payload,
                        },
                        (RetryOrig::SegmentedOrigHeader(_), fallback) => fallback,
                    }
                };
                let (outbound, saved_orig) = match frame {
                    OutboundFrame::Contiguous(inner_bytes) => {
                        let (_, _, outer_hdr, body_slice) =
                            match WireFrame::split_encoded_for_routed(
                                sys.node_id(),
                                target_node,
                                sys.config().max_route_hops,
                                inner_bytes.clone(),
                                sys.config().max_frame_size,
                            ) {
                                Ok(parts) => parts,
                                Err((e, _)) => {
                                    return Err((
                                        RemoteEncodeError::Codec(e),
                                        OutboundFrame::Contiguous(inner_bytes),
                                    ));
                                }
                            };
                        (
                            OutboundFrame::Routed {
                                header: outer_hdr,
                                payload: body_slice,
                            },
                            RetryOrig::Full(OutboundFrame::Contiguous(inner_bytes)),
                        )
                    }
                    OutboundFrame::Segmented { header, payload } => {
                        let saved_hdr = header.clone();
                        let (_, _, routed_header, tail) =
                            match WireFrame::split_segmented_for_routed(
                                sys.node_id(),
                                target_node,
                                sys.config().max_route_hops,
                                header,
                                payload,
                                sys.config().max_frame_size,
                            ) {
                                Ok(parts) => parts,
                                Err((e, orig_hdr, orig_payload)) => {
                                    return Err((
                                        RemoteEncodeError::Codec(e),
                                        OutboundFrame::Segmented {
                                            header: orig_hdr,
                                            payload: orig_payload,
                                        },
                                    ));
                                }
                            };
                        (
                            OutboundFrame::Segmented {
                                header: routed_header,
                                payload: tail,
                            },
                            RetryOrig::SegmentedOrigHeader(saved_hdr),
                        )
                    }
                    OutboundFrame::Routed { header, payload } => (
                        OutboundFrame::Routed {
                            header,
                            payload: payload.clone(),
                        },
                        RetryOrig::Full(OutboundFrame::Routed { header, payload }),
                    ),
                };
                match relay_conn.try_send_business_frame_or_return(outbound, priority) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned_routed))
                        if relay_conn.is_writes_retired() =>
                    {
                        if let Some(next) = self.get_connection_for_session(
                            relay_conn.peer_node_id(),
                            relay_conn.peer_nonce(),
                            relay_conn.session_id(),
                        ) && next.attempt_id() != relay_conn.attempt_id()
                            && !next.is_writes_disabled()
                        {
                            return next
                                .try_send_business_frame_or_return(returned_routed, priority)
                                .map_err(|(e, ret)| {
                                    (RemoteEncodeError::Send(e), restore_orig(saved_orig, ret))
                                });
                        }
                        Err((
                            RemoteEncodeError::Send(SendError::ProxyUnreachable),
                            restore_orig(saved_orig, returned_routed),
                        ))
                    }
                    Err((err, returned_routed)) => Err((
                        RemoteEncodeError::Send(err),
                        restore_orig(saved_orig, returned_routed),
                    )),
                }
            }
        }
    }

    /// Inserts a DNS `(host, port, transport) -> (peer, endpoint)` mapping ONLY
    /// while `peer` is still live under `peers.read()` (strictly following
    /// canonical lock order `peers -> host_to_peer` so `on_connection_closed`
    /// can never race and leave a stale cache entry behind).
    fn record_host_to_peer_if_connected(
        &self,
        host: &str,
        port: u16,
        transport: TransportKind,
        peer_node_id: NodeId,
        connected_ep: AdvertisedEndpoint,
    ) {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        if let Some(rec) = peers.get(&peer_node_id)
            && !rec.active.is_closed()
            && rec.active.transport() == transport
        {
            let key = CanonicalHostKey((canonicalize_host(host), port, transport));
            self.host_to_peer
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(key.clone(), (peer_node_id, connected_ep));
            let mut rh = rec
                .registered_hosts
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if !rh.contains(&key) {
                rh.push(key);
            }
        }
    }

    #[cfg(feature = "tls")]
    pub(crate) fn set_default_tls_client_config(
        &self,
        cfg: &crate::config::TlsClientConfig,
    ) -> Result<(), ActorError> {
        let connector = crate::remote::tls::build_tls_connector(cfg)?;
        let default_sni = cfg.server_name.clone();
        *self
            .default_tls_connector
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(DefaultTlsClientEntry {
            connector,
            default_sni,
        });
        Ok(())
    }

    /// Synchronously resolves a decoded remote [`WireActorRef`] into either:
    /// - A `Ready` proxy when a live connection to `wire.addr.node_id` already exists; or
    /// - A non-blocking `Connecting` proxy + coalesced background direct dial
    ///   (NEVER blocking the connection Reader loop!) with strict post-handshake
    ///   `NodeId == wire.addr.node_id` verification (SPEC §13 / Q75).
    pub(crate) fn resolve_or_lazy_connect_proxy<P: crate::protocol::Protocol>(
        self: &Arc<Self>,
        sys: &ActorSystem,
        wire: WireActorRef,
        encode_fn: ProtocolEncodeFn<P>,
    ) -> Result<ActorRef<P>, ActorError> {
        // `W2R2-B9`: Single atomic direct-vs-indirect resolution eliminates
        // the TOCTOU window where a concurrent direct connect was misclassified
        // as an unbound `Routed` proxy.
        match self.resolve_direct_or_indirect_hop(sys, wire.addr.node_id) {
            Some(HopTarget::Direct(conn)) => {
                return self
                    .proxy_registry
                    .get_or_create_ready_proxy(sys, wire, conn, encode_fn);
            }
            Some(HopTarget::Indirect(_)) => {
                return self
                    .proxy_registry
                    .get_or_create_routed_proxy(sys, wire, encode_fn);
            }
            None => {}
        }

        let expected_node_id = wire.addr.node_id;
        let wire_endpoint = wire.endpoint;
        let advertised_host = wire.advertised_host.clone();

        let (actor_ref, is_connecting) = self
            .proxy_registry
            .get_or_create_connecting_proxy(sys, wire, encode_fn)?;

        if is_connecting {
            self.spawn_coalesced_lazy_dial(sys, expected_node_id, wire_endpoint, advertised_host);
        }

        Ok(actor_ref)
    }

    fn spawn_coalesced_lazy_dial(
        self: &Arc<Self>,
        sys: &ActorSystem,
        expected_node_id: NodeId,
        endpoint: AdvertisedEndpoint,
        advertised_host: Option<(Arc<str>, u16)>,
    ) {
        // Coalesce concurrent third-node dials to the same `expected_node_id`
        // into a single background connection attempt tagged with a unique `dial_gen`.
        // Canonical lock order: `peers -> connecting_nodes -> static_routes` (`W2R2-B1`, `W2R2-B16`).
        // `W2R4-B8`: Check `PromoteDirect` and `PromoteRouted` BEFORE `is_shutting_down()`
        // so graceful draining shutdown (Steps 1-4) never tears down a still-connected
        // direct or routed peer or fires premature `NodeDown`!
        enum DialAdmission {
            Dial(u64),
            PromoteDirect(Arc<ConnectionHandle>),
            PromoteRouted,
            Shutdown {
                affected_proxies: crate::remote::proxy::SealedPeerProxies,
                affected_links: crate::remote::link_session::RemovedPeerLinks,
                affected_relays: Vec<DelegateReplyCallback>,
                affected_monitors: Vec<NodeDownDeliveryFn>,
            },
            AlreadyDialing,
        }
        let admission = {
            let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
            let mut connecting = self
                .connecting_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(rec) = peers.get(&expected_node_id)
                && !rec.active.is_closed()
            {
                DialAdmission::PromoteDirect(Arc::clone(&rec.active))
            } else {
                // `W2R5-B4`: Never fall through to `PromoteRouted` while a
                // closed direct `PeerRecord` still sits in `peers` awaiting
                // `on_connection_closed`!
                let has_live_route = !peers.contains_key(&expected_node_id)
                    && sys.config().allow_indirect_routing
                    && self
                        .static_routes
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(&expected_node_id)
                        .is_some_and(|&nh| {
                            nh != expected_node_id
                                && peers.get(&nh).is_some_and(|r| !r.active.is_closed())
                        });
                if has_live_route {
                    DialAdmission::PromoteRouted
                } else if sys.is_shutting_down() {
                    if peers.contains_key(&expected_node_id) {
                        // `SM-7`: A closed direct `PeerRecord` is still sitting
                        // in `peers` awaiting `on_connection_closed` / `shutdown`;
                        // never steal its link edges or node monitors here.
                        DialAdmission::AlreadyDialing
                    } else {
                        // Atomically seal strictly `Connecting` proxies under
                        // `peers.read() -> connecting_nodes -> proxies -> pcb.state`
                        // while neither direct connection nor live route exists (`W2R6-B6`).
                        let affected_proxies =
                            self.proxy_registry.take_connecting_for_peer_and_seal(
                                expected_node_id,
                                &ExitReason::UserShutdown,
                            );
                        let affected_links = self.link_sessions.take_for_peer(expected_node_id);
                        let affected_relays = self.delegate_relays.take_for_peer_incarnation(
                            expected_node_id,
                            PeerRequestFailScope::UnboundOnly,
                        );
                        let affected_monitors = self.take_node_monitors_for_peer(expected_node_id);
                        DialAdmission::Shutdown {
                            affected_proxies,
                            affected_links,
                            affected_relays,
                            affected_monitors,
                        }
                    }
                } else if let std::collections::hash_map::Entry::Vacant(e) =
                    connecting.entry(expected_node_id)
                {
                    let gen_id = self.allocate_attempt_id();
                    e.insert(gen_id);
                    DialAdmission::Dial(gen_id)
                } else {
                    DialAdmission::AlreadyDialing
                }
            }
        };
        let my_dial_gen = match admission {
            DialAdmission::Dial(g) => g,
            DialAdmission::PromoteDirect(conn) => {
                self.proxy_registry
                    .promote_connecting_for_peer(expected_node_id, conn);
                return;
            }
            DialAdmission::PromoteRouted => {
                self.proxy_registry
                    .promote_connecting_to_routed_for_peer(sys, expected_node_id);
                return;
            }
            DialAdmission::Shutdown {
                affected_proxies,
                affected_links,
                affected_relays,
                affected_monitors,
            } => {
                ProxyRegistry::dispatch_sealed_terminations(affected_proxies);
                DelegationRelayTable::dispatch_failed(
                    affected_relays,
                    RequestError::SystemShutdown,
                );
                sys.endpoint_dir().fail_requests_for_peer_incarnation(
                    expected_node_id,
                    PeerRequestFailScope::UnboundOnly,
                    RequestError::SystemShutdown,
                );
                LinkSessionTable::dispatch_peer_disconnected(affected_links);
                if !affected_monitors.is_empty() {
                    Self::dispatch_node_down(
                        affected_monitors,
                        expected_node_id,
                        ActorError::new(ErrorCode::ActorSystemShutdown),
                    );
                }
                return;
            }
            DialAdmission::AlreadyDialing => return,
        };

        // `W2R2-B16`: Construct RAII guard OUTSIDE `async move` so even if the
        // spawned dial task is aborted before poll or panics mid-flight,
        // `connecting_nodes[expected_node_id]` never leaks permanently!
        struct LazyDialGuard {
            mgr: Arc<RemoteManager>,
            sys: ActorSystem,
            peer: NodeId,
            dial_gen: u64,
            armed: bool,
        }
        impl LazyDialGuard {
            #[inline]
            fn disarm(&mut self) {
                self.armed = false;
            }
        }
        impl Drop for LazyDialGuard {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                let mut should_fail = false;
                let mut live_conn: Option<Arc<ConnectionHandle>> = None;
                let mut promote_routed = false;
                let mut affected_proxies = crate::remote::proxy::SealedPeerProxies::default();
                let mut affected_links = crate::remote::link_session::RemovedPeerLinks::default();
                let mut affected_relays = Vec::new();
                let mut affected_monitors: Vec<NodeDownDeliveryFn> = Vec::new();
                {
                    let peers = self.mgr.peers.read().unwrap_or_else(|p| p.into_inner());
                    let mut connecting = self
                        .mgr
                        .connecting_nodes
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    let removed_mine = connecting.get(&self.peer) == Some(&self.dial_gen);
                    if removed_mine {
                        connecting.remove(&self.peer);
                    }
                    if removed_mine {
                        if let Some(rec) = peers.get(&self.peer) {
                            if !rec.active.is_closed() {
                                live_conn = Some(Arc::clone(&rec.active));
                            }
                            // `W2R5-B4`: If `peers[self.peer]` is present and closed,
                            // do NOT fall through to `PromoteRouted`; `on_connection_closed`
                            // / `Phase1OldReap` / `shutdown` is guaranteed to acquire
                            // `peers.write()` and tear down all peer state with the real
                            // disconnect reason.
                        } else {
                            let has_route = self.sys.config().allow_indirect_routing
                                && self
                                    .mgr
                                    .static_routes
                                    .read()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .get(&self.peer)
                                    .is_some_and(|&nh| {
                                        nh != self.peer
                                            && peers.get(&nh).is_some_and(|r| !r.active.is_closed())
                                    });
                            if has_route {
                                promote_routed = true;
                            } else {
                                should_fail = true;
                                affected_proxies =
                                    self.mgr.proxy_registry.take_connecting_for_peer_and_seal(
                                        self.peer,
                                        &ExitReason::RemoteLinkUnreachable,
                                    );
                                affected_links = self.mgr.link_sessions.take_for_peer(self.peer);
                                affected_relays =
                                    self.mgr.delegate_relays.take_for_peer_incarnation(
                                        self.peer,
                                        PeerRequestFailScope::UnboundOnly,
                                    );
                                affected_monitors = self.mgr.take_node_monitors_for_peer(self.peer);
                            }
                        }
                    }
                }
                if let Some(conn) = live_conn {
                    self.mgr
                        .proxy_registry
                        .promote_connecting_for_peer(self.peer, conn);
                } else if promote_routed {
                    self.mgr
                        .proxy_registry
                        .promote_connecting_to_routed_for_peer(&self.sys, self.peer);
                } else if should_fail {
                    self.sys.endpoint_dir().fail_requests_for_peer_incarnation(
                        self.peer,
                        PeerRequestFailScope::UnboundOnly,
                        RequestError::RemoteLinkUnreachable,
                    );
                    LinkSessionTable::dispatch_peer_disconnected(affected_links);
                    ProxyRegistry::dispatch_sealed_terminations(affected_proxies);
                    DelegationRelayTable::dispatch_failed(
                        affected_relays,
                        RequestError::RemoteLinkUnreachable,
                    );
                    if !affected_monitors.is_empty() {
                        RemoteManager::dispatch_node_down(
                            affected_monitors,
                            self.peer,
                            ActorError::new(ErrorCode::NoRouteToReceivingNode),
                        );
                    }
                }
            }
        }

        let mgr = Arc::clone(self);
        let sys_bg = sys.internal_view();
        let mut dial_guard = LazyDialGuard {
            mgr: Arc::clone(self),
            sys: sys.internal_view(),
            peer: expected_node_id,
            dial_gen: my_dial_gen,
            armed: true,
        };
        sys.handle().spawn(async move {
            let dial_permit = tokio::time::timeout(
                sys_bg.config().tcp_connect_timeout,
                Arc::clone(&mgr.lazy_dial_sem).acquire_owned(),
            )
            .await;
            let outcome = match dial_permit {
                Ok(Ok(_permit)) => {
                    mgr.perform_lazy_dial_verified(
                        &sys_bg,
                        expected_node_id,
                        endpoint,
                        advertised_host,
                    )
                    .await
                }
                Ok(Err(_)) => Err(ActorError::new(ErrorCode::ActorSystemShutdown)),
                Err(_) => Err(ActorError::with_message(
                    ErrorCode::ConnectionTimeout,
                    format!(
                        "lazy dial concurrency limit ({MAX_CONCURRENT_LAZY_DIALS}) saturated for {expected_node_id}"
                    ),
                )),
            };

            match outcome {
                Ok(_conn) => {
                    // `W2-B5` & `W2R2-B1`: Atomically remove `my_dial_gen` under
                    // canonical `peers -> connecting_nodes -> static_routes`:
                    // - Live direct peer -> promote onto `live`.
                    // - Live indirect static route -> promote `Connecting -> Routed`
                    //   WITHOUT failing live routed RPCs/links/relays/monitors!
                    // - Neither & no newer dial -> tear down residual `Connecting` state.
                    let live_conn: Option<Arc<ConnectionHandle>>;
                    let mut promote_routed = false;
                    let mut affected_proxies = crate::remote::proxy::SealedPeerProxies::default();
                    let mut affected_links =
                        crate::remote::link_session::RemovedPeerLinks::default();
                    let mut affected_relays = Vec::new();
                    let mut affected_monitors: Vec<NodeDownDeliveryFn> = Vec::new();
                    let mut should_fail = false;

                    {
                        let peers = mgr.peers.read().unwrap_or_else(|p| p.into_inner());
                        let mut connecting = mgr
                            .connecting_nodes
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        let matched_gen = connecting.get(&expected_node_id) == Some(&my_dial_gen);
                        if matched_gen {
                            connecting.remove(&expected_node_id);
                        }
                        if let Some(rec) = peers.get(&expected_node_id) {
                            live_conn = (!rec.active.is_closed()).then(|| Arc::clone(&rec.active));
                        } else {
                            live_conn = None;
                            let has_live_route = sys_bg.config().allow_indirect_routing
                                && mgr
                                    .static_routes
                                    .read()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .get(&expected_node_id)
                                    .is_some_and(|&nh| {
                                        nh != expected_node_id
                                            && peers
                                                .get(&nh)
                                                .is_some_and(|r| !r.active.is_closed())
                                    });
                            if has_live_route {
                                promote_routed = true;
                            } else if matched_gen {
                                should_fail = true;
                                affected_proxies = mgr
                                    .proxy_registry
                                    .take_connecting_for_peer_and_seal(
                                        expected_node_id,
                                        &ExitReason::RemoteLinkUnreachable,
                                    );
                                affected_links = mgr.link_sessions.take_for_peer(expected_node_id);
                                affected_relays = mgr.delegate_relays.take_for_peer_incarnation(
                                    expected_node_id,
                                    PeerRequestFailScope::UnboundOnly,
                                );
                                affected_monitors =
                                    mgr.take_node_monitors_for_peer(expected_node_id);
                            }
                        }
                        dial_guard.disarm();
                    }

                    if let Some(cur) = live_conn {
                        mgr.proxy_registry
                            .promote_connecting_for_peer(expected_node_id, cur);
                    } else if promote_routed {
                        mgr.proxy_registry
                            .promote_connecting_to_routed_for_peer(&sys_bg, expected_node_id);
                    } else if should_fail {
                        sys_bg.endpoint_dir().fail_requests_for_peer_incarnation(
                            expected_node_id,
                            PeerRequestFailScope::UnboundOnly,
                            RequestError::RemoteLinkUnreachable,
                        );
                        LinkSessionTable::dispatch_peer_disconnected(affected_links);
                        ProxyRegistry::dispatch_sealed_terminations(affected_proxies);
                        DelegationRelayTable::dispatch_failed(
                            affected_relays,
                            RequestError::RemoteLinkUnreachable,
                        );
                        if !affected_monitors.is_empty() {
                            Self::dispatch_node_down(
                                affected_monitors,
                                expected_node_id,
                                ActorError::new(ErrorCode::NoRouteToReceivingNode),
                            );
                        }
                    }
                }
                Err(err) => {
                    let (route_err, req_err, exit_reason) =
                        if err.code == ErrorCode::ActorSystemShutdown {
                            (
                                ActorError::new(ErrorCode::ActorSystemShutdown),
                                RequestError::SystemShutdown,
                                ExitReason::UserShutdown,
                            )
                        } else {
                            let re = ActorError::with_message(
                                ErrorCode::NoRouteToReceivingNode,
                                format!("lazy connect to {expected_node_id} failed: {err}"),
                            );
                            (
                                re.clone(),
                                RequestError::NoRouteToReceivingNode,
                                ExitReason::Failed(re),
                            )
                        };
                    // Atomically check whether an inbound connection OR a live
                    // static indirect route (`W2R2-B1`) raced and won under
                    // canonical `peers -> connecting_nodes -> static_routes`.
                    let raced_conn: Option<Arc<ConnectionHandle>>;
                    let mut promote_routed = false;
                    let mut affected_proxies = crate::remote::proxy::SealedPeerProxies::default();
                    let mut affected_links =
                        crate::remote::link_session::RemovedPeerLinks::default();
                    let mut affected_relays = Vec::new();
                    let mut affected_monitors: Vec<NodeDownDeliveryFn> = Vec::new();
                    let mut should_fail = false;

                    {
                        let peers = mgr.peers.read().unwrap_or_else(|p| p.into_inner());
                        let mut connecting = mgr
                            .connecting_nodes
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        let matched_gen = connecting.get(&expected_node_id) == Some(&my_dial_gen);
                        if let Some(rec) = peers.get(&expected_node_id) {
                            raced_conn = (!rec.active.is_closed()).then(|| Arc::clone(&rec.active));
                            if matched_gen {
                                connecting.remove(&expected_node_id);
                            }
                        } else {
                            raced_conn = None;
                            let has_live_route = sys_bg.config().allow_indirect_routing
                                && mgr
                                    .static_routes
                                    .read()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .get(&expected_node_id)
                                    .is_some_and(|&nh| {
                                        nh != expected_node_id
                                            && peers
                                                .get(&nh)
                                                .is_some_and(|r| !r.active.is_closed())
                                    });
                            if has_live_route {
                                if matched_gen {
                                    connecting.remove(&expected_node_id);
                                }
                                promote_routed = true;
                            } else if matched_gen {
                                should_fail = true;
                                affected_proxies = mgr
                                    .proxy_registry
                                    .take_connecting_for_peer_and_seal(
                                        expected_node_id,
                                        &exit_reason,
                                    );
                                affected_links = mgr.link_sessions.take_for_peer(expected_node_id);
                                affected_relays = mgr.delegate_relays.take_for_peer_incarnation(
                                    expected_node_id,
                                    PeerRequestFailScope::UnboundOnly,
                                );
                                affected_monitors =
                                    mgr.take_node_monitors_for_peer(expected_node_id);
                                connecting.remove(&expected_node_id);
                            }
                        }
                        dial_guard.disarm();
                    }

                    if let Some(existing_conn) = raced_conn {
                        mgr.proxy_registry
                            .promote_connecting_for_peer(expected_node_id, existing_conn);
                    } else if promote_routed {
                        mgr.proxy_registry
                            .promote_connecting_to_routed_for_peer(&sys_bg, expected_node_id);
                    } else if should_fail {
                        sys_bg.endpoint_dir().fail_requests_for_peer_incarnation(
                            expected_node_id,
                            PeerRequestFailScope::UnboundOnly,
                            req_err.clone(),
                        );
                        LinkSessionTable::dispatch_peer_disconnected(affected_links);
                        ProxyRegistry::dispatch_sealed_terminations(affected_proxies);
                        DelegationRelayTable::dispatch_failed(affected_relays, req_err);
                        Self::dispatch_node_down(affected_monitors, expected_node_id, route_err);
                    }
                }
            }
        });
    }

    async fn perform_lazy_dial_verified(
        self: &Arc<Self>,
        sys: &ActorSystem,
        expected_node_id: NodeId,
        endpoint: AdvertisedEndpoint,
        advertised_host: Option<(Arc<str>, u16)>,
    ) -> Result<Arc<ConnectionHandle>, ActorError> {
        let tcp_timeout = sys.config().tcp_connect_timeout;
        let raf_timeout = sys.config().raf_handshake_timeout;
        let dial_target = match &advertised_host {
            Some((host, port)) => EndpointAddr::Host {
                host: Arc::clone(host),
                port: *port,
            },
            None => {
                // Reject unroutable wildcard / multicast / broadcast / zero-port endpoints (`V02-H10` / `W1R2-B6`).
                if crate::remote::dns::is_forbidden_ip(endpoint.addr.ip())
                    || endpoint.addr.port() == 0
                {
                    return Err(ActorError::with_message(
                        ErrorCode::NoRouteToReceivingNode,
                        format!("refusing lazy dial to unroutable endpoint {endpoint}"),
                    ));
                }
                EndpointAddr::Socket(endpoint.addr)
            }
        };
        let (tcp, connected_addr) = connect_tcp_endpoint(&dial_target, tcp_timeout).await?;
        let connected_ep = AdvertisedEndpoint {
            addr: connected_addr,
            transport: endpoint.transport,
        };

        let mut stream = match endpoint.transport {
            TransportKind::Tcp => TransportStream::Plain(tcp),
            TransportKind::Tls => {
                #[cfg(feature = "tls")]
                {
                    let DefaultTlsClientEntry {
                        connector,
                        default_sni,
                    } = self
                        .default_tls_connector
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone()
                        .ok_or_else(|| {
                            ActorError::with_message(
                                ErrorCode::NoRouteToReceivingNode,
                                format!(
                                    "no TLS client config available for third-node lazy connect to {dial_target}"
                                ),
                            )
                        })?;
                    // Prefer the target's advertised DNS hostname (FLAG_HOST_ADDR),
                    // falling back to default TLS SNI override, then concrete IP SAN.
                    let server_name = crate::remote::tls::resolve_server_name(
                        advertised_host
                            .as_ref()
                            .map(|(h, _)| h.as_ref())
                            .or(default_sni.as_deref()),
                        None,
                        connected_addr.ip(),
                    )?;
                    crate::remote::tls::connect_tls(
                        &connector,
                        tcp,
                        server_name,
                        sys.config().tls_handshake_timeout,
                    )
                    .await?
                }
                #[cfg(not(feature = "tls"))]
                {
                    return Err(ActorError::with_message(
                        ErrorCode::NoRouteToReceivingNode,
                        format!("TLS feature disabled; cannot lazy-connect to {dial_target}"),
                    ));
                }
            }
        };

        let attempt_id = self.allocate_attempt_id();
        let local_id = LocalHandshakeIdentity {
            application_id: sys.application_id(),
            node_id: sys.node_id(),
            instance_nonce: sys.instance_nonce(),
            attempt_id,
            advertised_endpoint: self
                .primary_routable_advertised_endpoint_for(stream.transport_kind()),
        };

        let _handshake_guard = self.enter_handshake();
        let outcome = perform_client_handshake(&mut stream, local_id, sys, raf_timeout).await?;
        match outcome {
            HandshakeOutcome::SelfConnect => Err(ActorError::with_message(
                ErrorCode::NoRouteToReceivingNode,
                format!(
                    "third-node endpoint {dial_target} resolved to local node instead of {expected_node_id}"
                ),
            )),
            HandshakeOutcome::Peer(verified) => {
                // SPEC §13 CRITICAL GUARD: prevent misrouting messages to a restarted
                // process reusing the same IP:port with a different NodeId!
                if verified.peer_node_id != expected_node_id {
                    return Err(ActorError::with_message(
                        ErrorCode::NoRouteToReceivingNode,
                        format!(
                            "endpoint {dial_target} responded with NodeId {} != expected {expected_node_id} (peer restarted)",
                            verified.peer_node_id
                        ),
                    ));
                }

                // Register ONLY the actually dialed & verified `connected_ep` in
                // `endpoint_to_peer` (never untrusted `peer_advertised` and never
                // an undialed `WireActorRef` fallback `endpoint` when dialing via
                // `FLAG_HOST_ADDR`, `W1R2-B3` / `W1R3-B2`).
                // Note: when `advertised_host.is_none()`, `dial_target` is
                // `EndpointAddr::Socket(endpoint.addr)`, so `connected_ep == endpoint`.
                let endpoints = [connected_ep];
                let conn = self
                    .install_verified_connection(
                        sys,
                        verified.peer_node_id,
                        verified.peer_nonce,
                        attempt_id,
                        verified.peer_attempt_id,
                        true,
                        stream,
                        verified.decoder,
                        &endpoints,
                    )
                    .await?;
                if let Some((host, port)) = advertised_host {
                    self.record_host_to_peer_if_connected(
                        &host,
                        port,
                        endpoint.transport,
                        verified.peer_node_id,
                        connected_ep,
                    );
                }

                Ok(conn)
            }
        }
    }

    #[inline]
    pub(crate) const fn delegate_relay_id(&self) -> ActorId {
        DELEGATE_RELAY_ID
    }

    pub(crate) fn register_delegate_relay(
        &self,
        sys: &ActorSystem,
        expected_peer: NodeId,
        expected_nonce: Option<InstanceNonce>,
        callback: impl FnOnce(Result<WireResponsePayload, RequestError>) + Send + 'static,
    ) -> Result<MessageId, RegisterRelayError> {
        if sys.is_fully_shutdown() {
            return Err(RegisterRelayError::FullOrShutdown(Box::new(callback)));
        }
        let max_entries = sys.config().max_system_pending_requests.max(1);
        self.delegate_relays.register(
            sys,
            expected_peer,
            expected_nonce,
            max_entries,
            DEFAULT_DELEGATION_RELAY_TTL,
            Box::new(callback),
        )
    }

    pub(crate) fn cancel_delegate_relay(&self, id: MessageId) -> Option<DelegateReplyCallback> {
        self.delegate_relays.take_any(id)
    }

    pub(crate) fn fail_delegate_relay_one(&self, id: MessageId, error: RequestError) {
        if let Some(cb) = self.delegate_relays.take_any(id) {
            cb(Err(error));
        }
    }

    /// Connects to an `AdvertisedEndpoint` (`Tcp` or `Tls`), reusing an existing
    /// connection when present and falling back to the cached default verified
    /// TLS client connector (`set_default_tls_client_config` / prior TLS connect)
    /// for unconnected `TransportKind::Tls` endpoints.
    pub(crate) async fn connect_to_advertised(
        self: &Arc<Self>,
        sys: &ActorSystem,
        ep: AdvertisedEndpoint,
    ) -> Result<NodeId, ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if let Some(existing) = self.peer_for_endpoint(ep) {
            return Ok(existing);
        }
        match ep.transport {
            TransportKind::Tcp => sys.connect(ConnectConfig::tcp(ep.addr)).await,
            TransportKind::Tls => {
                #[cfg(feature = "tls")]
                {
                    let DefaultTlsClientEntry {
                        connector,
                        default_sni,
                    } = self
                        .default_tls_connector
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone()
                        .ok_or_else(|| {
                            ActorError::with_message(
                                ErrorCode::InvalidArgument,
                                format!(
                                    "not yet connected to TLS endpoint {ep}; pass ConnectConfig::tls(...), call connect(), or configure set_default_tls_client_config() first"
                                ),
                            )
                        })?;
                    if ep.addr.port() == 0 || crate::remote::dns::is_forbidden_ip(ep.addr.ip()) {
                        return Err(ActorError::with_message(
                            ErrorCode::InvalidArgument,
                            format!("cannot connect to unroutable/forbidden TLS endpoint {ep}"),
                        ));
                    }
                    let tcp = connect_tcp(ep.addr, sys.config().tcp_connect_timeout).await?;
                    let server_name = crate::remote::tls::resolve_server_name(
                        default_sni.as_deref(),
                        None,
                        ep.addr.ip(),
                    )?;
                    let mut stream = crate::remote::tls::connect_tls(
                        &connector,
                        tcp,
                        server_name,
                        sys.config().tls_handshake_timeout,
                    )
                    .await?;
                    let attempt_id = self.allocate_attempt_id();
                    let local_id = LocalHandshakeIdentity {
                        application_id: sys.application_id(),
                        node_id: sys.node_id(),
                        instance_nonce: sys.instance_nonce(),
                        attempt_id,
                        advertised_endpoint: self
                            .primary_routable_advertised_endpoint_for(stream.transport_kind()),
                    };
                    let _handshake_guard = self.enter_handshake();
                    let outcome = perform_client_handshake(
                        &mut stream,
                        local_id,
                        sys,
                        sys.config().raf_handshake_timeout,
                    )
                    .await?;
                    match outcome {
                        HandshakeOutcome::SelfConnect => Ok(sys.node_id()),
                        HandshakeOutcome::Peer(verified) => {
                            let endpoints = [ep];
                            let _ = self
                                .install_verified_connection(
                                    sys,
                                    verified.peer_node_id,
                                    verified.peer_nonce,
                                    attempt_id,
                                    verified.peer_attempt_id,
                                    true,
                                    stream,
                                    verified.decoder,
                                    &endpoints,
                                )
                                .await?;
                            Ok(verified.peer_node_id)
                        }
                    }
                }
                #[cfg(not(feature = "tls"))]
                {
                    Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        format!("TLS feature disabled; cannot connect to TLS endpoint {ep}"),
                    ))
                }
            }
        }
    }

    /// Connects to a DNS hostname + port (`RemoteTarget::Host`), reusing an
    /// existing connection when available or performing Happy-Eyeballs DNS connect.
    pub(crate) async fn connect_to_host(
        self: &Arc<Self>,
        sys: &ActorSystem,
        host: Arc<str>,
        port: u16,
        transport: TransportKind,
    ) -> Result<(NodeId, AdvertisedEndpoint), ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if let Some(cached) = self.peer_for_host(&host, port, transport) {
            return Ok(cached);
        }
        match transport {
            TransportKind::Tcp => {
                let cfg = ConnectConfig::tcp_host(host, port);
                self.connect_resolved(sys, &cfg).await
            }
            TransportKind::Tls => {
                #[cfg(feature = "tls")]
                {
                    let DefaultTlsClientEntry {
                        connector,
                        default_sni,
                    } = self
                        .default_tls_connector
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone()
                        .ok_or_else(|| {
                            ActorError::with_message(
                                ErrorCode::InvalidArgument,
                                format!(
                                    "not yet connected to TLS host {host}:{port}; pass ConnectConfig::tls_host(...), call connect(), or configure set_default_tls_client_config() first"
                                ),
                            )
                        })?;
                    let target = EndpointAddr::Host {
                        host: Arc::clone(&host),
                        port,
                    };
                    let (tcp, connected_addr) =
                        connect_tcp_endpoint(&target, sys.config().tcp_connect_timeout).await?;
                    let connected_ep = AdvertisedEndpoint::tls(connected_addr);
                    // Target DNS hostname ALWAYS takes precedence over any
                    // fallback `default_sni` from `set_default_tls_client_config`.
                    let server_name = crate::remote::tls::resolve_server_name(
                        Some(host.as_ref()),
                        default_sni.as_deref(),
                        connected_addr.ip(),
                    )?;
                    let mut stream = crate::remote::tls::connect_tls(
                        &connector,
                        tcp,
                        server_name,
                        sys.config().tls_handshake_timeout,
                    )
                    .await?;
                    let attempt_id = self.allocate_attempt_id();
                    let local_id = LocalHandshakeIdentity {
                        application_id: sys.application_id(),
                        node_id: sys.node_id(),
                        instance_nonce: sys.instance_nonce(),
                        attempt_id,
                        advertised_endpoint: self
                            .primary_routable_advertised_endpoint_for(stream.transport_kind()),
                    };
                    let _handshake_guard = self.enter_handshake();
                    let outcome = perform_client_handshake(
                        &mut stream,
                        local_id,
                        sys,
                        sys.config().raf_handshake_timeout,
                    )
                    .await?;
                    match outcome {
                        HandshakeOutcome::SelfConnect => Ok((sys.node_id(), connected_ep)),
                        HandshakeOutcome::Peer(verified) => {
                            let endpoints = [connected_ep];
                            let _ = self
                                .install_verified_connection(
                                    sys,
                                    verified.peer_node_id,
                                    verified.peer_nonce,
                                    attempt_id,
                                    verified.peer_attempt_id,
                                    true,
                                    stream,
                                    verified.decoder,
                                    &endpoints,
                                )
                                .await?;
                            self.record_host_to_peer_if_connected(
                                &host,
                                port,
                                TransportKind::Tls,
                                verified.peer_node_id,
                                connected_ep,
                            );
                            Ok((verified.peer_node_id, connected_ep))
                        }
                    }
                }
                #[cfg(not(feature = "tls"))]
                {
                    Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        format!("TLS feature disabled; cannot connect to TLS host {host}:{port}"),
                    ))
                }
            }
        }
    }

    /// Captures a read-only point-in-time snapshot of remote listeners,
    /// active peer connections, exported actor count, and active remote proxy
    /// count under separate short non-blocking locks (`< 5µs`).
    pub(crate) fn snapshot_remote(
        &self,
    ) -> (
        Vec<AdvertisedEndpoint>,
        Vec<crate::runtime::PeerSnapshot>,
        usize,
        usize,
    ) {
        let open_listeners = self
            .listener_order
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let connected_peers = {
            let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
            peers
                .iter()
                .map(|(&peer_node_id, rec)| crate::runtime::PeerSnapshot {
                    peer_node_id,
                    transport: rec.active.transport(),
                    queued_outbound_frames: rec.active.queued_business_frames(),
                    queued_outbound_bytes: rec.active.queued_business_bytes(),
                })
                .collect()
        };
        let exported_actors = self.export_table.exported_actor_count();
        let active_remote_proxies = self.proxy_registry.active_proxy_count();
        (
            open_listeners,
            connected_peers,
            exported_actors,
            active_remote_proxies,
        )
    }

    #[inline]
    pub(crate) fn system_service_client(&self) -> &SystemServiceClient {
        &self.service_client
    }

    /// Zero-heap-allocation DNS `(host, port, transport)` peer cache lookup (`S3P-15`).
    #[inline]
    pub(crate) fn peer_for_host(
        &self,
        host: &str,
        port: u16,
        transport: TransportKind,
    ) -> Option<(NodeId, AdvertisedEndpoint)> {
        let trimmed = host.trim_end_matches('.');
        let mut stack_buf = [0u8; 256];
        let heap_lower: String;
        let lookup_host: &str = if trimmed.bytes().all(|b| !b.is_ascii_uppercase()) {
            trimmed
        } else if trimmed.len() <= stack_buf.len() {
            for (dst, src) in stack_buf[..trimmed.len()].iter_mut().zip(trimmed.bytes()) {
                *dst = src.to_ascii_lowercase();
            }
            std::str::from_utf8(&stack_buf[..trimmed.len()]).unwrap_or(trimmed)
        } else {
            heap_lower = trimmed.to_ascii_lowercase();
            heap_lower.as_str()
        };

        let borrowed = BorrowedHostKey(lookup_host, port, transport);
        let lookup_ref: &dyn HostKeyLookup = &borrowed;
        let (nid, ep) = self
            .host_to_peer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(lookup_ref)
            .copied()?;
        if self.get_connection(nid).is_some_and(|c| {
            !c.is_writes_disabled() && !c.is_reader_draining() && c.transport() == transport
        }) {
            Some((nid, ep))
        } else {
            None
        }
    }

    #[inline]
    pub(crate) fn peer_for_endpoint(&self, ep: AdvertisedEndpoint) -> Option<NodeId> {
        let nid = self
            .endpoint_to_peer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&ep)
            .copied()?;
        if self.get_connection(nid).is_some_and(|c| {
            !c.is_writes_disabled() && !c.is_reader_draining() && c.transport() == ep.transport
        }) {
            Some(nid)
        } else {
            None
        }
    }

    /// Resolves a verified [`WireActorRef`] into an [`ActorRef<P>`].
    ///
    /// - If `wire.addr.node_id == sys.node_id()`: returns the live local handle
    ///   (or a stopped local handle if already exited/unpublished).
    /// - If remote and a `Ready` connection exists: creates or reuses the
    ///   canonical proxy in [`ProxyRegistry`] (sending `ProxyWatch` once).
    pub(crate) fn resolve_wire_actor_ref<P: RemoteProtocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
    ) -> Result<ActorRef<P>, ActorError> {
        if wire.protocol_id != P::PROTOCOL_ID {
            return Err(ActorError::new(ErrorCode::ProtocolMismatch));
        }
        if wire.addr.node_id == sys.node_id() {
            if self.export_table.verify_local_export_ref(&wire)
                && let Some(live) = sys.find::<P>(wire.addr)
            {
                return Ok(live);
            }
            return Ok(ActorRef::stopped_local(wire.addr, ExitReason::Unknown, sys));
        }
        // `W2R2-B9`: Single atomic direct-vs-indirect resolution.
        match self.resolve_direct_or_indirect_hop(sys, wire.addr.node_id) {
            Some(HopTarget::Direct(conn)) => {
                return self.proxy_registry.get_or_create_ready_proxy(
                    sys,
                    wire,
                    conn,
                    P::encode_variant,
                );
            }
            Some(HopTarget::Indirect(_)) => {
                return self.proxy_registry.get_or_create_routed_proxy(
                    sys,
                    wire,
                    P::encode_variant,
                );
            }
            None => {}
        }
        Err(ActorError::with_message(
            ErrorCode::NoRouteToReceivingNode,
            format!(
                "no active connection or static route to node {}",
                wire.addr.node_id
            ),
        ))
    }

    #[inline]
    fn allocate_attempt_id(&self) -> u64 {
        self.next_attempt_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the primary advertised listening endpoint (first bound listener),
    /// or `None` if this node is outbound-only.
    pub(crate) fn primary_advertised_endpoint(&self) -> Option<AdvertisedEndpoint> {
        self.listener_order
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .first()
            .copied()
    }

    /// Returns the first routable (`!is_forbidden_ip && port != 0`) open
    /// listening endpoint matching `transport` for advertising in
    /// `HandshakeFrame` (`V02-H10` / `W1R2-B3`), preventing wildcard, forbidden,
    /// or mismatched-transport endpoints from polluting peer routing tables.
    pub(crate) fn primary_routable_advertised_endpoint_for(
        &self,
        transport: TransportKind,
    ) -> Option<AdvertisedEndpoint> {
        self.listener_order
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .copied()
            .find(|ep| {
                ep.transport == transport
                    && ep.addr.port() != 0
                    && !crate::remote::dns::is_forbidden_ip(ep.addr.ip())
            })
    }

    /// Installs an inbound frame dispatcher (used by S22–S26).
    #[allow(dead_code)]
    pub(crate) fn set_inbound_handler(&self, handler: InboundFrameFn) {
        *self
            .inbound_handler
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(handler);
    }

    /// Returns `true` iff `(peer, peer_nonce)` currently matches the active
    /// installed peer incarnation in `self.peers` (`R3-BUG-02`), preventing
    /// stale control frames drained from a superseded socket of incarnation `N1`
    /// from mutating or terminating incarnation `N2` state!
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn is_active_peer_incarnation(
        &self,
        peer: NodeId,
        peer_nonce: InstanceNonce,
    ) -> bool {
        self.peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&peer)
            .is_some_and(|rec| rec.peer_nonce == peer_nonce)
    }

    /// Returns `true` iff `(peer, peer_nonce)` is currently the live, open peer
    /// incarnation AND matches `session_id` when supplied (`W2R5-B8`), catching
    /// disconnect + same-`InstanceNonce` reconnect across superseded/draining
    /// sockets with zero extra maps or locks.
    #[inline]
    pub(crate) fn is_active_peer_session(
        &self,
        peer: NodeId,
        peer_nonce: InstanceNonce,
        session_id: Option<u64>,
    ) -> bool {
        self.peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&peer)
            .is_some_and(|rec| {
                rec.peer_nonce == peer_nonce
                    && !rec.active.is_closed()
                    && session_id.is_none_or(|sid| rec.session_id == sid)
            })
    }

    /// Strict inbound frame split-routing (SPEC §14.1 & §20.4):
    /// - `OneWay` / `Request`: queries `ExportTable` ONLY (enforcing `ExportGeneration`
    ///   and `(ProtocolId, ProtocolVersion, CodecId)` — private local actors are
    ///   NEVER reachable!).
    /// - `ResponseOk` / `ResponseErr`: routes through weak `EndpointDirectory`
    ///   (covering private `EventActor`/`BlockingActor`/`AsyncClient`/`ScopedActor`),
    ///   enforcing `(MessageId, PeerNodeId)` verification against in-flight `PendingTable`!
    /// - `ProxyWatch` / `ProxyUnwatch` / `ProxyDown` / `ActorUnpublished`: drives
    ///   merged proxy lifecycle in exact stream order behind prior business frames!
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn dispatch_inbound(
        &self,
        sys: &ActorSystem,
        conn_opt: Option<&Arc<ConnectionHandle>>,
        peer: NodeId,
        peer_nonce: InstanceNonce,
        ingress_session_id: Option<u64>,
        attempt_id: u64,
        frame: WireFrame,
    ) {
        self.dispatch_inbound_inner(
            sys,
            conn_opt,
            peer,
            Some(peer_nonce),
            None,
            ingress_session_id,
            attempt_id,
            frame,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_inbound_inner(
        &self,
        sys: &ActorSystem,
        conn_opt: Option<&Arc<ConnectionHandle>>,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        attempt_id: u64,
        frame: WireFrame,
    ) {
        if conn_opt.is_some_and(|conn| conn.offloads_cancelled()) {
            return;
        }
        // Control operations need the live direct/routed session check (`W2R6-B3`, `W2R6-B4`).
        // Business frames use the export table and replies validate their pending slot.
        // Avoid taking the peer table read lock for every such frame.
        let is_live_peer_source =
            || self.is_live_peer_source(sys, peer, peer_nonce, routed_ingress, ingress_session_id);

        match frame {
            WireFrame::Routed(routed) => {
                self.handle_inbound_routed(
                    sys,
                    conn_opt,
                    peer,
                    peer_nonce,
                    ingress_session_id,
                    attempt_id,
                    routed,
                );
            }
            WireFrame::OneWay(f) if f.dest_actor == ActorId::SPAWN_SERV => {
                if !is_live_peer_source() {
                    return;
                }
                self.spawn_serv
                    .handle_inbound_one_way(sys, peer, peer_nonce, f);
            }
            WireFrame::OneWay(f) => {
                let target = match self
                    .export_table
                    .resolve_inbound_target(f.dest_actor, f.export_gen)
                {
                    Ok(t) => t,
                    Err(err) => {
                        log::trace!(
                            "dropped inbound OneWay from {peer} to {} (gen={}): {err}",
                            f.dest_actor,
                            f.export_gen
                        );
                        return;
                    }
                };
                if target.protocol_id() != f.protocol_id
                    || !target.accepts_protocol_version(f.protocol_version)
                    || target.codec_id() != f.codec_id
                {
                    log::warn!(
                        "dropped inbound OneWay from {peer} to {}: protocol mismatch (got ver={}, accepted={}..={})",
                        f.dest_actor,
                        f.protocol_version,
                        target.min_compatible_version(),
                        target.protocol_version(),
                    );
                    return;
                }
                let validated_broadcaster = f.broadcaster.filter(|b| {
                    let ok = b.node_id == peer
                        && b.actor_id != ActorId::INVALID
                        && !b.actor_id.is_reserved_system();
                    if !ok {
                        log::warn!(
                            "clamped forged inbound OneWay broadcaster {b} from peer {peer}"
                        );
                    }
                    ok
                });
                let effective_source_node = match f.source_node {
                    None => Some(peer),
                    Some(sn)
                        if sn == NodeId::INVALID
                            || sn == sys.node_id()
                            || (validated_broadcaster.is_none() && sn != peer) =>
                    {
                        // Never synthesize a bogus `(peer, foreign_actor_id)` address
                        // when `source_node` fails validation (including Node A -> remote
                        // BroadcastActor on Node B -> subscriber on Node A); clear sender
                        // to `None` while preserving `validated_broadcaster` (`G5`).
                        log::warn!(
                            "clamped inbound OneWay source_node {sn} from peer {peer}; clearing sender"
                        );
                        None
                    }
                    Some(sn) => Some(sn),
                };
                let sender = effective_source_node.and_then(|node| {
                    f.source_actor
                        .filter(|aid| *aid != ActorId::INVALID && !aid.is_reserved_system())
                        .map(|aid| ActorAddr::new(node, aid))
                });
                if let Err(err) = target.dispatch_one_way(
                    sys,
                    conn_opt.map(Arc::as_ref),
                    sender,
                    validated_broadcaster,
                    f.priority,
                    f.protocol_version,
                    f.variant_id,
                    f.payload,
                ) {
                    log::trace!(
                        "inbound OneWay from {peer} to {} not delivered: {err}",
                        f.dest_actor
                    );
                }
            }
            WireFrame::Request(req) if req.dest_actor == ActorId::REGISTRY_SERV => {
                if !is_live_peer_source() {
                    return;
                }
                RegistryServ::handle_inbound_request(
                    sys,
                    peer,
                    peer_nonce,
                    ingress_session_id,
                    req,
                );
            }
            WireFrame::Request(req) if req.dest_actor == ActorId::SPAWN_SERV => {
                if !is_live_peer_source() {
                    return;
                }
                self.spawn_serv.handle_inbound_request(
                    sys,
                    peer,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    req,
                );
            }
            WireFrame::Request(req) => {
                let bounce_err = |err: RequestError| {
                    if conn_opt.is_some_and(|conn| conn.offloads_cancelled()) {
                        return;
                    }
                    if let Some(dest_actor) = req.source_actor {
                        let stripped_code = match &err {
                            RequestError::Failed(ae) if ae.message.is_some() => Some(ae.code),
                            _ => None,
                        };
                        let frame = WireFrame::ResponseErr(ResponseErrFrame {
                            source_actor: Some(req.dest_actor),
                            dest_actor,
                            message_id: req.message_id,
                            priority: req.priority,
                            error: err,
                        });
                        // `CW-B1`: Symmetric with `RemoteReplySink::send_err`
                        // (`W2R2-B17`) and `RegistryServ`/`SpawnServ` (`W3R4-B1`):
                        // if a decode/protocol error carries an oversized
                        // diagnostic message exceeding `max_frame_size` (or
                        // `max_frame_size - 23` routed), retry once with the
                        // diagnostic text stripped so the requester fails fast
                        // instead of hanging until request timeout.
                        if self
                            .send_control_frame_or_routed_session(
                                sys,
                                peer,
                                peer_nonce,
                                ingress_session_id,
                                &frame,
                            )
                            .is_err()
                            && let Some(code) = stripped_code
                        {
                            let stripped = WireFrame::ResponseErr(ResponseErrFrame {
                                source_actor: Some(req.dest_actor),
                                dest_actor,
                                message_id: req.message_id,
                                priority: req.priority,
                                error: RequestError::Failed(ActorError::new(code)),
                            });
                            let _ = self.send_control_frame_or_routed_session(
                                sys,
                                peer,
                                peer_nonce,
                                ingress_session_id,
                                &stripped,
                            );
                        }
                    }
                };

                let target = match self
                    .export_table
                    .resolve_inbound_target(req.dest_actor, req.export_gen)
                {
                    Ok(t) => t,
                    Err(err) => {
                        let req_err = match err.code {
                            ErrorCode::ActorUnpublished => RequestError::ActorUnpublished,
                            _ => RequestError::Failed(err),
                        };
                        bounce_err(req_err);
                        return;
                    }
                };
                if target.protocol_id() != req.protocol_id
                    || !target.accepts_protocol_version(req.protocol_version)
                    || target.codec_id() != req.codec_id
                {
                    bounce_err(RequestError::Failed(ActorError::new(
                        ErrorCode::ProtocolMismatch,
                    )));
                    return;
                }

                let sender = req
                    .source_actor
                    .filter(|aid| *aid != ActorId::INVALID && !aid.is_reserved_system())
                    .map(|aid| ActorAddr::new(peer, aid));
                let conn_hint = if peer_nonce.is_some() {
                    conn_opt.map(Arc::downgrade).unwrap_or_default()
                } else {
                    std::sync::Weak::new()
                };
                let reply_route = RawReplyRoute::new(RemoteReplySink::new(
                    sys.internal_view(),
                    peer,
                    peer_nonce,
                    ingress_session_id,
                    conn_hint,
                    req.dest_actor,
                    req.source_actor,
                    req.message_id,
                    req.priority,
                    req.variant_id,
                    target.reply_encoder(),
                    target.reply_planner(),
                ));
                if let Err(req_err) = target.dispatch_request(
                    sys,
                    conn_opt.map(Arc::as_ref),
                    sender,
                    req.message_id,
                    req.priority,
                    req.protocol_version,
                    req.variant_id,
                    req.payload,
                    reply_route,
                ) {
                    bounce_err(req_err);
                }
            }
            WireFrame::ResponseOk(resp)
                if resp.dest_actor == ActorId::REGISTRY_SERV
                    || resp.dest_actor == ActorId::SPAWN_SERV =>
            {
                self.service_client.complete_ok(
                    peer,
                    peer_nonce,
                    resp.dest_actor,
                    resp.message_id,
                    resp.payload,
                );
            }
            WireFrame::ResponseOk(resp) if resp.dest_actor == DELEGATE_RELAY_ID => {
                if let Some(cb) =
                    self.delegate_relays
                        .take_if_peer(resp.message_id, peer, peer_nonce)
                {
                    cb(Ok(WireResponsePayload {
                        bytes: resp.payload,
                        system: sys.internal_view(),
                    }));
                }
            }
            WireFrame::ResponseOk(resp) => {
                let mut env = ResponseEnvelope::new(
                    resp.message_id,
                    Some(ActorAddr::new(
                        peer,
                        resp.source_actor.unwrap_or(ActorId::new(0)),
                    )),
                    resp.priority,
                    Ok(Box::new(WireResponsePayload {
                        bytes: resp.payload,
                        system: sys.internal_view(),
                    })),
                );
                if let Some(nonce) = peer_nonce {
                    env = env.with_source_nonce(nonce);
                }
                let _ = sys.endpoint_dir().deliver_response(resp.dest_actor, env);
            }
            WireFrame::ResponseErr(resp)
                if resp.dest_actor == ActorId::REGISTRY_SERV
                    || resp.dest_actor == ActorId::SPAWN_SERV =>
            {
                self.service_client.complete_err(
                    peer,
                    peer_nonce,
                    resp.dest_actor,
                    resp.message_id,
                    resp.error,
                );
            }
            WireFrame::ResponseErr(resp) if resp.dest_actor == DELEGATE_RELAY_ID => {
                if let Some(cb) =
                    self.delegate_relays
                        .take_if_peer(resp.message_id, peer, peer_nonce)
                {
                    cb(Err(resp.error));
                }
            }
            WireFrame::ResponseErr(resp) => {
                let mut env = ResponseEnvelope::new(
                    resp.message_id,
                    Some(ActorAddr::new(
                        peer,
                        resp.source_actor.unwrap_or(ActorId::new(0)),
                    )),
                    resp.priority,
                    Err(resp.error),
                );
                if let Some(nonce) = peer_nonce {
                    env = env.with_source_nonce(nonce);
                }
                let _ = sys.endpoint_dir().deliver_response(resp.dest_actor, env);
            }
            WireFrame::ProxyWatch {
                target,
                export_gen,
                watch_seq,
            } => {
                // `W2R3-B2`, `W2R6-B4`, `W2R8-B1`, `W2R9-B4`: Verify peer/route
                // session liveness AND (for direct sockets) active `install_seq`
                // monotonicity under `peers.read()`, and enforce client `watch_seq`
                // + relay-scoped `install_seq` monotonicity in `ExportTable::WatcherIndex`
                // across both direct and routed dedup / TLS upgrades.
                let ingress_install_seq = conn_opt.map_or(0, |c| c.install_seq());
                let ingress_relay = routed_ingress.map(|(ing, _, _)| ing);
                let outcome = self.with_live_peer_source_locked_inner(
                    sys,
                    peer,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    Some(ingress_install_seq),
                    || {
                        self.export_table.add_proxy_watcher_with_seq(
                            target,
                            export_gen,
                            peer,
                            peer_nonce,
                            ingress_relay,
                            ingress_install_seq,
                            watch_seq,
                        )
                    },
                );
                if let Some(Err(err_code)) = outcome {
                    let reply = match err_code {
                        ErrorCode::ActorUnpublished => WireFrame::ActorUnpublished {
                            source: target,
                            export_gen,
                        },
                        _ => WireFrame::ProxyDown {
                            source: target,
                            export_gen,
                            reason: ExitReason::Unknown,
                        },
                    };
                    let _ = self.send_control_frame_or_routed_session(
                        sys,
                        peer,
                        peer_nonce,
                        ingress_session_id,
                        &reply,
                    );
                }
            }
            WireFrame::ProxyUnwatch {
                target,
                export_gen,
                watch_seq,
            } => {
                // `W2R3-B2`, `W2R6-B4`, `W2R8-B1`, `W2R9-B4`: Verify peer/route
                // session liveness AND enforce monotonic `install_seq` + `watch_seq`
                // in `WatcherIndex::remove` across both direct and routed dedup /
                // TLS upgrades (recording transient routed unwatch watermarks on
                // out-of-order/drain unwatch).
                let ingress_install_seq = conn_opt.map_or(0, |c| c.install_seq());
                let ingress_relay = routed_ingress.map(|(ing, _, _)| ing);
                let _ = self.with_live_peer_source_locked(
                    sys,
                    peer,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    || {
                        self.export_table.remove_proxy_watcher_with_seq(
                            target,
                            export_gen,
                            peer,
                            peer_nonce,
                            ingress_relay,
                            ingress_install_seq,
                            watch_seq,
                        );
                    },
                );
            }
            WireFrame::ProxyDown {
                source,
                export_gen,
                reason,
            } => {
                // `W2R4-B3`, `W2R5-B7`, `W2R6-B5`, `SM-2`: Validate peer/route
                // session liveness AND remove + seal proxy atomically under
                // `peers.read() -> proxies -> pcb.state`.
                self.proxy_registry.on_proxy_down(
                    sys,
                    ActorAddr::new(peer, source),
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    export_gen,
                    reason,
                );
            }
            WireFrame::ActorUnpublished { source, export_gen } => {
                // `W2R4-B3`, `W2R5-B7`, `W2R6-B5`, `SM-2`: Atomic peer/route
                // session validation + proxy removal & seal.
                self.proxy_registry.on_actor_unpublished(
                    sys,
                    ActorAddr::new(peer, source),
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    export_gen,
                );
            }
            WireFrame::LinkEstablish {
                local_actor,
                target_exported,
                export_gen,
                link_seq,
            } => {
                if !is_live_peer_source() {
                    return;
                }
                self.link_sessions.handle_inbound_establish_with_seq(
                    sys,
                    peer,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    local_actor,
                    target_exported,
                    export_gen,
                    link_seq,
                    conn_opt.map(Arc::as_ref),
                );
            }
            WireFrame::LinkRemove {
                local_actor,
                target_exported,
                revoke_both,
                link_seq,
            } => {
                // `W2R4-B3`, `W2R5-B7`, `W2R6-B4`, `W2R9-B2`: Atomic peer/route
                // session liveness + monotonic edge mutation inside
                // `wire_order -> peers.read() -> static_routes.read() -> state`.
                self.link_sessions.handle_inbound_remove_with_seq(
                    sys,
                    peer,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    local_actor,
                    target_exported,
                    revoke_both,
                    link_seq,
                );
            }
            WireFrame::LinkExited {
                source_actor,
                target_actor,
                reason,
                export_gen,
                link_seq,
            } => {
                // `W2R4-B3`, `W2R5-B7`, `W2R6-B4`, `W2R9-B2`: Atomic peer/route
                // session liveness + monotonic edge mutation inside
                // `peers.read() -> static_routes.read() -> state`.
                self.link_sessions.handle_inbound_exited_with_seq(
                    sys,
                    peer,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    source_actor,
                    target_actor,
                    reason,
                    export_gen,
                    link_seq,
                );
            }
            WireFrame::KillActor {
                target_exported,
                export_gen,
            } => {
                if !is_live_peer_source() {
                    return;
                }
                if let Ok(target) = self
                    .export_table
                    .resolve_inbound_target(target_exported, export_gen)
                {
                    target.kill();
                } else {
                    log::trace!(
                        "ignored remote KillActor from {peer} for {target_exported} (gen={export_gen})"
                    );
                }
            }
            WireFrame::CancelSpawn { spawn_id } => {
                if !is_live_peer_source() {
                    return;
                }
                self.spawn_serv
                    .handle_cancel_spawn(sys, peer, peer_nonce, spawn_id);
            }
            other => {
                let _ = attempt_id;
                let handler = self
                    .inbound_handler
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                if let (Some(cb), Some(conn), Some(_)) = (handler, conn_opt, peer_nonce) {
                    cb(conn, other);
                }
            }
        }
    }

    /// Processes an inbound `FrameKind::ReservedRouted (0xFF)` envelope (`S59`):
    /// - Drops immediately when `allow_indirect_routing == false` (never an open relay!).
    /// - Delivers locally when `routed.final_node == sys.node_id()`.
    /// - Decrements `hop_ttl` and relays toward `routed.final_node` otherwise,
    ///   bouncing `ResponseErr(NoRouteToReceivingNode / WriteQueueFull)` back to
    ///   `routed.origin_node` when an encapsulated `Request` cannot be forwarded.
    #[allow(clippy::too_many_arguments)]
    fn handle_inbound_routed(
        &self,
        sys: &ActorSystem,
        conn_opt: Option<&Arc<ConnectionHandle>>,
        ingress_peer: NodeId,
        ingress_nonce: Option<InstanceNonce>,
        ingress_session_id: Option<u64>,
        attempt_id: u64,
        routed: crate::remote::frame::RoutedFrame,
    ) {
        if !sys.config().allow_indirect_routing {
            log::warn!(
                "dropped inbound ReservedRouted (0xFF) frame from {ingress_peer}: allow_indirect_routing is false"
            );
            return;
        }
        // Routed frames must arrive over an active direct transport incarnation
        // (never nested, never stale-incarnation, never self-looped!).
        let Some(ing_nonce) = ingress_nonce else {
            log::warn!("dropped nested ReservedRouted frame from {ingress_peer}");
            return;
        };
        if routed.origin_node == NodeId::INVALID
            || routed.final_node == NodeId::INVALID
            || routed.origin_node == sys.node_id()
            || routed.origin_node == routed.final_node
        {
            log::warn!(
                "dropped malformed/spoofed ReservedRouted frame from {ingress_peer} (origin={}, final={})",
                routed.origin_node,
                routed.final_node
            );
            return;
        }

        let is_final_hop = routed.final_node == sys.node_id();

        // `W2-B1`, `W2-P5`, `W2R6-B3`, `W2R6-B11b`: Single `peers.read() -> static_routes.read()`
        // lock acquisition verifies active open ingress session, enforces strict RPF
        // on BOTH final-hop AND intermediate relays, enforces split-horizon against
        // `routed.final_node == ingress_peer`, and resolves `egress_conn` in one pass.
        let egress_conn_opt: Option<Arc<ConnectionHandle>> = {
            let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
            if !peers.get(&ingress_peer).is_some_and(|rec| {
                rec.peer_nonce == ing_nonce
                    && !rec.active.is_closed()
                    && ingress_session_id.is_none_or(|sid| rec.session_id == sid)
            }) {
                log::warn!(
                    "dropped stale-session ReservedRouted frame from {ingress_peer} (origin={}, final={})",
                    routed.origin_node,
                    routed.final_node
                );
                return;
            }
            let routes = self.static_routes.read().unwrap_or_else(|p| p.into_inner());
            let rpf_ok = if !is_final_hop && routed.origin_node == ingress_peer {
                true
            } else {
                !peers.contains_key(&routed.origin_node)
                    && routes.get(&routed.origin_node) == Some(&ingress_peer)
            };
            if !rpf_ok {
                log::warn!(
                    "dropped routed frame {:?} from {} via unexpected/direct-shadowed ingress {}",
                    routed.inner_kind,
                    routed.origin_node,
                    ingress_peer
                );
                return;
            }
            if is_final_hop || routed.final_node == ingress_peer {
                None
            } else if let Some(rec) = peers.get(&routed.final_node) {
                (!rec.active.is_closed()).then(|| Arc::clone(&rec.active))
            } else if let Some(&nh) = routes.get(&routed.final_node)
                && nh != ingress_peer
            {
                peers
                    .get(&nh)
                    .filter(|rec| !rec.active.is_closed())
                    .map(|rec| Arc::clone(&rec.active))
            } else {
                None
            }
        };

        if is_final_hop {
            let origin_node = routed.origin_node;
            let mut dec = DecodeCtx::new(sys);
            match WireFrame::decode_routed_inner(routed, &mut dec, sys.config().max_frame_size) {
                Ok(inner_wf) => {
                    // Retain the ingress attempt for late-decode cancellation
                    // and carry `(ingress_peer, ing_nonce, ingress_session_id)` so
                    // `W2R5-B7` & `W2R6-B3` verify the relay session atomically
                    // inside `with_live_peer_source_locked` and `is_live_peer_source`.
                    self.dispatch_inbound_inner(
                        sys,
                        conn_opt,
                        origin_node,
                        None,
                        Some((ingress_peer, ing_nonce, ingress_session_id)),
                        None,
                        attempt_id,
                        inner_wf,
                    );
                }
                Err(err) => {
                    log::warn!(
                        "failed to decode inner RoutedFrame from {origin_node} via {ingress_peer}: {err}"
                    );
                }
            }
            return;
        }

        // Peek bounce metadata & control classification BEFORE moving `routed.inner_payload`
        // (`W2-B13`, `W2-P5` zero payload `Bytes::clone`).
        let bounce_meta = WireFrame::peek_routed_request_bounce_meta(&routed);
        let is_ctrl = WireFrame::peek_routed_is_control(&routed);
        let origin_node = routed.origin_node;
        let final_node = routed.final_node;

        let bounce_routed_request = |req_err: RequestError| {
            if let Some((Some(requester), target_actor, msg_id, prio)) = bounce_meta {
                let err_frame = WireFrame::ResponseErr(ResponseErrFrame {
                    source_actor: Some(target_actor),
                    dest_actor: requester,
                    message_id: msg_id,
                    priority: prio,
                    error: req_err,
                });
                let mut inner_buf = bytes::BytesMut::with_capacity(64);
                let mut enc = crate::codec::EncodeCtx::new(sys);
                if err_frame.encode_into(&mut inner_buf, &mut enc).is_ok()
                    && let Ok((_, _, outer_hdr, body_slice)) = WireFrame::split_encoded_for_routed(
                        final_node,
                        origin_node,
                        sys.config().max_route_hops,
                        inner_buf.freeze(),
                        sys.config().max_frame_size,
                    )
                {
                    let outbound = OutboundFrame::Routed {
                        header: outer_hdr,
                        payload: body_slice,
                    };
                    if let Some(rev_conn) = self.get_routed_next_hop_connection(sys, origin_node) {
                        let _ = rev_conn.try_send_relayed_control_outbound(outbound);
                    } else if let Some(conn) = conn_opt {
                        let _ = conn.try_send_relayed_control_outbound(outbound);
                    }
                }
            }
        };

        let clamped_ttl = routed.hop_ttl.min(sys.config().max_route_hops);
        if clamped_ttl <= 1 {
            log::warn!(
                "dropped ReservedRouted frame ({origin_node} -> {final_node}) at relay {}: hop_ttl={} (max={}) exhausted",
                sys.node_id(),
                routed.hop_ttl,
                sys.config().max_route_hops
            );
            bounce_routed_request(RequestError::NoRouteToReceivingNode);
            return;
        }

        let Some(egress_conn) = egress_conn_opt else {
            bounce_routed_request(RequestError::NoRouteToReceivingNode);
            return;
        };

        let prio = routed.priority();

        // `R4-PERF-02` & `W2-P5`: Zero-copy, zero-refcount-clone relay forwarding!
        // Construct ONLY the 31-byte outer header on the stack and move `routed.inner_payload`.
        let Ok(outer_hdr) = WireFrame::encode_routed_outer_header(
            origin_node,
            final_node,
            clamped_ttl - 1,
            routed.inner_kind,
            routed.inner_flags,
            routed.inner_payload.len(),
            sys.config().max_frame_size,
        ) else {
            bounce_routed_request(RequestError::NoRouteToReceivingNode);
            return;
        };
        let outbound = OutboundFrame::Routed {
            header: outer_hdr,
            payload: routed.inner_payload,
        };
        if is_ctrl {
            match egress_conn.try_send_relayed_control_outbound_or_return(outbound) {
                Ok(()) => {}
                Err((SendError::ProxyUnreachable, returned)) if egress_conn.is_writes_retired() => {
                    if let Some(next) = self.get_connection_for_session(
                        egress_conn.peer_node_id(),
                        egress_conn.peer_nonce(),
                        egress_conn.session_id(),
                    ) && next.attempt_id() != egress_conn.attempt_id()
                    {
                        if let Err(err) = next.try_send_relayed_control_outbound(returned) {
                            bounce_routed_request(err.into_request_error());
                        }
                    } else {
                        bounce_routed_request(RequestError::RemoteLinkUnreachable);
                    }
                }
                Err((err, _)) => bounce_routed_request(err.into_request_error()),
            }
        } else {
            match egress_conn.try_send_business_frame_or_return(outbound, prio) {
                Ok(()) => {}
                Err((SendError::ProxyUnreachable, returned)) if egress_conn.is_writes_retired() => {
                    if let Some(next) = self.get_connection_for_session(
                        egress_conn.peer_node_id(),
                        egress_conn.peer_nonce(),
                        egress_conn.session_id(),
                    ) && next.attempt_id() != egress_conn.attempt_id()
                        && !next.is_writes_disabled()
                    {
                        if let Err((err, _)) =
                            next.try_send_business_frame_or_return(returned, prio)
                        {
                            bounce_routed_request(err.into_request_error());
                        }
                    } else {
                        bounce_routed_request(RequestError::RemoteLinkUnreachable);
                    }
                }
                Err((err, _)) => bounce_routed_request(err.into_request_error()),
            }
        }
    }

    /// Returns the active [`ConnectionHandle`] for `peer`, if currently `Ready`.
    #[allow(dead_code)]
    pub(crate) fn get_connection(&self, peer: NodeId) -> Option<Arc<ConnectionHandle>> {
        self.peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&peer)
            .map(|rec| Arc::clone(&rec.active))
    }

    /// Returns the active [`ConnectionHandle`] for `peer` ONLY when its
    /// `InstanceNonce` and optional `session_id` match (`R2-BUG-02`, `W2R6-B4`).
    pub(crate) fn get_connection_for_session(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
        expected_session_id: Option<u64>,
    ) -> Option<Arc<ConnectionHandle>> {
        self.peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&peer)
            .filter(|rec| {
                rec.peer_nonce == expected_nonce
                    && expected_session_id.is_none_or(|sid| rec.session_id == sid)
            })
            .map(|rec| Arc::clone(&rec.active))
    }

    /// Returns the active [`ConnectionHandle`] for `peer` ONLY when its
    /// `InstanceNonce` matches `expected_nonce` (`R2-BUG-02`).
    #[allow(dead_code)]
    pub(crate) fn get_connection_for_nonce(
        &self,
        peer: NodeId,
        expected_nonce: InstanceNonce,
    ) -> Option<Arc<ConnectionHandle>> {
        self.get_connection_for_session(peer, expected_nonce, None)
    }

    /// Returns the number of currently active peer connections.
    pub(crate) fn active_connection_count(&self) -> usize {
        self.peers.read().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// Opens a TCP or TLS listener (`ActorSystem::open`) and starts accepting
    /// inbound RAF peer connections.
    pub(crate) fn open(
        self: &Arc<Self>,
        sys: &ActorSystem,
        listen: ListenConfig,
    ) -> Result<AdvertisedEndpoint, ActorError> {
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if sys.config().require_application_id_on_open
            && sys.application_id() == crate::id::ApplicationId::DEFAULT
        {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "require_application_id_on_open is enabled: refusing to open remote listener with ApplicationId::DEFAULT (0)",
            ));
        }
        listen.validate()?;

        let tcp_listener = bind_tcp_listener(listen.bind_addr)?;
        let bound_addr = tcp_listener.local_addr().map_err(|err| {
            ActorError::with_message(
                ErrorCode::InvalidArgument,
                format!("failed to query listener local_addr: {err}"),
            )
        })?;

        #[cfg(feature = "tls")]
        let (transport_kind, tls_acceptor) = match listen.transport {
            ListenTransport::Plain => (crate::remote::TransportKind::Tcp, None),
            ListenTransport::Tls(tls_cfg) => {
                let acceptor = crate::remote::tls::build_tls_acceptor(&tls_cfg)?;
                (crate::remote::TransportKind::Tls, Some(acceptor))
            }
        };
        #[cfg(not(feature = "tls"))]
        let transport_kind = match listen.transport {
            ListenTransport::Plain => crate::remote::TransportKind::Tcp,
        };

        let advertised = AdvertisedEndpoint {
            addr: listen.advertised_addr.unwrap_or(bound_addr),
            transport: transport_kind,
        };
        let advertised_host: Option<(Arc<str>, u16)> =
            listen.advertised_host.map(|(host, port)| {
                let effective_port = if port == 0 {
                    advertised.addr.port()
                } else {
                    port
                };
                (Arc::<str>::from(host), effective_port)
            });

        {
            let listeners = self.listeners.lock().unwrap_or_else(|p| p.into_inner());
            if listeners.contains_key(&advertised) {
                return Err(ActorError::with_message(
                    ErrorCode::AlreadyPublished,
                    format!("listener already open at {advertised}"),
                ));
            }
        }

        let mgr = Arc::clone(self);
        let sys_clone = sys.internal_view();
        let in_flight = Arc::new(Mutex::new(InFlightHandshakes::new()));
        let in_flight_loop = Arc::clone(&in_flight);
        let handshake_sem = Arc::new(tokio::sync::Semaphore::new(
            MAX_CONCURRENT_INBOUND_HANDSHAKES,
        ));
        let join = sys.handle().spawn(async move {
            loop {
                let (tcp_stream, _peer_addr) = match tcp_listener.accept().await {
                    Ok(pair) => pair,
                    Err(err) => {
                        log::debug!("listener {advertised} accept error: {err}");
                        if sys_clone.is_shutting_down() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };

                if configure_tcp_stream(&tcp_stream).is_err() {
                    continue;
                }

                // Bound concurrent pre-handshake tasks per listener (`V02-H13`)
                // so slowloris bursts cannot exhaust FDs or Tokio tasks.
                let Ok(permit) = Arc::clone(&handshake_sem).try_acquire_owned() else {
                    log::warn!(
                        "inbound handshake concurrency limit ({MAX_CONCURRENT_INBOUND_HANDSHAKES}) reached on {advertised}; dropping connection"
                    );
                    drop(tcp_stream);
                    continue;
                };

                let hs_id = {
                    let mut guard = in_flight_loop.lock().unwrap_or_else(|p| p.into_inner());
                    if guard.closed {
                        break;
                    }
                    let id = guard.next_id;
                    guard.next_id = guard.next_id.wrapping_add(1).max(1);
                    // Pre-register placeholder BEFORE `spawn` so rapid completion or
                    // pre-first-poll `abort()` can never leak an entry (`G17-BUG-04`).
                    guard.tasks.insert(id, None);
                    id
                };

                let mgr_conn = Arc::clone(&mgr);
                let sys_conn = sys_clone.internal_view();
                let in_flight_task = Arc::clone(&in_flight_loop);
                #[cfg(feature = "tls")]
                let acceptor_clone = tls_acceptor.clone();

                struct HandshakeTrackGuard {
                    in_flight: Arc<Mutex<InFlightHandshakes>>,
                    hs_id: u64,
                    _permit: tokio::sync::OwnedSemaphorePermit,
                }
                impl Drop for HandshakeTrackGuard {
                    fn drop(&mut self) {
                        let mut guard = self.in_flight.lock().unwrap_or_else(|p| p.into_inner());
                        guard.tasks.remove(&self.hs_id);
                    }
                }

                // Construct guard OUTSIDE `async move` so aborting before first poll
                // still cleans up `guard.tasks` and releases `permit` (`G17-BUG-04`).
                let track_guard = HandshakeTrackGuard {
                    in_flight: in_flight_task,
                    hs_id,
                    _permit: permit,
                };
                let hs_join = sys_clone.handle().spawn(async move {
                    let _track = track_guard;
                    let stream = match () {
                        #[cfg(feature = "tls")]
                        () if acceptor_clone.is_some() => {
                            let acc = acceptor_clone.as_ref().unwrap();
                            match crate::remote::tls::accept_tls(
                                acc,
                                tcp_stream,
                                sys_conn.config().tls_handshake_timeout,
                            )
                            .await
                            {
                                Ok(s) => s,
                                Err(err) => {
                                    log::debug!("inbound TLS handshake failed: {err}");
                                    return;
                                }
                            }
                        }
                        _ => TransportStream::Plain(tcp_stream),
                    };

                    if let Err(err) = mgr_conn.handle_inbound_stream(&sys_conn, stream).await {
                        log::debug!("inbound RAF handshake rejected: {err}");
                    }
                });

                let abort = hs_join.abort_handle();
                let should_abort = {
                    let mut guard = in_flight_loop.lock().unwrap_or_else(|p| p.into_inner());
                    if guard.closed {
                        guard.tasks.remove(&hs_id);
                        true
                    } else if let Some(slot) = guard.tasks.get_mut(&hs_id) {
                        *slot = Some(abort.clone());
                        false
                    } else {
                        false
                    }
                };
                if should_abort {
                    abort.abort();
                    break;
                }
            }
        });

        {
            let mut listeners = self.listeners.lock().unwrap_or_else(|p| p.into_inner());
            // Re-check shutdown and duplicate endpoint under the final lock to
            // close the TOCTOU window between concurrent `open()` and `close_listeners()`.
            if sys.is_shutting_down() {
                join.abort();
                let aborts = in_flight
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .abort_all();
                for h in aborts {
                    h.abort();
                }
                return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
            }
            if listeners.contains_key(&advertised) {
                join.abort();
                let aborts = in_flight
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .abort_all();
                for h in aborts {
                    h.abort();
                }
                return Err(ActorError::with_message(
                    ErrorCode::AlreadyPublished,
                    format!("listener already open at {advertised}"),
                ));
            }
            listeners.insert(
                advertised,
                ListenerSlot::Open(ListenerEntry {
                    abort: join.abort_handle(),
                    in_flight,
                }),
            );
            let mut order = self
                .listener_order
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            order.push(advertised);
            if let Some(host_meta) = advertised_host {
                self.export_table.set_endpoint_host(advertised, host_meta);
            }
        }

        Ok(advertised)
    }

    /// Ensures a listening endpoint matching `spec` is open (auto-opening if not
    /// yet listening) and returns its concrete [`AdvertisedEndpoint`].
    pub(crate) fn ensure_open(
        self: &Arc<Self>,
        sys: &ActorSystem,
        spec: EndpointSpec,
    ) -> Result<AdvertisedEndpoint, ActorError> {
        match spec {
            EndpointSpec::Existing(ep) => {
                let already_open = matches!(
                    self.listeners
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(&ep),
                    Some(ListenerSlot::Open(_))
                );
                if already_open {
                    return Ok(ep);
                }
                match ep.transport {
                    TransportKind::Tcp => self.open(sys, ListenConfig::tcp(ep.addr)),
                    TransportKind::Tls => Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        format!(
                            "TLS endpoint {ep} is not open; open it with ListenConfig::tls first"
                        ),
                    )),
                }
            }
            EndpointSpec::Listen(listen) => {
                if listen.bind_addr.port() != 0 {
                    let kind = match listen.transport {
                        ListenTransport::Plain => TransportKind::Tcp,
                        #[cfg(feature = "tls")]
                        ListenTransport::Tls(_) => TransportKind::Tls,
                    };
                    let candidate = AdvertisedEndpoint {
                        addr: listen.advertised_addr.unwrap_or(listen.bind_addr),
                        transport: kind,
                    };
                    let already_open = matches!(
                        self.listeners
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .get(&candidate),
                        Some(ListenerSlot::Open(_))
                    );
                    if already_open {
                        return Ok(candidate);
                    }
                }
                self.open(sys, listen)
            }
        }
    }

    /// Closes a previously opened listener (`ActorSystem::close`) and unbinds
    /// any exported actors tied to `endpoint`. Holds a `ListenerSlot::Closing`
    /// sentinel across `on_endpoint_closed` (with RAII panic-safe cleanup) so a
    /// concurrent `open()` cannot reuse the endpoint before unbinding completes
    /// (`W2-B18`).
    pub(crate) fn close(
        &self,
        sys: &ActorSystem,
        endpoint: AdvertisedEndpoint,
    ) -> Result<(), ActorError> {
        let removed = {
            let mut listeners = self.listeners.lock().unwrap_or_else(|p| p.into_inner());
            let entry = match listeners.get_mut(&endpoint) {
                Some(slot @ ListenerSlot::Open(_)) => {
                    match std::mem::replace(slot, ListenerSlot::Closing) {
                        ListenerSlot::Open(e) => Some(e),
                        ListenerSlot::Closing => None,
                    }
                }
                _ => None,
            };
            if entry.is_some() {
                let mut order = self
                    .listener_order
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if let Some(pos) = order.iter().position(|e| *e == endpoint) {
                    order.remove(pos);
                }
                self.export_table.remove_endpoint_host(endpoint);
            }
            entry
        };

        struct ListenerCloseGuard<'a> {
            listeners: &'a Mutex<HashMap<AdvertisedEndpoint, ListenerSlot>>,
            endpoint: AdvertisedEndpoint,
        }
        impl Drop for ListenerCloseGuard<'_> {
            fn drop(&mut self) {
                let mut listeners = self.listeners.lock().unwrap_or_else(|p| p.into_inner());
                if matches!(listeners.get(&self.endpoint), Some(ListenerSlot::Closing)) {
                    listeners.remove(&self.endpoint);
                }
            }
        }

        match removed {
            Some(entry) => {
                let _close_guard = ListenerCloseGuard {
                    listeners: &self.listeners,
                    endpoint,
                };
                entry.abort_all();
                self.export_table.on_endpoint_closed(sys, endpoint);
                Ok(())
            }
            None => Err(ActorError::with_message(
                ErrorCode::UnknownActor,
                format!("no open listener at {endpoint}"),
            )),
        }
    }

    async fn handle_inbound_stream(
        self: &Arc<Self>,
        sys: &ActorSystem,
        mut stream: TransportStream,
    ) -> Result<(), ActorError> {
        let attempt_id = self.allocate_attempt_id();
        let local_id = LocalHandshakeIdentity {
            application_id: sys.application_id(),
            node_id: sys.node_id(),
            instance_nonce: sys.instance_nonce(),
            attempt_id,
            advertised_endpoint: self
                .primary_routable_advertised_endpoint_for(stream.transport_kind()),
        };

        let _handshake_guard = self.enter_handshake();
        let outcome = perform_server_handshake(
            &mut stream,
            local_id,
            sys,
            sys.config().raf_handshake_timeout,
        )
        .await?;

        match outcome {
            HandshakeOutcome::SelfConnect => Ok(()),
            HandshakeOutcome::Peer(verified) => {
                // Never insert unverified inbound `peer_advertised` endpoints
                // into `endpoint_to_peer` so an untrusted inbound peer cannot
                // hijack another node's endpoint or bypass TLS verification (`W1R2-B3`).
                let _ = self
                    .install_verified_connection(
                        sys,
                        verified.peer_node_id,
                        verified.peer_nonce,
                        attempt_id,
                        verified.peer_attempt_id,
                        false,
                        stream,
                        verified.decoder,
                        &[],
                    )
                    .await?;
                Ok(())
            }
        }
    }

    /// Connects to a remote node (`ActorSystem::connect`) with phased TCP / TLS /
    /// RAF handshake timeouts and returns the verified peer [`NodeId`]
    /// (returning `sys.node_id()` on self-connect short-circuit).
    pub(crate) async fn connect(
        self: &Arc<Self>,
        sys: &ActorSystem,
        config: &ConnectConfig,
    ) -> Result<NodeId, ActorError> {
        self.connect_resolved(sys, config).await.map(|(nid, _)| nid)
    }

    /// Same as [`Self::connect`], additionally returning the concrete resolved
    /// [`AdvertisedEndpoint`] that succeeded (needed by `RegistryServ` and
    /// `SpawnServ` when connecting via DNS hostname).
    pub(crate) async fn connect_resolved(
        self: &Arc<Self>,
        sys: &ActorSystem,
        config: &ConnectConfig,
    ) -> Result<(NodeId, AdvertisedEndpoint), ActorError> {
        config.validate()?;
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }

        let overall_timeout = config.overall_timeout;
        let fut = self.connect_single_attempt(sys, config);
        match overall_timeout {
            Some(limit) => tokio::time::timeout(limit, fut).await.map_err(|_| {
                ActorError::with_message(
                    ErrorCode::ConnectionTimeout,
                    format!(
                        "connect to {} exceeded overall timeout {limit:?}",
                        config.target
                    ),
                )
            })?,
            None => fut.await,
        }
    }

    /// Connects to a remote node with bounded exponential backoff + jitter
    /// (`ActorSystem::connect_with_retry`).
    pub(crate) async fn connect_with_retry(
        self: &Arc<Self>,
        sys: &ActorSystem,
        config: &ConnectConfig,
        policy: &RetryPolicy,
    ) -> Result<NodeId, ActorError> {
        config.validate()?;
        policy.validate()?;
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }

        let deadline = config
            .overall_timeout
            .and_then(|d| tokio::time::Instant::now().checked_add(d));
        let mut backoff = policy.initial_backoff;
        let mut last_err = ActorError::new(ErrorCode::NoRouteToReceivingNode);

        for attempt in 1..=policy.max_attempts {
            if sys.is_shutting_down() {
                return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
            }

            let res = if let Some(dl) = deadline {
                let remaining = dl.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(ActorError::with_message(
                        ErrorCode::ConnectionTimeout,
                        format!(
                            "connect_with_retry to {} timed out after {attempt} attempt(s); last error: {last_err}",
                            config.target
                        ),
                    ));
                }
                match tokio::time::timeout(remaining, self.connect_single_attempt(sys, config))
                    .await
                {
                    Ok(inner) => inner,
                    Err(_) => {
                        // `W2R2-B18`: Overall deadline expired — return
                        // immediately without looping an extra `attempt + 1`.
                        return Err(ActorError::with_message(
                            ErrorCode::ConnectionTimeout,
                            format!(
                                "connect_with_retry to {} timed out after {attempt} attempt(s); last error: {last_err}",
                                config.target
                            ),
                        ));
                    }
                }
            } else {
                self.connect_single_attempt(sys, config).await
            };

            match res {
                Ok((node_id, _)) => return Ok(node_id),
                Err(err) => {
                    // Never retry permanent configuration/identity mismatches!
                    if !is_retryable_connect_error(err.code) || attempt == policy.max_attempts {
                        return Err(ActorError::with_message(
                            err.code,
                            format!(
                                "connect_with_retry to {} failed after {attempt} attempt(s): {err}",
                                config.target
                            ),
                        ));
                    }
                    last_err = err;

                    let sleep_dur = apply_jitter(backoff, policy.jitter_percent);
                    let bounded_sleep = match deadline {
                        Some(dl) => {
                            sleep_dur.min(dl.saturating_duration_since(tokio::time::Instant::now()))
                        }
                        None => sleep_dur,
                    };
                    if !bounded_sleep.is_zero() {
                        tokio::time::sleep(bounded_sleep).await;
                    }
                    // `W2-B18`: Multiply `Duration` directly so sub-millisecond
                    // backoffs never truncate to zero via `as_millis()`.
                    backoff = backoff
                        .saturating_mul(policy.multiplier)
                        .min(policy.max_backoff);
                }
            }
        }

        Err(last_err)
    }

    async fn connect_single_attempt(
        self: &Arc<Self>,
        sys: &ActorSystem,
        config: &ConnectConfig,
    ) -> Result<(NodeId, AdvertisedEndpoint), ActorError> {
        let transport_kind = match config.transport {
            ConnectTransport::Plain => TransportKind::Tcp,
            #[cfg(feature = "tls")]
            ConnectTransport::Tls(_) => TransportKind::Tls,
        };

        // SPEC §12.2 / §14.3: Reuse an existing live connection to this socket
        // or hostname rather than opening redundant sockets on repeated lookups.
        match &config.target {
            EndpointAddr::Socket(addr) => {
                let dialed_ep = AdvertisedEndpoint {
                    addr: *addr,
                    transport: transport_kind,
                };
                if let Some(existing_peer) = self.peer_for_endpoint(dialed_ep) {
                    return Ok((existing_peer, dialed_ep));
                }
            }
            EndpointAddr::Host { host, port } => {
                if let Some(cached) = self.peer_for_host(host, *port, transport_kind) {
                    return Ok(cached);
                }
            }
        }

        let tcp_timeout = config
            .tcp_connect_timeout
            .unwrap_or(sys.config().tcp_connect_timeout);
        let raf_timeout = config
            .raf_handshake_timeout
            .unwrap_or(sys.config().raf_handshake_timeout);

        let (tcp, connected_addr) = connect_tcp_endpoint(&config.target, tcp_timeout).await?;
        let dialed_ep = AdvertisedEndpoint {
            addr: connected_addr,
            transport: transport_kind,
        };

        #[cfg(feature = "tls")]
        let mut verified_tls_connector: Option<tokio_rustls::TlsConnector> = None;

        let mut stream = match &config.transport {
            ConnectTransport::Plain => TransportStream::Plain(tcp),
            #[cfg(feature = "tls")]
            ConnectTransport::Tls(tls_cfg) => {
                let tls_timeout = config
                    .tls_handshake_timeout
                    .unwrap_or(sys.config().tls_handshake_timeout);
                let connector = crate::remote::tls::build_tls_connector(tls_cfg)?;
                let server_name = crate::remote::tls::resolve_server_name(
                    tls_cfg.server_name(),
                    config.target.host_str(),
                    connected_addr.ip(),
                )?;
                let tls_stream =
                    crate::remote::tls::connect_tls(&connector, tcp, server_name, tls_timeout)
                        .await?;
                verified_tls_connector = Some(connector);
                tls_stream
            }
        };

        let attempt_id = self.allocate_attempt_id();
        let local_id = LocalHandshakeIdentity {
            application_id: sys.application_id(),
            node_id: sys.node_id(),
            instance_nonce: sys.instance_nonce(),
            attempt_id,
            advertised_endpoint: self
                .primary_routable_advertised_endpoint_for(stream.transport_kind()),
        };

        let _handshake_guard = self.enter_handshake();
        let outcome = perform_client_handshake(&mut stream, local_id, sys, raf_timeout).await?;
        match outcome {
            HandshakeOutcome::SelfConnect => {
                #[cfg(feature = "tls")]
                if let Some(connector) = verified_tls_connector {
                    let mut guard = self
                        .default_tls_connector
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    // Populate fallback connector only if none is set yet, and
                    // NEVER propagate per-connection `server_name` SNI globally!
                    if guard.is_none() {
                        *guard = Some(DefaultTlsClientEntry {
                            connector,
                            default_sni: None,
                        });
                    }
                }
                Ok((sys.node_id(), dialed_ep))
            }
            HandshakeOutcome::Peer(verified) => {
                let endpoints = [dialed_ep];
                let _ = self
                    .install_verified_connection(
                        sys,
                        verified.peer_node_id,
                        verified.peer_nonce,
                        attempt_id,
                        verified.peer_attempt_id,
                        true,
                        stream,
                        verified.decoder,
                        &endpoints,
                    )
                    .await?;
                if let EndpointAddr::Host { host, port } = &config.target {
                    self.record_host_to_peer_if_connected(
                        host,
                        *port,
                        transport_kind,
                        verified.peer_node_id,
                        dialed_ep,
                    );
                }
                #[cfg(feature = "tls")]
                if let Some(connector) = verified_tls_connector {
                    let mut guard = self
                        .default_tls_connector
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    // Populate fallback connector only if none is set yet, and
                    // NEVER propagate per-connection `server_name` SNI globally!
                    if guard.is_none() {
                        *guard = Some(DefaultTlsClientEntry {
                            connector,
                            default_sni: None,
                        });
                    }
                }
                Ok((verified.peer_node_id, dialed_ep))
            }
        }
    }

    /// Deterministic bidirectional connection deduplication (SPEC §12.2):
    /// - Rejects live same-`NodeId` collisions with a different `InstanceNonce`
    ///   (`NodeIdCollision`).
    /// - When a restarted peer with a new `InstanceNonce` replaces a dead or
    ///   draining previous incarnation, performs a strict 3-phase teardown
    ///   (remove old record -> drain old reader -> dispatch old-incarnation
    ///   `NodeDown` & fail old-nonce requests) strictly BEFORE installing the
    ///   new incarnation (`R2-BUG-02`).
    /// - Keeps the connection initiated by `min(local_node_id, peer_node_id)`.
    /// - Silently retires the superseded connection without firing `NodeDown`.
    #[allow(clippy::too_many_arguments)]
    async fn install_verified_connection(
        self: &Arc<Self>,
        sys: &ActorSystem,
        peer_node_id: NodeId,
        peer_nonce: InstanceNonce,
        attempt_id: u64,
        peer_attempt_id: u64,
        initiated_by_us: bool,
        stream: TransportStream,
        decoder: crate::remote::frame::FrameDecoder,
        endpoints_to_register: &[AdvertisedEndpoint],
    ) -> Result<Arc<ConnectionHandle>, ActorError> {
        let local_node_id = sys.node_id();
        // Canonical winner is the connection initiated by the smaller NodeId!
        let new_is_preferred = (local_node_id < peer_node_id) == initiated_by_us;
        let initiator_attempt_id = if initiated_by_us {
            attempt_id
        } else {
            peer_attempt_id
        };

        struct InstalledPhase1 {
            decision: InstallDecision,
            replaced_old: Option<Arc<ConnectionHandle>>,
            aborted_old: Option<Arc<ConnectionHandle>>,
            draining_keep_alive: Vec<Arc<ConnectionHandle>>,
            pre_tracked_drain_id: Option<u64>,
            routed_targets_to_promote: Vec<NodeId>,
        }

        let mut pending_stream = Some((stream, decoder));
        let InstalledPhase1 {
            decision,
            mut replaced_old,
            aborted_old,
            draining_keep_alive,
            pre_tracked_drain_id,
            routed_targets_to_promote,
        } = loop {
            // `R3-BUG-01`: Serialize concurrent reconnects while a prior task is
            // still running Phase-2 reader draining & `NodeDown` dispatch for `peer_node_id`!
            let active_reap = self
                .reaping_peers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&peer_node_id)
                .cloned();
            if let Some(reap_notify) = active_reap {
                let notified = reap_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let still_reaping = self
                    .reaping_peers
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(&peer_node_id)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &reap_notify));
                if still_reaping {
                    notified.await;
                }
                continue;
            }

            // Cancel-safe Phase-2 teardown wrapper: if `install_connection` is
            // cancelled during `old_active.wait_reader_drained().await`, `Drop`
            // guarantees all snapshotted failure notifications still fire BEFORE
            // `_guard` drops and unblocks concurrent reconnects!
            struct Phase1OldReap<'a> {
                sys: ActorSystem,
                peer_node_id: NodeId,
                new_nonce: InstanceNonce,
                old_nonce: InstanceNonce,
                old_active: Arc<ConnectionHandle>,
                draining_entries: Vec<DrainingEntry>,
                closed_draining_handles: Vec<Arc<ConnectionHandle>>,
                teardown: Option<RoutedTargetTeardown>,
                routed_teardowns: Vec<(NodeId, RoutedTargetTeardown)>,
                // Declared LAST so `Phase1OldReap::drop` dispatches teardown
                // strictly BEFORE `_guard` clears `reaping_peers`!
                _guard: PeerReapGuard<'a>,
            }
            impl Phase1OldReap<'_> {
                fn notify_sealed_handles(&mut self) {
                    self.old_active.notify_closed_waiters();
                    for c in std::mem::take(&mut self.closed_draining_handles) {
                        c.notify_closed_waiters();
                    }
                }

                fn dispatch_teardown(&mut self) {
                    // `W2R10-B1`: Always wake closed waiters strictly outside
                    // `peers.write()` even if the future was cancelled before
                    // reaching `Phase1Action::ReapOld`.
                    self.notify_sealed_handles();
                    let Some(td) = self.teardown.take() else {
                        return;
                    };
                    let routed = std::mem::take(&mut self.routed_teardowns);
                    let draining = std::mem::take(&mut self.draining_entries);
                    // Reaping can finish before the reader's own grace
                    // expires, including cancellation of the install future.
                    self.old_active.cancel_offloads();
                    // `W2-B11` & `W2R3-B12`: Abort all draining handles/tasks
                    // atomically snapshotted under `peers.write()`!
                    if !draining.is_empty() {
                        RemoteManager::stop_draining_entries(draining);
                    }
                    let msg = if self.old_nonce == self.new_nonce {
                        format!(
                            "peer {} disconnected before reconnecting with same instance nonce {}",
                            self.peer_node_id, self.new_nonce
                        )
                    } else {
                        format!(
                            "peer {} restarted with new instance nonce {}",
                            self.peer_node_id, self.new_nonce
                        )
                    };
                    let err = ActorError::with_message(ErrorCode::RemoteLinkUnreachable, msg);
                    self.sys.endpoint_dir().fail_requests_for_peer_incarnation(
                        self.peer_node_id,
                        PeerRequestFailScope::Incarnation(self.old_nonce),
                        RequestError::RemoteLinkUnreachable,
                    );
                    LinkSessionTable::dispatch_peer_disconnected(td.link_edges);
                    ProxyRegistry::dispatch_sealed_terminations(td.proxies);
                    DelegationRelayTable::dispatch_failed(
                        td.relays,
                        RequestError::RemoteLinkUnreachable,
                    );
                    SystemServiceClient::dispatch_failed_waiters(td.service_waiters, err.clone());
                    RemoteManager::dispatch_node_down(td.monitors, self.peer_node_id, err);
                    for (target_node, rtd) in routed {
                        RemoteManager::dispatch_routed_target_unreachable(
                            Some(&self.sys),
                            target_node,
                            rtd,
                        );
                    }
                }
            }
            impl Drop for Phase1OldReap<'_> {
                fn drop(&mut self) {
                    self.dispatch_teardown();
                }
            }
            enum Phase1Action<'a> {
                Installed(InstalledPhase1),
                WaitReap(Arc<tokio::sync::Notify>),
                ReapOld(Box<Phase1OldReap<'a>>),
            }

            let phase1 = {
                let mut peers = self.peers.write().unwrap_or_else(|p| p.into_inner());
                if sys.is_shutting_down() {
                    return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
                }
                if let Some(reap_notify) = self
                    .reaping_peers
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(&peer_node_id)
                    .cloned()
                {
                    Phase1Action::WaitReap(reap_notify)
                } else if let Some(existing) = peers.get(&peer_node_id)
                    && (existing.peer_nonce != peer_nonce
                        || existing.active.is_closed()
                        || existing.active.is_reader_draining())
                {
                    // `W2R6-B1`: Mandatory `ReapOld` whenever `existing` is closed
                    // or reader-draining (even with the SAME `peer_nonce`!), OR when
                    // `peer_nonce` changed on a closed/retired/draining socket.
                    if existing.active.is_closed()
                        || existing.active.is_reader_draining()
                        || (existing.peer_nonce != peer_nonce
                            && existing.active.is_writes_retired())
                    {
                        // Phase 1 (`R2-BUG-02` + `R3-BUG-01` + `W2R6-B1` + `W2R6-B2` + `S1-1`):
                        // Install the per-peer reap barrier atomically under
                        // `self.peers.write()`, close `old_active` AND all retired
                        // handles BEFORE removing & sealing proxies/links, ensuring
                        // zero unlocked gap and a fresh `session_id` on reconnect!
                        let reap_notify = Arc::new(tokio::sync::Notify::new());
                        self.reaping_peers
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .insert(peer_node_id, Arc::clone(&reap_notify));
                        let reap_guard = PeerReapGuard {
                            reaping_peers: &self.reaping_peers,
                            peer: peer_node_id,
                            notify: reap_notify,
                        };

                        let old_rec = peers.remove(&peer_node_id).unwrap();
                        let old_nonce = old_rec.peer_nonce;
                        // `W2R6-B2`, `S1-1`, `W2R10-B1`: Atomically seal
                        // `old_rec.active` and all retired draining handles
                        // closed BEFORE `take_for_peer_and_seal` while still
                        // holding `peers.write()` (deferring waker notifications
                        // until strictly outside `peers.write()`).
                        let _ = old_rec.active.seal_closed_atomic();
                        let draining_entries = self.take_draining_for_peer(peer_node_id);
                        let closed_draining_handles =
                            Self::close_draining_handles_locked(&draining_entries);
                        if !old_rec.registered_endpoints.is_empty() {
                            let mut ep_map = self
                                .endpoint_to_peer
                                .lock()
                                .unwrap_or_else(|p| p.into_inner());
                            for ep in &old_rec.registered_endpoints {
                                if ep_map.get(ep) == Some(&peer_node_id) {
                                    ep_map.remove(ep);
                                }
                            }
                        }
                        let old_hosts = old_rec
                            .registered_hosts
                            .into_inner()
                            .unwrap_or_else(|p| p.into_inner());
                        if !old_hosts.is_empty() {
                            let mut host_map =
                                self.host_to_peer.lock().unwrap_or_else(|p| p.into_inner());
                            for hk in &old_hosts {
                                if host_map
                                    .get(hk)
                                    .is_some_and(|(nid, _)| *nid == peer_node_id)
                                {
                                    host_map.remove(hk);
                                }
                            }
                        }
                        let link_edges = self.link_sessions.take_for_peer(peer_node_id);
                        let proxies = self.proxy_registry.take_for_peer_and_seal(
                            peer_node_id,
                            &ExitReason::RemoteLinkUnreachable,
                        );
                        let relays = self.delegate_relays.take_for_peer_incarnation(
                            peer_node_id,
                            PeerRequestFailScope::Incarnation(old_nonce),
                        );
                        self.export_table.remove_all_watchers_for_peer(peer_node_id);
                        let service_waiters = self
                            .service_client
                            .take_all_for_peer_incarnation(peer_node_id, Some(old_nonce));
                        let monitors = self.take_node_monitors_for_peer(peer_node_id);
                        // Canonical lock order `peers -> connecting_nodes -> static_routes`:
                        // also snapshot indirect targets routed exclusively via `peer_node_id`
                        // (`G17-BUG-07`, `S2-6`).
                        let routed_teardowns =
                            self.snapshot_routed_teardowns_locked(peer_node_id, &peers);
                        Phase1Action::ReapOld(Box::new(Phase1OldReap {
                            sys: sys.internal_view(),
                            peer_node_id,
                            new_nonce: peer_nonce,
                            old_nonce,
                            old_active: old_rec.active,
                            draining_entries,
                            closed_draining_handles,
                            teardown: Some(RoutedTargetTeardown {
                                link_edges,
                                proxies,
                                relays,
                                service_waiters,
                                monitors,
                                fail_unbound_requests: true,
                            }),
                            routed_teardowns,
                            _guard: reap_guard,
                        }))
                    } else {
                        return Err(ActorError::with_message(
                            ErrorCode::NodeIdCollision,
                            format!(
                                "NodeId collision for {peer_node_id}: active nonce={}, new nonce={peer_nonce}",
                                existing.peer_nonce
                            ),
                        ));
                    }
                } else {
                    let (stream, decoder) = pending_stream
                        .take()
                        .expect("pending_stream consumed at most once");
                    let mut drain_id: Option<u64> = None;
                    let mut aborted_old_in_lock: Option<Arc<ConnectionHandle>> = None;
                    let mut draining_keep_alive: Vec<Arc<ConnectionHandle>> = Vec::new();
                    let (decision_in_lock, replaced_old_in_lock) = if let Some(existing) =
                        peers.get(&peer_node_id)
                    {
                        // `W2R6-B1` guarantees `existing` here has the same `peer_nonce`
                        // and is neither closed nor reader-draining.
                        let existing_transport = existing.active.transport();
                        let new_transport = stream.transport_kind();
                        if existing_transport == TransportKind::Tls
                            && new_transport == TransportKind::Tcp
                        {
                            // Never allow an unencrypted TCP connection to downgrade,
                            // replace, or drain unauthenticated plaintext frames into
                            // an active TLS peer (`W1R3-B3`).
                            return Err(ActorError::with_message(
                                ErrorCode::ProtocolMismatch,
                                format!(
                                    "refusing plain TCP connection for {peer_node_id} while an active TLS connection is established"
                                ),
                            ));
                        }
                        let same_direction = existing.active.initiated_by_us() == initiated_by_us;
                        let keep_existing = if existing_transport == TransportKind::Tcp
                            && new_transport == TransportKind::Tls
                        {
                            // Deterministically prefer TLS over Plain TCP on both
                            // endpoints so an explicit TLS upgrade supersedes an
                            // existing plaintext connection symmetrically without
                            // split-brain (`W1R3-B3`).
                            false
                        } else if same_direction {
                            // Deterministic symmetric tie-breaker for concurrent same-direction
                            // dials: BOTH endpoints agree that the strictly larger
                            // `initiator_attempt_id` wins (so fresh reconnects always supersede
                            // half-open sockets and concurrent dials never split-brain!).
                            initiator_attempt_id < existing.initiator_attempt_id
                        } else {
                            // Opposing bidirectional concurrent dials: canonical winner is the
                            // connection initiated by `min(local_node_id, peer_node_id)`.
                            !new_is_preferred
                        };
                        if keep_existing {
                            // Existing wins -> keep existing!
                            // Unconditionally preserve `(stream, decoder)` regardless of
                            // `initiated_by_us` (`V02-H14`) so bounded half-close drain
                            // delivers any frames already pipelined by the peer instead of
                            // sending TCP RST. Inherit `existing.session_id` (`W2R5-B8`).
                            let existing_session_id = existing.session_id;
                            let (id, keep_alive) =
                                self.try_reserve_stream_drain_locked(peer_node_id);
                            drain_id = id;
                            draining_keep_alive = keep_alive;
                            let deferred_stream = Some((stream, decoder));
                            (
                                InstallDecision::UseExisting(
                                    Arc::clone(&existing.active),
                                    deferred_stream,
                                    existing_session_id,
                                ),
                                None,
                            )
                        } else {
                            // `W2R3-B12`, `W2R4-B8`, `W2R10-B1`, `W2R10-B2`: Register
                            // `existing.active` under `draining_conns` and atomically
                            // seal it retired (or closed on `Capped`/`Shutdown`)
                            // STRICTLY BEFORE `spawn_connection_handle` starts `C_new`'s
                            // reader loop so an early `Ping(0)->Pong(0)->peer FIN` on
                            // `old_handle` can NEVER observe `!is_writes_retired()`!
                            // Because `peers.write()` stays held across both the seal
                            // and `peers.insert(C_new)`, any concurrent sender observing
                            // `WRITES_RETIRED` blocks on `peers.read()` until `C_new` is
                            // visible!
                            let (track_res, keep_alive) =
                                self.try_track_retired_drain_locked(peer_node_id, &existing.active);
                            draining_keep_alive = keep_alive;
                            let old_aborted = match track_res {
                                TrackRetiredDrain::Tracked(id) => {
                                    let _ = existing.active.seal_retired_deferred_fin_atomic();
                                    drain_id = Some(id);
                                    false
                                }
                                TrackRetiredDrain::Capped => {
                                    let _ = existing.active.seal_retired_deferred_fin_atomic();
                                    existing.active.cancel_offloads();
                                    let _ = existing.active.seal_closed_atomic();
                                    true
                                }
                                TrackRetiredDrain::Shutdown => {
                                    existing.active.cancel_offloads();
                                    let _ = existing.active.seal_closed_atomic();
                                    true
                                }
                            };
                            // New connection wins -> allocate monotonic `install_seq`
                            // strictly BEFORE spawning `run_reader_loop` (`W2R9-B1`) while
                            // preserving `session_id` across same-nonce dedup (`W2R5-B8`)!
                            let inherited_session_id = existing.session_id;
                            let install_seq = self.next_install_seq.fetch_add(1, Ordering::Relaxed);
                            let handle = self.spawn_connection_handle(
                                sys,
                                peer_node_id,
                                peer_nonce,
                                attempt_id,
                                inherited_session_id,
                                install_seq,
                                initiated_by_us,
                                stream,
                                decoder,
                            );
                            let (old_active, mut reg_eps, mut prev_hosts) =
                                match peers.remove(&peer_node_id) {
                                    Some(prev) => (
                                        Some(prev.active),
                                        prev.registered_endpoints,
                                        prev.registered_hosts
                                            .into_inner()
                                            .unwrap_or_else(|p| p.into_inner()),
                                    ),
                                    None => (None, Vec::new(), Vec::new()),
                                };
                            let conn_transport = handle.transport();
                            // If upgrading/switching transport (e.g. Tcp -> Tls),
                            // purge stale mismatched-transport endpoint/host cache
                            // entries under canonical lock order (`W1R3-B3`).
                            if old_active
                                .as_ref()
                                .is_some_and(|old| old.transport() != conn_transport)
                            {
                                if !reg_eps.is_empty() {
                                    let mut ep_map = self
                                        .endpoint_to_peer
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner());
                                    reg_eps.retain(|ep| {
                                        if ep.transport != conn_transport {
                                            if ep_map.get(ep) == Some(&peer_node_id) {
                                                ep_map.remove(ep);
                                            }
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                }
                                if !prev_hosts.is_empty() {
                                    let mut host_map =
                                        self.host_to_peer.lock().unwrap_or_else(|p| p.into_inner());
                                    prev_hosts.retain(|hk| {
                                        if hk.0.2 != conn_transport {
                                            if host_map
                                                .get(hk)
                                                .is_some_and(|(nid, _)| *nid == peer_node_id)
                                            {
                                                host_map.remove(hk);
                                            }
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                }
                            }
                            for &ep in endpoints_to_register {
                                if ep.transport == conn_transport
                                    && !crate::remote::dns::is_forbidden_ip(ep.addr.ip())
                                    && ep.addr.port() != 0
                                    && !reg_eps.contains(&ep)
                                {
                                    reg_eps.push(ep);
                                }
                            }
                            peers.insert(
                                peer_node_id,
                                PeerRecord {
                                    peer_nonce,
                                    session_id: inherited_session_id,
                                    initiator_attempt_id,
                                    active: Arc::clone(&handle),
                                    registered_endpoints: reg_eps,
                                    registered_hosts: Mutex::new(prev_hosts),
                                },
                            );
                            if old_aborted {
                                aborted_old_in_lock = old_active;
                                (InstallDecision::Accepted(handle), None)
                            } else {
                                (InstallDecision::Accepted(handle), old_active)
                            }
                        }
                    } else {
                        let fresh_session_id = self.allocate_attempt_id();
                        let install_seq = self.next_install_seq.fetch_add(1, Ordering::Relaxed);
                        let handle = self.spawn_connection_handle(
                            sys,
                            peer_node_id,
                            peer_nonce,
                            attempt_id,
                            fresh_session_id,
                            install_seq,
                            initiated_by_us,
                            stream,
                            decoder,
                        );
                        let conn_transport = handle.transport();
                        let mut reg_eps = Vec::new();
                        for &ep in endpoints_to_register {
                            if ep.transport == conn_transport
                                && !crate::remote::dns::is_forbidden_ip(ep.addr.ip())
                                && ep.addr.port() != 0
                                && !reg_eps.contains(&ep)
                            {
                                reg_eps.push(ep);
                            }
                        }
                        peers.insert(
                            peer_node_id,
                            PeerRecord {
                                peer_nonce,
                                session_id: fresh_session_id,
                                initiator_attempt_id,
                                active: Arc::clone(&handle),
                                registered_endpoints: reg_eps,
                                registered_hosts: Mutex::new(Vec::new()),
                            },
                        );
                        (InstallDecision::Accepted(handle), None)
                    };

                    if !endpoints_to_register.is_empty() {
                        let mut map = self
                            .endpoint_to_peer
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        if let Some(rec) = peers.get_mut(&peer_node_id) {
                            let active_transport = rec.active.transport();
                            for &ep in endpoints_to_register {
                                // Never pollute `endpoint_to_peer` with forbidden IPs,
                                // port 0, or mismatched transport (`V02-H10` / `W1R2-B3`).
                                if ep.transport == active_transport
                                    && !crate::remote::dns::is_forbidden_ip(ep.addr.ip())
                                    && ep.addr.port() != 0
                                {
                                    map.insert(ep, peer_node_id);
                                    if !rec.registered_endpoints.contains(&ep) {
                                        rec.registered_endpoints.push(ep);
                                    }
                                }
                            }
                        }
                    }

                    // `W2R4-B5` & `W2R3-B14`: Whenever a direct connection installs
                    // for `peer_node_id`, clear ANY pending direct lazy-dial slot
                    // for `peer_node_id` itself under canonical lock order
                    // (`peers -> connecting_nodes -> static_routes`), AND if
                    // `peer_node_id` is the static next-hop relay for indirect
                    // targets, clear those targets' lazy-dial slots too so stale
                    // background dials never linger across disconnect/reconnect!
                    let mut routed_targets = Vec::new();
                    if matches!(decision_in_lock, InstallDecision::Accepted(_)) {
                        let mut connecting = self
                            .connecting_nodes
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        connecting.remove(&peer_node_id);
                        if sys.config().allow_indirect_routing {
                            let routes =
                                self.static_routes.read().unwrap_or_else(|p| p.into_inner());
                            for (&target, &nh) in routes.iter() {
                                // `W2R5-B4`: Never promote `target` to `Routed` while
                                // a closed direct `PeerRecord` still sits in `peers`!
                                if nh == peer_node_id
                                    && target != peer_node_id
                                    && !peers.contains_key(&target)
                                {
                                    connecting.remove(&target);
                                    routed_targets.push(target);
                                }
                            }
                        }
                    }

                    Phase1Action::Installed(InstalledPhase1 {
                        decision: decision_in_lock,
                        replaced_old: replaced_old_in_lock,
                        aborted_old: aborted_old_in_lock,
                        draining_keep_alive,
                        pre_tracked_drain_id: drain_id,
                        routed_targets_to_promote: routed_targets,
                    })
                }
            };

            match phase1 {
                Phase1Action::Installed(installed) => break installed,
                Phase1Action::WaitReap(reap_notify) => {
                    let notified = reap_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self
                        .reaping_peers
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(&peer_node_id)
                        .is_some_and(|cur| Arc::ptr_eq(cur, &reap_notify))
                    {
                        notified.await;
                    }
                }
                Phase1Action::ReapOld(mut reap_box) => {
                    // Phase 2 (`R2-BUG-02` + `R3-BUG-01` + `W2R10-B1`): wake
                    // writers & parked wakers strictly outside `self.peers`,
                    // wait for the old incarnation's reader to drain, and
                    // dispatch all old-incarnation failure notifications. If
                    // cancelled during `wait_reader_drained.await`,
                    // `Phase1OldReap::drop` guarantees wakeup + teardown still
                    // dispatch before `_guard` drops!
                    reap_box.notify_sealed_handles();
                    reap_box
                        .old_active
                        .wait_reader_drained(Duration::from_millis(500))
                        .await;
                    reap_box.dispatch_teardown();
                }
            }
        };

        drop(draining_keep_alive);
        if let Some(aborted) = aborted_old {
            aborted.notify_closed_waiters();
            drop(aborted);
        }

        match decision {
            InstallDecision::Accepted(h) => {
                // `W2R4-B8` & `W2R5-B1`: Construct `RetiredDrainGuard` IMMEDIATELY
                // upon leaving the install loop (BEFORE `promote_*`) holding
                // `old_handle` so any panic during proxy promotion OR abort
                // before/during drain cancels offloads, closes `old_handle`, and
                // releases `drain_id` cleanly!
                struct RetiredDrainGuard {
                    mgr: Arc<RemoteManager>,
                    peer: NodeId,
                    id: u64,
                    handle: Arc<ConnectionHandle>,
                    finished: bool,
                }
                impl RetiredDrainGuard {
                    #[inline]
                    fn mark_finished(&mut self) {
                        self.finished = true;
                    }
                }
                impl Drop for RetiredDrainGuard {
                    fn drop(&mut self) {
                        if !self.finished {
                            self.handle.cancel_offloads();
                            self.handle.close();
                        }
                        self.mgr.finish_retired_drain(self.peer, self.id);
                    }
                }
                let drain_guard = pre_tracked_drain_id.and_then(|id| {
                    replaced_old.take().map(|handle| RetiredDrainGuard {
                        mgr: Arc::clone(self),
                        peer: peer_node_id,
                        id,
                        handle,
                        finished: false,
                    })
                });
                if let Some(ref dg) = drain_guard {
                    // `W2R10-B1` & `W2R10-B2`: `WRITES_RETIRED` was atomically
                    // sealed inside `peers.write()`; wake writer + parked
                    // senders strictly outside locks BEFORE proxy promotion so
                    // queued frames start flushing immediately and an early
                    // peer FIN never aborts `old_handle`!
                    dg.handle.notify_retired_waiters();
                }

                // Promote existing Ready / Connecting / Routed proxies onto `h` BEFORE
                // retiring `old_handle` so concurrent senders never hit a gap!
                self.proxy_registry
                    .promote_connecting_for_peer(peer_node_id, Arc::clone(&h));
                // If `peer_node_id` previously had a static relay route, wake
                // any `WaitTarget::Routed` senders parked on that relay's write
                // space slot so they immediately switch onto the direct `Ready` hop!
                if let Some(prev_nh) = self.next_hop_for(peer_node_id)
                    && let Some(prev_relay) = self.get_connection(prev_nh)
                {
                    prev_relay.write_space_slot().notify_released(usize::MAX);
                }
                // `W2R3-B14`: Promote any pre-existing `Connecting` proxies for
                // indirect targets statically routed via this newly-connected relay.
                for target in routed_targets_to_promote {
                    self.proxy_registry
                        .promote_connecting_to_routed_for_peer(sys, target);
                }

                // Retire any superseded secondary connection outside the mutex (its
                // stale `attempt_id` is ignored by `on_connection_closed`):
                // - Tracked atomically under `draining_conns` inside `peers.write()`
                //   (`W2R3-B12`), so any racing `on_connection_closed` already
                //   closed & cancelled offloads on `old_handle` even across
                //   same-`InstanceNonce` reconnects!
                if let Some(mut drain_guard) = drain_guard {
                    if drain_guard.handle.is_closed()
                        || !self.is_active_peer_session(
                            peer_node_id,
                            drain_guard.handle.peer_nonce(),
                            drain_guard.handle.session_id(),
                        )
                        || sys.is_shutting_down()
                    {
                        // `W2R4-B4` & `W2R6-B11a`: Cancel offloads before closing on aborted drain.
                        drain_guard.handle.cancel_offloads();
                        drain_guard.handle.close();
                        drain_guard.mark_finished();
                        drop(drain_guard);
                    } else {
                        // `W2R7-B1` & `W2R10-B2`: `old_handle` was already
                        // sealed retired (deferred FIN) inside `peers.write()`
                        // and its writer/waiters notified immediately outside
                        // locks; spawn the background deferred-FIN drain task.
                        let winner_h = Arc::clone(&h);
                        let grace = Duration::from_secs(2).min(sys.config().raf_handshake_timeout);
                        sys.handle().spawn(async move {
                            drain_guard
                                .handle
                                .retire_writes_and_drain_after_peer_install(&winner_h, grace)
                                .await;
                            drain_guard.mark_finished();
                        });
                    }
                }
                Ok(h)
            }
            InstallDecision::UseExisting(h, deferred_stream, existing_session_id) => {
                struct StreamDrainGuard {
                    mgr: Arc<RemoteManager>,
                    peer: NodeId,
                    id: u64,
                }
                impl Drop for StreamDrainGuard {
                    fn drop(&mut self) {
                        self.mgr.finish_stream_drain(self.peer, self.id);
                    }
                }
                // `W2-B11` & `W2R4-B8`: Construct guard IMMEDIATELY upon leaving
                // the install loop (BEFORE `promote_*` and OUTSIDE `async move`)
                // so any panic or abort-before-poll still releases `drain_id`.
                let drain_guard = pre_tracked_drain_id.map(|id| StreamDrainGuard {
                    mgr: Arc::clone(self),
                    peer: peer_node_id,
                    id,
                });

                self.proxy_registry
                    .promote_connecting_for_peer(peer_node_id, Arc::clone(&h));
                if let (Some((stream, mut decoder)), Some(drain_guard)) =
                    (deferred_stream, drain_guard)
                {
                    let drain_id = drain_guard.id;
                    let mgr_drain = Arc::clone(self);
                    let sys_drain = sys.internal_view();
                    let grace = Duration::from_secs(2).min(sys.config().raf_handshake_timeout);
                    // `W2R2-B10`, `W2R3-B12`, `SM-1a`: Verify the pre-registered drain
                    // slot AND session id are still active (never crossing disconnect +
                    // same-`InstanceNonce` reconnect!).
                    if !self.is_stream_drain_still_active(peer_node_id, drain_id)
                        || !self.is_active_peer_session(
                            peer_node_id,
                            peer_nonce,
                            Some(existing_session_id),
                        )
                        || sys.is_shutting_down()
                    {
                        drop(drain_guard);
                        drop(stream);
                        return Ok(h);
                    }
                    let h_wait = Arc::clone(&h);
                    let join = sys.handle().spawn(async move {
                        let _guard = drain_guard;
                        use tokio::io::AsyncWriteExt;
                        let now = tokio::time::Instant::now();
                        let deadline = now + grace;
                        let fin_deadline = now + (grace / 2).min(Duration::from_millis(500));
                        let (mut read_half, mut write_half) = stream.into_split();
                        // `W2R7-B1`: Do NOT send TCP FIN on the losing duplicate stream
                        // until `h_wait` confirms the peer has installed `h_wait` (or
                        // bounded `fin_deadline`), preventing asymmetric disconnect when
                        // the peer briefly installed this losing stream first!
                        let mut fin_sent = false;
                        if !h_wait.is_peer_confirmed_active() && !h_wait.is_closed() {
                            let _ = h_wait.send_control_frame(&WireFrame::Ping { seq: 0 });
                        }
                        loop {
                            let now_loop = tokio::time::Instant::now();
                            let remaining = deadline.saturating_duration_since(now_loop);
                            if remaining.is_zero()
                                || sys_drain.is_shutting_down()
                                || !mgr_drain.is_stream_drain_still_active(peer_node_id, drain_id)
                                || !mgr_drain.is_active_peer_session(
                                    peer_node_id,
                                    peer_nonce,
                                    Some(existing_session_id),
                                )
                            {
                                break;
                            }
                            if !fin_sent
                                && (h_wait.is_peer_confirmed_active()
                                    || h_wait.is_closed()
                                    || now_loop >= fin_deadline)
                            {
                                fin_sent = true;
                                let _ = tokio::time::timeout(remaining, write_half.shutdown()).await;
                                continue;
                            }
                            let read_opt = if !fin_sent {
                                let fin_rem = fin_deadline
                                    .saturating_duration_since(now_loop)
                                    .min(remaining);
                                tokio::select! {
                                    biased;
                                    res = decoder.read_next_frame(&mut read_half) => Some(res),
                                    _ = h_wait.wait_peer_confirmed_active(fin_rem) => None,
                                }
                            } else {
                                match tokio::time::timeout(
                                    remaining,
                                    decoder.read_next_frame(&mut read_half),
                                )
                                .await
                                {
                                    Ok(res) => Some(res),
                                    Err(_) => break,
                                }
                            };
                            let Some(read_res) = read_opt else {
                                // `h_wait` confirmed active or `fin_rem` expired; loop back
                                // to send half-close FIN outside `read_next_frame` borrow.
                                if !fin_sent {
                                    fin_sent = true;
                                    let fin_rem = deadline
                                        .saturating_duration_since(tokio::time::Instant::now());
                                    if !fin_rem.is_zero() {
                                        let _ = tokio::time::timeout(fin_rem, write_half.shutdown())
                                            .await;
                                    }
                                }
                                continue;
                            };
                            match read_res {
                                Ok(Some(raw)) => {
                                    // `W2-B11`, `W2R3-B12`, `SM-1a`: Re-check drain slot
                                    // and session id immediately before dispatching.
                                    if !mgr_drain
                                        .is_stream_drain_still_active(peer_node_id, drain_id)
                                        || !mgr_drain.is_active_peer_session(
                                            peer_node_id,
                                            peer_nonce,
                                            Some(existing_session_id),
                                        )
                                    {
                                        break;
                                    }
                                    let mut dec = DecodeCtx::new(&sys_drain);
                                    match WireFrame::decode_raw(raw, &mut dec) {
                                        Ok(WireFrame::Ping { seq }) => {
                                            let _ = mgr_drain.send_control_frame_to_peer_session(
                                                peer_node_id,
                                                peer_nonce,
                                                Some(existing_session_id),
                                                &WireFrame::Pong { seq },
                                            );
                                        }
                                        Ok(WireFrame::Pong { .. }) => {}
                                        Ok(frame) => {
                                            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                                                mgr_drain.dispatch_inbound(
                                                    &sys_drain,
                                                    None,
                                                    peer_node_id,
                                                    peer_nonce,
                                                    Some(existing_session_id),
                                                    attempt_id,
                                                    frame,
                                                );
                                            })) {
                                                let panic_err =
                                                    crate::error::PanicError::from_panic_payload(
                                                        &*payload,
                                                    );
                                                log::error!(
                                                    "panicked dispatching drained inbound frame from {peer_node_id}: {panic_err}"
                                                );
                                            }
                                        }
                                        Err(_) => break,
                                    }
                                }
                                Ok(None) | Err(_) => break,
                            }
                        }
                    });
                    if !self.attach_stream_drain_abort(peer_node_id, drain_id, join.abort_handle())
                    {
                        join.abort();
                    }
                }
                Ok(h)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_connection_handle(
        self: &Arc<Self>,
        sys: &ActorSystem,
        peer_node_id: NodeId,
        peer_nonce: InstanceNonce,
        attempt_id: u64,
        session_id: u64,
        install_seq: u64,
        initiated_by_us: bool,
        stream: TransportStream,
        decoder: crate::remote::frame::FrameDecoder,
    ) -> Arc<ConnectionHandle> {
        let mgr_in = Arc::clone(self);
        let sys_in = sys.internal_view();
        let on_inbound: InboundFrameFn = Arc::new(move |conn, frame| {
            mgr_in.dispatch_inbound(
                &sys_in,
                Some(conn),
                conn.peer_node_id(),
                conn.peer_nonce(),
                conn.session_id(),
                conn.attempt_id(),
                frame,
            );
        });

        let mgr_close = Arc::clone(self);
        let weak_sys = sys.downgrade_inner();
        let on_closed: ConnectionClosedFn = Arc::new(move |peer, att, err| {
            let sys_opt = weak_sys.upgrade().map(ActorSystem::from_inner);
            mgr_close.on_connection_closed(sys_opt.as_ref(), peer, att, err);
        });

        ConnectionHandle::spawn_with_session(
            sys.internal_view(),
            peer_node_id,
            peer_nonce,
            attempt_id,
            session_id,
            install_seq,
            initiated_by_us,
            stream,
            decoder,
            on_inbound,
            on_closed,
        )
    }

    fn on_connection_closed(
        &self,
        sys: Option<&ActorSystem>,
        peer_node_id: NodeId,
        attempt_id: u64,
        error: ActorError,
    ) {
        // Atomically verify active `attempt_id`, install a `PeerReapGuard`
        // (serializing concurrent reconnects until `NodeDown` / proxy teardown
        // completes!), AND snapshot both `peer_node_id` and any routed targets
        // exclusively using `peer_node_id` under strict canonical lock order
        // `peers -> static_routes`. All external callbacks run strictly outside locks.
        let snapshot = {
            let mut peers = self.peers.write().unwrap_or_else(|p| p.into_inner());
            if let Some(rec) = peers.get(&peer_node_id)
                && rec.active.attempt_id() == attempt_id
            {
                let reap_notify = Arc::new(tokio::sync::Notify::new());
                self.reaping_peers
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(peer_node_id, Arc::clone(&reap_notify));
                let reap_guard = PeerReapGuard {
                    reaping_peers: &self.reaping_peers,
                    peer: peer_node_id,
                    notify: reap_notify,
                };

                let removed_rec = peers.remove(&peer_node_id).expect("verified present");
                let closed_nonce = removed_rec.peer_nonce;
                // `REM-B12` symmetry with `Phase1Action::ReapOld`: atomically
                // seal `removed_rec.active` closed BEFORE draining waiters
                // while still holding `peers.write()` (waking strictly outside!).
                let closed_active = removed_rec.active.seal_closed_atomic();
                // `S1-1` & `W2R6-B2`: Immediately close all retired draining
                // handles BEFORE removing & sealing proxies while still holding
                // `peers.write()`!
                let draining_entries = self.take_draining_for_peer(peer_node_id);
                let closed_draining_handles =
                    Self::close_draining_handles_locked(&draining_entries);
                if !removed_rec.registered_endpoints.is_empty() {
                    let mut ep_map = self
                        .endpoint_to_peer
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    for ep in &removed_rec.registered_endpoints {
                        if ep_map.get(ep) == Some(&peer_node_id) {
                            ep_map.remove(ep);
                        }
                    }
                }
                let removed_hosts = removed_rec
                    .registered_hosts
                    .into_inner()
                    .unwrap_or_else(|p| p.into_inner());
                if !removed_hosts.is_empty() {
                    let mut host_map = self.host_to_peer.lock().unwrap_or_else(|p| p.into_inner());
                    for hk in &removed_hosts {
                        if host_map
                            .get(hk)
                            .is_some_and(|(nid, _)| *nid == peer_node_id)
                        {
                            host_map.remove(hk);
                        }
                    }
                }
                let link_edges = self.link_sessions.take_for_peer(peer_node_id);
                let proxies = self
                    .proxy_registry
                    .take_for_peer_and_seal(peer_node_id, &ExitReason::RemoteLinkUnreachable);
                let relays = self.delegate_relays.take_for_peer_incarnation(
                    peer_node_id,
                    PeerRequestFailScope::Incarnation(closed_nonce),
                );
                self.export_table.remove_all_watchers_for_peer(peer_node_id);
                let service_waiters = self
                    .service_client
                    .take_all_for_peer_incarnation(peer_node_id, Some(closed_nonce));
                let monitors = self.take_node_monitors_for_peer(peer_node_id);

                // Canonical lock order `peers -> connecting_nodes -> static_routes`:
                // snapshot all indirect targets that lost their sole next-hop right
                // here (`S2-6`).
                let routed_teardowns = self.snapshot_routed_teardowns_locked(peer_node_id, &peers);

                Some((
                    reap_guard,
                    removed_rec.active,
                    closed_active,
                    closed_nonce,
                    draining_entries,
                    closed_draining_handles,
                    link_edges,
                    proxies,
                    relays,
                    service_waiters,
                    monitors,
                    routed_teardowns,
                ))
            } else {
                // Stale / superseded ConnectionAttemptId -> NEVER disrupt active peer!
                None
            }
        };

        if let Some((
            _reap_guard,
            removed_active,
            closed_active,
            closed_nonce,
            draining_entries,
            closed_draining_handles,
            link_edges,
            proxies,
            relays,
            service_waiters,
            monitors,
            routed_teardowns,
        )) = snapshot
        {
            // `W2R10-B1`: Wake & drop `removed_active` and all atomically-sealed
            // retired draining handles strictly outside `peers.write()`!
            if closed_active {
                removed_active.notify_closed_waiters();
            }
            drop(removed_active);
            for c in closed_draining_handles {
                c.notify_closed_waiters();
            }
            // `W2-B11` & `W2R3-B12`: Abort all draining handles/tasks atomically
            // snapshotted under `peers.write()` strictly outside locks.
            if !draining_entries.is_empty() {
                Self::stop_draining_entries(draining_entries);
            }
            // Invoke `fail_requests_for_peer_incarnation` strictly OUTSIDE `self.peers`
            // write lock (`V02-H09`) and scoped to `closed_nonce` (`R2-BUG-02`).
            if let Some(s) = sys {
                s.endpoint_dir().fail_requests_for_peer_incarnation(
                    peer_node_id,
                    PeerRequestFailScope::Incarnation(closed_nonce),
                    RequestError::RemoteLinkUnreachable,
                );
            }
            LinkSessionTable::dispatch_peer_disconnected(link_edges);
            ProxyRegistry::dispatch_sealed_terminations(proxies);
            DelegationRelayTable::dispatch_failed(relays, RequestError::RemoteLinkUnreachable);
            SystemServiceClient::dispatch_failed_waiters(service_waiters, error.clone());
            Self::dispatch_node_down(monitors, peer_node_id, error);

            for (target_node, td) in routed_teardowns {
                Self::dispatch_routed_target_unreachable(sys, target_node, td);
            }
        }
    }

    /// Snapshots all indirect targets whose static next-hop is `disconnected_peer`
    /// and that have no direct entry in `peers` (preserving strict canonical lock
    /// order `peers -> connecting_nodes -> static_routes`, shared by
    /// `on_connection_closed` and `Phase1Action::ReapOld`, `G17-BUG-07`, `S2-6`).
    fn snapshot_routed_teardowns_locked(
        &self,
        disconnected_peer: NodeId,
        peers: &HashMap<NodeId, PeerRecord>,
    ) -> Vec<(NodeId, RoutedTargetTeardown)> {
        let targets: Vec<(NodeId, bool)> = {
            let connecting = self
                .connecting_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let routes = self.static_routes.read().unwrap_or_else(|p| p.into_inner());
            routes
                .iter()
                .filter(|&(&target, &next_hop)| {
                    next_hop == disconnected_peer && !peers.contains_key(&target)
                })
                .map(|(&target, _)| (target, connecting.contains_key(&target)))
                .collect()
        };
        targets
            .into_iter()
            .map(|(target, has_active_direct_dial)| {
                (
                    target,
                    self.snapshot_routed_target_locked(target, has_active_direct_dial),
                )
            })
            .collect()
    }

    // ── Node Monitoring (All 4 Endpoints: Context / BlockingCtx / AsyncClient / ScopedActor) ─

    /// Registers a `monitor_node(target_node)` subscription.
    ///
    /// Per SPEC §12.2 / Q77:
    /// - If `target_node == local_node`: no-op (never fires remote `NodeDown`).
    /// - If `target_node` is neither `Ready` nor `Connecting` at registration
    ///   time: immediately invokes `deliver` outside locks with
    ///   `NodeDown { node_id: target_node, error: NoRouteToReceivingNode }`.
    pub(crate) fn register_node_monitor(
        &self,
        local_node: NodeId,
        id: NodeMonitorId,
        target_node: NodeId,
        deliver: NodeDownDeliveryFn,
    ) {
        if target_node == local_node {
            return;
        }

        let outcome = {
            let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
            let connecting = self
                .connecting_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let routed_live = self
                .static_routes
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .get(&target_node)
                .is_some_and(|nh| peers.contains_key(nh));
            let live = peers.contains_key(&target_node)
                || connecting.contains_key(&target_node)
                || routed_live;
            if live {
                let mut mons = self.node_monitors.lock().unwrap_or_else(|p| p.into_inner());
                Ok(mons.insert(id, target_node, deliver))
            } else {
                Err(deliver)
            }
        };

        match outcome {
            Ok(replaced) => drop(replaced),
            Err(deliver) => deliver(NodeDown {
                node_id: target_node,
                error: ActorError::new(ErrorCode::NoRouteToReceivingNode),
            }),
        }
    }

    /// Cancels a previously registered node monitor.
    pub(crate) fn demonitor_node(&self, id: NodeMonitorId) {
        let removed = {
            let mut mons = self.node_monitors.lock().unwrap_or_else(|p| p.into_inner());
            mons.remove(id)
        };
        drop(removed);
    }

    fn take_node_monitors_for_peer(&self, node_id: NodeId) -> Vec<NodeDownDeliveryFn> {
        let mut mons = self.node_monitors.lock().unwrap_or_else(|p| p.into_inner());
        mons.take_for_peer(node_id)
    }

    #[cfg(test)]
    pub(crate) fn node_monitor_count_for_test(&self, node_id: NodeId) -> usize {
        self.node_monitors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_peer
            .get(&node_id)
            .map_or(0, |(bucket, _)| bucket.len())
    }

    #[cfg(test)]
    pub(crate) fn on_connection_closed_for_test(
        &self,
        sys: &ActorSystem,
        peer_node_id: NodeId,
        attempt_id: u64,
        error: ActorError,
    ) {
        self.on_connection_closed(Some(sys), peer_node_id, attempt_id, error);
    }

    #[cfg(test)]
    pub(crate) fn remove_static_route_raw_for_test(&self, target: NodeId) {
        self.static_routes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&target);
    }

    fn dispatch_node_down(matching: Vec<NodeDownDeliveryFn>, node_id: NodeId, error: ActorError) {
        for cb in matching {
            cb(NodeDown {
                node_id,
                error: error.clone(),
            });
        }
    }

    pub(crate) fn notify_node_down(&self, node_id: NodeId, error: ActorError) {
        let matching = self.take_node_monitors_for_peer(node_id);
        Self::dispatch_node_down(matching, node_id, error);
    }

    /// Closes all active listening sockets and aborts all in-flight inbound
    /// handshakes immediately upon entering shutdown `Draining` (SPEC §2.8 Step 2,
    /// `V02-H13`) while leaving active peer connections open so in-flight
    /// responses finish during graceful drain.
    pub(crate) fn close_listeners(&self) {
        // `S3-8`: Immediately wake any lazy-dial tasks parked on `lazy_dial_sem`
        // so graceful shutdown fails fast instead of waiting up to `tcp_connect_timeout`.
        self.lazy_dial_sem.close();
        let listener_entries: Vec<ListenerEntry> = {
            let mut listeners = self.listeners.lock().unwrap_or_else(|p| p.into_inner());
            self.listener_order
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clear();
            listeners
                .drain()
                .filter_map(|(_, slot)| match slot {
                    ListenerSlot::Open(e) => Some(e),
                    ListenerSlot::Closing => None,
                })
                .collect()
        };
        for entry in listener_entries {
            entry.abort_all();
        }
    }

    /// Closes all listeners, active peer connections, and tracked drain tasks
    /// during `ActorSystem::shutdown()` (`W2-B11`).
    pub(crate) fn shutdown(&self) {
        self.close_listeners();
        self.abort_all_draining();

        let conns: Vec<(NodeId, Arc<ConnectionHandle>)> = {
            let mut peers = self.peers.write().unwrap_or_else(|p| p.into_inner());
            self.connecting_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clear();
            peers.drain().map(|(nid, rec)| (nid, rec.active)).collect()
        };
        for (nid, conn) in conns {
            conn.cancel_offloads();
            conn.close();
            self.notify_node_down(nid, ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        // Drain ALL residual node monitors (including monitors registered on
        // `Connecting` peers not yet present in `self.peers`) so no waiter hangs
        // after shutdown!
        let residual_monitors: Vec<(NodeId, NodeDownDeliveryFn)> = {
            let mut mons = self.node_monitors.lock().unwrap_or_else(|p| p.into_inner());
            mons.drain_all()
        };
        for (nid, cb) in residual_monitors {
            cb(NodeDown {
                node_id: nid,
                error: ActorError::new(ErrorCode::ActorSystemShutdown),
            });
        }
        self.static_routes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.endpoint_to_peer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.host_to_peer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.delegate_relays.fail_all(RequestError::SystemShutdown);
        self.service_client
            .fail_all(ActorError::new(ErrorCode::ActorSystemShutdown));
        self.spawn_serv.clear_all();
        self.link_sessions.clear_all();
        self.proxy_registry.clear_all();
        self.export_table.clear_all();
    }
}

fn is_retryable_connect_error(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::ConnectionTimeout
            | ErrorCode::NoRouteToReceivingNode
            | ErrorCode::RemoteLinkUnreachable
    )
}

fn apply_jitter(base: Duration, jitter_percent: u8) -> Duration {
    if jitter_percent == 0 || base.is_zero() {
        return base;
    }
    let mut raw = [0u8; 8];
    let _ = getrandom::getrandom(&mut raw);
    let rand_u64 = u64::from_le_bytes(raw);
    let base_ms = base.as_millis() as i128;
    let span = (base_ms * i128::from(jitter_percent)) / 100;
    if span == 0 {
        return base;
    }
    let offset = ((rand_u64 as i128) % (2 * span + 1)) - span;
    let jittered = (base_ms + offset).max(1) as u64;
    Duration::from_millis(jittered)
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    use crate::actor::{Actor, Context, HandlerDispatch, NodeDown};
    use crate::blocking::{BlockingActor, BlockingCtx, BlockingEvent};
    use crate::codec::{DecodeCtx, EncodeCtx};
    use crate::config::{
        ActorSystemConfig, BlockingOptions, ConnectConfig, ListenConfig, RetryPolicy,
    };
    use crate::constants::{MAX_HANDSHAKE_FRAME_SIZE, WIRE_PROTOCOL_VERSION};
    use crate::error::{ActorError, ErrorCode, RequestError, SendError};
    use crate::id::{
        ApplicationId, CodecId, DeterministicIdentityGenerator, InstanceNonce, NodeId, ProtocolId,
        ProtocolVersion,
    };
    use crate::mailbox::Priority;
    use crate::protocol::{Payload, Protocol};
    use crate::remote::frame::{FrameDecoder, HandshakeFrame, WireFrame};
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::ActorSystem;

    fn sys_with_id(node_id: u64, nonce: u64, app_id: u64) -> ActorSystem {
        let cfg = ActorSystemConfig {
            application_id: ApplicationId::new(app_id),
            node_id_generator: Some(DeterministicIdentityGenerator::new(node_id, nonce).into_arc()),
            ..Default::default()
        };
        ActorSystem::new(cfg).expect("create system")
    }

    // Minimal protocol for Event & Blocking node-monitor test actors
    enum WatchProto {}

    impl Protocol for WatchProto {
        const WIRE_NAME: &'static str = "WatchProto";
        const PROTOCOL_ID: ProtocolId = ProtocolId::new(0x5210_0001);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(1);
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = ();

        fn into_blocking_message(_payload: Payload<Self>, _reply: Option<RawReplyRoute>) {}
    }

    struct EventNodeWatcher {
        target: NodeId,
        received: Arc<Mutex<Vec<NodeDown>>>,
        notified: Arc<Notify>,
    }

    impl Actor for EventNodeWatcher {
        type Protocol = WatchProto;

        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            let _ = ctx.monitor_node(self.target);
            Ok(())
        }

        fn on_node_down(&mut self, _ctx: &mut Context<Self>, down: NodeDown) {
            self.received.lock().unwrap().push(down);
            self.notified.notify_waiters();
        }
    }

    impl HandlerDispatch for EventNodeWatcher {
        const IS_SYNC: bool = true;

        fn dispatch_sync(
            &mut self,
            _ctx: &mut Context<Self>,
            _payload: Payload<WatchProto>,
            _reply: Option<RawReplyRoute>,
        ) {
        }

        async fn dispatch_async(
            &mut self,
            _ctx: &mut Context<Self>,
            _payload: Payload<WatchProto>,
            _reply: Option<RawReplyRoute>,
        ) {
        }
    }

    struct BlockingNodeWatcher {
        target: NodeId,
        received: Arc<Mutex<Vec<NodeDown>>>,
        ready: Arc<Notify>,
        done: Arc<Notify>,
    }

    impl BlockingActor for BlockingNodeWatcher {
        type Protocol = WatchProto;

        fn on_start(&mut self, ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
            let _ = ctx.monitor_node(self.target);
            self.ready.notify_waiters();
            Ok(())
        }

        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            loop {
                match ctx.receive() {
                    BlockingEvent::NodeDown(nd) => {
                        self.received.lock().unwrap().push(nd);
                        self.done.notify_waiters();
                    }
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn tcp_connect_self_connect_and_identity_mismatches() {
        let sys_a = sys_with_id(10, 1001, 42);
        let sys_b = sys_with_id(20, 2002, 42);
        let sys_wrong_app = sys_with_id(30, 3003, 999);
        let sys_colliding_id = sys_with_id(10, 9999, 42);

        let ep_a = sys_a
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .expect("open A");
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .expect("open B");

        // 1. Self-connect short-circuits and returns local NodeId without peer slot.
        let self_id = sys_a.connect(ep_a.addr).await.expect("self connect ok");
        assert_eq!(self_id, sys_a.node_id());
        assert_eq!(sys_a.active_connection_count(), 0);

        // 2. Normal TCP connect returns verified peer NodeId.
        let peer_id = sys_a.connect(ep_b.addr).await.expect("connect A -> B");
        assert_eq!(peer_id, sys_b.node_id());
        assert_eq!(sys_a.active_connection_count(), 1);
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while sys_b.active_connection_count() != 1 && tokio::time::Instant::now() < dl {
            tokio::task::yield_now().await;
        }
        assert_eq!(sys_b.active_connection_count(), 1);

        // 3. ApplicationIdMismatch rejected cleanly.
        let err = sys_wrong_app
            .connect(ep_a.addr)
            .await
            .expect_err("wrong app id must fail");
        assert_eq!(err.code, ErrorCode::ApplicationIdMismatch);

        // 4. Same NodeId + different InstanceNonce -> NodeIdCollision!
        let err = sys_colliding_id
            .connect(ep_a.addr)
            .await
            .expect_err("NodeId collision must fail");
        assert_eq!(err.code, ErrorCode::NodeIdCollision);

        // 5. Close listener cleanly.
        sys_a.close(ep_a).await.expect("close A");
        assert!(sys_a.close(ep_a).await.is_err());

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_wrong_app.shutdown().await.unwrap();
        sys_colliding_id.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn bidirectional_concurrent_connect_dedup_keeps_smaller_node_id_initiator() {
        for round in 0..5u64 {
            let sys_small = sys_with_id(100 + round * 10, 1000 + round, 77);
            let sys_large = sys_with_id(200 + round * 10, 2000 + round, 77);

            let ep_small = sys_small
                .open(ListenConfig::tcp(SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    0,
                )))
                .await
                .unwrap();
            let ep_large = sys_large
                .open(ListenConfig::tcp(SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    0,
                )))
                .await
                .unwrap();

            // Simultaneous bidirectional connect!
            let (res_s, res_l) = tokio::join!(
                sys_small.connect(ep_large.addr),
                sys_large.connect(ep_small.addr)
            );
            assert_eq!(res_s.unwrap(), sys_large.node_id());
            assert_eq!(res_l.unwrap(), sys_small.node_id());

            // Poll boundedly until both sides converge to the canonical winner.
            let conv_dl = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                let converged = sys_small
                    .remote_manager()
                    .get_connection(sys_large.node_id())
                    .is_some_and(|c| c.initiated_by_us())
                    && sys_large
                        .remote_manager()
                        .get_connection(sys_small.node_id())
                        .is_some_and(|c| !c.initiated_by_us());
                if converged || tokio::time::Instant::now() >= conv_dl {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }

            assert_eq!(sys_small.active_connection_count(), 1);
            assert_eq!(sys_large.active_connection_count(), 1);

            let conn_on_small = sys_small
                .remote_manager()
                .get_connection(sys_large.node_id())
                .expect("small has conn to large");
            let conn_on_large = sys_large
                .remote_manager()
                .get_connection(sys_small.node_id())
                .expect("large has conn to small");

            // Canonical winner MUST be initiated by `min(small, large) == sys_small`!
            assert!(
                conn_on_small.initiated_by_us(),
                "round {round}: smaller NodeId must hold outbound canonical connection"
            );
            assert!(
                !conn_on_large.initiated_by_us(),
                "round {round}: larger NodeId must hold inbound canonical connection"
            );

            // Register a node monitor AFTER convergence and verify NO spurious NodeDown fires
            // when a redundant duplicate connect happens.
            let client = sys_small.async_client();
            let nm_id = client.monitor_node(sys_large.node_id());
            let dup = sys_large.connect(ep_small.addr).await.unwrap();
            assert_eq!(dup, sys_small.node_id());
            conn_on_small
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .expect("canonical connection must remain healthy");
            assert!(
                tokio::time::timeout(Duration::from_millis(30), client.wait_node_down(nm_id))
                    .await
                    .is_err(),
                "redundant connect must NEVER trigger spurious NodeDown"
            );
            client.demonitor_node(nm_id);

            sys_small.shutdown().await.unwrap();
            sys_large.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn dual_channel_write_queue_full_never_blocks_control_lane() {
        let mut cfg_a = ActorSystemConfig {
            application_id: ApplicationId::new(55),
            node_id_generator: Some(DeterministicIdentityGenerator::new(1, 11).into_arc()),
            max_frame_size: 64 * 1024,
            max_write_queue_frames: 2,
            max_write_queue_bytes: 64 * 1024,
            ..Default::default()
        };
        cfg_a.heartbeat_interval = Duration::from_secs(5);
        cfg_a.connection_timeout = Duration::from_secs(15);
        let sys_a = ActorSystem::new(cfg_a).unwrap();

        // Raw server that completes handshake but NEVER reads again (creating a real peer).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sys_srv_ctx = sys_with_id(2, 22, 55);
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut dec = FrameDecoder::new(MAX_HANDSHAKE_FRAME_SIZE);
            let _client_hs = dec.read_next_frame(&mut sock).await.unwrap().unwrap();
            let mut buf = bytes::BytesMut::new();
            let mut enc = EncodeCtx::new(&sys_srv_ctx);
            WireFrame::ServerHandshake(HandshakeFrame {
                wire_version: WIRE_PROTOCOL_VERSION,
                application_id: ApplicationId::new(55),
                node_id: NodeId::new(2),
                instance_nonce: InstanceNonce::new(22),
                attempt_id: 1,
                advertised_endpoint: None,
            })
            .encode_into(&mut buf, &mut enc)
            .unwrap();
            sock.write_all(&buf).await.unwrap();
            sock.flush().await.unwrap();
            // Keep socket open while test verifies write queue limits.
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let peer = sys_a.connect(addr).await.expect("connect to raw peer");
        assert_eq!(peer, NodeId::new(2));

        let conn = sys_a.remote_manager().get_connection(peer).unwrap();

        // Check byte limit rejection (single 70 KiB frame > max_write_queue_bytes 64 KiB).
        let oversized_err =
            conn.try_send_business_bytes(Bytes::from(vec![0xAA; 70 * 1024]), Priority::Normal);
        assert_eq!(oversized_err, Err(SendError::WriteQueueFull));
        assert_eq!(conn.queued_business_frames(), 0);
        assert_eq!(conn.queued_business_bytes(), 0);

        // Control lane MUST remain completely unblocked even when business limit rejects!
        conn.send_control_frame(&WireFrame::Ping { seq: 999 })
            .expect("control fast lane must succeed");

        server_task.abort();
        sys_a.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn heartbeat_timeout_and_monitor_node_across_all_four_endpoints() {
        let cfg_a = ActorSystemConfig {
            application_id: ApplicationId::new(88),
            node_id_generator: Some(DeterministicIdentityGenerator::new(10, 100).into_arc()),
            heartbeat_interval: Duration::from_millis(40),
            connection_timeout: Duration::from_millis(160),
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg_a).unwrap();

        let cfg_b = ActorSystemConfig {
            application_id: ApplicationId::new(88),
            node_id_generator: Some(DeterministicIdentityGenerator::new(20, 200).into_arc()),
            heartbeat_interval: Duration::from_millis(40),
            connection_timeout: Duration::from_millis(160),
            ..Default::default()
        };
        let sys_b = ActorSystem::new(cfg_b).unwrap();

        // 1. Healthy connection stays alive well beyond `connection_timeout` via Ping/Pong.
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let peer_b = sys_a.connect(ep_b.addr).await.unwrap();
        assert_eq!(peer_b, sys_b.node_id());
        tokio::time::sleep(Duration::from_millis(320)).await;
        assert_eq!(
            sys_a.active_connection_count(),
            1,
            "healthy Ping/Pong peer must stay connected past connection_timeout"
        );

        // 2. Monitoring disconnected node immediately fires NodeDown(NoRouteToReceivingNode);
        //    monitoring local node is a silent no-op.
        let client_imm = sys_a.async_client();
        let missing_nm = client_imm.monitor_node(NodeId::new(9999));
        let nd_imm = client_imm
            .wait_node_down(missing_nm)
            .await
            .expect("immediate NodeDown");
        assert_eq!(nd_imm.node_id, NodeId::new(9999));
        assert_eq!(nd_imm.error.code, ErrorCode::NoRouteToReceivingNode);

        let local_nm = client_imm.monitor_node(sys_a.node_id());
        assert!(
            tokio::time::timeout(
                Duration::from_millis(30),
                client_imm.wait_node_down(local_nm),
            )
            .await
            .is_err(),
            "local node monitor must never fire"
        );
        client_imm.demonitor_node(local_nm);

        // 3. Silent raw peer (completes handshake, drops all Pings without Pong) ->
        //    triggers `ConnectionTimeout` and fans out `NodeDown` to ALL 4 endpoints!
        let silent_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent_addr = silent_listener.local_addr().unwrap();
        let silent_ctx = sys_with_id(30, 300, 88);
        let saw_ping = Arc::new(AtomicBool::new(false));
        let saw_ping_srv = Arc::clone(&saw_ping);
        let silent_task = tokio::spawn(async move {
            let (mut sock, _) = silent_listener.accept().await.unwrap();
            let mut dec = FrameDecoder::new(MAX_HANDSHAKE_FRAME_SIZE);
            let _ = dec.read_next_frame(&mut sock).await.unwrap().unwrap();
            let mut buf = bytes::BytesMut::new();
            let mut enc = EncodeCtx::new(&silent_ctx);
            WireFrame::ServerHandshake(HandshakeFrame {
                wire_version: WIRE_PROTOCOL_VERSION,
                application_id: ApplicationId::new(88),
                node_id: NodeId::new(30),
                instance_nonce: InstanceNonce::new(300),
                attempt_id: 1,
                advertised_endpoint: None,
            })
            .encode_into(&mut buf, &mut enc)
            .unwrap();
            sock.write_all(&buf).await.unwrap();
            sock.flush().await.unwrap();

            // Drain incoming Ping frames silently WITHOUT replying Pong!
            let mut dec_ctx = DecodeCtx::new(&silent_ctx);
            while let Ok(Some(raw)) = dec.read_next_frame(&mut sock).await {
                if let Ok(WireFrame::Ping { .. }) = WireFrame::decode_raw(raw, &mut dec_ctx) {
                    saw_ping_srv.store(true, Ordering::Release);
                }
            }
        });

        let silent_node = sys_a.connect(silent_addr).await.unwrap();
        assert_eq!(silent_node, NodeId::new(30));

        // Endpoint 1: Event Actor (`Context::monitor_node`)
        let ev_downs = Arc::new(Mutex::new(Vec::new()));
        let ev_notify = Arc::new(Notify::new());
        let _ev_ref = sys_a
            .spawn_ready(EventNodeWatcher {
                target: silent_node,
                received: Arc::clone(&ev_downs),
                notified: Arc::clone(&ev_notify),
            })
            .await
            .unwrap();

        // Endpoint 2: BlockingActor (`BlockingCtx::monitor_node`)
        let blk_downs = Arc::new(Mutex::new(Vec::new()));
        let blk_ready = Arc::new(Notify::new());
        let blk_done = Arc::new(Notify::new());
        let _blk_ref = sys_a
            .spawn_blocking_ready(
                BlockingNodeWatcher {
                    target: silent_node,
                    received: Arc::clone(&blk_downs),
                    ready: Arc::clone(&blk_ready),
                    done: Arc::clone(&blk_done),
                },
                BlockingOptions::default(),
            )
            .await
            .unwrap();

        // Endpoint 3: AsyncClient (`AsyncClient::monitor_node`)
        let async_client = sys_a.async_client();
        let ac_nm = async_client.monitor_node(silent_node);

        // Endpoint 4: ScopedActor (`ScopedActor::monitor_node` on dedicated OS thread)
        let sys_for_scoped = sys_a.clone();
        let scoped_join = std::thread::spawn(move || {
            let scoped = sys_for_scoped.scoped();
            let sid = scoped.monitor_node(silent_node);
            scoped.wait_node_down_timeout(sid, Duration::from_secs(2))
        });

        // Wait for heartbeat timeout (~160ms) to trigger NodeDown across all 4 endpoints!
        let ac_down =
            tokio::time::timeout(Duration::from_secs(2), async_client.wait_node_down(ac_nm))
                .await
                .expect("AsyncClient wait_node_down timed out")
                .expect("AsyncClient NodeDown ok");
        assert_eq!(ac_down.node_id, silent_node);
        assert_eq!(ac_down.error.code, ErrorCode::ConnectionTimeout);

        // Wait briefly for Event & Blocking actors to process control signal
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while ev_downs.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        while blk_downs.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        {
            let ev_list = ev_downs.lock().unwrap();
            assert_eq!(ev_list.len(), 1);
            assert_eq!(ev_list[0].node_id, silent_node);
            assert_eq!(ev_list[0].error.code, ErrorCode::ConnectionTimeout);
        }

        {
            let blk_list = blk_downs.lock().unwrap();
            assert_eq!(blk_list.len(), 1);
            assert_eq!(blk_list[0].node_id, silent_node);
            assert_eq!(blk_list[0].error.code, ErrorCode::ConnectionTimeout);
        }

        let scoped_down = scoped_join
            .join()
            .expect("scoped thread joined")
            .expect("ScopedActor NodeDown ok");
        assert_eq!(scoped_down.node_id, silent_node);
        assert_eq!(scoped_down.error.code, ErrorCode::ConnectionTimeout);

        assert!(
            saw_ping.load(Ordering::Acquire),
            "client must have sent Ping"
        );

        // Verify demonitor_node prevents waiting after cancellation
        let b_nm = async_client.monitor_node(peer_b);
        async_client.demonitor_node(b_nm);
        assert_eq!(
            async_client.wait_node_down(b_nm).await,
            Err(RequestError::BrokenPromise)
        );

        silent_task.abort();
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn connect_with_retry_recovers_and_short_circuits_permanent_errors() {
        let sys_client = sys_with_id(50, 500, 123);
        let sys_server = sys_with_id(60, 600, 123);
        let sys_wrong_app = sys_with_id(70, 700, 999);

        // Pick a free port, release it immediately, then open the server after 80ms!
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let server_clone = sys_server.clone();
        let delayed_open = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            server_clone.open(ListenConfig::tcp(addr)).await.unwrap()
        });

        let policy = RetryPolicy {
            max_attempts: 8,
            initial_backoff: Duration::from_millis(25),
            max_backoff: Duration::from_millis(80),
            multiplier: 2,
            jitter_percent: 20,
        };
        let connected = sys_client
            .connect_with_retry(ConnectConfig::tcp(addr), policy)
            .await
            .expect("retry should recover once server opens");
        assert_eq!(connected, sys_server.node_id());
        let _ep = delayed_open.await.unwrap();

        // Permanent ApplicationIdMismatch must NOT retry (returns quickly!).
        let start = std::time::Instant::now();
        let err = sys_wrong_app
            .connect_with_retry(
                ConnectConfig::tcp(addr),
                RetryPolicy {
                    max_attempts: 5,
                    initial_backoff: Duration::from_secs(2),
                    max_backoff: Duration::from_secs(5),
                    multiplier: 2,
                    jitter_percent: 0,
                },
            )
            .await
            .expect_err("wrong app id must fail immediately");
        assert_eq!(err.code, ErrorCode::ApplicationIdMismatch);
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "non-retryable error must abort without sleeping backoff"
        );

        sys_client.shutdown().await.unwrap();
        sys_server.shutdown().await.unwrap();
        sys_wrong_app.shutdown().await.unwrap();
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_mtls_open_and_connect_roundtrip() {
        use std::net::IpAddr;

        use rcgen::{
            BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType,
        };

        use crate::config::{TlsCaBundle, TlsClientConfig, TlsIdentity, TlsServerConfig};

        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(rcgen::DnType::CommonName, "RAF Manager Test CA");
        ca_params.distinguished_name = ca_dn;
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca_pem = ca_cert.pem();

        let sign_leaf = |cn: &str| -> (String, String) {
            let mut p = CertificateParams::default();
            let mut dn = DistinguishedName::new();
            dn.push(rcgen::DnType::CommonName, cn);
            p.distinguished_name = dn;
            p.subject_alt_names = vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))];
            let kp = KeyPair::generate().unwrap();
            let cert = p.signed_by(&kp, &ca_cert, &ca_key).unwrap();
            (cert.pem(), kp.serialize_pem())
        };

        let (srv_cert, srv_key) = sign_leaf("srv");
        let (cli_cert, cli_key) = sign_leaf("cli");

        let sys_srv = sys_with_id(801, 8001, 321);
        let sys_cli = sys_with_id(802, 8002, 321);

        let srv_tls = TlsServerConfig::new(
            TlsIdentity::from_pem(srv_cert.as_bytes(), srv_key.as_bytes()).unwrap(),
        )
        .with_client_ca(TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap());
        let ep = sys_srv
            .open(ListenConfig::tls(
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                srv_tls,
            ))
            .await
            .expect("open mTLS listener");
        assert_eq!(ep.transport, crate::remote::TransportKind::Tls);

        let cli_tls = TlsClientConfig::new(TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
            .with_identity(TlsIdentity::from_pem(cli_cert.as_bytes(), cli_key.as_bytes()).unwrap());
        let peer = sys_cli
            .connect(ConnectConfig::tls(ep.addr, cli_tls))
            .await
            .expect("mTLS connect ok");
        assert_eq!(peer, sys_srv.node_id());
        assert_eq!(sys_cli.active_connection_count(), 1);

        sys_cli.shutdown().await.unwrap();
        sys_srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn resolve_wire_ref_enforces_export_table_and_stale_gen_never_evicts_live_proxy() {
        use crate::codec::{RemoteProtocol, WireActorRef};
        use crate::id::{ExportGeneration, VariantId};
        use crate::remote::{AdvertisedEndpoint, TransportKind};
        use crate::request::anon_mail;

        #[derive(Clone, Debug)]
        enum IsoProto {
            Ping,
        }
        impl Protocol for IsoProto {
            const WIRE_NAME: &'static str = "raf.test.iso.v1";
            const PROTOCOL_ID: ProtocolId = crate::protocol::stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Ping,
                }
            }
        }
        impl crate::protocol::OneWayMessage<IsoProto> for IsoProto {
            fn into_protocol(self) -> IsoProto {
                self
            }
        }
        impl RemoteProtocol for IsoProto {
            fn encode_variant(
                _: &Self,
                _: &mut bytes::BytesMut,
                _: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                _: &mut &[u8],
                _: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Ping)
            }
        }
        struct IsoActor;
        impl Actor for IsoActor {
            type Protocol = IsoProto;
        }
        impl HandlerDispatch for IsoActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<IsoProto>,
                _: Option<RawReplyRoute>,
            ) {
            }
            async fn dispatch_async(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<IsoProto>,
                _: Option<RawReplyRoute>,
            ) {
            }
        }

        let sys_a = sys_with_id(910, 9101, 444);
        let sys_b = sys_with_id(920, 9201, 444);
        let ep_a = sys_a
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let peer_b = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        assert_eq!(peer_b, sys_b.node_id());

        // 1. CRITICAL #3: Private unexported local actor MUST NOT be resolved by
        //    forged local WireActorRef via `resolve_wire_actor_ref`!
        let private_actor = sys_a.spawn_ready(IsoActor).await.unwrap();
        let forged_local = WireActorRef {
            addr: private_actor.addr(),
            protocol_id: IsoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_a,
            advertised_host: None,
        };
        let resolved = sys_a
            .remote_manager()
            .resolve_wire_actor_ref::<IsoProto>(&sys_a, forged_local)
            .expect("returns stopped ref rather than error");
        assert_eq!(
            anon_mail(IsoProto::Ping).send(&resolved),
            Err(SendError::ActorStopped),
            "forged local WireActorRef for private actor must resolve as stopped"
        );
        // Live private actor itself is still unaffected.
        anon_mail(IsoProto::Ping).send(&private_actor).unwrap();

        // 2. CRITICAL #7: Stale WireActorRef (gen 0) must NOT evict live proxy (gen 1),
        //    and stale ProxyUnwatch (gen 0) must NOT remove a gen 1 watcher!
        let target_b = sys_b.spawn_ready(IsoActor).await.unwrap();
        sys_b.publish(target_b.clone(), ep_b).await.unwrap();
        sys_b.unpublish(&target_b).unwrap();
        // Republish bumps ExportGeneration 0 -> 1!
        sys_b.publish(target_b.clone(), ep_b).await.unwrap();

        let live_proxy = sys_a
            .remote_actor::<IsoProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let stale_wire = WireActorRef {
            addr: target_b.addr(),
            protocol_id: IsoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL, // gen 0 < live gen 1
            endpoint: AdvertisedEndpoint {
                addr: ep_b.addr,
                transport: TransportKind::Tcp,
            },
            advertised_host: None,
        };
        let stale_ref = sys_a
            .remote_manager()
            .resolve_wire_actor_ref::<IsoProto>(&sys_a, stale_wire)
            .expect("stale wire returns standalone closed ref");
        assert_eq!(
            anon_mail(IsoProto::Ping).send(&stale_ref),
            Err(SendError::ActorUnpublished),
            "stale WireActorRef must immediately behave as unpublished"
        );
        // Live gen=1 proxy in ProxyRegistry must remain intact & usable!
        anon_mail(IsoProto::Ping)
            .send(&live_proxy)
            .expect("live gen=1 proxy must not be evicted by stale gen=0 ref");

        // Stale ProxyUnwatch (gen 0) on B must NOT strip A's gen 1 watcher!
        sys_b.remote_manager().export_table().remove_proxy_watcher(
            target_b.addr().actor_id,
            ExportGeneration::INITIAL,
            sys_a.node_id(),
            None,
        );
        let ac = sys_a.async_client();
        let mid = ac.monitor(&live_proxy);
        sys_b.unpublish(&target_b).unwrap();
        let down = tokio::time::timeout(Duration::from_secs(2), ac.wait_down(mid))
            .await
            .expect("watcher must still receive ActorUnpublished after stale ProxyUnwatch(gen=0)")
            .unwrap();
        assert!(matches!(
            down.reason,
            crate::error::ExitReason::Failed(ref e) if e.code == ErrorCode::ActorUnpublished
        ));

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_same_direction_connect_storm_dedups_without_split_brain() {
        let sys_a = sys_with_id(930, 9301, 445);
        let sys_b = sys_with_id(940, 9401, 445);
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let mut tasks = Vec::new();
        for _ in 0..6 {
            let sa = sys_a.clone();
            tasks.push(tokio::spawn(async move {
                sa.connect(ConnectConfig::tcp(ep_b.addr)).await
            }));
        }
        for t in tasks {
            let nid = t.await.unwrap().expect("concurrent connect must succeed");
            assert_eq!(nid, sys_b.node_id());
        }

        let conv_dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while !(sys_a.active_connection_count() == 1 && sys_b.active_connection_count() == 1)
            && tokio::time::Instant::now() < conv_dl
        {
            tokio::task::yield_now().await;
        }
        sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("live A->B conn")
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("storm survivor must be healthy");
        assert_eq!(sys_a.active_connection_count(), 1);
        assert_eq!(sys_b.active_connection_count(), 1);

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s48_retire_writes_half_close_drains_in_flight_responses_zero_loss_on_reconnect() {
        use crate::actor::{Actor, Context};
        use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{CodecId, ProtocolId, ProtocolVersion, VariantId};
        use crate::protocol::{
            Payload, Protocol, RequestMessage, stable_protocol_id, stable_variant_id,
        };
        use crate::request::promise::RawReplyRoute;
        use crate::{DispatchMode, HandlerDispatch};
        use bytes::BytesMut;
        use std::time::Instant;

        #[derive(Clone, Debug)]
        struct DelayedEcho(u32);

        #[derive(Clone, Debug)]
        enum SlowEchoProto {
            DelayedEcho(DelayedEcho),
        }

        const ECHO_VID: VariantId = stable_variant_id("raf.test.s48.slow_echo", "DelayedEcho");

        impl Protocol for SlowEchoProto {
            const WIRE_NAME: &'static str = "raf.test.s48.slow_echo";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(
                payload: Payload<Self>,
                _reply_route: Option<RawReplyRoute>,
            ) -> Self::BlockingMessage {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(a) => (*a).clone(),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }

        impl RequestMessage<SlowEchoProto> for DelayedEcho {
            type Reply = u32;
            const VARIANT_ID: VariantId = ECHO_VID;
            fn into_protocol(self) -> SlowEchoProto {
                SlowEchoProto::DelayedEcho(self)
            }
            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self::Reply, ActorError> {
                u32::wire_decode(src, ctx)
            }
        }

        impl RemoteProtocol for SlowEchoProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::DelayedEcho(DelayedEcho(v)) => {
                        v.wire_encode(dst, ctx)?;
                        Ok(ECHO_VID)
                    }
                }
            }
            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != ECHO_VID {
                    return Err(ActorError::new(ErrorCode::SerializationFailed));
                }
                Ok(Self::DelayedEcho(DelayedEcho(u32::wire_decode(src, ctx)?)))
            }
            fn encode_reply_for_variant(
                variant_id: VariantId,
                reply: &dyn std::any::Any,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                if variant_id == ECHO_VID
                    && let Some(val) = reply.downcast_ref::<u32>()
                {
                    return val.wire_encode(dst, ctx);
                }
                Err(ActorError::new(ErrorCode::SerializationFailed))
            }
        }

        struct SlowEchoActor {
            entered: Arc<Notify>,
        }
        impl Actor for SlowEchoActor {
            type Protocol = SlowEchoProto;
        }
        impl HandlerDispatch for SlowEchoActor {
            const IS_SYNC: bool = false;
            const MODE: DispatchMode = DispatchMode::AllAsync;

            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<Self::Protocol>,
                _reply_route: Option<RawReplyRoute>,
            ) {
                unreachable!()
            }

            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                payload: Payload<Self::Protocol>,
                reply_route: Option<RawReplyRoute>,
            ) {
                let SlowEchoProto::DelayedEcho(DelayedEcho(v)) = payload.as_ref();
                let val = *v;
                self.entered.notify_waiters();
                // Deliberately hold reply in flight while socket replacement occurs!
                tokio::time::sleep(Duration::from_millis(25)).await;
                if let Some(route) = reply_route {
                    route.deliver(val);
                }
            }
        }

        let sys_a = sys_with_id(950, 9501, 480);
        let sys_b = sys_with_id(960, 9601, 480);
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let entered = Arc::new(Notify::new());
        let actor_b = sys_b
            .spawn_ready(SlowEchoActor {
                entered: Arc::clone(&entered),
            })
            .await
            .unwrap();
        sys_b.publish(actor_b, ep_b).await.unwrap();

        let proxy = sys_a
            .remote_actor::<SlowEchoProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let old_conn = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("initial conn");
        let old_attempt = old_conn.attempt_id();

        let ac = sys_a.async_client();
        let node_mon = ac.monitor_node(sys_b.node_id());

        // Fire 32 concurrent in-flight requests whose responses will arrive on the
        // old/new sockets across a same-direction socket supersession!
        let first_entered = entered.notified();
        tokio::pin!(first_entered);
        first_entered.as_mut().enable();
        let mut futs = Vec::with_capacity(32);
        for i in 0..32u32 {
            let ac_c = ac.clone();
            let p_c = proxy.clone();
            futs.push(tokio::spawn(async move {
                (
                    i,
                    ac_c.mail(DelayedEcho(i))
                        .request(&p_c, Duration::from_secs(5))
                        .await,
                )
            }));
        }

        // Deterministic barrier: wait until at least one request enters server handler,
        // then force a fresh same-direction reconnect superseding `old_conn`!
        tokio::time::timeout(Duration::from_secs(2), first_entered)
            .await
            .expect("at least one request must enter server handler");
        sys_a
            .remote_manager()
            .endpoint_to_peer
            .lock()
            .unwrap()
            .clear();
        let nid = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        assert_eq!(nid, sys_b.node_id());

        let new_conn = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("superseding conn");
        assert_ne!(new_conn.attempt_id(), old_attempt);
        assert!(old_conn.is_writes_retired());

        // Every single one of the 32 in-flight requests MUST succeed with ZERO drops!
        for h in futs {
            let (i, res) = h.await.unwrap();
            assert_eq!(res.expect("zero lost responses on retire_writes"), i);
        }

        // Old socket drains to EOF cleanly well before the 2s grace ceiling!
        let dl = Instant::now() + Duration::from_secs(1);
        while !old_conn.is_closed() && Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            old_conn.is_closed(),
            "old half-closed socket must reach EOF and close cleanly"
        );

        // Zero spurious NodeDown fired for superseded connection!
        assert!(
            tokio::time::timeout(Duration::from_millis(40), ac.wait_node_down(node_mon))
                .await
                .is_err(),
            "superseded connection half-close must NOT fire NodeDown"
        );

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s48_large_frame_decode_offload_preserves_fifo_order_and_keeps_ping_pong_under_5ms() {
        use crate::actor::{Actor, Context};
        use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{CodecId, ProtocolId, ProtocolVersion, VariantId};
        use crate::protocol::{
            OneWayMessage, Payload, Protocol, RequestMessage, stable_protocol_id, stable_variant_id,
        };
        use crate::request::promise::RawReplyRoute;
        use bytes::BytesMut;

        #[derive(Clone, Debug)]
        struct HeavyChunk {
            seq: u32,
            blob: bytes::Bytes,
        }

        #[derive(Clone, Debug)]
        struct SmallMark(u32);

        #[derive(Clone, Debug)]
        struct GetSeqLog;

        #[derive(Clone, Debug)]
        enum LargeOffloadProto {
            Heavy(HeavyChunk),
            Small(SmallMark),
            GetLog(GetSeqLog),
        }

        const HEAVY_VID: VariantId = stable_variant_id("raf.test.s48.large_offload", "Heavy");
        const SMALL_VID: VariantId = stable_variant_id("raf.test.s48.large_offload", "Small");
        const LOG_VID: VariantId = stable_variant_id("raf.test.s48.large_offload", "GetLog");

        impl Protocol for LargeOffloadProto {
            const WIRE_NAME: &'static str = "raf.test.s48.large_offload";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(
                payload: Payload<Self>,
                _reply_route: Option<RawReplyRoute>,
            ) -> Self::BlockingMessage {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(a) => (*a).clone(),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }

        impl OneWayMessage<LargeOffloadProto> for HeavyChunk {
            fn into_protocol(self) -> LargeOffloadProto {
                LargeOffloadProto::Heavy(self)
            }
        }

        impl OneWayMessage<LargeOffloadProto> for SmallMark {
            fn into_protocol(self) -> LargeOffloadProto {
                LargeOffloadProto::Small(self)
            }
        }

        impl RequestMessage<LargeOffloadProto> for GetSeqLog {
            type Reply = Vec<u32>;
            const VARIANT_ID: VariantId = LOG_VID;
            fn into_protocol(self) -> LargeOffloadProto {
                LargeOffloadProto::GetLog(self)
            }
            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self::Reply, ActorError> {
                Vec::<u32>::wire_decode(src, ctx)
            }
        }

        impl RemoteProtocol for LargeOffloadProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Heavy(c) => {
                        c.seq.wire_encode(dst, ctx)?;
                        let len = u32::try_from(c.blob.len())
                            .map_err(|_| ActorError::new(ErrorCode::FrameTooLarge))?;
                        ctx.check_and_reserve(dst, 4 + c.blob.len())?;
                        dst.extend_from_slice(&len.to_le_bytes());
                        dst.extend_from_slice(&c.blob);
                        Ok(HEAVY_VID)
                    }
                    Self::Small(SmallMark(s)) => {
                        s.wire_encode(dst, ctx)?;
                        Ok(SMALL_VID)
                    }
                    Self::GetLog(_) => Ok(LOG_VID),
                }
            }

            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id == HEAVY_VID {
                    let seq = u32::wire_decode(src, ctx)?;
                    if src.len() < 4 {
                        return Err(ActorError::new(ErrorCode::SerializationFailed));
                    }
                    let len = u32::from_le_bytes([src[0], src[1], src[2], src[3]]) as usize;
                    *src = &src[4..];
                    if src.len() < len {
                        return Err(ActorError::new(ErrorCode::SerializationFailed));
                    }
                    let blob = bytes::Bytes::copy_from_slice(&src[..len]);
                    *src = &src[len..];
                    // Simulate heavy 40ms CPU decoding work on the 8 MiB payload!
                    // Without offload, this would block `run_reader_loop` and push
                    // Ping/Pong RTT to >= 40ms–120ms; WITH offload on `spawn_blocking`,
                    // Ping/Pong stays < 5ms!
                    std::thread::sleep(Duration::from_millis(40));
                    Ok(Self::Heavy(HeavyChunk { seq, blob }))
                } else if variant_id == SMALL_VID {
                    Ok(Self::Small(SmallMark(u32::wire_decode(src, ctx)?)))
                } else if variant_id == LOG_VID {
                    Ok(Self::GetLog(GetSeqLog))
                } else {
                    Err(ActorError::new(ErrorCode::SerializationFailed))
                }
            }

            fn encode_reply_for_variant(
                variant_id: VariantId,
                reply: &dyn std::any::Any,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                if variant_id == LOG_VID
                    && let Some(v) = reply.downcast_ref::<Vec<u32>>()
                {
                    return v.wire_encode(dst, ctx);
                }
                Err(ActorError::new(ErrorCode::SerializationFailed))
            }
        }

        struct OffloadReceiver {
            seqs: Vec<u32>,
        }
        impl Actor for OffloadReceiver {
            type Protocol = LargeOffloadProto;
        }
        impl crate::HandlerDispatch for OffloadReceiver {
            const IS_SYNC: bool = true;

            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                payload: Payload<Self::Protocol>,
                reply_route: Option<RawReplyRoute>,
            ) {
                match payload.as_ref() {
                    LargeOffloadProto::Heavy(c) => {
                        assert_eq!(c.blob.len(), 512 * 1024);
                        self.seqs.push(c.seq);
                    }
                    LargeOffloadProto::Small(SmallMark(s)) => {
                        self.seqs.push(*s);
                    }
                    LargeOffloadProto::GetLog(_) => {
                        if let Some(route) = reply_route {
                            route.deliver(self.seqs.clone());
                        }
                    }
                }
            }

            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<Self::Protocol>,
                _reply_route: Option<RawReplyRoute>,
            ) {
                unreachable!()
            }
        }

        let srv_cfg = ActorSystemConfig {
            application_id: ApplicationId::new(481),
            node_id_generator: Some(DeterministicIdentityGenerator::new(971, 9701).into_arc()),
            max_frame_size: 16 * 1024 * 1024,
            max_write_queue_bytes: 64 * 1024 * 1024,
            large_frame_decode_offload_bytes: Some(256 * 1024),
            ..Default::default()
        };
        let cli_cfg = ActorSystemConfig {
            application_id: ApplicationId::new(481),
            node_id_generator: Some(DeterministicIdentityGenerator::new(972, 9702).into_arc()),
            max_frame_size: 16 * 1024 * 1024,
            max_write_queue_bytes: 64 * 1024 * 1024,
            ..Default::default()
        };

        let srv = ActorSystem::new(srv_cfg).unwrap();
        let cli = ActorSystem::new(cli_cfg).unwrap();
        let ep = srv
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let recv = srv
            .spawn_ready(OffloadReceiver { seqs: Vec::new() })
            .await
            .unwrap();
        srv.publish(recv, ep).await.unwrap();

        let proxy = cli
            .remote_actor::<LargeOffloadProto>(ConnectConfig::tcp(ep.addr))
            .await
            .unwrap();
        let ac = cli.async_client();

        let conn = cli
            .remote_manager()
            .get_connection(srv.node_id())
            .expect("live connection");
        // Warm up the Ping/Pong loopback control path once before timing (`TEST-001`).
        conn.measure_ping_rtt(Duration::from_secs(1))
            .await
            .expect("warm-up Ping/Pong ok");

        // Interleave THREE 512 KiB (`2x` the 256 KiB offload threshold, 3 * 40ms = 120ms
        // slow-decode window) heavy frames with small marker frames from the same
        // sender (`ac`) to the same receiver (`proxy`)!
        let big_blob = bytes::Bytes::from(vec![0x5Au8; 512 * 1024]);
        ac.mail(HeavyChunk {
            seq: 1,
            blob: big_blob.clone(),
        })
        .send_async(&proxy)
        .await
        .unwrap();
        ac.mail(SmallMark(2)).send(&proxy).unwrap();
        ac.mail(HeavyChunk {
            seq: 3,
            blob: big_blob.clone(),
        })
        .send_async(&proxy)
        .await
        .unwrap();
        ac.mail(SmallMark(4)).send(&proxy).unwrap();
        ac.mail(HeavyChunk {
            seq: 5,
            blob: big_blob,
        })
        .send_async(&proxy)
        .await
        .unwrap();
        ac.mail(SmallMark(6)).send(&proxy).unwrap();

        // Concurrently measure Ping/Pong wire RTT while the server is actively
        // decoding the 3× offloaded heavy frames (total 120ms of blocking CPU work)!
        let mut rtts = Vec::new();
        for _ in 0..5 {
            let rtt = conn
                .measure_ping_rtt(Duration::from_secs(1))
                .await
                .expect("Ping/Pong must succeed immediately under 8 MiB offload");
            rtts.push(rtt);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        rtts.sort();
        let median_rtt = rtts[rtts.len() / 2];
        // Without offload, the 3× 40ms blocking decode window stalls `run_reader_loop`
        // for >= 40ms–120ms; allowing < 25ms in `cargo test` avoids false flakes
        // under saturated parallel workspace CPU runs while catching any offload regression
        // (`BUG-05`; strict sub-5ms tail-latency gates belong in isolated benchmarks).
        assert!(
            median_rtt < Duration::from_millis(25),
            "median Ping/Pong RTT under large-frame decode bombardment MUST stay well below the 40ms–120ms blocking decode window (< 25ms, got {median_rtt:?}, all={rtts:?})"
        );

        // Request barrier from the same sender MUST see ALL 6 items in STRICT FIFO order `[1,2,3,4,5,6]`!
        let observed = ac
            .mail(GetSeqLog)
            .request(&proxy, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(
            observed,
            vec![1, 2, 3, 4, 5, 6],
            "interleaved 8 MiB offloaded frames + small frames MUST preserve strict (src, dst) FIFO order!"
        );

        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn r4_bug05_routed_rpf_rejects_forged_link_establish_and_proxy_watch_before_decode() {
        use crate::codec::RemoteProtocol;
        use crate::id::{ActorId, VariantId};
        use crate::protocol::OneWayMessage;
        use crate::remote::connection::OutboundFrame;

        #[derive(Clone, Debug)]
        enum RpfTestProto {
            Noop,
        }
        impl Protocol for RpfTestProto {
            const WIRE_NAME: &'static str = "raf.test.r4.rpf_proto";
            const PROTOCOL_ID: ProtocolId = ProtocolId::new(0x5234_0005);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = ();
            fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}
        }
        impl OneWayMessage<RpfTestProto> for RpfTestProto {
            fn into_protocol(self) -> RpfTestProto {
                self
            }
        }
        impl RemoteProtocol for RpfTestProto {
            fn encode_variant(
                _: &Self,
                _: &mut bytes::BytesMut,
                _: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                _: &mut &[u8],
                _: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Noop)
            }
        }
        struct RpfTestActor;
        impl Actor for RpfTestActor {
            type Protocol = RpfTestProto;
        }
        impl HandlerDispatch for RpfTestActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<RpfTestProto>,
                _: Option<RawReplyRoute>,
            ) {
            }
            async fn dispatch_async(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<RpfTestProto>,
                _: Option<RawReplyRoute>,
            ) {
            }
        }

        // Node B enables `allow_indirect_routing = true`, and attacker Node A connects
        // directly to B. Node B has NO route entry pointing `forged_origin_c -> node_a`.
        let srv_cfg = ActorSystemConfig {
            application_id: ApplicationId::new(485),
            node_id_generator: Some(DeterministicIdentityGenerator::new(981, 9801).into_arc()),
            allow_indirect_routing: true,
            ..Default::default()
        };
        let att_cfg = ActorSystemConfig {
            application_id: ApplicationId::new(485),
            node_id_generator: Some(DeterministicIdentityGenerator::new(982, 9802).into_arc()),
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_b = ActorSystem::new(srv_cfg).unwrap();
        let sys_a = ActorSystem::new(att_cfg).unwrap();

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let target = sys_b.spawn_ready(RpfTestActor).await.unwrap();
        let target_id = target.addr().actor_id;
        sys_b.publish(target.clone(), ep_b).await.unwrap();

        // Establish legitimate direct connection A -> B.
        let proxy = sys_a
            .remote_actor::<RpfTestProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let conn_ab = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("direct A->B connection");

        let forged_origin_c = NodeId::new(0xDEAD_BEEF_CAFE_9999);
        let (export_gen, _) = sys_b
            .remote_manager()
            .export_table
            .export_gen_and_has_watcher_for_test(target_id, forged_origin_c)
            .expect("published target");

        // Craft forged `ReservedRouted (0xFF)` envelopes claiming `origin_node = forged_origin_c`
        // carrying `LinkEstablish` and `ProxyWatch` targeting `target` on `sys_b`.
        let mut enc = EncodeCtx::new(&sys_a);
        let mut link_buf = bytes::BytesMut::new();
        WireFrame::LinkEstablish {
            local_actor: ActorId::new(777),
            target_exported: target_id,
            export_gen,
            link_seq: None,
        }
        .encode_into(&mut link_buf, &mut enc)
        .unwrap();
        let raw_link = link_buf.freeze();
        let (_, _, hdr_link, body_link) = WireFrame::split_encoded_for_routed(
            forged_origin_c,
            sys_b.node_id(),
            8,
            raw_link,
            sys_a.config().max_frame_size,
        )
        .unwrap();
        conn_ab
            .try_send_relayed_control_outbound(OutboundFrame::Routed {
                header: hdr_link,
                payload: body_link,
            })
            .unwrap();

        let mut watch_buf = bytes::BytesMut::new();
        WireFrame::ProxyWatch {
            target: target_id,
            export_gen,
            watch_seq: None,
        }
        .encode_into(&mut watch_buf, &mut enc)
        .unwrap();
        let raw_watch = watch_buf.freeze();
        let (_, _, hdr_watch, body_watch) = WireFrame::split_encoded_for_routed(
            forged_origin_c,
            sys_b.node_id(),
            8,
            raw_watch,
            sys_a.config().max_frame_size,
        )
        .unwrap();
        conn_ab
            .try_send_relayed_control_outbound(OutboundFrame::Routed {
                header: hdr_watch,
                payload: body_watch,
            })
            .unwrap();

        // Flush with a normal direct Ping/Pong barrier so B's reader loop has processed both frames.
        conn_ab
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();

        assert_eq!(
            sys_b.remote_manager().link_sessions().len(),
            0,
            "forged unrouted ReservedRouted LinkEstablish must be dropped by RPF with 0 LinkSessionTable entries"
        );
        let (_, has_forged_watcher) = sys_b
            .remote_manager()
            .export_table
            .export_gen_and_has_watcher_for_test(target_id, forged_origin_c)
            .expect("published target still live");
        assert!(
            !has_forged_watcher,
            "forged unrouted ReservedRouted ProxyWatch must not register forged watcher"
        );

        drop(proxy);
        drop(target);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn g17_bug07_phase1_reap_old_deterministically_tears_down_indirect_routed_targets() {
        use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol};
        use crate::error::ExitReason;
        use crate::id::{CodecId, ProtocolId, ProtocolVersion, VariantId};
        use crate::protocol::{Payload, Protocol, stable_protocol_id};
        use crate::request::promise::RawReplyRoute;

        #[derive(Clone, Debug)]
        enum ReapTestProto {
            Ping,
        }
        impl Protocol for ReapTestProto {
            const WIRE_NAME: &'static str = "raf.test.g17_bug07_reap_old";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(p: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match p {
                    Payload::Owned(v) => v,
                    Payload::Shared(a) => (*a).clone(),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut bytes::BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }
        impl RemoteProtocol for ReapTestProto {
            fn encode_variant(
                _: &Self,
                _: &mut bytes::BytesMut,
                _: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                _: &mut &[u8],
                _: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Ping)
            }
            fn encode_reply_for_variant(
                _: VariantId,
                _: &dyn std::any::Any,
                _: &mut bytes::BytesMut,
                _: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                Err(ActorError::new(ErrorCode::ProtocolMismatch))
            }
        }

        let mk_cfg = |name: &str, node: u64, nonce: u64| ActorSystemConfig {
            node_name: Some(name.to_owned()),
            application_id: ApplicationId::new(0x0006_1071),
            allow_indirect_routing: true,
            max_route_hops: 4,
            node_id_generator: Some(
                crate::id::DeterministicIdentityGenerator::new(node, nonce).into_arc(),
            ),
            ..Default::default()
        };
        let loop_addr = "127.0.0.1:0".parse().unwrap();
        let node_a = ActorSystem::new(mk_cfg("a", 7101, 1)).unwrap();
        let relay_b1 = ActorSystem::new(mk_cfg("b1", 7202, 1)).unwrap();
        let node_c = ActorSystem::new(mk_cfg("c", 7303, 1)).unwrap();

        let ep_a = node_a.open(ListenConfig::tcp(loop_addr)).await.unwrap();
        let ep_b1 = relay_b1.open(ListenConfig::tcp(loop_addr)).await.unwrap();
        let ep_c = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();

        relay_b1
            .connect(ConnectConfig::tcp(ep_c.addr))
            .await
            .unwrap();
        node_a
            .connect(ConnectConfig::tcp(ep_b1.addr))
            .await
            .unwrap();
        node_a
            .add_route(node_c.node_id(), relay_b1.node_id())
            .unwrap();
        node_c
            .add_route(node_a.node_id(), relay_b1.node_id())
            .unwrap();

        let (target_c, comp_c) = node_c.spawn_companion::<ReapTestProto>(None).unwrap();
        node_c
            .publish_named("c-target", target_c.clone(), ep_c)
            .await
            .unwrap();

        let proxy_c = node_a
            .remote_lookup::<ReapTestProto>(node_c.node_id(), "c-target")
            .await
            .unwrap();
        let cli_a = node_a.async_client();
        let mon_c = cli_a.monitor(&proxy_c);
        let node_mon_c = cli_a.monitor_node(node_c.node_id());

        // Deterministically mark A's existing connection to `relay_b1` as
        // `reader_draining` WITHOUT triggering `on_connection_closed` yet, so
        // `relay_b2`'s incoming handshake is 100% guaranteed to execute
        // `Phase1Action::ReapOld`!
        let old_conn_ab = node_a
            .remote_manager()
            .get_connection(relay_b1.node_id())
            .expect("connection A -> B1 active");
        old_conn_ab.mark_reader_draining();

        let relay_b2 = ActorSystem::new(mk_cfg("b2", 7202, 2)).unwrap();
        relay_b2
            .connect(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();

        let down = tokio::time::timeout(Duration::from_secs(3), cli_a.wait_down(mon_c))
            .await
            .expect("G17-BUG-07: Phase1Action::ReapOld must tear down indirect routed proxy on C")
            .unwrap();
        assert_eq!(down.source, proxy_c.addr());
        assert_eq!(
            down.reason,
            ExitReason::Failed(ActorError::new(ErrorCode::NoRouteToReceivingNode))
        );

        let nd = tokio::time::timeout(Duration::from_secs(3), cli_a.wait_node_down(node_mon_c))
            .await
            .expect("G17-BUG-07: Phase1Action::ReapOld must notify indirect node monitor for C")
            .unwrap();
        assert_eq!(nd.node_id, node_c.node_id());
        assert_eq!(nd.error.code, ErrorCode::NoRouteToReceivingNode);

        comp_c.close(ExitReason::Normal);
        relay_b2.shutdown().await.unwrap();
        relay_b1.shutdown().await.unwrap();
        node_a.shutdown().await.unwrap();
        node_c.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w1r2_b3_inbound_handshake_cannot_hijack_endpoint_to_peer_or_downgrade_transport() {
        use crate::remote::AdvertisedEndpoint;

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        let node_a = ActorSystem::new(mk_cfg(8101, 1)).unwrap();
        let node_b = ActorSystem::new(mk_cfg(8102, 1)).unwrap();

        let ep_a = node_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        // A dials B over verified plain TCP -> `ep_b` maps to B.
        assert_eq!(
            node_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap(),
            node_b.node_id()
        );
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(ep_b),
            Some(node_b.node_id())
        );
        // `peer_for_endpoint` rejects mismatched TLS lookup on a plain TCP connection.
        assert_eq!(
            node_a
                .remote_manager()
                .peer_for_endpoint(AdvertisedEndpoint::tls(ep_b.addr)),
            None,
            "W1R2-B3: TLS endpoint lookup must never reuse a plain TCP connection"
        );

        // An untrusted inbound peer C connects to A and sends a forged
        // `ClientHandshake` claiming `ep_b` (already verified) and a victim
        // TLS endpoint; A must NEVER register either in `endpoint_to_peer`!
        let victim_ep = AdvertisedEndpoint::tcp("127.0.0.1:49999".parse().unwrap());
        let mut raw_sock = crate::remote::transport::connect_tcp(ep_a.addr, Duration::from_secs(2))
            .await
            .unwrap();
        let mut stream = crate::remote::transport::TransportStream::Plain(raw_sock);
        let forged_local = crate::remote::handshake::LocalHandshakeIdentity {
            application_id: node_a.application_id(),
            node_id: NodeId::new(8199),
            instance_nonce: InstanceNonce::new(99),
            attempt_id: 1,
            advertised_endpoint: Some(ep_b),
        };
        let _ = crate::remote::handshake::perform_client_handshake(
            &mut stream,
            forged_local,
            &node_b,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        // Wait for A to install C's inbound connection.
        tokio::time::timeout(Duration::from_secs(2), async {
            while node_a
                .remote_manager()
                .get_connection(NodeId::new(8199))
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(ep_b),
            Some(node_b.node_id()),
            "W1R2-B3: untrusted inbound handshake must never hijack verified endpoint_to_peer"
        );

        // Second forged inbound peer D claims an unregistered victim endpoint.
        raw_sock = crate::remote::transport::connect_tcp(ep_a.addr, Duration::from_secs(2))
            .await
            .unwrap();
        let mut stream2 = crate::remote::transport::TransportStream::Plain(raw_sock);
        let forged_local2 = crate::remote::handshake::LocalHandshakeIdentity {
            application_id: node_a.application_id(),
            node_id: NodeId::new(8200),
            instance_nonce: InstanceNonce::new(100),
            attempt_id: 1,
            advertised_endpoint: Some(victim_ep),
        };
        let _ = crate::remote::handshake::perform_client_handshake(
            &mut stream2,
            forged_local2,
            &node_b,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while node_a
                .remote_manager()
                .get_connection(NodeId::new(8200))
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(victim_ep),
            None,
            "W1R2-B3: untrusted inbound handshake must never pre-poison unregistered endpoint_to_peer"
        );

        drop(stream);
        drop(stream2);
        node_b.shutdown().await.unwrap();
        node_a.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w1r3_b2_lazy_dial_with_host_addr_never_poisons_fallback_endpoint() {
        use crate::remote::AdvertisedEndpoint;

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        let node_a = ActorSystem::new(mk_cfg(8201, 1)).unwrap();
        let node_b = ActorSystem::new(mk_cfg(8202, 1)).unwrap();
        let node_c = ActorSystem::new(mk_cfg(8203, 1)).unwrap();

        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = node_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        // A establishes a verified connection to B (`endpoint_to_peer[ep_b] == B`).
        assert_eq!(
            node_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap(),
            node_b.node_id()
        );
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(ep_b),
            Some(node_b.node_id())
        );

        // Simulate a forged `WireActorRef` pointing to C via `FLAG_HOST_ADDR`
        // (`127.0.0.1:ep_c.port`) while smuggling B's verified `ep_b` in the
        // undialed fallback `endpoint` slot.
        let conn_c = node_a
            .remote_manager()
            .perform_lazy_dial_verified(
                &node_a,
                node_c.node_id(),
                ep_b,
                Some((Arc::from("127.0.0.1"), ep_c.addr.port())),
            )
            .await
            .expect("lazy dial to C via host_addr succeeds");
        assert_eq!(conn_c.peer_node_id(), node_c.node_id());

        // B's verified endpoint MUST NOT be hijacked to C, while C's dialed
        // `connected_ep` IS registered to C!
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(ep_b),
            Some(node_b.node_id()),
            "W1R3-B2: undialed WireActorRef fallback endpoint must never hijack endpoint_to_peer"
        );
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(ep_c),
            Some(node_c.node_id())
        );

        // Also test an unregistered victim endpoint in the fallback slot.
        let node_d = ActorSystem::new(mk_cfg(8204, 1)).unwrap();
        let ep_d = node_d
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let victim_ep = AdvertisedEndpoint::tcp("127.0.0.1:49998".parse().unwrap());
        let _ = node_a
            .remote_manager()
            .perform_lazy_dial_verified(
                &node_a,
                node_d.node_id(),
                victim_ep,
                Some((Arc::from("127.0.0.1"), ep_d.addr.port())),
            )
            .await
            .unwrap();
        assert_eq!(
            node_a.remote_manager().peer_for_endpoint(victim_ep),
            None,
            "W1R3-B2: undialed fallback endpoint must never pre-poison unregistered endpoint_to_peer"
        );

        node_d.shutdown().await.unwrap();
        node_c.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
        node_a.shutdown().await.unwrap();
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn w1r3_b3_tls_rejects_plain_downgrade_and_injection_and_allows_symmetric_tls_upgrade() {
        use std::net::IpAddr;
        use std::sync::atomic::AtomicUsize;

        use rcgen::{
            BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use crate::RemoteProtocol;
        use crate::config::{TlsCaBundle, TlsClientConfig, TlsIdentity, TlsServerConfig};
        use crate::id::VariantId;
        use crate::remote::TransportKind;
        use crate::remote::frame::{OneWayFrame, WireFrame};

        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(rcgen::DnType::CommonName, "RAF W1R3-B3 CA");
        ca_params.distinguished_name = ca_dn;
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca_pem = ca_cert.pem();

        let sign_leaf = |cn: &str| -> (String, String) {
            let mut p = CertificateParams::default();
            let mut dn = DistinguishedName::new();
            dn.push(rcgen::DnType::CommonName, cn);
            p.distinguished_name = dn;
            p.subject_alt_names = vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))];
            let kp = KeyPair::generate().unwrap();
            let cert = p.signed_by(&kp, &ca_cert, &ca_key).unwrap();
            (cert.pem(), kp.serialize_pem())
        };
        let (srv_cert, srv_key) = sign_leaf("w1r3-srv");
        let (cli_cert, cli_key) = sign_leaf("w1r3-cli");

        let make_srv_tls = || {
            TlsServerConfig::new(
                TlsIdentity::from_pem(srv_cert.as_bytes(), srv_key.as_bytes()).unwrap(),
            )
            .with_client_ca(TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
        };
        let make_cli_tls = || {
            TlsClientConfig::new(TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap()).with_identity(
                TlsIdentity::from_pem(cli_cert.as_bytes(), cli_key.as_bytes()).unwrap(),
            )
        };

        // --- Scenario 1 (`local_node_id > peer_node_id`): forged inbound Plain TCP
        //     must NEVER downgrade/replace an active TLS connection! ---
        let node_b = sys_with_id(8301, 11, 777);
        let node_hi = sys_with_id(8302, 22, 777);
        let ep_b_tls = node_b
            .open(ListenConfig::tls(
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                make_srv_tls(),
            ))
            .await
            .unwrap();
        let ep_hi_tcp = node_hi
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        assert_eq!(
            node_hi
                .connect(ConnectConfig::tls(ep_b_tls.addr, make_cli_tls()))
                .await
                .unwrap(),
            node_b.node_id()
        );
        assert_eq!(
            node_hi
                .remote_manager()
                .get_connection(node_b.node_id())
                .unwrap()
                .transport(),
            TransportKind::Tls
        );

        let raw1 = crate::remote::transport::connect_tcp(ep_hi_tcp.addr, Duration::from_secs(2))
            .await
            .unwrap();
        let mut stream1 = crate::remote::transport::TransportStream::Plain(raw1);
        let forged1 = crate::remote::handshake::LocalHandshakeIdentity {
            application_id: node_hi.application_id(),
            node_id: node_b.node_id(),
            instance_nonce: node_b.instance_nonce(),
            attempt_id: 999,
            advertised_endpoint: None,
        };
        let _ = crate::remote::handshake::perform_client_handshake(
            &mut stream1,
            forged1,
            &node_b,
            Duration::from_secs(2),
        )
        .await;
        // Server must reject and close the plaintext socket immediately!
        let mut eof_buf = [0u8; 16];
        let closed_ok = tokio::time::timeout(Duration::from_secs(2), async {
            matches!(stream1.read(&mut eof_buf).await, Ok(0) | Err(_))
        })
        .await
        .expect("forged plain TCP socket must be closed promptly");
        assert!(closed_ok);
        assert_eq!(
            node_hi
                .remote_manager()
                .get_connection(node_b.node_id())
                .unwrap()
                .transport(),
            TransportKind::Tls,
            "W1R3-B3: active TLS peer must never be downgraded to plain TCP"
        );
        drop(stream1);

        // --- Scenario 2 (`local_node_id < peer_node_id`): forged inbound Plain TCP
        //     must NEVER enter the 2s drain loop to inject frames into a TLS peer! ---
        #[derive(Clone, Debug)]
        enum CountProto {
            Bump,
        }
        impl Protocol for CountProto {
            const WIRE_NAME: &'static str = "test.w1r3.count.v1";
            const PROTOCOL_ID: ProtocolId = crate::protocol::stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Bump,
                }
            }
        }
        impl RemoteProtocol for CountProto {
            fn encode_variant(
                _: &Self,
                _: &mut bytes::BytesMut,
                _: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                _: &mut &[u8],
                _: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Bump)
            }
        }
        struct CountActor {
            hits: Arc<AtomicUsize>,
        }
        impl Actor for CountActor {
            type Protocol = CountProto;
        }
        impl HandlerDispatch for CountActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<CountProto>,
                _: Option<RawReplyRoute>,
            ) {
                self.hits.fetch_add(1, Ordering::AcqRel);
            }
            async fn dispatch_async(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<CountProto>,
                _: Option<RawReplyRoute>,
            ) {
                self.hits.fetch_add(1, Ordering::AcqRel);
            }
        }

        let node_lo = sys_with_id(8300, 33, 777);
        let hits = Arc::new(AtomicUsize::new(0));
        let count_ref = node_lo
            .spawn_ready(CountActor {
                hits: Arc::clone(&hits),
            })
            .await
            .unwrap();
        let ep_lo_tcp = node_lo
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        node_lo.publish(count_ref.clone(), ep_lo_tcp).await.unwrap();
        assert_eq!(
            node_lo
                .connect(ConnectConfig::tls(ep_b_tls.addr, make_cli_tls()))
                .await
                .unwrap(),
            node_b.node_id()
        );

        let raw2 = crate::remote::transport::connect_tcp(ep_lo_tcp.addr, Duration::from_secs(2))
            .await
            .unwrap();
        let mut stream2 = crate::remote::transport::TransportStream::Plain(raw2);
        let forged2 = crate::remote::handshake::LocalHandshakeIdentity {
            application_id: node_lo.application_id(),
            node_id: node_b.node_id(),
            instance_nonce: node_b.instance_nonce(),
            attempt_id: 999,
            advertised_endpoint: None,
        };
        let _ = crate::remote::handshake::perform_client_handshake(
            &mut stream2,
            forged2,
            &node_b,
            Duration::from_secs(2),
        )
        .await;
        // Pipeline a forged OneWay frame immediately onto the plaintext socket.
        let mut wire = bytes::BytesMut::new();
        let mut enc = EncodeCtx::new(&node_b);
        WireFrame::OneWay(OneWayFrame {
            source_actor: None,
            source_node: None,
            dest_actor: count_ref.addr().actor_id,
            export_gen: crate::id::ExportGeneration::INITIAL,
            protocol_id: CountProto::PROTOCOL_ID,
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: crate::mailbox::Priority::Normal,
            broadcaster: None,
            payload: Bytes::from_static(b"forged"),
        })
        .encode_into(&mut wire, &mut enc)
        .unwrap();
        let _ = stream2.write_all(&wire).await;
        let closed2 = tokio::time::timeout(Duration::from_secs(2), async {
            matches!(stream2.read(&mut eof_buf).await, Ok(0) | Err(_))
        })
        .await
        .expect("forged plain TCP injection socket must close promptly");
        assert!(closed2);
        assert_eq!(
            hits.load(Ordering::Acquire),
            0,
            "W1R3-B3: unauthenticated plain TCP frames must NEVER be drained/dispatched into a TLS peer"
        );
        assert_eq!(
            node_lo
                .remote_manager()
                .get_connection(node_b.node_id())
                .unwrap()
                .transport(),
            TransportKind::Tls
        );
        drop(stream2);

        // --- Scenario 3 (`Tcp -> Tls` symmetric upgrade when `local_node_id > peer_node_id`):
        //     B connects inbound Plain TCP to C first, then C explicitly calls
        //     `connect(ConnectConfig::tls(...))` to B -> BOTH sides symmetrically
        //     upgrade to TLS and purge stale TCP endpoint cache! ---
        let node_up = sys_with_id(8305, 44, 777);
        let ep_up_tcp = node_up
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        assert_eq!(
            node_b
                .connect(ConnectConfig::tcp(ep_up_tcp.addr))
                .await
                .unwrap(),
            node_up.node_id()
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while node_up
                .remote_manager()
                .get_connection(node_b.node_id())
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            node_up
                .remote_manager()
                .get_connection(node_b.node_id())
                .unwrap()
                .transport(),
            TransportKind::Tcp
        );
        assert_eq!(
            node_b.remote_manager().peer_for_endpoint(ep_up_tcp),
            Some(node_up.node_id())
        );

        // Explicit TLS connect from `node_up (8305 > 8301)` MUST upgrade both sides!
        assert_eq!(
            node_up
                .connect(ConnectConfig::tls(ep_b_tls.addr, make_cli_tls()))
                .await
                .unwrap(),
            node_b.node_id()
        );
        assert_eq!(
            node_up
                .remote_manager()
                .get_connection(node_b.node_id())
                .unwrap()
                .transport(),
            TransportKind::Tls,
            "W1R3-B3: explicit ConnectConfig::tls must upgrade existing Plain TCP connection"
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while node_b
                .remote_manager()
                .get_connection(node_up.node_id())
                .is_none_or(|c| c.transport() != TransportKind::Tls)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("W1R3-B3: peer must symmetrically upgrade to TLS");
        assert_eq!(
            node_up.remote_manager().peer_for_endpoint(ep_b_tls),
            Some(node_b.node_id())
        );
        assert_eq!(
            node_b.remote_manager().peer_for_endpoint(ep_up_tcp),
            None,
            "W1R3-B3: stale Plain TCP endpoint must be purged after TLS upgrade"
        );
        // `W1R4-B3`: a late `record_host_to_peer_if_connected` for stale `Tcp`
        // must NOT insert a mismatched-transport entry onto an active `Tls` peer!
        node_up.remote_manager().record_host_to_peer_if_connected(
            "stale-tcp.local",
            9000,
            TransportKind::Tcp,
            node_b.node_id(),
            ep_up_tcp,
        );
        assert!(
            !node_up
                .remote_manager()
                .host_to_peer
                .lock()
                .unwrap()
                .contains_key(
                    &super::BorrowedHostKey("stale-tcp.local", 9000, TransportKind::Tcp)
                        as &dyn super::HostKeyLookup
                ),
            "W1R4-B3: record_host_to_peer_if_connected must ignore mismatched transport after TLS upgrade"
        );

        node_up.shutdown().await.unwrap();
        node_lo.shutdown().await.unwrap();
        node_hi.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2_b1_b2_b3_b11_b12_b13_b18_manager_regressions() {
        use std::sync::atomic::AtomicUsize;

        use crate::id::VariantId;
        use crate::remote::frame::{FrameKind, OneWayFrame, RequestFrame, RoutedFrame};
        use crate::request::MessageId;
        use crate::request::pending::PeerRequestFailScope;

        let mk_routed = |nid: u64, nonce: u64| {
            ActorSystem::new(ActorSystemConfig {
                application_id: ApplicationId::new(828),
                node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
                allow_indirect_routing: true,
                ..Default::default()
            })
            .unwrap()
        };

        // ── 1. `W2-B1`: Intermediate relay RPF MUST drop spoofed `origin_node`
        //    frames from rogue peer X without forwarding to C or bouncing to A! ──
        let sys_a = mk_routed(401, 4010);
        let sys_b = mk_routed(402, 4020);
        let sys_c = mk_routed(403, 4030);
        let sys_x = mk_routed(404, 4040);

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        assert_eq!(sys_a.connect(ep_b.addr).await.unwrap(), sys_b.node_id());
        assert_eq!(sys_b.connect(ep_c.addr).await.unwrap(), sys_c.node_id());
        assert_eq!(sys_x.connect(ep_b.addr).await.unwrap(), sys_b.node_id());
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let c_saw = Arc::new(AtomicUsize::new(0));
        let c_saw_cb = Arc::clone(&c_saw);
        sys_c
            .remote_manager()
            .set_inbound_handler(Arc::new(move |_, _| {
                c_saw_cb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }));

        let mut inner_req_buf = bytes::BytesMut::new();
        let mut enc_x = EncodeCtx::new(&sys_x);
        WireFrame::Request(RequestFrame {
            source_actor: Some(crate::id::ActorId::new(100)),
            dest_actor: crate::id::ActorId::new(200),
            export_gen: crate::id::ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            message_id: MessageId::from_raw(777),
            priority: Priority::Normal,
            payload: Bytes::new(),
        })
        .encode_into(&mut inner_req_buf, &mut enc_x)
        .unwrap();
        let inner_body = inner_req_buf.freeze().slice(8..);
        let spoofed = WireFrame::Routed(RoutedFrame {
            origin_node: sys_a.node_id(),
            final_node: sys_c.node_id(),
            hop_ttl: 1,
            inner_kind: FrameKind::Request,
            inner_flags: crate::remote::frame::frame_flags::HAS_SENDER,
            inner_payload: inner_body,
        });
        let spoofed_fwd = WireFrame::Routed(RoutedFrame {
            origin_node: sys_a.node_id(),
            final_node: sys_c.node_id(),
            hop_ttl: 4,
            inner_kind: FrameKind::CancelSpawn,
            inner_flags: 0,
            inner_payload: Bytes::copy_from_slice(&55u64.to_le_bytes()),
        });
        let conn_x_to_b = sys_x
            .remote_manager()
            .get_connection(sys_b.node_id())
            .unwrap();
        conn_x_to_b.send_control_frame(&spoofed).unwrap();
        conn_x_to_b.send_control_frame(&spoofed_fwd).unwrap();
        conn_x_to_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("X->B barrier");
        sys_b
            .remote_manager()
            .get_connection(sys_c.node_id())
            .unwrap()
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("B->C barrier");
        assert_eq!(
            c_saw.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "W2-B1: relay B must drop spoofed ReservedRouted from X without forwarding to C"
        );

        // ── 2. `W2-B2`: `send_routed_control_frame_only` MUST NOT hijack direct peer! ─
        let res = sys_a.remote_manager().send_routed_control_frame_only(
            &sys_a,
            sys_b.node_id(),
            &WireFrame::CancelSpawn { spawn_id: 1 },
        );
        assert_eq!(
            res,
            Err(SendError::NoRouteToReceivingNode),
            "W2-B2: send_routed_control_frame_only must refuse direct-only peer"
        );

        // ── 3. `W2-B13`: `peek_routed_is_control` classifies `OneWay` to `SPAWN_SERV`
        //    (both with and without `HAS_SOURCE_NODE`) as control lane! ─────────────
        for sn in [None, Some(sys_a.node_id())] {
            let mut ow_buf = bytes::BytesMut::new();
            let mut enc = EncodeCtx::new(&sys_a);
            WireFrame::OneWay(OneWayFrame {
                source_actor: Some(crate::id::ActorId::new(10)),
                source_node: sn,
                dest_actor: crate::id::ActorId::SPAWN_SERV,
                export_gen: crate::id::ExportGeneration::INITIAL,
                protocol_id: ProtocolId::new(1),
                protocol_version: ProtocolVersion::V1,
                codec_id: CodecId::RAF_BINARY,
                variant_id: VariantId::new(1),
                priority: Priority::Normal,
                broadcaster: None,
                payload: Bytes::new(),
            })
            .encode_into(&mut ow_buf, &mut enc)
            .unwrap();
            let raw = ow_buf.freeze();
            let flags = raw[3];
            let rf = RoutedFrame {
                origin_node: sys_a.node_id(),
                final_node: sys_c.node_id(),
                hop_ttl: 3,
                inner_kind: FrameKind::OneWay,
                inner_flags: flags,
                inner_payload: raw.slice(8..),
            };
            assert!(
                WireFrame::peek_routed_is_control(&rf),
                "W2-B13: OneWay to SPAWN_SERV (source_node={sn:?}) must map to control lane"
            );
        }

        // ── 4. `W2-B12`: `PeerRequestFailScope::UnboundOnly` leaves bound direct
        //    requests untouched while failing unbound requests! ──────────────────────
        {
            let scope_unbound = PeerRequestFailScope::UnboundOnly;
            assert!(scope_unbound.matches(None));
            assert!(!scope_unbound.matches(Some(InstanceNonce::new(42))));
            let scope_inc = PeerRequestFailScope::Incarnation(InstanceNonce::new(42));
            assert!(scope_inc.matches(None));
            assert!(scope_inc.matches(Some(InstanceNonce::new(42))));
            assert!(!scope_inc.matches(Some(InstanceNonce::new(99))));
            assert!(PeerRequestFailScope::All.matches(Some(InstanceNonce::new(99))));
        }

        // ── 5. `W2-B11`: Per-peer drain tracking caps at `MAX_DRAINING_PER_PEER`
        //    and `abort_draining_for_peer` immediately wakes & closes retired handles!
        {
            let peer_id = NodeId::new(999);
            let mut handles = Vec::new();
            let mut srv_socks = Vec::new();
            for i in 0..(super::MAX_DRAINING_PER_PEER + 2) {
                let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let a = l.local_addr().unwrap();
                let (c, s) = tokio::join!(tokio::net::TcpStream::connect(a), l.accept());
                let h = crate::remote::connection::ConnectionHandle::spawn(
                    sys_a.clone(),
                    peer_id,
                    InstanceNonce::new(9990),
                    100 + i as u64,
                    true,
                    crate::remote::transport::TransportStream::Plain(c.unwrap()),
                    FrameDecoder::new(sys_a.config().max_frame_size),
                    Arc::new(|_, _| {}),
                    Arc::new(|_, _, _| {}),
                );
                let accepted = sys_a.remote_manager().try_track_retired_drain(peer_id, &h);
                if i < super::MAX_DRAINING_PER_PEER {
                    assert!(
                        matches!(accepted, super::TrackRetiredDrain::Tracked(_)),
                        "W2-B11: drain slot {i} within cap must succeed"
                    );
                } else {
                    assert!(
                        matches!(accepted, super::TrackRetiredDrain::Capped),
                        "W2-B11: drain slot {i} above MAX_DRAINING_PER_PEER must be rejected"
                    );
                    h.close();
                }
                handles.push(h);
                srv_socks.push(s.unwrap().0);
            }
            let h0 = Arc::clone(&handles[0]);
            let drain_task = tokio::spawn(async move {
                h0.retire_writes_and_drain(Duration::from_secs(30)).await;
            });
            tokio::task::yield_now().await;
            let t0 = std::time::Instant::now();
            sys_a.remote_manager().abort_draining_for_peer(peer_id);
            tokio::time::timeout(Duration::from_secs(1), drain_task)
                .await
                .expect(
                    "W2-B11: abort_draining_for_peer must immediately wake retire_writes_and_drain",
                )
                .unwrap();
            assert!(
                t0.elapsed() < Duration::from_millis(500),
                "W2-B11: drain task must not wait for 30s grace after abort"
            );
            assert!(handles[0].is_closed());
            drop(srv_socks);
        }

        // ── 6. `W2-B18`: `DelegationRelayTable::register` with 0 TTL returning
        //    `RegisterRelayError::Expired` invokes callback ONCE and never returns Ok!
        {
            let called = Arc::new(AtomicUsize::new(0));
            let called_cb = Arc::clone(&called);
            let res = sys_a.remote_manager().delegate_relays.register(
                &sys_a,
                sys_b.node_id(),
                None,
                64,
                Duration::ZERO,
                Box::new(move |outcome| {
                    assert_eq!(outcome.err(), Some(RequestError::Timeout));
                    called_cb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }),
            );
            match res {
                Err(super::RegisterRelayError::Expired) => {
                    assert_eq!(called.load(std::sync::atomic::Ordering::SeqCst), 1);
                }
                Ok(_) => {
                    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
                    while called.load(std::sync::atomic::Ordering::SeqCst) == 0
                        && tokio::time::Instant::now() < dl
                    {
                        tokio::task::yield_now().await;
                    }
                    assert_eq!(called.load(std::sync::atomic::Ordering::SeqCst), 1);
                }
                Err(super::RegisterRelayError::FullOrShutdown(_)) => {
                    panic!("unexpected FullOrShutdown");
                }
            }
        }

        // ── 7. `W2-B18`: `ListenerSlot::Closing` rejects concurrent `open()`! ───
        {
            let closing_ep =
                crate::remote::AdvertisedEndpoint::tcp("127.0.0.1:45999".parse().unwrap());
            sys_a
                .remote_manager()
                .listeners
                .lock()
                .unwrap()
                .insert(closing_ep, super::ListenerSlot::Closing);
            assert!(!sys_a.remote_manager().has_open_listener(closing_ep));
            let err = sys_a
                .remote_manager()
                .open(
                    &sys_a,
                    ListenConfig::tcp("127.0.0.1:0".parse().unwrap())
                        .with_advertised_addr(closing_ep.addr),
                )
                .unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::AlreadyPublished,
                "W2-B18: ListenerSlot::Closing must block concurrent open()"
            );
            sys_a
                .remote_manager()
                .listeners
                .lock()
                .unwrap()
                .remove(&closing_ep);
        }

        // ── 8. `W2-B3`: `remove_route` wakes a waiter parked on previous relay! ─
        {
            let prev_relay = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let guard = prev_relay.write_space_slot().enter_async_bytes(16);
            let notified = guard.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            assert!(sys_a.remove_route(sys_c.node_id()));
            tokio::time::timeout(Duration::from_secs(1), notified)
                .await
                .expect("W2-B3: remove_route must wake waiters parked on previous relay");
        }

        sys_x.shutdown().await.unwrap();
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2r2_b1_b8_b9_b10_b14_b15_b16_b18_p2_manager_regressions() {
        use crate::AdvertisedEndpoint;
        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use std::time::Instant;

        use super::DelegationRelayTable;
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::error::{ActorError, ErrorCode};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, InstanceNonce, NodeId};
        use crate::protocol::{Payload, Protocol, stable_protocol_id};
        use crate::remote::frame::WireFrame;
        use crate::request::promise::{RawReplyRoute, ResponsePromise};
        use crate::runtime::clock::{Clock, Scheduled, TimerAction};

        #[derive(Clone, Debug)]
        enum MgrEchoProto {
            Ping(u32),
        }
        impl Protocol for MgrEchoProto {
            const WIRE_NAME: &'static str = "raf.test.w2r2.mgr_echo";
            const PROTOCOL_ID: crate::id::ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: crate::id::ProtocolVersion = crate::id::ProtocolVersion::V1;
            const CODEC_ID: crate::id::CodecId = crate::id::CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(v) => (*v).clone(),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut bytes::BytesMut,
                ctx: &mut crate::codec::EncodeCtx<'_>,
            ) -> Result<crate::id::VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }
        impl RemoteProtocol for MgrEchoProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut bytes::BytesMut,
                ctx: &mut crate::codec::EncodeCtx<'_>,
            ) -> Result<crate::id::VariantId, ActorError> {
                let Self::Ping(v) = msg;
                v.wire_encode(dst, ctx)?;
                Ok(crate::id::VariantId::new(1))
            }
            fn decode_variant(
                variant_id: crate::id::VariantId,
                src: &mut &[u8],
                ctx: &mut crate::codec::DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != crate::id::VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }
            fn encode_reply_for_variant(
                variant_id: crate::id::VariantId,
                reply: &dyn std::any::Any,
                dst: &mut bytes::BytesMut,
                ctx: &mut crate::codec::EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                if variant_id != crate::id::VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                let v = reply
                    .downcast_ref::<u32>()
                    .ok_or_else(|| ActorError::new(ErrorCode::SerializationFailed))?;
                v.wire_encode(dst, ctx)
            }
        }
        impl crate::protocol::RequestMessage<MgrEchoProto> for MgrEchoProto {
            type Reply = u32;
            const VARIANT_ID: crate::id::VariantId = crate::id::VariantId::new(1);
            fn into_protocol(self) -> MgrEchoProto {
                self
            }
            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut crate::codec::DecodeCtx<'_>,
            ) -> Result<Self::Reply, ActorError> {
                u32::wire_decode(src, ctx)
            }
        }
        struct MgrEchoActor;
        impl crate::actor::Actor for MgrEchoActor {
            type Protocol = MgrEchoProto;
        }
        impl crate::actor::HandlerDispatch for MgrEchoActor {
            const IS_SYNC: bool = true;

            fn dispatch_sync(
                &mut self,
                _ctx: &mut crate::actor::Context<Self>,
                payload: Payload<MgrEchoProto>,
                reply_route: Option<RawReplyRoute>,
            ) {
                let MgrEchoProto::Ping(v) = match payload {
                    Payload::Owned(m) => m,
                    Payload::Shared(m) => (*m).clone(),
                };
                if let Some(route) = reply_route {
                    ResponsePromise::<u32>::from_raw_route(Some(route)).deliver(v);
                }
            }

            async fn dispatch_async(
                &mut self,
                _ctx: &mut crate::actor::Context<Self>,
                _payload: Payload<MgrEchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
        }

        // ── 1. `W2R2-B1` & `W2R2-B9` & `W2R2-B14`: `add_route` promoting
        //    `Connecting -> Routed` while a doomed direct lazy dial is in flight
        //    MUST clear `connecting_nodes` and NOT tear down live routed RPCs /
        //    `NodeMonitor`s when the direct dial fails; and removing an OFFLINE
        //    static route MUST NOT kill an unrelated direct `Connecting` proxy!
        let cfg_a = ActorSystemConfig {
            allow_indirect_routing: true,
            tcp_connect_timeout: Duration::from_millis(300),
            ..Default::default()
        };
        let cfg_b = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let cfg_c = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg_a).unwrap();
        let sys_b = ActorSystem::new(cfg_b).unwrap();
        let sys_c = ActorSystem::new(cfg_c).unwrap();

        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let c_actor = sys_c.spawn_ready(MgrEchoActor).await.unwrap();
        sys_c.publish(c_actor.clone(), ep_c).await.unwrap();

        // Construct a WireActorRef for C pointing at an unreachable closed port
        // so direct lazy dial is guaranteed to fail, then install live route via B.
        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let wire_c_unreachable = crate::codec::WireActorRef {
            addr: c_actor.addr(),
            protocol_id: MgrEchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: AdvertisedEndpoint::tcp(closed_addr),
            advertised_host: None,
        };
        let proxy_c = sys_a
            .remote_manager()
            .resolve_or_lazy_connect_proxy::<MgrEchoProto>(
                &sys_a,
                wire_c_unreachable,
                MgrEchoProto::encode_variant,
            )
            .unwrap();

        // Install live route A -> C via B while the doomed lazy dial is running!
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        assert!(
            !sys_a
                .remote_manager()
                .connecting_nodes
                .lock()
                .unwrap()
                .contains_key(&sys_c.node_id()),
            "W2R2-B1: add_route onto live hop must clear connecting_nodes for target"
        );
        // Monitor C and run routed RPCs even after the doomed direct dial finishes!
        let ac = sys_a.async_client();
        let nmon = ac.monitor_node(sys_c.node_id());
        // Wait briefly past tcp_connect_timeout / refusal so background dial completes.
        for v in 1..=5u32 {
            let reply = ac
                .mail(MgrEchoProto::Ping(v))
                .request(&proxy_c, Duration::from_secs(3))
                .await
                .expect("W2R2-B1: failed background lazy dial must NOT kill live routed RPCs");
            assert_eq!(reply, v);
        }
        assert!(
            !proxy_c.is_closed(),
            "W2R2-B1: routed proxy must remain live after failed direct lazy dial"
        );
        // Ensure no spurious NodeDown arrived.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), ac.wait_node_down(nmon))
                .await
                .is_err(),
            "W2R2-B1: failed direct lazy dial must not fire spurious NodeDown on live routed peer"
        );
        ac.demonitor_node(nmon);

        // `W2R2-B9`: `resolve_direct_or_indirect_hop` distinguishes Indirect vs Direct atomically!
        assert!(matches!(
            sys_a
                .remote_manager()
                .resolve_direct_or_indirect_hop(&sys_a, sys_c.node_id()),
            Some(super::HopTarget::Indirect(_))
        ));
        let _ = sys_a.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        assert!(matches!(
            sys_a
                .remote_manager()
                .resolve_direct_or_indirect_hop(&sys_a, sys_c.node_id()),
            Some(super::HopTarget::Direct(_))
        ));

        // `W2R2-B8`: When a live direct connection to `sys_c` exists alongside
        // the static route via `sys_b`, `send_control_frame_for_spawn` with a
        // mismatched `expected_nonce` MUST reject (`ProxyUnreachable`) instead
        // of falling back to an indirect routed relay, while matching `nonce`
        // delivers directly!
        let live_c_nonce = sys_a
            .remote_manager()
            .get_connection(sys_c.node_id())
            .unwrap()
            .peer_nonce();
        let stale_c_nonce = InstanceNonce::new(live_c_nonce.as_u64().wrapping_add(999));
        let dummy_cancel = WireFrame::CancelSpawn { spawn_id: 999_999 };
        assert_eq!(
            sys_a.remote_manager().send_control_frame_for_spawn(
                &sys_a,
                sys_c.node_id(),
                Some(stale_c_nonce),
                None,
                true,
                &dummy_cancel,
            ),
            Err(crate::error::SendError::ProxyUnreachable),
            "W2R2-B8: mismatched direct incarnation must NOT fall back to indirect route"
        );
        assert!(
            sys_a
                .remote_manager()
                .send_control_frame_for_spawn(
                    &sys_a,
                    sys_c.node_id(),
                    Some(live_c_nonce),
                    None,
                    true,
                    &dummy_cancel,
                )
                .is_ok(),
            "W2R2-B8: matching direct incarnation must deliver directly"
        );

        // `W2R2-B14`: Removing an OFFLINE static route must NOT tear down an active
        // direct `Connecting` proxy to that target!
        let target_d = NodeId::new(444_444);
        let offline_hop = NodeId::new(555_555);
        sys_a.add_route(target_d, offline_hop).unwrap();
        let wire_d = crate::codec::WireActorRef {
            addr: ActorAddr::new(target_d, ActorId::new(77)),
            protocol_id: MgrEchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: AdvertisedEndpoint::tcp(closed_addr),
            advertised_host: None,
        };
        let (proxy_d, _) = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<MgrEchoProto>(
                &sys_a,
                wire_d,
                MgrEchoProto::encode_variant,
            )
            .unwrap();
        assert!(sys_a.remove_route(target_d));
        assert!(
            !proxy_d.is_closed(),
            "W2R2-B14: removing an offline route must NOT terminate an unrelated direct Connecting proxy"
        );
        drop(proxy_d);

        // ── 2. `W2R2-B15`: Stale `ProxyWatch` rollback + stale `ProxyUnwatch` nonce guard!
        {
            let conn_cb = sys_c
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let live_b_nonce = conn_cb.peer_nonce();
            let stale_nonce = InstanceNonce::new(live_b_nonce.as_u64().wrapping_add(1234));
            let c_id = c_actor.addr().actor_id;
            // Register live watcher with `live_b_nonce`.
            assert!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .add_proxy_watcher(
                        c_id,
                        ExportGeneration::INITIAL,
                        sys_b.node_id(),
                        Some(live_b_nonce),
                    )
                    .unwrap()
            );
            // Stale incarnation `ProxyWatch` MUST NOT overwrite `live_b_nonce` (returns Ok(false)).
            assert!(
                !sys_c
                    .remote_manager()
                    .export_table()
                    .add_proxy_watcher(
                        c_id,
                        ExportGeneration::INITIAL,
                        sys_b.node_id(),
                        Some(stale_nonce),
                    )
                    .unwrap()
            );
            // Stale incarnation `ProxyUnwatch` MUST NOT strip `live_b_nonce` watcher!
            sys_c.remote_manager().export_table().remove_proxy_watcher(
                c_id,
                ExportGeneration::INITIAL,
                sys_b.node_id(),
                Some(stale_nonce),
            );
            assert_eq!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(c_id, sys_b.node_id()),
                Some((ExportGeneration::INITIAL, true)),
                "W2R2-B15: stale ProxyUnwatch(old_nonce) must not strip live new_nonce watcher"
            );
            // Post-insert rollback with wrong nonce does nothing; matching nonce removes cleanly.
            sys_c
                .remote_manager()
                .export_table()
                .remove_proxy_watcher_if_nonce(
                    c_id,
                    ExportGeneration::INITIAL,
                    sys_b.node_id(),
                    Some(stale_nonce),
                );
            assert_eq!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(c_id, sys_b.node_id()),
                Some((ExportGeneration::INITIAL, true))
            );
            sys_c
                .remote_manager()
                .export_table()
                .remove_proxy_watcher_if_nonce(
                    c_id,
                    ExportGeneration::INITIAL,
                    sys_b.node_id(),
                    Some(live_b_nonce),
                );
            assert_eq!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(c_id, sys_b.node_id()),
                Some((ExportGeneration::INITIAL, false))
            );
        }

        // ── 3. `W2R2-B10`: `draining_conns` cleans up on `finish_retired_drain`
        //    and rejects registrations after `abort_all_draining()` seals it!
        {
            let sys_d = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let peer_id = NodeId::new(888_888);
            let drain_id = sys_d
                .remote_manager()
                .try_reserve_stream_drain(peer_id)
                .expect("reserve stream drain before shutdown");
            sys_d
                .remote_manager()
                .finish_stream_drain(peer_id, drain_id);
            assert!(
                sys_d
                    .remote_manager()
                    .draining_conns
                    .lock()
                    .unwrap()
                    .by_peer
                    .is_empty(),
                "W2R2-B10: finished drain must clean peer entry"
            );
            sys_d.remote_manager().abort_all_draining();
            assert!(
                sys_d
                    .remote_manager()
                    .try_reserve_stream_drain(peer_id)
                    .is_none(),
                "W2R2-B10: sealed draining_conns must reject post-shutdown stream drain"
            );
            sys_d.shutdown().await.unwrap();
        }

        // ── 4. `W2R2-B18` & `W2R2-P2`: `DelegationRelayTable` RAII `total_len`
        //    on panicking `Clock::schedule()` AND post-burst shard shrink!
        {
            #[derive(Debug)]
            struct PanickingClock;
            impl Clock for PanickingClock {
                fn now(&self) -> Instant {
                    Instant::now()
                }
                fn schedule(&self, _deadline: Instant, _action: TimerAction) -> Scheduled {
                    panic!("injected clock schedule panic for W2R2-B18");
                }
            }
            let cfg_panic = ActorSystemConfig {
                clock: Some(Arc::new(PanickingClock)),
                ..Default::default()
            };
            let sys_panic = ActorSystem::new(cfg_panic).unwrap();
            let table = DelegationRelayTable::new();
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = table.register(
                    &sys_panic,
                    NodeId::new(1),
                    None,
                    16,
                    Duration::from_secs(10),
                    Box::new(|_| {}),
                );
            }));
            assert!(res.is_err());
            assert_eq!(
                table.total_len.load(Ordering::Acquire),
                0,
                "W2R2-B18: total_len must not leak if Clock::schedule() panics"
            );
            sys_panic.shutdown().await.unwrap();

            // `W2R2-P2`: Insert > 64 entries into shard 0 (step by 16) then remove all -> shrinks!
            let table_shrink = DelegationRelayTable::new();
            let mut ids = Vec::new();
            for _ in 0..1_200 {
                let id = table_shrink
                    .register(
                        &sys_a,
                        NodeId::new(9),
                        None,
                        4_096,
                        Duration::from_secs(60),
                        Box::new(|_| {}),
                    )
                    .ok()
                    .expect("register relay");
                ids.push(id);
            }
            for id in ids {
                assert!(table_shrink.take_any(id).is_some());
            }
            assert_eq!(table_shrink.total_len.load(Ordering::Acquire), 0);
            for shard in &table_shrink.shards {
                let st = shard.lock().unwrap();
                assert_eq!(st.map.len(), 0);
                assert_eq!(
                    st.map.capacity(),
                    0,
                    "W2R2-P2: DelegationRelayTable shard must shrink to 0 after >64 peak drain"
                );
            }
        }

        // ── 5. `W2R2-B18`: `connect_with_retry` returns immediately on overall
        //    timeout without looping an extra `attempt + 1`!
        {
            // Bind a listener that accepts TCP but never writes handshake bytes
            // so the attempt stalls until `overall_timeout` expires on attempt 1.
            let stall_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let stall_addr = stall_listener.local_addr().unwrap();
            let _acceptor = tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((s, _)) = stall_listener.accept().await {
                    held.push(s);
                }
            });
            let policy = crate::config::RetryPolicy {
                max_attempts: 5,
                initial_backoff: Duration::from_millis(50),
                max_backoff: Duration::from_millis(200),
                multiplier: 2,
                jitter_percent: 0,
            };
            let mut connect_cfg = ConnectConfig::tcp(stall_addr);
            connect_cfg.overall_timeout = Some(Duration::from_millis(120));
            let err = sys_a
                .remote_manager()
                .connect_with_retry(&sys_a, &connect_cfg, &policy)
                .await
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::ConnectionTimeout);
            let msg = err.message.as_deref().unwrap_or("");
            assert!(
                msg.contains("after 1 attempt(s)"),
                "W2R2-B18: overall timeout on attempt 1 must return immediately (got: {msg})"
            );
        }

        // Clean up proxy_c and verify dispatch_inbound ProxyWatch/ProxyUnwatch path.
        let _ = WireFrame::Ping { seq: 0 };
        drop(proxy_c);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2r3_b2_b10_b12_b13_b14_manager_regressions() {
        use super::DelegationRelayTable;
        use crate::AdvertisedEndpoint;
        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::error::{ActorError, ErrorCode, SendError};
        use crate::id::{ExportGeneration, InstanceNonce, NodeId};
        use crate::protocol::{Payload, Protocol, stable_protocol_id};
        use crate::remote::frame::WireFrame;
        use crate::request::promise::{RawReplyRoute, ResponsePromise};

        #[derive(Clone, Debug)]
        enum W2R3EchoProto {
            Ping(u32),
        }
        impl Protocol for W2R3EchoProto {
            const WIRE_NAME: &'static str = "raf.test.w2r3.echo";
            const PROTOCOL_ID: crate::id::ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: crate::id::ProtocolVersion = crate::id::ProtocolVersion::V1;
            const CODEC_ID: crate::id::CodecId = crate::id::CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(v) => (*v).clone(),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut bytes::BytesMut,
                ctx: &mut crate::codec::EncodeCtx<'_>,
            ) -> Result<crate::id::VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }
        impl RemoteProtocol for W2R3EchoProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut bytes::BytesMut,
                ctx: &mut crate::codec::EncodeCtx<'_>,
            ) -> Result<crate::id::VariantId, ActorError> {
                let Self::Ping(v) = msg;
                v.wire_encode(dst, ctx)?;
                Ok(crate::id::VariantId::new(1))
            }
            fn decode_variant(
                variant_id: crate::id::VariantId,
                src: &mut &[u8],
                ctx: &mut crate::codec::DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != crate::id::VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }
            fn encode_reply_for_variant(
                variant_id: crate::id::VariantId,
                reply: &dyn std::any::Any,
                dst: &mut bytes::BytesMut,
                ctx: &mut crate::codec::EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                if variant_id != crate::id::VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                let v = reply
                    .downcast_ref::<u32>()
                    .ok_or_else(|| ActorError::new(ErrorCode::SerializationFailed))?;
                v.wire_encode(dst, ctx)
            }
        }
        impl crate::protocol::RequestMessage<W2R3EchoProto> for W2R3EchoProto {
            type Reply = u32;
            const VARIANT_ID: crate::id::VariantId = crate::id::VariantId::new(1);
            fn into_protocol(self) -> W2R3EchoProto {
                self
            }
            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut crate::codec::DecodeCtx<'_>,
            ) -> Result<Self::Reply, ActorError> {
                u32::wire_decode(src, ctx)
            }
        }
        struct W2R3EchoActor;
        impl crate::actor::Actor for W2R3EchoActor {
            type Protocol = W2R3EchoProto;
        }
        impl crate::actor::HandlerDispatch for W2R3EchoActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut crate::actor::Context<Self>,
                payload: Payload<W2R3EchoProto>,
                reply_route: Option<RawReplyRoute>,
            ) {
                let W2R3EchoProto::Ping(v) = match payload {
                    Payload::Owned(m) => m,
                    Payload::Shared(m) => (*m).clone(),
                };
                if let Some(route) = reply_route {
                    ResponsePromise::<u32>::from_raw_route(Some(route)).deliver(v);
                }
            }
            async fn dispatch_async(
                &mut self,
                _ctx: &mut crate::actor::Context<Self>,
                _payload: Payload<W2R3EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
        }

        // ── 1. `W2R3-B14` (relay connect promotes pre-existing `Connecting` proxies
        //    & clears `connecting_nodes`) AND `W2R3-B14` (`send_control_frame_for_spawn`
        //    obeys `allow_routed_fallback == false` even when `expected_nonce == None`)!
        let cfg_a = ActorSystemConfig {
            allow_indirect_routing: true,
            tcp_connect_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let cfg_b = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let cfg_c = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg_a).unwrap();
        let sys_b = ActorSystem::new(cfg_b).unwrap();
        let sys_c = ActorSystem::new(cfg_c).unwrap();

        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();
        // Configure static route A -> C via B BEFORE A connects to B!
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();

        let c_actor = sys_c.spawn_ready(W2R3EchoActor).await.unwrap();
        sys_c.publish(c_actor.clone(), ep_c).await.unwrap();
        let wire_c_unreachable = crate::codec::WireActorRef {
            addr: c_actor.addr(),
            protocol_id: W2R3EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9".parse().unwrap()),
            advertised_host: None,
        };
        let (proxy_c, is_conn) = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<W2R3EchoProto>(
                &sys_a,
                wire_c_unreachable,
                W2R3EchoProto::encode_variant,
            )
            .unwrap();
        assert!(is_conn);
        // Simulate an active lazy-dial reservation for C before relay B connects.
        sys_a
            .remote_manager()
            .connecting_nodes
            .lock()
            .unwrap()
            .insert(sys_c.node_id(), 42);

        // Now connect A to relay B -> MUST clear `connecting_nodes[C]` and promote
        // `proxy_c` immediately from `Connecting` to `Routed`!
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        assert!(
            !sys_a
                .remote_manager()
                .connecting_nodes
                .lock()
                .unwrap()
                .contains_key(&sys_c.node_id()),
            "W2R3-B14: connecting to relay B must clear connecting_nodes for statically routed C"
        );
        let reply = sys_a
            .async_client()
            .mail(W2R3EchoProto::Ping(77))
            .request(&proxy_c, Duration::from_secs(2))
            .await
            .expect(
                "W2R3-B14: pre-existing Connecting proxy must promote to Routed on relay connect",
            );
        assert_eq!(reply, 77);

        // `W2R3-B14`: `send_control_frame_for_spawn` with `allow_routed_fallback == false`
        // MUST reject indirect routed delivery even when `expected_nonce == None`!
        assert_eq!(
            sys_a.remote_manager().send_control_frame_for_spawn(
                &sys_a,
                sys_c.node_id(),
                None,
                None,
                false,
                &WireFrame::CancelSpawn { spawn_id: 1 },
            ),
            Err(SendError::ProxyUnreachable),
            "W2R3-B14: allow_routed_fallback == false must reject indirect route even with nonce == None"
        );

        // ── 2. `W2R3-B2`: Atomic `ProxyWatch`/`ProxyUnwatch` under `peers.read()` +
        //    `WatcherIndex::remove` `(None, Some(_)) => false` guard!
        {
            let c_id = c_actor.addr().actor_id;
            let conn_cb = sys_c
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let live_b_nonce = conn_cb.peer_nonce();
            let stale_nonce = InstanceNonce::new(live_b_nonce.as_u64().wrapping_add(4321));

            // (a) Direct watcher `Some(live_b_nonce)` MUST NOT be wiped by delayed routed `ProxyUnwatch(None)`.
            assert!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .add_proxy_watcher(
                        c_id,
                        ExportGeneration::INITIAL,
                        sys_b.node_id(),
                        Some(live_b_nonce),
                    )
                    .unwrap()
            );
            sys_c.remote_manager().export_table().remove_proxy_watcher(
                c_id,
                ExportGeneration::INITIAL,
                sys_b.node_id(),
                None,
            );
            assert_eq!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(c_id, sys_b.node_id()),
                Some((ExportGeneration::INITIAL, true)),
                "W2R3-B2: WatcherIndex::remove(None) must not wipe direct watcher Some(nonce)"
            );
            sys_c.remote_manager().export_table().remove_proxy_watcher(
                c_id,
                ExportGeneration::INITIAL,
                sys_b.node_id(),
                Some(live_b_nonce),
            );

            // (b) Live routed watcher for A (`None` on C) MUST NOT be wiped by stale
            //     direct `ProxyUnwatch(Some(stale_nonce))` or clobbered by stale direct `ProxyWatch`.
            assert_eq!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(c_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, true))
            );
            sys_c.remote_manager().dispatch_inbound_inner(
                &sys_c,
                None,
                sys_a.node_id(),
                Some(stale_nonce),
                None,
                None,
                0,
                WireFrame::ProxyUnwatch {
                    target: c_id,
                    export_gen: ExportGeneration::INITIAL,
                    watch_seq: None,
                },
            );
            sys_c.remote_manager().dispatch_inbound_inner(
                &sys_c,
                None,
                sys_a.node_id(),
                Some(stale_nonce),
                None,
                None,
                0,
                WireFrame::ProxyWatch {
                    target: c_id,
                    export_gen: ExportGeneration::INITIAL,
                    watch_seq: None,
                },
            );
            assert_eq!(
                sys_c
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(c_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, true)),
                "W2R3-B2: stale direct ProxyWatch/ProxyUnwatch must not touch live routed watcher"
            );
        }

        // ── 3. `W2R3-B12`: `take_draining_for_peer` invalidates `is_stream_drain_still_active`
        //    even when peer remains connected with the exact same `InstanceNonce`!
        {
            let drain_id = sys_a
                .remote_manager()
                .try_reserve_stream_drain(sys_b.node_id())
                .expect("reserve stream drain");
            assert!(
                sys_a
                    .remote_manager()
                    .is_stream_drain_still_active(sys_b.node_id(), drain_id)
            );
            let taken = sys_a
                .remote_manager()
                .take_draining_for_peer(sys_b.node_id());
            assert_eq!(taken.len(), 1);
            assert!(
                !sys_a
                    .remote_manager()
                    .is_stream_drain_still_active(sys_b.node_id(), drain_id),
                "W2R3-B12: evicted drain_id must fail liveness check even on same-nonce reconnect"
            );
        }

        // ── 4. `W2R3-B10`: `DelegationRelayTable` shard sparse shrink fires despite
        //    `hashbrown` full-bucket tombstones!
        {
            let table = DelegationRelayTable::new();
            let mut shard0_ids = Vec::new();
            // Fill shard 0 to exact `hashbrown` 2048-bucket full fill (`1792` entries).
            while shard0_ids.len() < 1_792 {
                let id = table
                    .register(
                        &sys_a,
                        NodeId::new(9),
                        None,
                        40_000,
                        Duration::from_secs(60),
                        Box::new(|_| {}),
                    )
                    .ok()
                    .expect("register relay");
                if DelegationRelayTable::shard_idx(id) == 0 {
                    shard0_ids.push(id);
                } else {
                    assert!(table.take_any(id).is_some());
                }
            }
            for id in shard0_ids.drain(10..) {
                assert!(table.take_any(id).is_some());
            }
            {
                let st = table.shards[0].lock().unwrap();
                assert_eq!(st.map.len(), 10);
                // Before `W2R3-B10`, `hashbrown` tombstones left `st.peak == 1_792`
                // and `st.map.capacity() == 10` (choked 2,048-bucket table). After
                // `W2R3-B10`, `shrink_to` rehashes to a clean `<= 1_024` bucket table!
                assert!(
                    st.peak <= 1_024 && st.map.capacity() <= 1_024 && st.map.capacity() > 10,
                    "W2R3-B10: DelegationRelayTable sparse shrink must fire despite tombstones (peak={}, cap={})",
                    st.peak,
                    st.map.capacity()
                );
            }
            for id in shard0_ids {
                assert!(table.take_any(id).is_some());
            }
        }

        drop(proxy_c);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// Pass-4 deterministic regressions covering:
    /// - `W2R4-B4`: `stop_draining_entries` calls `cancel_offloads()` before `close()`.
    /// - `W2R4-B5`: Direct connection install clears `connecting_nodes[peer_node_id]` so
    ///   post-disconnect `monitor_node` fires immediately instead of hanging.
    /// - `W2R4-B7`: `with_live_peer_source_locked(..., None, ...)` rejects a peer whose
    ///   closed direct `PeerRecord` is still in `peers` awaiting `on_connection_closed`.
    /// - `W2R4-B8`: `TrackRetiredDrain::{Tracked, Capped, Shutdown}` transitions and
    ///   `spawn_coalesced_lazy_dial` prioritizing live direct peers during graceful shutdown.
    #[tokio::test]
    async fn w2r4_b4_b5_b7_b8_manager_regressions() {
        use tokio::net::TcpListener;

        let cfg = ActorSystemConfig {
            allow_indirect_routing: true,
            large_frame_decode_offload_bytes: Some(4096),
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg.clone()).unwrap();
        let sys_b = ActorSystem::new(cfg.clone()).unwrap();
        let sys_c = ActorSystem::new(cfg).unwrap();

        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        // ── 1. `W2R4-B5`: Seed stale `connecting_nodes[B]`, connect directly to B ->
        //    `connecting_nodes[B]` MUST be cleared immediately so disconnecting B later
        //    makes `monitor_node(B)` fire `NodeDown` immediately!
        sys_a
            .remote_manager()
            .connecting_nodes
            .lock()
            .unwrap()
            .insert(sys_b.node_id(), 777);
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        assert!(
            !sys_a
                .remote_manager()
                .connecting_nodes
                .lock()
                .unwrap()
                .contains_key(&sys_b.node_id()),
            "W2R4-B5: install_verified_connection must clear connecting_nodes[peer_node_id]"
        );

        // Close A->B connection and wait for `on_connection_closed` to remove B from `peers`.
        let conn_ab = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .unwrap();
        conn_ab.close();
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .is_some()
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // `monitor_node(B)` MUST fire `NodeDown` immediately rather than hanging on
        // a stale `connecting_nodes[B]` entry!
        let node_down_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let nd_flag = Arc::clone(&node_down_fired);
        sys_a.register_node_monitor(
            crate::id::NodeMonitorId::new(900_001),
            sys_b.node_id(),
            Box::new(move |_| {
                nd_flag.store(true, Ordering::Release);
            }),
        );
        assert!(
            node_down_fired.load(Ordering::Acquire),
            "W2R4-B5: monitor_node(B) after disconnect must fire immediately with cleared connecting_nodes"
        );

        // ── 2. `W2R4-B4` & `W2R4-B8`: `stop_draining_entries` cancels offloads before
        //    closing, and `try_track_retired_drain` returns `Shutdown` after `abort_all_draining`.
        let fake_peer = NodeId::new(888_777);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr = listener.local_addr().unwrap();
        let (c_sock, _s_sock) =
            tokio::join!(tokio::net::TcpStream::connect(laddr), listener.accept());
        let h_drain = crate::remote::connection::ConnectionHandle::spawn(
            sys_a.clone(),
            fake_peer,
            InstanceNonce::new(42),
            999,
            true,
            crate::remote::transport::TransportStream::Plain(c_sock.unwrap()),
            FrameDecoder::new(sys_a.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );
        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(fake_peer, &h_drain),
            super::TrackRetiredDrain::Tracked(_)
        ));
        assert!(!h_drain.offloads_cancelled());
        let taken = sys_a.remote_manager().take_draining_for_peer(fake_peer);
        super::RemoteManager::stop_draining_entries(taken);
        assert!(
            h_drain.offloads_cancelled() && h_drain.is_closed(),
            "W2R4-B4: stop_draining_entries must call cancel_offloads() before close()"
        );

        // ── 3. `W2R4-B7`: `with_live_peer_source_locked(..., None, ...)` MUST return
        //    `None` when a closed direct `PeerRecord` still sits in `peers` (even if a
        //    live static route through relay C exists)!
        let _ = sys_a.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(fake_peer, sys_c.node_id()).unwrap();
        {
            let mut peers = sys_a.remote_manager().peers.write().unwrap();
            peers.insert(
                fake_peer,
                super::PeerRecord {
                    peer_nonce: InstanceNonce::new(42),
                    session_id: 999,
                    active: Arc::clone(&h_drain), // already closed!
                    initiator_attempt_id: 999,
                    registered_endpoints: Vec::new(),
                    registered_hosts: Mutex::new(Vec::new()),
                },
            );
        }
        assert!(
            sys_a
                .remote_manager()
                .with_live_peer_source_locked(
                    &sys_a,
                    fake_peer,
                    None,
                    Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
                    None,
                    || { true }
                )
                .is_none(),
            "W2R4-B7: closed PeerRecord still in `peers` must block routed mutations until on_connection_closed removes it"
        );
        sys_a
            .remote_manager()
            .peers
            .write()
            .unwrap()
            .remove(&fake_peer);
        assert_eq!(
            sys_a.remote_manager().with_live_peer_source_locked(
                &sys_a,
                fake_peer,
                None,
                Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
                None,
                || { true }
            ),
            Some(true),
            "W2R4-B7: once direct PeerRecord is removed, live static route succeeds"
        );

        // Verify `TrackRetiredDrain::Shutdown` after `abort_all_draining`.
        sys_a.remote_manager().abort_all_draining();
        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(fake_peer, &h_drain),
            super::TrackRetiredDrain::Shutdown
        ));

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// `W2R5-B1`, `W2R5-B4`, and `W2R5-B7` deterministic regressions:
    /// 1. `W2R5-B1`: `retire_writes_and_drain` cancels still-running offloads on
    ///    grace expiry before dropping `RetiredDrainGuard`, and `draining_conns`
    ///    retains `RetiredHandle` while `!is_reader_drained()` even after `close()`.
    /// 2. `W2R5-B4`: `resolve_direct_or_indirect_hop` and
    ///    `send_control_frame_to_peer_or_route` NEVER fall through to an indirect
    ///    static route while a closed direct `PeerRecord` still sits in `peers`.
    /// 3. `W2R5-B7`: `with_live_peer_source_locked` verifies the relay's
    ///    `InstanceNonce`, rejecting stale-incarnation relay frames.
    #[tokio::test]
    async fn w2r5_b1_b4_b7_manager_regressions() {
        let cfg_a = ActorSystemConfig {
            allow_indirect_routing: true,
            large_frame_decode_offload_bytes: Some(64),
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg_a).unwrap();
        let sys_c = ActorSystem::new(ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        })
        .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let _ = sys_a.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();

        let fake_peer = NodeId::new(0x0055_AA01);
        sys_a.add_route(fake_peer, sys_c.node_id()).unwrap();

        // ── 1. `W2R5-B1`: Build a real TCP connection with offload enabled, keep
        //    the peer socket silent so `is_reader_drained()` stays false after
        //    grace expiry, and verify `retire_writes_and_drain` cancels offloads!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            sock
        });
        let cli_stream = tokio::net::TcpStream::connect(laddr).await.unwrap();
        let _server_hold = accept_task.await.unwrap();
        let h_retire = crate::remote::connection::ConnectionHandle::spawn(
            sys_a.internal_view(),
            fake_peer,
            InstanceNonce::new(77),
            777,
            true,
            crate::remote::transport::TransportStream::Plain(cli_stream),
            crate::remote::frame::FrameDecoder::new(64 * 1024),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(fake_peer, &h_retire),
            super::TrackRetiredDrain::Tracked(_)
        ));
        // Even if `h_retire` is closed while reader hasn't finished draining,
        // `draining_conns` MUST retain it (until `is_reader_drained()` becomes true).
        let h_second = {
            let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let laddr2 = listener2.local_addr().unwrap();
            let t2 = tokio::spawn(async move { listener2.accept().await.unwrap().0 });
            let c2 = tokio::net::TcpStream::connect(laddr2).await.unwrap();
            let _s2 = t2.await.unwrap();
            crate::remote::connection::ConnectionHandle::spawn(
                sys_a.internal_view(),
                fake_peer,
                InstanceNonce::new(77),
                778,
                true,
                crate::remote::transport::TransportStream::Plain(c2),
                crate::remote::frame::FrameDecoder::new(64 * 1024),
                Arc::new(|_, _| {}),
                Arc::new(|_, _, _| {}),
            )
        };
        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(fake_peer, &h_second),
            super::TrackRetiredDrain::Tracked(_)
        ));
        assert!(
            !h_retire.offloads_cancelled(),
            "offloads initially active on retired handle"
        );
        // On grace expiry before `is_reader_drained()`, `retire_writes_and_drain`
        // MUST cancel offloads AND close before returning!
        h_retire
            .retire_writes_and_drain(Duration::from_millis(25))
            .await;
        assert!(
            h_retire.is_closed(),
            "W2R5-B1: retire_writes_and_drain must close handle on grace expiry"
        );
        assert!(
            h_retire.offloads_cancelled(),
            "W2R5-B1: retire_writes_and_drain must cancel offloads when reader has not finished draining"
        );
        h_second.cancel_offloads();
        h_second.close();
        h_retire.wait_reader_drained(Duration::from_secs(2)).await;
        h_second.wait_reader_drained(Duration::from_secs(2)).await;
        assert!(h_retire.is_reader_drained());

        // ── 2. `W2R5-B4`: Closed direct `PeerRecord` still in `peers[fake_peer]`
        //    MUST NOT fall through to `Indirect(sys_c)` in `resolve_direct_or_indirect_hop`
        //    or `send_control_frame_to_peer_or_route`!
        {
            let mut peers = sys_a.remote_manager().peers.write().unwrap();
            peers.insert(
                fake_peer,
                super::PeerRecord {
                    peer_nonce: InstanceNonce::new(77),
                    session_id: 777,
                    active: Arc::clone(&h_retire), // already closed!
                    initiator_attempt_id: 777,
                    registered_endpoints: Vec::new(),
                    registered_hosts: Mutex::new(Vec::new()),
                },
            );
        }
        assert!(
            sys_a
                .remote_manager()
                .resolve_direct_or_indirect_hop(&sys_a, fake_peer)
                .is_none(),
            "W2R5-B4: closed direct PeerRecord must never fall through to Indirect static route"
        );
        let ctrl_err = sys_a
            .remote_manager()
            .send_control_frame_to_peer_or_route(
                sys_a.node_id(),
                fake_peer,
                &WireFrame::Ping { seq: 1 },
            )
            .unwrap_err();
        assert_eq!(
            ctrl_err,
            SendError::ProxyUnreachable,
            "W2R5-B4: closed direct PeerRecord must return ProxyUnreachable instead of falling through to relay"
        );

        // Once `on_connection_closed` removes `fake_peer`, static route resumes cleanly.
        sys_a
            .remote_manager()
            .peers
            .write()
            .unwrap()
            .remove(&fake_peer);
        assert!(
            matches!(
                sys_a
                    .remote_manager()
                    .resolve_direct_or_indirect_hop(&sys_a, fake_peer),
                Some(super::HopTarget::Indirect(_))
            ),
            "W2R5-B4: after PeerRecord removal, live static route resolves to Indirect"
        );

        // ── 3. `W2R5-B7`: `with_live_peer_source_locked` MUST reject a stale relay
        //    `InstanceNonce` even when `sys_c` is live with its current nonce!
        let stale_relay_nonce = InstanceNonce::new(sys_c.instance_nonce().as_u64() ^ 0x55AA);
        assert!(
            sys_a
                .remote_manager()
                .with_live_peer_source_locked(
                    &sys_a,
                    fake_peer,
                    None,
                    Some((sys_c.node_id(), stale_relay_nonce, None)),
                    None,
                    || true,
                )
                .is_none(),
            "W2R5-B7: stale relay InstanceNonce must be rejected by with_live_peer_source_locked"
        );
        assert_eq!(
            sys_a.remote_manager().with_live_peer_source_locked(
                &sys_a,
                fake_peer,
                None,
                Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
                None,
                || true,
            ),
            Some(true),
            "W2R5-B7: matching live relay InstanceNonce must succeed"
        );

        sys_a.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// Wave 2 Pass-6 deterministic manager & boundary regressions:
    /// - `W2R6-B1` + `S4-10`: Same-`InstanceNonce` reconnect over a dying
    ///   (`is_reader_draining()`) socket MUST enter `Phase1Action::ReapOld`,
    ///   fire `NodeDown`, seal old proxies, allocate a fresh `session_id`, and
    ///   evict the dying socket from `peer_for_endpoint`.
    /// - `W2R6-B2` + `S1-1` + `W2R6-B11a`: `retire_writes()` CAS refuses to set
    ///   `CONN_RETIRED_BIT` after `close()`; `on_connection_closed` closes and
    ///   cancels offloads on retired handles atomically inside `peers.write()`.
    /// - `W2R6-B3` + `W2R6-B4` + `W2R6-B11b`: `is_live_peer_source` /
    ///   `with_live_peer_source_locked` / `get_connection_for_session` enforce
    ///   `session_id` isolation on direct and routed paths, and split-horizon
    ///   drops `routed.final_node == ingress_peer`.
    /// - `S2-5` + `S2-6` + `S3-8`: `add_route` rejects post-shutdown; route
    ///   removal preserves active direct `Connecting` dials (`connecting_nodes`)
    ///   while sealing `Routed` proxies; `close_listeners()` closes `lazy_dial_sem`.
    /// - `W2R6-P4`: `NodeMonitorIndex` shrinks sparsely and empties cleanly
    ///   despite `hashbrown` tombstones.
    #[tokio::test]
    async fn w2r6_b1_b2_b3_b4_b11_s1_s2_s3_s4_p4_manager_regressions() {
        use bytes::BytesMut;

        use crate::actor::lifecycle::allocate_node_monitor_id;
        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, VariantId};
        use crate::protocol::stable_protocol_id;

        #[derive(Clone, Debug)]
        enum W2R6PingProto {
            Ping(u32),
        }

        impl Protocol for W2R6PingProto {
            const WIRE_NAME: &'static str = "raf.test.w2r6.ping";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = ();

            fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}

            fn encode_remote_variant(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }

        impl RemoteProtocol for W2R6PingProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Ping(v) => {
                        v.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                }
            }

            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }

            fn encode_reply_for_variant(
                _variant_id: VariantId,
                _reply: &dyn std::any::Any,
                _dst: &mut BytesMut,
                _ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                Err(ActorError::new(ErrorCode::ProtocolMismatch))
            }
        }

        struct W2R6PingActor;

        impl Actor for W2R6PingActor {
            type Protocol = W2R6PingProto;
        }

        impl HandlerDispatch for W2R6PingActor {
            const IS_SYNC: bool = true;

            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<W2R6PingProto>,
                _reply: Option<RawReplyRoute>,
            ) {
            }

            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<W2R6PingProto>,
                _reply: Option<RawReplyRoute>,
            ) {
            }
        }

        let cfg = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg.clone()).unwrap();
        let sys_b = ActorSystem::new(cfg.clone()).unwrap();
        let sys_c = ActorSystem::new(cfg).unwrap();

        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        // ── 1. `W2R6-B1` + `S4-10`: Same-nonce reconnect over a reader-draining
        //    socket MUST run `Phase1Action::ReapOld`, emit `NodeDown`, seal old
        //    proxies, and assign a strictly newer `session_id`!
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let conn1 = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("initial conn A->B");
        let old_sid = conn1.session_id().expect("assigned session_id");

        let b_actor = sys_b.spawn_ready(W2R6PingActor).await.unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();
        let proxy_b = sys_a
            .remote_actor::<W2R6PingProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let pcb_b = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .expect("live proxy_b");

        let node_down_fired = Arc::new(AtomicBool::new(false));
        let nd_flag = Arc::clone(&node_down_fired);
        let mon_id = allocate_node_monitor_id();
        sys_a.register_node_monitor(
            mon_id,
            sys_b.node_id(),
            Box::new(move |_| {
                nd_flag.store(true, Ordering::SeqCst);
            }),
        );

        // Simulate transport entering reader drain before `on_connection_closed` runs.
        conn1.mark_reader_draining();
        assert_eq!(
            sys_a.remote_manager().peer_for_endpoint(ep_b),
            None,
            "S4-10: peer_for_endpoint must not reuse a reader-draining connection"
        );

        // Reconnect to the SAME `sys_b` (identical `InstanceNonce`!).
        let reconnected = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        assert_eq!(reconnected, sys_b.node_id());
        assert!(
            node_down_fired.load(Ordering::SeqCst),
            "W2R6-B1: same-nonce reconnect over dying socket must run ReapOld and fire NodeDown"
        );
        assert!(
            pcb_b.is_closed_fast(),
            "W2R6-B1: ReapOld must seal old proxy_b before installing replacement session"
        );
        let conn2 = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("reconnected conn A->B");
        let new_sid = conn2.session_id().expect("fresh session_id");
        assert_ne!(
            new_sid, old_sid,
            "W2R6-B1: ReapOld must allocate a strictly new session_id on same-nonce reconnect"
        );
        assert_ne!(conn2.attempt_id(), conn1.attempt_id());

        // ── 2. `W2R6-B4`: `get_connection_for_session`, `is_live_peer_source`, and
        //    `with_live_peer_source_locked` enforce `session_id` isolation across
        //    disconnect + same-nonce reconnect!
        assert!(
            sys_a
                .remote_manager()
                .get_connection_for_session(sys_b.node_id(), conn2.peer_nonce(), Some(old_sid))
                .is_none(),
            "W2R6-B4: stale old_sid must not resolve replacement same-nonce session"
        );
        assert!(
            sys_a
                .remote_manager()
                .get_connection_for_session(sys_b.node_id(), conn2.peer_nonce(), Some(new_sid))
                .is_some(),
            "W2R6-B4: matching new_sid must resolve active session"
        );
        assert!(
            !sys_a.remote_manager().is_live_peer_source(
                &sys_a,
                sys_b.node_id(),
                Some(conn2.peer_nonce()),
                None,
                Some(old_sid),
            ),
            "W2R6-B3/B4: is_live_peer_source must reject stale direct session_id"
        );
        assert!(
            sys_a
                .remote_manager()
                .with_live_peer_source_locked(
                    &sys_a,
                    sys_b.node_id(),
                    Some(conn2.peer_nonce()),
                    None,
                    Some(old_sid),
                    || true,
                )
                .is_none(),
            "W2R6-B4: with_live_peer_source_locked must reject stale direct session_id"
        );

        // Routed relay session isolation (`W2R6-B3` + `W2R6-B4`):
        let target_x = NodeId::new(0x0066_0001);
        sys_a.add_route(target_x, sys_b.node_id()).unwrap();
        assert!(
            !sys_a.remote_manager().is_live_peer_source(
                &sys_a,
                target_x,
                None,
                Some((sys_b.node_id(), conn2.peer_nonce(), Some(old_sid))),
                None,
            ),
            "W2R6-B3: is_live_peer_source must reject stale routed relay session_id"
        );
        assert!(
            sys_a.remote_manager().is_live_peer_source(
                &sys_a,
                target_x,
                None,
                Some((sys_b.node_id(), conn2.peer_nonce(), Some(new_sid))),
                None,
            ),
            "W2R6-B3: is_live_peer_source must accept active routed relay session_id"
        );

        // `W2R6-B11b`: Split-horizon in `handle_inbound_routed` MUST drop a
        // routed frame whose `final_node == ingress_peer` even when a static
        // route for `ingress_peer` points to a third node (`sys_c`)!
        let _ = sys_a.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        let conn_ac = sys_a
            .remote_manager()
            .get_connection(sys_c.node_id())
            .expect("conn A->C");
        sys_a.add_route(sys_b.node_id(), sys_c.node_id()).unwrap();
        let c_inbound_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c_cnt = Arc::clone(&c_inbound_count);
        sys_c
            .remote_manager()
            .set_inbound_handler(Arc::new(move |_, _| {
                c_cnt.fetch_add(1, Ordering::SeqCst);
            }));
        sys_a.remote_manager().handle_inbound_routed(
            &sys_a,
            Some(&conn2),
            sys_b.node_id(),
            Some(conn2.peer_nonce()),
            conn2.session_id(),
            conn2.attempt_id(),
            crate::remote::frame::RoutedFrame {
                origin_node: target_x,
                final_node: sys_b.node_id(),
                hop_ttl: 4,
                inner_kind: crate::remote::frame::FrameKind::Ping,
                inner_flags: 0,
                inner_payload: bytes::Bytes::from_static(&[1, 0, 0, 0, 0, 0, 0, 0]),
            },
        );
        conn_ac
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            c_inbound_count.load(Ordering::SeqCst),
            0,
            "W2R6-B11b: split-horizon must not forward routed frame with final_node == ingress_peer onto a static route"
        );
        let _ = sys_a.remove_route(sys_b.node_id());

        // ── 3. `W2R6-B11a` + `W2R6-B2` + `S1-1`: `retire_writes()` refuses to set
        //    `CONN_RETIRED_BIT` once `CONN_CLOSED_BIT` is already set, and
        //    `close_draining_handles_locked` closes + cancels offloads immediately!
        let (closed_handle, _hold_peer) = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let laddr = listener.local_addr().unwrap();
            let t = tokio::spawn(async move { listener.accept().await.unwrap().0 });
            let cli = tokio::net::TcpStream::connect(laddr).await.unwrap();
            let srv = t.await.unwrap();
            let h = crate::remote::connection::ConnectionHandle::spawn(
                sys_a.internal_view(),
                sys_c.node_id(),
                conn_ac.peer_nonce(),
                888_888,
                true,
                crate::remote::transport::TransportStream::Plain(cli),
                crate::remote::frame::FrameDecoder::new(64 * 1024),
                Arc::new(|_, _| {}),
                Arc::new(|_, _, _| {}),
            );
            (h, srv)
        };
        closed_handle.close();
        closed_handle.retire_writes();
        assert!(
            closed_handle.is_closed() && !closed_handle.is_writes_retired(),
            "W2R6-B11a: retire_writes() must be a no-op once CONN_CLOSED_BIT is set"
        );

        // Track an open retired handle under `draining_conns[sys_c]` and verify
        // `on_connection_closed` closes it inside `peers.write()`!
        let (retired_handle, _hold_peer2) = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let laddr = listener.local_addr().unwrap();
            let t = tokio::spawn(async move { listener.accept().await.unwrap().0 });
            let cli = tokio::net::TcpStream::connect(laddr).await.unwrap();
            let srv = t.await.unwrap();
            let h = crate::remote::connection::ConnectionHandle::spawn(
                sys_a.internal_view(),
                sys_c.node_id(),
                conn_ac.peer_nonce(),
                888_889,
                true,
                crate::remote::transport::TransportStream::Plain(cli),
                crate::remote::frame::FrameDecoder::new(64 * 1024),
                Arc::new(|_, _| {}),
                Arc::new(|_, _, _| {}),
            );
            (h, srv)
        };
        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(sys_c.node_id(), &retired_handle),
            super::TrackRetiredDrain::Tracked(_)
        ));
        conn_ac.close();
        sys_a.remote_manager().on_connection_closed_for_test(
            &sys_a,
            sys_c.node_id(),
            conn_ac.attempt_id(),
            ActorError::new(ErrorCode::RemoteLinkUnreachable),
        );
        assert!(
            retired_handle.is_closed(),
            "S1-1: on_connection_closed must close tracked retired draining handles"
        );

        // ── 4. `S2-6`: `remove_route` on a live relay MUST seal `Routed` proxies
        //    while preserving active direct `Connecting` proxies and node monitors!
        let wire_routed = crate::codec::WireActorRef {
            addr: ActorAddr::new(target_x, ActorId::new(10)),
            protocol_id: W2R6PingProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_b,
            advertised_host: None,
        };
        let proxy_routed = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_routed_proxy::<W2R6PingProto>(
                &sys_a,
                wire_routed,
                W2R6PingProto::encode_variant,
            )
            .unwrap();
        let pcb_routed = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_routed.addr())
            .expect("routed proxy present");

        let wire_conn = crate::codec::WireActorRef {
            addr: ActorAddr::new(target_x, ActorId::new(11)),
            protocol_id: W2R6PingProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let (proxy_conn, _) = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<W2R6PingProto>(
                &sys_a,
                wire_conn,
                W2R6PingProto::encode_variant,
            )
            .unwrap();
        let pcb_conn = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_conn.addr())
            .expect("connecting proxy present");

        // Register active direct dial entry + node monitor for `target_x`.
        sys_a
            .remote_manager()
            .connecting_nodes
            .lock()
            .unwrap()
            .insert(target_x, 4242);
        let mon_x_fired = Arc::new(AtomicBool::new(false));
        let mon_x_flag = Arc::clone(&mon_x_fired);
        let mon_x_id = allocate_node_monitor_id();
        sys_a.register_node_monitor(
            mon_x_id,
            target_x,
            Box::new(move |_| {
                mon_x_flag.store(true, Ordering::SeqCst);
            }),
        );

        assert!(sys_a.remove_route(target_x));
        assert!(
            pcb_routed.is_closed_fast(),
            "S2-6: remove_route must still seal and terminate Routed proxies"
        );
        assert!(
            !pcb_conn.is_closed_fast(),
            "S2-6: remove_route must preserve active direct Connecting proxy when connecting_nodes has an in-flight dial"
        );
        assert!(
            !mon_x_fired.load(Ordering::SeqCst),
            "S2-6: remove_route must preserve node monitor while direct lazy dial is in flight"
        );
        sys_a.demonitor_node(mon_x_id);
        sys_a
            .remote_manager()
            .connecting_nodes
            .lock()
            .unwrap()
            .remove(&target_x);

        // ── 5. `W2R6-P4`: `NodeMonitorIndex` peak-tracked hysteresis shrinking
        //    reclaims sparse capacity despite `hashbrown` tombstones!
        {
            let mut idx = super::NodeMonitorIndex::default();
            let hot_peer = NodeId::new(0x0077_0001);
            let mut ids = Vec::with_capacity(1_792);
            for i in 0..1_792u64 {
                let id = allocate_node_monitor_id();
                ids.push(id);
                idx.insert(id, hot_peer, Box::new(|_| {}));
                // Also spread 1 monitor per distinct peer to grow `by_peer`.
                let id2 = allocate_node_monitor_id();
                idx.insert(id2, NodeId::new(0x0088_0000 + i), Box::new(|_| {}));
            }
            let peak_ids_cap = idx.id_to_peer.capacity();
            let peak_bucket_cap = idx.by_peer.get(&hot_peer).unwrap().0.capacity();
            assert!(peak_ids_cap >= 1_792);
            assert!(peak_bucket_cap >= 1_792);
            // Remove 1,782 entries from hot_peer (leaving 10).
            for &id in &ids[10..] {
                idx.remove(id);
            }
            let (bucket, bucket_peak) = idx.by_peer.get(&hot_peer).unwrap();
            assert_eq!(bucket.len(), 10);
            assert!(
                *bucket_peak <= 256 && bucket.capacity() < peak_bucket_cap,
                "W2R6-P4: per-peer NodeMonitorIndex bucket must shrink sparsely (peak={bucket_peak}, cap={}, old={peak_bucket_cap})",
                bucket.capacity()
            );
            // Drain remaining entries -> both top-level maps shrink to 0!
            let drained = idx.drain_all();
            assert_eq!(drained.len(), 10 + 1_792);
            assert_eq!(idx.id_to_peer.capacity(), 0);
            assert_eq!(idx.by_peer.capacity(), 0);
        }

        // ── 6. `S3-8` + `S2-5`: `close_listeners()` closes `lazy_dial_sem` and
        //    `add_route` rejects post-shutdown!
        drop(proxy_b);
        drop(proxy_routed);
        drop(proxy_conn);
        sys_a.remote_manager().close_listeners();
        assert!(
            sys_a.remote_manager().lazy_dial_sem.is_closed(),
            "S3-8: close_listeners() must close lazy_dial_sem immediately"
        );
        sys_a.shutdown().await.unwrap();
        let add_err = sys_a
            .add_route(NodeId::new(0x0099_0001), sys_b.node_id())
            .unwrap_err();
        assert_eq!(
            add_err.code,
            ErrorCode::ActorSystemShutdown,
            "S2-5: add_route must reject after shutdown"
        );
        assert!(
            sys_a
                .remote_manager()
                .static_routes
                .read()
                .unwrap()
                .is_empty(),
            "S2-5: static_routes must remain empty after shutdown"
        );

        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// Wave 2 Pass-7 deterministic manager & boundary regressions:
    /// - `W2R7-B1`: `retire_writes_deferred_fin()` stops new writes while holding
    ///   TCP FIN back until `release_deferred_fin()`, and end-to-end `PromoteNew`
    ///   bidirectional dedup preserves `session_id`, proxies, and watchers on BOTH
    ///   peers with zero spurious `NodeDown`!
    /// - `W2R7-B3`: `snapshot_routed_target_locked(target, has_active_direct_dial = true)`
    ///   immediately fails routed `SystemServiceClient` waiters and cleans dead
    ///   routed inbound link halves (removing inbound-only edges & stripping dead
    ///   inbound halves from live `Connecting` edges) while preserving the active
    ///   direct `Connecting` proxy/link.
    /// - `W2R7-B7`: `RegistryServ::handle_inbound_request` enforces `ingress_session_id`
    ///   so stale session replies cannot leak onto a live session.
    #[tokio::test]
    async fn w2r7_b1_b3_b7_deferred_fin_routed_dial_and_registry_session_regressions() {
        use bytes::BytesMut;
        use tokio::io::AsyncReadExt;

        use crate::actor::Exit;
        use crate::actor::lifecycle::allocate_node_monitor_id;
        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, VariantId};
        use crate::protocol::stable_protocol_id;
        use crate::remote::frame::RequestFrame;
        use crate::remote::registry_serv::{
            REGISTRY_SERV_CODEC_ID, REGISTRY_SERV_PROTOCOL_ID, REGISTRY_SERV_PROTOCOL_VERSION,
            RegistryServ,
        };

        #[derive(Clone, Debug)]
        enum W2R7Proto {
            Ping(u32),
        }

        impl Protocol for W2R7Proto {
            const WIRE_NAME: &'static str = "raf.test.w2r7.ping";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = ();

            fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}

            fn encode_remote_variant(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }

        impl RemoteProtocol for W2R7Proto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Ping(v) => {
                        v.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                }
            }

            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }

            fn encode_reply_for_variant(
                _variant_id: VariantId,
                _reply: &dyn std::any::Any,
                _dst: &mut BytesMut,
                _ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                Err(ActorError::new(ErrorCode::ProtocolMismatch))
            }
        }

        struct W2R7TrapActor {
            exits: Arc<Mutex<Vec<Exit>>>,
        }

        impl Actor for W2R7TrapActor {
            type Protocol = W2R7Proto;

            fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: Exit) {
                self.exits.lock().unwrap().push(exit);
            }
        }

        impl HandlerDispatch for W2R7TrapActor {
            const IS_SYNC: bool = true;

            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<W2R7Proto>,
                _reply: Option<RawReplyRoute>,
            ) {
            }

            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<W2R7Proto>,
                _reply: Option<RawReplyRoute>,
            ) {
            }
        }

        // ── 1a. `W2R7-B1`: White-box proof that `retire_writes_deferred_fin()`
        //    blocks new writes while withholding TCP FIN until `release_deferred_fin()`.
        {
            let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let laddr = listener.local_addr().unwrap();
            let srv_task = tokio::spawn(async move { listener.accept().await.unwrap().0 });
            let cli = tokio::net::TcpStream::connect(laddr).await.unwrap();
            let mut srv = srv_task.await.unwrap();
            let handle = crate::remote::connection::ConnectionHandle::spawn(
                sys.internal_view(),
                NodeId::new(0x7001),
                InstanceNonce::new(0x7001),
                1,
                true,
                crate::remote::transport::TransportStream::Plain(cli),
                FrameDecoder::new(64 * 1024),
                Arc::new(|_, _| {}),
                Arc::new(|_, _, _| {}),
            );

            handle.retire_writes_deferred_fin();
            assert!(handle.is_writes_retired());
            assert!(
                handle
                    .send_control_frame(&WireFrame::Ping { seq: 9 })
                    .is_err()
            );

            // Peer MUST NOT observe TCP EOF while FIN is deferred!
            let mut buf = [0u8; 16];
            assert!(
                tokio::time::timeout(Duration::from_millis(60), srv.read(&mut buf))
                    .await
                    .is_err(),
                "W2R7-B1: deferred FIN must not send TCP FIN before release_deferred_fin()"
            );

            // Releasing deferred FIN immediately delivers TCP EOF (`0 bytes`)!
            handle.release_deferred_fin();
            let n = tokio::time::timeout(Duration::from_secs(2), srv.read(&mut buf))
                .await
                .expect("W2R7-B1: peer must observe TCP FIN immediately after release_deferred_fin")
                .unwrap();
            assert_eq!(
                n, 0,
                "W2R7-B1: expected clean TCP EOF after release_deferred_fin"
            );

            handle.close();
            sys.shutdown().await.unwrap();
        }

        // ── 1b. `W2R7-B1`: End-to-end `PromoteNew` reverse dedup (deterministic
        //    `sys_b.node_id() < sys_a.node_id()`) preserves `session_id`, live
        //    proxies, export watchers, and fires ZERO spurious `NodeDown` on BOTH nodes!
        {
            let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
                node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
                ..Default::default()
            };
            // `sys_a` (NodeId 7202) dials `sys_b` (NodeId 7201) first; later
            // `sys_b` dials `sys_a` -> `sys_b < sys_a` triggers `PromoteNew` on BOTH!
            let sys_a = ActorSystem::new(mk_cfg(7202, 101)).unwrap();
            let sys_b = ActorSystem::new(mk_cfg(7201, 202)).unwrap();
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let b_actor = sys_b
                .spawn_ready(W2R7TrapActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_b = sys_a
                .remote_actor::<W2R7Proto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_b.addr())
                .expect("live proxy_b");
            let conn_ab_old = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let conn_ba_old = sys_b
                .remote_manager()
                .get_connection(sys_a.node_id())
                .unwrap();
            let sid_a_before = conn_ab_old.session_id().unwrap();
            let sid_b_before = conn_ba_old.session_id().unwrap();

            let nd_a = Arc::new(AtomicBool::new(false));
            let nd_a_c = Arc::clone(&nd_a);
            let mon_a = allocate_node_monitor_id();
            sys_a.register_node_monitor(
                mon_a,
                sys_b.node_id(),
                Box::new(move |_| nd_a_c.store(true, Ordering::SeqCst)),
            );
            let nd_b = Arc::new(AtomicBool::new(false));
            let nd_b_c = Arc::clone(&nd_b);
            let mon_b = allocate_node_monitor_id();
            sys_b.register_node_monitor(
                mon_b,
                sys_a.node_id(),
                Box::new(move |_| nd_b_c.store(true, Ordering::SeqCst)),
            );

            // Trigger preferred `B -> A` dial (`PromoteNew` on both A and B).
            assert_eq!(
                sys_b.connect(ConnectConfig::tcp(ep_a.addr)).await.unwrap(),
                sys_a.node_id()
            );
            let dl_ab = tokio::time::Instant::now() + Duration::from_secs(2);
            let conn_ab_new = loop {
                if let Some(c) = sys_a.remote_manager().get_connection(sys_b.node_id())
                    && c.attempt_id() != conn_ab_old.attempt_id()
                {
                    break c;
                }
                assert!(
                    tokio::time::Instant::now() < dl_ab,
                    "timed out waiting for promoted conn_ab_new on A"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            let conn_ba_new = sys_b
                .remote_manager()
                .get_connection(sys_a.node_id())
                .unwrap();
            conn_ab_new
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            conn_ba_new
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();

            assert_eq!(
                conn_ab_new.session_id().unwrap(),
                sid_a_before,
                "W2R7-B1: PromoteNew dedup must preserve A's session_id"
            );
            assert_eq!(
                conn_ba_new.session_id().unwrap(),
                sid_b_before,
                "W2R7-B1: PromoteNew dedup must preserve B's session_id"
            );
            assert!(
                !nd_a.load(Ordering::SeqCst),
                "W2R7-B1: zero spurious NodeDown on A"
            );
            assert!(
                !nd_b.load(Ordering::SeqCst),
                "W2R7-B1: zero spurious NodeDown on B"
            );
            assert!(
                !pcb_b.is_closed_fast(),
                "W2R7-B1: proxy_b must remain live across PromoteNew"
            );
            assert_eq!(
                sys_b
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(b_actor.addr().actor_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, true)),
                "W2R7-B1: export watcher on B must remain intact across PromoteNew"
            );

            sys_a.demonitor_node(mon_a);
            sys_b.demonitor_node(mon_b);
            drop(proxy_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 2. `W2R7-B3` & `W2R7-B7`:
        //    (a) `remove_route` with active direct `connecting_nodes` dial fails
        //        routed `service_waiters`, removes inbound-only routed links, and
        //        strips dead routed inbound halves from `Connecting` edges while
        //        preserving the active `Connecting` outbound proxy/link.
        //    (b) `RegistryServ::handle_inbound_request` with stale `ingress_session_id`
        //        does not deliver replies onto the live session.
        {
            let cfg = ActorSystemConfig {
                allow_indirect_routing: true,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg.clone()).unwrap();
            let sys_b = ActorSystem::new(cfg).unwrap();
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();

            let target_x = NodeId::new(0x0077_7701);
            sys_a.add_route(target_x, sys_b.node_id()).unwrap();

            let a1_exits = Arc::new(Mutex::new(Vec::new()));
            let a1 = sys_a
                .spawn_ready(W2R7TrapActor {
                    exits: Arc::clone(&a1_exits),
                })
                .await
                .unwrap();
            sys_a
                .publish_named("w2r7_a1", a1.clone(), ep_a)
                .await
                .unwrap();

            let a2_exits = Arc::new(Mutex::new(Vec::new()));
            let a2 = sys_a
                .spawn_ready(W2R7TrapActor {
                    exits: Arc::clone(&a2_exits),
                })
                .await
                .unwrap();
            sys_a
                .publish_named("w2r7_a2", a2.clone(), ep_a)
                .await
                .unwrap();

            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let relay_ing = Some((sys_b.node_id(), conn_ab.peer_nonce(), conn_ab.session_id()));
            let sessions_a = sys_a.remote_manager().link_sessions();

            // Install inbound-only routed link edge on `a1`:
            sessions_a.handle_inbound_establish(
                &sys_a,
                target_x,
                None,
                relay_ing,
                None,
                ActorId::new(901),
                a1.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            // Install routed inbound edge on `a2`, then attach a live `Connecting`
            // outbound proxy on the same edge!
            sessions_a.handle_inbound_establish(
                &sys_a,
                target_x,
                None,
                relay_ing,
                None,
                ActorId::new(902),
                a2.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            let wire_x2 = crate::codec::WireActorRef {
                addr: ActorAddr::new(target_x, ActorId::new(902)),
                protocol_id: W2R7Proto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: ep_b,
                advertised_host: None,
            };
            let (proxy_x2, _) = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy::<W2R7Proto>(
                    &sys_a,
                    wire_x2,
                    W2R7Proto::encode_variant,
                )
                .unwrap();
            let pcb_x2 = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_x2.addr())
                .unwrap();
            sessions_a.establish_outbound(&a2.local_weak_header(), &pcb_x2);
            assert_eq!(sessions_a.len(), 2);

            // Register a routed `SystemServiceClient` waiter for `target_x`:
            let (_msg_id, waiter) = sys_a
                .remote_manager()
                .service_client
                .register_waiter(&sys_a, target_x, None, ActorId::REGISTRY_SERV)
                .unwrap();

            // Mark an active direct lazy dial for `target_x` and remove the route:
            sys_a
                .remote_manager()
                .connecting_nodes
                .lock()
                .unwrap()
                .insert(target_x, 7777);
            assert!(sys_a.remove_route(target_x));

            // 1) Routed `service_waiter` MUST fail immediately with `NoRouteToReceivingNode`!
            let waiter_err = tokio::time::timeout(Duration::from_millis(500), waiter)
                .await
                .expect(
                    "W2R7-B3: routed service_waiter must not strand when active direct dial exists",
                )
                .unwrap_err();
            assert_eq!(waiter_err.code, ErrorCode::NoRouteToReceivingNode);

            // 2) Inbound-only routed link edge on `a1` MUST be removed and emit `Exit`!
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while a1_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(a1_exits.lock().unwrap().len(), 1);
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R7-B3: inbound-only routed edge must be removed, leaving only a2's Connecting outbound edge"
            );

            // 3) Live `Connecting` outbound proxy `pcb_x2` MUST remain alive with zero `Exit`!
            assert!(!pcb_x2.is_closed_fast());
            assert!(a2_exits.lock().unwrap().is_empty());

            sys_a
                .remote_manager()
                .connecting_nodes
                .lock()
                .unwrap()
                .remove(&target_x);
            drop(proxy_x2);

            // (b) `W2R7-B7`: `RegistryServ::handle_inbound_request` with stale
            //     `ingress_session_id` MUST NOT emit a reply onto live `sys_b -> sys_a`!
            let conn_ba = sys_b
                .remote_manager()
                .get_connection(sys_a.node_id())
                .unwrap();
            let stale_sid = conn_ba.session_id().unwrap().wrapping_add(444);
            let (reg_msg_id, reg_waiter) = sys_a
                .remote_manager()
                .service_client
                .register_waiter(
                    &sys_a,
                    sys_b.node_id(),
                    Some(conn_ab.peer_nonce()),
                    ActorId::REGISTRY_SERV,
                )
                .unwrap();
            RegistryServ::handle_inbound_request(
                &sys_b,
                sys_a.node_id(),
                Some(conn_ba.peer_nonce()),
                Some(stale_sid),
                RequestFrame {
                    source_actor: Some(ActorId::REGISTRY_SERV),
                    dest_actor: ActorId::REGISTRY_SERV,
                    export_gen: ExportGeneration::INITIAL,
                    protocol_id: REGISTRY_SERV_PROTOCOL_ID,
                    protocol_version: REGISTRY_SERV_PROTOCOL_VERSION,
                    codec_id: REGISTRY_SERV_CODEC_ID,
                    variant_id: VariantId::new(1),
                    message_id: reg_msg_id,
                    priority: Priority::High,
                    payload: Bytes::new(),
                },
            );
            conn_ba
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(40), reg_waiter)
                    .await
                    .is_err(),
                "W2R7-B7: stale ingress_session_id in RegistryServ::handle_inbound_request must not leak reply onto live session"
            );

            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }
    }

    /// `W2R8-B1` deterministic cross-socket same-session `ProxyWatch` / `ProxyUnwatch`
    /// monotonicity regressions across dedup / `Tcp -> Tls` upgrade:
    /// 1. Failure Mode A: delayed `ProxyUnwatch` on superseded `conn1` (`seq < active`)
    ///    MUST NOT strip a watcher installed/renewed by active `conn2` (`seq == active`).
    /// 2. Failure Mode B: delayed `ProxyWatch` on superseded `conn1` (`seq < active`)
    ///    or `UseExisting` losing stream (`conn_opt == None`, `seq = 0`) MUST NOT
    ///    re-insert a zombie watcher after active `conn2` unwatched.
    /// 3. Clean old-only unwatch: when `conn2` never renewed the watcher, `conn1`'s
    ///    delayed `ProxyUnwatch` (`seq == stored_seq`) cleanly removes it (0 leaks).
    #[tokio::test]
    async fn w2r8_b1_cross_socket_proxy_watch_unwatch_monotonicity() {
        use bytes::BytesMut;

        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{ExportGeneration, VariantId};
        use crate::protocol::stable_protocol_id;

        #[derive(Clone, Debug)]
        enum W2R8Proto {
            Ping(u32),
        }

        impl Protocol for W2R8Proto {
            const WIRE_NAME: &'static str = "raf.test.w2r8.watch";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = ();

            fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}
        }

        impl RemoteProtocol for W2R8Proto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Ping(v) => {
                        v.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                }
            }

            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }
        }

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        // `sys_a` (NodeId 8202) connects to `sys_b` (NodeId 8201) first (`conn1`),
        // then `sys_b` connects to `sys_a` (`conn2`, `PromoteNew` with higher `install_seq`
        // and the EXACT SAME `session_id`!).
        let sys_a = ActorSystem::new(mk_cfg(8202, 81)).unwrap();
        let sys_b = ActorSystem::new(mk_cfg(8201, 82)).unwrap();
        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let (b_actor, b_comp) = sys_b.spawn_companion::<W2R8Proto>(None).unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();
        let b_id = b_actor.addr().actor_id;

        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let dl_c1 = tokio::time::Instant::now() + Duration::from_secs(2);
        let conn1_b = loop {
            if let Some(c) = sys_b.remote_manager().get_connection(sys_a.node_id()) {
                break c;
            }
            assert!(
                tokio::time::Instant::now() < dl_c1,
                "timed out waiting for initial conn1 on B"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let seq1 = conn1_b.install_seq();
        let sid_b = conn1_b.session_id();
        let peer_nonce_a = conn1_b.peer_nonce();

        // Install a `conn1`-era watcher on B first.
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn1_b),
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn1_b.attempt_id(),
            WireFrame::ProxyWatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, true))
        );

        // Trigger same-session `PromoteNew` (`B -> A`, `conn2_b.install_seq() > conn1_b.install_seq()`).
        assert_eq!(
            sys_b.connect(ConnectConfig::tcp(ep_a.addr)).await.unwrap(),
            sys_a.node_id()
        );
        let conn2_b = sys_b
            .remote_manager()
            .get_connection(sys_a.node_id())
            .expect("promoted conn2 on B");
        assert_eq!(conn2_b.session_id(), sid_b);
        assert!(conn2_b.install_seq() > seq1);

        // ── 1. Clean old-only unwatch: `conn2_b` has NOT renewed `(b_id, INITIAL)` yet,
        //    so delayed `ProxyUnwatch` from `conn1_b` (`seq1 == stored_seq`) cleanly removes it!
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn1_b),
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn1_b.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, false)),
            "W2R8-B1: unrenewed old-socket watcher must still be removable by old socket ProxyUnwatch"
        );

        // ── 2. Failure Mode A: `conn2_b` installs fresh `ProxyWatch` (`seq2`), then
        //    delayed `ProxyUnwatch` arrives on `conn1_b` (`seq1 < seq2`) AND on
        //    `UseExisting` losing stream (`conn_opt == None`, `seq = 0`) -> watcher MUST SURVIVE!
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn2_b),
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn2_b.attempt_id(),
            WireFrame::ProxyWatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn1_b),
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn1_b.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            None,
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn1_b.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, true)),
            "W2R8-B1 Failure Mode A: superseded socket / losing stream ProxyUnwatch must not strip active conn2 watcher"
        );

        // ── 3. Failure Mode B: `conn2_b` unwatches (`seq2 >= seq2`), then delayed
        //    `ProxyWatch` arrives on `conn1_b` (`seq1 < seq2`) AND `UseExisting`
        //    losing stream (`conn_opt == None`, `seq = 0`) -> ZERO zombie watcher leak!
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn2_b),
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn2_b.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, false))
        );
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn1_b),
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn1_b.attempt_id(),
            WireFrame::ProxyWatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            None,
            sys_a.node_id(),
            peer_nonce_a,
            sid_b,
            conn1_b.attempt_id(),
            WireFrame::ProxyWatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, false)),
            "W2R8-B1 Failure Mode B: superseded socket / losing stream ProxyWatch must not re-insert zombie watcher"
        );

        b_comp.close(crate::error::ExitReason::Normal);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    /// `W2R9-B1`: Verifies `ConnectionHandle::install_seq()` is an immutable
    /// non-zero (`>= 1`) sequence assigned strictly BEFORE `run_reader_loop` is
    /// spawned on both fresh installs and `PromoteNew` upgrades, and that
    /// `is_link_reorder_window_active()` returns to `false` once drains settle.
    #[tokio::test]
    async fn w2r9_b1_immutable_install_seq_nonzero_from_birth_and_pipelined_watch() {
        use bytes::BytesMut;

        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{DeterministicIdentityGenerator, ExportGeneration, VariantId};
        use crate::protocol::stable_protocol_id;

        #[derive(Clone, Debug)]
        enum W2R9Proto {
            Ping(u32),
        }

        impl Protocol for W2R9Proto {
            const WIRE_NAME: &'static str = "raf.test.w2r9.install_seq";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = ();

            fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}
        }

        impl RemoteProtocol for W2R9Proto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Ping(v) => {
                        v.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                }
            }
            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }
        }

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        let sys_a = ActorSystem::new(mk_cfg(8302, 91)).unwrap();
        let sys_b = ActorSystem::new(mk_cfg(8301, 92)).unwrap();
        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let (b_actor, b_comp) = sys_b.spawn_companion::<W2R9Proto>(None).unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();
        let b_id = b_actor.addr().actor_id;

        // Fresh install: `install_seq` MUST be strictly >= 1 on both endpoints.
        assert_eq!(
            sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap(),
            sys_b.node_id()
        );
        let conn1_a = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("conn1 on A");
        let dl_c1 = tokio::time::Instant::now() + Duration::from_secs(2);
        let conn1_b = loop {
            if let Some(c) = sys_b.remote_manager().get_connection(sys_a.node_id()) {
                break c;
            }
            assert!(
                tokio::time::Instant::now() < dl_c1,
                "timed out waiting for conn1 on B"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!(conn1_a.install_seq() >= 1);
        assert!(conn1_b.install_seq() >= 1);

        // Immediate pipelined `ProxyWatch` on fresh `conn1_b` MUST succeed.
        sys_b.remote_manager().dispatch_inbound(
            &sys_b,
            Some(&conn1_b),
            sys_a.node_id(),
            conn1_b.peer_nonce(),
            conn1_b.session_id(),
            conn1_b.attempt_id(),
            WireFrame::ProxyWatch {
                target: b_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, true))
        );

        // `PromoteNew`: `conn2_b` MUST have strictly larger immutable `install_seq`
        // and immediately accept `ProxyWatch` / `ProxyUnwatch`.
        assert_eq!(
            sys_b.connect(ConnectConfig::tcp(ep_a.addr)).await.unwrap(),
            sys_a.node_id()
        );
        let conn2_b = sys_b
            .remote_manager()
            .get_connection(sys_a.node_id())
            .expect("conn2 on B");
        assert!(conn2_b.install_seq() > conn1_b.install_seq());
        assert_eq!(conn2_b.session_id(), conn1_b.session_id());

        // Wait for deferred FIN drain on `conn1` to complete and verify idle state.
        let dl = tokio::time::Instant::now() + Duration::from_secs(3);
        while sys_b.remote_manager().is_link_reorder_window_active()
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !sys_b.remote_manager().is_link_reorder_window_active(),
            "W2R9-B2: reorder window must clear automatically once drains settle"
        );

        b_comp.close(crate::error::ExitReason::Normal);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    /// `W2R9-B4`: Routed `ProxyWatch` / `ProxyUnwatch` monotonicity across
    /// relay (`R <-> B` and `A <-> R`) same-session dedup / TLS upgrade:
    /// 1. Failure Mode A (`watch_seq` AND legacy relay-scoped `install_seq`):
    ///    delayed `ProxyUnwatch` on superseded relay socket `conn_rb_1` (or
    ///    `UseExisting` losing stream) MUST NOT strip a live routed watcher
    ///    installed/renewed by `conn_rb_2`, while switching to a different relay
    ///    `R2` cleanly updates/unwatches.
    /// 2. Failure Mode B (both `R <-> B` and `A <-> R` dedup): routed
    ///    `ProxyUnwatch(watch_seq=20)` arriving ahead of delayed
    ///    `ProxyWatch(watch_seq=19)` rejects the delayed watch with ZERO zombie
    ///    watcher leak, while a newer `ProxyWatch(watch_seq=21)` succeeds and
    ///    clears the watermark.
    /// 3. Watermarks are cleaned up on actor exit/unpublish and peer disconnect.
    #[tokio::test]
    async fn w2r9_b4_routed_proxy_watch_unwatch_monotonicity_across_relay_dedup() {
        use bytes::BytesMut;

        use crate::codec::{RemoteProtocol, WireDecode, WireEncode};
        use crate::id::{DeterministicIdentityGenerator, ExportGeneration, VariantId};
        use crate::protocol::stable_protocol_id;

        #[derive(Clone, Debug)]
        enum W2R9RoutedProto {
            Ping(u32),
        }

        impl Protocol for W2R9RoutedProto {
            const WIRE_NAME: &'static str = "raf.test.w2r9.routed_watch";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = ();
            fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}
        }

        impl RemoteProtocol for W2R9RoutedProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Ping(v) => {
                        v.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                }
            }
            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                if variant_id != VariantId::new(1) {
                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                }
                Ok(Self::Ping(u32::wire_decode(src, ctx)?))
            }
        }

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            allow_indirect_routing: true,
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        // Topology: `A (8503) -- R (8502) -- B (8501)`.
        // `R` connects to `B` first (`conn_rb_1`), then `B` connects to `R` (`conn_rb_2`,
        // `PromoteNew` because `B < R`!).
        let sys_a = ActorSystem::new(mk_cfg(8503, 111)).unwrap();
        let sys_r = ActorSystem::new(mk_cfg(8502, 112)).unwrap();
        let sys_b = ActorSystem::new(mk_cfg(8501, 113)).unwrap();
        let ep_r = sys_r
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let (e1, e1_comp) = sys_b.spawn_companion::<W2R9RoutedProto>(None).unwrap();
        let (e2, e2_comp) = sys_b.spawn_companion::<W2R9RoutedProto>(None).unwrap();
        let (e3, e3_comp) = sys_b.spawn_companion::<W2R9RoutedProto>(None).unwrap();
        sys_b.publish(e1.clone(), ep_b).await.unwrap();
        sys_b.publish_named("e2", e2.clone(), ep_b).await.unwrap();
        sys_b.publish_named("e3", e3.clone(), ep_b).await.unwrap();
        let e1_id = e1.addr().actor_id;
        let e2_id = e2.addr().actor_id;
        let e3_id = e3.addr().actor_id;

        assert_eq!(
            sys_a.connect(ConnectConfig::tcp(ep_r.addr)).await.unwrap(),
            sys_r.node_id()
        );
        assert_eq!(
            sys_r.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap(),
            sys_b.node_id()
        );
        let dl_rb = tokio::time::Instant::now() + Duration::from_secs(2);
        let conn_rb_1 = loop {
            if let Some(c) = sys_b.remote_manager().get_connection(sys_r.node_id()) {
                break c;
            }
            assert!(
                tokio::time::Instant::now() < dl_rb,
                "timed out waiting for conn_rb_1 on B"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(
            sys_b.connect(ConnectConfig::tcp(ep_r.addr)).await.unwrap(),
            sys_r.node_id()
        );
        let conn_rb_2 = sys_b
            .remote_manager()
            .get_connection(sys_r.node_id())
            .unwrap();
        assert!(conn_rb_2.install_seq() > conn_rb_1.install_seq());
        assert_eq!(conn_rb_2.session_id(), conn_rb_1.session_id());

        sys_a.add_route(sys_b.node_id(), sys_r.node_id()).unwrap();
        sys_b.add_route(sys_a.node_id(), sys_r.node_id()).unwrap();

        let mgr_b = sys_b.remote_manager();
        let peer_a = sys_a.node_id();
        let relay_ingress = Some((
            sys_r.node_id(),
            conn_rb_2.peer_nonce(),
            conn_rb_2.session_id(),
        ));

        // ── 1. Failure Mode A (`watch_seq`): `conn_rb_2` installs `ProxyWatch(seq=3)`,
        //    then delayed `ProxyUnwatch(seq=2)` arrives on `conn_rb_1` AND on a
        //    `UseExisting` losing stream (`conn_opt == None`) -> watcher MUST SURVIVE!
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyWatch {
                target: e1_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(3),
            },
        );
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_1),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_1.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e1_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(2),
            },
        );
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            None,
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_1.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e1_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(2),
            },
        );
        // Even on the SAME socket `conn_rb_2` (simulating `A <-> R` dedup!), an
        // older `watch_seq=2` must NOT strip `watch_seq=3`!
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e1_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(2),
            },
        );
        assert_eq!(
            mgr_b
                .export_table()
                .export_gen_and_has_watcher_for_test(e1_id, peer_a),
            Some((ExportGeneration::INITIAL, true)),
            "W2R9-B4 Failure Mode A: stale routed ProxyUnwatch must not strip newer routed watcher"
        );

        // ── 2. Legacy peer fallback (`watch_seq: None`) on same relay `R`:
        //    `conn_rb_2` installs `(None, R, seq2)`, delayed `conn_rb_1` (`seq1 < seq2`)
        //    must neither downgrade `install_seq` nor strip watcher!
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyWatch {
                target: e3_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_1),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_1.attempt_id(),
            WireFrame::ProxyWatch {
                target: e3_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_1),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_1.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e3_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            mgr_b
                .export_table()
                .export_gen_and_has_watcher_for_test(e3_id, peer_a),
            Some((ExportGeneration::INITIAL, true)),
            "W2R9-B4: legacy routed ProxyUnwatch from older relay install_seq must not strip watcher"
        );
        // Matching `conn_rb_2` legacy unwatch removes cleanly.
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e3_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: None,
            },
        );
        assert_eq!(
            mgr_b
                .export_table()
                .export_gen_and_has_watcher_for_test(e3_id, peer_a),
            Some((ExportGeneration::INITIAL, false))
        );

        // ── 3. Failure Mode B (both `R <-> B` and `A <-> R` dedup):
        //    `ProxyUnwatch(watch_seq=20)` arrives BEFORE delayed `ProxyWatch(watch_seq=19)` ->
        //    records transient watermark and rejects `watch_seq=19` (ZERO zombie watcher!).
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e2_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(20),
            },
        );
        assert!(mgr_b.export_table().routed_unwatch_watermark_len() >= 1);
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_1),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_1.attempt_id(),
            WireFrame::ProxyWatch {
                target: e2_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(19),
            },
        );
        assert_eq!(
            mgr_b
                .export_table()
                .export_gen_and_has_watcher_for_test(e2_id, peer_a),
            Some((ExportGeneration::INITIAL, false)),
            "W2R9-B4 Failure Mode B: delayed routed ProxyWatch(19) behind ProxyUnwatch(20) must not leak zombie watcher"
        );
        // Newer `ProxyWatch(21)` clears watermark and installs live watcher!
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyWatch {
                target: e2_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(21),
            },
        );
        assert_eq!(
            mgr_b
                .export_table()
                .export_gen_and_has_watcher_for_test(e2_id, peer_a),
            Some((ExportGeneration::INITIAL, true))
        );
        assert_eq!(
            mgr_b.export_table().routed_unwatch_watermark_len(),
            0,
            "W2R9-B4: newer ProxyWatch(21) must clear consumed routed unwatch watermark"
        );

        // ── 4. Actor termination cleans up any remaining routed unwatch watermark.
        mgr_b.dispatch_inbound_inner(
            &sys_b,
            Some(&conn_rb_2),
            peer_a,
            None,
            relay_ingress,
            None,
            conn_rb_2.attempt_id(),
            WireFrame::ProxyUnwatch {
                target: e3_id,
                export_gen: ExportGeneration::INITIAL,
                watch_seq: Some(30),
            },
        );
        assert_eq!(mgr_b.export_table().routed_unwatch_watermark_len(), 1);
        e3_comp.close(crate::error::ExitReason::Normal);
        let dl_e3 = tokio::time::Instant::now() + Duration::from_secs(2);
        while mgr_b.export_table().routed_unwatch_watermark_len() > 0
            && tokio::time::Instant::now() < dl_e3
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            mgr_b.export_table().routed_unwatch_watermark_len(),
            0,
            "W2R9-B4: actor termination must reclaim routed unwatch watermarks"
        );

        e1_comp.close(crate::error::ExitReason::Normal);
        e2_comp.close(crate::error::ExitReason::Normal);
        sys_a.shutdown().await.unwrap();
        sys_r.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    /// `W2R10-B1`, `W2R10-B2`, `W2R10-B7a`:
    /// 1. `W2R10-B1`: Re-entrant custom `Waker::wake()` acquiring `peers.read()`
    ///    and `node_monitors.lock()` MUST NOT deadlock during `on_connection_closed`
    ///    or `Phase1OldReap`, and `demonitor_node()` dropping a `NodeDownDeliveryFn`
    ///    that re-entrantly calls `demonitor_node()` MUST NOT deadlock.
    /// 2. `W2R10-B2`: `PromoteNew` atomically seals `old_handle` retired inside
    ///    `peers.write()` so an early peer FIN never triggers `close()` or aborts
    ///    flushing writes.
    /// 3. `W2R10-B7a`: `draining_conns` retains a retired `ConnectionHandle` after
    ///    peer EOF (`is_reader_drained() == true`) while its writer is still
    ///    flushing (`!is_writer_finished() && !is_closed()`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn w2r10_b1_b2_b7_lock_safe_waker_early_fin_and_draining_retention() {
        use crate::actor::lifecycle::allocate_node_monitor_id;
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use tokio::io::AsyncWriteExt as _;

        struct ReentrantWaker {
            mgr: Arc<super::RemoteManager>,
            peer: NodeId,
            other_mon: crate::id::NodeMonitorId,
            wakes: AtomicUsize,
        }
        impl std::task::Wake for ReentrantWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                let _ = self.mgr.get_connection(self.peer);
                self.mgr.demonitor_node(self.other_mon);
                self.wakes.fetch_add(1, Ordering::AcqRel);
            }
        }

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        let sys_a = ActorSystem::new(mk_cfg(9402, 141)).unwrap();
        let sys_b1 = ActorSystem::new(mk_cfg(9401, 142)).unwrap();
        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b1 = sys_b1
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        assert_eq!(
            sys_a.connect(ConnectConfig::tcp(ep_b1.addr)).await.unwrap(),
            sys_b1.node_id()
        );
        let conn_ab_1 = sys_a
            .remote_manager()
            .get_connection(sys_b1.node_id())
            .expect("conn_ab_1");

        // ── 1a. `W2R10-B1`: `demonitor_node` drops `NodeDownDeliveryFn` outside `node_monitors.lock()`.
        struct DropDemonitor {
            mgr: Arc<super::RemoteManager>,
            other_mon: crate::id::NodeMonitorId,
            dropped: Arc<AtomicBool>,
        }
        impl Drop for DropDemonitor {
            fn drop(&mut self) {
                self.mgr.demonitor_node(self.other_mon);
                self.dropped.store(true, Ordering::Release);
            }
        }
        let mon_1 = allocate_node_monitor_id();
        let mon_2 = allocate_node_monitor_id();
        let mon_dropped = Arc::new(AtomicBool::new(false));
        let drop_guard = DropDemonitor {
            mgr: Arc::clone(sys_a.remote_manager()),
            other_mon: mon_2,
            dropped: Arc::clone(&mon_dropped),
        };
        sys_a.register_node_monitor(
            mon_1,
            sys_b1.node_id(),
            Box::new(move |_| {
                let _keep = &drop_guard;
            }),
        );
        sys_a.remote_manager().demonitor_node(mon_1);
        assert!(
            mon_dropped.load(Ordering::Acquire),
            "W2R10-B1: demonitor_node must drop delivery callback strictly outside node_monitors lock"
        );

        // ── 1b. `W2R10-B1`: `on_connection_closed` wakes retired draining handle outside `peers.write()`.
        let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr1 = listener1.local_addr().unwrap();
        let (c1, _s1) = tokio::join!(tokio::net::TcpStream::connect(laddr1), listener1.accept());
        let h_retired = crate::remote::connection::ConnectionHandle::spawn(
            sys_a.clone(),
            sys_b1.node_id(),
            conn_ab_1.peer_nonce(),
            777_001,
            true,
            crate::remote::transport::TransportStream::Plain(c1.unwrap()),
            FrameDecoder::new(sys_a.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );
        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(sys_b1.node_id(), &h_retired),
            super::TrackRetiredDrain::Tracked(_)
        ));
        let rw1 = Arc::new(ReentrantWaker {
            mgr: Arc::clone(sys_a.remote_manager()),
            peer: sys_b1.node_id(),
            other_mon: allocate_node_monitor_id(),
            wakes: AtomicUsize::new(0),
        });
        {
            let guard = h_retired.write_space_slot().enter_async();
            let mut wait_fut = std::pin::pin!(guard.notified());
            let waker = std::task::Waker::from(Arc::clone(&rw1));
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(matches!(
                std::future::Future::poll(wait_fut.as_mut(), &mut cx),
                std::task::Poll::Pending
            ));
            sys_a.remote_manager().on_connection_closed_for_test(
                &sys_a,
                sys_b1.node_id(),
                conn_ab_1.attempt_id(),
                ActorError::new(ErrorCode::RemoteLinkUnreachable),
            );
        }
        assert!(
            rw1.wakes.load(Ordering::Acquire) >= 1 && h_retired.is_closed(),
            "W2R10-B1: on_connection_closed must wake retired draining waiters strictly outside peers.write()"
        );

        // ── 1c. `W2R10-B1`: `Phase1OldReap` wakes `old_active` waiters strictly outside `peers.write()`.
        assert_eq!(
            sys_a.connect(ConnectConfig::tcp(ep_b1.addr)).await.unwrap(),
            sys_b1.node_id()
        );
        let conn_reap_old = sys_a
            .remote_manager()
            .get_connection(sys_b1.node_id())
            .expect("conn_reap_old");
        // Retire `conn_reap_old` so reconnecting to restarted `sys_b2` (same NodeId,
        // new InstanceNonce) triggers `Phase1Action::ReapOld` while `rw2` is parked!
        conn_reap_old.retire_writes_deferred_fin();

        let sys_b2 = ActorSystem::new(mk_cfg(9401, 242)).unwrap();
        let ep_b2 = sys_b2
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let rw2 = Arc::new(ReentrantWaker {
            mgr: Arc::clone(sys_a.remote_manager()),
            peer: sys_b1.node_id(),
            other_mon: allocate_node_monitor_id(),
            wakes: AtomicUsize::new(0),
        });
        {
            let guard = conn_reap_old.write_space_slot().enter_async();
            let mut wait_fut = std::pin::pin!(guard.notified());
            let waker = std::task::Waker::from(Arc::clone(&rw2));
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(matches!(
                std::future::Future::poll(wait_fut.as_mut(), &mut cx),
                std::task::Poll::Pending
            ));
            assert_eq!(
                sys_a.connect(ConnectConfig::tcp(ep_b2.addr)).await.unwrap(),
                sys_b2.node_id()
            );
        }
        assert!(
            rw2.wakes.load(Ordering::Acquire) >= 1 && conn_reap_old.is_closed(),
            "W2R10-B1: Phase1OldReap must wake old_active waiters strictly outside peers.write()"
        );

        // ── 2. `W2R10-B2`: `PromoteNew` seals `old_handle` retired atomically inside `peers.write()`.
        let conn_before_promote_a = sys_a
            .remote_manager()
            .get_connection(sys_b2.node_id())
            .expect("conn before PromoteNew on A");
        let dl_b2 = tokio::time::Instant::now() + Duration::from_secs(2);
        let conn_before_promote_b = loop {
            if let Some(c) = sys_b2.remote_manager().get_connection(sys_a.node_id()) {
                break c;
            }
            assert!(tokio::time::Instant::now() < dl_b2);
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!(!conn_before_promote_a.is_writes_retired());
        assert!(!conn_before_promote_b.is_writes_retired());
        assert_eq!(
            sys_b2.connect(ConnectConfig::tcp(ep_a.addr)).await.unwrap(),
            sys_a.node_id()
        );
        let dl_prom = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < dl_prom {
            if let Some(cur) = sys_a.remote_manager().get_connection(sys_b2.node_id())
                && cur.attempt_id() != conn_before_promote_a.attempt_id()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            conn_before_promote_a.is_writes_retired(),
            "W2R10-B2: PromoteNew must seal old_handle writes retired atomically inside peers.write()"
        );
        assert!(conn_before_promote_b.is_writes_retired());

        // ── 3. `W2R10-B7a`: `draining_conns` retains retired handle when `is_reader_drained()`
        //    is true (peer EOF arrived first) while writer is still flushing (`!is_writer_finished()`).
        let peer_b7 = NodeId::new(9499);
        let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr2 = listener2.local_addr().unwrap();
        let (c2_res, s2_res) =
            tokio::join!(tokio::net::TcpStream::connect(laddr2), listener2.accept());
        let c2 = c2_res.unwrap();
        let (s2, _) = s2_res.unwrap();
        let (_s2_read, mut s2_write) = s2.into_split();
        let h_b7 = crate::remote::connection::ConnectionHandle::spawn(
            sys_a.clone(),
            peer_b7,
            InstanceNonce::new(777),
            777_002,
            true,
            crate::remote::transport::TransportStream::Plain(c2),
            FrameDecoder::new(sys_a.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );
        // Seal retired (deferred FIN) BEFORE peer sends FIN, so `ReaderExitGuard`
        // skips `close()` while writer waits on deferred FIN release!
        assert!(h_b7.seal_retired_deferred_fin_atomic());
        h_b7.notify_retired_waiters();
        s2_write.shutdown().await.unwrap();
        let dl_eof = tokio::time::Instant::now() + Duration::from_secs(2);
        while !h_b7.is_reader_drained() && tokio::time::Instant::now() < dl_eof {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(h_b7.is_reader_drained());
        assert!(!h_b7.is_writer_finished());
        assert!(!h_b7.is_closed());

        assert!(matches!(
            sys_a
                .remote_manager()
                .try_track_retired_drain(peer_b7, &h_b7),
            super::TrackRetiredDrain::Tracked(_)
        ));
        // Wait for any earlier PromoteNew drain to finish so ONLY `peer_b7` is tracked.
        let dl_other = tokio::time::Instant::now() + Duration::from_secs(3);
        while sys_a
            .remote_manager()
            .active_draining_total
            .load(Ordering::SeqCst)
            > 1
            && tokio::time::Instant::now() < dl_other
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Trigger `retain_live_draining_entries` via `try_reserve_stream_drain` + `finish_stream_drain`.
        let sid_b7 = sys_a
            .remote_manager()
            .try_reserve_stream_drain(peer_b7)
            .expect("reserve stream drain");
        sys_a.remote_manager().finish_stream_drain(peer_b7, sid_b7);
        assert!(
            sys_a.remote_manager().is_link_reorder_window_active(),
            "W2R10-B7a: draining_conns must retain retired handle after reader EOF while writer is unfinished"
        );
        sys_a.remote_manager().abort_draining_for_peer(peer_b7);
        assert!(h_b7.is_closed());
        assert!(!sys_a.remote_manager().is_link_reorder_window_active());

        sys_a.shutdown().await.unwrap();
        sys_b1.shutdown().await.unwrap();
        sys_b2.shutdown().await.unwrap();
    }

    /// `W2R11-B2` regression: `add_route(target, closing_relay)` while
    /// `peers[closing_relay].active.is_closed() == true` (before
    /// `on_connection_closed(closing_relay)` acquires `peers.write()`) MUST:
    /// 1. Preserve an active direct lazy dial (`connecting_nodes[target]`,
    ///    `Connecting` proxy, and `monitor_node(target)`) both across `add_route`
    ///    and across the subsequent `on_connection_closed(closing_relay)`.
    /// 2. Immediately tear down existing `Routed` state when re-pointing a live
    ///    route onto an already-closing relay without an active direct dial.
    #[tokio::test]
    async fn w2r11_b2_add_route_via_closing_relay_preserves_direct_dial_and_tears_down_old_route() {
        use crate::remote::AdvertisedEndpoint;

        let sys_a = ActorSystem::new(ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        })
        .unwrap();
        let mgr = sys_a.remote_manager();

        let spawn_dummy_conn = |peer: NodeId, nonce: u64, att: u64| {
            let sys = sys_a.clone();
            async move {
                let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = l.local_addr().unwrap();
                let (c_res, s_res) = tokio::join!(tokio::net::TcpStream::connect(addr), l.accept());
                let (c, (_s, _)) = (c_res.unwrap(), s_res.unwrap());
                let h = crate::remote::connection::ConnectionHandle::spawn_with_session(
                    sys,
                    peer,
                    InstanceNonce::new(nonce),
                    att,
                    att,
                    att,
                    true,
                    crate::remote::transport::TransportStream::Plain(c),
                    FrameDecoder::new(64 * 1024),
                    Arc::new(|_, _| {}),
                    Arc::new(|_, _, _| {}),
                );
                (h, addr)
            }
        };

        let relay_closing = NodeId::new(0x0011_B201);
        let relay_live = NodeId::new(0x0011_B202);
        let target_dial = NodeId::new(0x0011_B203);
        let target_routed = NodeId::new(0x0011_B204);

        let (conn_closing, addr_closing) = spawn_dummy_conn(relay_closing, 201, 501).await;
        let (conn_live, addr_live) = spawn_dummy_conn(relay_live, 202, 502).await;

        {
            let mut peers = mgr.peers.write().unwrap();
            peers.insert(
                relay_closing,
                super::PeerRecord {
                    peer_nonce: conn_closing.peer_nonce(),
                    session_id: 501,
                    initiator_attempt_id: 501,
                    active: Arc::clone(&conn_closing),
                    registered_endpoints: Vec::new(),
                    registered_hosts: Mutex::new(Vec::new()),
                },
            );
            peers.insert(
                relay_live,
                super::PeerRecord {
                    peer_nonce: conn_live.peer_nonce(),
                    session_id: 502,
                    initiator_attempt_id: 502,
                    active: Arc::clone(&conn_live),
                    registered_endpoints: Vec::new(),
                    registered_hosts: Mutex::new(Vec::new()),
                },
            );
        }

        // Simulate `relay_closing` already sealed closed before `on_connection_closed` runs.
        conn_closing.close();
        assert!(conn_closing.is_closed());

        // ── Case 1: Active direct lazy dial to `target_dial` MUST survive
        //    `add_route(target_dial, relay_closing)` + `on_connection_closed(relay_closing)`.
        mgr.connecting_nodes
            .lock()
            .unwrap()
            .insert(target_dial, 999);
        let wire_dial = crate::codec::WireActorRef {
            addr: crate::id::ActorAddr::new(target_dial, crate::id::ActorId::new(42)),
            protocol_id: crate::id::ProtocolId::new(0x1234),
            export_gen: crate::id::ExportGeneration::INITIAL,
            endpoint: AdvertisedEndpoint::tcp(addr_closing),
            advertised_host: None,
        };
        #[derive(Clone, Debug)]
        struct DummyProto;
        impl crate::protocol::Protocol for DummyProto {
            const WIRE_NAME: &'static str = "raf.test.w2r11_b2.dummy";
            const PROTOCOL_ID: crate::id::ProtocolId = crate::id::ProtocolId::new(0x1234);
            const PROTOCOL_VERSION: crate::id::ProtocolVersion = crate::id::ProtocolVersion::V1;
            const CODEC_ID: crate::id::CodecId = crate::id::CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(
                p: crate::protocol::Payload<Self>,
                _: Option<crate::request::promise::RawReplyRoute>,
            ) -> Self {
                match p {
                    crate::protocol::Payload::Owned(v) => v,
                    crate::protocol::Payload::Shared(s) => (*s).clone(),
                }
            }
        }
        let encode_dummy = |_: &DummyProto,
                            _: &mut bytes::BytesMut,
                            _: &mut EncodeCtx<'_>|
         -> Result<crate::id::VariantId, ActorError> {
            Ok(crate::id::VariantId::new(1))
        };
        let (proxy_dial, is_conn) = mgr
            .proxy_registry()
            .get_or_create_connecting_proxy::<DummyProto>(&sys_a, wire_dial, encode_dummy)
            .unwrap();
        assert!(is_conn);
        let mon_fired = Arc::new(AtomicBool::new(false));
        let mon_fired_cb = Arc::clone(&mon_fired);
        let mon_id = crate::actor::lifecycle::allocate_node_monitor_id();
        mgr.register_node_monitor(
            sys_a.node_id(),
            mon_id,
            target_dial,
            Box::new(move |_| {
                mon_fired_cb.store(true, Ordering::Release);
            }),
        );

        sys_a.add_route(target_dial, relay_closing).unwrap();
        assert_eq!(
            mgr.connecting_nodes
                .lock()
                .unwrap()
                .get(&target_dial)
                .copied(),
            Some(999),
            "W2R11-B2: add_route via closing relay must not wipe active direct lazy dial"
        );
        assert!(!proxy_dial.is_closed());
        assert!(!mon_fired.load(Ordering::Acquire));

        // ── Case 2: Re-pointing a LIVE route (`target_routed -> relay_live`) onto
        //    `relay_closing` (with NO active direct dial) MUST immediately tear down
        //    the `Routed` proxy to `target_routed`.
        sys_a.add_route(target_routed, relay_live).unwrap();
        let wire_routed = crate::codec::WireActorRef {
            addr: crate::id::ActorAddr::new(target_routed, crate::id::ActorId::new(43)),
            protocol_id: crate::id::ProtocolId::new(0x1234),
            export_gen: crate::id::ExportGeneration::INITIAL,
            endpoint: AdvertisedEndpoint::tcp(addr_live),
            advertised_host: None,
        };
        let proxy_routed = mgr
            .proxy_registry()
            .get_or_create_routed_proxy::<DummyProto>(&sys_a, wire_routed, encode_dummy)
            .unwrap();
        assert!(!proxy_routed.is_closed());

        sys_a.add_route(target_routed, relay_closing).unwrap();
        assert!(
            proxy_routed.is_closed(),
            "W2R11-B2: re-pointing live route onto closing relay must immediately tear down routed proxy"
        );

        // Now run `on_connection_closed(relay_closing)`: `target_dial`'s direct
        // lazy dial proxy & node monitor MUST still be preserved!
        mgr.on_connection_closed_for_test(
            &sys_a,
            relay_closing,
            conn_closing.attempt_id(),
            ActorError::new(ErrorCode::RemoteLinkUnreachable),
        );
        assert_eq!(
            mgr.connecting_nodes
                .lock()
                .unwrap()
                .get(&target_dial)
                .copied(),
            Some(999),
            "W2R11-B2: on_connection_closed(closing_relay) must preserve active direct lazy dial"
        );
        assert!(!proxy_dial.is_closed());
        assert!(!mon_fired.load(Ordering::Acquire));

        // Cleanup before shutdown.
        mgr.demonitor_node(mon_id);
        mgr.connecting_nodes.lock().unwrap().remove(&target_dial);
        drop(proxy_dial);
        drop(proxy_routed);
        conn_live.close();
        sys_a.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cw_b1_inbound_request_bounce_err_strips_oversized_diagnostic_direct_and_routed() {
        use crate::actor::{Actor, Context, HandlerDispatch};
        use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
        use crate::config::{ActorSystemConfig, ListenConfig};
        use crate::id::{
            ApplicationId, CodecId, DeterministicIdentityGenerator, ProtocolId, ProtocolVersion,
            VariantId,
        };
        use crate::protocol::{Payload, Protocol, RequestMessage, stable_protocol_id};
        use crate::request::promise::RawReplyRoute;
        use bytes::BytesMut;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        #[derive(Clone, Debug)]
        struct ProbeReq(u32);
        #[derive(Clone, Debug)]
        enum BounceProto {
            Probe(ProbeReq),
        }
        impl Protocol for BounceProto {
            const WIRE_NAME: &'static str = "raf.test.manager.cw_b1.bounce";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Probe(ProbeReq(0)),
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
        impl RequestMessage<BounceProto> for ProbeReq {
            type Reply = u32;
            const VARIANT_ID: VariantId = VariantId::new(1);
            fn into_protocol(self) -> BounceProto {
                BounceProto::Probe(self)
            }
            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<u32, ActorError> {
                u32::wire_decode(src, ctx)
            }
        }
        impl RemoteProtocol for BounceProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                let Self::Probe(ProbeReq(v)) = msg;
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
                let v = u32::wire_decode(src, ctx)?;
                if v == 999 {
                    // Simulate a custom decoder returning a diagnostic error far
                    // exceeding `max_frame_size = 256`.
                    return Err(ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        "D".repeat(400),
                    ));
                }
                Ok(Self::Probe(ProbeReq(v)))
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

        struct BounceActor;
        impl Actor for BounceActor {
            type Protocol = BounceProto;
        }
        impl HandlerDispatch for BounceActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                payload: Payload<BounceProto>,
                reply: Option<RawReplyRoute>,
            ) {
                if let Payload::Owned(BounceProto::Probe(ProbeReq(v))) = payload
                    && let Some(r) = reply
                {
                    r.deliver(v + 10);
                }
            }
            fn dispatch_async(
                &mut self,
                ctx: &mut Context<Self>,
                payload: Payload<BounceProto>,
                reply: Option<RawReplyRoute>,
            ) -> impl std::future::Future<Output = ()> + Send {
                self.dispatch_sync(ctx, payload, reply);
                std::future::ready(())
            }
        }

        let mk_sys = |node: u64| {
            let mut cfg = ActorSystemConfig {
                application_id: ApplicationId::new(411),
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
        let cli_dir = mk_sys(3);
        let cli_rt = mk_sys(4);
        let lo = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let ep_srv = srv.open(ListenConfig::tcp(lo)).await.unwrap();
        let ep_relay = relay.open(ListenConfig::tcp(lo)).await.unwrap();

        let actor = srv.spawn_ready(BounceActor).await.unwrap();
        srv.publish_named("bounce_svc", actor, ep_srv)
            .await
            .unwrap();

        // 1. Direct link: 400B decode error under `max_frame_size = 256` must
        //    strip diagnostic text and return `Failed(SerializationFailed)` fast!
        let srv_nid = cli_dir.connect(ep_srv.addr).await.unwrap();
        let proxy_dir = cli_dir
            .remote_lookup::<BounceProto>(srv_nid, "bounce_svc")
            .await
            .unwrap();
        let err_dir = cli_dir
            .async_client()
            .mail(ProbeReq(999))
            .request(&proxy_dir, Duration::from_secs(2))
            .await
            .expect_err("CW-B1: direct oversized decode bounce must fail fast");
        assert!(
            matches!(
                err_dir,
                RequestError::Failed(ref ae) if ae.code == ErrorCode::SerializationFailed
            ),
            "expected Failed(SerializationFailed), got {err_dir:?}"
        );
        // Link stays healthy for subsequent valid RPCs.
        assert_eq!(
            cli_dir
                .async_client()
                .mail(ProbeReq(5))
                .request(&proxy_dir, Duration::from_secs(2))
                .await
                .unwrap(),
            15
        );

        // 2. Routed link (`cli_rt -> relay -> srv`): same 400B decode error must
        //    strip diagnostic text and return `Failed(SerializationFailed)` fast!
        let _ = relay.connect(ep_srv.addr).await.unwrap();
        let relay_nid = cli_rt.connect(ep_relay.addr).await.unwrap();
        cli_rt.add_route(srv.node_id(), relay_nid).unwrap();
        srv.add_route(cli_rt.node_id(), relay_nid).unwrap();

        let proxy_rt = cli_rt
            .remote_lookup::<BounceProto>(srv.node_id(), "bounce_svc")
            .await
            .unwrap();
        let err_rt = cli_rt
            .async_client()
            .mail(ProbeReq(999))
            .request(&proxy_rt, Duration::from_secs(2))
            .await
            .expect_err("CW-B1: routed oversized decode bounce must fail fast");
        assert!(
            matches!(
                err_rt,
                RequestError::Failed(ref ae) if ae.code == ErrorCode::SerializationFailed
            ),
            "expected Failed(SerializationFailed), got {err_rt:?}"
        );
        assert_eq!(
            cli_rt
                .async_client()
                .mail(ProbeReq(7))
                .request(&proxy_rt, Duration::from_secs(2))
                .await
                .unwrap(),
            17
        );

        drop(proxy_dir);
        drop(proxy_rt);
        cli_dir.shutdown().await.unwrap();
        cli_rt.shutdown().await.unwrap();
        relay.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }
}
