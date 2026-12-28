//! Remote actor proxy registry (`ProxyRegistry`), `ProxyControlBlock`,
//! `ProxyWatch`/`ProxyUnwatch` merged monitoring, non-resurrecting
//! `ProxyGeneration`, and server-side [`RemoteReplySink`] (SPEC §10.2, §12.2,
//! §14.1).

use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::actor::{ActorRef, Down};
use crate::codec::{EncodeCtx, WireActorRef, WireEncodePlan};
use crate::error::{ActorError, ErrorCode, ExitReason, RequestError, SendError};
use crate::id::{
    ActorAddr, ActorId, CodecId, ExportGeneration, InstanceNonce, MonitorId, NodeId, ProtocolId,
    ProtocolVersion, VariantId,
};
use crate::lockfree::CachePadded;
use crate::mailbox::backpressure::{AsyncDeadline, CancelOnDrop, SpaceWaiterSlot};
use crate::mailbox::{Envelope, EnvelopeBody, MessageOrigin, Priority, PushOutcome};
use crate::protocol::Protocol;
use crate::remote::AdvertisedEndpoint;
use crate::remote::connection::{ConnectionHandle, OutboundFrame};
use crate::remote::frame::{ROUTED_ENVELOPE_HEADER_LEN, ResponseErrFrame, WireFrame};

/// Payload threshold (`1 KiB`, `S3P-10`) at or above which `OneWay` remote
/// broadcasts enqueue `OutboundFrame::Segmented { header, payload }` to share
/// the pre-encoded payload `Bytes` across `N` remote connections with zero `memcpy`.
const SEGMENTED_BROADCAST_THRESHOLD: usize = 1024;

/// Maximum prefix byte length eligible for zero-copy detached-tail broadcast
/// fan-out (`MC-P1`): keeps per-subscriber header copies tiny while eliminating
/// full `16 KiB`–`1 MB` payload heap allocation and `memcpy` in
/// `encode_broadcast_body`.
const MAX_DETACHED_BROADCAST_PREFIX: usize = 512;

/// Pre-encoded broadcast message body cached once per local `ActorSystem`
/// across all remote proxy subscribers in `Multicaster::push_internal`.
pub(crate) enum PreencodedBroadcastBody {
    /// Complete contiguous encoded body (`< 1 KiB` inlined per subscriber, or
    /// `>= 1 KiB` shared via `OutboundFrame::Segmented`).
    Contiguous(Bytes),
    /// Tiny encoded prefix plus zero-copy detached trailing `Bytes` (`>= 16 KiB`),
    /// avoiding a full payload allocation and `memcpy` during broadcast fan-out (`MC-P1`).
    Detached { prefix: Bytes, tail: Bytes },
}
use crate::request::MessageId;
use crate::request::promise::ReplySink;
use crate::runtime::ActorSystem;
use crate::runtime::control_block::{AttachmentId, LocalWeakHeader};

/// Boxed raw wire payload delivered via `EndpointDirectory` on inbound remote
/// `ResponseOk`, decoded lazily inside `RequestFuture` / `BlockingRequestHandle`
/// / `ClientRequestFuture` with zero overhead on local requests.
pub(crate) struct WireResponsePayload {
    pub(crate) bytes: Bytes,
    pub(crate) system: ActorSystem,
}

/// Function pointer encoding a protocol message into variant bytes.
pub(crate) type ProtocolEncodeFn<P> =
    fn(&P, &mut BytesMut, &mut EncodeCtx<'_>) -> Result<VariantId, ActorError>;

/// Function pointer encoding a type-erased reply `&R` for a request variant.
pub(crate) type VariantReplyEncodeFn =
    fn(VariantId, &dyn Any, &mut BytesMut, &mut EncodeCtx<'_>) -> Result<(), ActorError>;

/// Function pointer computing the pre-sizing / bulk-alignment plan for a
/// type-erased reply `&R`.
pub(crate) type VariantReplyPlanFn = fn(VariantId, &dyn Any) -> WireEncodePlan;

/// Allocates an outbound frame buffer sized from `plan.contiguous_hint`
/// (using a small fallback for unknown or oversized estimates) and applies 32-byte relative
/// source/destination alignment strictly when `plan.align_target` is present
/// (copied bulk slices `>= 8 KiB`).
#[inline]
fn prepare_outbound_wire_buf(
    frame_hdr_len: usize,
    fallback_cap: usize,
    max_frame_size: usize,
    plan: WireEncodePlan,
) -> BytesMut {
    let Some(initial_cap) = plan
        .contiguous_hint
        .and_then(|hint| frame_hdr_len.checked_add(hint))
        .filter(|&size| size <= max_frame_size)
    else {
        // An overestimate is not a reason to allocate the entire frame budget
        // or to reject a message. The actual encoder checks every write.
        return BytesMut::with_capacity(fallback_cap.min(max_frame_size));
    };
    if let Some((body_off, src_mod)) = plan.align_target
        && body_off < initial_cap.saturating_sub(frame_hdr_len)
    {
        let mut buf = BytesMut::with_capacity(initial_cap.saturating_add(31));
        // Only the low five bits matter. Custom plans supply hints, not bounds.
        let dst_data_mod = (buf
            .as_ptr()
            .addr()
            .wrapping_add(frame_hdr_len)
            .wrapping_add(body_off))
            & 31;
        let pad = (usize::from(src_mod) + 32 - dst_data_mod) & 31;
        if pad > 0 {
            buf.put_bytes(0, pad);
            buf.advance(pad);
        }
        return buf;
    }
    BytesMut::with_capacity(initial_cap)
}

/// Callback delivering a `Down` notification to an external endpoint
/// (`AsyncClient` / `ScopedActor`).
pub(crate) type ProxyDownCallback = Box<dyn FnOnce(Down, Priority) + Send + 'static>;

/// One-shot termination callback registered via `attach_on_terminate`.
pub(crate) type ProxyTerminateFn = Box<dyn FnOnce(&ExitReason) + Send + 'static>;

/// Opaque unsized coercion wrapper hiding `ProxyControlBlock`'s internal
/// `Mutex`/`AtomicUsize` from `clippy::mutable_key_type` so `ActorRef<P>` and
/// `WeakActorRef<P>` remain warning-free `HashMap`/`HashSet` keys (their `Eq`
/// and `Hash` compare strictly immutable `ActorAddr`!).
pub(crate) trait ProxyToken: Send + Sync + 'static {
    fn as_pcb(&self) -> &ProxyControlBlock;
    fn clone_pcb_arc(&self) -> Arc<ProxyControlBlock>;
}

impl ProxyToken for ProxyControlBlock {
    #[inline]
    fn as_pcb(&self) -> &ProxyControlBlock {
        self
    }

    #[inline]
    fn clone_pcb_arc(&self) -> Arc<ProxyControlBlock> {
        self.self_weak
            .upgrade()
            .expect("live ProxyToken guarantees Arc<ProxyControlBlock> is alive")
    }
}

enum ProxyMonitorEntry {
    Actor {
        watcher: LocalWeakHeader,
        priority: Priority,
    },
    Callback {
        priority: Priority,
        cb: ProxyDownCallback,
    },
}

struct QueuedPreConnectFrame {
    priority: Priority,
    /// Zero-copy `OutboundFrame` (preserves `OutboundFrame::Segmented` without
    /// flattening inside `pcb.state.lock()`, `W2-P4`).
    frame: OutboundFrame,
    /// Present for `Request` frames so flush failure during `Connecting -> Ready`
    /// promotion immediately bounces a `RequestError` back to the requester.
    request_meta: Option<(Option<ActorId>, MessageId)>,
}

#[allow(dead_code)]
enum ProxyConnState {
    Ready(Arc<ConnectionHandle>),
    /// Indirect multi-hop relay routing via `FrameKind::ReservedRouted (0xFF)` (`S59`).
    Routed,
    /// Non-blocking third-node lazy connect (`Connecting` state, SPEC §13).
    Connecting {
        queued: VecDeque<QueuedPreConnectFrame>,
        queued_bytes: usize,
        pending_controls: Vec<WireFrame>,
        /// Deduplicated idempotent `KillActor` flag (`W2-B18`) so spamming
        /// `connecting_proxy.kill()` never grows `pending_controls` unboundedly.
        pending_kill: bool,
    },
    Closed(ExitReason),
}

/// Distinguishes confirmed remote actor death (`ProxyDown`) from export
/// revocation (`ActorUnpublished`) and local/transport teardown (`W2R4-B2`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ProxyCloseKind {
    /// Confirmed remote actor termination via inbound `WireFrame::ProxyDown`.
    RemoteDeath,
    /// Export revocation (`ActorUnpublished` or newer-`ExportGeneration` eviction).
    Unpublished,
    /// Transport/local teardown (peer disconnect, route removal, lazy-dial
    /// timeout/failure, unreferenced GC, or local system shutdown).
    TransportOrLocal,
}

/// Fast non-cryptographic hasher for locally-generated `AttachmentId` keys
/// inside [`ProxyTerminateStorage`] (`W2R6-P2`).
#[derive(Default)]
struct AttachmentIdHasher(u64);

impl Hasher for AttachmentIdHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self
                .0
                .wrapping_mul(0x517c_c1b7_2722_0a95)
                .wrapping_add(u64::from(b));
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        let mut x = i;
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = x ^ (x >> 31);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

type AttachmentIdMap =
    HashMap<AttachmentId, ProxyTerminateFn, BuildHasherDefault<AttachmentIdHasher>>;

const PROXY_TERM_SMALL_CAP: usize = 8;
const PROXY_TERM_SPARSE_SHRINK_CAP: usize = 256;

/// Hybrid `on_terminate` callback storage (`W2R6-P2`): inline `Vec` for `<= 8`
/// attachments (zero extra heap map), automatically upgrading to a boxed
/// `HashMap + peak` for O(1) `detach_on_terminate` and tombstone-safe sparse
/// shrinking under high-churn fan-out.
enum ProxyTerminateStorage {
    Small(Vec<(AttachmentId, ProxyTerminateFn)>),
    Large(Box<(AttachmentIdMap, usize)>),
}

impl Default for ProxyTerminateStorage {
    #[inline]
    fn default() -> Self {
        Self::Small(Vec::new())
    }
}

impl ProxyTerminateStorage {
    #[inline]
    fn insert(&mut self, id: AttachmentId, cb: ProxyTerminateFn) {
        match self {
            Self::Small(vec) => {
                if vec.len() < PROXY_TERM_SMALL_CAP {
                    vec.push((id, cb));
                } else {
                    let mut map = AttachmentIdMap::with_capacity_and_hasher(
                        vec.len() * 2,
                        BuildHasherDefault::default(),
                    );
                    for (k, v) in vec.drain(..) {
                        map.insert(k, v);
                    }
                    map.insert(id, cb);
                    let peak = map.len();
                    *self = Self::Large(Box::new((map, peak)));
                }
            }
            Self::Large(boxed) => {
                boxed.0.insert(id, cb);
                let len = boxed.0.len();
                if len > boxed.1 {
                    boxed.1 = len;
                }
            }
        }
    }

    #[inline]
    fn remove(&mut self, id: AttachmentId) -> Option<ProxyTerminateFn> {
        match self {
            Self::Small(vec) => {
                let pos = vec.iter().position(|(existing, _)| *existing == id)?;
                let (_, cb) = vec.swap_remove(pos);
                Some(cb)
            }
            Self::Large(boxed) => {
                let cb = boxed.0.remove(&id)?;
                if boxed.0.is_empty() {
                    *self = Self::Small(Vec::new());
                } else if boxed.1 > PROXY_TERM_SPARSE_SHRINK_CAP
                    && boxed.0.len().saturating_mul(4) < boxed.1
                {
                    let target = boxed.0.len().saturating_mul(2);
                    boxed.0.shrink_to(target);
                    boxed.1 = target;
                }
                Some(cb)
            }
        }
    }

    #[inline]
    fn take_all(&mut self) -> Self {
        std::mem::take(self)
    }

    #[inline]
    fn run_all(self, addr: ActorAddr, reason: &ExitReason, phase: &'static str) {
        match self {
            Self::Small(vec) => {
                for (_id, cb) in vec {
                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(reason)))
                        .is_err()
                    {
                        log::error!(
                            "remote proxy on_terminate callback panicked during {phase} of {addr}"
                        );
                    }
                }
            }
            Self::Large(boxed) => {
                for (_id, cb) in boxed.0 {
                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(reason)))
                        .is_err()
                    {
                        log::error!(
                            "remote proxy on_terminate callback panicked during {phase} of {addr}"
                        );
                    }
                }
            }
        }
    }

    #[cfg(test)]
    #[allow(dead_code)]
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Small(vec) => vec.len(),
            Self::Large(boxed) => boxed.0.len(),
        }
    }

    #[cfg(test)]
    #[inline]
    fn capacity(&self) -> usize {
        match self {
            Self::Small(vec) => vec.capacity(),
            Self::Large(boxed) => boxed.0.capacity(),
        }
    }
}

struct ProxyState {
    conn: ProxyConnState,
    watch_sent: bool,
    unwatch_sent: bool,
    /// Classification of how `conn` transitioned to `Closed` (`W2R4-B2`).
    close_kind: ProxyCloseKind,
    /// Monotonic `LinkSessionTable::next_lifecycle_seq()` stamped on confirmed
    /// `ProxyCloseKind::RemoteDeath` (`0` otherwise), establishing causality
    /// against inbound `LinkEstablish` across peer restarts (`W2R5-B5`).
    closed_seq: u64,
    monitors: HashMap<MonitorId, ProxyMonitorEntry>,
    /// Active local actors linked to this remote proxy mapped to their latest
    /// `LinkSessionTable` outbound generation (`BUG-02` ABA-safe ownership).
    links: HashMap<ActorAddr, u64>,
    /// High-water peaks for tombstone-safe hysteresis shrinking (`W2R3-B10`).
    peak_monitors: usize,
    peak_links: usize,
    on_terminate: ProxyTerminateStorage,
}

/// RAII wrapper for a deferred `ProxyWatch` / `ProxyUnwatch` whose counter
/// (`pending_deferred_watches` / `pending_deferred_unwatches`) was incremented
/// while holding `ProxyRegistry::proxies` or `pcb.state` (`W2R3-B9`, `W2R6-B4`).
///
/// Guarantees zero counter leaks even if a caller panics or unwinds before
/// reaching [`ProxyControlBlock::dispatch_deferred_control`].
struct DeferredControl<'a> {
    counter: &'a AtomicUsize,
    expected_session: Option<(InstanceNonce, Option<u64>)>,
    frame: WireFrame,
}

impl<'a> DeferredControl<'a> {
    #[inline]
    fn watch(
        registry: &'a ProxyRegistry,
        expected_session: Option<(InstanceNonce, Option<u64>)>,
        target: ActorId,
        export_gen: ExportGeneration,
    ) -> Self {
        registry
            .pending_deferred_watches
            .fetch_add(1, Ordering::SeqCst);
        Self {
            counter: &registry.pending_deferred_watches,
            expected_session,
            frame: WireFrame::ProxyWatch {
                target,
                export_gen,
                watch_seq: None,
            },
        }
    }

    #[inline]
    fn unwatch(
        registry: &'a ProxyRegistry,
        expected_session: Option<(InstanceNonce, Option<u64>)>,
        target: ActorId,
        export_gen: ExportGeneration,
    ) -> Self {
        registry
            .pending_deferred_unwatches
            .fetch_add(1, Ordering::SeqCst);
        Self {
            counter: &registry.pending_deferred_unwatches,
            expected_session,
            frame: WireFrame::ProxyUnwatch {
                target,
                export_gen,
                watch_seq: None,
            },
        }
    }
}

impl Drop for DeferredControl<'_> {
    #[inline]
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Atomic state snapshot produced by [`ProxyControlBlock::seal_closed_locked`]
/// while holding `pcb.state` (and optionally `ProxyRegistry::proxies` /
/// `RemoteManager::peers`), then dispatched strictly outside ALL locks via
/// [`ProxyControlBlock::finish_termination`] (`W2R6-B5`, `SM-2`).
pub(crate) struct SealedProxyTermination {
    reason: ExitReason,
    close_kind: ProxyCloseKind,
    closed_seq: u64,
    monitors: HashMap<MonitorId, ProxyMonitorEntry>,
    links: HashMap<ActorAddr, u64>,
    callbacks: ProxyTerminateStorage,
    released_connecting: Option<(usize, usize)>,
    bounced_requests: Vec<(Option<ActorId>, MessageId, Priority, RequestError)>,
    wake_conn: Option<Arc<ConnectionHandle>>,
    dropped_ready_conn: Option<Arc<ConnectionHandle>>,
    dropped_controls: Vec<WireFrame>,
    was_routed: bool,
}

/// Batch of proxies atomically removed from `ProxyRegistry` AND sealed `Closed`
/// inside `peers.write() -> proxies -> pcb.state` (`W2R6-B5`, `SM-2`), ready to
/// dispatch strictly outside all locks.
#[derive(Default)]
pub(crate) struct SealedPeerProxies {
    items: Vec<(Arc<ProxyControlBlock>, SealedProxyTermination)>,
    already_closed: Vec<Arc<ProxyControlBlock>>,
}

/// Tiny immutable identity + weak-token anchor allocated once per remote proxy
/// so [`RemoteWeakErased`] and [`RemoteWeakProxyRef`] remain a single 8-byte
/// thin pointer (`size_of::<WeakRecipient<M>>() <= 32`) while letting the full
/// [`ProxyControlBlock`] (including its `ActorSystem` view and state) drop
/// immediately once all strong proxy references vanish (`V02-H11`).
struct ProxyWeakAnchor {
    addr: ActorAddr,
    token: Weak<dyn ProxyToken>,
}

/// Shared, zero-`unsafe` control block backing all local `ActorRef<P>` handles
/// pointing to a single remote exported actor (`ActorAddr`).
///
/// Enforces SPEC §10.2 invariants:
/// - Single `ProxyWatch` sent on proxy creation (shared across all local
///   watchers/clones).
/// - Automatic `ProxyUnwatch` when `strong_refs + monitors + links == 0`.
/// - Permanent `Closed` state once `ProxyDown`, `ActorUnpublished`, or peer
///   disconnect occurs — old `ProxyGeneration` NEVER resurrects!
pub(crate) struct ProxyControlBlock {
    addr: ActorAddr,
    protocol_id: ProtocolId,
    protocol_version: ProtocolVersion,
    codec_id: CodecId,
    export_gen: ExportGeneration,
    endpoint: AdvertisedEndpoint,
    advertised_host: Option<(Arc<str>, u16)>,
    proxy_gen: u64,
    system: ActorSystem,
    self_weak: Weak<Self>,
    weak_anchor: Arc<ProxyWeakAnchor>,
    /// Cache-line isolated from `ready_conn` so multi-producer `ActorRef`
    /// clone/drop traffic never false-shares with steady-state sends (`W2-P3`).
    strong_refs: CachePadded<AtomicUsize>,
    closed_fast: AtomicBool,
    /// Lock-free hint set to `true` while `state.conn` is `ProxyConnState::Routed`
    /// (`W2R2-P3`), letting `encode_envelope_for_pcb_exact` tighten the frame
    /// budget by `ROUTED_ENVELOPE_HEADER_LEN` up front on indirect routes
    /// with zero overhead on the `Ready` fast path.
    is_routed_fast: AtomicBool,
    /// Bound peer `(InstanceNonce, Option<session_id>)` pinned on first `Ready`
    /// attachment so retired reroutes, `Ready` promotions, and outbound
    /// `PendingTable` slots NEVER cross onto a restarted peer incarnation OR a
    /// disconnect + same-`InstanceNonce` reconnect (`R2-BUG-02`, `W2R6-B4`).
    bound_session: OnceLock<(InstanceNonce, Option<u64>)>,
    /// Pure leaf `RwLock` mirroring `ProxyConnState::Ready(conn)` so steady-state
    /// outbound business/control sends read the active connection concurrently
    /// without locking `self.state` or cloning/dropping `Arc<ConnectionHandle>`
    /// (cache-line isolated from `strong_refs`, `W2-P3`).
    ready_conn: CachePadded<RwLock<Option<Arc<ConnectionHandle>>>>,
    state: Mutex<ProxyState>,
}

impl ProxyControlBlock {
    #[inline]
    pub(crate) const fn addr(&self) -> ActorAddr {
        self.addr
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) const fn protocol_id(&self) -> ProtocolId {
        self.protocol_id
    }

    #[inline]
    pub(crate) const fn export_gen(&self) -> ExportGeneration {
        self.export_gen
    }

    #[inline]
    pub(crate) const fn proxy_gen(&self) -> u64 {
        self.proxy_gen
    }

    #[inline]
    pub(crate) fn system(&self) -> &ActorSystem {
        &self.system
    }

    #[inline]
    pub(crate) fn bound_peer_nonce(&self) -> Option<InstanceNonce> {
        self.bound_session.get().map(|&(n, _)| n)
    }

    #[inline]
    pub(crate) fn bound_peer_session_id(&self) -> Option<u64> {
        self.bound_session.get().and_then(|&(_, sid)| sid)
    }

    #[inline]
    pub(crate) fn bound_peer_session(&self) -> Option<(InstanceNonce, Option<u64>)> {
        self.bound_session.get().copied()
    }

    #[inline]
    pub(crate) fn is_closed_fast(&self) -> bool {
        self.closed_fast.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn set_bound_session_for_test(&self, nonce: InstanceNonce, session_id: Option<u64>) {
        let _ = self.bound_session.set((nonce, session_id));
    }

    #[inline]
    pub(crate) fn wire_actor_ref(&self) -> WireActorRef {
        WireActorRef {
            addr: self.addr,
            protocol_id: self.protocol_id,
            export_gen: self.export_gen,
            endpoint: self.endpoint,
            advertised_host: self.advertised_host.clone(),
        }
    }

    #[inline]
    pub(crate) fn closed_reason(&self) -> Option<ExitReason> {
        self.closed_reason_and_kind().map(|(r, _)| r)
    }

    /// Returns `Some((reason, close_kind))` if this proxy is closed (`W2R3-B7`, `W2R4-B2`).
    #[inline]
    pub(crate) fn closed_reason_and_kind(&self) -> Option<(ExitReason, ProxyCloseKind)> {
        self.closed_reason_kind_and_seq().map(|(r, k, _)| (r, k))
    }

    /// Returns `Some((reason, close_kind, closed_seq))` if this proxy is closed
    /// (`W2R3-B7`, `W2R4-B2`, `W2R5-B5`).
    #[inline]
    pub(crate) fn closed_reason_kind_and_seq(&self) -> Option<(ExitReason, ProxyCloseKind, u64)> {
        if !self.closed_fast.load(Ordering::Acquire) {
            return None;
        }
        let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if let ProxyConnState::Closed(ref r) = st.conn {
            Some((r.clone(), st.close_kind, st.closed_seq))
        } else {
            None
        }
    }

    #[inline]
    fn replace_ready_conn(
        &self,
        conn: Option<Arc<ConnectionHandle>>,
    ) -> Option<Arc<ConnectionHandle>> {
        std::mem::replace(
            &mut *self.ready_conn.write().unwrap_or_else(|p| p.into_inner()),
            conn,
        )
    }

    /// Sends `ProxyWatch` lazily when a `Ready` proxy transitions from
    /// unreferenced (`watch_sent == false`, e.g., promoted while draining
    /// pre-connect frames) back to referenced/monitored/linked.
    ///
    /// If the cached `conn` is retired and requires fallback routing through
    /// `RemoteManager::peers`, returns `Some(DeferredControl)` so the caller
    /// dispatches it STRICTLY OUTSIDE `ProxyRegistry::proxies` and `pcb.state`
    /// (`V02-H08`, `W2R3-B9`), eliminating AB-BA lock inversion and panic leaks.
    #[inline]
    #[must_use]
    fn ensure_watch_sent_locked<'a>(
        &self,
        registry: &'a ProxyRegistry,
        st: &mut ProxyState,
    ) -> Option<DeferredControl<'a>> {
        if !st.watch_sent && !st.unwatch_sent {
            let has_pending_unwatch =
                registry.pending_deferred_unwatches.load(Ordering::SeqCst) > 0;
            match st.conn {
                ProxyConnState::Ready(ref conn) if !conn.is_closed() => {
                    st.watch_sent = true;
                    if has_pending_unwatch {
                        return Some(DeferredControl::watch(
                            registry,
                            Some((conn.peer_nonce(), conn.session_id())),
                            self.addr.actor_id,
                            self.export_gen,
                        ));
                    }
                    let frame = WireFrame::ProxyWatch {
                        target: self.addr.actor_id,
                        export_gen: self.export_gen,
                        watch_seq: Some(registry.next_watch_seq()),
                    };
                    if conn.send_control_frame(&frame).is_err() && conn.is_writes_retired() {
                        return Some(DeferredControl::watch(
                            registry,
                            Some((conn.peer_nonce(), conn.session_id())),
                            self.addr.actor_id,
                            self.export_gen,
                        ));
                    }
                }
                ProxyConnState::Routed => {
                    st.watch_sent = true;
                    return Some(DeferredControl::watch(
                        registry,
                        None,
                        self.addr.actor_id,
                        self.export_gen,
                    ));
                }
                _ => {}
            }
        }
        None
    }

    /// Dispatches a deferred `ProxyWatch` / `ProxyUnwatch` strictly serialized
    /// under `deferred_watch_order` (`GLM-BUG-19`, `W2R2-B7`, `W2R3-B5`, `W2R3-B9`, `W2R6-B4`).
    ///
    /// `ctrl` is dropped AFTER `_order` releases (parameters drop after locals),
    /// keeping the pending counter non-zero for the entire critical section.
    ///
    /// Returns `true` if the frame was enqueued on the wire OR legitimately
    /// suppressed, and `false` if sending a live `ProxyWatch` failed.
    #[inline]
    fn dispatch_deferred_control(&self, ctrl: Option<DeferredControl<'_>>) -> bool {
        let Some(mut ctrl) = ctrl else {
            return true;
        };
        let registry = self.system.remote_manager().proxy_registry();
        let is_watch = matches!(ctrl.frame, WireFrame::ProxyWatch { .. });
        let _order = registry
            .deferred_watch_order
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if is_watch {
            // `W2R2-B7`: Suppress a deferred `ProxyWatch` if `self` has already
            // been unwatched or closed so it can NEVER overtake `ProxyUnwatch`
            // and leak a permanent watcher entry on the remote `ExportTable`.
            let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if st.unwatch_sent || matches!(st.conn, ProxyConnState::Closed(_)) {
                return true;
            }
        } else if let WireFrame::ProxyUnwatch {
            target, export_gen, ..
        } = &ctrl.frame
        {
            // `GLM-BUG-19` & `W2R3-B5`: Suppress a deferred `ProxyUnwatch` if a
            // newer non-closed proxy for the same `(addr, export_gen)` already
            // emitted `ProxyWatch` (`st.watch_sent == true`, including a
            // mid-flush-retired `Connecting` proxy which will emit its own
            // `ProxyUnwatch` if later GC'd).
            let map = registry.proxies.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(cur) = map.get(&self.addr) {
                let st = cur.state.lock().unwrap_or_else(|p| p.into_inner());
                let alive = !matches!(st.conn, ProxyConnState::Closed(_))
                    && st.watch_sent
                    && !st.unwatch_sent;
                if alive && cur.addr.actor_id == *target && cur.export_gen == *export_gen {
                    return true;
                }
            }
        }
        // `W2R9-B4`: Stamp monotonic `watch_seq` strictly under `deferred_watch_order`
        // right before wire transmission so routed and direct watch/unwatch frames
        // carry exact wire-emission order across every hop.
        match &mut ctrl.frame {
            WireFrame::ProxyWatch { watch_seq, .. } | WireFrame::ProxyUnwatch { watch_seq, .. } => {
                *watch_seq = Some(registry.next_watch_seq());
            }
            _ => {}
        }
        let (expected_nonce, expected_sid) = match ctrl.expected_session {
            Some((n, sid)) => (Some(n), sid),
            None => (None, None),
        };
        self.system
            .remote_manager()
            .send_control_frame_or_routed_session(
                &self.system,
                self.addr.node_id,
                expected_nonce,
                expected_sid,
                &ctrl.frame,
            )
            .is_ok()
    }

    /// Unified deferred `ProxyWatch` dispatcher (`W2R6-B7`, `SM-4`): if sending
    /// a live `ProxyWatch` fails on the wire, atomically terminates this proxy
    /// ONLY if it is still in the failed state (`Routed` -> `NoRouteToReceivingNode`,
    /// or `Ready` with write-disabled conn and no surviving same-session winner
    /// -> `RemoteLinkUnreachable`) so no caller (`find`, `wait_proxy_done`,
    /// `add_link`, `install_monitor_*`, `Weak::upgrade`, `get_or_create_*`) can
    /// ever leave a live unwatched zombie proxy behind!
    #[inline]
    fn dispatch_deferred_watch_or_terminate(&self, ctrl: Option<DeferredControl<'_>>) -> bool {
        let Some(ctrl) = ctrl else {
            return true;
        };
        let expected_session = ctrl.expected_session;
        if self.dispatch_deferred_control(Some(ctrl)) {
            return true;
        }
        match expected_session {
            None => {
                self.terminate_if_routed(ExitReason::Failed(ActorError::new(
                    ErrorCode::NoRouteToReceivingNode,
                )));
            }
            Some((nonce, sid)) => {
                if let Some(winner) = self
                    .system
                    .remote_manager()
                    .get_connection_for_session(self.addr.node_id, nonce, sid)
                    .filter(|w| !w.is_writes_disabled())
                {
                    self.system
                        .remote_manager()
                        .proxy_registry()
                        .promote_connecting_for_peer(self.addr.node_id, winner);
                } else {
                    self.terminate_if_ready_writes_disabled(ExitReason::RemoteLinkUnreachable);
                }
            }
        }
        false
    }

    /// Atomically increments `strong_refs` only when it is already `> 0`,
    /// preventing `0 -> 1` resurrection from a weak handle (`V02-H11`).
    #[inline]
    fn try_inc_strong_ref(&self) -> bool {
        let mut cur = self.strong_refs.load(Ordering::Acquire);
        loop {
            if cur == 0 {
                return false;
            }
            match self.strong_refs.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Records a local actor linked to this remote proxy at `outbound_gen` so
    /// `ProxyUnwatch` never fires while any link remains active. Uses monotonic
    /// generation update so a stale concurrent `establish_outbound` can never
    /// downgrade a newer generation (`BUG-02`). Returns
    /// `Some((reason, close_kind, closed_seq))` if the proxy is already closed
    /// (`W2R3-B7`, `W2R4-B2`, `W2R5-B5`).
    pub(crate) fn add_link(
        &self,
        local_addr: ActorAddr,
        outbound_gen: u64,
    ) -> Option<(ExitReason, ProxyCloseKind, u64)> {
        let (closed, deferred) = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let ProxyConnState::Closed(ref r) = st.conn {
                (Some((r.clone(), st.close_kind, st.closed_seq)), None)
            } else {
                st.links
                    .entry(local_addr)
                    .and_modify(|cur| {
                        if outbound_gen > *cur {
                            *cur = outbound_gen;
                        }
                    })
                    .or_insert(outbound_gen);
                let len = st.links.len();
                if len > st.peak_links {
                    st.peak_links = len;
                }
                (
                    None,
                    self.ensure_watch_sent_locked(
                        self.system.remote_manager().proxy_registry(),
                        &mut st,
                    ),
                )
            }
        };
        self.dispatch_deferred_watch_or_terminate(deferred);
        closed
    }

    /// Removes `local_addr`'s link entry ONLY if its recorded generation matches
    /// `outbound_gen`, then runs `ProxyUnwatch` GC if `strong_refs + monitors +
    /// links` reached `0` (`BUG-02`, `W2R3-B10`).
    pub(crate) fn remove_link_if_gen(&self, local_addr: ActorAddr, outbound_gen: u64) {
        let removed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if st.links.get(&local_addr).copied() == Some(outbound_gen) {
                st.links.remove(&local_addr);
                if st.links.is_empty() {
                    if st.peak_links > 64 {
                        st.links.shrink_to_fit();
                        st.peak_links = 0;
                    }
                } else if st.peak_links > 256 && st.links.len().saturating_mul(4) < st.peak_links {
                    let target = st.links.len().saturating_mul(2);
                    st.links.shrink_to(target);
                    st.peak_links = target;
                }
                true
            } else {
                false
            }
        };
        if removed {
            self.maybe_unwatch_and_gc();
        }
    }

    /// Returns the number of local actors currently registered in `pcb.links` (for tests).
    #[cfg(test)]
    pub(crate) fn link_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .links
            .len()
    }

    /// Sends a pre-encoded business frame (`OneWay` or `Request`) over the
    /// active peer connection (or node-shared bounded pre-connect queue),
    /// preserving exact [`RemoteEncodeError`] (`Codec(FrameTooLarge)` vs
    /// `Send(WriteQueueFull)`, `W2-B15`) and zero-copy `OutboundFrame::Segmented`
    /// (`W2-P4`), returning `frame` back on failure so backpressured callers can
    /// retry without re-encoding.
    fn send_business_frame_or_return_exact(
        &self,
        priority: Priority,
        frame: OutboundFrame,
        request_meta: Option<(Option<ActorId>, MessageId)>,
    ) -> Result<(), (RemoteEncodeError, OutboundFrame)> {
        self.send_business_frame_or_return_exact_with_hop(priority, frame, request_meta, None)
    }

    fn send_business_frame_or_return_exact_with_hop(
        &self,
        priority: Priority,
        frame: OutboundFrame,
        request_meta: Option<(Option<ActorId>, MessageId)>,
        pre_resolved_hop: Option<crate::remote::manager::HopTarget>,
    ) -> Result<(), (RemoteEncodeError, OutboundFrame)> {
        // Hot steady-state path: shared leaf `ready_conn.read()` + lock-free
        // enqueue (ZERO `Mutex<ProxyState>`, ZERO `Arc::clone`/`Arc::drop`,
        // ZERO payload copy for `OutboundFrame::Segmented`).
        {
            let guard = self.ready_conn.read().unwrap_or_else(|p| p.into_inner());
            if let Some(ref conn) = *guard {
                match conn.try_send_business_frame_or_return(frame, priority) {
                    Ok(()) => return Ok(()),
                    Err((SendError::ProxyUnreachable, returned)) if conn.is_writes_retired() => {
                        let old_attempt = conn.attempt_id();
                        let expected_nonce = conn.peer_nonce();
                        let expected_sid = conn.session_id();
                        drop(guard);
                        if self.closed_fast.load(Ordering::Acquire) {
                            return Err((
                                RemoteEncodeError::Send(SendError::ProxyUnreachable),
                                returned,
                            ));
                        }
                        let next_guard = self.ready_conn.read().unwrap_or_else(|p| p.into_inner());
                        if let Some(ref cur) = *next_guard
                            && cur.attempt_id() != old_attempt
                            && cur.peer_nonce() == expected_nonce
                            && cur.session_id() == expected_sid
                            && !cur.is_writes_disabled()
                        {
                            return cur
                                .try_send_business_frame_or_return(returned, priority)
                                .map_err(|(e, f)| (RemoteEncodeError::Send(e), f));
                        }
                        drop(next_guard);
                        if let Some(cur) = self.system.remote_manager().get_connection_for_session(
                            self.addr.node_id,
                            expected_nonce,
                            expected_sid,
                        ) && cur.attempt_id() != old_attempt
                            && !cur.is_writes_disabled()
                        {
                            return cur
                                .try_send_business_frame_or_return(returned, priority)
                                .map_err(|(e, f)| (RemoteEncodeError::Send(e), f));
                        }
                        return Err((
                            RemoteEncodeError::Send(SendError::ProxyUnreachable),
                            returned,
                        ));
                    }
                    Err((err, returned)) => return Err((RemoteEncodeError::Send(err), returned)),
                }
            }
        }

        // `W2R4-P2` & `W2R4-P3`: Lock-free steady-state `Routed` fast path
        // bypasses exclusive `self.state.lock()` and reuses any `HopTarget`
        // already resolved while sizing the wire frame budget.
        if self.is_routed_fast.load(Ordering::Acquire) && !self.closed_fast.load(Ordering::Acquire)
        {
            return match pre_resolved_hop {
                Some(hop) => self
                    .system
                    .remote_manager()
                    .try_send_routed_business_frame_on_hop_or_return(
                        &self.system,
                        self.addr.node_id,
                        hop,
                        frame,
                        priority,
                    ),
                None => self
                    .system
                    .remote_manager()
                    .try_send_routed_business_frame_or_return(
                        &self.system,
                        self.addr.node_id,
                        frame,
                        priority,
                    ),
            };
        }

        // Cold path: `Routed` (raced), `Connecting`, or `Closed` (or raced right into `Ready`).
        let ready_conn = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            match &mut st.conn {
                ProxyConnState::Ready(conn) => Arc::clone(conn),
                ProxyConnState::Routed => {
                    drop(st);
                    return match pre_resolved_hop {
                        Some(hop) => self
                            .system
                            .remote_manager()
                            .try_send_routed_business_frame_on_hop_or_return(
                                &self.system,
                                self.addr.node_id,
                                hop,
                                frame,
                                priority,
                            ),
                        None => self
                            .system
                            .remote_manager()
                            .try_send_routed_business_frame_or_return(
                                &self.system,
                                self.addr.node_id,
                                frame,
                                priority,
                            ),
                    };
                }
                ProxyConnState::Connecting {
                    queued,
                    queued_bytes,
                    ..
                } => {
                    let cfg = self.system.config();
                    let byte_len = frame.len();
                    // Enforce per-target-node shared pre-connect quota (SPEC §13).
                    if !self
                        .system
                        .remote_manager()
                        .proxy_registry()
                        .try_reserve_connecting_quota(
                            self.addr.node_id,
                            byte_len,
                            cfg.max_write_queue_frames,
                            cfg.max_write_queue_bytes,
                        )
                    {
                        return Err((RemoteEncodeError::Send(SendError::WriteQueueFull), frame));
                    }
                    // `W2-P4`: Store `OutboundFrame` directly without flattening
                    // `Segmented` payloads under `pcb.state.lock()`.
                    *queued_bytes += byte_len;
                    queued.push_back(QueuedPreConnectFrame {
                        priority,
                        frame,
                        request_meta,
                    });
                    return Ok(());
                }
                ProxyConnState::Closed(reason) => {
                    return Err((
                        RemoteEncodeError::Send(closed_reason_to_send_error(reason)),
                        frame,
                    ));
                }
            }
        };
        match ready_conn.try_send_business_frame_or_return(frame, priority) {
            Ok(()) => Ok(()),
            Err((SendError::ProxyUnreachable, returned))
                if ready_conn.is_writes_retired() && !self.closed_fast.load(Ordering::Acquire) =>
            {
                if let Some(cur) = self.system.remote_manager().get_connection_for_session(
                    self.addr.node_id,
                    ready_conn.peer_nonce(),
                    ready_conn.session_id(),
                ) && cur.attempt_id() != ready_conn.attempt_id()
                    && !cur.is_writes_disabled()
                {
                    return cur
                        .try_send_business_frame_or_return(returned, priority)
                        .map_err(|(e, f)| (RemoteEncodeError::Send(e), f));
                }
                Err((
                    RemoteEncodeError::Send(SendError::ProxyUnreachable),
                    returned,
                ))
            }
            Err((err, returned)) => Err((RemoteEncodeError::Send(err), returned)),
        }
    }

    fn send_business_frame_or_return(
        &self,
        priority: Priority,
        frame: OutboundFrame,
        request_meta: Option<(Option<ActorId>, MessageId)>,
    ) -> Result<(), (SendError, OutboundFrame)> {
        self.send_business_frame_or_return_exact(priority, frame, request_meta)
            .map_err(|(err, f)| (err.into_send_error(), f))
    }

    /// Sends a pre-encoded business frame (`OneWay` or `Request`) over the
    /// active peer connection (or node-shared bounded pre-connect queue),
    /// preserving exact `RemoteEncodeError` for `Request` callers (`W2-B15`).
    fn send_business_frame_exact(
        &self,
        priority: Priority,
        frame: OutboundFrame,
        request_meta: Option<(Option<ActorId>, MessageId)>,
    ) -> Result<(), RemoteEncodeError> {
        self.send_business_frame_or_return_exact(priority, frame, request_meta)
            .map_err(|(err, _)| err)
    }

    /// Asynchronous backpressured send for an already-encoded remote business frame.
    ///
    /// Holds each target's [`AsyncSpaceGuard`] **outside** the retry loop so
    /// multi-writer wakeups never re-register / self-retrigger on every retry.
    async fn send_encoded_frame_async(
        &self,
        priority: Priority,
        mut frame: OutboundFrame,
        caller_system: Option<&ActorSystem>,
        timeout: Option<std::time::Duration>,
        pre_resolved_hop: Option<crate::remote::manager::HopTarget>,
    ) -> Result<(), SendError> {
        let eff_sys = caller_system.unwrap_or(&self.system);
        if eff_sys.is_fully_shutdown() || self.system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        // Fast path (`W2R5-P1`): reuse pre-resolved hop from encode on the
        // initial uncontended enqueue attempt (non-retryable codec errors like
        // routed `FrameTooLarge` return immediately without waiting).
        frame = match self.send_business_frame_or_return_exact_with_hop(
            priority,
            frame,
            None,
            pre_resolved_hop,
        ) {
            Ok(()) => return Ok(()),
            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), f)) => f,
            Err((err, _)) => return Err(self.refine_closed_error(err.into_send_error())),
        };
        self.send_encoded_frame_async_after_full(priority, frame, caller_system, timeout)
            .await
    }

    /// Slow-path half of [`Self::send_encoded_frame_async`] for callers that
    /// already observed retryable `WriteQueueFull` (`W2-P2`).
    async fn send_encoded_frame_async_after_full(
        &self,
        priority: Priority,
        frame: OutboundFrame,
        caller_system: Option<&ActorSystem>,
        timeout: Option<std::time::Duration>,
    ) -> Result<(), SendError> {
        let eff_sys = caller_system.unwrap_or(&self.system);
        if eff_sys.is_fully_shutdown() || self.system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        if timeout == Some(std::time::Duration::ZERO) {
            return Err(SendError::WriteQueueFull);
        }

        let custom_clock = eff_sys.uses_custom_clock().then(|| eff_sys.clock());
        let mut deadline = timeout.map(|dur| AsyncDeadline::new(dur, custom_clock));
        let mut pending = Some(frame);

        loop {
            if eff_sys.is_fully_shutdown() || self.system.is_fully_shutdown() {
                return Err(SendError::SystemShutdown);
            }
            enum WaitTarget {
                Ready(Arc<ConnectionHandle>),
                Routed,
                Connecting,
                Closed(SendError),
            }
            let target = {
                let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
                match &st.conn {
                    ProxyConnState::Ready(conn) => WaitTarget::Ready(Arc::clone(conn)),
                    ProxyConnState::Routed => WaitTarget::Routed,
                    ProxyConnState::Connecting { .. } => WaitTarget::Connecting,
                    ProxyConnState::Closed(reason) => {
                        WaitTarget::Closed(closed_reason_to_send_error(reason))
                    }
                }
            };

            match target {
                WaitTarget::Closed(err) => return Err(err),
                WaitTarget::Routed => {
                    // `W2R2-B9`: Resolve direct vs indirect atomically so direct
                    // hops are NOT overcharged `+ROUTED_ENVELOPE_HEADER_LEN` (23 B).
                    let Some(hop) = self
                        .system
                        .remote_manager()
                        .resolve_direct_or_indirect_hop(&self.system, self.addr.node_id)
                    else {
                        return Err(self.refine_closed_error(SendError::NoRouteToReceivingNode));
                    };
                    let (relay_conn, routed_overhead) = match hop {
                        crate::remote::manager::HopTarget::Direct(c) => (c, 0),
                        crate::remote::manager::HopTarget::Indirect(c) => {
                            (c, ROUTED_ENVELOPE_HEADER_LEN)
                        }
                    };
                    let routed_len = pending
                        .as_ref()
                        .map_or(0, OutboundFrame::len)
                        .saturating_add(routed_overhead);
                    let max_routed_frame = self
                        .system
                        .config()
                        .max_frame_size
                        .min(crate::constants::HARD_MAX_FRAME_SIZE);
                    if routed_len > relay_conn.max_bytes() || routed_len > max_routed_frame {
                        return Err(SendError::WriteQueueFull);
                    }
                    let guard = relay_conn.write_space_slot().enter_async_bytes(routed_len);
                    loop {
                        if eff_sys.is_fully_shutdown() || self.system.is_fully_shutdown() {
                            return Err(SendError::SystemShutdown);
                        }
                        let space_notified = guard.notified();
                        tokio::pin!(space_notified);
                        space_notified.as_mut().enable();
                        std::sync::atomic::fence(Ordering::SeqCst);
                        // `W2-B3`: Dekker check paired with `terminate()`'s
                        // `closed_fast.store(true, Release); fence(SeqCst); notify_released`.
                        if self.closed_fast.load(Ordering::Acquire) {
                            return Err(self.refine_closed_error(SendError::ActorStopped));
                        }

                        let b = pending.take().expect("pending frame present");
                        match self.send_business_frame_or_return_exact(priority, b, None) {
                            Ok(()) => {
                                guard.mark_succeeded_with_space(|| {
                                    relay_conn.available_write_budget()
                                });
                                return Ok(());
                            }
                            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), returned)) => {
                                pending = Some(returned);
                                // Re-check whether this proxy promoted to `Ready`
                                // or switched next-hop relay so we never park
                                // forever on a stale relay's space slot!
                                if self
                                    .ready_conn
                                    .read()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .is_some()
                                    || relay_conn.is_writes_disabled()
                                    || self
                                        .system
                                        .remote_manager()
                                        .get_routed_next_hop_connection(
                                            &self.system,
                                            self.addr.node_id,
                                        )
                                        .is_none_or(|cur| {
                                            cur.attempt_id() != relay_conn.attempt_id()
                                        })
                                {
                                    break;
                                }
                                let (af, ab) = relay_conn.available_write_budget();
                                guard.forward_unused_credit_with_space(af, ab);
                            }
                            Err((err, _)) => {
                                return Err(self.refine_closed_error(err.into_send_error()));
                            }
                        }

                        if let Some(ref mut dl) = deadline {
                            if dl.is_expired() {
                                return Err(SendError::WriteQueueFull);
                            }
                            let got_space = dl.wait_or_space(space_notified).await;
                            if !got_space {
                                let b = pending.take().expect("pending frame present");
                                return match self.send_business_frame_or_return(priority, b, None) {
                                    Ok(()) => {
                                        guard.mark_succeeded_with_space(|| {
                                            relay_conn.available_write_budget()
                                        });
                                        Ok(())
                                    }
                                    Err((err, _)) => Err(self.refine_closed_error(err)),
                                };
                            }
                        } else {
                            space_notified.await;
                        }
                    }
                }
                WaitTarget::Ready(conn) => {
                    let frame_len = pending.as_ref().map_or(0, OutboundFrame::len);
                    if frame_len > conn.max_bytes() {
                        return Err(SendError::WriteQueueFull);
                    }
                    let guard = conn.write_space_slot().enter_async_bytes(frame_len);
                    loop {
                        if eff_sys.is_fully_shutdown() || self.system.is_fully_shutdown() {
                            return Err(SendError::SystemShutdown);
                        }
                        let space_notified = guard.notified();
                        tokio::pin!(space_notified);
                        space_notified.as_mut().enable();
                        std::sync::atomic::fence(Ordering::SeqCst);
                        // `W2-B3`: Dekker check paired with `terminate()` so a
                        // proxy killed while `conn`'s queue stays full wakes
                        // immediately instead of stalling until unrelated drains.
                        if self.closed_fast.load(Ordering::Acquire) {
                            return Err(self.refine_closed_error(SendError::ActorStopped));
                        }

                        let b = pending.take().expect("pending frame present");
                        match conn.try_send_business_frame_or_return(b, priority) {
                            Ok(()) => {
                                guard.mark_succeeded_with_space(|| conn.available_write_budget());
                                return Ok(());
                            }
                            Err((SendError::WriteQueueFull, returned)) => {
                                pending = Some(returned);
                                let (af, ab) = conn.available_write_budget();
                                guard.forward_unused_credit_with_space(af, ab);
                            }
                            Err((err, returned)) => {
                                if let Some(reason) = self.closed_reason() {
                                    return Err(closed_reason_to_send_error(&reason));
                                }
                                let switched = {
                                    let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
                                    matches!(
                                        &st.conn,
                                        ProxyConnState::Ready(cur)
                                            if cur.attempt_id() != conn.attempt_id()
                                                && cur.peer_nonce() == conn.peer_nonce()
                                    )
                                };
                                if switched {
                                    pending = Some(returned);
                                    break;
                                }
                                // `W2R2-B17` & `W2R6-B4`: If `conn` was gracefully retired during
                                // same-session dedup before `promote_connecting_for_peer`
                                // updated `st.conn`, promote onto the live winner and retry
                                // instead of returning a spurious `ProxyUnreachable`.
                                if err == SendError::ProxyUnreachable
                                    && conn.is_writes_retired()
                                    && !self.closed_fast.load(Ordering::Acquire)
                                    && let Some(winner) = self
                                        .system
                                        .remote_manager()
                                        .get_connection_for_session(
                                            self.addr.node_id,
                                            conn.peer_nonce(),
                                            conn.session_id(),
                                        )
                                        .filter(|w| {
                                            w.attempt_id() != conn.attempt_id()
                                                && !w.is_writes_disabled()
                                        })
                                {
                                    self.system
                                        .remote_manager()
                                        .proxy_registry()
                                        .promote_connecting_for_peer(self.addr.node_id, winner);
                                    pending = Some(returned);
                                    break;
                                }
                                return Err(err);
                            }
                        }

                        if let Some(ref mut dl) = deadline {
                            if dl.is_expired() {
                                return Err(SendError::WriteQueueFull);
                            }
                            let got_space = dl.wait_or_space(space_notified).await;
                            if !got_space {
                                let b = pending.take().expect("pending frame present");
                                // Use the unified proxy send path so a dedup-promoted
                                // connection can still deliver on the final retry (`G17-BUG-08`).
                                return match self.send_business_frame_or_return(priority, b, None) {
                                    Ok(()) => {
                                        guard.mark_succeeded_with_space(|| {
                                            conn.available_write_budget()
                                        });
                                        Ok(())
                                    }
                                    Err((err, _)) => Err(self.refine_closed_error(err)),
                                };
                            }
                        } else {
                            space_notified.await;
                        }
                    }
                }
                WaitTarget::Connecting => {
                    let frame_len = pending.as_ref().map_or(0, OutboundFrame::len);
                    if frame_len > self.system.config().max_write_queue_bytes {
                        return Err(SendError::WriteQueueFull);
                    }
                    let space_slot = self
                        .system
                        .remote_manager()
                        .proxy_registry()
                        .connecting_space_slot(self.addr.node_id);
                    let guard = space_slot.enter_async_bytes(frame_len);
                    loop {
                        if eff_sys.is_fully_shutdown() || self.system.is_fully_shutdown() {
                            return Err(SendError::SystemShutdown);
                        }
                        let space_notified = guard.notified();
                        tokio::pin!(space_notified);
                        space_notified.as_mut().enable();
                        std::sync::atomic::fence(Ordering::SeqCst);

                        let b = pending.take().expect("pending frame present");
                        match self.send_business_frame_or_return_exact(priority, b, None) {
                            Ok(()) => {
                                guard.mark_succeeded();
                                return Ok(());
                            }
                            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), returned)) => {
                                pending = Some(returned);
                            }
                            Err((err, _)) => {
                                return Err(self.refine_closed_error(err.into_send_error()));
                            }
                        }

                        let still_connecting = matches!(
                            self.state.lock().unwrap_or_else(|p| p.into_inner()).conn,
                            ProxyConnState::Connecting { .. }
                        );
                        if !still_connecting {
                            // Proxy transitioned to `Ready`, `Routed`, or `Closed`; re-enter
                            // outer loop to bind to the new target's space slot.
                            break;
                        }
                        guard.forward_unused_credit();

                        if let Some(ref mut dl) = deadline {
                            if dl.is_expired() {
                                return Err(SendError::WriteQueueFull);
                            }
                            let got_space = dl.wait_or_space(space_notified).await;
                            if !got_space {
                                let b = pending.take().expect("pending frame present");
                                return match self.send_business_frame_or_return(priority, b, None) {
                                    Ok(()) => {
                                        guard.mark_succeeded();
                                        Ok(())
                                    }
                                    Err((err, _)) => Err(self.refine_closed_error(err)),
                                };
                            }
                        } else {
                            space_notified.await;
                        }
                    }
                }
            }
        }
    }

    /// Blocking backpressured send for an already-encoded remote business frame.
    ///
    /// Holds each target's [`BlockingSpaceGuard`] and optional custom-clock
    /// timer **outside** the retry loop to prevent wakeup storms and timer leaks.
    fn send_encoded_frame_blocking_timeout(
        &self,
        priority: Priority,
        mut frame: OutboundFrame,
        caller_system: &ActorSystem,
        timeout: std::time::Duration,
        pre_resolved_hop: Option<crate::remote::manager::HopTarget>,
    ) -> Result<(), SendError> {
        if caller_system.is_fully_shutdown() || self.system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        frame = match self.send_business_frame_or_return_exact_with_hop(
            priority,
            frame,
            None,
            pre_resolved_hop,
        ) {
            Ok(()) => return Ok(()),
            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), f)) => f,
            Err((err, _)) => return Err(self.refine_closed_error(err.into_send_error())),
        };
        if timeout.is_zero() {
            return Err(SendError::WriteQueueFull);
        }

        let clock = caller_system.clock();
        let uses_custom_clock = caller_system.uses_custom_clock();
        // `None` when `now + timeout` overflows (e.g. `Duration::MAX`) -> unbounded wait!
        let deadline = clock.now().checked_add(timeout);
        let mut pending = Some(frame);

        loop {
            if caller_system.is_fully_shutdown() || self.system.is_fully_shutdown() {
                return Err(SendError::SystemShutdown);
            }
            enum WaitTarget {
                Ready(Arc<ConnectionHandle>),
                Routed,
                Connecting,
                Closed(SendError),
            }
            let target = {
                let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
                match &st.conn {
                    ProxyConnState::Ready(conn) => WaitTarget::Ready(Arc::clone(conn)),
                    ProxyConnState::Routed => WaitTarget::Routed,
                    ProxyConnState::Connecting { .. } => WaitTarget::Connecting,
                    ProxyConnState::Closed(reason) => {
                        WaitTarget::Closed(closed_reason_to_send_error(reason))
                    }
                }
            };

            match target {
                WaitTarget::Closed(err) => return Err(err),
                WaitTarget::Routed => {
                    // `W2R2-B9`: Resolve direct vs indirect atomically so direct
                    // hops are NOT overcharged `+ROUTED_ENVELOPE_HEADER_LEN` (23 B).
                    let Some(hop) = self
                        .system
                        .remote_manager()
                        .resolve_direct_or_indirect_hop(&self.system, self.addr.node_id)
                    else {
                        return Err(self.refine_closed_error(SendError::NoRouteToReceivingNode));
                    };
                    let (relay_conn, routed_overhead) = match hop {
                        crate::remote::manager::HopTarget::Direct(c) => (c, 0),
                        crate::remote::manager::HopTarget::Indirect(c) => {
                            (c, ROUTED_ENVELOPE_HEADER_LEN)
                        }
                    };
                    let routed_len = pending
                        .as_ref()
                        .map_or(0, OutboundFrame::len)
                        .saturating_add(routed_overhead);
                    let max_routed_frame = self
                        .system
                        .config()
                        .max_frame_size
                        .min(crate::constants::HARD_MAX_FRAME_SIZE);
                    if routed_len > relay_conn.max_bytes() || routed_len > max_routed_frame {
                        return Err(SendError::WriteQueueFull);
                    }
                    let mut guard = relay_conn
                        .write_space_slot()
                        .enter_blocking_bytes(routed_len);
                    let expired = if uses_custom_clock {
                        deadline.map(|dl| {
                            let flag = Arc::new(AtomicBool::new(false));
                            let flag_cb = Arc::clone(&flag);
                            let weak_sig = guard.weak_signal();
                            let sched = clock.schedule(
                                dl,
                                Box::new(move || {
                                    flag_cb.store(true, Ordering::Release);
                                    if let Some(sig) = weak_sig.upgrade() {
                                        sig.wake_blocking_all();
                                    }
                                }),
                            );
                            (flag, CancelOnDrop::new(Some(sched)))
                        })
                    } else {
                        None
                    };
                    loop {
                        if caller_system.is_fully_shutdown() || self.system.is_fully_shutdown() {
                            return Err(SendError::SystemShutdown);
                        }
                        let observed_gen = guard.snapshot_gen();
                        std::sync::atomic::fence(Ordering::SeqCst);
                        // `W2-B3`: Dekker check paired with `terminate()`.
                        if self.closed_fast.load(Ordering::Acquire) {
                            return Err(self.refine_closed_error(SendError::ActorStopped));
                        }

                        let b = pending.take().expect("pending frame present");
                        match self.send_business_frame_or_return_exact(priority, b, None) {
                            Ok(()) => {
                                guard.mark_succeeded();
                                return Ok(());
                            }
                            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), returned)) => {
                                pending = Some(returned);
                                if self
                                    .ready_conn
                                    .read()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .is_some()
                                    || relay_conn.is_writes_disabled()
                                    || self
                                        .system
                                        .remote_manager()
                                        .get_routed_next_hop_connection(
                                            &self.system,
                                            self.addr.node_id,
                                        )
                                        .is_none_or(|cur| {
                                            cur.attempt_id() != relay_conn.attempt_id()
                                        })
                                {
                                    break;
                                }
                            }
                            Err((err, _)) => {
                                return Err(self.refine_closed_error(err.into_send_error()));
                            }
                        }

                        if let Some(dl) = deadline {
                            if let Some((ref flag, _)) = expired {
                                if flag.load(Ordering::Acquire) || clock.now() >= dl {
                                    return Err(SendError::WriteQueueFull);
                                }
                                let _ = guard.wait_changed(
                                    observed_gen,
                                    Some(std::time::Duration::from_millis(50)),
                                );
                            } else {
                                let cur_now = clock.now();
                                if cur_now >= dl {
                                    return Err(SendError::WriteQueueFull);
                                }
                                let rem = dl.saturating_duration_since(cur_now);
                                if !guard.wait_changed(observed_gen, Some(rem)) {
                                    let b = pending.take().expect("pending frame present");
                                    return match self
                                        .send_business_frame_or_return(priority, b, None)
                                    {
                                        Ok(()) => {
                                            guard.mark_succeeded();
                                            Ok(())
                                        }
                                        Err((err, _)) => Err(self.refine_closed_error(err)),
                                    };
                                }
                            }
                        } else {
                            let _ = guard.wait_changed(
                                observed_gen,
                                Some(std::time::Duration::from_millis(50)),
                            );
                        }
                    }
                }
                WaitTarget::Ready(conn) => {
                    let frame_len = pending.as_ref().map_or(0, OutboundFrame::len);
                    if frame_len > conn.max_bytes() {
                        return Err(SendError::WriteQueueFull);
                    }
                    let mut guard = conn.write_space_slot().enter_blocking_bytes(frame_len);
                    let expired = if uses_custom_clock {
                        deadline.map(|dl| {
                            let flag = Arc::new(AtomicBool::new(false));
                            let flag_cb = Arc::clone(&flag);
                            let weak_sig = guard.weak_signal();
                            let sched = clock.schedule(
                                dl,
                                Box::new(move || {
                                    flag_cb.store(true, Ordering::Release);
                                    if let Some(sig) = weak_sig.upgrade() {
                                        sig.wake_blocking_all();
                                    }
                                }),
                            );
                            (flag, CancelOnDrop::new(Some(sched)))
                        })
                    } else {
                        None
                    };

                    loop {
                        if caller_system.is_fully_shutdown() || self.system.is_fully_shutdown() {
                            return Err(SendError::SystemShutdown);
                        }
                        let observed_gen = guard.snapshot_gen();
                        std::sync::atomic::fence(Ordering::SeqCst);
                        // `W2-B3`: Dekker check paired with `terminate()`.
                        if self.closed_fast.load(Ordering::Acquire) {
                            return Err(self.refine_closed_error(SendError::ActorStopped));
                        }

                        let b = pending.take().expect("pending frame present");
                        match conn.try_send_business_frame_or_return(b, priority) {
                            Ok(()) => {
                                guard.mark_succeeded();
                                return Ok(());
                            }
                            Err((SendError::WriteQueueFull, returned)) => {
                                pending = Some(returned);
                            }
                            Err((err, returned)) => {
                                if let Some(reason) = self.closed_reason() {
                                    return Err(closed_reason_to_send_error(&reason));
                                }
                                let switched = {
                                    let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
                                    matches!(
                                        &st.conn,
                                        ProxyConnState::Ready(cur)
                                            if cur.attempt_id() != conn.attempt_id()
                                                && cur.peer_nonce() == conn.peer_nonce()
                                    )
                                };
                                if switched {
                                    pending = Some(returned);
                                    break;
                                }
                                // `W2R2-B17` & `W2R6-B4`: If `conn` was gracefully retired during
                                // same-session dedup before `promote_connecting_for_peer`
                                // updated `st.conn`, promote onto the live winner and retry
                                // instead of returning a spurious `ProxyUnreachable`.
                                if err == SendError::ProxyUnreachable
                                    && conn.is_writes_retired()
                                    && !self.closed_fast.load(Ordering::Acquire)
                                    && let Some(winner) = self
                                        .system
                                        .remote_manager()
                                        .get_connection_for_session(
                                            self.addr.node_id,
                                            conn.peer_nonce(),
                                            conn.session_id(),
                                        )
                                        .filter(|w| {
                                            w.attempt_id() != conn.attempt_id()
                                                && !w.is_writes_disabled()
                                        })
                                {
                                    self.system
                                        .remote_manager()
                                        .proxy_registry()
                                        .promote_connecting_for_peer(self.addr.node_id, winner);
                                    pending = Some(returned);
                                    break;
                                }
                                return Err(err);
                            }
                        }

                        if let Some(dl) = deadline {
                            if let Some((ref flag, _)) = expired {
                                if flag.load(Ordering::Acquire) || clock.now() >= dl {
                                    return Err(SendError::WriteQueueFull);
                                }
                                let _ = guard.wait_changed(
                                    observed_gen,
                                    Some(std::time::Duration::from_millis(50)),
                                );
                            } else {
                                let cur_now = clock.now();
                                if cur_now >= dl {
                                    return Err(SendError::WriteQueueFull);
                                }
                                let rem = dl.saturating_duration_since(cur_now);
                                if !guard.wait_changed(observed_gen, Some(rem)) {
                                    let b = pending.take().expect("pending frame present");
                                    // Use the unified proxy send path so a dedup-promoted
                                    // connection can still deliver on the final retry (`G17-BUG-08`).
                                    return match self
                                        .send_business_frame_or_return(priority, b, None)
                                    {
                                        Ok(()) => {
                                            guard.mark_succeeded();
                                            Ok(())
                                        }
                                        Err((err, _)) => Err(self.refine_closed_error(err)),
                                    };
                                }
                            }
                        } else {
                            let _ = guard.wait_changed(
                                observed_gen,
                                Some(std::time::Duration::from_millis(50)),
                            );
                        }
                    }
                }
                WaitTarget::Connecting => {
                    let frame_len = pending.as_ref().map_or(0, OutboundFrame::len);
                    if frame_len > self.system.config().max_write_queue_bytes {
                        return Err(SendError::WriteQueueFull);
                    }
                    let space_slot = self
                        .system
                        .remote_manager()
                        .proxy_registry()
                        .connecting_space_slot(self.addr.node_id);
                    let mut guard = space_slot.enter_blocking_bytes(frame_len);
                    let expired = if uses_custom_clock {
                        deadline.map(|dl| {
                            let flag = Arc::new(AtomicBool::new(false));
                            let flag_cb = Arc::clone(&flag);
                            let weak_sig = guard.weak_signal();
                            let sched = clock.schedule(
                                dl,
                                Box::new(move || {
                                    flag_cb.store(true, Ordering::Release);
                                    if let Some(sig) = weak_sig.upgrade() {
                                        sig.wake_blocking_all();
                                    }
                                }),
                            );
                            (flag, CancelOnDrop::new(Some(sched)))
                        })
                    } else {
                        None
                    };

                    loop {
                        if caller_system.is_fully_shutdown() || self.system.is_fully_shutdown() {
                            return Err(SendError::SystemShutdown);
                        }
                        let observed_gen = guard.snapshot_gen();
                        std::sync::atomic::fence(Ordering::SeqCst);

                        let b = pending.take().expect("pending frame present");
                        match self.send_business_frame_or_return_exact(priority, b, None) {
                            Ok(()) => {
                                guard.mark_succeeded();
                                return Ok(());
                            }
                            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), returned)) => {
                                pending = Some(returned);
                            }
                            Err((err, _)) => {
                                return Err(self.refine_closed_error(err.into_send_error()));
                            }
                        }

                        let still_connecting = matches!(
                            self.state.lock().unwrap_or_else(|p| p.into_inner()).conn,
                            ProxyConnState::Connecting { .. }
                        );
                        if !still_connecting {
                            break;
                        }

                        if let Some(dl) = deadline {
                            if let Some((ref flag, _)) = expired {
                                if flag.load(Ordering::Acquire) || clock.now() >= dl {
                                    return Err(SendError::WriteQueueFull);
                                }
                                let _ = guard.wait_changed(
                                    observed_gen,
                                    Some(std::time::Duration::from_millis(50)),
                                );
                            } else {
                                let cur_now = clock.now();
                                if cur_now >= dl {
                                    return Err(SendError::WriteQueueFull);
                                }
                                let rem = dl.saturating_duration_since(cur_now);
                                if !guard.wait_changed(observed_gen, Some(rem)) {
                                    let b = pending.take().expect("pending frame present");
                                    return match self
                                        .send_business_frame_or_return(priority, b, None)
                                    {
                                        Ok(()) => {
                                            guard.mark_succeeded();
                                            Ok(())
                                        }
                                        Err((err, _)) => Err(self.refine_closed_error(err)),
                                    };
                                }
                            }
                        } else {
                            let _ = guard.wait_changed(
                                observed_gen,
                                Some(std::time::Duration::from_millis(50)),
                            );
                        }
                    }
                }
            }
        }
    }

    /// Enqueues a pre-encoded one-way payload body onto this proxy without
    /// re-serializing the message payload (used by `Multicaster` single-encode
    /// remote broadcast fan-out).
    ///
    /// Uses a single `ready_conn.read()` on steady-state `Ready` connections for
    /// both `< 1 KiB` contiguous and `>= 1 KiB` / detached-tail segmented frames
    /// (`MC-P1`, `MC-P2`), never emits `ReservedRouted` on a direct connection
    /// (`MC-B1`), and preserves exact [`RemoteEncodeError::Codec`] vs
    /// [`RemoteEncodeError::Send`] reporting (`G4`, `GP3`).
    pub(crate) fn send_preencoded_one_way(
        &self,
        sender: Option<ActorAddr>,
        origin: MessageOrigin,
        priority: Priority,
        variant_id: VariantId,
        payload: &PreencodedBroadcastBody,
    ) -> Result<(), RemoteEncodeError> {
        if self.system.is_fully_shutdown() {
            return Err(RemoteEncodeError::Send(SendError::SystemShutdown));
        }
        if self.closed_fast.load(Ordering::Acquire) {
            let reason = self
                .closed_reason()
                .unwrap_or(ExitReason::RemoteLinkUnreachable);
            return Err(RemoteEncodeError::Send(closed_reason_to_send_error(
                &reason,
            )));
        }
        let sender_actor = sender.map(|a| a.actor_id);
        let sender_node =
            sender.and_then(|a| (a.node_id != self.system.node_id()).then_some(a.node_id));
        let broadcaster = origin.broadcaster();
        let max_frame_size = self.system.config().max_frame_size;

        let build_direct_frame = || -> Result<OutboundFrame, RemoteEncodeError> {
            match payload {
                PreencodedBroadcastBody::Detached { prefix, tail } => {
                    let total_len = prefix.len().saturating_add(tail.len());
                    let header = WireFrame::encode_one_way_preencoded(
                        max_frame_size,
                        sender_actor,
                        sender_node,
                        self.addr.actor_id,
                        self.export_gen,
                        self.protocol_id,
                        self.protocol_version,
                        self.codec_id,
                        priority,
                        broadcaster,
                        variant_id,
                        total_len,
                        prefix.as_ref(),
                    )
                    .map_err(RemoteEncodeError::Codec)?;
                    Ok(OutboundFrame::Segmented {
                        header,
                        payload: tail.clone(),
                    })
                }
                PreencodedBroadcastBody::Contiguous(body)
                    if body.len() >= SEGMENTED_BROADCAST_THRESHOLD =>
                {
                    let header = WireFrame::encode_one_way_preencoded(
                        max_frame_size,
                        sender_actor,
                        sender_node,
                        self.addr.actor_id,
                        self.export_gen,
                        self.protocol_id,
                        self.protocol_version,
                        self.codec_id,
                        priority,
                        broadcaster,
                        variant_id,
                        body.len(),
                        &[],
                    )
                    .map_err(RemoteEncodeError::Codec)?;
                    Ok(OutboundFrame::Segmented {
                        header,
                        payload: body.clone(),
                    })
                }
                PreencodedBroadcastBody::Contiguous(body) => {
                    let bytes = WireFrame::encode_one_way_preencoded(
                        max_frame_size,
                        sender_actor,
                        sender_node,
                        self.addr.actor_id,
                        self.export_gen,
                        self.protocol_id,
                        self.protocol_version,
                        self.codec_id,
                        priority,
                        broadcaster,
                        variant_id,
                        body.len(),
                        body.as_ref(),
                    )
                    .map_err(RemoteEncodeError::Codec)?;
                    Ok(OutboundFrame::Contiguous(bytes))
                }
            }
        };

        // Hot steady-state path (`MC-P2`): single `ready_conn.read()` covers ALL
        // payload sizes and detached-tail frames on `Ready` connections.
        {
            let guard = self.ready_conn.read().unwrap_or_else(|p| p.into_inner());
            if let Some(ref conn) = *guard {
                let frame = build_direct_frame()?;
                return match conn.try_send_business_frame_or_return(frame, priority) {
                    Ok(()) => Ok(()),
                    Err((SendError::ProxyUnreachable, returned)) if conn.is_writes_retired() => {
                        let expected_nonce = conn.peer_nonce();
                        let expected_sid = conn.session_id();
                        let old_attempt = conn.attempt_id();
                        drop(guard);
                        if self.closed_fast.load(Ordering::Acquire) {
                            return Err(RemoteEncodeError::Send(SendError::ProxyUnreachable));
                        }
                        let next_guard = self.ready_conn.read().unwrap_or_else(|p| p.into_inner());
                        if let Some(ref cur) = *next_guard
                            && cur.attempt_id() != old_attempt
                            && cur.peer_nonce() == expected_nonce
                            && cur.session_id() == expected_sid
                            && !cur.is_writes_disabled()
                        {
                            return cur
                                .try_send_business_frame_or_return(returned, priority)
                                .map_err(|(e, _)| RemoteEncodeError::Send(e));
                        }
                        drop(next_guard);
                        if let Some(cur) = self.system.remote_manager().get_connection_for_session(
                            self.addr.node_id,
                            expected_nonce,
                            expected_sid,
                        ) && cur.attempt_id() != old_attempt
                            && !cur.is_writes_disabled()
                        {
                            return cur
                                .try_send_business_frame_or_return(returned, priority)
                                .map_err(|(e, _)| RemoteEncodeError::Send(e));
                        }
                        Err(RemoteEncodeError::Send(SendError::ProxyUnreachable))
                    }
                    Err((err, _)) => Err(RemoteEncodeError::Send(err)),
                };
            }
        }

        // Cold path: `Routed`, `Connecting`, `Closed`, or raced right into `Ready`.
        let send_on_conn = |conn: &ConnectionHandle, frame: OutboundFrame| match conn
            .try_send_business_frame_or_return(frame, priority)
        {
            Ok(()) => Ok(()),
            Err((SendError::ProxyUnreachable, returned))
                if conn.is_writes_retired() && !self.closed_fast.load(Ordering::Acquire) =>
            {
                if let Some(next) = self.system.remote_manager().get_connection_for_session(
                    conn.peer_node_id(),
                    conn.peer_nonce(),
                    conn.session_id(),
                ) && next.attempt_id() != conn.attempt_id()
                    && !next.is_writes_disabled()
                {
                    next.try_send_business_frame_or_return(returned, priority)
                        .map_err(|(e, _)| RemoteEncodeError::Send(e))
                } else {
                    Err(RemoteEncodeError::Send(SendError::ProxyUnreachable))
                }
            }
            Err((e, _)) => Err(RemoteEncodeError::Send(e)),
        };

        // `W2R4-P2`: Lock-free `Routed` fast path eliminates exclusive
        // `self.state.lock()` contention across concurrent routed broadcasters.
        let is_routed = self.is_routed_fast.load(Ordering::Acquire)
            && !self.closed_fast.load(Ordering::Acquire);
        if is_routed {
            if !self.system.config().allow_indirect_routing {
                return Err(RemoteEncodeError::Send(SendError::NoRouteToReceivingNode));
            }
            // `W2R3-P1`: Resolve direct vs indirect hop under a SINGLE `peers.read()`
            // lock instead of 2-3 separate lock acquisitions per routed subscriber.
            let relay_conn = match self
                .system
                .remote_manager()
                .resolve_direct_or_indirect_hop(&self.system, self.addr.node_id)
            {
                Some(crate::remote::manager::HopTarget::Direct(direct_conn)) => {
                    let frame = build_direct_frame()?;
                    return send_on_conn(&direct_conn, frame);
                }
                Some(crate::remote::manager::HopTarget::Indirect(c)) => c,
                None => {
                    return Err(RemoteEncodeError::Send(SendError::NoRouteToReceivingNode));
                }
            };

            let max_hops = self.system.config().max_route_hops;
            let frame = match payload {
                PreencodedBroadcastBody::Detached { prefix, tail } => {
                    let header = WireFrame::encode_routed_one_way_preencoded(
                        max_frame_size,
                        self.system.node_id(),
                        self.addr.node_id,
                        max_hops,
                        sender_actor,
                        sender_node,
                        self.addr.actor_id,
                        self.export_gen,
                        self.protocol_id,
                        self.protocol_version,
                        self.codec_id,
                        priority,
                        broadcaster,
                        variant_id,
                        prefix.len().saturating_add(tail.len()),
                        prefix.as_ref(),
                    )
                    .map_err(RemoteEncodeError::Codec)?;
                    OutboundFrame::Segmented {
                        header,
                        payload: tail.clone(),
                    }
                }
                PreencodedBroadcastBody::Contiguous(body)
                    if body.len() >= SEGMENTED_BROADCAST_THRESHOLD =>
                {
                    let header = WireFrame::encode_routed_one_way_preencoded(
                        max_frame_size,
                        self.system.node_id(),
                        self.addr.node_id,
                        max_hops,
                        sender_actor,
                        sender_node,
                        self.addr.actor_id,
                        self.export_gen,
                        self.protocol_id,
                        self.protocol_version,
                        self.codec_id,
                        priority,
                        broadcaster,
                        variant_id,
                        body.len(),
                        &[],
                    )
                    .map_err(RemoteEncodeError::Codec)?;
                    OutboundFrame::Segmented {
                        header,
                        payload: body.clone(),
                    }
                }
                PreencodedBroadcastBody::Contiguous(body) => {
                    let bytes = WireFrame::encode_routed_one_way_preencoded(
                        max_frame_size,
                        self.system.node_id(),
                        self.addr.node_id,
                        max_hops,
                        sender_actor,
                        sender_node,
                        self.addr.actor_id,
                        self.export_gen,
                        self.protocol_id,
                        self.protocol_version,
                        self.codec_id,
                        priority,
                        broadcaster,
                        variant_id,
                        body.len(),
                        body.as_ref(),
                    )
                    .map_err(RemoteEncodeError::Codec)?;
                    OutboundFrame::Contiguous(bytes)
                }
            };
            return send_on_conn(&relay_conn, frame);
        }

        // `Connecting`, `Closed`, or raced into `Ready`/`Routed`: use
        // `send_business_frame_exact` so `Codec(FrameTooLarge)` is preserved
        // cleanly instead of being flattened into `WriteQueueFull` (`W2R2-B17`).
        let frame = build_direct_frame()?;
        self.send_business_frame_exact(priority, frame, None)
    }

    #[inline]
    fn refine_closed_error(&self, fallback: SendError) -> SendError {
        if let Some(reason) = self.closed_reason() {
            closed_reason_to_send_error(&reason)
        } else {
            fallback
        }
    }

    /// Sends a control frame targeting this remote exported actor (`KillActor`,
    /// `LinkEstablish`, `LinkExited`, etc.) on the unbounded control fast lane.
    ///
    /// Returns `true` if the frame was dispatched or buffered onto this proxy,
    /// or `false` if the proxy is permanently `Closed`, the transport/route
    /// failed to accept the frame, or the `Connecting` control buffer cap was
    /// reached (`W2-B18`).
    pub(crate) fn send_control_frame(&self, frame: WireFrame) -> bool {
        {
            let guard = self.ready_conn.read().unwrap_or_else(|p| p.into_inner());
            if let Some(ref conn) = *guard {
                if conn.send_control_frame(&frame).is_ok() {
                    return true;
                }
                let retired = conn.is_writes_retired();
                let expected_nonce = conn.peer_nonce();
                let expected_sid = conn.session_id();
                drop(guard);
                if retired && !self.closed_fast.load(Ordering::Acquire) {
                    return self
                        .system
                        .remote_manager()
                        .send_control_frame_to_peer_session(
                            self.addr.node_id,
                            expected_nonce,
                            expected_sid,
                            &frame,
                        )
                        .is_ok();
                }
                return false;
            }
        }
        let ready_conn = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            match &mut st.conn {
                ProxyConnState::Ready(conn) => Some(Arc::clone(conn)),
                ProxyConnState::Routed => {
                    drop(st);
                    // `SM-6`: Re-check `closed_fast` and scope by `bound_peer_session()`
                    // so a stale `KillActor` / control frame on a closing or promoted
                    // proxy never lands on a restarted peer incarnation!
                    if self.closed_fast.load(Ordering::Acquire) {
                        return false;
                    }
                    let (expected_nonce, expected_sid) = match self.bound_peer_session() {
                        Some((n, sid)) => (Some(n), sid),
                        None => (None, None),
                    };
                    return self
                        .system
                        .remote_manager()
                        .send_control_frame_or_routed_session(
                            &self.system,
                            self.addr.node_id,
                            expected_nonce,
                            expected_sid,
                            &frame,
                        )
                        .is_ok();
                }
                ProxyConnState::Connecting {
                    pending_controls,
                    pending_kill,
                    ..
                } => {
                    match &frame {
                        WireFrame::KillActor { .. } => {
                            // `W2-B18`: Idempotently deduplicate `KillActor` while `Connecting`.
                            *pending_kill = true;
                            return true;
                        }
                        WireFrame::LinkRemove {
                            local_actor,
                            target_exported,
                            revoke_both,
                            ..
                        } => {
                            // `W2R2-B4`: Never silently drop `LinkRemove` at the
                            // `LinkEstablish` admission cap. First try to cancel a
                            // matching queued `LinkEstablish` in reverse order:
                            // - `!revoke_both`: removing `LinkEstablish` cancels the
                            //   outbound link purely locally with net `-1` frames;
                            // - `revoke_both`: replacing `LinkEstablish` in place
                            //   keeps net `0` frames while still revoking the peer's
                            //   inbound half;
                            // - otherwise push exempt from the admission cap.
                            if let Some(pos) = pending_controls.iter().rposition(|f| {
                                matches!(
                                    f,
                                    WireFrame::LinkEstablish {
                                        local_actor: la,
                                        target_exported: te,
                                        ..
                                    } if *la == *local_actor && *te == *target_exported
                                )
                            }) {
                                if !*revoke_both {
                                    pending_controls.remove(pos);
                                } else {
                                    pending_controls[pos] = frame;
                                }
                                return true;
                            }
                            pending_controls.push(frame);
                            return true;
                        }
                        WireFrame::LinkExited { .. } => {
                            // `W2R2-B4`: Exempt `LinkExited` from the `LinkEstablish`
                            // admission cap so crash propagation is never dropped
                            // (bounded by `<= 2 * cap` since at most one `LinkExited`
                            // follows each accepted `LinkEstablish`).
                            pending_controls.push(frame);
                            return true;
                        }
                        _ => {
                            let cap = self.system.config().max_write_queue_frames.max(256);
                            if pending_controls.len() >= cap {
                                return false;
                            }
                            pending_controls.push(frame);
                            return true;
                        }
                    }
                }
                ProxyConnState::Closed(_) => return false,
            }
        };
        if let Some(conn) = ready_conn {
            if conn.send_control_frame(&frame).is_ok() {
                return true;
            }
            if conn.is_writes_retired() && !self.closed_fast.load(Ordering::Acquire) {
                return self
                    .system
                    .remote_manager()
                    .send_control_frame_to_peer_session(
                        self.addr.node_id,
                        conn.peer_nonce(),
                        conn.session_id(),
                        &frame,
                    )
                    .is_ok();
            }
            return false;
        }
        false
    }

    /// Sends an idempotent remote `KillActor` control frame for this exported actor.
    pub(crate) fn kill(&self) {
        let _ = self.send_control_frame(WireFrame::KillActor {
            target_exported: self.addr.actor_id,
            export_gen: self.export_gen,
        });
    }

    /// Installs a one-way `monitor` from a local actor (`EventActor` or
    /// `BlockingActor`) onto this remote proxy.
    ///
    /// Pre-registers a weak proxy handle on `watcher` BEFORE inserting into
    /// `pcb.state.monitors`, followed by a post-insert liveness re-check on
    /// `watcher` so concurrent `demonitor`, watcher exit, or `ProxyDown` can
    /// never leak a stale monitor entry or double-deliver `Down` (`V02-H15`,
    /// zero per-monitor `Arc`/`Box` allocations via `WL-P2`, zero `Weak::upgrade`
    /// churn via `W2-P1`).
    pub(crate) fn install_monitor_from_actor(
        &self,
        watcher: &LocalWeakHeader,
        monitor_id: MonitorId,
        priority: Priority,
    ) {
        if !watcher.try_register_remote_monitor(monitor_id, self.self_weak.clone()) {
            return;
        }

        let (already_closed, deferred, replaced) = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let ProxyConnState::Closed(ref reason) = st.conn {
                (Some(reason.clone()), None, None)
            } else {
                let replaced = st.monitors.insert(
                    monitor_id,
                    ProxyMonitorEntry::Actor {
                        watcher: watcher.clone(),
                        priority,
                    },
                );
                let len = st.monitors.len();
                if len > st.peak_monitors {
                    st.peak_monitors = len;
                }
                let deferred = self.ensure_watch_sent_locked(
                    self.system.remote_manager().proxy_registry(),
                    &mut st,
                );
                (None, deferred, replaced)
            }
        };
        // `W2R3-B9` & `W2R6-B7`: Dispatch deferred `ProxyWatch` BEFORE dropping `replaced`
        // so a panicking callback `Drop` never loses the watch, and terminate if
        // the live watch failed to send.
        self.dispatch_deferred_watch_or_terminate(deferred);
        drop(replaced);

        if let Some(reason) = already_closed {
            if watcher.unregister_remote_monitor(monitor_id) {
                watcher.push_ordered_down(
                    Down {
                        source: self.addr,
                        reason,
                        monitor_id,
                    },
                    priority,
                );
            }
            return;
        }

        // Step 3 re-check: if `demonitor` or watcher termination fired before
        // we inserted into `st.monitors`, remove the entry now and trigger GC.
        if !watcher.is_remote_monitor_registered(monitor_id) {
            self.remove_monitor_entry(monitor_id);
        }
    }

    /// Installs a callback-based `monitor` from `AsyncClient` or `ScopedActor`.
    pub(crate) fn install_monitor_callback(
        &self,
        monitor_id: MonitorId,
        priority: Priority,
        cb: ProxyDownCallback,
    ) {
        let (already_closed, deferred, replaced) = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let ProxyConnState::Closed(ref reason) = st.conn {
                (Some((reason.clone(), cb)), None, None)
            } else {
                let replaced = st
                    .monitors
                    .insert(monitor_id, ProxyMonitorEntry::Callback { priority, cb });
                let len = st.monitors.len();
                if len > st.peak_monitors {
                    st.peak_monitors = len;
                }
                let deferred = self.ensure_watch_sent_locked(
                    self.system.remote_manager().proxy_registry(),
                    &mut st,
                );
                (None, deferred, replaced)
            }
        };
        // `W2R3-B9` & `W2R6-B7`: Dispatch deferred `ProxyWatch` BEFORE dropping `replaced`
        // strictly outside `self.state` (`V02-L20`), terminating on watch failure.
        self.dispatch_deferred_watch_or_terminate(deferred);
        drop(replaced);

        if let Some((reason, cb)) = already_closed {
            cb(
                Down {
                    source: self.addr,
                    reason,
                    monitor_id,
                },
                priority,
            );
        }
    }

    /// Removes a monitor subscription and triggers `ProxyUnwatch` + registry GC
    /// if no local `ActorRef`, monitor, or link remains.
    ///
    /// Returns `true` if `monitor_id` was removed prior to proxy termination
    /// (guaranteeing no `Down` will ever be delivered for it), or `false` if
    /// termination already drained `st.monitors` (`R2-BUG-05`, `W2R3-B10`).
    pub(crate) fn remove_monitor_entry(&self, monitor_id: MonitorId) -> bool {
        let removed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            let r = st.monitors.remove(&monitor_id);
            if r.is_some() {
                if st.monitors.is_empty() {
                    if st.peak_monitors > 64 {
                        st.monitors.shrink_to_fit();
                        st.peak_monitors = 0;
                    }
                } else if st.peak_monitors > 256
                    && st.monitors.len().saturating_mul(4) < st.peak_monitors
                {
                    let target = st.monitors.len().saturating_mul(2);
                    st.monitors.shrink_to(target);
                    st.peak_monitors = target;
                }
            }
            r
        };
        let removed = removed.is_some();
        if removed {
            self.maybe_unwatch_and_gc();
        }
        removed
    }

    /// Attaches a one-shot termination callback (fires immediately outside lock
    /// and returns [`AttachmentId::NONE`] if already closed).
    pub(crate) fn attach_on_terminate<F>(&self, callback: F) -> AttachmentId
    where
        F: FnOnce(&ExitReason) + Send + 'static,
    {
        let already_closed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let ProxyConnState::Closed(ref reason) = st.conn {
                Some(reason.clone())
            } else {
                let id = AttachmentId::next();
                st.on_terminate.insert(id, Box::new(callback));
                return id;
            }
        };
        if let Some(reason) = already_closed {
            callback(&reason);
        }
        AttachmentId::NONE
    }

    /// Revokes a previously attached termination callback by [`AttachmentId`]
    /// in O(1) for large fan-outs (`W2R6-P2`), dropping the detached closure
    /// strictly outside `self.state`.
    pub(crate) fn detach_on_terminate(&self, id: AttachmentId) -> bool {
        if id.is_none() || self.closed_fast.load(Ordering::Acquire) {
            return false;
        }
        let removed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            st.on_terminate.remove(id)
        };
        if let Some(cb) = removed {
            drop(cb);
            true
        } else {
            false
        }
    }

    /// Returns the number of live `on_terminate` callbacks currently attached.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn on_terminate_len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .on_terminate
            .len()
    }

    /// Returns the backing storage capacity of `on_terminate` (for shrink tests).
    #[cfg(test)]
    pub(crate) fn on_terminate_capacity_for_test(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .on_terminate
            .capacity()
    }

    /// Atomically seals this proxy as `Closed(reason)` strictly WHILE HOLDING
    /// `self.state` (and optionally `ProxyRegistry::proxies` / `RemoteManager::peers`),
    /// returning a [`SealedProxyTermination`] whose side effects and drops MUST
    /// run outside ALL locks via [`Self::finish_termination`] (`W2R6-B5`, `SM-2`).
    fn seal_closed_locked(
        &self,
        st: &mut ProxyState,
        reason: ExitReason,
        close_kind: ProxyCloseKind,
    ) -> Option<SealedProxyTermination> {
        if matches!(st.conn, ProxyConnState::Closed(_)) {
            return None;
        }
        self.closed_fast.store(true, Ordering::Release);
        self.is_routed_fast.store(false, Ordering::Release);
        let dropped_ready_conn = self
            .ready_conn
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        st.close_kind = close_kind;
        let closed_seq = if close_kind == ProxyCloseKind::RemoteDeath {
            self.system
                .remote_manager()
                .link_sessions()
                .next_lifecycle_seq()
        } else {
            0
        };
        st.closed_seq = closed_seq;
        st.peak_monitors = 0;
        st.peak_links = 0;
        let old = std::mem::replace(&mut st.conn, ProxyConnState::Closed(reason.clone()));
        let mut bounced_requests = Vec::new();
        let mut wake_conn = None;
        let mut dropped_controls = Vec::new();
        let mut was_routed = false;
        let released_connecting = match old {
            ProxyConnState::Connecting {
                queued,
                queued_bytes,
                pending_controls,
                ..
            } => {
                let count = queued.len();
                let req_err = closed_reason_to_send_error(&reason).into_request_error();
                for item in queued {
                    if let Some((src_actor, msg_id)) = item.request_meta {
                        bounced_requests.push((src_actor, msg_id, item.priority, req_err.clone()));
                    }
                }
                dropped_controls = pending_controls;
                Some((count, queued_bytes))
            }
            ProxyConnState::Ready(conn) => {
                wake_conn = Some(conn);
                None
            }
            ProxyConnState::Routed => {
                was_routed = true;
                None
            }
            ProxyConnState::Closed(_) => None,
        };
        Some(SealedProxyTermination {
            reason,
            close_kind,
            closed_seq,
            monitors: std::mem::take(&mut st.monitors),
            links: std::mem::take(&mut st.links),
            callbacks: st.on_terminate.take_all(),
            released_connecting,
            bounced_requests,
            wake_conn,
            dropped_ready_conn,
            dropped_controls,
            was_routed,
        })
    }

    /// Runs all unlocked side effects (waking parked senders, releasing quotas,
    /// bouncing queued requests, removing from `ProxyRegistry` if requested,
    /// notifying `LinkSessionTable`, delivering `Down` and `on_terminate`) for a
    /// proxy sealed by [`Self::seal_closed_locked`] (`W2R6-B5`, `SM-2`).
    pub(crate) fn finish_termination(
        &self,
        sealed: SealedProxyTermination,
        remove_from_registry: bool,
    ) {
        let SealedProxyTermination {
            reason,
            close_kind,
            closed_seq,
            monitors,
            links,
            callbacks,
            released_connecting,
            bounced_requests,
            wake_conn,
            dropped_ready_conn,
            dropped_controls,
            was_routed,
        } = sealed;

        // `W2-B3`: Symmetric Dekker fence paired with `send_encoded_frame_async` /
        // `send_encoded_frame_blocking_timeout` so any waiter parked on a still-open
        // shared connection or relay write queue wakes immediately upon `ProxyDown`
        // or `ActorUnpublished`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if let Some(conn) = wake_conn {
            conn.write_space_slot().notify_released(usize::MAX);
        } else if was_routed
            && let Some(relay) = self
                .system
                .remote_manager()
                .get_routed_next_hop_connection(&self.system, self.addr.node_id)
        {
            relay.write_space_slot().notify_released(usize::MAX);
        }
        drop(dropped_ready_conn);
        drop(dropped_controls);

        if let Some((frames, bytes)) = released_connecting {
            self.system
                .remote_manager()
                .proxy_registry()
                .release_connecting_quota(self.addr.node_id, frames, bytes);
        }
        self.system
            .remote_manager()
            .proxy_registry()
            .notify_connecting_space(self.addr.node_id);

        // Bounce any queued pre-connect `Request` frames strictly outside `pcb.state`.
        for (src_actor, msg_id, prio, req_err) in bounced_requests {
            if let Some(dest) = src_actor {
                if dest == self.system.remote_manager().delegate_relay_id() {
                    self.system
                        .remote_manager()
                        .fail_delegate_relay_one(msg_id, req_err);
                } else {
                    let _ = self.system.endpoint_dir().deliver_response(
                        dest,
                        crate::mailbox::ResponseEnvelope::new(msg_id, None, prio, Err(req_err)),
                    );
                }
            }
        }

        if remove_from_registry {
            // Remove from ProxyRegistry (only if still the active generation).
            self.system
                .remote_manager()
                .proxy_registry()
                .remove_if_gen(self.addr, self.proxy_gen);
        }

        // Deliver `LinkedExit` exactly once for any remaining local actors linked
        // to this proxy (e.g., `ActorUnpublished`, `ProxyDown`, lazy-connect failure).
        if !links.is_empty() {
            self.system
                .remote_manager()
                .link_sessions()
                .on_proxy_terminated(
                    &self.system,
                    self.addr,
                    self.bound_peer_nonce(),
                    &links,
                    &reason,
                    close_kind,
                    closed_seq,
                );
        }

        for (monitor_id, entry) in monitors {
            let down = Down {
                source: self.addr,
                reason: reason.clone(),
                monitor_id,
            };
            match entry {
                ProxyMonitorEntry::Actor { watcher, priority } => {
                    watcher.push_ordered_down(down, priority);
                }
                ProxyMonitorEntry::Callback { priority, cb } => {
                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                        cb(down, priority);
                    }))
                    .is_err()
                    {
                        log::error!(
                            "remote proxy monitor callback panicked during termination of {}",
                            self.addr
                        );
                    }
                }
            }
        }

        callbacks.run_all(self.addr, &reason, "termination");
    }

    /// Permanently terminates this proxy due to a confirmed remote actor death
    /// (`WireFrame::ProxyDown`), tearing down matching-incarnation inbound link
    /// edges atomically (`W2R4-B2`).
    #[cfg(test)]
    pub(crate) fn terminate_remote_down(&self, reason: ExitReason) {
        self.terminate_inner(reason, ProxyCloseKind::RemoteDeath);
    }

    /// Permanently terminates this proxy due to an export revocation
    /// (`ActorUnpublished` frame or newer-`ExportGeneration` eviction),
    /// preserving any active inbound link edge on the local actor (`W2R2-B5`, `W2R4-B2`).
    #[cfg(test)]
    pub(crate) fn terminate_unpublished(&self) {
        self.terminate_inner(
            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
            ProxyCloseKind::Unpublished,
        );
    }

    /// Permanently terminates this proxy due to transport/local teardown (peer
    /// disconnect, route removal, lazy-connect failure, GC, or shutdown),
    /// delivering `Down`/`Exit` to all local monitors/links and waking any
    /// backpressured senders (`W2-B3`, `W2R4-B2`).
    #[cfg(test)]
    pub(crate) fn terminate(&self, reason: ExitReason) {
        self.terminate_inner(reason, ProxyCloseKind::TransportOrLocal);
    }

    /// Atomically terminates this proxy ONLY if it is STILL in `ProxyConnState::Routed`
    /// inside `pcb.state.lock()`, preventing TOCTOU termination of a concurrently
    /// promoted `Ready` proxy (`W2R6-B6`).
    pub(crate) fn terminate_if_routed(&self, reason: ExitReason) -> bool {
        let sealed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Routed) {
                self.seal_closed_locked(&mut st, reason, ProxyCloseKind::TransportOrLocal)
            } else {
                None
            }
        };
        if let Some(s) = sealed {
            self.finish_termination(s, true);
            true
        } else {
            false
        }
    }

    /// Atomically terminates this proxy ONLY if it is STILL in `ProxyConnState::Connecting`
    /// inside `pcb.state.lock()`, preventing TOCTOU termination of a concurrently
    /// promoted `Ready`/`Routed` proxy (`W2R6-B6`).
    pub(crate) fn terminate_if_connecting(&self, reason: ExitReason) -> bool {
        let sealed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Connecting { .. }) {
                self.seal_closed_locked(&mut st, reason, ProxyCloseKind::TransportOrLocal)
            } else {
                None
            }
        };
        if let Some(s) = sealed {
            self.finish_termination(s, true);
            true
        } else {
            false
        }
    }

    /// Atomically terminates this proxy ONLY if it is STILL in
    /// `ProxyConnState::Ready(cur)` with `cur.attempt_id() == attempt_id`
    /// inside `pcb.state.lock()`, preventing TOCTOU termination of a proxy that
    /// already upgraded onto a surviving same-session connection (`W2R6-B6`).
    pub(crate) fn terminate_if_ready_attempt(&self, attempt_id: u64, reason: ExitReason) -> bool {
        let sealed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(&st.conn, ProxyConnState::Ready(cur) if cur.attempt_id() == attempt_id) {
                self.seal_closed_locked(&mut st, reason, ProxyCloseKind::TransportOrLocal)
            } else {
                None
            }
        };
        if let Some(s) = sealed {
            self.finish_termination(s, true);
            true
        } else {
            false
        }
    }

    /// Atomically terminates this proxy ONLY if it is STILL in
    /// `ProxyConnState::Ready(cur)` with `cur.is_writes_disabled()` (`W2R6-B7`).
    fn terminate_if_ready_writes_disabled(&self, reason: ExitReason) -> bool {
        let sealed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(&st.conn, ProxyConnState::Ready(cur) if cur.is_writes_disabled()) {
                self.seal_closed_locked(&mut st, reason, ProxyCloseKind::TransportOrLocal)
            } else {
                None
            }
        };
        if let Some(s) = sealed {
            self.finish_termination(s, true);
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    fn terminate_inner(&self, reason: ExitReason, close_kind: ProxyCloseKind) {
        let sealed = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            self.seal_closed_locked(&mut st, reason, close_kind)
        };
        if let Some(s) = sealed {
            self.finish_termination(s, true);
        }
    }

    /// Checks the zero-residue `ProxyUnwatch` invariant (SPEC §10.2 / Q76):
    /// when `strong_refs == 0 && monitors.is_empty() && links.is_empty()`, sends
    /// `ProxyUnwatch` once and evicts this proxy from `ProxyRegistry`.
    ///
    /// Acquires locks strictly in canonical order (`proxies -> pcb.state`) and
    /// pushes `ProxyUnwatch` onto the lock-free control queue BEFORE releasing
    /// `proxies`, making `ProxyUnwatch` / `ProxyWatch` wire inversion impossible.
    ///
    /// A `Connecting` proxy with buffered pre-connect business frames or pending
    /// controls (`KillActor`, etc.) stays resident until `promote_connecting_for_peer`
    /// flushes them (and then re-runs `maybe_unwatch_and_gc`) or `fail_connecting_for_peer`
    /// terminates it cleanly, preventing fire-and-forget tells/requests from being
    /// silently dropped when the caller drops its `ActorRef` before handshake finishes.
    fn maybe_unwatch_and_gc(&self) {
        let registry = self.system.remote_manager().proxy_registry();
        let (released_connecting, callbacks, deferred_unwatch, dropped_ready_conn) = {
            let mut map = registry.proxies.lock().unwrap_or_else(|p| p.into_inner());
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.strong_refs.load(Ordering::Acquire) > 0
                || !st.monitors.is_empty()
                || !st.links.is_empty()
            {
                return;
            }
            let mut released: Option<(usize, usize)> = None;
            let mut cbs = ProxyTerminateStorage::default();
            let mut deferred_unwatch: Option<DeferredControl<'_>> = None;
            let mut dropped_ready_conn: Option<Arc<ConnectionHandle>> = None;
            match &st.conn {
                ProxyConnState::Ready(conn) => {
                    let conn = Arc::clone(conn);
                    if st.watch_sent && !st.unwatch_sent {
                        st.unwatch_sent = true;
                        let frame = WireFrame::ProxyUnwatch {
                            target: self.addr.actor_id,
                            export_gen: self.export_gen,
                            watch_seq: Some(registry.next_watch_seq()),
                        };
                        // `W2R2-B7`: If any deferred `ProxyWatch` is in flight,
                        // serialize `ProxyUnwatch` through `deferred_watch_order`
                        // too so direct `ProxyUnwatch` never overtakes a deferred
                        // `ProxyWatch`.
                        if registry.pending_deferred_watches.load(Ordering::SeqCst) > 0
                            || (conn.send_control_frame(&frame).is_err()
                                && conn.is_writes_retired())
                        {
                            deferred_unwatch = Some(DeferredControl::unwatch(
                                registry,
                                Some((conn.peer_nonce(), conn.session_id())),
                                self.addr.actor_id,
                                self.export_gen,
                            ));
                        }
                    } else {
                        st.unwatch_sent = true;
                    }
                    // Seal evicted `Ready` proxy so surviving `WeakActorRef`s
                    // drop `Arc<ConnectionHandle>` immediately and any attached
                    // `on_terminate` callbacks fire instead of leaking forever.
                    self.closed_fast.store(true, Ordering::Release);
                    self.is_routed_fast.store(false, Ordering::Release);
                    dropped_ready_conn = self
                        .ready_conn
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .take();
                    st.close_kind = ProxyCloseKind::TransportOrLocal;
                    st.conn = ProxyConnState::Closed(ExitReason::Unreachable);
                    cbs = st.on_terminate.take_all();
                }
                ProxyConnState::Routed => {
                    if st.watch_sent && !st.unwatch_sent {
                        st.unwatch_sent = true;
                        deferred_unwatch = Some(DeferredControl::unwatch(
                            registry,
                            None,
                            self.addr.actor_id,
                            self.export_gen,
                        ));
                    } else {
                        st.unwatch_sent = true;
                    }
                    self.closed_fast.store(true, Ordering::Release);
                    self.is_routed_fast.store(false, Ordering::Release);
                    dropped_ready_conn = self
                        .ready_conn
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .take();
                    st.close_kind = ProxyCloseKind::TransportOrLocal;
                    st.conn = ProxyConnState::Closed(ExitReason::Unreachable);
                    cbs = st.on_terminate.take_all();
                }
                ProxyConnState::Connecting {
                    queued,
                    pending_controls,
                    pending_kill,
                    ..
                } => {
                    if !queued.is_empty() || !pending_controls.is_empty() || *pending_kill {
                        // Keep resident until background dial promotes and flushes
                        // all accepted frames/controls, or fails and bounces them.
                        return;
                    }
                    // `W2R3-B5`: A mid-flush-retired `Connecting` proxy may
                    // already have emitted `ProxyWatch` (`st.watch_sent == true`);
                    // emit matching `ProxyUnwatch` so the remote watcher never leaks!
                    if st.watch_sent && !st.unwatch_sent {
                        deferred_unwatch = Some(DeferredControl::unwatch(
                            registry,
                            self.bound_peer_session(),
                            self.addr.actor_id,
                            self.export_gen,
                        ));
                    }
                    // Seal empty evicted `Connecting` proxy so `WeakActorRef::upgrade()`
                    // can never resurrect a detached zombie proxy!
                    self.closed_fast.store(true, Ordering::Release);
                    self.is_routed_fast.store(false, Ordering::Release);
                    dropped_ready_conn = self
                        .ready_conn
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .take();
                    st.unwatch_sent = true;
                    st.close_kind = ProxyCloseKind::TransportOrLocal;
                    let old = std::mem::replace(
                        &mut st.conn,
                        ProxyConnState::Closed(ExitReason::Unreachable),
                    );
                    cbs = st.on_terminate.take_all();
                    if let ProxyConnState::Connecting {
                        queued,
                        queued_bytes,
                        ..
                    } = old
                    {
                        released = Some((queued.len(), queued_bytes));
                    }
                }
                ProxyConnState::Closed(_) => {
                    st.unwatch_sent = true;
                }
            }
            if let Some(current) = map.get(&self.addr)
                && current.proxy_gen() == self.proxy_gen
            {
                map.remove(&self.addr);
            }
            (released, cbs, deferred_unwatch, dropped_ready_conn)
        };

        drop(dropped_ready_conn);
        self.dispatch_deferred_control(deferred_unwatch);
        if let Some((frames, bytes)) = released_connecting {
            registry.release_connecting_quota(self.addr.node_id, frames, bytes);
        }
        callbacks.run_all(self.addr, &ExitReason::Unreachable, "GC");
    }
}

fn closed_reason_to_send_error(reason: &ExitReason) -> SendError {
    match reason {
        ExitReason::RemoteLinkUnreachable => SendError::ProxyUnreachable,
        ExitReason::Failed(err) if err.code == ErrorCode::ActorUnpublished => {
            SendError::ActorUnpublished
        }
        ExitReason::Failed(err) if err.code == ErrorCode::NoRouteToReceivingNode => {
            SendError::NoRouteToReceivingNode
        }
        ExitReason::UserShutdown => SendError::SystemShutdown,
        _ => SendError::ActorStopped,
    }
}

// ── Typed Strong & Weak Remote Proxy Handles ─────────────────────────────────

/// Strongly-typed RAII handle to a remote exported actor inside `ActorRef<P>`.
pub(crate) struct RemoteProxyRef<P: Protocol> {
    token: Arc<dyn ProxyToken>,
    encode_fn: ProtocolEncodeFn<P>,
}

/// Pre-encoded remote business frame ready for synchronous or backpressured enqueue,
/// carrying any `HopTarget` already resolved during routed-budget encoding (`W2R5-P1`).
type EncodedWireEnvelope = (
    Priority,
    OutboundFrame,
    Option<(Option<ActorId>, MessageId)>,
    Option<crate::remote::manager::HopTarget>,
);

impl<P: Protocol> RemoteProxyRef<P> {
    /// Creates a handle taking ownership of ONE already-incremented strong ref
    /// on `pcb`.
    #[inline]
    pub(crate) fn from_owned_ref(
        pcb: Arc<ProxyControlBlock>,
        encode_fn: ProtocolEncodeFn<P>,
    ) -> Self {
        let token: Arc<dyn ProxyToken> = pcb;
        Self { token, encode_fn }
    }

    #[inline]
    pub(crate) fn addr(&self) -> ActorAddr {
        self.token.as_pcb().addr()
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.token.as_pcb().closed_fast.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn is_system_shutdown(&self) -> bool {
        self.token.as_pcb().system().is_fully_shutdown()
    }

    #[inline]
    pub(crate) fn pcb(&self) -> Arc<ProxyControlBlock> {
        self.token.clone_pcb_arc()
    }

    /// Borrows the underlying [`ProxyControlBlock`] with zero atomic operations (`W2-P1`).
    #[inline]
    pub(crate) fn as_pcb(&self) -> &ProxyControlBlock {
        self.token.as_pcb()
    }

    #[inline]
    pub(crate) fn downgrade(&self) -> RemoteWeakProxyRef<P> {
        RemoteWeakProxyRef {
            anchor: Arc::clone(&self.token.as_pcb().weak_anchor),
            encode_fn: self.encode_fn,
        }
    }

    #[inline]
    pub(crate) fn kill(&self) {
        self.token.as_pcb().kill();
    }

    #[inline]
    pub(crate) fn owner_system(&self) -> ActorSystem {
        self.token.as_pcb().system().internal_view()
    }

    #[inline]
    pub(crate) fn attach_on_terminate<F>(&self, callback: F) -> AttachmentId
    where
        F: FnOnce(&ExitReason) + Send + 'static,
    {
        self.token.as_pcb().attach_on_terminate(callback)
    }

    #[inline]
    pub(crate) fn detach_on_terminate(&self, id: AttachmentId) -> bool {
        self.token.as_pcb().detach_on_terminate(id)
    }

    #[inline]
    pub(crate) fn downgrade_pcb(&self) -> std::sync::Weak<ProxyControlBlock> {
        self.token.as_pcb().self_weak.clone()
    }

    /// Encodes `envelope` directly into a single wire `OneWay` or `Request` frame
    /// buffer (zero intermediate body buffer / zero payload `memcpy`).
    #[inline]
    fn encode_envelope_to_wire(
        &self,
        envelope: &Envelope<P>,
    ) -> Result<EncodedWireEnvelope, SendError> {
        encode_envelope_for_pcb_exact(self.token.as_pcb(), self.encode_fn, envelope)
            .map_err(RemoteEncodeError::into_send_error)
    }

    /// Encodes `envelope` directly into a single wire `OneWay` or `Request` frame
    /// buffer (zero intermediate body buffer / zero payload `memcpy`) and pushes
    /// it synchronously into the connection's bounded business write queue.
    pub(crate) fn push_envelope(
        &self,
        mut envelope: Envelope<P>,
    ) -> Result<PushOutcome, (SendError, Envelope<P>)> {
        let pcb = self.token.as_pcb();
        let (priority, bytes, request_meta, resolved_hop) =
            match encode_envelope_for_pcb_exact(pcb, self.encode_fn, &envelope) {
                Ok(v) => v,
                Err(err) => return Err((err.into_send_error(), envelope)),
            };
        match pcb.send_business_frame_or_return_exact_with_hop(
            priority,
            bytes,
            request_meta,
            resolved_hop,
        ) {
            Ok(()) => {
                // Transfer response ownership to the wire ResponseOk/ResponseErr!
                envelope.defuse_reply_route();
                Ok(PushOutcome::Enqueued)
            }
            Err((err, _)) => Err((err.into_send_error(), envelope)),
        }
    }

    /// Request-path push preserving exact `ErrorCode::SerializationFailed` and
    /// `ErrorCode::FrameTooLarge` codec errors as `RequestError::Failed(actor_err)`
    /// instead of flattening them into `RemoteLinkUnreachable` or `WriteQueueFull`.
    pub(crate) fn push_request_envelope(
        &self,
        mut envelope: Envelope<P>,
    ) -> Result<PushOutcome, (RequestError, Envelope<P>)> {
        let pcb = self.token.as_pcb();
        let (priority, bytes, request_meta, resolved_hop) =
            match encode_envelope_for_pcb_exact(pcb, self.encode_fn, &envelope) {
                Ok(v) => v,
                Err(err) => return Err((err.into_request_error(), envelope)),
            };
        match pcb.send_business_frame_or_return_exact_with_hop(
            priority,
            bytes,
            request_meta,
            resolved_hop,
        ) {
            Ok(()) => {
                envelope.defuse_reply_route();
                Ok(PushOutcome::Enqueued)
            }
            Err((err, _)) => Err((err.into_request_error(), envelope)),
        }
    }

    /// Returns the local system `NodeId` owning this remote proxy.
    #[inline]
    pub(crate) fn local_node_id(&self) -> NodeId {
        self.token.as_pcb().system().node_id()
    }

    /// Returns the unique process-local `ActorSystem` identity key owning this
    /// remote proxy (preventing cache cross-contamination across distinct
    /// `ActorSystem`s sharing a deterministic `NodeId`).
    #[inline]
    pub(crate) fn local_system_key(&self) -> usize {
        self.token.as_pcb().system().identity_key()
    }

    /// Encodes a broadcast protocol message payload body ONCE into
    /// `(VariantId, PreencodedBroadcastBody)` for zero-reserialization fan-out
    /// across multiple remote proxies, enforcing exact `OneWay` wire overhead
    /// BEFORE allocating/copying payload bytes (`MC-B3`) and detaching trailing
    /// `>= 16 KiB` `Bytes` zero-copy when the prefix is small (`MC-P1`).
    pub(crate) fn encode_broadcast_body(
        &self,
        msg: &P,
        has_broadcaster: bool,
        has_source_node: bool,
    ) -> Result<(VariantId, PreencodedBroadcastBody), RemoteEncodeError> {
        let pcb = self.token.as_pcb();
        if pcb.system().is_fully_shutdown() {
            return Err(RemoteEncodeError::Send(SendError::SystemShutdown));
        }
        if pcb.closed_fast.load(Ordering::Acquire) {
            let reason = pcb
                .closed_reason()
                .unwrap_or(ExitReason::RemoteLinkUnreachable);
            return Err(RemoteEncodeError::Send(closed_reason_to_send_error(
                &reason,
            )));
        }
        // Exact OneWay frame overhead:
        // 8 (FrameHeader) + 8 (source_actor) + [8 (source_node)] + 8 (dest_actor)
        // + 4 (export_gen) + 8 (protocol_id) + 4 (protocol_version) + 2 (codec_id)
        // + 4 (variant_id) + [16 (broadcaster ActorAddr)]
        let wire_overhead = crate::remote::frame::FRAME_HEADER_LEN
            + 38
            + if has_source_node { 8 } else { 0 }
            + if has_broadcaster { 16 } else { 0 };
        let effective_limit = pcb
            .system()
            .config()
            .max_frame_size
            .min(crate::constants::HARD_MAX_FRAME_SIZE);
        let max_body_bytes = effective_limit.saturating_sub(wire_overhead);

        let plan = msg.remote_wire_encode_plan();
        let allow_detach = plan.detached_tail_len > 0
            && plan
                .contiguous_hint
                .is_some_and(|hint| hint <= MAX_DETACHED_BROADCAST_PREFIX);
        let init_cap = if allow_detach {
            plan.contiguous_hint
                .filter(|&hint| hint <= max_body_bytes)
                .unwrap_or(64)
        } else {
            plan.full_contiguous_hint()
                .filter(|&hint| hint <= max_body_bytes)
                .unwrap_or(128)
        };
        let mut body_buf = BytesMut::with_capacity(init_cap);
        let mut base_enc = EncodeCtx::new(pcb.system())
            .with_max_frame_bytes(max_body_bytes)
            .with_planned_wincode_size(plan.exact_wincode_size);
        let mut detached = None;
        let variant_id = {
            let mut enc = base_enc.for_frame(0, allow_detach.then_some(&mut detached));
            (self.encode_fn)(msg, &mut body_buf, &mut enc)
        }
        .map_err(|err| {
            log::warn!(
                "failed to encode remote broadcast message for `{}`: {err}",
                P::WIRE_NAME
            );
            RemoteEncodeError::Codec(err)
        })?;

        let (body, logical_body_len) = match detached {
            Some((tail, end_pos)) => {
                if body_buf.len() != end_pos {
                    let err = ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        "unexpected bytes after a detached broadcast payload",
                    );
                    log::warn!(
                        "failed to encode remote broadcast message for `{}`: {err}",
                        P::WIRE_NAME
                    );
                    return Err(RemoteEncodeError::Codec(err));
                }
                let total_body = body_buf.len().saturating_add(tail.len());
                (
                    PreencodedBroadcastBody::Detached {
                        prefix: body_buf.freeze(),
                        tail,
                    },
                    total_body,
                )
            }
            None => {
                let len = body_buf.len();
                (PreencodedBroadcastBody::Contiguous(body_buf.freeze()), len)
            }
        };

        let total_wire_len = logical_body_len.saturating_add(wire_overhead);
        if total_wire_len > effective_limit {
            let err = ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!(
                    "encoded OneWay broadcast frame size {total_wire_len} exceeds limit {effective_limit}"
                ),
            );
            log::warn!(
                "failed to encode remote broadcast message for `{}`: {err}",
                P::WIRE_NAME
            );
            return Err(RemoteEncodeError::Codec(err));
        }
        Ok((variant_id, body))
    }

    /// Sends a pre-encoded one-way broadcast body through this proxy.
    #[inline]
    pub(crate) fn send_preencoded_one_way(
        &self,
        sender: Option<ActorAddr>,
        origin: MessageOrigin,
        priority: Priority,
        variant_id: VariantId,
        payload: &PreencodedBroadcastBody,
    ) -> Result<(), RemoteEncodeError> {
        self.token
            .as_pcb()
            .send_preencoded_one_way(sender, origin, priority, variant_id, payload)
    }

    /// Encodes a one-way `envelope` once and awaits remote write-queue capacity
    /// (with optional `timeout`).
    pub(crate) async fn send_envelope_async(
        &self,
        envelope: Envelope<P>,
        system: Option<&ActorSystem>,
        timeout: Option<std::time::Duration>,
    ) -> Result<(), SendError> {
        if system.is_some_and(ActorSystem::is_fully_shutdown) {
            return Err(SendError::SystemShutdown);
        }
        let (priority, bytes, _, resolved_hop) = self.encode_envelope_to_wire(&envelope)?;
        let pcb = self.token.as_pcb();
        pcb.send_encoded_frame_async(priority, bytes, system, timeout, resolved_hop)
            .await
    }

    /// Encodes a one-way `envelope` once and blocks up to `timeout` waiting for
    /// remote write-queue capacity.
    pub(crate) fn send_envelope_blocking_timeout(
        &self,
        envelope: Envelope<P>,
        system: &ActorSystem,
        timeout: std::time::Duration,
    ) -> Result<(), SendError> {
        if system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        let (priority, bytes, _, resolved_hop) = self.encode_envelope_to_wire(&envelope)?;
        let pcb = self.token.as_pcb();
        pcb.send_encoded_frame_blocking_timeout(priority, bytes, system, timeout, resolved_hop)
    }

    /// Splits this typed proxy into a zero-allocation protocol-erased strong
    /// proxy handle (`RemoteStrongErased`) and its protocol encoder function
    /// pointer (used by `Recipient<M>` and `RequestRecipient<Req, Reply>`).
    #[inline]
    pub(crate) fn to_erased_parts(&self) -> (RemoteStrongErased, ProtocolEncodeFn<P>) {
        self.token
            .as_pcb()
            .strong_refs
            .fetch_add(1, Ordering::Relaxed);
        (
            RemoteStrongErased {
                token: Arc::clone(&self.token),
            },
            self.encode_fn,
        )
    }
}

/// Zero-allocation protocol-erased strong remote proxy handle sharing an
/// existing `Arc<dyn ProxyToken>` and `ProxyControlBlock::strong_refs`.
pub(crate) struct RemoteStrongErased {
    token: Arc<dyn ProxyToken>,
}

impl RemoteStrongErased {
    #[inline]
    pub(crate) fn addr(&self) -> ActorAddr {
        self.token.as_pcb().addr()
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn pcb(&self) -> Arc<ProxyControlBlock> {
        self.token.clone_pcb_arc()
    }

    /// Borrows the underlying [`ProxyControlBlock`] with zero atomic operations (`W2-P1`).
    #[inline]
    pub(crate) fn as_pcb(&self) -> &ProxyControlBlock {
        self.token.as_pcb()
    }

    #[inline]
    pub(crate) fn owner_system(&self) -> ActorSystem {
        self.token.as_pcb().system().internal_view()
    }

    #[inline]
    pub(crate) fn downgrade(&self) -> RemoteWeakErased {
        RemoteWeakErased {
            anchor: Arc::clone(&self.token.as_pcb().weak_anchor),
        }
    }

    /// Pushes `envelope` directly using this proxy's `ProxyControlBlock`
    /// without bumping `strong_refs` or cloning `Arc`.
    #[inline]
    pub(crate) fn push_envelope_with<P: Protocol>(
        &self,
        encode_fn: ProtocolEncodeFn<P>,
        mut envelope: Envelope<P>,
    ) -> Result<PushOutcome, (SendError, Envelope<P>)> {
        let pcb = self.token.as_pcb();
        debug_assert_eq!(pcb.protocol_id(), P::PROTOCOL_ID);
        let (priority, bytes, request_meta, resolved_hop) =
            match encode_envelope_for_pcb_exact(pcb, encode_fn, &envelope) {
                Ok(v) => v,
                Err(err) => return Err((err.into_send_error(), envelope)),
            };
        match pcb.send_business_frame_or_return_exact_with_hop(
            priority,
            bytes,
            request_meta,
            resolved_hop,
        ) {
            Ok(()) => {
                envelope.defuse_reply_route();
                Ok(PushOutcome::Enqueued)
            }
            Err((err, _)) => Err((err.into_send_error(), envelope)),
        }
    }

    /// Single-encode helper for `Recipient::send_async` / `send_timeout` (`W2-P2`):
    /// encodes once, tries one synchronous lock-free push, and on retryable
    /// `WriteQueueFull` returns the already-encoded `(priority, OutboundFrame)`
    /// for async backpressure without re-encoding or boxing on immediate errors.
    #[inline]
    pub(crate) fn try_push_or_prepare_async<P: Protocol>(
        &self,
        encode_fn: ProtocolEncodeFn<P>,
        envelope: Envelope<P>,
    ) -> Result<(), (SendError, Option<(Priority, OutboundFrame)>)> {
        let pcb = self.token.as_pcb();
        debug_assert_eq!(pcb.protocol_id(), P::PROTOCOL_ID);
        let (priority, frame, _, resolved_hop) =
            match encode_envelope_for_pcb_exact(pcb, encode_fn, &envelope) {
                Ok(v) => v,
                Err(err) => return Err((err.into_send_error(), None)),
            };
        match pcb.send_business_frame_or_return_exact_with_hop(priority, frame, None, resolved_hop)
        {
            Ok(()) => Ok(()),
            Err((RemoteEncodeError::Send(SendError::WriteQueueFull), returned)) => {
                Err((SendError::WriteQueueFull, Some((priority, returned))))
            }
            Err((err, _)) => Err((pcb.refine_closed_error(err.into_send_error()), None)),
        }
    }

    /// Slow-path async backpressure continuation for [`Self::try_push_or_prepare_async`]
    /// using an already-encoded `(priority, OutboundFrame)` (`W2-P2`).
    pub(crate) async fn send_prepared_frame_async(
        self,
        priority: Priority,
        frame: OutboundFrame,
        system: Option<&ActorSystem>,
        timeout: Option<std::time::Duration>,
    ) -> Result<(), SendError> {
        self.token
            .as_pcb()
            .send_encoded_frame_async_after_full(priority, frame, system, timeout)
            .await
    }

    /// Request-path push preserving exact `SerializationFailed` / `FrameTooLarge`
    /// codec errors as `RequestError::Failed(actor_err)`.
    #[inline]
    pub(crate) fn push_request_envelope_with<P: Protocol>(
        &self,
        encode_fn: ProtocolEncodeFn<P>,
        mut envelope: Envelope<P>,
    ) -> Result<PushOutcome, (RequestError, Envelope<P>)> {
        let pcb = self.token.as_pcb();
        debug_assert_eq!(pcb.protocol_id(), P::PROTOCOL_ID);
        let (priority, bytes, request_meta, resolved_hop) =
            match encode_envelope_for_pcb_exact(pcb, encode_fn, &envelope) {
                Ok(v) => v,
                Err(err) => return Err((err.into_request_error(), envelope)),
            };
        match pcb.send_business_frame_or_return_exact_with_hop(
            priority,
            bytes,
            request_meta,
            resolved_hop,
        ) {
            Ok(()) => {
                envelope.defuse_reply_route();
                Ok(PushOutcome::Enqueued)
            }
            Err((err, _)) => Err((err.into_request_error(), envelope)),
        }
    }

    /// Blocking backpressured send using this proxy's `ProxyControlBlock`
    /// without bumping `strong_refs` or cloning `Arc`.
    pub(crate) fn send_envelope_blocking_with<P: Protocol>(
        &self,
        encode_fn: ProtocolEncodeFn<P>,
        envelope: Envelope<P>,
        system: &ActorSystem,
        timeout: std::time::Duration,
    ) -> Result<(), SendError> {
        if system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        let pcb = self.token.as_pcb();
        let (priority, bytes, _, resolved_hop) =
            encode_envelope_for_pcb(pcb, encode_fn, &envelope)?;
        pcb.send_encoded_frame_blocking_timeout(priority, bytes, system, timeout, resolved_hop)
    }
}

impl Clone for RemoteStrongErased {
    #[inline]
    fn clone(&self) -> Self {
        self.token
            .as_pcb()
            .strong_refs
            .fetch_add(1, Ordering::Relaxed);
        Self {
            token: Arc::clone(&self.token),
        }
    }
}

impl Drop for RemoteStrongErased {
    #[inline]
    fn drop(&mut self) {
        let pcb = self.token.as_pcb();
        if pcb.strong_refs.fetch_sub(1, Ordering::AcqRel) == 1 {
            pcb.maybe_unwatch_and_gc();
        }
    }
}

/// Zero-allocation protocol-erased weak remote proxy handle (`V02-H11`).
///
/// Points to the proxy's tiny immutable `ProxyWeakAnchor` (`ActorAddr` +
/// `Weak<dyn ProxyToken>`) so weak handles stay 8 bytes (`WeakRecipient <= 32` B)
/// while dropped remote proxies release their `ProxyControlBlock` and
/// `ActorSystem` view immediately.
pub(crate) struct RemoteWeakErased {
    anchor: Arc<ProxyWeakAnchor>,
}

impl RemoteWeakErased {
    #[inline]
    pub(crate) fn addr(&self) -> ActorAddr {
        self.anchor.addr
    }

    #[allow(dead_code)]
    #[inline]
    pub(crate) fn attach_on_terminate_revocable<F>(
        &self,
        callback: F,
    ) -> crate::actor::handle::TerminateAttachment
    where
        F: FnOnce(&ExitReason) + Send + 'static,
    {
        if let Some(token) = self.anchor.token.upgrade() {
            let pcb = token.as_pcb();
            let id = pcb.attach_on_terminate(callback);
            crate::actor::handle::TerminateAttachment::from_remote(pcb.self_weak.clone(), id)
        } else {
            callback(&ExitReason::Unreachable);
            crate::actor::handle::TerminateAttachment::from_remote(Weak::new(), AttachmentId::NONE)
        }
    }

    pub(crate) fn upgrade(&self) -> Option<RemoteStrongErased> {
        let token = self.anchor.token.upgrade()?;
        let pcb = token.as_pcb();
        let (ok, deferred) = {
            let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Closed(_)) || st.unwatch_sent {
                (false, None)
            } else if pcb.try_inc_strong_ref() {
                (
                    true,
                    pcb.ensure_watch_sent_locked(
                        pcb.system.remote_manager().proxy_registry(),
                        &mut st,
                    ),
                )
            } else {
                (false, None)
            }
        };
        pcb.dispatch_deferred_watch_or_terminate(deferred);
        ok.then_some(RemoteStrongErased { token })
    }
}

impl Clone for RemoteWeakErased {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            anchor: Arc::clone(&self.anchor),
        }
    }
}

/// Exact internal remote encoding error distinguishing transport/state
/// [`SendError`]s from codec [`ActorError`]s (`SerializationFailed` / `FrameTooLarge`).
pub(crate) enum RemoteEncodeError {
    Send(SendError),
    Codec(ActorError),
}

impl RemoteEncodeError {
    #[inline]
    pub(crate) fn into_send_error(self) -> SendError {
        match self {
            Self::Send(err) => err,
            Self::Codec(err) => {
                if err.code == ErrorCode::FrameTooLarge {
                    SendError::WriteQueueFull
                } else {
                    SendError::ProxyUnreachable
                }
            }
        }
    }

    #[inline]
    pub(crate) fn into_request_error(self) -> RequestError {
        match self {
            Self::Send(err) => err.into_request_error(),
            Self::Codec(err) => RequestError::Failed(err),
        }
    }
}

#[inline]
fn encode_envelope_for_pcb<P: Protocol>(
    pcb: &ProxyControlBlock,
    encode_fn: ProtocolEncodeFn<P>,
    envelope: &Envelope<P>,
) -> Result<EncodedWireEnvelope, SendError> {
    encode_envelope_for_pcb_exact(pcb, encode_fn, envelope)
        .map_err(RemoteEncodeError::into_send_error)
}

#[allow(clippy::type_complexity)]
fn encode_envelope_for_pcb_exact<P: Protocol>(
    pcb: &ProxyControlBlock,
    encode_fn: ProtocolEncodeFn<P>,
    envelope: &Envelope<P>,
) -> Result<
    (
        Priority,
        OutboundFrame,
        Option<(Option<ActorId>, MessageId)>,
        Option<crate::remote::manager::HopTarget>,
    ),
    RemoteEncodeError,
> {
    if pcb.system().is_fully_shutdown() {
        return Err(RemoteEncodeError::Send(SendError::SystemShutdown));
    }
    if pcb.closed_fast.load(Ordering::Acquire) {
        let reason = pcb
            .closed_reason()
            .unwrap_or(ExitReason::RemoteLinkUnreachable);
        return Err(RemoteEncodeError::Send(closed_reason_to_send_error(
            &reason,
        )));
    }

    let sender = envelope.sender();
    let sender_actor = sender.map(|a| a.actor_id);
    let sender_node =
        sender.and_then(|a| (a.node_id != pcb.system().node_id()).then_some(a.node_id));
    let priority = envelope.priority;
    let is_request = envelope.is_request();
    let message_id = envelope.message_id();
    let broadcaster = envelope.broadcaster();

    let payload_ref: &P = match &envelope.body {
        EnvelopeBody::Message(payload) | EnvelopeBody::Multicast { payload, .. } => {
            payload.as_ref()
        }
        EnvelopeBody::Request { payload, .. } => payload,
        _ => return Err(RemoteEncodeError::Send(SendError::ActorStopped)),
    };

    let plan = payload_ref.remote_wire_encode_plan();
    let frame_hdr_len = if is_request {
        8 + 46
    } else {
        let has_sn = sender_actor.is_some() && sender_node.is_some();
        8 + if has_sn { 46 } else { 38 } + if broadcaster.is_some() { 16 } else { 0 }
    };
    // `W2R2-P3` & `W2R4-P3`: On steady-state `Routed` proxies, resolve the
    // single direct-or-indirect `HopTarget` ONCE before encoding so we both
    // pre-reserve the 23 B `ReservedRouted` budget AND reuse `resolved_hop`
    // directly when sending (halving global `peers.read()` traffic).
    let resolved_hop = if pcb.is_routed_fast.load(Ordering::Acquire)
        && pcb.system().config().allow_indirect_routing
    {
        pcb.system()
            .remote_manager()
            .resolve_direct_or_indirect_hop(pcb.system(), pcb.addr.node_id)
    } else {
        None
    };
    let effective_max_frame = if matches!(
        resolved_hop,
        Some(crate::remote::manager::HopTarget::Indirect(_))
    ) {
        pcb.system()
            .config()
            .max_frame_size
            .saturating_sub(ROUTED_ENVELOPE_HEADER_LEN)
    } else {
        pcb.system().config().max_frame_size
    };
    let mut wire_buf = prepare_outbound_wire_buf(frame_hdr_len, 192, effective_max_frame, plan);
    let mut enc = EncodeCtx::new(pcb.system())
        .with_max_frame_bytes(effective_max_frame)
        .with_planned_wincode_size(plan.exact_wincode_size);
    let encode_res = if is_request {
        WireFrame::encode_request_segmented_in_place(
            &mut wire_buf,
            &mut enc,
            sender_actor,
            pcb.addr.actor_id,
            pcb.export_gen,
            pcb.protocol_id,
            pcb.protocol_version,
            pcb.codec_id,
            message_id,
            priority,
            |dst, ctx| encode_fn(payload_ref, dst, ctx),
        )
    } else {
        WireFrame::encode_one_way_segmented_in_place(
            &mut wire_buf,
            &mut enc,
            sender_actor,
            sender_node,
            pcb.addr.actor_id,
            pcb.export_gen,
            pcb.protocol_id,
            pcb.protocol_version,
            pcb.codec_id,
            priority,
            broadcaster,
            |dst, ctx| encode_fn(payload_ref, dst, ctx),
        )
    };

    let detached_tail = match encode_res {
        Ok(tail) => tail,
        Err(err) => {
            log::warn!(
                "failed to encode remote message to {} ({}): {err}",
                pcb.addr,
                P::WIRE_NAME
            );
            return Err(RemoteEncodeError::Codec(err));
        }
    };

    let outbound = match detached_tail {
        Some(payload) => OutboundFrame::Segmented {
            header: wire_buf.freeze(),
            payload,
        },
        None => OutboundFrame::Contiguous(wire_buf.freeze()),
    };

    let request_meta = if is_request {
        Some((sender_actor, message_id))
    } else {
        None
    };
    Ok((priority, outbound, request_meta, resolved_hop))
}

impl<P: Protocol> Clone for RemoteProxyRef<P> {
    #[inline]
    fn clone(&self) -> Self {
        self.token
            .as_pcb()
            .strong_refs
            .fetch_add(1, Ordering::Relaxed);
        Self {
            token: Arc::clone(&self.token),
            encode_fn: self.encode_fn,
        }
    }
}

impl<P: Protocol> Drop for RemoteProxyRef<P> {
    #[inline]
    fn drop(&mut self) {
        let pcb = self.token.as_pcb();
        if pcb.strong_refs.fetch_sub(1, Ordering::AcqRel) == 1 {
            pcb.maybe_unwatch_and_gc();
        }
    }
}

/// Non-owning weak handle to a remote proxy inside `WeakActorRef<P>`.
///
/// Shares the proxy's tiny immutable `ProxyWeakAnchor` (`ActorAddr` +
/// `Weak<dyn ProxyToken>`, `V02-H11`). Permanently returns `None` from
/// `upgrade()` once strong refs hit `0` or the proxy closes/unwatches — NEVER
/// resurrects a disconnected `ProxyGeneration`!
pub(crate) struct RemoteWeakProxyRef<P: Protocol> {
    anchor: Arc<ProxyWeakAnchor>,
    encode_fn: ProtocolEncodeFn<P>,
}

impl<P: Protocol> RemoteWeakProxyRef<P> {
    #[inline]
    pub(crate) fn addr(&self) -> ActorAddr {
        self.anchor.addr
    }

    pub(crate) fn upgrade(&self) -> Option<RemoteProxyRef<P>> {
        let token = self.anchor.token.upgrade()?;
        let pcb = token.as_pcb();
        let (ok, deferred) = {
            let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Closed(_)) || st.unwatch_sent {
                (false, None)
            } else if pcb.try_inc_strong_ref() {
                (
                    true,
                    pcb.ensure_watch_sent_locked(
                        pcb.system.remote_manager().proxy_registry(),
                        &mut st,
                    ),
                )
            } else {
                (false, None)
            }
        };
        pcb.dispatch_deferred_watch_or_terminate(deferred);
        ok.then_some(RemoteProxyRef {
            token,
            encode_fn: self.encode_fn,
        })
    }

    #[inline]
    pub(crate) fn attach_on_terminate<F>(&self, callback: F) -> AttachmentId
    where
        F: FnOnce(&ExitReason) + Send + 'static,
    {
        if let Some(token) = self.anchor.token.upgrade() {
            token.as_pcb().attach_on_terminate(callback)
        } else {
            callback(&ExitReason::Unreachable);
            AttachmentId::NONE
        }
    }

    #[allow(dead_code)]
    #[inline]
    pub(crate) fn detach_on_terminate(&self, id: AttachmentId) -> bool {
        self.anchor
            .token
            .upgrade()
            .is_some_and(|token| token.as_pcb().detach_on_terminate(id))
    }

    #[inline]
    pub(crate) fn to_erased_parts(&self) -> (RemoteWeakErased, ProtocolEncodeFn<P>) {
        (
            RemoteWeakErased {
                anchor: Arc::clone(&self.anchor),
            },
            self.encode_fn,
        )
    }
}

impl<P: Protocol> Clone for RemoteWeakProxyRef<P> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            anchor: Arc::clone(&self.anchor),
            encode_fn: self.encode_fn,
        }
    }
}

// ── ProxyRegistry ────────────────────────────────────────────────────────────

struct ConnectingNodeQuota {
    frames: usize,
    bytes: usize,
    /// Explicit active [`ConnectingSpaceSlotGuard`] count (`W2R3-B14`),
    /// eliminating `Arc::strong_count` TOCTOU races that could orphan empty entries.
    waiters: usize,
    /// Shared per-target-node backpressure waiter slot so releasing pre-connect
    /// quota on Proxy A wakes senders waiting on Proxy B targeting the same node!
    space: Arc<SpaceWaiterSlot>,
}

/// RAII lease over a per-node connecting-quota [`SpaceWaiterSlot`] that prunes
/// idle `(frames == 0, bytes == 0, waiters == 0)` map entries once the last
/// waiter exits (`R2-BUG-13`, `W2R3-B14`).
struct ConnectingSpaceSlotGuard<'a> {
    registry: &'a ProxyRegistry,
    peer: NodeId,
    slot: Arc<SpaceWaiterSlot>,
}

impl Deref for ConnectingSpaceSlotGuard<'_> {
    type Target = SpaceWaiterSlot;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.slot
    }
}

impl Drop for ConnectingSpaceSlotGuard<'_> {
    fn drop(&mut self) {
        let mut quotas = self
            .registry
            .connecting_quotas
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = quotas.map.get_mut(&self.peer)
            && Arc::ptr_eq(&entry.space, &self.slot)
        {
            entry.waiters = entry.waiters.saturating_sub(1);
            if entry.frames == 0 && entry.bytes == 0 && entry.waiters == 0 {
                quotas.map.remove(&self.peer);
                quotas.maybe_shrink();
            }
        }
    }
}

/// Hysteresis shrink thresholds for remote proxy and quota maps (`W2R2-P3`, `W2R3-B10`).
const EMPTY_PROXY_MAP_SHRINK_CAP: usize = 64;
const SPARSE_PROXY_MAP_SHRINK_CAP: usize = 1024;

#[derive(Default)]
struct ConnectingQuotasTable {
    map: HashMap<NodeId, ConnectingNodeQuota>,
    peak: usize,
}

impl ConnectingQuotasTable {
    #[inline]
    fn record_len(&mut self) {
        let len = self.map.len();
        if len > self.peak {
            self.peak = len;
        }
    }

    #[inline]
    fn maybe_shrink(&mut self) {
        if self.map.is_empty() {
            if self.peak > EMPTY_PROXY_MAP_SHRINK_CAP {
                self.map.shrink_to_fit();
                self.peak = 0;
            }
        } else if self.peak > SPARSE_PROXY_MAP_SHRINK_CAP
            && self.map.len().saturating_mul(4) < self.peak
        {
            let target = self.map.len().saturating_mul(2);
            self.map.shrink_to(target);
            self.peak = target;
        }
    }
}

/// Dual-indexed remote proxy table maintaining `by_addr` + compact 8-byte
/// `ActorId`-keyed `by_peer` (`S3P-11`, `W2R6-P3`) with tombstone-safe
/// high-water hysteresis shrinking (`W2R2-P3`, `W2R3-B10`) so peer disconnect,
/// lazy-connect promotion, and route removal execute in O(K_peer) without
/// pinning post-burst capacity.
#[derive(Default)]
struct ProxyTable {
    by_addr: HashMap<ActorAddr, Arc<ProxyControlBlock>>,
    by_peer: HashMap<NodeId, (HashSet<ActorId>, usize)>,
    peak_addrs: usize,
    peak_peers: usize,
}

impl ProxyTable {
    #[inline]
    fn len(&self) -> usize {
        self.by_addr.len()
    }

    #[inline]
    fn get(&self, addr: &ActorAddr) -> Option<&Arc<ProxyControlBlock>> {
        self.by_addr.get(addr)
    }

    #[inline]
    fn maybe_shrink(&mut self) {
        if self.by_addr.is_empty() {
            if self.peak_addrs > EMPTY_PROXY_MAP_SHRINK_CAP {
                self.by_addr.shrink_to_fit();
                self.peak_addrs = 0;
            }
        } else if self.peak_addrs > SPARSE_PROXY_MAP_SHRINK_CAP
            && self.by_addr.len().saturating_mul(4) < self.peak_addrs
        {
            let target = self.by_addr.len().saturating_mul(2);
            self.by_addr.shrink_to(target);
            self.peak_addrs = target;
        }
        if self.by_peer.is_empty() {
            if self.peak_peers > EMPTY_PROXY_MAP_SHRINK_CAP {
                self.by_peer.shrink_to_fit();
                self.peak_peers = 0;
            }
        } else if self.peak_peers > SPARSE_PROXY_MAP_SHRINK_CAP
            && self.by_peer.len().saturating_mul(4) < self.peak_peers
        {
            let target = self.by_peer.len().saturating_mul(2);
            self.by_peer.shrink_to(target);
            self.peak_peers = target;
        }
    }

    #[inline]
    fn insert(
        &mut self,
        addr: ActorAddr,
        pcb: Arc<ProxyControlBlock>,
    ) -> Option<Arc<ProxyControlBlock>> {
        let (set, peer_peak) = self.by_peer.entry(addr.node_id).or_default();
        set.insert(addr.actor_id);
        if set.len() > *peer_peak {
            *peer_peak = set.len();
        }
        let prev = self.by_addr.insert(addr, pcb);
        if self.by_addr.len() > self.peak_addrs {
            self.peak_addrs = self.by_addr.len();
        }
        if self.by_peer.len() > self.peak_peers {
            self.peak_peers = self.by_peer.len();
        }
        prev
    }

    #[inline]
    fn remove(&mut self, addr: &ActorAddr) -> Option<Arc<ProxyControlBlock>> {
        let removed = self.by_addr.remove(addr)?;
        if let Some((set, peer_peak)) = self.by_peer.get_mut(&addr.node_id) {
            set.remove(&addr.actor_id);
            if set.is_empty() {
                self.by_peer.remove(&addr.node_id);
            } else if *peer_peak > SPARSE_PROXY_MAP_SHRINK_CAP
                && set.len().saturating_mul(4) < *peer_peak
            {
                let target = set.len().saturating_mul(2);
                set.shrink_to(target);
                *peer_peak = target;
            }
        }
        self.maybe_shrink();
        Some(removed)
    }

    fn take_for_peer(&mut self, peer: NodeId) -> Vec<Arc<ProxyControlBlock>> {
        let Some((actor_ids, _)) = self.by_peer.remove(&peer) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(actor_ids.len());
        for actor_id in actor_ids {
            if let Some(pcb) = self.by_addr.remove(&ActorAddr::new(peer, actor_id)) {
                out.push(pcb);
            }
        }
        self.maybe_shrink();
        out
    }

    /// Removes and returns all proxies belonging to `peer` matching `pred`
    /// while keeping non-matching proxies indexed in place (`S2-6`, `W2R6-B6`).
    fn take_for_peer_if(
        &mut self,
        peer: NodeId,
        mut pred: impl FnMut(&Arc<ProxyControlBlock>) -> bool,
    ) -> Vec<Arc<ProxyControlBlock>> {
        let Some((set, peer_peak)) = self.by_peer.get_mut(&peer) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        set.retain(|&actor_id| {
            let addr = ActorAddr::new(peer, actor_id);
            if let Some(pcb) = self.by_addr.get(&addr) {
                if pred(pcb) {
                    if let Some(removed) = self.by_addr.remove(&addr) {
                        out.push(removed);
                    }
                    false
                } else {
                    true
                }
            } else {
                false
            }
        });
        if set.is_empty() {
            self.by_peer.remove(&peer);
        } else if *peer_peak > SPARSE_PROXY_MAP_SHRINK_CAP
            && set.len().saturating_mul(4) < *peer_peak
        {
            let target = set.len().saturating_mul(2);
            set.shrink_to(target);
            *peer_peak = target;
        }
        if !out.is_empty() {
            self.maybe_shrink();
        }
        out
    }

    fn collect_for_peer(&self, peer: NodeId) -> Vec<Arc<ProxyControlBlock>> {
        let Some((actor_ids, _)) = self.by_peer.get(&peer) else {
            return Vec::new();
        };
        actor_ids
            .iter()
            .filter_map(|&actor_id| self.by_addr.get(&ActorAddr::new(peer, actor_id)).cloned())
            .collect()
    }

    fn drain_all(&mut self) -> Vec<Arc<ProxyControlBlock>> {
        self.by_peer.clear();
        let out = self.by_addr.drain().map(|(_, p)| p).collect();
        self.maybe_shrink();
        out
    }
}

/// Node-wide registry deduplicating remote actor proxies by [`ActorAddr`]
/// (SPEC §10.2).
pub(crate) struct ProxyRegistry {
    next_proxy_gen: AtomicU64,
    /// Monotonic client-side sequence stamped on emitted `ProxyWatch`/`ProxyUnwatch`
    /// frames (`W2R9-B4`) so routed and direct subscriptions stay strictly monotonic
    /// across any hop's same-session dedup or TLS upgrade.
    next_watch_seq: AtomicU64,
    proxies: Mutex<ProxyTable>,
    /// Count of in-flight deferred `ProxyUnwatch` frames awaiting wire dispatch
    /// outside `self.proxies` (`GLM-BUG-19`; `0` in steady state).
    pending_deferred_unwatches: AtomicUsize,
    /// Count of in-flight deferred `ProxyWatch` frames awaiting wire dispatch
    /// outside `self.proxies` (`W2R2-B7`; `0` in steady state), ensuring direct
    /// `ProxyUnwatch` never overtakes a deferred `ProxyWatch`.
    pending_deferred_watches: AtomicUsize,
    /// Top-level mutex serializing deferred `ProxyUnwatch`/`ProxyWatch` wire
    /// ordering outside `self.proxies` and `RemoteManager::peers` (`GLM-BUG-19`).
    deferred_watch_order: Mutex<()>,
    /// Per-target-node shared pre-connect queue accounting `(frames, bytes)` and
    /// shared waiter slot enforcing SPEC §13 (4,096 frames / 64 MiB shared
    /// across all proxies to a node).
    connecting_quotas: Mutex<ConnectingQuotasTable>,
}

impl ProxyRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_proxy_gen: AtomicU64::new(1),
            next_watch_seq: AtomicU64::new(1),
            proxies: Mutex::new(ProxyTable::default()),
            pending_deferred_unwatches: AtomicUsize::new(0),
            pending_deferred_watches: AtomicUsize::new(0),
            deferred_watch_order: Mutex::new(()),
            connecting_quotas: Mutex::new(ConnectingQuotasTable::default()),
        }
    }

    #[inline]
    fn next_watch_seq(&self) -> u64 {
        self.next_watch_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the number of currently tracked active remote proxies.
    #[inline]
    pub(crate) fn active_proxy_count(&self) -> usize {
        self.proxies.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    fn connecting_space_slot(&self, peer: NodeId) -> ConnectingSpaceSlotGuard<'_> {
        let slot = {
            let mut quotas = self
                .connecting_quotas
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let slot = {
                let entry = quotas
                    .map
                    .entry(peer)
                    .or_insert_with(|| ConnectingNodeQuota {
                        frames: 0,
                        bytes: 0,
                        waiters: 0,
                        space: Arc::new(SpaceWaiterSlot::new()),
                    });
                entry.waiters += 1;
                Arc::clone(&entry.space)
            };
            quotas.record_len();
            slot
        };
        ConnectingSpaceSlotGuard {
            registry: self,
            peer,
            slot,
        }
    }

    fn notify_connecting_space(&self, peer: NodeId) {
        let slot = {
            let mut quotas = self
                .connecting_quotas
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let slot = quotas.map.get(&peer).map(|e| Arc::clone(&e.space));
            if let Some(entry) = quotas.map.get(&peer)
                && entry.frames == 0
                && entry.bytes == 0
                && entry.waiters == 0
            {
                quotas.map.remove(&peer);
                quotas.maybe_shrink();
            }
            slot
        };
        if let Some(space) = slot {
            space.notify_released(usize::MAX);
        }
    }

    fn try_reserve_connecting_quota(
        &self,
        peer: NodeId,
        byte_len: usize,
        max_frames: usize,
        max_bytes: usize,
    ) -> bool {
        if max_frames == 0 || byte_len > max_bytes {
            return false;
        }
        let mut quotas = self
            .connecting_quotas
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = quotas.map.get_mut(&peer) {
            if entry.frames >= max_frames || entry.bytes.saturating_add(byte_len) > max_bytes {
                return false;
            }
            entry.frames += 1;
            entry.bytes += byte_len;
            return true;
        }
        quotas.map.insert(
            peer,
            ConnectingNodeQuota {
                frames: 1,
                bytes: byte_len,
                waiters: 0,
                space: Arc::new(SpaceWaiterSlot::new()),
            },
        );
        quotas.record_len();
        true
    }

    fn release_connecting_quota(&self, peer: NodeId, frames: usize, bytes: usize) {
        if frames == 0 && bytes == 0 {
            return;
        }
        let wake_slot = {
            let mut quotas = self
                .connecting_quotas
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(entry) = quotas.map.get_mut(&peer) {
                entry.frames = entry.frames.saturating_sub(frames);
                entry.bytes = entry.bytes.saturating_sub(bytes);
                let slot = Arc::clone(&entry.space);
                if entry.frames == 0 && entry.bytes == 0 && entry.waiters == 0 {
                    quotas.map.remove(&peer);
                    quotas.maybe_shrink();
                }
                Some(slot)
            } else {
                None
            }
        };
        if let Some(space) = wake_slot {
            space.notify_released(usize::MAX);
        }
    }

    /// Gets or creates a `Ready` proxy for `wire` bound to live connection `conn`.
    ///
    /// - Reuses the identical `ProxyControlBlock` (and skips duplicate
    ///   `ProxyWatch`) when an active proxy already exists for `(wire.addr, wire.export_gen)`.
    /// - Validates `P::PROTOCOL_ID` (`ProtocolMismatch` on mismatch).
    /// - Sends ONE `ProxyWatch` control frame when creating a new proxy.
    pub(crate) fn get_or_create_ready_proxy<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        mut conn: Arc<ConnectionHandle>,
        encode_fn: ProtocolEncodeFn<P>,
    ) -> Result<ActorRef<P>, ActorError> {
        if wire.protocol_id != P::PROTOCOL_ID {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "proxy {} protocol id {} != expected {} ({})",
                    wire.addr,
                    wire.protocol_id,
                    P::PROTOCOL_ID,
                    P::WIRE_NAME
                ),
            ));
        }

        let wire_addr = wire.addr;
        let wire_export_gen = wire.export_gen;

        let make_closed_ref =
            |wire_ref: WireActorRef, peer_nonce: InstanceNonce, sid: Option<u64>| {
                let closed =
                    self.allocate_closed_pcb::<P>(sys, wire_ref, ExitReason::RemoteLinkUnreachable);
                let _ = closed.bound_session.set((peer_nonce, sid));
                ActorRef::from_remote(RemoteProxyRef::from_owned_ref(closed, encode_fn))
            };

        struct ReadyProxyMutation<'a> {
            pcb: Arc<ProxyControlBlock>,
            evicted: Option<(Arc<ProxyControlBlock>, SealedProxyTermination)>,
            replaced_prev: Option<Arc<ProxyControlBlock>>,
            is_stale_closed: bool,
            needs_promote: bool,
            deferred_watch: Option<DeferredControl<'a>>,
            effective_conn: Arc<ConnectionHandle>,
        }

        // Shared locked table mutation (called either inside `peers.read()` for
        // session-tagged production handles or directly for standalone unit-test
        // handles without a `RemoteManager::peers` entry). Never drops evicted
        // `ProxyControlBlock`s, callbacks, or `ConnectionHandle`s while holding
        // locks (`W2R7-B2`, `W2R7-B6`, `W2R10-B1`).
        let mutate_proxies_locked = |active_conn: &Arc<ConnectionHandle>,
                                     wire_arg: WireActorRef|
         -> Result<ReadyProxyMutation<'_>, ActorError> {
            let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
            // Re-check closure inside `self.proxies` for standalone handles so a
            // racing close can NEVER evict a live newer proxy or publish dead state.
            if active_conn.is_closed() {
                let closed =
                    self.allocate_closed_pcb::<P>(sys, wire_arg, ExitReason::RemoteLinkUnreachable);
                let _ = closed
                    .bound_session
                    .set((active_conn.peer_nonce(), active_conn.session_id()));
                return Ok(ReadyProxyMutation {
                    pcb: closed,
                    evicted: None,
                    replaced_prev: None,
                    is_stale_closed: true,
                    needs_promote: false,
                    deferred_watch: None,
                    effective_conn: Arc::clone(active_conn),
                });
            }
            let (
                pcb,
                send_watch,
                evicted,
                replaced_prev,
                stale_closed,
                needs_promote,
                existing_deferred,
            ) = if let Some(existing) = map.get(&wire_addr) {
                let mut st = existing.state.lock().unwrap_or_else(|p| p.into_inner());
                let alive = !matches!(st.conn, ProxyConnState::Closed(_)) && !st.unwatch_sent;
                if alive {
                    let same_incarnation = existing.bound_peer_session().is_none_or(|(n, sid)| {
                        n == active_conn.peer_nonce()
                            && sid.is_none_or(|s| active_conn.session_id().is_none_or(|cs| s == cs))
                    });
                    if !same_incarnation {
                        // Peer restarted under the same NodeId with a new
                        // InstanceNonce or reconnected after disconnect (`R2-BUG-02`,
                        // `W2R6-B4`, `W2R7-B6`): atomically seal `old` inside
                        // `self.proxies -> existing.state` before evicting!
                        let old = Arc::clone(existing);
                        let sealed = existing.seal_closed_locked(
                            &mut st,
                            ExitReason::RemoteLinkUnreachable,
                            ProxyCloseKind::TransportOrLocal,
                        );
                        drop(st);
                        let fresh =
                            self.allocate_ready_pcb::<P>(sys, wire_arg, Arc::clone(active_conn));
                        let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                        (
                            fresh,
                            true,
                            sealed.map(|s| (old, s)),
                            replaced_prev,
                            false,
                            false,
                            None,
                        )
                    } else {
                        let gen_delta = wire_export_gen
                            .as_u32()
                            .wrapping_sub(existing.export_gen.as_u32())
                            as i32;
                        if gen_delta == 0 {
                            if existing.protocol_id != P::PROTOCOL_ID
                                || existing.protocol_version != P::PROTOCOL_VERSION
                                || existing.codec_id != P::CODEC_ID
                            {
                                return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                            }
                            let should_promote = match &st.conn {
                                ProxyConnState::Connecting { .. } | ProxyConnState::Routed => true,
                                ProxyConnState::Ready(old_conn) => {
                                    old_conn.peer_nonce() == active_conn.peer_nonce()
                                        && old_conn.session_id() == active_conn.session_id()
                                        && active_conn.install_seq() > old_conn.install_seq()
                                }
                                ProxyConnState::Closed(_) => false,
                            };
                            existing.strong_refs.fetch_add(1, Ordering::Relaxed);
                            let deferred = existing.ensure_watch_sent_locked(self, &mut st);
                            (
                                Arc::clone(existing),
                                false,
                                None,
                                None,
                                false,
                                should_promote,
                                deferred,
                            )
                        } else if gen_delta < 0 {
                            // Stale WireActorRef from an earlier ExportGeneration MUST
                            // NOT evict the live newer proxy; return a standalone closed ref.
                            drop(st);
                            let closed = self.allocate_closed_pcb::<P>(
                                sys,
                                wire_arg,
                                ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                            );
                            (closed, false, None, None, true, false, None)
                        } else {
                            // Newer ExportGeneration supersedes the older live proxy:
                            // atomically seal `old` inside locks (`W2R7-B6`).
                            let old = Arc::clone(existing);
                            let sealed = existing.seal_closed_locked(
                                &mut st,
                                ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                                ProxyCloseKind::Unpublished,
                            );
                            drop(st);
                            let fresh = self.allocate_ready_pcb::<P>(
                                sys,
                                wire_arg,
                                Arc::clone(active_conn),
                            );
                            let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                            (
                                fresh,
                                true,
                                sealed.map(|s| (old, s)),
                                replaced_prev,
                                false,
                                false,
                                None,
                            )
                        }
                    }
                } else {
                    drop(st);
                    let fresh =
                        self.allocate_ready_pcb::<P>(sys, wire_arg, Arc::clone(active_conn));
                    let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                    (fresh, true, None, replaced_prev, false, false, None)
                }
            } else {
                let fresh = self.allocate_ready_pcb::<P>(sys, wire_arg, Arc::clone(active_conn));
                let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                (fresh, true, None, replaced_prev, false, false, None)
            };

            // Enqueue `ProxyWatch` onto lock-free `active_conn` WHILE holding `self.proxies`
            // so a racing `maybe_unwatch_and_gc` + fresh lookup can NEVER invert
            // `ProxyUnwatch` / `ProxyWatch` order on the wire!
            // If `active_conn` is already retired, defer fallback routing through
            // `RemoteManager::peers` until AFTER locks are dropped (`V02-H08`).
            let mut deferred_watch = existing_deferred;
            if send_watch && !active_conn.is_closed() {
                let frame = WireFrame::ProxyWatch {
                    target: wire_addr.actor_id,
                    export_gen: wire_export_gen,
                    watch_seq: Some(self.next_watch_seq()),
                };
                if self.pending_deferred_unwatches.load(Ordering::SeqCst) > 0
                    || (active_conn.send_control_frame(&frame).is_err()
                        && active_conn.is_writes_retired())
                {
                    deferred_watch = Some(DeferredControl::watch(
                        self,
                        Some((active_conn.peer_nonce(), active_conn.session_id())),
                        wire_addr.actor_id,
                        wire_export_gen,
                    ));
                }
            }
            Ok(ReadyProxyMutation {
                pcb,
                evicted,
                replaced_prev,
                is_stale_closed: stale_closed,
                needs_promote,
                deferred_watch,
                effective_conn: Arc::clone(active_conn),
            })
        };

        let ReadyProxyMutation {
            pcb,
            evicted,
            replaced_prev,
            is_stale_closed,
            needs_promote,
            deferred_watch,
            effective_conn,
        } = if let Some(sid) = conn.session_id() {
            // `W2R7-B2`: Validate `(peer_nonce, sid)` under canonical lock order
            // `peers.read() -> proxies -> pcb.state` so a stale/closed handle
            // from a prior session can NEVER evict a healthy newer-session proxy
            // or expose an unsealed dead proxy in `self.proxies`!
            let mut wire_slot = Some(wire);
            let locked = sys.remote_manager().with_live_peer_session_locked(
                wire_addr.node_id,
                conn.peer_nonce(),
                sid,
                |active_conn| {
                    mutate_proxies_locked(
                        active_conn,
                        wire_slot.take().expect("wire_slot consumed once"),
                    )
                },
            );
            match locked {
                Some(res) => res?,
                None => {
                    return Ok(make_closed_ref(
                        wire_slot.take().expect("wire_slot untouched on None"),
                        conn.peer_nonce(),
                        Some(sid),
                    ));
                }
            }
        } else {
            // Standalone test handle (`session_id == None`): upgrade onto any
            // live same-incarnation connection if retired/disabled; otherwise
            // refuse to pollute `self.proxies` with an already-disabled socket.
            if conn.is_writes_disabled() {
                if let Some(winner) = sys
                    .remote_manager()
                    .get_connection_for_session(wire_addr.node_id, conn.peer_nonce(), None)
                    .filter(|w| !w.is_writes_disabled())
                {
                    conn = winner;
                } else {
                    return Ok(make_closed_ref(wire, conn.peer_nonce(), None));
                }
            }
            mutate_proxies_locked(&conn, wire)?
        };

        drop(replaced_prev);
        let _ = pcb.dispatch_deferred_watch_or_terminate(deferred_watch);

        if let Some((old, sealed)) = evicted {
            // `old` was already removed from `self.proxies` and atomically sealed
            // under lock (`W2R7-B6`), so `remove_from_registry = false`.
            old.finish_termination(sealed, false);
        }

        if needs_promote {
            self.promote_connecting_for_peer(wire_addr.node_id, Arc::clone(&effective_conn));
        }

        // If same-incarnation connection dedup installed a winning replacement
        // socket while we were constructing `pcb` from `effective_conn`, promote
        // `pcb` monotonically onto the surviving winner before checking
        // `is_writes_disabled` so a brand-new proxy for a live peer is never
        // stuck on a retired socket or spuriously killed (`G17-BUG-08`, `W2R2-B3`).
        if !is_stale_closed
            && let Some(winner) = sys.remote_manager().get_connection_for_session(
                wire_addr.node_id,
                effective_conn.peer_nonce(),
                effective_conn.session_id(),
            )
            && winner.attempt_id() != effective_conn.attempt_id()
            && !winner.is_writes_disabled()
        {
            self.promote_connecting_for_peer(wire_addr.node_id, winner);
        }

        // `W2R2-B3` & `W2R6-B6`: Re-check same-session winner after observing
        // `effective_conn.is_writes_disabled()` and use atomic
        // `terminate_if_ready_attempt` so a concurrently promoted `Ready(winner)`
        // proxy is NEVER spuriously killed!
        if !is_stale_closed && effective_conn.is_writes_disabled() {
            if let Some(winner) = sys
                .remote_manager()
                .get_connection_for_session(
                    wire_addr.node_id,
                    effective_conn.peer_nonce(),
                    effective_conn.session_id(),
                )
                .filter(|w| {
                    w.attempt_id() != effective_conn.attempt_id() && !w.is_writes_disabled()
                })
            {
                self.promote_connecting_for_peer(wire_addr.node_id, winner);
            } else {
                pcb.terminate_if_ready_attempt(
                    effective_conn.attempt_id(),
                    ExitReason::RemoteLinkUnreachable,
                );
            }
        }

        Ok(ActorRef::from_remote(RemoteProxyRef::from_owned_ref(
            pcb, encode_fn,
        )))
    }

    #[cfg(test)]
    pub(crate) fn allocate_remote_death_with_bound_nonce_for_test<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        bound_nonce: Option<InstanceNonce>,
        reason: ExitReason,
    ) -> Arc<ProxyControlBlock> {
        let pcb = self.allocate_closed_pcb::<P>(sys, wire, reason);
        if let Some(n) = bound_nonce {
            let _ = pcb.bound_session.set((n, None));
        }
        let seq = sys.remote_manager().link_sessions().next_lifecycle_seq();
        {
            let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
            st.close_kind = ProxyCloseKind::RemoteDeath;
            st.closed_seq = seq;
        }
        pcb
    }

    #[cfg(test)]
    pub(crate) fn allocate_closed_with_bound_nonce_for_test<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        bound_nonce: InstanceNonce,
    ) -> Arc<ProxyControlBlock> {
        let pcb = self.allocate_closed_pcb::<P>(sys, wire, ExitReason::RemoteLinkUnreachable);
        let _ = pcb.bound_session.set((bound_nonce, None));
        pcb
    }

    /// Gets or creates a **`Routed`-state** proxy (`S59`) when `wire.addr.node_id`
    /// is reachable via an explicit multi-hop static route (`allow_indirect_routing = true`)
    /// without opening a direct TCP/TLS connection to `wire.endpoint`.
    pub(crate) fn get_or_create_routed_proxy<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        encode_fn: ProtocolEncodeFn<P>,
    ) -> Result<ActorRef<P>, ActorError> {
        if wire.protocol_id != P::PROTOCOL_ID {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "proxy {} protocol id {} != expected {} ({})",
                    wire.addr,
                    wire.protocol_id,
                    P::PROTOCOL_ID,
                    P::WIRE_NAME
                ),
            ));
        }
        let wire_addr = wire.addr;
        let wire_export_gen = wire.export_gen;
        let mut wire_slot = Some(wire);
        // `W2R7-B5` & `W2R7-B6`: Validate direct/indirect hop atomically under
        // canonical lock order `peers.read() -> static_routes.read() -> proxies -> pcb.state`
        // so a removed/dead route NEVER inserts a doomed `Routed` proxy that
        // could hijack a concurrent direct lazy dial, and any evicted `old`
        // proxy is sealed atomically inside the lock.
        let locked =
            sys.remote_manager()
                .with_live_routed_hop_locked(sys, wire_addr.node_id, || {
                    let wire_arg = wire_slot.take().expect("wire_slot consumed once");
                    let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
                    let (
                        pcb,
                        send_watch,
                        evicted,
                        replaced_prev,
                        deferred_existing,
                        needs_promote_routed,
                        is_stale_closed,
                    ) = if let Some(existing) = map.get(&wire_addr) {
                        let mut st = existing.state.lock().unwrap_or_else(|p| p.into_inner());
                        let alive =
                            !matches!(st.conn, ProxyConnState::Closed(_)) && !st.unwatch_sent;
                        if alive {
                            let gen_delta = wire_export_gen
                                .as_u32()
                                .wrapping_sub(existing.export_gen.as_u32())
                                as i32;
                            if gen_delta == 0 {
                                if existing.protocol_id != P::PROTOCOL_ID
                                    || existing.protocol_version != P::PROTOCOL_VERSION
                                    || existing.codec_id != P::CODEC_ID
                                {
                                    return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                                }
                                let is_connecting =
                                    matches!(st.conn, ProxyConnState::Connecting { .. });
                                existing.strong_refs.fetch_add(1, Ordering::Relaxed);
                                let deferred = existing.ensure_watch_sent_locked(self, &mut st);
                                (
                                    Arc::clone(existing),
                                    false,
                                    None,
                                    None,
                                    deferred,
                                    is_connecting,
                                    false,
                                )
                            } else if gen_delta < 0 {
                                drop(st);
                                let closed = self.allocate_closed_pcb::<P>(
                                    sys,
                                    wire_arg,
                                    ExitReason::Failed(ActorError::new(
                                        ErrorCode::ActorUnpublished,
                                    )),
                                );
                                (closed, false, None, None, None, false, true)
                            } else {
                                let old = Arc::clone(existing);
                                let sealed = existing.seal_closed_locked(
                                    &mut st,
                                    ExitReason::Failed(ActorError::new(
                                        ErrorCode::ActorUnpublished,
                                    )),
                                    ProxyCloseKind::Unpublished,
                                );
                                drop(st);
                                let fresh = self.allocate_routed_pcb::<P>(sys, wire_arg);
                                let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                                (
                                    fresh,
                                    true,
                                    sealed.map(|s| (old, s)),
                                    replaced_prev,
                                    None,
                                    false,
                                    false,
                                )
                            }
                        } else {
                            drop(st);
                            let fresh = self.allocate_routed_pcb::<P>(sys, wire_arg);
                            let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                            (fresh, true, None, replaced_prev, None, false, false)
                        }
                    } else {
                        let fresh = self.allocate_routed_pcb::<P>(sys, wire_arg);
                        let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                        (fresh, true, None, replaced_prev, None, false, false)
                    };
                    // `W2R2-B7` & `W2R3-B9`: Arm RAII `DeferredControl::watch` BEFORE
                    // releasing `self.proxies` so a racing `maybe_unwatch_and_gc`
                    // serializes `ProxyUnwatch` behind it and unwinding cannot leak.
                    let deferred_new = send_watch.then(|| {
                        DeferredControl::watch(self, None, wire_addr.actor_id, wire_export_gen)
                    });
                    Ok((
                        pcb,
                        deferred_new,
                        evicted,
                        replaced_prev,
                        deferred_existing,
                        needs_promote_routed,
                        is_stale_closed,
                    ))
                });
        let (
            pcb,
            deferred_new,
            evicted,
            replaced_prev,
            deferred_existing,
            needs_promote_routed,
            is_stale_closed,
        ) = match locked {
            crate::remote::manager::RoutedHopLocked::Direct(direct_conn) => {
                return self.get_or_create_ready_proxy(
                    sys,
                    wire_slot.take().expect("wire_slot untouched on Direct"),
                    direct_conn,
                    encode_fn,
                );
            }
            crate::remote::manager::RoutedHopLocked::NoRoute => {
                let closed = self.allocate_closed_pcb::<P>(
                    sys,
                    wire_slot.take().expect("wire_slot untouched on NoRoute"),
                    ExitReason::Failed(ActorError::new(ErrorCode::NoRouteToReceivingNode)),
                );
                return Ok(ActorRef::from_remote(RemoteProxyRef::from_owned_ref(
                    closed, encode_fn,
                )));
            }
            crate::remote::manager::RoutedHopLocked::Routed(res) => res?,
        };

        drop(replaced_prev);
        let existing_watch_ok = pcb.dispatch_deferred_watch_or_terminate(deferred_existing);
        let new_watch_ok = pcb.dispatch_deferred_watch_or_terminate(deferred_new);
        if let Some((old, sealed)) = evicted {
            old.finish_termination(sealed, false);
        }
        // `W2R2-B7` & `W2R6-B6`: `dispatch_deferred_watch_or_terminate` already
        // atomically terminated `pcb` if it remained `Routed` on watch failure.
        if !is_stale_closed && (!existing_watch_ok || !new_watch_ok) {
            return Ok(ActorRef::from_remote(RemoteProxyRef::from_owned_ref(
                pcb, encode_fn,
            )));
        }
        // `W2-B16`: If an existing `Connecting` proxy was reused while a static
        // route became available, promote `Connecting -> Routed` so buffered
        // frames flush over the route instead of stranding!
        if needs_promote_routed {
            self.promote_connecting_to_routed_for_peer(sys, wire_addr.node_id);
        }

        // `W2-B4`, `W2R2-B9`, `W2R6-B6`: Post-insert atomic hop re-check using
        // `terminate_if_routed` so a concurrently promoted `Ready` proxy is
        // NEVER killed by a stale `None` observation!
        if !is_stale_closed {
            let still_routed = matches!(
                pcb.state.lock().unwrap_or_else(|p| p.into_inner()).conn,
                ProxyConnState::Routed
            );
            if still_routed {
                match sys
                    .remote_manager()
                    .resolve_direct_or_indirect_hop(sys, wire_addr.node_id)
                {
                    Some(crate::remote::manager::HopTarget::Direct(direct_conn)) => {
                        self.promote_connecting_for_peer(wire_addr.node_id, direct_conn);
                    }
                    Some(crate::remote::manager::HopTarget::Indirect(_)) => {}
                    None => {
                        pcb.terminate_if_routed(ExitReason::Failed(ActorError::new(
                            ErrorCode::NoRouteToReceivingNode,
                        )));
                    }
                }
            }
        }

        Ok(ActorRef::from_remote(RemoteProxyRef::from_owned_ref(
            pcb, encode_fn,
        )))
    }

    fn allocate_routed_pcb<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
    ) -> Arc<ProxyControlBlock> {
        let proxy_gen = self.next_proxy_gen.fetch_add(1, Ordering::Relaxed);
        Arc::new_cyclic(|self_weak| {
            let weak_token: Weak<dyn ProxyToken> = self_weak.clone();
            ProxyControlBlock {
                addr: wire.addr,
                protocol_id: P::PROTOCOL_ID,
                protocol_version: P::PROTOCOL_VERSION,
                codec_id: P::CODEC_ID,
                export_gen: wire.export_gen,
                endpoint: wire.endpoint,
                advertised_host: wire.advertised_host,
                proxy_gen,
                system: sys.internal_view(),
                self_weak: self_weak.clone(),
                weak_anchor: Arc::new(ProxyWeakAnchor {
                    addr: wire.addr,
                    token: weak_token,
                }),
                strong_refs: CachePadded::new(AtomicUsize::new(1)),
                closed_fast: AtomicBool::new(false),
                is_routed_fast: AtomicBool::new(true),
                bound_session: OnceLock::new(),
                ready_conn: CachePadded::new(RwLock::new(None)),
                state: Mutex::new(ProxyState {
                    conn: ProxyConnState::Routed,
                    watch_sent: true,
                    unwatch_sent: false,
                    close_kind: ProxyCloseKind::TransportOrLocal,
                    closed_seq: 0,
                    monitors: HashMap::new(),
                    links: HashMap::new(),
                    peak_monitors: 0,
                    peak_links: 0,
                    on_terminate: ProxyTerminateStorage::default(),
                }),
            }
        })
    }

    /// Promotes any `Connecting` proxies targeting `peer` to `Routed` when an
    /// active static indirect route becomes available (e.g., via `add_route` or
    /// `get_or_create_routed_proxy`), flushing all buffered controls and business
    /// frames strictly BEFORE exposing `ProxyConnState::Routed` or waking parked
    /// `Connecting` senders (`W2-B16`, `W2R2-B2`, `W2R2-B9`, `W2R3-B11`).
    pub(crate) fn promote_connecting_to_routed_for_peer(&self, sys: &ActorSystem, peer: NodeId) {
        if !sys.config().allow_indirect_routing {
            return;
        }
        let mgr = sys.remote_manager();
        let origin_node = sys.node_id();
        let hop_ttl = sys.config().max_route_hops;
        let max_frame_size = sys
            .config()
            .max_frame_size
            .min(crate::constants::HARD_MAX_FRAME_SIZE);

        let wrap_control_for_routed = |frame: &WireFrame| -> Result<OutboundFrame, ActorError> {
            let mut inner_buf = BytesMut::with_capacity(64);
            let mut enc = EncodeCtx::new(sys).with_max_frame_bytes(max_frame_size);
            frame.encode_into(&mut inner_buf, &mut enc)?;
            let inner_bytes = inner_buf.freeze();
            let (_kind, _prio, outer_hdr, body_slice) = WireFrame::split_encoded_for_routed(
                origin_node,
                peer,
                hop_ttl,
                inner_bytes,
                max_frame_size,
            )
            .map_err(|(e, _)| e)?;
            Ok(OutboundFrame::Routed {
                header: outer_hdr,
                payload: body_slice,
            })
        };

        // `W2R3-B11`: Iterative retry loop (never recurses on the stack under
        // pathological relay churn).
        let mut last_attempt_id: Option<u64> = None;
        loop {
            let relay_conn = match mgr.resolve_direct_or_indirect_hop(sys, peer) {
                Some(crate::remote::manager::HopTarget::Direct(direct_conn)) => {
                    // `W2R2-B9`: Direct connection is already live — promote directly
                    // into `Ready(direct_conn)` instead of stranding in `Routed`!
                    self.promote_connecting_for_peer(peer, direct_conn);
                    return;
                }
                Some(crate::remote::manager::HopTarget::Indirect(c)) => c,
                None => return,
            };
            if relay_conn.is_writes_disabled() || last_attempt_id == Some(relay_conn.attempt_id()) {
                return;
            }
            last_attempt_id = Some(relay_conn.attempt_id());

            let candidates: Vec<Arc<ProxyControlBlock>> = {
                let map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
                map.collect_for_peer(peer)
            };

            let mut need_retry_hop = false;
            let mut promoted_for_recheck: Vec<Arc<ProxyControlBlock>> = Vec::new();
            for pcb in candidates {
                let mut bounced_requests: Vec<(
                    Option<ActorId>,
                    MessageId,
                    Priority,
                    RequestError,
                )> = Vec::new();
                let mut released_quota: Option<(usize, usize)> = None;
                let mut wake_connecting = false;
                let mut check_gc = false;
                let mut touched = false;
                let mut aborted_relay = false;

                {
                    // `W2R2-B2` & `W2R4-B1`: Serialize routed `ProxyWatch`
                    // strictly after any concurrent deferred `ProxyUnwatch`
                    // (`deferred_watch_order -> pcb.state`), re-checking with
                    // `SeqCst` AFTER acquiring `pcb.state` to close the TOCTOU
                    // gap against an evicted old proxy emitting `ProxyUnwatch`.
                    let mut _watch_order =
                        (self.pending_deferred_unwatches.load(Ordering::SeqCst) > 0).then(|| {
                            self.deferred_watch_order
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                        });
                    let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    if _watch_order.is_none()
                        && self.pending_deferred_unwatches.load(Ordering::SeqCst) > 0
                    {
                        drop(st);
                        _watch_order = Some(
                            self.deferred_watch_order
                                .lock()
                                .unwrap_or_else(|p| p.into_inner()),
                        );
                        st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    }
                    if relay_conn.is_writes_disabled() {
                        aborted_relay = true;
                    } else if matches!(st.conn, ProxyConnState::Connecting { .. }) {
                        // `W2R5-B3`: Never migrate a partially-flushed `Connecting`
                        // proxy that was already pinned to a direct peer incarnation
                        // onto an indirect relay!
                        if pcb.bound_peer_nonce().is_some() {
                            continue;
                        }
                        touched = true;
                        let is_referenced = pcb.strong_refs.load(Ordering::Acquire) > 0
                            || !st.monitors.is_empty()
                            || !st.links.is_empty();
                        // `W2R6-B9` & `W2R11-B1`: Always (re-)emit `ProxyWatch` when
                        // referenced OR already marked `watch_sent` (so an unreferenced
                        // proxy concurrently revived `0 -> 1` before GC cannot end up
                        // live on the new relay with `watch_sent == true` and no server
                        // watcher).
                        let send_watch = (is_referenced || st.watch_sent) && !st.unwatch_sent;
                        let ProxyConnState::Connecting {
                            ref mut queued,
                            ref mut queued_bytes,
                            ref mut pending_controls,
                            ref mut pending_kill,
                        } = st.conn
                        else {
                            unreachable!();
                        };

                        // Flush `ProxyWatch`, `pending_controls`, `pending_kill`, and
                        // pre-connect `queued` frames strictly WHILE HOLDING `pcb.state`
                        // onto lock-free `relay_conn` BEFORE transitioning to `Routed`
                        // or waking parked `Connecting` senders (`W2R2-B2`, `W2R3-B11`)!
                        let mut watch_flushed = !send_watch;
                        let mut relay_disabled_mid_flush = false;

                        if send_watch {
                            let watch_frame = WireFrame::ProxyWatch {
                                target: pcb.addr().actor_id,
                                export_gen: pcb.export_gen(),
                                watch_seq: Some(self.next_watch_seq()),
                            };
                            match wrap_control_for_routed(&watch_frame) {
                                Ok(outbound) => {
                                    if relay_conn.send_control_outbound_or_return(outbound).is_ok()
                                    {
                                        watch_flushed = true;
                                    } else {
                                        relay_disabled_mid_flush = true;
                                    }
                                }
                                Err(_) => {
                                    relay_disabled_mid_flush = true;
                                }
                            }
                        }

                        if !relay_disabled_mid_flush {
                            let controls = std::mem::take(pending_controls);
                            let mut iter = controls.into_iter();
                            while let Some(ctrl) = iter.next() {
                                match wrap_control_for_routed(&ctrl) {
                                    Ok(outbound) => {
                                        if relay_conn
                                            .send_control_outbound_or_return(outbound)
                                            .is_err()
                                            && relay_conn.is_writes_disabled()
                                        {
                                            pending_controls.push(ctrl);
                                            pending_controls.extend(iter);
                                            relay_disabled_mid_flush = true;
                                            break;
                                        }
                                    }
                                    Err(_) => {
                                        // `W2R5-B6`: Retry oversized queued `LinkExited` with its
                                        // diagnostic text stripped so remote link edges never leak!
                                        if let WireFrame::LinkExited {
                                            source_actor,
                                            target_actor,
                                            ref reason,
                                            export_gen,
                                            link_seq,
                                        } = ctrl
                                            && let Some(stripped) = reason.stripped_diagnostic()
                                        {
                                            let compact = WireFrame::LinkExited {
                                                source_actor,
                                                target_actor,
                                                reason: stripped,
                                                export_gen,
                                                link_seq,
                                            };
                                            if let Ok(outbound) = wrap_control_for_routed(&compact)
                                                && relay_conn
                                                    .send_control_outbound_or_return(outbound)
                                                    .is_err()
                                                && relay_conn.is_writes_disabled()
                                            {
                                                pending_controls.push(compact);
                                                pending_controls.extend(iter);
                                                relay_disabled_mid_flush = true;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }

                        if !relay_disabled_mid_flush && *pending_kill {
                            let kill_frame = WireFrame::KillActor {
                                target_exported: pcb.addr().actor_id,
                                export_gen: pcb.export_gen(),
                            };
                            if let Ok(outbound) = wrap_control_for_routed(&kill_frame) {
                                if relay_conn.send_control_outbound_or_return(outbound).is_ok() {
                                    *pending_kill = false;
                                } else if relay_conn.is_writes_disabled() {
                                    relay_disabled_mid_flush = true;
                                } else {
                                    *pending_kill = false;
                                }
                            } else {
                                *pending_kill = false;
                            }
                        }

                        let mut flushed_frames = 0usize;
                        let mut flushed_bytes = 0usize;
                        if !relay_disabled_mid_flush {
                            while let Some(item) = queued.pop_front() {
                                let item_len = item.frame.len();
                                let wrapped_res = match item.frame {
                                    OutboundFrame::Contiguous(bytes) => {
                                        let saved_bytes = bytes.clone();
                                        match WireFrame::split_encoded_for_routed(
                                            origin_node,
                                            peer,
                                            hop_ttl,
                                            bytes,
                                            max_frame_size,
                                        ) {
                                            Ok((_kind, _prio, outer_hdr, body_slice)) => Ok((
                                                OutboundFrame::Routed {
                                                    header: outer_hdr,
                                                    payload: body_slice,
                                                },
                                                Some(OutboundFrame::Contiguous(saved_bytes)),
                                            )),
                                            Err((e, _)) => Err(RemoteEncodeError::Codec(e)),
                                        }
                                    }
                                    OutboundFrame::Segmented { header, payload } => {
                                        let saved_hdr = header.clone();
                                        match WireFrame::split_segmented_for_routed(
                                            origin_node,
                                            peer,
                                            hop_ttl,
                                            header,
                                            payload,
                                            max_frame_size,
                                        ) {
                                            Ok((_kind, _prio, routed_hdr, tail)) => Ok((
                                                OutboundFrame::Segmented {
                                                    header: routed_hdr,
                                                    payload: tail,
                                                },
                                                Some(OutboundFrame::Contiguous(saved_hdr)),
                                            )),
                                            Err((e, _h, _t)) => Err(RemoteEncodeError::Codec(e)),
                                        }
                                    }
                                    OutboundFrame::Routed { header, payload } => Ok((
                                        OutboundFrame::Routed {
                                            header,
                                            payload: payload.clone(),
                                        },
                                        Some(OutboundFrame::Routed { header, payload }),
                                    )),
                                };

                                match wrapped_res {
                                    Ok((routed_outbound, saved_orig)) => {
                                        match relay_conn.try_send_business_frame_or_return(
                                            routed_outbound,
                                            item.priority,
                                        ) {
                                            Ok(()) => {
                                                flushed_frames += 1;
                                                flushed_bytes += item_len;
                                            }
                                            Err((SendError::ProxyUnreachable, returned_routed))
                                                if relay_conn.is_writes_disabled() =>
                                            {
                                                // Restore the original unwrapped frame at the front of
                                                // `queued` so FIFO order is 100% preserved across retry!
                                                let restored = match (returned_routed, saved_orig) {
                                                    (
                                                        OutboundFrame::Segmented {
                                                            payload, ..
                                                        },
                                                        Some(OutboundFrame::Contiguous(orig_hdr)),
                                                    ) => OutboundFrame::Segmented {
                                                        header: orig_hdr,
                                                        payload,
                                                    },
                                                    (_, Some(orig)) => orig,
                                                    (fallback, None) => fallback,
                                                };
                                                queued.push_front(QueuedPreConnectFrame {
                                                    priority: item.priority,
                                                    frame: restored,
                                                    request_meta: item.request_meta,
                                                });
                                                relay_disabled_mid_flush = true;
                                                break;
                                            }
                                            Err((err, _)) => {
                                                flushed_frames += 1;
                                                flushed_bytes += item_len;
                                                if let Some((src_actor, msg_id)) = item.request_meta
                                                {
                                                    bounced_requests.push((
                                                        src_actor,
                                                        msg_id,
                                                        item.priority,
                                                        err.into_request_error(),
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                    Err(enc_err) => {
                                        flushed_frames += 1;
                                        flushed_bytes += item_len;
                                        if let Some((src_actor, msg_id)) = item.request_meta {
                                            bounced_requests.push((
                                                src_actor,
                                                msg_id,
                                                item.priority,
                                                enc_err.into_request_error(),
                                            ));
                                        }
                                    }
                                }
                            }
                        }

                        if relay_disabled_mid_flush {
                            *queued_bytes = queued_bytes.saturating_sub(flushed_bytes);
                            if watch_flushed && send_watch {
                                st.watch_sent = true;
                            }
                            if flushed_frames > 0 || flushed_bytes > 0 {
                                released_quota = Some((flushed_frames, flushed_bytes));
                            }
                            aborted_relay = true;
                        } else {
                            let total_bytes = *queued_bytes;
                            if send_watch {
                                st.watch_sent = true;
                            }
                            st.conn = ProxyConnState::Routed;
                            pcb.is_routed_fast.store(true, Ordering::Release);
                            released_quota = Some((flushed_frames, total_bytes));
                            wake_connecting = true;
                            check_gc = !is_referenced;
                        }
                    }
                }

                if let Some((frames, bytes)) = released_quota {
                    self.release_connecting_quota(peer, frames, bytes);
                }
                if wake_connecting {
                    self.notify_connecting_space(peer);
                }

                for (src_actor, msg_id, prio, req_err) in bounced_requests {
                    if let Some(dest) = src_actor {
                        if dest == mgr.delegate_relay_id() {
                            mgr.fail_delegate_relay_one(msg_id, req_err);
                        } else {
                            let _ = sys.endpoint_dir().deliver_response(
                                dest,
                                crate::mailbox::ResponseEnvelope::new(
                                    msg_id,
                                    None,
                                    prio,
                                    Err(req_err),
                                ),
                            );
                        }
                    }
                }

                if aborted_relay {
                    need_retry_hop = true;
                    break;
                }
                if !touched {
                    continue;
                }

                if check_gc {
                    pcb.maybe_unwatch_and_gc();
                    // `W2R6-B7`: If a concurrent lookup/monitor revived `pcb`
                    // right before `maybe_unwatch_and_gc()` locked `pcb.state`,
                    // include it in the post-batch hop re-check!
                    if !pcb.closed_fast.load(Ordering::Acquire) {
                        promoted_for_recheck.push(pcb);
                    }
                } else {
                    promoted_for_recheck.push(pcb);
                }
            }

            // `W2R5-P2` & `W2R6-B6`: Single O(1) post-batch hop check across all
            // promoted proxies using atomic `terminate_if_routed`.
            if !promoted_for_recheck.is_empty() {
                match mgr.resolve_direct_or_indirect_hop(sys, peer) {
                    Some(crate::remote::manager::HopTarget::Direct(direct_conn)) => {
                        self.promote_connecting_for_peer(peer, direct_conn);
                    }
                    Some(crate::remote::manager::HopTarget::Indirect(_)) => {}
                    None => {
                        for pcb in promoted_for_recheck {
                            pcb.terminate_if_routed(ExitReason::Failed(ActorError::new(
                                ErrorCode::NoRouteToReceivingNode,
                            )));
                        }
                    }
                }
            }

            if !need_retry_hop {
                break;
            }
        }
    }

    /// Synchronously gets or creates a **`Connecting`-state** proxy for a
    /// third-node `ActorRef<P>` when no connection to `wire.addr.node_id`
    /// exists yet (SPEC §13 / Q75).
    ///
    /// NEVER blocks the caller or connection reader loop! Returns
    /// `(actor_ref, is_connecting)` so the caller can trigger a coalesced
    /// background dial when `is_connecting == true`.
    pub(crate) fn get_or_create_connecting_proxy<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        encode_fn: ProtocolEncodeFn<P>,
    ) -> Result<(ActorRef<P>, bool), ActorError> {
        if wire.protocol_id != P::PROTOCOL_ID {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "proxy {} protocol id {} != expected {} ({})",
                    wire.addr,
                    wire.protocol_id,
                    P::PROTOCOL_ID,
                    P::WIRE_NAME
                ),
            ));
        }

        let wire_addr = wire.addr;
        let wire_export_gen = wire.export_gen;
        let (pcb, is_connecting, evicted, replaced_prev, deferred_watch) = {
            let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(existing) = map.get(&wire_addr) {
                let mut st = existing.state.lock().unwrap_or_else(|p| p.into_inner());
                let alive = !matches!(st.conn, ProxyConnState::Closed(_)) && !st.unwatch_sent;
                if alive {
                    let gen_delta = wire_export_gen
                        .as_u32()
                        .wrapping_sub(existing.export_gen.as_u32())
                        as i32;
                    if gen_delta == 0 {
                        if existing.protocol_id != P::PROTOCOL_ID
                            || existing.protocol_version != P::PROTOCOL_VERSION
                            || existing.codec_id != P::CODEC_ID
                        {
                            return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                        }
                        let connecting = matches!(st.conn, ProxyConnState::Connecting { .. });
                        existing.strong_refs.fetch_add(1, Ordering::Relaxed);
                        let deferred = existing.ensure_watch_sent_locked(self, &mut st);
                        (Arc::clone(existing), connecting, None, None, deferred)
                    } else if gen_delta < 0 {
                        drop(st);
                        let closed = self.allocate_closed_pcb::<P>(
                            sys,
                            wire,
                            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                        );
                        (closed, false, None, None, None)
                    } else {
                        // `W2R7-B6`: Atomically seal evicted `old` while holding
                        // `self.proxies -> existing.state`.
                        let old = Arc::clone(existing);
                        let sealed = existing.seal_closed_locked(
                            &mut st,
                            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                            ProxyCloseKind::Unpublished,
                        );
                        drop(st);
                        let fresh = self.allocate_connecting_pcb::<P>(sys, wire);
                        let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                        (fresh, true, sealed.map(|s| (old, s)), replaced_prev, None)
                    }
                } else {
                    drop(st);
                    let fresh = self.allocate_connecting_pcb::<P>(sys, wire);
                    let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                    (fresh, true, None, replaced_prev, None)
                }
            } else {
                let fresh = self.allocate_connecting_pcb::<P>(sys, wire);
                let replaced_prev = map.insert(wire_addr, Arc::clone(&fresh));
                (fresh, true, None, replaced_prev, None)
            }
        };

        drop(replaced_prev);
        let _ = pcb.dispatch_deferred_watch_or_terminate(deferred_watch);

        if let Some((old, sealed)) = evicted {
            old.finish_termination(sealed, false);
        }

        Ok((
            ActorRef::from_remote(RemoteProxyRef::from_owned_ref(pcb, encode_fn)),
            is_connecting,
        ))
    }

    fn allocate_connecting_pcb<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
    ) -> Arc<ProxyControlBlock> {
        let proxy_gen = self.next_proxy_gen.fetch_add(1, Ordering::Relaxed);
        Arc::new_cyclic(|self_weak| {
            let weak_token: Weak<dyn ProxyToken> = self_weak.clone();
            ProxyControlBlock {
                addr: wire.addr,
                protocol_id: P::PROTOCOL_ID,
                protocol_version: P::PROTOCOL_VERSION,
                codec_id: P::CODEC_ID,
                export_gen: wire.export_gen,
                endpoint: wire.endpoint,
                advertised_host: wire.advertised_host,
                proxy_gen,
                system: sys.internal_view(),
                self_weak: self_weak.clone(),
                weak_anchor: Arc::new(ProxyWeakAnchor {
                    addr: wire.addr,
                    token: weak_token,
                }),
                strong_refs: CachePadded::new(AtomicUsize::new(1)),
                closed_fast: AtomicBool::new(false),
                is_routed_fast: AtomicBool::new(false),
                bound_session: OnceLock::new(),
                ready_conn: CachePadded::new(RwLock::new(None)),
                state: Mutex::new(ProxyState {
                    conn: ProxyConnState::Connecting {
                        queued: VecDeque::new(),
                        queued_bytes: 0,
                        pending_controls: Vec::new(),
                        pending_kill: false,
                    },
                    watch_sent: false,
                    unwatch_sent: false,
                    close_kind: ProxyCloseKind::TransportOrLocal,
                    closed_seq: 0,
                    monitors: HashMap::new(),
                    links: HashMap::new(),
                    peak_monitors: 0,
                    peak_links: 0,
                    on_terminate: ProxyTerminateStorage::default(),
                }),
            }
        })
    }

    /// Promotes ALL `Connecting` proxies targeting `peer` to `Ready(conn)` once
    /// a verified connection matching `peer`'s `NodeId` is installed (`W2R2-B3`,
    /// `W2R3-B4`, `W2R3-B11`):
    /// 1. Sends `ProxyWatch` once (when still referenced or watched/linked).
    /// 2. Flushes pending control frames (`LinkEstablish`, `KillActor`, etc.).
    /// 3. Flushes queued pre-connect business frames in strict FIFO order.
    /// 4. If an unreferenced proxy was kept resident solely to flush pre-connect
    ///    frames, runs `maybe_unwatch_and_gc()` right after flushing.
    /// 5. Iteratively switches onto a same-nonce surviving winner on mid-flush
    ///    write disablement (never recursing on stack).
    pub(crate) fn promote_connecting_for_peer(
        &self,
        peer: NodeId,
        mut conn: Arc<ConnectionHandle>,
    ) {
        loop {
            // Stale or already-dead connection MUST NEVER overwrite a newer `Ready`
            // connection or kill unrelated fresh Dial #2 `Connecting` proxies!
            if conn.is_writes_disabled() {
                return;
            }
            let candidates: Vec<Arc<ProxyControlBlock>> = {
                let map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
                map.collect_for_peer(peer)
            };

            let new_seq = conn.install_seq();
            let mut need_winner_promotion: Option<Arc<ConnectionHandle>> = None;
            for pcb in candidates {
                let mut bounced_requests: Vec<(
                    Option<ActorId>,
                    MessageId,
                    Priority,
                    RequestError,
                )> = Vec::new();
                let mut reroute_watch: Option<DeferredControl<'_>> = None;
                let mut released_quota: Option<(usize, usize)> = None;
                let mut wake_connecting = false;
                let mut check_gc_after_flush = false;
                let mut touched = false;
                let mut aborted_retired = false;
                let mut disabled_mid_flush_connecting = false;
                // `W2R10-B1`: Hoist replaced `Arc<ConnectionHandle>` / `ProxyConnState`
                // drops strictly outside `pcb.state` and `deferred_watch_order`.
                let mut dropped_old_state_conn: Option<ProxyConnState> = None;
                let mut dropped_old_ready_conn: Option<Arc<ConnectionHandle>> = None;

                {
                    // `GLM-BUG-19` & `W2R4-B1`: Serialize `ProxyWatch` transmission
                    // in `promote_connecting_for_peer` strictly after any concurrent
                    // deferred `ProxyUnwatch` in flight, preserving canonical lock
                    // order `deferred_watch_order -> pcb.state` and re-checking
                    // with `SeqCst` AFTER locking `pcb.state` to close TOCTOU!
                    let mut _watch_order =
                        (self.pending_deferred_unwatches.load(Ordering::SeqCst) > 0).then(|| {
                            self.deferred_watch_order
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                        });
                    let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    if _watch_order.is_none()
                        && self.pending_deferred_unwatches.load(Ordering::SeqCst) > 0
                    {
                        drop(st);
                        _watch_order = Some(
                            self.deferred_watch_order
                                .lock()
                                .unwrap_or_else(|p| p.into_inner()),
                        );
                        st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    }
                    // `W2-B14`: Re-verify under `pcb.state` that `conn` did not become
                    // retired or closed since the outer check; if so, stop promoting
                    // remaining proxies onto a dead/superseded socket.
                    if conn.is_writes_disabled() {
                        aborted_retired = true;
                    } else {
                        match st.conn {
                            ProxyConnState::Connecting { .. } => {
                                // `W2R2-B3` & `W2R6-B4`: Never adopt a partially-flushed
                                // `Connecting` proxy already pinned to a different peer
                                // incarnation or session!
                                if pcb.bound_peer_session().is_some_and(|(bound, sid)| {
                                    bound != conn.peer_nonce()
                                        || sid.is_some_and(|s| {
                                            conn.session_id().is_some_and(|cs| s != cs)
                                        })
                                }) {
                                    continue;
                                }
                                touched = true;
                                let _ = pcb
                                    .bound_session
                                    .set((conn.peer_nonce(), conn.session_id()));
                                let is_referenced = pcb.strong_refs.load(Ordering::Acquire) > 0
                                    || !st.monitors.is_empty()
                                    || !st.links.is_empty();
                                // `W2R6-B9` & `W2R11-B1`: Always (re-)emit `ProxyWatch` when
                                // referenced OR already marked `watch_sent` (so a proxy
                                // whose last ref dropped before GC and is concurrently
                                // revived `0 -> 1` cannot end up live on `conn` with
                                // `watch_sent == true` and zero server watcher).
                                let send_watch =
                                    (is_referenced || st.watch_sent) && !st.unwatch_sent;
                                let ProxyConnState::Connecting {
                                    ref mut queued,
                                    ref mut queued_bytes,
                                    ref mut pending_controls,
                                    ref mut pending_kill,
                                } = st.conn
                                else {
                                    unreachable!();
                                };

                                // `W2R2-B3` & `W2R3-B11`: Flush `ProxyWatch`,
                                // `pending_controls`, `pending_kill`, and `queued`
                                // onto `conn` BEFORE switching `st.conn` to
                                // `Ready(conn)` or publishing `pcb.ready_conn`. If
                                // `conn` becomes `is_writes_disabled()` mid-flush,
                                // leave ONLY un-flushed items inside `Connecting`!
                                let mut watch_flushed = !send_watch;
                                let mut disabled_now = false;

                                if send_watch {
                                    let frame = WireFrame::ProxyWatch {
                                        target: pcb.addr().actor_id,
                                        export_gen: pcb.export_gen(),
                                        watch_seq: Some(self.next_watch_seq()),
                                    };
                                    if conn.send_control_frame(&frame).is_ok() {
                                        watch_flushed = true;
                                    } else if conn.is_writes_disabled() {
                                        disabled_now = true;
                                    }
                                }

                                if !disabled_now {
                                    let controls = std::mem::take(pending_controls);
                                    let mut iter = controls.into_iter();
                                    while let Some(ctrl) = iter.next() {
                                        if conn.send_control_frame(&ctrl).is_err() {
                                            if conn.is_writes_disabled() {
                                                pending_controls.push(ctrl);
                                                pending_controls.extend(iter);
                                                disabled_now = true;
                                                break;
                                            }
                                            // `W2R5-B6`: Retry oversized queued `LinkExited` with its
                                            // diagnostic text stripped so remote link edges never leak!
                                            if let WireFrame::LinkExited {
                                                source_actor,
                                                target_actor,
                                                ref reason,
                                                export_gen,
                                                link_seq,
                                            } = ctrl
                                                && let Some(stripped) = reason.stripped_diagnostic()
                                            {
                                                let compact = WireFrame::LinkExited {
                                                    source_actor,
                                                    target_actor,
                                                    reason: stripped,
                                                    export_gen,
                                                    link_seq,
                                                };
                                                if conn.send_control_frame(&compact).is_err()
                                                    && conn.is_writes_disabled()
                                                {
                                                    pending_controls.push(compact);
                                                    pending_controls.extend(iter);
                                                    disabled_now = true;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }

                                if !disabled_now && *pending_kill {
                                    let frame = WireFrame::KillActor {
                                        target_exported: pcb.addr().actor_id,
                                        export_gen: pcb.export_gen(),
                                    };
                                    if conn.send_control_frame(&frame).is_ok() {
                                        *pending_kill = false;
                                    } else if conn.is_writes_disabled() {
                                        disabled_now = true;
                                    } else {
                                        *pending_kill = false;
                                    }
                                }

                                let mut flushed_frames = 0usize;
                                let mut flushed_bytes = 0usize;
                                if !disabled_now {
                                    while let Some(item) = queued.pop_front() {
                                        let item_len = item.frame.len();
                                        match conn.try_send_business_frame_or_return(
                                            item.frame,
                                            item.priority,
                                        ) {
                                            Ok(()) => {
                                                flushed_frames += 1;
                                                flushed_bytes += item_len;
                                            }
                                            Err((SendError::ProxyUnreachable, returned))
                                                if conn.is_writes_disabled() =>
                                            {
                                                queued.push_front(QueuedPreConnectFrame {
                                                    priority: item.priority,
                                                    frame: returned,
                                                    request_meta: item.request_meta,
                                                });
                                                disabled_now = true;
                                                break;
                                            }
                                            Err((err, _)) => {
                                                flushed_frames += 1;
                                                flushed_bytes += item_len;
                                                log::trace!(
                                                    "pre-connect queued frame to {} dropped during promote: {err}",
                                                    pcb.addr()
                                                );
                                                if let Some((src_actor, msg_id)) = item.request_meta
                                                {
                                                    bounced_requests.push((
                                                        src_actor,
                                                        msg_id,
                                                        item.priority,
                                                        err.into_request_error(),
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                }

                                if disabled_now {
                                    *queued_bytes = queued_bytes.saturating_sub(flushed_bytes);
                                    if send_watch && watch_flushed {
                                        st.watch_sent = true;
                                    }
                                    if flushed_frames > 0 || flushed_bytes > 0 {
                                        released_quota = Some((flushed_frames, flushed_bytes));
                                    }
                                    disabled_mid_flush_connecting = true;
                                } else {
                                    let total_bytes = *queued_bytes;
                                    if send_watch {
                                        st.watch_sent = true;
                                    }
                                    if !is_referenced {
                                        check_gc_after_flush = true;
                                    }
                                    dropped_old_state_conn = Some(std::mem::replace(
                                        &mut st.conn,
                                        ProxyConnState::Ready(Arc::clone(&conn)),
                                    ));
                                    pcb.is_routed_fast.store(false, Ordering::Release);
                                    // Publish `ready_conn` strictly AFTER all pre-connect frames
                                    // have been queued on `conn`!
                                    dropped_old_ready_conn =
                                        pcb.replace_ready_conn(Some(Arc::clone(&conn)));
                                    released_quota = Some((flushed_frames, total_bytes));
                                    wake_connecting = true;
                                }
                            }
                            ProxyConnState::Ready(ref old_conn) => {
                                // Never regress an existing `Ready` proxy back to an older
                                // connection OR migrate across peer incarnations/sessions
                                // (`R2-BUG-02`, `W2R6-B4`)!
                                if old_conn.peer_nonce() != conn.peer_nonce()
                                    || old_conn.session_id() != conn.session_id()
                                    || new_seq <= old_conn.install_seq()
                                    || old_conn.attempt_id() == conn.attempt_id()
                                {
                                    continue;
                                }
                                touched = true;
                                dropped_old_state_conn = Some(std::mem::replace(
                                    &mut st.conn,
                                    ProxyConnState::Ready(Arc::clone(&conn)),
                                ));
                                pcb.is_routed_fast.store(false, Ordering::Release);
                                dropped_old_ready_conn =
                                    pcb.replace_ready_conn(Some(Arc::clone(&conn)));
                                let is_referenced = pcb.strong_refs.load(Ordering::Acquire) > 0
                                    || !st.monitors.is_empty()
                                    || !st.links.is_empty();
                                if (is_referenced || st.watch_sent)
                                    && !st.unwatch_sent
                                    && !conn.is_closed()
                                {
                                    st.watch_sent = true;
                                    let frame = WireFrame::ProxyWatch {
                                        target: pcb.addr().actor_id,
                                        export_gen: pcb.export_gen(),
                                        watch_seq: Some(self.next_watch_seq()),
                                    };
                                    // `W2R3-B4`: Serialize rerouted `ProxyWatch` via
                                    // `DeferredControl::watch` so it can NEVER overtake
                                    // a concurrent `maybe_unwatch_and_gc` `ProxyUnwatch`.
                                    if conn.send_control_frame(&frame).is_err()
                                        && conn.is_writes_retired()
                                    {
                                        reroute_watch = Some(DeferredControl::watch(
                                            self,
                                            Some((conn.peer_nonce(), conn.session_id())),
                                            pcb.addr().actor_id,
                                            pcb.export_gen(),
                                        ));
                                    }
                                }
                                if !is_referenced {
                                    // `W2R2-B17` & `W2R11-B1`: Always run GC check when
                                    // unreferenced (even after re-emitting `ProxyWatch`)
                                    // so an un-revived proxy immediately sends a higher-
                                    // `watch_seq` `ProxyUnwatch` and GCs cleanly.
                                    check_gc_after_flush = true;
                                }
                            }
                            ProxyConnState::Routed => {
                                touched = true;
                                // `W2R5-B2`: Clear `is_routed_fast` STRICTLY BEFORE
                                // publishing `bound_session` (`OnceLock::set`, Release)
                                // so any concurrent sender observing `bound_peer_nonce()
                                // == Some(N1)` is guaranteed to observe `is_routed_fast
                                // == false` and NEVER enters the lock-free `Routed` path!
                                pcb.is_routed_fast.store(false, Ordering::Release);
                                let _ = pcb
                                    .bound_session
                                    .set((conn.peer_nonce(), conn.session_id()));
                                st.conn = ProxyConnState::Ready(Arc::clone(&conn));
                                dropped_old_ready_conn =
                                    pcb.replace_ready_conn(Some(Arc::clone(&conn)));
                                let is_referenced = pcb.strong_refs.load(Ordering::Acquire) > 0
                                    || !st.monitors.is_empty()
                                    || !st.links.is_empty();
                                if (is_referenced || st.watch_sent)
                                    && !st.unwatch_sent
                                    && !conn.is_closed()
                                {
                                    st.watch_sent = true;
                                    let frame = WireFrame::ProxyWatch {
                                        target: pcb.addr().actor_id,
                                        export_gen: pcb.export_gen(),
                                        watch_seq: Some(self.next_watch_seq()),
                                    };
                                    if conn.send_control_frame(&frame).is_err()
                                        && conn.is_writes_retired()
                                    {
                                        reroute_watch = Some(DeferredControl::watch(
                                            self,
                                            Some((conn.peer_nonce(), conn.session_id())),
                                            pcb.addr().actor_id,
                                            pcb.export_gen(),
                                        ));
                                    }
                                }
                                if !is_referenced {
                                    // `W2R11-B1`: Always run GC check when unreferenced
                                    // so an un-revived proxy sends a matching higher-seq
                                    // `ProxyUnwatch` on `conn` while a concurrently
                                    // revived proxy stays watched.
                                    check_gc_after_flush = true;
                                }
                            }
                            ProxyConnState::Closed(_) => {}
                        }
                    }
                }

                drop(dropped_old_state_conn);
                drop(dropped_old_ready_conn);

                if aborted_retired {
                    break;
                }
                if !touched {
                    continue;
                }

                if let Some((frames, bytes)) = released_quota {
                    self.release_connecting_quota(peer, frames, bytes);
                }
                if wake_connecting {
                    self.notify_connecting_space(peer);
                }

                // Bounce any failed pre-connect `Request` frames strictly outside `pcb.state`!
                for (src_actor, msg_id, prio, req_err) in bounced_requests {
                    if let Some(dest) = src_actor {
                        if dest == pcb.system().remote_manager().delegate_relay_id() {
                            pcb.system()
                                .remote_manager()
                                .fail_delegate_relay_one(msg_id, req_err);
                        } else {
                            let _ = pcb.system().endpoint_dir().deliver_response(
                                dest,
                                crate::mailbox::ResponseEnvelope::new(
                                    msg_id,
                                    None,
                                    prio,
                                    Err(req_err),
                                ),
                            );
                        }
                    }
                }

                let had_reroute_watch = reroute_watch.is_some();
                let _ = pcb.dispatch_deferred_control(reroute_watch);

                // `W2R2-B3`, `W2R3-B4`, `W2R6-B4`, `W2R6-B6`: If `conn` became
                // write-disabled mid-flush while draining `Connecting` (or needed
                // watch reroute), find the live same-session winner to continue
                // flushing strictly in FIFO, or atomically terminate `pcb` ONLY
                // if still `Connecting`!
                if disabled_mid_flush_connecting || had_reroute_watch {
                    let winner = pcb
                        .system()
                        .remote_manager()
                        .get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                        .filter(|w| w.attempt_id() != conn.attempt_id() && !w.is_writes_disabled());
                    if let Some(w) = winner {
                        need_winner_promotion = Some(w);
                    } else if disabled_mid_flush_connecting {
                        pcb.terminate_if_connecting(ExitReason::RemoteLinkUnreachable);
                        continue;
                    }
                }

                let mut terminated = false;
                // `W2R2-B3` & `W2R6-B6`: Check `is_writes_disabled()` and use
                // atomic `terminate_if_ready_attempt` so a proxy that already
                // promoted onto a surviving same-session winner is NEVER killed!
                if conn.is_writes_disabled() && need_winner_promotion.is_none() {
                    if let Some(w) = pcb
                        .system()
                        .remote_manager()
                        .get_connection_for_session(peer, conn.peer_nonce(), conn.session_id())
                        .filter(|w| w.attempt_id() != conn.attempt_id() && !w.is_writes_disabled())
                    {
                        need_winner_promotion = Some(w);
                    } else {
                        terminated = pcb.terminate_if_ready_attempt(
                            conn.attempt_id(),
                            ExitReason::RemoteLinkUnreachable,
                        );
                    }
                }
                // `W2R2-B17`: Always run GC check if `!terminated && check_gc_after_flush`,
                // even when `conn` closed after `pcb` had already upgraded to `conn2`.
                if !terminated && check_gc_after_flush {
                    pcb.maybe_unwatch_and_gc();
                }
            }

            if let Some(winner) = need_winner_promotion {
                conn = winner;
            } else {
                break;
            }
        }
    }

    /// Captures a snapshot of all currently `Connecting` proxies targeting `peer`
    /// without terminating them yet (for unit tests).
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn snapshot_connecting_for_peer(&self, peer: NodeId) -> Vec<Arc<ProxyControlBlock>> {
        let map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        map.collect_for_peer(peer)
            .into_iter()
            .filter(|pcb| {
                matches!(
                    pcb.state.lock().unwrap_or_else(|p| p.into_inner()).conn,
                    ProxyConnState::Connecting { .. }
                )
            })
            .collect()
    }

    fn allocate_ready_pcb<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        conn: Arc<ConnectionHandle>,
    ) -> Arc<ProxyControlBlock> {
        let proxy_gen = self.next_proxy_gen.fetch_add(1, Ordering::Relaxed);
        Arc::new_cyclic(|self_weak| {
            let weak_token: Weak<dyn ProxyToken> = self_weak.clone();
            ProxyControlBlock {
                addr: wire.addr,
                protocol_id: P::PROTOCOL_ID,
                protocol_version: P::PROTOCOL_VERSION,
                codec_id: P::CODEC_ID,
                export_gen: wire.export_gen,
                endpoint: wire.endpoint,
                advertised_host: wire.advertised_host,
                proxy_gen,
                system: sys.internal_view(),
                self_weak: self_weak.clone(),
                weak_anchor: Arc::new(ProxyWeakAnchor {
                    addr: wire.addr,
                    token: weak_token,
                }),
                strong_refs: CachePadded::new(AtomicUsize::new(1)),
                closed_fast: AtomicBool::new(false),
                is_routed_fast: AtomicBool::new(false),
                bound_session: OnceLock::from((conn.peer_nonce(), conn.session_id())),
                ready_conn: CachePadded::new(RwLock::new(Some(Arc::clone(&conn)))),
                state: Mutex::new(ProxyState {
                    conn: ProxyConnState::Ready(conn),
                    watch_sent: true,
                    unwatch_sent: false,
                    close_kind: ProxyCloseKind::TransportOrLocal,
                    closed_seq: 0,
                    monitors: HashMap::new(),
                    links: HashMap::new(),
                    peak_monitors: 0,
                    peak_links: 0,
                    on_terminate: ProxyTerminateStorage::default(),
                }),
            }
        })
    }

    fn allocate_closed_pcb<P: Protocol>(
        &self,
        sys: &ActorSystem,
        wire: WireActorRef,
        reason: ExitReason,
    ) -> Arc<ProxyControlBlock> {
        let close_kind = if matches!(
            &reason,
            ExitReason::Failed(err) if err.code == ErrorCode::ActorUnpublished
        ) {
            ProxyCloseKind::Unpublished
        } else {
            ProxyCloseKind::TransportOrLocal
        };
        let proxy_gen = self.next_proxy_gen.fetch_add(1, Ordering::Relaxed);
        Arc::new_cyclic(|self_weak| {
            let weak_token: Weak<dyn ProxyToken> = self_weak.clone();
            ProxyControlBlock {
                addr: wire.addr,
                protocol_id: P::PROTOCOL_ID,
                protocol_version: P::PROTOCOL_VERSION,
                codec_id: P::CODEC_ID,
                export_gen: wire.export_gen,
                endpoint: wire.endpoint,
                advertised_host: wire.advertised_host,
                proxy_gen,
                system: sys.internal_view(),
                self_weak: self_weak.clone(),
                weak_anchor: Arc::new(ProxyWeakAnchor {
                    addr: wire.addr,
                    token: weak_token,
                }),
                strong_refs: CachePadded::new(AtomicUsize::new(1)),
                closed_fast: AtomicBool::new(true),
                is_routed_fast: AtomicBool::new(false),
                bound_session: OnceLock::new(),
                ready_conn: CachePadded::new(RwLock::new(None)),
                state: Mutex::new(ProxyState {
                    conn: ProxyConnState::Closed(reason),
                    watch_sent: false,
                    unwatch_sent: true,
                    close_kind,
                    closed_seq: 0,
                    monitors: HashMap::new(),
                    links: HashMap::new(),
                    peak_monitors: 0,
                    peak_links: 0,
                    on_terminate: ProxyTerminateStorage::default(),
                }),
            }
        })
    }

    /// Returns `true` if a non-closed remote proxy for `addr` is currently tracked (`S62`).
    pub(crate) fn is_proxy_alive(&self, addr: ActorAddr) -> bool {
        let map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        let Some(pcb) = map.get(&addr) else {
            return false;
        };
        let st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
        !matches!(st.conn, ProxyConnState::Closed(_)) && !st.unwatch_sent
    }

    /// Asynchronously waits until any currently tracked remote proxy for `addr`
    /// terminates (`ProxyDown`, `ActorUnpublished`, or link/route disconnect) (`S62`).
    pub(crate) async fn wait_proxy_done(&self, addr: ActorAddr) {
        let Some(pcb) = self.get_existing(addr) else {
            return;
        };
        let notify = Arc::new(tokio::sync::Notify::new());
        let mon_id = crate::actor::lifecycle::allocate_monitor_id();

        struct MonitorCleanupGuard<'a>(&'a ProxyControlBlock, MonitorId);
        impl Drop for MonitorCleanupGuard<'_> {
            fn drop(&mut self) {
                self.0.remove_monitor_entry(self.1);
            }
        }

        // install_monitor_callback publishes the monitor and checks the
        // watch under one state lock. A racing close invokes it immediately.
        // There is just one waiter, so notify_one retains an early permit.
        let _guard = MonitorCleanupGuard(&pcb, mon_id);
        let wake = Arc::clone(&notify);
        pcb.install_monitor_callback(
            mon_id,
            Priority::Normal,
            Box::new(move |_, _| wake.notify_one()),
        );
        notify.notified().await;
    }

    /// Looks up a live remote proxy by [`ActorAddr`] for `ActorSystem::find::<P>`.
    pub(crate) fn find<P: Protocol>(&self, addr: ActorAddr) -> Option<ActorRef<P>> {
        let (pcb, deferred) = {
            let map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
            let pcb = map.get(&addr)?;
            if pcb.protocol_id != P::PROTOCOL_ID
                || pcb.protocol_version != P::PROTOCOL_VERSION
                || pcb.codec_id != P::CODEC_ID
            {
                return None;
            }
            let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Closed(_)) || st.unwatch_sent {
                return None;
            }
            pcb.strong_refs.fetch_add(1, Ordering::Relaxed);
            let deferred = pcb.ensure_watch_sent_locked(self, &mut st);
            (Arc::clone(pcb), deferred)
        };
        pcb.dispatch_deferred_watch_or_terminate(deferred);
        Some(ActorRef::from_remote(RemoteProxyRef::from_owned_ref(
            pcb,
            P::encode_remote_variant,
        )))
    }

    /// Resolves wire metadata for an active remote proxy when re-propagating an
    /// `ActorRef<P>` over the wire (S23 / S25).
    pub(crate) fn resolve_for_encode(
        &self,
        addr: ActorAddr,
        protocol_id: ProtocolId,
    ) -> Result<WireActorRef, ActorError> {
        let map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        let Some(pcb) = map.get(&addr) else {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                format!("remote ActorRef {addr} is no longer active"),
            ));
        };
        if pcb.protocol_id != protocol_id {
            return Err(ActorError::new(ErrorCode::ProtocolMismatch));
        }
        Ok(pcb.wire_actor_ref())
    }

    /// Removes `addr` from the registry ONLY if the stored generation matches `proxy_gen`.
    pub(crate) fn remove_if_gen(&self, addr: ActorAddr, proxy_gen: u64) {
        let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        if map.get(&addr).is_some_and(|p| p.proxy_gen() == proxy_gen) {
            map.remove(&addr);
        }
    }

    /// Handles an inbound `WireFrame::ProxyDown` frame strictly after all prior
    /// frames on the connection have been dispatched (`R3-BUG-02`, `W2R4-B3`,
    /// `W2R5-B7`, `W2R6-B5`, `SM-2`): validates live peer/route session AND
    /// atomically removes + seals the proxy inside `peers.read() -> proxies -> pcb.state`
    /// (stamping `closed_seq` under `peers.read()`), then dispatches side effects
    /// strictly outside all locks!
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_proxy_down(
        &self,
        sys: &ActorSystem,
        addr: ActorAddr,
        source_nonce: Option<InstanceNonce>,
        routed_ingress: Option<crate::remote::manager::RoutedIngress>,
        ingress_session_id: Option<u64>,
        export_gen: ExportGeneration,
        reason: ExitReason,
    ) {
        let result = sys
            .remote_manager()
            .with_live_peer_source_locked(
                sys,
                addr.node_id,
                source_nonce,
                routed_ingress,
                ingress_session_id,
                || {
                    let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
                    let matched = map.get(&addr).is_some_and(|p| {
                        p.export_gen() == export_gen
                            && p.bound_peer_nonce()
                                .is_none_or(|bound| source_nonce == Some(bound))
                            && ingress_session_id.is_none_or(|sid| {
                                p.bound_peer_session_id()
                                    .is_none_or(|bound_sid| bound_sid == sid)
                            })
                    });
                    if !matched {
                        return None;
                    }
                    let pcb = map.remove(&addr)?;
                    let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    let sealed = pcb.seal_closed_locked(
                        &mut st,
                        reason.clone(),
                        ProxyCloseKind::RemoteDeath,
                    );
                    drop(st);
                    Some((pcb, sealed))
                },
            )
            .flatten();
        if let Some((pcb, Some(sealed))) = result {
            pcb.finish_termination(sealed, false);
        }
    }

    /// Handles an inbound `WireFrame::ActorUnpublished` frame strictly in order
    /// (`R3-BUG-02`, `W2R4-B3`, `W2R5-B7`, `W2R6-B5`, `SM-2`): validates live
    /// peer/route session AND atomically removes + seals the proxy inside
    /// `peers.read() -> proxies -> pcb.state`, then dispatches outside all locks!
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_actor_unpublished(
        &self,
        sys: &ActorSystem,
        addr: ActorAddr,
        source_nonce: Option<InstanceNonce>,
        routed_ingress: Option<crate::remote::manager::RoutedIngress>,
        ingress_session_id: Option<u64>,
        export_gen: ExportGeneration,
    ) {
        let reason = ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished));
        let result = sys
            .remote_manager()
            .with_live_peer_source_locked(
                sys,
                addr.node_id,
                source_nonce,
                routed_ingress,
                ingress_session_id,
                || {
                    let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
                    let matched = map.get(&addr).is_some_and(|p| {
                        p.export_gen() == export_gen
                            && p.bound_peer_nonce()
                                .is_none_or(|bound| source_nonce == Some(bound))
                            && ingress_session_id.is_none_or(|sid| {
                                p.bound_peer_session_id()
                                    .is_none_or(|bound_sid| bound_sid == sid)
                            })
                    });
                    if !matched {
                        return None;
                    }
                    let pcb = map.remove(&addr)?;
                    let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    let sealed = pcb.seal_closed_locked(
                        &mut st,
                        reason.clone(),
                        ProxyCloseKind::Unpublished,
                    );
                    drop(st);
                    Some((pcb, sealed))
                },
            )
            .flatten();
        if let Some((pcb, Some(sealed))) = result {
            pcb.finish_termination(sealed, false);
        }
    }

    /// Atomically removes ALL proxies belonging to `peer` AND seals every one
    /// of them `Closed(reason)` strictly inside `proxies -> pcb.state` (`S3P-11`,
    /// `W2R6-B5`, `SM-2`), eliminating unlocked-gap eviction races.
    pub(crate) fn take_for_peer_and_seal(
        &self,
        peer: NodeId,
        reason: &ExitReason,
    ) -> SealedPeerProxies {
        let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        let removed = map.take_for_peer(peer);
        let mut items = Vec::with_capacity(removed.len());
        let mut already_closed = Vec::new();
        for pcb in removed {
            let sealed = {
                let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                pcb.seal_closed_locked(&mut st, reason.clone(), ProxyCloseKind::TransportOrLocal)
            };
            if let Some(s) = sealed {
                items.push((pcb, s));
            } else {
                already_closed.push(pcb);
            }
        }
        SealedPeerProxies {
            items,
            already_closed,
        }
    }

    /// Atomically removes and seals ONLY non-`Connecting` proxies belonging to
    /// `peer` (preserving active direct lazy-dial `Connecting` proxies, `S2-6`).
    pub(crate) fn take_non_connecting_for_peer_and_seal(
        &self,
        peer: NodeId,
        reason: &ExitReason,
    ) -> SealedPeerProxies {
        let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        let mut sealed_by_gen: Vec<(u64, SealedProxyTermination)> = Vec::new();
        let removed = map.take_for_peer_if(peer, |pcb| {
            let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Connecting { .. }) {
                false
            } else {
                if let Some(s) = pcb.seal_closed_locked(
                    &mut st,
                    reason.clone(),
                    ProxyCloseKind::TransportOrLocal,
                ) {
                    sealed_by_gen.push((pcb.proxy_gen(), s));
                }
                true
            }
        });
        let mut items = Vec::with_capacity(sealed_by_gen.len());
        let mut already_closed = Vec::new();
        let mut sealed_iter = sealed_by_gen.into_iter().peekable();
        for pcb in removed {
            if sealed_iter
                .peek()
                .is_some_and(|(g, _)| *g == pcb.proxy_gen())
            {
                let (_, s) = sealed_iter.next().expect("peeked");
                items.push((pcb, s));
            } else {
                already_closed.push(pcb);
            }
        }
        SealedPeerProxies {
            items,
            already_closed,
        }
    }

    /// Atomically removes and seals ONLY `Connecting` proxies belonging to `peer`
    /// inside `peers.read() -> connecting_nodes -> proxies -> pcb.state` (`W2R6-B6`),
    /// preventing failed lazy dials from terminating concurrently promoted proxies.
    pub(crate) fn take_connecting_for_peer_and_seal(
        &self,
        peer: NodeId,
        reason: &ExitReason,
    ) -> SealedPeerProxies {
        let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
        let mut sealed_by_gen: Vec<(u64, SealedProxyTermination)> = Vec::new();
        let removed = map.take_for_peer_if(peer, |pcb| {
            let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(st.conn, ProxyConnState::Connecting { .. }) {
                if let Some(s) = pcb.seal_closed_locked(
                    &mut st,
                    reason.clone(),
                    ProxyCloseKind::TransportOrLocal,
                ) {
                    sealed_by_gen.push((pcb.proxy_gen(), s));
                }
                true
            } else {
                false
            }
        });
        let mut items = Vec::with_capacity(sealed_by_gen.len());
        let mut already_closed = Vec::new();
        let mut sealed_iter = sealed_by_gen.into_iter().peekable();
        for pcb in removed {
            if sealed_iter
                .peek()
                .is_some_and(|(g, _)| *g == pcb.proxy_gen())
            {
                let (_, s) = sealed_iter.next().expect("peeked");
                items.push((pcb, s));
            } else {
                already_closed.push(pcb);
            }
        }
        SealedPeerProxies {
            items,
            already_closed,
        }
    }

    /// Dispatches unlocked termination side effects for a batch of sealed proxies
    /// previously produced by [`Self::take_for_peer_and_seal`],
    /// [`Self::take_non_connecting_for_peer_and_seal`], or
    /// [`Self::take_connecting_for_peer_and_seal`] (`W2R6-B5`, `SM-2`).
    pub(crate) fn dispatch_sealed_terminations(batch: SealedPeerProxies) {
        drop(batch.already_closed);
        for (pcb, sealed) in batch.items {
            pcb.finish_termination(sealed, false);
        }
    }

    /// Terminates ALL proxies belonging to `peer` on disconnect (with
    /// `ExitReason::RemoteLinkUnreachable`).
    #[allow(dead_code)]
    pub(crate) fn on_peer_disconnected(&self, peer: NodeId) {
        let sealed = self.take_for_peer_and_seal(peer, &ExitReason::RemoteLinkUnreachable);
        Self::dispatch_sealed_terminations(sealed);
    }

    /// Terminates and clears all proxies during `ActorSystem::shutdown()`.
    pub(crate) fn clear_all(&self) {
        let sealed = {
            let mut map = self.proxies.lock().unwrap_or_else(|p| p.into_inner());
            let all = map.drain_all();
            let mut items = Vec::with_capacity(all.len());
            let mut already_closed = Vec::new();
            for pcb in all {
                let s = {
                    let mut st = pcb.state.lock().unwrap_or_else(|p| p.into_inner());
                    pcb.seal_closed_locked(
                        &mut st,
                        ExitReason::UserShutdown,
                        ProxyCloseKind::TransportOrLocal,
                    )
                };
                if let Some(s) = s {
                    items.push((pcb, s));
                } else {
                    already_closed.push(pcb);
                }
            }
            SealedPeerProxies {
                items,
                already_closed,
            }
        };
        Self::dispatch_sealed_terminations(sealed);
        let residual_slots: Vec<Arc<SpaceWaiterSlot>> = {
            let mut quotas = self
                .connecting_quotas
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            quotas.peak = 0;
            quotas.map.drain().map(|(_, entry)| entry.space).collect()
        };
        for slot in residual_slots {
            slot.notify_released(usize::MAX);
        }
    }

    /// Returns the number of currently tracked live proxies (for tests/soak).
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.proxies.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    pub(crate) fn get_existing(&self, addr: ActorAddr) -> Option<Arc<ProxyControlBlock>> {
        self.proxies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&addr)
            .cloned()
    }
}

// ── Server-Side RemoteReplySink (Supports Direct, Deferred, & Delegate!) ────

/// Server-side [`ReplySink`] attached to every inbound remote `Request` envelope.
///
/// Works transparently across direct handler return, async handler return,
/// deferred `ResponsePromise::deliver`/`fail`, AND cross-protocol
/// `ResponsePromise::delegate` (because `Reply` type `R` is invariant across
/// delegation!). Dropping without reply automatically bounces `BrokenPromise`
/// or `ReceiverDown` back to the remote requester over the control fast lane.
pub(crate) struct RemoteReplySink {
    sys: ActorSystem,
    peer: NodeId,
    peer_nonce: Option<InstanceNonce>,
    /// Peer session id captured from the inbound request connection (`S1-4`),
    /// preventing stale replies from dead session `S1` from flooding a
    /// disconnect + same-nonce reconnected session `S2`'s control lane!
    session_id: Option<u64>,
    /// Weak fast-path handle to the connection that delivered the request,
    /// bypassing `RemoteManager::peers` lookup on steady-state replies while
    /// seamlessly falling back to canonical lookup on write retirement.
    conn_hint: Weak<ConnectionHandle>,
    source_actor: ActorId,
    dest_actor: Option<ActorId>,
    message_id: MessageId,
    priority: Priority,
    variant_id: VariantId,
    encode_reply: VariantReplyEncodeFn,
    plan_reply: VariantReplyPlanFn,
}

impl RemoteReplySink {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        sys: ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        session_id: Option<u64>,
        conn_hint: Weak<ConnectionHandle>,
        source_actor: ActorId,
        dest_actor: Option<ActorId>,
        message_id: MessageId,
        priority: Priority,
        variant_id: VariantId,
        encode_reply: VariantReplyEncodeFn,
        plan_reply: VariantReplyPlanFn,
    ) -> Self {
        Self {
            sys,
            peer,
            peer_nonce,
            session_id,
            conn_hint,
            source_actor,
            dest_actor,
            message_id,
            priority,
            variant_id,
            encode_reply,
            plan_reply,
        }
    }

    #[inline]
    fn send_control_outbound_fast_with_hop(
        &self,
        frame: OutboundFrame,
        pre_resolved_hop: Option<crate::remote::manager::HopTarget>,
    ) {
        if let Some(nonce) = self.peer_nonce {
            if let Some(conn) = self.conn_hint.upgrade()
                && !conn.is_writes_retired()
            {
                match conn.send_control_outbound_or_return(frame) {
                    Ok(()) => return,
                    Err((SendError::ProxyUnreachable, returned)) => {
                        let _ = self
                            .sys
                            .remote_manager()
                            .send_control_outbound_to_peer_session(
                                self.peer,
                                nonce,
                                self.session_id,
                                returned,
                            );
                        return;
                    }
                    Err(_) => return,
                }
            }
            let _ = self
                .sys
                .remote_manager()
                .send_control_outbound_to_peer_session(self.peer, nonce, self.session_id, frame);
        } else if self.sys.config().allow_indirect_routing {
            // `W2-P4`, `W2-B15`, `W2R4-P3`: Preserve zero-copy `OutboundFrame::Segmented`
            // on routed replies, reuse pre-resolved `HopTarget` (single `peers.read()`),
            // and explicitly bounce `ResponseErr(FrameTooLarge)` on budget overflow!
            let res = match pre_resolved_hop {
                Some(hop) => self
                    .sys
                    .remote_manager()
                    .send_routed_encoded_outbound_frame_on_hop(&self.sys, self.peer, hop, frame),
                None => self
                    .sys
                    .remote_manager()
                    .send_routed_encoded_outbound_frame(&self.sys, self.peer, frame),
            };
            if let Err(RemoteEncodeError::Codec(err)) = res {
                log::warn!(
                    "failed to wrap routed remote reply for msg {} to {}: {err}",
                    self.message_id,
                    self.peer
                );
                self.send_err(RequestError::Failed(err));
            }
        } else {
            let _ = self
                .sys
                .remote_manager()
                .send_control_outbound_to_peer(self.peer, frame);
        }
    }

    fn send_err(&self, error: RequestError) {
        let Some(dest_actor) = self.dest_actor else {
            return;
        };
        let try_send = |err: RequestError| -> bool {
            let frame = WireFrame::ResponseErr(ResponseErrFrame {
                source_actor: Some(self.source_actor),
                dest_actor,
                message_id: self.message_id,
                priority: self.priority,
                error: err,
            });
            if self.peer_nonce.is_some()
                && let Some(conn) = self.conn_hint.upgrade()
                && !conn.is_writes_retired()
                && conn.send_control_frame(&frame).is_ok()
            {
                return true;
            }
            self.sys
                .remote_manager()
                .send_control_frame_or_routed_session(
                    &self.sys,
                    self.peer,
                    self.peer_nonce,
                    self.session_id,
                    &frame,
                )
                .is_ok()
        };
        let stripped_code = match &error {
            RequestError::Failed(ae) if ae.message.is_some() => Some(ae.code),
            _ => None,
        };
        // `W2R2-B17`: If encoding/sending `ResponseErr` fails (e.g., long
        // diagnostic `ActorError::message` exceeds `max_frame_size` or
        // `max_frame_size - 23` routed), retry once with the diagnostic message
        // stripped so the remote caller fails fast instead of timing out!
        if !try_send(error)
            && let Some(code) = stripped_code
        {
            let _ = try_send(RequestError::Failed(ActorError::new(code)));
        }
    }
}

impl ReplySink for RemoteReplySink {
    fn deliver_boxed(self: Box<Self>, value: Box<dyn Any + Send>) {
        let Some(dest_actor) = self.dest_actor else {
            return;
        };
        let variant_id = self.variant_id;
        let plan = (self.plan_reply)(variant_id, &*value);
        // `W2-B15` & `W2R4-P3`: When replying over an indirect multi-hop route,
        // resolve `HopTarget` ONCE before encoding to both tighten the frame
        // budget by `ROUTED_ENVELOPE_HEADER_LEN` and skip the duplicate
        // `peers.read()` when sending (zero cost on direct `peer_nonce.is_some()`).
        let resolved_hop = if self.peer_nonce.is_none() && self.sys.config().allow_indirect_routing
        {
            let Some(hop) = self
                .sys
                .remote_manager()
                .resolve_direct_or_indirect_hop(&self.sys, self.peer)
            else {
                return;
            };
            Some(hop)
        } else {
            None
        };
        let effective_max_frame = if matches!(
            resolved_hop,
            Some(crate::remote::manager::HopTarget::Indirect(_))
        ) {
            self.sys
                .config()
                .max_frame_size
                .saturating_sub(ROUTED_ENVELOPE_HEADER_LEN)
        } else {
            self.sys.config().max_frame_size
        };
        let mut wire_buf = prepare_outbound_wire_buf(8 + 24, 128, effective_max_frame, plan);
        let mut enc = EncodeCtx::new(&self.sys)
            .with_max_frame_bytes(effective_max_frame)
            .with_planned_wincode_size(plan.exact_wincode_size);
        let encode_reply = self.encode_reply;
        match WireFrame::encode_response_ok_segmented_in_place(
            &mut wire_buf,
            &mut enc,
            Some(self.source_actor),
            dest_actor,
            self.message_id,
            self.priority,
            |dst, ctx| encode_reply(variant_id, &*value, dst, ctx),
        ) {
            Ok(Some(payload)) => {
                self.send_control_outbound_fast_with_hop(
                    OutboundFrame::Segmented {
                        header: wire_buf.freeze(),
                        payload,
                    },
                    resolved_hop,
                );
            }
            Ok(None) => {
                self.send_control_outbound_fast_with_hop(
                    OutboundFrame::Contiguous(wire_buf.freeze()),
                    resolved_hop,
                );
            }
            Err(err) => {
                log::warn!(
                    "failed to encode remote reply for msg {} to {}: {err}",
                    self.message_id,
                    self.peer
                );
                self.send_err(RequestError::Failed(err));
            }
        }
    }

    fn fail_request(self: Box<Self>, error: RequestError) {
        self.send_err(error);
    }

    #[inline]
    fn message_id(&self) -> MessageId {
        self.message_id
    }

    #[inline]
    fn original_sender(&self) -> Option<ActorAddr> {
        self.dest_actor.map(|aid| ActorAddr::new(self.peer, aid))
    }

    #[inline]
    fn priority(&self) -> Priority {
        self.priority
    }

    #[inline]
    fn clock(&self) -> Option<Arc<dyn crate::runtime::Clock>> {
        Some(Arc::clone(self.sys.clock()))
    }

    #[inline]
    fn is_system_shutting_down(&self) -> bool {
        self.sys.is_fully_shutdown()
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use tokio::sync::Notify;

    use crate::actor::{Actor, Context, HandlerDispatch};
    use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
    use crate::config::{ActorSystemConfig, ListenConfig};
    use crate::error::{ActorError, ErrorCode};
    use crate::id::{
        ApplicationId, CodecId, DeterministicIdentityGenerator, ProtocolId, ProtocolVersion,
        VariantId,
    };
    use crate::mailbox::Priority;
    use crate::protocol::{Payload, Protocol, RequestMessage, stable_protocol_id};
    use crate::remote::frame::{ResponseOkFrame, WireFrame};
    use crate::request::MessageId;
    use crate::request::promise::{RawReplyRoute, ResponsePromise};
    use crate::runtime::ActorSystem;

    #[derive(Clone, Debug)]
    struct SlowEcho(u32);

    #[derive(Clone, Debug)]
    enum EchoProto {
        Echo(SlowEcho),
    }

    impl Protocol for EchoProto {
        const WIRE_NAME: &'static str = "raf.test.s23.echo";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::RAF_BINARY;
        type BlockingMessage = Self;

        fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
            match payload {
                Payload::Owned(v) => v,
                Payload::Shared(_) => Self::Echo(SlowEcho(0)),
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

    impl RequestMessage<EchoProto> for SlowEcho {
        type Reply = u32;
        const VARIANT_ID: VariantId = VariantId::new(1);

        fn into_protocol(self) -> EchoProto {
            EchoProto::Echo(self)
        }

        fn decode_remote_reply(
            src: &mut &[u8],
            ctx: &mut DecodeCtx<'_>,
        ) -> Result<u32, ActorError> {
            u32::wire_decode(src, ctx)
        }
    }

    impl RemoteProtocol for EchoProto {
        fn encode_variant(
            msg: &Self,
            dst: &mut BytesMut,
            ctx: &mut EncodeCtx<'_>,
        ) -> Result<VariantId, ActorError> {
            match msg {
                Self::Echo(SlowEcho(v)) => {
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
            Ok(Self::Echo(SlowEcho(u32::wire_decode(src, ctx)?)))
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
            let val = reply
                .downcast_ref::<u32>()
                .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?;
            val.wire_encode(dst, ctx)
        }
    }

    struct HeldEchoActor {
        release: Arc<Notify>,
        entered: Arc<Notify>,
        held: Option<(u32, ResponsePromise<u32>)>,
    }

    impl Actor for HeldEchoActor {
        type Protocol = EchoProto;
    }

    impl HandlerDispatch for HeldEchoActor {
        const IS_SYNC: bool = false;

        fn dispatch_sync(
            &mut self,
            _ctx: &mut Context<Self>,
            _payload: Payload<EchoProto>,
            _reply: Option<RawReplyRoute>,
        ) {
        }

        async fn dispatch_async(
            &mut self,
            _ctx: &mut Context<Self>,
            payload: Payload<EchoProto>,
            reply: Option<RawReplyRoute>,
        ) {
            if let Payload::Owned(EchoProto::Echo(SlowEcho(v))) = payload {
                let promise = ResponsePromise::<u32>::from_raw_route(reply);
                self.held = Some((v, promise));
                self.entered.notify_waiters();
                self.release.notified().await;
                if let Some((val, p)) = self.held.take() {
                    p.deliver(val + 1000);
                }
            }
        }
    }

    fn sys_node(id: u64, nonce: u64) -> ActorSystem {
        let cfg = ActorSystemConfig {
            application_id: ApplicationId::new(230),
            node_id_generator: Some(DeterministicIdentityGenerator::new(id, nonce).into_arc()),
            ..Default::default()
        };
        ActorSystem::new(cfg).unwrap()
    }

    #[tokio::test]
    async fn deferred_unwatch_during_last_ref_handoff_does_not_orphan_wait_actor_done() {
        use std::sync::atomic::Ordering;
        let a = sys_node(1, 100);
        let b = sys_node(2, 200);
        let ep = b
            .open(ListenConfig::tcp(SocketAddr::from(([127, 0, 0, 1], 0))))
            .await
            .unwrap();
        let actor = b
            .spawn_ready(HeldEchoActor {
                release: Arc::new(Notify::new()),
                entered: Arc::new(Notify::new()),
                held: None,
            })
            .await
            .unwrap();
        b.publish(actor.clone(), ep).await.unwrap();
        let proxy = a.remote_actor::<EchoProto>(ep.addr).await.unwrap();
        let addr = proxy.addr();
        let registry = a.remote_manager().proxy_registry();
        let pcb = registry.get_existing(addr).unwrap();
        let conn = a.remote_manager().get_connection(b.node_id()).unwrap();
        let deadline = Duration::from_secs(2);

        // Model the exact gap between the last proxy's fetch_sub and
        // maybe_unwatch_and_gc acquiring the registry. An old unwatch is
        // already in flight for the same address and export generation.
        assert_eq!(pcb.strong_refs.fetch_sub(1, Ordering::AcqRel), 1);
        pcb.dispatch_deferred_control(Some(super::DeferredControl::unwatch(
            registry,
            Some((conn.peer_nonce(), conn.session_id())),
            addr.actor_id,
            pcb.export_gen,
        )));
        pcb.strong_refs.fetch_add(1, Ordering::Relaxed);
        // Ping on the same control FIFO is a fence for the server's watcher set.
        conn.measure_ping_rtt(deadline).await.unwrap();
        assert_eq!(
            b.remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(addr.actor_id, a.node_id(),),
            Some((pcb.export_gen, true))
        );

        {
            let mut cancelled = Box::pin(a.wait_actor_done(addr));
            std::future::poll_fn(|cx| {
                assert!(cancelled.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        assert!(pcb.state.lock().unwrap().monitors.is_empty());
        let mut wait = Box::pin(a.wait_actor_done(addr));
        std::future::poll_fn(|cx| {
            assert!(wait.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(proxy);
        b.unpublish(&actor).unwrap();
        tokio::time::timeout(deadline, wait).await.unwrap();
        assert_eq!(registry.len(), 0);
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn spoofed_response_from_wrong_peer_is_dropped_and_proxy_unwatch_cleans_server() {
        let sys_a = sys_node(1, 100);
        let sys_b = sys_node(2, 200);
        let sys_c = sys_node(3, 300);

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

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let b_actor = sys_b
            .spawn_ready(HeldEchoActor {
                release: Arc::clone(&release),
                entered: Arc::clone(&entered),
                held: None,
            })
            .await
            .unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

        // Connect C -> A so C holds a live authenticated connection to A!
        let _ = sys_c.connect(ep_a.addr).await.unwrap();
        let conn_c_to_a = sys_c
            .remote_manager()
            .get_connection(sys_a.node_id())
            .unwrap();
        conn_c_to_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("C->A connection barrier");

        // A looks up B's default actor (sends ONE ProxyWatch!)
        let proxy_b = sys_a.remote_actor::<EchoProto>(ep_b.addr).await.unwrap();
        assert_eq!(sys_a.remote_manager().proxy_registry().len(), 1);

        // A's AsyncClient issues a real request to B (message_id == 1, expected_peer == Node 2!)
        let client = sys_a.async_client();
        let req_fut = client
            .mail(SlowEcho(42))
            .request(&proxy_b, Duration::from_secs(5));
        entered.notified().await;

        // Node C (wrong peer Node 3!) injects a FORGED ResponseOk targeting A's client ActorId & MessageId 1!
        let mut forged_payload = BytesMut::new();
        let mut enc_c = EncodeCtx::new(&sys_c);
        999_999u32
            .wire_encode(&mut forged_payload, &mut enc_c)
            .unwrap();
        conn_c_to_a
            .send_control_frame(&WireFrame::ResponseOk(ResponseOkFrame {
                source_actor: None,
                dest_actor: client.addr().actor_id,
                message_id: MessageId::from_raw(1),
                priority: Priority::High,
                payload: forged_payload.freeze(),
            }))
            .unwrap();

        // Deterministic FIFO barrier guarantees A processed & rejected the forged frame!
        conn_c_to_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("C->A barrier after forged ResponseOk");

        // Now release B's authentic reply (42 + 1000 == 1042)!
        release.notify_waiters();
        let authentic = req_fut.await.expect("authentic reply from B");
        assert_eq!(
            authentic, 1042,
            "forged response from wrong peer C MUST be discarded in O(1)"
        );

        // Verify ProxyUnwatch: monitor proxy, demonitor, drop all refs -> ProxyRegistry shrinks to 0!
        let mid = client.monitor(&proxy_b);
        drop(proxy_b);
        // Monitor still holds proxy alive in ProxyRegistry!
        assert_eq!(sys_a.remote_manager().proxy_registry().len(), 1);
        client.demonitor(mid);
        // Now refs == 0 && monitors == 0 -> ProxyUnwatch sent & ProxyRegistry evicted!
        assert_eq!(sys_a.remote_manager().proxy_registry().len(), 0);

        // Also test wrong-target unknown MessageId dropped cleanly without breaking the connection!
        conn_c_to_a
            .send_control_frame(&WireFrame::ResponseOk(ResponseOkFrame {
                source_actor: None,
                dest_actor: client.addr().actor_id,
                message_id: MessageId::from_raw(99999),
                priority: Priority::Normal,
                payload: Bytes::from_static(b"junk"),
            }))
            .unwrap();
        // Deterministic Ping/Pong barrier proves A processed it cleanly and kept C live.
        conn_c_to_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("C->A connection must remain healthy after unknown MessageId");
        assert!(
            sys_a
                .remote_manager()
                .get_connection(sys_c.node_id())
                .is_some(),
            "unknown MessageId response must be silently discarded without killing peer connection"
        );

        sys_c.shutdown().await.unwrap();
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn c2_stale_or_retired_conn_cannot_regress_ready_proxy_and_ready_promotes_connecting() {
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

        use super::{ProxyConnState, WireActorRef};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, InstanceNonce, NodeId};
        use crate::remote::AdvertisedEndpoint;
        use crate::remote::connection::ConnectionHandle;
        use crate::remote::frame::FrameDecoder;
        use crate::remote::transport::TransportStream;

        let sys_a = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(11, 1100))),
            ..ActorSystemConfig::default()
        })
        .unwrap();

        let peer_node = NodeId::new(22);
        let peer_nonce = InstanceNonce::new(2201);
        let make_conn = |attempt_id: u64, seq: u64| {
            let sys = sys_a.clone();
            async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let (cli, _srv) =
                    tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
                let max_frame = sys.config().max_frame_size;
                let conn = ConnectionHandle::spawn_with_install_seq(
                    sys,
                    peer_node,
                    peer_nonce,
                    attempt_id,
                    seq,
                    true,
                    TransportStream::Plain(cli.unwrap()),
                    FrameDecoder::new(max_frame),
                    Arc::new(|_, _| {}),
                    Arc::new(|_, _, _| {}),
                );
                (conn, _srv.unwrap().0)
            }
        };

        let (conn1, _srv1) = make_conn(1, 1).await;
        let (conn2, _srv2) = make_conn(2, 2).await;

        let registry = sys_a.remote_manager().proxy_registry();
        let addr1 = ActorAddr::new(peer_node, ActorId::new(501));
        let wire1 = WireActorRef {
            addr: addr1,
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::new(1),
            endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9999".parse().unwrap()),
            advertised_host: None,
        };

        // 1. Create Connecting proxy, then call `get_or_create_ready_proxy` with `conn1`:
        //    must promote the existing Connecting proxy to Ready(conn1) (M-proxy fix).
        let (connecting_ref, is_conn) = registry
            .get_or_create_connecting_proxy::<EchoProto>(
                &sys_a,
                wire1.clone(),
                EchoProto::encode_remote_variant,
            )
            .unwrap();
        assert!(is_conn);
        let ready_ref = registry
            .get_or_create_ready_proxy::<EchoProto>(
                &sys_a,
                wire1.clone(),
                Arc::clone(&conn1),
                EchoProto::encode_remote_variant,
            )
            .unwrap();
        let pcb1 = registry
            .proxies
            .lock()
            .unwrap()
            .get(&addr1)
            .cloned()
            .unwrap();
        {
            let st = pcb1.state.lock().unwrap();
            assert!(
                matches!(&st.conn, ProxyConnState::Ready(c) if c.attempt_id() == 1),
                "get_or_create_ready_proxy must promote existing Connecting proxy to Ready(conn1)"
            );
        }

        // 2. Promote to newer `conn2` (install_seq = 2 > 1).
        registry.promote_connecting_for_peer(peer_node, Arc::clone(&conn2));
        {
            let st = pcb1.state.lock().unwrap();
            assert!(matches!(&st.conn, ProxyConnState::Ready(c) if c.attempt_id() == 2));
        }

        // 3. Stale `conn1` (install_seq = 1 < 2) MUST NOT regress `pcb1` back to `conn1`!
        registry.promote_connecting_for_peer(peer_node, Arc::clone(&conn1));
        {
            let st = pcb1.state.lock().unwrap();
            assert!(
                matches!(&st.conn, ProxyConnState::Ready(c) if c.attempt_id() == 2),
                "C2: lower install_seq conn MUST NOT regress newer Ready proxy"
            );
        }

        // 4. Retired/closed `conn1` MUST NOT touch `pcb1` OR kill a fresh Connecting proxy `pcb2`!
        let addr2 = ActorAddr::new(peer_node, ActorId::new(502));
        let wire2 = WireActorRef {
            addr: addr2,
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::new(1),
            endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9999".parse().unwrap()),
            advertised_host: None,
        };
        let (connecting_ref2, _) = registry
            .get_or_create_connecting_proxy::<EchoProto>(
                &sys_a,
                wire2,
                EchoProto::encode_remote_variant,
            )
            .unwrap();
        let pcb2 = registry
            .proxies
            .lock()
            .unwrap()
            .get(&addr2)
            .cloned()
            .unwrap();
        conn1.retire_writes();
        conn1.close();
        registry.promote_connecting_for_peer(peer_node, Arc::clone(&conn1));
        assert!(
            pcb1.closed_reason().is_none(),
            "C2: stale closed conn promotion must not close newer Ready proxy"
        );
        assert!(
            pcb2.closed_reason().is_none(),
            "C2: stale closed conn promotion must not kill fresh Connecting proxy"
        );

        // 5. H5: dropping all strong refs on Ready proxy seals it (`Unreachable`),
        //    clears `ready_conn`, and fires `on_terminate` hooks!
        let term_fired = Arc::new(AtomicBool::new(false));
        let term_fired_cl = Arc::clone(&term_fired);
        let _hook = pcb1.attach_on_terminate(move |reason| {
            if *reason == crate::error::ExitReason::Unreachable {
                term_fired_cl.store(true, AtomicOrdering::Release);
            }
        });
        drop(connecting_ref);
        drop(ready_ref);
        assert_eq!(
            pcb1.closed_reason(),
            Some(crate::error::ExitReason::Unreachable),
            "H5: evicted Ready proxy must transition to Closed(Unreachable)"
        );
        assert!(
            pcb1.ready_conn.read().unwrap().is_none(),
            "H5: evicted Ready proxy must clear ready_conn to drop Arc<ConnectionHandle>"
        );
        assert!(
            term_fired.load(AtomicOrdering::Acquire),
            "H5: evicted Ready proxy must fire on_terminate callbacks"
        );

        drop(connecting_ref2);
        conn2.close();
        sys_a.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn h7_send_control_frame_confirmed_until_obeys_single_total_timeout() {
        use std::time::Instant;

        use crate::id::{ActorId, InstanceNonce, NodeId};
        use crate::remote::connection::ConnectionHandle;
        use crate::remote::frame::FrameDecoder;
        use crate::remote::transport::TransportStream;

        let cfg = ActorSystemConfig {
            max_frame_size: 4 * 1024 * 1024,
            ..ActorSystemConfig::default()
        };
        let sys = ActorSystem::new(cfg).unwrap();

        // Constrain socket buffers on both ends and NEVER read on the server so
        // `write_all` blocks after the writer commits to the confirmed frame.
        let srv_sock = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = srv_sock.set_recv_buffer_size(4096);
        srv_sock.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = srv_sock.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();

        let cli_sock = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = cli_sock.set_send_buffer_size(4096);
        let (cli_res, srv_res) = tokio::join!(cli_sock.connect(addr), listener.accept());
        let _stalled_srv = srv_res.unwrap().0;

        let max_frame = sys.config().max_frame_size;
        let conn = ConnectionHandle::spawn(
            sys.clone(),
            NodeId::new(99),
            InstanceNonce::new(9901),
            1,
            true,
            TransportStream::Plain(cli_res.unwrap()),
            FrameDecoder::new(max_frame),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        // Pre-fill the kernel TCP send + recv window with an unconfirmed control frame
        // so the subsequent confirmed frame stalls in `write_all` right after commit.
        let filler = WireFrame::ResponseOk(ResponseOkFrame {
            source_actor: None,
            dest_actor: ActorId::new(1),
            message_id: MessageId::from_raw(1),
            priority: Priority::High,
            payload: Bytes::from(vec![0xABu8; 512 * 1024]),
        });
        let _ = conn.send_control_frame(&filler);
        tokio::time::sleep(Duration::from_millis(15)).await;

        let big_confirmed = WireFrame::ResponseOk(ResponseOkFrame {
            source_actor: None,
            dest_actor: ActorId::new(1),
            message_id: MessageId::from_raw(2),
            priority: Priority::High,
            payload: Bytes::from(vec![0xCDu8; 1024 * 1024]),
        });
        let (_cancel_tx, mut cancel_rx) = tokio::sync::watch::channel(None);
        let timeout = Duration::from_millis(120);
        let start = Instant::now();
        let res = conn
            .send_control_frame_confirmed_until(&big_confirmed, timeout, &mut cancel_rx)
            .await;
        let elapsed = start.elapsed();

        assert_eq!(res.unwrap_err().code, ErrorCode::RequestTimeout);
        assert!(
            elapsed >= Duration::from_millis(95) && elapsed < Duration::from_millis(230),
            "H7: confirmed write timeout must stay within single total budget (~120ms, never 2x=240ms); elapsed={elapsed:?}"
        );

        conn.close();
        sys.shutdown().await.unwrap();
    }

    #[test]
    fn oversized_alignment_offset_is_ignored() {
        let plan = super::WireEncodePlan::new(Some(8192), Some((usize::MAX, 0)));
        let buf = super::prepare_outbound_wire_buf(54, 192, 65536, plan);
        assert!(buf.is_empty());
        assert!(buf.capacity() >= 54 + 8192);

        for hint in [65536, usize::MAX] {
            let plan = super::WireEncodePlan::new(Some(hint), Some((12, 0)));
            let buf = super::prepare_outbound_wire_buf(54, 192, 65536, plan);
            assert!(buf.is_empty());
            assert_eq!(buf.capacity(), 192);
        }
    }

    #[test]
    fn prepare_outbound_wire_buf_achieves_exact_32b_relative_alignment() {
        for frame_hdr_len in [32usize, 46, 54] {
            for body_off in [4usize, 12, 20] {
                for src_mod in 0u8..32 {
                    let plan = super::WireEncodePlan::new(
                        Some(body_off + 8192),
                        Some((body_off, src_mod)),
                    );
                    let buf = super::prepare_outbound_wire_buf(frame_hdr_len, 192, 64 * 1024, plan);
                    assert!(buf.is_empty());
                    assert!(buf.capacity() >= frame_hdr_len + body_off + 8192);
                    let dst_mod = (buf.as_ptr().addr() + frame_hdr_len + body_off) & 31;
                    assert_eq!(dst_mod, usize::from(src_mod));
                }
            }
        }
    }

    #[tokio::test]
    async fn r4_proxy_registry_validates_protocol_version_and_codec_id() {
        #[derive(Clone, Debug)]
        enum EchoProtoV2 {
            Echo(u32),
        }
        impl Protocol for EchoProtoV2 {
            const WIRE_NAME: &'static str = EchoProto::WIRE_NAME;
            const PROTOCOL_ID: ProtocolId = EchoProto::PROTOCOL_ID;
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(2);
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Echo(0),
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
        impl RemoteProtocol for EchoProtoV2 {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                let Self::Echo(v) = msg;
                v.wire_encode(dst, ctx)?;
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Echo(u32::wire_decode(src, ctx)?))
            }
        }

        #[derive(Clone, Debug)]
        enum EchoProtoWrongCodec {
            Echo(u32),
        }
        impl Protocol for EchoProtoWrongCodec {
            const WIRE_NAME: &'static str = EchoProto::WIRE_NAME;
            const PROTOCOL_ID: ProtocolId = EchoProto::PROTOCOL_ID;
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Echo(0),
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
        impl RemoteProtocol for EchoProtoWrongCodec {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                let Self::Echo(v) = msg;
                v.wire_encode(dst, ctx)?;
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Echo(u32::wire_decode(src, ctx)?))
            }
        }

        struct SimpleEchoActor;
        impl Actor for SimpleEchoActor {
            type Protocol = EchoProto;
        }
        impl HandlerDispatch for SimpleEchoActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
        }

        let srv = sys_node(81, 8100);
        let cli = sys_node(82, 8200);
        let ep = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let actor = srv.spawn_ready(SimpleEchoActor).await.unwrap();
        srv.publish(actor.clone(), ep).await.unwrap();

        let proxy = cli.remote_actor::<EchoProto>(ep.addr).await.unwrap();
        let remote_addr = proxy.addr();
        let proxies = cli.remote_manager().proxy_registry();

        // Matching `(ProtocolId, ProtocolVersion, CodecId)` succeeds.
        assert!(cli.find::<EchoProto>(remote_addr).is_some());

        // Same `ProtocolId` with different `ProtocolVersion` or `CodecId` MUST be rejected (`R4`).
        assert!(cli.find::<EchoProtoV2>(remote_addr).is_none());
        assert!(cli.find::<EchoProtoWrongCodec>(remote_addr).is_none());

        let conn = cli
            .remote_manager()
            .get_connection(srv.node_id())
            .expect("active peer connection");
        let wire = crate::codec::WireActorRef {
            addr: remote_addr,
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: crate::id::ExportGeneration::INITIAL,
            endpoint: ep,
            advertised_host: None,
        };
        assert_eq!(
            proxies
                .get_or_create_ready_proxy::<EchoProtoV2>(
                    &cli,
                    wire.clone(),
                    Arc::clone(&conn),
                    EchoProtoV2::encode_remote_variant,
                )
                .unwrap_err()
                .code,
            ErrorCode::ProtocolMismatch
        );
        assert_eq!(
            proxies
                .get_or_create_ready_proxy::<EchoProtoWrongCodec>(
                    &cli,
                    wire.clone(),
                    conn,
                    EchoProtoWrongCodec::encode_remote_variant,
                )
                .unwrap_err()
                .code,
            ErrorCode::ProtocolMismatch
        );
        assert_eq!(
            proxies
                .get_or_create_routed_proxy::<EchoProtoWrongCodec>(
                    &cli,
                    wire.clone(),
                    EchoProtoWrongCodec::encode_remote_variant,
                )
                .unwrap_err()
                .code,
            ErrorCode::ProtocolMismatch
        );
        assert_eq!(
            proxies
                .get_or_create_connecting_proxy::<EchoProtoV2>(
                    &cli,
                    wire,
                    EchoProtoV2::encode_remote_variant,
                )
                .unwrap_err()
                .code,
            ErrorCode::ProtocolMismatch
        );

        drop(proxy);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn wl_b6_proxy_terminate_and_gc_survive_panicking_callbacks() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::error::ExitReason;

        struct PanicTestEchoActor;
        impl Actor for PanicTestEchoActor {
            type Protocol = EchoProto;
        }
        impl HandlerDispatch for PanicTestEchoActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
        }

        let srv = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let ep = srv
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ep_b = srv
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let actor_a = srv.spawn_ready(PanicTestEchoActor).await.unwrap();
        let actor_b = srv.spawn_ready(PanicTestEchoActor).await.unwrap();
        srv.publish(actor_a.clone(), ep).await.unwrap();
        srv.publish(actor_b.clone(), ep_b).await.unwrap();

        // 1. `ProxyControlBlock::terminate` must survive a panicking monitor callback
        //    and a panicking `on_terminate` callback, still notifying all remaining ones.
        let proxy_a = cli.remote_actor::<EchoProto>(ep.addr).await.unwrap();
        let pcb_a = cli
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_a.addr())
            .expect("proxy_a tracked");

        let mon_ok = Arc::new(AtomicBool::new(false));
        let mon_ok_c = Arc::clone(&mon_ok);
        let term_ok = Arc::new(AtomicBool::new(false));
        let term_ok_c = Arc::clone(&term_ok);

        pcb_a.install_monitor_callback(
            crate::actor::lifecycle::allocate_monitor_id(),
            Priority::Normal,
            Box::new(|_, _| panic!("deliberate monitor callback panic")),
        );
        pcb_a.install_monitor_callback(
            crate::actor::lifecycle::allocate_monitor_id(),
            Priority::Normal,
            Box::new(move |_, _| mon_ok_c.store(true, Ordering::SeqCst)),
        );
        let _ = pcb_a.attach_on_terminate(|_| panic!("deliberate terminate callback panic"));
        let _ = pcb_a.attach_on_terminate(move |_| term_ok_c.store(true, Ordering::SeqCst));

        pcb_a.terminate(ExitReason::Normal);
        assert!(
            mon_ok.load(Ordering::SeqCst),
            "remaining monitor callback must run even if an earlier callback panics"
        );
        assert!(
            term_ok.load(Ordering::SeqCst),
            "remaining on_terminate callback must run even if an earlier callback panics"
        );

        // 2. `ProxyControlBlock::maybe_unwatch_and_gc` must also survive panicking
        //    `on_terminate` callbacks and invoke all remaining ones.
        let proxy_b = cli.remote_actor::<EchoProto>(ep_b.addr).await.unwrap();
        let pcb_b = cli
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .expect("proxy_b tracked");
        let gc_ok = Arc::new(AtomicBool::new(false));
        let gc_ok_c = Arc::clone(&gc_ok);
        let _ = pcb_b.attach_on_terminate(|_| panic!("deliberate gc callback panic"));
        let _ = pcb_b.attach_on_terminate(move |_| gc_ok_c.store(true, Ordering::SeqCst));

        drop(proxy_b);
        assert!(
            gc_ok.load(Ordering::SeqCst),
            "remaining on_terminate callback must run during maybe_unwatch_and_gc"
        );

        drop(proxy_a);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mb_b1_connecting_proxy_send_async_wakes_immediately_on_promotion() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::protocol::OneWayMessage;
        use crate::request::anon_mail;

        struct EchoTell(u32);
        impl OneWayMessage<EchoProto> for EchoTell {
            fn into_protocol(self) -> EchoProto {
                EchoProto::Echo(SlowEcho(self.0))
            }
        }

        struct CountEchoActor {
            received: Arc<AtomicUsize>,
        }
        impl Actor for CountEchoActor {
            type Protocol = EchoProto;
        }
        impl HandlerDispatch for CountEchoActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
                self.received.fetch_add(1, Ordering::AcqRel);
            }
            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<EchoProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
                self.received.fetch_add(1, Ordering::AcqRel);
            }
        }

        let srv = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig {
            max_write_queue_frames: 2,
            ..Default::default()
        })
        .unwrap();

        let ep = srv
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let received = Arc::new(AtomicUsize::new(0));
        let target = srv
            .spawn_ready(CountEchoActor {
                received: Arc::clone(&received),
            })
            .await
            .unwrap();
        srv.publish(target.clone(), ep).await.unwrap();

        // Construct a real `Connecting` proxy before `cli` dials `srv`, then fill its
        // exact 2-frame connecting quota so the 3rd `send_async()` parks inside
        // `WaitTarget::Connecting` (`enter_async_bytes`).
        let wire = crate::codec::WireActorRef {
            addr: target.addr(),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: crate::id::ExportGeneration::INITIAL,
            endpoint: ep,
            advertised_host: None,
        };
        let (connecting_ref, is_connecting) = cli
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<EchoProto>(
                &cli,
                wire,
                EchoProto::encode_remote_variant,
            )
            .unwrap();
        assert!(is_connecting);

        anon_mail(EchoTell(1)).send(&connecting_ref).unwrap();
        anon_mail(EchoTell(2)).send(&connecting_ref).unwrap();

        let send_ref = connecting_ref.clone();
        let parked_sender =
            tokio::spawn(async move { anon_mail(EchoTell(3)).send_async(&send_ref).await });

        // Wait deterministically until the async sender is registered on the
        // `Connecting` space slot (zero magic sleeps).
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while cli
            .remote_manager()
            .proxy_registry()
            .connecting_space_slot(srv.node_id())
            .waiter_count()
            == 0
            && tokio::time::Instant::now() < wait_deadline
        {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            cli.remote_manager()
                .proxy_registry()
                .connecting_space_slot(srv.node_id())
                .waiter_count(),
            1
        );

        // Establish the real TCP connection to `srv`: `promote_connecting_for_peer`
        // calls `notify_connecting_space` -> `notify_released(usize::MAX)`.
        // Before `MB-B1`, `parked_sender` hung forever; with `MB-B1`, it wakes immediately!
        let _ready_ref = cli.remote_actor::<EchoProto>(ep.addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), parked_sender)
            .await
            .expect("MB-B1: parked Connecting send_async must wake immediately on promotion")
            .unwrap()
            .unwrap();
        assert_eq!(
            cli.remote_manager()
                .proxy_registry()
                .connecting_space_slot(srv.node_id())
                .waiter_count(),
            0
        );
        assert_eq!(
            cli.remote_manager()
                .proxy_registry()
                .connecting_space_slot(srv.node_id())
                .async_byte_waiter_count(),
            0
        );

        let deliver_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while received.load(Ordering::Acquire) < 3 && tokio::time::Instant::now() < deliver_deadline
        {
            tokio::task::yield_now().await;
        }
        assert_eq!(received.load(Ordering::Acquire), 3);

        drop(connecting_ref);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2_b3_b4_b14_b15_b16_b18_p2_p4_proxy_regressions() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrd};

        use super::{ProxyConnState, WireActorRef};
        use crate::error::{ExitReason, RequestError, SendError};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, InstanceNonce, NodeId};
        use crate::protocol::OneWayMessage;
        use crate::remote::AdvertisedEndpoint;
        use crate::remote::connection::{ConnectionHandle, OutboundFrame};
        use crate::remote::frame::FrameDecoder;
        use crate::remote::transport::TransportStream;

        // ── 1. `W2-B3`: Parked `send_async` & `send_blocking_timeout` on a saturated
        //    `Ready` connection MUST wake immediately when `ProxyDown` terminates the
        //    proxy while the TCP connection stays open and full! ────────────────────
        {
            let cfg = ActorSystemConfig {
                node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(201, 2010))),
                max_frame_size: 1024 * 1024,
                max_write_queue_frames: 1,
                max_write_queue_bytes: 1024 * 1024,
                ..ActorSystemConfig::default()
            };
            let sys = ActorSystem::new(cfg).unwrap();

            let srv_sock = tokio::net::TcpSocket::new_v4().unwrap();
            let _ = srv_sock.set_recv_buffer_size(4096);
            srv_sock.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = srv_sock.listen(1).unwrap();
            let addr = listener.local_addr().unwrap();
            let cli_sock = tokio::net::TcpSocket::new_v4().unwrap();
            let _ = cli_sock.set_send_buffer_size(4096);
            let (cli_res, srv_res) = tokio::join!(cli_sock.connect(addr), listener.accept());
            let _stalled_srv = srv_res.unwrap().0;

            let peer_node = NodeId::new(202);
            let conn = ConnectionHandle::spawn_with_install_seq(
                sys.clone(),
                peer_node,
                InstanceNonce::new(2020),
                1,
                1,
                true,
                TransportStream::Plain(cli_res.unwrap()),
                FrameDecoder::new(sys.config().max_frame_size),
                Arc::new(|_, _| {}),
                Arc::new(|_, _, _| {}),
            );

            // Saturate kernel send/recv buffers AND the 1-frame business queue.
            let big = Bytes::from(vec![0x11u8; 256 * 1024]);
            let _ = conn.send_control_frame(&WireFrame::ResponseOk(ResponseOkFrame {
                source_actor: None,
                dest_actor: ActorId::new(1),
                message_id: MessageId::from_raw(1),
                priority: Priority::High,
                payload: big.clone(),
            }));
            // Pump until `try_send_business_bytes` reports `WriteQueueFull`.
            let sat_dl = tokio::time::Instant::now() + Duration::from_secs(3);
            while conn
                .try_send_business_bytes(Bytes::from(vec![0x22u8; 64 * 1024]), Priority::Normal)
                .is_ok()
                && tokio::time::Instant::now() < sat_dl
            {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                conn.try_send_business_bytes(Bytes::from(vec![0x22u8; 16]), Priority::Normal),
                Err(SendError::WriteQueueFull),
                "connection business queue must be saturated"
            );

            let wire = WireActorRef {
                addr: ActorAddr::new(peer_node, ActorId::new(500)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: AdvertisedEndpoint::tcp(addr),
                advertised_host: None,
            };
            let proxy_ref = sys
                .remote_manager()
                .proxy_registry()
                .get_or_create_ready_proxy(
                    &sys,
                    wire,
                    Arc::clone(&conn),
                    EchoProto::encode_remote_variant,
                )
                .unwrap();
            let pcb = sys
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_ref.addr())
                .unwrap();

            // Spawn both an async waiter AND a blocking-thread waiter parked on `conn`.
            let pcb_async = Arc::clone(&pcb);
            let async_waiter = tokio::spawn(async move {
                pcb_async
                    .send_encoded_frame_async(
                        Priority::Normal,
                        OutboundFrame::Contiguous(Bytes::from_static(b"0123456789abcdef")),
                        None,
                        Some(Duration::from_secs(10)),
                        None,
                    )
                    .await
            });
            let pcb_blk = Arc::clone(&pcb);
            let sys_blk = sys.clone();
            let blk_waiter = std::thread::spawn(move || {
                pcb_blk.send_encoded_frame_blocking_timeout(
                    Priority::Normal,
                    OutboundFrame::Contiguous(Bytes::from_static(b"0123456789abcdef")),
                    &sys_blk,
                    Duration::from_secs(10),
                    None,
                )
            });

            let wdl = tokio::time::Instant::now() + Duration::from_secs(3);
            while conn.write_space_slot().waiter_count() < 2 && tokio::time::Instant::now() < wdl {
                tokio::task::yield_now().await;
            }
            assert_eq!(conn.write_space_slot().waiter_count(), 2);

            // Terminate ONLY the proxy (underlying `conn` remains OPEN and FULL!).
            pcb.terminate(ExitReason::Normal);

            let async_res = tokio::time::timeout(Duration::from_secs(2), async_waiter)
                .await
                .expect("W2-B3: async waiter must wake immediately on proxy terminate")
                .unwrap();
            assert_eq!(async_res, Err(SendError::ActorStopped));

            let blk_res = tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || blk_waiter.join().unwrap()),
            )
            .await
            .expect("W2-B3: blocking waiter must wake immediately on proxy terminate")
            .unwrap();
            assert_eq!(blk_res, Err(SendError::ActorStopped));

            conn.close();
            drop(proxy_ref);
            sys.shutdown().await.unwrap();
        }

        // ── 2. `W2-B4`, `W2-B14`, `W2-B18` (Connecting kill dedup + control cap) ──
        {
            let cfg = ActorSystemConfig {
                node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(211, 2110))),
                allow_indirect_routing: true,
                max_write_queue_frames: 64,
                ..ActorSystemConfig::default()
            };
            let sys = ActorSystem::new(cfg).unwrap();
            let registry = sys.remote_manager().proxy_registry();
            let peer_node = NodeId::new(212);
            let dummy_ep = AdvertisedEndpoint::tcp("127.0.0.1:45001".parse().unwrap());

            // `W2-B4`: Creating a `Routed` proxy when no route is live must immediately
            // terminate it with `NoRouteToReceivingNode` (never leaving a zombie `Routed` proxy).
            let wire_routed = WireActorRef {
                addr: ActorAddr::new(peer_node, ActorId::new(601)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: dummy_ep,
                advertised_host: None,
            };
            let dead_routed = registry
                .get_or_create_routed_proxy(&sys, wire_routed, EchoProto::encode_remote_variant)
                .unwrap();
            assert!(
                dead_routed.is_closed(),
                "W2-B4: Routed proxy without live route must terminate immediately"
            );
            assert_eq!(registry.len(), 0);
            drop(dead_routed);

            // `W2-B18`: Spamming `kill()` 2,000× on a `Connecting` proxy deduplicates
            // into `pending_kill = true` (0 growth in `pending_controls`), AND
            // non-kill `pending_controls` enforces its bounded cap (`max(frames, 256)`).
            let wire_conn = WireActorRef {
                addr: ActorAddr::new(peer_node, ActorId::new(602)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: dummy_ep,
                advertised_host: None,
            };
            let (conn_proxy, is_conn) = registry
                .get_or_create_connecting_proxy(&sys, wire_conn, EchoProto::encode_remote_variant)
                .unwrap();
            assert!(is_conn);
            let pcb = registry.get_existing(conn_proxy.addr()).unwrap();
            for _ in 0..2_000 {
                pcb.kill();
            }
            {
                let st = pcb.state.lock().unwrap();
                match &st.conn {
                    ProxyConnState::Connecting {
                        pending_controls,
                        pending_kill,
                        ..
                    } => {
                        assert!(*pending_kill, "W2-B18: pending_kill must be set");
                        assert_eq!(
                            pending_controls.len(),
                            0,
                            "W2-B18: repeated KillActor must deduplicate with 0 pending_controls growth"
                        );
                    }
                    _ => panic!("expected Connecting"),
                }
            }
            let cap = sys.config().max_write_queue_frames.max(256);
            for i in 0..cap {
                assert!(pcb.send_control_frame(WireFrame::Ping { seq: i as u64 }));
            }
            assert!(
                !pcb.send_control_frame(WireFrame::Ping { seq: 999_999 }),
                "W2-B18: pending_controls must reject frames above bounded cap"
            );

            // `W2-B14`: Promoting `Connecting` onto an already-retired `conn1`
            // skips `conn1` so `conn2` promotes it cleanly without dropping frames.
            let make_conn = |attempt: u64, seq: u64| {
                let s = sys.clone();
                async move {
                    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let a = l.local_addr().unwrap();
                    let (c, srv) = tokio::join!(tokio::net::TcpStream::connect(a), l.accept());
                    let h = ConnectionHandle::spawn_with_install_seq(
                        s.clone(),
                        peer_node,
                        InstanceNonce::new(2120),
                        attempt,
                        seq,
                        true,
                        TransportStream::Plain(c.unwrap()),
                        FrameDecoder::new(s.config().max_frame_size),
                        Arc::new(|_, _| {}),
                        Arc::new(|_, _, _| {}),
                    );
                    (h, srv.unwrap().0)
                }
            };
            let (conn1, _s1) = make_conn(1, 1).await;
            let (conn2, _s2) = make_conn(2, 2).await;
            conn1.retire_writes();
            registry.promote_connecting_for_peer(peer_node, Arc::clone(&conn1));
            assert!(matches!(
                pcb.state.lock().unwrap().conn,
                ProxyConnState::Connecting { .. }
            ));
            registry.promote_connecting_for_peer(peer_node, Arc::clone(&conn2));
            assert!(matches!(
                pcb.state.lock().unwrap().conn,
                ProxyConnState::Ready(ref cur) if cur.attempt_id() == 2
            ));

            conn1.close();
            conn2.close();
            drop(conn_proxy);
            drop(pcb);
            sys.shutdown().await.unwrap();
        }

        // ── 3. `W2-B15`, `W2-B16`, `W2-P4`: 3-node static route (A -- B -- C)
        //    verifies: (a) `Connecting -> Routed` promotion on `add_route` (`W2-B16`),
        //    (b) routed `Request` & `ResponseOk` boundary exceeding `max_frame_size`
        //    after adding 23 B routed header returns `RequestError::Failed(FrameTooLarge)`
        //    (`W2-B15`), (c) zero-copy `split_segmented_for_routed` (`W2-P4`). ──────
        {
            static COUNT_ENCODES: AtomicUsize = AtomicUsize::new(0);

            #[derive(Clone, Debug)]
            struct BlobReq(Bytes);
            #[derive(Clone, Debug)]
            struct CountedTell(u32);
            #[derive(Clone, Debug)]
            enum RoutedTestProto {
                BlobReq(BlobReq),
                CountedTell(CountedTell),
            }
            impl Protocol for RoutedTestProto {
                const WIRE_NAME: &'static str = "raf.test.w2.routed";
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
            impl RemoteProtocol for RoutedTestProto {
                fn encode_variant(
                    msg: &Self,
                    dst: &mut BytesMut,
                    ctx: &mut EncodeCtx<'_>,
                ) -> Result<VariantId, ActorError> {
                    match msg {
                        Self::BlobReq(BlobReq(b)) => {
                            b.wire_encode(dst, ctx)?;
                            Ok(VariantId::new(1))
                        }
                        Self::CountedTell(CountedTell(v)) => {
                            COUNT_ENCODES.fetch_add(1, AtomicOrd::Relaxed);
                            v.wire_encode(dst, ctx)?;
                            Ok(VariantId::new(2))
                        }
                    }
                }
                fn decode_variant(
                    vid: VariantId,
                    src: &mut &[u8],
                    ctx: &mut DecodeCtx<'_>,
                ) -> Result<Self, ActorError> {
                    match vid.as_u32() {
                        1 => Ok(Self::BlobReq(BlobReq(Bytes::wire_decode(src, ctx)?))),
                        2 => Ok(Self::CountedTell(CountedTell(u32::wire_decode(src, ctx)?))),
                        _ => Err(ActorError::new(ErrorCode::ProtocolMismatch)),
                    }
                }
                fn encode_reply_for_variant(
                    vid: VariantId,
                    reply: &dyn std::any::Any,
                    dst: &mut BytesMut,
                    ctx: &mut EncodeCtx<'_>,
                ) -> Result<(), ActorError> {
                    if vid != VariantId::new(1) {
                        return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                    }
                    let val = reply
                        .downcast_ref::<Bytes>()
                        .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?;
                    val.wire_encode(dst, ctx)
                }
            }
            impl RequestMessage<RoutedTestProto> for BlobReq {
                type Reply = Bytes;
                const VARIANT_ID: VariantId = VariantId::new(1);
                fn into_protocol(self) -> RoutedTestProto {
                    RoutedTestProto::BlobReq(self)
                }
                fn decode_remote_reply(
                    src: &mut &[u8],
                    ctx: &mut DecodeCtx<'_>,
                ) -> Result<Bytes, ActorError> {
                    Bytes::wire_decode(src, ctx)
                }
            }
            impl OneWayMessage<RoutedTestProto> for CountedTell {
                fn into_protocol(self) -> RoutedTestProto {
                    RoutedTestProto::CountedTell(self)
                }
            }

            struct RoutedBlobActor {
                tells: Arc<AtomicUsize>,
            }
            impl Actor for RoutedBlobActor {
                type Protocol = RoutedTestProto;
            }
            impl HandlerDispatch for RoutedBlobActor {
                const IS_SYNC: bool = true;
                fn dispatch_sync(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    payload: Payload<RoutedTestProto>,
                    reply_route: Option<RawReplyRoute>,
                ) {
                    match payload.as_ref() {
                        RoutedTestProto::BlobReq(BlobReq(b)) => {
                            if let Some(route) = reply_route {
                                // Echo back a payload slightly larger than request when requested
                                // (`b[0] == 0xEE` triggers an oversized reply right in the
                                // 23-byte routed-overhead boundary window!).
                                if b.first() == Some(&0xEE) {
                                    // `max_frame_size = 1024`; response inner header = 32 B + 4 B len = 36 B;
                                    // 980 B reply -> inner 1016 B (<= 1024) but routed = 1039 B (> 1024)!
                                    route.deliver(Bytes::from(vec![0xBBu8; 980]));
                                } else {
                                    route.deliver(b.clone());
                                }
                            }
                        }
                        RoutedTestProto::CountedTell(_) => {
                            self.tells.fetch_add(1, AtomicOrd::Release);
                        }
                    }
                }
                async fn dispatch_async(
                    &mut self,
                    _: &mut Context<Self>,
                    _: Payload<RoutedTestProto>,
                    _: Option<RawReplyRoute>,
                ) {
                }
            }

            let mk_sys = |nid: u64, nonce: u64, max_frame: usize| {
                ActorSystem::new(ActorSystemConfig {
                    application_id: ApplicationId::new(717),
                    node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(
                        nid, nonce,
                    ))),
                    allow_indirect_routing: true,
                    max_frame_size: max_frame,
                    max_write_queue_frames: 64,
                    max_write_queue_bytes: 256 * 1024,
                    ..ActorSystemConfig::default()
                })
                .unwrap()
            };
            let sys_a = mk_sys(301, 3010, 1024);
            let sys_b = mk_sys(302, 3020, 1024);
            let sys_c = mk_sys(303, 3030, 1024);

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

            let tells = Arc::new(AtomicUsize::new(0));
            let c_actor = sys_c
                .spawn_ready(RoutedBlobActor {
                    tells: Arc::clone(&tells),
                })
                .await
                .unwrap();
            sys_c.publish(c_actor.clone(), ep_c).await.unwrap();

            // Connect A <-> B and B <-> C (no direct A <-> C connection).
            assert_eq!(sys_a.connect(ep_b.addr).await.unwrap(), sys_b.node_id());
            assert_eq!(sys_b.connect(ep_c.addr).await.unwrap(), sys_c.node_id());
            sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

            // `W2-B16`: Create a `Connecting` proxy on A pointing to C BEFORE adding
            // A's static route to C, buffer a tell on it, then call `add_route(C, B)`!
            let wire_c = WireActorRef {
                addr: c_actor.addr(),
                protocol_id: RoutedTestProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: ep_c,
                advertised_host: None,
            };
            let (proxy_c, is_conn) = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy(
                    &sys_a,
                    wire_c,
                    RoutedTestProto::encode_remote_variant,
                )
                .unwrap();
            assert!(is_conn);
            let ac = sys_a.async_client();
            ac.mail(CountedTell(7)).send(&proxy_c).unwrap();
            assert_eq!(tells.load(AtomicOrd::Acquire), 0);

            // Installing the route promotes `Connecting -> Routed` and flushes the tell!
            sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
            let dl = tokio::time::Instant::now() + Duration::from_secs(3);
            while tells.load(AtomicOrd::Acquire) < 1 && tokio::time::Instant::now() < dl {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                tells.load(AtomicOrd::Acquire),
                1,
                "W2-B16: add_route must promote Connecting proxy to Routed and flush queued frames"
            );

            // `W2-B15` (Request side): Request inner frame = 8 + 46 + 4 + 960 = 1018 B
            // (<= 1024 B direct limit) but routed = 1018 + 23 = 1041 B (> 1024 B limit)
            // -> MUST return `RequestError::Failed(FrameTooLarge)`, NOT `WriteQueueFull`!
            let req_oversize = ac
                .mail(BlobReq(Bytes::from(vec![0xAAu8; 960])))
                .request(&proxy_c, Duration::from_secs(3))
                .await;
            match req_oversize {
                Err(RequestError::Failed(err)) => assert_eq!(err.code, ErrorCode::FrameTooLarge),
                other => panic!(
                    "W2-B15: expected Failed(FrameTooLarge) on routed request, got {other:?}"
                ),
            }

            // `W2-B15` (Response side): Request triggers a 980 B reply (inner 1016 B <= 1024,
            // routed 1039 B > 1024) -> server MUST bounce `ResponseErr(FrameTooLarge)`
            // immediately instead of dropping the reply and stalling until timeout!
            let rep_oversize = ac
                .mail(BlobReq(Bytes::from_static(&[0xEE])))
                .request(&proxy_c, Duration::from_secs(3))
                .await;
            match rep_oversize {
                Err(RequestError::Failed(err)) => assert_eq!(err.code, ErrorCode::FrameTooLarge),
                other => {
                    panic!("W2-B15: expected Failed(FrameTooLarge) on routed reply, got {other:?}")
                }
            }

            // Normal routed RPC still succeeds cleanly!
            let ok_reply = ac
                .mail(BlobReq(Bytes::from_static(b"hello-routed")))
                .request(&proxy_c, Duration::from_secs(3))
                .await
                .unwrap();
            assert_eq!(ok_reply, Bytes::from_static(b"hello-routed"));

            // `W2-P2`: `Recipient::send_async` encodes ONCE even on backpressure!
            COUNT_ENCODES.store(0, AtomicOrd::Relaxed);
            let recip = proxy_c.recipient::<CountedTell>();
            ac.mail(CountedTell(99)).send_async(&recip).await.unwrap();
            assert_eq!(
                COUNT_ENCODES.load(AtomicOrd::Relaxed),
                1,
                "W2-P2: Recipient::send_async must encode exactly once"
            );

            // `W2-P4`: `split_segmented_for_routed` produces byte-identical wire
            // representation to `split_encoded_for_routed` on flattened bytes!
            let sys_seg = mk_sys(304, 3040, 64 * 1024);
            let tail = Bytes::from(vec![0x7Au8; 20 * 1024]);
            let mut hdr_buf = BytesMut::new();
            let mut enc = EncodeCtx::new(&sys_seg);
            let detached = WireFrame::encode_request_segmented_in_place(
                &mut hdr_buf,
                &mut enc,
                Some(ActorId::new(10)),
                ActorId::new(20),
                ExportGeneration::INITIAL,
                RoutedTestProto::PROTOCOL_ID,
                ProtocolVersion::V1,
                CodecId::RAF_BINARY,
                MessageId::from_raw(42),
                Priority::Normal,
                |dst, ctx| {
                    tail.wire_encode_tail(dst, ctx)?;
                    Ok(VariantId::new(1))
                },
            )
            .unwrap()
            .expect("20 KiB Bytes tail must detach");
            let hdr_bytes = hdr_buf.freeze();
            let (_, _, routed_hdr, routed_tail) = WireFrame::split_segmented_for_routed(
                sys_a.node_id(),
                sys_c.node_id(),
                4,
                hdr_bytes.clone(),
                detached.clone(),
                64 * 1024,
            )
            .unwrap();
            let mut flat_inner = BytesMut::with_capacity(hdr_bytes.len() + detached.len());
            flat_inner.extend_from_slice(&hdr_bytes);
            flat_inner.extend_from_slice(&detached);
            let (_, _, expected_outer, expected_body) = WireFrame::split_encoded_for_routed(
                sys_a.node_id(),
                sys_c.node_id(),
                4,
                flat_inner.freeze(),
                64 * 1024,
            )
            .unwrap();
            let mut seg_wire = BytesMut::new();
            seg_wire.extend_from_slice(&routed_hdr);
            seg_wire.extend_from_slice(&routed_tail);
            let mut flat_wire = BytesMut::new();
            flat_wire.extend_from_slice(&expected_outer);
            flat_wire.extend_from_slice(&expected_body);
            assert_eq!(seg_wire.freeze(), flat_wire.freeze());
            assert_eq!(
                routed_tail.as_ptr(),
                detached.as_ptr(),
                "W2-P4: routed tail must stay zero-copy"
            );

            drop(proxy_c);
            sys_seg.shutdown().await.unwrap();
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
            sys_c.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn w2r2_b2_b3_b4_b7_b17_p3_proxy_regressions() {
        use std::sync::Mutex;

        use crate::AdvertisedEndpoint;
        use crate::codec::WireActorRef;
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::error::{ActorError, ErrorCode, ExitReason, RequestError};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, NodeId};
        use crate::protocol::OneWayMessage;
        use crate::remote::frame::WireFrame;

        // ── 1. `W2R2-B4`: `Connecting` `pending_controls` admission cap NEVER drops
        //    `LinkRemove` or `LinkExited`, and cancels matching `LinkEstablish` in place.
        {
            let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let remote_node = NodeId::new(987_654);
            let wire = WireActorRef {
                addr: ActorAddr::new(remote_node, ActorId::new(42)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9".parse().unwrap()),
                advertised_host: None,
            };
            let (_aref, _) = sys
                .remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy::<EchoProto>(&sys, wire, EchoProto::encode_variant)
                .unwrap();
            let pcb = sys
                .remote_manager()
                .proxy_registry()
                .get_existing(ActorAddr::new(remote_node, ActorId::new(42)))
                .unwrap();
            let cap = sys.config().max_write_queue_frames.max(256);
            for i in 0..cap {
                assert!(
                    pcb.send_control_frame(WireFrame::LinkEstablish {
                        local_actor: ActorId::new(1000 + i as u64),
                        target_exported: ActorId::new(42),
                        export_gen: ExportGeneration::INITIAL,
                        link_seq: None,
                    }),
                    "LinkEstablish {i} below cap must succeed"
                );
            }
            // One more LinkEstablish MUST be rejected at cap.
            assert!(
                !pcb.send_control_frame(WireFrame::LinkEstablish {
                    local_actor: ActorId::new(999_999),
                    target_exported: ActorId::new(42),
                    export_gen: ExportGeneration::INITIAL,
                    link_seq: None,
                }),
                "W2R2-B4: LinkEstablish above cap must still be bounded"
            );
            // `LinkRemove(revoke_both = false)` for a queued LinkEstablish cancels it (net -1)!
            assert!(pcb.send_control_frame(WireFrame::LinkRemove {
                local_actor: ActorId::new(1000),
                target_exported: ActorId::new(42),
                revoke_both: false,
                link_seq: None,
            }));
            // Refill to exact cap so we test `revoke_both = true` and `LinkExited` AT cap.
            assert!(pcb.send_control_frame(WireFrame::LinkEstablish {
                local_actor: ActorId::new(888_888),
                target_exported: ActorId::new(42),
                export_gen: ExportGeneration::INITIAL,
                link_seq: None,
            }));
            // `LinkRemove(revoke_both = true)` replaces in place at cap -> succeeds!
            assert!(
                pcb.send_control_frame(WireFrame::LinkRemove {
                    local_actor: ActorId::new(1001),
                    target_exported: ActorId::new(42),
                    revoke_both: true,
                    link_seq: None,
                }),
                "W2R2-B4: LinkRemove(revoke_both=true) at cap must succeed"
            );
            // `LinkExited` at cap -> succeeds (never drops crash propagation)!
            assert!(
                pcb.send_control_frame(WireFrame::LinkExited {
                    source_actor: ActorId::new(1002),
                    target_actor: ActorId::new(42),
                    reason: ExitReason::Kill,
                    export_gen: None,
                    link_seq: None,
                }),
                "W2R2-B4: LinkExited at cap must succeed"
            );
            pcb.terminate(ExitReason::RemoteLinkUnreachable);
            sys.shutdown().await.unwrap();
        }

        // ── 2. `W2R2-B7`: Deferred `ProxyWatch` suppressed once unwatched/closed,
        //    and failed `ProxyWatch` on `get_or_create_routed_proxy` terminates proxy!
        {
            let cfg_a = ActorSystemConfig {
                allow_indirect_routing: true,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg_a).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let actor_b = sys_b
                .spawn_ready(HeldEchoActor {
                    release: Arc::new(Notify::new()),
                    entered: Arc::new(Notify::new()),
                    held: None,
                })
                .await
                .unwrap();
            sys_b.publish(actor_b.clone(), ep_b).await.unwrap();
            let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();

            // 2a. Deferred `ProxyWatch` on an already-unwatched/closed proxy must NOT
            //     send `ProxyWatch` and leak a server watcher!
            let proxy_b = sys_a
                .remote_actor::<EchoProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let b_addr = proxy_b.addr();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(b_addr)
                .unwrap();
            drop(proxy_b); // GC -> sends ProxyUnwatch & sets unwatch_sent = true + Closed
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(
                sys_b
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(b_addr.actor_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, false))
            );
            // Simulate a delayed deferred ProxyWatch arriving after GC!
            assert!(
                pcb_b.dispatch_deferred_control(Some(super::DeferredControl::watch(
                    sys_a.remote_manager().proxy_registry(),
                    Some((conn_ab.peer_nonce(), conn_ab.session_id())),
                    b_addr.actor_id,
                    ExportGeneration::INITIAL,
                )))
            );
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(
                sys_b
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(b_addr.actor_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, false)),
                "W2R2-B7: suppressed stale deferred ProxyWatch must not leak server watcher"
            );

            // 2b. `get_or_create_routed_proxy` with no live route -> `ProxyWatch` fails
            //     -> proxy is terminated immediately (never survives unwatched).
            let wire_dead = WireActorRef {
                addr: ActorAddr::new(NodeId::new(777_777), ActorId::new(55)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9".parse().unwrap()),
                advertised_host: None,
            };
            let dead_routed = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_routed_proxy::<EchoProto>(
                    &sys_a,
                    wire_dead,
                    EchoProto::encode_variant,
                )
                .unwrap();
            assert!(
                dead_routed.is_closed(),
                "W2R2-B7: routed proxy whose ProxyWatch failed must be terminated immediately"
            );

            drop(pcb_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 3. `W2R2-B2` & `W2R2-B3`: Strict FIFO on `Connecting -> Routed`
        //    promotion AND retired-conn `is_writes_disabled` termination!
        {
            struct OrderActor(Arc<Mutex<Vec<u32>>>);
            impl Actor for OrderActor {
                type Protocol = EchoProto;
            }
            impl HandlerDispatch for OrderActor {
                const IS_SYNC: bool = true;

                fn dispatch_sync(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    payload: Payload<EchoProto>,
                    reply_route: Option<RawReplyRoute>,
                ) {
                    let EchoProto::Echo(SlowEcho(v)) = match payload {
                        Payload::Owned(m) => m,
                        Payload::Shared(m) => (*m).clone(),
                    };
                    self.0.lock().unwrap().push(v);
                    if let Some(route) = reply_route {
                        ResponsePromise::<u32>::from_raw_route(Some(route)).deliver(v);
                    }
                }

                async fn dispatch_async(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    _payload: Payload<EchoProto>,
                    _reply: Option<RawReplyRoute>,
                ) {
                }
            }

            let cfg_a = ActorSystemConfig {
                allow_indirect_routing: true,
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

            let received = Arc::new(Mutex::new(Vec::<u32>::new()));
            let c_actor = sys_c
                .spawn_ready(OrderActor(Arc::clone(&received)))
                .await
                .unwrap();
            sys_c.publish(c_actor.clone(), ep_c).await.unwrap();
            let (c_gen, c_ep) = sys_c
                .remote_manager()
                .export_table()
                .export_snapshot(c_actor.addr().actor_id)
                .unwrap();
            let wire_c = WireActorRef {
                addr: c_actor.addr(),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: c_gen,
                endpoint: c_ep,
                advertised_host: None,
            };

            // Create `Connecting` proxy on A and queue frames 1..=8 before adding route.
            let (proxy_c, _) = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy::<EchoProto>(
                    &sys_a,
                    wire_c,
                    EchoProto::encode_variant,
                )
                .unwrap();
            struct OrderTell(u32);
            impl OneWayMessage<EchoProto> for OrderTell {
                fn into_protocol(self) -> EchoProto {
                    EchoProto::Echo(SlowEcho(self.0))
                }
            }
            let ac = sys_a.async_client();
            for v in 1..=8u32 {
                ac.mail(OrderTell(v)).send(&proxy_c).unwrap();
            }
            // Add live route A -> C via B: promotes `Connecting -> Routed` atomically
            // inside `pcb.state`, then immediately send frame 9..=12!
            sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
            for v in 9..=12u32 {
                ac.mail(OrderTell(v)).send(&proxy_c).unwrap();
            }
            let r13 = ac
                .mail(SlowEcho(13))
                .request(&proxy_c, Duration::from_secs(3))
                .await
                .unwrap();
            assert_eq!(r13, 13);
            let order = received.lock().unwrap().clone();
            assert_eq!(
                order,
                (1..=13u32).collect::<Vec<_>>(),
                "W2R2-B2: Connecting -> Routed promotion must preserve strict 1..=13 FIFO"
            );

            // `W2R2-B3`: `get_or_create_ready_proxy` with a retired (but not yet closed)
            // connection and NO live same-nonce replacement MUST terminate immediately
            // rather than stranding a permanent zombie `Ready(retired_conn)` proxy.
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            conn_ab.retire_writes();
            assert!(conn_ab.is_writes_retired() && !conn_ab.is_closed());
            let wire_fake_b = WireActorRef {
                addr: ActorAddr::new(sys_b.node_id(), ActorId::new(555)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: ep_b,
                advertised_host: None,
            };
            let zombie_ref = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_ready_proxy::<EchoProto>(
                    &sys_a,
                    wire_fake_b,
                    Arc::clone(&conn_ab),
                    EchoProto::encode_variant,
                )
                .unwrap();
            assert!(
                zombie_ref.is_closed(),
                "W2R2-B3: retired connection with no live replacement must terminate proxy instead of leaving zombie"
            );

            drop(proxy_c);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
            sys_c.shutdown().await.unwrap();
        }

        // ── 4. `W2R2-B17`: `RemoteReplySink::send_err` strips oversized diagnostic
        //    messages exceeding `max_frame_size` instead of hanging caller!
        {
            struct BigErrActor;
            impl Actor for BigErrActor {
                type Protocol = EchoProto;
            }
            impl HandlerDispatch for BigErrActor {
                const IS_SYNC: bool = true;

                fn dispatch_sync(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    payload: Payload<EchoProto>,
                    reply_route: Option<RawReplyRoute>,
                ) {
                    let EchoProto::Echo(SlowEcho(_)) = match payload {
                        Payload::Owned(m) => m,
                        Payload::Shared(m) => (*m).clone(),
                    };
                    if let Some(route) = reply_route {
                        let promise = ResponsePromise::<u32>::from_raw_route(Some(route));
                        promise.fail(ActorError::with_message(
                            ErrorCode::SerializationFailed,
                            "E".repeat(2048),
                        ));
                    }
                }

                async fn dispatch_async(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    _payload: Payload<EchoProto>,
                    _reply: Option<RawReplyRoute>,
                ) {
                }
            }

            let cfg_a = ActorSystemConfig {
                max_frame_size: 512,
                ..Default::default()
            };
            let cfg_b = ActorSystemConfig {
                max_frame_size: 512,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg_a).unwrap();
            let sys_b = ActorSystem::new(cfg_b).unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let b_actor = sys_b.spawn_ready(BigErrActor).await.unwrap();
            sys_b.publish(b_actor, ep_b).await.unwrap();
            let proxy_b = sys_a
                .remote_actor::<EchoProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let err = sys_a
                .async_client()
                .mail(SlowEcho(1))
                .request(&proxy_b, Duration::from_secs(2))
                .await
                .expect_err("must fail fast with stripped ResponseErr rather than timeout");
            assert!(
                matches!(err, RequestError::Failed(ref ae) if ae.code == ErrorCode::SerializationFailed),
                "W2R2-B17: expected stripped Failed(SerializationFailed), got {err:?}"
            );
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 5. `W2R2-P3`: `ProxyTable` and `ConnectingQuotasTable` shrink after empty drain.
        {
            let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let reg = sys.remote_manager().proxy_registry();
            for i in 0..120u64 {
                let peer = NodeId::new(10_000 + i);
                assert!(reg.try_reserve_connecting_quota(peer, 16, 4, 1024));
            }
            for i in 0..120u64 {
                let peer = NodeId::new(10_000 + i);
                reg.release_connecting_quota(peer, 1, 16);
            }
            {
                let q = reg.connecting_quotas.lock().unwrap();
                assert_eq!(q.map.len(), 0);
                assert_eq!(
                    q.map.capacity(),
                    0,
                    "W2R2-P3: empty ConnectingQuotasTable must shrink after >64 peak"
                );
            }
            sys.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn w2r3_b4_b5_b9_b10_b11_b14_proxy_regressions() {
        use std::sync::atomic::Ordering;

        use crate::AdvertisedEndpoint;
        use crate::codec::WireActorRef;
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::id::{ActorAddr, ActorId, ExportGeneration, MonitorId, NodeId};

        // ── 1. `W2R3-B5`: Mid-flush-retired `Connecting` proxy with `st.watch_sent == true`
        //    (A) suppresses a stale deferred `ProxyUnwatch` from an older generation, AND
        //    (B) emits its own `ProxyUnwatch` when GC'd so server watcher never leaks!
        {
            let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            struct WatcherEchoActor;
            impl Actor for WatcherEchoActor {
                type Protocol = EchoProto;
            }
            impl HandlerDispatch for WatcherEchoActor {
                const IS_SYNC: bool = true;
                fn dispatch_sync(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    _payload: Payload<EchoProto>,
                    _reply_route: Option<RawReplyRoute>,
                ) {
                }
                async fn dispatch_async(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    _payload: Payload<EchoProto>,
                    _reply_route: Option<RawReplyRoute>,
                ) {
                }
            }
            let b_actor = sys_b.spawn_ready(WatcherEchoActor).await.unwrap();
            let b_addr = b_actor.addr();
            sys_b.publish(b_actor, ep_b).await.unwrap();
            let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();

            // Register server watcher as if mid-flush `ProxyWatch` already arrived on B
            // (keyed by A's actual `instance_nonce` as observed on B's connection!).
            assert!(
                sys_b
                    .remote_manager()
                    .export_table()
                    .add_proxy_watcher(
                        b_addr.actor_id,
                        ExportGeneration::INITIAL,
                        sys_a.node_id(),
                        Some(sys_a.instance_nonce()),
                    )
                    .unwrap()
            );

            let wire_b = WireActorRef {
                addr: b_addr,
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: ep_b,
                advertised_host: None,
            };
            let (proxy_b, _) = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy::<EchoProto>(
                    &sys_a,
                    wire_b,
                    EchoProto::encode_variant,
                )
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(b_addr)
                .unwrap();
            // Simulate mid-flush retirement: `st.watch_sent = true` + `bound_session` set
            // while `st.conn` remains `ProxyConnState::Connecting`!
            let _ = pcb_b
                .bound_session
                .set((conn_ab.peer_nonce(), conn_ab.session_id()));
            pcb_b.state.lock().unwrap().watch_sent = true;

            // (A) Stale deferred `ProxyUnwatch` from an earlier proxy MUST be suppressed!
            let reg_a = sys_a.remote_manager().proxy_registry();
            assert!(
                pcb_b.dispatch_deferred_control(Some(super::DeferredControl::unwatch(
                    reg_a,
                    Some((conn_ab.peer_nonce(), conn_ab.session_id())),
                    b_addr.actor_id,
                    ExportGeneration::INITIAL,
                )))
            );
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(
                sys_b
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(b_addr.actor_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, true)),
                "W2R3-B5: Connecting proxy with watch_sent==true must suppress stale deferred ProxyUnwatch"
            );

            // (B) Dropping last `ActorRef` MUST emit `ProxyUnwatch` and clean server watcher!
            drop(proxy_b);
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(
                sys_b
                    .remote_manager()
                    .export_table()
                    .export_gen_and_has_watcher_for_test(b_addr.actor_id, sys_a.node_id()),
                Some((ExportGeneration::INITIAL, false)),
                "W2R3-B5: GC of Connecting proxy with watch_sent==true must emit ProxyUnwatch"
            );
            assert_eq!(reg_a.pending_deferred_unwatches.load(Ordering::SeqCst), 0);
            drop(pcb_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 2. `W2R3-B9`: Replacing a monitor callback whose `Drop` panics MUST
        //    dispatch deferred `ProxyWatch` first AND leave `pending_deferred_watches == 0`!
        {
            struct PanicOnDrop;
            impl Drop for PanicOnDrop {
                fn drop(&mut self) {
                    panic!("injected monitor callback drop panic for W2R3-B9");
                }
            }
            let cfg_a = ActorSystemConfig {
                allow_indirect_routing: true,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg_a).unwrap();
            let reg = sys_a.remote_manager().proxy_registry();
            let wire = WireActorRef {
                addr: ActorAddr::new(NodeId::new(999_111), ActorId::new(88)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9".parse().unwrap()),
                advertised_host: None,
            };
            let pcb = reg.allocate_routed_pcb::<EchoProto>(&sys_a, wire);
            // Put `watch_sent = false` so `ensure_watch_sent_locked` returns `DeferredControl::watch`.
            pcb.state.lock().unwrap().watch_sent = false;
            let guard = PanicOnDrop;
            let mon_id = MonitorId::new(1);
            pcb.state.lock().unwrap().monitors.insert(
                mon_id,
                super::ProxyMonitorEntry::Callback {
                    priority: Priority::Normal,
                    cb: Box::new(move |_, _| {
                        let _ = &guard;
                    }),
                },
            );
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                pcb.install_monitor_callback(mon_id, Priority::Normal, Box::new(|_, _| {}));
            }));
            assert!(panicked.is_err());
            assert_eq!(
                reg.pending_deferred_watches.load(Ordering::SeqCst),
                0,
                "W2R3-B9: panicking replaced callback Drop must NEVER leak pending_deferred_watches"
            );
            assert!(
                pcb.state.lock().unwrap().watch_sent,
                "W2R3-B9: ProxyWatch must have been dispatched before dropping replaced callback"
            );
            // Clean up without panicking.
            pcb.remove_monitor_entry(mon_id);
            sys_a.shutdown().await.unwrap();
        }

        // ── 3. `W2R3-B10` & `W2R3-B14`: Tombstone-safe shrink on `ProxyState::{monitors, links}`
        //    and `ConnectingQuotasTable` sparse shrink + explicit `waiters` cleanup!
        {
            let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let reg = sys.remote_manager().proxy_registry();

            // `W2R3-B10`: Burst `ProxyState::monitors` and `ProxyState::links` to exact
            // `hashbrown` full-bucket fill (`112` entries -> `128` buckets, `growth_left == 0`),
            // then remove all -> MUST shrink to `capacity() == 0`!
            let wire = WireActorRef {
                addr: ActorAddr::new(NodeId::new(888_222), ActorId::new(77)),
                protocol_id: EchoProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: AdvertisedEndpoint::tcp("127.0.0.1:9".parse().unwrap()),
                advertised_host: None,
            };
            let (_aref, _) = reg
                .get_or_create_connecting_proxy::<EchoProto>(&sys, wire, EchoProto::encode_variant)
                .unwrap();
            let pcb = reg
                .get_existing(ActorAddr::new(NodeId::new(888_222), ActorId::new(77)))
                .unwrap();
            for i in 1..=112u64 {
                pcb.install_monitor_callback(
                    MonitorId::new(i),
                    Priority::Normal,
                    Box::new(|_, _| {}),
                );
                assert!(
                    pcb.add_link(ActorAddr::new(sys.node_id(), ActorId::new(1000 + i)), 1)
                        .is_none()
                );
            }
            for i in 1..=112u64 {
                assert!(pcb.remove_monitor_entry(MonitorId::new(i)));
                pcb.remove_link_if_gen(ActorAddr::new(sys.node_id(), ActorId::new(1000 + i)), 1);
            }
            {
                let st = pcb.state.lock().unwrap();
                assert_eq!(
                    st.monitors.capacity(),
                    0,
                    "W2R3-B10: ProxyState::monitors must shrink after tombstone-heavy full-bucket drain"
                );
                assert_eq!(
                    st.links.capacity(),
                    0,
                    "W2R3-B10: ProxyState::links must shrink after tombstone-heavy full-bucket drain"
                );
            }

            // `W2R3-B10`: Sparse shrink on `ConnectingQuotasTable` after exact full-bucket
            // fill (`1_792` entries -> `2_048` buckets, `growth_left == 0`) down to 10 entries!
            for i in 0..1_792u64 {
                let peer = NodeId::new(50_000 + i);
                assert!(reg.try_reserve_connecting_quota(peer, 16, 4, 1024));
            }
            for i in 10..1_792u64 {
                let peer = NodeId::new(50_000 + i);
                reg.release_connecting_quota(peer, 1, 16);
            }
            {
                let q = reg.connecting_quotas.lock().unwrap();
                assert_eq!(q.map.len(), 10);
                // Before `W2R3-B10`, `hashbrown` tombstones left `q.peak == 1_792`
                // and `q.map.capacity() == 10` (choked 2,048-bucket table). After
                // `W2R3-B10`, `shrink_to` rehashes to a clean `<= 1_024` bucket table!
                assert!(
                    q.peak <= 1_024 && q.map.capacity() <= 1_024 && q.map.capacity() > 10,
                    "W2R3-B10: ConnectingQuotasTable sparse shrink must fire despite tombstones (peak={}, cap={})",
                    q.peak,
                    q.map.capacity()
                );
            }
            for i in 0..10u64 {
                reg.release_connecting_quota(NodeId::new(50_000 + i), 1, 16);
            }

            // `W2R3-B14`: Explicit `waiters` count prevents orphaned zero-quota entries
            // when `notify_connecting_space` runs concurrently with `ConnectingSpaceSlotGuard::drop`!
            let waiter_peer = NodeId::new(777_999);
            let guard = reg.connecting_space_slot(waiter_peer);
            reg.notify_connecting_space(waiter_peer);
            assert!(
                reg.connecting_quotas
                    .lock()
                    .unwrap()
                    .map
                    .contains_key(&waiter_peer)
            );
            drop(guard);
            assert!(
                !reg.connecting_quotas
                    .lock()
                    .unwrap()
                    .map
                    .contains_key(&waiter_peer),
                "W2R3-B14: dropping last ConnectingSpaceSlotGuard must remove idle zero-quota entry"
            );

            sys.shutdown().await.unwrap();
        }
    }

    /// Pass-4 deterministic regressions covering:
    /// - `W2R4-B1`: `promote_connecting_for_peer` and `promote_connecting_to_routed_for_peer`
    ///   post-lock `SeqCst` re-check of `pending_deferred_unwatches` serializes `ProxyWatch`
    ///   strictly after any in-flight `DeferredControl::unwatch` so remote watchers never vanish.
    /// - `W2R4-B3`: Stale dead-incarnation direct `ProxyDown` / `ActorUnpublished` frames
    ///   cannot terminate a live `Routed` proxy established after direct disconnect.
    /// - `W2R4-P2` & `W2R4-P3`: Lock-free steady-state `Routed` send/broadcast fast path and
    ///   single-`HopTarget` routed request/reply framing (including boundary `FrameTooLarge`).
    #[tokio::test]
    async fn w2r4_b1_b3_p2_p3_proxy_regressions() {
        use std::sync::atomic::Ordering;

        use crate::codec::WireActorRef;
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::error::ExitReason;
        use crate::id::{ExportGeneration, InstanceNonce};

        #[derive(Clone, Debug)]
        struct RoutedEchoReq(Bytes);

        #[derive(Clone, Debug)]
        enum RoutedPayloadProto {
            Echo(RoutedEchoReq),
            Cast(Bytes),
        }

        impl Protocol for RoutedPayloadProto {
            const WIRE_NAME: &'static str = "raf.test.w2r4.routed_payload";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;

            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(v) => (*v).clone(),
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

        impl crate::protocol::OneWayMessage<RoutedPayloadProto> for RoutedPayloadProto {
            fn into_protocol(self) -> RoutedPayloadProto {
                self
            }
        }

        impl RequestMessage<RoutedPayloadProto> for RoutedEchoReq {
            type Reply = Bytes;
            const VARIANT_ID: VariantId = VariantId::new(1);

            fn into_protocol(self) -> RoutedPayloadProto {
                RoutedPayloadProto::Echo(self)
            }

            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Bytes, ActorError> {
                Bytes::wire_decode(src, ctx)
            }
        }

        impl RemoteProtocol for RoutedPayloadProto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Echo(RoutedEchoReq(b)) => {
                        b.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                    Self::Cast(b) => {
                        b.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(2))
                    }
                }
            }

            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                match variant_id.as_u32() {
                    1 => Ok(Self::Echo(RoutedEchoReq(Bytes::wire_decode(src, ctx)?))),
                    2 => Ok(Self::Cast(Bytes::wire_decode(src, ctx)?)),
                    _ => Err(ActorError::new(ErrorCode::ProtocolMismatch)),
                }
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
                    .downcast_ref::<Bytes>()
                    .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?
                    .wire_encode(dst, ctx)
            }
        }

        struct RoutedEchoActor {
            casts: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Actor for RoutedEchoActor {
            type Protocol = RoutedPayloadProto;
        }
        impl HandlerDispatch for RoutedEchoActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                payload: Payload<RoutedPayloadProto>,
                reply_route: Option<RawReplyRoute>,
            ) {
                match payload {
                    Payload::Owned(RoutedPayloadProto::Echo(RoutedEchoReq(b))) => {
                        ResponsePromise::<Bytes>::from_raw_route(reply_route).deliver(b);
                    }
                    Payload::Owned(RoutedPayloadProto::Cast(_)) | Payload::Shared(_) => {
                        self.casts.fetch_add(1, Ordering::AcqRel);
                    }
                }
            }
            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<RoutedPayloadProto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
        }

        // ── 1. `W2R4-B1`: Armed `DeferredControl::unwatch` holding `deferred_watch_order`
        //    MUST serialize both `promote_connecting_for_peer` and
        //    `promote_connecting_to_routed_for_peer` so `ProxyWatch` is sent strictly
        //    AFTER `ProxyUnwatch`, leaving the remote watcher alive on Server C!
        let cfg = ActorSystemConfig {
            allow_indirect_routing: true,
            max_frame_size: 4096,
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
        let casts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c_actor = sys_c
            .spawn_ready(RoutedEchoActor {
                casts: Arc::clone(&casts),
            })
            .await
            .unwrap();
        let c_addr = c_actor.addr();
        sys_c.publish(c_actor, ep_c).await.unwrap();

        // Connect A <-> B <-> C and install routes A <-> C via B.
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        // Create `Connecting` proxy `pcb2` for C on A.
        let wire_c = WireActorRef {
            addr: c_addr,
            protocol_id: RoutedPayloadProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let (proxy_c, _) = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<RoutedPayloadProto>(
                &sys_a,
                wire_c.clone(),
                RoutedPayloadProto::encode_variant,
            )
            .unwrap();

        // Simulate an in-flight `DeferredControl::unwatch` holding `deferred_watch_order`
        // (and bumping `pending_deferred_unwatches`) strictly without holding a std Mutex
        // across `.await`: pause briefly on an OS thread while `promote_task` blocks on
        // `deferred_watch_order`, send the older `ProxyUnwatch`, then release!
        let sys_a_bg = sys_a.clone();
        let c_node = sys_c.node_id();
        let promote_task = {
            let reg_a = sys_a.remote_manager().proxy_registry();
            let unwatch_guard = super::DeferredControl::unwatch(
                reg_a,
                None,
                c_addr.actor_id,
                ExportGeneration::INITIAL,
            );
            let order_guard = reg_a.deferred_watch_order.lock().unwrap();
            let promote_task = tokio::task::spawn_blocking(move || {
                sys_a_bg
                    .remote_manager()
                    .proxy_registry()
                    .promote_connecting_to_routed_for_peer(&sys_a_bg, c_node);
            });
            std::thread::sleep(Duration::from_millis(20));
            sys_a
                .remote_manager()
                .send_control_frame_or_routed(
                    &sys_a,
                    c_node,
                    None,
                    &WireFrame::ProxyUnwatch {
                        target: c_addr.actor_id,
                        export_gen: ExportGeneration::INITIAL,
                        watch_seq: None,
                    },
                )
                .unwrap();
            drop(order_guard);
            drop(unwatch_guard);
            promote_task
        };
        promote_task.await.unwrap();

        // Wait for routed `ProxyWatch` to reach C and verify C's ExportTable holds watcher A!
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while sys_c
            .remote_manager()
            .export_table()
            .export_gen_and_has_watcher_for_test(c_addr.actor_id, sys_a.node_id())
            != Some((ExportGeneration::INITIAL, true))
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            sys_c
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(c_addr.actor_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, true)),
            "W2R4-B1: promote_connecting_to_routed_for_peer must serialize ProxyWatch after in-flight DeferredControl::unwatch"
        );

        // ── 2. `W2R4-B3`: Stale dead-incarnation direct `ProxyDown` / `ActorUnpublished`
        //    MUST NOT terminate the live `Routed` proxy `proxy_c`!
        let stale_direct_nonce = InstanceNonce::new(0xDEAD_BEEF_1234);
        sys_a.remote_manager().proxy_registry().on_proxy_down(
            &sys_a,
            c_addr,
            Some(stale_direct_nonce),
            None,
            None,
            ExportGeneration::INITIAL,
            ExitReason::Kill,
        );
        sys_a
            .remote_manager()
            .proxy_registry()
            .on_actor_unpublished(
                &sys_a,
                c_addr,
                Some(stale_direct_nonce),
                None,
                None,
                ExportGeneration::INITIAL,
            );
        assert!(
            sys_a
                .remote_manager()
                .proxy_registry()
                .is_proxy_alive(c_addr),
            "W2R4-B3: stale dead-incarnation direct ProxyDown/ActorUnpublished must not kill live Routed proxy"
        );

        // ── 3. `W2R4-P2` & `W2R4-P3`: Steady-state lock-free `Routed` one-way,
        //    request/reply, and boundary `FrameTooLarge` checks!
        assert!(
            proxy_c
                .as_remote_pcb()
                .unwrap()
                .is_routed_fast
                .load(Ordering::Acquire)
        );
        let client = sys_a.async_client();
        let small = Bytes::from_static(b"hello-routed");
        let echoed = client
            .mail(RoutedEchoReq(small.clone()))
            .request(&proxy_c, Duration::from_secs(2))
            .await
            .expect("W2R4-P2/P3: routed echo RPC succeeds via lock-free Routed fast path");
        assert_eq!(echoed, small);

        client
            .mail(RoutedPayloadProto::Cast(Bytes::from_static(b"oneway")))
            .send(&proxy_c)
            .expect("W2R4-P2/P3: routed one-way succeeds via lock-free Routed fast path");
        let dl_cast = tokio::time::Instant::now() + Duration::from_secs(2);
        while casts.load(Ordering::Acquire) == 0 && tokio::time::Instant::now() < dl_cast {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(casts.load(Ordering::Acquire), 1);

        // Boundary oversized routed request (exceeds `max_frame_size - 23`) MUST
        // fail cleanly with `RequestError::Failed(FrameTooLarge)`.
        let oversized = Bytes::from(vec![0xABu8; 4060]);
        let err = client
            .mail(RoutedEchoReq(oversized))
            .request(&proxy_c, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::FrameTooLarge,
            "W2R4-P3: routed pre-resolved Indirect hop must preserve exact FrameTooLarge"
        );

        drop(proxy_c);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// `W2R5-B2`, `W2R5-B3`, `W2R5-B6`, `W2R5-P1`, `W2R5-P2`, and `W2R4-B1`
    /// (direct `promote_connecting_for_peer`) deterministic regressions:
    /// 1. `W2R5-B3`: `promote_connecting_to_routed_for_peer` MUST skip a
    ///    `Connecting` proxy already pinned to a direct `bound_nonce` while
    ///    promoting unbound siblings cleanly.
    /// 2. `W2R5-B2` & `W2R5-P1`: Routed async/blocking sends forward single-hop
    ///    `pre_resolved_hop` cleanly, and `Routed -> Ready` clears `is_routed_fast`
    ///    strictly before setting `bound_nonce`.
    /// 3. `W2R5-B6`: Oversized queued `LinkExited` on a `Connecting` proxy
    ///    falls back to `stripped_diagnostic()` during BOTH direct
    ///    (`promote_connecting_for_peer`) and routed
    ///    (`promote_connecting_to_routed_for_peer`) promotion without leaking
    ///    zombie remote link edges.
    /// 4. `W2R4-B1` (direct) & `W2R5-P2`: `promote_connecting_for_peer`
    ///    serializes `ProxyWatch` after in-flight `DeferredControl::unwatch`,
    ///    and bulk `promote_connecting_to_routed_for_peer` post-batch hop check
    ///    handles both live `Indirect` and removed (`None`) routes.
    #[tokio::test]
    async fn w2r5_b2_b3_b6_p1_p2_proxy_regressions() {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use super::ProxyConnState;
        use crate::actor::{Actor, Context, Exit, HandlerDispatch};
        use crate::codec::{DecodeCtx, WireActorRef, WireDecode, WireEncode};
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::error::{ExitReason, SendError};
        use crate::id::{ActorId, ExportGeneration, InstanceNonce};

        #[derive(Clone, Debug)]
        struct RoutedP1Req(Bytes);
        #[derive(Clone, Debug)]
        enum W2R5Proto {
            Echo(RoutedP1Req),
            Cast(Bytes),
        }
        impl Protocol for W2R5Proto {
            const WIRE_NAME: &'static str = "raf.test.w2r5.proto";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;

            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(v) => (*v).clone(),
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
        impl crate::protocol::OneWayMessage<W2R5Proto> for W2R5Proto {
            fn into_protocol(self) -> W2R5Proto {
                self
            }
        }
        impl RequestMessage<W2R5Proto> for RoutedP1Req {
            type Reply = Bytes;
            const VARIANT_ID: VariantId = VariantId::new(1);

            fn into_protocol(self) -> W2R5Proto {
                W2R5Proto::Echo(self)
            }

            fn decode_remote_reply(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Bytes, ActorError> {
                Bytes::wire_decode(src, ctx)
            }
        }
        impl RemoteProtocol for W2R5Proto {
            fn encode_variant(
                msg: &Self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                match msg {
                    Self::Echo(RoutedP1Req(b)) => {
                        b.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(1))
                    }
                    Self::Cast(b) => {
                        b.wire_encode(dst, ctx)?;
                        Ok(VariantId::new(2))
                    }
                }
            }
            fn decode_variant(
                variant_id: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                match variant_id.as_u32() {
                    1 => Ok(Self::Echo(RoutedP1Req(Bytes::wire_decode(src, ctx)?))),
                    2 => Ok(Self::Cast(Bytes::wire_decode(src, ctx)?)),
                    _ => Err(ActorError::new(ErrorCode::ProtocolMismatch)),
                }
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
                    .downcast_ref::<Bytes>()
                    .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?
                    .wire_encode(dst, ctx)
            }
        }
        struct EchoTrapActor {
            casts: Arc<AtomicUsize>,
            exits: Arc<Mutex<Vec<Exit>>>,
        }
        impl Actor for EchoTrapActor {
            type Protocol = W2R5Proto;
            fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: Exit) {
                self.exits.lock().unwrap().push(exit);
            }
        }
        impl HandlerDispatch for EchoTrapActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _ctx: &mut Context<Self>,
                payload: Payload<W2R5Proto>,
                reply_route: Option<RawReplyRoute>,
            ) {
                let msg = match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(v) => (*v).clone(),
                };
                match msg {
                    W2R5Proto::Echo(r) => {
                        if let Some(rr) = reply_route {
                            rr.deliver(r.0);
                        }
                    }
                    W2R5Proto::Cast(_) => {
                        self.casts.fetch_add(1, Ordering::Release);
                    }
                }
            }
            async fn dispatch_async(
                &mut self,
                _ctx: &mut Context<Self>,
                _payload: Payload<W2R5Proto>,
                _reply_route: Option<RawReplyRoute>,
            ) {
            }
        }

        let cfg = ActorSystemConfig {
            allow_indirect_routing: true,
            max_frame_size: 512,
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

        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let casts1 = Arc::new(AtomicUsize::new(0));
        let exits1 = Arc::new(Mutex::new(Vec::new()));
        let c1 = sys_c
            .spawn_ready(EchoTrapActor {
                casts: Arc::clone(&casts1),
                exits: Arc::clone(&exits1),
            })
            .await
            .unwrap();
        sys_c
            .publish_named("w2r5_c1", c1.clone(), ep_c)
            .await
            .unwrap();

        let casts2 = Arc::new(AtomicUsize::new(0));
        let exits2 = Arc::new(Mutex::new(Vec::new()));
        let c2 = sys_c
            .spawn_ready(EchoTrapActor {
                casts: Arc::clone(&casts2),
                exits: Arc::clone(&exits2),
            })
            .await
            .unwrap();
        sys_c
            .publish_named("w2r5_c2", c2.clone(), ep_c)
            .await
            .unwrap();

        let reg_a = sys_a.remote_manager().proxy_registry();
        let wire_c1 = WireActorRef {
            addr: c1.addr(),
            protocol_id: W2R5Proto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let wire_c2 = WireActorRef {
            addr: c2.addr(),
            protocol_id: W2R5Proto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };

        // ── 1. `W2R5-B3`: Pinned `Connecting` proxy (`bound_nonce = Some(N1)`) MUST NOT
        //    be promoted to `Routed`, while unbound sibling `c2` promotes cleanly!
        let (proxy_pinned, _) = reg_a
            .get_or_create_connecting_proxy::<W2R5Proto>(
                &sys_a,
                wire_c1.clone(),
                W2R5Proto::encode_variant,
            )
            .unwrap();
        let pcb_pinned = proxy_pinned.as_remote_pcb().unwrap();
        let _ = pcb_pinned
            .bound_session
            .set((InstanceNonce::new(0x1111_AAAA), None));

        let (proxy_c2, _) = reg_a
            .get_or_create_connecting_proxy::<W2R5Proto>(
                &sys_a,
                wire_c2.clone(),
                W2R5Proto::encode_variant,
            )
            .unwrap();
        let pcb_c2 = proxy_c2.as_remote_pcb().unwrap();

        // ── 2. `W2R5-B6` (routed): Queue `[LinkEstablish, LinkExited(oversized)]`
        //    on `Connecting` proxy `c2` BEFORE promoting to `Routed`!
        let fake_local_a = ActorId::new(777);
        assert!(pcb_c2.send_control_frame(WireFrame::LinkEstablish {
            local_actor: fake_local_a,
            target_exported: c2.addr().actor_id,
            export_gen: ExportGeneration::INITIAL,
            link_seq: None,
        }));
        assert!(pcb_c2.send_control_frame(WireFrame::LinkExited {
            source_actor: fake_local_a,
            target_actor: c2.addr().actor_id,
            reason: ExitReason::Failed(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "X".repeat(1024),
            )),
            export_gen: None,
            link_seq: None,
        }));

        reg_a.promote_connecting_to_routed_for_peer(&sys_a, sys_c.node_id());

        assert!(
            !pcb_pinned.is_routed_fast.load(Ordering::Acquire)
                && matches!(
                    pcb_pinned.state.lock().unwrap().conn,
                    ProxyConnState::Connecting { .. }
                ),
            "W2R5-B3: direct-nonce-pinned Connecting proxy must never be promoted to Routed"
        );
        assert!(
            pcb_c2.is_routed_fast.load(Ordering::Acquire),
            "W2R5-B3/P2: unbound sibling Connecting proxy promotes to Routed cleanly"
        );

        // Wait for c2 to receive the stripped LinkExited from routed Connecting flush!
        let dl = tokio::time::Instant::now() + Duration::from_secs(3);
        while exits2.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            exits2.lock().unwrap().len(),
            1,
            "W2R5-B6: routed Connecting promotion must deliver stripped LinkExited instead of dropping it"
        );
        assert_eq!(
            exits2.lock().unwrap()[0].reason,
            ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument))
        );
        assert_eq!(
            sys_c.remote_manager().link_sessions().len(),
            0,
            "W2R5-B6: zero zombie link edges left on remote peer after routed Connecting flush"
        );

        // ── 3. `W2R5-P1`: Routed async (`send_async`) and blocking (`send_timeout`)
        //    both reuse `pre_resolved_hop` and preserve `FrameTooLarge` cleanly!
        let cli = sys_a.async_client();
        cli.mail(W2R5Proto::Cast(Bytes::from_static(b"async-p1")))
            .send_async(&proxy_c2)
            .await
            .expect("W2R5-P1: routed send_async succeeds via pre_resolved_hop");
        let proxy_c2_blk = proxy_c2.clone();
        let sys_a_blk = sys_a.clone();
        tokio::task::spawn_blocking(move || {
            let scoped = sys_a_blk.scoped();
            scoped
                .mail(W2R5Proto::Cast(Bytes::from_static(b"blocking-p1")))
                .send_blocking_timeout(&proxy_c2_blk, Duration::from_secs(2))
                .expect(
                    "W2R5-P1: routed blocking send_blocking_timeout succeeds via pre_resolved_hop",
                );
        })
        .await
        .unwrap();
        let dl_casts = tokio::time::Instant::now() + Duration::from_secs(2);
        while casts2.load(Ordering::Acquire) < 2 && tokio::time::Instant::now() < dl_casts {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(casts2.load(Ordering::Acquire), 2);
        let err_too_large = cli
            .mail(W2R5Proto::Cast(Bytes::from(vec![0x77u8; 495])))
            .send_async(&proxy_c2)
            .await
            .unwrap_err();
        assert_eq!(
            err_too_large,
            SendError::WriteQueueFull,
            "W2R5-P1: routed send_async must immediately reject oversized frame as WriteQueueFull without stalling"
        );

        // Clean up `pcb_pinned` before direct connect test.
        pcb_pinned.terminate(ExitReason::RemoteLinkUnreachable);
        drop(proxy_pinned);

        // ── 4. `W2R5-B2`, `W2R5-B6` (direct), and `W2R4-B1` (direct):
        //    Create a fresh `Connecting` proxy for `c1` with `[LinkEstablish,
        //    oversized LinkExited]`, hold `deferred_watch_order` with an in-flight
        //    `DeferredControl::unwatch`, connect A <-> C directly, and verify:
        //    - `proxy_c2` upgrades `Routed -> Ready` (`!is_routed_fast`, `bound_nonce == Some(c_nonce)`),
        //    - `c1` receives the stripped `LinkExited` (`W2R5-B6` direct),
        //    - `c1` retains watcher A on C (`W2R4-B1` direct `promote_connecting_for_peer`)!
        let (proxy_c1, _) = reg_a
            .get_or_create_connecting_proxy::<W2R5Proto>(
                &sys_a,
                wire_c1.clone(),
                W2R5Proto::encode_variant,
            )
            .unwrap();
        let pcb_c1 = proxy_c1.as_remote_pcb().unwrap();
        let fake_local_direct = ActorId::new(778);
        assert!(pcb_c1.send_control_frame(WireFrame::LinkEstablish {
            local_actor: fake_local_direct,
            target_exported: c1.addr().actor_id,
            export_gen: ExportGeneration::INITIAL,
            link_seq: None,
        }));
        assert!(pcb_c1.send_control_frame(WireFrame::LinkExited {
            source_actor: fake_local_direct,
            target_actor: c1.addr().actor_id,
            reason: ExitReason::Failed(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "D".repeat(1024),
            )),
            export_gen: None,
            link_seq: None,
        }));

        // Establish direct TCP A <-> C (promoting both `proxy_c2` Routed->Ready and
        // `proxy_c1` Connecting->Ready).
        let _ = sys_a.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        let conn_ac = sys_a
            .remote_manager()
            .get_connection(sys_c.node_id())
            .expect("direct A <-> C connection installed");
        assert!(
            !pcb_c2.is_routed_fast.load(Ordering::Acquire),
            "W2R5-B2: Routed -> Ready must clear is_routed_fast"
        );
        assert_eq!(
            pcb_c2.bound_peer_nonce(),
            Some(conn_ac.peer_nonce()),
            "W2R5-B2: Routed -> Ready must bind direct peer_nonce"
        );
        let dl1 = tokio::time::Instant::now() + Duration::from_secs(3);
        while exits1.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            exits1.lock().unwrap().len(),
            1,
            "W2R5-B6: direct Connecting promotion must deliver stripped LinkExited"
        );
        assert_eq!(
            exits1.lock().unwrap()[0].reason,
            ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument))
        );
        assert_eq!(
            sys_c.remote_manager().link_sessions().len(),
            0,
            "W2R5-B6: zero zombie link edges left on remote peer after direct Connecting flush"
        );

        // `W2R4-B1` direct `promote_connecting_for_peer` serialization check:
        // create a brand-new Connecting proxy for a 3rd actor `c3`, hold
        // `deferred_watch_order` while sending an older `ProxyUnwatch` on `conn_ac`,
        // then call `promote_connecting_for_peer` and verify C keeps watcher A!
        let c3 = sys_c
            .spawn_ready(EchoTrapActor {
                casts: Arc::new(AtomicUsize::new(0)),
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        sys_c
            .publish_named("w2r5_c3", c3.clone(), ep_c)
            .await
            .unwrap();
        let wire_c3 = WireActorRef {
            addr: c3.addr(),
            protocol_id: W2R5Proto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let (proxy_c3, _) = reg_a
            .get_or_create_connecting_proxy::<W2R5Proto>(&sys_a, wire_c3, W2R5Proto::encode_variant)
            .unwrap();
        let sys_a_dir = sys_a.clone();
        let c_node = sys_c.node_id();
        let conn_ac_bg = Arc::clone(&conn_ac);
        let dir_promote = {
            let unwatch_guard = super::DeferredControl::unwatch(
                reg_a,
                Some((conn_ac.peer_nonce(), conn_ac.session_id())),
                c3.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            let order_guard = reg_a.deferred_watch_order.lock().unwrap();
            let t = tokio::task::spawn_blocking(move || {
                sys_a_dir
                    .remote_manager()
                    .proxy_registry()
                    .promote_connecting_for_peer(c_node, conn_ac_bg);
            });
            std::thread::sleep(Duration::from_millis(20));
            conn_ac
                .send_control_frame(&WireFrame::ProxyUnwatch {
                    target: c3.addr().actor_id,
                    export_gen: ExportGeneration::INITIAL,
                    watch_seq: None,
                })
                .unwrap();
            drop(order_guard);
            drop(unwatch_guard);
            t
        };
        dir_promote.await.unwrap();
        conn_ac
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            sys_c
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(c3.addr().actor_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, true)),
            "W2R4-B1: direct promote_connecting_for_peer must serialize ProxyWatch after DeferredControl::unwatch"
        );

        drop(proxy_c1);
        drop(proxy_c2);
        drop(proxy_c3);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// Wave 2 Pass-6 deterministic proxy regressions:
    /// - `W2R6-B5` + `SM-2`: Atomic `on_proxy_down` / `take_for_peer_and_seal`
    ///   (session_id validation, atomic removal + seal + `closed_seq` under
    ///   `peers.read() -> proxies -> pcb.state`, zero `Weak::upgrade` or `Routed -> Ready`
    ///   hijack on evicted/sealed proxies).
    /// - `W2R6-B6`: State-guarded `terminate_if_routed`, `terminate_if_connecting`,
    ///   and `terminate_if_ready_attempt` never kill concurrently promoted proxies.
    /// - `W2R6-B7` + `SM-4`: `dispatch_deferred_watch_or_terminate` seals `Routed`
    ///   proxies when `ProxyWatch` fails on `find` / `wait_proxy_done` instead of
    ///   leaving unwatched zombies.
    /// - `W2R6-B9`: `promote_connecting_for_peer` re-emits `ProxyWatch` when
    ///   `watch_sent == true && !unwatch_sent` (mid-flush retry recovery).
    /// - `SM-6`: `send_control_frame` `Routed` arm respects `closed_fast` and
    ///   `bound_peer_session()`.
    /// - `W2R6-P2` + `W2R6-P3`: `ProxyTerminateStorage` upgrades Small -> Large,
    ///   shrinks sparsely under tombstone churn, and demotes back to Small(0);
    ///   `ProxyTable::by_peer` (`ActorId`) supports selective `take_connecting_*`
    ///   and `take_non_connecting_*`.
    #[tokio::test]
    async fn w2r6_b5_b6_b7_b9_sm2_sm4_sm6_p2_p3_proxy_regressions() {
        use crate::codec::WireActorRef;
        use crate::config::ConnectConfig;
        use crate::error::ExitReason;
        use crate::id::{ActorAddr, ActorId, ExportGeneration, InstanceNonce};
        use crate::remote::proxy::{ProxyCloseKind, ProxyRegistry};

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

        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let b_actor = sys_b
            .spawn_ready(HeldEchoActor {
                release: Arc::new(Notify::new()),
                entered: Arc::new(Notify::new()),
                held: None,
            })
            .await
            .unwrap();
        sys_b
            .publish_named("w2r6_b", b_actor.clone(), ep_b)
            .await
            .unwrap();
        let c_actor = sys_c
            .spawn_ready(HeldEchoActor {
                release: Arc::new(Notify::new()),
                entered: Arc::new(Notify::new()),
                held: None,
            })
            .await
            .unwrap();
        sys_c
            .publish_named("w2r6_c", c_actor.clone(), ep_c)
            .await
            .unwrap();

        let reg_a = sys_a.remote_manager().proxy_registry();
        let conn_ab = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("conn A->B");

        // ── 1. `W2R6-B6`: State-guarded `terminate_if_*` helpers MUST NOT kill a
        //    live `Ready` proxy when called with mismatched state/attempt!
        let proxy_b = sys_a
            .remote_lookup::<EchoProto>(ConnectConfig::tcp(ep_b.addr), "w2r6_b")
            .await
            .unwrap();
        let pcb_b = reg_a.get_existing(proxy_b.addr()).expect("live pcb_b");
        assert!(
            !pcb_b.terminate_if_routed(ExitReason::RemoteLinkUnreachable),
            "W2R6-B6: terminate_if_routed must not kill a Ready proxy"
        );
        assert!(
            !pcb_b.terminate_if_connecting(ExitReason::RemoteLinkUnreachable),
            "W2R6-B6: terminate_if_connecting must not kill a Ready proxy"
        );
        assert!(
            !pcb_b.terminate_if_ready_attempt(
                conn_ab.attempt_id().wrapping_add(999),
                ExitReason::RemoteLinkUnreachable,
            ),
            "W2R6-B6: terminate_if_ready_attempt(stale_attempt) must not kill promoted Ready proxy"
        );
        assert!(!pcb_b.is_closed_fast());

        // ── 2. `W2R6-P2`: `ProxyTerminateStorage` Small -> Large -> sparse shrink -> Small(0)!
        let mut att_ids = Vec::with_capacity(1_500);
        for _ in 0..1_500 {
            att_ids.push(pcb_b.attach_on_terminate(|_| {}));
        }
        assert_eq!(pcb_b.on_terminate_len(), 1_500);
        let peak_cap = pcb_b.on_terminate_capacity_for_test();
        assert!(peak_cap >= 1_500);
        for &id in &att_ids[10..] {
            assert!(pcb_b.detach_on_terminate(id));
        }
        assert_eq!(pcb_b.on_terminate_len(), 10);
        assert!(
            pcb_b.on_terminate_capacity_for_test() < 512,
            "W2R6-P2: Large ProxyTerminateStorage must shrink sparsely (cap={})",
            pcb_b.on_terminate_capacity_for_test()
        );
        for &id in &att_ids[..10] {
            assert!(pcb_b.detach_on_terminate(id));
        }
        assert_eq!(pcb_b.on_terminate_len(), 0);
        assert_eq!(
            pcb_b.on_terminate_capacity_for_test(),
            0,
            "W2R6-P2: emptying Large ProxyTerminateStorage must demote to empty Small(0)"
        );

        // ── 3. `W2R6-B5` + `SM-2`: `on_proxy_down` rejects stale `ingress_session_id`,
        //    and on matching session atomically removes AND seals `pcb_b` with
        //    `closed_seq > 0`!
        let bad_sid = conn_ab.session_id().unwrap().wrapping_add(777);
        reg_a.on_proxy_down(
            &sys_a,
            b_actor.addr(),
            Some(conn_ab.peer_nonce()),
            None,
            Some(bad_sid),
            ExportGeneration::INITIAL,
            ExitReason::Kill,
        );
        assert!(
            !pcb_b.is_closed_fast(),
            "W2R6-B4/B5: stale ingress_session_id must not kill live Ready proxy"
        );
        reg_a.on_proxy_down(
            &sys_a,
            b_actor.addr(),
            Some(conn_ab.peer_nonce()),
            None,
            conn_ab.session_id(),
            ExportGeneration::INITIAL,
            ExitReason::Kill,
        );
        assert!(pcb_b.is_closed_fast());
        assert!(!reg_a.is_proxy_alive(b_actor.addr()));
        let (r, k, seq) = pcb_b.closed_reason_kind_and_seq().expect("closed");
        assert_eq!(r, ExitReason::Kill);
        assert_eq!(k, ProxyCloseKind::RemoteDeath);
        assert!(seq > 0, "W2R6-B5: RemoteDeath must stamp closed_seq > 0");
        drop(proxy_b);

        // ── 4. `W2R6-B9`: Mid-flush retry where `watch_sent == true && !unwatch_sent`
        //    MUST re-emit `ProxyWatch` when `promote_connecting_for_peer` finishes!
        let b2 = sys_b
            .spawn_ready(HeldEchoActor {
                release: Arc::new(Notify::new()),
                entered: Arc::new(Notify::new()),
                held: None,
            })
            .await
            .unwrap();
        sys_b
            .publish_named("w2r6_b2", b2.clone(), ep_b)
            .await
            .unwrap();
        let wire_b2 = WireActorRef {
            addr: b2.addr(),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_b,
            advertised_host: None,
        };
        let (proxy_b2, _) = reg_a
            .get_or_create_connecting_proxy::<EchoProto>(&sys_a, wire_b2, EchoProto::encode_variant)
            .unwrap();
        let pcb_b2 = reg_a.get_existing(b2.addr()).expect("connecting pcb_b2");
        // Simulate mid-flush abrupt close having left `watch_sent == true` even
        // though the previous socket died before flushing `ProxyWatch` to B.
        pcb_b2.state.lock().unwrap().watch_sent = true;
        reg_a.promote_connecting_for_peer(sys_b.node_id(), Arc::clone(&conn_ab));
        conn_ab
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b2.addr().actor_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, true)),
            "W2R6-B9: promote_connecting_for_peer must re-emit ProxyWatch even if watch_sent was already true"
        );

        // ── 5. `W2R6-B5` + `SM-2`: `take_for_peer_and_seal` seals immediately
        //    BEFORE `dispatch_sealed_terminations` runs (zero unlocked gap!).
        let weak_b2 = proxy_b2.downgrade();
        let sealed_batch =
            reg_a.take_for_peer_and_seal(sys_b.node_id(), &ExitReason::RemoteLinkUnreachable);
        assert!(
            pcb_b2.is_closed_fast(),
            "SM-2: take_for_peer_and_seal must seal pcb immediately before returning"
        );
        assert!(
            weak_b2.upgrade().is_none(),
            "SM-2: WeakActorRef::upgrade must fail immediately on sealed evicted proxy"
        );
        assert!(
            pcb_b2
                .add_link(ActorAddr::new(sys_a.node_id(), ActorId::new(999)), 1)
                .is_some(),
            "SM-2: add_link must reject immediately on sealed evicted proxy"
        );
        ProxyRegistry::dispatch_sealed_terminations(sealed_batch);
        drop(proxy_b2);

        // ── 6. `W2R6-B7` + `SM-4`: `find` / `wait_proxy_done` on a `Routed` proxy
        //    whose deferred `ProxyWatch` fails MUST terminate `pcb` immediately
        //    instead of leaving an unwatched zombie!
        let wire_c = WireActorRef {
            addr: c_actor.addr(),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let proxy_c = reg_a
            .get_or_create_routed_proxy::<EchoProto>(
                &sys_a,
                wire_c.clone(),
                EchoProto::encode_variant,
            )
            .unwrap();
        let pcb_c = reg_a
            .get_existing(c_actor.addr())
            .expect("live routed pcb_c");
        // Clear `watch_sent` (simulating an unreferenced routed promotion) and
        // remove the underlying static route without evicting `pcb_c` to model
        // the exact race where route blinks between `find()` lock and dispatch.
        pcb_c.state.lock().unwrap().watch_sent = false;
        sys_a
            .remote_manager()
            .remove_static_route_raw_for_test(sys_c.node_id());
        let found = reg_a.find::<EchoProto>(c_actor.addr());
        assert!(found.is_some());
        assert!(
            pcb_c.is_closed_fast(),
            "W2R6-B7/SM-4: failed deferred ProxyWatch in find() must seal Routed proxy immediately"
        );
        assert_eq!(
            pcb_c.closed_reason(),
            Some(ExitReason::Failed(ActorError::new(
                ErrorCode::NoRouteToReceivingNode
            )))
        );
        // `wait_proxy_done` must finish immediately instead of hanging!
        tokio::time::timeout(
            Duration::from_millis(200),
            reg_a.wait_proxy_done(c_actor.addr()),
        )
        .await
        .expect("W2R6-B7: wait_proxy_done must complete immediately");
        drop(found);
        drop(proxy_c);

        // ── 7. `SM-6`: `send_control_frame` `Routed` arm respects `closed_fast` and
        //    `bound_peer_session()` so stale `KillActor` cannot hit a restarted peer!
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        let proxy_c2 = reg_a
            .get_or_create_routed_proxy::<EchoProto>(&sys_a, wire_c, EchoProto::encode_variant)
            .unwrap();
        let pcb_c2 = reg_a
            .get_existing(c_actor.addr())
            .expect("live routed pcb_c2");
        let _ = pcb_c2
            .bound_session
            .set((InstanceNonce::new(0xBAD0_C0DE), Some(99_999)));
        assert!(
            !pcb_c2.send_control_frame(WireFrame::KillActor {
                target_exported: c_actor.addr().actor_id,
                export_gen: ExportGeneration::INITIAL,
            }),
            "SM-6: Routed send_control_frame with stale bound_session must refuse to send"
        );
        drop(proxy_c2);

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// Wave 2 Pass-7 deterministic proxy regressions:
    /// - `W2R7-B2`: Stale closed Session-1 `ConnectionHandle` passed to
    ///   `get_or_create_ready_proxy` MUST NOT evict/terminate a live Session-2
    ///   proxy in `self.proxies` (same `InstanceNonce`, newer `session_id`).
    /// - `W2R7-B5`: `get_or_create_routed_proxy` after `remove_route` MUST NOT
    ///   insert a doomed `Routed` proxy into `self.proxies` or hijack a concurrent
    ///   `get_or_create_connecting_proxy` lazy dial.
    /// - `W2R7-B6`: Evicting an older `ExportGeneration` proxy across
    ///   `get_or_create_{ready,routed,connecting}_proxy` atomically seals `old`
    ///   under lock (immediate `is_closed_fast()`, failed `Weak::upgrade()`).
    #[tokio::test]
    async fn w2r7_b2_b5_b6_atomic_proxy_creation_and_eviction_regressions() {
        use crate::codec::WireActorRef;
        use crate::config::ConnectConfig;
        use crate::error::ExitReason;
        use crate::id::{ActorAddr, ActorId, ExportGeneration, NodeId};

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

        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let b_actor = sys_b
            .spawn_ready(HeldEchoActor {
                release: Arc::new(Notify::new()),
                entered: Arc::new(Notify::new()),
                held: None,
            })
            .await
            .unwrap();
        sys_b
            .publish_named("w2r7_b", b_actor.clone(), ep_b)
            .await
            .unwrap();
        let c_actor = sys_c
            .spawn_ready(HeldEchoActor {
                release: Arc::new(Notify::new()),
                entered: Arc::new(Notify::new()),
                held: None,
            })
            .await
            .unwrap();
        sys_c
            .publish_named("w2r7_c", c_actor.clone(), ep_c)
            .await
            .unwrap();

        let reg_a = sys_a.remote_manager().proxy_registry();

        // ── 1. `W2R7-B2`: Stale Session-1 `conn1` MUST NOT evict live Session-2 `pcb2`!
        let conn1 = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("Session 1 conn A->B");
        let sid1 = conn1.session_id().unwrap();
        // Disconnect Session 1 cleanly and reconnect Session 2 (same `InstanceNonce`!).
        conn1.close();
        sys_a.remote_manager().on_connection_closed_for_test(
            &sys_a,
            sys_b.node_id(),
            conn1.attempt_id(),
            ActorError::new(ErrorCode::RemoteLinkUnreachable),
        );
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let conn2 = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("Session 2 conn A->B");
        assert_ne!(conn2.session_id().unwrap(), sid1);

        let proxy_b2 = sys_a
            .remote_lookup::<EchoProto>(sys_b.node_id(), "w2r7_b")
            .await
            .unwrap();
        let pcb_b2 = reg_a
            .get_existing(proxy_b2.addr())
            .expect("live Session-2 pcb");
        let cli_a = sys_a.async_client();
        let mon_b2 = cli_a.monitor(&proxy_b2);

        let wire_b = WireActorRef {
            addr: b_actor.addr(),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_b,
            advertised_host: None,
        };
        let stale_ref = reg_a
            .get_or_create_ready_proxy::<EchoProto>(
                &sys_a,
                wire_b.clone(),
                Arc::clone(&conn1),
                EchoProto::encode_variant,
            )
            .unwrap();
        assert!(
            stale_ref.is_closed(),
            "W2R7-B2: stale Session-1 conn must return a standalone closed proxy"
        );
        assert!(
            !pcb_b2.is_closed_fast(),
            "W2R7-B2: stale Session-1 conn MUST NOT kill live Session-2 proxy"
        );
        assert!(
            Arc::ptr_eq(&reg_a.get_existing(b_actor.addr()).unwrap(), &pcb_b2),
            "W2R7-B2: live Session-2 proxy must remain installed in ProxyTable"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(30), cli_a.wait_down(mon_b2))
                .await
                .is_err(),
            "W2R7-B2: monitor on live Session-2 proxy must not receive spurious Down"
        );
        drop(stale_ref);

        // ── 2. `W2R7-B6`: Newer `ExportGeneration` evictions atomically seal `old`!
        let weak_b2 = proxy_b2.downgrade();
        let wire_b_gen2 = WireActorRef {
            export_gen: ExportGeneration::INITIAL.next(),
            ..wire_b.clone()
        };
        let proxy_b_gen2 = reg_a
            .get_or_create_ready_proxy::<EchoProto>(
                &sys_a,
                wire_b_gen2,
                Arc::clone(&conn2),
                EchoProto::encode_variant,
            )
            .unwrap();
        assert!(
            pcb_b2.is_closed_fast(),
            "W2R7-B6: evicted Ready proxy must be sealed"
        );
        assert!(weak_b2.upgrade().is_none());
        assert_eq!(
            pcb_b2.closed_reason(),
            Some(ExitReason::Failed(ActorError::new(
                ErrorCode::ActorUnpublished
            )))
        );
        assert!(!proxy_b_gen2.is_closed());
        drop(proxy_b2);
        drop(proxy_b_gen2);

        // Same atomic eviction check for `Routed` proxy:
        let wire_c_gen1 = WireActorRef {
            addr: c_actor.addr(),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let proxy_c1 = reg_a
            .get_or_create_routed_proxy::<EchoProto>(
                &sys_a,
                wire_c_gen1.clone(),
                EchoProto::encode_variant,
            )
            .unwrap();
        let pcb_c1 = reg_a.get_existing(c_actor.addr()).unwrap();
        let weak_c1 = proxy_c1.downgrade();
        let wire_c_gen2 = WireActorRef {
            export_gen: ExportGeneration::INITIAL.next(),
            ..wire_c_gen1
        };
        let proxy_c2 = reg_a
            .get_or_create_routed_proxy::<EchoProto>(&sys_a, wire_c_gen2, EchoProto::encode_variant)
            .unwrap();
        assert!(
            pcb_c1.is_closed_fast(),
            "W2R7-B6: evicted Routed proxy must be sealed"
        );
        assert!(weak_c1.upgrade().is_none());
        assert!(!proxy_c2.is_closed());
        drop(proxy_c1);
        drop(proxy_c2);

        // Same atomic eviction check for `Connecting` proxy:
        let peer_x = NodeId::new(0x0077_9901);
        let wire_x1 = WireActorRef {
            addr: ActorAddr::new(peer_x, ActorId::new(42)),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let (proxy_x1, is_c1) = reg_a
            .get_or_create_connecting_proxy::<EchoProto>(
                &sys_a,
                wire_x1.clone(),
                EchoProto::encode_variant,
            )
            .unwrap();
        assert!(is_c1);
        let pcb_x1 = reg_a.get_existing(wire_x1.addr).unwrap();
        let weak_x1 = proxy_x1.downgrade();
        let wire_x2 = WireActorRef {
            export_gen: ExportGeneration::INITIAL.next(),
            ..wire_x1.clone()
        };
        let (proxy_x2, is_c2) = reg_a
            .get_or_create_connecting_proxy::<EchoProto>(&sys_a, wire_x2, EchoProto::encode_variant)
            .unwrap();
        assert!(is_c2);
        assert!(
            pcb_x1.is_closed_fast(),
            "W2R7-B6: evicted Connecting proxy must be sealed"
        );
        assert!(weak_x1.upgrade().is_none());
        drop(proxy_x1);
        drop(proxy_x2);

        // ── 3. `W2R7-B5`: `get_or_create_routed_proxy` after `remove_route`
        //    MUST NOT insert into `self.proxies` or hijack a concurrent lazy dial!
        assert!(sys_a.remove_route(sys_c.node_id()));
        let wire_c_fresh = WireActorRef {
            addr: ActorAddr::new(sys_c.node_id(), ActorId::new(888)),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_c,
            advertised_host: None,
        };
        let dead_routed = reg_a
            .get_or_create_routed_proxy::<EchoProto>(
                &sys_a,
                wire_c_fresh.clone(),
                EchoProto::encode_variant,
            )
            .unwrap();
        assert!(dead_routed.is_closed());
        assert!(
            reg_a.get_existing(wire_c_fresh.addr).is_none(),
            "W2R7-B5: NoRoute must not pollute ProxyTable with a doomed Routed proxy"
        );
        let (conn_proxy, is_connecting) = reg_a
            .get_or_create_connecting_proxy::<EchoProto>(
                &sys_a,
                wire_c_fresh,
                EchoProto::encode_variant,
            )
            .unwrap();
        assert!(
            is_connecting,
            "W2R7-B5: concurrent direct lazy dial must observe is_connecting = true"
        );
        drop(dead_routed);
        drop(conn_proxy);

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// `W2R11-B1` regression: `promote_connecting_for_peer` MUST re-emit
    /// `ProxyWatch` on the replacement direct socket when `strong_refs == 0`
    /// and `watch_sent == true` (across `Ready -> Ready`, `Routed -> Ready`,
    /// and partially-flushed `Connecting -> Ready`) so a concurrent `0 -> 1`
    /// revival before `maybe_unwatch_and_gc` never leaves a live proxy with
    /// zero server-side watcher, while an un-revived proxy immediately follows
    /// up with a higher-`watch_seq` `ProxyUnwatch` and GCs cleanly (and normal
    /// `watch_sent == false` unreferenced `Connecting` proxies still emit zero
    /// watch/unwatch frames).
    #[tokio::test]
    async fn w2r11_b1_promote_reemits_watch_for_unreferenced_watched_proxy_and_gcs() {
        use std::collections::HashMap;
        use std::sync::atomic::Ordering;

        use crate::codec::WireActorRef;
        use crate::id::{ActorAddr, ActorId, ExportGeneration, InstanceNonce, NodeId};
        use crate::remote::AdvertisedEndpoint;
        use crate::remote::connection::ConnectionHandle;

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let reg = sys.remote_manager().proxy_registry();
        let peer = NodeId::new(0x0011_B101);
        let nonce = InstanceNonce::new(0x0011_B102);
        let session_id = 77u64;

        let l_old = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_old = l_old.local_addr().unwrap();
        let (c_old_res, s_old_res) =
            tokio::join!(tokio::net::TcpStream::connect(a_old), l_old.accept());
        let (c_old, (_s_old, _)) = (c_old_res.unwrap(), s_old_res.unwrap());
        let conn_old = ConnectionHandle::spawn_with_session(
            sys.clone(),
            peer,
            nonce,
            101,
            session_id,
            1,
            true,
            crate::remote::transport::TransportStream::Plain(c_old),
            crate::remote::frame::FrameDecoder::new(sys.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        let l_new = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_new = l_new.local_addr().unwrap();
        let (c_new_res, s_new_res) =
            tokio::join!(tokio::net::TcpStream::connect(a_new), l_new.accept());
        let (c_new, (mut s_new, _)) = (c_new_res.unwrap(), s_new_res.unwrap());
        let conn_new = ConnectionHandle::spawn_with_session(
            sys.clone(),
            peer,
            nonce,
            102,
            session_id,
            2,
            true,
            crate::remote::transport::TransportStream::Plain(c_new),
            crate::remote::frame::FrameDecoder::new(sys.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        let ep = AdvertisedEndpoint::tcp(a_new);
        let mk_wire = |aid: u64| WireActorRef {
            addr: ActorAddr::new(peer, ActorId::new(aid)),
            protocol_id: EchoProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep,
            advertised_host: None,
        };

        // 1. `Ready(conn_old)` with `strong_refs == 0 && watch_sent == true`
        let w_ready = mk_wire(1001);
        let pcb_ready =
            reg.allocate_ready_pcb::<EchoProto>(&sys, w_ready.clone(), Arc::clone(&conn_old));
        pcb_ready.strong_refs.store(0, Ordering::Release);

        // 2. `Routed` with `strong_refs == 0 && watch_sent == true`
        let w_routed = mk_wire(1002);
        let pcb_routed = reg.allocate_routed_pcb::<EchoProto>(&sys, w_routed.clone());
        pcb_routed.strong_refs.store(0, Ordering::Release);

        // 3. `Connecting` (mid-flush retry) with `strong_refs == 0 && watch_sent == true`
        let w_conn_watched = mk_wire(1003);
        let pcb_conn_watched =
            reg.allocate_connecting_pcb::<EchoProto>(&sys, w_conn_watched.clone());
        pcb_conn_watched.strong_refs.store(0, Ordering::Release);
        pcb_conn_watched.state.lock().unwrap().watch_sent = true;

        // 4. `Connecting` (normal unreferenced) with `strong_refs == 0 && watch_sent == false`
        let w_conn_unwatched = mk_wire(1004);
        let pcb_conn_unwatched =
            reg.allocate_connecting_pcb::<EchoProto>(&sys, w_conn_unwatched.clone());
        pcb_conn_unwatched.strong_refs.store(0, Ordering::Release);

        {
            let mut map = reg.proxies.lock().unwrap();
            map.insert(w_ready.addr, Arc::clone(&pcb_ready));
            map.insert(w_routed.addr, Arc::clone(&pcb_routed));
            map.insert(w_conn_watched.addr, Arc::clone(&pcb_conn_watched));
            map.insert(w_conn_unwatched.addr, Arc::clone(&pcb_conn_unwatched));
        }

        reg.promote_connecting_for_peer(peer, Arc::clone(&conn_new));

        // All four unreferenced proxies must have GC'd cleanly after promotion.
        assert!(reg.get_existing(w_ready.addr).is_none());
        assert!(reg.get_existing(w_routed.addr).is_none());
        assert!(reg.get_existing(w_conn_watched.addr).is_none());
        assert!(reg.get_existing(w_conn_unwatched.addr).is_none());

        // Read all emitted control frames on `conn_new` (bounded by a trailing Ping sentinel).
        conn_new
            .send_control_frame(&WireFrame::Ping { seq: 0x11B1 })
            .unwrap();
        let mut decoder = crate::remote::frame::FrameDecoder::new(sys.config().max_frame_size);
        let mut watches: HashMap<ActorId, u64> = HashMap::new();
        let mut unwatches: HashMap<ActorId, u64> = HashMap::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let raw = tokio::time::timeout(rem, decoder.read_next_frame(&mut s_new))
                .await
                .expect("timed out reading frames on conn_new")
                .unwrap()
                .expect("unexpected EOF on conn_new");
            let mut dec = DecodeCtx::new(&sys);
            match WireFrame::decode_raw(raw, &mut dec).unwrap() {
                WireFrame::ProxyWatch {
                    target, watch_seq, ..
                } => {
                    let prev = watches.insert(target, watch_seq.expect("watch_seq present"));
                    assert!(prev.is_none(), "duplicate ProxyWatch for {target}");
                }
                WireFrame::ProxyUnwatch {
                    target, watch_seq, ..
                } => {
                    let prev = unwatches.insert(target, watch_seq.expect("watch_seq present"));
                    assert!(prev.is_none(), "duplicate ProxyUnwatch for {target}");
                }
                WireFrame::Ping { seq: 0x11B1 } => break,
                _ => {}
            }
        }

        // Actors 1001, 1002, 1003 (`watch_sent == true`) MUST each have emitted
        // `ProxyWatch(w1)` followed by `ProxyUnwatch(w2)` with `w2 > w1` on `conn_new`.
        for aid in [ActorId::new(1001), ActorId::new(1002), ActorId::new(1003)] {
            let w_seq = watches
                .get(&aid)
                .copied()
                .unwrap_or_else(|| panic!("W2R11-B1: missing ProxyWatch on conn_new for {aid}"));
            let u_seq = unwatches
                .get(&aid)
                .copied()
                .unwrap_or_else(|| panic!("W2R11-B1: missing ProxyUnwatch on conn_new for {aid}"));
            assert!(
                u_seq > w_seq,
                "W2R11-B1: ProxyUnwatch ({u_seq}) must strictly follow ProxyWatch ({w_seq}) for {aid}"
            );
        }
        // Actor 1004 (`watch_sent == false`) MUST NOT emit redundant watch/unwatch frames.
        assert!(!watches.contains_key(&ActorId::new(1004)));
        assert!(!unwatches.contains_key(&ActorId::new(1004)));

        conn_old.close();
        conn_new.close();
        sys.shutdown().await.unwrap();
    }
}
