//! Zero-thread external synchronous endpoint [`ScopedActor`] (CAF `scoped_actor`
//! equivalent) borrowing the caller's synchronous OS thread.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use concurrent_queue::ConcurrentQueue;

use crate::actor::context::LocalRequesterCell;
use crate::actor::handle::MonitorTarget;
use crate::actor::lifecycle::{allocate_monitor_id, allocate_node_monitor_id};
use crate::actor::{ActorRef, Down, NodeDown};
use crate::blocking::handle::{BlockingMailBuilder, BlockingMailEndpoint};
use crate::error::RequestError;
use crate::id::{ActorAddr, MonitorId, NodeId, NodeMonitorId};
use crate::mailbox::waker::BlockingParker;
use crate::mailbox::{Priority, ResponseEnvelope};
use crate::protocol::Protocol;
use crate::registry::endpoint_dir::ResponseEndpoint;
use crate::request::MessageId;
use crate::request::promise::{RawReplyRoute, ReplySink};
use crate::runtime::control_block::LocalStrongKeepalive;
use crate::runtime::{ActorSystem, Clock, Scheduled};

const QUOTA_EXCEEDED_TAG: u64 = 1u64 << 63;
const SHUTDOWN_TAG: u64 = 1u64 << 62;
const LOCAL_NODE_TAG: u64 = 1u64 << 61;

/// High-water peak thresholds for tombstone-safe monitor map hysteresis shrinking (`EXT-B5`).
const MONITOR_MAP_EMPTY_SHRINK_PEAK: usize = 64;
const MONITOR_MAP_SPARSE_SHRINK_PEAK: usize = 256;

struct PeakTrackedMap<K, V> {
    map: HashMap<K, V>,
    peak: usize,
}

impl<K: Eq + std::hash::Hash, V> PeakTrackedMap<K, V> {
    #[inline]
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            peak: 0,
        }
    }

    #[inline]
    fn insert(&mut self, key: K, value: V) {
        self.map.insert(key, value);
        let len = self.map.len();
        if len > self.peak {
            self.peak = len;
        }
    }

    #[inline]
    fn remove(&mut self, key: &K) -> Option<V> {
        let removed = self.map.remove(key)?;
        if self.map.is_empty() {
            if self.peak > MONITOR_MAP_EMPTY_SHRINK_PEAK {
                self.map.shrink_to_fit();
                self.peak = 0;
            }
        } else if self.peak > MONITOR_MAP_SPARSE_SHRINK_PEAK
            && self.map.len().saturating_mul(4) < self.peak
        {
            let target = self.map.len().saturating_mul(2);
            self.map.shrink_to(target);
            self.peak = target;
        }
        Some(removed)
    }
}

#[inline]
const fn is_quota_tagged(raw: u64) -> bool {
    (raw & QUOTA_EXCEEDED_TAG) != 0
}

#[inline]
const fn is_shutdown_tagged(raw: u64) -> bool {
    (raw & SHUTDOWN_TAG) != 0
}

#[inline]
const fn is_local_node_tagged(raw: u64) -> bool {
    (raw & LOCAL_NODE_TAG) != 0
}

struct ScopedInbox {
    /// Lazily allocated only if an urgent (`Priority::High`) response arrives (`R4-PERF-05`).
    responses_high: std::sync::OnceLock<ConcurrentQueue<ResponseEnvelope>>,
    responses_normal: ConcurrentQueue<ResponseEnvelope>,
    /// Lazily allocated only if an actor monitor `Down` is delivered (`R4-PERF-05`).
    downs: std::sync::OnceLock<ConcurrentQueue<Down>>,
    /// Lazily allocated only if a `NodeDown` notification is delivered (`R4-PERF-05`).
    node_downs: std::sync::OnceLock<ConcurrentQueue<(NodeMonitorId, NodeDown)>>,
    closed: AtomicBool,
    parker: Arc<BlockingParker>,
    /// Shared clock & shutdown flag stored once per `ScopedActor` rather than
    /// cloned into every `ScopedReplySink` (`EXT-P3`), eliminating 4 atomic
    /// refcount operations per local request and shrinking `ScopedReplySink`.
    clock: Arc<dyn Clock>,
    system_shutdown: Arc<AtomicU8>,
}

impl ScopedInbox {
    fn new(system: &ActorSystem) -> Arc<Self> {
        Arc::new(Self {
            responses_high: std::sync::OnceLock::new(),
            responses_normal: ConcurrentQueue::unbounded(),
            downs: std::sync::OnceLock::new(),
            node_downs: std::sync::OnceLock::new(),
            closed: AtomicBool::new(false),
            parker: Arc::new(BlockingParker::new()),
            clock: Arc::clone(system.clock()),
            system_shutdown: system.shutdown_flag(),
        })
    }

    #[inline]
    fn push_response(&self, resp: ResponseEnvelope) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let _ = match resp.priority {
            Priority::High => self
                .responses_high
                .get_or_init(ConcurrentQueue::unbounded)
                .push(resp),
            Priority::Normal => self.responses_normal.push(resp),
        };
        self.parker.wake();
    }

    #[inline]
    fn pop_response(&self) -> Option<ResponseEnvelope> {
        self.responses_high
            .get()
            .and_then(|q| q.pop().ok())
            .or_else(|| self.responses_normal.pop().ok())
    }

    #[inline]
    fn push_down(&self, down: Down) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let _ = self
            .downs
            .get_or_init(ConcurrentQueue::unbounded)
            .push(down);
        self.parker.wake();
    }

    #[inline]
    fn push_node_down(&self, id: NodeMonitorId, nd: NodeDown) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let _ = self
            .node_downs
            .get_or_init(ConcurrentQueue::unbounded)
            .push((id, nd));
        self.parker.wake();
    }
}

struct ScopedReplySink {
    weak_inbox: Weak<ScopedInbox>,
    message_id: MessageId,
    original_sender: ActorAddr,
    responder: Option<ActorAddr>,
    priority: Priority,
}

impl ReplySink for ScopedReplySink {
    fn deliver_boxed(self: Box<Self>, value: Box<dyn Any + Send>) {
        if let Some(inbox) = self.weak_inbox.upgrade() {
            inbox.push_response(ResponseEnvelope::new(
                self.message_id,
                self.responder,
                self.priority,
                Ok(value),
            ));
        }
    }

    fn fail_request(self: Box<Self>, error: RequestError) {
        if let Some(inbox) = self.weak_inbox.upgrade() {
            inbox.push_response(ResponseEnvelope::new(
                self.message_id,
                self.responder,
                self.priority,
                Err(error),
            ));
        }
    }

    #[inline]
    fn message_id(&self) -> MessageId {
        self.message_id
    }

    #[inline]
    fn original_sender(&self) -> Option<ActorAddr> {
        Some(self.original_sender)
    }

    #[inline]
    fn priority(&self) -> Priority {
        self.priority
    }

    #[inline]
    fn clock(&self) -> Option<Arc<dyn Clock>> {
        self.weak_inbox.upgrade().map(|i| Arc::clone(&i.clock))
    }

    #[inline]
    fn is_system_shutting_down(&self) -> bool {
        self.weak_inbox.upgrade().is_none_or(|i| {
            i.system_shutdown.load(Ordering::Acquire) == crate::runtime::system::SYS_SHUTDOWN
        })
    }
}

struct ScopedMonitorSlot {
    target: MonitorTarget,
    delivered: Option<Down>,
    quota_released: bool,
}

struct ScopedNodeMonitorSlot {
    delivered: Option<NodeDown>,
    quota_released: bool,
}

/// External synchronous interaction endpoint borrowing the caller's current OS
/// thread (zero extra OS threads created; `!Sync`).
///
/// Allocates a temporary [`ActorAddr`] for attributed sends, blocking
/// request-response fan-out via [`BlockingMailBuilder`] /
/// [`crate::BlockingRequestHandle`], and blocking `monitor` / `wait_down` /
/// `monitor_node` / `wait_node_down`. Automatically cancels remaining waits and
/// releases quotas on [`Drop`].
///
/// # Example
///
/// ```
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::time::Duration;
/// use raf::prelude::*;
///
/// #[derive(Debug)]
/// struct Add { a: i64, b: i64 }
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.external.scoped_actor")]
/// enum CalcProto {
///     #[request(reply = i64)]
///     Add(Add),
/// }
///
/// struct Calc;
/// impl Actor for Calc { type Protocol = CalcProto; }
/// impl CalcProtoHandler for Calc {
///     fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
///         msg.a + msg.b
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let calc = sys.block_on(sys.spawn_ready(Calc)).unwrap();
/// {
///     let scoped = sys.scoped();
///     let sum = scoped
///         .mail(Add { a: 19, b: 23 })
///         .request(&calc, Duration::from_secs(5))
///         .receive()
///         .unwrap();
///     assert_eq!(sum, 42);
/// }
/// drop(calc);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct ScopedActor {
    addr: ActorAddr,
    system: ActorSystem,
    inbox: Arc<ScopedInbox>,
    parker_slot: Option<usize>,
    requester: Arc<LocalRequesterCell>,
    monitor_quota_active: Cell<usize>,
    monitors: RefCell<PeakTrackedMap<MonitorId, ScopedMonitorSlot>>,
    node_monitors: RefCell<PeakTrackedMap<NodeMonitorId, ScopedNodeMonitorSlot>>,
}

struct ScopedEndpointTarget {
    inbox: Weak<ScopedInbox>,
    requester: Weak<LocalRequesterCell>,
}

impl ResponseEndpoint for ScopedEndpointTarget {
    #[inline]
    fn deliver_response(&self, resp: ResponseEnvelope) -> bool {
        if let Some(inbox) = self.inbox.upgrade() {
            inbox.push_response(resp);
            true
        } else {
            false
        }
    }

    #[cfg(feature = "remote")]
    fn fail_requests_for_peer_incarnation(
        &self,
        peer: NodeId,
        scope: crate::request::pending::PeerRequestFailScope,
        error: RequestError,
    ) {
        if let (Some(inbox), Some(req)) = (self.inbox.upgrade(), self.requester.upgrade()) {
            // `EXT-B2`: Enqueue synthetic disconnect failures at `Priority::Normal`
            // so earlier `Priority::High` replies in `responses_high` AND earlier
            // `Priority::Normal` replies ahead in `responses_normal` both win FIFO.
            for id in req.pending_ids_for_peer_incarnation(peer, scope) {
                inbox.push_response(ResponseEnvelope::new(
                    id,
                    None,
                    Priority::Normal,
                    Err(error.clone()),
                ));
            }
        }
    }

    fn fail_all_pending(&self, error: RequestError) {
        if let (Some(inbox), Some(req)) = (self.inbox.upgrade(), self.requester.upgrade()) {
            // `EXT-B2`: Enqueue at `Priority::Normal` so already-queued `ResponseOk`
            // envelopes (both `High` and `Normal`) are drained before `SystemShutdown`.
            for id in req.all_pending_ids() {
                inbox.push_response(ResponseEnvelope::new(
                    id,
                    None,
                    Priority::Normal,
                    Err(error.clone()),
                ));
            }
        }
    }
}

struct ScopedCancelTimerGuard(Option<Scheduled>);

impl Drop for ScopedCancelTimerGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some(s) = self.0.take() {
            s.cancel();
        }
    }
}

impl ScopedActor {
    /// Creates a new thread-affine [`ScopedActor`] bound to `system`.
    ///
    /// # Panics (Debug Builds)
    ///
    /// Panics with a `debug_assert!` if called from inside an event-based
    /// [`crate::Actor`] handler or lifecycle hook, because blocking on a Tokio
    /// runtime worker thread can deadlock the actor system.
    pub(crate) fn new(system: ActorSystem) -> Self {
        debug_assert!(
            !crate::actor::cell::is_in_event_actor_context(),
            "ScopedActor must NOT be created or waited on inside an event-based Actor handler/hook"
        );
        let addr = system.allocate_actor_addr();
        let endpoint_user_limit = system.config().max_user_pending_requests_per_endpoint;
        let requester = Arc::new(LocalRequesterCell::new(
            system.node_id(),
            endpoint_user_limit,
            Arc::clone(system.pending_quota()),
        ));
        requester.enable_ready_queue();
        let inbox = ScopedInbox::new(&system);
        // `EXT-B3`: Never register in `active_scoped_parkers` or `EndpointDirectory`
        // on an already-shutdown `ActorSystem`, and close the TOCTOU window via
        // post-registration re-check paired with `register_external`'s `SeqCst` fence.
        let parker_slot = if system.is_fully_shutdown() {
            inbox.closed.store(true, Ordering::Release);
            None
        } else {
            let slot = system.register_scoped_parker(Arc::downgrade(&inbox.parker));
            system.endpoint_dir().register_external(
                addr.actor_id,
                ScopedEndpointTarget {
                    inbox: Arc::downgrade(&inbox),
                    requester: Arc::downgrade(&requester),
                },
            );
            if system.is_fully_shutdown() {
                inbox.closed.store(true, Ordering::Release);
                system.endpoint_dir().remove(addr.actor_id);
                system.unregister_scoped_parker(slot);
                None
            } else {
                Some(slot)
            }
        };
        Self {
            addr,
            system,
            inbox,
            parker_slot,
            requester,
            monitor_quota_active: Cell::new(0),
            monitors: RefCell::new(PeakTrackedMap::new()),
            node_monitors: RefCell::new(PeakTrackedMap::new()),
        }
    }

    /// Returns this scoped endpoint's temporary [`ActorAddr`].
    #[inline]
    pub fn addr(&self) -> ActorAddr {
        self.addr
    }

    /// Returns the number of currently active in-flight user pending requests
    /// (and active user monitors sharing the endpoint quota) on this scoped actor.
    #[inline]
    pub fn active_pending_requests(&self) -> usize {
        self.requester.active_user_requests()
    }

    /// Begins constructing an outgoing message attributed to this scoped actor
    /// (`sender = Some(self.addr())`).
    #[inline]
    pub fn mail<'c, M>(&'c self, msg: M) -> BlockingMailBuilder<'c, M> {
        BlockingMailBuilder::new(self, msg)
    }

    fn try_acquire_monitor_quota(&self) -> Result<(), RequestError> {
        // Share the exact per-endpoint user quota (SPEC §9.2) with pending requests!
        self.requester.try_reserve_external_user_slot()?;
        self.monitor_quota_active
            .set(self.monitor_quota_active.get() + 1);
        Ok(())
    }

    fn release_monitor_quota(&self) {
        let cur = self.monitor_quota_active.get();
        debug_assert!(cur > 0, "ScopedActor monitor quota underflow");
        self.monitor_quota_active.set(cur.saturating_sub(1));
        self.requester.release_external_user_slot();
    }

    fn drain_inbox(&self) {
        while let Some(resp) = self.inbox.pop_response() {
            self.requester.deliver_response(resp);
        }
        if let Some(downs) = self.inbox.downs.get() {
            while let Ok(down) = downs.pop() {
                let mut state = self.monitors.borrow_mut();
                if let Some(slot) = state.map.get_mut(&down.monitor_id)
                    && slot.delivered.is_none()
                {
                    slot.delivered = Some(down);
                    if !slot.quota_released {
                        slot.quota_released = true;
                        self.release_monitor_quota();
                    }
                }
            }
        }
        if let Some(node_downs) = self.inbox.node_downs.get() {
            while let Ok((id, nd)) = node_downs.pop() {
                let mut state = self.node_monitors.borrow_mut();
                if let Some(slot) = state.map.get_mut(&id)
                    && slot.delivered.is_none()
                {
                    slot.delivered = Some(nd);
                    if !slot.quota_released {
                        slot.quota_released = true;
                        self.release_monitor_quota();
                    }
                }
            }
        }
    }

    /// Registers a one-way ordered `monitor` on `who`.
    pub fn monitor<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        if self.system.is_fully_shutdown() {
            return MonitorId::new(allocate_monitor_id().as_u64() | SHUTDOWN_TAG);
        }
        if self.try_acquire_monitor_quota().is_err() {
            return MonitorId::new(allocate_monitor_id().as_u64() | QUOTA_EXCEEDED_TAG);
        }

        let id = allocate_monitor_id();
        let target = who.monitor_target();
        self.monitors.borrow_mut().insert(
            id,
            ScopedMonitorSlot {
                target,
                delivered: None,
                quota_released: false,
            },
        );

        let weak_inbox = Arc::downgrade(&self.inbox);
        who.install_monitor_callback(
            id,
            Priority::Normal,
            Box::new(move |down, _prio| {
                if let Some(inbox) = weak_inbox.upgrade() {
                    inbox.push_down(down);
                }
            }),
        );

        // `WL-B4`: Re-check after installing the callback so concurrent system
        // shutdown never leaks an orphaned monitor entry or endpoint quota.
        if self.system.is_fully_shutdown() {
            self.drain_inbox();
            let detach = {
                let mut state = self.monitors.borrow_mut();
                if state
                    .map
                    .get(&id)
                    .is_some_and(|slot| slot.delivered.is_none())
                {
                    state.remove(&id)
                } else {
                    None
                }
            };
            if let Some(mut slot) = detach {
                if !slot.quota_released {
                    slot.quota_released = true;
                    self.release_monitor_quota();
                }
                slot.target.remove_monitor_entry(id);
                return MonitorId::new(id.as_u64() | SHUTDOWN_TAG);
            }
        }
        id
    }

    /// Synonym for [`Self::monitor`].
    #[inline(always)]
    pub fn watch<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        self.monitor(who)
    }

    /// Cancels a previously registered monitor subscription and releases its quota.
    pub fn demonitor(&self, id: MonitorId) {
        if is_quota_tagged(id.as_u64()) || is_shutdown_tagged(id.as_u64()) {
            return;
        }
        let removed = self.monitors.borrow_mut().remove(&id);
        if let Some(mut slot) = removed {
            if !slot.quota_released {
                slot.quota_released = true;
                self.release_monitor_quota();
            }
            slot.target.remove_monitor_entry(id);
        }
    }

    /// Synonym for [`Self::demonitor`].
    #[inline(always)]
    pub fn unwatch(&self, id: MonitorId) {
        self.demonitor(id);
    }

    /// Blocks the current thread until [`Down`] arrives for `id`.
    pub fn wait_down(&self, id: MonitorId) -> Result<Down, RequestError> {
        self.wait_down_inner(id, None)
    }

    /// Blocks the current thread up to `dur` (measured on `system.clock()`)
    /// waiting for [`Down`] for `id`.
    ///
    /// If `clock.now() + dur` overflows `Instant`, treats the wait as unbounded
    /// rather than panicking.
    pub fn wait_down_timeout(&self, id: MonitorId, dur: Duration) -> Result<Down, RequestError> {
        let deadline = self.system.clock().now().checked_add(dur);
        self.wait_down_inner(id, deadline)
    }

    fn park_until_deadline(
        &self,
        deadline: Option<Instant>,
        custom_timer: &mut Option<ScopedCancelTimerGuard>,
    ) -> bool {
        let Some(dl) = deadline else {
            self.inbox.parker.wait();
            return true;
        };
        if self.system.uses_custom_clock() {
            if self.system.clock().now() >= dl {
                return false;
            }
            if custom_timer.is_none() {
                let weak_parker = Arc::downgrade(&self.inbox.parker);
                *custom_timer = Some(ScopedCancelTimerGuard(Some(self.system.clock().schedule(
                    dl,
                    Box::new(move || {
                        if let Some(p) = weak_parker.upgrade() {
                            p.wake();
                        }
                    }),
                ))));
            }
            if self.system.clock().now() >= dl {
                return false;
            }
            self.inbox.parker.wait();
            self.system.clock().now() < dl
        } else {
            // `EXT-B1`: Check real-clock deadline both before and after
            // `BlockingParker::wait_until(dl)` so stale or continuous unrelated
            // `PARKER_NOTIFIED` wakeups can never livelock past `dl`.
            if Instant::now() >= dl {
                return false;
            }
            self.inbox.parker.wait_until(dl) && Instant::now() < dl
        }
    }

    fn wait_down_inner(
        &self,
        id: MonitorId,
        deadline: Option<Instant>,
    ) -> Result<Down, RequestError> {
        if is_shutdown_tagged(id.as_u64()) {
            return Err(RequestError::SystemShutdown);
        }
        if is_quota_tagged(id.as_u64()) {
            return Err(RequestError::TooManyPendingRequests);
        }

        let mut custom_timer = None;
        loop {
            self.drain_inbox();
            {
                let mut state = self.monitors.borrow_mut();
                let Some(slot) = state.map.get_mut(&id) else {
                    return Err(RequestError::BrokenPromise);
                };
                if let Some(down) = slot.delivered.take() {
                    let mut removed = state.remove(&id).expect("slot present");
                    if !removed.quota_released {
                        removed.quota_released = true;
                        self.release_monitor_quota();
                    }
                    return Ok(down);
                }
                if self.system.is_fully_shutdown() {
                    let mut removed = state.remove(&id).expect("slot present");
                    if !removed.quota_released {
                        removed.quota_released = true;
                        self.release_monitor_quota();
                    }
                    drop(state);
                    // `WL-B4`: Detach callback from surviving (e.g. cross-system)
                    // target strictly outside the borrow before returning.
                    removed.target.remove_monitor_entry(id);
                    return Err(RequestError::SystemShutdown);
                }
            }

            if !self.park_until_deadline(deadline, &mut custom_timer) {
                self.drain_inbox();
                let mut state = self.monitors.borrow_mut();
                if let Some(slot) = state.map.get_mut(&id)
                    && let Some(down) = slot.delivered.take()
                {
                    let mut removed = state.remove(&id).expect("slot present");
                    if !removed.quota_released {
                        removed.quota_released = true;
                        self.release_monitor_quota();
                    }
                    return Ok(down);
                }
                return Err(RequestError::Timeout);
            }
        }
    }

    /// Registers a node disconnect monitor on `node_id`.
    pub fn monitor_node(&self, node_id: NodeId) -> NodeMonitorId {
        if node_id == self.system.node_id() {
            return NodeMonitorId::new(allocate_node_monitor_id().as_u64() | LOCAL_NODE_TAG);
        }
        if self.system.is_shutting_down() {
            return NodeMonitorId::new(allocate_node_monitor_id().as_u64() | SHUTDOWN_TAG);
        }
        if self.try_acquire_monitor_quota().is_err() {
            return NodeMonitorId::new(allocate_node_monitor_id().as_u64() | QUOTA_EXCEEDED_TAG);
        }

        let id = allocate_node_monitor_id();
        self.node_monitors.borrow_mut().insert(
            id,
            ScopedNodeMonitorSlot {
                delivered: None,
                quota_released: false,
            },
        );

        let weak_inbox = Arc::downgrade(&self.inbox);
        self.system.register_node_monitor(
            id,
            node_id,
            Box::new(move |nd| {
                if let Some(inbox) = weak_inbox.upgrade() {
                    inbox.push_node_down(id, nd);
                }
            }),
        );

        // `WL-B4`: Re-check after registration so concurrent shutdown never
        // leaves an orphaned node-monitor slot or leaked quota.
        if self.system.is_shutting_down() {
            self.drain_inbox();
            let detach = {
                let mut state = self.node_monitors.borrow_mut();
                if state
                    .map
                    .get(&id)
                    .is_some_and(|slot| slot.delivered.is_none())
                {
                    state.remove(&id)
                } else {
                    None
                }
            };
            if let Some(mut slot) = detach {
                self.system.demonitor_node(id);
                if !slot.quota_released {
                    slot.quota_released = true;
                    self.release_monitor_quota();
                }
                return NodeMonitorId::new(id.as_u64() | SHUTDOWN_TAG);
            }
        }
        id
    }

    /// Synonym for [`Self::monitor_node`].
    #[inline(always)]
    pub fn watch_node(&self, node_id: NodeId) -> NodeMonitorId {
        self.monitor_node(node_id)
    }

    /// Cancels a previously registered node monitor and releases its quota.
    pub fn demonitor_node(&self, id: NodeMonitorId) {
        if is_local_node_tagged(id.as_u64())
            || is_quota_tagged(id.as_u64())
            || is_shutdown_tagged(id.as_u64())
        {
            return;
        }
        self.system.demonitor_node(id);
        if let Some(mut slot) = self.node_monitors.borrow_mut().remove(&id)
            && !slot.quota_released
        {
            slot.quota_released = true;
            self.release_monitor_quota();
        }
    }

    /// Synonym for [`Self::demonitor_node`].
    #[inline(always)]
    pub fn unwatch_node(&self, id: NodeMonitorId) {
        self.demonitor_node(id);
    }

    /// Blocks until [`NodeDown`] arrives for `id`.
    pub fn wait_node_down(&self, id: NodeMonitorId) -> Result<NodeDown, RequestError> {
        self.wait_node_down_inner(id, None)
    }

    /// Blocks up to `dur` (measured on `system.clock()`) waiting for
    /// [`NodeDown`] for `id`.
    ///
    /// If `clock.now() + dur` overflows `Instant`, treats the wait as unbounded
    /// rather than panicking.
    pub fn wait_node_down_timeout(
        &self,
        id: NodeMonitorId,
        dur: Duration,
    ) -> Result<NodeDown, RequestError> {
        let deadline = self.system.clock().now().checked_add(dur);
        self.wait_node_down_inner(id, deadline)
    }

    fn wait_node_down_inner(
        &self,
        id: NodeMonitorId,
        deadline: Option<Instant>,
    ) -> Result<NodeDown, RequestError> {
        if is_local_node_tagged(id.as_u64()) {
            let mut custom_timer = None;
            loop {
                if self.system.is_shutting_down() {
                    return Err(RequestError::SystemShutdown);
                }
                if !self.park_until_deadline(deadline, &mut custom_timer) {
                    if self.system.is_shutting_down() {
                        return Err(RequestError::SystemShutdown);
                    }
                    return Err(RequestError::Timeout);
                }
            }
        }
        if is_shutdown_tagged(id.as_u64()) {
            return Err(RequestError::SystemShutdown);
        }
        if is_quota_tagged(id.as_u64()) {
            return Err(RequestError::TooManyPendingRequests);
        }

        let mut custom_timer = None;
        loop {
            self.drain_inbox();
            {
                let mut state = self.node_monitors.borrow_mut();
                let Some(slot) = state.map.get_mut(&id) else {
                    return Err(RequestError::BrokenPromise);
                };
                if let Some(nd) = slot.delivered.take() {
                    let mut removed = state.remove(&id).expect("slot present");
                    if !removed.quota_released {
                        removed.quota_released = true;
                        self.release_monitor_quota();
                    }
                    return Ok(nd);
                }
                if self.system.is_fully_shutdown() {
                    let mut removed = state.remove(&id).expect("slot present");
                    if !removed.quota_released {
                        removed.quota_released = true;
                        self.release_monitor_quota();
                    }
                    drop(state);
                    self.system.demonitor_node(id);
                    return Err(RequestError::SystemShutdown);
                }
            }

            if !self.park_until_deadline(deadline, &mut custom_timer) {
                self.drain_inbox();
                let mut state = self.node_monitors.borrow_mut();
                if let Some(slot) = state.map.get_mut(&id)
                    && let Some(nd) = slot.delivered.take()
                {
                    let mut removed = state.remove(&id).expect("slot present");
                    if !removed.quota_released {
                        removed.quota_released = true;
                        self.release_monitor_quota();
                    }
                    return Ok(nd);
                }
                return Err(RequestError::Timeout);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn monitor_map_capacities(&self) -> (usize, usize) {
        (
            self.monitors.borrow().map.capacity(),
            self.node_monitors.borrow().map.capacity(),
        )
    }
}

impl BlockingMailEndpoint for ScopedActor {
    #[inline]
    fn sender_addr(&self) -> ActorAddr {
        self.addr
    }

    #[inline]
    fn system_ref(&self) -> &ActorSystem {
        &self.system
    }

    #[inline]
    fn requester_cell(&self) -> &LocalRequesterCell {
        &self.requester
    }

    #[inline]
    fn acquire_keepalive(&self) -> Option<LocalStrongKeepalive> {
        None
    }

    fn make_reply_route(
        &self,
        message_id: MessageId,
        responder: Option<ActorAddr>,
        priority: Priority,
    ) -> RawReplyRoute {
        RawReplyRoute::new(ScopedReplySink {
            weak_inbox: Arc::downgrade(&self.inbox),
            message_id,
            original_sender: self.addr,
            responder,
            priority,
        })
    }

    fn schedule_timeout(
        &self,
        message_id: MessageId,
        priority: Priority,
        deadline: Instant,
    ) -> Scheduled {
        let weak_inbox = Arc::downgrade(&self.inbox);
        self.system.clock().schedule(
            deadline,
            Box::new(move || {
                if let Some(inbox) = weak_inbox.upgrade() {
                    inbox.push_response(ResponseEnvelope::new(
                        message_id,
                        None,
                        priority,
                        Err(RequestError::Timeout),
                    ));
                }
            }),
        )
    }

    fn schedule_fan_out_timeout(
        &self,
        mut message_ids: crate::request::fan_out::SmallFanOutIds,
        priority: Priority,
        deadline: Instant,
    ) -> Scheduled {
        let weak_inbox = Arc::downgrade(&self.inbox);
        let weak_req = Arc::downgrade(&self.requester);
        self.system.clock().schedule(
            deadline,
            Box::new(move || {
                if let Some(inbox) = weak_inbox.upgrade() {
                    let req_opt = weak_req.upgrade();
                    while let Some(mid) = message_ids.pop_front() {
                        if req_opt.as_ref().is_none_or(|r| r.is_slot_pending(mid)) {
                            inbox.push_response(ResponseEnvelope::new(
                                mid,
                                None,
                                priority,
                                Err(RequestError::Timeout),
                            ));
                        }
                    }
                }
            }),
        )
    }

    fn wait_for_response(
        &self,
        message_id: MessageId,
    ) -> Result<Box<dyn Any + Send>, RequestError> {
        match self.wait_for_any_response(&[message_id]) {
            Ok((_, res)) => res,
            Err(err) => Err(err),
        }
    }

    fn wait_for_any_response(
        &self,
        message_ids: &[MessageId],
    ) -> crate::blocking::handle::BlockingAnyResponseOutcome {
        loop {
            self.drain_inbox();
            if message_ids.len() == 1 {
                if let Some(res) = self.requester.try_take_ready_slot(message_ids[0]) {
                    return Ok((0, res));
                }
            } else if let Some(hit) = self.requester.take_matching_ready_slot(message_ids) {
                return Ok(hit);
            }
            if self.system.is_fully_shutdown() {
                // Re-drain once in case a final reply raced with Step 5, then
                // cancel all remaining slots so Step 5 races can never hang.
                self.drain_inbox();
                for (idx, &mid) in message_ids.iter().enumerate() {
                    if let Some(res) = self.requester.try_take_ready_slot(mid) {
                        return Ok((idx, res));
                    }
                }
                for &mid in message_ids {
                    self.requester.cancel(mid);
                }
                return Err(RequestError::SystemShutdown);
            }
            self.inbox.parker.wait();
        }
    }

    #[inline]
    fn cancel_request(&self, message_id: MessageId) {
        self.requester.cancel(message_id);
    }
}

impl Drop for ScopedActor {
    fn drop(&mut self) {
        self.inbox.closed.store(true, Ordering::Release);
        if let Some(slot) = self.parker_slot {
            self.system.unregister_scoped_parker(slot);
            self.system.endpoint_dir().remove(self.addr.actor_id);
        }
        self.requester.cancel_all_pending();

        let leftover_monitors: Vec<(MonitorId, ScopedMonitorSlot)> =
            self.monitors.get_mut().map.drain().collect();
        for (id, mut slot) in leftover_monitors {
            if !slot.quota_released {
                slot.quota_released = true;
                self.release_monitor_quota();
            }
            slot.target.remove_monitor_entry(id);
        }

        let leftover_node_monitors: Vec<(NodeMonitorId, ScopedNodeMonitorSlot)> =
            self.node_monitors.get_mut().map.drain().collect();
        for (id, mut slot) in leftover_node_monitors {
            self.system.demonitor_node(id);
            if !slot.quota_released {
                slot.quota_released = true;
                self.release_monitor_quota();
            }
        }
    }
}

impl fmt::Debug for ScopedActor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedActor")
            .field("addr", &self.addr)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RequestMessage;
    use crate::actor::{Actor, Context, HandlerDispatch};
    use crate::config::ActorSystemConfig;
    use crate::error::ExitReason;
    use crate::id::{ActorId, CodecId, ProtocolId, ProtocolVersion, VariantId};
    use crate::protocol::Payload;
    use crate::request::pending::QuotaClass;

    #[derive(Clone, Debug)]
    struct TestEcho(u64);

    #[derive(Clone, Debug)]
    enum ExtScopedProto {
        Echo(TestEcho),
    }

    impl Protocol for ExtScopedProto {
        const WIRE_NAME: &'static str = "test.external.scoped_audit";
        const PROTOCOL_ID: ProtocolId = ProtocolId::new(0xE500_0001);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::new(1);
        type BlockingMessage = Self;

        fn into_blocking_message(payload: Payload<Self>, _reply: Option<RawReplyRoute>) -> Self {
            match payload {
                Payload::Owned(m) => m,
                Payload::Shared(a) => (*a).clone(),
            }
        }
    }

    impl RequestMessage<ExtScopedProto> for TestEcho {
        const VARIANT_ID: VariantId = VariantId::new(1);
        type Reply = u64;
        fn into_protocol(self) -> ExtScopedProto {
            ExtScopedProto::Echo(self)
        }
    }

    struct EchoActor;

    impl Actor for EchoActor {
        type Protocol = ExtScopedProto;
    }

    impl HandlerDispatch for EchoActor {
        const IS_SYNC: bool = true;

        fn dispatch_sync(
            &mut self,
            _ctx: &mut Context<Self>,
            payload: Payload<Self::Protocol>,
            reply_route: Option<RawReplyRoute>,
        ) {
            let msg = match payload {
                Payload::Owned(m) => m,
                Payload::Shared(a) => (*a).clone(),
            };
            match msg {
                ExtScopedProto::Echo(TestEcho(v)) => {
                    if let Some(route) = reply_route {
                        route.deliver(v);
                    }
                }
            }
        }

        async fn dispatch_async(
            &mut self,
            ctx: &mut Context<Self>,
            payload: Payload<Self::Protocol>,
            reply_route: Option<RawReplyRoute>,
        ) {
            self.dispatch_sync(ctx, payload, reply_route);
        }
    }

    #[test]
    fn ext_b1_real_clock_wait_down_and_node_down_respect_deadline_under_continuous_wakeups() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let target = sys.block_on(sys.spawn_ready(EchoActor)).unwrap();
        let scoped = sys.scoped();

        let mon_id = scoped.monitor(&target);
        let local_mon_id = scoped.monitor_node(sys.node_id());

        // Continuously wake `scoped.inbox.parker` from another thread to simulate
        // constant unrelated inbox events (late replies, sibling monitors, etc.).
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let parker_bg = Arc::clone(&scoped.inbox.parker);
        let waker_thread = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                parker_bg.wake();
                std::thread::sleep(Duration::from_micros(100));
            }
        });

        let t0 = Instant::now();
        let res_actor = scoped.wait_down_timeout(mon_id, Duration::from_millis(25));
        assert_eq!(res_actor, Err(RequestError::Timeout));
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "wait_down_timeout livelocked past deadline under continuous unrelated wakeups"
        );

        let t1 = Instant::now();
        let res_local = scoped.wait_node_down_timeout(local_mon_id, Duration::from_millis(25));
        assert_eq!(res_local, Err(RequestError::Timeout));
        assert!(
            t1.elapsed() < Duration::from_secs(2),
            "wait_node_down_timeout livelocked past deadline under continuous unrelated wakeups"
        );

        stop.store(true, Ordering::Relaxed);
        waker_thread.join().unwrap();

        // Stale permit left over from prior activity must not delay `Duration::ZERO` timeout.
        scoped.inbox.parker.wake();
        assert_eq!(
            scoped.wait_down_timeout(mon_id, Duration::ZERO),
            Err(RequestError::Timeout)
        );

        // Monitor must remain armed and still deliver `Down` when target actually exits.
        target.kill();
        let down = scoped
            .wait_down_timeout(mon_id, Duration::from_secs(5))
            .expect("target kill must deliver Down");
        assert_eq!(down.source, target.addr());
        assert_eq!(down.reason, ExitReason::Kill);

        drop(scoped);
        drop(target);
        sys.shutdown_blocking().unwrap();
    }

    #[test]
    fn ext_b2_scoped_synthetic_failures_do_not_overtake_queued_normal_response_ok() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let scoped = sys.scoped();
        let remote_peer = NodeId::new(9_099);

        // 1. Shutdown `fail_all_pending` must not overtake an earlier Normal `ResponseOk`.
        let mid1 = scoped
            .requester
            .allocate(QuotaClass::User, Some(sys.node_id()), None)
            .unwrap();
        let target_ep = ScopedEndpointTarget {
            inbox: Arc::downgrade(&scoped.inbox),
            requester: Arc::downgrade(&scoped.requester),
        };
        assert!(target_ep.deliver_response(ResponseEnvelope::new(
            mid1,
            Some(ActorAddr::new(sys.node_id(), ActorId::new(10))),
            Priority::Normal,
            Ok(Box::new(777u64)),
        )));
        target_ep.fail_all_pending(RequestError::SystemShutdown);

        let boxed = scoped.wait_for_response(mid1).expect("ResponseOk must win");
        assert_eq!(*boxed.downcast::<u64>().unwrap(), 777u64);

        // 2. Remote peer disconnect `fail_requests_for_peer_incarnation` must not overtake
        //    an earlier Normal `ResponseOk` already pushed into `ScopedInbox`.
        #[cfg(feature = "remote")]
        {
            let mid2 = scoped
                .requester
                .allocate_with_nonce(QuotaClass::User, Some(remote_peer), None, None)
                .unwrap();
            assert!(target_ep.deliver_response(ResponseEnvelope::new(
                mid2,
                Some(ActorAddr::new(remote_peer, ActorId::new(20))),
                Priority::Normal,
                Ok(Box::new(888u64)),
            )));
            target_ep.fail_requests_for_peer_incarnation(
                remote_peer,
                crate::request::pending::PeerRequestFailScope::All,
                RequestError::RemoteLinkUnreachable,
            );
            let boxed2 = scoped
                .wait_for_response(mid2)
                .expect("remote ResponseOk must beat later disconnect failure");
            assert_eq!(*boxed2.downcast::<u64>().unwrap(), 888u64);
        }
        let _ = remote_peer;

        assert_eq!(scoped.active_pending_requests(), 0);
        drop(scoped);
        sys.shutdown_blocking().unwrap();
    }

    #[test]
    fn ext_b3_scoped_after_shutdown_skips_registration_and_sync_request_fast_fails() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let target = sys.block_on(sys.spawn_ready(EchoActor)).unwrap();
        sys.shutdown_blocking().unwrap();

        assert_eq!(sys.endpoint_dir().len(), 0);
        let scoped = sys.scoped();
        assert!(scoped.parker_slot.is_none());
        assert_eq!(sys.endpoint_dir().len(), 0);
        assert_eq!(
            scoped
                .mail(TestEcho(1))
                .request(&target, Duration::from_secs(1))
                .receive(),
            Err(RequestError::SystemShutdown)
        );
        drop(scoped);

        assert_eq!(
            crate::external::sync_request(&target, TestEcho(2), Duration::from_secs(1)),
            Err(RequestError::SystemShutdown)
        );
        assert_eq!(sys.endpoint_dir().len(), 0);
    }

    #[test]
    fn ext_b5_and_p3_scoped_monitor_map_shrinks_and_reply_sink_compact() {
        assert!(
            std::mem::size_of::<ScopedReplySink>() <= 64,
            "ScopedReplySink should fit inside a 64-byte allocator class, got {}",
            std::mem::size_of::<ScopedReplySink>()
        );

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let target = sys.block_on(sys.spawn_ready(EchoActor)).unwrap();
        let scoped = sys.scoped();

        // Burst above empty-shrink peak (> 64), then clear -> capacity shrinks to 0.
        let ids: Vec<MonitorId> = (0..120).map(|_| scoped.monitor(&target)).collect();
        assert_eq!(scoped.active_pending_requests(), 120);
        let (cap_peak, _) = scoped.monitor_map_capacities();
        assert!(cap_peak >= 120);
        for id in ids {
            scoped.demonitor(id);
        }
        assert_eq!(scoped.active_pending_requests(), 0);
        let (cap_after, _) = scoped.monitor_map_capacities();
        assert_eq!(
            cap_after, 0,
            "empty monitor map must reclaim burst capacity"
        );

        // Sparse burst above 256 -> shrink_to(2 * remaining).
        let ids2: Vec<MonitorId> = (0..300).map(|_| scoped.monitor(&target)).collect();
        let (cap_big, _) = scoped.monitor_map_capacities();
        assert!(cap_big >= 300);
        for id in &ids2[..250] {
            scoped.demonitor(*id);
        }
        let (cap_sparse, _) = scoped.monitor_map_capacities();
        assert!(
            cap_sparse < cap_big,
            "sparse monitor map should shrink from {cap_big}, got {cap_sparse}"
        );
        for id in &ids2[250..] {
            scoped.demonitor(*id);
        }
        assert_eq!(scoped.active_pending_requests(), 0);

        drop(scoped);
        drop(target);
        sys.shutdown_blocking().unwrap();
    }
}
