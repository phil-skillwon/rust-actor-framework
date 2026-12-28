//! Pull-model execution context [`BlockingCtx<A>`] for dedicated OS-thread
//! [`BlockingActor`]s.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::actor::context::LocalRequesterCell;
use crate::actor::lifecycle::{
    allocate_node_monitor_id, demonitor_local_actor, link_local_actors, monitor_local_actor,
    unlink_local_actors,
};
use crate::actor::{Actor, ActorRef, Context, HandlerDispatch, WeakActorRef};
use crate::blocking::handle::{BlockingMailBuilder, BlockingMailEndpoint};
use crate::blocking::{BlockingActor, BlockingEvent, ReceiveTimeout};
use crate::config::{BlockingOptions, SpawnOptions};
use crate::error::{ActorError, ErrorCode, ExitReason, RequestError};
use crate::id::{ActorAddr, MonitorId, NodeId, NodeMonitorId};
use crate::mailbox::{ControlSignal, EnvelopeBody, Priority, ResponseEnvelope};
use crate::protocol::Protocol;
use crate::request::MessageId;
use crate::request::promise::{LocalActorReplySink, RawReplyRoute};
use crate::runtime::control_block::{
    HostAnchor, LocalStrongKeepalive, LocalWeakHeader, ParkDecision,
};
use crate::runtime::{ActorSystem, DetachedHandle, Scheduled};

struct BlockingControlState {
    deferred_controls: VecDeque<ControlSignal>,
    node_monitors: Option<HashSet<NodeMonitorId>>,
    pending_stop: Option<ExitReason>,
    draining_shutdown: bool,
    unreachable_pending: bool,
}

/// Execution context passed to [`BlockingActor::on_start`],
/// [`BlockingActor::run`], and [`BlockingActor::on_exit`].
///
/// Single-threaded (`!Sync`), exclusively bound to the actor's dedicated OS thread.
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
/// struct Ping(u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.blocking.ctx")]
/// enum PingProto {
///     #[request(reply = u32)]
///     Ping(Ping),
/// }
///
/// struct Poller;
///
/// impl BlockingActor for Poller {
///     type Protocol = PingProto;
///
///     fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
///         loop {
///             match ctx.receive_timeout(Duration::from_millis(50)) {
///                 Ok(BlockingEvent::Message(PingProtoBlockingMessage::Ping(p, reply))) => {
///                     reply.deliver(p.0 + 1);
///                 }
///                 Ok(BlockingEvent::Stop(_)) => break,
///                 Ok(_) | Err(ReceiveTimeout) => {}
///             }
///         }
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let poller = sys
///     .block_on(sys.spawn_blocking_ready(Poller, BlockingOptions::default()))
///     .unwrap();
/// assert_eq!(sync_request(&poller, Ping(9), Duration::from_secs(5)).unwrap(), 10);
/// drop(poller);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct BlockingCtx<A: BlockingActor> {
    addr: ActorAddr,
    anchor: HostAnchor<A::Protocol, ()>,
    weak_header: LocalWeakHeader,
    system: ActorSystem,
    requester: Arc<LocalRequesterCell>,
    trap_exit: Cell<bool>,
    has_pending_stop: Cell<bool>,
    has_deferred_controls: Cell<bool>,
    has_shutdown_or_unreachable: Cell<bool>,
    current_sender: Cell<Option<ActorAddr>>,
    current_broadcaster: Cell<Option<ActorAddr>>,
    ctrl: RefCell<BlockingControlState>,
    _actor: PhantomData<fn() -> A>,
}

impl<A: BlockingActor> BlockingCtx<A> {
    pub(crate) fn new(
        addr: ActorAddr,
        anchor: HostAnchor<A::Protocol, ()>,
        weak_header: LocalWeakHeader,
        system: ActorSystem,
    ) -> Self {
        let _ = weak_header.get_or_init_requester(&system);
        let requester = weak_header
            .requester_arc()
            .expect("just initialized requester");
        requester.enable_ready_queue();
        Self {
            addr,
            anchor,
            weak_header,
            system,
            requester,
            trap_exit: Cell::new(false),
            has_pending_stop: Cell::new(false),
            has_deferred_controls: Cell::new(false),
            has_shutdown_or_unreachable: Cell::new(false),
            current_sender: Cell::new(None),
            current_broadcaster: Cell::new(None),
            ctrl: RefCell::new(BlockingControlState {
                deferred_controls: VecDeque::new(),
                node_monitors: None,
                pending_stop: None,
                draining_shutdown: false,
                unreachable_pending: false,
            }),
            _actor: PhantomData,
        }
    }

    // ── Identity, Metadata & Lifecycle Controls ──────────────────────────────

    /// Returns this blocking actor's 16-byte global [`ActorAddr`].
    #[inline]
    pub fn self_addr(&self) -> ActorAddr {
        self.addr
    }

    /// Returns a strong [`ActorRef`] pointing to this blocking actor.
    #[inline]
    pub fn self_ref(&self) -> ActorRef<A::Protocol> {
        ActorRef::from_local(self.anchor.weak_ref().self_ref_from_host())
    }

    /// Returns a non-owning [`WeakActorRef`] pointing to this blocking actor.
    #[inline]
    pub fn self_weak(&self) -> WeakActorRef<A::Protocol> {
        WeakActorRef::from_local(self.anchor.weak_ref())
    }

    /// Returns a reference to the owning [`ActorSystem`].
    #[inline]
    pub fn system(&self) -> &ActorSystem {
        &self.system
    }

    /// Returns the logical sender address of the message most recently returned
    /// by [`Self::receive`] or [`Self::receive_timeout`].
    #[inline]
    pub fn sender(&self) -> Option<ActorAddr> {
        self.current_sender.get()
    }

    /// Returns the broadcaster address if the most recently received message
    /// arrived via multicast fan-out, otherwise `None`.
    #[inline]
    pub fn broadcaster(&self) -> Option<ActorAddr> {
        self.current_broadcaster.get()
    }

    /// Configures whether abnormal linked exits are delivered as
    /// [`BlockingEvent::LinkedDown`] (`true`) instead of automatically
    /// terminating the actor via [`BlockingEvent::Stop`] (`false`, the default).
    #[inline]
    pub fn set_trap_exit(&mut self, trap: bool) {
        self.trap_exit.set(trap);
    }

    /// Returns the current `trap_exit` setting (default `false`).
    #[inline]
    pub fn trap_exit(&self) -> bool {
        self.trap_exit.get()
    }

    /// Begins constructing an outgoing message attributed to this actor
    /// (`sender = Some(self_addr)`).
    #[inline]
    pub fn mail<'c, M>(&'c self, msg: M) -> BlockingMailBuilder<'c, M> {
        BlockingMailBuilder::new(self, msg)
    }

    /// Registers a one-way ordered `monitor` on `who` (`Priority::Normal`).
    #[inline]
    pub fn monitor<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        monitor_local_actor(&self.weak_header, who, Priority::Normal)
    }

    /// Returns the number of currently active in-flight user pending requests
    /// on this blocking actor's `PendingTable`.
    #[inline]
    pub fn active_pending_requests(&self) -> usize {
        self.requester.active_user_requests()
    }

    /// Synonym for [`Self::monitor`].
    #[inline(always)]
    pub fn watch<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        self.monitor(who)
    }

    /// Registers a `Priority::High` monitor on `who`.
    #[inline]
    pub fn monitor_urgent<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        monitor_local_actor(&self.weak_header, who, Priority::High)
    }

    /// Synonym for [`Self::monitor_urgent`].
    #[inline(always)]
    pub fn watch_urgent<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        self.monitor_urgent(who)
    }

    /// Cancels a previously registered monitor subscription.
    #[inline]
    pub fn demonitor(&self, id: MonitorId) {
        demonitor_local_actor(&self.weak_header, id);
    }

    /// Synonym for [`Self::demonitor`].
    #[inline(always)]
    pub fn unwatch(&self, id: MonitorId) {
        self.demonitor(id);
    }

    /// Establishes a symmetric, idempotent bidirectional `link` with `who`.
    #[inline]
    pub fn link<P: Protocol>(&self, who: &ActorRef<P>) {
        link_local_actors(&self.weak_header, who);
    }

    /// Symmetrically removes any active `link` with `who`.
    #[inline]
    pub fn unlink<P: Protocol>(&self, who: &ActorRef<P>) {
        unlink_local_actors(&self.weak_header, who);
    }

    /// Registers a node disconnect monitor on `node_id`.
    ///
    /// Delivers [`BlockingEvent::NodeDown`] via the high-priority control channel
    /// when `node_id` disconnects (or immediately if neither connected nor
    /// connecting, excluding the local node).
    pub fn monitor_node(&self, node_id: NodeId) -> NodeMonitorId {
        let id = allocate_node_monitor_id();
        if node_id == self.system.node_id() || self.anchor.header().is_closed() {
            return id;
        }
        self.ctrl
            .borrow_mut()
            .node_monitors
            .get_or_insert_with(HashSet::new)
            .insert(id);
        let weak_hdr = self.weak_header.clone();
        self.system.register_node_monitor(
            id,
            node_id,
            Box::new(move |nd| {
                weak_hdr.push_control(ControlSignal::NodeDown(id, nd));
            }),
        );
        id
    }

    /// Synonym for [`Self::monitor_node`].
    #[inline(always)]
    pub fn watch_node(&self, node_id: NodeId) -> NodeMonitorId {
        self.monitor_node(node_id)
    }

    /// Cancels a previously registered node disconnect monitor and suppresses
    /// any already-queued [`BlockingEvent::NodeDown`] for `id` (`WL-B5`).
    pub fn demonitor_node(&self, id: NodeMonitorId) {
        if let Some(ref mut nm) = self.ctrl.borrow_mut().node_monitors {
            nm.remove(&id);
        }
        self.system.demonitor_node(id);
    }

    /// Synonym for [`Self::demonitor_node`].
    #[inline(always)]
    pub fn unwatch_node(&self, id: NodeMonitorId) {
        self.demonitor_node(id);
    }

    #[inline]
    fn accept_node_down(&self, id: NodeMonitorId) -> bool {
        self.ctrl
            .borrow_mut()
            .node_monitors
            .as_mut()
            .is_some_and(|nm| nm.remove(&id))
    }

    fn cleanup_node_monitors(&self) {
        if let Some(nm) = self.ctrl.borrow_mut().node_monitors.take() {
            for id in nm {
                self.system.demonitor_node(id);
            }
        }
    }

    /// Requests voluntary termination with `reason`.
    ///
    /// Subsequent [`Self::receive`] calls return [`BlockingEvent::Stop`], and
    /// returning from `run` invokes `on_exit(reason)`.
    #[inline]
    pub fn quit(&self, reason: ExitReason) {
        self.record_stop_reason(reason);
    }

    /// Idempotently sends a preemptive `Kill` signal to `who`.
    #[inline]
    pub fn kill<P: Protocol>(&self, who: &ActorRef<P>) {
        who.kill();
    }

    /// Returns a zero-allocation stack [`Spawner`](crate::Spawner) builder bound
    /// to this actor's [`ActorSystem`] for configuring and spawning child actors.
    #[inline]
    pub const fn spawner(&self) -> crate::runtime::Spawner<'_> {
        self.system.spawner()
    }

    /// Spawns a child event-based actor on the same [`ActorSystem`].
    #[inline]
    pub fn spawn<C>(&self, actor: C) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.system.spawn(actor)
    }

    /// Spawns a child event-based actor constructed asynchronously inside its
    /// own `ActorTask` via `init` (eliminating `Option<T>` boilerplate for
    /// async-initialized resources).
    ///
    /// `init` replaces [`Actor::on_start`] for the spawned child actor.
    #[inline]
    pub fn spawn_with<C, F, Fut>(&self, init: F) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
        F: FnOnce(Context<C>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<C, ActorError>> + Send + 'static,
    {
        self.system.spawn_with(init)
    }

    /// Spawns a child event-based actor with explicit [`SpawnOptions`].
    #[inline]
    pub fn spawn_with_options<C>(
        &self,
        actor: C,
        opts: SpawnOptions,
    ) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.system.spawn_with_options(actor, opts)
    }

    /// Atomically spawns a child event-based actor and establishes a symmetric
    /// bidirectional [`Self::link`] **before** the child actor's task is
    /// scheduled on Tokio.
    #[inline]
    pub fn spawn_linked<C>(&self, actor: C) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.spawn_linked_with_options(actor, SpawnOptions::default())
    }

    /// Atomically spawns a child event-based actor with explicit [`SpawnOptions`]
    /// and establishes a symmetric bidirectional [`Self::link`] **before** the
    /// child actor's task is scheduled on Tokio.
    #[inline]
    pub fn spawn_linked_with_options<C>(
        &self,
        actor: C,
        opts: SpawnOptions,
    ) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        crate::actor::cell::spawn_event_actor_hooked(&self.system, actor, opts, None, |child| {
            self.link(child);
        })
    }

    /// Atomically spawns a child event-based actor and installs a one-way
    /// ordered [`Self::monitor`] **before** the child actor's task is
    /// scheduled on Tokio.
    #[inline]
    pub fn spawn_monitored<C>(
        &self,
        actor: C,
    ) -> Result<(ActorRef<C::Protocol>, MonitorId), ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.spawn_monitored_with_options(actor, SpawnOptions::default())
    }

    /// Synonym for [`Self::spawn_monitored`].
    #[inline(always)]
    pub fn spawn_watched<C>(
        &self,
        actor: C,
    ) -> Result<(ActorRef<C::Protocol>, MonitorId), ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.spawn_monitored(actor)
    }

    /// Atomically spawns a child event-based actor with explicit [`SpawnOptions`]
    /// and installs a one-way ordered [`Self::monitor`] **before** the child
    /// actor's task is scheduled on Tokio (`R4-BUG-08`).
    #[inline]
    pub fn spawn_monitored_with_options<C>(
        &self,
        actor: C,
        opts: SpawnOptions,
    ) -> Result<(ActorRef<C::Protocol>, MonitorId), ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        let mut monitor_id = MonitorId::new(0);
        let child_ref = crate::actor::cell::spawn_event_actor_hooked(
            &self.system,
            actor,
            opts,
            None,
            |child| {
                monitor_id = self.monitor(child);
            },
        )?;
        Ok((child_ref, monitor_id))
    }

    /// Synonym for [`Self::spawn_monitored_with_options`].
    #[inline(always)]
    pub fn spawn_watched_with_options<C>(
        &self,
        actor: C,
        opts: SpawnOptions,
    ) -> Result<(ActorRef<C::Protocol>, MonitorId), ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.spawn_monitored_with_options(actor, opts)
    }

    /// Spawns a child dedicated-thread [`BlockingActor`] on the same [`ActorSystem`].
    #[inline]
    pub fn spawn_blocking<C>(
        &self,
        actor: C,
        opts: BlockingOptions,
    ) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: BlockingActor,
    {
        self.system.spawn_blocking(actor, opts)
    }

    /// Spawns a fire-and-forget detached Tokio task tracked by the system.
    #[inline]
    pub fn spawn_detached<Fut>(&self, fut: Fut) -> DetachedHandle
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.system.spawn_detached(fut)
    }

    // ── Pull-Model Blocking Receive API ──────────────────────────────────────

    /// Blocks the dedicated OS thread until the next [`BlockingEvent`] arrives.
    ///
    /// Strict channel order: `Control` -> `Response` (drained into `PendingTable`)
    /// -> `High` -> `Normal` (FIFO within each level).
    pub fn receive(&mut self) -> BlockingEvent<A::Protocol> {
        match self.receive_inner(None) {
            Ok(ev) => ev,
            Err(ReceiveTimeout) => unreachable!("unbounded receive cannot time out"),
        }
    }

    /// Blocks the dedicated OS thread up to `dur` waiting for the next
    /// [`BlockingEvent`], returning `Err(ReceiveTimeout)` if the deadline expires.
    ///
    /// Computes the deadline via the system's abstract [`crate::Clock`]; when a
    /// custom or virtual clock (such as `MockClock`) is configured, advancing
    /// the clock deterministically wakes this thread without real sleeps.
    pub fn receive_timeout(
        &mut self,
        dur: Duration,
    ) -> Result<BlockingEvent<A::Protocol>, ReceiveTimeout> {
        self.receive_inner(Some(dur))
    }

    fn receive_inner(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<BlockingEvent<A::Protocol>, ReceiveTimeout> {
        struct CancelTimerGuard(Option<Scheduled>);
        impl Drop for CancelTimerGuard {
            fn drop(&mut self) {
                if let Some(sched) = self.0.take() {
                    sched.cancel();
                }
            }
        }

        // Clear metadata up front so every non-message return (including
        // `Err(ReceiveTimeout)`, `BLK-B5`) leaves `sender()` / `broadcaster()`
        // cleanly reset to `None`.
        self.clear_meta();

        let immediate_timeout = timeout == Some(Duration::ZERO);
        let use_custom_clock =
            timeout.is_some() && !immediate_timeout && self.system.uses_custom_clock();
        // Lazily compute the absolute deadline only when the mailbox is empty
        // and we actually reach Step 6 (`BLK-P2`), avoiding `Instant::now()` /
        // `MockClock` lock on already-ready messages and on `Duration::ZERO`.
        let mut computed_deadline: Option<Option<Instant>> = None;
        let mut custom_timer = CancelTimerGuard(None);

        loop {
            // 1. If a terminal stop reason is already recorded (e.g. `ctx.quit`,
            //    `Kill`, or untrapped abnormal `LinkedExit` during a request wait),
            //    surface it immediately!
            if self.has_pending_stop.get()
                && let Some(reason) = self.peek_stop_reason()
            {
                return Ok(BlockingEvent::Stop(reason));
            }

            // 2 & 3. Drain deferred/live Control signals (highest priority) and
            //        ready Response envelopes only when present (`BLK-P2`: single
            //        atomic load + zero `RefCell` borrows on pure-business fast path).
            if self.has_deferred_controls.get() || self.anchor.mailbox().has_aux_pending() {
                while let Some(sig) = self.pop_next_control() {
                    match sig {
                        ControlSignal::Kill => {
                            self.record_kill_stop();
                            return Ok(BlockingEvent::Stop(ExitReason::Kill));
                        }
                        ControlSignal::Unreachable => {
                            // Preserve send-then-drop delivery guarantee: finish
                            // draining any business envelopes enqueued strictly
                            // before the last external ActorRef dropped!
                            self.ctrl.borrow_mut().unreachable_pending = true;
                            self.has_shutdown_or_unreachable.set(true);
                        }
                        ControlSignal::Quit(reason) => {
                            self.record_stop_reason(reason.clone());
                            return Ok(BlockingEvent::Stop(reason));
                        }
                        ControlSignal::UserShutdown => {
                            self.ctrl.borrow_mut().draining_shutdown = true;
                            self.has_shutdown_or_unreachable.set(true);
                        }
                        ControlSignal::NodeDown(id, nd) => {
                            if !self.accept_node_down(id) {
                                continue;
                            }
                            return Ok(BlockingEvent::NodeDown(nd));
                        }
                        ControlSignal::LinkedExit(seq, exit) => {
                            if !self.anchor.header().accept_linked_exit(exit.source, seq) {
                                continue;
                            }
                            // SPEC §8.2: `ExitReason::Kill` is unconditionally fatal even with trap_exit=true.
                            if exit.reason == ExitReason::Kill {
                                self.record_kill_stop();
                                return Ok(BlockingEvent::Stop(ExitReason::Kill));
                            }
                            if self.trap_exit.get() {
                                return Ok(BlockingEvent::LinkedDown(exit));
                            }
                            if !exit.reason.is_normal() {
                                let r = exit.reason;
                                self.record_stop_reason(r.clone());
                                return Ok(BlockingEvent::Stop(r));
                            }
                            // Default trap_exit=false ignores ExitReason::Normal.
                        }
                    }
                }

                // Drain any ready Response envelopes into PendingTable so
                // concurrently issued BlockingRequestHandles stay up to date.
                while let Some(resp) = self.anchor.mailbox().pop_response() {
                    self.requester.deliver_response(resp);
                }
            }

            // 4. Pop next High/Normal business envelope.
            if let Some(env) = self.anchor.mailbox().pop_envelope() {
                let sender = env.sender();
                let broadcaster = env.broadcaster();
                match env.body {
                    EnvelopeBody::Message(payload) | EnvelopeBody::Multicast { payload, .. } => {
                        self.current_sender.set(sender);
                        self.current_broadcaster.set(broadcaster);
                        crate::telemetry::record_processed_messages(A::Protocol::WIRE_NAME, 1);
                        let blocking_msg =
                            <A::Protocol as Protocol>::into_blocking_message(payload, None);
                        return Ok(BlockingEvent::Message(blocking_msg));
                    }
                    EnvelopeBody::Request {
                        payload, reply_to, ..
                    } => {
                        self.current_sender.set(sender);
                        self.current_broadcaster.set(broadcaster);
                        crate::telemetry::record_processed_messages(A::Protocol::WIRE_NAME, 1);
                        let blocking_msg = <A::Protocol as Protocol>::into_blocking_message(
                            crate::protocol::Payload::Owned(payload),
                            Some(reply_to),
                        );
                        return Ok(BlockingEvent::Message(blocking_msg));
                    }
                    EnvelopeBody::Down(down) => {
                        let down = *down;
                        if !self.anchor.header().clear_fired_monitor(down.monitor_id) {
                            continue;
                        }
                        return Ok(BlockingEvent::WatchedDown(down));
                    }
                    EnvelopeBody::Action(_) => {
                        // Blocking actors do not expose closure `run_delayed`; ignore defensively.
                        continue;
                    }
                }
            }

            // 5. If unreachable or draining for system shutdown and mailbox is
            //    now empty -> emit terminal Stop event.
            if self.has_shutdown_or_unreachable.get() {
                let (unreachable_pending, draining_shutdown) = {
                    let ctrl = self.ctrl.borrow();
                    (ctrl.unreachable_pending, ctrl.draining_shutdown)
                };
                if unreachable_pending {
                    self.record_stop_reason(ExitReason::Unreachable);
                    return Ok(BlockingEvent::Stop(ExitReason::Unreachable));
                }
                if draining_shutdown {
                    self.record_stop_reason(ExitReason::UserShutdown);
                    return Ok(BlockingEvent::Stop(ExitReason::UserShutdown));
                }
            }

            // 6. Fast non-parking path when `timeout` is `Duration::ZERO` or the
            //    computed `deadline` has already expired: preserves Case 1
            //    `Unreachable` and `AlreadyClosed` checks without flipping
            //    `ACTIVE_BIT` (`BLK-P1`) and with zero `clock.now()` calls on
            //    `Duration::ZERO` (`BLK-P2`).
            let (deadline, already_expired) = if immediate_timeout {
                (None, true)
            } else if let Some(dur) = timeout {
                match computed_deadline {
                    Some(dl) => (dl, dl.is_some_and(|d| self.system.clock().now() >= d)),
                    None => {
                        let dl = self.system.clock().now().checked_add(dur);
                        computed_deadline = Some(dl);
                        (dl, false)
                    }
                }
            } else {
                (None, false)
            };

            if already_expired {
                match self.anchor.check_unreachable_or_closed_after_drain() {
                    ParkDecision::Continue => continue,
                    ParkDecision::Unreachable => {
                        self.record_stop_reason(ExitReason::Unreachable);
                        return Ok(BlockingEvent::Stop(ExitReason::Unreachable));
                    }
                    ParkDecision::AlreadyClosed => {
                        let reason = self.inspect_closed_control_reason();
                        if matches!(reason, ExitReason::Unreachable)
                            && (self.anchor.mailbox().has_envelopes()
                                || self.has_deferred_controls.get())
                        {
                            self.ctrl.borrow_mut().unreachable_pending = true;
                            self.has_shutdown_or_unreachable.set(true);
                            continue;
                        }
                        self.record_stop_reason(reason.clone());
                        return Ok(BlockingEvent::Stop(reason));
                    }
                    ParkDecision::Park => return Err(ReceiveTimeout),
                }
            }

            // Clear any stale wake permit strictly BEFORE the Dekker idle check
            // (`try_park_or_unreachable_after_drain`) so prior fast responses do
            // not force a wasted double-park cycle (`BLK-P1`).
            self.anchor.mailbox().wake_slot().clear_blocking_permit();

            match self.anchor.try_park_or_unreachable_after_drain() {
                ParkDecision::Continue => continue,
                ParkDecision::Unreachable => {
                    self.record_stop_reason(ExitReason::Unreachable);
                    return Ok(BlockingEvent::Stop(ExitReason::Unreachable));
                }
                ParkDecision::AlreadyClosed => {
                    let reason = self.inspect_closed_control_reason();
                    if matches!(reason, ExitReason::Unreachable)
                        && (self.anchor.mailbox().has_envelopes()
                            || self.has_deferred_controls.get())
                    {
                        self.ctrl.borrow_mut().unreachable_pending = true;
                        self.has_shutdown_or_unreachable.set(true);
                        continue;
                    }
                    self.record_stop_reason(reason.clone());
                    return Ok(BlockingEvent::Stop(reason));
                }
                ParkDecision::Park => match deadline {
                    None => {
                        self.anchor.mailbox().wake_slot().wait_blocking();
                        self.anchor.header().ensure_active_on_wake();
                    }
                    Some(dl) => {
                        if use_custom_clock {
                            // Lazily arm the custom / virtual `Clock` timer only
                            // when actually parking (`BLK-P2`), then re-check
                            // `clock.now() >= dl` so a concurrent `MockClock::advance`
                            // before registration can never strand this thread.
                            if custom_timer.0.is_none()
                                && let Some(weak_parker) =
                                    self.anchor.mailbox().wake_slot().weak_blocking_parker()
                            {
                                let sched = self.system.clock().schedule(
                                    dl,
                                    Box::new(move || {
                                        if let Some(parker) = weak_parker.upgrade() {
                                            parker.wake();
                                        }
                                    }),
                                );
                                custom_timer.0 = Some(sched);
                            }
                            if self.system.clock().now() >= dl {
                                self.anchor.header().ensure_active_on_wake();
                                if self.anchor.header().is_closed()
                                    || self.anchor.mailbox().has_any_work()
                                {
                                    continue;
                                }
                                return Err(ReceiveTimeout);
                            }
                            self.anchor.mailbox().wake_slot().wait_blocking();
                            self.anchor.header().ensure_active_on_wake();
                            if self.system.clock().now() >= dl
                                && !self.anchor.mailbox().has_any_work()
                            {
                                if self.anchor.header().is_closed() {
                                    continue;
                                }
                                return Err(ReceiveTimeout);
                            }
                        } else {
                            let woken = self.anchor.mailbox().wake_slot().wait_blocking_until(dl);
                            // CRITICAL: Restore ACTIVE_BIT immediately upon returning
                            // from parked sleep (even on timeout) so concurrent
                            // external ref drops never treat a running thread as parked!
                            self.anchor.header().ensure_active_on_wake();
                            if !woken && !self.anchor.mailbox().has_any_work() {
                                if self.anchor.header().is_closed() {
                                    continue;
                                }
                                return Err(ReceiveTimeout);
                            }
                        }
                    }
                },
            }
        }
    }

    // ── Internal Control & Lifecycle Helpers ─────────────────────────────────

    #[inline]
    fn clear_meta(&self) {
        self.current_sender.set(None);
        self.current_broadcaster.set(None);
    }

    #[inline]
    fn pop_next_control(&self) -> Option<ControlSignal> {
        if self.has_deferred_controls.get() {
            let mut ctrl = self.ctrl.borrow_mut();
            let deferred = ctrl.deferred_controls.pop_front();
            if ctrl.deferred_controls.is_empty() {
                self.has_deferred_controls.set(false);
            }
            if deferred.is_some() {
                return deferred;
            }
        }
        self.anchor.mailbox().pop_control()
    }

    #[inline]
    fn record_stop_reason(&self, reason: ExitReason) {
        let mut ctrl = self.ctrl.borrow_mut();
        if ctrl.pending_stop.is_none() {
            ctrl.pending_stop = Some(reason);
            self.has_pending_stop.set(true);
        }
    }

    #[inline]
    fn record_kill_stop(&self) {
        // Kill always takes precedence as the terminal stop reason.
        self.ctrl.borrow_mut().pending_stop = Some(ExitReason::Kill);
        self.has_pending_stop.set(true);
    }

    #[inline]
    pub(crate) fn peek_stop_reason(&self) -> Option<ExitReason> {
        if !self.has_pending_stop.get() {
            return None;
        }
        self.ctrl.borrow().pending_stop.clone()
    }

    fn inspect_closed_control_reason(&self) -> ExitReason {
        let mut deferred_added = false;
        let mut draining = false;
        let mut found_terminal: Option<ExitReason> = None;
        {
            let mut ctrl = self.ctrl.borrow_mut();
            while let Some(sig) = self.anchor.mailbox().pop_control() {
                match sig {
                    ControlSignal::Kill => {
                        found_terminal = Some(ExitReason::Kill);
                        break;
                    }
                    ControlSignal::LinkedExit(seq, ref exit) if exit.reason == ExitReason::Kill => {
                        if self.anchor.header().accept_linked_exit(exit.source, seq) {
                            found_terminal = Some(ExitReason::Kill);
                            break;
                        }
                    }
                    ControlSignal::Quit(r) => {
                        found_terminal = Some(r);
                        break;
                    }
                    ControlSignal::Unreachable => {
                        // Keep scanning so a trailing `Kill` / `Quit` still takes
                        // precedence (`BLK-B1`, matching `src/actor/cell.rs`).
                    }
                    ControlSignal::UserShutdown => {
                        draining = true;
                    }
                    other => {
                        ctrl.deferred_controls.push_back(other);
                        deferred_added = true;
                    }
                }
            }
            if draining {
                ctrl.draining_shutdown = true;
                self.has_shutdown_or_unreachable.set(true);
            }
            if deferred_added {
                self.has_deferred_controls.set(true);
            }
        }
        found_terminal.unwrap_or(ExitReason::Unreachable)
    }

    pub(crate) fn check_early_control_before_start(&self) -> Option<ExitReason> {
        let mut saw_unreachable = false;
        let mut found_quit: Option<ExitReason> = None;
        while let Some(sig) = self.anchor.mailbox().pop_control() {
            match sig {
                ControlSignal::Kill => {
                    self.record_kill_stop();
                    return Some(ExitReason::Kill);
                }
                ControlSignal::LinkedExit(seq, ref exit) if exit.reason == ExitReason::Kill => {
                    if self.anchor.header().accept_linked_exit(exit.source, seq) {
                        self.record_kill_stop();
                        return Some(ExitReason::Kill);
                    }
                }
                ControlSignal::Quit(reason) => {
                    if found_quit.is_none() {
                        found_quit = Some(reason);
                    }
                }
                ControlSignal::Unreachable => {
                    // Keep scanning the control queue so a trailing `Kill` or
                    // `LinkedExit(Kill)` still takes precedence (`BLK-B1`).
                    saw_unreachable = true;
                }
                other => {
                    self.ctrl.borrow_mut().deferred_controls.push_back(other);
                    self.has_deferred_controls.set(true);
                }
            }
        }
        if let Some(reason) = found_quit {
            self.record_stop_reason(reason.clone());
            return Some(reason);
        }
        if saw_unreachable {
            if self.anchor.mailbox().has_envelopes() {
                self.ctrl.borrow_mut().unreachable_pending = true;
                self.has_shutdown_or_unreachable.set(true);
            } else {
                self.record_stop_reason(ExitReason::Unreachable);
                return Some(ExitReason::Unreachable);
            }
        }
        None
    }

    /// Processes a single control signal during [`BlockingMailEndpoint::wait_for_any_response`],
    /// mutating `ctrl` in-place with zero temporary `VecDeque` allocations.
    ///
    /// Returns `Some(err)` if the wait must abort immediately or `None` if execution continues.
    fn handle_control_during_wait(
        &self,
        sig: ControlSignal,
        ctrl: &mut BlockingControlState,
    ) -> Option<RequestError> {
        match sig {
            ControlSignal::Kill => {
                ctrl.pending_stop = Some(ExitReason::Kill);
                self.has_pending_stop.set(true);
                Some(RequestError::SystemShutdown)
            }
            ControlSignal::Unreachable => {
                if ctrl.pending_stop.is_none() {
                    ctrl.pending_stop = Some(ExitReason::Unreachable);
                    self.has_pending_stop.set(true);
                }
                Some(RequestError::SystemShutdown)
            }
            ControlSignal::Quit(reason) => {
                if ctrl.pending_stop.is_none() {
                    ctrl.pending_stop = Some(reason);
                    self.has_pending_stop.set(true);
                }
                Some(RequestError::SystemShutdown)
            }
            ControlSignal::UserShutdown => {
                ctrl.draining_shutdown = true;
                self.has_shutdown_or_unreachable.set(true);
                None
            }
            ControlSignal::LinkedExit(seq, exit) => {
                if exit.reason == ExitReason::Kill {
                    if !self.anchor.header().accept_linked_exit(exit.source, seq) {
                        return None;
                    }
                    ctrl.pending_stop = Some(ExitReason::Kill);
                    self.has_pending_stop.set(true);
                    return Some(RequestError::SystemShutdown);
                }
                if self.trap_exit.get() {
                    ctrl.deferred_controls
                        .push_back(ControlSignal::LinkedExit(seq, exit));
                    None
                } else if !exit.reason.is_normal() {
                    if !self.anchor.header().accept_linked_exit(exit.source, seq) {
                        return None;
                    }
                    let reason = exit.reason;
                    if ctrl.pending_stop.is_none() {
                        ctrl.pending_stop = Some(reason.clone());
                        self.has_pending_stop.set(true);
                    }
                    Some(match reason {
                        ExitReason::Failed(err) => RequestError::Failed(err),
                        other => RequestError::Failed(ActorError::with_message(
                            ErrorCode::ActorSystemShutdown,
                            format!("blocking request interrupted by linked exit: {other}"),
                        )),
                    })
                } else {
                    // `WL-B3`: Consume pending/suppressed accounting even when
                    // `trap_exit == false` ignores a `Normal` linked exit so
                    // `pending_linked_exits` never leaks and future abnormal
                    // exits are never falsely suppressed.
                    let _ = self.anchor.header().accept_linked_exit(exit.source, seq);
                    None
                }
            }
            ControlSignal::NodeDown(id, nd) => {
                ctrl.deferred_controls
                    .push_back(ControlSignal::NodeDown(id, nd));
                None
            }
        }
    }

    pub(crate) fn mark_running(&self) {
        self.anchor
            .header()
            .set_phase(crate::runtime::control_block::ActorPhase::Running);
    }

    /// Runs steps 1 and 2 of the unified 6-step exit sequence prior to `on_exit`.
    pub(crate) fn begin_unified_exit(&mut self, reason: &ExitReason) {
        // Record terminal stop reason BEFORE setting `CLOSED_BIT = 1` so any
        // `.request().receive()` invoked inside `on_exit` fails fast instead of
        // deadlocking forever on a closed mailbox that drops replies/timeouts.
        self.record_stop_reason(reason.clone());
        self.anchor.header().mark_closed();
        self.anchor
            .header()
            .set_phase(crate::runtime::control_block::ActorPhase::Exiting);
        let _ = self.anchor.mailbox().close_and_drain();
        self.requester.cancel_all_pending();
        self.cleanup_node_monitors();
        self.clear_meta();
    }

    /// Runs steps 4 & 5 of the unified 6-step exit sequence (`notify_terminated`).
    pub(crate) fn finish_termination_fanout(&self, reason: &ExitReason) {
        self.anchor.header().notify_terminated(reason);
    }
}

impl<A: BlockingActor> BlockingMailEndpoint for BlockingCtx<A> {
    #[inline]
    fn sender_addr(&self) -> ActorAddr {
        self.addr
    }

    #[inline]
    fn system_ref(&self) -> &ActorSystem {
        &self.system
    }

    #[inline]
    fn is_endpoint_closed(&self) -> bool {
        self.anchor.header().is_closed()
    }

    #[inline]
    fn requester_cell(&self) -> &LocalRequesterCell {
        &self.requester
    }

    #[inline]
    fn acquire_keepalive(&self) -> Option<LocalStrongKeepalive> {
        Some(self.weak_header.acquire_host_strong_keepalive())
    }

    fn make_reply_route(
        &self,
        message_id: MessageId,
        responder: Option<ActorAddr>,
        priority: Priority,
    ) -> RawReplyRoute {
        RawReplyRoute::new(LocalActorReplySink::new(
            self.weak_header.clone(),
            message_id,
            Some(self.addr),
            responder,
            priority,
        ))
    }

    fn schedule_timeout(
        &self,
        message_id: MessageId,
        priority: Priority,
        deadline: Instant,
    ) -> Scheduled {
        let header = self.weak_header.clone();
        self.system.clock().schedule(
            deadline,
            Box::new(move || {
                let _ = header.push_response_if_open(ResponseEnvelope::new(
                    message_id,
                    None,
                    priority,
                    Err(RequestError::Timeout),
                ));
            }),
        )
    }

    fn schedule_fan_out_timeout(
        &self,
        mut message_ids: crate::request::fan_out::SmallFanOutIds,
        priority: Priority,
        deadline: Instant,
    ) -> Scheduled {
        let header = self.weak_header.clone();
        self.system.clock().schedule(
            deadline,
            Box::new(move || {
                if header.is_closed() {
                    return;
                }
                let req_opt = header.requester();
                while let Some(mid) = message_ids.pop_front() {
                    if req_opt.is_none_or(|r| r.is_slot_pending(mid)) {
                        let _ = header.push_response_if_open(ResponseEnvelope::new(
                            mid,
                            None,
                            priority,
                            Err(RequestError::Timeout),
                        ));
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
            Err(abort_err) => {
                self.requester.cancel(message_id);
                Err(abort_err)
            }
        }
    }

    fn wait_for_any_response(
        &self,
        message_ids: &[MessageId],
    ) -> crate::blocking::handle::BlockingAnyResponseOutcome {
        if self.has_pending_stop.get()
            && let Some(reason) = self.peek_stop_reason()
        {
            return Err(match reason {
                ExitReason::Failed(err) => RequestError::Failed(err),
                _ => RequestError::SystemShutdown,
            });
        }
        if self.anchor.header().is_closed() {
            return Err(RequestError::SystemShutdown);
        }

        // Scan any pre-existing `deferred_controls` ONCE up front in-place
        // with zero temporary `VecDeque` allocations (`BLK-P3`): `trap_exit`
        // cannot change during `&self` wait, so signals vetted here never need
        // to be re-scanned on subsequent loop wakeups.
        if self.has_deferred_controls.get() {
            let control_abort = {
                let mut ctrl = self.ctrl.borrow_mut();
                let initial_len = ctrl.deferred_controls.len();
                let mut abort = None;
                for i in 0..initial_len {
                    let Some(sig) = ctrl.deferred_controls.pop_front() else {
                        break;
                    };
                    if let Some(err) = self.handle_control_during_wait(sig, &mut ctrl) {
                        // Rotate remaining unprocessed signals behind the kept
                        // prefix so FIFO order matches the original queue order.
                        let remaining = initial_len - 1 - i;
                        ctrl.deferred_controls.rotate_left(remaining);
                        abort = Some(err);
                        break;
                    }
                }
                self.has_deferred_controls
                    .set(!ctrl.deferred_controls.is_empty());
                abort
            };
            if let Some(err) = control_abort {
                return Err(err);
            }
        }

        loop {
            if self.has_pending_stop.get()
                && let Some(reason) = self.peek_stop_reason()
            {
                return Err(match reason {
                    ExitReason::Failed(err) => RequestError::Failed(err),
                    _ => RequestError::SystemShutdown,
                });
            }
            if self.anchor.header().is_closed() {
                return Err(RequestError::SystemShutdown);
            }

            if self.anchor.mailbox().has_aux_pending() {
                if let Some(first_sig) = self.anchor.mailbox().pop_control() {
                    let control_abort = {
                        let mut ctrl = self.ctrl.borrow_mut();
                        let mut abort = self.handle_control_during_wait(first_sig, &mut ctrl);
                        if abort.is_none() {
                            while let Some(sig) = self.anchor.mailbox().pop_control() {
                                if let Some(err) = self.handle_control_during_wait(sig, &mut ctrl) {
                                    abort = Some(err);
                                    break;
                                }
                            }
                        }
                        if !ctrl.deferred_controls.is_empty() {
                            self.has_deferred_controls.set(true);
                        }
                        abort
                    };
                    if let Some(err) = control_abort {
                        return Err(err);
                    }
                }

                while let Some(resp) = self.anchor.mailbox().pop_response() {
                    self.requester.deliver_response(resp);
                }
            }

            if message_ids.len() == 1 {
                if let Some(res) = self.requester.try_take_ready_slot(message_ids[0]) {
                    return Ok((0, res));
                }
            } else if let Some(hit) = self.requester.take_matching_ready_slot(message_ids) {
                return Ok(hit);
            }

            self.anchor.mailbox().wake_slot().wait_blocking();
        }
    }

    #[inline]
    fn cancel_request(&self, message_id: MessageId) {
        self.requester.cancel(message_id);
    }
}

impl<A: BlockingActor> Drop for BlockingCtx<A> {
    fn drop(&mut self) {
        self.cleanup_node_monitors();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::Exit;
    use crate::config::ActorSystemConfig;
    use crate::id::{ActorId, CodecId, ProtocolId, ProtocolVersion};
    use crate::mailbox::WakeSlot;
    use crate::protocol::{Payload, stable_protocol_id};

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum UnitBlockingProto {
        Ping,
    }

    impl Protocol for UnitBlockingProto {
        const WIRE_NAME: &'static str = "raf.test.blocking.unit";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::RAF_BINARY;
        type BlockingMessage = ();
        fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}
    }

    impl crate::protocol::OneWayMessage<UnitBlockingProto> for UnitBlockingProto {
        #[inline]
        fn into_protocol(self) -> UnitBlockingProto {
            self
        }
    }

    struct DummyBlocking;
    impl BlockingActor for DummyBlocking {
        type Protocol = UnitBlockingProto;
        fn run(&mut self, _ctx: &mut BlockingCtx<Self>) {}
    }

    #[test]
    fn wl_b3_and_wl_b6_blocking_ctx_early_linked_kill_and_normal_wait_response_accounting() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. `WL-B6`: `check_early_control_before_start` must abort immediately on
        //    active `LinkedExit(Kill)` (while ignoring a suppressed one).
        let addr1 = sys.allocate_actor_addr();
        let (strong1, anchor1) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr1,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak1 = strong1.weak_header();
        let ctx1 =
            BlockingCtx::<DummyBlocking>::new(addr1, anchor1, weak1.clone(), sys.internal_view());
        let killer_addr = ActorAddr::new(sys.node_id(), ActorId::new(9999));
        weak1.push_control(ControlSignal::LinkedExit(
            0,
            Exit {
                source: killer_addr,
                reason: ExitReason::Kill,
            },
        ));
        assert_eq!(
            ctx1.check_early_control_before_start(),
            Some(ExitReason::Kill)
        );
        drop(ctx1);
        drop(strong1);

        // 1b. `[Unreachable, Kill]` before/after `on_start` MUST scan past
        //     `Unreachable` and still report `ExitReason::Kill`.
        let addr1b = sys.allocate_actor_addr();
        let (strong1b, anchor1b) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr1b,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak1b = strong1b.weak_header();
        let ctx1b = BlockingCtx::<DummyBlocking>::new(
            addr1b,
            anchor1b,
            weak1b.clone(),
            sys.internal_view(),
        );
        weak1b.push_control(ControlSignal::Unreachable);
        weak1b.push_control(ControlSignal::Kill);
        assert_eq!(
            ctx1b.check_early_control_before_start(),
            Some(ExitReason::Kill)
        );
        drop(ctx1b);
        drop(strong1b);

        // 2. `WL-B3`: `wait_for_any_response` must call `accept_linked_exit` when
        //    ignoring `Normal` `LinkedExit` under `trap_exit = false` so
        //    `pending_linked_exits` / `suppressed_linked_exits` drop to 0.
        let addr2 = sys.allocate_actor_addr();
        let (strong2, anchor2) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr2,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak2 = strong2.weak_header();
        let ctx2 =
            BlockingCtx::<DummyBlocking>::new(addr2, anchor2, weak2.clone(), sys.internal_view());

        let (peer_strong, peer_anchor) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                sys.allocate_actor_addr(),
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let peer_weak = peer_strong.weak_header();
        LocalWeakHeader::link_pair(&weak2, &peer_weak);
        peer_anchor.header().notify_terminated(&ExitReason::Normal);
        assert_eq!(ctx2.anchor.header().pending_linked_exit_count(), 1);

        let mid = ctx2
            .requester
            .allocate(crate::request::pending::QuotaClass::User, None, None)
            .unwrap();
        ctx2.anchor.mailbox().push_response(ResponseEnvelope::new(
            mid,
            None,
            Priority::Normal,
            Ok(Box::new(42u32)),
        ));
        let (idx, res) = ctx2.wait_for_any_response(&[mid]).unwrap();
        assert_eq!(idx, 0);
        assert_eq!(*res.unwrap().downcast::<u32>().unwrap(), 42u32);
        assert_eq!(
            ctx2.anchor.header().pending_linked_exit_count(),
            0,
            "WL-B3: Normal LinkedExit ignored during wait_response must clear pending_linked_exits"
        );
        assert_eq!(ctx2.anchor.header().suppressed_linked_exit_count(), 0);

        drop(ctx2);
        drop(strong2);
        drop(peer_strong);
        drop(peer_anchor);
        sys.shutdown_blocking().unwrap();
    }

    #[test]
    fn blk_b1_already_closed_preserves_kill_over_unreachable_and_keeps_deferred_controls() {
        use crate::actor::NodeDown;

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. `[Unreachable, Kill]` while `CLOSED_BIT` is already set MUST return
        //    `ExitReason::Kill` rather than stopping early at `Unreachable`.
        let addr1 = sys.allocate_actor_addr();
        let (strong1, anchor1) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr1,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak1 = strong1.weak_header();
        let ctx1 =
            BlockingCtx::<DummyBlocking>::new(addr1, anchor1, weak1.clone(), sys.internal_view());
        ctx1.anchor.header().mark_closed();
        weak1.push_control(ControlSignal::Unreachable);
        weak1.push_control(ControlSignal::Kill);
        assert_eq!(ctx1.inspect_closed_control_reason(), ExitReason::Kill);
        drop(ctx1);
        drop(strong1);

        // 2. `[NodeDown, LinkedExit(Normal), Unreachable]` with `trap_exit = true`
        //    under `AlreadyClosed` MUST preserve `NodeDown` and `LinkedDown`
        //    instead of silently dropping them, then emit `Stop(Unreachable)`.
        let addr2 = sys.allocate_actor_addr();
        let (strong2, anchor2) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr2,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak2 = strong2.weak_header();
        let mut ctx2 =
            BlockingCtx::<DummyBlocking>::new(addr2, anchor2, weak2.clone(), sys.internal_view());
        ctx2.set_trap_exit(true);

        let remote_nid = NodeId(42_001);
        let nmid = crate::actor::lifecycle::allocate_node_monitor_id();
        ctx2.ctrl
            .borrow_mut()
            .node_monitors
            .get_or_insert_with(HashSet::new)
            .insert(nmid);
        let (peer2_strong, peer2_anchor) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                sys.allocate_actor_addr(),
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let peer2_weak = peer2_strong.weak_header();
        let peer_addr = peer2_weak.addr();
        LocalWeakHeader::link_pair(&weak2, &peer2_weak);
        // Enqueue `[NodeDown, LinkedExit(Normal), Unreachable]` before marking closed
        // so `inspect_closed_control_reason` observes them under `ParkDecision::AlreadyClosed`.
        weak2.push_control(ControlSignal::NodeDown(
            nmid,
            NodeDown {
                node_id: remote_nid,
                error: ActorError::new(ErrorCode::NoRouteToReceivingNode),
            },
        ));
        peer2_anchor.header().notify_terminated(&ExitReason::Normal);
        ctx2.anchor.header().mark_closed();
        weak2.push_control(ControlSignal::Unreachable);
        assert_eq!(
            ctx2.inspect_closed_control_reason(),
            ExitReason::Unreachable
        );
        assert!(ctx2.has_deferred_controls.get());
        // Simulate Step 6's `unreachable_pending = true` transition after `AlreadyClosed`.
        ctx2.ctrl.borrow_mut().unreachable_pending = true;
        ctx2.has_shutdown_or_unreachable.set(true);

        match ctx2.receive() {
            BlockingEvent::NodeDown(nd) => assert_eq!(nd.node_id, remote_nid),
            other => panic!("expected preserved NodeDown, got {other:?}"),
        }
        match ctx2.receive() {
            BlockingEvent::LinkedDown(ex) => {
                assert_eq!(ex.source, peer_addr);
                assert_eq!(ex.reason, ExitReason::Normal);
            }
            other => panic!("expected preserved LinkedDown, got {other:?}"),
        }
        assert_eq!(ctx2.anchor.header().pending_linked_exit_count(), 0);
        match ctx2.receive() {
            BlockingEvent::Stop(reason) => assert_eq!(reason, ExitReason::Unreachable),
            other => panic!("expected final Stop(Unreachable), got {other:?}"),
        }
        drop(peer2_strong);
        drop(peer2_anchor);
        drop(ctx2);
        drop(strong2);

        // 3. `[LinkedExit(Failed), Unreachable]` with `trap_exit = false` under
        //    `AlreadyClosed` MUST propagate `Stop(Failed)` and clear pending accounting.
        let addr3 = sys.allocate_actor_addr();
        let (strong3, anchor3) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr3,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak3 = strong3.weak_header();
        let mut ctx3 =
            BlockingCtx::<DummyBlocking>::new(addr3, anchor3, weak3.clone(), sys.internal_view());
        let (peer3_strong, peer3_anchor) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                sys.allocate_actor_addr(),
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let peer3_weak = peer3_strong.weak_header();
        LocalWeakHeader::link_pair(&weak3, &peer3_weak);
        peer3_anchor
            .header()
            .notify_terminated(&ExitReason::Failed(ActorError::new(
                ErrorCode::InvalidArgument,
            )));
        ctx3.anchor.header().mark_closed();
        weak3.push_control(ControlSignal::Unreachable);
        assert_eq!(
            ctx3.inspect_closed_control_reason(),
            ExitReason::Unreachable
        );
        ctx3.ctrl.borrow_mut().unreachable_pending = true;
        ctx3.has_shutdown_or_unreachable.set(true);
        match ctx3.receive() {
            BlockingEvent::Stop(ExitReason::Failed(err)) => {
                assert_eq!(err.code, ErrorCode::InvalidArgument);
            }
            other => panic!("expected Stop(Failed), got {other:?}"),
        }
        assert_eq!(ctx3.anchor.header().pending_linked_exit_count(), 0);

        drop(peer3_strong);
        drop(peer3_anchor);
        drop(ctx3);
        drop(strong3);
        sys.shutdown_blocking().unwrap();
    }

    #[test]
    fn blk_b4_and_blk_b5_closed_monitor_node_delayed_keepalive_and_timeout_meta_clear() {
        use crate::mailbox::{Envelope, MessageOrigin};

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let addr = sys.allocate_actor_addr();
        let (strong, anchor) = HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
            addr,
            None,
            crate::config::MailboxPolicy::StrictFifo,
            WakeSlot::new_blocking(),
            (),
            &sys,
        );
        let weak = strong.weak_header();
        let mut ctx =
            BlockingCtx::<DummyBlocking>::new(addr, anchor, weak.clone(), sys.internal_view());

        // `BLK-B5`: `receive_timeout` returning `Err(ReceiveTimeout)` MUST reset
        // `sender()` and `broadcaster()` to `None` (both `Duration::ZERO` and timed wait).
        let sender_addr = ActorAddr::new(sys.node_id(), ActorId::new(501));
        let bcast_addr = ActorAddr::new(sys.node_id(), ActorId::new(502));
        for wait_dur in [Duration::ZERO, Duration::from_millis(1)] {
            ctx.anchor
                .mailbox()
                .push_envelope(Envelope::one_way(
                    Some(sender_addr),
                    Priority::Normal,
                    MessageOrigin::Multicast {
                        broadcaster: bcast_addr,
                    },
                    Payload::Owned(UnitBlockingProto::Ping),
                ))
                .unwrap();
            assert!(matches!(ctx.receive(), BlockingEvent::Message(())));
            assert_eq!(ctx.sender(), Some(sender_addr));
            assert_eq!(ctx.broadcaster(), Some(bcast_addr));
            assert!(matches!(ctx.receive_timeout(wait_dur), Err(ReceiveTimeout)));
            assert_eq!(
                ctx.sender(),
                None,
                "BLK-B5: receive_timeout({wait_dur:?}) must clear sender()"
            );
            assert_eq!(
                ctx.broadcaster(),
                None,
                "BLK-B5: receive_timeout({wait_dur:?}) must clear broadcaster()"
            );
        }

        // `BLK-B4`: Once closed (`on_exit`), `monitor_node` MUST be a no-op (zero
        // registration and zero spurious `NodeDown` push), and delayed `.send()`
        // MUST NOT acquire a strong keepalive on the already-closed control block.
        drop(strong);
        ctx.begin_unified_exit(&ExitReason::Normal);
        assert_eq!(ctx.anchor.header().strong_ref_count(), 0);

        let _ = ctx.monitor_node(NodeId(99_999));
        assert!(ctx.ctrl.borrow().node_monitors.is_none());
        assert!(!ctx.anchor.mailbox().has_control());

        let (target_strong, target_anchor) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                sys.allocate_actor_addr(),
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let target_ref = ActorRef::from_local(target_strong);
        let sched = ctx
            .mail(UnitBlockingProto::Ping)
            .delay(Duration::from_secs(3600))
            .send(&target_ref)
            .unwrap();
        assert_eq!(
            ctx.anchor.header().strong_ref_count(),
            0,
            "BLK-B4: delayed send from closed BlockingCtx must not pin dead control block"
        );
        sched.cancel();

        drop(target_ref);
        drop(target_anchor);
        drop(ctx);
        sys.shutdown_blocking().unwrap();
    }

    #[test]
    fn blk_p3_wait_for_any_response_rotates_deferred_controls_in_place_fifo_zero_alloc() {
        use crate::actor::NodeDown;

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let make_nd = |raw: u64| {
            ControlSignal::NodeDown(
                NodeMonitorId::new(raw),
                NodeDown {
                    node_id: NodeId(raw),
                    error: ActorError::new(ErrorCode::NoRouteToReceivingNode),
                },
            )
        };
        let extract_nd_ids = |ctx: &BlockingCtx<DummyBlocking>| -> Vec<u64> {
            ctx.ctrl
                .borrow()
                .deferred_controls
                .iter()
                .map(|sig| match sig {
                    ControlSignal::NodeDown(id, _) => id.as_u64(),
                    other => panic!("unexpected deferred signal: {other:?}"),
                })
                .collect()
        };

        // 1. All-kept & partial-drop in-place scan reuses the exact `VecDeque` buffer
        //    (same capacity & zero reallocation) while preserving FIFO order.
        let addr1 = sys.allocate_actor_addr();
        let (strong1, anchor1) =
            HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                addr1,
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
        let weak1 = strong1.weak_header();
        let ctx1 =
            BlockingCtx::<DummyBlocking>::new(addr1, anchor1, weak1.clone(), sys.internal_view());
        {
            let mut ctrl = ctx1.ctrl.borrow_mut();
            ctrl.deferred_controls.push_back(make_nd(10));
            ctrl.deferred_controls.push_back(make_nd(20));
            ctrl.deferred_controls.push_back(make_nd(30));
            ctx1.has_deferred_controls.set(true);
        }
        let cap_before = ctx1.ctrl.borrow().deferred_controls.capacity();
        let mid1 = ctx1
            .requester
            .allocate(crate::request::pending::QuotaClass::User, None, None)
            .unwrap();
        ctx1.anchor.mailbox().push_response(ResponseEnvelope::new(
            mid1,
            None,
            Priority::Normal,
            Ok(Box::new(1u32)),
        ));
        let _ = ctx1.wait_for_any_response(&[mid1]).unwrap();
        assert_eq!(ctx1.ctrl.borrow().deferred_controls.capacity(), cap_before);
        assert_eq!(extract_nd_ids(&ctx1), vec![10, 20, 30]);
        assert!(ctx1.has_deferred_controls.get());

        // Partial drop (`Normal` `LinkedExit` under `trap_exit = false`) preserves
        // surrounding `NodeDown` FIFO order and clears pending accounting.
        let (peer_s, peer_a) = HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
            sys.allocate_actor_addr(),
            None,
            crate::config::MailboxPolicy::StrictFifo,
            WakeSlot::new_blocking(),
            (),
            &sys,
        );
        LocalWeakHeader::link_pair(&weak1, &peer_s.weak_header());
        peer_a.header().notify_terminated(&ExitReason::Normal);
        let normal_sig = ctx1.anchor.mailbox().pop_control().unwrap();
        {
            let mut ctrl = ctx1.ctrl.borrow_mut();
            ctrl.deferred_controls.clear();
            ctrl.deferred_controls.push_back(make_nd(1));
            ctrl.deferred_controls.push_back(normal_sig);
            ctrl.deferred_controls.push_back(make_nd(2));
            ctx1.has_deferred_controls.set(true);
        }
        let mid2 = ctx1
            .requester
            .allocate(crate::request::pending::QuotaClass::User, None, None)
            .unwrap();
        ctx1.anchor.mailbox().push_response(ResponseEnvelope::new(
            mid2,
            None,
            Priority::Normal,
            Ok(Box::new(2u32)),
        ));
        let _ = ctx1.wait_for_any_response(&[mid2]).unwrap();
        assert_eq!(extract_nd_ids(&ctx1), vec![1, 2]);
        assert_eq!(ctx1.anchor.header().pending_linked_exit_count(), 0);

        // All-consumed (`UserShutdown` only) clears `has_deferred_controls`.
        {
            let mut ctrl = ctx1.ctrl.borrow_mut();
            ctrl.deferred_controls.clear();
            ctrl.deferred_controls
                .push_back(ControlSignal::UserShutdown);
            ctx1.has_deferred_controls.set(true);
        }
        let mid3 = ctx1
            .requester
            .allocate(crate::request::pending::QuotaClass::User, None, None)
            .unwrap();
        ctx1.anchor.mailbox().push_response(ResponseEnvelope::new(
            mid3,
            None,
            Priority::Normal,
            Ok(Box::new(3u32)),
        ));
        let _ = ctx1.wait_for_any_response(&[mid3]).unwrap();
        assert!(!ctx1.has_deferred_controls.get());
        assert!(ctx1.ctrl.borrow().deferred_controls.is_empty());
        drop(peer_s);
        drop(peer_a);
        drop(ctx1);
        drop(strong1);

        // 2. Abort at first, middle, and last positions MUST rotate remaining
        //    unprocessed items behind kept prefix so FIFO order is exact.
        for (abort_pos, expected_remaining) in [
            (0usize, vec![20u64, 30, 40]),
            (1usize, vec![10u64, 30, 40]),
            (3usize, vec![10u64, 20, 30]),
        ] {
            let addr = sys.allocate_actor_addr();
            let (strong, anchor) =
                HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                    addr,
                    None,
                    crate::config::MailboxPolicy::StrictFifo,
                    WakeSlot::new_blocking(),
                    (),
                    &sys,
                );
            let weak = strong.weak_header();
            let ctx =
                BlockingCtx::<DummyBlocking>::new(addr, anchor, weak.clone(), sys.internal_view());
            let (p_s, p_a) = HostAnchor::<UnitBlockingProto, ()>::allocate_for_system_with_policy(
                sys.allocate_actor_addr(),
                None,
                crate::config::MailboxPolicy::StrictFifo,
                WakeSlot::new_blocking(),
                (),
                &sys,
            );
            LocalWeakHeader::link_pair(&weak, &p_s.weak_header());
            p_a.header()
                .notify_terminated(&ExitReason::Failed(ActorError::new(
                    ErrorCode::InvalidArgument,
                )));
            let fail_sig = ctx.anchor.mailbox().pop_control().unwrap();
            {
                let mut ctrl = ctx.ctrl.borrow_mut();
                let mut seq: Vec<ControlSignal> =
                    [10u64, 20, 30, 40].into_iter().map(make_nd).collect();
                seq[abort_pos] = fail_sig;
                ctrl.deferred_controls.extend(seq);
                ctx.has_deferred_controls.set(true);
            }
            let mid = ctx
                .requester
                .allocate(crate::request::pending::QuotaClass::User, None, None)
                .unwrap();
            let err = ctx.wait_for_any_response(&[mid]).unwrap_err();
            assert!(matches!(
                err,
                RequestError::Failed(ref e) if e.code == ErrorCode::InvalidArgument
            ));
            assert_eq!(
                extract_nd_ids(&ctx),
                expected_remaining,
                "in-place rotate_left at abort_pos={abort_pos} must preserve exact FIFO"
            );
            assert!(ctx.has_deferred_controls.get());
            ctx.requester.cancel(mid);
            drop(p_s);
            drop(p_a);
            drop(ctx);
            drop(strong);
        }

        sys.shutdown_blocking().unwrap();
    }
}
