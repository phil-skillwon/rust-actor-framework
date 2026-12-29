#![allow(unsafe_code)]
//! Audited unsafe hot-path: shared-borrow [`Context<A>`] for event-based actors.
//!
//! All messaging, spawning, monitoring, and scheduling methods take `&self` so
//! multiple concurrent requests inside an `async fn handle_*` can fan out with
//! `tokio::join!` without `&mut Context<A>` borrowing conflicts.

use std::any::Any;
use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use crate::actor::cell::spawn_event_actor_hooked;
use crate::actor::lifecycle::{
    allocate_node_monitor_id, demonitor_local_actor, link_local_actors, monitor_local_actor,
    unlink_local_actors,
};
use crate::actor::{Actor, ActorRef, HandlerDispatch, WeakActorRef};
use crate::blocking::BlockingActor;
use crate::config::{BlockingOptions, SpawnOptions};
use crate::error::{ActorError, ExitReason, RequestError, SendError};
use crate::id::{ActorAddr, MonitorId, NodeId, NodeMonitorId};
use crate::mailbox::{ControlSignal, Envelope, MessageOrigin, Priority, ResponseEnvelope};
use crate::protocol::{Payload, Protocol};
use crate::request::pending::{PendingTable, PollSlotOutcome, QuotaClass, SystemPendingQuota};
use crate::request::{MailBuilder, MessageId};
use crate::runtime::clock::RepeatingCancelState;
use crate::runtime::control_block::{LocalStrongKeepalive, LocalWeakRef};
use crate::runtime::{ActorSystem, DetachedHandle, Scheduled, TaskFailed};

// ── Audited Unsafe Hot-Path #3: Single-Task Zero-Oneshot Requester Cell ──────

pub(crate) type MatchedReadySlot = (usize, Result<Box<dyn Any + Send>, RequestError>);

struct SpinUnlockGuard<'a>(&'a AtomicBool);

impl Drop for SpinUnlockGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Single-task-optimized, thread-sound cell wrapping [`PendingTable`] inside
/// [`Context<A>`] (audited `unsafe` hot-path #3).
///
/// In normal single-task `ActorTask` execution, `locked` is uncontended (L1
/// cache hit) while guaranteeing strict exclusive access to `inner` even if
/// safe caller code moves sibling `RequestFuture<'c, R>` values across
/// `std::thread::scope` threads. All `Waker::wake`, `Scheduled::cancel`, and
/// `LocalStrongKeepalive` drops run strictly outside the guard, making
/// re-entrancy and deadlocks structurally impossible.
pub(crate) struct LocalRequesterCell {
    local_node: NodeId,
    locked: AtomicBool,
    inner: UnsafeCell<PendingTable>,
}

// SAFETY: Every access to `self.inner` is serialized through `self.locked`
// with `Acquire`/`Release` ordering, and `PendingTable` is `Send`.
unsafe impl Sync for LocalRequesterCell {}
// SAFETY: `PendingTable` is `Send` and `AtomicBool` is `Send`.
unsafe impl Send for LocalRequesterCell {}

impl LocalRequesterCell {
    pub(crate) fn new(
        local_node: NodeId,
        user_limit: usize,
        system_quota: Arc<SystemPendingQuota>,
    ) -> Self {
        Self {
            local_node,
            locked: AtomicBool::new(false),
            inner: UnsafeCell::new(PendingTable::new(user_limit, system_quota)),
        }
    }

    #[inline]
    fn with_mut<R>(&self, f: impl FnOnce(&mut PendingTable) -> R) -> R {
        if self
            .locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            // TTAS (test-and-test-and-set) avoids MESI Exclusive bounce storms
            // while waiting on contention, falling back to `yield_now()` after
            // 64 spins so O(N) scans never starve peer threads on small core
            // counts (`ACT3-B15`).
            let mut spins = 0u32;
            loop {
                while self.locked.load(Ordering::Relaxed) {
                    if spins < 64 {
                        std::hint::spin_loop();
                        spins += 1;
                    } else {
                        std::thread::yield_now();
                    }
                }
                if self
                    .locked
                    .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    break;
                }
            }
        }
        let _guard = SpinUnlockGuard(&self.locked);
        // SAFETY: `self.locked` was acquired with `Acquire` ordering and is
        // released by `_guard` on exit/unwind; no helper invokes user callbacks,
        // `Waker::wake`, user `R::drop`, `Waker::drop`, or keepalive drops
        // while inside `f` (only standard `Waker::clone` in `poll_slot` and
        // optional `metrics` recorder increments execute inside `PendingTable`),
        // guaranteeing exclusive, non-reentrant mutable access to `PendingTable`.
        let table = unsafe { &mut *self.inner.get() };
        f(table)
    }

    #[inline]
    #[cfg_attr(feature = "remote", allow(dead_code))]
    pub(crate) fn allocate(
        &self,
        class: QuotaClass,
        expected_peer: Option<NodeId>,
        keepalive: Option<LocalStrongKeepalive>,
    ) -> Result<MessageId, RequestError> {
        match self.with_mut(|t| t.allocate(class, expected_peer, keepalive)) {
            Ok(id) => Ok(id),
            Err((err, dropped_keepalive)) => {
                // Drop keepalive strictly outside spinlock.
                drop(dropped_keepalive);
                Err(err)
            }
        }
    }

    #[cfg(feature = "remote")]
    #[inline]
    pub(crate) fn allocate_with_nonce(
        &self,
        class: QuotaClass,
        expected_peer: Option<NodeId>,
        expected_peer_nonce: Option<crate::id::InstanceNonce>,
        keepalive: Option<LocalStrongKeepalive>,
    ) -> Result<MessageId, RequestError> {
        match self.with_mut(|t| {
            t.allocate_with_nonce(class, expected_peer, expected_peer_nonce, keepalive)
        }) {
            Ok(id) => Ok(id),
            Err((err, dropped_keepalive)) => {
                drop(dropped_keepalive);
                Err(err)
            }
        }
    }

    #[inline]
    pub(crate) fn attach_timeout(&self, id: MessageId, timeout: Scheduled) {
        if let Some(to_cancel) = self.with_mut(|t| t.attach_timeout(id, timeout)) {
            // Cancel strictly outside the spinlock (may lock TimerSlot mutex and
            // drop arbitrary captured resources).
            to_cancel.cancel();
        }
    }

    #[inline]
    pub(crate) fn attach_delivery_timer(&self, id: MessageId, timer: Scheduled) {
        if let Some(to_cancel) = self.with_mut(|t| t.attach_delivery_timer(id, timer)) {
            // Cancel strictly outside the spinlock (delivery closure owns user payload
            // `P`, `ActorRef`, and `RawReplyRoute`).
            to_cancel.cancel();
        }
    }

    #[inline]
    pub(crate) fn enable_ready_queue(&self) {
        self.with_mut(PendingTable::enable_ready_queue);
    }

    #[inline]
    pub(crate) fn try_reserve_external_user_slot(&self) -> Result<(), RequestError> {
        self.with_mut(PendingTable::try_reserve_external_user_slot)
    }

    #[inline]
    pub(crate) fn release_external_user_slot(&self) {
        self.with_mut(PendingTable::release_external_user_slot);
    }

    /// Delivers a local, timeout, or remote [`ResponseEnvelope`] into the
    /// `PendingTable` and wakes any awaiting `RequestFuture` strictly outside
    /// the guard.
    ///
    /// For any inbound remote response (`sender.node_id != local_node`), strictly
    /// enforces `(MessageId, PeerNodeId)` validation before completing the slot!
    #[inline]
    pub(crate) fn deliver_response(&self, resp: ResponseEnvelope) {
        let inbound_remote_peer = resp
            .sender
            .map(|a| a.node_id)
            .filter(|&nid| nid != self.local_node);
        let outcome = self.with_mut(|t| {
            t.complete_with_nonce(
                resp.message_id,
                inbound_remote_peer,
                #[cfg(feature = "remote")]
                resp.source_nonce,
                resp.outcome,
            )
        });
        // Wake the waiter strictly BEFORE releasing detached resources so a
        // panicking discarded payload or timer drop can never suppress wakeup
        // and to minimize wake-to-run latency (`ACT3-B2`).
        if let Some(waker) = outcome.waker {
            waker.wake();
        }
        drop(outcome._released);
    }

    /// Inline delivery called from `poll_with_3way_dispatch` immediately before
    /// polling the suspended handler future with `current_waker`. Skips
    /// `waker.wake()` when `waker.will_wake(current_waker)` to eliminate a
    /// redundant Tokio task self-reschedule on every async RPC reply, while
    /// still waking distinct sub-executor wakers (e.g. `FuturesUnordered`).
    #[inline]
    pub(crate) fn deliver_response_inline(
        &self,
        resp: ResponseEnvelope,
        current_waker: &std::task::Waker,
    ) {
        let inbound_remote_peer = resp
            .sender
            .map(|a| a.node_id)
            .filter(|&nid| nid != self.local_node);
        let outcome = self.with_mut(|t| {
            t.complete_with_nonce(
                resp.message_id,
                inbound_remote_peer,
                #[cfg(feature = "remote")]
                resp.source_nonce,
                resp.outcome,
            )
        });
        if let Some(waker) = outcome.waker
            && !waker.will_wake(current_waker)
        {
            waker.wake();
        }
        drop(outcome._released);
    }

    /// Collects all uncompleted pending `MessageId`s awaiting a reply from `peer`
    /// matching `scope` (`R2-BUG-02`, `W2-B12`).
    #[cfg(feature = "remote")]
    #[inline]
    pub(crate) fn pending_ids_for_peer_incarnation(
        &self,
        peer: NodeId,
        scope: crate::request::pending::PeerRequestFailScope,
    ) -> Vec<MessageId> {
        self.with_mut(|t| t.pending_ids_for_peer_incarnation(peer, scope))
    }

    /// Collects all uncompleted pending `MessageId`s across all targets.
    #[inline]
    pub(crate) fn all_pending_ids(&self) -> Vec<MessageId> {
        self.with_mut(|t| t.all_pending_ids())
    }

    /// Returns `true` if `id` is still awaiting a reply (`REQ-P2`).
    #[inline]
    pub(crate) fn is_slot_pending(&self, id: MessageId) -> bool {
        self.with_mut(|t| t.is_slot_pending(id))
    }

    /// Delivers an inbound remote response frame after strictly verifying
    /// `(MessageId, PeerNodeId)` against the in-flight slot.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn deliver_remote_response(
        &self,
        id: MessageId,
        peer: NodeId,
        result: Result<Box<dyn Any + Send>, RequestError>,
    ) {
        let outcome = self.with_mut(|t| t.complete(id, Some(peer), result));
        drop(outcome._released);
        if let Some(waker) = outcome.waker {
            waker.wake();
        }
    }

    /// Harvests an already-completed slot without touching `Waker` (`R4-PERF-03`).
    #[inline]
    pub(crate) fn try_take_ready_slot(
        &self,
        id: MessageId,
    ) -> Option<Result<Box<dyn Any + Send>, RequestError>> {
        let res = self.with_mut(|t| t.try_take_ready_slot(id))?;
        match res {
            PollSlotOutcome::Ready { outcome, _released } => {
                drop(_released);
                Some(outcome)
            }
            PollSlotOutcome::Cancelled => Some(Err(RequestError::SystemShutdown)),
            PollSlotOutcome::Pending { .. } => None,
        }
    }

    /// Scans `ready_ids` in-place under a single lock and harvests the first
    /// completed slot matching any ID in `message_ids`, dropping released
    /// resources strictly outside the spinlock (`BLK-P3`).
    #[inline]
    pub(crate) fn take_matching_ready_slot(
        &self,
        message_ids: &[MessageId],
    ) -> Option<MatchedReadySlot> {
        let (idx, res) = self.with_mut(|t| t.take_matching_ready_slot(message_ids))?;
        match res {
            PollSlotOutcome::Ready { outcome, _released } => {
                drop(_released);
                Some((idx, outcome))
            }
            PollSlotOutcome::Cancelled => Some((idx, Err(RequestError::SystemShutdown))),
            PollSlotOutcome::Pending { .. } => None,
        }
    }

    /// Polls a pending request slot from `RequestFuture::poll`.
    #[inline]
    pub(crate) fn poll_slot(
        &self,
        id: MessageId,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<Box<dyn Any + Send>, RequestError>> {
        let res = self.with_mut(|t| t.poll_slot(id, cx));
        match res {
            PollSlotOutcome::Pending { _replaced_waker } => {
                drop(_replaced_waker);
                Poll::Pending
            }
            PollSlotOutcome::Ready { outcome, _released } => {
                drop(_released);
                Poll::Ready(outcome)
            }
            PollSlotOutcome::Cancelled => Poll::Ready(Err(RequestError::SystemShutdown)),
        }
    }

    /// Cancels a pending slot immediately (called on `RequestFuture::drop` or
    /// immediate send bounce), dropping timers and keepalives outside the guard.
    #[inline]
    pub(crate) fn cancel(&self, id: MessageId) {
        let released = self.with_mut(|t| t.cancel(id));
        drop(released);
    }

    /// Cancels every remaining pending request (called in `ActorTask` exit step 2).
    pub(crate) fn cancel_all_pending(&self) {
        let released = self.with_mut(PendingTable::clear_all);
        drop(released);
    }

    /// Returns the number of currently active user-class pending requests on
    /// this endpoint.
    #[inline]
    pub(crate) fn active_user_requests(&self) -> usize {
        self.with_mut(|t| t.active_user_requests())
    }
}

pub(crate) type ActorActionFn<A> = Box<dyn FnOnce(&mut A, &mut Context<A>) + Send>;

/// Type-erased deferred actor closure pushed into the actor's mailbox by
/// `Context::run_delayed` and `Context::run_delayed_weak`.
pub(crate) struct ActorAction<A: Actor>(pub(crate) ActorActionFn<A>);

/// Reference-retention mode for [`Context::set_idle_timeout`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IdleRefMode {
    /// Does **not** prevent `Unreachable` garbage collection (recommended default).
    Weak,
    /// Keeps the actor alive until the idle callback fires (with [`IdleRepeat::Once`])
    /// or [`Context::clear_idle_timeout`] is called.
    Strong,
}

/// Repetition mode for [`Context::set_idle_timeout`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IdleRepeat {
    /// Fires once after the actor remains idle for `timeout`, then clears itself.
    Once,
    /// Re-arms automatically after each idle callback unless cleared or the actor quits.
    Repeat,
}

type IdleCallbackFn<A> = Box<dyn FnMut(&mut A, &mut Context<A>) + Send + 'static>;

struct IdleState<A: Actor> {
    generation: u64,
    timeout: Duration,
    ref_mode: IdleRefMode,
    repeat: IdleRepeat,
    last_activity: Instant,
    timer: Option<Scheduled>,
    callback: Option<IdleCallbackFn<A>>,
}

struct LiveBinding<P: Protocol> {
    addr: ActorAddr,
    self_weak: LocalWeakRef<P>,
    system: ActorSystem,
}

impl<P: Protocol> Clone for LiveBinding<P> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            addr: self.addr,
            self_weak: self.self_weak.clone(),
            system: self.system.internal_view(),
        }
    }
}

pub(crate) enum StreamBatchMode<P: Protocol> {
    /// Active data batch from `StreamBridge<P>`: releases credits incrementally
    /// (at half-batch boundaries and on batch completion), recycles the `Vec<P>`
    /// buffer, and runs `finish_or_rearm` inline without extra `ActorAction`
    /// heap allocations (`ACT3-P1`).
    Active {
        weak_actor: WeakActorRef<P>,
        dispatched: usize,
        released: usize,
        half_batch: usize,
        schedule_drain:
            fn(&WeakActorRef<P>, &Arc<crate::actor::stream_consumer::StreamBridge<P>>) -> bool,
    },
    /// Final `on_done` keepalive holder: retains `ActorRef<P>` until the
    /// `on_done` message handler finishes executing (or drops cleanly on close/cancel).
    Keepalive(Option<ActorRef<P>>),
}

pub(crate) struct StreamBatch<P: Protocol> {
    pub(crate) bridge: Arc<crate::actor::stream_consumer::StreamBridge<P>>,
    pub(crate) items: VecDeque<P>,
    pub(crate) mode: StreamBatchMode<P>,
}

struct UnstashedFront<P: Protocol> {
    /// Envelopes unstashed during the CURRENT handler turn; flushed onto the
    /// front of `stashed_{high,normal}` in FIFO order on the next pop so BOTH:
    /// - repeated `unstash_one()` / mixed `unstash_all()` within a single turn
    ///   preserve strict FIFO order (`V02-M04`), AND
    /// - re-stashed envelopes unstashed in a LATER turn prepend strictly ahead
    ///   of envelopes left over from an earlier turn!
    staging_high: Vec<Envelope<P>>,
    staging_normal: Vec<Envelope<P>>,
    stashed_high: VecDeque<Envelope<P>>,
    stashed_normal: VecDeque<Envelope<P>>,
    prefetched_normal: VecDeque<(Envelope<P>, bool)>,
    stream_batches: VecDeque<StreamBatch<P>>,
}

impl<P: Protocol> UnstashedFront<P> {
    fn new() -> Self {
        Self {
            staging_high: Vec::new(),
            staging_normal: Vec::new(),
            stashed_high: VecDeque::new(),
            stashed_normal: VecDeque::new(),
            prefetched_normal: VecDeque::new(),
            stream_batches: VecDeque::new(),
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.staging_high.is_empty()
            && self.staging_normal.is_empty()
            && self.stashed_high.is_empty()
            && self.stashed_normal.is_empty()
            && self.prefetched_normal.is_empty()
            && self.stream_batches.is_empty()
    }

    #[inline]
    fn push_stashed_back(&mut self, env: Envelope<P>) {
        if env.priority.is_high() {
            self.staging_high.push(env);
        } else {
            self.staging_normal.push(env);
        }
    }

    #[inline]
    fn flush_staging_high(&mut self) {
        if !self.staging_high.is_empty() {
            for env in self.staging_high.drain(..).rev() {
                self.stashed_high.push_front(env);
            }
        }
    }

    #[inline]
    fn flush_staging_normal(&mut self) {
        if !self.staging_normal.is_empty() {
            for env in self.staging_normal.drain(..).rev() {
                self.stashed_normal.push_front(env);
            }
        }
    }

    #[inline]
    fn push_stream_batch(&mut self, batch: StreamBatch<P>) {
        let has_work = !batch.items.is_empty()
            || matches!(
                batch.mode,
                StreamBatchMode::Active { .. } | StreamBatchMode::Keepalive(Some(_))
            );
        if has_work {
            self.stream_batches.push_back(batch);
        }
    }

    fn drop_stream_batch_isolated(mut batch: StreamBatch<P>, context_label: &str) {
        while let Some(item) = batch.items.pop_front() {
            if catch_unwind(AssertUnwindSafe(move || {
                drop(item);
            }))
            .is_err()
            {
                log::error!(
                    "stream item panicked inside Drop during {context_label} (protocol={})",
                    P::WIRE_NAME
                );
            }
        }
        if catch_unwind(AssertUnwindSafe(move || {
            drop(batch);
        }))
        .is_err()
        {
            log::error!(
                "stream batch metadata panicked inside Drop during {context_label} (protocol={})",
                P::WIRE_NAME
            );
        }
    }

    fn pop_stream_next(&mut self) -> Option<Envelope<P>> {
        while let Some(batch) = self.stream_batches.front_mut() {
            if batch.bridge.is_cancelled() {
                if let Some(dropped) = self.stream_batches.pop_front() {
                    Self::drop_stream_batch_isolated(dropped, "stream cancel");
                }
                continue;
            }
            match &mut batch.mode {
                StreamBatchMode::Active {
                    weak_actor,
                    dispatched,
                    released,
                    half_batch,
                    schedule_drain,
                } => {
                    // Any item returned by the PREVIOUS `pop_stream_next()` call
                    // has now finished running its actor handler.
                    let newly_completed = *dispatched - *released;
                    if !batch.items.is_empty() {
                        if newly_completed >= *half_batch {
                            *released += newly_completed;
                            batch.bridge.release_credits(newly_completed);
                        }
                        if let Some(msg) = batch.items.pop_front() {
                            *dispatched += 1;
                            return Some(Envelope::one_way(
                                None,
                                Priority::Normal,
                                MessageOrigin::Direct,
                                Payload::Owned(msg),
                            ));
                        }
                    }
                    // Batch exhausted: release remaining credits, recycle the
                    // `Vec<P>` buffer back to `StreamBridge`, and rearm/finish.
                    let remaining = *dispatched - *released;
                    let schedule_fn = *schedule_drain;
                    let weak_actor = weak_actor.clone();
                    let mut finished = self
                        .stream_batches
                        .pop_front()
                        .expect("stream_batches front matched");
                    if remaining > 0 {
                        finished.bridge.release_credits(remaining);
                    }
                    finished.items.clear();
                    finished
                        .bridge
                        .return_recycled_buf(Vec::from(finished.items));
                    if let Some((done_msg, keepalive)) =
                        finished.bridge.finish_or_rearm(&weak_actor, schedule_fn)
                    {
                        if keepalive.is_some() {
                            self.stream_batches.push_front(StreamBatch {
                                bridge: finished.bridge,
                                items: VecDeque::new(),
                                mode: StreamBatchMode::Keepalive(keepalive),
                            });
                        }
                        return Some(Envelope::one_way(
                            None,
                            Priority::Normal,
                            MessageOrigin::Direct,
                            Payload::Owned(done_msg),
                        ));
                    }
                }
                StreamBatchMode::Keepalive(_) => {
                    if let Some(msg) = batch.items.pop_front() {
                        return Some(Envelope::one_way(
                            None,
                            Priority::Normal,
                            MessageOrigin::Direct,
                            Payload::Owned(msg),
                        ));
                    }
                    // The `on_done` handler has now finished executing -> drop keepalive.
                    let finished = self.stream_batches.pop_front();
                    drop(finished);
                }
            }
        }
        None
    }

    fn drain_on_close(&mut self, self_addr: ActorAddr, wire_name: &'static str) -> usize {
        self.flush_staging_high();
        self.flush_staging_normal();
        let mut released_slots = 0usize;
        while let Some(env) = self.stashed_high.pop_front() {
            if catch_unwind(AssertUnwindSafe(move || {
                env.discard_on_close(self_addr);
            }))
            .is_err()
            {
                log::error!(
                    "actor {self_addr} stashed high envelope panicked inside Drop on close (protocol={wire_name})"
                );
            }
        }
        while let Some(env) = self.stashed_normal.pop_front() {
            if catch_unwind(AssertUnwindSafe(move || {
                env.discard_on_close(self_addr);
            }))
            .is_err()
            {
                log::error!(
                    "actor {self_addr} stashed normal envelope panicked inside Drop on close (protocol={wire_name})"
                );
            }
        }
        while let Some((env, holds_slot)) = self.prefetched_normal.pop_front() {
            if holds_slot {
                released_slots += 1;
            }
            if catch_unwind(AssertUnwindSafe(move || {
                env.discard_on_close(self_addr);
            }))
            .is_err()
            {
                log::error!(
                    "actor {self_addr} prefetched normal envelope panicked inside Drop on close (protocol={wire_name})"
                );
            }
        }
        if !self.stream_batches.is_empty() {
            if log::log_enabled!(log::Level::Trace) {
                let dropped_items: usize = self.stream_batches.iter().map(|b| b.items.len()).sum();
                if dropped_items > 0 {
                    log::trace!(
                        "actor {self_addr} dropped {dropped_items} unconsumed stream item(s) on close (protocol={wire_name})",
                    );
                }
            }
            while let Some(batch) = self.stream_batches.pop_front() {
                Self::drop_stream_batch_isolated(batch, "close");
            }
        }
        released_slots
    }
}

/// Cold optional actor-context state boxed lazily on first use so the common
/// actor hot frame pays only a single pointer (`ACT3-P4`).
struct ColdContextAux<A: Actor> {
    idle_state: Option<IdleState<A>>,
    node_monitors: Option<HashSet<NodeMonitorId>>,
    intervals: Option<Vec<Weak<RepeatingCancelState>>>,
}

impl<A: Actor> ColdContextAux<A> {
    fn new() -> Self {
        Self {
            idle_state: None,
            node_monitors: None,
            intervals: None,
        }
    }
}

pub(crate) struct InitTransfer<A: Actor> {
    adopted: bool,
    addr: ActorAddr,
    system: Option<ActorSystem>,
    quit: Option<ExitReason>,
    idle_generation: u64,
    idle_state: Option<IdleState<A>>,
    unstashed_front: Option<Box<UnstashedFront<A::Protocol>>>,
    node_monitors: Option<HashSet<NodeMonitorId>>,
    intervals: Option<Vec<Weak<RepeatingCancelState>>>,
}

impl<A: Actor> Drop for InitTransfer<A> {
    fn drop(&mut self) {
        // If `InitTransfer` is dropped before `adopt_init_transfer` ran (e.g.
        // abnormal unwind or pre-adoption cancellation), clean up every
        // transferred timer, node monitor, and unstashed envelope (`ACT3-B2`).
        if self.adopted {
            return;
        }
        if let Some(mut idle) = self.idle_state.take()
            && let Some(t) = idle.timer.take()
        {
            let _ = catch_unwind(AssertUnwindSafe(move || t.cancel()));
        }
        if let Some(states) = self.intervals.take() {
            for weak in states {
                if let Some(state) = weak.upgrade() {
                    let _ = catch_unwind(AssertUnwindSafe(move || state.cancel()));
                }
            }
        }
        if let Some(system) = self.system.take()
            && let Some(nm) = self.node_monitors.take()
        {
            for id in nm {
                let _ = catch_unwind(AssertUnwindSafe(|| system.demonitor_node(id)));
            }
        }
        if let Some(mut front) = self.unstashed_front.take() {
            let _ = front.drain_on_close(self.addr, A::Protocol::WIRE_NAME);
        }
    }
}

/// Execution context passed to event-based [`Actor`] lifecycle hooks and
/// protocol message handlers.
///
/// All messaging (`mail`), spawning (`spawn`), monitoring (`monitor` / `watch`),
/// linking (`link`), timers (`run_delayed`, `run_interval`, `set_idle_timeout`),
/// and stream ingestion (`consume_stream`) methods take `&self` so async
/// handlers can fan out concurrent requests with `tokio::join!`.
///
/// # Example
///
/// ```rust
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::time::Duration;
/// use raf::prelude::*;
///
/// #[derive(Clone, Debug)]
/// struct Double(i32);
///
/// #[derive(Protocol, Clone, Debug)]
/// #[protocol(name = "doc.context.math")]
/// enum MathProto {
///     #[request(reply = i32)]
///     Double(Double),
///     Stop,
/// }
///
/// struct MathActor;
/// impl Actor for MathActor { type Protocol = MathProto; }
/// impl MathProtoHandler for MathActor {
///     fn handle_double(&mut self, _ctx: &mut Context<Self>, msg: Double) -> i32 {
///         msg.0 * 2
///     }
///     fn handle_stop(&mut self, ctx: &mut Context<Self>) {
///         ctx.quit(ExitReason::Normal);
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// sys.block_on(async {
///     let actor = sys.spawn_ready(MathActor).await.unwrap();
///     let client = sys.async_client();
///     let v = client.mail(Double(21)).request(&actor, Duration::from_secs(5)).await.unwrap();
///     assert_eq!(v, 42);
///     client.mail(MathProto::Stop).send(&actor).unwrap();
/// });
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct Context<A: Actor> {
    binding: Option<LiveBinding<A::Protocol>>,
    current_sender: Cell<Option<ActorAddr>>,
    current_broadcaster: Cell<Option<ActorAddr>>,
    current_priority: Cell<Priority>,
    has_current_broadcast: Cell<bool>,
    current_broadcast: RefCell<Option<Arc<A::Protocol>>>,
    has_unstashed: Cell<bool>,
    unstashed_front: RefCell<Option<Box<UnstashedFront<A::Protocol>>>>,
    idle_active: Cell<bool>,
    idle_generation: Cell<u64>,
    cold: RefCell<Option<Box<ColdContextAux<A>>>>,
    has_pending_quit: Cell<bool>,
    pending_quit: RefCell<Option<ExitReason>>,
    /// Present only on the temporary `Context<A>` view passed into `spawn_with` /
    /// `spawn_ready_with` async initialization closures. Shares `LiveBinding`
    /// with the main actor context while relaying `quit()`, `idle_state`,
    /// `unstashed_front`, `node_monitors`, and `intervals` back to `ActorTask`
    /// and suppressing premature `cleanup_node_monitors()` on drop.
    init_transfer: Option<Arc<Mutex<InitTransfer<A>>>>,
    _actor: PhantomData<fn() -> A>,
}

impl<A: Actor> Context<A> {
    /// Creates a live `Context<A>` bound to an active `ActorTask` with zero
    /// upfront heap allocations (requesters, node monitors, intervals, idle
    /// timers, and stash fronts are all lazily allocated on first use).
    #[inline]
    pub(crate) fn new_live(self_weak: LocalWeakRef<A::Protocol>, system: ActorSystem) -> Self {
        let addr = self_weak.addr();
        Self {
            binding: Some(LiveBinding {
                addr,
                self_weak,
                system,
            }),
            current_sender: Cell::new(None),
            current_broadcaster: Cell::new(None),
            current_priority: Cell::new(Priority::Normal),
            has_current_broadcast: Cell::new(false),
            current_broadcast: RefCell::new(None),
            has_unstashed: Cell::new(false),
            unstashed_front: RefCell::new(None),
            idle_active: Cell::new(false),
            idle_generation: Cell::new(0),
            cold: RefCell::new(None),
            has_pending_quit: Cell::new(false),
            pending_quit: RefCell::new(None),
            init_transfer: None,
            _actor: PhantomData,
        }
    }

    /// Creates an owned initialization-phase view of this `Context<A>` for
    /// `spawn_with` / `spawn_ready_with` async construction closures.
    ///
    /// Shares the exact same `LiveBinding` (`addr`, `self_weak`, `system`) and
    /// transfers any configured `set_idle_timeout`, `unstashed_front`,
    /// `node_monitors`, `intervals`, or `quit()` state back into the main
    /// `Context<A>` upon completion, failure, or panic.
    pub(crate) fn spawn_init_view(&self) -> (Self, Arc<Mutex<InitTransfer<A>>>) {
        let (addr, system) = match &self.binding {
            Some(b) => (b.addr, Some(b.system.internal_view())),
            None => (ActorAddr::INVALID, None),
        };
        let transfer = Arc::new(Mutex::new(InitTransfer {
            adopted: false,
            addr,
            system,
            quit: None,
            idle_generation: self.idle_generation.get(),
            idle_state: None,
            unstashed_front: None,
            node_monitors: None,
            intervals: None,
        }));
        let view = Self {
            binding: self.binding.clone(),
            current_sender: Cell::new(None),
            current_broadcaster: Cell::new(None),
            current_priority: Cell::new(Priority::Normal),
            has_current_broadcast: Cell::new(false),
            current_broadcast: RefCell::new(None),
            has_unstashed: Cell::new(false),
            unstashed_front: RefCell::new(None),
            idle_active: Cell::new(false),
            idle_generation: Cell::new(self.idle_generation.get()),
            cold: RefCell::new(None),
            has_pending_quit: Cell::new(false),
            pending_quit: RefCell::new(None),
            init_transfer: Some(Arc::clone(&transfer)),
            _actor: PhantomData,
        };
        (view, transfer)
    }

    /// Adopts `idle_state`, `idle_generation`, `unstashed_front`, `node_monitors`,
    /// and `intervals` produced inside a `spawn_with` / `spawn_ready_with`
    /// initialization closure, and returns any `quit()` reason requested during
    /// initialization.
    pub(crate) fn adopt_init_transfer(
        &self,
        transfer: &Mutex<InitTransfer<A>>,
    ) -> Option<ExitReason> {
        let (idle_gen, idle_state, unstashed_front, node_monitors, intervals, quit) = {
            let mut guard = transfer.lock().unwrap_or_else(|p| p.into_inner());
            guard.adopted = true;
            guard.system = None;
            (
                guard.idle_generation,
                guard.idle_state.take(),
                guard.unstashed_front.take(),
                guard.node_monitors.take(),
                guard.intervals.take(),
                guard.quit.take(),
            )
        };
        self.idle_generation
            .set(self.idle_generation.get().max(idle_gen));
        if let Some(idle) = idle_state {
            let old = {
                let mut cold_slot = self.cold.borrow_mut();
                let cold = cold_slot.get_or_insert_with(|| Box::new(ColdContextAux::new()));
                cold.idle_state.replace(idle)
            };
            if let Some(mut prev) = old
                && let Some(t) = prev.timer.take()
            {
                t.cancel();
            }
            self.idle_active.set(true);
        }
        if let Some(mut front) = unstashed_front
            && !front.is_empty()
        {
            // Flush same-turn init staging so cross-turn High/control
            // preemption in Phase 2 cannot invert Normal unstashed order (`ACT3-B9`).
            front.flush_staging_high();
            front.flush_staging_normal();
            *self.unstashed_front.borrow_mut() = Some(front);
            self.has_unstashed.set(true);
        }
        if let Some(nm) = node_monitors
            && !nm.is_empty()
        {
            let mut cold_slot = self.cold.borrow_mut();
            let cold = cold_slot.get_or_insert_with(|| Box::new(ColdContextAux::new()));
            cold.node_monitors = Some(nm);
        }
        if let Some(iv) = intervals
            && !iv.is_empty()
        {
            let mut cold_slot = self.cold.borrow_mut();
            let cold = cold_slot.get_or_insert_with(|| Box::new(ColdContextAux::new()));
            cold.intervals = Some(iv);
        }
        quit
    }

    /// Creates a minimal standalone context for macro/unit tests without an `ActorSystem`.
    #[doc(hidden)]
    pub fn __new_test_context() -> Self {
        Self {
            binding: None,
            current_sender: Cell::new(None),
            current_broadcaster: Cell::new(None),
            current_priority: Cell::new(Priority::Normal),
            has_current_broadcast: Cell::new(false),
            current_broadcast: RefCell::new(None),
            has_unstashed: Cell::new(false),
            unstashed_front: RefCell::new(None),
            idle_active: Cell::new(false),
            idle_generation: Cell::new(0),
            cold: RefCell::new(None),
            has_pending_quit: Cell::new(false),
            pending_quit: RefCell::new(None),
            init_transfer: None,
            _actor: PhantomData,
        }
    }

    #[inline]
    fn live(&self) -> &LiveBinding<A::Protocol> {
        self.binding
            .as_ref()
            .expect("Context method requires a live ActorSystem-managed ActorTask")
    }

    /// Returns this actor's 16-byte global [`ActorAddr`].
    #[inline]
    pub fn self_addr(&self) -> ActorAddr {
        self.binding.as_ref().map_or(ActorAddr::INVALID, |b| b.addr)
    }

    /// Returns a strong [`ActorRef`] pointing to this actor.
    ///
    /// If invoked inside `on_exit` (after `CLOSED_BIT` is set), the returned
    /// handle points to the already-closed actor without resurrecting
    /// `WeakActorRef::upgrade()`.
    #[inline]
    pub fn self_ref(&self) -> ActorRef<A::Protocol> {
        let b = self.live();
        if let Some(transfer) = &self.init_transfer {
            // Serialize `spawn_with` init-view `self_ref()` against
            // `adopt_init_transfer()` so an escaped `init_ctx` moved to another
            // thread can never invoke host-only `inc_strong_from_host()` once
            // Phase 2 starts (preventing Case-1 `0 -> 1` ABA lost messages, `ACT3-B6`).
            let guard = transfer.lock().unwrap_or_else(|p| p.into_inner());
            assert!(
                !guard.adopted,
                "Context<A> from spawn_with init closure cannot mint self_ref() after initialization completes"
            );
            return ActorRef::from_local(b.self_weak.self_ref_from_host());
        }
        ActorRef::from_local(b.self_weak.self_ref_from_host())
    }

    /// Returns a non-owning [`WeakActorRef`] pointing to this actor.
    #[inline]
    pub fn self_weak(&self) -> WeakActorRef<A::Protocol> {
        WeakActorRef::from_local(self.live().self_weak.clone())
    }

    /// Returns a reference to the owning [`ActorSystem`].
    #[inline]
    pub fn system(&self) -> &ActorSystem {
        &self.live().system
    }

    /// Returns the logical sender address of the message currently being handled,
    /// or `None` for anonymous messages (`anon_mail`) and lifecycle hooks.
    #[inline]
    pub fn sender(&self) -> Option<ActorAddr> {
        self.current_sender.get()
    }

    /// Returns the broadcaster address if the current message arrived via
    /// `BroadcastActor` or `Multicaster::push_from`, otherwise `None`.
    #[inline]
    pub fn broadcaster(&self) -> Option<ActorAddr> {
        self.current_broadcaster.get()
    }

    /// Returns the number of currently active in-flight user pending requests
    /// on this actor's `PendingTable`.
    #[inline]
    pub fn active_pending_requests(&self) -> usize {
        self.binding
            .as_ref()
            .and_then(|b| b.self_weak.as_weak_header().requester())
            .map_or(0, LocalRequesterCell::active_user_requests)
    }

    /// Begins constructing an outgoing message attributed to this actor (`sender = Some(self_addr)`).
    #[inline]
    pub fn mail<'c, M>(&'c self, msg: M) -> MailBuilder<'c, M> {
        match &self.binding {
            Some(b) => MailBuilder::new_actor(b.addr, &b.system, b.self_weak.as_weak_header(), msg),
            None => MailBuilder::new(None, None, msg),
        }
    }

    /// Registers a one-way ordered `monitor` on `who` (`Priority::Normal`).
    ///
    /// Default ordered semantics guarantee that prior messages sent by `who`
    /// arrive before [`Actor::on_watched_down`]. If `who` has already exited,
    /// `Down` is delivered immediately.
    #[inline]
    pub fn monitor<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        monitor_local_actor(
            self.live().self_weak.as_weak_header(),
            who,
            Priority::Normal,
        )
    }

    /// Synonym for [`Self::monitor`].
    #[inline(always)]
    pub fn watch<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        self.monitor(who)
    }

    /// Registers a `Priority::High` monitor on `who` whose `Down` notification
    /// preempts queued `Normal` messages in this actor's mailbox.
    #[inline]
    pub fn monitor_urgent<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        monitor_local_actor(self.live().self_weak.as_weak_header(), who, Priority::High)
    }

    /// Synonym for [`Self::monitor_urgent`].
    #[inline(always)]
    pub fn watch_urgent<P: Protocol>(&self, who: &ActorRef<P>) -> MonitorId {
        self.monitor_urgent(who)
    }

    /// Cancels a single `monitor` subscription identified by `id`.
    #[inline]
    pub fn demonitor(&self, id: MonitorId) {
        demonitor_local_actor(self.live().self_weak.as_weak_header(), id);
    }

    /// Synonym for [`Self::demonitor`].
    #[inline(always)]
    pub fn unwatch(&self, id: MonitorId) {
        self.demonitor(id);
    }

    /// Establishes a symmetric, idempotent bidirectional `link` between this
    /// actor and `who`.
    ///
    /// Uses weak references on both sides (never prevents `Unreachable` GC). If
    /// `who` has already terminated, immediately delivers `Exit` to this actor.
    #[inline]
    pub fn link<P: Protocol>(&self, who: &ActorRef<P>) {
        link_local_actors(self.live().self_weak.as_weak_header(), who);
    }

    /// Symmetrically removes any active `link` with `who`. Does not affect
    /// existing `monitor` subscriptions.
    #[inline]
    pub fn unlink<P: Protocol>(&self, who: &ActorRef<P>) {
        unlink_local_actors(self.live().self_weak.as_weak_header(), who);
    }

    /// Registers a node disconnect monitor on `node_id`.
    ///
    /// When the connection to `node_id` disconnects (or immediately if `node_id`
    /// is neither connected nor connecting, excluding this local node),
    /// [`Actor::on_node_down`] is invoked via the high-priority control channel.
    pub fn monitor_node(&self, node_id: NodeId) -> NodeMonitorId {
        let id = allocate_node_monitor_id();
        let b = self.live();
        if node_id == b.system.node_id() || self.is_closed_or_adopted() {
            return id;
        }
        {
            let mut cold_slot = self.cold.borrow_mut();
            let cold = cold_slot.get_or_insert_with(|| Box::new(ColdContextAux::new()));
            cold.node_monitors
                .get_or_insert_with(HashSet::new)
                .insert(id);
        }
        let weak_hdr = b.self_weak.weak_header();
        b.system.register_node_monitor(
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
    /// any already-queued [`NodeDown`](crate::actor::NodeDown) for `id` (`WL-B5`).
    pub fn demonitor_node(&self, id: NodeMonitorId) {
        let b = self.live();
        if let Some(cold) = self.cold.borrow_mut().as_mut()
            && let Some(ref mut nm) = cold.node_monitors
        {
            nm.remove(&id);
            if nm.is_empty() {
                cold.node_monitors = None;
            }
        }
        b.system.demonitor_node(id);
    }

    /// Synonym for [`Self::demonitor_node`].
    #[inline(always)]
    pub fn unwatch_node(&self, id: NodeMonitorId) {
        self.demonitor_node(id);
    }

    /// Consumes an active node monitor registration when popping
    /// `ControlSignal::NodeDown(id, _)`. Returns `false` if `demonitor_node` /
    /// `unwatch_node` already cancelled `id` (`WL-B5`).
    #[inline]
    pub(crate) fn accept_node_down(&self, id: NodeMonitorId) -> bool {
        let mut cold_slot = self.cold.borrow_mut();
        let Some(cold) = cold_slot.as_mut() else {
            return false;
        };
        let Some(ref mut nm) = cold.node_monitors else {
            return false;
        };
        let removed = nm.remove(&id);
        if removed && nm.is_empty() {
            cold.node_monitors = None;
        }
        removed
    }

    pub(crate) fn cleanup_node_monitors(&self) {
        let taken = self
            .cold
            .borrow_mut()
            .as_mut()
            .and_then(|cold| cold.node_monitors.take());
        if let Some(b) = &self.binding
            && let Some(nm) = taken
        {
            for id in nm {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    b.system.demonitor_node(id);
                }));
            }
        }
    }

    /// Requests voluntary termination with `reason` at the next message boundary
    /// (after the current handler or hook finishes).
    ///
    /// First `quit` reason wins until exit executes.
    #[inline]
    pub fn quit(&self, reason: ExitReason) {
        if !self.has_pending_quit.get() {
            if let Some(slot) = &self.init_transfer {
                let mut guard = slot.lock().unwrap_or_else(|p| p.into_inner());
                if guard.adopted {
                    return;
                }
                if guard.quit.is_none() {
                    guard.quit = Some(reason.clone());
                }
            }
            *self.pending_quit.borrow_mut() = Some(reason);
            self.has_pending_quit.set(true);
        }
    }

    /// Idempotently sends a preemptive `Kill` signal to `who`.
    #[inline]
    pub fn kill<P: Protocol>(&self, who: &ActorRef<P>) {
        who.kill();
    }

    /// Returns a zero-allocation stack [`Spawner`](crate::Spawner) builder bound
    /// to this actor's [`ActorSystem`] for configuring and spawning child actors.
    #[inline]
    pub fn spawner(&self) -> crate::runtime::Spawner<'_> {
        self.system().spawner()
    }

    /// Spawns a child event-based actor on the same [`ActorSystem`].
    #[inline]
    pub fn spawn<C>(&self, actor: C) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.system().spawn(actor)
    }

    /// Spawns a child event-based actor constructed asynchronously inside its
    /// own `ActorTask` via `init` (eliminating `Option<T>` boilerplate for
    /// async-initialized resources).
    ///
    /// `init` replaces [`Actor::on_start`] for this actor.
    #[inline]
    pub fn spawn_with<C, F, Fut>(&self, init: F) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
        F: FnOnce(Context<C>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<C, ActorError>> + Send + 'static,
    {
        self.system().spawn_with(init)
    }

    /// Spawns a child event-based actor with an explicit bounded mailbox capacity.
    #[inline]
    pub fn spawn_with_capacity<C>(
        &self,
        actor: C,
        capacity: Option<usize>,
    ) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.system().spawn_with_capacity(actor, capacity)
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
        self.system().spawn_with_options(actor, opts)
    }

    /// Atomically spawns `actor` and establishes a symmetric bidirectional
    /// [`Self::link`] **before** the child actor's task is scheduled on Tokio.
    ///
    /// Eliminates any startup race window even if the child panics or exits
    /// immediately inside `on_start`.
    #[inline]
    pub fn spawn_linked<C>(&self, actor: C) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        self.spawn_linked_with_options(actor, SpawnOptions::default())
    }

    /// Atomically spawns `actor` with explicit [`SpawnOptions`] and establishes
    /// a symmetric bidirectional [`Self::link`] **before** the child actor's
    /// task is scheduled on Tokio.
    #[inline]
    pub fn spawn_linked_with_options<C>(
        &self,
        actor: C,
        opts: SpawnOptions,
    ) -> Result<ActorRef<C::Protocol>, ActorError>
    where
        C: Actor + HandlerDispatch,
    {
        spawn_event_actor_hooked(self.system(), actor, opts, None, |child| {
            self.link(child);
        })
    }

    /// Atomically spawns `actor` and installs a one-way ordered [`Self::monitor`]
    /// **before** the child actor's task is scheduled on Tokio.
    ///
    /// Eliminates any startup race window even if the child panics or exits
    /// immediately inside `on_start`.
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

    /// Atomically spawns `actor` with explicit [`SpawnOptions`] and installs a
    /// one-way ordered [`Self::monitor`] **before** the child actor's task is
    /// scheduled on Tokio (`R4-BUG-08`).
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
        let child_ref = spawn_event_actor_hooked(self.system(), actor, opts, None, |child| {
            monitor_id = self.monitor(child);
        })?;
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
        self.system().spawn_blocking(actor, opts)
    }

    /// Spawns a fire-and-forget detached Tokio task tracked by the system
    /// `DetachedRegistry` (aborted automatically in shutdown step 4).
    ///
    /// Does **not** keep this actor alive unless the caller explicitly captures
    /// `ctx.self_ref()`.
    #[inline]
    pub fn spawn_detached<Fut>(&self, fut: Fut) -> DetachedHandle
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.system().spawn_detached(fut)
    }

    /// Spawns a detached Tokio task and pipes its `Result<T, TaskFailed>` back
    /// to this actor at `Priority::Normal` via a weak self-reference.
    ///
    /// If this actor terminates before `fut` finishes, the mapped message is
    /// silently discarded (dead-lettered via `log::trace!`).
    pub fn pipe_to_self<Fut, T, Map>(&self, fut: Fut, map: Map) -> DetachedHandle
    where
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, TaskFailed>) -> A::Protocol + Send + 'static,
    {
        self.pipe_to_self_with_priority(fut, map, Priority::Normal)
    }

    /// Same as [`Self::pipe_to_self`], delivering the mapped protocol message at
    /// [`Priority::High`].
    pub fn pipe_to_self_urgent<Fut, T, Map>(&self, fut: Fut, map: Map) -> DetachedHandle
    where
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, TaskFailed>) -> A::Protocol + Send + 'static,
    {
        self.pipe_to_self_with_priority(fut, map, Priority::High)
    }

    /// Consumes a `futures_core::Stream` with strict demand-driven pull
    /// backpressure (inspired by CAF 1.2.0 `consume_on`).
    ///
    /// Pulls at most `batch_credits` items ahead from `stream` into a wait-free
    /// bounded [`crate::lockfree::SpscRing`] and replenishes credits only after
    /// this actor finishes processing each batch, bounding both buffer memory
    /// and mailbox pressure to `O(batch_credits)`.
    ///
    /// Automatically stops and cleans up when [`crate::StreamSubscription::cancel`]
    /// is called or when this actor terminates.
    pub fn consume_stream<S, T, MapItem, OnDone>(
        &self,
        stream: S,
        batch_credits: usize,
        map_item: MapItem,
        on_done: OnDone,
    ) -> crate::actor::StreamSubscription
    where
        S: futures_core::Stream<Item = T> + Send + 'static,
        T: Send + 'static,
        MapItem: FnMut(T) -> A::Protocol + Send + 'static,
        OnDone: FnOnce() -> Option<A::Protocol> + Send + 'static,
    {
        crate::actor::stream_consumer::start_stream_consumer(
            self,
            stream,
            batch_credits,
            false,
            map_item,
            on_done,
        )
    }

    /// Consumes a `futures_core::Stream` with strict demand-driven pull
    /// backpressure while holding a **strong** keepalive reference to this actor
    /// until the stream reaches EOF, is cancelled via [`crate::StreamSubscription::cancel`],
    /// or the actor explicitly quits/is killed.
    ///
    /// Use this variant for autonomous stream-consumer actors that have no
    /// external [`ActorRef`] keeping them alive across `Poll::Pending` pauses.
    pub fn consume_stream_with_keepalive<S, T, MapItem, OnDone>(
        &self,
        stream: S,
        batch_credits: usize,
        map_item: MapItem,
        on_done: OnDone,
    ) -> crate::actor::StreamSubscription
    where
        S: futures_core::Stream<Item = T> + Send + 'static,
        T: Send + 'static,
        MapItem: FnMut(T) -> A::Protocol + Send + 'static,
        OnDone: FnOnce() -> Option<A::Protocol> + Send + 'static,
    {
        crate::actor::stream_consumer::start_stream_consumer(
            self,
            stream,
            batch_credits,
            true,
            map_item,
            on_done,
        )
    }

    #[inline]
    fn is_closed(&self) -> bool {
        self.binding
            .as_ref()
            .is_some_and(|b| b.self_weak.is_closed())
    }

    #[inline]
    pub(crate) fn is_closed_or_adopted(&self) -> bool {
        if self.is_closed() {
            return true;
        }
        if let Some(transfer) = &self.init_transfer {
            return transfer.lock().unwrap_or_else(|p| p.into_inner()).adopted;
        }
        false
    }

    fn pipe_to_self_with_priority<Fut, T, Map>(
        &self,
        fut: Fut,
        map: Map,
        priority: Priority,
    ) -> DetachedHandle
    where
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, TaskFailed>) -> A::Protocol + Send + 'static,
    {
        // Reject scheduling inside `on_exit` or on an already-adopted `spawn_with`
        // init view so no doomed background task is spawned (`ACT3-B10`, `ACT3-B6`).
        if self.is_closed_or_adopted() {
            drop(fut);
            drop(map);
            return DetachedHandle::already_finished();
        }
        let weak_deliver = self.live().self_weak.clone();
        let weak_cancel = weak_deliver.clone();
        let target_addr = self.self_addr();
        let sys = self.system();
        // Always capture internal views (NEVER `.clone()`), so pending
        // `pipe_to_self` tasks never hold `external_owners` and never block
        // drop-triggered `ActorSystem` shutdown (`ACT3-B1`).
        let sys_deliver = sys.internal_view();
        let sys_cancel = sys.internal_view();
        sys.detached_registry().spawn_piped_async(
            &sys.handle(),
            fut,
            map,
            move |msg| async move {
                if let Some(strong) = weak_deliver.upgrade() {
                    let env = Envelope::one_way(
                        None,
                        priority,
                        MessageOrigin::Direct,
                        Payload::Owned(msg),
                    );
                    if let Err(err) = strong
                        .send_envelope_async(env, Some(&sys_deliver), None)
                        .await
                        && log::log_enabled!(log::Level::Trace)
                    {
                        log::trace!(
                            "pipe_to_self dead-letter dropped for exited actor {target_addr} (protocol={}, err={err:?})",
                            A::Protocol::WIRE_NAME,
                        );
                    }
                } else if log::log_enabled!(log::Level::Trace) {
                    log::trace!(
                        "pipe_to_self dead-letter dropped for exited actor {target_addr} (protocol={})",
                        A::Protocol::WIRE_NAME,
                    );
                }
            },
            move |msg| {
                if let Some(strong) = weak_cancel.upgrade() {
                    let env = Envelope::one_way(
                        None,
                        priority,
                        MessageOrigin::Direct,
                        Payload::Owned(msg),
                    );
                    match strong.push_envelope_no_metric(env) {
                        Ok(_) => {}
                        Err((SendError::MailboxFull, undelivered)) => {
                            let sys_fallback = sys_cancel.internal_view();
                            // If `abort()` raced with a full bounded mailbox while the
                            // system is still live, offload async backpressure wait to a
                            // tracked detached task; during `ActorSystem::shutdown()` the
                            // registry is already closed so this drops cleanly with zero
                            // deadlock or orphan tasks (`ACT-B1`).
                            sys_cancel.detached_registry().spawn_detached(
                                &sys_cancel.handle(),
                                async move {
                                    let _ = strong
                                        .send_envelope_async_after_full(
                                            undelivered,
                                            Some(&sys_fallback),
                                            None,
                                        )
                                        .await;
                                },
                            );
                        }
                        Err((_, undelivered)) => {
                            undelivered.discard_on_close(target_addr);
                        }
                    }
                } else if log::log_enabled!(log::Level::Trace) {
                    log::trace!(
                        "pipe_to_self dead-letter dropped for exited actor {target_addr} (protocol={})",
                        A::Protocol::WIRE_NAME,
                    );
                }
            },
        )
    }

    /// Schedules a closure to run serially inside this actor's context after `delay`.
    ///
    /// Holds a **strong** self-reference until the timer fires (matching CAF
    /// `run_delayed`). Use [`Self::run_delayed_weak`] for periodic self-ticks to
    /// avoid preventing `Unreachable` garbage collection.
    pub fn run_delayed<F>(&self, delay: Duration, f: F) -> Scheduled
    where
        F: FnOnce(&mut A, &mut Context<A>) + Send + 'static,
    {
        if self.is_closed_or_adopted() {
            return Scheduled::cancelled();
        }
        let self_ref = self.self_ref();
        let clock = self.system().clock();
        let Some(deadline) = clock.now().checked_add(delay) else {
            return Scheduled::cancelled();
        };
        clock.schedule(
            deadline,
            Box::new(move || {
                let env = Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(Box::new(f))));
                let _ = self_ref.push_system_envelope(env);
            }),
        )
    }

    /// Schedules a closure to run serially inside this actor's context after `delay`,
    /// holding only a **weak** self-reference so the timer never keeps the actor alive.
    pub fn run_delayed_weak<F>(&self, delay: Duration, f: F) -> Scheduled
    where
        F: FnOnce(&mut A, &mut Context<A>) + Send + 'static,
    {
        if self.is_closed_or_adopted() {
            return Scheduled::cancelled();
        }
        let weak = self.self_weak();
        let clock = self.system().clock();
        let Some(deadline) = clock.now().checked_add(delay) else {
            return Scheduled::cancelled();
        };
        clock.schedule(
            deadline,
            Box::new(move || {
                if let Some(strong) = weak.upgrade() {
                    let env =
                        Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(Box::new(f))));
                    let _ = strong.push_system_envelope(env);
                }
            }),
        )
    }

    /// Configures a zero-heap-churn idle timeout automatically reset by every
    /// processed business message (CAF `set_idle_handler`).
    ///
    /// Unlike cancelling and rescheduling a timer on every incoming message,
    /// RAF records only `last_activity` in `Context<A>` (zero heap allocations
    /// and zero clock mutations per message) and schedules at most one wake
    /// timer per idle interval.
    ///
    /// Replacing an existing idle timeout automatically invalidates and cancels
    /// the previous one.
    pub fn set_idle_timeout<F>(
        &self,
        timeout: Duration,
        ref_mode: IdleRefMode,
        repeat: IdleRepeat,
        f: F,
    ) where
        F: FnMut(&mut A, &mut Context<A>) + Send + 'static,
    {
        if self.is_closed_or_adopted() {
            return;
        }
        let effective_timeout = if matches!(repeat, IdleRepeat::Repeat) && timeout.is_zero() {
            Duration::from_nanos(1)
        } else {
            timeout
        };
        let now = self.system().clock().now();
        let next_gen = self.idle_generation.get().wrapping_add(1).max(1);
        self.idle_generation.set(next_gen);
        // Eagerly synchronize `idle_generation` into `InitTransfer` so even if a
        // `spawn_with` init context is retained past `adopt_init_transfer`, the
        // main `Context` never reuses an already-scheduled probe generation (`ACT3-B6`).
        if let Some(transfer) = &self.init_transfer {
            let mut guard = transfer.lock().unwrap_or_else(|p| p.into_inner());
            if guard.adopted {
                return;
            }
            guard.idle_generation = guard.idle_generation.max(next_gen);
        }

        let old_timer = {
            let mut cold_slot = self.cold.borrow_mut();
            let cold = cold_slot.get_or_insert_with(|| Box::new(ColdContextAux::new()));
            let old = cold.idle_state.as_mut().and_then(|s| s.timer.take());
            cold.idle_state = Some(IdleState {
                generation: next_gen,
                timeout: effective_timeout,
                ref_mode,
                repeat,
                last_activity: now,
                timer: None,
                callback: Some(Box::new(f)),
            });
            old
        };
        if let Some(t) = old_timer {
            t.cancel();
        }
        self.idle_active.set(true);
        let Some(deadline) = now.checked_add(effective_timeout) else {
            // `Duration::MAX` (infinite timeout): never fires, no probe timer needed.
            return;
        };
        let sched = self.schedule_idle_probe(deadline, next_gen, ref_mode);
        if let Some(cold) = self.cold.borrow_mut().as_mut()
            && let Some(state) = cold.idle_state.as_mut()
            && state.generation == next_gen
        {
            state.timer = Some(sched);
        } else {
            sched.cancel();
        }
    }

    /// Clears and cancels any active idle timeout configured via
    /// [`Self::set_idle_timeout`], immediately releasing any `IdleRefMode::Strong`
    /// self-reference held by the timer.
    pub fn clear_idle_timeout(&self) {
        // Advance generation monotonically even on clear so a subsequent
        // `set_idle_timeout` inside an active idle callback or racing probe
        // can never collide with an older generation (eliminating ABA).
        let next_gen = self.idle_generation.get().wrapping_add(1).max(1);
        self.idle_generation.set(next_gen);
        if let Some(transfer) = &self.init_transfer {
            let mut guard = transfer.lock().unwrap_or_else(|p| p.into_inner());
            guard.idle_generation = guard.idle_generation.max(next_gen);
        }
        self.idle_active.set(false);
        let old = self
            .cold
            .borrow_mut()
            .as_mut()
            .and_then(|cold| cold.idle_state.take());
        if let Some(mut state) = old {
            if let Some(t) = state.timer.take() {
                let _ = catch_unwind(AssertUnwindSafe(move || t.cancel()));
            }
            let _ = catch_unwind(AssertUnwindSafe(move || drop(state)));
        }
    }

    fn schedule_idle_probe(
        &self,
        deadline: Instant,
        generation: u64,
        ref_mode: IdleRefMode,
    ) -> Scheduled {
        let clock = self.system().clock();
        match ref_mode {
            IdleRefMode::Weak => {
                let weak = self.self_weak();
                clock.schedule(
                    deadline,
                    Box::new(move || {
                        if let Some(strong) = weak.upgrade() {
                            let env = Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(
                                Box::new(move |actor, ctx| {
                                    ctx.on_idle_timer_fired(actor, generation);
                                }),
                            )));
                            let _ = strong.push_system_envelope(env);
                        }
                    }),
                )
            }
            IdleRefMode::Strong => {
                // Keep `strong` alive inside the ActorAction until `on_idle_timer_fired`
                // has had a chance to re-arm a `Repeat` tick, preventing a transient
                // `strong_refs: 1 -> 0` Unreachable glitch!
                let strong = self.self_ref();
                clock.schedule(
                    deadline,
                    Box::new(move || {
                        let push_target = strong.clone();
                        let env = Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(
                            Box::new(move |actor, ctx| {
                                ctx.on_idle_timer_fired(actor, generation);
                                drop(strong);
                            }),
                        )));
                        let _ = push_target.push_system_envelope(env);
                    }),
                )
            }
        }
    }

    fn on_idle_timer_fired(&mut self, actor: &mut A, generation: u64) {
        enum IdleAction<A: Actor> {
            Ignore,
            Reschedule {
                deadline: Instant,
                ref_mode: IdleRefMode,
            },
            Fire {
                callback: IdleCallbackFn<A>,
                repeat: IdleRepeat,
                timeout: Duration,
                ref_mode: IdleRefMode,
            },
        }

        let now = self.system().clock().now();
        let action = {
            let mut cold_slot = self.cold.borrow_mut();
            let Some(state) = cold_slot.as_mut().and_then(|c| c.idle_state.as_mut()) else {
                return;
            };
            if state.generation != generation {
                return;
            }
            state.timer = None;
            let Some(due) = state.last_activity.checked_add(state.timeout) else {
                return;
            };
            if now < due {
                IdleAction::Reschedule {
                    deadline: due,
                    ref_mode: state.ref_mode,
                }
            } else if let Some(callback) = state.callback.take() {
                IdleAction::Fire {
                    callback,
                    repeat: state.repeat,
                    timeout: state.timeout,
                    ref_mode: state.ref_mode,
                }
            } else {
                IdleAction::Ignore
            }
        };

        match action {
            IdleAction::Ignore => {}
            IdleAction::Reschedule { deadline, ref_mode } => {
                let sched = self.schedule_idle_probe(deadline, generation, ref_mode);
                if let Some(cold) = self.cold.borrow_mut().as_mut()
                    && let Some(state) = cold.idle_state.as_mut()
                    && state.generation == generation
                {
                    state.timer = Some(sched);
                } else {
                    sched.cancel();
                }
            }
            IdleAction::Fire {
                mut callback,
                repeat,
                timeout,
                ref_mode,
            } => {
                callback(actor, self);

                // Re-check whether the callback cleared/replaced the idle timeout or requested quit.
                if self.has_pending_quit() || self.is_closed() {
                    self.clear_idle_timeout();
                    return;
                }

                match repeat {
                    IdleRepeat::Once => {
                        let mut cold_slot = self.cold.borrow_mut();
                        if let Some(cold) = cold_slot.as_mut()
                            && cold
                                .idle_state
                                .as_ref()
                                .is_some_and(|s| s.generation == generation)
                        {
                            cold.idle_state = None;
                            self.idle_active.set(false);
                        }
                    }
                    IdleRepeat::Repeat => {
                        let next_base = self.system().clock().now();
                        let still_same = {
                            let mut cold_slot = self.cold.borrow_mut();
                            if let Some(state) =
                                cold_slot.as_mut().and_then(|c| c.idle_state.as_mut())
                                && state.generation == generation
                            {
                                state.last_activity = next_base;
                                state.callback = Some(callback);
                                true
                            } else {
                                false
                            }
                        };
                        if still_same && let Some(next_deadline) = next_base.checked_add(timeout) {
                            let sched =
                                self.schedule_idle_probe(next_deadline, generation, ref_mode);
                            if let Some(cold) = self.cold.borrow_mut().as_mut()
                                && let Some(state) = cold.idle_state.as_mut()
                                && state.generation == generation
                            {
                                state.timer = Some(sched);
                            } else {
                                sched.cancel();
                            }
                        }
                    }
                }
            }
        }
    }

    /// Schedules a drift-free repeating callback (`MissedTickBehavior::Skip`)
    /// that holds a **strong** self-reference until [`Scheduled::cancel`] is
    /// called or the actor exits.
    ///
    /// Dropping the returned [`Scheduled`] handle does **not** cancel the
    /// interval; call [`Scheduled::cancel`] explicitly to stop it and release
    /// its strong self-reference.
    pub fn run_interval<F>(&self, period: Duration, f: F) -> Scheduled
    where
        F: FnMut(&mut A, &mut Context<A>) + Send + 'static,
    {
        self.run_interval_inner(period, true, Box::new(f))
    }

    /// Schedules a drift-free repeating callback (`MissedTickBehavior::Skip`)
    /// using a **weak** self-reference that never prevents `Unreachable` GC.
    pub fn run_interval_weak<F>(&self, period: Duration, f: F) -> Scheduled
    where
        F: FnMut(&mut A, &mut Context<A>) + Send + 'static,
    {
        self.run_interval_inner(period, false, Box::new(f))
    }

    fn run_interval_inner(
        &self,
        period: Duration,
        strong_self: bool,
        callback: IdleCallbackFn<A>,
    ) -> Scheduled {
        if self.is_closed_or_adopted() {
            return Scheduled::cancelled();
        }
        let effective_period = if period.is_zero() {
            Duration::from_nanos(1)
        } else {
            period
        };
        let Some(first_deadline) = self.system().clock().now().checked_add(effective_period) else {
            return Scheduled::cancelled();
        };
        let cancel_state = RepeatingCancelState::new();
        {
            let mut cold_slot = self.cold.borrow_mut();
            let cold = cold_slot.get_or_insert_with(|| Box::new(ColdContextAux::new()));
            let list = cold.intervals.get_or_insert_with(Vec::new);
            // Prune both dropped AND already-cancelled intervals so retaining
            // cancelled `Scheduled` handles on long-lived actors cannot grow
            // this table without bound (`ACT3-B14`).
            list.retain(|w| w.upgrade().is_some_and(|s| !s.is_cancelled()));
            if list.capacity() > 32 && list.len().saturating_mul(4) <= list.capacity() {
                list.shrink_to(list.len().saturating_mul(2).max(16));
            }
            list.push(Arc::downgrade(&cancel_state));
        }
        Self::arm_next_interval_tick(
            self,
            first_deadline,
            effective_period,
            strong_self,
            Arc::clone(&cancel_state),
            callback,
        );
        Scheduled::from_repeating(cancel_state)
    }

    fn arm_next_interval_tick(
        ctx: &Context<A>,
        deadline: Instant,
        period: Duration,
        strong_self: bool,
        cancel_state: Arc<RepeatingCancelState>,
        mut callback: IdleCallbackFn<A>,
    ) {
        if cancel_state.is_cancelled() {
            return;
        }
        let clock = ctx.system().clock();
        let state_for_fire = Arc::clone(&cancel_state);
        let tick = if strong_self {
            let strong = ctx.self_ref();
            clock.schedule(
                deadline,
                Box::new(move || {
                    if state_for_fire.is_cancelled() {
                        return;
                    }
                    let push_target = strong.clone();
                    let env = Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(
                        Box::new(move |actor, ctx| {
                            if state_for_fire.is_cancelled() {
                                drop(strong);
                                return;
                            }
                            callback(actor, ctx);
                            if !state_for_fire.is_cancelled()
                                && !ctx.has_pending_quit()
                                && !ctx.is_closed()
                            {
                                let now = ctx.system().clock().now();
                                let next_opt = match deadline.checked_add(period) {
                                    Some(n) if n > now => Some(n),
                                    // MissedTickBehavior::Skip: jump ahead cleanly without burst catch-up.
                                    _ => now.checked_add(period),
                                };
                                if let Some(next) = next_opt {
                                    Self::arm_next_interval_tick(
                                        ctx,
                                        next,
                                        period,
                                        true,
                                        state_for_fire,
                                        callback,
                                    );
                                }
                            }
                            // Drop old strong keepalive AFTER next tick holds its own strong ref.
                            drop(strong);
                        }),
                    )));
                    let _ = push_target.push_system_envelope(env);
                }),
            )
        } else {
            let weak = ctx.self_weak();
            clock.schedule(
                deadline,
                Box::new(move || {
                    if state_for_fire.is_cancelled() {
                        return;
                    }
                    if let Some(strong) = weak.upgrade() {
                        let env = Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(
                            Box::new(move |actor, ctx| {
                                if state_for_fire.is_cancelled() {
                                    return;
                                }
                                callback(actor, ctx);
                                if !state_for_fire.is_cancelled()
                                    && !ctx.has_pending_quit()
                                    && !ctx.is_closed()
                                {
                                    let now = ctx.system().clock().now();
                                    let next_opt = match deadline.checked_add(period) {
                                        Some(n) if n > now => Some(n),
                                        _ => now.checked_add(period),
                                    };
                                    if let Some(next) = next_opt {
                                        Self::arm_next_interval_tick(
                                            ctx,
                                            next,
                                            period,
                                            false,
                                            state_for_fire,
                                            callback,
                                        );
                                    }
                                }
                            }),
                        )));
                        let _ = strong.push_system_envelope(env);
                    }
                }),
            )
        };
        if tick.is_cancelled() {
            // Stopped clock rejected the tick: mark repeating handle cancelled
            // so `Scheduled::is_cancelled()` accurately reports `true` (`ACT3-B14`).
            cancel_state.cancel();
        }
        cancel_state.set_current_tick(tick);
    }

    #[inline]
    fn has_pending_quit(&self) -> bool {
        self.has_pending_quit.get()
    }

    #[inline(always)]
    pub(crate) fn touch_activity(&self) {
        if self.idle_active.get() {
            self.touch_activity_slow();
        }
    }

    #[cold]
    fn touch_activity_slow(&self) {
        let now = self.system().clock().now();
        if let Some(cold) = self.cold.borrow_mut().as_mut()
            && let Some(state) = cold.idle_state.as_mut()
        {
            state.last_activity = now;
        }
    }

    /// Cancels any active idle timeout and all repeating intervals owned by this
    /// actor (invoked during exit step 2).
    pub(crate) fn cleanup_timers(&self) {
        self.clear_idle_timeout();
        let states = self
            .cold
            .borrow_mut()
            .as_mut()
            .and_then(|cold| cold.intervals.take());
        if let Some(states) = states {
            for weak in states {
                if let Some(state) = weak.upgrade() {
                    let _ = catch_unwind(AssertUnwindSafe(move || state.cancel()));
                }
            }
        }
    }

    // ── Internal ActorTask Metadata & Stash Helpers ──────────────────────────

    #[inline]
    pub(crate) fn set_current_meta(
        &self,
        sender: Option<ActorAddr>,
        broadcaster: Option<ActorAddr>,
        priority: Priority,
    ) {
        self.current_sender.set(sender);
        self.current_broadcaster.set(broadcaster);
        self.current_priority.set(priority);
    }

    #[inline]
    pub(crate) fn set_current_broadcast(&self, arc: Arc<A::Protocol>) {
        *self.current_broadcast.borrow_mut() = Some(arc);
        self.has_current_broadcast.set(true);
    }

    #[inline]
    pub(crate) fn clear_current_meta(&self) {
        self.flush_unstashed_staging();
        self.current_sender.set(None);
        self.current_broadcaster.set(None);
        self.current_priority.set(Priority::Normal);
        if self.has_current_broadcast.get() {
            self.has_current_broadcast.set(false);
            let dropped = self.current_broadcast.borrow_mut().take();
            if let Some(arc) = dropped
                && catch_unwind(AssertUnwindSafe(move || drop(arc))).is_err()
            {
                log::error!(
                    "actor {} broadcast payload panicked inside Drop (protocol={})",
                    self.self_addr(),
                    A::Protocol::WIRE_NAME,
                );
            }
        }
    }

    /// Commits any same-turn unstashed messages from `staging_{high,normal}`
    /// onto the front of `stashed_{high,normal}` at turn boundaries so
    /// intervening `Priority::High` or control hooks in a subsequent turn
    /// cannot cause cross-turn `Normal` unstashed ordering reversals (`R2-BUG-11`).
    #[inline]
    pub(crate) fn flush_unstashed_staging(&self) {
        if !self.has_unstashed.get() {
            return;
        }
        let mut slot = self.unstashed_front.borrow_mut();
        if let Some(front) = slot.as_mut() {
            front.flush_staging_high();
            front.flush_staging_normal();
        }
    }

    #[inline]
    pub(crate) fn current_priority(&self) -> Priority {
        self.current_priority.get()
    }

    #[inline]
    pub(crate) fn current_broadcast_arc(&self) -> Option<Arc<A::Protocol>> {
        if !self.has_current_broadcast.get() {
            return None;
        }
        self.current_broadcast.borrow().as_ref().map(Arc::clone)
    }

    #[inline]
    pub(crate) fn self_header_weak(
        &self,
    ) -> Option<crate::runtime::control_block::LocalWeakHeader> {
        self.binding.as_ref().map(|b| b.self_weak.weak_header())
    }

    #[inline]
    pub(crate) fn has_unstashed(&self) -> bool {
        self.has_unstashed.get()
    }

    pub(crate) fn push_unstashed_one(&self, env: Envelope<A::Protocol>) {
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.get_or_insert_with(|| Box::new(UnstashedFront::new()));
        front.push_stashed_back(env);
        self.has_unstashed.set(true);
    }

    /// Appends a FIFO sequence of unstashed envelopes onto the stashed replay
    /// lane (strictly ahead of `prefetched_normal`, `stream_batches`, and
    /// un-popped external mailbox arrivals of the same priority, while preserving
    /// strict FIFO order across repeated `unstash_one` and `unstash_all` calls).
    pub(crate) fn push_unstashed_drain<I>(&self, iter: I)
    where
        I: IntoIterator<Item = Envelope<A::Protocol>>,
    {
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.get_or_insert_with(|| Box::new(UnstashedFront::new()));
        let mut pushed_any = false;
        for env in iter {
            front.push_stashed_back(env);
            pushed_any = true;
        }
        if pushed_any {
            self.has_unstashed.set(true);
        }
    }

    /// Prepends leftover pre-fetched external-normal envelopes directly from a
    /// stack [`StackBatch`](crate::mailbox::StackBatch) onto the front of
    /// `prefetched_normal` in FIFO order without allocating an intermediate
    /// `Vec` (`R4-PERF-04`).
    pub(crate) fn prepend_prefetched_normal_from_batch<const N: usize>(
        &self,
        batch: &mut crate::mailbox::StackBatch<Envelope<A::Protocol>, N>,
        holds_slots: bool,
    ) {
        if batch.is_empty() {
            return;
        }
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.get_or_insert_with(|| Box::new(UnstashedFront::new()));
        while let Some(env) = batch.pop_back() {
            let has_slot = holds_slots && env.counts_toward_capacity();
            front.prefetched_normal.push_front((env, has_slot));
        }
        self.has_unstashed.set(true);
    }

    /// Appends leftover pre-fetched external-normal envelopes onto
    /// `prefetched_normal` when `run_sync_batch` yields or exits (ordered
    /// strictly after `stashed_normal` and ahead of `stream_batches` / un-popped
    /// external mailbox arrivals).
    #[allow(dead_code)]
    pub(crate) fn push_unstashed_normal_back<I>(&self, iter: I)
    where
        I: IntoIterator<Item = Envelope<A::Protocol>>,
    {
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.get_or_insert_with(|| Box::new(UnstashedFront::new()));
        let mut pushed_any = false;
        for env in iter {
            front.prefetched_normal.push_back((env, false));
            pushed_any = true;
        }
        if pushed_any {
            self.has_unstashed.set(true);
        }
    }

    /// Enqueues a cancellable `consume_stream` batch isolated from `Stash<P>`.
    pub(crate) fn push_stream_batch(&self, batch: StreamBatch<A::Protocol>) {
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.get_or_insert_with(|| Box::new(UnstashedFront::new()));
        front.push_stream_batch(batch);
        if !front.is_empty() {
            self.has_unstashed.set(true);
        }
    }

    #[inline]
    pub(crate) fn pop_unstashed_high(&self) -> Option<Envelope<A::Protocol>> {
        if !self.has_unstashed.get() {
            return None;
        }
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.as_mut()?;
        front.flush_staging_high();
        let env = front.stashed_high.pop_front()?;
        if front.is_empty() {
            self.has_unstashed.set(false);
        }
        Some(env)
    }

    #[inline]
    pub(crate) fn pop_unstashed_normal_with_slot(&self) -> Option<(Envelope<A::Protocol>, bool)> {
        if !self.has_unstashed.get() {
            return None;
        }
        let mut slot = self.unstashed_front.borrow_mut();
        let front = slot.as_mut()?;
        front.flush_staging_normal();
        let entry = front
            .stashed_normal
            .pop_front()
            .map(|e| (e, false))
            .or_else(|| front.prefetched_normal.pop_front())
            .or_else(|| front.pop_stream_next().map(|e| (e, false)));
        if front.is_empty() {
            self.has_unstashed.set(false);
        }
        entry
    }

    pub(crate) fn drain_unstashed_on_close(&self, self_addr: ActorAddr) -> usize {
        if !self.has_unstashed.get() {
            return 0;
        }
        self.has_unstashed.set(false);
        let front = self.unstashed_front.borrow_mut().take();
        if let Some(mut front) = front {
            front.drain_on_close(self_addr, A::Protocol::WIRE_NAME)
        } else {
            0
        }
    }

    /// Takes the pending quit reason if `quit()` was called.
    #[doc(hidden)]
    #[inline]
    pub fn __take_quit_reason(&self) -> Option<ExitReason> {
        if !self.has_pending_quit.get() {
            return None;
        }
        self.has_pending_quit.set(false);
        self.pending_quit.borrow_mut().take()
    }
}

impl<A: Actor> Drop for Context<A> {
    fn drop(&mut self) {
        // Initialization views hand back `idle_state`, `idle_generation`,
        // `unstashed_front`, `node_monitors`, and `intervals` to the main
        // `Context<A>` if dropped before `adopt_init_transfer` runs; if the
        // view outlived initialization (e.g., stored inside `A` or a detached
        // task), clean up its local resources directly here (`ACT-B5`).
        if let Some(transfer) = self.init_transfer.take() {
            let mut guard = transfer.lock().unwrap_or_else(|p| p.into_inner());
            if !guard.adopted {
                guard.idle_generation = guard.idle_generation.max(self.idle_generation.get());
                if let Some(mut cold) = self.cold.borrow_mut().take() {
                    guard.idle_state = cold.idle_state.take();
                    guard.node_monitors = cold.node_monitors.take();
                    guard.intervals = cold.intervals.take();
                }
                guard.unstashed_front = self.unstashed_front.borrow_mut().take();
                return;
            }
            drop(guard);
        }
        self.cleanup_timers();
        self.cleanup_node_monitors();
        let addr = self.binding.as_ref().map_or(ActorAddr::INVALID, |b| b.addr);
        let _ = self.drain_unstashed_on_close(addr);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::task::{Context as TaskContext, Poll, Wake, Waker};

    use super::LocalRequesterCell;
    use crate::error::RequestError;
    use crate::id::{ActorAddr, ActorId, NodeId};
    use crate::mailbox::{Priority, ResponseEnvelope};
    use crate::request::pending::{QuotaClass, SystemPendingQuota};

    struct CountWaker(std::sync::atomic::AtomicUsize);
    impl Wake for CountWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[test]
    fn local_requester_cell_concurrent_alloc_poll_deliver_cancel_miri_safe() {
        let local_node = NodeId::new(1);
        let peer_node = NodeId::new(2);
        let rogue_node = NodeId::new(3);
        let quota = Arc::new(SystemPendingQuota::new(64));
        let cell = Arc::new(LocalRequesterCell::new(local_node, 32, Arc::clone(&quota)));

        // Single-thread allocate, poll Pending, spoofed peer rejected, real peer completes.
        let id = cell
            .allocate(QuotaClass::User, Some(peer_node), None)
            .expect("allocate");
        let waker_counter = Arc::new(CountWaker(std::sync::atomic::AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&waker_counter));
        let mut cx = TaskContext::from_waker(&waker);
        assert!(matches!(cell.poll_slot(id, &mut cx), Poll::Pending));

        // Spoofed peer response must be ignored without waking.
        cell.deliver_response(ResponseEnvelope::new(
            id,
            Some(ActorAddr::new(rogue_node, ActorId::new(10))),
            Priority::Normal,
            Ok(Box::new(99u32)),
        ));
        assert_eq!(
            waker_counter.0.load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        // Concurrent producer thread delivers the genuine peer response while main polls.
        let cell_bg = Arc::clone(&cell);
        let h = std::thread::spawn(move || {
            cell_bg.deliver_response(ResponseEnvelope::new(
                id,
                Some(ActorAddr::new(peer_node, ActorId::new(10))),
                Priority::Normal,
                Ok(Box::new(42u32)),
            ));
        });
        h.join().unwrap();
        assert_eq!(
            waker_counter.0.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        match cell.poll_slot(id, &mut cx) {
            Poll::Ready(Ok(boxed)) => {
                assert_eq!(*boxed.downcast::<u32>().unwrap(), 42);
            }
            other => panic!("expected Ready(Ok(42)), got {other:?}"),
        }

        // Concurrent allocate + cancel + cancel_all_pending across threads.
        let ids: Vec<_> = (0..8)
            .map(|_| cell.allocate(QuotaClass::User, None, None).unwrap())
            .collect();
        let c1 = Arc::clone(&cell);
        let first_half = ids[..4].to_vec();
        let t1 = std::thread::spawn(move || {
            for mid in first_half {
                c1.deliver_response(ResponseEnvelope::new(
                    mid,
                    None,
                    Priority::Normal,
                    Err(RequestError::Timeout),
                ));
            }
        });
        for &mid in &ids[4..6] {
            cell.cancel(mid);
        }
        t1.join().unwrap();
        cell.cancel_all_pending();
        assert_eq!(quota.active_user(), 0);
    }

    #[test]
    fn act_b6_pop_unstashed_normal_prefers_prefetched_over_stream_batches() {
        use super::{Context, StreamBatch, StreamBatchMode};
        use crate::actor::Actor;
        use crate::actor::stream_consumer::StreamBridge;
        use crate::id::{CodecId, ProtocolId, ProtocolVersion};
        use crate::mailbox::{Envelope, EnvelopeBody, MessageOrigin, Priority};
        use crate::protocol::{Payload, Protocol};

        fn assert_send<T: Send>() {}

        #[derive(Clone, Debug, PartialEq, Eq)]
        enum TestProto {
            Val(u32),
        }
        impl Protocol for TestProto {
            const PROTOCOL_ID: ProtocolId = ProtocolId::new(0xAC7B_6001);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(1);
            const WIRE_NAME: &'static str = "test.act_b6";
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(
                payload: Payload<Self>,
                _reply: Option<crate::request::promise::RawReplyRoute>,
            ) -> Self::BlockingMessage {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(a) => (*a).clone(),
                }
            }
        }
        struct DummyActor;
        impl Actor for DummyActor {
            type Protocol = TestProto;
        }

        // Verify `Context<A>` stays auto-`Send` without manual `unsafe impl Send` (`ACT3-B15`).
        assert_send::<Context<DummyActor>>();

        let ctx = Context::<DummyActor>::__new_test_context();

        // 1. Push a stream batch (lowest priority within normal unstashed front).
        let mut stream_items = std::collections::VecDeque::new();
        stream_items.push_back(TestProto::Val(300));
        ctx.push_stream_batch(StreamBatch {
            bridge: StreamBridge::dummy_for_test(),
            items: stream_items,
            mode: StreamBatchMode::Keepalive(None),
        });

        // 2. Push a prefetched normal envelope (must rank strictly ahead of stream_batches).
        ctx.push_unstashed_normal_back([Envelope::one_way(
            None,
            Priority::Normal,
            MessageOrigin::Direct,
            Payload::Owned(TestProto::Val(200)),
        )]);

        // 3. Stage a stashed normal envelope (highest priority within normal front).
        ctx.push_unstashed_drain([Envelope::one_way(
            None,
            Priority::Normal,
            MessageOrigin::Direct,
            Payload::Owned(TestProto::Val(100)),
        )]);
        ctx.flush_unstashed_staging();

        let mut popped = Vec::new();
        while let Some((env, _holds_slot)) = ctx.pop_unstashed_normal_with_slot() {
            if let EnvelopeBody::Message(Payload::Owned(TestProto::Val(v))) = env.body {
                popped.push(v);
            }
        }
        assert_eq!(popped, vec![100, 200, 300]);
    }
}
