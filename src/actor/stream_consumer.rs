//! Demand-driven bounded stream consumer ([`Context::consume_stream`] and
//! [`StreamSubscription`]), directly inspired by CAF 1.2.0 `consume_on`.
//!
//! Uses a wait-free bounded [`crate::lockfree::SpscRing`] (`SpscRing::channel`)
//! between a lightweight stream puller task and the consuming actor:
//! - The puller task never polls more than `batch_credits` items ahead of what
//!   the actor has actually processed (`O(batch_credits)` peak memory).
//! - At most ONE coalesced drain trigger envelope enters the actor's mailbox at
//!   a time, so even a 1,000,000-element fast `Stream` feeding a slow async
//!   actor with `mailbox_capacity = 1` never overflows the mailbox or starves
//!   ordinary messages.
//! - Supports `AllSync`, `Mixed`, and `AllAsync` actors seamlessly, and
//!   automatically cancels + detaches when [`StreamSubscription::cancel`] is
//!   called, when the actor exits, or when per-actor graceful shutdown begins.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use futures_core::Stream;
use tokio::sync::Notify;

use crate::actor::context::{ActorAction, StreamBatch, StreamBatchMode};
use crate::actor::{Actor, ActorRef, Context, WeakActorRef};
use crate::lockfree::{SpscConsumer, SpscRing};
use crate::mailbox::Envelope;
use crate::protocol::Protocol;
use crate::runtime::DetachedHandle;
use crate::runtime::control_block::{AttachmentId, LocalWeakHeader};

type StreamOnDoneFn<P> = Box<dyn FnOnce() -> Option<P> + Send + 'static>;

/// Upper bound on a single puller burst before flushing into `SpscRing` so
/// large `batch_credits` (e.g. 1,024+) neither double peak memory in `staging`
/// nor delay first-item delivery to the consuming actor.
const MAX_PULL_BURST: usize = 64;

trait StreamControl: Send + Sync {
    fn cancel(&self);
    fn is_cancelled(&self) -> bool;
}

/// Unified single-`Arc` bridge shared between the puller task, the actor's
/// `StreamBatch`, the termination hook, and [`StreamSubscription`] (`ACT3-P1`).
pub(crate) struct StreamBridge<P: Protocol> {
    batch_credits: usize,
    in_flight: AtomicUsize,
    drain_scheduled: AtomicBool,
    stream_eof: AtomicBool,
    cancelled: AtomicBool,
    producer_wake: Notify,
    rx: Mutex<Option<SpscConsumer<P>>>,
    recycled_buf: Mutex<Vec<P>>,
    task_handle: Mutex<Option<DetachedHandle>>,
    term_attachment: Mutex<Option<(LocalWeakHeader, AttachmentId)>>,
    on_done: Mutex<Option<StreamOnDoneFn<P>>>,
    /// Optional strong self-keepalive held on the bridge (not the puller stack)
    /// so `consume_stream_with_keepalive` keeps the actor alive across buffered
    /// `SpscRing` tail batches and `on_done` even after the puller hits EOF (`R2-BUG-04`).
    keepalive: Mutex<Option<ActorRef<P>>>,
}

impl<P: Protocol> StreamBridge<P> {
    #[cfg(test)]
    pub(crate) fn dummy_for_test() -> Arc<Self> {
        Arc::new(Self {
            batch_credits: 4,
            in_flight: AtomicUsize::new(0),
            drain_scheduled: AtomicBool::new(false),
            stream_eof: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            producer_wake: Notify::new(),
            rx: Mutex::new(None),
            recycled_buf: Mutex::new(Vec::new()),
            task_handle: Mutex::new(None),
            term_attachment: Mutex::new(None),
            on_done: Mutex::new(None),
            keepalive: Mutex::new(None),
        })
    }

    fn take_keepalive(&self) -> Option<ActorRef<P>> {
        self.keepalive
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    fn release_keepalive(&self) {
        // Drop strictly outside the mutex (`RefCountCore::dec_strong` may enqueue Unreachable).
        let keepalive = self.take_keepalive();
        drop(keepalive);
    }

    pub(crate) fn clear_rx(&self) {
        // Bind to locals so `SpscConsumer<P>` (and any buffered `P` items whose
        // `Drop` may call `sub.cancel()` or panic) always drop strictly OUTSIDE
        // the mutex (`ACT3-B4`) and inside `catch_unwind` (safe even when called
        // from `PullerPanicGuard::drop` during unwinding or `notify_terminated`).
        let dropped_rx = self.rx.lock().unwrap_or_else(|p| p.into_inner()).take();
        let dropped_buf =
            std::mem::take(&mut *self.recycled_buf.lock().unwrap_or_else(|p| p.into_inner()));
        if let Some(mut rx) = dropped_rx {
            while let Some(item) = rx.pop() {
                if catch_unwind(AssertUnwindSafe(move || {
                    drop(item);
                }))
                .is_err()
                {
                    log::error!(
                        "consume_stream buffered item panicked inside Drop for protocol {}",
                        P::WIRE_NAME
                    );
                }
            }
            if catch_unwind(AssertUnwindSafe(move || {
                drop(rx);
            }))
            .is_err()
            {
                log::error!(
                    "consume_stream SpscConsumer panicked inside Drop for protocol {}",
                    P::WIRE_NAME
                );
            }
        }
        drop(dropped_buf);
    }

    fn take_recycled_buf(&self) -> Vec<P> {
        std::mem::take(&mut *self.recycled_buf.lock().unwrap_or_else(|p| p.into_inner()))
    }

    pub(crate) fn return_recycled_buf(&self, mut buf: Vec<P>) {
        buf.clear();
        let cap_ceiling = self.batch_credits.saturating_mul(2).max(MAX_PULL_BURST);
        if !self.is_cancelled() && buf.capacity() > 0 && buf.capacity() <= cap_ceiling {
            let old = {
                let mut slot = self.recycled_buf.lock().unwrap_or_else(|p| p.into_inner());
                // Re-check `is_cancelled()` under the mutex so a concurrent
                // `cancel() -> clear_rx()` cannot leave a recycled buffer pinned.
                if !self.is_cancelled() && slot.capacity() < buf.capacity() {
                    Some(std::mem::replace(&mut *slot, buf))
                } else {
                    Some(buf)
                }
            };
            drop(old);
        }
    }

    fn pop_batch_deque(&self, max: usize) -> VecDeque<P> {
        let mut items = self.take_recycled_buf();
        items.clear();
        {
            let mut guard = self.rx.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(rx) = guard.as_mut() {
                rx.pop_bulk(&mut items, max);
            }
        }
        if items.is_empty() {
            self.return_recycled_buf(items);
            return VecDeque::new();
        }
        // `VecDeque::from(Vec)` transfers the existing buffer in O(1) with zero
        // allocation and zero element copies.
        VecDeque::from(items)
    }

    fn is_rx_empty(&self) -> bool {
        let guard = self.rx.lock().unwrap_or_else(|p| p.into_inner());
        guard.as_ref().is_none_or(SpscConsumer::is_empty)
    }

    pub(crate) fn release_credits(&self, consumed: usize) {
        if consumed > 0 {
            let prev = self.in_flight.fetch_sub(consumed, Ordering::AcqRel);
            debug_assert!(prev >= consumed, "consume_stream credit underflow");
            // Wake the puller task now that `consumed` credits have been freed.
            self.producer_wake.notify_one();
        }
    }

    pub(crate) fn cancel(&self) {
        if self.cancelled.swap(true, Ordering::SeqCst) {
            return;
        }
        // Extract every mutex-guarded value into a local BEFORE invoking
        // external code or running destructors (`ACT3-B4`). Perform all
        // framework-owned cleanup (detach hook, wake/abort puller, release
        // actor keepalive) BEFORE dropping user-owned `on_done` / buffered `P`
        // items inside `catch_unwind` so a panicking user `Drop` can neither
        // leak `keepalive` nor trigger a double-panic abort during unwinding.
        let att = self
            .term_attachment
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some((hdr, att_id)) = att {
            hdr.detach_on_terminate(att_id);
        }
        // Wake & abort the detached stream puller task.
        self.producer_wake.notify_waiters();
        let handle = self
            .task_handle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            handle.abort();
        }
        self.release_keepalive();
        let on_done = self
            .on_done
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(on_done) = on_done
            && catch_unwind(AssertUnwindSafe(move || {
                drop(on_done);
            }))
            .is_err()
        {
            log::error!(
                "consume_stream on_done closure panicked inside Drop for protocol {}",
                P::WIRE_NAME
            );
        }
        self.clear_rx();
    }

    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Completes natural stream EOF (returning an optional `(done_msg, keepalive)`
    /// pair) or releases `drain_scheduled` with a Dekker re-check to schedule
    /// the next drain batch (`ACT3-B4`, `ACT3-B5`, `ACT3-P1`).
    pub(crate) fn finish_or_rearm(
        self: &Arc<Self>,
        weak_actor: &WeakActorRef<P>,
        schedule_drain: fn(&WeakActorRef<P>, &Arc<Self>) -> bool,
    ) -> Option<(P, Option<ActorRef<P>>)> {
        if self.is_cancelled() {
            self.clear_rx();
            return None;
        }

        // Honor per-actor `SYSTEM_SHUTDOWN_BIT` (Phase A for user actors, Phase B
        // for hidden actors) so ready infinite streams never stall graceful
        // `ActorSystem::shutdown()` (`ACT3-B5`).
        if weak_actor.has_actor_shutdown_bit() {
            self.cancel();
            return None;
        }

        if self.stream_eof.load(Ordering::Acquire) && self.is_rx_empty() {
            // Stream completed and all buffered items have been processed: deliver `on_done`!
            let done_fn = self
                .on_done
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            // Detach termination hook strictly outside the lock (`ACT3-B4`).
            let att = self
                .term_attachment
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            if let Some((hdr, att_id)) = att {
                hdr.detach_on_terminate(att_id);
            }
            // Release completed puller `DetachedHandle` on natural EOF so storing
            // `StreamSubscription` does not pin finished task metadata (`ACT-B3`).
            let task_handle = self
                .task_handle
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            drop(task_handle);
            self.clear_rx();
            let keepalive = self.take_keepalive();
            if let Some(f) = done_fn {
                match catch_unwind(AssertUnwindSafe(f)) {
                    Ok(Some(done_msg)) => {
                        if self.is_cancelled() {
                            drop(keepalive);
                            if catch_unwind(AssertUnwindSafe(move || {
                                drop(done_msg);
                            }))
                            .is_err()
                            {
                                log::error!(
                                    "consume_stream cancelled on_done item panicked inside Drop for protocol {}",
                                    P::WIRE_NAME
                                );
                            }
                            return None;
                        }
                        return Some((done_msg, keepalive));
                    }
                    Ok(None) => {
                        drop(keepalive);
                        return None;
                    }
                    Err(_) => {
                        log::error!(
                            "consume_stream on_done callback panicked for protocol {}",
                            P::WIRE_NAME
                        );
                        drop(keepalive);
                        return None;
                    }
                }
            }
            drop(keepalive);
            return None;
        }

        // Release `drain_scheduled` and Dekker re-check whether the producer pushed
        // new items or set `stream_eof` while we were draining!
        // `store(Release) + fence(SeqCst)` preserves the full C++20/ARM64/Miri/Loom
        // Dekker pair against the producer's `fence(SeqCst) + load(SeqCst)` while
        // avoiding a redundant `STLR` before `DMB` (`ACT3-P1`).
        self.drain_scheduled.store(false, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        if !self.is_rx_empty() || self.stream_eof.load(Ordering::SeqCst) {
            let _ = schedule_drain(weak_actor, self);
        }
        None
    }
}

impl<P: Protocol> StreamControl for StreamBridge<P> {
    fn cancel(&self) {
        StreamBridge::cancel(self);
    }

    fn is_cancelled(&self) -> bool {
        StreamBridge::is_cancelled(self)
    }
}

/// Handle returned by [`Context::consume_stream`].
///
/// Calling [`Self::cancel`] immediately stops pulling from the underlying
/// `Stream`, aborts the puller task, drops unconsumed buffered items, and
/// detaches the actor termination hook (zero residue on long-lived actors).
/// Dropping a `StreamSubscription` does **not** cancel the stream; the stream
/// continues until completion, explicit [`Self::cancel`], or actor exit.
///
/// # Example
///
/// ```rust
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::pin::Pin;
/// use std::sync::{Arc, Mutex};
/// use std::task::{Context as TaskContext, Poll};
/// use std::time::Duration;
/// use futures_core::Stream;
/// use raf::prelude::*;
///
/// struct RangeStream { cur: u32, end: u32 }
/// impl Stream for RangeStream {
///     type Item = u32;
///     fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<u32>> {
///         if self.cur < self.end {
///             let v = self.cur;
///             self.cur += 1;
///             Poll::Ready(Some(v))
///         } else {
///             Poll::Ready(None)
///         }
///     }
/// }
///
/// #[derive(Clone, Debug)]
/// struct Start;
/// #[derive(Clone, Debug)]
/// struct GetSum;
///
/// #[derive(Protocol, Clone, Debug)]
/// #[protocol(name = "doc.stream.sum")]
/// enum SumProto {
///     Start(Start),
///     Item(u32),
///     Done,
///     #[request(reply = (u32, bool))]
///     GetSum(GetSum),
/// }
///
/// struct Summer { sum: u32, done: bool }
/// impl Actor for Summer { type Protocol = SumProto; }
/// impl SumProtoHandler for Summer {
///     fn handle_start(&mut self, ctx: &mut Context<Self>, _: Start) {
///         let _sub = ctx.consume_stream(
///             RangeStream { cur: 1, end: 6 },
///             4,
///             SumProto::Item,
///             || Some(SumProto::Done),
///         );
///     }
///     fn handle_item(&mut self, _ctx: &mut Context<Self>, v: u32) { self.sum += v; }
///     fn handle_done(&mut self, _ctx: &mut Context<Self>) { self.done = true; }
///     fn handle_get_sum(&mut self, _ctx: &mut Context<Self>, _: GetSum) -> (u32, bool) {
///         (self.sum, self.done)
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// sys.block_on(async {
///     let actor = sys.spawn_ready(Summer { sum: 0, done: false }).await.unwrap();
///     let client = sys.async_client();
///     client.mail(Start).send(&actor).unwrap();
///     loop {
///         let (sum, done) = client
///             .mail(GetSum)
///             .request(&actor, Duration::from_secs(5))
///             .await
///             .unwrap();
///         if done {
///             assert_eq!(sum, 15);
///             break;
///         }
///         tokio::task::yield_now().await;
///     }
/// });
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct StreamSubscription {
    control: Option<Arc<dyn StreamControl>>,
}

impl StreamSubscription {
    fn cancelled() -> Self {
        Self { control: None }
    }

    /// Cancels stream consumption immediately (idempotent).
    #[inline]
    pub fn cancel(&self) {
        if let Some(control) = &self.control {
            control.cancel();
        }
    }

    /// Returns `true` if [`Self::cancel`] was called or the consuming actor has
    /// exited.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.control
            .as_ref()
            .is_none_or(|control| control.is_cancelled())
    }
}

impl std::fmt::Debug for StreamSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamSubscription")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

fn schedule_drain_if_needed<A: Actor>(
    weak_actor: &WeakActorRef<A::Protocol>,
    bridge: &Arc<StreamBridge<A::Protocol>>,
) -> bool {
    if bridge.is_cancelled() {
        return false;
    }
    if weak_actor.has_actor_shutdown_bit() {
        bridge.cancel();
        return false;
    }
    // Fast read-only check before the `SeqCst` RMW: avoids cross-core write
    // contention when a drain action is already scheduled (`ACT-P1`). The
    // caller issues a `SeqCst` fence/store before calling here so this load
    // pairs with `finish_or_rearm`'s `drain_scheduled.store(false, Release) + fence(SeqCst)`.
    if bridge.drain_scheduled.load(Ordering::SeqCst) {
        return true;
    }
    if bridge
        .drain_scheduled
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return true;
    }

    let Some(strong) = weak_actor.upgrade() else {
        bridge.cancel();
        return false;
    };

    let weak_for_action = weak_actor.clone();
    let bridge_for_action = Arc::clone(bridge);
    let env = Envelope::<A::Protocol>::action(Box::new(ActorAction::<A>(Box::new(
        move |_actor, ctx| {
            run_drain_batch(ctx, weak_for_action, bridge_for_action);
        },
    ))));

    if strong.push_system_envelope(env).is_err() {
        bridge.cancel();
        return false;
    }
    true
}

fn run_drain_batch<A: Actor>(
    ctx: &mut Context<A>,
    weak_actor: WeakActorRef<A::Protocol>,
    bridge: Arc<StreamBridge<A::Protocol>>,
) {
    if bridge.is_cancelled() {
        bridge.clear_rx();
        return;
    }
    if weak_actor.has_actor_shutdown_bit() {
        bridge.cancel();
        return;
    }

    let items = bridge.pop_batch_deque(bridge.batch_credits);
    if !items.is_empty() {
        // Queue the popped batch inside `Context::stream_batches` directly with
        // inline credit replenishment and buffer recycling (`ACT3-P1`), honoring
        // mid-batch `sub.cancel()` (CAF #2395 parity), `batch_limit`,
        // `Priority::High`, and native AFIT async handlers!
        let half_batch = (bridge.batch_credits / 2).max(1);
        ctx.push_stream_batch(StreamBatch {
            bridge,
            items,
            mode: StreamBatchMode::Active {
                weak_actor,
                dispatched: 0,
                released: 0,
                half_batch,
                schedule_drain: schedule_drain_if_needed::<A>,
            },
        });
        return;
    }

    // Ring was empty: check for EOF completion or reset `drain_scheduled`
    // with Dekker re-check to prevent missed producer wakeups.
    if let Some((done_msg, keepalive)) =
        bridge.finish_or_rearm(&weak_actor, schedule_drain_if_needed::<A>)
    {
        let mut items = VecDeque::with_capacity(1);
        items.push_back(done_msg);
        ctx.push_stream_batch(StreamBatch {
            bridge,
            items,
            mode: StreamBatchMode::Keepalive(keepalive),
        });
    }
}

pub(crate) fn start_stream_consumer<A, S, T, MapItem, OnDone>(
    ctx: &Context<A>,
    stream: S,
    batch_credits: usize,
    keep_actor_alive: bool,
    mut map_item: MapItem,
    on_done: OnDone,
) -> StreamSubscription
where
    A: Actor,
    S: Stream<Item = T> + Send + 'static,
    T: Send + 'static,
    MapItem: FnMut(T) -> A::Protocol + Send + 'static,
    OnDone: FnOnce() -> Option<A::Protocol> + Send + 'static,
{
    // If the actor's mailbox is already closed (e.g. called from `on_exit`),
    // already stamped with per-actor `SYSTEM_SHUTDOWN_BIT` (`ACT3-B5`), or this
    // is a stale post-adoption `spawn_with` init context (`ACT3-B6`), return an
    // immediately cancelled subscription without polling `stream`, pinning a
    // strong self-ref, or spawning a puller task (`ACT-B3` / `ACT-B4`).
    if ctx.is_closed_or_adopted() {
        return StreamSubscription::cancelled();
    }
    let self_hdr = ctx.self_header_weak();
    if self_hdr
        .as_ref()
        .is_some_and(|hdr| hdr.is_closed() || hdr.has_actor_shutdown_bit())
    {
        return StreamSubscription::cancelled();
    }

    let credits = batch_credits.max(1);
    let (mut tx, rx) = SpscRing::<A::Protocol>::channel(credits);

    let strong_keepalive = keep_actor_alive.then(|| ctx.self_ref());
    let bridge = Arc::new(StreamBridge::<A::Protocol> {
        batch_credits: credits,
        in_flight: AtomicUsize::new(0),
        drain_scheduled: AtomicBool::new(false),
        stream_eof: AtomicBool::new(false),
        cancelled: AtomicBool::new(false),
        producer_wake: Notify::new(),
        rx: Mutex::new(Some(rx)),
        recycled_buf: Mutex::new(Vec::new()),
        task_handle: Mutex::new(None),
        term_attachment: Mutex::new(None),
        on_done: Mutex::new(Some(Box::new(on_done))),
        keepalive: Mutex::new(strong_keepalive),
    });

    // Wire automatic cancellation on actor exit (with revocable AttachmentId!).
    let weak_actor = ctx.self_weak();
    if let Some(hdr) = self_hdr {
        let bridge_term = Arc::clone(&bridge);
        let att_id = hdr.attach_on_terminate(move |_reason| {
            bridge_term.cancel();
        });
        if !att_id.is_none() {
            let detach_now = {
                let mut slot = bridge
                    .term_attachment
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if bridge.is_cancelled() {
                    Some((hdr, att_id))
                } else {
                    *slot = Some((hdr, att_id));
                    None
                }
            };
            if let Some((hdr, att_id)) = detach_now {
                hdr.detach_on_terminate(att_id);
                return StreamSubscription::cancelled();
            }
        } else {
            // Actor already terminated concurrently!
            bridge.cancel();
            return StreamSubscription::cancelled();
        }
    }

    // Construct `PullerPanicGuard` STRICTLY OUTSIDE `async move` and call
    // `guard.disarm()` inside so Rust captures the ENTIRE guard by move (never
    // a disjoint field capture): even if `spawn_detached` drops the unpolled
    // future synchronously (registry closed) or the task is aborted before its
    // first poll, `bridge.cancel()` always executes (`ACT3-B3`).
    struct PullerPanicGuard<P: Protocol> {
        bridge: Arc<StreamBridge<P>>,
        completed_cleanly: bool,
    }
    impl<P: Protocol> PullerPanicGuard<P> {
        #[inline]
        fn disarm(&mut self) {
            self.completed_cleanly = true;
        }
    }
    impl<P: Protocol> Drop for PullerPanicGuard<P> {
        fn drop(&mut self) {
            if !self.completed_cleanly {
                self.bridge.cancel();
            }
        }
    }

    let mut guard = PullerPanicGuard {
        bridge: Arc::clone(&bridge),
        completed_cleanly: false,
    };
    let bridge_task = Arc::clone(&bridge);
    let weak_task = weak_actor.clone();
    let detached = ctx.system().spawn_detached(async move {
        enum BurstOutcome {
            Items,
            Eof,
            Cancelled,
        }

        let mut stream = pin!(stream);
        let mut staging: Vec<A::Protocol> = Vec::new();
        loop {
            if bridge_task.is_cancelled() {
                guard.disarm();
                break;
            }
            if weak_task.has_actor_shutdown_bit() {
                bridge_task.cancel();
                guard.disarm();
                break;
            }

            // Demand-driven gate: NEVER poll `stream` when `in_flight >= batch_credits`!
            let mut cur_in_flight = bridge_task.in_flight.load(Ordering::Acquire);
            while cur_in_flight >= bridge_task.batch_credits {
                if bridge_task.is_cancelled() {
                    guard.disarm();
                    return;
                }
                if weak_task.has_actor_shutdown_bit() {
                    bridge_task.cancel();
                    guard.disarm();
                    return;
                }
                let notified = bridge_task.producer_wake.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if bridge_task.is_cancelled() {
                    guard.disarm();
                    return;
                }
                if weak_task.has_actor_shutdown_bit() {
                    bridge_task.cancel();
                    guard.disarm();
                    return;
                }
                cur_in_flight = bridge_task.in_flight.load(Ordering::Acquire);
                if cur_in_flight < bridge_task.batch_credits {
                    break;
                }
                notified.await;
                cur_in_flight = bridge_task.in_flight.load(Ordering::Acquire);
            }

            if bridge_task.is_cancelled() {
                guard.disarm();
                break;
            }
            if weak_task.has_actor_shutdown_bit() {
                bridge_task.cancel();
                guard.disarm();
                break;
            }

            // Pull a ready burst of up to `budget` items (capped at `MAX_PULL_BURST`
            // so large `batch_credits` pipeline smoothly without doubling peak
            // memory), yielding immediately with zero extra latency if `stream`
            // returns `Pending` after 1+ items, and always keeping `producer_wake`
            // registered whenever returning `Poll::Pending` (`ACT-B3` / `ACT-P1`).
            let budget = (bridge_task.batch_credits - cur_in_flight).min(MAX_PULL_BURST);
            staging.clear();
            let outcome = {
                let notified = bridge_task.producer_wake.notified();
                tokio::pin!(notified);
                poll_fn(|cx| {
                    if bridge_task.is_cancelled() || weak_task.has_actor_shutdown_bit() {
                        return Poll::Ready(BurstOutcome::Cancelled);
                    }
                    while staging.len() < budget {
                        if bridge_task.is_cancelled() || weak_task.has_actor_shutdown_bit() {
                            return Poll::Ready(BurstOutcome::Cancelled);
                        }
                        match stream.as_mut().poll_next(cx) {
                            Poll::Ready(Some(raw)) => {
                                staging.push(map_item(raw));
                            }
                            Poll::Ready(None) => {
                                return Poll::Ready(BurstOutcome::Eof);
                            }
                            Poll::Pending => {
                                if !staging.is_empty() {
                                    return Poll::Ready(BurstOutcome::Items);
                                }
                                // No items ready yet; ensure `notified` stays
                                // armed on `producer_wake` before returning `Pending`.
                                while notified.as_mut().poll(cx).is_ready() {
                                    if bridge_task.is_cancelled()
                                        || weak_task.has_actor_shutdown_bit()
                                    {
                                        return Poll::Ready(BurstOutcome::Cancelled);
                                    }
                                    notified.set(bridge_task.producer_wake.notified());
                                }
                                // Final check after registering on `producer_wake`:
                                // `Notify::notify_waiters()` locks `notify.waiters`,
                                // forming a happens-before edge with `poll(cx)` above.
                                if bridge_task.is_cancelled() || weak_task.has_actor_shutdown_bit()
                                {
                                    return Poll::Ready(BurstOutcome::Cancelled);
                                }
                                return Poll::Pending;
                            }
                        }
                    }
                    Poll::Ready(BurstOutcome::Items)
                })
                .await
            };

            match outcome {
                BurstOutcome::Cancelled => {
                    if weak_task.has_actor_shutdown_bit() {
                        bridge_task.cancel();
                    }
                    guard.disarm();
                    break;
                }
                BurstOutcome::Items => {
                    let n = staging.len();
                    // Reserve credits BEFORE publishing into `SpscRing` so an
                    // actor consuming immediately on another thread can never
                    // underflow `in_flight`.
                    bridge_task.in_flight.fetch_add(n, Ordering::AcqRel);
                    let pushed = tx.push_bulk(staging.drain(..));
                    if pushed < n {
                        bridge_task
                            .in_flight
                            .fetch_sub(n - pushed, Ordering::AcqRel);
                        bridge_task.cancel();
                        guard.disarm();
                        break;
                    }
                    std::sync::atomic::fence(Ordering::SeqCst);
                    if !schedule_drain_if_needed::<A>(&weak_task, &bridge_task) {
                        guard.disarm();
                        break;
                    }
                }
                BurstOutcome::Eof => {
                    let n = staging.len();
                    if n > 0 {
                        bridge_task.in_flight.fetch_add(n, Ordering::AcqRel);
                        let pushed = tx.push_bulk(staging.drain(..));
                        if pushed < n {
                            bridge_task
                                .in_flight
                                .fetch_sub(n - pushed, Ordering::AcqRel);
                            bridge_task.cancel();
                            guard.disarm();
                            break;
                        }
                    }
                    bridge_task.stream_eof.store(true, Ordering::SeqCst);
                    let _ = schedule_drain_if_needed::<A>(&weak_task, &bridge_task);
                    guard.disarm();
                    break;
                }
            }
        }
    });

    // Lock `task_handle` BEFORE checking `is_cancelled()` to eliminate the
    // TOCTOU race where a concurrent `cancel()` runs before `Some(detached)` is stored.
    let to_abort = {
        let mut slot = bridge.task_handle.lock().unwrap_or_else(|p| p.into_inner());
        if bridge.is_cancelled() {
            Some(detached)
        } else {
            *slot = Some(detached);
            None
        }
    };
    if let Some(d) = to_abort {
        d.abort();
    }

    StreamSubscription {
        control: Some(bridge),
    }
}

#[cfg(all(test, feature = "macros"))]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context as TaskContext, Poll};
    use std::time::{Duration, Instant};

    use futures_core::Stream;
    use raf_macros::Protocol;
    use tokio::sync::Notify;

    use super::StreamSubscription;
    use crate::actor::{Actor, Context};
    use crate::config::ActorSystemConfig;
    use crate::request::anon_mail;
    use crate::runtime::ActorSystem;

    /// Fast synchronous-ready test stream tracking peak items pulled ahead of
    /// what the actor has actually processed!
    struct FastCountStream {
        next: usize,
        total: usize,
        pulled: Arc<AtomicUsize>,
        consumed: Arc<AtomicUsize>,
        max_lead: Arc<AtomicUsize>,
    }

    impl Stream for FastCountStream {
        type Item = usize;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut TaskContext<'_>,
        ) -> Poll<Option<Self::Item>> {
            if self.next >= self.total {
                return Poll::Ready(None);
            }
            let val = self.next;
            self.next += 1;
            let pulled = self.pulled.fetch_add(1, Ordering::SeqCst) + 1;
            let consumed = self.consumed.load(Ordering::Acquire);
            let lead = pulled.saturating_sub(consumed);
            self.max_lead.fetch_max(lead, Ordering::SeqCst);
            Poll::Ready(Some(val))
        }
    }

    #[derive(Debug)]
    struct StartFastStream {
        total: usize,
        batch_credits: usize,
        pulled: Arc<AtomicUsize>,
        max_lead: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct StreamItemMsg(usize);

    #[derive(Debug)]
    struct StreamFinished;

    #[derive(Debug)]
    struct CancelSub {
        ack: Arc<Notify>,
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.stream_consumer.proto", async)]
    enum StreamProto {
        Start(StartFastStream),
        Item(StreamItemMsg),
        Done(StreamFinished),
        Cancel(CancelSub),
    }

    struct SlowConsumerActor {
        delay_every_n: usize,
        consumed: Arc<AtomicUsize>,
        sum: Arc<AtomicUsize>,
        done: Arc<AtomicBool>,
        sub: Option<StreamSubscription>,
    }

    impl Actor for SlowConsumerActor {
        type Protocol = StreamProto;
    }

    impl StreamProtoHandler for SlowConsumerActor {
        async fn handle_start(&mut self, ctx: &mut Context<Self>, msg: StartFastStream) {
            let stream = FastCountStream {
                next: 0,
                total: msg.total,
                pulled: msg.pulled,
                consumed: Arc::clone(&self.consumed),
                max_lead: msg.max_lead,
            };
            let sub = ctx.consume_stream(
                stream,
                msg.batch_credits,
                |v| StreamProto::Item(StreamItemMsg(v)),
                || Some(StreamProto::Done(StreamFinished)),
            );
            self.sub = Some(sub);
        }

        async fn handle_item(&mut self, _ctx: &mut Context<Self>, msg: StreamItemMsg) {
            let c = self.consumed.fetch_add(1, Ordering::SeqCst) + 1;
            self.sum.fetch_add(msg.0, Ordering::Relaxed);
            if self.delay_every_n > 0 && c.is_multiple_of(self.delay_every_n) {
                tokio::task::yield_now().await;
            }
        }

        async fn handle_done(&mut self, _ctx: &mut Context<Self>, _msg: StreamFinished) {
            self.done.store(true, Ordering::Release);
        }

        async fn handle_cancel(&mut self, _ctx: &mut Context<Self>, msg: CancelSub) {
            if let Some(sub) = self.sub.take() {
                sub.cancel();
            }
            msg.ack.notify_one();
        }
    }

    #[tokio::test]
    async fn s44_consume_stream_enforces_strict_o_batch_credits_backpressure_on_tiny_mailbox() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let consumed = Arc::new(AtomicUsize::new(0));
        let sum = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let pulled = Arc::new(AtomicUsize::new(0));
        let max_lead = Arc::new(AtomicUsize::new(0));

        // Even with mailbox_capacity = 2, 50,000 items flow with ZERO drops and
        // strict `max_lead <= batch_credits`!
        let consumer = sys
            .spawner()
            .mailbox_capacity(2)
            .spawn_ready(SlowConsumerActor {
                delay_every_n: 32,
                consumed: Arc::clone(&consumed),
                sum: Arc::clone(&sum),
                done: Arc::clone(&done),
                sub: None,
            })
            .await
            .unwrap();

        const TOTAL: usize = 50_000;
        const CREDITS: usize = 16;
        anon_mail(StartFastStream {
            total: TOTAL,
            batch_credits: CREDITS,
            pulled: Arc::clone(&pulled),
            max_lead: Arc::clone(&max_lead),
        })
        .send(&consumer)
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        while !done.load(Ordering::Acquire) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(done.load(Ordering::Acquire), "on_done must fire after EOF");
        assert_eq!(consumed.load(Ordering::SeqCst), TOTAL);
        assert_eq!(pulled.load(Ordering::SeqCst), TOTAL);
        assert_eq!(sum.load(Ordering::Relaxed), TOTAL * (TOTAL - 1) / 2);
        assert!(
            max_lead.load(Ordering::SeqCst) <= CREDITS,
            "demand-driven puller must never pull more than batch_credits ({CREDITS}) ahead, saw {}",
            max_lead.load(Ordering::SeqCst)
        );

        drop(consumer);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s44_consume_stream_cancels_cleanly_on_subscription_cancel_and_actor_kill() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. Explicit `StreamSubscription::cancel()` stops an infinite stream immediately!
        let consumed1 = Arc::new(AtomicUsize::new(0));
        let done1 = Arc::new(AtomicBool::new(false));
        let pulled1 = Arc::new(AtomicUsize::new(0));
        let a1 = sys
            .spawn_ready(SlowConsumerActor {
                delay_every_n: 1,
                consumed: Arc::clone(&consumed1),
                sum: Arc::new(AtomicUsize::new(0)),
                done: Arc::clone(&done1),
                sub: None,
            })
            .await
            .unwrap();

        anon_mail(StartFastStream {
            total: usize::MAX,
            batch_credits: 8,
            pulled: Arc::clone(&pulled1),
            max_lead: Arc::new(AtomicUsize::new(0)),
        })
        .send(&a1)
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while consumed1.load(Ordering::SeqCst) < 16 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let cancel_ack = Arc::new(Notify::new());
        let wait_cancel = cancel_ack.notified();
        anon_mail(CancelSub {
            ack: Arc::clone(&cancel_ack),
        })
        .send(&a1)
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait_cancel)
            .await
            .expect("actor must process CancelSub deterministically");
        // Wait until the cancelled puller task has fully exited the DetachedRegistry.
        let deadline = Instant::now() + Duration::from_secs(2);
        while sys.active_detached_count() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(sys.active_detached_count(), 0);
        let pulled_after_cancel = pulled1.load(Ordering::SeqCst);
        tokio::task::yield_now().await;
        assert_eq!(
            pulled1.load(Ordering::SeqCst),
            pulled_after_cancel,
            "cancelled stream must stop pulling immediately"
        );
        assert!(
            !done1.load(Ordering::Acquire),
            "on_done must NOT run after cancel()"
        );

        // 2. Killing the actor automatically cancels & aborts the stream puller task!
        let pulled2 = Arc::new(AtomicUsize::new(0));
        let a2 = sys
            .spawn_ready(SlowConsumerActor {
                delay_every_n: 1,
                consumed: Arc::new(AtomicUsize::new(0)),
                sum: Arc::new(AtomicUsize::new(0)),
                done: Arc::new(AtomicBool::new(false)),
                sub: None,
            })
            .await
            .unwrap();
        anon_mail(StartFastStream {
            total: usize::MAX,
            batch_credits: 8,
            pulled: Arc::clone(&pulled2),
            max_lead: Arc::new(AtomicUsize::new(0)),
        })
        .send(&a2)
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while pulled2.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        a2.kill();
        let deadline = Instant::now() + Duration::from_secs(2);
        while sys.active_detached_count() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            sys.active_detached_count(),
            0,
            "actor exit must cancel and reap detached stream puller task"
        );

        drop(a1);
        drop(a2);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn act_b3_finish_or_rearm_clears_task_handle_on_natural_eof() {
        use std::sync::Mutex;

        use super::{StreamBridge, schedule_drain_if_needed};
        use crate::lockfree::SpscRing;
        use crate::runtime::DetachedHandle;

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let actor = sys
            .spawn_ready(SlowConsumerActor {
                delay_every_n: 0,
                consumed: Arc::new(AtomicUsize::new(0)),
                sum: Arc::new(AtomicUsize::new(0)),
                done: Arc::new(AtomicBool::new(false)),
                sub: None,
            })
            .await
            .unwrap();

        let (_tx, rx) = SpscRing::<StreamProto>::channel(4);
        let dummy_join = tokio::spawn(async {});
        let dummy_handle = DetachedHandle::new(dummy_join.abort_handle());
        let _ = dummy_join.await;

        let bridge = Arc::new(StreamBridge::<StreamProto> {
            batch_credits: 4,
            in_flight: AtomicUsize::new(0),
            drain_scheduled: AtomicBool::new(true),
            stream_eof: AtomicBool::new(true),
            cancelled: AtomicBool::new(false),
            producer_wake: Notify::new(),
            rx: Mutex::new(Some(rx)),
            recycled_buf: Mutex::new(Vec::new()),
            task_handle: Mutex::new(Some(dummy_handle)),
            term_attachment: Mutex::new(None),
            on_done: Mutex::new(None),
            keepalive: Mutex::new(None),
        });

        assert!(
            bridge.task_handle.lock().unwrap().is_some(),
            "precondition: task_handle must be present before EOF completion"
        );
        let _ = bridge.finish_or_rearm(
            &actor.downgrade(),
            schedule_drain_if_needed::<SlowConsumerActor>,
        );
        assert!(
            bridge.task_handle.lock().unwrap().is_none(),
            "finish_or_rearm must clear task_handle on natural EOF so retained subscriptions do not pin finished handles"
        );

        drop(actor);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn act3_b3_pre_poll_puller_drop_cancels_bridge_and_releases_keepalive() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let actor = sys
            .spawn_ready(SlowConsumerActor {
                delay_every_n: 0,
                consumed: Arc::new(AtomicUsize::new(0)),
                sum: Arc::new(AtomicUsize::new(0)),
                done: Arc::new(AtomicBool::new(false)),
                sub: None,
            })
            .await
            .unwrap();

        // Close DetachedRegistry BEFORE calling `start_stream_consumer`, while
        // the actor itself is STILL live (non-closed, no shutdown bit yet!).
        // `spawn_detached` drops the unpolled puller future synchronously.
        sys.detached_registry().close_and_abort_all();

        let weak = actor.downgrade();
        let ctx = Context::<SlowConsumerActor>::new_live(
            weak.local_weak_ref_for_test(),
            sys.internal_view(),
        );
        let stream_dropped = Arc::new(AtomicBool::new(false));
        struct PendingDropStream(Arc<AtomicBool>);
        impl Drop for PendingDropStream {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        impl Stream for PendingDropStream {
            type Item = usize;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<usize>> {
                Poll::Pending
            }
        }
        let sub = ctx.consume_stream_with_keepalive(
            PendingDropStream(Arc::clone(&stream_dropped)),
            4,
            |v| StreamProto::Item(StreamItemMsg(v)),
            || None,
        );
        assert!(
            sub.is_cancelled(),
            "pre-poll puller drop must run PullerPanicGuard and cancel StreamBridge"
        );
        assert!(
            stream_dropped.load(Ordering::SeqCst),
            "unpolled stream must be dropped cleanly"
        );

        // Dropping external `actor` must allow `Unreachable` GC (keepalive was NOT leaked!).
        drop(ctx);
        drop(actor);
        let deadline = Instant::now() + Duration::from_secs(2);
        while weak.upgrade().is_some() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            weak.upgrade().is_none(),
            "pre-poll dropped puller must NOT leak keepalive ActorRef"
        );
        drop(sub);
        sys.shutdown().await.unwrap();
    }
}
