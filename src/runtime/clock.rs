//! System [`Clock`] abstraction, cancellable [`Scheduled`] handles, and the
//! default single-task Tokio `BinaryHeap` clock driver ([`TokioClock`]).

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::AbortHandle;

/// Boxed one-shot callback executed when a scheduled deadline fires.
pub type TimerAction = Box<dyn FnOnce() + Send + 'static>;

const SLOT_PENDING: u8 = 0;
const CANCELLED_BIT: u8 = 0b01;
const REMOVED_BIT: u8 = 0b10;
const SLOT_CANCELLED_IN_HEAP: u8 = CANCELLED_BIT;
const SLOT_REMOVED_CANCELLED: u8 = CANCELLED_BIT | REMOVED_BIT;

/// Shared cancellation and payload slot for a scheduled timer entry.
///
/// Storing `Option<TimerAction>` inside the same `Arc` as a single 2-bit atomic
/// state machine (`CANCELLED_BIT | REMOVED_BIT`) allows [`Scheduled::cancel`] to
/// immediately drop any captured strong references with a single atomic
/// `fetch_or` while keeping `cancelled_in_heap` 100% drift-free across lazy
/// pops, normal firing, and heap compaction.
/// Cache-line aligned cancellation counter preventing cross-shard false
/// sharing when multiple [`ShardedWheelClock`](crate::runtime::timing_wheel::ShardedWheelClock)
/// shards allocate their `Arc<PaddedCancelledCounter>` sequentially (`G17-PERF-02`).
#[repr(align(64))]
pub(crate) struct PaddedCancelledCounter(pub(crate) AtomicIsize);

impl PaddedCancelledCounter {
    #[inline]
    pub(crate) const fn new(val: isize) -> Self {
        Self(AtomicIsize::new(val))
    }
}

impl std::ops::Deref for PaddedCancelledCounter {
    type Target = AtomicIsize;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub(crate) struct TimerSlot {
    state: AtomicU8,
    action: Mutex<Option<TimerAction>>,
    cancelled_counter: Option<Arc<PaddedCancelledCounter>>,
}

impl TimerSlot {
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn new(action: TimerAction) -> Arc<Self> {
        crate::telemetry::clock_scheduled_inc();
        Arc::new(Self {
            state: AtomicU8::new(SLOT_PENDING),
            action: Mutex::new(Some(action)),
            cancelled_counter: None,
        })
    }

    #[inline]
    pub(crate) fn new_tracked(
        action: TimerAction,
        cancelled_counter: Arc<PaddedCancelledCounter>,
    ) -> Arc<Self> {
        crate::telemetry::clock_scheduled_inc();
        Arc::new(Self {
            state: AtomicU8::new(SLOT_PENDING),
            action: Mutex::new(Some(action)),
            cancelled_counter: Some(cancelled_counter),
        })
    }

    #[inline]
    pub(crate) fn cancelled_empty() -> Arc<Self> {
        Arc::new(Self {
            state: AtomicU8::new(SLOT_REMOVED_CANCELLED),
            action: Mutex::new(None),
            cancelled_counter: None,
        })
    }

    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        (self.state.load(Ordering::Acquire) & CANCELLED_BIT) != 0
    }

    #[inline]
    pub(crate) fn cancel(&self) {
        let prev = self.state.fetch_or(CANCELLED_BIT, Ordering::AcqRel);
        if prev == SLOT_PENDING {
            crate::telemetry::clock_scheduled_dec();
            if let Some(ref counter) = self.cancelled_counter {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
        let dropped = self
            .action
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        drop(dropped);
    }

    /// Called when the heap pops or discards a slot, decrementing
    /// `cancelled_counter` strictly once iff this slot was counted as
    /// `SLOT_CANCELLED_IN_HEAP`.
    #[inline]
    pub(crate) fn mark_removed_from_heap(&self) {
        let prev = self.state.fetch_or(REMOVED_BIT, Ordering::AcqRel);
        if prev == SLOT_PENDING {
            crate::telemetry::clock_scheduled_dec();
        } else if prev == SLOT_CANCELLED_IN_HEAP
            && let Some(ref counter) = self.cancelled_counter
        {
            counter.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn take_if_active(&self) -> Option<TimerAction> {
        let prev = self.state.fetch_or(REMOVED_BIT, Ordering::AcqRel);
        if prev == SLOT_CANCELLED_IN_HEAP {
            if let Some(ref counter) = self.cancelled_counter {
                counter.fetch_sub(1, Ordering::Relaxed);
            }
            return None;
        }
        if prev != SLOT_PENDING {
            return None;
        }
        crate::telemetry::clock_scheduled_dec();
        let action = self
            .action
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if (self.state.load(Ordering::Acquire) & CANCELLED_BIT) != 0 {
            drop(action);
            return None;
        }
        action
    }
}

impl Drop for TimerSlot {
    #[inline]
    fn drop(&mut self) {
        if *self.state.get_mut() == SLOT_PENDING {
            crate::telemetry::clock_scheduled_dec();
        }
    }
}

/// Shared cancellation state backing a repeating interval timer returned as a
/// [`Scheduled`] handle (e.g. `Context::run_interval` / `run_interval_weak`).
///
/// Calling [`Self::cancel`] atomically prevents future ticks AND immediately
/// cancels the currently armed clock timer (releasing any strong actor keepalive).
/// Dropping the [`Scheduled`] handle without calling `cancel()` leaves the
/// periodic timer running until explicitly cancelled or the owning actor exits.
pub(crate) struct RepeatingCancelState {
    cancelled: AtomicBool,
    current_tick: Mutex<Option<Scheduled>>,
}

impl RepeatingCancelState {
    #[inline]
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            cancelled: AtomicBool::new(false),
            current_tick: Mutex::new(None),
        })
    }

    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Replaces the currently armed tick handle, or immediately cancels `tick`
    /// if this repeating schedule has already been cancelled.
    pub(crate) fn set_current_tick(&self, tick: Scheduled) {
        if self.cancelled.load(Ordering::Acquire) {
            tick.cancel();
            return;
        }
        let (cancel_incoming, prev_tick) = {
            let mut slot = self
                .current_tick
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.cancelled.load(Ordering::Acquire) {
                (Some(tick), None)
            } else {
                (None, slot.replace(tick))
            }
        };
        drop(prev_tick);
        if let Some(incoming) = cancel_incoming {
            incoming.cancel();
        }
    }

    /// Cancels this repeating schedule and immediately cancels the currently
    /// armed clock tick outside the lock.
    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        let tick = self
            .current_tick
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(t) = tick {
            t.cancel();
        }
    }
}

#[derive(Clone)]
enum ScheduledInner {
    OneShot(Arc<TimerSlot>),
    Repeating(Arc<RepeatingCancelState>),
}

/// Opaque handle to a scheduled timer entry supporting immediate resource
/// release on cancellation and lock-free lazy heap pruning.
///
/// # Example
///
/// ```
/// use std::time::Duration;
/// use raf::{ActorSystem, ActorSystemConfig};
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let dl = sys.clock().now() + Duration::from_secs(60);
/// let scheduled = sys.clock().schedule(dl, Box::new(|| {}));
/// assert!(!scheduled.is_cancelled());
/// scheduled.cancel();
/// assert!(scheduled.is_cancelled());
/// sys.shutdown_blocking().unwrap();
/// ```
#[derive(Clone)]
pub struct Scheduled {
    inner: ScheduledInner,
}

impl fmt::Debug for Scheduled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scheduled")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl Scheduled {
    /// Creates a new `Scheduled` handle backed by a shared one-shot timer slot.
    #[inline]
    pub(crate) fn from_slot(slot: Arc<TimerSlot>) -> Self {
        Self {
            inner: ScheduledInner::OneShot(slot),
        }
    }

    /// Creates a new `Scheduled` handle backed by a repeating cancellation state.
    #[inline]
    pub(crate) fn from_repeating(state: Arc<RepeatingCancelState>) -> Self {
        Self {
            inner: ScheduledInner::Repeating(state),
        }
    }

    /// Creates an already-cancelled no-op handle (e.g. when the clock is stopped).
    #[inline]
    pub(crate) fn cancelled() -> Self {
        Self {
            inner: ScheduledInner::OneShot(TimerSlot::cancelled_empty()),
        }
    }

    /// Cancels the scheduled timer action and immediately releases any
    /// captured resources (including strong actor keepalives and payloads).
    ///
    /// Cancellation is idempotent. If a one-shot timer has already fired,
    /// calling `cancel()` is a no-op.
    #[inline]
    pub fn cancel(&self) {
        match &self.inner {
            ScheduledInner::OneShot(slot) => slot.cancel(),
            ScheduledInner::Repeating(state) => state.cancel(),
        }
    }

    /// Returns `true` if [`Scheduled::cancel`] has been called on this handle.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        match &self.inner {
            ScheduledInner::OneShot(slot) => slot.is_cancelled(),
            ScheduledInner::Repeating(state) => state.is_cancelled(),
        }
    }
}

/// System clock abstraction driving delayed messages, request timeouts, and
/// `Context::run_delayed`.
///
/// # Example
///
/// ```
/// use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
/// use std::time::Duration;
/// use raf::{ActorSystem, ActorSystemConfig};
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let fired = Arc::new(AtomicBool::new(false));
/// let fired_cb = Arc::clone(&fired);
/// let dl = sys.clock().now() + Duration::from_millis(5);
/// let _handle = sys.clock().schedule(dl, Box::new(move || {
///     fired_cb.store(true, Ordering::Release);
/// }));
/// sys.block_on(async {
///     while !fired.load(Ordering::Acquire) {
///         tokio::time::sleep(Duration::from_millis(2)).await;
///     }
/// });
/// sys.shutdown_blocking().unwrap();
/// ```
pub trait Clock: Send + Sync + fmt::Debug + 'static {
    /// Returns the current monotonic instant according to this clock.
    fn now(&self) -> Instant;

    /// Schedules `action` to execute at or after `deadline`.
    fn schedule(&self, deadline: Instant, action: TimerAction) -> Scheduled;
}

// ── Default Single-Task Tokio BinaryHeap Clock ───────────────────────────────

struct TimerEntry {
    deadline: Instant,
    seq: u64,
    slot: Arc<TimerSlot>,
}

impl PartialEq for TimerEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.seq == other.seq
    }
}

impl Eq for TimerEntry {}

impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TimerEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

struct TokioClockInner {
    heap: Mutex<BinaryHeap<Reverse<TimerEntry>>>,
    next_seq: AtomicU64,
    cancelled_in_heap: Arc<PaddedCancelledCounter>,
    wakeup: Notify,
    stopped: AtomicBool,
}

const COMPACT_MIN_HEAP_LEN: usize = 256;

fn maybe_compact_heap(heap: &mut BinaryHeap<Reverse<TimerEntry>>, cancelled_in_heap: &AtomicIsize) {
    let len = heap.len();
    let cancelled = cancelled_in_heap.load(Ordering::Relaxed);
    if len >= COMPACT_MIN_HEAP_LEN && cancelled > 0 && (cancelled as usize).saturating_mul(2) >= len
    {
        heap.retain(|entry| {
            if entry.0.slot.is_cancelled() {
                entry.0.slot.mark_removed_from_heap();
                false
            } else {
                true
            }
        });
    }
}

/// Default production [`Clock`] backed by a single Tokio driver task and a
/// min-heap (`BinaryHeap`) with lazy cancellation pruning.
///
/// Consumes zero dedicated OS threads.
pub struct TokioClock {
    inner: Arc<TokioClockInner>,
    driver_abort: Mutex<Option<AbortHandle>>,
}

impl TokioClock {
    /// Starts the single clock driver task on `handle`.
    pub fn start(handle: &Handle) -> Arc<Self> {
        let inner = Arc::new(TokioClockInner {
            heap: Mutex::new(BinaryHeap::new()),
            next_seq: AtomicU64::new(1),
            cancelled_in_heap: Arc::new(PaddedCancelledCounter::new(0)),
            wakeup: Notify::new(),
            stopped: AtomicBool::new(false),
        });
        let driver_inner = Arc::clone(&inner);
        let join_handle = handle.spawn(run_clock_driver(driver_inner));
        Arc::new(Self {
            inner,
            driver_abort: Mutex::new(Some(join_handle.abort_handle())),
        })
    }

    /// Stops the clock driver and discards any pending unexecuted actions
    /// (called during `ActorSystem::shutdown`), explicitly cancelling each
    /// drained slot so held `Scheduled` handles cannot retain `TimerAction`s.
    pub fn stop(&self) {
        self.inner.stopped.store(true, Ordering::SeqCst);
        let drained: Vec<Reverse<TimerEntry>> = {
            let mut heap = self
                .inner
                .heap
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            heap.drain().collect()
        };
        for Reverse(entry) in drained {
            entry.slot.mark_removed_from_heap();
            entry.slot.cancel();
        }
        self.inner.wakeup.notify_one();
        if let Some(abort) = self
            .driver_abort
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            abort.abort();
        }
    }

    /// Returns the number of entries currently stored in the timer heap
    /// (including not-yet-pruned cancelled entries; intended for tests).
    #[cfg(test)]
    pub(crate) fn raw_heap_len(&self) -> usize {
        self.inner
            .heap
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

impl Clock for TokioClock {
    #[inline]
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn schedule(&self, deadline: Instant, action: TimerAction) -> Scheduled {
        if self.inner.stopped.load(Ordering::Acquire) {
            return Scheduled::cancelled();
        }

        let slot = TimerSlot::new_tracked(action, Arc::clone(&self.inner.cancelled_in_heap));
        let seq = self.inner.next_seq.fetch_add(1, Ordering::Relaxed);
        let entry = TimerEntry {
            deadline,
            seq,
            slot: Arc::clone(&slot),
        };

        let should_wake = {
            let mut heap = self
                .inner
                .heap
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.inner.stopped.load(Ordering::Acquire) {
                drop(heap);
                slot.mark_removed_from_heap();
                slot.cancel();
                return Scheduled::cancelled();
            }
            // Lazily prune cancelled entries at the top and periodically compact
            // cancelled timers buried behind a long-lived earlier deadline (CAF cleanup).
            while let Some(top) = heap.peek() {
                if top.0.slot.is_cancelled() {
                    if let Some(Reverse(popped)) = heap.pop() {
                        popped.slot.mark_removed_from_heap();
                    }
                } else {
                    break;
                }
            }
            maybe_compact_heap(&mut heap, &self.inner.cancelled_in_heap);
            let is_earlier = heap.peek().is_none_or(|top| deadline < top.0.deadline);
            heap.push(Reverse(entry));
            is_earlier
        };

        if should_wake {
            self.inner.wakeup.notify_one();
        }
        Scheduled::from_slot(slot)
    }
}

impl fmt::Debug for TokioClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokioClock")
            .field("stopped", &self.inner.stopped.load(Ordering::Relaxed))
            .finish()
    }
}

impl Drop for TokioClock {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn run_clock_driver(inner: Arc<TokioClockInner>) {
    let mut due_slots: Vec<Arc<TimerSlot>> = Vec::new();
    let mut consecutive_active_spins: u32 = 0;

    while !inner.stopped.load(Ordering::Acquire) {
        due_slots.clear();
        let next_deadline: Option<Instant> = {
            let mut heap = inner
                .heap
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let now = Instant::now();
            while let Some(top) = heap.peek() {
                if top.0.slot.is_cancelled() {
                    if let Some(Reverse(popped)) = heap.pop() {
                        popped.slot.mark_removed_from_heap();
                    }
                    continue;
                }
                if top.0.deadline <= now {
                    if let Some(Reverse(entry)) = heap.pop() {
                        due_slots.push(entry.slot);
                    }
                } else {
                    break;
                }
            }
            maybe_compact_heap(&mut heap, &inner.cancelled_in_heap);
            heap.peek().map(|top| top.0.deadline)
        };

        // Call `take_if_active()` and run/drop due actions strictly OUTSIDE
        // `inner.heap` so neither callbacks nor cancelled `TimerAction::drop`
        // racing with `Scheduled::cancel()` can self-deadlock on `heap` (`RT-B6`).
        let mut ran_any = false;
        for slot in due_slots.drain(..) {
            if inner.stopped.load(Ordering::Acquire) {
                slot.mark_removed_from_heap();
                slot.cancel();
                continue;
            }
            if let Some(action) = slot.take_if_active() {
                ran_any = true;
                if let Err(payload) = catch_unwind(AssertUnwindSafe(action)) {
                    let panic_err = crate::error::PanicError::from_panic_payload(&*payload);
                    log::error!("system clock timer action panicked: {panic_err}");
                }
            }
        }

        if inner.stopped.load(Ordering::Acquire) {
            break;
        }

        if ran_any {
            consecutive_active_spins += 1;
            if consecutive_active_spins >= 16 {
                consecutive_active_spins = 0;
                tokio::task::yield_now().await;
            }
            // Re-scan immediately in case callbacks scheduled zero-delay timers
            // or wall-clock time advanced while running callbacks (`RT-B5`).
            continue;
        }
        consecutive_active_spins = 0;

        match next_deadline {
            Some(dl) => {
                let now = Instant::now();
                if dl <= now {
                    continue;
                }
                let sleep_dur = dl.saturating_duration_since(now);
                tokio::select! {
                    biased;
                    _ = inner.wakeup.notified() => {}
                    _ = tokio::time::sleep(sleep_dur) => {}
                }
            }
            None => {
                inner.wakeup.notified().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn tokio_clock_fires_in_deadline_order_and_respects_cancellation() {
        let clock = TokioClock::start(&Handle::current());
        let order = Arc::new(Mutex::new(Vec::<u32>::new()));
        let fired = Arc::new(AtomicUsize::new(0));
        let now = clock.now();

        // Schedule later deadline first, earlier deadline second, and a cancelled one in between.
        let o1 = Arc::clone(&order);
        let f1 = Arc::clone(&fired);
        clock.schedule(
            now + Duration::from_millis(45),
            Box::new(move || {
                o1.lock().unwrap().push(2);
                f1.fetch_add(1, Ordering::SeqCst);
            }),
        );

        let o_cancel = Arc::clone(&order);
        let cancelled_handle = clock.schedule(
            now + Duration::from_millis(15),
            Box::new(move || {
                o_cancel.lock().unwrap().push(999);
            }),
        );
        cancelled_handle.cancel();
        assert!(cancelled_handle.is_cancelled());

        let o2 = Arc::clone(&order);
        let f2 = Arc::clone(&fired);
        clock.schedule(
            now + Duration::from_millis(10),
            Box::new(move || {
                o2.lock().unwrap().push(1);
                f2.fetch_add(1, Ordering::SeqCst);
            }),
        );

        // Wait until both non-cancelled timers fire
        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while fired.load(Ordering::SeqCst) < 2 && Instant::now() < wait_deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
        assert_eq!(clock.raw_heap_len(), 0);
        clock.stop();
    }

    #[tokio::test]
    async fn tokio_clock_compacts_cancelled_timers_buried_behind_long_lived_head() {
        let clock = TokioClock::start(&Handle::current());
        let now = clock.now();

        // Active long-lived head timer at +10s keeps later cancelled timers buried.
        let _head = clock.schedule(now + Duration::from_secs(10), Box::new(|| {}));

        // Schedule and immediately cancel 1,000 timers at +30s (simulating high-QPS RPC timeouts).
        for _ in 0..1_000 {
            let h = clock.schedule(now + Duration::from_secs(30), Box::new(|| {}));
            h.cancel();
        }
        // One more schedule ensures heap never grows unboundedly beyond `COMPACT_MIN_HEAP_LEN`.
        let _tail = clock.schedule(now + Duration::from_secs(60), Box::new(|| {}));

        assert!(
            clock.raw_heap_len() < COMPACT_MIN_HEAP_LEN,
            "cancelled timers buried behind active head must stay bounded below {} (got {})",
            COMPACT_MIN_HEAP_LEN,
            clock.raw_heap_len()
        );
        clock.stop();
    }

    #[test]
    fn cancelled_counter_transient_negative_never_panics_maybe_compact_heap() {
        let mut heap = BinaryHeap::new();
        let cancelled = Arc::new(PaddedCancelledCounter::new(-1));
        let now = Instant::now();
        let mut slots = Vec::with_capacity(COMPACT_MIN_HEAP_LEN);
        for i in 0..COMPACT_MIN_HEAP_LEN {
            let slot = TimerSlot::new_tracked(Box::new(|| {}), Arc::clone(&cancelled));
            slots.push(Arc::clone(&slot));
            heap.push(Reverse(TimerEntry {
                deadline: now + Duration::from_secs(10 + i as u64),
                seq: i as u64,
                slot,
            }));
        }
        // Must NOT panic with overflow when `cancelled_in_heap` transiently reads -1!
        maybe_compact_heap(&mut heap, &cancelled);
        assert_eq!(heap.len(), COMPACT_MIN_HEAP_LEN);

        // Reset counter to 0, cancel all slots, and verify compaction empties heap cleanly.
        cancelled.store(0, Ordering::Release);
        for s in &slots {
            s.cancel();
        }
        maybe_compact_heap(&mut heap, &cancelled);
        assert!(heap.is_empty());
        assert_eq!(cancelled.load(Ordering::Acquire), 0);
    }

    #[test]
    fn rt_b5_tokio_clock_zero_delay_reschedule_yields_cooperatively() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let clock = TokioClock::start(&Handle::current());
            let sibling_ran_at_iter = Arc::new(AtomicUsize::new(usize::MAX));
            let ticks = Arc::new(AtomicUsize::new(0));
            let done_notify = Arc::new(Notify::new());

            fn schedule_next(
                clock: Arc<TokioClock>,
                ticks: Arc<AtomicUsize>,
                done_notify: Arc<Notify>,
            ) {
                let c2 = Arc::clone(&clock);
                let t2 = Arc::clone(&ticks);
                let dn = Arc::clone(&done_notify);
                let _ = clock.schedule(
                    clock.now(),
                    Box::new(move || {
                        let n = t2.fetch_add(1, Ordering::SeqCst) + 1;
                        if n < 48 {
                            schedule_next(c2, t2, dn);
                        } else {
                            dn.notify_one();
                        }
                    }),
                );
            }

            let sibling_ticks = Arc::clone(&ticks);
            let sibling_rec = Arc::clone(&sibling_ran_at_iter);
            let sibling = tokio::spawn(async move {
                sibling_rec.store(sibling_ticks.load(Ordering::SeqCst), Ordering::SeqCst);
            });

            schedule_next(
                Arc::clone(&clock),
                Arc::clone(&ticks),
                Arc::clone(&done_notify),
            );

            sibling.await.unwrap();
            done_notify.notified().await;
            assert_eq!(ticks.load(Ordering::SeqCst), 48);
            assert!(
                sibling_ran_at_iter.load(Ordering::SeqCst) < 48,
                "RT-B5: TokioClock must yield cooperatively on tight zero-delay reschedules (sibling ran at iter {})",
                sibling_ran_at_iter.load(Ordering::SeqCst)
            );

            // Also verify `RepeatingCancelState::set_current_tick` drops replaced
            // ticks cleanly outside the mutex and cancels newly arriving ticks
            // after `cancel()`.
            let rep = RepeatingCancelState::new();
            let t1 = clock.schedule(clock.now() + Duration::from_secs(30), Box::new(|| {}));
            let t2 = clock.schedule(clock.now() + Duration::from_secs(30), Box::new(|| {}));
            rep.set_current_tick(t1);
            rep.set_current_tick(t2.clone());
            rep.cancel();
            assert!(t2.is_cancelled());
            let t3 = clock.schedule(clock.now() + Duration::from_secs(30), Box::new(|| {}));
            rep.set_current_tick(t3.clone());
            assert!(t3.is_cancelled());

            clock.stop();
        });
    }

    #[test]
    fn rt_b6_tokio_clock_stopped_race_and_due_cancel_drop_action_outside_heap_lock() {
        struct ReentrantDrop {
            clock: Arc<TokioClock>,
            dropped: Arc<AtomicBool>,
        }
        impl Drop for ReentrantDrop {
            fn drop(&mut self) {
                // Re-entering `clock.schedule` and `clock.stop` acquires
                // `clock.inner.heap`; before `RT-B6`, dropping `TimerAction`
                // while `heap` was held deadlocked permanently.
                let _ = self
                    .clock
                    .schedule(self.clock.now() + Duration::from_secs(1), Box::new(|| {}));
                self.clock.stop();
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let clock = TokioClock::start(rt.handle());

        // Part 1: Deterministic reproducer for `TokioClock::schedule` observing
        // `stopped == true` AFTER locking `inner.heap`.
        let dropped = Arc::new(AtomicBool::new(false));
        let heap_guard = clock.inner.heap.lock().unwrap_or_else(|p| p.into_inner());
        let c_sched = Arc::clone(&clock);
        let d_sched = Arc::clone(&dropped);
        let handle = std::thread::spawn(move || {
            let guard = ReentrantDrop {
                clock: Arc::clone(&c_sched),
                dropped: d_sched,
            };
            c_sched.schedule(
                c_sched.now() + Duration::from_secs(10),
                Box::new(move || {
                    let _keep = guard;
                }),
            )
        });
        // Wait until `schedule()` passed the initial `stopped` fast check and
        // incremented `next_seq` right before blocking on `heap.lock()`.
        while clock.inner.next_seq.load(Ordering::Acquire) < 2 {
            std::thread::yield_now();
        }
        clock.inner.stopped.store(true, Ordering::SeqCst);
        drop(heap_guard);

        let sched = handle.join().expect("schedule must not deadlock");
        assert!(sched.is_cancelled());
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(clock.raw_heap_len(), 0);
        clock.stop();

        // Part 2: Concurrent due-fire vs `Scheduled::cancel()` stress with a
        // `TimerAction::drop` that re-enters `clock.schedule(...)`.
        struct RescheduleOnDrop {
            clock: Arc<TokioClock>,
        }
        impl Drop for RescheduleOnDrop {
            fn drop(&mut self) {
                let h = self
                    .clock
                    .schedule(self.clock.now() + Duration::from_secs(60), Box::new(|| {}));
                h.cancel();
            }
        }

        let clock2 = TokioClock::start(rt.handle());
        for _ in 0..200 {
            let guard = RescheduleOnDrop {
                clock: Arc::clone(&clock2),
            };
            let h = clock2.schedule(
                clock2.now(),
                Box::new(move || {
                    let _keep = guard;
                }),
            );
            h.cancel();
        }
        clock2.stop();
    }
}
