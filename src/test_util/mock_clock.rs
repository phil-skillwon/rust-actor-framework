//! Deterministic virtual [`MockClock`] for zero-sleep timer and timeout tests.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::runtime::clock::{Clock, PaddedCancelledCounter, Scheduled, TimerAction, TimerSlot};

const COMPACT_MIN_HEAP_LEN: usize = 256;

fn maybe_compact_heap(
    heap: &mut BinaryHeap<Reverse<MockTimerEntry>>,
    cancelled_in_heap: &AtomicIsize,
) {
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

struct MockTimerEntry {
    deadline: Instant,
    seq: u64,
    slot: Arc<TimerSlot>,
}

impl PartialEq for MockTimerEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.seq == other.seq
    }
}

impl Eq for MockTimerEntry {}

impl PartialOrd for MockTimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MockTimerEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

struct MockClockState {
    current: Instant,
    next_seq: u64,
    heap: BinaryHeap<Reverse<MockTimerEntry>>,
}

/// Deterministic virtual [`Clock`] supporting manual time progression
/// (`advance`, `advance_to`, `advance_next`) without real sleeps or OS threads.
///
/// Works both standalone (unit tests without Tokio) and injected into
/// `ActorSystemConfig::clock` (automatically wired by [`crate::test_util::TestSystem`]).
///
/// # Example
///
/// ```
/// use std::sync::Arc;
/// use std::sync::atomic::{AtomicUsize, Ordering};
/// use std::time::Duration;
/// use raf::Clock;
/// use raf::test_util::MockClock;
///
/// let clock = MockClock::new();
/// let hits = Arc::new(AtomicUsize::new(0));
/// let hits_cb = Arc::clone(&hits);
/// let _sched = clock.schedule(
///     clock.now() + Duration::from_secs(10),
///     Box::new(move || {
///         hits_cb.fetch_add(1, Ordering::AcqRel);
///     }),
/// );
/// assert_eq!(clock.pending_timers(), 1);
/// assert_eq!(clock.advance_next(), Some(Duration::from_secs(10)));
/// assert_eq!(hits.load(Ordering::Acquire), 1);
/// assert_eq!(clock.pending_timers(), 0);
/// ```
pub struct MockClock {
    state: Mutex<MockClockState>,
    cancelled_in_heap: Arc<PaddedCancelledCounter>,
}

impl MockClock {
    /// Creates a new `MockClock` anchored at the current monotonic instant.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockClockState {
                current: Instant::now(),
                next_seq: 1,
                heap: BinaryHeap::new(),
            }),
            cancelled_in_heap: Arc::new(PaddedCancelledCounter::new(0)),
        })
    }

    /// Advances virtual time by `delta` and deterministically executes all due
    /// non-cancelled timer actions in `(deadline, insertion_seq)` order.
    ///
    /// Returns the number of timer actions executed.
    pub fn advance(&self, delta: Duration) -> usize {
        // Safe stride (~34,865 years) used when `current + delta` overflows
        // (e.g. `advance(Duration::MAX)` on an empty heap), ensuring virtual time
        // strictly advances past realistic non-timer deadlines without wedging
        // `current` at `Instant::MAX`.
        const OVERFLOW_ADVANCE_STRIDE: Duration = Duration::from_secs(1u64 << 40);

        let target = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match state.current.checked_add(delta) {
                Some(t) => t,
                None => {
                    let heap_max = state
                        .heap
                        .iter()
                        .filter(|e| !e.0.slot.is_cancelled())
                        .map(|e| e.0.deadline)
                        .max()
                        .map_or(state.current, |dl| dl.max(state.current));
                    let stride_target = state
                        .current
                        .checked_add(OVERFLOW_ADVANCE_STRIDE)
                        .or_else(|| state.current.checked_add(Duration::from_secs(86_400)))
                        .unwrap_or(state.current);
                    heap_max.max(stride_target)
                }
            }
        };
        self.advance_to(target)
    }

    /// Advances virtual time to `target` (never moves backwards) and executes
    /// every due non-cancelled timer action with `deadline <= target`.
    ///
    /// Returns the number of timer actions executed.
    pub fn advance_to(&self, target: Instant) -> usize {
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if target > state.current {
                state.current = target;
            }
        }
        self.trigger_due()
    }

    /// Fires all currently due non-cancelled timers (`deadline <= now`) without
    /// advancing the clock.
    pub fn trigger_due(&self) -> usize {
        let mut fired = 0usize;
        loop {
            let next_action = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let now = state.current;
                let mut found = None;
                while let Some(top) = state.heap.peek() {
                    if top.0.slot.is_cancelled() {
                        if let Some(Reverse(entry)) = state.heap.pop() {
                            entry.slot.mark_removed_from_heap();
                        }
                        continue;
                    }
                    if top.0.deadline <= now {
                        if let Some(Reverse(entry)) = state.heap.pop()
                            && let Some(action) = entry.slot.take_if_active()
                        {
                            found = Some(action);
                            break;
                        }
                    } else {
                        break;
                    }
                }
                found
            };

            let Some(action) = next_action else {
                break;
            };
            fired += 1;
            if let Err(payload) = catch_unwind(AssertUnwindSafe(action)) {
                let panic_err = crate::error::PanicError::from_panic_payload(&*payload);
                log::error!("MockClock timer action panicked: {panic_err}");
            }
        }
        fired
    }

    /// Jumps virtual time directly to the earliest pending non-cancelled timer
    /// deadline and fires all timers scheduled at or before that instant.
    ///
    /// Returns `Some(elapsed_jump)` if a timer existed, or `None` if no live
    /// timers are scheduled.
    pub fn advance_next(&self) -> Option<Duration> {
        let jump = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while let Some(top) = state.heap.peek() {
                if top.0.slot.is_cancelled() {
                    if let Some(Reverse(entry)) = state.heap.pop() {
                        entry.slot.mark_removed_from_heap();
                    }
                } else {
                    break;
                }
            }
            let next_dl = state.heap.peek()?.0.deadline;
            let jump = next_dl.saturating_duration_since(state.current);
            if next_dl > state.current {
                state.current = next_dl;
            }
            jump
        };
        let _ = self.trigger_due();
        Some(jump)
    }

    /// Returns the number of live (non-cancelled) timers currently scheduled
    /// in `O(1)` time without scanning the heap.
    pub fn pending_timers(&self) -> usize {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let cancelled = self.cancelled_in_heap.load(Ordering::Relaxed).max(0) as usize;
        state.heap.len().saturating_sub(cancelled)
    }

    /// Returns the raw number of entries currently stored in the timer heap
    /// (including not-yet-compacted cancelled entries; intended for tests).
    #[cfg(test)]
    pub(crate) fn raw_heap_len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .heap
            .len()
    }
}

impl Drop for MockClock {
    fn drop(&mut self) {
        let drained = std::mem::take(
            &mut self
                .state
                .get_mut()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .heap,
        );
        for Reverse(entry) in drained {
            entry.slot.mark_removed_from_heap();
            entry.slot.cancel();
        }
    }
}

impl Clock for MockClock {
    #[inline]
    fn now(&self) -> Instant {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current
    }

    fn schedule(&self, deadline: Instant, action: TimerAction) -> Scheduled {
        let slot = TimerSlot::new_tracked(action, Arc::clone(&self.cancelled_in_heap));
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let seq = state.next_seq;
        state.next_seq += 1;
        state.heap.push(Reverse(MockTimerEntry {
            deadline,
            seq,
            slot: Arc::clone(&slot),
        }));
        maybe_compact_heap(&mut state.heap, &self.cancelled_in_heap);
        Scheduled::from_slot(slot)
    }
}

impl fmt::Debug for MockClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockClock")
            .field("pending_timers", &self.pending_timers())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[test]
    fn tu_b3_mock_clock_compacts_cancelled_timers_o1_pending_and_drop_cleanup() {
        let clock = MockClock::new();
        let fired = Arc::new(AtomicUsize::new(0));
        let base = clock.now();

        // Schedule 2,000 timers and cancel 1,990 before advancing time.
        for i in 0..2_000u64 {
            let fired_cb = Arc::clone(&fired);
            let sched = clock.schedule(
                base + Duration::from_secs(100 + i),
                Box::new(move || {
                    fired_cb.fetch_add(1, Ordering::AcqRel);
                }),
            );
            if i < 1_990 {
                sched.cancel();
            }
        }

        // O(1) pending counter must report exact live count and heap must have compacted.
        assert_eq!(clock.pending_timers(), 10);
        assert!(
            clock.raw_heap_len() < 300,
            "expected cancelled entries to be lazily compacted, got raw_heap_len={}",
            clock.raw_heap_len()
        );

        // `advance_next()` must skip cancelled slots and fire all 10 live timers in order.
        let mut jumps = 0usize;
        while clock.advance_next().is_some() {
            jumps += 1;
        }
        assert_eq!(jumps, 10);
        assert_eq!(fired.load(Ordering::Acquire), 10);
        assert_eq!(clock.pending_timers(), 0);
        assert_eq!(clock.raw_heap_len(), 0);

        // Dropping MockClock with pending timers must cancel held Scheduled handles
        // and immediately release captured payloads.
        let captured = Arc::new(42u32);
        let held_sched = {
            let clock2 = MockClock::new();
            let c = Arc::clone(&captured);
            let s = clock2.schedule(
                clock2.now() + Duration::from_secs(60),
                Box::new(move || {
                    let _ = c;
                }),
            );
            assert_eq!(Arc::strong_count(&captured), 2);
            s
        };
        assert!(held_sched.is_cancelled());
        assert_eq!(Arc::strong_count(&captured), 1);
    }
}
