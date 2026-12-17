//! Deterministic virtual [`MockClock`] for zero-sleep timer and timeout tests.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::runtime::clock::{Clock, Scheduled, TimerAction, TimerSlot};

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
pub struct MockClock {
    state: Mutex<MockClockState>,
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
                        state.heap.pop();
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
        let (jump, target) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while let Some(top) = state.heap.peek() {
                if top.0.slot.is_cancelled() {
                    state.heap.pop();
                } else {
                    break;
                }
            }
            let next_dl = state.heap.peek()?.0.deadline;
            let jump = next_dl.saturating_duration_since(state.current);
            if next_dl > state.current {
                state.current = next_dl;
            }
            (jump, state.current)
        };
        let _ = self.advance_to(target);
        Some(jump)
    }

    /// Returns the number of live (non-cancelled) timers currently scheduled.
    pub fn pending_timers(&self) -> usize {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.heap.retain(|e| !e.0.slot.is_cancelled());
        state.heap.len()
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
        let slot = TimerSlot::new(action);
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
