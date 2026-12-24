//! Unified safe wakeup slot supporting both event-based Tokio actor tasks and
//! dedicated OS-thread `BlockingActor` / `ScopedActor` waiters.

#[cfg(loom)]
mod parker_sync {
    pub(crate) use loom::sync::atomic::{AtomicU8, Ordering};
    pub(crate) use loom::sync::{Condvar, Mutex};
}

#[cfg(not(loom))]
mod parker_sync {
    pub(crate) use std::sync::atomic::{AtomicU8, Ordering};
    pub(crate) use std::sync::{Condvar, Mutex};
}

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use crate::mailbox::queue_backend::{SingleConsumerWaker, SingleNotified};

const PARKER_EMPTY: u8 = 0;
const PARKER_NOTIFIED: u8 = 1;
const PARKER_PARKED: u8 = 2;

/// Blocking OS-thread parker backed by a 3-state lock-free atomic state machine
/// (`EMPTY` / `NOTIFIED` / `PARKED`) with a slow-path `Mutex<()> + Condvar`.
///
/// - `wake()` never locks the mutex unless the consumer is actually `PARKED`.
/// - `wait()` / `wait_until()` consume an existing `NOTIFIED` permit lock-free.
/// - Immune to lost wakeups and safe against unrelated `thread::unpark` calls.
#[derive(Debug)]
pub struct BlockingParker {
    state: parker_sync::AtomicU8,
    mu: parker_sync::Mutex<()>,
    cvar: parker_sync::Condvar,
}

impl BlockingParker {
    #[cfg(not(loom))]
    #[inline]
    pub const fn new() -> Self {
        Self {
            state: parker_sync::AtomicU8::new(PARKER_EMPTY),
            mu: parker_sync::Mutex::new(()),
            cvar: parker_sync::Condvar::new(),
        }
    }

    #[cfg(loom)]
    #[inline]
    pub fn new() -> Self {
        Self {
            state: parker_sync::AtomicU8::new(PARKER_EMPTY),
            mu: parker_sync::Mutex::new(()),
            cvar: parker_sync::Condvar::new(),
        }
    }

    /// Publishes a wake permit and wakes a parked consumer thread if present.
    ///
    /// Executes an unconditional `SeqCst` swap to preserve full Dekker ordering
    /// against `wait()` and `clear_permit()`, and touches `self.mu` / `self.cvar`
    /// strictly when the prior state was `PARKER_PARKED`.
    #[inline]
    pub fn wake(&self) {
        if self
            .state
            .swap(PARKER_NOTIFIED, parker_sync::Ordering::SeqCst)
            == PARKER_PARKED
        {
            // Synchronize with `wait()` releasing `self.mu` inside `cvar.wait`,
            // then drop the lock BEFORE `notify_one()` to avoid waking the
            // consumer directly into a held mutex lock convoy.
            {
                let _guard = self
                    .mu
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            self.cvar.notify_one();
        }
    }

    /// Clears a stale `PARKER_NOTIFIED` permit strictly BEFORE a Dekker idle
    /// check (`try_park_or_unreachable_after_drain`) so prior fast responses do
    /// not trigger a wasted double-park cycle.
    ///
    /// Must only be invoked by the single owning consumer thread while active.
    #[inline]
    pub fn clear_permit(&self) {
        if self.state.load(parker_sync::Ordering::Relaxed) == PARKER_NOTIFIED {
            let _ = self.state.compare_exchange(
                PARKER_NOTIFIED,
                PARKER_EMPTY,
                parker_sync::Ordering::SeqCst,
                parker_sync::Ordering::Relaxed,
            );
        }
    }

    #[allow(dead_code)]
    pub fn wait(&self) {
        if self
            .state
            .compare_exchange(
                PARKER_NOTIFIED,
                PARKER_EMPTY,
                parker_sync::Ordering::SeqCst,
                parker_sync::Ordering::Acquire,
            )
            .is_ok()
        {
            return;
        }

        let mut guard = self
            .mu
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if self
                .state
                .compare_exchange(
                    PARKER_NOTIFIED,
                    PARKER_EMPTY,
                    parker_sync::Ordering::SeqCst,
                    parker_sync::Ordering::Acquire,
                )
                .is_ok()
            {
                return;
            }
            match self.state.compare_exchange(
                PARKER_EMPTY,
                PARKER_PARKED,
                parker_sync::Ordering::SeqCst,
                parker_sync::Ordering::Acquire,
            ) {
                Ok(_) | Err(PARKER_PARKED) => {}
                Err(PARKER_NOTIFIED) => continue,
                Err(_) => unreachable!("invalid BlockingParker state"),
            }
            guard = self
                .cvar
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// Waits until woken or `deadline` elapses. Returns `true` if woken, `false`
    /// if the deadline expired without a wake signal.
    #[cfg(loom)]
    #[allow(dead_code)]
    pub fn wait_until(&self, _deadline: Instant) -> bool {
        self.wait();
        true
    }

    #[cfg(loom)]
    #[allow(dead_code)]
    pub fn wait_timeout(&self, _timeout: Duration) -> bool {
        self.wait();
        true
    }

    /// Waits until woken or `deadline` elapses. Returns `true` if woken, `false`
    /// if the deadline expired without a wake signal.
    #[cfg(not(loom))]
    #[allow(dead_code)]
    pub fn wait_until(&self, deadline: Instant) -> bool {
        if self
            .state
            .compare_exchange(
                PARKER_NOTIFIED,
                PARKER_EMPTY,
                parker_sync::Ordering::SeqCst,
                parker_sync::Ordering::Acquire,
            )
            .is_ok()
        {
            return true;
        }

        let mut guard = self
            .mu
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if self
                .state
                .compare_exchange(
                    PARKER_NOTIFIED,
                    PARKER_EMPTY,
                    parker_sync::Ordering::SeqCst,
                    parker_sync::Ordering::Acquire,
                )
                .is_ok()
            {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return self.state.swap(PARKER_EMPTY, parker_sync::Ordering::SeqCst)
                    == PARKER_NOTIFIED;
            }
            match self.state.compare_exchange(
                PARKER_EMPTY,
                PARKER_PARKED,
                parker_sync::Ordering::SeqCst,
                parker_sync::Ordering::Acquire,
            ) {
                Ok(_) | Err(PARKER_PARKED) => {}
                Err(PARKER_NOTIFIED) => continue,
                Err(_) => unreachable!("invalid BlockingParker state"),
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next_guard, timeout_res) = self
                .cvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard = next_guard;
            if self
                .state
                .compare_exchange(
                    PARKER_NOTIFIED,
                    PARKER_EMPTY,
                    parker_sync::Ordering::SeqCst,
                    parker_sync::Ordering::Acquire,
                )
                .is_ok()
            {
                return true;
            }
            if timeout_res.timed_out() {
                return self.state.swap(PARKER_EMPTY, parker_sync::Ordering::SeqCst)
                    == PARKER_NOTIFIED;
            }
        }
    }

    #[cfg(not(loom))]
    #[allow(dead_code)]
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        if timeout.is_zero() {
            return self
                .state
                .compare_exchange(
                    PARKER_NOTIFIED,
                    PARKER_EMPTY,
                    parker_sync::Ordering::SeqCst,
                    parker_sync::Ordering::Acquire,
                )
                .is_ok();
        }
        match Instant::now().checked_add(timeout) {
            Some(deadline) => self.wait_until(deadline),
            None => {
                self.wait();
                true
            }
        }
    }
}

impl Default for BlockingParker {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

/// Polymorphic wakeup primitive embedded inside `ActorControlBlock` and `ActorMailbox`.
#[derive(Debug)]
pub(crate) enum WakeSlot {
    /// Zero-allocation, lock-free single-consumer async notifier with cached
    /// `Waker` reuse (`wake_by_ref()`).
    Async(SingleConsumerWaker),
    /// Dedicated OS-thread condvar parker for `BlockingActor` / `ScopedActor`.
    /// Stored behind `Arc` to shrink `WakeSlot` (and every event-based
    /// `ActorControlBlock`) by ~64 bytes and allow custom `Clock` / `MockClock`
    /// timers to hold a weak wakeup handle cleanly.
    Blocking(Arc<BlockingParker>),
}

impl WakeSlot {
    /// Creates an async Tokio wakeup slot.
    #[inline]
    pub(crate) fn new_async() -> Self {
        Self::Async(SingleConsumerWaker::new())
    }

    /// Creates a blocking OS-thread wakeup slot.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn new_blocking() -> Self {
        Self::Blocking(Arc::new(BlockingParker::new()))
    }

    /// Returns a weak handle to the underlying [`BlockingParker`] when this is
    /// a `WakeSlot::Blocking` (used by `BlockingCtx::receive_timeout` when
    /// paired with a custom / virtual [`crate::Clock`]).
    #[inline]
    pub(crate) fn weak_blocking_parker(&self) -> Option<Weak<BlockingParker>> {
        match self {
            Self::Blocking(parker) => Some(Arc::downgrade(parker)),
            Self::Async(_) => None,
        }
    }

    /// Wakes the owning actor task or blocking thread.
    #[inline]
    pub(crate) fn wake(&self) {
        match self {
            Self::Async(waker) => waker.wake(),
            Self::Blocking(parker) => parker.wake(),
        }
    }

    /// Returns a future resolving when a wake signal has been delivered on an
    /// async slot.
    ///
    /// # Panics
    ///
    /// Panics if called on a `WakeSlot::Blocking`.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn notified(&self) -> SingleNotified<'_> {
        match self {
            Self::Async(waker) => waker.notified(),
            Self::Blocking(_) => unreachable!("notified() called on blocking WakeSlot"),
        }
    }

    /// Clears any stale wake permit on a `WakeSlot::Blocking` strictly before
    /// a Dekker idle check (`BLK-P1`).
    ///
    /// # Panics
    ///
    /// Panics if called on a `WakeSlot::Async`.
    #[inline]
    pub(crate) fn clear_blocking_permit(&self) {
        match self {
            Self::Blocking(parker) => parker.clear_permit(),
            Self::Async(_) => unreachable!("clear_blocking_permit() called on async WakeSlot"),
        }
    }

    /// Blocks the current OS thread until woken.
    ///
    /// # Panics
    ///
    /// Panics if called on a `WakeSlot::Async`.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn wait_blocking(&self) {
        match self {
            Self::Blocking(parker) => parker.wait(),
            Self::Async(_) => unreachable!("wait_blocking() called on async WakeSlot"),
        }
    }

    /// Blocks the current OS thread until woken or `deadline` expires.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn wait_blocking_until(&self, deadline: Instant) -> bool {
        match self {
            Self::Blocking(parker) => parker.wait_until(deadline),
            Self::Async(_) => unreachable!("wait_blocking_until() called on async WakeSlot"),
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn blocking_parker_wake_clear_permit_and_timeout_miri_safe() {
        let parker = Arc::new(BlockingParker::new());

        // Pre-notified permit is consumed lock-free by both `wait` and `wait_until`.
        parker.wake();
        parker.wait();
        parker.wake();
        assert!(parker.wait_until(Instant::now()));

        // `clear_permit` drops a stale permit without disturbing subsequent wakes.
        parker.wake();
        parker.clear_permit();
        assert!(!parker.wait_until(Instant::now()));
        // `MB-P3`: zero-timeout fast path consumes pre-notified permit and returns
        // `false` lock-free when empty.
        assert!(!parker.wait_timeout(Duration::ZERO));
        parker.wake();
        assert!(parker.wait_timeout(Duration::ZERO));
        assert!(!parker.wait_timeout(Duration::ZERO));
        assert!(!parker.wait_timeout(Duration::from_millis(1)));

        // Cross-thread wake unblocks a parked waiter cleanly.
        let p_waker = Arc::clone(&parker);
        let jh = std::thread::spawn(move || {
            p_waker.wake();
        });
        parker.wait();
        jh.join().unwrap();
    }
}
