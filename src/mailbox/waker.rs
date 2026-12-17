//! Unified safe wakeup slot supporting both event-based Tokio actor tasks and
//! dedicated OS-thread `BlockingActor` / `ScopedActor` waiters.

use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::mailbox::queue_backend::{SingleConsumerWaker, SingleNotified};

/// Blocking OS-thread parker backed by `Mutex<bool> + Condvar`.
///
/// Immune to lost wakeups and safe against unrelated `thread::unpark` calls.
#[derive(Debug)]
pub(crate) struct BlockingParker {
    notified: Mutex<bool>,
    cvar: Condvar,
}

impl BlockingParker {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            notified: Mutex::new(false),
            cvar: Condvar::new(),
        }
    }

    #[inline]
    pub(crate) fn wake(&self) {
        let mut flag = self
            .notified
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !*flag {
            *flag = true;
            self.cvar.notify_one();
        }
    }

    #[allow(dead_code)]
    pub(crate) fn wait(&self) {
        let mut flag = self
            .notified
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !*flag {
            flag = self
                .cvar
                .wait(flag)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        *flag = false;
    }

    /// Waits until woken or `deadline` elapses. Returns `true` if woken, `false`
    /// if the deadline expired without a wake signal.
    #[allow(dead_code)]
    pub(crate) fn wait_until(&self, deadline: Instant) -> bool {
        let mut flag = self
            .notified
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !*flag {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (guard, timeout_res) = self
                .cvar
                .wait_timeout(flag, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            flag = guard;
            if *flag {
                break;
            }
            if timeout_res.timed_out() {
                return false;
            }
        }
        *flag = false;
        true
    }

    #[allow(dead_code)]
    pub(crate) fn wait_timeout(&self, timeout: Duration) -> bool {
        match Instant::now().checked_add(timeout) {
            Some(deadline) => self.wait_until(deadline),
            None => {
                self.wait();
                true
            }
        }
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
