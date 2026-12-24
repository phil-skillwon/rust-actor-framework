//! Hybrid partial-spinning lightweight semaphore faithfully modeled on Jeff
//! Preshing / Cameron Desrochers' `lightweightsemaphore.h`.
//!
//! 100% safe, portable Rust (zero `unsafe`, zero OS-specific C FFI):
//! - Uncontended fast path (`try_wait`, `signal` with no sleeping waiters) is a
//!   single atomic operation with **zero mutex lock and zero syscall**.
//! - Short waits spin up to `max_spins` iterations (`std::hint::spin_loop()`)
//!   before parking on a `Mutex<usize>` + `Condvar` OS semaphore.

use std::hint;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::lockfree::CachePadded;

struct OsSemaphore {
    count: Mutex<usize>,
    cv: Condvar,
}

impl OsSemaphore {
    fn new(initial: usize) -> Self {
        Self {
            count: Mutex::new(initial),
            cv: Condvar::new(),
        }
    }

    fn wait(&self) {
        let mut g = self.count.lock().unwrap_or_else(|p| p.into_inner());
        while *g == 0 {
            g = self.cv.wait(g).unwrap_or_else(|p| p.into_inner());
        }
        *g -= 1;
    }

    fn try_wait(&self) -> bool {
        let mut g = self.count.lock().unwrap_or_else(|p| p.into_inner());
        if *g > 0 {
            *g -= 1;
            true
        } else {
            false
        }
    }

    fn wait_timeout(&self, timeout: Duration) -> bool {
        let Some(deadline) = Instant::now().checked_add(timeout) else {
            self.wait();
            return true;
        };
        let mut g = self.count.lock().unwrap_or_else(|p| p.into_inner());
        while *g == 0 {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, res) = self
                .cv
                .wait_timeout(g, deadline - now)
                .unwrap_or_else(|p| p.into_inner());
            g = guard;
            if res.timed_out() && *g == 0 {
                return false;
            }
        }
        *g -= 1;
        true
    }

    fn signal(&self, count: usize) {
        if count == 0 {
            return;
        }
        {
            let mut g = self.count.lock().unwrap_or_else(|p| p.into_inner());
            *g = g.saturating_add(count);
        }
        if count == 1 {
            self.cv.notify_one();
        } else {
            self.cv.notify_all();
        }
    }
}

/// Partial-spinning atomic semaphore (safe Rust port of `LightweightSemaphore`).
///
/// # Examples
///
/// ```
/// use raf::lockfree::LightweightSemaphore;
///
/// let sem = LightweightSemaphore::new(0, 64);
/// assert!(!sem.try_wait());
///
/// sem.signal(3);
/// assert_eq!(sem.available_approx(), 3);
/// assert!(sem.try_wait());
/// assert_eq!(sem.try_wait_many(4), 2);
/// assert!(!sem.try_wait());
/// ```
pub struct LightweightSemaphore {
    /// Cache-line-isolated permit counter preventing false sharing with
    /// `OsSemaphore`, `max_spins`, and sibling fields such as
    /// `BlockingQueue::closed` (`LF-P1`).
    count: CachePadded<AtomicIsize>,
    sema: OsSemaphore,
    max_spins: usize,
}

impl LightweightSemaphore {
    /// Default spin iterations before parking on the OS semaphore
    /// (matching `ConcurrentQueueDefaultTraits::MAX_SEMA_SPINS`).
    pub const DEFAULT_MAX_SPINS: usize = 10_000;

    /// Maximum supported permit count (`isize::MAX / 2`), leaving a wide safety
    /// margin so subsequent small `signal()` calls can never wrap `count`
    /// negative (`LF-B3`).
    pub const MAX_PERMITS: usize = (isize::MAX as usize) >> 1;

    /// Creates a semaphore with `initial_count` available permits and
    /// `max_spins` user-space spin iterations before parking.
    ///
    /// # Panics
    ///
    /// Panics if `initial_count > Self::MAX_PERMITS`.
    pub fn new(initial_count: usize, max_spins: usize) -> Self {
        assert!(
            initial_count <= Self::MAX_PERMITS,
            "LightweightSemaphore initial_count {initial_count} exceeds MAX_PERMITS ({})",
            Self::MAX_PERMITS
        );
        Self {
            count: CachePadded::new(AtomicIsize::new(initial_count as isize)),
            sema: OsSemaphore::new(0),
            max_spins,
        }
    }

    /// Non-blocking attempt to acquire 1 permit.
    #[inline]
    pub fn try_wait(&self) -> bool {
        let mut old = self.count.load(Ordering::Relaxed);
        while old > 0 {
            match self.count.compare_exchange_weak(
                old,
                old - 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => old = actual,
            }
        }
        false
    }

    /// Blocks until 1 permit is acquired (spinning briefly before sleeping).
    #[inline]
    pub fn wait(&self) {
        if self.try_wait() {
            return;
        }
        let acquired = self.wait_with_partial_spinning(None);
        debug_assert!(acquired);
    }

    /// Blocks up to `timeout` to acquire 1 permit; returns `false` on timeout.
    #[inline]
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        if self.try_wait() {
            return true;
        }
        if timeout.is_zero() {
            return false;
        }
        self.wait_with_partial_spinning(Some(timeout))
    }

    /// Greedily acquires between `0` and `max` permits without blocking.
    #[inline]
    pub fn try_wait_many(&self, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        let max_i = max.min(isize::MAX as usize) as isize;
        let mut old = self.count.load(Ordering::Relaxed);
        while old > 0 {
            let new = if old > max_i { old - max_i } else { 0 };
            match self
                .count
                .compare_exchange_weak(old, new, Ordering::Acquire, Ordering::Relaxed)
            {
                Ok(_) => return (old - new) as usize,
                Err(actual) => old = actual,
            }
        }
        0
    }

    /// Blocks until at least 1 permit is available, then greedily acquires up
    /// to `max` permits in total.
    #[inline]
    pub fn wait_many(&self, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        let fast = self.try_wait_many(max);
        if fast > 0 {
            return fast;
        }
        self.wait_many_with_partial_spinning(max, None)
    }

    /// Blocks up to `timeout` until at least 1 permit is available, then
    /// greedily acquires up to `max` permits; returns `0` on timeout.
    #[inline]
    pub fn wait_many_timeout(&self, max: usize, timeout: Duration) -> usize {
        if max == 0 {
            return 0;
        }
        let fast = self.try_wait_many(max);
        if fast > 0 {
            return fast;
        }
        if timeout.is_zero() {
            return 0;
        }
        self.wait_many_with_partial_spinning(max, Some(timeout))
    }

    /// Releases `count` permits, waking up to `count` sleeping waiters only if
    /// waiters are actually parked (`old_count < 0`).
    ///
    /// Very large batch counts saturate cleanly at [`Self::MAX_PERMITS`]
    /// instead of overflowing the signed atomic counter negative (`LF-B3`).
    #[inline]
    pub fn signal(&self, count: usize) {
        if count == 0 {
            return;
        }
        // Single `fetch_add` fast path for all practical batch counts; only
        // unusually large counts take the cold saturating CAS path (`LF-B3`).
        const FAST_SIGNAL_MAX: usize = 1usize << 20;
        if count > FAST_SIGNAL_MAX {
            self.signal_saturating_cold(count);
            return;
        }
        let count_i = count as isize;
        let old = self.count.fetch_add(count_i, Ordering::Release);
        if old < 0 {
            let to_release = old.unsigned_abs().min(count);
            self.sema.signal(to_release);
        }
    }

    #[cold]
    fn signal_saturating_cold(&self, count: usize) {
        let max_permits_i = Self::MAX_PERMITS as isize;
        let count_i = count.min(Self::MAX_PERMITS) as isize;
        let mut old = self.count.load(Ordering::Relaxed);
        loop {
            if old >= max_permits_i {
                return;
            }
            let new = old.saturating_add(count_i).min(max_permits_i);
            if new == old {
                return;
            }
            match self
                .count
                .compare_exchange_weak(old, new, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => {
                    if old < 0 {
                        let added = new.abs_diff(old);
                        let to_release = old.unsigned_abs().min(added);
                        if to_release > 0 {
                            self.sema.signal(to_release);
                        }
                    }
                    return;
                }
                Err(actual) => old = actual,
            }
        }
    }

    /// Returns the approximate number of immediately available permits.
    #[inline]
    pub fn available_approx(&self) -> usize {
        let c = self.count.load(Ordering::Relaxed);
        if c > 0 { c as usize } else { 0 }
    }

    fn wait_with_partial_spinning(&self, timeout: Option<Duration>) -> bool {
        for _ in 0..self.max_spins {
            let old = self.count.load(Ordering::Relaxed);
            if old > 0
                && self
                    .count
                    .compare_exchange(old, old - 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
            {
                return true;
            }
            hint::spin_loop();
        }

        let old = self.count.fetch_sub(1, Ordering::Acquire);
        if old > 0 {
            return true;
        }

        match timeout {
            None => {
                self.sema.wait();
                return true;
            }
            Some(dur) if !dur.is_zero() => {
                if self.sema.wait_timeout(dur) {
                    return true;
                }
            }
            Some(_) => {}
        }

        // Timed out after decrementing `count`: reconcile carefully with any
        // concurrent `signal()` that may already have posted a wakeup for us.
        let mut spins = 0u32;
        loop {
            let cur = self.count.load(Ordering::Acquire);
            if cur >= 0 && self.sema.try_wait() {
                return true;
            }
            if cur < 0
                && self
                    .count
                    .compare_exchange(cur, cur + 1, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                return false;
            }
            if spins < 32 {
                spins += 1;
                hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }

    fn wait_many_with_partial_spinning(&self, max: usize, timeout: Option<Duration>) -> usize {
        let max_i = max.min(isize::MAX as usize) as isize;
        for _ in 0..self.max_spins {
            let old = self.count.load(Ordering::Relaxed);
            if old > 0 {
                let new = if old > max_i { old - max_i } else { 0 };
                if self
                    .count
                    .compare_exchange(old, new, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    return (old - new) as usize;
                }
            }
            hint::spin_loop();
        }

        let old = self.count.fetch_sub(1, Ordering::Acquire);
        if old <= 0 {
            let woke = match timeout {
                None => {
                    self.sema.wait();
                    true
                }
                Some(dur) if !dur.is_zero() => self.sema.wait_timeout(dur),
                Some(_) => false,
            };
            if !woke {
                let mut spins = 0u32;
                loop {
                    let cur = self.count.load(Ordering::Acquire);
                    if cur >= 0 && self.sema.try_wait() {
                        break;
                    }
                    if cur < 0
                        && self
                            .count
                            .compare_exchange(cur, cur + 1, Ordering::Relaxed, Ordering::Relaxed)
                            .is_ok()
                    {
                        return 0;
                    }
                    if spins < 32 {
                        spins += 1;
                        hint::spin_loop();
                    } else {
                        std::thread::yield_now();
                    }
                }
            }
        }

        if max > 1 {
            1 + self.try_wait_many(max - 1)
        } else {
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn g17_perf11_zero_timeout_returns_immediately_without_spinning() {
        let sem = LightweightSemaphore::new(0, 10_000);
        // Empty semaphore: zero-timeout calls MUST bypass the 10,000-iteration spin
        // loop and OS condvar wait completely (`G17-PERF-11`).
        let iters = if cfg!(miri) { 8 } else { 1_000 };
        #[cfg(not(miri))]
        let start = std::time::Instant::now();
        for _ in 0..iters {
            assert!(!sem.wait_timeout(Duration::ZERO));
            assert_eq!(sem.wait_many_timeout(4, Duration::ZERO), 0);
        }
        #[cfg(not(miri))]
        {
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_millis(250),
                "2,000 zero-timeout calls took {elapsed:?}; expected immediate non-spinning fast path"
            );
        }

        // Non-empty semaphore: zero-timeout calls MUST still acquire available permits.
        sem.signal(3);
        assert!(sem.wait_timeout(Duration::ZERO));
        assert_eq!(sem.wait_many_timeout(4, Duration::ZERO), 2);
        assert!(!sem.wait_timeout(Duration::ZERO));
    }

    #[test]
    #[should_panic(expected = "MAX_PERMITS")]
    fn lf_b3_new_rejects_initial_count_above_max_permits() {
        let _ = LightweightSemaphore::new(usize::MAX, 0);
    }

    #[test]
    fn lf_b3_huge_signal_saturates_without_negative_wrap_and_wakes_waiters() {
        use std::sync::Arc;

        let sem = Arc::new(LightweightSemaphore::new(0, 0));
        let sem_w = Arc::clone(&sem);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            entered_tx.send(()).unwrap();
            sem_w.wait();
        });
        entered_rx.recv().unwrap();

        // Repeated huge signals must wake any parked waiter and saturate cleanly
        // at `MAX_PERMITS` without overflowing `AtomicIsize` negative.
        sem.signal(usize::MAX);
        waiter.join().unwrap();
        assert!(sem.available_approx() > 0);
        assert!(sem.available_approx() <= LightweightSemaphore::MAX_PERMITS);

        sem.signal(usize::MAX);
        assert_eq!(sem.available_approx(), LightweightSemaphore::MAX_PERMITS);
        // Subsequent normal fast-path `signal(1)` stays positive (far below `isize::MAX`).
        sem.signal(1);
        let after_inc = sem.available_approx();
        assert_eq!(after_inc, LightweightSemaphore::MAX_PERMITS + 1);
        // `LF-B8`: A subsequent huge saturating `signal(usize::MAX)` when
        // `count > MAX_PERMITS` must NOT clamp downward and destroy permits.
        sem.signal(usize::MAX);
        assert_eq!(sem.available_approx(), after_inc);
        assert!(sem.try_wait());
    }

    #[test]
    fn lf_b3_concurrent_wait_timeout_reconciliation_conserves_exact_permits() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Barrier};

        let sem = Arc::new(LightweightSemaphore::new(0, 8));
        let acquired = Arc::new(AtomicUsize::new(0));
        let waiters = 2usize;
        let signals = if cfg!(miri) { 6usize } else { 40usize };
        let bar = Arc::new(Barrier::new(waiters + 1));

        let hs: Vec<_> = (0..waiters)
            .map(|idx| {
                let s = Arc::clone(&sem);
                let a = Arc::clone(&acquired);
                let b = Arc::clone(&bar);
                std::thread::spawn(move || {
                    b.wait();
                    let mut local = 0usize;
                    let rounds = if cfg!(miri) { 8 } else { 80 };
                    for _ in 0..rounds {
                        if idx == 0 {
                            if s.wait_timeout(Duration::from_micros(50)) {
                                local += 1;
                            }
                        } else {
                            local += s.wait_many_timeout(3, Duration::from_micros(50));
                        }
                    }
                    a.fetch_add(local, Ordering::Relaxed);
                })
            })
            .collect();

        bar.wait();
        for _ in 0..signals {
            sem.signal(1);
            std::thread::yield_now();
        }
        for h in hs {
            h.join().unwrap();
        }
        // Drain any remaining unconsumed permits.
        let mut drained = 0usize;
        while sem.try_wait() {
            drained += 1;
        }
        assert_eq!(
            acquired.load(Ordering::SeqCst) + drained,
            signals,
            "timeout reconciliation must never invent or lose permits"
        );
    }
}
