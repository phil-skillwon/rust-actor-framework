//! Blocking multi-producer multi-consumer queue wrapping [`ShardedMpmc<T>`]
//! with [`LightweightSemaphore`], modeled on C++ `blockingconcurrentqueue.h`.
//!
//! 100% safe Rust (zero `unsafe`). Supports single and bulk blocking waits,
//! timed waits, explicit producer/consumer tokens, and clean `close()` wakeup
//! so waiting consumer threads exit promptly without hanging.

use std::hint;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::lockfree::PushError;
use crate::lockfree::semaphore::LightweightSemaphore;
use crate::lockfree::sharded_mpmc::{MpmcConsumerToken, MpmcProducerToken, ShardedMpmc};

/// High-throughput blocking MPMC queue (`ShardedMpmc` + `LightweightSemaphore`).
///
/// # Examples
///
/// ```
/// use raf::lockfree::{BlockingQueue, PushError};
///
/// let queue = BlockingQueue::<u32>::with_max_spins(64);
/// let mut ptok = queue.producer_token();
/// let mut ctok = queue.consumer_token();
///
/// assert_eq!(queue.push_bulk_with_token(&mut ptok, [1, 2, 3]), 3);
/// let mut out = Vec::new();
/// assert_eq!(queue.wait_pop_bulk_with_token(&mut ctok, &mut out, 8), 3);
/// assert_eq!(out, vec![1, 2, 3]);
///
/// queue.close();
/// assert_eq!(queue.push(4), Err(PushError::Closed(4)));
/// assert_eq!(queue.wait_pop_with_token(&mut ctok), None);
/// ```
pub struct BlockingQueue<T> {
    inner: ShardedMpmc<T>,
    sema: LightweightSemaphore,
    closed: AtomicBool,
}

impl<T> BlockingQueue<T> {
    /// Creates a new blocking MPMC queue using [`LightweightSemaphore::DEFAULT_MAX_SPINS`].
    pub fn new() -> Self {
        Self::with_max_spins(LightweightSemaphore::DEFAULT_MAX_SPINS)
    }

    /// Creates a new blocking MPMC queue with a custom pre-sleep spin count.
    pub fn with_max_spins(max_spins: usize) -> Self {
        Self {
            inner: ShardedMpmc::new(),
            sema: LightweightSemaphore::new(0, max_spins),
            closed: AtomicBool::new(false),
        }
    }

    /// Creates an explicit producer token bound to this queue's underlying
    /// [`ShardedMpmc`].
    ///
    /// Always pass the returned token to [`Self::push_with_token`] or
    /// [`Self::push_bulk_with_token`]; calling `token.push(...)` directly
    /// bypasses [`BlockingQueue`]'s semaphore accounting.
    #[inline]
    pub fn producer_token(&self) -> MpmcProducerToken<'_, T> {
        self.inner.producer_token()
    }

    /// Creates an explicit consumer token bound to this queue's underlying
    /// [`ShardedMpmc`].
    ///
    /// Always pass the returned token to [`Self::try_pop_with_token`],
    /// [`Self::try_pop_bulk_with_token`], [`Self::wait_pop_with_token`],
    /// [`Self::wait_pop_timeout_with_token`],
    /// [`Self::wait_pop_bulk_with_token`], or
    /// [`Self::wait_pop_bulk_timeout_with_token`]; calling `token.try_pop(...)`
    /// directly bypasses [`BlockingQueue`]'s semaphore accounting.
    #[inline]
    pub fn consumer_token(&self) -> MpmcConsumerToken<'_, T> {
        self.inner.consumer_token()
    }

    /// Closes the queue, rejecting future pushes and waking all currently
    /// blocked consumers so they can drain remaining items and exit.
    pub fn close(&self) {
        // `LF-B1`: Seal the underlying MPMC queue FIRST so every in-flight
        // `push`/`push_bulk` completes publishing `tail_idx` before `self.closed`
        // becomes visible to consumers (preventing premature EOF / stranding).
        self.inner.close();
        let was_closed = self.closed.swap(true, Ordering::SeqCst);
        // Signal one permit to kick off cascading wakeups across all blocked
        // consumers (each woken closed waiter re-signals before returning).
        if !was_closed || self.sema.available_approx() == 0 {
            self.sema.signal(1);
        }
    }

    /// Returns `true` if [`Self::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Enqueues a single item and signals one waiting consumer (if any).
    #[inline]
    pub fn push(&self, item: T) -> Result<(), PushError<T>> {
        self.inner.push(item)?;
        self.sema.signal(1);
        Ok(())
    }

    /// Enqueues a single item via an explicit producer token and signals one waiter.
    #[inline]
    pub fn push_with_token(
        &self,
        token: &mut MpmcProducerToken<'_, T>,
        item: T,
    ) -> Result<(), PushError<T>> {
        token.push(item)?;
        self.sema.signal(1);
        Ok(())
    }

    /// Bulk-enqueues all items from `iter` and signals the semaphore once with
    /// the total count (including for items already committed prior to an
    /// iterator panic, `LF-B7`).
    #[inline]
    pub fn push_bulk<I: IntoIterator<Item = T>>(&self, iter: I) -> usize {
        self.inner
            .push_bulk_with_on_commit(iter, |n| self.sema.signal(n))
    }

    /// Bulk-enqueues via an explicit producer token and signals once (including
    /// for items already committed prior to an iterator panic, `LF-B7`).
    #[inline]
    pub fn push_bulk_with_token<I: IntoIterator<Item = T>>(
        &self,
        token: &mut MpmcProducerToken<'_, T>,
        iter: I,
    ) -> usize {
        token.push_bulk_with_on_commit(iter, |n| self.sema.signal(n))
    }

    /// Non-blocking dequeue attempt.
    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        if self.closed.load(Ordering::Acquire) {
            return self.inner.try_pop();
        }
        if self.sema.try_wait() {
            let item = self.pop_after_permit();
            if item.is_none() && self.closed.load(Ordering::Acquire) {
                // Preserve the cascading close-wakeup permit for any blocked waiter.
                self.sema.signal(1);
            }
            return item;
        }
        if self.closed.load(Ordering::Acquire) {
            return self.inner.try_pop();
        }
        None
    }

    /// Non-blocking dequeue attempt using an explicit consumer token.
    #[inline]
    pub fn try_pop_with_token(&self, token: &mut MpmcConsumerToken<'_, T>) -> Option<T> {
        if self.closed.load(Ordering::Acquire) {
            return token.try_pop();
        }
        if self.sema.try_wait() {
            let item = self.pop_after_permit_with_token(token);
            if item.is_none() && self.closed.load(Ordering::Acquire) {
                // Preserve the cascading close-wakeup permit for any blocked waiter.
                self.sema.signal(1);
            }
            return item;
        }
        if self.closed.load(Ordering::Acquire) {
            return token.try_pop();
        }
        None
    }

    /// Non-blocking bulk dequeue attempt appending up to `max` items into `out`.
    pub fn try_pop_bulk(&self, out: &mut Vec<T>, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        if self.closed.load(Ordering::Acquire) {
            return self.inner.try_pop_bulk(out, max);
        }
        let permits = self.sema.try_wait_many(max);
        if permits == 0 {
            if self.closed.load(Ordering::Acquire) {
                return self.inner.try_pop_bulk(out, max);
            }
            return 0;
        }
        let n = self.pop_bulk_after_permits(out, permits);
        if self.closed.load(Ordering::Acquire) {
            let extra = if n < max {
                self.inner.try_pop_bulk(out, max - n)
            } else {
                0
            };
            // Preserve the cascading close-wakeup permit if we consumed it.
            if n < permits {
                self.sema.signal(1);
            }
            return n + extra;
        }
        n
    }

    /// Non-blocking bulk dequeue attempt using an explicit consumer token,
    /// appending up to `max` items into `out` (`LF-P1`).
    pub fn try_pop_bulk_with_token(
        &self,
        token: &mut MpmcConsumerToken<'_, T>,
        out: &mut Vec<T>,
        max: usize,
    ) -> usize {
        if max == 0 {
            return 0;
        }
        if self.closed.load(Ordering::Acquire) {
            return token.try_pop_bulk(out, max);
        }
        let permits = self.sema.try_wait_many(max);
        if permits == 0 {
            if self.closed.load(Ordering::Acquire) {
                return token.try_pop_bulk(out, max);
            }
            return 0;
        }
        let n = self.pop_bulk_after_permits_with_token(token, out, permits);
        if self.closed.load(Ordering::Acquire) {
            let extra = if n < max {
                token.try_pop_bulk(out, max - n)
            } else {
                0
            };
            if n < permits {
                self.sema.signal(1);
            }
            return n + extra;
        }
        n
    }

    /// Blocks until an item is dequeued, or returns `None` if the queue is
    /// closed and completely drained.
    #[inline]
    pub fn wait_pop(&self) -> Option<T> {
        if self.closed.load(Ordering::SeqCst) {
            return self.inner.try_pop();
        }
        self.sema.wait();
        let item = self.pop_after_permit();
        if item.is_none() && self.closed.load(Ordering::Acquire) {
            // Cascade close wakeup to any peer consumer threads still blocked.
            self.sema.signal(1);
        }
        item
    }

    /// Blocks up to `timeout` waiting for an item; returns `None` on timeout or
    /// when closed and drained.
    #[inline]
    pub fn wait_pop_timeout(&self, timeout: Duration) -> Option<T> {
        if self.closed.load(Ordering::SeqCst) {
            return self.inner.try_pop();
        }
        if !self.sema.wait_timeout(timeout) {
            // `LF-B5`: Consistent with `try_pop` and `wait_pop_bulk_timeout`,
            // drain any remaining item if `close()` completed concurrently.
            return if self.closed.load(Ordering::Acquire) {
                self.inner.try_pop()
            } else {
                None
            };
        }
        let item = self.pop_after_permit();
        if item.is_none() && self.closed.load(Ordering::Acquire) {
            self.sema.signal(1);
        }
        item
    }

    /// Blocks until an item is dequeued using an explicit consumer token, or
    /// returns `None` if closed and drained.
    #[inline]
    pub fn wait_pop_with_token(&self, token: &mut MpmcConsumerToken<'_, T>) -> Option<T> {
        if self.closed.load(Ordering::SeqCst) {
            return token.try_pop();
        }
        self.sema.wait();
        let item = self.pop_after_permit_with_token(token);
        if item.is_none() && self.closed.load(Ordering::Acquire) {
            self.sema.signal(1);
        }
        item
    }

    /// Blocks up to `timeout` using an explicit consumer token.
    #[inline]
    pub fn wait_pop_timeout_with_token(
        &self,
        token: &mut MpmcConsumerToken<'_, T>,
        timeout: Duration,
    ) -> Option<T> {
        if self.closed.load(Ordering::SeqCst) {
            return token.try_pop();
        }
        if !self.sema.wait_timeout(timeout) {
            return if self.closed.load(Ordering::Acquire) {
                token.try_pop()
            } else {
                None
            };
        }
        let item = self.pop_after_permit_with_token(token);
        if item.is_none() && self.closed.load(Ordering::Acquire) {
            self.sema.signal(1);
        }
        item
    }

    /// Blocks until at least one item is available (or closed), then greedily
    /// dequeues up to `max` items into `out`.
    pub fn wait_pop_bulk(&self, out: &mut Vec<T>, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        if self.closed.load(Ordering::SeqCst) {
            return self.inner.try_pop_bulk(out, max);
        }
        let permits = self.sema.wait_many(max);
        if permits == 0 {
            return if self.closed.load(Ordering::Acquire) {
                self.inner.try_pop_bulk(out, max)
            } else {
                0
            };
        }
        let n = self.pop_bulk_after_permits(out, permits);
        if self.closed.load(Ordering::Acquire) {
            let extra = if n < max {
                self.inner.try_pop_bulk(out, max - n)
            } else {
                0
            };
            self.sema.signal(1);
            return n + extra;
        }
        n
    }

    /// Timed bulk dequeue waiting up to `timeout` for at least one item.
    pub fn wait_pop_bulk_timeout(&self, out: &mut Vec<T>, max: usize, timeout: Duration) -> usize {
        if max == 0 {
            return 0;
        }
        if self.closed.load(Ordering::SeqCst) {
            return self.inner.try_pop_bulk(out, max);
        }
        let permits = self.sema.wait_many_timeout(max, timeout);
        if permits == 0 {
            return if self.closed.load(Ordering::Acquire) {
                self.inner.try_pop_bulk(out, max)
            } else {
                0
            };
        }
        let n = self.pop_bulk_after_permits(out, permits);
        if self.closed.load(Ordering::Acquire) {
            let extra = if n < max {
                self.inner.try_pop_bulk(out, max - n)
            } else {
                0
            };
            self.sema.signal(1);
            return n + extra;
        }
        n
    }

    /// Blocks until at least one item is available (or closed), then greedily
    /// dequeues up to `max` items into `out` using an explicit consumer token
    /// (`LF-P1`).
    pub fn wait_pop_bulk_with_token(
        &self,
        token: &mut MpmcConsumerToken<'_, T>,
        out: &mut Vec<T>,
        max: usize,
    ) -> usize {
        if max == 0 {
            return 0;
        }
        if self.closed.load(Ordering::SeqCst) {
            return token.try_pop_bulk(out, max);
        }
        let permits = self.sema.wait_many(max);
        if permits == 0 {
            return if self.closed.load(Ordering::Acquire) {
                token.try_pop_bulk(out, max)
            } else {
                0
            };
        }
        let n = self.pop_bulk_after_permits_with_token(token, out, permits);
        if self.closed.load(Ordering::Acquire) {
            let extra = if n < max {
                token.try_pop_bulk(out, max - n)
            } else {
                0
            };
            self.sema.signal(1);
            return n + extra;
        }
        n
    }

    /// Timed bulk dequeue using an explicit consumer token, waiting up to
    /// `timeout` for at least one item (`LF-P1`).
    pub fn wait_pop_bulk_timeout_with_token(
        &self,
        token: &mut MpmcConsumerToken<'_, T>,
        out: &mut Vec<T>,
        max: usize,
        timeout: Duration,
    ) -> usize {
        if max == 0 {
            return 0;
        }
        if self.closed.load(Ordering::SeqCst) {
            return token.try_pop_bulk(out, max);
        }
        let permits = self.sema.wait_many_timeout(max, timeout);
        if permits == 0 {
            return if self.closed.load(Ordering::Acquire) {
                token.try_pop_bulk(out, max)
            } else {
                0
            };
        }
        let n = self.pop_bulk_after_permits_with_token(token, out, permits);
        if self.closed.load(Ordering::Acquire) {
            let extra = if n < max {
                token.try_pop_bulk(out, max - n)
            } else {
                0
            };
            self.sema.signal(1);
            return n + extra;
        }
        n
    }

    /// Returns the approximate number of queued items.
    #[inline]
    pub fn size_approx(&self) -> usize {
        self.inner.size_approx()
    }

    #[inline]
    fn backoff_step(spins: &mut u32) {
        if *spins < 32 {
            *spins += 1;
            hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    }

    #[inline]
    fn pop_after_permit(&self) -> Option<T> {
        let mut spins = 0u32;
        loop {
            if let Some(v) = self.inner.try_pop() {
                return Some(v);
            }
            if self.closed.load(Ordering::Acquire) {
                return self.inner.try_pop();
            }
            Self::backoff_step(&mut spins);
        }
    }

    #[inline]
    fn pop_after_permit_with_token(&self, token: &mut MpmcConsumerToken<'_, T>) -> Option<T> {
        let mut spins = 0u32;
        loop {
            if let Some(v) = token.try_pop() {
                return Some(v);
            }
            if self.closed.load(Ordering::Acquire) {
                return token.try_pop();
            }
            Self::backoff_step(&mut spins);
        }
    }

    fn pop_bulk_after_permits(&self, out: &mut Vec<T>, permits: usize) -> usize {
        // `LF-B7`: Return any unconsumed permits if `out.reserve` panics inside
        // `ShardedMpmc::try_pop_bulk` so remaining queued items stay reachable.
        struct PermitReturnGuard<'a> {
            sema: &'a LightweightSemaphore,
            remaining: usize,
            armed: bool,
        }
        impl Drop for PermitReturnGuard<'_> {
            fn drop(&mut self) {
                if self.armed && self.remaining > 0 {
                    self.sema.signal(self.remaining);
                }
            }
        }

        let mut guard = PermitReturnGuard {
            sema: &self.sema,
            remaining: permits,
            armed: true,
        };
        let mut count = 0usize;
        let mut spins = 0u32;
        while count < permits {
            let n = self.inner.try_pop_bulk(out, permits - count);
            count += n;
            guard.remaining = permits - count;
            if n == 0 {
                if self.closed.load(Ordering::Acquire) {
                    let extra = self.inner.try_pop_bulk(out, permits - count);
                    count += extra;
                    guard.remaining = permits - count;
                    break;
                }
                Self::backoff_step(&mut spins);
            } else {
                spins = 0;
            }
        }
        guard.armed = false;
        count
    }

    fn pop_bulk_after_permits_with_token(
        &self,
        token: &mut MpmcConsumerToken<'_, T>,
        out: &mut Vec<T>,
        permits: usize,
    ) -> usize {
        struct PermitReturnGuard<'a> {
            sema: &'a LightweightSemaphore,
            remaining: usize,
            armed: bool,
        }
        impl Drop for PermitReturnGuard<'_> {
            fn drop(&mut self) {
                if self.armed && self.remaining > 0 {
                    self.sema.signal(self.remaining);
                }
            }
        }

        let mut guard = PermitReturnGuard {
            sema: &self.sema,
            remaining: permits,
            armed: true,
        };
        let mut count = 0usize;
        let mut spins = 0u32;
        while count < permits {
            let n = token.try_pop_bulk(out, permits - count);
            count += n;
            guard.remaining = permits - count;
            if n == 0 {
                if self.closed.load(Ordering::Acquire) {
                    let extra = token.try_pop_bulk(out, permits - count);
                    count += extra;
                    guard.remaining = permits - count;
                    break;
                }
                Self::backoff_step(&mut spins);
            } else {
                spins = 0;
            }
        }
        guard.armed = false;
        count
    }
}

impl<T> Default for BlockingQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier, mpsc};
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn lf_b1_close_waits_for_inflight_push_bulk_preventing_premature_eof() {
        // Deterministically pause a producer strictly inside `MpmcSubQueue::try_enqueue_bulk`
        // (`SUB_PUSHING`, before `tail_idx` is published) while another thread calls `close()`.
        // Before `LF-B1`, `close()` set `self.closed = true` BEFORE `self.inner.close()`,
        // allowing consumers to observe premature `None` and strand the 2 accepted items.
        struct GatedTwoIter {
            step: u8,
            entered: Option<mpsc::Sender<()>>,
            release: Option<mpsc::Receiver<()>>,
        }
        impl Iterator for GatedTwoIter {
            type Item = u64;
            fn next(&mut self) -> Option<Self::Item> {
                match self.step {
                    0 => {
                        self.step = 1;
                        Some(10)
                    }
                    1 => {
                        self.step = 2;
                        if let Some(tx) = self.entered.take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = self.release.take() {
                            let _ = rx.recv();
                        }
                        Some(20)
                    }
                    _ => None,
                }
            }
        }

        let bq = Arc::new(BlockingQueue::<u64>::with_max_spins(0));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();

        let bq_prod = Arc::clone(&bq);
        let prod = thread::spawn(move || {
            bq_prod.push_bulk(GatedTwoIter {
                step: 0,
                entered: Some(entered_tx),
                release: Some(release_rx),
            })
        });

        // Producer is now guaranteed inside `SUB_PUSHING` with `10` written locally
        // and `tail_idx` not yet published.
        entered_rx.recv().unwrap();

        let (close_entered_tx, close_entered_rx) = mpsc::channel();
        let (close_done_tx, close_done_rx) = mpsc::channel();
        let bq_close = Arc::clone(&bq);
        let closer = thread::spawn(move || {
            close_entered_tx.send(()).unwrap();
            bq_close.close();
            close_done_tx.send(()).unwrap();
        });
        close_entered_rx.recv().unwrap();

        // Wait until `inner.close()` has marked the underlying queue closed (spinning on
        // `SUB_PUSHING`), then verify `BlockingQueue::is_closed()` is STILL `false` and
        // a concurrent consumer does NOT observe premature EOF!
        while !bq.inner.is_closed() {
            thread::yield_now();
        }
        assert!(
            !bq.is_closed(),
            "BlockingQueue::closed must not become true before inner.close() drains in-flight pushes"
        );
        assert!(close_done_rx.try_recv().is_err());

        let (cons_started_tx, cons_started_rx) = mpsc::channel();
        let bq_cons = Arc::clone(&bq);
        let consumer = thread::spawn(move || {
            cons_started_tx.send(()).unwrap();
            let mut got = Vec::new();
            while let Some(v) = bq_cons.wait_pop() {
                got.push(v);
            }
            got
        });
        cons_started_rx.recv().unwrap();
        // Give consumer a turn to enter `wait_pop()` while `close()` is waiting on `SUB_PUSHING`.
        thread::yield_now();

        // Release the in-flight `push_bulk`; both items must be published and consumed before EOF!
        release_tx.send(()).unwrap();
        assert_eq!(prod.join().unwrap(), 2);
        closer.join().unwrap();
        close_done_rx.recv().unwrap();
        assert!(bq.is_closed());

        let got = consumer.join().unwrap();
        assert_eq!(got, vec![10, 20]);
    }

    #[test]
    fn lf_b5_and_lf_p1_token_bulk_idempotent_close_and_timed_post_close_drain() {
        // 1. Direct API coverage for `try_pop_bulk_with_token`, `wait_pop_bulk_with_token`,
        //    `wait_pop_bulk_timeout_with_token`, and `max == 0`.
        let bq = BlockingQueue::<u32>::with_max_spins(0);
        let mut ptok = bq.producer_token();
        let mut ctok = bq.consumer_token();
        let mut out = Vec::new();
        assert_eq!(bq.try_pop_bulk_with_token(&mut ctok, &mut out, 0), 0);
        assert_eq!(bq.wait_pop_bulk_with_token(&mut ctok, &mut out, 0), 0);
        assert_eq!(
            bq.wait_pop_bulk_timeout_with_token(&mut ctok, &mut out, 0, Duration::from_millis(5)),
            0
        );
        assert_eq!(bq.try_pop_bulk_with_token(&mut ctok, &mut out, 4), 0);
        assert_eq!(
            bq.wait_pop_bulk_timeout_with_token(&mut ctok, &mut out, 4, Duration::ZERO),
            0
        );

        assert_eq!(bq.push_bulk_with_token(&mut ptok, [1, 2, 3, 4, 5]), 5);
        assert_eq!(bq.try_pop_bulk_with_token(&mut ctok, &mut out, 2), 2);
        assert_eq!(out, vec![1, 2]);
        out.clear();
        assert_eq!(
            bq.wait_pop_bulk_timeout_with_token(&mut ctok, &mut out, 2, Duration::from_secs(1)),
            2
        );
        assert_eq!(out, vec![3, 4]);
        out.clear();

        // Repeated idempotent `close()` + post-close drain via timed/bulk token APIs.
        bq.close();
        bq.close();
        assert_eq!(
            bq.wait_pop_timeout_with_token(&mut ctok, Duration::ZERO),
            Some(5)
        );
        assert_eq!(bq.wait_pop_timeout(Duration::ZERO), None);
        assert_eq!(bq.wait_pop_bulk_with_token(&mut ctok, &mut out, 4), 0);
        assert_eq!(
            bq.wait_pop_bulk_timeout_with_token(&mut ctok, &mut out, 4, Duration::from_millis(1)),
            0
        );

        // 2. Concurrent multi-producer / multi-consumer token bulk drain + close cascade.
        let bq2 = Arc::new(BlockingQueue::<usize>::with_max_spins(16));
        let producers = 2usize;
        let consumers = 2usize;
        let per_prod = if cfg!(miri) { 16usize } else { 128usize };
        let bar = Arc::new(Barrier::new(producers + consumers));

        let p_hs: Vec<_> = (0..producers)
            .map(|pid| {
                let q = Arc::clone(&bq2);
                let b = Arc::clone(&bar);
                thread::spawn(move || {
                    let mut p = q.producer_token();
                    b.wait();
                    let base = pid * per_prod;
                    for chunk in (base..base + per_prod).collect::<Vec<_>>().chunks(8) {
                        assert_eq!(
                            q.push_bulk_with_token(&mut p, chunk.iter().copied()),
                            chunk.len()
                        );
                    }
                })
            })
            .collect();

        let c_hs: Vec<_> = (0..consumers)
            .map(|cid| {
                let q = Arc::clone(&bq2);
                let b = Arc::clone(&bar);
                thread::spawn(move || {
                    let mut c = q.consumer_token();
                    let mut got = Vec::new();
                    b.wait();
                    loop {
                        let before = got.len();
                        let n = if cid == 0 {
                            q.wait_pop_bulk_with_token(&mut c, &mut got, 16)
                        } else {
                            q.wait_pop_bulk_timeout_with_token(
                                &mut c,
                                &mut got,
                                16,
                                Duration::from_secs(5),
                            )
                        };
                        assert_eq!(got.len() - before, n);
                        if n == 0 && q.is_closed() {
                            break;
                        }
                    }
                    got
                })
            })
            .collect();

        for h in p_hs {
            h.join().unwrap();
        }
        bq2.close();
        let mut all = Vec::with_capacity(producers * per_prod);
        for h in c_hs {
            all.extend(h.join().unwrap());
        }
        all.sort_unstable();
        assert_eq!(all, (0..producers * per_prod).collect::<Vec<_>>());
    }

    #[test]
    fn lf_b7_push_bulk_panicking_iterator_signals_committed_permits_miri_safe() {
        struct PanicAt {
            cur: usize,
            panic_at: usize,
        }
        impl Iterator for PanicAt {
            type Item = usize;
            fn next(&mut self) -> Option<usize> {
                if self.cur == self.panic_at {
                    panic!("injected BlockingQueue::push_bulk iterator panic");
                }
                let out = self.cur;
                self.cur += 1;
                Some(out)
            }
        }

        // 1. Implicit `BlockingQueue::push_bulk` panic after 36 items (> 1 block).
        let bq = BlockingQueue::<usize>::with_max_spins(0);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = bq.push_bulk(PanicAt {
                cur: 0,
                panic_at: 36,
            });
        }));
        assert!(res.is_err());
        // Queue is NOT closed: before `LF-B7`, `sema` received 0 permits and
        // `try_pop()` / `wait_pop()` could never reach the 36 committed items!
        assert!(!bq.is_closed());
        let mut got = Vec::new();
        while let Some(v) = bq.try_pop() {
            got.push(v);
        }
        assert_eq!(got, (0..36).collect::<Vec<_>>());

        // 2. Explicit `BlockingQueue::push_bulk_with_token` panic after 5 items.
        let mut ptok = bq.producer_token();
        let mut ctok = bq.consumer_token();
        let res2 = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = bq.push_bulk_with_token(
                &mut ptok,
                PanicAt {
                    cur: 100,
                    panic_at: 105,
                },
            );
        }));
        assert!(res2.is_err());
        let mut got2 = Vec::new();
        assert_eq!(bq.wait_pop_bulk_with_token(&mut ctok, &mut got2, 10), 5);
        assert_eq!(got2, vec![100, 101, 102, 103, 104]);
        assert_eq!(bq.try_pop_with_token(&mut ctok), None);
    }
}
