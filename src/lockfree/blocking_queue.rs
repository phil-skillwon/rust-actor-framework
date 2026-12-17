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
    #[inline]
    pub fn producer_token(&self) -> MpmcProducerToken<'_, T> {
        self.inner.producer_token()
    }

    /// Creates an explicit consumer token bound to this queue's underlying
    /// [`ShardedMpmc`].
    #[inline]
    pub fn consumer_token(&self) -> MpmcConsumerToken<'_, T> {
        self.inner.consumer_token()
    }

    /// Closes the queue, rejecting future pushes and waking all currently
    /// blocked consumers so they can drain remaining items and exit.
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.inner.close();
        // Signal one permit to kick off cascading wakeups across all blocked
        // consumers (each woken closed waiter re-signals before returning).
        self.sema.signal(1);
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
    /// the total count.
    #[inline]
    pub fn push_bulk<I: IntoIterator<Item = T>>(&self, iter: I) -> usize {
        let n = self.inner.push_bulk(iter);
        if n > 0 {
            self.sema.signal(n);
        }
        n
    }

    /// Bulk-enqueues via an explicit producer token and signals once.
    #[inline]
    pub fn push_bulk_with_token<I: IntoIterator<Item = T>>(
        &self,
        token: &mut MpmcProducerToken<'_, T>,
        iter: I,
    ) -> usize {
        let n = token.push_bulk(iter);
        if n > 0 {
            self.sema.signal(n);
        }
        n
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
            return None;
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
            return None;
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

    /// Returns the approximate number of queued items.
    #[inline]
    pub fn size_approx(&self) -> usize {
        self.inner.size_approx()
    }

    #[inline]
    fn pop_after_permit(&self) -> Option<T> {
        loop {
            if let Some(v) = self.inner.try_pop() {
                return Some(v);
            }
            if self.closed.load(Ordering::Acquire) {
                return self.inner.try_pop();
            }
            hint::spin_loop();
        }
    }

    #[inline]
    fn pop_after_permit_with_token(&self, token: &mut MpmcConsumerToken<'_, T>) -> Option<T> {
        loop {
            if let Some(v) = token.try_pop() {
                return Some(v);
            }
            if self.closed.load(Ordering::Acquire) {
                return token.try_pop();
            }
            hint::spin_loop();
        }
    }

    fn pop_bulk_after_permits(&self, out: &mut Vec<T>, permits: usize) -> usize {
        let mut count = 0usize;
        while count < permits {
            let n = self.inner.try_pop_bulk(out, permits - count);
            count += n;
            if n == 0 {
                if self.closed.load(Ordering::Acquire) {
                    count += self.inner.try_pop_bulk(out, permits - count);
                    break;
                }
                hint::spin_loop();
            }
        }
        count
    }
}

impl<T> Default for BlockingQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}
