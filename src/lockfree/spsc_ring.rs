#![allow(unsafe_code)]
//! Wait-free bounded single-producer single-consumer (SPSC) ring buffer.
//!
//! Uses cache-line-separated producer/consumer cursors with locally cached
//! remote indices so neither producer nor consumer performs cross-core atomic
//! loads or RMW instructions on the steady-state fast path.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::lockfree::{CachePadded, PushError};

struct SpscProducerCursors {
    tail: AtomicUsize,
    cached_head: UnsafeCell<usize>,
}

struct SpscConsumerCursors {
    head: AtomicUsize,
    cached_tail: UnsafeCell<usize>,
}

/// Wait-free bounded SPSC ring buffer with power-of-2 capacity.
///
/// Split into [`SpscProducer`] / [`SpscConsumer`] handles via [`SpscRing::channel`]
/// or accessed directly when the caller enforces single-producer / single-consumer
/// discipline externally.
///
/// # Examples
///
/// ```
/// use raf::lockfree::{PushError, SpscRing};
///
/// let (mut tx, mut rx) = SpscRing::<u32>::channel(4);
/// assert_eq!(tx.capacity(), 4);
///
/// tx.push(10).unwrap();
/// assert_eq!(tx.push_bulk([20, 30, 40]), 3);
/// assert_eq!(tx.push(50), Err(PushError::Full(50)));
///
/// assert_eq!(rx.pop(), Some(10));
/// let mut batch = Vec::new();
/// assert_eq!(rx.pop_bulk(&mut batch, 8), 3);
/// assert_eq!(batch, vec![20, 30, 40]);
/// assert!(rx.is_empty());
/// ```
pub struct SpscRing<T> {
    mask: usize,
    capacity: usize,
    buffer: Box<[UnsafeCell<MaybeUninit<T>>]>,
    // Producer-exclusive cache line (`tail` + `cached_head`, `LF-P4`)
    prod: CachePadded<SpscProducerCursors>,
    // Consumer-exclusive cache line (`head` + `cached_tail`, `LF-P4`)
    cons: CachePadded<SpscConsumerCursors>,
}

// SAFETY: Slots are transferred exclusively from producer to consumer via
// Release/Acquire edges on `tail` and `head`, requiring `T: Send`.
unsafe impl<T: Send> Send for SpscRing<T> {}
// SAFETY: Shared references are safe when at most one producer thread calls
// push methods and at most one consumer thread calls pop methods (enforced by
// `SpscProducer`/`SpscConsumer` split handles or `unsafe` direct calls).
unsafe impl<T: Send> Sync for SpscRing<T> {}

/// Maximum supported capacity for [`SpscRing`].
///
/// Capped at `2^26` (67,108,864 slots) so `min_capacity.max(2).next_power_of_two()`
/// can never wrap to `0` on 32-bit or 64-bit targets and prevents accidental
/// multi-gigabyte upfront allocation.
pub const MAX_SPSC_RING_CAPACITY: usize = 1usize << 26;

impl<T> SpscRing<T> {
    /// Creates a new SPSC ring buffer with capacity rounded up to the next
    /// power of two (minimum `2`, maximum [`MAX_SPSC_RING_CAPACITY`]).
    ///
    /// # Panics
    ///
    /// Panics if `min_capacity > MAX_SPSC_RING_CAPACITY`.
    pub fn with_capacity(min_capacity: usize) -> Self {
        assert!(
            min_capacity <= MAX_SPSC_RING_CAPACITY,
            "SpscRing capacity {min_capacity} exceeds MAX_SPSC_RING_CAPACITY ({MAX_SPSC_RING_CAPACITY})"
        );
        let capacity = min_capacity.max(2).next_power_of_two();
        let mut vec = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            vec.push(UnsafeCell::new(MaybeUninit::uninit()));
        }
        Self {
            mask: capacity - 1,
            capacity,
            buffer: vec.into_boxed_slice(),
            prod: CachePadded::new(SpscProducerCursors {
                tail: AtomicUsize::new(0),
                cached_head: UnsafeCell::new(0),
            }),
            cons: CachePadded::new(SpscConsumerCursors {
                head: AtomicUsize::new(0),
                cached_tail: UnsafeCell::new(0),
            }),
        }
    }

    /// Splits a new SPSC ring buffer into statically-enforced single-producer
    /// and single-consumer handles (`Send + Sync`; push/pop require `&mut self`
    /// while read-only inspection methods take `&self`).
    pub fn channel(min_capacity: usize) -> (SpscProducer<T>, SpscConsumer<T>) {
        let ring = std::sync::Arc::new(Self::with_capacity(min_capacity));
        (
            SpscProducer {
                ring: std::sync::Arc::clone(&ring),
            },
            SpscConsumer { ring },
        )
    }

    /// Returns the fixed maximum number of items this ring buffer can hold.
    #[inline]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the approximate number of items currently queued.
    #[inline]
    pub fn len(&self) -> usize {
        // Load `head` BEFORE `tail` so concurrent consumer pops cannot produce
        // `head > tail` and wrap to `usize::MAX` on an empty ring.
        let head = self.cons.head.load(Ordering::Acquire);
        let tail = self.prod.tail.load(Ordering::Acquire);
        tail.wrapping_sub(head).min(self.capacity)
    }

    /// Returns `true` if the ring appears empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if the ring appears full.
    #[inline]
    pub fn is_full(&self) -> bool {
        self.len() >= self.capacity
    }

    /// Wait-free single-producer push.
    ///
    /// # Safety
    /// Caller must ensure at most one thread executes `push_unchecked` or
    /// `push_bulk_unchecked` concurrently on this ring.
    #[inline]
    pub unsafe fn push_unchecked(&self, item: T) -> Result<(), PushError<T>> {
        let tail = self.prod.tail.load(Ordering::Relaxed);
        // SAFETY: Single-producer contract grants exclusive access to `cached_head`.
        let cached_head = unsafe { &mut *self.prod.cached_head.get() };
        if tail.wrapping_sub(*cached_head) == self.capacity {
            *cached_head = self.cons.head.load(Ordering::Acquire);
            if tail.wrapping_sub(*cached_head) == self.capacity {
                return Err(PushError::Full(item));
            }
        }
        // SAFETY: `tail - head < capacity`, so slot `tail & mask` is uninitialized
        // and not concurrently accessed by the consumer until `tail` is stored with Release.
        unsafe {
            self.buffer[tail & self.mask]
                .get()
                .write(MaybeUninit::new(item));
        }
        self.prod
            .tail
            .store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Wait-free single-producer bulk push from an iterator, returning the
    /// number of items pushed before either the iterator ended or the ring filled.
    ///
    /// # Safety
    /// Caller must ensure single-producer exclusive access.
    pub unsafe fn push_bulk_unchecked<I>(&self, iter: I) -> usize
    where
        I: IntoIterator<Item = T>,
    {
        let start_tail = self.prod.tail.load(Ordering::Relaxed);
        let tail = start_tail;
        // SAFETY: Single-producer contract grants exclusive access to `cached_head`.
        let cached_head = unsafe { &mut *self.prod.cached_head.get() };
        let mut avail = self
            .capacity
            .saturating_sub(tail.wrapping_sub(*cached_head));
        if avail == 0 {
            *cached_head = self.cons.head.load(Ordering::Acquire);
            avail = self
                .capacity
                .saturating_sub(tail.wrapping_sub(*cached_head));
            if avail == 0 {
                return 0;
            }
        }

        struct BulkPublishGuard<'a> {
            tail_atomic: &'a AtomicUsize,
            tail: usize,
            published_tail: usize,
        }
        impl Drop for BulkPublishGuard<'_> {
            fn drop(&mut self) {
                if self.tail != self.published_tail {
                    self.tail_atomic.store(self.tail, Ordering::Release);
                }
            }
        }

        let mut guard = BulkPublishGuard {
            tail_atomic: &self.prod.tail,
            tail,
            published_tail: start_tail,
        };
        let mut iter = iter.into_iter();
        let mut in_window = 0usize;
        loop {
            if in_window == avail {
                // Publish progress and refresh `head` BEFORE pulling the next
                // item so a saturated ring never drops an unpushed element.
                self.prod.tail.store(guard.tail, Ordering::Release);
                guard.published_tail = guard.tail;
                *cached_head = self.cons.head.load(Ordering::Acquire);
                avail = self
                    .capacity
                    .saturating_sub(guard.tail.wrapping_sub(*cached_head));
                if avail == 0 {
                    return guard.tail.wrapping_sub(start_tail);
                }
                in_window = 0;
            }
            let Some(item) = iter.next() else {
                break;
            };
            // SAFETY: `tail - head < capacity` guarantees slot `tail & mask` is exclusively ours.
            unsafe {
                self.buffer[guard.tail & self.mask]
                    .get()
                    .write(MaybeUninit::new(item));
            }
            guard.tail = guard.tail.wrapping_add(1);
            in_window += 1;
        }

        let total = guard.tail.wrapping_sub(start_tail);
        drop(guard);
        total
    }

    /// Wait-free single-consumer pop.
    ///
    /// # Safety
    /// Caller must ensure at most one thread executes `pop_unchecked` or
    /// `pop_bulk_unchecked` concurrently on this ring.
    #[inline]
    pub unsafe fn pop_unchecked(&self) -> Option<T> {
        let head = self.cons.head.load(Ordering::Relaxed);
        // SAFETY: Single-consumer contract grants exclusive access to `cached_tail`.
        let cached_tail = unsafe { &mut *self.cons.cached_tail.get() };
        if head == *cached_tail {
            *cached_tail = self.prod.tail.load(Ordering::Acquire);
            if head == *cached_tail {
                return None;
            }
        }
        // SAFETY: `head != tail` (synchronized via Acquire on `tail`), so slot
        // `head & mask` was initialized by the producer and won't be overwritten
        // until we advance `head` with Release.
        let val = unsafe { self.buffer[head & self.mask].get().read().assume_init() };
        self.cons
            .head
            .store(head.wrapping_add(1), Ordering::Release);
        Some(val)
    }

    /// Wait-free single-consumer bulk pop appending up to `max` items into `out`.
    ///
    /// # Safety
    /// Caller must ensure single-consumer exclusive access.
    pub unsafe fn pop_bulk_unchecked(&self, out: &mut Vec<T>, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        let mut head = self.cons.head.load(Ordering::Relaxed);
        // SAFETY: Single-consumer contract grants exclusive access to `cached_tail`.
        let cached_tail = unsafe { &mut *self.cons.cached_tail.get() };
        let mut avail = cached_tail.wrapping_sub(head);
        if avail < max {
            *cached_tail = self.prod.tail.load(Ordering::Acquire);
            avail = cached_tail.wrapping_sub(head);
            if avail == 0 {
                return 0;
            }
        }

        let take = avail.min(max);
        out.reserve(take);
        for _ in 0..take {
            // SAFETY: `take <= avail`, so every slot in `head..head+take` is initialized.
            let val = unsafe { self.buffer[head & self.mask].get().read().assume_init() };
            out.push(val);
            head = head.wrapping_add(1);
        }
        self.cons.head.store(head, Ordering::Release);
        take
    }
}

impl<T> Drop for SpscRing<T> {
    fn drop(&mut self) {
        let mut head = *self.cons.head.get_mut();
        let tail = *self.prod.tail.get_mut();
        while head != tail {
            // SAFETY: Unique `&mut self` guarantees no concurrent threads; all
            // slots in `head..tail` are initialized and dropped exactly once.
            unsafe {
                self.buffer[head & self.mask]
                    .get()
                    .read()
                    .assume_init_drop();
            }
            head = head.wrapping_add(1);
        }
    }
}

/// Safe single-producer half of an [`SpscRing`].
pub struct SpscProducer<T> {
    ring: std::sync::Arc<SpscRing<T>>,
}

/// Safe single-consumer half of an [`SpscRing`].
pub struct SpscConsumer<T> {
    ring: std::sync::Arc<SpscRing<T>>,
}

impl<T> SpscProducer<T> {
    /// Pushes a single item into the ring buffer, returning `Err(PushError::Full(item))`
    /// if the ring is full.
    #[inline]
    pub fn push(&mut self, item: T) -> Result<(), PushError<T>> {
        // SAFETY: Unique ownership of `SpscProducer` (`&mut self`) guarantees
        // single-producer exclusion.
        unsafe { self.ring.push_unchecked(item) }
    }

    /// Pushes items from `iter` in a single amortized release, returning how
    /// many items were enqueued.
    #[inline]
    pub fn push_bulk<I: IntoIterator<Item = T>>(&mut self, iter: I) -> usize {
        // SAFETY: `&mut self` guarantees single-producer exclusion.
        unsafe { self.ring.push_bulk_unchecked(iter) }
    }

    /// Returns the ring's fixed capacity.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    /// Returns the approximate number of items queued.
    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// Returns `true` if the ring appears empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }
}

impl<T> SpscConsumer<T> {
    /// Pops a single item in strict FIFO order, or returns `None` if empty.
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        // SAFETY: Unique ownership of `SpscConsumer` (`&mut self`) guarantees
        // single-consumer exclusion.
        unsafe { self.ring.pop_unchecked() }
    }

    /// Pops up to `max` items into `out` in strict FIFO order with a single
    /// release store.
    #[inline]
    pub fn pop_bulk(&mut self, out: &mut Vec<T>, max: usize) -> usize {
        // SAFETY: `&mut self` guarantees single-consumer exclusion.
        unsafe { self.ring.pop_bulk_unchecked(out, max) }
    }

    /// Returns the ring's fixed capacity.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    /// Returns the approximate number of items queued.
    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// Returns `true` if the ring appears empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }
}
