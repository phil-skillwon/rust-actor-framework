//! High-performance lock-free concurrent queue infrastructure for RAF.
//!
//! Inspired by Cameron Desrochers' C++ `concurrentqueue`
//! (`concurrentqueue.h`, `blockingconcurrentqueue.h`, `lightweightsemaphore.h`)
//! together with classic wait-free/lock-free ring buffers, implemented from
//! scratch in zero-dependency Rust and verified under Miri (Stacked Borrows,
//! Tree Borrows, and Strict Provenance).
//!
//! # Provided Data Structures
//!
//! - [`SpscRing<T>`]: Wait-free bounded single-producer single-consumer ring
//!   buffer with cached remote indices (zero atomic RMWs on the fast path).
//!   Ideal for dedicated point-to-point streams, `BlockingActor` bridges, and
//!   external event-loop companions.
//! - [`BoundedMpmcRing<T>`]: Lock-free bounded multi-producer multi-consumer
//!   ring buffer (Vyukov turn-sequence algorithm). Preserves **strict global
//!   linearizable FIFO** with zero heap allocations after construction.
//! - [`ShardedMpsc<T>`]: Unbounded lock-free multi-producer single-consumer
//!   queue with per-producer SPSC sub-queues, 32-slot contiguous blocks,
//!   ABA-safe refcounted block recycling, implicit thread-local hashing, and
//!   explicit [`MpscProducerToken`]s (for cross-thread causal FIFO).
//! - [`ShardedMpmc<T>`]: Unbounded lock-free multi-producer multi-consumer
//!   queue faithfully mirroring C++ `concurrentqueue`'s per-producer sub-queues,
//!   circular `BlockIndex`, optimistic dequeue/overcommit protocol, ABA-safe
//!   `FreeList`, [`MpmcProducerToken`], [`MpmcConsumerToken`], and bulk
//!   enqueue/dequeue APIs.
//! - [`LightweightSemaphore`] & [`BlockingQueue<T>`]: Partial-spinning hybrid
//!   semaphore and blocking MPMC queue wrapper (`wait_pop`, `wait_pop_timeout`,
//!   `wait_pop_bulk`, and clean `close()` wakeup).

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) mod free_list;
pub(crate) mod thread_exit;

pub mod blocking_queue;
pub mod mpmc_ring;
pub mod semaphore;
pub mod sharded_mpmc;
pub mod sharded_mpsc;
pub mod spsc_ring;

pub use blocking_queue::BlockingQueue;
pub use mpmc_ring::{BoundedMpmcRing, MAX_MPMC_RING_CAPACITY};
pub use semaphore::LightweightSemaphore;
pub use sharded_mpmc::{MpmcConsumerToken, MpmcProducerToken, ShardedMpmc};
pub use sharded_mpsc::{
    MpscProducerToken, ShardedMpsc, ShardedMpscDedicatedSender, ShardedMpscReceiver,
    ShardedMpscSender,
};
pub use spsc_ring::{MAX_SPSC_RING_CAPACITY, SpscConsumer, SpscProducer, SpscRing};

/// Default number of contiguous element slots per block in sharded queues
/// (matching `ConcurrentQueueDefaultTraits::BLOCK_SIZE = 32`).
pub const DEFAULT_BLOCK_SIZE: usize = 32;

/// Error returned when a bounded or closable lock-free queue rejects a push.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PushError<T> {
    /// Bounded ring buffer is currently at capacity; returns the unpushed item.
    Full(T),
    /// Queue has been closed; returns the unpushed item.
    Closed(T),
}

impl<T> PushError<T> {
    /// Unwraps and returns the rejected item.
    #[inline]
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(v) | Self::Closed(v) => v,
        }
    }

    /// Returns `true` if the error was caused by bounded capacity saturation.
    #[inline]
    pub const fn is_full(&self) -> bool {
        matches!(self, Self::Full(_))
    }

    /// Returns `true` if the error was caused by the queue being closed.
    #[inline]
    pub const fn is_closed(&self) -> bool {
        matches!(self, Self::Closed(_))
    }
}

impl<T> fmt::Debug for PushError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("PushError::Full(..)"),
            Self::Closed(_) => f.write_str("PushError::Closed(..)"),
        }
    }
}

impl<T> fmt::Display for PushError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("lock-free queue is full"),
            Self::Closed(_) => f.write_str("lock-free queue is closed"),
        }
    }
}

impl<T> std::error::Error for PushError<T> {}

/// Cache-line-padded wrapper isolating hot atomics from false sharing.
#[repr(align(64))]
#[derive(Debug, Default)]
pub(crate) struct CachePadded<T>(pub(crate) T);

impl<T> CachePadded<T> {
    #[inline]
    pub(crate) const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for CachePadded<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// Upper ceiling keeping thread UIDs disjoint from `ProducerHash` sentinel keys
/// (`CLAIMING_TID = u64::MAX - 1`, `TOMBSTONE_TID = u64::MAX`).
pub(crate) const MAX_VALID_THREAD_UID: u64 = u64::MAX - 2;

static NEXT_THREAD_UID: AtomicU64 = AtomicU64::new(1);

#[inline]
fn alloc_next_thread_uid() -> u64 {
    let id = NEXT_THREAD_UID.fetch_add(1, Ordering::Relaxed);
    assert!(
        id > 0 && id <= MAX_VALID_THREAD_UID,
        "thread UID counter exhausted reserved ProducerHash sentinel range"
    );
    id
}

thread_local! {
    static THREAD_UID: u64 = alloc_next_thread_uid();
}

/// Returns a process-unique, monotonically increasing non-zero ID for the
/// calling OS thread if TLS is still alive, or `None` when invoked during OS
/// thread-local teardown.
#[inline]
pub(crate) fn try_current_thread_uid() -> Option<u64> {
    THREAD_UID.try_with(|id| *id).ok()
}

/// Returns a process-unique, monotonically increasing non-zero ID for the
/// calling OS thread (never recycled after thread exit), falling back to a
/// fresh monotonic ID without panicking during TLS destruction.
#[allow(dead_code)]
#[inline]
pub(crate) fn current_thread_uid() -> u64 {
    try_current_thread_uid().unwrap_or_else(alloc_next_thread_uid)
}

/// Exact 64-bit Murmur3 `fmix64` finalizer (mirroring `concurrentqueue.h`).
#[inline]
pub(crate) fn hash_thread_uid(mut x: u64) -> usize {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^= x >> 33;
    x as usize
}

/// Wrap-around-safe unsigned modular less-than comparison (`a < b` mod 2^W).
#[inline]
pub(crate) const fn circular_less_than(a: usize, b: usize) -> bool {
    (a.wrapping_sub(b) as isize) < 0
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;

    use super::*;

    struct DropCounted {
        seq: usize,
        drops: Arc<AtomicUsize>,
    }

    impl DropCounted {
        fn new(_producer: usize, seq: usize, drops: Arc<AtomicUsize>) -> Self {
            Self { seq, drops }
        }
    }

    impl Drop for DropCounted {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn spsc_ring_single_bulk_wrap_and_drop_no_leaks() {
        let (mut tx, mut rx) = SpscRing::<DropCounted>::channel(4);
        assert_eq!(tx.capacity(), 4);
        assert!(tx.is_empty());
        assert!(rx.is_empty());

        let drops = Arc::new(AtomicUsize::new(0));
        for i in 0..4 {
            tx.push(DropCounted::new(0, i, Arc::clone(&drops))).unwrap();
        }
        // Full rejection returns inner item cleanly
        let rejected = tx
            .push(DropCounted::new(0, 99, Arc::clone(&drops)))
            .unwrap_err();
        assert!(rejected.is_full());
        assert!(!rejected.is_closed());
        drop(rejected.into_inner());
        assert_eq!(drops.load(Ordering::Relaxed), 1);

        // Strict FIFO pop + bulk wrap-around
        assert_eq!(rx.pop().unwrap().seq, 0);
        assert_eq!(rx.pop().unwrap().seq, 1);
        let pushed = tx.push_bulk((10..12).map(|i| DropCounted::new(0, i, Arc::clone(&drops))));
        assert_eq!(pushed, 2);
        let mut out = Vec::new();
        assert_eq!(rx.pop_bulk(&mut out, 8), 4);
        let seqs: Vec<usize> = out.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![2, 3, 10, 11]);
        drop(out);

        // Verify `push_bulk` stops BEFORE consuming the overflow item from `&mut iter`
        let mut excess_iter = 100..106usize;
        let (mut tx_small, mut rx_small) = SpscRing::<usize>::channel(4);
        assert_eq!(tx_small.push_bulk(&mut excess_iter), 4);
        assert_eq!(excess_iter.collect::<Vec<_>>(), vec![104, 105]);
        let mut got_small = Vec::new();
        assert_eq!(rx_small.pop_bulk(&mut got_small, 8), 4);
        assert_eq!(got_small, vec![100, 101, 102, 103]);

        // Concurrent SPSC transfer across two threads (Miri-friendly size)
        let (mut p, mut c) = SpscRing::<usize>::channel(16);
        let total = 256usize;
        let producer = thread::spawn(move || {
            for i in 0..total {
                while p.push(i).is_err() {
                    thread::yield_now();
                }
            }
        });
        let mut expected = 0usize;
        while expected < total {
            if let Some(v) = c.pop() {
                assert_eq!(v, expected);
                expected += 1;
            } else {
                thread::yield_now();
            }
        }
        producer.join().unwrap();

        // Remaining items on drop are properly dropped once
        let drops2 = Arc::new(AtomicUsize::new(0));
        {
            let (mut tx2, _rx2) = SpscRing::<DropCounted>::channel(8);
            for i in 0..5 {
                tx2.push(DropCounted::new(0, i, Arc::clone(&drops2)))
                    .unwrap();
            }
        }
        assert_eq!(drops2.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn bounded_mpmc_ring_strict_fifo_concurrent_and_close_drain() {
        let ring = Arc::new(BoundedMpmcRing::<(usize, usize)>::with_capacity(16));
        assert_eq!(ring.capacity(), 16);
        assert!(ring.is_empty());

        let producers = 4usize;
        let consumers = 2usize;
        let per_prod = 64usize;
        let total = producers * per_prod;
        let barrier = Arc::new(Barrier::new(producers + consumers));

        let p_handles: Vec<_> = (0..producers)
            .map(|pid| {
                let r = Arc::clone(&ring);
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    for seq in 0..per_prod {
                        while r.try_push((pid, seq)).is_err() {
                            thread::yield_now();
                        }
                    }
                })
            })
            .collect();

        let consumed = Arc::new(AtomicUsize::new(0));
        let c_handles: Vec<_> = (0..consumers)
            .map(|_| {
                let r = Arc::clone(&ring);
                let b = Arc::clone(&barrier);
                let cnt = Arc::clone(&consumed);
                thread::spawn(move || {
                    b.wait();
                    let mut local = Vec::new();
                    while cnt.load(Ordering::Relaxed) < total {
                        if let Some(v) = r.try_pop() {
                            local.push(v);
                            cnt.fetch_add(1, Ordering::Relaxed);
                        } else {
                            thread::yield_now();
                        }
                    }
                    local
                })
            })
            .collect();

        for h in p_handles {
            h.join().unwrap();
        }
        let mut all = Vec::with_capacity(total);
        for h in c_handles {
            all.extend(h.join().unwrap());
        }
        assert_eq!(all.len(), total);
        all.sort_unstable();
        for pid in 0..producers {
            for seq in 0..per_prod {
                assert_eq!(all[pid * per_prod + seq], (pid, seq));
            }
        }

        // Close & drain drops remaining items cleanly
        let drops = Arc::new(AtomicUsize::new(0));
        let r2 = BoundedMpmcRing::with_capacity(8);
        for i in 0..5 {
            r2.try_push(DropCounted::new(0, i, Arc::clone(&drops)))
                .unwrap();
        }
        assert_eq!(r2.close_and_drain(), 5);
        assert_eq!(drops.load(Ordering::Relaxed), 5);
        assert!(r2.is_closed());
        let err = r2
            .try_push(DropCounted::new(0, 9, Arc::clone(&drops)))
            .unwrap_err();
        assert!(err.is_closed());
        drop(err.into_inner());
        assert_eq!(drops.load(Ordering::Relaxed), 6);
    }

    #[test]
    fn sharded_mpsc_implicit_hash_resize_dedicated_token_fifo_and_drop() {
        let (tx, mut rx) = ShardedMpsc::<(usize, usize)>::channel();

        // 1. Dedicated sender preserves 100% strict FIFO even when moved across OS threads!
        let mut dedicated = tx.dedicated_sender();
        let dedicated = thread::spawn(move || {
            for seq in 0..40 {
                dedicated.push((99, seq)).unwrap();
            }
            dedicated
        })
        .join()
        .unwrap();
        let mut dedicated = thread::spawn(move || {
            let mut d = dedicated;
            assert_eq!(d.push_bulk((40..80).map(|seq| (99, seq))), 40);
            d
        })
        .join()
        .unwrap();
        let _ = dedicated.push((99, 80));

        let mut got = Vec::new();
        assert_eq!(rx.pop_bulk(&mut got, 100), 81);
        for (idx, (pid, seq)) in got.into_iter().enumerate() {
            assert_eq!((pid, seq), (99, idx));
        }

        // 2. 10 concurrent implicit producers (> 8 triggers hash resize 16 -> 32)
        //    pushing 70 items each (> 2 blocks triggers FreeList recycling)
        let producers = 10usize;
        let per_prod = 70usize;
        let barrier = Arc::new(Barrier::new(producers + 1));
        let hs: Vec<_> = (0..producers)
            .map(|pid| {
                let s = tx.clone();
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    for seq in 0..per_prod {
                        s.push((pid, seq)).unwrap();
                    }
                })
            })
            .collect();

        barrier.wait();
        let mut last_seq = vec![None::<usize>; producers];
        let mut seen = 0usize;
        while seen < producers * per_prod {
            if let Some((pid, seq)) = rx.pop() {
                if let Some(prev) = last_seq[pid] {
                    assert_eq!(seq, prev + 1, "per-producer FIFO violated");
                } else {
                    assert_eq!(seq, 0);
                }
                last_seq[pid] = Some(seq);
                seen += 1;
            } else {
                thread::yield_now();
            }
        }
        for h in hs {
            h.join().unwrap();
        }
        assert!(rx.pop().is_none());

        // 3. Drop of non-empty queue drops every remaining item cleanly
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let mut q = ShardedMpsc::<DropCounted>::new();
            {
                let mut tok = q.producer_token();
                for i in 0..75 {
                    tok.push(DropCounted::new(0, i, Arc::clone(&drops)))
                        .unwrap();
                }
            }
            for _ in 0..35 {
                let _ = q.pop();
            }
        }
        assert_eq!(drops.load(Ordering::Relaxed), 75);
    }

    #[test]
    fn sharded_mpmc_multi_producer_multi_consumer_tokens_bulk_and_block_index_growth() {
        let q = Arc::new(ShardedMpmc::<(usize, usize)>::new());

        // 1. Exercise single-producer block-index growth (> 32 blocks = > 1024 items
        //    in flight simultaneously!) and explicit producer/consumer token bulk ops.
        {
            let mut ptok = q.producer_token();
            let total_burst = 1100usize; // > 32 * 32 = 1024 -> forces BlockIndexHeader resize 32 -> 64!
            assert_eq!(
                ptok.push_bulk((0..total_burst).map(|i| (0, i))),
                total_burst
            );
            assert_eq!(q.size_approx(), total_burst);

            let mut ctok = q.consumer_token();
            let mut drained = Vec::new();
            while drained.len() < total_burst {
                let n = ctok.try_pop_bulk(&mut drained, 73);
                assert!(n > 0);
            }
            assert_eq!(drained.len(), total_burst);
            for (i, v) in drained.into_iter().enumerate() {
                assert_eq!(v, (0, i));
            }
            assert!(ctok.try_pop().is_none());
        }

        // 2. Concurrent MPMC stress: 4 producers × 80 items drained by 3 consumers
        //    (mix of heuristic `try_pop` and explicit `MpmcConsumerToken`)
        let producers = 4usize;
        let consumers = 3usize;
        let per_prod = 80usize;
        let total = producers * per_prod;
        let barrier = Arc::new(Barrier::new(producers + consumers));
        let done = Arc::new(AtomicUsize::new(0));

        let p_hs: Vec<_> = (0..producers)
            .map(|pid| {
                let q = Arc::clone(&q);
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    if pid % 2 == 0 {
                        for seq in 0..per_prod {
                            q.push((pid, seq)).unwrap();
                        }
                    } else {
                        let mut tok = q.producer_token();
                        for seq in 0..per_prod {
                            tok.push((pid, seq)).unwrap();
                        }
                    }
                })
            })
            .collect();

        let c_hs: Vec<_> = (0..consumers)
            .map(|cid| {
                let q = Arc::clone(&q);
                let b = Arc::clone(&barrier);
                let d = Arc::clone(&done);
                thread::spawn(move || {
                    b.wait();
                    let mut ctok = q.consumer_token();
                    let mut out = Vec::new();
                    while d.load(Ordering::Relaxed) < total {
                        if cid == 0 {
                            let n = ctok.try_pop_bulk(&mut out, 8);
                            if n > 0 {
                                d.fetch_add(n, Ordering::Relaxed);
                            } else {
                                thread::yield_now();
                            }
                        } else if cid == 1 {
                            if let Some(v) = ctok.try_pop() {
                                out.push(v);
                                d.fetch_add(1, Ordering::Relaxed);
                            } else {
                                thread::yield_now();
                            }
                        } else if let Some(v) = q.try_pop() {
                            out.push(v);
                            d.fetch_add(1, Ordering::Relaxed);
                        } else {
                            thread::yield_now();
                        }
                    }
                    out
                })
            })
            .collect();

        for h in p_hs {
            h.join().unwrap();
        }
        let mut all = Vec::with_capacity(total);
        for h in c_hs {
            all.extend(h.join().unwrap());
        }
        assert_eq!(all.len(), total);
        all.sort_unstable();
        for pid in 0..producers {
            for seq in 0..per_prod {
                assert_eq!(all[pid * per_prod + seq], (pid, seq));
            }
        }

        // 3. Non-empty drop cleanly destroys remaining items across multiple blocks
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let q2 = ShardedMpmc::<DropCounted>::new();
            for i in 0..70 {
                q2.push(DropCounted::new(0, i, Arc::clone(&drops))).unwrap();
            }
            for _ in 0..20 {
                let _ = q2.try_pop();
            }
        }
        assert_eq!(drops.load(Ordering::Relaxed), 70);
    }

    #[test]
    fn blocking_queue_and_lightweight_semaphore_wait_timeout_bulk_and_close() {
        // 1. LightweightSemaphore direct timeout & bulk permit checks
        let sem = LightweightSemaphore::new(0, 64);
        assert_eq!(sem.available_approx(), 0);
        assert!(!sem.try_wait());
        assert!(!sem.wait_timeout(Duration::from_millis(5)));
        assert_eq!(sem.wait_many_timeout(4, Duration::from_millis(5)), 0);
        sem.signal(3);
        assert_eq!(sem.available_approx(), 3);
        assert_eq!(sem.try_wait_many(2), 2);
        assert!(sem.try_wait());
        assert!(!sem.try_wait());

        // 2. BlockingQueue concurrent producers + blocking consumers + close wakeup
        let bq = Arc::new(BlockingQueue::<usize>::with_max_spins(64));
        assert!(bq.wait_pop_timeout(Duration::from_millis(5)).is_none());

        let total = 120usize;
        let q_prod = Arc::clone(&bq);
        let producer = thread::spawn(move || {
            for i in 0..40 {
                q_prod.push(i).unwrap();
            }
            assert_eq!(q_prod.push_bulk(40..80), 40);
            let mut ptok = q_prod.producer_token();
            assert_eq!(q_prod.push_bulk_with_token(&mut ptok, 80..total), 40);
            q_prod.close();
        });

        let c1_q = Arc::clone(&bq);
        let c1 = thread::spawn(move || {
            let mut got = Vec::new();
            let mut ctok = c1_q.consumer_token();
            while let Some(v) = c1_q.wait_pop_with_token(&mut ctok) {
                got.push(v);
            }
            got
        });

        let c2_q = Arc::clone(&bq);
        let c2 = thread::spawn(move || {
            let mut got = Vec::new();
            loop {
                let n = c2_q.wait_pop_bulk(&mut got, 16);
                if n == 0 {
                    break;
                }
            }
            got
        });

        producer.join().unwrap();
        let mut all = c1.join().unwrap();
        all.extend(c2.join().unwrap());
        all.sort_unstable();
        assert_eq!(all, (0..total).collect::<Vec<_>>());
        assert!(bq.is_closed());
        assert!(bq.push(999).unwrap_err().is_closed());
    }

    #[test]
    fn sharded_mpsc_and_mpmc_reclaim_subqueues_on_short_lived_thread_exit_and_token_drop() {
        // 1. Sequential short-lived OS threads -> subqueue_count stays EXACTLY 1!
        let mpsc_q = Arc::new(ShardedMpsc::<usize>::new());
        let mpmc_q = Arc::new(ShardedMpmc::<usize>::new());
        for wave in 0..20usize {
            let q1 = Arc::clone(&mpsc_q);
            let q2 = Arc::clone(&mpmc_q);
            thread::spawn(move || {
                for j in 0..5usize {
                    let v = wave * 10 + j;
                    q1.push(v).unwrap();
                    q2.push(v).unwrap();
                }
            })
            .join()
            .unwrap();
        }
        assert_eq!(mpsc_q.subqueue_count(), 1);
        assert_eq!(mpmc_q.subqueue_count(), 1);

        let mut got_mpsc = Vec::new();
        let mut got_mpmc = Vec::new();
        let mut mpsc_owned = Arc::try_unwrap(mpsc_q).ok().expect("sole owner");
        while let Some(v) = mpsc_owned.pop() {
            got_mpsc.push(v);
        }
        while let Some(v) = mpmc_q.try_pop() {
            got_mpmc.push(v);
        }
        assert_eq!(got_mpsc.len(), 100);
        assert_eq!(got_mpmc.len(), 100);

        // 2. Concurrent waves of short-lived OS threads -> bounded by peak concurrency (4),
        //    NOT total historical threads (12)!
        let wave_mpsc = Arc::new(ShardedMpsc::<usize>::new());
        let wave_mpmc = Arc::new(ShardedMpmc::<usize>::new());
        for w in 0..3usize {
            let bar = Arc::new(Barrier::new(4));
            let hs: Vec<_> = (0..4usize)
                .map(|t| {
                    let q1 = Arc::clone(&wave_mpsc);
                    let q2 = Arc::clone(&wave_mpmc);
                    let b = Arc::clone(&bar);
                    thread::spawn(move || {
                        b.wait();
                        for i in 0..8usize {
                            let val = w * 100 + t * 10 + i;
                            q1.push(val).unwrap();
                            q2.push(val).unwrap();
                        }
                    })
                })
                .collect();
            for h in hs {
                h.join().unwrap();
            }
        }
        assert!(wave_mpsc.subqueue_count() <= 4);
        assert!(wave_mpmc.subqueue_count() <= 4);
        let mut cnt1 = 0usize;
        let mut wave_mpsc_owned = Arc::try_unwrap(wave_mpsc).ok().expect("sole owner");
        while wave_mpsc_owned.pop().is_some() {
            cnt1 += 1;
        }
        let mut cnt2 = 0usize;
        while wave_mpmc.try_pop().is_some() {
            cnt2 += 1;
        }
        assert_eq!(cnt1, 96);
        assert_eq!(cnt2, 96);

        // 3. Queue dropped BEFORE producer OS thread exits + queue MOVED by value
        //    after producer push (must have ZERO UAF / ZERO dangling pointer under Miri!).
        let q_drop_early = Arc::new(ShardedMpsc::<usize>::new());
        let q_move = Arc::new(ShardedMpmc::<usize>::new());
        let (pushed_tx, pushed_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();

        let t_handle = {
            let q1 = Arc::clone(&q_drop_early);
            let q2 = Arc::clone(&q_move);
            thread::spawn(move || {
                q1.push(111).unwrap();
                q2.push(222).unwrap();
                drop(q1);
                drop(q2);
                pushed_tx.send(()).unwrap();
                // Stay alive until main drops `q_drop_early` and moves `q_move`!
                exit_rx.recv().unwrap();
            })
        };
        pushed_rx.recv().unwrap();

        // 3a. Drop `q_drop_early` completely while the producer thread is STILL ALIVE.
        drop(q_drop_early);

        // 3b. Unwrap `q_move` and move it to a brand-new heap location while producer is alive!
        let moved_box = Box::new(Arc::try_unwrap(q_move).ok().expect("sole owner"));
        // Now allow the producer thread to exit and run its `ThreadExitList::drop`!
        exit_tx.send(()).unwrap();
        t_handle.join().unwrap();

        // After producer exited, a brand-new thread should cleanly reclaim `moved_box`'s sub-queue!
        let moved_arc = Arc::new(*moved_box);
        let ma = Arc::clone(&moved_arc);
        thread::spawn(move || {
            ma.push(333).unwrap();
        })
        .join()
        .unwrap();
        assert_eq!(moved_arc.subqueue_count(), 1);
        let mut vals = Vec::new();
        while let Some(v) = moved_arc.try_pop() {
            vals.push(v);
        }
        vals.sort_unstable();
        assert_eq!(vals, vec![222, 333]);

        // 4. Explicit token / dedicated sender drop recycles sub-queues cleanly!
        let (tx, mut rx) = ShardedMpsc::<usize>::channel();
        for i in 0..10usize {
            let mut ded = tx.dedicated_sender();
            ded.push(i).unwrap();
        }
        let mut tok_vals = Vec::new();
        while let Some(v) = rx.pop() {
            tok_vals.push(v);
        }
        assert_eq!(tok_vals, (0..10usize).collect::<Vec<_>>());

        let mpmc_tok_q = ShardedMpmc::<usize>::new();
        for i in 0..10usize {
            let mut ptok = mpmc_tok_q.producer_token();
            ptok.push(i).unwrap();
        }
        assert_eq!(mpmc_tok_q.subqueue_count(), 1);
        let mut got = Vec::new();
        while let Some(v) = mpmc_tok_q.try_pop() {
            got.push(v);
        }
        assert_eq!(got, (0..10usize).collect::<Vec<_>>());
    }

    #[test]
    fn bug01_and_perf04_five_thousand_short_lived_thread_waves_keep_exact_heap_bytes_constant() {
        let waves = if cfg!(miri) { 48usize } else { 5_000usize };
        let (mpsc_tx, mut mpsc_rx) = ShardedMpsc::<usize>::channel();
        let mpmc_q = Arc::new(ShardedMpmc::<usize>::new());

        // Warm up 36 waves (> BLOCK_SIZE = 32) so the initial 16-slot ProducerHash,
        // 1 SubQueue, and the steady-state 2-block SPSC ping-pong pair are warm.
        for warm in 0..36usize {
            let q1 = mpsc_tx.clone();
            let q2 = Arc::clone(&mpmc_q);
            thread::spawn(move || {
                q1.push(warm).unwrap();
                q2.push(warm).unwrap();
            })
            .join()
            .unwrap();
            assert_eq!(mpsc_rx.pop(), Some(warm));
            assert_eq!(mpmc_q.try_pop(), Some(warm));
        }
        assert!(!mpsc_rx.has_items());
        assert!(!mpmc_q.has_items());

        let baseline_mpsc_bytes = mpsc_rx.exact_heap_bytes();
        let baseline_mpmc_bytes = mpmc_q.exact_heap_bytes();
        assert!(baseline_mpsc_bytes > 0);
        assert!(baseline_mpmc_bytes > 0);

        // Run 5,000 waves of short-lived OS threads pushing and exiting!
        // Prior to `BUG-01`, `ProducerHash` doubled continuously (`16 -> 32 -> 64 -> ... -> 8192`).
        // With `BUG-01` + `PERF-04`, BOTH `subqueue_count()` AND `exact_heap_bytes()` MUST remain
        // 100% constant (`0` bytes growth)!
        for w in 1..=waves {
            let q1 = mpsc_tx.clone();
            let q2 = Arc::clone(&mpmc_q);
            thread::spawn(move || {
                q1.push(w).unwrap();
                q2.push(w).unwrap();
            })
            .join()
            .unwrap();
            assert_eq!(mpsc_rx.pop(), Some(w));
            assert_eq!(mpmc_q.try_pop(), Some(w));
        }

        assert_eq!(mpsc_rx.subqueue_count(), 1);
        assert_eq!(mpmc_q.subqueue_count(), 1);
        assert_eq!(
            mpsc_rx.exact_heap_bytes(),
            baseline_mpsc_bytes,
            "ShardedMpsc leaked ProducerHash / subqueue memory across {waves} short-lived threads"
        );
        assert_eq!(
            mpmc_q.exact_heap_bytes(),
            baseline_mpmc_bytes,
            "ShardedMpmc leaked ProducerHash / subqueue memory across {waves} short-lived threads"
        );
        assert!(!mpsc_rx.has_items());
        assert!(!mpmc_q.has_items());
    }

    #[test]
    fn sharded_mpmc_tokenless_rotating_cursor_fairness_and_bulk() {
        let q = Arc::new(ShardedMpmc::<(usize, usize)>::new());
        let producers = 6usize;
        let per_prod = 40usize;
        let total = producers * per_prod;
        let bar = Arc::new(Barrier::new(producers + 1));

        let hs: Vec<_> = (0..producers)
            .map(|pid| {
                let q = Arc::clone(&q);
                let b = Arc::clone(&bar);
                thread::spawn(move || {
                    b.wait();
                    for seq in 0..per_prod {
                        q.push((pid, seq)).unwrap();
                    }
                })
            })
            .collect();

        bar.wait();
        let mut seen = Vec::with_capacity(total);
        let mut bulk_buf = Vec::with_capacity(16);
        while seen.len() < total {
            if seen.len() % 3 == 0 {
                bulk_buf.clear();
                let n = q.try_pop_bulk(&mut bulk_buf, 8);
                if n > 0 {
                    seen.append(&mut bulk_buf);
                } else {
                    thread::yield_now();
                }
            } else if let Some(v) = q.try_pop() {
                seen.push(v);
            } else {
                thread::yield_now();
            }
        }
        for h in hs {
            h.join().unwrap();
        }
        assert!(q.try_pop().is_none());

        // Verify exact zero-loss & per-producer FIFO preservation!
        let mut last = vec![None::<usize>; producers];
        for (pid, seq) in seen {
            if let Some(prev) = last[pid] {
                assert_eq!(seq, prev + 1);
            } else {
                assert_eq!(seq, 0);
            }
            last[pid] = Some(seq);
        }
        assert!(last.into_iter().all(|v| v == Some(per_prod - 1)));
    }

    #[test]
    fn push_bulk_panicking_iterator_zero_ub_and_zero_leaks() {
        struct PanicAfterIter {
            next_id: usize,
            panic_at: usize,
            drops: Arc<AtomicUsize>,
        }
        impl Iterator for PanicAfterIter {
            type Item = DropCounted;
            fn next(&mut self) -> Option<Self::Item> {
                if self.next_id == self.panic_at {
                    panic!("injected iterator panic in push_bulk");
                }
                let id = self.next_id;
                self.next_id += 1;
                Some(DropCounted::new(0, id, Arc::clone(&self.drops)))
            }
        }

        // 1. SpscRing push_bulk panic safety
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let (mut prod, mut cons) = SpscRing::<DropCounted>::channel(16);
            let d = Arc::clone(&drops);
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _ = prod.push_bulk(PanicAfterIter {
                    next_id: 0,
                    panic_at: 5,
                    drops: d,
                });
            }));
            assert!(res.is_err());
            let mut got = Vec::new();
            while let Some(item) = cons.pop() {
                got.push(item.seq);
            }
            assert_eq!(got, vec![0, 1, 2, 3, 4]);
        }
        assert_eq!(drops.load(Ordering::SeqCst), 5);

        // 2. ShardedMpsc push_bulk panic safety (crossing a 32-slot block boundary!)
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let (tx, mut rx) = ShardedMpsc::<DropCounted>::channel();
            let d = Arc::clone(&drops);
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = tx.push_bulk(PanicAfterIter {
                    next_id: 0,
                    panic_at: 40,
                    drops: d,
                });
            }));
            assert!(res.is_err());
            let mut got = Vec::new();
            while let Some(item) = rx.pop() {
                got.push(item.seq);
            }
            assert_eq!(got, (0..40).collect::<Vec<_>>());
        }
        assert_eq!(drops.load(Ordering::SeqCst), 40);

        // 3. ShardedMpmc push_bulk panic safety (crossing a 32-slot block boundary!)
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let q = ShardedMpmc::<DropCounted>::new();
            let d = Arc::clone(&drops);
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = q.push_bulk(PanicAfterIter {
                    next_id: 0,
                    panic_at: 40,
                    drops: d,
                });
            }));
            assert!(res.is_err());
            let mut got = Vec::new();
            while let Some(item) = q.try_pop() {
                got.push(item.seq);
            }
            assert_eq!(got, (0..40).collect::<Vec<_>>());
        }
        assert_eq!(drops.load(Ordering::SeqCst), 40);
    }

    #[test]
    fn blocking_queue_close_unblocks_wait_pop_bulk_usize_max() {
        let bq = Arc::new(BlockingQueue::<usize>::with_max_spins(8));
        for i in 0..5 {
            bq.push(i).unwrap();
        }
        let consumers = 4usize;
        let ready = Arc::new(Barrier::new(consumers + 1));
        let popped = Arc::new(AtomicUsize::new(0));
        let hs: Vec<_> = (0..consumers)
            .map(|idx| {
                let q = Arc::clone(&bq);
                let r = Arc::clone(&ready);
                let p = Arc::clone(&popped);
                thread::spawn(move || {
                    r.wait();
                    let mut buf = Vec::new();
                    loop {
                        if idx % 2 == 0 {
                            buf.clear();
                            let n = q.wait_pop_bulk(&mut buf, usize::MAX);
                            if n == 0 {
                                break;
                            }
                            p.fetch_add(n, Ordering::Relaxed);
                        } else if q.wait_pop().is_some() {
                            p.fetch_add(1, Ordering::Relaxed);
                        } else {
                            break;
                        }
                    }
                })
            })
            .collect();

        ready.wait();
        thread::yield_now();
        bq.close();

        for h in hs {
            h.join().expect("consumer must exit cleanly on close");
        }
        assert_eq!(popped.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn close_and_drain_zero_stranding_under_concurrent_push() {
        // 1. BoundedMpmcRing concurrent push vs close_and_drain_with
        let drops = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(AtomicUsize::new(0));
        {
            let ring = Arc::new(BoundedMpmcRing::<DropCounted>::with_capacity(64));
            let bar = Arc::new(Barrier::new(3));
            let mut hs = Vec::new();
            for pid in 0..2usize {
                let r = Arc::clone(&ring);
                let b = Arc::clone(&bar);
                let d = Arc::clone(&drops);
                let acc = Arc::clone(&accepted);
                hs.push(thread::spawn(move || {
                    b.wait();
                    for seq in 0..32usize {
                        if r.try_push(DropCounted::new(pid, seq, Arc::clone(&d)))
                            .is_ok()
                        {
                            acc.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }));
            }
            bar.wait();
            let mut pops = 0usize;
            for _ in 0..8 {
                if ring.try_pop().is_some() {
                    pops += 1;
                }
                assert!(ring.len() <= ring.capacity());
            }
            let drained = ring.close_and_drain_with(|_item| {
                observed.fetch_add(1, Ordering::Relaxed);
            });
            observed.fetch_add(pops, Ordering::Relaxed);
            for h in hs {
                h.join().unwrap();
            }
            assert_eq!(
                observed.load(Ordering::SeqCst),
                accepted.load(Ordering::SeqCst),
                "every accepted push must be observed by pop or close_and_drain (drained={drained})"
            );
        }
        assert_eq!(drops.load(Ordering::SeqCst), 64);

        // 2. ShardedMpsc concurrent push vs close_and_drain_with
        let drops2 = Arc::new(AtomicUsize::new(0));
        let accepted2 = Arc::new(AtomicUsize::new(0));
        let observed2 = Arc::new(AtomicUsize::new(0));
        {
            let (tx, mut rx) = ShardedMpsc::<DropCounted>::channel();
            let bar = Arc::new(Barrier::new(3));
            let mut hs = Vec::new();
            for pid in 0..2usize {
                let tx = tx.clone();
                let b = Arc::clone(&bar);
                let d = Arc::clone(&drops2);
                let acc = Arc::clone(&accepted2);
                hs.push(thread::spawn(move || {
                    b.wait();
                    for seq in 0..24usize {
                        if tx.push(DropCounted::new(pid, seq, Arc::clone(&d))).is_ok() {
                            acc.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }));
            }
            bar.wait();
            let drained = rx.close_and_drain_with(|_item| {
                observed2.fetch_add(1, Ordering::Relaxed);
            });
            for h in hs {
                h.join().unwrap();
            }
            assert_eq!(drained, accepted2.load(Ordering::SeqCst));
            assert_eq!(
                observed2.load(Ordering::SeqCst),
                accepted2.load(Ordering::SeqCst)
            );
        }
        assert_eq!(drops2.load(Ordering::SeqCst), 48);
    }

    #[test]
    fn zst_with_drop_and_overaligned_128_roundtrip_miri_safe() {
        use std::sync::atomic::AtomicUsize;

        // 1. Drop-counted Zero-Sized Type (`size_of == 0`, `needs_drop == true`).
        static ZST_DROPS: AtomicUsize = AtomicUsize::new(0);
        struct TrackedZst;
        impl Drop for TrackedZst {
            fn drop(&mut self) {
                ZST_DROPS.fetch_add(1, Ordering::Relaxed);
            }
        }
        assert_eq!(std::mem::size_of::<TrackedZst>(), 0);

        let before = ZST_DROPS.load(Ordering::Relaxed);
        {
            // SpscRing<TrackedZst>
            let (mut tx, mut rx) = SpscRing::<TrackedZst>::channel(4);
            assert_eq!(tx.push_bulk((0..4).map(|_| TrackedZst)), 4);
            assert!(rx.pop().is_some());
            // Remaining 3 dropped in `SpscRing::drop`.
        }
        {
            // BoundedMpmcRing<TrackedZst>
            let ring = BoundedMpmcRing::<TrackedZst>::with_capacity(4);
            for _ in 0..4 {
                ring.try_push(TrackedZst).unwrap();
            }
            assert!(ring.try_pop().is_some());
            // Remaining 3 dropped in `BoundedMpmcRing::drop`.
        }
        {
            // ShardedMpsc<TrackedZst> across 32-slot block boundary (40 items)
            let mut q = ShardedMpsc::<TrackedZst>::new();
            {
                let mut tok = q.producer_token();
                assert_eq!(tok.push_bulk((0..40).map(|_| TrackedZst)), 40);
            }
            let mut out = Vec::new();
            assert_eq!(q.pop_bulk(&mut out, 10), 10);
            drop(out);
            // Remaining 30 dropped in `ShardedMpsc::drop`.
        }
        {
            // ShardedMpmc<TrackedZst> across 32-slot block boundary (40 items)
            let q = ShardedMpmc::<TrackedZst>::new();
            {
                let mut tok = q.producer_token();
                assert_eq!(tok.push_bulk((0..40).map(|_| TrackedZst)), 40);
            }
            let mut out = Vec::new();
            assert_eq!(q.try_pop_bulk(&mut out, 10), 10);
            drop(out);
            // Remaining 30 dropped in `ShardedMpmc::drop`.
        }
        assert_eq!(ZST_DROPS.load(Ordering::Relaxed) - before, 4 + 4 + 40 + 40);

        // 2. Over-aligned type (`align_of == 128`) verifying alignment preservation
        //    across `Box<[Slot]>`, `MpscBlock`, `MpmcBlock`, and `SpscRing`.
        #[repr(align(128))]
        #[derive(Debug, PartialEq, Eq)]
        struct Aligned128([u64; 16]);

        let make = |v: u64| Aligned128([v; 16]);
        assert_eq!(std::mem::align_of::<Aligned128>(), 128);

        let (mut spsc_tx, mut spsc_rx) = SpscRing::<Aligned128>::channel(4);
        spsc_tx.push(make(1)).unwrap();
        let a = spsc_rx.pop().unwrap();
        assert_eq!((&a as *const Aligned128 as usize) % 128, 0);
        assert_eq!(a.0[0], 1);

        let ring = BoundedMpmcRing::<Aligned128>::with_capacity(4);
        ring.try_push(make(2)).unwrap();
        let b = ring.try_pop().unwrap();
        assert_eq!((&b as *const Aligned128 as usize) % 128, 0);
        assert_eq!(b.0[0], 2);

        let mut mpsc = ShardedMpsc::<Aligned128>::new();
        mpsc.push(make(3)).unwrap();
        let c = mpsc.pop().unwrap();
        assert_eq!((&c as *const Aligned128 as usize) % 128, 0);
        assert_eq!(c.0[0], 3);

        let mpmc = ShardedMpmc::<Aligned128>::new();
        mpmc.push(make(4)).unwrap();
        let d = mpmc.try_pop().unwrap();
        assert_eq!((&d as *const Aligned128 as usize) % 128, 0);
        assert_eq!(d.0[0], 4);
    }

    #[test]
    fn spsc_ring_capacity_bounds_and_zero_max_bulk() {
        let (mut tx0, mut rx0) = SpscRing::<u32>::channel(0);
        let (tx1, _rx1) = SpscRing::<u32>::channel(1);
        assert_eq!(tx0.capacity(), 2);
        assert_eq!(tx1.capacity(), 2);
        tx0.push(42).unwrap();
        let mut out = Vec::new();
        assert_eq!(rx0.pop_bulk(&mut out, 0), 0);
        assert_eq!(rx0.pop(), Some(42));
    }

    #[test]
    #[should_panic(expected = "MAX_SPSC_RING_CAPACITY")]
    fn spsc_ring_capacity_exceeding_max_panics() {
        let _ = SpscRing::<u8>::with_capacity(MAX_SPSC_RING_CAPACITY + 1);
    }
}
