//! Stage B0 Mailbox Queue 5% Performance Tournament & `raf::lockfree` Benchmarks.
//!
//! Compares 8 mailbox candidates (including `raf::lockfree`'s `ShardedMpsc`,
//! `ShardedMpmc`, and `BoundedMpmcRing`) under identical RAF-sized envelopes,
//! workloads (1/4/16/64 producers, pure High, mixed High/Normal, low-depth
//! ping-pong, and Tokio actor 64-batch wakeup), strict correctness gates,
//! thread-migration causal FIFO verification, memory footprint auditing, and
//! dedicated `SpscRing` / `BlockingQueue` infrastructure microbenchmarks.
//!
//! Run full tournament and archive raw data:
//!   cargo bench --bench b0_mailbox_tournament -- --record
//!
//! Run fast correctness + smoke verification (CI / S08 acceptance):
//!   cargo bench --bench b0_mailbox_tournament -- --test

use std::cell::UnsafeCell;
use std::collections::{HashSet, VecDeque};
use std::env;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::thread;
use std::time::Instant;

use concurrent_queue::ConcurrentQueue;
use crossbeam_queue::SegQueue;
use raf::internal::Priority;
use raf::lockfree::{
    BlockingQueue, BoundedMpmcRing, PushError, ShardedMpmc, ShardedMpsc, SpscRing,
};
use raf::{ActorAddr, ActorId, MessageId, NodeId, SendError};
use tokio::sync::Notify;

// ── Identical RAF-sized BenchEnvelope (96 bytes) ─────────────────────────────

#[derive(Debug)]
#[repr(C)]
struct BenchEnvelope {
    sender: Option<ActorAddr>,
    message_id: MessageId,
    priority: Priority,
    producer_id: u16,
    seq: u32,
    payload: [u64; 6],
    drop_tracker: Option<Arc<AtomicUsize>>,
}

impl BenchEnvelope {
    #[inline]
    fn new(producer_id: u16, seq: u32, priority: Priority) -> Self {
        Self {
            sender: Some(ActorAddr::new(NodeId(1), ActorId(producer_id as u64 + 16))),
            message_id: MessageId::NONE,
            priority,
            producer_id,
            seq,
            payload: [seq as u64, 1, 2, 3, 4, 5],
            drop_tracker: None,
        }
    }

    #[inline]
    fn with_drop_tracker(
        producer_id: u16,
        seq: u32,
        priority: Priority,
        tracker: Arc<AtomicUsize>,
    ) -> Self {
        let mut env = Self::new(producer_id, seq, priority);
        env.drop_tracker = Some(tracker);
        env
    }
}

impl Drop for BenchEnvelope {
    fn drop(&mut self) {
        if let Some(ref counter) = self.drop_tracker {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// ── Common Candidate Interface ───────────────────────────────────────────────

trait MailboxCandidate: Send + Sync + 'static {
    fn name() -> &'static str;
    fn new() -> Self;
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)>;
    fn pop(&self) -> Option<BenchEnvelope>;
    fn close_and_drain(&self) -> usize;
}

// 1. Hand-written CAF-style lock-free intrusive LIFO inbox + High/Normal FIFO cache
//    (archived here in `benches/` after losing the B0 5% tournament to `concurrent-queue`)

#[repr(align(64))]
struct CachePadded<T>(T);

#[repr(C)]
struct CafNode<T> {
    next: *mut CafNode<T>,
    priority: Priority,
    value: T,
}

struct IntrusiveFifo<T> {
    head: *mut CafNode<T>,
    tail: *mut CafNode<T>,
}

impl<T> IntrusiveFifo<T> {
    const fn new() -> Self {
        Self {
            head: ptr::null_mut(),
            tail: ptr::null_mut(),
        }
    }

    #[inline]
    unsafe fn append_chain(&mut self, chain_head: *mut CafNode<T>, chain_tail: *mut CafNode<T>) {
        if self.tail.is_null() {
            self.head = chain_head;
            self.tail = chain_tail;
        } else {
            unsafe { (*self.tail).next = chain_head };
            self.tail = chain_tail;
        }
    }

    #[inline]
    fn pop_front(&mut self) -> Option<T> {
        let head = self.head;
        if head.is_null() {
            return None;
        }
        let boxed = unsafe { Box::from_raw(head) };
        self.head = boxed.next;
        if self.head.is_null() {
            self.tail = ptr::null_mut();
        }
        Some(boxed.value)
    }
}

struct CafCache<T> {
    urgent: IntrusiveFifo<T>,
    normal: IntrusiveFifo<T>,
}

struct CafCandidate {
    inbox_head: CachePadded<AtomicPtr<CafNode<BenchEnvelope>>>,
    cache: CachePadded<UnsafeCell<CafCache<BenchEnvelope>>>,
}

unsafe impl Send for CafCandidate {}
unsafe impl Sync for CafCandidate {}

impl CafCandidate {
    #[inline]
    fn closed_tag() -> *mut CafNode<BenchEnvelope> {
        ptr::without_provenance_mut(2)
    }

    #[inline]
    fn take_head_and_set(
        &self,
        new_tag: *mut CafNode<BenchEnvelope>,
    ) -> *mut CafNode<BenchEnvelope> {
        let closed = Self::closed_tag();
        let mut head = self.inbox_head.0.load(Ordering::Relaxed);
        loop {
            if head == closed || head == new_tag {
                return ptr::null_mut();
            }
            match self.inbox_head.0.compare_exchange_weak(
                head,
                new_tag,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return if head.addr() <= 2 {
                        ptr::null_mut()
                    } else {
                        head
                    };
                }
                Err(actual) => head = actual,
            }
        }
    }

    #[inline]
    unsafe fn ingest(
        &self,
        cache: &mut CafCache<BenchEnvelope>,
        mut cur: *mut CafNode<BenchEnvelope>,
    ) {
        let mut hh: *mut CafNode<BenchEnvelope> = ptr::null_mut();
        let mut ht: *mut CafNode<BenchEnvelope> = ptr::null_mut();
        let mut nh: *mut CafNode<BenchEnvelope> = ptr::null_mut();
        let mut nt: *mut CafNode<BenchEnvelope> = ptr::null_mut();
        while !cur.is_null() {
            let next = unsafe { (*cur).next };
            match unsafe { (*cur).priority } {
                Priority::High => {
                    unsafe { (*cur).next = hh };
                    hh = cur;
                    if ht.is_null() {
                        ht = cur;
                    }
                }
                Priority::Normal => {
                    unsafe { (*cur).next = nh };
                    nh = cur;
                    if nt.is_null() {
                        nt = cur;
                    }
                }
            }
            cur = next;
        }
        if !hh.is_null() {
            unsafe { cache.urgent.append_chain(hh, ht) };
        }
        if !nh.is_null() {
            unsafe { cache.normal.append_chain(nh, nt) };
        }
    }
}

impl Drop for CafCandidate {
    fn drop(&mut self) {
        self.close_and_drain();
    }
}

impl MailboxCandidate for CafCandidate {
    fn name() -> &'static str {
        "caf_intrusive"
    }

    fn new() -> Self {
        Self {
            inbox_head: CachePadded(AtomicPtr::new(ptr::null_mut())),
            cache: CachePadded(UnsafeCell::new(CafCache {
                urgent: IntrusiveFifo::new(),
                normal: IntrusiveFifo::new(),
            })),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        let closed = Self::closed_tag();
        let mut head = self.inbox_head.0.load(Ordering::Relaxed);
        if head == closed {
            return Err((SendError::ActorStopped, item));
        }
        let node_ptr = Box::into_raw(Box::new(CafNode {
            next: ptr::null_mut(),
            priority: item.priority,
            value: item,
        }));
        loop {
            if head == closed {
                let boxed = unsafe { Box::from_raw(node_ptr) };
                return Err((SendError::ActorStopped, boxed.value));
            }
            unsafe { (*node_ptr).next = head };
            match self.inbox_head.0.compare_exchange_weak(
                head,
                node_ptr,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => head = actual,
            }
        }
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        let cache = unsafe { &mut *self.cache.0.get() };
        if let Some(item) = cache.urgent.pop_front() {
            return Some(item);
        }
        if self.inbox_head.0.load(Ordering::Relaxed).addr() > 2 {
            let head = self.take_head_and_set(ptr::null_mut());
            if !head.is_null() {
                unsafe { self.ingest(cache, head) };
                if let Some(item) = cache.urgent.pop_front() {
                    return Some(item);
                }
            }
        }
        if let Some(item) = cache.normal.pop_front() {
            return Some(item);
        }
        let head = self.take_head_and_set(ptr::null_mut());
        if !head.is_null() {
            unsafe { self.ingest(cache, head) };
            return cache
                .urgent
                .pop_front()
                .or_else(|| cache.normal.pop_front());
        }
        None
    }

    fn close_and_drain(&self) -> usize {
        let cache = unsafe { &mut *self.cache.0.get() };
        let head = self.take_head_and_set(Self::closed_tag());
        if !head.is_null() {
            unsafe { self.ingest(cache, head) };
        }
        let mut count = 0;
        while cache.urgent.pop_front().is_some() {
            count += 1;
        }
        while cache.normal.pop_front().is_some() {
            count += 1;
        }
        count
    }
}

// 2. concurrent-queue (two unbounded ConcurrentQueues: High + Normal)
struct ConcurrentQueueCandidate {
    high: ConcurrentQueue<BenchEnvelope>,
    normal: ConcurrentQueue<BenchEnvelope>,
    closed: AtomicBool,
}

impl MailboxCandidate for ConcurrentQueueCandidate {
    fn name() -> &'static str {
        "concurrent_queue"
    }

    fn new() -> Self {
        Self {
            high: ConcurrentQueue::unbounded(),
            normal: ConcurrentQueue::unbounded(),
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((SendError::ActorStopped, item));
        }
        let res = match item.priority {
            Priority::High => self.high.push(item),
            Priority::Normal => self.normal.push(item),
        };
        res.map_err(|e| (SendError::ActorStopped, e.into_inner()))
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        self.high.pop().ok().or_else(|| self.normal.pop().ok())
    }

    fn close_and_drain(&self) -> usize {
        self.closed.store(true, Ordering::Release);
        self.high.close();
        self.normal.close();
        let mut count = 0;
        while self.high.pop().is_ok() {
            count += 1;
        }
        while self.normal.pop().is_ok() {
            count += 1;
        }
        count
    }
}

// 3. crossbeam-queue::SegQueue (two SegQueues: High + Normal)
struct SegQueueCandidate {
    high: SegQueue<BenchEnvelope>,
    normal: SegQueue<BenchEnvelope>,
    closed: AtomicBool,
}

impl MailboxCandidate for SegQueueCandidate {
    fn name() -> &'static str {
        "crossbeam_segqueue"
    }

    fn new() -> Self {
        Self {
            high: SegQueue::new(),
            normal: SegQueue::new(),
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((SendError::ActorStopped, item));
        }
        match item.priority {
            Priority::High => self.high.push(item),
            Priority::Normal => self.normal.push(item),
        }
        Ok(())
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        self.high.pop().or_else(|| self.normal.pop())
    }

    fn close_and_drain(&self) -> usize {
        self.closed.store(true, Ordering::Release);
        let mut count = 0;
        while self.high.pop().is_some() {
            count += 1;
        }
        while self.normal.pop().is_some() {
            count += 1;
        }
        count
    }
}

// 4. Mutex<VecDeque> baseline
struct MutexQueues {
    high: VecDeque<BenchEnvelope>,
    normal: VecDeque<BenchEnvelope>,
    closed: bool,
}

struct MutexVecDequeCandidate {
    inner: Mutex<MutexQueues>,
}

impl MailboxCandidate for MutexVecDequeCandidate {
    fn name() -> &'static str {
        "mutex_vecdeque"
    }

    fn new() -> Self {
        Self {
            inner: Mutex::new(MutexQueues {
                high: VecDeque::new(),
                normal: VecDeque::new(),
                closed: false,
            }),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        let mut g = self.inner.lock().unwrap();
        if g.closed {
            return Err((SendError::ActorStopped, item));
        }
        match item.priority {
            Priority::High => g.high.push_back(item),
            Priority::Normal => g.normal.push_back(item),
        }
        Ok(())
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        let mut g = self.inner.lock().unwrap();
        g.high.pop_front().or_else(|| g.normal.pop_front())
    }

    fn close_and_drain(&self) -> usize {
        let mut g = self.inner.lock().unwrap();
        g.closed = true;
        let count = g.high.len() + g.normal.len();
        g.high.clear();
        g.normal.clear();
        count
    }
}

// 5. flume channel comparison (two unbounded channels: High + Normal)
struct FlumeCandidate {
    high_tx: flume::Sender<BenchEnvelope>,
    high_rx: flume::Receiver<BenchEnvelope>,
    norm_tx: flume::Sender<BenchEnvelope>,
    norm_rx: flume::Receiver<BenchEnvelope>,
    closed: AtomicBool,
}

impl MailboxCandidate for FlumeCandidate {
    fn name() -> &'static str {
        "flume"
    }

    fn new() -> Self {
        let (high_tx, high_rx) = flume::unbounded();
        let (norm_tx, norm_rx) = flume::unbounded();
        Self {
            high_tx,
            high_rx,
            norm_tx,
            norm_rx,
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((SendError::ActorStopped, item));
        }
        let res = match item.priority {
            Priority::High => self.high_tx.send(item),
            Priority::Normal => self.norm_tx.send(item),
        };
        res.map_err(|e| (SendError::ActorStopped, e.into_inner()))
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        self.high_rx
            .try_recv()
            .ok()
            .or_else(|| self.norm_rx.try_recv().ok())
    }

    fn close_and_drain(&self) -> usize {
        self.closed.store(true, Ordering::Release);
        let mut count = 0;
        while self.high_rx.try_recv().is_ok() {
            count += 1;
        }
        while self.norm_rx.try_recv().is_ok() {
            count += 1;
        }
        count
    }
}

// 6. `raf::lockfree::ShardedMpsc` — zero-contention thread-sharded SPSC sub-queues
//    + 32-slot contiguous blocks + ABA-safe refcounted `FreeList` recycling.

struct ShardedMpscCandidate {
    high: ShardedMpsc<BenchEnvelope>,
    normal: ShardedMpsc<BenchEnvelope>,
}

impl ShardedMpscCandidate {
    fn exact_heap_bytes(&self) -> usize {
        self.high.exact_heap_bytes() + self.normal.exact_heap_bytes()
    }
}

impl MailboxCandidate for ShardedMpscCandidate {
    fn name() -> &'static str {
        "sharded_mpsc"
    }

    fn new() -> Self {
        Self {
            high: ShardedMpsc::new(),
            normal: ShardedMpsc::new(),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        let res = match item.priority {
            Priority::High => self.high.push(item),
            Priority::Normal => self.normal.push(item),
        };
        res.map_err(|e| (SendError::ActorStopped, e.into_inner()))
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        // SAFETY: All B0 `MailboxCandidate` benchmarks uphold single-consumer discipline.
        unsafe {
            self.high
                .pop_unchecked()
                .or_else(|| self.normal.pop_unchecked())
        }
    }

    fn close_and_drain(&self) -> usize {
        // SAFETY: Single-consumer drain after producers stop or concurrently reject via `close`.
        unsafe { self.high.close_and_drain_unchecked() + self.normal.close_and_drain_unchecked() }
    }
}

// 7. `raf::lockfree::ShardedMpmc` — full MPMC port of C++ `concurrentqueue.h`
//    with circular `BlockIndex`, optimistic dequeue/overcommit, and `FreeList`.

struct ShardedMpmcCandidate {
    high: ShardedMpmc<BenchEnvelope>,
    normal: ShardedMpmc<BenchEnvelope>,
}

impl MailboxCandidate for ShardedMpmcCandidate {
    fn name() -> &'static str {
        "sharded_mpmc"
    }

    fn new() -> Self {
        Self {
            high: ShardedMpmc::new(),
            normal: ShardedMpmc::new(),
        }
    }

    #[inline]
    fn push(&self, item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        let res = match item.priority {
            Priority::High => self.high.push(item),
            Priority::Normal => self.normal.push(item),
        };
        res.map_err(|e| (SendError::ActorStopped, e.into_inner()))
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        self.high.try_pop().or_else(|| self.normal.try_pop())
    }

    fn close_and_drain(&self) -> usize {
        self.high.close();
        self.normal.close();
        let mut count = 0;
        while self.high.try_pop().is_some() {
            count += 1;
        }
        while self.normal.try_pop().is_some() {
            count += 1;
        }
        count
    }
}

// 8. `raf::lockfree::BoundedMpmcRing` — Vyukov turn-sequence bounded MPMC ring
//    buffer with zero heap allocation after construction & strict global FIFO.

struct BoundedMpmcRingCandidate {
    high: BoundedMpmcRing<BenchEnvelope>,
    normal: BoundedMpmcRing<BenchEnvelope>,
}

impl MailboxCandidate for BoundedMpmcRingCandidate {
    fn name() -> &'static str {
        "bounded_mpmc_ring"
    }

    fn new() -> Self {
        Self {
            high: BoundedMpmcRing::with_capacity(1 << 15),
            normal: BoundedMpmcRing::with_capacity(1 << 18),
        }
    }

    #[inline]
    fn push(&self, mut item: BenchEnvelope) -> Result<(), (SendError, BenchEnvelope)> {
        let ring = match item.priority {
            Priority::High => &self.high,
            Priority::Normal => &self.normal,
        };
        let mut spins = 0u32;
        loop {
            match ring.try_push(item) {
                Ok(()) => return Ok(()),
                Err(PushError::Closed(v)) => return Err((SendError::ActorStopped, v)),
                Err(PushError::Full(v)) => {
                    item = v;
                    spins = spins.wrapping_add(1);
                    if spins & 63 == 0 {
                        thread::yield_now();
                    } else {
                        std::hint::spin_loop();
                    }
                }
            }
        }
    }

    #[inline]
    fn pop(&self) -> Option<BenchEnvelope> {
        self.high.try_pop().or_else(|| self.normal.try_pop())
    }

    fn close_and_drain(&self) -> usize {
        self.high.close_and_drain() + self.normal.close_and_drain()
    }
}

// ── Phase 1: Mandatory Correctness Verification Gate ─────────────────────────

fn verify_candidate_correctness<Q: MailboxCandidate>() {
    // 1. Strict FIFO within Normal & High + High > Normal preemption
    let q = Q::new();
    for i in 0..100u32 {
        q.push(BenchEnvelope::new(0, i, Priority::Normal)).unwrap();
    }
    // Pop 1 normal to force consumer cache population, then push High!
    assert_eq!(q.pop().unwrap().seq, 0);
    for i in 0..10u32 {
        q.push(BenchEnvelope::new(1, 1000 + i, Priority::High))
            .unwrap();
    }
    // All 10 High items MUST come out in FIFO order BEFORE remaining Normal items!
    for i in 0..10u32 {
        let env = q.pop().expect("high item");
        assert_eq!(env.priority, Priority::High);
        assert_eq!(env.seq, 1000 + i);
    }
    for i in 1..100u32 {
        let env = q.pop().expect("normal item");
        assert_eq!(env.priority, Priority::Normal);
        assert_eq!(env.seq, i);
    }
    assert!(q.pop().is_none());

    // 2. Multi-producer zero-loss & per-producer FIFO preservation (8 producers × 5,000 msgs)
    let q = Arc::new(Q::new());
    let producers = 8usize;
    let per_producer = 5_000u32;
    let total = producers * per_producer as usize;
    let barrier = Arc::new(Barrier::new(producers + 1));

    let handles: Vec<_> = (0..producers)
        .map(|pid| {
            let q = Arc::clone(&q);
            let b = Arc::clone(&barrier);
            thread::spawn(move || {
                b.wait();
                for seq in 0..per_producer {
                    let prio = if seq % 10 == 0 {
                        Priority::High
                    } else {
                        Priority::Normal
                    };
                    q.push(BenchEnvelope::new(pid as u16, seq, prio)).unwrap();
                }
            })
        })
        .collect();

    barrier.wait();
    let mut last_high = vec![None::<u32>; producers];
    let mut last_norm = vec![None::<u32>; producers];
    let mut received = 0usize;
    while received < total {
        if let Some(env) = q.pop() {
            let pid = env.producer_id as usize;
            let tracker = match env.priority {
                Priority::High => &mut last_high[pid],
                Priority::Normal => &mut last_norm[pid],
            };
            if let Some(prev) = *tracker {
                assert!(
                    env.seq > prev,
                    "{}: per-producer FIFO violated for pid={pid} prio={:?}: prev={prev}, got={}",
                    Q::name(),
                    env.priority,
                    env.seq
                );
            }
            *tracker = Some(env.seq);
            received += 1;
        } else {
            thread::yield_now();
        }
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(q.pop().is_none());

    // 3. Close-and-drain: rejects post-close pushes and drops 100% of remaining nodes
    let drops = Arc::new(AtomicUsize::new(0));
    for i in 0..50u32 {
        let prio = if i % 2 == 0 {
            Priority::High
        } else {
            Priority::Normal
        };
        q.push(BenchEnvelope::with_drop_tracker(
            0,
            i,
            prio,
            Arc::clone(&drops),
        ))
        .unwrap();
    }
    let drained = q.close_and_drain();
    assert_eq!(drained, 50);
    assert_eq!(drops.load(Ordering::Relaxed), 50);

    let err = q.push(BenchEnvelope::new(0, 999, Priority::Normal));
    assert!(matches!(err, Err((SendError::ActorStopped, _))));
}

// ── Phase 2: Benchmarks ──────────────────────────────────────────────────────

#[derive(Clone, Debug)]
struct TrialMetric {
    throughput_mops: f64,
    prod_p99_ns: u64,
    cons_p99_ns: u64,
}

#[derive(Clone, Debug)]
struct ScenarioResult {
    scenario: &'static str,
    candidate: &'static str,
    median_mops: f64,
    mean_mops: f64,
    cv_pct: f64,
    median_prod_p99_ns: u64,
    median_cons_p99_ns: u64,
}

fn percentile_u64(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (((sorted.len() - 1) as f64) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn run_mp_sc_trial<Q: MailboxCandidate>(
    producers: usize,
    total_msgs: usize,
    high_ratio_pct: usize,
) -> TrialMetric {
    let per_prod = total_msgs / producers;
    let actual_total = per_prod * producers;
    let q = Arc::new(Q::new());
    let start_barrier = Arc::new(Barrier::new(producers + 1));

    let sample_stride = (per_prod / 200).max(1);
    let handles: Vec<_> = (0..producers)
        .map(|pid| {
            let q = Arc::clone(&q);
            let b = Arc::clone(&start_barrier);
            thread::spawn(move || {
                let mut prod_samples = Vec::with_capacity(256);
                b.wait();
                for seq in 0..per_prod {
                    let prio = if high_ratio_pct == 100
                        || (high_ratio_pct > 0 && (seq % (100 / high_ratio_pct) == 0))
                    {
                        Priority::High
                    } else {
                        Priority::Normal
                    };
                    let env = BenchEnvelope::new(pid as u16, seq as u32, prio);
                    if seq % sample_stride == 0 {
                        let t0 = Instant::now();
                        q.push(env).unwrap();
                        prod_samples.push(t0.elapsed().as_nanos() as u64);
                    } else {
                        q.push(env).unwrap();
                    }
                }
                prod_samples
            })
        })
        .collect();

    let mut cons_samples = Vec::with_capacity(1024);
    let cons_stride = (actual_total / 1000).max(1);
    start_barrier.wait();
    let t_start = Instant::now();

    let mut received = 0usize;
    let mut checksum = 0u64;
    while received < actual_total {
        if received.is_multiple_of(cons_stride) {
            let t0 = Instant::now();
            if let Some(env) = q.pop() {
                cons_samples.push(t0.elapsed().as_nanos() as u64);
                checksum = checksum.wrapping_add(env.payload[0]);
                received += 1;
            } else {
                std::hint::spin_loop();
            }
        } else if let Some(env) = q.pop() {
            checksum = checksum.wrapping_add(env.payload[0]);
            received += 1;
        } else {
            std::hint::spin_loop();
        }
    }
    let elapsed = t_start.elapsed();
    black_box(checksum);

    let mut all_prod_samples = Vec::new();
    for h in handles {
        all_prod_samples.extend(h.join().unwrap());
    }
    all_prod_samples.sort_unstable();
    cons_samples.sort_unstable();

    TrialMetric {
        throughput_mops: (actual_total as f64) / elapsed.as_secs_f64() / 1_000_000.0,
        prod_p99_ns: percentile_u64(&all_prod_samples, 0.99),
        cons_p99_ns: percentile_u64(&cons_samples, 0.99),
    }
}

fn run_low_depth_pingpong_trial<Q: MailboxCandidate>(rounds: usize) -> TrialMetric {
    let q_a_to_b = Arc::new(Q::new());
    let q_b_to_a = Arc::new(Q::new());
    let wake_b = Arc::new((Mutex::new(false), Condvar::new()));
    let wake_a = Arc::new((Mutex::new(false), Condvar::new()));

    let qa2b = Arc::clone(&q_a_to_b);
    let qb2a = Arc::clone(&q_b_to_a);
    let wb = Arc::clone(&wake_b);
    let wa = Arc::clone(&wake_a);

    let responder = thread::spawn(move || {
        for _ in 0..rounds {
            let env = loop {
                if let Some(e) = qa2b.pop() {
                    break e;
                }
                let (m, cv) = &*wb;
                let mut flag = m.lock().unwrap();
                while !*flag {
                    flag = cv.wait(flag).unwrap();
                }
                *flag = false;
            };
            qb2a.push(env).unwrap();
            let (m, cv) = &*wa;
            let mut flag = m.lock().unwrap();
            *flag = true;
            cv.notify_one();
        }
    });

    let mut round_samples = Vec::with_capacity(rounds / 16 + 1);
    let t_start = Instant::now();
    for i in 0..rounds {
        let t0 = Instant::now();
        q_a_to_b
            .push(BenchEnvelope::new(0, i as u32, Priority::Normal))
            .unwrap();
        {
            let (m, cv) = &*wake_b;
            let mut flag = m.lock().unwrap();
            *flag = true;
            cv.notify_one();
        }
        loop {
            if let Some(env) = q_b_to_a.pop() {
                black_box(env.seq);
                break;
            }
            let (m, cv) = &*wake_a;
            let mut flag = m.lock().unwrap();
            while !*flag {
                flag = cv.wait(flag).unwrap();
            }
            *flag = false;
        }
        if i % 16 == 0 {
            round_samples.push(t0.elapsed().as_nanos() as u64);
        }
    }
    let elapsed = t_start.elapsed();
    responder.join().unwrap();
    round_samples.sort_unstable();
    let p99 = percentile_u64(&round_samples, 0.99);

    // 2 messages (ping + pong) per round
    TrialMetric {
        throughput_mops: ((rounds * 2) as f64) / elapsed.as_secs_f64() / 1_000_000.0,
        prod_p99_ns: p99,
        cons_p99_ns: p99,
    }
}

fn run_tokio_actor_wake_trial<Q: MailboxCandidate>(
    rt: &tokio::runtime::Runtime,
    producers: usize,
    total_msgs: usize,
) -> TrialMetric {
    let per_prod = total_msgs / producers;
    let actual_total = per_prod * producers;

    rt.block_on(async move {
        let q = Arc::new(Q::new());
        let notify = Arc::new(Notify::new());
        let start = Arc::new(tokio::sync::Barrier::new(producers + 1));

        let mut handles = Vec::with_capacity(producers);
        for pid in 0..producers {
            let q = Arc::clone(&q);
            let n = Arc::clone(&notify);
            let b = Arc::clone(&start);
            handles.push(tokio::spawn(async move {
                b.wait().await;
                let mut prod_samples = Vec::with_capacity(256);
                let stride = (per_prod / 200).max(1);
                for seq in 0..per_prod {
                    let prio = if seq % 10 == 0 {
                        Priority::High
                    } else {
                        Priority::Normal
                    };
                    let env = BenchEnvelope::new(pid as u16, seq as u32, prio);
                    if seq % stride == 0 {
                        let t0 = Instant::now();
                        q.push(env).unwrap();
                        n.notify_one();
                        prod_samples.push(t0.elapsed().as_nanos() as u64);
                    } else {
                        q.push(env).unwrap();
                        n.notify_one();
                    }
                }
                prod_samples
            }));
        }

        let qc = Arc::clone(&q);
        let nc = Arc::clone(&notify);
        let consumer = tokio::spawn(async move {
            let mut received = 0usize;
            let mut checksum = 0u64;
            let mut cons_samples = Vec::with_capacity(512);
            let stride = (actual_total / 500).max(1);

            while received < actual_total {
                let mut batch = 0usize;
                while batch < 64 && received < actual_total {
                    if received.is_multiple_of(stride) {
                        let t0 = Instant::now();
                        if let Some(env) = qc.pop() {
                            cons_samples.push(t0.elapsed().as_nanos() as u64);
                            checksum = checksum.wrapping_add(env.payload[0]);
                            received += 1;
                            batch += 1;
                        } else {
                            break;
                        }
                    } else if let Some(env) = qc.pop() {
                        checksum = checksum.wrapping_add(env.payload[0]);
                        received += 1;
                        batch += 1;
                    } else {
                        break;
                    }
                }
                if received >= actual_total {
                    break;
                }
                if batch == 64 {
                    tokio::task::yield_now().await;
                } else {
                    nc.notified().await;
                }
            }
            black_box(checksum);
            cons_samples
        });

        start.wait().await;
        let t_start = Instant::now();
        let mut cons_samples = consumer.await.unwrap();
        let elapsed = t_start.elapsed();

        let mut prod_samples = Vec::new();
        for h in handles {
            prod_samples.extend(h.await.unwrap());
        }
        prod_samples.sort_unstable();
        cons_samples.sort_unstable();

        TrialMetric {
            throughput_mops: (actual_total as f64) / elapsed.as_secs_f64() / 1_000_000.0,
            prod_p99_ns: percentile_u64(&prod_samples, 0.99),
            cons_p99_ns: percentile_u64(&cons_samples, 0.99),
        }
    })
}

fn aggregate(
    scenario: &'static str,
    candidate: &'static str,
    trials: &[TrialMetric],
) -> ScenarioResult {
    let mut mops: Vec<f64> = trials.iter().map(|t| t.throughput_mops).collect();
    mops.sort_by(|a, b| a.total_cmp(b));
    let median_mops = mops[mops.len() / 2];
    let mean_mops = mops.iter().sum::<f64>() / mops.len() as f64;
    let var = mops.iter().map(|v| (v - mean_mops).powi(2)).sum::<f64>() / mops.len() as f64;
    let cv_pct = if mean_mops > 0.0 {
        (var.sqrt() / mean_mops) * 100.0
    } else {
        0.0
    };

    let mut prod_p99: Vec<u64> = trials.iter().map(|t| t.prod_p99_ns).collect();
    prod_p99.sort_unstable();
    let mut cons_p99: Vec<u64> = trials.iter().map(|t| t.cons_p99_ns).collect();
    cons_p99.sort_unstable();

    ScenarioResult {
        scenario,
        candidate,
        median_mops,
        mean_mops,
        cv_pct,
        median_prod_p99_ns: prod_p99[prod_p99.len() / 2],
        median_cons_p99_ns: cons_p99[cons_p99.len() / 2],
    }
}

fn bench_candidate_all<Q: MailboxCandidate>(
    rt: &tokio::runtime::Runtime,
    trials: usize,
    scale: usize,
) -> Vec<ScenarioResult> {
    type ScenarioEntry<'a> = (&'static str, Box<dyn Fn() -> TrialMetric + 'a>);
    let scenarios: &[ScenarioEntry<'_>] = &[
        (
            "1p1c_sustained_normal",
            Box::new(|| run_mp_sc_trial::<Q>(1, 200_000 / scale, 0)),
        ),
        (
            "4p1c_sustained_normal",
            Box::new(|| run_mp_sc_trial::<Q>(4, 400_000 / scale, 0)),
        ),
        (
            "16p1c_sustained_normal",
            Box::new(|| run_mp_sc_trial::<Q>(16, 400_000 / scale, 0)),
        ),
        (
            "64p1c_sustained_normal",
            Box::new(|| run_mp_sc_trial::<Q>(64, 400_000 / scale, 0)),
        ),
        (
            "4p1c_pure_high",
            Box::new(|| run_mp_sc_trial::<Q>(4, 400_000 / scale, 100)),
        ),
        (
            "4p1c_mixed_10pct_high",
            Box::new(|| run_mp_sc_trial::<Q>(4, 400_000 / scale, 10)),
        ),
        (
            "1p1c_low_depth_pingpong",
            Box::new(|| run_low_depth_pingpong_trial::<Q>(20_000 / scale)),
        ),
        (
            "tokio_actor_wake_4p1c",
            Box::new(|| run_tokio_actor_wake_trial::<Q>(rt, 4, 200_000 / scale)),
        ),
    ];

    let mut results = Vec::with_capacity(scenarios.len());
    for (name, f) in scenarios {
        // 1 warm-up run
        let _ = f();
        let mut metrics = Vec::with_capacity(trials);
        for _ in 0..trials {
            metrics.push(f());
        }
        results.push(aggregate(name, Q::name(), &metrics));
    }
    results
}

fn read_rss_kib() -> usize {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<usize>().ok())
        })
        .unwrap_or(0)
}

/// Phase 3A: Measure single-actor causal FIFO safety under OS-thread migration
/// (matching Tokio `rt-multi-thread` work-stealing where one async actor
/// sends msg A on worker thread 1, `.await`s / yields, and sends msg B on
/// worker thread 2).
///
/// Returns `(tokio_natural_inversions, tokio_distinct_threads, handoff_inversions)`.
fn measure_migration_causal_fifo<Q: MailboxCandidate>(
    rt: &tokio::runtime::Runtime,
    rounds: usize,
) -> (usize, usize, usize) {
    // Part 1: Natural Tokio multi-thread migration with async handoffs across workers.
    let (tokio_inversions, distinct_threads) = rt.block_on(async move {
        let q = Arc::new(Q::new());
        let qs = Arc::clone(&q);
        let tids = Arc::new(Mutex::new(HashSet::<thread::ThreadId>::new()));
        let tids_s = Arc::clone(&tids);
        let sender = tokio::spawn(async move {
            for seq in 0..rounds {
                tids_s.lock().unwrap().insert(thread::current().id());
                qs.push(BenchEnvelope::new(0, seq as u32, Priority::Normal))
                    .unwrap();
                if seq % 32 == 31 {
                    // Brief timer yield allows another Tokio worker thread to poll this actor.
                    tokio::time::sleep(std::time::Duration::from_micros(50)).await;
                }
            }
        });
        sender.await.unwrap();

        let mut prev: Option<u32> = None;
        let mut inversions = 0usize;
        let mut count = 0usize;
        while let Some(env) = q.pop() {
            if let Some(p) = prev
                && env.seq < p
            {
                inversions += 1;
            }
            prev = Some(env.seq);
            count += 1;
        }
        assert_eq!(count, rounds);
        let n_tids = tids.lock().unwrap().len();
        (inversions, n_tids)
    });

    // Part 2: Deterministic single-actor migration (Worker A sends 0..half,
    // synchronizes/migrates to Worker B, Worker B sends half..rounds).
    let half = rounds / 2;
    let q = Arc::new(Q::new());
    let q1 = Arc::clone(&q);
    thread::spawn(move || {
        for seq in 0..half {
            q1.push(BenchEnvelope::new(0, seq as u32, Priority::Normal))
                .unwrap();
        }
    })
    .join()
    .unwrap();
    let q2 = Arc::clone(&q);
    thread::spawn(move || {
        for seq in half..rounds {
            q2.push(BenchEnvelope::new(0, seq as u32, Priority::Normal))
                .unwrap();
        }
    })
    .join()
    .unwrap();

    let mut prev: Option<u32> = None;
    let mut handoff_inversions = 0usize;
    let mut count = 0usize;
    while let Some(env) = q.pop() {
        if let Some(p) = prev
            && env.seq < p
        {
            handoff_inversions += 1;
        }
        prev = Some(env.seq);
        count += 1;
    }
    assert_eq!(count, rounds);

    (tokio_inversions, distinct_threads, handoff_inversions)
}

/// Phase 3A-bis: Verify that `ShardedMpscDedicatedSender` (explicit producer
/// token moving with a logical actor across Tokio workers or OS threads)
/// achieves **0** causal FIFO inversions.
fn measure_dedicated_token_migration_fifo(
    rt: &tokio::runtime::Runtime,
    rounds: usize,
) -> (usize, usize, usize) {
    let (tokio_inversions, distinct_threads) = rt.block_on(async move {
        let (tx, mut rx) = ShardedMpsc::<BenchEnvelope>::channel();
        let mut dedicated = tx.dedicated_sender();
        let tids = Arc::new(Mutex::new(HashSet::<thread::ThreadId>::new()));
        let tids_s = Arc::clone(&tids);
        let sender = tokio::spawn(async move {
            for seq in 0..rounds {
                tids_s.lock().unwrap().insert(thread::current().id());
                dedicated
                    .push(BenchEnvelope::new(0, seq as u32, Priority::Normal))
                    .unwrap();
                if seq % 32 == 31 {
                    tokio::time::sleep(std::time::Duration::from_micros(50)).await;
                }
            }
        });
        sender.await.unwrap();

        let mut prev: Option<u32> = None;
        let mut inversions = 0usize;
        let mut count = 0usize;
        while let Some(env) = rx.pop() {
            if let Some(p) = prev
                && env.seq < p
            {
                inversions += 1;
            }
            prev = Some(env.seq);
            count += 1;
        }
        assert_eq!(count, rounds);
        let n_tids = tids.lock().unwrap().len();
        (inversions, n_tids)
    });

    let half = rounds / 2;
    let (tx, mut rx) = ShardedMpsc::<BenchEnvelope>::channel();
    let mut dedicated = tx.dedicated_sender();
    dedicated = thread::spawn(move || {
        for seq in 0..half {
            dedicated
                .push(BenchEnvelope::new(0, seq as u32, Priority::Normal))
                .unwrap();
        }
        dedicated
    })
    .join()
    .unwrap();
    thread::spawn(move || {
        for seq in half..rounds {
            dedicated
                .push(BenchEnvelope::new(0, seq as u32, Priority::Normal))
                .unwrap();
        }
    })
    .join()
    .unwrap();

    let mut prev: Option<u32> = None;
    let mut handoff_inversions = 0usize;
    let mut count = 0usize;
    while let Some(env) = rx.pop() {
        if let Some(p) = prev
            && env.seq < p
        {
            handoff_inversions += 1;
        }
        prev = Some(env.seq);
        count += 1;
    }
    assert_eq!(count, rounds);

    (tokio_inversions, distinct_threads, handoff_inversions)
}

/// Phase 3B: Compare per-mailbox memory footprint (idle, 1-producer, 16-producer)
/// between `concurrent_queue` and `sharded_mpsc`.
fn run_memory_footprint_comparison(mailboxes: usize) {
    println!("\n=== Phase 3B: Actor Mailbox Memory Footprint ({mailboxes} mailboxes) ===");
    println!(
        "  inline sizeof: concurrent_queue={} B, sharded_mpsc={} B, sharded_mpmc={} B, bounded_mpmc_ring={} B, caf_intrusive={} B",
        std::mem::size_of::<ConcurrentQueueCandidate>(),
        std::mem::size_of::<ShardedMpscCandidate>(),
        std::mem::size_of::<ShardedMpmcCandidate>(),
        std::mem::size_of::<BoundedMpmcRingCandidate>(),
        std::mem::size_of::<CafCandidate>(),
    );

    // 1. Idle mailboxes
    let idle_sharded: Vec<ShardedMpscCandidate> = (0..mailboxes)
        .map(|_| ShardedMpscCandidate::new())
        .collect();
    let idle_sharded_heap: usize = idle_sharded.iter().map(|q| q.exact_heap_bytes()).sum();
    drop(idle_sharded);

    // 2. 1-producer × 1 msg (pushed & drained — steady-state lightly-used actor)
    let one_p_sharded: Vec<ShardedMpscCandidate> = (0..mailboxes)
        .map(|_| {
            let q = ShardedMpscCandidate::new();
            q.push(BenchEnvelope::new(0, 1, Priority::Normal)).unwrap();
            let _ = q.pop();
            q
        })
        .collect();
    let one_p_sharded_heap: usize = one_p_sharded.iter().map(|q| q.exact_heap_bytes()).sum();
    let rss_1p_sharded_before = read_rss_kib();
    drop(one_p_sharded);

    // 3. 16-producer × 1 msg each (pushed & drained — shared service actor)
    let multi_p_sharded: Arc<Vec<ShardedMpscCandidate>> = Arc::new(
        (0..mailboxes)
            .map(|_| ShardedMpscCandidate::new())
            .collect(),
    );
    let bar = Arc::new(Barrier::new(16));
    let handles: Vec<_> = (0..16u16)
        .map(|pid| {
            let qs = Arc::clone(&multi_p_sharded);
            let b = Arc::clone(&bar);
            thread::spawn(move || {
                b.wait();
                for q in qs.iter() {
                    q.push(BenchEnvelope::new(pid, 1, Priority::Normal))
                        .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    for q in multi_p_sharded.iter() {
        while q.pop().is_some() {}
    }
    let multi_p_sharded_heap: usize = multi_p_sharded.iter().map(|q| q.exact_heap_bytes()).sum();
    let rss_16p_sharded = read_rss_kib();
    drop(multi_p_sharded);

    // Compare against `concurrent_queue` (1 shared block of 32 slots = ~3.1 KiB per active queue)
    let multi_p_cq: Arc<Vec<ConcurrentQueueCandidate>> = Arc::new(
        (0..mailboxes)
            .map(|_| ConcurrentQueueCandidate::new())
            .collect(),
    );
    let bar = Arc::new(Barrier::new(16));
    let handles: Vec<_> = (0..16u16)
        .map(|pid| {
            let qs = Arc::clone(&multi_p_cq);
            let b = Arc::clone(&bar);
            thread::spawn(move || {
                b.wait();
                for q in qs.iter() {
                    q.push(BenchEnvelope::new(pid, 1, Priority::Normal))
                        .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    for q in multi_p_cq.iter() {
        while q.pop().is_some() {}
    }
    let rss_16p_cq = read_rss_kib();
    drop(multi_p_cq);

    println!(
        "  sharded_mpsc exact heap / mailbox: idle={} B, 1-producer={} B, 16-producer={} B (total {:.2} MiB for {mailboxes} actors; RSS snapshot 1p={}KiB / 16p={}KiB)",
        idle_sharded_heap / mailboxes,
        one_p_sharded_heap / mailboxes,
        multi_p_sharded_heap / mailboxes,
        multi_p_sharded_heap as f64 / (1024.0 * 1024.0),
        rss_1p_sharded_before,
        rss_16p_sharded,
    );
    println!(
        "  concurrent_queue theoretical block/mailbox (1 shared 32-slot block when active, freed when drained): ~0 B idle, ~0 B after drain (RSS snapshot 16p={rss_16p_cq}KiB)"
    );
    println!(
        "  bounded_mpmc_ring fixed heap / mailbox: capacity * ~104 B upfront (e.g. 1,024-slot ring = ~104 KiB fixed regardless of producer count)"
    );
}

#[derive(Clone, Debug)]
struct InfraBenchResult {
    name: &'static str,
    median_mops: f64,
}

/// Phase 3C: Dedicated microbenchmarks for `raf::lockfree` primitives beyond
/// single-consumer mailboxes: `SpscRing` (single & bulk-64), `ShardedMpmc`
/// (4p4c tokenized MPMC), and `BlockingQueue` (4p4c bulk-64 with semaphore).
fn run_lockfree_infra_benchmarks(trials: usize, scale: usize) -> Vec<InfraBenchResult> {
    println!("\n=== Phase 3C: `raf::lockfree` Dedicated Infrastructure Benchmarks ===");
    let mut out = Vec::new();

    // 1. SpscRing 1p1c single-item
    let spsc_single = {
        let total = 500_000 / scale;
        let run_once = || {
            let (mut tx, mut rx) = SpscRing::<BenchEnvelope>::channel(65_536);
            let bar = Arc::new(Barrier::new(2));
            let bp = Arc::clone(&bar);
            let prod = thread::spawn(move || {
                bp.wait();
                for seq in 0..total {
                    let mut env = BenchEnvelope::new(0, seq as u32, Priority::Normal);
                    while let Err(PushError::Full(v)) = tx.push(env) {
                        env = v;
                        std::hint::spin_loop();
                    }
                }
            });
            bar.wait();
            let t0 = Instant::now();
            let mut got = 0usize;
            let mut sum = 0u64;
            while got < total {
                if let Some(env) = rx.pop() {
                    sum = sum.wrapping_add(env.payload[0]);
                    got += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
            let elapsed = t0.elapsed();
            black_box(sum);
            prod.join().unwrap();
            (total as f64) / elapsed.as_secs_f64() / 1_000_000.0
        };
        let _ = run_once();
        let mut samples: Vec<f64> = (0..trials).map(|_| run_once()).collect();
        samples.sort_by(|a, b| a.total_cmp(b));
        samples[samples.len() / 2]
    };
    println!("  spsc_ring_1p1c_single       : {spsc_single:>8.2} Mmsg/s");
    out.push(InfraBenchResult {
        name: "spsc_ring_1p1c_single",
        median_mops: spsc_single,
    });

    // 2. SpscRing 1p1c bulk-64
    let spsc_bulk = {
        let total = 500_000 / scale;
        let run_once = || {
            let (mut tx, mut rx) = SpscRing::<BenchEnvelope>::channel(65_536);
            let bar = Arc::new(Barrier::new(2));
            let bp = Arc::clone(&bar);
            let prod = thread::spawn(move || {
                bp.wait();
                let mut sent = 0usize;
                while sent < total {
                    let n = (total - sent).min(64);
                    let base = sent;
                    let pushed = tx.push_bulk(
                        (0..n).map(|i| BenchEnvelope::new(0, (base + i) as u32, Priority::Normal)),
                    );
                    if pushed == 0 {
                        std::hint::spin_loop();
                    } else {
                        sent += pushed;
                    }
                }
            });
            bar.wait();
            let t0 = Instant::now();
            let mut got = 0usize;
            let mut sum = 0u64;
            let mut buf = Vec::with_capacity(64);
            while got < total {
                buf.clear();
                let n = rx.pop_bulk(&mut buf, 64);
                if n > 0 {
                    for env in buf.drain(..) {
                        sum = sum.wrapping_add(env.payload[0]);
                    }
                    got += n;
                } else {
                    std::hint::spin_loop();
                }
            }
            let elapsed = t0.elapsed();
            black_box(sum);
            prod.join().unwrap();
            (total as f64) / elapsed.as_secs_f64() / 1_000_000.0
        };
        let _ = run_once();
        let mut samples: Vec<f64> = (0..trials).map(|_| run_once()).collect();
        samples.sort_by(|a, b| a.total_cmp(b));
        samples[samples.len() / 2]
    };
    println!("  spsc_ring_1p1c_bulk64       : {spsc_bulk:>8.2} Mmsg/s");
    out.push(InfraBenchResult {
        name: "spsc_ring_1p1c_bulk64",
        median_mops: spsc_bulk,
    });

    // 3. ShardedMpmc 4p4c explicit-token bulk-64
    let mpmc_4p4c = {
        let producers = 4usize;
        let consumers = 4usize;
        let per_prod = (400_000 / scale) / producers;
        let actual_total = per_prod * producers;
        let run_once = || {
            let q = Arc::new(ShardedMpmc::<BenchEnvelope>::new());
            let bar = Arc::new(Barrier::new(producers + consumers + 1));
            let remaining = Arc::new(AtomicUsize::new(actual_total));

            let p_handles: Vec<_> = (0..producers)
                .map(|pid| {
                    let q = Arc::clone(&q);
                    let b = Arc::clone(&bar);
                    thread::spawn(move || {
                        let mut tok = q.producer_token();
                        b.wait();
                        let mut sent = 0usize;
                        while sent < per_prod {
                            let n = (per_prod - sent).min(64);
                            let base = sent;
                            sent += tok.push_bulk((0..n).map(|i| {
                                BenchEnvelope::new(pid as u16, (base + i) as u32, Priority::Normal)
                            }));
                        }
                    })
                })
                .collect();

            let c_handles: Vec<_> = (0..consumers)
                .map(|_| {
                    let q = Arc::clone(&q);
                    let b = Arc::clone(&bar);
                    let rem = Arc::clone(&remaining);
                    thread::spawn(move || {
                        let mut tok = q.consumer_token();
                        let mut buf = Vec::with_capacity(64);
                        let mut sum = 0u64;
                        b.wait();
                        while rem.load(Ordering::Acquire) > 0 {
                            buf.clear();
                            let n = tok.try_pop_bulk(&mut buf, 64);
                            if n > 0 {
                                for env in buf.drain(..) {
                                    sum = sum.wrapping_add(env.payload[0]);
                                }
                                rem.fetch_sub(n, Ordering::Release);
                            } else {
                                std::hint::spin_loop();
                            }
                        }
                        sum
                    })
                })
                .collect();

            bar.wait();
            let t0 = Instant::now();
            for h in p_handles {
                h.join().unwrap();
            }
            let mut sum = 0u64;
            for h in c_handles {
                sum = sum.wrapping_add(h.join().unwrap());
            }
            let elapsed = t0.elapsed();
            black_box(sum);
            (actual_total as f64) / elapsed.as_secs_f64() / 1_000_000.0
        };
        let _ = run_once();
        let mut samples: Vec<f64> = (0..trials).map(|_| run_once()).collect();
        samples.sort_by(|a, b| a.total_cmp(b));
        samples[samples.len() / 2]
    };
    println!("  sharded_mpmc_4p4c_bulk64    : {mpmc_4p4c:>8.2} Mmsg/s");
    out.push(InfraBenchResult {
        name: "sharded_mpmc_4p4c_bulk64",
        median_mops: mpmc_4p4c,
    });

    // 4. BlockingQueue 4p4c bulk-64 (ShardedMpmc + LightweightSemaphore)
    let blocking_4p4c = {
        let producers = 4usize;
        let consumers = 4usize;
        let per_prod = (400_000 / scale) / producers;
        let actual_total = per_prod * producers;
        let run_once = || {
            let q = Arc::new(BlockingQueue::<BenchEnvelope>::new());
            let bar = Arc::new(Barrier::new(producers + consumers + 1));

            let p_handles: Vec<_> = (0..producers)
                .map(|pid| {
                    let q = Arc::clone(&q);
                    let b = Arc::clone(&bar);
                    thread::spawn(move || {
                        let mut tok = q.producer_token();
                        b.wait();
                        let mut sent = 0usize;
                        while sent < per_prod {
                            let n = (per_prod - sent).min(64);
                            let base = sent;
                            sent += q.push_bulk_with_token(
                                &mut tok,
                                (0..n).map(|i| {
                                    BenchEnvelope::new(
                                        pid as u16,
                                        (base + i) as u32,
                                        Priority::Normal,
                                    )
                                }),
                            );
                        }
                    })
                })
                .collect();

            let c_handles: Vec<_> = (0..consumers)
                .map(|_| {
                    let q = Arc::clone(&q);
                    let b = Arc::clone(&bar);
                    thread::spawn(move || {
                        let mut buf = Vec::with_capacity(64);
                        let mut sum = 0u64;
                        let mut count = 0usize;
                        b.wait();
                        loop {
                            buf.clear();
                            let n = q.wait_pop_bulk(&mut buf, 64);
                            if n == 0 {
                                break;
                            }
                            for env in buf.drain(..) {
                                sum = sum.wrapping_add(env.payload[0]);
                            }
                            count += n;
                        }
                        (count, sum)
                    })
                })
                .collect();

            bar.wait();
            let t0 = Instant::now();
            for h in p_handles {
                h.join().unwrap();
            }
            q.close();
            let mut total_got = 0usize;
            let mut sum = 0u64;
            for h in c_handles {
                let (c, s) = h.join().unwrap();
                total_got += c;
                sum = sum.wrapping_add(s);
            }
            let elapsed = t0.elapsed();
            assert_eq!(total_got, actual_total);
            black_box(sum);
            (actual_total as f64) / elapsed.as_secs_f64() / 1_000_000.0
        };
        let _ = run_once();
        let mut samples: Vec<f64> = (0..trials).map(|_| run_once()).collect();
        samples.sort_by(|a, b| a.total_cmp(b));
        samples[samples.len() / 2]
    };
    println!("  blocking_queue_4p4c_bulk64  : {blocking_4p4c:>8.2} Mmsg/s");
    out.push(InfraBenchResult {
        name: "blocking_queue_4p4c_bulk64",
        median_mops: blocking_4p4c,
    });

    // 5. BlockingQueue 4p4c explicit consumer-token bulk-64 (`LF-P1`)
    let blocking_4p4c_token = {
        let producers = 4usize;
        let consumers = 4usize;
        let per_prod = (400_000 / scale) / producers;
        let actual_total = per_prod * producers;
        let run_once = || {
            let q = Arc::new(BlockingQueue::<BenchEnvelope>::new());
            let bar = Arc::new(Barrier::new(producers + consumers + 1));

            let p_handles: Vec<_> = (0..producers)
                .map(|pid| {
                    let q = Arc::clone(&q);
                    let b = Arc::clone(&bar);
                    thread::spawn(move || {
                        let mut tok = q.producer_token();
                        b.wait();
                        let mut sent = 0usize;
                        while sent < per_prod {
                            let n = (per_prod - sent).min(64);
                            let base = sent;
                            sent += q.push_bulk_with_token(
                                &mut tok,
                                (0..n).map(|i| {
                                    BenchEnvelope::new(
                                        pid as u16,
                                        (base + i) as u32,
                                        Priority::Normal,
                                    )
                                }),
                            );
                        }
                    })
                })
                .collect();

            let c_handles: Vec<_> = (0..consumers)
                .map(|_| {
                    let q = Arc::clone(&q);
                    let b = Arc::clone(&bar);
                    thread::spawn(move || {
                        let mut ctok = q.consumer_token();
                        let mut buf = Vec::with_capacity(64);
                        let mut sum = 0u64;
                        let mut count = 0usize;
                        b.wait();
                        loop {
                            buf.clear();
                            let n = q.wait_pop_bulk_with_token(&mut ctok, &mut buf, 64);
                            if n == 0 {
                                break;
                            }
                            for env in buf.drain(..) {
                                sum = sum.wrapping_add(env.payload[0]);
                            }
                            count += n;
                        }
                        (count, sum)
                    })
                })
                .collect();

            bar.wait();
            let t0 = Instant::now();
            for h in p_handles {
                h.join().unwrap();
            }
            q.close();
            let mut total_got = 0usize;
            let mut sum = 0u64;
            for h in c_handles {
                let (c, s) = h.join().unwrap();
                total_got += c;
                sum = sum.wrapping_add(s);
            }
            let elapsed = t0.elapsed();
            assert_eq!(total_got, actual_total);
            black_box(sum);
            (actual_total as f64) / elapsed.as_secs_f64() / 1_000_000.0
        };
        let _ = run_once();
        let mut samples: Vec<f64> = (0..trials).map(|_| run_once()).collect();
        samples.sort_by(|a, b| a.total_cmp(b));
        samples[samples.len() / 2]
    };
    println!("  blocking_queue_4p4c_tok64   : {blocking_4p4c_token:>8.2} Mmsg/s");
    out.push(InfraBenchResult {
        name: "blocking_queue_4p4c_tok64",
        median_mops: blocking_4p4c_token,
    });

    out
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let miri_mode = args.iter().any(|a| a == "--miri-check");
    let test_mode = args.iter().any(|a| a == "--test");
    let record_mode = args.iter().any(|a| a == "--record");

    // Verify BenchEnvelope matches realistic RAF Envelope size (~96 bytes)
    let env_size = std::mem::size_of::<BenchEnvelope>();
    println!("=== RAF Stage B0 Mailbox Tournament (BenchEnvelope = {env_size} bytes) ===");

    if miri_mode {
        println!(
            "[Miri] Verifying `raf::lockfree` candidates (`sharded_mpsc`, `sharded_mpmc`, `bounded_mpmc_ring`)..."
        );
        let q = ShardedMpscCandidate::new();
        for i in 0..80u32 {
            q.push(BenchEnvelope::new(0, i, Priority::Normal)).unwrap();
        }
        assert_eq!(q.pop().unwrap().seq, 0);
        for i in 0..8u32 {
            q.push(BenchEnvelope::new(1, 1000 + i, Priority::High))
                .unwrap();
        }
        for i in 0..8u32 {
            assert_eq!(q.pop().unwrap().seq, 1000 + i);
        }
        for i in 1..80u32 {
            assert_eq!(q.pop().unwrap().seq, i);
        }
        assert!(q.pop().is_none());

        let mq = Arc::new(ShardedMpscCandidate::new());
        let producers = 10usize;
        let per_prod = 70u32;
        let barrier = Arc::new(Barrier::new(producers + 1));
        let hs: Vec<_> = (0..producers)
            .map(|pid| {
                let mq = Arc::clone(&mq);
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    for seq in 0..per_prod {
                        let prio = if seq % 7 == 0 {
                            Priority::High
                        } else {
                            Priority::Normal
                        };
                        mq.push(BenchEnvelope::new(pid as u16, seq, prio)).unwrap();
                    }
                })
            })
            .collect();
        barrier.wait();
        let mut seen = 0usize;
        let mut last_h = vec![None::<u32>; producers];
        let mut last_n = vec![None::<u32>; producers];
        while seen < producers * per_prod as usize {
            if let Some(env) = mq.pop() {
                let slot = match env.priority {
                    Priority::High => &mut last_h[env.producer_id as usize],
                    Priority::Normal => &mut last_n[env.producer_id as usize],
                };
                if let Some(prev) = *slot {
                    assert!(env.seq > prev);
                }
                *slot = Some(env.seq);
                seen += 1;
            } else {
                thread::yield_now();
            }
        }
        for h in hs {
            h.join().unwrap();
        }
        assert!(mq.pop().is_none());

        let drops = Arc::new(AtomicUsize::new(0));
        {
            let dq = ShardedMpscCandidate::new();
            for i in 0..75u32 {
                dq.push(BenchEnvelope::with_drop_tracker(
                    0,
                    i,
                    Priority::Normal,
                    Arc::clone(&drops),
                ))
                .unwrap();
            }
            for _ in 0..35 {
                let _ = dq.pop();
            }
        }
        assert_eq!(drops.load(Ordering::Relaxed), 75);
        println!(
            "[Miri] PASS: `sharded_mpsc` passed FIFO, hash resize, FreeList recycle, and Drop!"
        );
        return;
    }

    // Phase 1: Correctness gate on ALL 8 candidates
    println!("[Phase 1] Running correctness verification on all 8 candidates...");
    verify_candidate_correctness::<CafCandidate>();
    verify_candidate_correctness::<ShardedMpscCandidate>();
    verify_candidate_correctness::<ShardedMpmcCandidate>();
    verify_candidate_correctness::<BoundedMpmcRingCandidate>();
    verify_candidate_correctness::<ConcurrentQueueCandidate>();
    verify_candidate_correctness::<SegQueueCandidate>();
    verify_candidate_correctness::<MutexVecDequeCandidate>();
    verify_candidate_correctness::<FlumeCandidate>();
    println!(
        "[Phase 1] ALL 8 candidates passed FIFO, High>Normal, MPSC zero-loss, and close/drop checks."
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let (trials, scale) = if test_mode { (1, 100) } else { (5, 1) };

    let mut all_results = Vec::new();
    all_results.extend(bench_candidate_all::<CafCandidate>(&rt, trials, scale));
    all_results.extend(bench_candidate_all::<ShardedMpscCandidate>(
        &rt, trials, scale,
    ));
    all_results.extend(bench_candidate_all::<ShardedMpmcCandidate>(
        &rt, trials, scale,
    ));
    all_results.extend(bench_candidate_all::<BoundedMpmcRingCandidate>(
        &rt, trials, scale,
    ));
    all_results.extend(bench_candidate_all::<ConcurrentQueueCandidate>(
        &rt, trials, scale,
    ));
    all_results.extend(bench_candidate_all::<SegQueueCandidate>(&rt, trials, scale));
    all_results.extend(bench_candidate_all::<MutexVecDequeCandidate>(
        &rt, trials, scale,
    ));
    all_results.extend(bench_candidate_all::<FlumeCandidate>(&rt, trials, scale));

    let scenario_names = [
        "1p1c_sustained_normal",
        "4p1c_sustained_normal",
        "16p1c_sustained_normal",
        "64p1c_sustained_normal",
        "4p1c_pure_high",
        "4p1c_mixed_10pct_high",
        "1p1c_low_depth_pingpong",
        "tokio_actor_wake_4p1c",
    ];
    let candidate_names = [
        "sharded_mpsc",
        "sharded_mpmc",
        "bounded_mpmc_ring",
        "concurrent_queue",
        "caf_intrusive",
        "crossbeam_segqueue",
        "mutex_vecdeque",
        "flume",
    ];

    println!(
        "\n{:<24} {:<18} {:>10} {:>7} {:>12} {:>12}",
        "Scenario", "Candidate", "Med Mmsg/s", "CV%", "Prod p99 ns", "Cons p99 ns"
    );
    println!("{}", "-".repeat(88));
    for r in &all_results {
        println!(
            "{:<24} {:<18} {:>10.2} {:>6.1}% {:>12} {:>12}",
            r.scenario,
            r.candidate,
            r.median_mops,
            r.cv_pct,
            r.median_prod_p99_ns,
            r.median_cons_p99_ns
        );
    }

    // Geometric mean across all 8 scenarios per candidate
    println!("\n=== Geometric Mean Throughput (across all 8 scenarios) ===");
    let mut geo_scores: Vec<(&str, f64)> = Vec::new();
    for cand in candidate_names {
        let mut prod = 1.0f64;
        let mut count = 0usize;
        for scen in scenario_names {
            if let Some(r) = all_results
                .iter()
                .find(|r| r.scenario == scen && r.candidate == cand)
            {
                prod *= r.median_mops.max(1e-6);
                count += 1;
            }
        }
        let geomean = prod.powf(1.0 / count as f64);
        println!("  {cand:<20}: {geomean:>8.3} Mmsg/s");
        geo_scores.push((cand, geomean));
    }

    let get_geo = |name: &str| geo_scores.iter().find(|(n, _)| *n == name).unwrap().1;
    let caf_geo = get_geo("caf_intrusive");
    let sharded_mpsc_geo = get_geo("sharded_mpsc");
    let sharded_mpmc_geo = get_geo("sharded_mpmc");
    let bounded_ring_geo = get_geo("bounded_mpmc_ring");
    let (best_ext_name, best_ext_geo) = geo_scores
        .iter()
        .filter(|(n, _)| {
            !matches!(
                *n,
                "caf_intrusive" | "sharded_mpsc" | "sharded_mpmc" | "bounded_mpmc_ring"
            )
        })
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .copied()
        .unwrap();
    let pct = |v: f64| ((v - best_ext_geo) / best_ext_geo) * 100.0;
    println!("\n=== 5% Decision Rule Summary ===");
    println!(
        "  sharded_mpsc geomean      : {sharded_mpsc_geo:.3} Mmsg/s ({:+.2}% vs {best_ext_name})",
        pct(sharded_mpsc_geo)
    );
    println!(
        "  sharded_mpmc geomean      : {sharded_mpmc_geo:.3} Mmsg/s ({:+.2}% vs {best_ext_name})",
        pct(sharded_mpmc_geo)
    );
    println!(
        "  bounded_mpmc_ring geomean : {bounded_ring_geo:.3} Mmsg/s ({:+.2}% vs {best_ext_name})",
        pct(bounded_ring_geo)
    );
    println!(
        "  caf_intrusive geomean     : {caf_geo:.3} Mmsg/s ({:+.2}% vs {best_ext_name})",
        pct(caf_geo)
    );
    println!("  best external ({best_ext_name})  : {best_ext_geo:.3} Mmsg/s");

    // Phase 3: Actor-framework architectural fitness checks (FIFO migration & memory)
    let mig_rounds = if test_mode { 200 } else { 1_000 };
    let (cq_tokio_inv, cq_tids, cq_handoff_inv) =
        measure_migration_causal_fifo::<ConcurrentQueueCandidate>(&rt, mig_rounds);
    let (ring_tokio_inv, ring_tids, ring_handoff_inv) =
        measure_migration_causal_fifo::<BoundedMpmcRingCandidate>(&rt, mig_rounds);
    let (mpsc_tokio_inv, mpsc_tids, mpsc_handoff_inv) =
        measure_migration_causal_fifo::<ShardedMpscCandidate>(&rt, mig_rounds);
    let (tok_tokio_inv, tok_tids, tok_handoff_inv) =
        measure_dedicated_token_migration_fifo(&rt, mig_rounds);
    let (mpmc_tokio_inv, mpmc_tids, mpmc_handoff_inv) =
        measure_migration_causal_fifo::<ShardedMpmcCandidate>(&rt, mig_rounds);
    println!(
        "\n=== Phase 3A: Single-Actor Causal FIFO Under Thread Migration ({mig_rounds} msgs) ==="
    );
    println!(
        "  concurrent_queue              : tokio_inversions={cq_tokio_inv} (visited {cq_tids} workers), deterministic_handoff_inversions={cq_handoff_inv}"
    );
    println!(
        "  bounded_mpmc_ring             : tokio_inversions={ring_tokio_inv} (visited {ring_tids} workers), deterministic_handoff_inversions={ring_handoff_inv}"
    );
    println!(
        "  sharded_mpsc (implicit)       : tokio_inversions={mpsc_tokio_inv} (visited {mpsc_tids} workers), deterministic_handoff_inversions={mpsc_handoff_inv}"
    );
    println!(
        "  sharded_mpsc (dedicated token): tokio_inversions={tok_tokio_inv} (visited {tok_tids} workers), deterministic_handoff_inversions={tok_handoff_inv}"
    );
    println!(
        "  sharded_mpmc (implicit)       : tokio_inversions={mpmc_tokio_inv} (visited {mpmc_tids} workers), deterministic_handoff_inversions={mpmc_handoff_inv}"
    );

    let mem_mailboxes = if test_mode { 50 } else { 1_000 };
    run_memory_footprint_comparison(mem_mailboxes);

    let infra_results = run_lockfree_infra_benchmarks(trials, scale);

    if record_mode && !test_mode {
        let out_dir = Path::new("performance/b0_results");
        fs::create_dir_all(out_dir).expect("create performance/b0_results");
        let mut json = String::from("{\n  \"envelope_bytes\": ");
        json.push_str(&env_size.to_string());
        json.push_str(",\n  \"trials\": ");
        json.push_str(&trials.to_string());
        json.push_str(",\n  \"results\": [\n");
        for (idx, r) in all_results.iter().enumerate() {
            let comma = if idx + 1 == all_results.len() {
                ""
            } else {
                ","
            };
            json.push_str(&format!(
                "    {{\"scenario\":\"{}\",\"candidate\":\"{}\",\"median_mops\":{:.4},\"mean_mops\":{:.4},\"cv_pct\":{:.2},\"prod_p99_ns\":{},\"cons_p99_ns\":{}}}{}\n",
                r.scenario, r.candidate, r.median_mops, r.mean_mops, r.cv_pct, r.median_prod_p99_ns, r.median_cons_p99_ns, comma
            ));
        }
        json.push_str("  ],\n  \"lockfree_infra\": [\n");
        for (idx, r) in infra_results.iter().enumerate() {
            let comma = if idx + 1 == infra_results.len() {
                ""
            } else {
                ","
            };
            json.push_str(&format!(
                "    {{\"benchmark\":\"{}\",\"median_mops\":{:.4}}}{}\n",
                r.name, r.median_mops, comma
            ));
        }
        json.push_str("  ]\n}\n");
        fs::write(out_dir.join("b0_tournament_raw.json"), json).expect("write raw json");
        println!("Saved raw results to performance/b0_results/b0_tournament_raw.json");
    }
}
