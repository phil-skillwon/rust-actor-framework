#![allow(unsafe_code)]
//! Unbounded lock-free multi-producer single-consumer (MPSC) sharded queue
//! inspired by C++ `concurrentqueue` (`concurrentqueue.h`), specialized for
//! single-consumer workloads such as high-fan-in actors and aggregators.
//!
//! # Key Design Highlights
//! - **Per-producer SPSC sub-queues**: zero producer-to-producer atomic RMW
//!   contention on enqueue.
//! - **Both implicit and explicit producers**:
//!   - Implicit (`push`, `push_bulk`): automatically assigns a sub-queue per OS
//!     thread via a lock-free growable Murmur3 hash table (zero setup).
//!   - Explicit ([`MpscProducerToken`]): pins a logical producer to a dedicated
//!     sub-queue — skips hash lookup AND preserves **100% strict per-producer
//!     causal FIFO even when the producer migrates across Tokio worker threads**.
//! - **32-slot contiguous blocks + ABA-safe `FreeList`**: amortizes heap
//!   allocations by 32× and reuses emptied blocks with zero steady-state `malloc`.
//! - **Single-consumer rotation cursor**: caches producer `tail_idx` (avoiding
//!   cross-core atomic loads on 31/32 pops) and rotates producers every 64 items
//!   for fairness.

use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use crate::lockfree::free_list::{FreeList, FreeListHeader, FreeListNode};
use crate::lockfree::thread_exit::{ExitGate, register_thread_exit_hook};
use crate::lockfree::{
    CachePadded, DEFAULT_BLOCK_SIZE, PushError, hash_thread_uid, try_current_thread_uid,
};

const BLOCK_SIZE: usize = DEFAULT_BLOCK_SIZE;
const BLOCK_MASK: usize = BLOCK_SIZE - 1;
const INITIAL_HASH_CAP: usize = 16;
const CONSUMER_ROTATE_QUOTA: usize = 64;
const EMPTY_TID: u64 = 0;
const CLAIMING_TID: u64 = u64::MAX - 1;
const TOMBSTONE_TID: u64 = u64::MAX;
const LIST_CLOSED_BIT: usize = 1;

const LIFE_STATE_MASK: usize = 0b11;
const LIFE_GEN_STEP: usize = 1usize << 2;
const LIFE_ACTIVE: usize = 0;
const LIFE_INACTIVE: usize = 1;
const LIFE_PARKED_EMPTY: usize = 2;

/// Type-erased intrusive recycling header embedded inside each sub-queue (`PERF-04`).
///
/// Keeping this header non-generic allows OS thread-exit hooks (`FnOnce() + 'static`)
/// to return sub-queues to `SubQueueRecyclePool` in `O(1)` without imposing `T: 'static`
/// or borrowing `&ShardedMpsc<T>` (preserving move-by-value immunity).
struct RecycleSubLink {
    lifecycle: AtomicUsize,
    is_implicit: bool,
    sub_erased: AtomicPtr<()>,
    free_list: FreeListHeader<RecycleSubLink>,
}

// SAFETY: Every `RecycleSubLink` lives inside a heap-allocated `MpscSubQueue<T>`
// registered in `producer_list_head` and stays allocated until `ShardedMpsc::drop`
// (strictly after `ExitGate::mark_dropped()`).
unsafe impl FreeListNode for RecycleSubLink {
    #[inline]
    fn free_list_header(&self) -> &FreeListHeader<Self> {
        &self.free_list
    }
}

struct SubQueueRecyclePool {
    implicit: FreeList<RecycleSubLink>,
    explicit: FreeList<RecycleSubLink>,
}

impl SubQueueRecyclePool {
    fn new() -> Self {
        Self {
            implicit: FreeList::new(),
            explicit: FreeList::new(),
        }
    }

    /// Transitions `link` out of `LIFE_ACTIVE` (bumping its generation counter)
    /// and pushes it onto the appropriate ABA-safe lock-free `FreeList` (`PERF-04`).
    ///
    /// # Safety
    /// `pool` and `link` must point to live allocations kept alive by `&ShardedMpsc`,
    /// `Arc<ShardedMpsc>`, or a locked `ExitGate`.
    #[inline]
    unsafe fn release_link(pool: *const Self, link: *mut RecycleSubLink) {
        // SAFETY: Caller guarantees `link` remains allocated across this call.
        let link_ref = unsafe { &*link };
        let mut cur = link_ref.lifecycle.load(Ordering::Relaxed);
        loop {
            if (cur & LIFE_STATE_MASK) != LIFE_ACTIVE {
                return;
            }
            let next = (cur & !LIFE_STATE_MASK).wrapping_add(LIFE_GEN_STEP) | LIFE_INACTIVE;
            match link_ref.lifecycle.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // SAFETY: Unique transition from `LIFE_ACTIVE` grants exclusive right
        // to push `link` onto its `FreeList`, and `pool` is valid until `Drop`.
        unsafe {
            if link_ref.is_implicit {
                (*pool).implicit.add(link);
            } else {
                (*pool).explicit.add(link);
            }
        }
    }

    #[inline]
    fn try_acquire(&self, is_implicit: bool) -> *mut () {
        let link = if is_implicit {
            self.implicit.try_get()
        } else {
            self.explicit.try_get()
        };
        if link.is_null() {
            return ptr::null_mut();
        }
        // SAFETY: `link` was popped exclusively from `FreeList` and lives until `Drop`.
        let link_ref = unsafe { &*link };
        let mut cur = link_ref.lifecycle.load(Ordering::Acquire);
        loop {
            let next = (cur & !LIFE_STATE_MASK).wrapping_add(LIFE_GEN_STEP) | LIFE_ACTIVE;
            // `SeqCst` transitions the single-word `lifecycle` state to `LIFE_ACTIVE`
            // with `+LIFE_GEN_STEP` ABA increment in a single total order with
            // `SubQueueRecyclePool::release_link` (`LIFE_INACTIVE`) and consumer empty
            // parking (`LIFE_PARKED_EMPTY` in `has_items()`/`len_approx()`) before any push begins.
            match link_ref.lifecycle.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                Ok(_) => return link_ref.sub_erased.load(Ordering::Acquire),
                Err(actual) => cur = actual,
            }
        }
    }
}

#[inline]
fn untag_sub_ptr<T>(p: *mut MpscSubQueue<T>) -> *mut MpscSubQueue<T> {
    p.map_addr(|a| a & !LIST_CLOSED_BIT)
}

#[inline]
fn is_list_closed_ptr<T>(p: *mut MpscSubQueue<T>) -> bool {
    (p.addr() & LIST_CLOSED_BIT) != 0
}

#[repr(C)]
struct MpscBlock<T> {
    slots: [UnsafeCell<MaybeUninit<T>>; BLOCK_SIZE],
    next: AtomicPtr<MpscBlock<T>>,
    free_list: FreeListHeader<MpscBlock<T>>,
    alloc_next: AtomicPtr<MpscBlock<T>>,
}

// SAFETY: Every `MpscBlock` is linked into `ShardedMpsc::all_blocks_head` and
// remains at a stable heap address until `ShardedMpsc::drop`.
unsafe impl<T> FreeListNode for MpscBlock<T> {
    #[inline]
    fn free_list_header(&self) -> &FreeListHeader<Self> {
        &self.free_list
    }
}

impl<T> MpscBlock<T> {
    fn new_boxed() -> *mut Self {
        Box::into_raw(Box::new(Self {
            slots: [const { UnsafeCell::new(MaybeUninit::uninit()) }; BLOCK_SIZE],
            next: AtomicPtr::new(ptr::null_mut()),
            free_list: FreeListHeader::new(),
            alloc_next: AtomicPtr::new(ptr::null_mut()),
        }))
    }
}

const SUB_IDLE: u8 = 0;
const SUB_PUSHING: u8 = 1;
const SUB_CLOSED: u8 = 2;

struct ProducerSide<T> {
    tail_block: *mut MpscBlock<T>,
    local_tail: usize,
    has_pushed: bool,
}

struct ConsumerSide<T> {
    head_block: *mut MpscBlock<T>,
    cached_tail: usize,
    has_popped: bool,
}

/// Zero-sized 64-byte alignment separator for `#[repr(C)]` cache-line boundaries.
#[repr(align(64))]
struct Align64;

#[repr(C, align(64))]
struct MpscSubQueue<T> {
    // Cache Line 0: Producer-exclusive hot fields (40B)
    tail_idx: AtomicUsize,
    push_state: AtomicU8,
    prod: UnsafeCell<ProducerSide<T>>,
    // Cache Line 1: Consumer-exclusive hot fields + read-only list link (40B, `LF-P2`).
    // `head_idx` is atomic so any thread can safely call `has_items()` / `len_approx()`
    // without data races while the sole consumer updates it with a single store.
    _cons_pad: Align64,
    head_idx: AtomicUsize,
    cons: UnsafeCell<ConsumerSide<T>>,
    next_prod: AtomicPtr<MpscSubQueue<T>>,
    // Cache Line 2: Cold thread-exit/token reclamation header (isolated from consumer writes)
    _recycle_pad: Align64,
    recycle_link: RecycleSubLink,
}

#[cfg(not(loom))]
const _: () = {
    assert!(std::mem::offset_of!(MpscSubQueue<()>, head_idx) == 64);
    assert!(std::mem::offset_of!(MpscSubQueue<()>, next_prod) < 128);
    assert!(std::mem::offset_of!(MpscSubQueue<()>, recycle_link) == 128);
    assert!(std::mem::size_of::<MpscSubQueue<()>>() == 192);
};

struct HashKvp {
    key: AtomicU64,
    value: AtomicPtr<()>,
}

/// Non-generic doubly-linked lock-free open-addressing thread-ID table.
///
/// Tracks exact `live_slots` (`BUG-01`) rather than historical cumulative
/// tombstones so short-lived OS thread churn reuses `TOMBSTONE_TID` entries in
/// place with **zero** table doubling or generation leaks.
struct ProducerHash {
    capacity: usize,
    live_slots: AtomicUsize,
    entries: Box<[HashKvp]>,
    prev: *mut ProducerHash,
    next: AtomicPtr<ProducerHash>,
}

impl ProducerHash {
    fn new_raw(capacity: usize, prev: *mut Self) -> *mut Self {
        let mut entries = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            entries.push(HashKvp {
                key: AtomicU64::new(EMPTY_TID),
                value: AtomicPtr::new(ptr::null_mut()),
            });
        }
        Box::into_raw(Box::new(Self {
            capacity,
            live_slots: AtomicUsize::new(0),
            entries: entries.into_boxed_slice(),
            prev,
            next: AtomicPtr::new(ptr::null_mut()),
        }))
    }

    /// Marks `tid` as [`TOMBSTONE_TID`] across `start` and every linked older
    /// (`prev`) and newer (`next`) generation, decrementing `live_slots` on
    /// each table that held `tid` (`BUG-01`).
    ///
    /// # Safety
    /// Caller must hold `ExitGate`'s live lock (or `&ShardedMpsc`) so no hash
    /// table is freed concurrently.
    unsafe fn tombstone_tid_all_generations(start: *mut Self, tid: u64, hashed: usize) {
        // SAFETY: `start` is non-null and kept alive by the caller.
        let mut back = unsafe { (*start).prev };
        while !back.is_null() {
            // SAFETY: Published hash tables remain valid until `Drop` acquires `ExitGate`.
            let h = unsafe { &*back };
            Self::tombstone_in_table(h, tid, hashed);
            back = h.prev;
        }
        let mut fwd = start;
        while !fwd.is_null() {
            // SAFETY: Published hash tables remain valid until `Drop` acquires `ExitGate`.
            let h = unsafe { &*fwd };
            Self::tombstone_in_table(h, tid, hashed);
            fwd = h.next.load(Ordering::Acquire);
        }
    }

    fn tombstone_in_table(h: &Self, tid: u64, hashed: usize) {
        let mask = h.capacity - 1;
        let mut idx = hashed & mask;
        for _ in 0..h.capacity {
            let entry = &h.entries[idx];
            match entry.key.compare_exchange(
                tid,
                TOMBSTONE_TID,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    h.live_slots.fetch_sub(1, Ordering::AcqRel);
                    break;
                }
                Err(EMPTY_TID) => break,
                Err(_) => idx = (idx + 1) & mask,
            }
        }
    }
}

struct ConsumerCursor<T> {
    cur_prod: *mut MpscSubQueue<T>,
    consumed_from_cur: usize,
}

/// Unbounded lock-free sharded MPSC queue with per-producer SPSC sub-queues,
/// lock-free block recycling, and OS thread-exit sub-queue reclamation.
///
/// For compile-time-safe single-consumer enforcement, use [`ShardedMpsc::channel`],
/// which returns `(ShardedMpscSender<T>, ShardedMpscReceiver<T>)`.
///
/// # Examples
///
/// ```
/// use raf::lockfree::ShardedMpsc;
///
/// let (tx, mut rx) = ShardedMpsc::<u32>::channel();
/// tx.push(1).unwrap();
///
/// let mut dedicated = tx.dedicated_sender();
/// assert_eq!(dedicated.push_bulk([2, 3, 4]), 3);
///
/// let mut got = Vec::new();
/// assert_eq!(rx.pop_bulk(&mut got, 8), 4);
/// got.sort_unstable();
/// assert_eq!(got, vec![1, 2, 3, 4]);
/// ```
pub struct ShardedMpsc<T> {
    producer_hash: AtomicPtr<ProducerHash>,
    resize_lock: AtomicBool,
    producer_list_head: AtomicPtr<MpscSubQueue<T>>,
    free_list: FreeList<MpscBlock<T>>,
    all_blocks_head: AtomicPtr<MpscBlock<T>>,
    closed: AtomicBool,
    exit_gate: OnceLock<Arc<ExitGate>>,
    recycle_pool: OnceLock<Box<SubQueueRecyclePool>>,
    consumer: CachePadded<UnsafeCell<ConsumerCursor<T>>>,
}

// SAFETY: Items `T: Send` are transferred from producers to the single consumer
// via Release/Acquire edges on each sub-queue's `tail_idx` and `block.next`.
unsafe impl<T: Send> Send for ShardedMpsc<T> {}
// SAFETY: Concurrent producers synchronize via lock-free hash/CAS/FreeList;
// consumer-only methods either require `&mut self` (safe) or document the
// single-consumer `unsafe` precondition (`pop_unchecked`).
unsafe impl<T: Send> Sync for ShardedMpsc<T> {}

/// Explicit producer token bound to a single [`ShardedMpsc<T>`] sub-queue.
///
/// Enqueuing via a token skips the implicit thread-ID hash lookup AND guarantees
/// **strict per-token causal FIFO** even if the owning task migrates across OS
/// threads (e.g. Tokio work-stealing workers).
pub struct MpscProducerToken<'q, T> {
    queue: &'q ShardedMpsc<T>,
    sub: *mut MpscSubQueue<T>,
    // `!Sync`: only one thread at a time may push through a given token (`&mut self`).
    _not_sync: PhantomData<*mut ()>,
}

// SAFETY: A token exclusively owns the producer side of its dedicated sub-queue
// (`&mut self` on push), so transferring it between threads is safe when `T: Send`.
unsafe impl<T: Send> Send for MpscProducerToken<'_, T> {}

impl<'q, T> MpscProducerToken<'q, T> {
    /// Enqueues `item` directly into this token's dedicated sub-queue in strict
    /// FIFO order (zero hash lookup, zero producer-to-producer contention).
    #[inline]
    pub fn push(&mut self, item: T) -> Result<(), PushError<T>> {
        if self.queue.closed.load(Ordering::Acquire) {
            return Err(PushError::Closed(item));
        }
        // SAFETY: `&mut self` guarantees exclusive producer access to `self.sub`.
        unsafe { self.queue.try_push_into_sub(self.sub, item) }
    }

    /// Enqueues all items from `iter` into this token's dedicated sub-queue
    /// with a single release fence at the end of the batch.
    pub fn push_bulk<I: IntoIterator<Item = T>>(&mut self, iter: I) -> usize {
        if self.queue.closed.load(Ordering::Acquire) {
            return 0;
        }
        // SAFETY: `&mut self` guarantees exclusive producer access to `self.sub`.
        unsafe { self.queue.push_bulk_into_sub(self.sub, iter) }
    }
}

impl<T> Drop for MpscProducerToken<'_, T> {
    fn drop(&mut self) {
        // SAFETY: Token borrows `&'q ShardedMpsc<T>`, so `self.sub` is valid and
        // exclusively owned on the producer side until returned to `recycle_pool`.
        unsafe { self.queue.release_subqueue(self.sub) };
    }
}

impl<T> ShardedMpsc<T> {
    /// Creates a new empty [`ShardedMpsc<T>`] with zero upfront heap allocations.
    pub fn new() -> Self {
        Self {
            producer_hash: AtomicPtr::new(ptr::null_mut()),
            resize_lock: AtomicBool::new(false),
            producer_list_head: AtomicPtr::new(ptr::null_mut()),
            free_list: FreeList::new(),
            all_blocks_head: AtomicPtr::new(ptr::null_mut()),
            closed: AtomicBool::new(false),
            exit_gate: OnceLock::new(),
            recycle_pool: OnceLock::new(),
            consumer: CachePadded::new(UnsafeCell::new(ConsumerCursor {
                cur_prod: ptr::null_mut(),
                consumed_from_cur: 0,
            })),
        }
    }

    /// Creates a safe split `(ShardedMpscSender<T>, ShardedMpscReceiver<T>)`
    /// pair enforcing single-consumer safety at compile time.
    pub fn channel() -> (ShardedMpscSender<T>, ShardedMpscReceiver<T>) {
        let q = Arc::new(Self::new());
        (
            ShardedMpscSender {
                queue: Arc::clone(&q),
            },
            ShardedMpscReceiver { queue: q },
        )
    }

    /// Creates an explicit [`MpscProducerToken`] backed by a dedicated
    /// (or recycled inactive explicit) sub-queue, preserving strict FIFO even
    /// across Tokio worker thread migrations.
    pub fn producer_token(&self) -> MpscProducerToken<'_, T> {
        let sub = self.recycle_or_create_subqueue(false);
        MpscProducerToken {
            queue: self,
            sub,
            _not_sync: PhantomData,
        }
    }

    /// Marks the queue as closed and seals every registered producer sub-queue
    /// so subsequent pushes immediately return [`PushError::Closed`] and zero
    /// concurrent pushes can be stranded after [`Self::close_and_drain_unchecked`].
    #[inline]
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let mut head = self.producer_list_head.load(Ordering::Acquire);
        let p_head = loop {
            if is_list_closed_ptr(head) {
                break untag_sub_ptr(head);
            }
            let tagged = head.map_addr(|a| a | LIST_CLOSED_BIT);
            match self.producer_list_head.compare_exchange_weak(
                head,
                tagged,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break head,
                Err(actual) => head = actual,
            }
        };
        let mut p = p_head;
        while !p.is_null() {
            // SAFETY: Registered sub-queues live until `ShardedMpsc::drop`.
            let sub = unsafe { &*p };
            loop {
                match sub.push_state.compare_exchange(
                    SUB_IDLE,
                    SUB_CLOSED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) | Err(SUB_CLOSED) => break,
                    Err(_) => {
                        std::hint::spin_loop();
                        std::thread::yield_now();
                    }
                }
            }
            p = sub.next_prod.load(Ordering::Acquire);
        }
    }

    /// Returns `true` if [`Self::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Enqueues `item` using the calling OS thread's implicit sub-queue.
    ///
    /// Performs zero producer-to-producer contention on the steady-state fast path.
    #[inline]
    pub fn push(&self, item: T) -> Result<(), PushError<T>> {
        if self.closed.load(Ordering::Acquire) {
            return Err(PushError::Closed(item));
        }
        let (sub, release_after) = self.get_or_add_implicit_producer();
        struct ReleaseGuard<'a, T> {
            q: &'a ShardedMpsc<T>,
            sub: *mut MpscSubQueue<T>,
            release: bool,
        }
        impl<T> Drop for ReleaseGuard<'_, T> {
            #[inline]
            fn drop(&mut self) {
                if self.release {
                    // SAFETY: `self.sub` remains valid for `&self` and caller
                    // holds exclusive producer ownership until released.
                    unsafe { self.q.release_subqueue(self.sub) };
                }
            }
        }
        let _guard = ReleaseGuard {
            q: self,
            sub,
            release: release_after,
        };
        // SAFETY: `sub` is uniquely owned on the producer side by this thread/guard.
        unsafe { self.try_push_into_sub(sub, item) }
    }

    /// Enqueues all items from `iter` into the calling OS thread's implicit
    /// sub-queue with a single amortized release store.
    pub fn push_bulk<I: IntoIterator<Item = T>>(&self, iter: I) -> usize {
        if self.closed.load(Ordering::Acquire) {
            return 0;
        }
        let (sub, release_after) = self.get_or_add_implicit_producer();
        struct ReleaseGuard<'a, T> {
            q: &'a ShardedMpsc<T>,
            sub: *mut MpscSubQueue<T>,
            release: bool,
        }
        impl<T> Drop for ReleaseGuard<'_, T> {
            #[inline]
            fn drop(&mut self) {
                if self.release {
                    // SAFETY: `self.sub` remains valid for `&self` and caller
                    // holds exclusive producer ownership until released.
                    unsafe { self.q.release_subqueue(self.sub) };
                }
            }
        }
        let _guard = ReleaseGuard {
            q: self,
            sub,
            release: release_after,
        };
        // SAFETY: `sub` is uniquely owned on the producer side by this thread/guard.
        unsafe { self.push_bulk_into_sub(sub, iter) }
    }

    /// Safe single-consumer pop when the caller has exclusive `&mut self`.
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        // SAFETY: `&mut self` guarantees exclusive consumer access.
        unsafe { self.pop_unchecked() }
    }

    /// Safe single-consumer batched pop into an uninitialized slice when the
    /// caller has exclusive `&mut self`.
    #[inline]
    pub fn pop_batch_into(&mut self, out: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: `&mut self` guarantees exclusive consumer access.
        unsafe { self.pop_batch_unchecked_into(out) }
    }

    /// Safe single-consumer bulk pop when the caller has exclusive `&mut self`.
    #[inline]
    pub fn pop_bulk(&mut self, out: &mut Vec<T>, max: usize) -> usize {
        // SAFETY: `&mut self` guarantees exclusive consumer access.
        unsafe { self.pop_bulk_unchecked(out, max) }
    }

    /// Single-consumer pop through a shared `&self` reference.
    ///
    /// # Safety
    /// Caller must ensure at most one thread executes `pop_unchecked`,
    /// `pop_bulk_unchecked`, or `close_and_drain_unchecked` concurrently.
    #[inline]
    pub unsafe fn pop_unchecked(&self) -> Option<T> {
        // SAFETY: Caller upholds the single-consumer MPSC invariant.
        let cursor = unsafe { &mut *self.consumer.get() };
        let mut cur = cursor.cur_prod;
        if cur.is_null() {
            cur = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
            if cur.is_null() {
                return None;
            }
            cursor.cur_prod = cur;
            cursor.consumed_from_cur = 0;
        }

        // SAFETY: `cur` is a live registered sub-queue and we are the sole consumer.
        if let Some(val) = unsafe { self.dequeue_from_sub(cur) } {
            cursor.consumed_from_cur += 1;
            if cursor.consumed_from_cur >= CONSUMER_ROTATE_QUOTA {
                // SAFETY: `cur` remains valid until `ShardedMpsc::drop`.
                let next = unsafe { (*cur).next_prod.load(Ordering::Acquire) };
                cursor.cur_prod = if next.is_null() {
                    untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire))
                } else {
                    next
                };
                cursor.consumed_from_cur = 0;
            }
            return Some(val);
        }

        // Current sub-queue empty: scan remaining producers, reloading head on wrap.
        // SAFETY: `cur` remains valid until `ShardedMpsc::drop`.
        let mut ptr = unsafe { (*cur).next_prod.load(Ordering::Acquire) };
        let mut wrapped = false;
        loop {
            if ptr.is_null() {
                if wrapped {
                    return None;
                }
                wrapped = true;
                ptr = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
                if ptr.is_null() || ptr == cur {
                    return None;
                }
            } else if ptr == cur {
                return None;
            }

            // SAFETY: `ptr` is a live registered sub-queue and we are the sole consumer.
            if let Some(val) = unsafe { self.dequeue_from_sub(ptr) } {
                cursor.cur_prod = ptr;
                cursor.consumed_from_cur = 1;
                return Some(val);
            }
            // SAFETY: `ptr` remains valid until `ShardedMpsc::drop`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
        }
    }

    /// Single-consumer batched pop into an uninitialized slice, amortizing
    /// `sub.head_idx` Release stores across contiguous block runs while
    /// preserving multi-producer rotation fairness.
    ///
    /// Returns the exact number `n <= out.len()` of initialized items written
    /// to `out[0..n]`.
    ///
    /// # Safety
    /// Caller must ensure single-consumer exclusive access.
    #[inline]
    pub unsafe fn pop_batch_unchecked_into(&self, out: &mut [MaybeUninit<T>]) -> usize {
        let total_cap = out.len();
        if total_cap == 0 {
            return 0;
        }
        // SAFETY: Caller upholds the single-consumer MPSC invariant.
        let cursor = unsafe { &mut *self.consumer.get() };
        let mut cur = cursor.cur_prod;
        if cur.is_null() {
            cur = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
            if cur.is_null() {
                return 0;
            }
            cursor.cur_prod = cur;
            cursor.consumed_from_cur = 0;
        }

        let mut popped = 0usize;

        // 1. Drain current active sub-queue up to its remaining rotation quota.
        let quota_left = CONSUMER_ROTATE_QUOTA
            .saturating_sub(cursor.consumed_from_cur)
            .max(1);
        let first_limit = total_cap.min(quota_left);
        // SAFETY: `cur` is a live registered sub-queue and we are the sole consumer.
        let n0 = unsafe { self.dequeue_batch_from_sub(cur, &mut out[..first_limit]) };
        if n0 > 0 {
            popped += n0;
            cursor.consumed_from_cur += n0;
            if cursor.consumed_from_cur >= CONSUMER_ROTATE_QUOTA {
                // SAFETY: `cur` remains valid until `ShardedMpsc::drop`.
                let next = unsafe { (*cur).next_prod.load(Ordering::Acquire) };
                cursor.cur_prod = if next.is_null() {
                    untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire))
                } else {
                    next
                };
                cursor.consumed_from_cur = 0;
            }
            if popped == total_cap {
                return popped;
            }
        }

        // 2. Scan remaining sub-queues once around the ring to top up the batch
        //    (or find the first non-empty sub-queue if `cur` was empty).
        let start = cur;
        // SAFETY: `start` remains valid until `ShardedMpsc::drop`.
        let mut ptr = unsafe { (*start).next_prod.load(Ordering::Acquire) };
        let mut wrapped = false;
        while popped < total_cap {
            if ptr.is_null() {
                if wrapped {
                    break;
                }
                wrapped = true;
                ptr = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
                if ptr.is_null() || ptr == start {
                    break;
                }
            } else if ptr == start {
                break;
            }

            let take_max = (total_cap - popped).min(CONSUMER_ROTATE_QUOTA);
            // SAFETY: `ptr` is a live registered sub-queue and we are the sole consumer.
            let n =
                unsafe { self.dequeue_batch_from_sub(ptr, &mut out[popped..popped + take_max]) };
            if n > 0 {
                popped += n;
                if n >= CONSUMER_ROTATE_QUOTA {
                    // SAFETY: `ptr` remains valid until `ShardedMpsc::drop`.
                    let next = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
                    cursor.cur_prod = if next.is_null() {
                        untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire))
                    } else {
                        next
                    };
                    cursor.consumed_from_cur = 0;
                } else {
                    cursor.cur_prod = ptr;
                    cursor.consumed_from_cur = n;
                }
            }
            // SAFETY: `ptr` remains valid until `ShardedMpsc::drop`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
        }

        popped
    }

    /// Single-consumer bulk pop appending up to `max` items into `out`.
    ///
    /// # Safety
    /// Caller must ensure single-consumer exclusive access.
    pub unsafe fn pop_bulk_unchecked(&self, out: &mut Vec<T>, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        out.reserve(max.min(64));
        let mut total = 0usize;
        while total < max {
            let chunk = (max - total).min(64);
            out.reserve(chunk);
            let old_len = out.len();
            let spare = &mut out.spare_capacity_mut()[..chunk];
            // SAFETY: Single-consumer invariant upheld by caller; `spare` has
            // length `chunk` and `pop_batch_unchecked_into` initializes `0..n`.
            let n = unsafe { self.pop_batch_unchecked_into(spare) };
            if n == 0 {
                break;
            }
            // SAFETY: `pop_batch_unchecked_into` initialized exact `n` elements.
            unsafe {
                out.set_len(old_len + n);
            }
            total += n;
        }
        total
    }

    /// Closes the queue, seals all concurrent producer sub-queues, and drains
    /// every remaining item through `on_drop`, returning the number of drained items.
    ///
    /// # Safety
    /// Caller must ensure single-consumer exclusive access.
    pub unsafe fn close_and_drain_unchecked_with(&self, mut on_drop: impl FnMut(T)) -> usize {
        self.close();
        let mut count = 0;
        // SAFETY: Single-consumer invariant upheld by caller.
        while let Some(v) = unsafe { self.pop_unchecked() } {
            on_drop(v);
            count += 1;
        }
        count
    }

    /// Closes the queue and drains all currently queued items, returning the
    /// number of drained items.
    ///
    /// # Safety
    /// Caller must ensure single-consumer exclusive access.
    pub unsafe fn close_and_drain_unchecked(&self) -> usize {
        // SAFETY: Single-consumer invariant upheld by caller.
        unsafe { self.close_and_drain_unchecked_with(|_| {}) }
    }

    /// Single-consumer conditional prefix batch pop (`PERF-05`), inspecting each
    /// ready `&T` in FIFO order within its sub-queue and stopping BEFORE the
    /// first item for which `take(&item)` returns `false`.
    ///
    /// # Safety
    /// Caller must ensure single-consumer exclusive access.
    #[inline]
    pub unsafe fn pop_batch_while_unchecked_into(
        &self,
        out: &mut [MaybeUninit<T>],
        mut take: impl FnMut(&T) -> bool,
    ) -> usize {
        let total_cap = out.len();
        if total_cap == 0 {
            return 0;
        }
        // SAFETY: Caller upholds the single-consumer MPSC invariant.
        let cursor = unsafe { &mut *self.consumer.get() };
        let mut cur = cursor.cur_prod;
        if cur.is_null() {
            cur = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
            if cur.is_null() {
                return 0;
            }
            cursor.cur_prod = cur;
            cursor.consumed_from_cur = 0;
        }

        struct UnwindDropGuard<'a, T> {
            out: &'a mut [MaybeUninit<T>],
            popped: usize,
            armed: bool,
        }
        impl<T> Drop for UnwindDropGuard<'_, T> {
            #[inline]
            fn drop(&mut self) {
                if self.armed {
                    for slot in &mut self.out[..self.popped] {
                        // SAFETY: `0..self.popped` were moved out of committed sub-queues
                        // and are exclusively owned here during panic unwinding.
                        unsafe { slot.assume_init_drop() };
                    }
                }
            }
        }

        let mut out_guard = UnwindDropGuard {
            out,
            popped: 0,
            armed: true,
        };
        let quota_left = CONSUMER_ROTATE_QUOTA
            .saturating_sub(cursor.consumed_from_cur)
            .max(1);
        let first_limit = total_cap.min(quota_left);
        // SAFETY: `cur` is a live registered sub-queue and we are the sole consumer.
        let (n0, stopped0) = unsafe {
            self.dequeue_batch_while_from_sub(cur, &mut out_guard.out[..first_limit], &mut take)
        };
        if n0 > 0 {
            out_guard.popped += n0;
            cursor.consumed_from_cur += n0;
            if cursor.consumed_from_cur >= CONSUMER_ROTATE_QUOTA {
                // SAFETY: `cur` remains valid until `ShardedMpsc::drop`.
                let next = unsafe { (*cur).next_prod.load(Ordering::Acquire) };
                cursor.cur_prod = if next.is_null() {
                    untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire))
                } else {
                    next
                };
                cursor.consumed_from_cur = 0;
            }
            if out_guard.popped == total_cap || stopped0 {
                out_guard.armed = false;
                return out_guard.popped;
            }
        } else if stopped0 {
            cursor.cur_prod = cur;
            out_guard.armed = false;
            return 0;
        }

        let start = cur;
        // SAFETY: `start` remains valid until `ShardedMpsc::drop`.
        let mut ptr = unsafe { (*start).next_prod.load(Ordering::Acquire) };
        let mut wrapped = false;
        while out_guard.popped < total_cap {
            if ptr.is_null() {
                if wrapped {
                    break;
                }
                wrapped = true;
                ptr = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
                if ptr.is_null() || ptr == start {
                    break;
                }
            } else if ptr == start {
                break;
            }

            let take_max = (total_cap - out_guard.popped).min(CONSUMER_ROTATE_QUOTA);
            let popped_so_far = out_guard.popped;
            // SAFETY: `ptr` is a live registered sub-queue and we are the sole consumer.
            let (n, stopped) = unsafe {
                self.dequeue_batch_while_from_sub(
                    ptr,
                    &mut out_guard.out[popped_so_far..popped_so_far + take_max],
                    &mut take,
                )
            };
            if n > 0 {
                out_guard.popped += n;
                if n >= CONSUMER_ROTATE_QUOTA && !stopped {
                    // SAFETY: `ptr` remains valid until `ShardedMpsc::drop`.
                    let next = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
                    cursor.cur_prod = if next.is_null() {
                        untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire))
                    } else {
                        next
                    };
                    cursor.consumed_from_cur = 0;
                } else {
                    cursor.cur_prod = ptr;
                    cursor.consumed_from_cur = n;
                }
            } else if stopped {
                cursor.cur_prod = ptr;
                cursor.consumed_from_cur = 0;
            }
            if stopped {
                break;
            }
            // SAFETY: `ptr` remains valid until `ShardedMpsc::drop`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
        }

        out_guard.armed = false;
        out_guard.popped
    }

    /// Returns `true` if at least one producer sub-queue currently holds a
    /// queued item.
    ///
    /// Safe to call from any thread (including Dekker `SeqCst` double-checks
    /// before parking the consumer).
    #[inline]
    pub fn has_items(&self) -> bool {
        let mut p = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !p.is_null() {
            // SAFETY: Registered sub-queues live until `ShardedMpsc::drop`.
            let sub = unsafe { &*p };
            let life = sub.recycle_link.lifecycle.load(Ordering::Acquire);
            if (life & LIFE_STATE_MASK) == LIFE_PARKED_EMPTY {
                p = sub.next_prod.load(Ordering::Acquire);
                continue;
            }
            // Load `head_idx` BEFORE `tail_idx` so `tail >= head` holds
            // monotonically even under concurrent consumer pops.
            let head = sub.head_idx.load(Ordering::Acquire);
            let tail = sub.tail_idx.load(Ordering::Acquire);
            if tail != head {
                return true;
            }
            if (life & LIFE_STATE_MASK) == LIFE_INACTIVE {
                let _ = sub.recycle_link.lifecycle.compare_exchange(
                    life,
                    (life & !LIFE_STATE_MASK) | LIFE_PARKED_EMPTY,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            }
            p = sub.next_prod.load(Ordering::Acquire);
        }
        false
    }

    /// Returns `true` if all producer sub-queues currently appear empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        !self.has_items()
    }

    /// Returns a race-free approximate count of queued items across all
    /// producer sub-queues (safe to call from any thread).
    #[inline]
    pub fn len_approx(&self) -> usize {
        let mut total = 0usize;
        let mut p = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !p.is_null() {
            // SAFETY: Registered sub-queues live until `ShardedMpsc::drop`.
            let sub = unsafe { &*p };
            let life = sub.recycle_link.lifecycle.load(Ordering::Acquire);
            if (life & LIFE_STATE_MASK) == LIFE_PARKED_EMPTY {
                p = sub.next_prod.load(Ordering::Acquire);
                continue;
            }
            let head = sub.head_idx.load(Ordering::Acquire);
            let tail = sub.tail_idx.load(Ordering::Acquire);
            let len = tail.wrapping_sub(head);
            total = total.saturating_add(len);
            if len == 0 && (life & LIFE_STATE_MASK) == LIFE_INACTIVE {
                let _ = sub.recycle_link.lifecycle.compare_exchange(
                    life,
                    (life & !LIFE_STATE_MASK) | LIFE_PARKED_EMPTY,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            }
            p = sub.next_prod.load(Ordering::Acquire);
        }
        total
    }

    /// Returns an estimate of the total queued items across all producer sub-queues.
    ///
    /// # Safety
    /// Retained for compatibility; delegates to the race-free [`Self::len_approx`].
    pub unsafe fn size_approx_unchecked(&self) -> usize {
        self.len_approx()
    }

    /// Returns the total number of registered producer sub-queues (for
    /// diagnostics and thread-exit reclamation verification).
    pub fn subqueue_count(&self) -> usize {
        let mut count = 0usize;
        let mut p = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !p.is_null() {
            count += 1;
            // SAFETY: Registered sub-queues live until `ShardedMpsc::drop`.
            p = unsafe { (*p).next_prod.load(Ordering::Acquire) };
        }
        count
    }

    /// Exact heap bytes currently retained by this queue (hash tables,
    /// sub-queue headers, and allocated blocks). Useful for diagnostics & benchmarks.
    pub fn exact_heap_bytes(&self) -> usize {
        let mut bytes = 0usize;
        let mut h = self.producer_hash.load(Ordering::Acquire);
        while !h.is_null() {
            // SAFETY: Hash generations remain allocated until `ShardedMpsc::drop`.
            let hr = unsafe { &*h };
            bytes +=
                std::mem::size_of::<ProducerHash>() + hr.capacity * std::mem::size_of::<HashKvp>();
            h = hr.prev;
        }
        let mut p = untag_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !p.is_null() {
            bytes += std::mem::size_of::<MpscSubQueue<T>>();
            // SAFETY: Sub-queues remain allocated until `ShardedMpsc::drop`.
            p = unsafe { (*p).next_prod.load(Ordering::Acquire) };
        }
        let mut b = self.all_blocks_head.load(Ordering::Acquire);
        while !b.is_null() {
            bytes += std::mem::size_of::<MpscBlock<T>>();
            // SAFETY: Blocks remain allocated until `ShardedMpsc::drop`.
            b = unsafe { (*b).alloc_next.load(Ordering::Acquire) };
        }
        bytes
    }

    #[inline]
    fn requisition_block(&self) -> *mut MpscBlock<T> {
        let recycled = self.free_list.try_get();
        if !recycled.is_null() {
            // SAFETY: Exclusively owned after popping from `free_list`.
            unsafe { (*recycled).next.store(ptr::null_mut(), Ordering::Relaxed) };
            return recycled;
        }
        let block = MpscBlock::new_boxed();
        let mut head = self.all_blocks_head.load(Ordering::Relaxed);
        loop {
            // SAFETY: Newly allocated `block` is exclusively ours until published.
            unsafe { (*block).alloc_next.store(head, Ordering::Relaxed) };
            match self.all_blocks_head.compare_exchange_weak(
                head,
                block,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => return block,
                Err(actual) => head = actual,
            }
        }
    }

    #[inline]
    fn get_or_init_recycle_pool(&self) -> &SubQueueRecyclePool {
        self.recycle_pool
            .get_or_init(|| Box::new(SubQueueRecyclePool::new()))
    }

    // SAFETY: Caller guarantees `sub` belongs to `self` and holds exclusive
    // producer ownership transitioning `sub` out of `LIFE_ACTIVE`.
    #[inline]
    unsafe fn release_subqueue(&self, sub: *mut MpscSubQueue<T>) {
        let pool_ptr: *const SubQueueRecyclePool = ptr::from_ref(self.get_or_init_recycle_pool());
        // SAFETY: `addr_of!` avoids forming any `&mut MpscSubQueue<T>` alias.
        let link_ptr: *mut RecycleSubLink =
            unsafe { ptr::addr_of!((*sub).recycle_link).cast_mut() };
        // SAFETY: `pool_ptr` and `link_ptr` are valid for `&self`.
        unsafe { SubQueueRecyclePool::release_link(pool_ptr, link_ptr) };
    }

    fn recycle_or_create_subqueue(&self, is_implicit: bool) -> *mut MpscSubQueue<T> {
        let pool = self.get_or_init_recycle_pool();
        let recycled = pool.try_acquire(is_implicit).cast::<MpscSubQueue<T>>();
        if !recycled.is_null() {
            return recycled;
        }

        let initial_block = self.requisition_block();
        let sub = Box::into_raw(Box::new(MpscSubQueue {
            tail_idx: AtomicUsize::new(0),
            push_state: AtomicU8::new(SUB_IDLE),
            prod: UnsafeCell::new(ProducerSide {
                tail_block: initial_block,
                local_tail: 0,
                has_pushed: false,
            }),
            _cons_pad: Align64,
            head_idx: AtomicUsize::new(0),
            cons: UnsafeCell::new(ConsumerSide {
                head_block: initial_block,
                cached_tail: 0,
                has_popped: false,
            }),
            next_prod: AtomicPtr::new(ptr::null_mut()),
            _recycle_pad: Align64,
            recycle_link: RecycleSubLink {
                lifecycle: AtomicUsize::new(LIFE_ACTIVE),
                is_implicit,
                sub_erased: AtomicPtr::new(ptr::null_mut()),
                free_list: FreeListHeader::new(),
            },
        }));
        // SAFETY: `sub` is uniquely owned prior to publication; store full `Box`
        // provenance into `sub_erased` so `FreeList` pop restores it losslessly.
        unsafe {
            (*sub)
                .recycle_link
                .sub_erased
                .store(sub.cast::<()>(), Ordering::Relaxed);
        }

        let mut list_head = self.producer_list_head.load(Ordering::Acquire);
        loop {
            let list_closed = is_list_closed_ptr(list_head);
            let clean_head = untag_sub_ptr(list_head);
            // SAFETY: `sub` is freshly allocated and not yet visible to other threads.
            unsafe {
                (*sub).next_prod.store(clean_head, Ordering::Relaxed);
                (*sub).push_state.store(
                    if list_closed { SUB_CLOSED } else { SUB_IDLE },
                    Ordering::Relaxed,
                );
            }
            let new_head = if list_closed {
                sub.map_addr(|a| a | LIST_CLOSED_BIT)
            } else {
                sub
            };
            match self.producer_list_head.compare_exchange_weak(
                list_head,
                new_head,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return sub,
                Err(actual) => list_head = actual,
            }
        }
    }

    // SAFETY: Caller guarantees exclusive producer access to live `sub_ptr`.
    #[inline]
    unsafe fn try_push_into_sub(
        &self,
        sub_ptr: *mut MpscSubQueue<T>,
        item: T,
    ) -> Result<(), PushError<T>> {
        // SAFETY: Caller guarantees exclusive producer access to `sub_ptr`.
        unsafe {
            let sub = &*sub_ptr;
            // `AcqRel` on single atomic `sub.push_state` totally orders against
            // `close()`'s `compare_exchange(SUB_IDLE, SUB_CLOSED, AcqRel)` on all
            // registered sub-queues (`S3P-03`).
            if sub
                .push_state
                .compare_exchange(SUB_IDLE, SUB_PUSHING, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err(PushError::Closed(item));
            }
            if self.closed.load(Ordering::Acquire) {
                sub.push_state.store(SUB_CLOSED, Ordering::Release);
                return Err(PushError::Closed(item));
            }
            let pf = &mut *sub.prod.get();
            let tail = pf.local_tail;
            if pf.has_pushed && (tail & BLOCK_MASK) == 0 {
                let new_block = self.requisition_block();
                (*pf.tail_block).next.store(new_block, Ordering::Release);
                pf.tail_block = new_block;
            }
            (*pf.tail_block).slots[tail & BLOCK_MASK]
                .get()
                .write(MaybeUninit::new(item));
            let next_tail = tail.wrapping_add(1);
            pf.local_tail = next_tail;
            pf.has_pushed = true;
            sub.tail_idx.store(next_tail, Ordering::Release);
            sub.push_state.store(SUB_IDLE, Ordering::Release);
            Ok(())
        }
    }

    // SAFETY: Caller guarantees exclusive producer access to live `sub_ptr`.
    unsafe fn push_bulk_into_sub<I: IntoIterator<Item = T>>(
        &self,
        sub_ptr: *mut MpscSubQueue<T>,
        iter: I,
    ) -> usize {
        // SAFETY: Caller guarantees exclusive producer access to `sub_ptr`.
        unsafe {
            let sub = &*sub_ptr;
            if sub
                .push_state
                .compare_exchange(SUB_IDLE, SUB_PUSHING, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return 0;
            }
            if self.closed.load(Ordering::Acquire) {
                sub.push_state.store(SUB_CLOSED, Ordering::Release);
                return 0;
            }

            struct BulkSubGuard<'a, T> {
                sub: &'a MpscSubQueue<T>,
                tail: usize,
                has_pushed: bool,
                count: usize,
            }
            impl<T> Drop for BulkSubGuard<'_, T> {
                fn drop(&mut self) {
                    if self.count > 0 {
                        // SAFETY: Holding `SUB_PUSHING` guarantees exclusive producer
                        // ownership of `sub.prod`.
                        unsafe {
                            let pf = &mut *self.sub.prod.get();
                            pf.local_tail = self.tail;
                            pf.has_pushed = self.has_pushed;
                        }
                        self.sub.tail_idx.store(self.tail, Ordering::Release);
                    }
                    self.sub.push_state.store(SUB_IDLE, Ordering::Release);
                }
            }

            let pf_init = &*sub.prod.get();
            let mut guard = BulkSubGuard {
                sub,
                tail: pf_init.local_tail,
                has_pushed: pf_init.has_pushed,
                count: 0,
            };

            for item in iter {
                let pf = &mut *sub.prod.get();
                if guard.has_pushed && (guard.tail & BLOCK_MASK) == 0 {
                    let new_block = self.requisition_block();
                    (*pf.tail_block).next.store(new_block, Ordering::Release);
                    pf.tail_block = new_block;
                }
                (*pf.tail_block).slots[guard.tail & BLOCK_MASK]
                    .get()
                    .write(MaybeUninit::new(item));
                guard.tail = guard.tail.wrapping_add(1);
                guard.has_pushed = true;
                guard.count += 1;
            }

            let total = guard.count;
            drop(guard);
            total
        }
    }

    // SAFETY: Caller guarantees exclusive consumer access to live `sub_ptr`.
    #[inline]
    unsafe fn dequeue_batch_from_sub(
        &self,
        sub_ptr: *mut MpscSubQueue<T>,
        out: &mut [MaybeUninit<T>],
    ) -> usize {
        let max = out.len();
        if max == 0 {
            return 0;
        }
        // SAFETY: Caller guarantees exclusive consumer access to `sub_ptr`.
        unsafe {
            let sub = &*sub_ptr;
            let cf = &mut *sub.cons.get();
            let mut head = sub.head_idx.load(Ordering::Relaxed);
            let mut avail = cf.cached_tail.wrapping_sub(head);
            if avail < max {
                let latest_tail = sub.tail_idx.load(Ordering::Acquire);
                cf.cached_tail = latest_tail;
                avail = latest_tail.wrapping_sub(head);
                if avail == 0 {
                    return 0;
                }
            }
            let to_pop = avail.min(max);
            let mut popped = 0usize;
            while popped < to_pop {
                if cf.has_popped && (head & BLOCK_MASK) == 0 {
                    let old_block = cf.head_block;
                    let next_block = (*old_block).next.load(Ordering::Acquire);
                    debug_assert!(!next_block.is_null());
                    cf.head_block = next_block;
                    self.free_list.add(old_block);
                }
                let block_offset = head & BLOCK_MASK;
                let in_block = (BLOCK_SIZE - block_offset).min(to_pop - popped);
                let block = &*cf.head_block;
                for i in 0..in_block {
                    out[popped + i] = block.slots[block_offset + i].get().read();
                }
                head = head.wrapping_add(in_block);
                popped += in_block;
                cf.has_popped = true;
            }
            sub.head_idx.store(head, Ordering::Release);
            popped
        }
    }

    // SAFETY: Caller guarantees exclusive consumer access to live `sub_ptr`.
    #[inline]
    unsafe fn dequeue_batch_while_from_sub(
        &self,
        sub_ptr: *mut MpscSubQueue<T>,
        out: &mut [MaybeUninit<T>],
        mut take: impl FnMut(&T) -> bool,
    ) -> (usize, bool) {
        let max = out.len();
        if max == 0 {
            return (0, false);
        }
        // SAFETY: Caller guarantees exclusive consumer access to `sub_ptr`.
        unsafe {
            let sub = &*sub_ptr;
            let cf = &mut *sub.cons.get();
            let head = sub.head_idx.load(Ordering::Relaxed);
            let mut avail = cf.cached_tail.wrapping_sub(head);
            if avail < max {
                let latest_tail = sub.tail_idx.load(Ordering::Acquire);
                cf.cached_tail = latest_tail;
                avail = latest_tail.wrapping_sub(head);
                if avail == 0 {
                    return (0, false);
                }
            }
            let to_pop = avail.min(max);
            struct SubHeadCommitGuard<'a, T> {
                sub: &'a MpscSubQueue<T>,
                cf: &'a mut ConsumerSide<T>,
                out: &'a mut [MaybeUninit<T>],
                head: usize,
                popped: usize,
                unwinding: bool,
            }
            impl<T> Drop for SubHeadCommitGuard<'_, T> {
                #[inline]
                fn drop(&mut self) {
                    if self.popped > 0 {
                        // Preserve `self.cf.has_popped` as maintained by the loop:
                        // when stepping onto slot 0 of `next_block` (`head & BLOCK_MASK == 0`)
                        // and stopping before consuming slot 0, `has_popped` MUST stay `false`
                        // so the next `pop()`/`Drop` does not double-advance `head_block`.
                        self.sub.head_idx.store(self.head, Ordering::Release);
                        if self.unwinding {
                            for slot in &mut self.out[..self.popped] {
                                // SAFETY: `0..self.popped` were moved out of `sub` and
                                // `sub.head_idx` is now advanced past them, preventing
                                // both double-drop UB and leaks on predicate panic.
                                unsafe { slot.assume_init_drop() };
                            }
                        }
                    }
                }
            }

            let mut guard = SubHeadCommitGuard {
                sub,
                cf,
                out,
                head,
                popped: 0,
                unwinding: true,
            };
            let mut stopped = false;
            while guard.popped < to_pop {
                if guard.cf.has_popped && (guard.head & BLOCK_MASK) == 0 {
                    let old_block = guard.cf.head_block;
                    let next_block = (*old_block).next.load(Ordering::Acquire);
                    debug_assert!(!next_block.is_null());
                    guard.cf.head_block = next_block;
                    // Reset `has_popped` immediately when stepping onto `next_block`
                    // so stopping before slot 0 never double-advances `head_block`.
                    guard.cf.has_popped = false;
                    self.free_list.add(old_block);
                }
                let block_offset = guard.head & BLOCK_MASK;
                let in_block = (BLOCK_SIZE - block_offset).min(to_pop - guard.popped);
                let block = &*guard.cf.head_block;
                for i in 0..in_block {
                    let slot_ptr = block.slots[block_offset + i].get();
                    if !take((*slot_ptr).assume_init_ref()) {
                        stopped = true;
                        break;
                    }
                    guard.out[guard.popped] = slot_ptr.read();
                    guard.head = guard.head.wrapping_add(1);
                    guard.popped += 1;
                    guard.cf.has_popped = true;
                }
                if stopped {
                    break;
                }
            }
            guard.unwinding = false;
            let popped = guard.popped;
            drop(guard);
            (popped, stopped)
        }
    }

    // SAFETY: Caller guarantees exclusive consumer access to live `sub_ptr`.
    #[inline]
    unsafe fn dequeue_from_sub(&self, sub_ptr: *mut MpscSubQueue<T>) -> Option<T> {
        // SAFETY: Caller guarantees exclusive consumer access to `sub_ptr`.
        unsafe {
            let sub = &*sub_ptr;
            let cf = &mut *sub.cons.get();
            let head = sub.head_idx.load(Ordering::Relaxed);
            if head == cf.cached_tail {
                let latest_tail = sub.tail_idx.load(Ordering::Acquire);
                cf.cached_tail = latest_tail;
                if head == latest_tail {
                    return None;
                }
            }
            if cf.has_popped && (head & BLOCK_MASK) == 0 {
                let old_block = cf.head_block;
                let next_block = (*old_block).next.load(Ordering::Acquire);
                debug_assert!(!next_block.is_null());
                cf.head_block = next_block;
                self.free_list.add(old_block);
            }
            let val = (*cf.head_block).slots[head & BLOCK_MASK]
                .get()
                .read()
                .assume_init();
            cf.has_popped = true;
            sub.head_idx.store(head.wrapping_add(1), Ordering::Release);
            Some(val)
        }
    }

    #[cold]
    fn ensure_initial_hash(&self) -> *mut ProducerHash {
        loop {
            let existing = self.producer_hash.load(Ordering::Acquire);
            if !existing.is_null() {
                return existing;
            }
            if self
                .resize_lock
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let again = self.producer_hash.load(Ordering::Acquire);
                let out = if !again.is_null() {
                    again
                } else {
                    let h = ProducerHash::new_raw(INITIAL_HASH_CAP, ptr::null_mut());
                    self.producer_hash.store(h, Ordering::Release);
                    h
                };
                self.resize_lock.store(false, Ordering::Release);
                return out;
            }
            std::hint::spin_loop();
        }
    }

    #[inline]
    fn get_or_add_implicit_producer(&self) -> (*mut MpscSubQueue<T>, bool) {
        let Some(tid) = try_current_thread_uid() else {
            // TLS is already being torn down on this OS thread: borrow a
            // recyclable explicit sub-queue for this push and release it
            // immediately upon return so we neither panic nor leak a slot.
            return (self.recycle_or_create_subqueue(false), true);
        };
        let hashed = hash_thread_uid(tid);

        let mut main_hash = self.producer_hash.load(Ordering::Acquire);
        if main_hash.is_null() {
            main_hash = self.ensure_initial_hash();
        }

        let mut hash = main_hash;
        while !hash.is_null() {
            // SAFETY: Published hash tables remain alive until `ShardedMpsc::drop`.
            let h = unsafe { &*hash };
            if hash != main_hash && h.live_slots.load(Ordering::Acquire) == 0 {
                hash = h.prev;
                continue;
            }
            let mask = h.capacity - 1;
            let mut idx = hashed & mask;
            for _ in 0..h.capacity {
                let entry = &h.entries[idx];
                let k = entry.key.load(Ordering::Acquire);
                if k == tid {
                    let prod = entry
                        .value
                        .load(Ordering::Acquire)
                        .cast::<MpscSubQueue<T>>();
                    if hash != main_hash {
                        // SAFETY: `main_hash` remains alive until `Drop`.
                        let mh = unsafe { &*main_hash };
                        let cap = mh.capacity;
                        let claimed = mh.live_slots.fetch_add(1, Ordering::AcqRel) + 1;
                        if claimed <= (cap >> 1) {
                            let mmask = cap - 1;
                            let mut midx = hashed & mmask;
                            let mut promoted = false;
                            for _ in 0..cap {
                                let me = &mh.entries[midx];
                                let cur_k = me.key.load(Ordering::Relaxed);
                                if (cur_k == TOMBSTONE_TID || cur_k == EMPTY_TID)
                                    && me
                                        .key
                                        .compare_exchange(
                                            cur_k,
                                            CLAIMING_TID,
                                            Ordering::AcqRel,
                                            Ordering::Relaxed,
                                        )
                                        .is_ok()
                                {
                                    // `R4-BUG-03`: Store `value` BEFORE publishing `key = tid`
                                    // so no reader ever observes a stale tombstoned pointer.
                                    me.value.store(prod.cast::<()>(), Ordering::Release);
                                    me.key.store(tid, Ordering::Release);
                                    promoted = true;
                                    break;
                                }
                                midx = (midx + 1) & mmask;
                            }
                            if promoted {
                                if entry
                                    .key
                                    .compare_exchange(
                                        tid,
                                        TOMBSTONE_TID,
                                        Ordering::AcqRel,
                                        Ordering::Relaxed,
                                    )
                                    .is_ok()
                                {
                                    h.live_slots.fetch_sub(1, Ordering::AcqRel);
                                }
                            } else {
                                mh.live_slots.fetch_sub(1, Ordering::AcqRel);
                            }
                        } else {
                            mh.live_slots.fetch_sub(1, Ordering::AcqRel);
                        }
                    }
                    return (prod, false);
                }
                if k == EMPTY_TID {
                    break;
                }
                idx = (idx + 1) & mask;
            }
            hash = h.prev;
        }

        self.insert_implicit_producer(tid, hashed, main_hash)
    }

    #[cold]
    fn insert_implicit_producer(
        &self,
        tid: u64,
        hashed: usize,
        mut main_hash: *mut ProducerHash,
    ) -> (*mut MpscSubQueue<T>, bool) {
        loop {
            // SAFETY: `main_hash` is non-null and alive until `Drop`.
            let mh = unsafe { &*main_hash };
            let cap = mh.capacity;
            let claimed = mh.live_slots.fetch_add(1, Ordering::AcqRel) + 1;

            if claimed <= (cap >> 1) {
                let prod = self.recycle_or_create_subqueue(true);
                let mask = cap - 1;
                let mut idx = hashed & mask;
                loop {
                    let entry = &mh.entries[idx];
                    let cur_k = entry.key.load(Ordering::Relaxed);
                    if (cur_k == TOMBSTONE_TID || cur_k == EMPTY_TID)
                        && entry
                            .key
                            .compare_exchange(
                                cur_k,
                                CLAIMING_TID,
                                Ordering::AcqRel,
                                Ordering::Relaxed,
                            )
                            .is_ok()
                    {
                        entry.value.store(prod.cast::<()>(), Ordering::Release);
                        entry.key.store(tid, Ordering::Release);
                        break;
                    }
                    idx = (idx + 1) & mask;
                }

                // Register OS thread-exit hook so when this thread dies its hash slot
                // becomes reusable (`TOMBSTONE_TID`, decrementing `live_slots`) and its
                // sub-queue is pushed onto `SubQueueRecyclePool` in `O(1)`.
                let gate = self.exit_gate.get_or_init(|| Arc::new(ExitGate::new()));
                let pool_ptr: *const SubQueueRecyclePool =
                    ptr::from_ref(self.get_or_init_recycle_pool());
                // SAFETY: `prod` is heap-allocated and valid while `gate` stays alive;
                // `addr_of!` avoids creating any `&mut MpscSubQueue<T>` alias.
                let link_ptr: *mut RecycleSubLink =
                    unsafe { ptr::addr_of!((*prod).recycle_link).cast_mut() };
                let start_hash = main_hash;
                let registered = register_thread_exit_hook(gate, move || {
                    // SAFETY: Callback runs only while `ExitGate::alive` mutex is locked
                    // with `*alive == true`, guaranteeing `start_hash`, `pool_ptr`, and
                    // `link_ptr` remain allocated until after this closure returns.
                    unsafe {
                        ProducerHash::tombstone_tid_all_generations(start_hash, tid, hashed);
                        SubQueueRecyclePool::release_link(pool_ptr, link_ptr);
                    }
                });
                if !registered {
                    // SAFETY: `start_hash` remains allocated until `Drop`.
                    unsafe {
                        ProducerHash::tombstone_tid_all_generations(start_hash, tid, hashed);
                    }
                    return (prod, true);
                }
                return (prod, false);
            }

            // Genuinely > 50% live concurrent OS threads: release reservation and grow 2x.
            mh.live_slots.fetch_sub(1, Ordering::AcqRel);
            if self
                .resize_lock
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                main_hash = self.producer_hash.load(Ordering::Acquire);
                // SAFETY: `main_hash` is non-null and alive until `Drop`.
                let cur = unsafe { &*main_hash };
                if cur.live_slots.load(Ordering::Acquire) >= (cur.capacity >> 1) {
                    let new_cap = cur.capacity << 1;
                    let new_hash = ProducerHash::new_raw(new_cap, main_hash);
                    cur.next.store(new_hash, Ordering::Release);
                    self.producer_hash.store(new_hash, Ordering::Release);
                    main_hash = new_hash;
                }
                self.resize_lock.store(false, Ordering::Release);
            } else {
                main_hash = self.producer_hash.load(Ordering::Acquire);
                std::hint::spin_loop();
            }
        }
    }
}

impl<T> Default for ShardedMpsc<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Drop for ShardedMpsc<T> {
    fn drop(&mut self) {
        // 0. Seal thread-exit reclamation gate and wait for any in-flight
        //    thread-exit callback to finish before freeing sub-queues or hashes.
        if let Some(gate) = self.exit_gate.get() {
            gate.mark_dropped();
        }

        // 1. Drop every remaining initialized item across all sub-queues.
        let mut prod = untag_sub_ptr(*self.producer_list_head.get_mut());
        while !prod.is_null() {
            // SAFETY: Unique `&mut self` guarantees no concurrent threads; each
            // registered sub-queue is freed exactly once.
            unsafe {
                let next_prod = (*prod).next_prod.load(Ordering::Relaxed);
                let tail = (*prod).tail_idx.load(Ordering::Relaxed);
                let cf = &mut *(*prod).cons.get();
                let mut head = (*prod).head_idx.load(Ordering::Relaxed);
                let mut has_popped = cf.has_popped;
                let mut block = cf.head_block;
                while head != tail {
                    if has_popped && (head & BLOCK_MASK) == 0 {
                        block = (*block).next.load(Ordering::Relaxed);
                    }
                    (*block).slots[head & BLOCK_MASK]
                        .get()
                        .read()
                        .assume_init_drop();
                    has_popped = true;
                    head = head.wrapping_add(1);
                }
                drop(Box::from_raw(prod));
                prod = next_prod;
            }
        }

        // 2. Free every allocated block exactly once.
        let mut block = *self.all_blocks_head.get_mut();
        while !block.is_null() {
            // SAFETY: Unique `&mut self` guarantees no threads remain; every block
            // was pushed onto `all_blocks_head` exactly once.
            unsafe {
                let next = (*block).alloc_next.load(Ordering::Relaxed);
                drop(Box::from_raw(block));
                block = next;
            }
        }

        // 3. Free all hash table generations.
        let mut hash = *self.producer_hash.get_mut();
        while !hash.is_null() {
            // SAFETY: Unique `&mut self` guarantees no concurrent lookups.
            unsafe {
                let prev = (*hash).prev;
                drop(Box::from_raw(hash));
                hash = prev;
            }
        }
    }
}

/// Cloneable multi-producer sender half of a [`ShardedMpsc::channel`].
pub struct ShardedMpscSender<T> {
    queue: Arc<ShardedMpsc<T>>,
}

impl<T> Clone for ShardedMpscSender<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            queue: Arc::clone(&self.queue),
        }
    }
}

impl<T> ShardedMpscSender<T> {
    /// Pushes `item` using the calling thread's implicit sub-queue.
    #[inline]
    pub fn push(&self, item: T) -> Result<(), PushError<T>> {
        self.queue.push(item)
    }

    /// Pushes all items from `iter` in a single amortized release.
    #[inline]
    pub fn push_bulk<I: IntoIterator<Item = T>>(&self, iter: I) -> usize {
        self.queue.push_bulk(iter)
    }

    /// Closes the channel so future pushes return [`PushError::Closed`].
    #[inline]
    pub fn close(&self) {
        self.queue.close();
    }

    /// Returns `true` if [`Self::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }

    /// Creates an owned [`ShardedMpscDedicatedSender<T>`] pinned to its own
    /// sub-queue, preserving strict per-sender causal FIFO across Tokio worker
    /// thread migrations.
    pub fn dedicated_sender(&self) -> ShardedMpscDedicatedSender<T> {
        let sub = self.queue.recycle_or_create_subqueue(false);
        ShardedMpscDedicatedSender {
            queue: Arc::clone(&self.queue),
            sub,
            _not_sync: PhantomData,
        }
    }
}

/// Owned single-writer sender pinned to one dedicated [`ShardedMpsc`] sub-queue
/// (`Send`, `!Sync`), combining zero-contention pushes with strict causal FIFO
/// across OS thread migrations.
pub struct ShardedMpscDedicatedSender<T> {
    queue: Arc<ShardedMpsc<T>>,
    sub: *mut MpscSubQueue<T>,
    _not_sync: PhantomData<*mut ()>,
}

// SAFETY: `Arc<ShardedMpsc<T>>` keeps `sub` alive, and `&mut self` enforces
// exclusive producer ownership across thread transfers.
unsafe impl<T: Send> Send for ShardedMpscDedicatedSender<T> {}

impl<T> ShardedMpscDedicatedSender<T> {
    /// Pushes `item` in strict per-sender FIFO order (even across Tokio worker
    /// thread migrations).
    #[inline]
    pub fn push(&mut self, item: T) -> Result<(), PushError<T>> {
        if self.queue.closed.load(Ordering::Acquire) {
            return Err(PushError::Closed(item));
        }
        // SAFETY: `&mut self` guarantees exclusive producer access to `self.sub`.
        unsafe { self.queue.try_push_into_sub(self.sub, item) }
    }

    /// Pushes all items from `iter` in strict FIFO order with a single release store.
    pub fn push_bulk<I: IntoIterator<Item = T>>(&mut self, iter: I) -> usize {
        if self.queue.closed.load(Ordering::Acquire) {
            return 0;
        }
        // SAFETY: `&mut self` guarantees exclusive producer access to `self.sub`.
        unsafe { self.queue.push_bulk_into_sub(self.sub, iter) }
    }
}

impl<T> Drop for ShardedMpscDedicatedSender<T> {
    fn drop(&mut self) {
        // SAFETY: `self.queue` (`Arc`) keeps `self.sub` alive while returning it
        // to the lock-free `SubQueueRecyclePool`.
        unsafe { self.queue.release_subqueue(self.sub) };
    }
}

/// Safe single-consumer receiver half of a [`ShardedMpsc::channel`] (`Send`, `!Sync`).
pub struct ShardedMpscReceiver<T> {
    queue: Arc<ShardedMpsc<T>>,
}

impl<T> ShardedMpscReceiver<T> {
    /// Pops the next item, returning `None` if all sub-queues appear empty.
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        // SAFETY: Unique ownership of `ShardedMpscReceiver` (`&mut self`)
        // guarantees single-consumer exclusion.
        unsafe { self.queue.pop_unchecked() }
    }

    /// Pops up to `max` items into `out`.
    #[inline]
    pub fn pop_bulk(&mut self, out: &mut Vec<T>, max: usize) -> usize {
        // SAFETY: `&mut self` guarantees single-consumer exclusion.
        unsafe { self.queue.pop_bulk_unchecked(out, max) }
    }

    /// Returns `true` if at least one producer sub-queue currently holds a queued item.
    /// Returns `true` if at least one producer sub-queue currently holds a
    /// queued item.
    ///
    /// Safe to call from any thread (including Dekker `SeqCst` double-checks
    /// before parking the consumer).
    #[inline]
    pub fn has_items(&self) -> bool {
        self.queue.has_items()
    }

    /// Returns `true` if all producer sub-queues currently appear empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Returns an approximate count of queued items across all producer sub-queues.
    #[inline]
    pub fn len_approx(&self) -> usize {
        self.queue.len_approx()
    }

    /// Returns the total number of registered producer sub-queues.
    #[inline]
    pub fn subqueue_count(&self) -> usize {
        self.queue.subqueue_count()
    }

    /// Returns exact heap bytes currently retained by the underlying queue.
    #[inline]
    pub fn exact_heap_bytes(&self) -> usize {
        self.queue.exact_heap_bytes()
    }

    /// Closes the channel and drains all remaining items.
    pub fn close_and_drain(&mut self) -> usize {
        // SAFETY: `&mut self` guarantees single-consumer exclusion.
        unsafe { self.queue.close_and_drain_unchecked() }
    }

    /// Closes the channel and passes every remaining item to `on_item`.
    pub fn close_and_drain_with(&mut self, on_item: impl FnMut(T)) -> usize {
        // SAFETY: `&mut self` guarantees single-consumer exclusion.
        unsafe { self.queue.close_and_drain_unchecked_with(on_item) }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct DropItem {
        pid: usize,
        seq: usize,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for DropItem {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn sharded_mpsc_batch_pop_multiblock_and_rotation_miri_check() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut q = ShardedMpsc::<DropItem>::new();
        let mut tok0 = q.producer_token();
        let mut tok1 = q.producer_token();
        for seq in 0..70usize {
            tok0.push(DropItem {
                pid: 0,
                seq,
                drops: Arc::clone(&drops),
            })
            .unwrap();
        }
        for seq in 0..45usize {
            tok1.push(DropItem {
                pid: 1,
                seq,
                drops: Arc::clone(&drops),
            })
            .unwrap();
        }
        drop((tok0, tok1));

        let mut seen0 = Vec::new();
        let mut seen1 = Vec::new();
        let mut sbuf: [MaybeUninit<DropItem>; 24] = [const { MaybeUninit::uninit() }; 24];
        loop {
            let n = q.pop_batch_into(&mut sbuf);
            if n == 0 {
                break;
            }
            for slot in sbuf.iter_mut().take(n) {
                // SAFETY: `pop_batch_into` initialized `0..n`.
                let item = unsafe { slot.assume_init_read() };
                if item.pid == 0 {
                    seen0.push(item.seq);
                } else {
                    seen1.push(item.seq);
                }
            }
        }
        assert_eq!(seen0, (0..70usize).collect::<Vec<_>>());
        assert_eq!(seen1, (0..45usize).collect::<Vec<_>>());
        assert!(q.is_empty());
        assert_eq!(drops.load(Ordering::Relaxed), 115);
    }

    #[test]
    fn pop_batch_while_panicking_predicate_zero_double_drop_or_leak_miri_check() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut q = ShardedMpsc::<DropItem>::new();
        {
            let mut tok0 = q.producer_token();
            let mut tok1 = q.producer_token();
            for seq in 0..5usize {
                tok0.push(DropItem {
                    pid: 0,
                    seq,
                    drops: Arc::clone(&drops),
                })
                .unwrap();
                tok1.push(DropItem {
                    pid: 1,
                    seq,
                    drops: Arc::clone(&drops),
                })
                .unwrap();
            }
        }
        let mut sbuf: [MaybeUninit<DropItem>; 10] = [const { MaybeUninit::uninit() }; 10];
        let mut seen = 0usize;
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // SAFETY: Single-threaded test holds exclusive consumer access.
            unsafe {
                q.pop_batch_while_unchecked_into(&mut sbuf, |_| {
                    seen += 1;
                    assert!(
                        seen != 7,
                        "simulated predicate panic across second subqueue"
                    );
                    true
                })
            }
        }));
        assert!(panic_res.is_err());
        // First 6 popped items must have been dropped exactly once on unwind,
        // and the remaining 4 items stay cleanly queued until popped/dropped!
        assert_eq!(drops.load(Ordering::Relaxed), 6);
        let mut rem = 0usize;
        while q.pop().is_some() {
            rem += 1;
        }
        assert_eq!(rem, 4);
        assert_eq!(drops.load(Ordering::Relaxed), 10);
    }

    #[test]
    fn glm_bug01_kimi_bug01_block_boundary_32_stop_and_panic_miri_check() {
        // Case A: Stop via predicate returning `false` at exact block boundaries 32, 33, 64, 65.
        for stop_at in [32usize, 33, 64, 65] {
            let mut q = ShardedMpsc::<usize>::new();
            {
                let mut tok = q.producer_token();
                for i in 0..100 {
                    tok.push(i).unwrap();
                }
            }
            let mut sbuf: [MaybeUninit<usize>; 80] = [const { MaybeUninit::uninit() }; 80];
            let mut n = 0usize;
            while n < sbuf.len() {
                // SAFETY: Single-threaded test holds exclusive consumer access.
                let step =
                    unsafe { q.pop_batch_while_unchecked_into(&mut sbuf[n..], |&v| v < stop_at) };
                if step == 0 {
                    break;
                }
                n += step;
            }
            assert_eq!(n, stop_at);
            for (idx, slot) in sbuf[..n].iter().enumerate() {
                // SAFETY: `0..n` were initialized by `pop_batch_while_unchecked_into`.
                assert_eq!(unsafe { slot.assume_init() }, idx);
            }
            for expected in stop_at..100 {
                assert_eq!(
                    q.pop(),
                    Some(expected),
                    "lost or double-advanced block after stopping at {stop_at}"
                );
            }
            assert_eq!(q.pop(), None);
        }

        // Case B: Predicate panics at slot 0 of block 2 (`seq == 32`).
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let mut q = ShardedMpsc::<DropItem>::new();
            {
                let mut tok = q.producer_token();
                for seq in 0..70 {
                    tok.push(DropItem {
                        pid: 0,
                        seq,
                        drops: Arc::clone(&drops),
                    })
                    .unwrap();
                }
            }
            let mut sbuf: [MaybeUninit<DropItem>; 64] = [const { MaybeUninit::uninit() }; 64];
            let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
                q.pop_batch_while_unchecked_into(&mut sbuf, |item| {
                    assert!(item.seq < 32, "boom at slot 0 of block 2");
                    true
                })
            }));
            assert!(unwind.is_err());
            assert_eq!(drops.load(Ordering::Relaxed), 32);
            let next = q.pop().expect("item 32 must remain at head of block 2");
            assert_eq!(next.seq, 32);
            drop(next);
            assert_eq!(drops.load(Ordering::Relaxed), 33);
        }
        assert_eq!(drops.load(Ordering::Relaxed), 70);
    }

    #[test]
    fn lf_p2_batch_pop_refreshes_tail_when_cached_avail_below_max() {
        let mut q = ShardedMpsc::<usize>::new();
        let mut tok = q.producer_token();
        assert_eq!(tok.push_bulk(0..40), 40);

        // First batch populates `cached_tail = 40` and consumes 30 (`avail = 10`).
        let mut buf30: [MaybeUninit<usize>; 30] = [const { MaybeUninit::uninit() }; 30];
        // SAFETY: Single-threaded test holds exclusive consumer access.
        assert_eq!(unsafe { q.pop_batch_unchecked_into(&mut buf30) }, 30);
        for (i, slot) in buf30.iter().enumerate() {
            // SAFETY: `pop_batch_unchecked_into` initialized all 30 slots.
            assert_eq!(unsafe { slot.assume_init() }, i);
        }

        // Producer pushes 60 more items (`tail_idx = 100`) while `cached_tail` is still 40.
        assert_eq!(tok.push_bulk(40..100), 60);

        // Requesting a 32-item batch must refresh `tail_idx` because cached `avail (10) < max (32)`,
        // returning a full 32-item batch instead of a truncated 10-item micro-batch (`LF-P2`).
        let mut buf32: [MaybeUninit<usize>; 32] = [const { MaybeUninit::uninit() }; 32];
        // SAFETY: Single-threaded test holds exclusive consumer access.
        assert_eq!(unsafe { q.pop_batch_unchecked_into(&mut buf32) }, 32);
        for (i, slot) in buf32.iter().enumerate() {
            // SAFETY: `pop_batch_unchecked_into` initialized all 32 slots.
            assert_eq!(unsafe { slot.assume_init() }, 30 + i);
        }

        drop(tok);
        let mut rem = Vec::new();
        assert_eq!(q.pop_bulk(&mut rem, 100), 38);
        assert_eq!(rem, (62..100).collect::<Vec<_>>());
        assert!(q.is_empty());
    }
}

// ── Loom-Verifiable Subqueue Registration & Close-Seal Protocol (`S3P-03`) ────

#[cfg(loom)]
pub mod loom_mpsc_seal {
    use loom::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicUsize, Ordering};
    use loom::thread;
    use std::ptr;

    const SUB_IDLE: u8 = 0;
    const SUB_PUSHING: u8 = 1;
    const SUB_CLOSED: u8 = 2;
    const LIST_CLOSED_BIT: usize = 1;

    #[inline]
    fn untag(p: *mut LoomMpscSub) -> *mut LoomMpscSub {
        p.map_addr(|a| a & !LIST_CLOSED_BIT)
    }

    #[inline]
    fn is_closed_ptr(p: *mut LoomMpscSub) -> bool {
        (p.addr() & LIST_CLOSED_BIT) != 0
    }

    /// Loom-instrumented model of `MpscSubQueue` verifying the `S3P-03`
    /// single-word tagged `producer_list_head` + `AcqRel` hot push protocol
    /// (zero `SeqCst` barriers on both hot and cold paths!).
    #[repr(align(8))]
    pub struct LoomMpscSub {
        push_state: AtomicU8,
        items: AtomicUsize,
        next_prod: AtomicPtr<LoomMpscSub>,
    }

    pub struct LoomMpscQueue {
        producer_list_head: AtomicPtr<LoomMpscSub>,
        closed: AtomicBool,
    }

    impl Default for LoomMpscQueue {
        fn default() -> Self {
            Self::new()
        }
    }

    impl LoomMpscQueue {
        pub fn new() -> Self {
            Self {
                producer_list_head: AtomicPtr::new(ptr::null_mut()),
                closed: AtomicBool::new(false),
            }
        }

        pub fn register_subqueue(&self) -> *mut LoomMpscSub {
            let sub = Box::into_raw(Box::new(LoomMpscSub {
                push_state: AtomicU8::new(SUB_IDLE),
                items: AtomicUsize::new(0),
                next_prod: AtomicPtr::new(ptr::null_mut()),
            }));
            let mut list_head = self.producer_list_head.load(Ordering::Acquire);
            loop {
                let list_closed = is_closed_ptr(list_head);
                let clean_head = untag(list_head);
                // SAFETY: `sub` is exclusively owned until CAS succeeds.
                unsafe {
                    (*sub).next_prod.store(clean_head, Ordering::Relaxed);
                    (*sub).push_state.store(
                        if list_closed { SUB_CLOSED } else { SUB_IDLE },
                        Ordering::Relaxed,
                    );
                }
                let new_head = if list_closed {
                    sub.map_addr(|a| a | LIST_CLOSED_BIT)
                } else {
                    sub
                };
                match self.producer_list_head.compare_exchange_weak(
                    list_head,
                    new_head,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return sub,
                    Err(actual) => list_head = actual,
                }
            }
        }

        /// # Safety
        /// `sub_ptr` must belong to `self`.
        pub unsafe fn try_push(&self, sub_ptr: *mut LoomMpscSub) -> bool {
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            // SAFETY: Caller guarantees `sub_ptr` belongs to `self`.
            let sub = unsafe { &*sub_ptr };
            if sub
                .push_state
                .compare_exchange(SUB_IDLE, SUB_PUSHING, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return false;
            }
            if self.closed.load(Ordering::Acquire) {
                sub.push_state.store(SUB_CLOSED, Ordering::Release);
                return false;
            }
            sub.items.fetch_add(1, Ordering::Release);
            sub.push_state.store(SUB_IDLE, Ordering::Release);
            true
        }

        pub fn close_and_drain(&self) -> usize {
            self.closed.store(true, Ordering::Release);
            let mut head = self.producer_list_head.load(Ordering::Acquire);
            let p_head = loop {
                if is_closed_ptr(head) {
                    break untag(head);
                }
                let tagged = head.map_addr(|a| a | LIST_CLOSED_BIT);
                match self.producer_list_head.compare_exchange_weak(
                    head,
                    tagged,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break head,
                    Err(actual) => head = actual,
                }
            };
            let mut p = p_head;
            while !p.is_null() {
                // SAFETY: Registered subqueues remain live until `Drop`.
                let sub = unsafe { &*p };
                loop {
                    match sub.push_state.compare_exchange(
                        SUB_IDLE,
                        SUB_CLOSED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) | Err(SUB_CLOSED) => break,
                        Err(_) => thread::yield_now(),
                    }
                }
                p = sub.next_prod.load(Ordering::Acquire);
            }
            let mut drained = 0usize;
            let mut p = untag(self.producer_list_head.load(Ordering::Acquire));
            while !p.is_null() {
                // SAFETY: Registered subqueues remain live until `Drop`.
                let sub = unsafe { &*p };
                drained += sub.items.swap(0, Ordering::AcqRel);
                p = sub.next_prod.load(Ordering::Acquire);
            }
            drained
        }

        pub fn remaining_items(&self) -> usize {
            let mut rem = 0usize;
            let mut p = untag(self.producer_list_head.load(Ordering::Acquire));
            while !p.is_null() {
                // SAFETY: Registered subqueues remain live until `Drop`.
                let sub = unsafe { &*p };
                rem += sub.items.load(Ordering::Acquire);
                p = sub.next_prod.load(Ordering::Acquire);
            }
            rem
        }
    }

    impl Drop for LoomMpscQueue {
        fn drop(&mut self) {
            let mut p = untag(self.producer_list_head.load(Ordering::Acquire));
            while !p.is_null() {
                // SAFETY: Exclusive `&mut self` on drop; each node freed once.
                unsafe {
                    let next = (*p).next_prod.load(Ordering::Acquire);
                    drop(Box::from_raw(p));
                    p = next;
                }
            }
        }
    }
}
