#![allow(unsafe_code)]
//! Unbounded lock-free multi-producer multi-consumer (MPMC) sharded queue
//! faithfully implementing the architecture of C++ `concurrentqueue.h`:
//!
//! - Per-producer sub-queues (both implicit OS-thread hashed AND explicit
//!   [`MpmcProducerToken`]s for zero-hash, cross-thread causal FIFO).
//! - Circular growable `BlockIndex` allowing O(1) concurrent multi-consumer
//!   block lookup without locks.
//! - Optimistic dequeue + overcommit protocol (`dequeue_optimistic` /
//!   `dequeue_overcommit` / `head_idx`) enabling lock-free concurrent consumers.
//! - Per-block `elements_dequeued` completion counter returning drained 32-slot
//!   blocks directly to an ABA-safe refcounted `FreeList`.
//! - Both tokenless rotating-cursor [`ShardedMpmc::try_pop`] (O(1) hot-producer
//!   fast path + 64-item round-robin rotation) and [`MpmcConsumerToken`]
//!   rotation cursor (`256`-item quota), plus bulk `push_bulk` / `try_pop_bulk`.
//! - OS thread-exit sub-queue reclamation (`ThreadExitNotifier` pattern) and
//!   token-drop sub-queue recycling so short-lived threads never leak sub-queues.

use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::atomic::{
    self, AtomicBool, AtomicPtr, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};
use std::sync::{Arc, OnceLock};

use crate::lockfree::free_list::{FreeList, FreeListHeader, FreeListNode};
use crate::lockfree::thread_exit::{ExitGate, register_thread_exit_hook};
use crate::lockfree::{
    CachePadded, DEFAULT_BLOCK_SIZE, PushError, circular_less_than, hash_thread_uid,
    try_current_thread_uid,
};

const BLOCK_SIZE: usize = DEFAULT_BLOCK_SIZE;
const BLOCK_MASK: usize = BLOCK_SIZE - 1;
const INITIAL_BLOCK_INDEX_CAP: usize = 32;
const INITIAL_HASH_CAP: usize = 16;
const CONSUMER_ROTATE_QUOTA: u32 = 256;
const TOKENLESS_ROTATE_MASK: u32 = 63;
const EMPTY_TID: u64 = 0;
const CLAIMING_TID: u64 = u64::MAX - 1;
const TOMBSTONE_TID: u64 = u64::MAX;

const LIFE_STATE_MASK: usize = 0b11;
const LIFE_GEN_STEP: usize = 1usize << 2;
const LIFE_ACTIVE: usize = 0;
const LIFE_INACTIVE: usize = 1;
const LIFE_PARKED_EMPTY: usize = 2;

struct RecycleSubLink {
    lifecycle: AtomicUsize,
    is_implicit: bool,
    sub_erased: AtomicPtr<()>,
    free_list: FreeListHeader<RecycleSubLink>,
}

// SAFETY: Every `RecycleSubLink` lives inside a heap-allocated `MpmcSubQueue<T>`
// registered in `producer_list_head` and remains valid until `ShardedMpmc::drop`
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

    /// # Safety
    /// `pool` and `link` must point to live allocations kept alive by `&ShardedMpmc`,
    /// `Arc<ShardedMpmc>`, or a locked `ExitGate`.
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
            // `SeqCst` transitions `lifecycle` to `LIFE_ACTIVE` with `+LIFE_GEN_STEP`
            // ABA increment in a single total order with `SubQueueRecyclePool::release_link`
            // (`LIFE_INACTIVE`) and consumer empty parking (`LIFE_PARKED_EMPTY` in `size_approx()`).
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
/// Odd sentinel value — valid block bases are always multiples of `BLOCK_SIZE` (32).
const INVALID_BLOCK_BASE: usize = 1;
const SUB_IDLE: u8 = 0;
const SUB_PUSHING: u8 = 1;
const SUB_CLOSED: u8 = 2;
/// Bit 0 tagged onto `producer_list_head` (`align_of::<MpmcSubQueue<T>>() == 64`)
/// so `close()` and `recycle_or_create_subqueue()` linearize on a single atomic
/// pointer word under C11/Loom weak memory without `SeqCst` on hot pushes.
const LIST_CLOSED_BIT: usize = 1;

#[inline]
fn untag_mpmc_sub_ptr<T>(p: *mut MpmcSubQueue<T>) -> *mut MpmcSubQueue<T> {
    p.map_addr(|a| a & !LIST_CLOSED_BIT)
}

#[inline]
fn is_mpmc_list_closed_ptr<T>(p: *mut MpmcSubQueue<T>) -> bool {
    (p.addr() & LIST_CLOSED_BIT) != 0
}

#[repr(C)]
struct MpmcBlock<T> {
    slots: [UnsafeCell<MaybeUninit<T>>; BLOCK_SIZE],
    elements_dequeued: AtomicUsize,
    free_list: FreeListHeader<MpmcBlock<T>>,
    alloc_next: AtomicPtr<MpmcBlock<T>>,
}

// SAFETY: Every `MpmcBlock` is linked into `ShardedMpmc::all_blocks_head` and
// remains valid until `ShardedMpmc::drop`.
unsafe impl<T> FreeListNode for MpmcBlock<T> {
    #[inline]
    fn free_list_header(&self) -> &FreeListHeader<Self> {
        &self.free_list
    }
}

impl<T> MpmcBlock<T> {
    fn new_boxed() -> *mut Self {
        Box::into_raw(Box::new(Self {
            slots: [const { UnsafeCell::new(MaybeUninit::uninit()) }; BLOCK_SIZE],
            elements_dequeued: AtomicUsize::new(0),
            free_list: FreeListHeader::new(),
            alloc_next: AtomicPtr::new(ptr::null_mut()),
        }))
    }
}

struct BlockIndexEntry<T> {
    key: AtomicUsize,
    value: AtomicPtr<MpmcBlock<T>>,
}

struct BlockIndexHeader<T> {
    capacity: usize,
    tail: AtomicUsize,
    /// Raw slice pointer (owned via `Box::into_raw`) so raw pointers into
    /// `entries` stored in `index` never suffer Stacked Borrows `Unique` retags.
    entries: *mut [BlockIndexEntry<T>],
    index: Box<[*const BlockIndexEntry<T>]>,
    prev: *mut BlockIndexHeader<T>,
}

impl<T> BlockIndexHeader<T> {
    fn new_raw(prev: *mut Self, new_cap: usize) -> *mut Self {
        let prev_cap = if prev.is_null() {
            0
        } else {
            // SAFETY: `prev` is a live previous generation owned by this sub-queue.
            unsafe { (*prev).capacity }
        };
        let entry_count = if prev.is_null() { new_cap } else { prev_cap };

        let mut entries_vec = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            entries_vec.push(BlockIndexEntry {
                key: AtomicUsize::new(INVALID_BLOCK_BASE),
                value: AtomicPtr::new(ptr::null_mut()),
            });
        }
        let entries_raw = Box::into_raw(entries_vec.into_boxed_slice());

        let mut index_vec: Vec<*const BlockIndexEntry<T>> = Vec::with_capacity(new_cap);
        if !prev.is_null() {
            // SAFETY: Single producer owns `new_block_index`; `prev` is live and immutable.
            unsafe {
                let p = &*prev;
                let prev_tail = p.tail.load(Ordering::Relaxed);
                let mut pos = prev_tail;
                for _ in 0..prev_cap {
                    pos = (pos + 1) & (prev_cap - 1);
                    index_vec.push(p.index[pos]);
                }
            }
        }
        // SAFETY: `entries_raw` points to `entry_count` valid `BlockIndexEntry` elements.
        let base_ptr = entries_raw as *const BlockIndexEntry<T>;
        for i in 0..entry_count {
            // SAFETY: `i < entry_count`.
            index_vec.push(unsafe { base_ptr.add(i) });
        }

        let initial_tail = prev_cap.wrapping_sub(1) & (new_cap - 1);
        Box::into_raw(Box::new(Self {
            capacity: new_cap,
            tail: AtomicUsize::new(initial_tail),
            entries: entries_raw,
            index: index_vec.into_boxed_slice(),
            prev,
        }))
    }
}

struct MpmcProducerState<T> {
    tail_block: *mut MpmcBlock<T>,
    next_block_index_cap: usize,
}

/// Zero-sized 64-byte alignment separator for `#[repr(C)]` cache-line boundaries.
#[repr(align(64))]
struct Align64;

#[repr(C, align(64))]
struct MpmcSubQueue<T> {
    // Cache Line 0: Producer-written hot fields (40B, `G17-PERF-01`)
    tail_idx: AtomicUsize,
    block_index: AtomicPtr<BlockIndexHeader<T>>,
    prod: UnsafeCell<MpmcProducerState<T>>,
    push_state: AtomicU8,
    // Cache Line 1: Consumer-contended hot fields + read-only list link (32B, `LF-P3`)
    _cons_pad: Align64,
    head_idx: AtomicUsize,
    dequeue_optimistic: AtomicUsize,
    dequeue_overcommit: AtomicUsize,
    next_prod: AtomicPtr<MpmcSubQueue<T>>,
    // Cache Line 2: Cold thread-exit/token reclamation header (40B)
    _recycle_pad: Align64,
    recycle_link: RecycleSubLink,
}

#[cfg(not(loom))]
const _: () = {
    assert!(std::mem::offset_of!(MpmcSubQueue<()>, head_idx) == 64);
    assert!(std::mem::offset_of!(MpmcSubQueue<()>, next_prod) < 128);
    assert!(std::mem::offset_of!(MpmcSubQueue<()>, recycle_link) == 128);
    assert!(std::mem::size_of::<MpmcSubQueue<()>>() == 192);
};

impl<T> MpmcSubQueue<T> {
    fn new_raw(is_implicit: bool) -> *mut Self {
        let initial_index = BlockIndexHeader::new_raw(ptr::null_mut(), INITIAL_BLOCK_INDEX_CAP);
        let sub = Box::into_raw(Box::new(Self {
            tail_idx: AtomicUsize::new(0),
            block_index: AtomicPtr::new(initial_index),
            prod: UnsafeCell::new(MpmcProducerState {
                tail_block: ptr::null_mut(),
                next_block_index_cap: INITIAL_BLOCK_INDEX_CAP << 1,
            }),
            _cons_pad: Align64,
            head_idx: AtomicUsize::new(0),
            dequeue_optimistic: AtomicUsize::new(0),
            dequeue_overcommit: AtomicUsize::new(0),
            next_prod: AtomicPtr::new(ptr::null_mut()),
            push_state: AtomicU8::new(SUB_IDLE),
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
        sub
    }

    #[inline]
    fn size_approx(&self) -> usize {
        let tail = self.tail_idx.load(Ordering::Relaxed);
        let head = self.head_idx.load(Ordering::Relaxed);
        if circular_less_than(head, tail) {
            tail.wrapping_sub(head)
        } else {
            0
        }
    }

    // SAFETY: Caller guarantees exclusive producer access to this sub-queue.
    #[inline]
    unsafe fn insert_block_index_entry(
        &self,
        ps: &mut MpmcProducerState<T>,
        block_start_index: usize,
    ) -> *const BlockIndexEntry<T> {
        // SAFETY: Producer-exclusive access to `self.block_index` writes and `ps`.
        unsafe {
            let mut local_bi = self.block_index.load(Ordering::Relaxed);
            let bi = &*local_bi;
            let mut new_tail = (bi.tail.load(Ordering::Relaxed) + 1) & (bi.capacity - 1);
            let mut entry = bi.index[new_tail];
            if (*entry).key.load(Ordering::Relaxed) == INVALID_BLOCK_BASE
                || (*entry).value.load(Ordering::Acquire).is_null()
            {
                (*entry).key.store(block_start_index, Ordering::Relaxed);
                bi.tail.store(new_tail, Ordering::Release);
                return entry;
            }

            // Block index ring is full (consumers still draining oldest block); grow 2x!
            let new_cap = ps.next_block_index_cap;
            let new_bi = BlockIndexHeader::new_raw(local_bi, new_cap);
            self.block_index.store(new_bi, Ordering::Release);
            ps.next_block_index_cap = new_cap << 1;

            local_bi = new_bi;
            let bi = &*local_bi;
            new_tail = (bi.tail.load(Ordering::Relaxed) + 1) & (bi.capacity - 1);
            entry = bi.index[new_tail];
            debug_assert_eq!((*entry).key.load(Ordering::Relaxed), INVALID_BLOCK_BASE);
            (*entry).key.store(block_start_index, Ordering::Relaxed);
            bi.tail.store(new_tail, Ordering::Release);
            entry
        }
    }

    // SAFETY: Caller guarantees `index` corresponds to a live block in `self.block_index`.
    #[inline]
    unsafe fn get_block_index_slot(&self, index: usize) -> (*mut BlockIndexHeader<T>, usize) {
        let block_base = index & !BLOCK_MASK;
        let local_bi = self.block_index.load(Ordering::Acquire);
        // SAFETY: `local_bi` remains allocated until `ShardedMpmc::drop`.
        let bi = unsafe { &*local_bi };
        let tail = bi.tail.load(Ordering::Acquire);
        // SAFETY: `tail < bi.capacity` and `index[tail]` points to a valid entry.
        let tail_base = unsafe { (*bi.index[tail]).key.load(Ordering::Relaxed) };
        debug_assert_ne!(tail_base, INVALID_BLOCK_BASE);
        let diff = block_base.wrapping_sub(tail_base) as isize;
        let offset = (diff / (BLOCK_SIZE as isize)) as usize;
        let idx = tail.wrapping_add(offset) & (bi.capacity - 1);
        (local_bi, idx)
    }

    // SAFETY: Caller guarantees exclusive producer ownership of this sub-queue.
    #[inline]
    unsafe fn try_enqueue(&self, parent: &ShardedMpmc<T>, item: T) -> Result<(), PushError<T>> {
        // `AcqRel` on single atomic `self.push_state` linearizes against `close()`
        // (and newly created sub-queues start pre-sealed if `LIST_CLOSED_BIT` is set).
        if self
            .push_state
            .compare_exchange(SUB_IDLE, SUB_PUSHING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(PushError::Closed(item));
        }

        struct PushStateGuard<'a>(&'a AtomicU8);
        impl Drop for PushStateGuard<'_> {
            #[inline]
            fn drop(&mut self) {
                self.0.store(SUB_IDLE, Ordering::Release);
            }
        }
        let _guard = PushStateGuard(&self.push_state);

        let cur_tail = self.tail_idx.load(Ordering::Relaxed);
        let new_tail = cur_tail.wrapping_add(1);
        // SAFETY: Caller guarantees exclusive producer access to this sub-queue.
        unsafe {
            let ps = &mut *self.prod.get();
            if (cur_tail & BLOCK_MASK) == 0 {
                let entry = self.insert_block_index_entry(ps, cur_tail);
                let new_block = parent.requisition_block();
                (*new_block).elements_dequeued.store(0, Ordering::Relaxed);
                (*entry).value.store(new_block, Ordering::Relaxed);
                ps.tail_block = new_block;
            }
            (*ps.tail_block).slots[cur_tail & BLOCK_MASK]
                .get()
                .write(MaybeUninit::new(item));
            self.tail_idx.store(new_tail, Ordering::Release);
        }
        Ok(())
    }

    // SAFETY: Caller guarantees exclusive producer ownership of this sub-queue.
    unsafe fn try_enqueue_bulk<I: IntoIterator<Item = T>>(
        &self,
        parent: &ShardedMpmc<T>,
        iter: I,
        on_commit: impl FnOnce(usize),
    ) -> usize {
        if self
            .push_state
            .compare_exchange(SUB_IDLE, SUB_PUSHING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return 0;
        }

        struct BulkCommitGuard<'a, F: FnOnce(usize)> {
            tail_idx: &'a AtomicUsize,
            push_state: &'a AtomicU8,
            cur_tail: usize,
            count: usize,
            on_commit: Option<F>,
        }
        impl<F: FnOnce(usize)> Drop for BulkCommitGuard<'_, F> {
            fn drop(&mut self) {
                if self.count > 0 {
                    self.tail_idx.store(self.cur_tail, Ordering::Release);
                }
                self.push_state.store(SUB_IDLE, Ordering::Release);
                if self.count > 0
                    && let Some(cb) = self.on_commit.take()
                {
                    cb(self.count);
                }
            }
        }

        let mut guard = BulkCommitGuard {
            tail_idx: &self.tail_idx,
            push_state: &self.push_state,
            cur_tail: self.tail_idx.load(Ordering::Relaxed),
            count: 0,
            on_commit: Some(on_commit),
        };
        // SAFETY: Caller guarantees exclusive producer access to this sub-queue.
        unsafe {
            let ps = &mut *self.prod.get();
            for item in iter {
                if (guard.cur_tail & BLOCK_MASK) == 0 {
                    let entry = self.insert_block_index_entry(ps, guard.cur_tail);
                    let new_block = parent.requisition_block();
                    (*new_block).elements_dequeued.store(0, Ordering::Relaxed);
                    (*entry).value.store(new_block, Ordering::Relaxed);
                    ps.tail_block = new_block;
                }
                (*ps.tail_block).slots[guard.cur_tail & BLOCK_MASK]
                    .get()
                    .write(MaybeUninit::new(item));
                guard.cur_tail = guard.cur_tail.wrapping_add(1);
                guard.count += 1;
            }
        }
        let committed = guard.count;
        drop(guard);
        committed
    }

    /// Lock-free MPMC single-item dequeue (optimistic + overcommit protocol
    /// from C++ `concurrentqueue.h:2580-2648`).
    #[inline]
    fn dequeue(&self, parent: &ShardedMpmc<T>) -> Option<T> {
        let tail = self.tail_idx.load(Ordering::Relaxed);
        let overcommit = self.dequeue_overcommit.load(Ordering::Relaxed);
        if circular_less_than(
            self.dequeue_optimistic
                .load(Ordering::Relaxed)
                .wrapping_sub(overcommit),
            tail,
        ) {
            atomic::fence(Ordering::Acquire);
            let my_count = self.dequeue_optimistic.fetch_add(1, Ordering::Relaxed);
            let tail = self.tail_idx.load(Ordering::Acquire);
            if circular_less_than(my_count.wrapping_sub(overcommit), tail) {
                let index = self.head_idx.fetch_add(1, Ordering::AcqRel);
                // SAFETY: `index < tail` (Release-published by producer), so the
                // block index entry and element slot at `index` are initialized
                // and exclusively claimed by our `head_idx.fetch_add(1)`.
                unsafe {
                    let (local_bi, slot_idx) = self.get_block_index_slot(index);
                    let entry = (*local_bi).index[slot_idx];
                    let block = (*entry).value.load(Ordering::Relaxed);
                    let val = (*block).slots[index & BLOCK_MASK]
                        .get()
                        .read()
                        .assume_init();
                    if (*block).elements_dequeued.fetch_add(1, Ordering::AcqRel) == BLOCK_SIZE - 1 {
                        (*entry).value.store(ptr::null_mut(), Ordering::Release);
                        parent.free_list.add(block);
                    }
                    return Some(val);
                }
            } else {
                self.dequeue_overcommit.fetch_add(1, Ordering::Release);
            }
        }
        None
    }

    /// Lock-free MPMC bulk dequeue appending up to `max` items into `out`
    /// (`concurrentqueue.h:2809-2908`).
    #[inline]
    fn dequeue_bulk(&self, parent: &ShardedMpmc<T>, out: &mut Vec<T>, max: usize) -> usize {
        self.dequeue_bulk_with_reserve(parent, out, max, |v, n| v.reserve(n))
    }

    fn dequeue_bulk_with_reserve(
        &self,
        parent: &ShardedMpmc<T>,
        out: &mut Vec<T>,
        max: usize,
        reserve_fn: impl FnOnce(&mut Vec<T>, usize),
    ) -> usize {
        if max == 0 {
            return 0;
        }
        let tail = self.tail_idx.load(Ordering::Relaxed);
        let overcommit = self.dequeue_overcommit.load(Ordering::Relaxed);
        let desired = tail.wrapping_sub(
            self.dequeue_optimistic
                .load(Ordering::Relaxed)
                .wrapping_sub(overcommit),
        );
        if circular_less_than(0, desired) {
            let desired = desired.min(max);
            atomic::fence(Ordering::Acquire);
            let my_count = self
                .dequeue_optimistic
                .fetch_add(desired, Ordering::Relaxed);
            let tail = self.tail_idx.load(Ordering::Acquire);
            let actual = tail.wrapping_sub(my_count.wrapping_sub(overcommit));
            if circular_less_than(0, actual) {
                let actual = desired.min(actual);
                if actual < desired {
                    self.dequeue_overcommit
                        .fetch_add(desired - actual, Ordering::Release);
                }
                // `LF-B4`: Reserve output vector capacity BEFORE claiming
                // `head_idx` so a capacity-overflow / OOM panic rolls back our
                // optimistic reservation cleanly without leaking items or
                // permanently pinning `BlockIndexEntry` slots.
                struct ReserveRollbackGuard<'a> {
                    overcommit: &'a AtomicUsize,
                    actual: usize,
                    armed: bool,
                }
                impl Drop for ReserveRollbackGuard<'_> {
                    #[inline]
                    fn drop(&mut self) {
                        if self.armed {
                            self.overcommit.fetch_add(self.actual, Ordering::Release);
                        }
                    }
                }
                let mut reserve_guard = ReserveRollbackGuard {
                    overcommit: &self.dequeue_overcommit,
                    actual,
                    armed: true,
                };
                reserve_fn(out, actual);
                reserve_guard.armed = false;
                let first_index = self.head_idx.fetch_add(actual, Ordering::AcqRel);
                let end_all = first_index.wrapping_add(actual);

                // SAFETY: Every index in `first_index..end_all` is initialized
                // and exclusively owned by this consumer via `head_idx.fetch_add`.
                unsafe {
                    let mut index = first_index;
                    let (local_bi, mut bi_idx) = self.get_block_index_slot(index);
                    let bi = &*local_bi;
                    while index != end_all {
                        let block_start = index;
                        let mut end_in_block = (index & !BLOCK_MASK).wrapping_add(BLOCK_SIZE);
                        if circular_less_than(end_all, end_in_block) {
                            end_in_block = end_all;
                        }
                        let entry = bi.index[bi_idx];
                        let block = (*entry).value.load(Ordering::Relaxed);
                        while index != end_in_block {
                            let val = (*block).slots[index & BLOCK_MASK]
                                .get()
                                .read()
                                .assume_init();
                            out.push(val);
                            index = index.wrapping_add(1);
                        }
                        let count_in_block = end_in_block.wrapping_sub(block_start);
                        let prev_deq = (*block)
                            .elements_dequeued
                            .fetch_add(count_in_block, Ordering::AcqRel);
                        if prev_deq + count_in_block == BLOCK_SIZE {
                            (*entry).value.store(ptr::null_mut(), Ordering::Release);
                            parent.free_list.add(block);
                        }
                        bi_idx = (bi_idx + 1) & (bi.capacity - 1);
                    }
                }
                return actual;
            } else {
                self.dequeue_overcommit
                    .fetch_add(desired, Ordering::Release);
            }
        }
        0
    }
}

struct HashKvp {
    key: AtomicU64,
    value: AtomicPtr<()>,
}

/// Non-generic doubly-linked lock-free open-addressing thread-ID table (`BUG-01`).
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
    /// (`prev`) and newer (`next`) generation, decrementing `live_slots` (`BUG-01`).
    ///
    /// # Safety
    /// Caller must hold `ExitGate`'s live lock so no hash table is freed concurrently.
    unsafe fn tombstone_tid_all_generations(start: *mut Self, tid: u64, hashed: usize) {
        // SAFETY: `start` is non-null and kept alive by the caller's `ExitGate` lock.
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

struct PopHint<T> {
    cursor: AtomicPtr<MpmcSubQueue<T>>,
    pops: AtomicU32,
}

/// Unbounded lock-free sharded MPMC queue faithfully modeled on C++ `concurrentqueue`.
///
/// # Examples
///
/// ```
/// use raf::lockfree::ShardedMpmc;
///
/// let q = ShardedMpmc::<u32>::new();
/// let mut ptok = q.producer_token();
/// let mut ctok = q.consumer_token();
///
/// assert_eq!(ptok.push_bulk([10, 20, 30]), 3);
/// let mut out = Vec::new();
/// assert_eq!(ctok.try_pop_bulk(&mut out, 8), 3);
/// assert_eq!(out, vec![10, 20, 30]);
/// assert!(ctok.try_pop().is_none());
/// ```
pub struct ShardedMpmc<T> {
    producer_hash: AtomicPtr<ProducerHash>,
    resize_lock: AtomicBool,
    producer_list_head: AtomicPtr<MpmcSubQueue<T>>,
    producer_count: AtomicU32,
    global_consumer_offset: AtomicU32,
    next_consumer_offset: AtomicU32,
    free_list: FreeList<MpmcBlock<T>>,
    all_blocks_head: AtomicPtr<MpmcBlock<T>>,
    closed: AtomicBool,
    exit_gate: OnceLock<Arc<ExitGate>>,
    recycle_pool: OnceLock<Box<SubQueueRecyclePool>>,
    pop_hint: CachePadded<PopHint<T>>,
}

// SAFETY: Elements `T: Send` transfer safely across threads via Release/Acquire
// synchronization on `tail_idx`, `head_idx`, and `FreeList`.
unsafe impl<T: Send> Send for ShardedMpmc<T> {}
// SAFETY: All public methods on `&ShardedMpmc<T>` are fully thread-safe for
// arbitrary concurrent producers and consumers.
unsafe impl<T: Send> Sync for ShardedMpmc<T> {}

/// Explicit producer token for [`ShardedMpmc<T>`] (`Send`, `!Sync`).
///
/// Guarantees O(1) push with zero hash lookup and strict per-token FIFO even
/// when migrated across OS threads.
pub struct MpmcProducerToken<'q, T> {
    queue: &'q ShardedMpmc<T>,
    sub: *mut MpmcSubQueue<T>,
    _not_sync: PhantomData<*mut ()>,
}

// SAFETY: Exclusive producer access to `sub` via `&mut self` allows transferring
// the token across threads safely when `T: Send`.
unsafe impl<T: Send> Send for MpmcProducerToken<'_, T> {}

impl<'q, T> MpmcProducerToken<'q, T> {
    /// Enqueues `item` into this token's dedicated sub-queue.
    #[inline]
    pub fn push(&mut self, item: T) -> Result<(), PushError<T>> {
        if self.queue.closed.load(Ordering::Acquire) {
            return Err(PushError::Closed(item));
        }
        // SAFETY: `&mut self` guarantees exclusive producer access to `self.sub`.
        unsafe { (*self.sub).try_enqueue(self.queue, item) }
    }

    /// Bulk-enqueues all items from `iter` into this token's sub-queue with a
    /// single release fence.
    pub fn push_bulk<I: IntoIterator<Item = T>>(&mut self, iter: I) -> usize {
        self.push_bulk_with_on_commit(iter, |_| {})
    }

    /// Bulk-enqueues all items from `iter`, invoking `on_commit(committed_count)`
    /// immediately after publishing `tail_idx` — including during iterator panic
    /// unwinding so wrappers such as [`crate::lockfree::BlockingQueue`] never
    /// lose semaphore permits for already-committed items (`LF-B7`).
    #[inline]
    pub(crate) fn push_bulk_with_on_commit<I: IntoIterator<Item = T>>(
        &mut self,
        iter: I,
        on_commit: impl FnOnce(usize),
    ) -> usize {
        if self.queue.closed.load(Ordering::Acquire) {
            return 0;
        }
        // SAFETY: `&mut self` guarantees exclusive producer access to `self.sub`.
        unsafe { (*self.sub).try_enqueue_bulk(self.queue, iter, on_commit) }
    }
}

impl<T> Drop for MpmcProducerToken<'_, T> {
    fn drop(&mut self) {
        // SAFETY: Token borrows `&'q ShardedMpmc<T>`, so `self.sub` is valid and
        // exclusively owned on the producer side until returned to `recycle_pool`.
        unsafe { self.queue.release_subqueue(self.sub) };
    }
}

/// Explicit consumer token for [`ShardedMpmc<T>`] (`Send`, `!Sync`).
///
/// Spreads multiple consumers across distinct producer sub-queues and rotates
/// every 256 dequeued items (mirroring C++ `concurrentqueue`'s `ConsumerToken`).
pub struct MpmcConsumerToken<'q, T> {
    queue: &'q ShardedMpmc<T>,
    initial_offset: u32,
    last_known_global_offset: u32,
    items_consumed_from_cur: u32,
    cur_prod: *mut MpmcSubQueue<T>,
    desired_prod: *mut MpmcSubQueue<T>,
    _not_sync: PhantomData<*mut ()>,
}

// SAFETY: `MpmcConsumerToken` only stores pointers into `queue`'s producer list
// (valid for `'q`) and requires `&mut self` to mutate cursor fields.
unsafe impl<T: Send> Send for MpmcConsumerToken<'_, T> {}

impl<'q, T> MpmcConsumerToken<'q, T> {
    #[inline]
    fn update_after_rotation(&mut self) -> bool {
        let head = untag_mpmc_sub_ptr(self.queue.producer_list_head.load(Ordering::Acquire));
        if self.desired_prod.is_null() && head.is_null() {
            return false;
        }
        let prod_count = self.queue.producer_count.load(Ordering::Relaxed).max(1);
        let global_offset = self.queue.global_consumer_offset.load(Ordering::Relaxed);

        if self.desired_prod.is_null() {
            let offset = self.initial_offset % prod_count;
            self.desired_prod = head;
            for _ in 0..offset {
                // SAFETY: `desired_prod` is non-null and registered in `queue`.
                let next = unsafe { (*self.desired_prod).next_prod.load(Ordering::Acquire) };
                self.desired_prod = if next.is_null() { head } else { next };
            }
        }

        let mut delta = global_offset.wrapping_sub(self.last_known_global_offset);
        if delta >= prod_count {
            delta %= prod_count;
        }
        for _ in 0..delta {
            // SAFETY: `desired_prod` is non-null and registered in `queue`.
            let next = unsafe { (*self.desired_prod).next_prod.load(Ordering::Acquire) };
            self.desired_prod = if next.is_null() { head } else { next };
        }

        self.last_known_global_offset = global_offset;
        self.cur_prod = self.desired_prod;
        self.items_consumed_from_cur = 0;
        true
    }

    /// Attempts to dequeue one item using this consumer token's rotated cursor.
    #[inline]
    pub fn try_pop(&mut self) -> Option<T> {
        if (self.desired_prod.is_null()
            || self.last_known_global_offset
                != self.queue.global_consumer_offset.load(Ordering::Relaxed))
            && !self.update_after_rotation()
        {
            return None;
        }

        // SAFETY: `cur_prod` is non-null after `update_after_rotation`.
        if let Some(val) = unsafe { (*self.cur_prod).dequeue(self.queue) } {
            self.items_consumed_from_cur += 1;
            if self.items_consumed_from_cur >= CONSUMER_ROTATE_QUOTA {
                self.queue
                    .global_consumer_offset
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Some(val);
        }

        let head = untag_mpmc_sub_ptr(self.queue.producer_list_head.load(Ordering::Acquire));
        // SAFETY: `cur_prod` is valid for `'q`.
        let mut ptr = unsafe { (*self.cur_prod).next_prod.load(Ordering::Acquire) };
        let mut wrapped = false;
        loop {
            if ptr.is_null() {
                if wrapped {
                    return None;
                }
                wrapped = true;
                ptr = head;
                if ptr.is_null() || ptr == self.cur_prod {
                    return None;
                }
            } else if ptr == self.cur_prod {
                return None;
            }

            // SAFETY: `ptr` is a registered sub-queue valid for `'q`.
            if let Some(val) = unsafe { (*ptr).dequeue(self.queue) } {
                self.cur_prod = ptr;
                self.items_consumed_from_cur = 1;
                return Some(val);
            }
            // SAFETY: `ptr` is valid for `'q`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
        }
    }

    /// Attempts to dequeue up to `max` items into `out` using this consumer token.
    pub fn try_pop_bulk(&mut self, out: &mut Vec<T>, mut max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        if (self.desired_prod.is_null()
            || self.last_known_global_offset
                != self.queue.global_consumer_offset.load(Ordering::Relaxed))
            && !self.update_after_rotation()
        {
            return 0;
        }

        // SAFETY: `cur_prod` is non-null after `update_after_rotation`.
        let mut count = unsafe { (*self.cur_prod).dequeue_bulk(self.queue, out, max) };
        if count == max {
            let add = max.min(u32::MAX as usize) as u32;
            self.items_consumed_from_cur = self.items_consumed_from_cur.saturating_add(add);
            if self.items_consumed_from_cur >= CONSUMER_ROTATE_QUOTA {
                self.queue
                    .global_consumer_offset
                    .fetch_add(1, Ordering::Relaxed);
            }
            return max;
        }
        let add = count.min(u32::MAX as usize) as u32;
        self.items_consumed_from_cur = self.items_consumed_from_cur.saturating_add(add);
        max -= count;

        let head = untag_mpmc_sub_ptr(self.queue.producer_list_head.load(Ordering::Acquire));
        // SAFETY: `cur_prod` is valid for `'q`.
        let mut ptr = unsafe { (*self.cur_prod).next_prod.load(Ordering::Acquire) };
        let mut wrapped = false;
        loop {
            if ptr.is_null() {
                if wrapped {
                    break;
                }
                wrapped = true;
                ptr = head;
                if ptr.is_null() || ptr == self.cur_prod {
                    break;
                }
            } else if ptr == self.cur_prod {
                break;
            }

            // SAFETY: `ptr` is valid for `'q`.
            let deq = unsafe { (*ptr).dequeue_bulk(self.queue, out, max) };
            count += deq;
            if deq > 0 {
                let deq_u32 = deq.min(u32::MAX as usize) as u32;
                self.cur_prod = ptr;
                self.items_consumed_from_cur = deq_u32;
                if self.items_consumed_from_cur >= CONSUMER_ROTATE_QUOTA {
                    self.queue
                        .global_consumer_offset
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            if deq == max {
                break;
            }
            max -= deq;
            // SAFETY: `ptr` is valid for `'q`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
        }
        count
    }
}

impl<T> ShardedMpmc<T> {
    /// Creates a new empty [`ShardedMpmc<T>`] with zero upfront heap allocations.
    pub fn new() -> Self {
        Self {
            producer_hash: AtomicPtr::new(ptr::null_mut()),
            resize_lock: AtomicBool::new(false),
            producer_list_head: AtomicPtr::new(ptr::null_mut()),
            producer_count: AtomicU32::new(0),
            global_consumer_offset: AtomicU32::new(0),
            next_consumer_offset: AtomicU32::new(0),
            free_list: FreeList::new(),
            all_blocks_head: AtomicPtr::new(ptr::null_mut()),
            closed: AtomicBool::new(false),
            exit_gate: OnceLock::new(),
            recycle_pool: OnceLock::new(),
            pop_hint: CachePadded::new(PopHint {
                cursor: AtomicPtr::new(ptr::null_mut()),
                pops: AtomicU32::new(0),
            }),
        }
    }

    /// Creates an explicit [`MpmcProducerToken`] bound to a dedicated (or
    /// recycled inactive explicit) sub-queue.
    pub fn producer_token(&self) -> MpmcProducerToken<'_, T> {
        let sub = self.recycle_or_create_subqueue(false);
        MpmcProducerToken {
            queue: self,
            sub,
            _not_sync: PhantomData,
        }
    }

    /// Creates an explicit [`MpmcConsumerToken`] that spreads contention across
    /// producer sub-queues when multiple consumers drain concurrently.
    pub fn consumer_token(&self) -> MpmcConsumerToken<'_, T> {
        let initial_offset = self.next_consumer_offset.fetch_add(1, Ordering::Relaxed);
        MpmcConsumerToken {
            queue: self,
            initial_offset,
            last_known_global_offset: 0,
            items_consumed_from_cur: 0,
            cur_prod: ptr::null_mut(),
            desired_prod: ptr::null_mut(),
            _not_sync: PhantomData,
        }
    }

    /// Closes the queue and seals every registered producer sub-queue so
    /// subsequent pushes immediately return [`PushError::Closed`] and zero
    /// straggler pushes can land after consumers drain and exit.
    #[inline]
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let mut cur_head = self.producer_list_head.load(Ordering::Acquire);
        let tagged_head = loop {
            if is_mpmc_list_closed_ptr(cur_head) {
                break cur_head;
            }
            let next = cur_head.map_addr(|a| a | LIST_CLOSED_BIT);
            match self.producer_list_head.compare_exchange_weak(
                cur_head,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break next,
                Err(actual) => cur_head = actual,
            }
        };
        let mut p = untag_mpmc_sub_ptr(tagged_head);
        while !p.is_null() {
            // SAFETY: Registered sub-queues live until `ShardedMpmc::drop`.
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

    /// Enqueues `item` using the calling thread's implicit sub-queue.
    #[inline]
    pub fn push(&self, item: T) -> Result<(), PushError<T>> {
        if self.closed.load(Ordering::Acquire) {
            return Err(PushError::Closed(item));
        }
        let (sub, release_after) = self.get_or_add_implicit_producer();
        struct ReleaseGuard<'a, T> {
            q: &'a ShardedMpmc<T>,
            sub: *mut MpmcSubQueue<T>,
            release: bool,
        }
        impl<T> Drop for ReleaseGuard<'_, T> {
            #[inline]
            fn drop(&mut self) {
                if self.release {
                    // SAFETY: `self.sub` remains allocated for `&self`.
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
        unsafe { (*sub).try_enqueue(self, item) }
    }

    /// Bulk-enqueues all items from `iter` using the calling thread's implicit
    /// sub-queue with a single release fence.
    pub fn push_bulk<I: IntoIterator<Item = T>>(&self, iter: I) -> usize {
        self.push_bulk_with_on_commit(iter, |_| {})
    }

    /// Bulk-enqueues all items from `iter` via the calling thread's implicit
    /// sub-queue, invoking `on_commit(committed_count)` after publishing
    /// `tail_idx` even if `iter` panics mid-batch (`LF-B7`).
    #[inline]
    pub(crate) fn push_bulk_with_on_commit<I: IntoIterator<Item = T>>(
        &self,
        iter: I,
        on_commit: impl FnOnce(usize),
    ) -> usize {
        if self.closed.load(Ordering::Acquire) {
            return 0;
        }
        let (sub, release_after) = self.get_or_add_implicit_producer();
        struct ReleaseGuard<'a, T> {
            q: &'a ShardedMpmc<T>,
            sub: *mut MpmcSubQueue<T>,
            release: bool,
        }
        impl<T> Drop for ReleaseGuard<'_, T> {
            #[inline]
            fn drop(&mut self) {
                if self.release {
                    // SAFETY: `self.sub` remains allocated for `&self`.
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
        unsafe { (*sub).try_enqueue_bulk(self, iter, on_commit) }
    }

    /// Attempts to dequeue one item from any producer sub-queue using a
    /// persistent lock-free rotating scan hint (O(1) hot-producer fast path
    /// with 64-item round-robin rotation to avoid O(P) scans and starvation
    /// under high producer counts).
    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        let hint = self.pop_hint.cursor.load(Ordering::Acquire);
        if !hint.is_null() {
            // SAFETY: Registered sub-queues live until `ShardedMpmc::drop`.
            if let Some(val) = unsafe { (*hint).dequeue(self) } {
                let n = self.pop_hint.pops.fetch_add(1, Ordering::Relaxed);
                if (n & TOKENLESS_ROTATE_MASK) == TOKENLESS_ROTATE_MASK {
                    // SAFETY: `hint` remains valid until `Drop`.
                    let next = unsafe { (*hint).next_prod.load(Ordering::Acquire) };
                    let target = if next.is_null() {
                        untag_mpmc_sub_ptr(self.producer_list_head.load(Ordering::Acquire))
                    } else {
                        next
                    };
                    self.pop_hint.cursor.store(target, Ordering::Release);
                }
                return Some(val);
            }
        }

        let head = untag_mpmc_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        if head.is_null() {
            return None;
        }
        let mut ptr = if hint.is_null() {
            head
        } else {
            // SAFETY: `hint` remains valid until `Drop`.
            unsafe { (*hint).next_prod.load(Ordering::Acquire) }
        };
        let mut wrapped = hint.is_null();
        loop {
            if ptr.is_null() {
                if wrapped {
                    return None;
                }
                wrapped = true;
                ptr = head;
            }
            if ptr == hint {
                return None;
            }
            // SAFETY: Registered sub-queue is valid until `Drop`.
            if let Some(val) = unsafe { (*ptr).dequeue(self) } {
                self.pop_hint.cursor.store(ptr, Ordering::Release);
                self.pop_hint.pops.store(1, Ordering::Relaxed);
                return Some(val);
            }
            // SAFETY: Registered sub-queue is valid until `Drop`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
        }
    }

    /// Attempts to dequeue up to `max` items into `out` across producer
    /// sub-queues starting from the rotating consumer hint.
    pub fn try_pop_bulk(&self, out: &mut Vec<T>, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        let head = untag_mpmc_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        if head.is_null() {
            return 0;
        }
        let hint = self.pop_hint.cursor.load(Ordering::Acquire);
        let start = if hint.is_null() { head } else { hint };
        let mut ptr = start;
        let mut wrapped = start == head;
        let mut count = 0usize;
        let mut last_non_empty: *mut MpmcSubQueue<T> = ptr::null_mut();

        while count < max {
            // SAFETY: Registered sub-queue is valid until `Drop`.
            let deq = unsafe { (*ptr).dequeue_bulk(self, out, max - count) };
            if deq > 0 {
                count += deq;
                last_non_empty = ptr;
                if count >= max {
                    break;
                }
            }
            // SAFETY: Registered sub-queue is valid until `Drop`.
            ptr = unsafe { (*ptr).next_prod.load(Ordering::Acquire) };
            if ptr.is_null() {
                if wrapped {
                    break;
                }
                wrapped = true;
                ptr = head;
            }
            if ptr == start {
                break;
            }
        }
        if !last_non_empty.is_null() {
            let count_u32 = count.min(u32::MAX as usize) as u32;
            let pops = self
                .pop_hint
                .pops
                .fetch_add(count_u32, Ordering::Relaxed)
                .saturating_add(count_u32);
            let next_cursor = if pops > TOKENLESS_ROTATE_MASK {
                self.pop_hint.pops.store(0, Ordering::Relaxed);
                // SAFETY: Registered sub-queue is valid until `Drop`.
                let next = unsafe { (*last_non_empty).next_prod.load(Ordering::Acquire) };
                if next.is_null() { head } else { next }
            } else {
                last_non_empty
            };
            self.pop_hint.cursor.store(next_cursor, Ordering::Release);
        }
        count
    }

    /// Returns the total number of registered producer sub-queues (for
    /// diagnostics and thread-exit reclamation verification).
    pub fn subqueue_count(&self) -> usize {
        self.producer_count.load(Ordering::Acquire) as usize
    }

    /// Returns `true` if at least one sub-queue currently holds a queued item,
    /// pruning drained inactive shards via `LIFE_PARKED_EMPTY` (`PERF-04`).
    #[inline]
    pub fn has_items(&self) -> bool {
        let mut ptr = untag_mpmc_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !ptr.is_null() {
            // SAFETY: Registered sub-queues live until `Drop`.
            let sub = unsafe { &*ptr };
            let life = sub.recycle_link.lifecycle.load(Ordering::Acquire);
            if (life & LIFE_STATE_MASK) == LIFE_PARKED_EMPTY {
                ptr = sub.next_prod.load(Ordering::Acquire);
                continue;
            }
            let head = sub.head_idx.load(Ordering::Acquire);
            let tail = sub.tail_idx.load(Ordering::Acquire);
            if circular_less_than(head, tail) {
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
            ptr = sub.next_prod.load(Ordering::Acquire);
        }
        false
    }

    /// Returns an approximate total count of queued items across all sub-queues.
    pub fn size_approx(&self) -> usize {
        let mut total = 0usize;
        let mut ptr = untag_mpmc_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !ptr.is_null() {
            // SAFETY: Registered sub-queues live until `Drop`.
            let sub = unsafe { &*ptr };
            let life = sub.recycle_link.lifecycle.load(Ordering::Acquire);
            if (life & LIFE_STATE_MASK) == LIFE_PARKED_EMPTY {
                ptr = sub.next_prod.load(Ordering::Acquire);
                continue;
            }
            let approx = sub.size_approx();
            total = total.saturating_add(approx);
            if approx == 0 && (life & LIFE_STATE_MASK) == LIFE_INACTIVE {
                let _ = sub.recycle_link.lifecycle.compare_exchange(
                    life,
                    (life & !LIFE_STATE_MASK) | LIFE_PARKED_EMPTY,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            }
            ptr = sub.next_prod.load(Ordering::Acquire);
        }
        total
    }

    /// Exact heap bytes currently retained by this queue (hash tables,
    /// sub-queue headers, block-index rings, and allocated blocks).
    pub fn exact_heap_bytes(&self) -> usize {
        let mut bytes = 0usize;
        let mut h = self.producer_hash.load(Ordering::Acquire);
        while !h.is_null() {
            // SAFETY: Hash generations remain allocated until `ShardedMpmc::drop`.
            let hr = unsafe { &*h };
            bytes +=
                std::mem::size_of::<ProducerHash>() + hr.capacity * std::mem::size_of::<HashKvp>();
            h = hr.prev;
        }
        let mut p = untag_mpmc_sub_ptr(self.producer_list_head.load(Ordering::Acquire));
        while !p.is_null() {
            // SAFETY: Sub-queues remain allocated until `ShardedMpmc::drop`.
            let sub = unsafe { &*p };
            bytes += std::mem::size_of::<MpmcSubQueue<T>>();
            let mut bi = sub.block_index.load(Ordering::Acquire);
            while !bi.is_null() {
                // SAFETY: `BlockIndexHeader` generations remain allocated until `Drop`.
                let bir = unsafe { &*bi };
                // `R4-BUG-12`: Grown `BlockIndexHeader` generations reuse the first
                // half's `BlockIndexEntry<T>` pointers from `prev` and only allocate
                // `bir.entries.len()` new `BlockIndexEntry<T>` records.
                let entry_len = bir.entries.len();
                bytes += std::mem::size_of::<BlockIndexHeader<T>>()
                    + bir.capacity * std::mem::size_of::<*mut BlockIndexEntry<T>>()
                    + entry_len * std::mem::size_of::<BlockIndexEntry<T>>();
                bi = bir.prev;
            }
            p = sub.next_prod.load(Ordering::Acquire);
        }
        let mut b = self.all_blocks_head.load(Ordering::Acquire);
        while !b.is_null() {
            bytes += std::mem::size_of::<MpmcBlock<T>>();
            // SAFETY: Blocks remain allocated until `ShardedMpmc::drop`.
            b = unsafe { (*b).alloc_next.load(Ordering::Acquire) };
        }
        bytes
    }

    #[inline]
    fn requisition_block(&self) -> *mut MpmcBlock<T> {
        let recycled = self.free_list.try_get();
        if !recycled.is_null() {
            return recycled;
        }
        let block = MpmcBlock::new_boxed();
        let mut head = self.all_blocks_head.load(Ordering::Relaxed);
        loop {
            // SAFETY: Freshly allocated `block` is exclusively ours until published.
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
    unsafe fn release_subqueue(&self, sub: *mut MpmcSubQueue<T>) {
        let pool_ptr: *const SubQueueRecyclePool = ptr::from_ref(self.get_or_init_recycle_pool());
        // SAFETY: `addr_of!` avoids forming any `&mut MpmcSubQueue<T>` alias.
        let link_ptr: *mut RecycleSubLink =
            unsafe { ptr::addr_of!((*sub).recycle_link).cast_mut() };
        // SAFETY: `pool_ptr` and `link_ptr` are valid for `&self`.
        unsafe { SubQueueRecyclePool::release_link(pool_ptr, link_ptr) };
    }

    fn recycle_or_create_subqueue(&self, is_implicit: bool) -> *mut MpmcSubQueue<T> {
        let pool = self.get_or_init_recycle_pool();
        let recycled = pool.try_acquire(is_implicit).cast::<MpmcSubQueue<T>>();
        if !recycled.is_null() {
            return recycled;
        }

        let sub = MpmcSubQueue::new_raw(is_implicit);
        self.producer_count.fetch_add(1, Ordering::Relaxed);
        let mut list_head = self.producer_list_head.load(Ordering::Acquire);
        loop {
            let list_closed = is_mpmc_list_closed_ptr(list_head);
            let clean_head = untag_mpmc_sub_ptr(list_head);
            // SAFETY: Freshly allocated `sub` is not yet visible to other threads.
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
    fn get_or_add_implicit_producer(&self) -> (*mut MpmcSubQueue<T>, bool) {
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
            // SAFETY: Hash tables remain allocated until `ShardedMpmc::drop`.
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
                        .cast::<MpmcSubQueue<T>>();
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
    ) -> (*mut MpmcSubQueue<T>, bool) {
        loop {
            // SAFETY: `main_hash` is valid until `Drop`.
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

                let gate = self.exit_gate.get_or_init(|| Arc::new(ExitGate::new()));
                let pool_ptr: *const SubQueueRecyclePool =
                    ptr::from_ref(self.get_or_init_recycle_pool());
                // SAFETY: `prod` is heap-allocated and valid while `gate` stays alive;
                // `addr_of!` avoids creating any `&mut MpmcSubQueue<T>` alias.
                let link_ptr: *mut RecycleSubLink =
                    unsafe { ptr::addr_of!((*prod).recycle_link).cast_mut() };
                let start_hash = main_hash;
                let registered = register_thread_exit_hook(gate, move || {
                    // SAFETY: Callback executes only while `ExitGate::alive` mutex is locked
                    // with `*alive == true`, guaranteeing `start_hash`, `pool_ptr`, and
                    // `link_ptr` remain valid until after this closure returns.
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

            mh.live_slots.fetch_sub(1, Ordering::AcqRel);
            if self
                .resize_lock
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                main_hash = self.producer_hash.load(Ordering::Acquire);
                // SAFETY: `main_hash` is valid until `Drop`.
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

impl<T> Default for ShardedMpmc<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Drop for ShardedMpmc<T> {
    fn drop(&mut self) {
        // 0. Seal thread-exit reclamation gate and wait for any in-flight
        //    thread-exit callback to finish before freeing sub-queues or hashes.
        if let Some(gate) = self.exit_gate.get() {
            gate.mark_dropped();
        }

        // 1. Drain remaining initialized items & free every sub-queue + its block index chain.
        let mut prod = untag_mpmc_sub_ptr(*self.producer_list_head.get_mut());
        while !prod.is_null() {
            // SAFETY: Unique `&mut self` guarantees no concurrent threads.
            unsafe {
                let sub = &*prod;
                let next_prod = sub.next_prod.load(Ordering::Relaxed);
                let tail = sub.tail_idx.load(Ordering::Relaxed);
                let mut head = sub.head_idx.load(Ordering::Relaxed);
                while circular_less_than(head, tail) {
                    let (bi, slot_idx) = sub.get_block_index_slot(head);
                    let entry = (*bi).index[slot_idx];
                    let block = (*entry).value.load(Ordering::Relaxed);
                    debug_assert!(!block.is_null());
                    (*block).slots[head & BLOCK_MASK]
                        .get()
                        .read()
                        .assume_init_drop();
                    head = head.wrapping_add(1);
                }

                // Free all `BlockIndexHeader` generations (newest -> oldest).
                let mut bi = sub.block_index.load(Ordering::Relaxed);
                while !bi.is_null() {
                    let prev = (*bi).prev;
                    let entries_raw = (*bi).entries;
                    drop(Box::from_raw(bi));
                    drop(Box::from_raw(entries_raw));
                    bi = prev;
                }

                drop(Box::from_raw(prod));
                prod = next_prod;
            }
        }

        // 2. Free every allocated block exactly once.
        let mut block = *self.all_blocks_head.get_mut();
        while !block.is_null() {
            // SAFETY: Unique `&mut self` guarantees no threads remain.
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct DropItem {
        seq: usize,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for DropItem {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn lf_b4_dequeue_bulk_reserve_panic_preserves_items_and_overcommit_miri_safe() {
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let q = ShardedMpmc::<DropItem>::new();
            let mut ptok = q.producer_token();
            for seq in 0..70usize {
                ptok.push(DropItem {
                    seq,
                    drops: Arc::clone(&drops),
                })
                .unwrap();
            }

            // Inject a panic inside `out.reserve(actual)` during `dequeue_bulk`:
            // before `LF-B4`, `head_idx` was already advanced, permanently leaking
            // the 40 items and pinning their `BlockIndexEntry` slots.
            let mut out = Vec::new();
            let sub = ptok.sub;
            let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // SAFETY: `sub` belongs to `q` and lives until `q` drops.
                unsafe {
                    (*sub).dequeue_bulk_with_reserve(&q, &mut out, 40, |_, _| {
                        panic!("simulated Vec::reserve capacity overflow")
                    })
                }
            }));
            assert!(panic_res.is_err());
            assert!(out.is_empty());
            assert_eq!(drops.load(Ordering::Relaxed), 0);

            // Every single item must still be present and consumable in strict FIFO order!
            let mut ctok = q.consumer_token();
            let mut drained = Vec::new();
            while drained.len() < 70 {
                let n = ctok.try_pop_bulk(&mut drained, 25);
                assert!(n > 0);
            }
            assert!(ctok.try_pop().is_none());
            let seqs: Vec<usize> = drained.iter().map(|d| d.seq).collect();
            assert_eq!(seqs, (0..70usize).collect::<Vec<_>>());
            drop(drained);
            assert_eq!(drops.load(Ordering::Relaxed), 70);

            // Re-pushing 70 items reuses freed blocks with 0 extra heap allocation growth.
            let steady_bytes = q.exact_heap_bytes();
            for seq in 0..70usize {
                ptok.push(DropItem {
                    seq,
                    drops: Arc::clone(&drops),
                })
                .unwrap();
            }
            assert_eq!(q.exact_heap_bytes(), steady_bytes);
        }
        assert_eq!(drops.load(Ordering::Relaxed), 140);
    }

    #[test]
    fn lf_b6_consumer_token_bulk_clamps_large_max_and_rotates() {
        let q = ShardedMpmc::<(usize, usize)>::new();
        let mut p0 = q.producer_token();
        let mut p1 = q.producer_token();
        let count = (CONSUMER_ROTATE_QUOTA as usize) + 16;
        assert_eq!(p0.push_bulk((0..count).map(|i| (0, i))), count);
        assert_eq!(p1.push_bulk((0..count).map(|i| (1, i))), count);

        let mut ctok = q.consumer_token();
        let mut out = Vec::new();
        // Passing `usize::MAX` exercises saturating `u32` clamping (`LF-B6`) without truncating.
        let popped = ctok.try_pop_bulk(&mut out, usize::MAX);
        assert_eq!(popped, count * 2);
        assert!(q.global_consumer_offset.load(Ordering::Relaxed) >= 1);
        assert!(ctok.try_pop().is_none());
    }
}
