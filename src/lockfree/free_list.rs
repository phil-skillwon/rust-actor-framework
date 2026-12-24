#![allow(unsafe_code)]
//! ABA-safe refcounted lock-free intrusive free-list for recycling fixed-size
//! queue blocks without deallocating them until queue destruction.
//!
//! Faithfully implements the `FreeList<N>` algorithm from C++ `concurrentqueue.h`
//! (`REFS_MASK = 0x7FFF_FFFF`, `SHOULD_BE_ON_FREELIST = 0x8000_0000`).

#[cfg(loom)]
use loom::sync::atomic::{AtomicPtr, AtomicU32, Ordering};
use std::ptr;
#[cfg(not(loom))]
use std::sync::atomic::{AtomicPtr, AtomicU32, Ordering};

const REFS_MASK: u32 = 0x7FFF_FFFF;
const SHOULD_BE_ON_FREELIST: u32 = 0x8000_0000;

/// Intrusive linkage metadata embedded in any block recycled by [`FreeList`].
pub struct FreeListHeader<N> {
    refs: AtomicU32,
    next: AtomicPtr<N>,
}

impl<N> FreeListHeader<N> {
    #[cfg(not(loom))]
    #[inline]
    pub const fn new() -> Self {
        Self {
            refs: AtomicU32::new(0),
            next: AtomicPtr::new(ptr::null_mut()),
        }
    }

    #[cfg(loom)]
    #[inline]
    pub fn new() -> Self {
        Self {
            refs: AtomicU32::new(0),
            next: AtomicPtr::new(ptr::null_mut()),
        }
    }
}

/// Trait implemented by block types that embed a [`FreeListHeader`].
///
/// # Safety
/// Implementors must guarantee that every node passed to [`FreeList::add`]
/// remains valid at a stable heap address until the owning queue (and its
/// `FreeList`) is dropped.
pub unsafe trait FreeListNode: Sized {
    /// Returns a shared reference to the embedded free-list header.
    fn free_list_header(&self) -> &FreeListHeader<Self>;
}

/// Lock-free ABA-safe intrusive free-list (unordered stack) for block reuse.
pub struct FreeList<N: FreeListNode> {
    head: AtomicPtr<N>,
}

impl<N: FreeListNode> FreeList<N> {
    #[cfg(not(loom))]
    #[inline]
    pub const fn new() -> Self {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
        }
    }

    #[cfg(loom)]
    #[inline]
    pub fn new() -> Self {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
        }
    }

    /// Returns `node` to the free-list for reuse by any producer thread.
    ///
    /// # Safety
    /// - Caller must hold exclusive logical ownership of `node` (it must not
    ///   currently be on the free-list or in use by another producer/consumer).
    /// - `node` must remain allocated at a valid address until the owning queue
    ///   is dropped.
    #[inline]
    pub unsafe fn add(&self, node: *mut N) {
        // SAFETY: Caller guarantees `node` is non-null and remains allocated
        // for the lifetime of this `FreeList`.
        let hdr = unsafe { (*node).free_list_header() };
        if hdr.refs.fetch_add(SHOULD_BE_ON_FREELIST, Ordering::AcqRel) == 0 {
            // SAFETY: Same invariants as `add`, plus refcount is guaranteed 0.
            unsafe { self.add_knowing_refcount_is_zero(node) };
        }
    }

    /// Attempts to pop a recycled block from the free-list, returning `null` if
    /// the free-list is currently empty.
    #[inline]
    pub fn try_get(&self) -> *mut N {
        let mut head = self.head.load(Ordering::Acquire);
        while !head.is_null() {
            let prev_head = head;
            // SAFETY: Every node ever inserted into `self.head` remains allocated
            // until the owning queue is dropped (FreeListNode safety contract).
            let hdr = unsafe { (*head).free_list_header() };
            let refs = hdr.refs.load(Ordering::Relaxed);
            if (refs & REFS_MASK) == 0
                || hdr
                    .refs
                    .compare_exchange(refs, refs + 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_err()
            {
                #[cfg(loom)]
                loom::thread::yield_now();
                head = self.head.load(Ordering::Acquire);
                continue;
            }

            // Refcount > 0 pins `head` from being re-inserted while we inspect `next`.
            let next = hdr.next.load(Ordering::Relaxed);
            // `LF-B2`: Failure ordering MUST be `Acquire` because `actual` may
            // point to a newly allocated node published via `Release` CAS whose
            // `FreeListHeader` is dereferenced on the next iteration.
            match self
                .head
                .compare_exchange(head, next, Ordering::Acquire, Ordering::Acquire)
            {
                Ok(_) => {
                    debug_assert_eq!(hdr.refs.load(Ordering::Relaxed) & SHOULD_BE_ON_FREELIST, 0);
                    // Drop both our temporary ref and the list's ownership ref.
                    hdr.refs.fetch_sub(2, Ordering::Release);
                    return head;
                }
                Err(actual) => {
                    head = actual;
                    // SAFETY: `prev_head` remains allocated for the queue lifetime.
                    let prev_hdr = unsafe { (*prev_head).free_list_header() };
                    let prev_refs = prev_hdr.refs.fetch_sub(1, Ordering::AcqRel);
                    if prev_refs == SHOULD_BE_ON_FREELIST + 1 {
                        // SAFETY: We decremented the last ref while SHOULD_BE_ON_FREELIST was set.
                        unsafe { self.add_knowing_refcount_is_zero(prev_head) };
                    }
                }
            }
        }
        ptr::null_mut()
    }

    // SAFETY: Caller guarantees `node` is valid, live for the queue lifetime, and currently unowned (refcount 0).
    #[inline]
    unsafe fn add_knowing_refcount_is_zero(&self, node: *mut N) {
        // SAFETY: `node` is valid and allocated for the queue lifetime.
        let hdr = unsafe { (*node).free_list_header() };
        let mut head = self.head.load(Ordering::Relaxed);
        loop {
            hdr.next.store(head, Ordering::Relaxed);
            hdr.refs.store(1, Ordering::Release);
            match self
                .head
                .compare_exchange(head, node, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => {
                    head = actual;
                    if hdr
                        .refs
                        .fetch_add(SHOULD_BE_ON_FREELIST.wrapping_sub(1), Ordering::AcqRel)
                        == 1
                    {
                        #[cfg(loom)]
                        loom::thread::yield_now();
                        continue;
                    }
                    return;
                }
            }
        }
    }
}
