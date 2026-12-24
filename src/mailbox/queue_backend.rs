#![allow(unsafe_code)]
//! Multi-strategy static-dispatch mailbox queue backend.
//!
//! # Strategy Overview
//!
//! [`PriorityQueueBackend<T>`] dispatches across three zero-`dyn`, fully
//! inlined queue backends via a compact static `enum QueuePair<T>`, keeping
//! [`crate::ActorRef<P>`] completely free of queue generic parameters:
//!
//! 1. **Unbounded strict FIFO** (`concurrent-queue`, locked by B0 5% rule):
//!    default for unbounded actors (`MailboxPolicy::StrictFifo`, `capacity = None`).
//!    Preserves 100% global linearizable FIFO across Tokio work-stealing worker
//!    migrations and retains `~0 B` heap after draining.
//! 2. **Bounded strict-FIFO ring** (`raf::lockfree::BoundedMpmcRing` + lazy
//!    `OnceLock` FIFO spillover for unbounded system `Down`/`run_delayed`
//!    barriers): automatically used when `MailboxPolicy::StrictFifo` has a
//!    bounded capacity `<= 4_096` and preallocation fits within `512 KiB`
//!    (`slots * BoundedMpmcRing::<T>::slot_size() <= 512 * 1024`), or
//!    explicitly via `MailboxPolicy::BoundedRing(cap)`. Delivers strict global
//!    linearizable FIFO with zero hot-path heap allocations (+34.7% geomean /
//!    2.7× 1p1c).
//! 3. **Unordered sharded hotspot** (`raf::lockfree::ShardedMpsc`): opt-in via
//!    `MailboxPolicy::UnorderedSharded` (on `Protocol::MAILBOX_POLICY` or
//!    per-actor spawn options). Delivers 3.5×–8.3× throughput and 101× lower
//!    64p1c producer p99 latency for stateless/commutative or thread-pinned actors.

use std::fmt;
use std::future::Future;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::task::{Context, Poll, Waker};

use concurrent_queue::ConcurrentQueue;

use crate::config::MailboxPolicy;
use crate::error::SendError;
use crate::lockfree::{BoundedMpmcRing, PushError as LockfreePushError, ShardedMpsc};
use crate::mailbox::backpressure::SpaceWaiterSlot;
use crate::mailbox::envelope::Priority;

#[cfg(loom)]
use loom::sync::atomic::{AtomicU16 as WakerAtomicU16, fence as waker_fence};
#[cfg(not(loom))]
use std::sync::atomic::{AtomicU16 as WakerAtomicU16, fence as waker_fence};

#[cfg(not(loom))]
struct WakerCell(std::cell::UnsafeCell<Option<Waker>>);

#[cfg(not(loom))]
impl WakerCell {
    #[inline]
    const fn new() -> Self {
        Self(std::cell::UnsafeCell::new(None))
    }

    // SAFETY: Caller guarantees shared-read access (no concurrent `with_mut` on this slot).
    #[inline]
    unsafe fn with<R>(&self, f: impl FnOnce(&Option<Waker>) -> R) -> R {
        // SAFETY: Caller upholds shared-read protocol on this slot.
        f(unsafe { &*self.0.get() })
    }

    // SAFETY: Caller guarantees exclusive-write access (single consumer writing a slot
    // disjoint from both published `ACTIVE_MASK` and any active `WAKING_MASK`).
    #[inline]
    unsafe fn with_mut<R>(&self, f: impl FnOnce(&mut Option<Waker>) -> R) -> R {
        // SAFETY: Caller upholds exclusive-write protocol on this disjoint slot.
        f(unsafe { &mut *self.0.get() })
    }
}

#[cfg(loom)]
struct WakerCell(loom::cell::UnsafeCell<Option<Waker>>);

#[cfg(loom)]
impl WakerCell {
    fn new() -> Self {
        Self(loom::cell::UnsafeCell::new(None))
    }

    // SAFETY: Caller guarantees shared-read access (no concurrent `with_mut` on this slot).
    unsafe fn with<R>(&self, f: impl FnOnce(&Option<Waker>) -> R) -> R {
        // SAFETY: Caller upholds shared-read protocol on this slot.
        self.0.with(|ptr| f(unsafe { &*ptr }))
    }

    // SAFETY: Caller guarantees exclusive-write access (single consumer writing a slot
    // disjoint from both published `ACTIVE_MASK` and any active `WAKING_MASK`).
    unsafe fn with_mut<R>(&self, f: impl FnOnce(&mut Option<Waker>) -> R) -> R {
        // SAFETY: Caller upholds exclusive-write protocol on this disjoint slot.
        self.0.with_mut(|ptr| f(unsafe { &mut *ptr }))
    }
}

const WAKE_NOTIFIED: u16 = 1 << 0;
const WAKE_PARKED: u16 = 1 << 1;
const WAKE_WAKING: u16 = 1 << 2;
const WAKE_REWAKE: u16 = 1 << 3;
const WAKE_ACTIVE_SHIFT: u16 = 4;
const WAKE_ACTIVE_MASK: u16 = 0b11 << WAKE_ACTIVE_SHIFT;
const WAKE_WAKING_SHIFT: u16 = 6;
const WAKE_WAKING_MASK: u16 = 0b11 << WAKE_WAKING_SHIFT;
/// Set only during `#[cold] WakingDropGuard::drop` panic-handoff recovery so
/// `SingleNotified::poll` / `Drop` can clear it if the consumer already
/// completed during the recovery `wake_by_ref()`, preventing a second waker
/// panic from restoring a phantom `WAKE_PARKED` bit (`R09`).
const WAKE_RECOVERY_IN_FLIGHT: u16 = 1 << 8;

/// Zero-allocation, wait-free single-consumer async wakeup slot with cached
/// `Waker` reuse (`wake_by_ref()`) and 3-slot pigeonhole waker buffering.
///
/// Compared to multi-waiter `tokio::sync::Notify`, an actor mailbox has strictly
/// one consumer task whose `Waker` almost never changes across its lifetime:
/// - **Zero `Mutex` lock/unlock** and **zero spin-waits** on both `poll()` and `wake()`.
/// - **Zero `Waker::clone()` / Tokio task `Arc` refcount traffic** after the
///   very first park (producers call `wake_by_ref()` directly while holding
///   `WAKE_WAKING`).
/// - **3-slot pigeonhole buffer** (`56B <= 1 cache line`): at most 1 slot is
///   published as `ACTIVE_MASK` and at most 1 slot is borrowed by `WAKING_MASK`,
///   so the single consumer ALWAYS has a disjoint 3rd slot to install a new
///   `Waker` wait-free—even under inline re-entrant `poll()`, cross-slot nested
///   wakes (`A -> B -> A`), concurrent cross-thread polls, or panics—without
///   TLS or spinlocks (`GLM-BUG-03`).
/// - **Binary wake permit (`WAKE_NOTIFIED`)** so a `wake()` racing before
///   `notified().await` registers is never lost.
pub struct SingleConsumerWaker {
    state: WakerAtomicU16,
    wakers: [WakerCell; 3],
}

// SAFETY: Concurrent access to `wakers[0..3]` is strictly serialized by `state`:
// - ONLY the single owning consumer ever mutates `wakers`, and when updating it
//   always writes to a `target` slot strictly disjoint from both the currently
//   published `WAKE_ACTIVE_MASK` and (when `WAKE_WAKING == 1`) `WAKE_WAKING_MASK`
//   after an `Acquire` load of `state` synchronizing with prior producer releases.
// - Producers NEVER mutate `wakers`; they only perform shared reads on
//   `wakers[waking_idx]` while holding `WAKE_WAKING == 1` with `WAKE_WAKING_MASK
//   == waking_idx`, acquired via `SeqCst`/`AcqRel` from a published `WAKE_ACTIVE_MASK`.
unsafe impl Send for SingleConsumerWaker {}
// SAFETY: Same state-machine synchronization invariant as `Send`.
unsafe impl Sync for SingleConsumerWaker {}

impl fmt::Debug for SingleConsumerWaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SingleConsumerWaker")
            .field("state", &self.state.load(Ordering::Relaxed))
            .finish()
    }
}

struct WakingDropGuard<'a> {
    waker: &'a SingleConsumerWaker,
    active: bool,
}

impl Drop for WakingDropGuard<'_> {
    #[cold]
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        // If `wake_by_ref()` panics while `WAKE_REWAKE` was set by another
        // producer, attempt a bounded panic-isolated handoff wake to the
        // latest `active` slot while setting `WAKE_RECOVERY_IN_FLIGHT`. If
        // recovery also panics, restore `WAKE_PARKED` ONLY when the consumer
        // has NOT already completed (`WAKE_RECOVERY_IN_FLIGHT` still set) or a
        // fresh `WAKE_REWAKE` arrived, preventing ghost `WAKE_PARKED` bits (`R09`).
        let mut recovery_attempts = 0u8;
        let mut wake_failed = false;
        let mut cur = self.waker.state.load(Ordering::Acquire);
        loop {
            if (cur & WAKE_REWAKE) != 0 && recovery_attempts < 2 {
                let next_active = ((cur & WAKE_ACTIVE_MASK) >> WAKE_ACTIVE_SHIFT) as usize;
                let next = (cur & !(WAKE_REWAKE | WAKE_PARKED | WAKE_WAKING_MASK))
                    | ((next_active as u16) << WAKE_WAKING_SHIFT)
                    | WAKE_RECOVERY_IN_FLIGHT;
                match self.waker.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        recovery_attempts += 1;
                        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            // SAFETY: Holding `WAKE_WAKING == 1` with `WAKE_WAKING_MASK == next_active`
                            // acquired via `AcqRel` from a published `WAKE_ACTIVE_MASK` guarantees
                            // `wakers[next_active]` is initialized and strictly immutable until we
                            // release or advance `WAKE_WAKING_MASK`.
                            unsafe {
                                self.waker.wakers[next_active].with(|opt| {
                                    if let Some(w) = opt.as_ref() {
                                        w.wake_by_ref();
                                    }
                                });
                            }
                        }));
                        cur = self.waker.state.load(Ordering::Acquire);
                        if res.is_err() {
                            wake_failed = true;
                            recovery_attempts = 2;
                        }
                        continue;
                    }
                    Err(actual) => {
                        cur = actual;
                        continue;
                    }
                }
            }
            let mut next =
                cur & !(WAKE_WAKING | WAKE_WAKING_MASK | WAKE_REWAKE | WAKE_RECOVERY_IN_FLIGHT);
            let consumer_unclaimed =
                (cur & WAKE_REWAKE) != 0 || (wake_failed && (cur & WAKE_RECOVERY_IN_FLIGHT) != 0);
            if consumer_unclaimed && (cur & WAKE_PARKED) == 0 {
                next |= WAKE_PARKED;
            }
            match self.waker.state.compare_exchange_weak(
                cur,
                next,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl SingleConsumerWaker {
    #[inline]
    pub fn new() -> Self {
        Self {
            state: WakerAtomicU16::new(0),
            wakers: [WakerCell::new(), WakerCell::new(), WakerCell::new()],
        }
    }

    /// Wakes the single consumer task if parked, or stores a wake permit if not.
    ///
    /// Executes a `SeqCst` fence BEFORE reading `state` so any prior `Release`
    /// queue push by the caller forms a full Dekker pair with the consumer's
    /// `SeqCst` `WAKE_NOTIFIED -> 0` / `0 -> WAKE_PARKED` transition even when
    /// `wake()` takes the coalesced `WAKE_NOTIFIED` read-only fast return.
    #[inline]
    pub fn wake(&self) {
        waker_fence(Ordering::SeqCst);
        let mut cur = self.state.load(Ordering::SeqCst);
        let mut waking_idx: usize;
        loop {
            if (cur & WAKE_PARKED) != 0 {
                if (cur & WAKE_WAKING) == 0 {
                    let active = (cur & WAKE_ACTIVE_MASK) >> WAKE_ACTIVE_SHIFT;
                    let next = (cur & !(WAKE_PARKED | WAKE_NOTIFIED | WAKE_WAKING_MASK))
                        | WAKE_WAKING
                        | (active << WAKE_WAKING_SHIFT);
                    match self.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => {
                            waking_idx = active as usize;
                            break;
                        }
                        Err(actual) => {
                            cur = actual;
                            continue;
                        }
                    }
                } else {
                    let next = (cur & !WAKE_PARKED) | WAKE_REWAKE;
                    match self.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => return,
                        Err(actual) => {
                            cur = actual;
                            continue;
                        }
                    }
                }
            } else {
                if (cur & WAKE_NOTIFIED) != 0 {
                    return;
                }
                let next = cur | WAKE_NOTIFIED;
                match self.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => return,
                    Err(actual) => {
                        cur = actual;
                        continue;
                    }
                }
            }
        }

        let mut guard = WakingDropGuard {
            waker: self,
            active: true,
        };

        loop {
            // SAFETY: Holding `WAKE_WAKING == 1` with `WAKE_WAKING_MASK == waking_idx`
            // (acquired via `SeqCst`/`AcqRel` from a published `WAKE_ACTIVE_MASK`)
            // guarantees `self.wakers[waking_idx]` is initialized and strictly
            // immutable until we release or advance `WAKE_WAKING_MASK` below.
            unsafe {
                self.wakers[waking_idx].with(|opt| {
                    if let Some(w) = opt.as_ref() {
                        w.wake_by_ref();
                    }
                });
            }

            // Fast release path: uncontended `state` holds only `WAKE_WAKING`
            // plus identical `ACTIVE_MASK` / `WAKING_MASK` indices.
            let expected = ((waking_idx as u16) << WAKE_ACTIVE_SHIFT)
                | ((waking_idx as u16) << WAKE_WAKING_SHIFT)
                | WAKE_WAKING;
            let released = (waking_idx as u16) << WAKE_ACTIVE_SHIFT;
            match self.state.compare_exchange(
                expected,
                released,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    guard.active = false;
                    return;
                }
                Err(mut s) => loop {
                    if (s & WAKE_REWAKE) != 0 {
                        // A concurrent producer observed `WAKE_PARKED | WAKE_WAKING`
                        // and requested another wake. Atomically hand off
                        // `WAKE_WAKING_MASK` from old `waking_idx` to the latest
                        // `WAKE_ACTIVE_MASK` with `AcqRel` (releasing the old slot
                        // and acquiring the newly published slot).
                        let next_active = ((s & WAKE_ACTIVE_MASK) >> WAKE_ACTIVE_SHIFT) as usize;
                        let next = (s & !(WAKE_REWAKE | WAKE_PARKED | WAKE_WAKING_MASK))
                            | ((next_active as u16) << WAKE_WAKING_SHIFT);
                        match self.state.compare_exchange_weak(
                            s,
                            next,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => {
                                waking_idx = next_active;
                                break;
                            }
                            Err(actual) => {
                                s = actual;
                                continue;
                            }
                        }
                    } else {
                        let next = s & !(WAKE_WAKING | WAKE_WAKING_MASK);
                        match self.state.compare_exchange_weak(
                            s,
                            next,
                            Ordering::Release,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => {
                                guard.active = false;
                                return;
                            }
                            Err(actual) => {
                                s = actual;
                                continue;
                            }
                        }
                    }
                },
            }
        }
    }

    /// Returns a future resolving when a wake signal has been delivered.
    ///
    /// Must only be awaited by the single owning consumer task.
    #[inline]
    pub fn notified(&self) -> SingleNotified<'_> {
        SingleNotified {
            slot: self,
            registered: false,
        }
    }
}

/// Future returned by [`SingleConsumerWaker::notified`].
pub struct SingleNotified<'a> {
    slot: &'a SingleConsumerWaker,
    registered: bool,
}

impl Future for SingleNotified<'_> {
    type Output = ();

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let slot = self.slot;
        // Only this single consumer ever updates `WAKE_ACTIVE_MASK`.
        let active_idx =
            ((slot.state.load(Ordering::Relaxed) & WAKE_ACTIVE_MASK) >> WAKE_ACTIVE_SHIFT) as usize;

        if self.registered {
            let cur = slot.state.load(Ordering::SeqCst);
            if (cur & WAKE_PARKED) == 0 {
                if (cur & WAKE_RECOVERY_IN_FLIGHT) != 0 {
                    // Acknowledge consumption during cold panic-recovery handoff
                    // so a second waker panic cannot restore `WAKE_PARKED` (`R09`).
                    slot.state
                        .fetch_and(!WAKE_RECOVERY_IN_FLIGHT, Ordering::AcqRel);
                }
                self.registered = false;
                return Poll::Ready(());
            }
            // Spurious poll while still parked: verify waker didn't change.
            // SAFETY: Only this single consumer ever writes `slot.wakers`, so a
            // shared read of `slot.wakers[active_idx]` cannot race with any write.
            let same_waker = unsafe {
                slot.wakers[active_idx]
                    .with(|opt| opt.as_ref().is_some_and(|w| w.will_wake(cx.waker())))
            };
            if same_waker {
                return Poll::Pending;
            }
            let prev = slot
                .state
                .fetch_and(!(WAKE_PARKED | WAKE_RECOVERY_IN_FLIGHT), Ordering::SeqCst);
            self.registered = false;
            if (prev & WAKE_PARKED) == 0 {
                return Poll::Ready(());
            }
        }

        // Check whether cached `Waker` already matches `cx.waker()` (always true
        // after the very first park on Tokio tasks -> zero `Waker::clone()`).
        // SAFETY: Only this single consumer ever writes `slot.wakers`, so a shared
        // read of `slot.wakers[active_idx]` cannot race with any write (producers
        // only perform shared reads).
        let needs_update = unsafe {
            slot.wakers[active_idx]
                .with(|opt| !opt.as_ref().is_some_and(|w| w.will_wake(cx.waker())))
        };

        if needs_update {
            // Check for an already-stored wake permit before cloning the waker.
            let mut cur = slot.state.load(Ordering::SeqCst);
            while (cur & WAKE_NOTIFIED) != 0 {
                match slot.state.compare_exchange_weak(
                    cur,
                    cur & !WAKE_NOTIFIED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        waker_fence(Ordering::SeqCst);
                        return Poll::Ready(());
                    }
                    Err(actual) => cur = actual,
                }
            }

            // Acquire-load `state` to synchronize-with any producer that released
            // `WAKE_WAKING` or advanced `WAKE_WAKING_MASK` away from a slot.
            let s = slot.state.load(Ordering::Acquire);
            let cur_active = ((s & WAKE_ACTIVE_MASK) >> WAKE_ACTIVE_SHIFT) as usize;
            let waking = if (s & WAKE_WAKING) != 0 {
                ((s & WAKE_WAKING_MASK) >> WAKE_WAKING_SHIFT) as usize
            } else {
                cur_active
            };
            // Pigeonhole: choose a slot in `0..3` strictly disjoint from both
            // `cur_active` (next slot any producer may pick) and `waking` (slot
            // currently borrowed by an active `wake_by_ref()`).
            let target = match (cur_active, waking) {
                (0, 0) | (0, 2) | (2, 0) => 1,
                (0, 1) | (1, 0) => 2,
                _ => 0,
            };
            debug_assert!(target < 3 && target != cur_active && target != waking);

            // SAFETY:
            // - Only this single consumer ever mutates `slot.wakers`.
            // - `target != waking` ensures no currently executing `wake_by_ref()`
            //   is reading `slot.wakers[target]`, and our `Acquire` load of `state`
            //   synchronizes-with the `Release`/`AcqRel` CAS of any prior producer
            //   that finished reading `slot.wakers[target]`.
            // - `target != cur_active` ensures neither a rewake handoff nor a new
            //   producer can select `target` until we publish `WAKE_ACTIVE_MASK =
            //   target` below.
            // - The displaced `old_waker` is returned and dropped strictly outside
            //   `with_mut` so a re-entrant `Waker::drop` cannot alias `&mut`.
            let old_waker =
                unsafe { slot.wakers[target].with_mut(|opt| opt.replace(cx.waker().clone())) };

            let target_bits = (target as u16) << WAKE_ACTIVE_SHIFT;
            let mut st = s;
            loop {
                let next = (st & !WAKE_ACTIVE_MASK) | target_bits;
                match slot.state.compare_exchange_weak(
                    st,
                    next,
                    Ordering::Release,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => st = actual,
                }
            }
            drop(old_waker);
        }

        // Publish `WAKE_PARKED` (with `SeqCst` forming a full Dekker pair with
        // producer `wake()`), or immediately consume `WAKE_NOTIFIED` if a wake
        // arrived concurrently.
        let mut cur = slot.state.load(Ordering::SeqCst);
        loop {
            if (cur & WAKE_NOTIFIED) != 0 {
                match slot.state.compare_exchange_weak(
                    cur,
                    cur & !WAKE_NOTIFIED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        waker_fence(Ordering::SeqCst);
                        return Poll::Ready(());
                    }
                    Err(actual) => {
                        cur = actual;
                        continue;
                    }
                }
            }
            debug_assert_eq!(
                cur & WAKE_PARKED,
                0,
                "SingleConsumerWaker requires strictly one consumer"
            );
            match slot.state.compare_exchange_weak(
                cur,
                cur | WAKE_PARKED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.registered = true;
                    return Poll::Pending;
                }
                Err(actual) => {
                    cur = actual;
                    continue;
                }
            }
        }
    }
}

impl Drop for SingleNotified<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.registered {
            let prev = self
                .slot
                .state
                .fetch_and(!(WAKE_PARKED | WAKE_RECOVERY_IN_FLIGHT), Ordering::AcqRel);
            if (prev & WAKE_PARKED) == 0 {
                // A producer already consumed our `WAKE_PARKED` bit before we
                // were dropped (e.g. cancelled inside `select!` or 3-way poll);
                // preserve the permit so no wakeup is ever lost.
                self.slot.state.fetch_or(WAKE_NOTIFIED, Ordering::Release);
            }
        }
    }
}

const STATE_ACTIVE: u8 = 0;
const STATE_IDLE: u8 = 1;
const STATE_CLOSED: u8 = 2;

/// Maximum bounded capacity for which [`MailboxPolicy::StrictFifo`]
/// automatically selects [`BoundedMpmcRing`]; larger capacities use chunked
/// [`ConcurrentQueue`] to avoid excessive upfront allocation.
pub(crate) const AUTO_BOUNDED_RING_MAX_CAPACITY: usize = 4_096;

/// Maximum upfront heap preallocation (in bytes) permitted when
/// [`MailboxPolicy::StrictFifo`] automatically upgrades a bounded mailbox to
/// [`BoundedMpmcRing`].
pub(crate) const AUTO_BOUNDED_RING_MAX_BYTES: usize = 512 * 1024;

#[inline]
const fn should_auto_upgrade_bounded_ring<T>(cap: usize) -> bool {
    if cap > AUTO_BOUNDED_RING_MAX_CAPACITY {
        return false;
    }
    let min_ring = if cap < 16 { 16 } else { cap };
    let Some(slots) = min_ring.checked_next_power_of_two() else {
        return false;
    };
    match slots.checked_mul(BoundedMpmcRing::<T>::slot_size()) {
        Some(bytes) => bytes <= AUTO_BOUNDED_RING_MAX_BYTES,
        None => false,
    }
}

/// Concrete static backend variant selected inside [`PriorityQueueBackend`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[allow(dead_code)]
pub(crate) enum QueueBackendKind {
    UnboundedStrict,
    BoundedRing,
    UnorderedSharded,
}

/// Outcome of a successful synchronous enqueue into [`PriorityQueueBackend`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PushOutcome {
    /// Item enqueued while the consumer was already active or had pending work.
    Enqueued,
    /// Item transitioned the queue from `Idle` to `Active`; caller must wake
    /// the consumer's `WakeSlot`.
    WokeIdle,
}

/// Result of attempting to transition the consumer to `Idle` before parking.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum IdleTransition {
    /// Queue is empty and marked `Idle`; consumer may safely park on `WakeSlot`.
    Parked,
    /// New items were observed during the Dekker double-check; consumer must keep draining.
    HasItems,
    /// Queue has been closed; consumer must exit/drain.
    Closed,
}

/// Bounded strict-FIFO ring lane backed by [`BoundedMpmcRing<T>`] with a lazy
/// `OnceLock<Box<ConcurrentQueue<T>>>` spillover queue so system-internal
/// `Down` / `run_delayed` barriers that bypass business capacity can NEVER be
/// dropped even during massive termination storms, while preserving strict
/// global FIFO ordering across ring and spillover.
struct BoundedRingLane<T> {
    ring: BoundedMpmcRing<T>,
    overflow: OnceLock<Box<ConcurrentQueue<T>>>,
    overflow_len: AtomicUsize,
    closed: AtomicBool,
}

impl<T> BoundedRingLane<T> {
    fn new(ring_capacity: usize) -> Self {
        Self {
            ring: BoundedMpmcRing::with_capacity(ring_capacity.max(16)),
            overflow: OnceLock::new(),
            overflow_len: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn try_reserve_overflow(&self) -> bool {
        let mut cur = self.overflow_len.load(Ordering::Acquire);
        loop {
            if cur == 0 {
                return false;
            }
            match self.overflow_len.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    #[cold]
    fn push_overflow(&self, value: T, already_reserved: bool) -> Result<(), T> {
        if !already_reserved {
            self.overflow_len.fetch_add(1, Ordering::AcqRel);
        }
        let q = self
            .overflow
            .get_or_init(|| Box::new(ConcurrentQueue::unbounded()));
        // Dekker SeqCst fence pairing with `close()` (`closed.store(true, SeqCst)`
        // followed by `overflow.get()`), ensuring a racing close cannot miss `q`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.closed.load(Ordering::Acquire) {
            q.close();
            self.overflow_len.fetch_sub(1, Ordering::Release);
            return Err(value);
        }
        match q.push(value) {
            Ok(()) => Ok(()),
            Err(err) => {
                self.overflow_len.fetch_sub(1, Ordering::Release);
                Err(err.into_inner())
            }
        }
    }

    #[inline]
    fn push(&self, value: T) -> Result<(), T> {
        if self.closed.load(Ordering::Acquire) {
            return Err(value);
        }
        if self.try_reserve_overflow() {
            return self.push_overflow(value, true);
        }
        match self.ring.try_push(value) {
            Ok(()) => Ok(()),
            Err(LockfreePushError::Closed(v)) => Err(v),
            Err(LockfreePushError::Full(v)) => self.push_overflow(v, false),
        }
    }

    /// Single-consumer pop from the `BoundedRingLane` (eliminates `head` CAS).
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_single_consumer(&self) -> Option<T> {
        // SAFETY: Single-consumer invariant upheld by caller.
        if let Some(v) = unsafe { self.ring.pop_single_consumer() } {
            return Some(v);
        }
        if let Some(q) = self.overflow.get()
            && let Ok(v) = q.pop()
        {
            self.overflow_len.fetch_sub(1, Ordering::Release);
            return Some(v);
        }
        None
    }

    /// Single-consumer batched pop into `out`, amortizing `ring.head` updates
    /// across the whole batch while preserving strict ring-before-overflow FIFO.
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_batch_single_consumer(&self, out: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: Single-consumer invariant upheld by caller.
        let n = unsafe { self.ring.pop_batch_single_consumer(out) };
        if n > 0 {
            return n;
        }
        if let Some(q) = self.overflow.get() {
            let mut popped = 0usize;
            while popped < out.len() {
                match q.pop() {
                    Ok(v) => {
                        out[popped].write(v);
                        popped += 1;
                    }
                    Err(_) => break,
                }
            }
            if popped > 0 {
                self.overflow_len.fetch_sub(popped, Ordering::Release);
            }
            return popped;
        }
        0
    }

    /// Single-consumer conditional prefix pop from the ring (`PERF-05`).
    ///
    /// If the ring is empty (and any rare `Down` overflow items exist), returns `0`
    /// so the caller cleanly falls back to single-item `pop_envelope()`.
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_while_single_consumer(
        &self,
        out: &mut [MaybeUninit<T>],
        take: impl FnMut(&T) -> bool,
    ) -> usize {
        // SAFETY: Single-consumer invariant upheld by caller.
        unsafe { self.ring.pop_while_single_consumer(out, take) }
    }

    #[inline]
    fn has_items(&self) -> bool {
        !self.ring.is_empty() || self.overflow.get().is_some_and(|q| !q.is_empty())
    }

    #[inline]
    fn len(&self) -> usize {
        self.ring.len() + self.overflow.get().map_or(0, |q| q.len())
    }

    #[inline]
    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.ring.close();
        if let Some(q) = self.overflow.get() {
            q.close();
        }
    }

    fn close_and_drain_with(&self, mut on_drop: impl FnMut(T)) -> usize {
        self.closed.store(true, Ordering::SeqCst);
        let mut drained = self.ring.close_and_drain_with(&mut on_drop);
        if let Some(q) = self.overflow.get() {
            q.close();
            while let Ok(v) = q.pop() {
                self.overflow_len.fetch_sub(1, Ordering::Release);
                on_drop(v);
                drained += 1;
            }
        }
        drained
    }
}

/// Maximum ring capacity allocated for the lazy `Priority::High` lane of
/// [`MailboxPolicy::BoundedRing`]; overflow spills into its strict-FIFO
/// `OnceLock<Box<ConcurrentQueue<T>>>` without dropping any item.
const BOUNDED_RING_HIGH_MAX_CAPACITY: usize = 256;

/// Lazily initialized unbounded strict-FIFO queue (`MB-P1`) backed by
/// `OnceLock<Box<ConcurrentQueue<T>>>` + `Mutex<()>` init/close serialization.
///
/// Shrinking unused cold lanes (`UnboundedStrict::high`, `responses_high`,
/// `responses_normal`) from ~512 B inline `ConcurrentQueue` down to ~32 B cuts
/// per-actor `ActorMailbox` footprint by >1.5 KiB while keeping the hot
/// push/pop/is_empty paths 100% lock-free and race-free against `close()`.
pub(crate) struct LazyUnboundedQueue<T> {
    queue: OnceLock<Box<ConcurrentQueue<T>>>,
    init_mu: Mutex<()>,
    closed: AtomicBool,
}

impl<T> LazyUnboundedQueue<T> {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            queue: OnceLock::new(),
            init_mu: Mutex::new(()),
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        if let Some(q) = self.queue.get() {
            return q.push(value).map_err(|e| e.into_inner());
        }
        self.push_cold(value)
    }

    #[cold]
    fn push_cold(&self, value: T) -> Result<(), T> {
        let q = {
            let _guard = self
                .init_mu
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.closed.load(Ordering::Acquire) {
                return Err(value);
            }
            self.queue
                .get_or_init(|| Box::new(ConcurrentQueue::unbounded()))
        };
        q.push(value).map_err(|e| e.into_inner())
    }

    #[inline]
    pub(crate) fn pop(&self) -> Option<T> {
        self.queue.get()?.pop().ok()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.queue.get().is_none_or(|q| q.is_empty())
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.queue.get().map_or(0, |q| q.len())
    }

    #[inline]
    pub(crate) fn close(&self) {
        let _guard = self
            .init_mu
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.closed.store(true, Ordering::SeqCst);
        if let Some(q) = self.queue.get() {
            q.close();
        }
    }

    pub(crate) fn close_and_drain_with(&self, mut on_item: impl FnMut(T)) -> usize {
        self.close();
        let mut count = 0;
        if let Some(q) = self.queue.get() {
            while let Ok(v) = q.pop() {
                on_item(v);
                count += 1;
            }
        }
        count
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn is_allocated(&self) -> bool {
        self.queue.get().is_some()
    }
}

/// Static dispatch storage pair for `High` + `Normal` queues.
///
/// `UnboundedStrict` keeps `normal` inline (single merged heap allocation inside
/// `ActorControlBlock<P, A>`) while lazily initializing its rarely used `high`
/// lane via [`LazyUnboundedQueue`] (`MB-P1`, matching `BoundedRing`'s lazy
/// `high` lane and cutting `PriorityQueueBackend` inline size nearly in half).
#[allow(clippy::large_enum_variant)]
enum QueuePair<T> {
    UnboundedStrict {
        high: LazyUnboundedQueue<T>,
        normal: ConcurrentQueue<T>,
    },
    BoundedRing {
        high: OnceLock<Box<BoundedRingLane<T>>>,
        high_init_mu: Mutex<()>,
        high_cap: usize,
        normal: BoundedRingLane<T>,
        closed: AtomicBool,
    },
    UnorderedSharded {
        high: ShardedMpsc<T>,
        normal: ShardedMpsc<T>,
    },
}

impl<T> QueuePair<T> {
    #[inline]
    fn push_normal(&self, value: T) -> Result<(), T> {
        match self {
            Self::UnboundedStrict { normal, .. } => normal.push(value).map_err(|e| e.into_inner()),
            Self::BoundedRing { normal, .. } => normal.push(value),
            Self::UnorderedSharded { normal, .. } => normal.push(value).map_err(|e| e.into_inner()),
        }
    }

    #[inline]
    fn push_high(&self, value: T) -> Result<(), T> {
        match self {
            Self::UnboundedStrict { high, .. } => high.push(value),
            Self::BoundedRing {
                high,
                high_init_mu,
                high_cap,
                closed,
                ..
            } => {
                if let Some(lane) = high.get() {
                    return lane.push(value);
                }
                Self::push_bounded_ring_high_cold(high, high_init_mu, *high_cap, closed, value)
            }
            Self::UnorderedSharded { high, .. } => high.push(value).map_err(|e| e.into_inner()),
        }
    }

    #[cold]
    fn push_bounded_ring_high_cold(
        high: &OnceLock<Box<BoundedRingLane<T>>>,
        high_init_mu: &Mutex<()>,
        high_cap: usize,
        closed: &AtomicBool,
        value: T,
    ) -> Result<(), T> {
        let lane = {
            let _guard = high_init_mu
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if closed.load(Ordering::Acquire) {
                return Err(value);
            }
            high.get_or_init(|| Box::new(BoundedRingLane::new(high_cap)))
        };
        lane.push(value)
    }

    /// Single-consumer pop from the `High` lane only.
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_high_single_consumer(&self) -> Option<T> {
        match self {
            Self::UnboundedStrict { high, .. } => high.pop(),
            Self::BoundedRing { high, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion on `PriorityQueueBackend`.
                high.get().and_then(|h| unsafe { h.pop_single_consumer() })
            }
            Self::UnorderedSharded { high, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion on `PriorityQueueBackend`.
                unsafe { high.pop_unchecked() }
            }
        }
    }

    /// Single-consumer pop from the `Normal` lane only.
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_normal_single_consumer(&self) -> Option<T> {
        match self {
            Self::UnboundedStrict { normal, .. } => normal.pop().ok(),
            Self::BoundedRing { normal, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion on `PriorityQueueBackend`.
                unsafe { normal.pop_single_consumer() }
            }
            Self::UnorderedSharded { normal, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion on `PriorityQueueBackend`.
                unsafe { normal.pop_unchecked() }
            }
        }
    }

    /// Returns `true` when this backend amortizes atomic consumer updates via
    /// batched `Normal`-lane popping (`BoundedRing` and `UnorderedSharded`).
    #[inline]
    const fn supports_batch_pop(&self) -> bool {
        matches!(
            self,
            Self::BoundedRing { .. } | Self::UnorderedSharded { .. }
        )
    }

    /// Single-consumer batched pop from the `Normal` lane into `out`.
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_normal_batch_single_consumer(&self, out: &mut [MaybeUninit<T>]) -> usize {
        match self {
            Self::UnboundedStrict { normal, .. } => {
                let mut popped = 0usize;
                while popped < out.len() {
                    match normal.pop() {
                        Ok(v) => {
                            out[popped].write(v);
                            popped += 1;
                        }
                        Err(_) => break,
                    }
                }
                popped
            }
            Self::BoundedRing { normal, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion.
                unsafe { normal.pop_batch_single_consumer(out) }
            }
            Self::UnorderedSharded { normal, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion.
                unsafe { normal.pop_batch_unchecked_into(out) }
            }
        }
    }

    /// Single-consumer conditional prefix pop from the `Normal` lane (`PERF-05`).
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    #[inline]
    unsafe fn pop_normal_while_single_consumer(
        &self,
        out: &mut [MaybeUninit<T>],
        take: impl FnMut(&T) -> bool,
    ) -> usize {
        match self {
            Self::UnboundedStrict { .. } => 0,
            Self::BoundedRing { normal, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion.
                unsafe { normal.pop_while_single_consumer(out, take) }
            }
            Self::UnorderedSharded { normal, .. } => {
                // SAFETY: Caller upholds single-consumer exclusion.
                unsafe { normal.pop_batch_while_unchecked_into(out, take) }
            }
        }
    }

    #[inline]
    fn has_high_items(&self) -> bool {
        match self {
            Self::UnboundedStrict { high, .. } => !high.is_empty(),
            Self::BoundedRing { high, .. } => high.get().is_some_and(|h| h.has_items()),
            Self::UnorderedSharded { high, .. } => high.has_items(),
        }
    }

    #[inline]
    fn has_normal_items(&self) -> bool {
        match self {
            Self::UnboundedStrict { normal, .. } => !normal.is_empty(),
            Self::BoundedRing { normal, .. } => normal.has_items(),
            Self::UnorderedSharded { normal, .. } => normal.has_items(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::UnboundedStrict { high, normal } => high.len() + normal.len(),
            Self::BoundedRing { high, normal, .. } => {
                high.get().map_or(0, |h| h.len()) + normal.len()
            }
            Self::UnorderedSharded { high, normal } => high.len_approx() + normal.len_approx(),
        }
    }

    #[inline]
    fn close(&self) {
        match self {
            Self::UnboundedStrict { high, normal } => {
                high.close();
                normal.close();
            }
            Self::BoundedRing {
                high,
                high_init_mu,
                normal,
                closed,
                ..
            } => {
                let _guard = high_init_mu
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                closed.store(true, Ordering::SeqCst);
                normal.close();
                if let Some(h) = high.get() {
                    h.close();
                }
            }
            Self::UnorderedSharded { high, normal } => {
                high.close();
                normal.close();
            }
        }
    }

    /// Closes both lanes and atomically drains every remaining `High` then
    /// `Normal` item (waiting out any pre-close producer mid-push in
    /// `BoundedMpmcRing` / `ShardedMpsc` so zero envelopes can be stranded).
    ///
    /// # Safety
    /// Caller must uphold single-consumer exclusion.
    unsafe fn close_and_drain_single_consumer(
        &self,
        mut on_item: impl FnMut(T, bool),
    ) -> (usize, usize) {
        match self {
            Self::UnboundedStrict { high, normal } => {
                normal.close();
                let hi = high.close_and_drain_with(|v| on_item(v, true));
                let mut norm = 0;
                while let Ok(v) = normal.pop() {
                    on_item(v, false);
                    norm += 1;
                }
                (hi, norm)
            }
            Self::BoundedRing {
                high,
                high_init_mu,
                normal,
                closed,
                ..
            } => {
                {
                    let _guard = high_init_mu
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    closed.store(true, Ordering::SeqCst);
                    normal.close();
                    if let Some(h) = high.get() {
                        h.close();
                    }
                }
                let hi = high
                    .get()
                    .map_or(0, |h| h.close_and_drain_with(|v| on_item(v, true)));
                let norm = normal.close_and_drain_with(|v| on_item(v, false));
                (hi, norm)
            }
            Self::UnorderedSharded { high, normal } => {
                // SAFETY: Caller upholds single-consumer exclusion.
                let hi = unsafe { high.close_and_drain_unchecked_with(|v| on_item(v, true)) };
                // SAFETY: Same single-consumer exclusion.
                let norm = unsafe { normal.close_and_drain_unchecked_with(|v| on_item(v, false)) };
                (hi, norm)
            }
        }
    }

    #[inline]
    const fn kind(&self) -> QueueBackendKind {
        match self {
            Self::UnboundedStrict { .. } => QueueBackendKind::UnboundedStrict,
            Self::BoundedRing { .. } => QueueBackendKind::BoundedRing,
            Self::UnorderedSharded { .. } => QueueBackendKind::UnorderedSharded,
        }
    }
}

/// Fixed-capacity stack-allocated batch buffer (`0` heap allocation) with
/// unwind-safe drop semantics. Encapsulates `[MaybeUninit<T>; N]` inside the
/// audited `queue_backend.rs` module so callers such as `actor::cell` remain
/// 100% safe Rust.
pub(crate) struct StackBatch<T, const N: usize> {
    slots: [MaybeUninit<T>; N],
    head: usize,
    len: usize,
}

impl<T, const N: usize> StackBatch<T, N> {
    /// Creates an empty stack-allocated batch buffer without initializing slots.
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            slots: [const { MaybeUninit::uninit() }; N],
            head: 0,
            len: 0,
        }
    }

    /// Returns `true` if no buffered items remain.
    #[inline]
    pub(crate) const fn is_empty(&self) -> bool {
        self.head == self.len
    }

    /// Pops the oldest buffered item in FIFO order.
    #[inline]
    pub(crate) fn pop_front(&mut self) -> Option<T> {
        if self.head < self.len {
            let idx = self.head;
            self.head += 1;
            if self.head == self.len {
                self.head = 0;
                self.len = 0;
            }
            // SAFETY: `idx` was strictly in `head..len`, initialized by
            // `fill_normal_batch`, and advancing `head` prevents re-reading.
            Some(unsafe { self.slots[idx].assume_init_read() })
        } else {
            None
        }
    }

    /// Pops the newest buffered item (LIFO), enabling zero-`Vec` reverse
    /// prepending onto `VecDeque::push_front` (`R4-PERF-04`).
    #[inline]
    pub(crate) fn pop_back(&mut self) -> Option<T> {
        if self.head < self.len {
            self.len -= 1;
            let idx = self.len;
            if self.head == self.len {
                self.head = 0;
                self.len = 0;
            }
            // SAFETY: `idx` was strictly in `head..old_len`, initialized by batch
            // fill, and decrementing `len` prevents double-reading or double-drop.
            Some(unsafe { self.slots[idx].assume_init_read() })
        } else {
            None
        }
    }

    /// Drains all remaining buffered items in FIFO order through `on_drop`.
    #[allow(dead_code)]
    pub(crate) fn drain_remaining(&mut self, mut on_drop: impl FnMut(T)) {
        while let Some(item) = self.pop_front() {
            on_drop(item);
        }
    }
}

impl<T, const N: usize> Drop for StackBatch<T, N> {
    #[inline]
    fn drop(&mut self) {
        while self.head < self.len {
            let idx = self.head;
            self.head += 1;
            // SAFETY: `self.slots[idx]` holds an initialized `T` owned by `self`.
            unsafe {
                self.slots[idx].assume_init_drop();
            }
        }
    }
}

#[repr(align(64))]
struct QueueLenPadded(AtomicUsize);

/// Lock-free two-level strict-priority (`High` > `Normal`) MPSC queue with
/// static enum dispatch across [`ConcurrentQueue`], [`BoundedMpmcRing`], and
/// [`ShardedMpsc`].
///
/// Supports optional bounded capacity with zero-blocking immediate
/// `SendError::MailboxFull` rejection, fast-path `high_pending` elision for
/// `Priority::Normal`-only workloads, and Dekker-fenced `Idle <-> Active`
/// wakeup transitions.
pub(crate) struct PriorityQueueBackend<T> {
    queues: QueuePair<T>,
    capacity: Option<usize>,
    /// Cache-line-isolated bounded occupancy counter preventing false sharing
    /// between producer CAS increments and consumer `high_pending`/`state`/`space`.
    queued_len: QueueLenPadded,
    /// Exact upper bound on items currently queued or in-flight in the `High`
    /// lane (`>= actual_high_items` always). Keeps the common `Normal`-only
    /// pop/check path to a single shared L1 load instead of polling empty `High`
    /// queues across backends.
    high_pending: AtomicUsize,
    state: AtomicU8,
    /// Lazy zero-allocation-when-idle backpressure waiter slot (zero extra
    /// atomic writes or heap allocations while `waiters == 0`).
    space: SpaceWaiterSlot,
}

impl<T> PriorityQueueBackend<T> {
    /// Creates a new two-level priority queue with default [`MailboxPolicy::StrictFifo`]
    /// and optional bounded `capacity`.
    pub(crate) fn new(capacity: Option<usize>) -> Self {
        Self::with_policy(capacity, MailboxPolicy::StrictFifo)
    }

    /// Creates a new two-level priority queue using `policy` and optional bounded `capacity`.
    pub(crate) fn with_policy(capacity: Option<usize>, policy: MailboxPolicy) -> Self {
        let effective_capacity = match policy {
            MailboxPolicy::BoundedRing(ring_cap) => capacity.or(Some(ring_cap)),
            MailboxPolicy::StrictFifo | MailboxPolicy::UnorderedSharded => capacity,
        };

        let queues = match policy {
            MailboxPolicy::UnorderedSharded => QueuePair::UnorderedSharded {
                high: ShardedMpsc::new(),
                normal: ShardedMpsc::new(),
            },
            MailboxPolicy::BoundedRing(ring_cap) => {
                let cap = effective_capacity.unwrap_or(ring_cap).max(1);
                QueuePair::BoundedRing {
                    high: OnceLock::new(),
                    high_init_mu: Mutex::new(()),
                    high_cap: cap.clamp(16, BOUNDED_RING_HIGH_MAX_CAPACITY),
                    normal: BoundedRingLane::new(cap),
                    closed: AtomicBool::new(false),
                }
            }
            MailboxPolicy::StrictFifo => match effective_capacity {
                Some(cap) if should_auto_upgrade_bounded_ring::<T>(cap) => {
                    let cap = cap.max(1);
                    QueuePair::BoundedRing {
                        high: OnceLock::new(),
                        high_init_mu: Mutex::new(()),
                        high_cap: cap.clamp(16, BOUNDED_RING_HIGH_MAX_CAPACITY),
                        normal: BoundedRingLane::new(cap),
                        closed: AtomicBool::new(false),
                    }
                }
                _ => QueuePair::UnboundedStrict {
                    high: LazyUnboundedQueue::new(),
                    normal: ConcurrentQueue::unbounded(),
                },
            },
        };

        Self {
            queues,
            capacity: effective_capacity,
            queued_len: QueueLenPadded(AtomicUsize::new(0)),
            high_pending: AtomicUsize::new(0),
            state: AtomicU8::new(STATE_ACTIVE),
            space: SpaceWaiterSlot::new(),
        }
    }

    /// Returns the bounded backpressure waiter slot.
    #[inline]
    pub(crate) fn space_waiter_slot(&self) -> &SpaceWaiterSlot {
        &self.space
    }

    /// Wakes all producers parked on bounded backpressure (called on close/shutdown).
    #[inline]
    pub(crate) fn wake_space_waiters_closed(&self) {
        self.space.notify_closed();
    }

    #[inline]
    fn push_inner(&self, value: T, priority: Priority) -> Result<(), T> {
        match priority {
            Priority::Normal => self.queues.push_normal(value),
            Priority::High => {
                self.high_pending.fetch_add(1, Ordering::Relaxed);
                match self.queues.push_high(value) {
                    Ok(()) => Ok(()),
                    Err(v) => {
                        self.high_pending.fetch_sub(1, Ordering::Relaxed);
                        Err(v)
                    }
                }
            }
        }
    }

    /// Returns the concrete statically-dispatched backend kind backing this mailbox.
    #[inline]
    #[allow(dead_code)]
    pub(crate) const fn backend_kind(&self) -> QueueBackendKind {
        self.queues.kind()
    }

    /// Fast enqueue used by [`crate::runtime::control_block::LocalStrongRef`],
    /// where `ControlBlockHeader::mark_active()` owns the single `SeqCst`
    /// Dekker fence and wakeup protocol (avoiding double `SeqCst` barriers).
    #[inline]
    pub(crate) fn push_for_control_block(
        &self,
        value: T,
        priority: Priority,
    ) -> Result<(), (SendError, T)> {
        if let Some(cap) = self.capacity {
            if self.state.load(Ordering::Acquire) == STATE_CLOSED {
                return Err((SendError::ActorStopped, value));
            }
            let mut cur = self.queued_len.0.load(Ordering::Relaxed);
            loop {
                if cur >= cap {
                    return Err((SendError::MailboxFull, value));
                }
                match self.queued_len.0.compare_exchange_weak(
                    cur,
                    cur + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }

        if let Err(v) = self.push_inner(value, priority) {
            if self.capacity.is_some() {
                self.queued_len.0.fetch_sub(1, Ordering::Relaxed);
            }
            return Err((SendError::ActorStopped, v));
        }
        Ok(())
    }

    /// System-internal enqueue (ordered `Down` barriers and `run_delayed`
    /// actions) that preserves exact FIFO ordering within `High`/`Normal`
    /// while **bypassing** bounded business `capacity` and without consuming
    /// business `queued_len` slots (SPEC §4.1).
    #[inline]
    pub(crate) fn push_system_for_control_block(
        &self,
        value: T,
        priority: Priority,
    ) -> Result<(), (SendError, T)> {
        if self.state.load(Ordering::Acquire) == STATE_CLOSED {
            return Err((SendError::ActorStopped, value));
        }

        if let Err(v) = self.push_inner(value, priority) {
            return Err((SendError::ActorStopped, v));
        }
        Ok(())
    }

    /// Synchronously enqueues `value` at `priority`.
    ///
    /// Never blocks or awaits. Returns `Err((SendError::MailboxFull, value))`
    /// if bounded capacity is full, or `Err((SendError::ActorStopped, value))`
    /// if the queue has been closed.
    #[inline]
    pub(crate) fn push(&self, value: T, priority: Priority) -> Result<PushOutcome, (SendError, T)> {
        if self.state.load(Ordering::Acquire) == STATE_CLOSED {
            return Err((SendError::ActorStopped, value));
        }

        // Reserve bounded capacity slot before pushing.
        if let Some(cap) = self.capacity {
            let mut cur = self.queued_len.0.load(Ordering::Relaxed);
            loop {
                if cur >= cap {
                    return Err((SendError::MailboxFull, value));
                }
                match self.queued_len.0.compare_exchange_weak(
                    cur,
                    cur + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }

        if let Err(v) = self.push_inner(value, priority) {
            if self.capacity.is_some() {
                self.queued_len.0.fetch_sub(1, Ordering::Relaxed);
            }
            return Err((SendError::ActorStopped, v));
        }

        // Formal Dekker SeqCst fence between non-SeqCst queue push and reading
        // `self.state`, pairing with `try_mark_idle()`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.state.load(Ordering::Acquire) == STATE_IDLE
            && self
                .state
                .compare_exchange(
                    STATE_IDLE,
                    STATE_ACTIVE,
                    Ordering::SeqCst,
                    Ordering::Relaxed,
                )
                .is_ok()
        {
            return Ok(PushOutcome::WokeIdle);
        }

        Ok(PushOutcome::Enqueued)
    }

    /// Returns `true` if the underlying queue backend benefits from batched
    /// `Normal`-lane popping (`BoundedRing` / `UnorderedSharded`).
    #[inline]
    pub(crate) const fn supports_batch_pop(&self) -> bool {
        self.queues.supports_batch_pop()
    }

    #[inline]
    pub(crate) const fn is_bounded(&self) -> bool {
        self.capacity.is_some()
    }

    /// Fast single-load check indicating whether any `High` priority item may
    /// currently be queued or in-flight.
    #[inline]
    pub(crate) fn has_high_pending(&self) -> bool {
        self.high_pending.load(Ordering::Acquire) != 0
    }

    /// Pops one item exclusively from the `High` lane (never falls through to
    /// `Normal`), preserving FIFO order with any caller-buffered `Normal` batch.
    #[inline]
    pub(crate) fn pop_high_counted(
        &self,
        counts_toward_capacity: impl FnOnce(&T) -> bool,
    ) -> Option<T> {
        if self.high_pending.load(Ordering::Acquire) == 0 {
            return None;
        }
        // SAFETY: `PriorityQueueBackend` is strictly single-consumer on the pop side.
        let item = unsafe { self.queues.pop_high_single_consumer() }?;
        self.high_pending.fetch_sub(1, Ordering::Relaxed);
        if self.capacity.is_some() && counts_toward_capacity(&item) {
            self.queued_len.0.fetch_sub(1, Ordering::SeqCst);
            self.space.notify_released(1);
        }
        Some(item)
    }

    /// Refills an empty [`StackBatch`] with up to `max.min(N)` items from the
    /// `Normal` lane when `High` is empty, amortizing consumer head updates and
    /// bounded `queued_len` decrements to a single atomic operation per batch.
    #[inline]
    pub(crate) fn fill_normal_batch<const N: usize>(
        &self,
        batch: &mut StackBatch<T, N>,
        max: usize,
        mut counts_toward_capacity: impl FnMut(&T) -> bool,
    ) -> usize {
        debug_assert!(
            batch.is_empty(),
            "fill_normal_batch requires an empty batch"
        );
        let cap = max.min(N);
        if cap == 0 || self.high_pending.load(Ordering::Acquire) != 0 {
            return 0;
        }
        // SAFETY: `PriorityQueueBackend` is strictly single-consumer on the pop side.
        let n = unsafe {
            self.queues
                .pop_normal_batch_single_consumer(&mut batch.slots[..cap])
        };
        if n == 0 {
            return 0;
        }
        batch.head = 0;
        batch.len = n;
        if self.capacity.is_some() {
            let mut counted = 0usize;
            for slot in &batch.slots[..n] {
                // SAFETY: `pop_normal_batch_single_consumer` initialized `slots[..n]`.
                if counts_toward_capacity(unsafe { slot.assume_init_ref() }) {
                    counted += 1;
                }
            }
            if counted > 0 {
                self.queued_len.0.fetch_sub(counted, Ordering::SeqCst);
                self.space.notify_released(counted);
            }
        }
        n
    }

    /// Refills an empty [`StackBatch`] with up to `max.min(N)` `Normal`-lane items
    /// **without** releasing bounded `queued_len` capacity yet (`R4-BUG-06`).
    ///
    /// Call [`Self::release_bounded_slots`] right before each item's handler runs
    /// so bounded `AllSync` mailboxes keep amortized consumer-head updates while
    /// never over-admitting beyond `capacity`.
    #[inline]
    pub(crate) fn fill_normal_batch_deferred<const N: usize>(
        &self,
        batch: &mut StackBatch<T, N>,
        max: usize,
    ) -> usize {
        debug_assert!(
            batch.is_empty(),
            "fill_normal_batch_deferred requires an empty batch"
        );
        let cap = max.min(N);
        if cap == 0 || self.high_pending.load(Ordering::Acquire) != 0 {
            return 0;
        }
        // SAFETY: `PriorityQueueBackend` is strictly single-consumer on the pop side.
        let n = unsafe {
            self.queues
                .pop_normal_batch_single_consumer(&mut batch.slots[..cap])
        };
        if n == 0 {
            return 0;
        }
        batch.head = 0;
        batch.len = n;
        n
    }

    /// Refills an empty [`StackBatch`] with a contiguous prefix of `Normal`-lane
    /// items satisfying `take(&item)` **without** releasing bounded `queued_len`
    /// capacity yet (`PERF-05`).
    ///
    /// Call [`Self::release_bounded_slots`] as items are actually consumed so an
    /// asynchronous preemption or `.await` boundary never over-admits messages
    /// beyond `capacity`.
    #[inline]
    pub(crate) fn fill_normal_batch_while_deferred<const N: usize>(
        &self,
        batch: &mut StackBatch<T, N>,
        max: usize,
        take: impl FnMut(&T) -> bool,
    ) -> usize {
        debug_assert!(
            batch.is_empty(),
            "fill_normal_batch_while_deferred requires an empty batch"
        );
        let cap = max.min(N);
        if cap == 0 || self.high_pending.load(Ordering::Acquire) != 0 {
            return 0;
        }
        // SAFETY: `PriorityQueueBackend` is strictly single-consumer on the pop side.
        let n = unsafe {
            self.queues
                .pop_normal_while_single_consumer(&mut batch.slots[..cap], take)
        };
        if n == 0 {
            return 0;
        }
        batch.head = 0;
        batch.len = n;
        n
    }

    /// Releases `freed_counted` previously-deferred bounded capacity slots and
    /// notifies waiting producers in a single amortized batch (`PERF-05`).
    #[inline]
    pub(crate) fn release_bounded_slots(&self, freed_counted: usize) {
        if self.capacity.is_some() && freed_counted > 0 {
            self.queued_len.0.fetch_sub(freed_counted, Ordering::SeqCst);
            self.space.notify_released(freed_counted);
        }
    }

    /// Pops the next item obeying strict `High` before `Normal` priority,
    /// decrementing bounded `queued_len` only when `counts_toward_capacity` returns `true`.
    #[inline]
    pub(crate) fn pop_counted(&self, counts_toward_capacity: impl FnOnce(&T) -> bool) -> Option<T> {
        let item = if self.high_pending.load(Ordering::Acquire) != 0 {
            // SAFETY: `PriorityQueueBackend` is strictly single-consumer on the pop side
            // (invoked exclusively by the owning actor task/thread).
            if let Some(hi) = unsafe { self.queues.pop_high_single_consumer() } {
                self.high_pending.fetch_sub(1, Ordering::Relaxed);
                hi
            } else {
                // SAFETY: Same single-consumer exclusion as above.
                unsafe { self.queues.pop_normal_single_consumer() }?
            }
        } else {
            // SAFETY: Same single-consumer exclusion as above.
            unsafe { self.queues.pop_normal_single_consumer() }?
        };
        if self.capacity.is_some() && counts_toward_capacity(&item) {
            self.queued_len.0.fetch_sub(1, Ordering::SeqCst);
            self.space.notify_released(1);
        }
        Some(item)
    }

    /// Pops the next item obeying strict `High` before `Normal` priority.
    #[inline]
    pub(crate) fn pop(&self) -> Option<T> {
        self.pop_counted(|_| true)
    }

    /// Returns `true` if either the `High` or `Normal` queue contains at least one item.
    #[inline]
    pub(crate) fn has_items(&self) -> bool {
        (self.high_pending.load(Ordering::Acquire) != 0 && self.queues.has_high_items())
            || self.queues.has_normal_items()
    }

    /// Returns the approximate number of queued items across `High` and `Normal`.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.queues.len()
    }

    /// Returns `true` if this queue has been closed.
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_CLOSED
    }

    /// Returns `true` if this queue is currently marked `Idle`.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn is_idle(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_IDLE
    }

    /// Transitions `Active -> Idle` with a Dekker `SeqCst` double-check over
    /// both queues (and an optional extra emptiness predicate for Control/Response
    /// channels).
    #[inline]
    pub(crate) fn try_mark_idle(&self, extra_empty: impl FnOnce() -> bool) -> IdleTransition {
        if self.has_items() || !extra_empty() {
            return IdleTransition::HasItems;
        }

        match self.state.compare_exchange(
            STATE_ACTIVE,
            STATE_IDLE,
            Ordering::SeqCst,
            Ordering::Acquire,
        ) {
            Ok(_) => {}
            Err(STATE_CLOSED) => return IdleTransition::Closed,
            Err(_) => {}
        }

        // Formal Dekker SeqCst fence before reading non-SeqCst queue emptiness.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.has_items() {
            let _ = self.state.compare_exchange(
                STATE_IDLE,
                STATE_ACTIVE,
                Ordering::SeqCst,
                Ordering::Relaxed,
            );
            return IdleTransition::HasItems;
        }

        if self.state.load(Ordering::Acquire) == STATE_CLOSED {
            return IdleTransition::Closed;
        }

        IdleTransition::Parked
    }

    /// Marks the queue active (used when woken by Control/Response channels).
    #[inline]
    pub(crate) fn mark_active(&self) {
        let _ = self.state.compare_exchange(
            STATE_IDLE,
            STATE_ACTIVE,
            Ordering::SeqCst,
            Ordering::Relaxed,
        );
    }

    /// Permanently closes the queue to all new business pushes (idempotent,
    /// callable from any thread, including `Unreachable` final drop).
    #[inline]
    pub(crate) fn close(&self) {
        self.state.store(STATE_CLOSED, Ordering::SeqCst);
        self.queues.close();
        self.space.notify_closed();
    }

    /// Closes the queue and drains every remaining `High` then `Normal` item
    /// through `on_drop`, decrementing bounded `queued_len` solely by the exact
    /// count of drained capacity-counted items (preventing underflow against
    /// concurrent pushers rolling back `PushError::Closed`).
    pub(crate) fn close_and_drain_counted(
        &self,
        mut counts_toward_capacity: impl FnMut(&T) -> bool,
        mut on_drop: impl FnMut(T),
    ) -> usize {
        self.state.store(STATE_CLOSED, Ordering::SeqCst);
        let mut drained_counted = 0usize;
        // SAFETY: `close_and_drain_counted` is called exclusively by the single
        // owning actor during exit or final drop. Drains `High` unconditionally
        // (immune to weak-ordering `high_pending` visibility on ARM64) and waits
        // out any pre-close producer in `BoundedMpmcRing` / `ShardedMpsc`.
        let (hi, norm) = unsafe {
            self.queues
                .close_and_drain_single_consumer(|item, is_high| {
                    if is_high {
                        self.high_pending.fetch_sub(1, Ordering::Relaxed);
                    }
                    if counts_toward_capacity(&item) {
                        drained_counted += 1;
                    }
                    on_drop(item);
                })
        };
        if self.capacity.is_some() && drained_counted > 0 {
            self.queued_len
                .0
                .fetch_sub(drained_counted, Ordering::SeqCst);
        }
        self.space.notify_closed();
        hi + norm
    }

    /// Closes the queue and drains every remaining `High` then `Normal` item
    /// through `on_drop`. Returns the total number of drained items.
    #[allow(dead_code)]
    pub(crate) fn close_and_drain(&self, on_drop: impl FnMut(T)) -> usize {
        self.close_and_drain_counted(|_| true, on_drop)
    }
}

#[cfg(all(test, not(loom)))]
mod r2_waker_tests {
    use super::*;
    use std::future::Future;
    use std::mem::ManuallyDrop;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Weak};
    use std::task::{Context, Poll, Wake, Waker};

    /// Reentrant inline `Waker` that synchronously polls `fut1` to completion
    /// (modeled by marking `fut1` consumed) and parks a fresh `SingleNotified`
    /// (`fut2`) onto the SAME `SingleConsumerWaker` inside `Wake::wake_by_ref`,
    /// leaving `WAKE_PARKED` armed when `wake_by_ref` returns (exact
    /// `R2-BUG-01` inline-executor livelock repro).
    struct ReentrantReparkWaker {
        target: Weak<SingleConsumerWaker>,
        cached_waker: std::sync::Mutex<Option<Waker>>,
        wakes: AtomicUsize,
        repark_once: AtomicBool,
        second_polled_pending: AtomicBool,
    }

    impl Wake for ReentrantReparkWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let count = self.wakes.fetch_add(1, Ordering::SeqCst) + 1;
            assert!(
                count <= 4,
                "R2-BUG-01 livelock detected: SingleConsumerWaker::wake re-entered {count} times"
            );
            if self.repark_once.swap(false, Ordering::AcqRel) {
                // Re-park with a clone of the exact same `Waker` (guaranteed
                // `will_wake == true` even under Miri where distinct generic
                // `Waker::from` call sites can produce separate vtable statics),
                // taking it out of `cached_waker` to avoid any `Arc` cycle leak.
                let w = self
                    .cached_waker
                    .lock()
                    .unwrap()
                    .take()
                    .expect("cached waker must be armed");
                let target = self.target.upgrade().expect("target alive during wake");
                let mut cx = Context::from_waker(&w);
                let mut fut2 = ManuallyDrop::new(target.notified());
                let p = Pin::new(&mut *fut2).poll(&mut cx);
                self.second_polled_pending
                    .store(matches!(p, Poll::Pending), Ordering::SeqCst);
            }
        }
    }

    #[test]
    fn r2_bug01_single_consumer_waker_inline_reentrant_repark_no_livelock() {
        let target = Arc::new(SingleConsumerWaker::new());
        let state = Arc::new(ReentrantReparkWaker {
            target: Arc::downgrade(&target),
            cached_waker: std::sync::Mutex::new(None),
            wakes: AtomicUsize::new(0),
            repark_once: AtomicBool::new(true),
            second_polled_pending: AtomicBool::new(false),
        });
        let w = Waker::from(Arc::clone(&state));
        *state.cached_waker.lock().unwrap() = Some(w.clone());
        let mut cx = Context::from_waker(&w);

        // `fut1` parks; `ManuallyDrop` mirrors a real inline executor polling
        // `fut1` to `Ready` BEFORE re-parking `fut2` inside `wake_by_ref`.
        let mut fut1 = ManuallyDrop::new(target.notified());
        assert!(matches!(Pin::new(&mut *fut1).poll(&mut cx), Poll::Pending));

        // Must return immediately without looping on `WAKE_PARKED`!
        target.wake();

        assert_eq!(state.wakes.load(Ordering::SeqCst), 1);
        assert!(state.second_polled_pending.load(Ordering::SeqCst));
        assert_eq!(
            target.state.load(Ordering::SeqCst) & !WAKE_ACTIVE_MASK,
            WAKE_PARKED,
            "WAKE_PARKED from re-parked fut2 must survive wake() exit"
        );

        // Reconstruct ownership of the parked `fut2` and verify it stays
        // `Pending` until a second producer calls `target.wake()`.
        let mut fut2 = SingleNotified {
            slot: &target,
            registered: true,
        };
        assert!(matches!(Pin::new(&mut fut2).poll(&mut cx), Poll::Pending));

        target.wake();
        assert_eq!(state.wakes.load(Ordering::SeqCst), 2);
        assert!(matches!(Pin::new(&mut fut2).poll(&mut cx), Poll::Ready(())));
        drop(fut2);
        assert_eq!(target.state.load(Ordering::SeqCst) & !WAKE_ACTIVE_MASK, 0);
    }

    struct DistinctWakerCounter(AtomicUsize);
    impl Wake for DistinctWakerCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct ReentrantDistinctWakerSwap {
        target: std::sync::Weak<SingleConsumerWaker>,
        replacement: Waker,
        swapped_once: AtomicBool,
        polled_pending: AtomicBool,
    }

    impl Wake for ReentrantDistinctWakerSwap {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            if self.swapped_once.swap(true, Ordering::AcqRel) {
                return;
            }
            let target = self.target.upgrade().expect("target alive");
            let mut cx2 = Context::from_waker(&self.replacement);
            let mut fut2 = ManuallyDrop::new(target.notified());
            let poll_res = Pin::new(&mut *fut2).poll(&mut cx2);
            self.polled_pending
                .store(matches!(poll_res, Poll::Pending), Ordering::SeqCst);
        }
    }

    #[test]
    fn glm_bug03_single_consumer_waker_inline_reentrant_distinct_waker_swap() {
        let target = Arc::new(SingleConsumerWaker::new());
        let replacement_hits = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let replacement_waker = Waker::from(Arc::clone(&replacement_hits));

        let initial_state = Arc::new(ReentrantDistinctWakerSwap {
            target: Arc::downgrade(&target),
            replacement: replacement_waker.clone(),
            swapped_once: AtomicBool::new(false),
            polled_pending: AtomicBool::new(false),
        });
        let initial_waker = Waker::from(Arc::clone(&initial_state));
        assert!(
            !initial_waker.will_wake(&replacement_waker),
            "initial and replacement wakers must have distinct identities"
        );

        let mut cx1 = Context::from_waker(&initial_waker);
        let mut fut1 = ManuallyDrop::new(target.notified());
        assert!(matches!(Pin::new(&mut *fut1).poll(&mut cx1), Poll::Pending));

        // Must NOT spin forever on `WAKE_WAKING` when `wake_by_ref()` re-enters
        // `SingleNotified::poll` on the same thread with `replacement_waker`!
        target.wake();
        assert!(initial_state.polled_pending.load(Ordering::SeqCst));
        assert_eq!(
            target.state.load(Ordering::SeqCst) & !WAKE_ACTIVE_MASK,
            WAKE_PARKED
        );

        // A second `wake()` MUST notify the newly installed `replacement_waker`!
        target.wake();
        assert_eq!(replacement_hits.0.load(Ordering::SeqCst), 1);

        let mut fut2 = SingleNotified {
            slot: &target,
            registered: true,
        };
        let mut cx2 = Context::from_waker(&replacement_waker);
        assert!(matches!(
            Pin::new(&mut fut2).poll(&mut cx2),
            Poll::Ready(())
        ));
    }

    #[test]
    fn audit_single_consumer_waker_cross_slot_nested_and_revert_and_panic_miri_safe() {
        // 1. Cross-slot nesting `A.wake() -> B.wake() -> A.poll(w_new)` MUST NOT deadlock!
        struct SlotBWaker {
            slot_a: std::sync::Weak<SingleConsumerWaker>,
            replacement_a: Waker,
            nested_done: AtomicBool,
        }
        impl Wake for SlotBWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                if self.nested_done.swap(true, Ordering::AcqRel) {
                    return;
                }
                let a = self.slot_a.upgrade().expect("slot_a alive");
                let mut cx = Context::from_waker(&self.replacement_a);
                let mut fut = ManuallyDrop::new(a.notified());
                assert!(matches!(Pin::new(&mut *fut).poll(&mut cx), Poll::Pending));
            }
        }
        struct SlotAWaker {
            slot_b: Arc<SingleConsumerWaker>,
        }
        impl Wake for SlotAWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.slot_b.wake();
            }
        }

        let slot_a = Arc::new(SingleConsumerWaker::new());
        let slot_b = Arc::new(SingleConsumerWaker::new());
        let hits_new = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let w_new = Waker::from(Arc::clone(&hits_new));

        let wb_state = Arc::new(SlotBWaker {
            slot_a: Arc::downgrade(&slot_a),
            replacement_a: w_new.clone(),
            nested_done: AtomicBool::new(false),
        });
        let wb = Waker::from(Arc::clone(&wb_state));
        let mut cxb = Context::from_waker(&wb);
        let mut fut_b = ManuallyDrop::new(slot_b.notified());
        assert!(matches!(
            Pin::new(&mut *fut_b).poll(&mut cxb),
            Poll::Pending
        ));

        let wa = Waker::from(Arc::new(SlotAWaker {
            slot_b: Arc::clone(&slot_b),
        }));
        let mut cxa = Context::from_waker(&wa);
        let mut fut_a = ManuallyDrop::new(slot_a.notified());
        assert!(matches!(
            Pin::new(&mut *fut_a).poll(&mut cxa),
            Poll::Pending
        ));

        // Previously deadlocked 100% CPU under single-slot TLS!
        slot_a.wake();
        assert!(wb_state.nested_done.load(Ordering::SeqCst));
        slot_a.wake();
        assert_eq!(hits_new.0.load(Ordering::SeqCst), 1);

        // 2. Re-entrant `w_old -> w_new -> w_old` during `w_old.wake_by_ref()` MUST keep `w_old`!
        struct RevertWaker {
            target: std::sync::Weak<SingleConsumerWaker>,
            temp_waker: Waker,
            self_waker: std::sync::Mutex<Option<Waker>>,
            calls: AtomicUsize,
        }
        impl Wake for RevertWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    let target = self.target.upgrade().unwrap();
                    let mut cx_tmp = Context::from_waker(&self.temp_waker);
                    let mut f1 = target.notified();
                    assert!(matches!(Pin::new(&mut f1).poll(&mut cx_tmp), Poll::Pending));
                    // Drop `f1` (clears WAKE_PARKED) and immediately re-park with `w_old`!
                    drop(f1);
                    let w_old = self.self_waker.lock().unwrap().clone().unwrap();
                    let mut cx_old = Context::from_waker(&w_old);
                    let mut f2 = ManuallyDrop::new(target.notified());
                    assert!(matches!(
                        Pin::new(&mut *f2).poll(&mut cx_old),
                        Poll::Pending
                    ));
                }
            }
        }
        let slot_r = Arc::new(SingleConsumerWaker::new());
        let tmp_hits = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let rev_state = Arc::new(RevertWaker {
            target: Arc::downgrade(&slot_r),
            temp_waker: Waker::from(Arc::clone(&tmp_hits)),
            self_waker: std::sync::Mutex::new(None),
            calls: AtomicUsize::new(0),
        });
        let w_old = Waker::from(Arc::clone(&rev_state));
        *rev_state.self_waker.lock().unwrap() = Some(w_old.clone());
        let mut cx_old = Context::from_waker(&w_old);
        let mut fr = ManuallyDrop::new(slot_r.notified());
        assert!(matches!(
            Pin::new(&mut *fr).poll(&mut cx_old),
            Poll::Pending
        ));
        slot_r.wake();
        slot_r.wake();
        assert_eq!(rev_state.calls.load(Ordering::SeqCst), 2);
        assert_eq!(tmp_hits.0.load(Ordering::SeqCst), 0);
        // Break the test helper's self-referential `Arc<RevertWaker>` cycle so Miri reports 0 leaks.
        *rev_state.self_waker.lock().unwrap() = None;

        // 3. Panic inside `wake_by_ref()` after re-entrant `poll(w_new)` MUST keep `w_new`!
        struct PanicAfterSwapWaker {
            target: std::sync::Weak<SingleConsumerWaker>,
            replacement: Waker,
        }
        impl Wake for PanicAfterSwapWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                let target = self.target.upgrade().unwrap();
                let mut cx = Context::from_waker(&self.replacement);
                let mut fut = ManuallyDrop::new(target.notified());
                assert!(matches!(Pin::new(&mut *fut).poll(&mut cx), Poll::Pending));
                panic!("simulated inline waker panic after swap");
            }
        }
        let slot_p = Arc::new(SingleConsumerWaker::new());
        let p_hits = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let wp_new = Waker::from(Arc::clone(&p_hits));
        let wp_old = Waker::from(Arc::new(PanicAfterSwapWaker {
            target: Arc::downgrade(&slot_p),
            replacement: wp_new,
        }));
        let mut cxp = Context::from_waker(&wp_old);
        let mut fp = ManuallyDrop::new(slot_p.notified());
        assert!(matches!(Pin::new(&mut *fp).poll(&mut cxp), Poll::Pending));
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| slot_p.wake())).is_err());
        // Next wake MUST deliver to `wp_new` (zero lost wakeup & WAKE_WAKING released)!
        slot_p.wake();
        assert_eq!(p_hits.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn g17_bug21_waking_drop_guard_hands_off_rewake_on_panic_and_restores_parked_on_double_panic() {
        // 1. Single panic in `w_old.wake_by_ref()` AFTER re-entrant `poll(w_new)` AND
        //    concurrent `wake()` (setting `WAKE_REWAKE`): `WakingDropGuard` MUST hand off
        //    the pending rewake directly to `w_new` WITHOUT needing a 3rd `wake()` call!
        struct PanicWithRewakeWaker {
            target: std::sync::Weak<SingleConsumerWaker>,
            replacement: Waker,
        }
        impl Wake for PanicWithRewakeWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                let target = self.target.upgrade().unwrap();
                let mut cx = Context::from_waker(&self.replacement);
                let mut fut = ManuallyDrop::new(target.notified());
                assert!(matches!(Pin::new(&mut *fut).poll(&mut cx), Poll::Pending));
                // Simulate concurrent producer calling `wake()` while `WAKE_WAKING` is held:
                // sets `WAKE_REWAKE` and returns immediately.
                target.wake();
                panic!("simulated inline waker panic while WAKE_REWAKE is pending");
            }
        }

        let slot = Arc::new(SingleConsumerWaker::new());
        let new_hits = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let w_new = Waker::from(Arc::clone(&new_hits));
        let w_old = Waker::from(Arc::new(PanicWithRewakeWaker {
            target: Arc::downgrade(&slot),
            replacement: w_new,
        }));
        let mut cx = Context::from_waker(&w_old);
        let mut fut = ManuallyDrop::new(slot.notified());
        assert!(matches!(Pin::new(&mut *fut).poll(&mut cx), Poll::Pending));

        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| slot.wake())).is_err());
        assert_eq!(
            new_hits.0.load(Ordering::SeqCst),
            1,
            "G17-BUG-21: WakingDropGuard must hand off WAKE_REWAKE to replacement waker with zero extra wake()"
        );

        // 2. Double panic (both `w_old` and `w_new` panic during handoff): MUST NOT abort
        //    the process, and MUST restore `WAKE_PARKED` cleanly (never setting `WAKE_NOTIFIED`
        //    while parked, and allowing subsequent `poll` / `wake` to operate normally).
        struct AlwaysPanicWaker;
        impl Wake for AlwaysPanicWaker {
            fn wake(self: Arc<Self>) {
                panic!("replacement waker also panics");
            }
            fn wake_by_ref(self: &Arc<Self>) {
                panic!("replacement waker also panics");
            }
        }
        let slot2 = Arc::new(SingleConsumerWaker::new());
        let w_bad_new = Waker::from(Arc::new(AlwaysPanicWaker));
        let w_bad_old = Waker::from(Arc::new(PanicWithRewakeWaker {
            target: Arc::downgrade(&slot2),
            replacement: w_bad_new,
        }));
        let mut cx2 = Context::from_waker(&w_bad_old);
        let mut fut2 = ManuallyDrop::new(slot2.notified());
        assert!(matches!(Pin::new(&mut *fut2).poll(&mut cx2), Poll::Pending));

        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| slot2.wake())).is_err());
        // After double panic, `WAKE_PARKED` is restored and `WAKE_WAKING` is cleared (zero
        // `WAKE_NOTIFIED` corruption), so re-polling the SAME parked future with a healthy
        // waker stays `Pending` and a subsequent `wake()` invokes `w_healthy`.
        let healthy_hits = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let w_healthy = Waker::from(Arc::clone(&healthy_hits));
        let mut cx_ok = Context::from_waker(&w_healthy);
        assert!(matches!(
            Pin::new(&mut *fut2).poll(&mut cx_ok),
            Poll::Pending
        ));
        slot2.wake();
        assert_eq!(healthy_hits.0.load(Ordering::SeqCst), 1);
        drop(ManuallyDrop::into_inner(fut2));
    }

    #[test]
    fn r09_double_waker_panic_after_second_consumer_completes_leaves_parked_clear() {
        use std::sync::Barrier;

        struct BarrierPanicWaker(Arc<Barrier>);
        impl Wake for BarrierPanicWaker {
            fn wake(self: Arc<Self>) {
                self.0.wait();
                self.0.wait();
                panic!("expected waker panic");
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.wait();
                self.0.wait();
                panic!("expected waker panic");
            }
        }

        let slot = Arc::new(SingleConsumerWaker::new());
        let a = Arc::new(Barrier::new(2));
        let b = Arc::new(Barrier::new(2));
        let w1 = Waker::from(Arc::new(BarrierPanicWaker(Arc::clone(&a))));
        let w2 = Waker::from(Arc::new(BarrierPanicWaker(Arc::clone(&b))));

        let mut cx1 = Context::from_waker(&w1);
        let mut fut1 = Box::pin(slot.notified());
        assert!(fut1.as_mut().poll(&mut cx1).is_pending());

        let t = std::thread::spawn({
            let s = Arc::clone(&slot);
            move || s.wake()
        });
        a.wait();
        // `fut1` completes while `w1` is inside `wake_by_ref`.
        assert!(fut1.as_mut().poll(&mut cx1).is_ready());
        drop(fut1);

        // Register `fut2` with `w2` and trigger `WAKE_REWAKE`.
        let mut cx2 = Context::from_waker(&w2);
        let mut fut2 = Box::pin(slot.notified());
        assert!(fut2.as_mut().poll(&mut cx2).is_pending());
        slot.wake();

        // Release `w1` -> panics -> `WakingDropGuard` hands off to `w2`.
        a.wait();
        b.wait();
        // `fut2` completes and drops BEFORE `w2` finishes panicking!
        assert!(fut2.as_mut().poll(&mut cx2).is_ready());
        drop(fut2);
        b.wait();
        assert!(t.join().is_err());

        let state = slot.state.load(Ordering::SeqCst);
        assert_eq!(
            state & WAKE_PARKED,
            0,
            "R09: completed second consumer during panic recovery must not leave ghost WAKE_PARKED (state={state:#x})"
        );
        assert_eq!(state & WAKE_RECOVERY_IN_FLIGHT, 0);

        // A third healthy future can park and be woken cleanly without tripping
        // any single-consumer debug_assert.
        let hits = Arc::new(DistinctWakerCounter(AtomicUsize::new(0)));
        let w3 = Waker::from(Arc::clone(&hits)).clone();
        let mut cx3 = Context::from_waker(&w3);
        let mut fut3 = std::pin::pin!(slot.notified());
        assert!(fut3.as_mut().poll(&mut cx3).is_pending());
        slot.wake();
        assert_eq!(hits.0.load(Ordering::SeqCst), 1);
        assert!(fut3.as_mut().poll(&mut cx3).is_ready());
    }
}
