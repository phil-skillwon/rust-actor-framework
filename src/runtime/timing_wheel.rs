//! High-concurrency 16-shard 4-level hierarchical timing wheel [`ShardedWheelClock`]
//! with XOR-aligned-prefix bucketing, per-shard cache-line-padded locks/counters,
//! exact zero-idle-tick sleep, and lock-free `Scheduled::cancel()`.
//!
//! Geometry per shard (`8 + 6 + 6 + 6 = 26 bits`, 1 ms tick resolution):
//! - Level 0: 256 slots × 1 ms        (same 256 ms epoch)
//! - Level 1:  64 slots × 256 ms      (same 16.384 s epoch)
//! - Level 2:  64 slots × 16.384 s    (same 1,048.576 s ≈ 17.5 min epoch)
//! - Level 3:  64 slots × 1,048.576 s (same 67,108.864 s ≈ 18.6 hr epoch)
//! - Overflow min-heap (`BinaryHeap`): deadlines beyond current 18.6 hr epoch
//!
//! Because every level uses XOR-aligned-prefix partitioning (`cur ^ tick`),
//! slots NEVER wrap around inside a level, occupancy bitsets give O(1)
//! exact earliest-tick lookup, and arbitrary time jumps drain cleanly without
//! stranding entries.

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::AbortHandle;

use crate::runtime::clock::{Clock, Scheduled, TimerAction, TimerSlot};

const NUM_SHARDS: usize = 16;

const L0_BITS: u32 = 8;
const L0_SLOTS: usize = 1 << L0_BITS; // 256
const L0_MASK: u64 = (L0_SLOTS as u64) - 1;

const L1_BITS: u32 = 6;
const L1_SLOTS: usize = 1 << L1_BITS; // 64
const L1_SHIFT: u32 = L0_BITS; // 8
const L1_MASK: u64 = (L1_SLOTS as u64) - 1;

const L2_BITS: u32 = 6;
const L2_SLOTS: usize = 1 << L2_BITS; // 64
const L2_SHIFT: u32 = L0_BITS + L1_BITS; // 14
const L2_MASK: u64 = (L2_SLOTS as u64) - 1;

const L3_BITS: u32 = 6;
const L3_SLOTS: usize = 1 << L3_BITS; // 64
const L3_SHIFT: u32 = L0_BITS + L1_BITS + L2_BITS; // 20
const L3_MASK: u64 = (L3_SLOTS as u64) - 1;

const OVERFLOW_SHIFT: u32 = L0_BITS + L1_BITS + L2_BITS + L3_BITS; // 26

const COMPACT_MIN_SHARD_LEN: usize = 256;
const COMPACT_BUCKET_MIN_LEN: usize = 64;

#[repr(align(64))]
struct CachePadded<T>(T);

static THREAD_SHARD_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Per-OS-thread shard affinity index (assigned once per thread; zero
    /// global atomic contention on `schedule()`).
    static LOCAL_WHEEL_SHARD: Cell<usize> = Cell::new(
        THREAD_SHARD_SEED.fetch_add(1, Ordering::Relaxed) & (NUM_SHARDS - 1),
    );
}

#[inline]
fn deadline_to_tick(epoch: Instant, deadline: Instant) -> u64 {
    match deadline.checked_duration_since(epoch) {
        None => 0,
        Some(dur) => {
            // Ceiling to 1ms guarantees `epoch + tick * 1ms >= deadline` (zero early fires).
            // Pure 32/64-bit arithmetic avoids `__udivti3` software u128 division on x86_64/ARM.
            let extra_ms = u64::from(dur.subsec_nanos().div_ceil(1_000_000));
            dur.as_secs()
                .saturating_mul(1_000)
                .saturating_add(extra_ms)
                .min(u64::MAX - 1)
        }
    }
}

#[inline]
fn now_to_tick(epoch: Instant, now: Instant) -> u64 {
    // Floor to 1ms guarantees `epoch + now_tick * 1ms <= now`.
    // Combined with ceiling `deadline_to_tick`, `entry.tick <= now_tick` strictly
    // implies `deadline <= now`.
    let dur = now.saturating_duration_since(epoch);
    dur.as_secs()
        .saturating_mul(1_000)
        .saturating_add(u64::from(dur.subsec_millis()))
        .min(u64::MAX - 1)
}

#[inline]
fn tick_to_instant(epoch: Instant, tick: u64) -> Instant {
    epoch
        .checked_add(Duration::from_millis(tick))
        .unwrap_or_else(|| epoch + Duration::from_secs(86_400 * 365 * 10))
}

struct WheelEntry {
    tick: u64,
    slot: Arc<TimerSlot>,
}

impl PartialEq for WheelEntry {
    fn eq(&self, other: &Self) -> bool {
        self.tick == other.tick
    }
}

impl Eq for WheelEntry {}

impl PartialOrd for WheelEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for WheelEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.tick.cmp(&other.tick)
    }
}

struct Bucket {
    entries: Vec<WheelEntry>,
    /// Conservative lower bound of ticks currently stored in `entries`
    /// (`u64::MAX` when empty). Enables jumping directly to exact fire ticks
    /// without waking on intermediate level boundaries.
    min_tick: u64,
}

impl Bucket {
    #[inline]
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            min_tick: u64::MAX,
        }
    }

    #[inline]
    fn push(&mut self, entry: WheelEntry) {
        if entry.tick < self.min_tick {
            self.min_tick = entry.tick;
        }
        self.entries.push(entry);
    }

    #[inline]
    fn compact_cancelled(&mut self) -> usize {
        let before = self.entries.len();
        let mut new_min = u64::MAX;
        self.entries.retain(|e| {
            if e.slot.is_cancelled() {
                e.slot.mark_removed_from_heap();
                false
            } else {
                if e.tick < new_min {
                    new_min = e.tick;
                }
                true
            }
        });
        self.min_tick = new_min;
        before - self.entries.len()
    }
}

struct ShardState {
    current_tick: u64,
    live_entries: usize,
    l0_occ: [u64; 4],
    l0: Box<[Vec<WheelEntry>; L0_SLOTS]>,
    l1_occ: u64,
    l1: Box<[Bucket; L1_SLOTS]>,
    l2_occ: u64,
    l2: Box<[Bucket; L2_SLOTS]>,
    l3_occ: u64,
    l3: Box<[Bucket; L3_SLOTS]>,
    overflow: BinaryHeap<Reverse<WheelEntry>>,
}

impl ShardState {
    #[cfg(test)]
    fn new() -> Self {
        Self::new_at(0)
    }

    fn new_at(current_tick: u64) -> Self {
        Self {
            current_tick,
            live_entries: 0,
            l0_occ: [0; 4],
            l0: vec_to_boxed_array((0..L0_SLOTS).map(|_| Vec::new()).collect()),
            l1_occ: 0,
            l1: vec_to_boxed_array((0..L1_SLOTS).map(|_| Bucket::new()).collect()),
            l2_occ: 0,
            l2: vec_to_boxed_array((0..L2_SLOTS).map(|_| Bucket::new()).collect()),
            l3_occ: 0,
            l3: vec_to_boxed_array((0..L3_SLOTS).map(|_| Bucket::new()).collect()),
            overflow: BinaryHeap::new(),
        }
    }

    #[inline]
    fn set_l0_occ(&mut self, idx: usize) {
        self.l0_occ[idx >> 6] |= 1u64 << (idx & 63);
    }

    #[inline]
    fn clear_l0_occ(&mut self, idx: usize) {
        self.l0_occ[idx >> 6] &= !(1u64 << (idx & 63));
    }

    /// Inserts `entry` into the exact XOR-aligned-prefix level relative to `self.current_tick`.
    /// Returns the level/slot hint `(level, idx)` for targeted hot-bucket compaction.
    #[inline]
    fn insert_entry(&mut self, mut entry: WheelEntry) -> (u8, usize) {
        if entry.tick < self.current_tick {
            entry.tick = self.current_tick;
        }
        let diff = self.current_tick ^ entry.tick;
        self.live_entries += 1;

        if diff < (1u64 << L1_SHIFT) {
            let idx = (entry.tick & L0_MASK) as usize;
            self.l0[idx].push(entry);
            self.set_l0_occ(idx);
            (0, idx)
        } else if diff < (1u64 << L2_SHIFT) {
            let idx = ((entry.tick >> L1_SHIFT) & L1_MASK) as usize;
            self.l1[idx].push(entry);
            self.l1_occ |= 1u64 << idx;
            (1, idx)
        } else if diff < (1u64 << L3_SHIFT) {
            let idx = ((entry.tick >> L2_SHIFT) & L2_MASK) as usize;
            self.l2[idx].push(entry);
            self.l2_occ |= 1u64 << idx;
            (2, idx)
        } else if diff < (1u64 << OVERFLOW_SHIFT) {
            let idx = ((entry.tick >> L3_SHIFT) & L3_MASK) as usize;
            self.l3[idx].push(entry);
            self.l3_occ |= 1u64 << idx;
            (3, idx)
        } else {
            self.overflow.push(Reverse(entry));
            (4, 0)
        }
    }

    /// Compacts cancelled entries when `>= 50%` of entries in this shard are cancelled
    /// and `live_entries >= COMPACT_MIN_SHARD_LEN`. Tries the hot target bucket first
    /// (O(bucket) cache-hot scan), falling back to a bitmap-guided sweep of occupied
    /// buckets only if cancelled entries remain buried elsewhere.
    fn maybe_compact(&mut self, cancelled_counter: &AtomicIsize, hint: Option<(u8, usize)>) {
        if self.live_entries < COMPACT_MIN_SHARD_LEN {
            return;
        }
        let cancelled = cancelled_counter.load(Ordering::Relaxed);
        if cancelled <= 0 || (cancelled as usize).saturating_mul(2) < self.live_entries {
            return;
        }

        // Fast path: compact the hot bucket just pushed to (handles 99% of RPC timeout churn).
        if let Some((level, idx)) = hint {
            let removed = match level {
                0 if self.l0[idx].len() >= COMPACT_BUCKET_MIN_LEN => {
                    let before = self.l0[idx].len();
                    self.l0[idx].retain(|e| {
                        if e.slot.is_cancelled() {
                            e.slot.mark_removed_from_heap();
                            false
                        } else {
                            true
                        }
                    });
                    if self.l0[idx].is_empty() {
                        self.clear_l0_occ(idx);
                    }
                    before - self.l0[idx].len()
                }
                1 if self.l1[idx].entries.len() >= COMPACT_BUCKET_MIN_LEN => {
                    let r = self.l1[idx].compact_cancelled();
                    if self.l1[idx].entries.is_empty() {
                        self.l1_occ &= !(1u64 << idx);
                    }
                    r
                }
                2 if self.l2[idx].entries.len() >= COMPACT_BUCKET_MIN_LEN => {
                    let r = self.l2[idx].compact_cancelled();
                    if self.l2[idx].entries.is_empty() {
                        self.l2_occ &= !(1u64 << idx);
                    }
                    r
                }
                3 if self.l3[idx].entries.len() >= COMPACT_BUCKET_MIN_LEN => {
                    let r = self.l3[idx].compact_cancelled();
                    if self.l3[idx].entries.is_empty() {
                        self.l3_occ &= !(1u64 << idx);
                    }
                    r
                }
                _ => 0,
            };
            self.live_entries -= removed;
            let rem_cancelled = cancelled_counter.load(Ordering::Relaxed);
            if self.live_entries < COMPACT_MIN_SHARD_LEN
                || rem_cancelled <= 0
                || (rem_cancelled as usize).saturating_mul(2) < self.live_entries
            {
                return;
            }
        }

        // Full bitmap-guided sweep (touches ONLY occupied buckets).
        let mut total_removed = 0usize;
        for word_idx in 0..4 {
            let mut mask = self.l0_occ[word_idx];
            while mask != 0 {
                let bit = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let idx = (word_idx << 6) + bit;
                let before = self.l0[idx].len();
                self.l0[idx].retain(|e| {
                    if e.slot.is_cancelled() {
                        e.slot.mark_removed_from_heap();
                        false
                    } else {
                        true
                    }
                });
                total_removed += before - self.l0[idx].len();
                if self.l0[idx].is_empty() {
                    self.clear_l0_occ(idx);
                }
            }
        }
        total_removed += compact_level(&mut self.l1_occ, &mut self.l1);
        total_removed += compact_level(&mut self.l2_occ, &mut self.l2);
        total_removed += compact_level(&mut self.l3_occ, &mut self.l3);

        if !self.overflow.is_empty() {
            let before = self.overflow.len();
            self.overflow.retain(|Reverse(e)| {
                if e.slot.is_cancelled() {
                    e.slot.mark_removed_from_heap();
                    false
                } else {
                    true
                }
            });
            total_removed += before - self.overflow.len();
        }

        self.live_entries -= total_removed;
    }

    /// Computes the earliest upcoming expiration tick in this shard in O(1)
    /// using level occupancy bitsets (returns `u64::MAX` if completely empty).
    #[inline]
    fn next_expiration_tick(&mut self) -> u64 {
        if self.live_entries == 0 {
            return u64::MAX;
        }
        // Level 0: lowest occupied bit gives exact tick in current 256ms epoch.
        for (w, &mask) in self.l0_occ.iter().enumerate() {
            if mask != 0 {
                let idx = (w << 6) + (mask.trailing_zeros() as usize);
                return (self.current_tick & !L0_MASK) | (idx as u64);
            }
        }
        // Level 1..3: lowest occupied bit gives exact earliest bucket (no wrap-around!).
        if self.l1_occ != 0 {
            let idx = self.l1_occ.trailing_zeros() as usize;
            return self.l1[idx].min_tick;
        }
        if self.l2_occ != 0 {
            let idx = self.l2_occ.trailing_zeros() as usize;
            return self.l2[idx].min_tick;
        }
        if self.l3_occ != 0 {
            let idx = self.l3_occ.trailing_zeros() as usize;
            return self.l3[idx].min_tick;
        }
        while let Some(Reverse(top)) = self.overflow.peek() {
            if top.slot.is_cancelled() {
                if let Some(Reverse(popped)) = self.overflow.pop() {
                    popped.slot.mark_removed_from_heap();
                    self.live_entries -= 1;
                }
            } else {
                return top.tick;
            }
        }
        u64::MAX
    }

    /// Advances `self.current_tick` to `target_now` (`>= self.current_tick`),
    /// collecting all due [`TimerSlot`]s into `due_slots` (so `take_if_active()`
    /// and any cancelled `TimerAction::drop` execute strictly outside the shard
    /// mutex, `RT-B6`), cascading higher buckets whose epoch boundary was crossed,
    /// and returning this shard's next expiration tick (`u64::MAX` if empty).
    fn advance_to(
        &mut self,
        target_now: u64,
        due_slots: &mut Vec<Arc<TimerSlot>>,
        reinsert_buf: &mut Vec<WheelEntry>,
        cancelled_counter: &AtomicIsize,
    ) -> u64 {
        if target_now < self.current_tick {
            return self.next_expiration_tick();
        }
        if self.live_entries == 0 {
            self.current_tick = target_now;
            return u64::MAX;
        }

        let old_tick = self.current_tick;
        let crossed_l0 = (target_now >> L1_SHIFT) > (old_tick >> L1_SHIFT);
        let crossed_l1 = (target_now >> L2_SHIFT) > (old_tick >> L2_SHIFT);
        let crossed_l2 = (target_now >> L3_SHIFT) > (old_tick >> L3_SHIFT);
        let crossed_l3 = (target_now >> OVERFLOW_SHIFT) > (old_tick >> OVERFLOW_SHIFT);

        // 1. Drain due Level 0 slots in the old 256ms epoch.
        let l0_end = if crossed_l0 {
            L0_SLOTS - 1
        } else {
            (target_now & L0_MASK) as usize
        };
        for word_idx in 0..4 {
            let base = word_idx << 6;
            if base > l0_end {
                break;
            }
            let max_bit = (l0_end - base).min(63);
            let range_mask = if max_bit == 63 {
                u64::MAX
            } else {
                (1u64 << (max_bit + 1)) - 1
            };
            let mut mask = self.l0_occ[word_idx] & range_mask;
            while mask != 0 {
                let bit = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let idx = base + bit;
                self.clear_l0_occ(idx);
                let bucket = &mut self.l0[idx];
                self.live_entries -= bucket.len();
                for entry in bucket.drain(..) {
                    if entry.slot.is_cancelled() {
                        entry.slot.mark_removed_from_heap();
                    } else {
                        due_slots.push(entry.slot);
                    }
                }
            }
        }

        if crossed_l0 {
            reinsert_buf.clear();

            // 2. Drain crossed Level 1 slots.
            let l1_range_mask = if crossed_l1 {
                u64::MAX
            } else {
                let end_idx = ((target_now >> L1_SHIFT) & L1_MASK) as u32;
                if end_idx == 63 {
                    u64::MAX
                } else {
                    (1u64 << (end_idx + 1)) - 1
                }
            };
            drain_level_into(
                &mut self.l1_occ,
                &mut self.l1,
                l1_range_mask,
                &mut self.live_entries,
                reinsert_buf,
            );

            // 3. Drain crossed Level 2 slots.
            if crossed_l1 {
                let l2_range_mask = if crossed_l2 {
                    u64::MAX
                } else {
                    let end_idx = ((target_now >> L2_SHIFT) & L2_MASK) as u32;
                    if end_idx == 63 {
                        u64::MAX
                    } else {
                        (1u64 << (end_idx + 1)) - 1
                    }
                };
                drain_level_into(
                    &mut self.l2_occ,
                    &mut self.l2,
                    l2_range_mask,
                    &mut self.live_entries,
                    reinsert_buf,
                );
            }

            // 4. Drain crossed Level 3 slots.
            if crossed_l2 {
                let l3_range_mask = if crossed_l3 {
                    u64::MAX
                } else {
                    let end_idx = ((target_now >> L3_SHIFT) & L3_MASK) as u32;
                    if end_idx == 63 {
                        u64::MAX
                    } else {
                        (1u64 << (end_idx + 1)) - 1
                    }
                };
                drain_level_into(
                    &mut self.l3_occ,
                    &mut self.l3,
                    l3_range_mask,
                    &mut self.live_entries,
                    reinsert_buf,
                );
            }

            // 5. Pull any Overflow entries now within the new Level-3 epoch window.
            if crossed_l3 {
                let l3_epoch_end =
                    ((target_now >> OVERFLOW_SHIFT) + 1).saturating_mul(1u64 << OVERFLOW_SHIFT);
                while let Some(Reverse(top)) = self.overflow.peek() {
                    if top.tick < l3_epoch_end {
                        if let Some(Reverse(entry)) = self.overflow.pop() {
                            self.live_entries -= 1;
                            reinsert_buf.push(entry);
                        }
                    } else {
                        break;
                    }
                }
            }

            // 6. Advance `current_tick`, collect due slots, and cascade remaining future entries.
            self.current_tick = target_now;
            for entry in reinsert_buf.drain(..) {
                if entry.slot.is_cancelled() {
                    entry.slot.mark_removed_from_heap();
                } else if entry.tick <= target_now {
                    due_slots.push(entry.slot);
                } else {
                    let _ = self.insert_entry(entry);
                }
            }
        } else {
            self.current_tick = target_now;
        }

        self.maybe_compact(cancelled_counter, None);
        self.next_expiration_tick()
    }

    fn drain_all_and_cancel(&mut self) -> Vec<Arc<TimerSlot>> {
        let mut slots = Vec::with_capacity(self.live_entries);
        for word_idx in 0..4 {
            let mut mask = self.l0_occ[word_idx];
            self.l0_occ[word_idx] = 0;
            while mask != 0 {
                let bit = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let idx = (word_idx << 6) + bit;
                for e in self.l0[idx].drain(..) {
                    slots.push(e.slot);
                }
            }
        }
        drain_level_slots(&mut self.l1_occ, &mut self.l1, &mut slots);
        drain_level_slots(&mut self.l2_occ, &mut self.l2, &mut slots);
        drain_level_slots(&mut self.l3_occ, &mut self.l3, &mut slots);
        for Reverse(e) in self.overflow.drain() {
            slots.push(e.slot);
        }
        self.live_entries = 0;
        slots
    }
}

#[inline]
fn compact_level(occ: &mut u64, buckets: &mut [Bucket; 64]) -> usize {
    let mut removed = 0usize;
    let mut mask = *occ;
    while mask != 0 {
        let idx = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        removed += buckets[idx].compact_cancelled();
        if buckets[idx].entries.is_empty() {
            *occ &= !(1u64 << idx);
        }
    }
    removed
}

#[inline]
fn drain_level_into(
    occ: &mut u64,
    buckets: &mut [Bucket; 64],
    range_mask: u64,
    live_entries: &mut usize,
    out: &mut Vec<WheelEntry>,
) {
    let mut mask = *occ & range_mask;
    while mask != 0 {
        let idx = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        *occ &= !(1u64 << idx);
        let b = &mut buckets[idx];
        *live_entries -= b.entries.len();
        b.min_tick = u64::MAX;
        out.append(&mut b.entries);
    }
}

#[inline]
fn drain_level_slots(occ: &mut u64, buckets: &mut [Bucket; 64], out: &mut Vec<Arc<TimerSlot>>) {
    let mut mask = *occ;
    *occ = 0;
    while mask != 0 {
        let idx = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        let b = &mut buckets[idx];
        b.min_tick = u64::MAX;
        for e in b.entries.drain(..) {
            out.push(e.slot);
        }
    }
}

fn vec_to_boxed_array<T, const N: usize>(v: Vec<T>) -> Box<[T; N]> {
    let boxed_slice = v.into_boxed_slice();
    boxed_slice
        .try_into()
        .unwrap_or_else(|_| unreachable!("exact length {N}"))
}

struct WheelShard {
    /// Lazily initialized on the first timer scheduled on this shard (`RT-P2`),
    /// eliminating 80 eager heap allocations (~199 KiB) on `ActorSystem::new()`.
    state: Mutex<Option<Box<ShardState>>>,
    cancelled_counter: OnceLock<Arc<crate::runtime::clock::PaddedCancelledCounter>>,
}

impl WheelShard {
    #[inline]
    fn counter(&self) -> &Arc<crate::runtime::clock::PaddedCancelledCounter> {
        self.cancelled_counter
            .get_or_init(|| Arc::new(crate::runtime::clock::PaddedCancelledCounter::new(0)))
    }
}

struct ShardedWheelInner {
    epoch: Instant,
    shards: [CachePadded<WheelShard>; NUM_SHARDS],
    /// 16-bit occupancy bitmap (`bit i == 1` iff shard `i` has `live_entries > 0`),
    /// allowing `run_wheel_driver` to skip completely empty shards without locking
    /// all 16 shard mutexes on every wake.
    active_shards: CachePadded<AtomicU16>,
    /// Global earliest sleeping target tick across all shards (`u64::MAX` when idle).
    /// On the 99% RPC timeout hot path (`effective_tick >= earliest_tick`),
    /// `schedule()` performs a read-only shared L1 load with zero atomic writes.
    earliest_tick: CachePadded<AtomicU64>,
    wakeup: Notify,
    stopped: AtomicBool,
}

/// High-concurrency 16-shard 4-level hierarchical timing wheel [`Clock`] backed
/// by a single zero-idle-tick Tokio driver task (zero dedicated OS threads).
pub struct ShardedWheelClock {
    inner: Arc<ShardedWheelInner>,
    driver_abort: Mutex<Option<AbortHandle>>,
}

impl ShardedWheelClock {
    /// Starts the single zero-idle-tick hierarchical wheel driver on `handle`.
    pub fn start(handle: &Handle) -> Arc<Self> {
        let epoch = Instant::now();
        let shards = std::array::from_fn(|_| {
            CachePadded(WheelShard {
                state: Mutex::new(None),
                cancelled_counter: OnceLock::new(),
            })
        });
        let inner = Arc::new(ShardedWheelInner {
            epoch,
            shards,
            active_shards: CachePadded(AtomicU16::new(0)),
            earliest_tick: CachePadded(AtomicU64::new(u64::MAX)),
            wakeup: Notify::new(),
            stopped: AtomicBool::new(false),
        });
        let driver_inner = Arc::clone(&inner);
        let join_handle = handle.spawn(run_wheel_driver(driver_inner));
        Arc::new(Self {
            inner,
            driver_abort: Mutex::new(Some(join_handle.abort_handle())),
        })
    }

    /// Stops the wheel driver and cancels all pending slots immediately,
    /// releasing any captured strong references or payloads.
    pub fn stop(&self) {
        self.inner.stopped.store(true, Ordering::SeqCst);
        let mut drained = Vec::new();
        for shard in &self.inner.shards {
            let mut guard = shard.0.state.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(st) = guard.as_deref_mut() {
                drained.extend(st.drain_all_and_cancel());
            }
        }
        self.inner.active_shards.0.store(0, Ordering::Release);
        for slot in drained {
            slot.mark_removed_from_heap();
            slot.cancel();
        }
        self.inner.wakeup.notify_one();
        if let Some(abort) = self
            .driver_abort
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            abort.abort();
        }
    }

    /// Returns total live+uncompacted entries across all 16 shards (for tests).
    #[cfg(test)]
    pub(crate) fn raw_total_len(&self) -> usize {
        self.inner
            .shards
            .iter()
            .map(|s| {
                s.0.state
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_deref()
                    .map_or(0, |st| st.live_entries)
            })
            .sum()
    }

    /// Returns the number of shards that have been lazily initialized (for tests).
    #[cfg(test)]
    pub(crate) fn initialized_shard_count(&self) -> usize {
        self.inner
            .shards
            .iter()
            .filter(|s| {
                s.0.state
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .is_some()
            })
            .count()
    }
}

impl Clock for ShardedWheelClock {
    #[inline]
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn schedule(&self, deadline: Instant, action: TimerAction) -> Scheduled {
        if self.inner.stopped.load(Ordering::Acquire) {
            return Scheduled::cancelled();
        }

        let shard_idx = LOCAL_WHEEL_SHARD.with(Cell::get);
        let shard = &self.inner.shards[shard_idx].0;
        let counter = shard.counter();
        let slot = TimerSlot::new_tracked(action, Arc::clone(counter));
        let raw_tick = deadline_to_tick(self.inner.epoch, deadline);

        let effective_tick = {
            let mut guard = shard.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.inner.stopped.load(Ordering::Acquire) {
                drop(guard);
                slot.mark_removed_from_heap();
                slot.cancel();
                return Scheduled::cancelled();
            }
            let st = guard.get_or_insert_with(|| {
                let now_tick = now_to_tick(self.inner.epoch, Instant::now());
                Box::new(ShardState::new_at(now_tick))
            });
            let was_empty = st.live_entries == 0;
            let effective = raw_tick.max(st.current_tick);
            let hint = st.insert_entry(WheelEntry {
                tick: effective,
                slot: Arc::clone(&slot),
            });
            if was_empty {
                self.inner
                    .active_shards
                    .0
                    .fetch_or(1u16 << shard_idx, Ordering::SeqCst);
            }
            st.maybe_compact(counter, Some(hint));
            effective
        };

        // Read-only shared L1 fast path when `effective_tick >= earliest_tick`.
        // `R4-BUG-02`: Must use `Ordering::SeqCst` (same `mov` as `Acquire` on
        // `x86_64`, `ldlar` on `aarch64`) to participate in the Dekker Store-Load
        // total order with `run_wheel_driver`'s `earliest_tick = u64::MAX` store
        // and `active_shards` load.
        let mut prev = self.inner.earliest_tick.0.load(Ordering::SeqCst);
        while effective_tick < prev {
            match self.inner.earliest_tick.0.compare_exchange_weak(
                prev,
                effective_tick,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.inner.wakeup.notify_one();
                    break;
                }
                Err(actual) => prev = actual,
            }
        }

        Scheduled::from_slot(slot)
    }
}

impl fmt::Debug for ShardedWheelClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedWheelClock")
            .field("shards", &NUM_SHARDS)
            .field("stopped", &self.inner.stopped.load(Ordering::Relaxed))
            .finish()
    }
}

impl Drop for ShardedWheelClock {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn run_wheel_driver(inner: Arc<ShardedWheelInner>) {
    let mut due_slots: Vec<Arc<TimerSlot>> = Vec::new();
    let mut reinsert_buf: Vec<WheelEntry> = Vec::new();
    let mut consecutive_active_spins: u32 = 0;

    while !inner.stopped.load(Ordering::Acquire) {
        due_slots.clear();

        // Publish `u64::MAX` BEFORE scanning all 16 shards so any concurrent
        // `schedule()` after we inspect its shard strictly lowers `earliest_tick`
        // below `u64::MAX`, making lost wakeups structurally impossible.
        inner.earliest_tick.0.store(u64::MAX, Ordering::SeqCst);

        let now = Instant::now();
        let now_tick = now_to_tick(inner.epoch, now);
        let mut global_next = u64::MAX;

        // Visit ONLY shards marked active in the 16-bit bitmap (0 mutex locks for idle shards).
        let mut mask = inner.active_shards.0.load(Ordering::SeqCst);
        while mask != 0 {
            let shard_idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let shard = &inner.shards[shard_idx].0;
            let next_tick = {
                let mut guard = shard.state.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(st) = guard.as_deref_mut() {
                    let next =
                        st.advance_to(now_tick, &mut due_slots, &mut reinsert_buf, shard.counter());
                    if st.live_entries == 0 {
                        inner
                            .active_shards
                            .0
                            .fetch_and(!(1u16 << shard_idx), Ordering::Release);
                    }
                    next
                } else {
                    inner
                        .active_shards
                        .0
                        .fetch_and(!(1u16 << shard_idx), Ordering::Release);
                    u64::MAX
                }
            };
            if next_tick < global_next {
                global_next = next_tick;
            }
        }

        // Call `take_if_active()` and execute/drop all due actions strictly
        // outside every shard mutex so neither callbacks nor cancelled
        // `TimerAction::drop` racing with `Scheduled::cancel()` can deadlock
        // on a shard lock (`RT-B6`).
        let mut ran_any = false;
        for slot in due_slots.drain(..) {
            if inner.stopped.load(Ordering::Acquire) {
                slot.mark_removed_from_heap();
                slot.cancel();
                continue;
            }
            if let Some(action) = slot.take_if_active() {
                ran_any = true;
                if let Err(payload) = catch_unwind(AssertUnwindSafe(action)) {
                    let panic_err = crate::error::PanicError::from_panic_payload(&*payload);
                    log::error!("system wheel clock timer action panicked: {panic_err}");
                }
            }
        }

        if inner.stopped.load(Ordering::Acquire) {
            break;
        }
        if ran_any {
            consecutive_active_spins += 1;
            if consecutive_active_spins >= 16 {
                consecutive_active_spins = 0;
                tokio::task::yield_now().await;
            }
            // Re-scan immediately in case callbacks scheduled immediate timers
            // or wall-clock time advanced while running callbacks.
            continue;
        }
        consecutive_active_spins = 0;

        // Register `Notify` waiter BEFORE finalizing `earliest_tick` (Dekker ordering).
        let notified = inner.wakeup.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if global_next == u64::MAX {
            if inner.earliest_tick.0.load(Ordering::SeqCst) != u64::MAX {
                continue;
            }
            notified.await;
            continue;
        }

        let sleep_tick = match inner.earliest_tick.0.compare_exchange(
            u64::MAX,
            global_next,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => global_next,
            Err(concurrent) => {
                if concurrent < global_next {
                    // Concurrent schedule installed an earlier deadline during scan.
                    continue;
                }
                let prev = inner
                    .earliest_tick
                    .0
                    .fetch_min(global_next, Ordering::SeqCst);
                if prev < global_next {
                    continue;
                }
                global_next
            }
        };

        let target_instant = tick_to_instant(inner.epoch, sleep_tick);
        let now2 = Instant::now();
        if target_instant <= now2 {
            continue;
        }
        let sleep_dur = target_instant.saturating_duration_since(now2);
        tokio::select! {
            biased;
            _ = notified => {}
            _ = tokio::time::sleep(sleep_dur) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sharded_wheel_fires_in_order_respects_cancel_and_never_fires_early() {
        let clock = ShardedWheelClock::start(&Handle::current());
        let order = Arc::new(Mutex::new(Vec::<u32>::new()));
        let fired = Arc::new(AtomicUsize::new(0));
        let base = clock.now();

        let dl_late = base + Duration::from_millis(45);
        let dl_early = base + Duration::from_millis(12);
        let dl_cancel = base + Duration::from_millis(20);

        let o1 = Arc::clone(&order);
        let f1 = Arc::clone(&fired);
        clock.schedule(
            dl_late,
            Box::new(move || {
                assert!(
                    Instant::now() >= dl_late,
                    "wheel clock must never fire early (late)"
                );
                o1.lock().unwrap().push(2);
                f1.fetch_add(1, Ordering::SeqCst);
            }),
        );

        let o_cancel = Arc::clone(&order);
        let cancelled = clock.schedule(
            dl_cancel,
            Box::new(move || {
                o_cancel.lock().unwrap().push(999);
            }),
        );
        cancelled.cancel();
        assert!(cancelled.is_cancelled());

        let o2 = Arc::clone(&order);
        let f2 = Arc::clone(&fired);
        clock.schedule(
            dl_early,
            Box::new(move || {
                assert!(
                    Instant::now() >= dl_early,
                    "wheel clock must never fire early (early)"
                );
                o2.lock().unwrap().push(1);
                f2.fetch_add(1, Ordering::SeqCst);
            }),
        );

        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while fired.load(Ordering::SeqCst) < 2 && Instant::now() < wait_deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
        assert_eq!(clock.raw_total_len(), 0);
        clock.stop();
    }

    #[tokio::test]
    async fn sharded_wheel_compacts_buried_cancelled_timers_across_levels() {
        let clock = ShardedWheelClock::start(&Handle::current());
        let now = clock.now();
        let _head = clock.schedule(now + Duration::from_secs(10), Box::new(|| {}));

        for _ in 0..2_000 {
            let h = clock.schedule(now + Duration::from_secs(30), Box::new(|| {}));
            h.cancel();
        }
        let _tail = clock.schedule(now + Duration::from_secs(60), Box::new(|| {}));

        assert!(
            clock.raw_total_len() < COMPACT_MIN_SHARD_LEN * 2,
            "buried cancelled timers must stay compacted (got {})",
            clock.raw_total_len()
        );
        clock.stop();
    }

    #[test]
    fn shard_state_cascades_across_all_four_levels_and_overflow_exact() {
        let mut st = ShardState::new();
        let cancelled = Arc::new(crate::runtime::clock::PaddedCancelledCounter::new(0));
        let mut due = Vec::new();
        let mut buf = Vec::new();

        let fired = Arc::new(Mutex::new(Vec::<u64>::new()));
        // Place one timer in EVERY tier: L0 (50), L1 (300), L1 (510), L2 (20_000),
        // L3 (2_000_000), and Overflow (100_000_000), plus a cancelled timer in L1.
        let ticks = [50u64, 300, 510, 20_000, 2_000_000, 100_000_000];
        for &t in &ticks {
            let f = Arc::clone(&fired);
            let slot = TimerSlot::new_tracked(
                Box::new(move || f.lock().unwrap().push(t)),
                Arc::clone(&cancelled),
            );
            st.insert_entry(WheelEntry { tick: t, slot });
        }
        let cancel_slot =
            TimerSlot::new_tracked(Box::new(|| panic!("must not fire")), Arc::clone(&cancelled));
        cancel_slot.cancel();
        st.insert_entry(WheelEntry {
            tick: 280,
            slot: cancel_slot,
        });

        // Drive directly by jumping straight to each `next_expiration_tick()`!
        let mut jumps = 0usize;
        loop {
            let next = st.next_expiration_tick();
            if next == u64::MAX {
                break;
            }
            jumps += 1;
            assert!(jumps <= 12, "too many wheel jumps ({jumps}) — spin bug!");
            let _ = st.advance_to(next, &mut due, &mut buf, &cancelled);
            for slot in due.drain(..) {
                if let Some(act) = slot.take_if_active() {
                    act();
                }
            }
        }

        assert_eq!(*fired.lock().unwrap(), ticks);
        assert_eq!(st.live_entries, 0);
        assert_eq!(cancelled.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn sharded_wheel_cross_level_real_fire_l0_to_l1_boundary() {
        let clock = ShardedWheelClock::start(&Handle::current());
        let fired = Arc::new(AtomicBool::new(false));
        let dl = clock.now() + Duration::from_millis(280);
        let f = Arc::clone(&fired);
        clock.schedule(
            dl,
            Box::new(move || {
                assert!(Instant::now() >= dl);
                f.store(true, Ordering::SeqCst);
            }),
        );
        let wait_dl = Instant::now() + Duration::from_secs(2);
        while !fired.load(Ordering::SeqCst) && Instant::now() < wait_dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(fired.load(Ordering::SeqCst));
        clock.stop();
    }

    #[tokio::test]
    async fn rt_p2_sharded_wheel_lazy_shard_init_and_delayed_first_timer() {
        // 1. Freshly started wheel allocates 0 shards; stopping unused wheel keeps 0.
        let unused = ShardedWheelClock::start(&Handle::current());
        assert_eq!(
            unused.initialized_shard_count(),
            0,
            "RT-P2: ShardedWheelClock::start must lazily defer shard allocation"
        );
        assert_eq!(unused.raw_total_len(), 0);
        unused.stop();
        assert_eq!(unused.initialized_shard_count(), 0);

        // 2. First timer scheduled after wall-clock time elapses initializes only
        //    the caller's single shard and fires both past and future timers accurately.
        let clock = ShardedWheelClock::start(&Handle::current());
        assert_eq!(clock.initialized_shard_count(), 0);
        tokio::time::sleep(Duration::from_millis(5)).await;

        let order = Arc::new(Mutex::new(Vec::<u32>::new()));
        let fired = Arc::new(AtomicUsize::new(0));

        let o_past = Arc::clone(&order);
        let f_past = Arc::clone(&fired);
        let past_dl = clock
            .now()
            .checked_sub(Duration::from_millis(2))
            .unwrap_or_else(|| clock.now());
        clock.schedule(
            past_dl,
            Box::new(move || {
                o_past.lock().unwrap().push(1);
                f_past.fetch_add(1, Ordering::SeqCst);
            }),
        );

        let o_fut = Arc::clone(&order);
        let f_fut = Arc::clone(&fired);
        let fut_dl = clock.now() + Duration::from_millis(25);
        clock.schedule(
            fut_dl,
            Box::new(move || {
                assert!(Instant::now() >= fut_dl);
                o_fut.lock().unwrap().push(2);
                f_fut.fetch_add(1, Ordering::SeqCst);
            }),
        );

        assert_eq!(
            clock.initialized_shard_count(),
            1,
            "RT-P2: single-thread scheduling must initialize strictly 1 shard"
        );

        let wait_dl = Instant::now() + Duration::from_secs(2);
        while fired.load(Ordering::SeqCst) < 2 && Instant::now() < wait_dl {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
        assert_eq!(clock.raw_total_len(), 0);
        clock.stop();
    }

    #[test]
    fn rt_b6_sharded_wheel_due_cancel_never_drops_action_under_shard_lock() {
        // Part 1: Whitebox proof that `ShardState::advance_to` only collects
        // `Arc<TimerSlot>` without calling `take_if_active()` or dropping the
        // `TimerAction` under the shard mutex.
        let mut st = ShardState::new();
        let cancelled = Arc::new(crate::runtime::clock::PaddedCancelledCounter::new(0));
        let mut due = Vec::new();
        let mut buf = Vec::new();
        let dropped = Arc::new(AtomicBool::new(false));
        let d_flag = Arc::clone(&dropped);
        struct DropTracker(Arc<AtomicBool>);
        impl Drop for DropTracker {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let tracker = DropTracker(d_flag);
        let slot = TimerSlot::new_tracked(
            Box::new(move || {
                let _keep = tracker;
            }),
            Arc::clone(&cancelled),
        );
        st.insert_entry(WheelEntry {
            tick: 10,
            slot: Arc::clone(&slot),
        });

        let _ = st.advance_to(10, &mut due, &mut buf, &cancelled);
        assert_eq!(due.len(), 1);
        assert!(
            !dropped.load(Ordering::SeqCst),
            "RT-B6: advance_to must NOT run or drop TimerAction while holding shard lock"
        );
        // Cancelling outside the shard lock drops the action cleanly and
        // `take_if_active()` returns None with balanced `cancelled` counter.
        slot.cancel();
        assert!(dropped.load(Ordering::SeqCst));
        assert!(due.pop().unwrap().take_if_active().is_none());
        assert_eq!(cancelled.load(Ordering::Acquire), 0);

        // Part 2: Live multi-thread due-fire vs `Scheduled::cancel()` stress
        // where `TimerAction::drop` re-enters `clock.schedule(...)` on the
        // same shard without ever deadlocking.
        struct RescheduleOnDrop(Arc<ShardedWheelClock>);
        impl Drop for RescheduleOnDrop {
            fn drop(&mut self) {
                let h = self
                    .0
                    .schedule(self.0.now() + Duration::from_secs(60), Box::new(|| {}));
                h.cancel();
            }
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let clock = ShardedWheelClock::start(rt.handle());
        for _ in 0..300 {
            let guard = RescheduleOnDrop(Arc::clone(&clock));
            let h = clock.schedule(
                clock.now(),
                Box::new(move || {
                    let _keep = guard;
                }),
            );
            h.cancel();
        }
        clock.stop();
    }
}
