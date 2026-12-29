//! Zero-`oneshot` O(1) [`SlotGenSlab`] / [`PendingTable`] and atomic
//! pending-request quota accounting (`1,024 user + 128 internal / 65,536 system`).
//!
//! Uses **Candidate A (`SlotGen64`)**, locked by the S27 10% tournament
//! (`performance/s27_results/message_id_tournament_raw.json`: **74.50 Mops/s**
//! geomean, +427.3% faster than Candidate D adaptive inline/HashMap and +63.1%
//! faster than Candidate E 128-bit composite, with zero wire header bloat and
//! zero per-request heap allocations once warmed).

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};

use crate::constants::INTERNAL_RESERVED_PENDING_REQUESTS_PER_ENDPOINT;
use crate::error::RequestError;
use crate::id::NodeId;
use crate::request::message_id::{MAX_SLOT_INDEX, MessageId};
use crate::runtime::Scheduled;
use crate::runtime::control_block::LocalStrongKeepalive;

/// Share thread affinity across AsyncClient and system RPC tables without
/// a global atomic increment on each registration.
#[inline]
pub(crate) fn local_shard_index(mask: usize) -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static INDEX: usize = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    INDEX.with(|&seed| seed & mask)
}

/// Sentinel indicating the end of a [`SlotGenSlab`]'s intrusive free list.
const FREE_SENTINEL: u32 = u32::MAX;

/// Quota accounting class separating application user requests from framework
/// internal self-healing requests (registry lookups, handshakes, remote spawn).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum QuotaClass {
    User,
    /// Pre-delivery delayed user requests; isolated from `User` so long-dated
    /// delayed schedules cannot starve immediate requests from unrelated actors.
    Scheduled,
    #[allow(dead_code)]
    Internal,
}

/// System-wide atomic pending-request quota shared across all actors,
/// `AsyncClient`s, and `ScopedActor`s in an [`crate::ActorSystem`].
///
/// Immediate user requests are bounded by `max_user` (default `65,536`),
/// delayed/scheduled requests have an independent pool of size `max_scheduled`,
/// and neither can starve `QuotaClass::Internal` self-healing requests.
#[derive(Debug)]
pub(crate) struct SystemPendingQuota {
    user_active: AtomicUsize,
    max_user: usize,
    scheduled_active: AtomicUsize,
    max_scheduled: usize,
    internal_active: AtomicUsize,
    max_internal: usize,
}

impl SystemPendingQuota {
    /// Creates a new system-wide quota tracker with `max_user` user slots.
    pub(crate) fn new(max_user: usize) -> Self {
        let max_internal = max_user.max(INTERNAL_RESERVED_PENDING_REQUESTS_PER_ENDPOINT * 16);
        Self {
            user_active: AtomicUsize::new(0),
            max_user,
            scheduled_active: AtomicUsize::new(0),
            max_scheduled: max_user,
            internal_active: AtomicUsize::new(0),
            max_internal,
        }
    }

    /// Atomically reserves one pending slot of `class`, or immediately fails
    /// with [`RequestError::TooManyPendingRequests`] without leaving stale state.
    #[inline]
    pub(crate) fn try_acquire(&self, class: QuotaClass) -> Result<(), RequestError> {
        let (counter, limit) = match class {
            QuotaClass::User => (&self.user_active, self.max_user),
            QuotaClass::Scheduled => (&self.scheduled_active, self.max_scheduled),
            QuotaClass::Internal => (&self.internal_active, self.max_internal),
        };
        let mut cur = counter.load(Ordering::Relaxed);
        loop {
            if cur >= limit {
                return Err(RequestError::TooManyPendingRequests);
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => {
                    crate::telemetry::request_in_flight_inc(matches!(class, QuotaClass::Internal));
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Acquires an RAII [`InternalQuotaPermit`] counted under `QuotaClass::Internal`
    /// (`K-BUG-02`: used by `SystemServiceClient` and `DelegationRelayTable` so all
    /// in-flight `remote_lookup`, `remote_spawn`, and cross-node `delegate` relays
    /// honor `SystemPendingQuota` and appear in `SystemSnapshot::in_flight_internal_requests`).
    #[cfg(feature = "remote")]
    #[inline]
    pub(crate) fn try_acquire_internal_permit(
        self: &Arc<Self>,
    ) -> Result<InternalQuotaPermit, RequestError> {
        self.try_acquire(QuotaClass::Internal)?;
        Ok(InternalQuotaPermit(Arc::clone(self)))
    }

    /// Releases one previously reserved pending slot of `class`.
    #[inline]
    pub(crate) fn release(&self, class: QuotaClass) {
        let counter = match class {
            QuotaClass::User => &self.user_active,
            QuotaClass::Scheduled => &self.scheduled_active,
            QuotaClass::Internal => &self.internal_active,
        };
        let prev = counter.fetch_sub(1, Ordering::Release);
        debug_assert!(prev > 0, "SystemPendingQuota::release underflow");
        crate::telemetry::request_in_flight_dec(matches!(class, QuotaClass::Internal));
    }

    /// Returns the number of currently active user pending requests system-wide
    /// (immediate + scheduled delayed requests).
    #[inline]
    pub(crate) fn active_user(&self) -> usize {
        self.user_active.load(Ordering::Acquire) + self.scheduled_active.load(Ordering::Acquire)
    }

    /// Returns the number of currently active internal pending requests system-wide.
    #[inline]
    pub(crate) fn active_internal(&self) -> usize {
        self.internal_active.load(Ordering::Acquire)
    }

    /// Returns the combined active pending request count system-wide.
    #[inline]
    pub(crate) fn active_total(&self) -> usize {
        self.active_user() + self.active_internal()
    }
}

// ── Candidate A (`SlotGen64`) O(1) Generational Slab ─────────────────────────

struct SlabEntry<T> {
    /// Non-zero generation incremented on every slot free (`1..=u32::MAX`).
    generation: u32,
    /// Intrusive free-list link (`FREE_SENTINEL` when end of list or occupied).
    next_free: u32,
    value: Option<T>,
}

/// Safe, zero-dependency, O(1) generational slab keyed by 64-bit [`MessageId`].
///
/// Shared by per-actor [`PendingTable`] (`shard_id = 0`) and sharded
/// [`crate::AsyncClient`] (`shard_id = 0..shard_count`).
/// Idle capacity threshold above which an emptied [`SlotGenSlab`] compacts its
/// backing `Vec` down to [`SLAB_IDLE_RETAIN_SLOTS`] while preserving a strict
/// monotonic generation floor (`min_next_gen`) so truncated indices can NEVER
/// collide with stale late replies (`S3P-07`).
const SLAB_IDLE_SHRINK_THRESHOLD: usize = 128;
const SLAB_IDLE_RETAIN_SLOTS: usize = 32;

pub(crate) struct SlotGenSlab<T> {
    shard_id: u8,
    slots: Vec<SlabEntry<T>>,
    free_head: u32,
    active: usize,
    /// Monotonic generation lower bound (`>= 1`) assigned to newly pushed
    /// `SlabEntry` slots so idle compaction/truncation is 100% immune to ABA.
    min_next_gen: u32,
    /// Capacity watermark above which `compact_idle_tail()` runs when `active == 0`.
    /// Stored as `u32` (`MAX_SLOT_INDEX < u32::MAX`) so it packs into existing
    /// tail padding without growing `size_of::<SlotGenSlab<T>>()`. Updated after
    /// compaction so permanently retired (`u32::MAX`) tail slots never cause O(N)
    /// compaction storms on every subsequent `remove()` (`REQ-B2`).
    compact_threshold: u32,
}

impl<T> SlotGenSlab<T> {
    /// Creates an empty slab tagged with `shard_id` (`0..64`).
    #[inline]
    pub(crate) fn new(shard_id: u8) -> Self {
        Self::with_initial_gen(shard_id, 1)
    }

    /// Creates an empty slab tagged with `shard_id` (`0..64`) and a non-zero
    /// initial generation floor (`R08`), preventing independent incarnations
    /// from starting with identical `MessageId`s.
    #[inline]
    pub(crate) fn with_initial_gen(shard_id: u8, init_gen: u32) -> Self {
        debug_assert!(shard_id < 64);
        Self {
            shard_id,
            slots: Vec::new(),
            free_head: FREE_SENTINEL,
            active: 0,
            min_next_gen: init_gen.max(1),
            compact_threshold: SLAB_IDLE_SHRINK_THRESHOLD as u32,
        }
    }

    /// Inserts `value`, returning a fresh non-zero [`MessageId`], or returning
    /// `Err(value)` if all `MAX_SLOT_INDEX + 1` (`67,108,864`) slot indices in
    /// this shard are occupied (preventing 26-bit release-build wraparound).
    #[inline]
    pub(crate) fn insert(&mut self, value: T) -> Result<MessageId, T> {
        if self.free_head != FREE_SENTINEL {
            let idx = self.free_head as usize;
            let entry = &mut self.slots[idx];
            self.free_head = entry.next_free;
            entry.next_free = FREE_SENTINEL;
            entry.value = Some(value);
            self.active += 1;
            Ok(MessageId::pack(idx as u32, self.shard_id, entry.generation))
        } else {
            let idx = self.slots.len();
            if idx > MAX_SLOT_INDEX as usize {
                return Err(value);
            }
            let init_gen = self.min_next_gen;
            self.slots.push(SlabEntry {
                generation: init_gen,
                next_free: FREE_SENTINEL,
                value: Some(value),
            });
            self.active += 1;
            Ok(MessageId::pack(idx as u32, self.shard_id, init_gen))
        }
    }

    /// Returns a shared reference if `id` matches this shard, slot, and generation.
    #[inline]
    pub(crate) fn get(&self, id: MessageId) -> Option<&T> {
        if id.shard_index() != usize::from(self.shard_id) {
            return None;
        }
        let entry = self.slots.get(id.slot_index())?;
        if entry.generation != id.generation() {
            return None;
        }
        entry.value.as_ref()
    }

    /// Returns a mutable reference if `id` matches this shard, slot, and generation.
    #[inline]
    pub(crate) fn get_mut(&mut self, id: MessageId) -> Option<&mut T> {
        if id.shard_index() != usize::from(self.shard_id) {
            return None;
        }
        let entry = self.slots.get_mut(id.slot_index())?;
        if entry.generation != id.generation() {
            return None;
        }
        entry.value.as_mut()
    }

    /// Removes and returns the value at `id`, bumping its generation (`>= 1`)
    /// so any stale late response for the old `MessageId` is rejected in O(1).
    #[inline]
    pub(crate) fn remove(&mut self, id: MessageId) -> Option<T> {
        if id.shard_index() != usize::from(self.shard_id) {
            return None;
        }
        let idx = id.slot_index();
        let entry = self.slots.get_mut(idx)?;
        if entry.generation != id.generation() {
            return None;
        }
        let val = entry.value.take()?;
        if entry.generation < u32::MAX {
            entry.generation += 1;
            entry.next_free = self.free_head;
            self.free_head = idx as u32;
        } else {
            // Retire slot permanently once its 32-bit generation saturates so
            // generation wraparound can never cause late-reply ABA aliasing.
            entry.next_free = FREE_SENTINEL;
        }
        self.active -= 1;
        if self.active == 0 && self.slots.capacity() > self.compact_threshold as usize {
            self.compact_idle_tail();
        }
        Some(val)
    }

    /// Reclaims excess burst memory when `active == 0` while advancing
    /// `min_next_gen` past the maximum generation of any truncated tail slot
    /// (`S3P-07`). Never truncates saturated (`u32::MAX`) slots, and updates
    /// `compact_threshold` so retained retired slots never trigger repeated
    /// compaction on every subsequent `remove()` (`REQ-B2`).
    #[cold]
    fn compact_idle_tail(&mut self) {
        debug_assert_eq!(self.active, 0);
        if self.slots.len() > SLAB_IDLE_RETAIN_SLOTS {
            let mut max_tail_gen = self.min_next_gen;
            let mut keep_len = SLAB_IDLE_RETAIN_SLOTS;
            for (offset, entry) in self.slots[SLAB_IDLE_RETAIN_SLOTS..].iter().enumerate() {
                if entry.generation == u32::MAX {
                    // Keep permanently retired saturated slots intact so their
                    // index can never be reallocated.
                    keep_len = SLAB_IDLE_RETAIN_SLOTS + offset + 1;
                } else if entry.generation > max_tail_gen {
                    max_tail_gen = entry.generation;
                }
            }
            self.min_next_gen = max_tail_gen;
            self.slots.truncate(keep_len);
        }
        self.slots.shrink_to(SLAB_IDLE_SHRINK_THRESHOLD / 2);
        // Rebuild the intrusive free list cleanly over the retained prefix.
        let mut head = FREE_SENTINEL;
        for (idx, entry) in self.slots.iter_mut().enumerate().rev() {
            if entry.generation < u32::MAX {
                entry.next_free = head;
                head = idx as u32;
            } else {
                entry.next_free = FREE_SENTINEL;
            }
        }
        self.free_head = head;
        self.compact_threshold = self
            .slots
            .capacity()
            .max(SLAB_IDLE_SHRINK_THRESHOLD)
            .min(u32::MAX as usize) as u32;
    }

    /// Iterates over all occupied `(MessageId, &T)` entries.
    #[inline]
    pub(crate) fn iter(&self) -> impl Iterator<Item = (MessageId, &T)> {
        let shard_id = self.shard_id;
        self.slots.iter().enumerate().filter_map(move |(idx, e)| {
            e.value
                .as_ref()
                .map(|v| (MessageId::pack(idx as u32, shard_id, e.generation), v))
        })
    }

    /// Visits live slots with their current generation during peer teardown.
    #[cfg(feature = "remote")]
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (MessageId, &mut T)> {
        let shard_id = self.shard_id;
        self.slots
            .iter_mut()
            .enumerate()
            .filter_map(move |(idx, entry)| {
                let id = MessageId::pack(idx as u32, shard_id, entry.generation);
                entry.value.as_mut().map(|value| (id, value))
            })
    }

    /// Iterates mutably over all occupied values.
    #[inline]
    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.slots.iter_mut().filter_map(|e| e.value.as_mut())
    }

    /// Drains every occupied entry while preserving bumped generations on the free list.
    pub(crate) fn drain_all(&mut self) -> Vec<T> {
        let mut out = Vec::with_capacity(self.active);
        for (idx, entry) in self.slots.iter_mut().enumerate() {
            if let Some(val) = entry.value.take() {
                if entry.generation < u32::MAX {
                    entry.generation += 1;
                    entry.next_free = self.free_head;
                    self.free_head = idx as u32;
                } else {
                    entry.next_free = FREE_SENTINEL;
                }
                out.push(val);
            }
        }
        self.active = 0;
        if self.slots.capacity() > self.compact_threshold as usize {
            self.compact_idle_tail();
        }
        out
    }

    /// Returns the number of currently occupied entries.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.active
    }
}

/// Scope controlling which pending requests targeting a remote peer are failed
/// during disconnect, fast-restart incarnation reap, or unbound lazy-dial /
/// indirect-route teardown (`W2-B12`).
#[cfg(feature = "remote")]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PeerRequestFailScope {
    /// Fail every pending request targeting `peer`, regardless of `expected_peer_nonce`.
    All,
    /// Fail requests bound to `old_nonce` OR unbound (`expected_peer_nonce == None`).
    Incarnation(crate::id::InstanceNonce),
    /// Fail ONLY unbound requests (`expected_peer_nonce == None`) so failed
    /// lazy-dial or indirect-route teardowns never kill live bound direct RPCs.
    UnboundOnly,
}

#[cfg(feature = "remote")]
impl PeerRequestFailScope {
    #[inline]
    pub(crate) fn matches(self, expected_peer_nonce: Option<crate::id::InstanceNonce>) -> bool {
        match self {
            Self::All => true,
            Self::Incarnation(old) => expected_peer_nonce.is_none_or(|exp| exp == old),
            Self::UnboundOnly => expected_peer_nonce.is_none(),
        }
    }
}

/// RAII quota permit tracking an in-flight internal system RPC or remote
/// delegation relay against [`SystemPendingQuota`] (`QuotaClass::Internal`).
#[cfg(feature = "remote")]
pub(crate) struct InternalQuotaPermit(Arc<SystemPendingQuota>);

#[cfg(feature = "remote")]
impl Drop for InternalQuotaPermit {
    #[inline]
    fn drop(&mut self) {
        self.0.release(QuotaClass::Internal);
    }
}

enum MismatchWarn {
    Peer {
        id: MessageId,
        expected: Option<NodeId>,
        got: NodeId,
    },
    #[cfg(feature = "remote")]
    Nonce {
        id: MessageId,
        expected: crate::id::InstanceNonce,
        got: Option<crate::id::InstanceNonce>,
    },
}

/// Resources detached from a completed or cancelled pending slot so they can be
/// cancelled and dropped strictly outside any internal `PendingTable` lock
/// (preventing spinlock re-entrancy and AB-BA deadlocks from user `R::drop`,
/// custom `Waker::drop`, or `LocalStrongKeepalive::drop`).
pub(crate) struct ReleasedResources {
    timeout: Option<Scheduled>,
    delivery_timer: Option<Scheduled>,
    keepalive: Option<LocalStrongKeepalive>,
    waker: Option<Waker>,
    discarded_outcome: Option<Result<Box<dyn Any + Send>, RequestError>>,
    mismatch_warn: Option<MismatchWarn>,
}

impl ReleasedResources {
    #[inline]
    fn empty() -> Self {
        Self {
            timeout: None,
            delivery_timer: None,
            keepalive: None,
            waker: None,
            discarded_outcome: None,
            mismatch_warn: None,
        }
    }

    #[inline]
    fn discarded(outcome: Result<Box<dyn Any + Send>, RequestError>) -> Self {
        Self {
            timeout: None,
            delivery_timer: None,
            keepalive: None,
            waker: None,
            discarded_outcome: Some(outcome),
            mismatch_warn: None,
        }
    }

    #[cold]
    fn discarded_with_warn(
        outcome: Result<Box<dyn Any + Send>, RequestError>,
        warn: MismatchWarn,
    ) -> Self {
        Self {
            timeout: None,
            delivery_timer: None,
            keepalive: None,
            waker: None,
            discarded_outcome: Some(outcome),
            mismatch_warn: Some(warn),
        }
    }
}

impl Drop for ReleasedResources {
    #[inline]
    fn drop(&mut self) {
        if let Some(warn) = self.mismatch_warn.take() {
            // Emit cold diagnostic logs strictly outside `LocalRequesterCell` spinlock (`GLM-PERF-09`).
            match warn {
                MismatchWarn::Peer { id, expected, got } => {
                    log::warn!(
                        "discarded remote response with mismatched peer: id={id}, expected={expected:?}, got={got}"
                    );
                }
                #[cfg(feature = "remote")]
                MismatchWarn::Nonce { id, expected, got } => {
                    log::warn!(
                        "discarded stale/spoofed remote response with mismatched InstanceNonce: id={id}, expected={expected}, got={got:?}"
                    );
                }
            }
        }
        // `timeout` cancels an internal `TimerSlot` holding only `MessageId` +
        // weak requester handle (no user payloads), so keep it zero-overhead on
        // every completed RPC hot path. Isolate cold `delivery_timer` (user req
        // closure), `discarded_outcome` (user reply payload), and `waker` drops
        // in `catch_unwind` so a panicking user `Drop` can never unwind out of
        // `deliver_response` / `ActorTask` (`ACT3-B2`).
        if let Some(ref timer) = self.timeout {
            timer.cancel();
        }
        if let Some(timer) = self.delivery_timer.take()
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                timer.cancel();
            }))
            .is_err()
        {
            log::error!("delayed request timer cancel panicked during ReleasedResources drop");
        }
        if let Some(discarded) = self.discarded_outcome.take()
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                drop(discarded);
            }))
            .is_err()
        {
            log::error!("discarded request outcome panicked inside Drop");
        }
        if let Some(waker) = self.waker.take()
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                drop(waker);
            }))
            .is_err()
        {
            log::error!("request waker panicked inside Drop");
        }
        // Dropping `keepalive` last releases the strong keepalive ref cleanly.
        let _ = self.keepalive.take();
    }
}

/// Outcome returned by [`PendingTable::complete`].
pub(crate) struct CompleteOutcome {
    /// Waker waiting on this request (to be woken outside the lock), if any.
    pub(crate) waker: Option<Waker>,
    /// Detached timers and strong keepalive (dropped outside the lock).
    pub(crate) _released: ReleasedResources,
}

/// Result returned by [`PendingTable::poll_slot`].
pub(crate) enum PollSlotOutcome {
    /// Slot is still awaiting a response; caller drops any replaced old `Waker`
    /// outside the lock and returns `Poll::Pending`.
    Pending { _replaced_waker: Option<Waker> },
    /// Slot completed with `outcome` and has been removed from the table.
    Ready {
        outcome: Result<Box<dyn Any + Send>, RequestError>,
        _released: ReleasedResources,
    },
    /// Slot was already removed (e.g. actor exited and cancelled all pending).
    Cancelled,
}

struct PendingSlot {
    quota_class: QuotaClass,
    quota_released: bool,
    expected_peer: Option<NodeId>,
    #[cfg(feature = "remote")]
    expected_peer_nonce: Option<crate::id::InstanceNonce>,
    outcome: Option<Result<Box<dyn Any + Send>, RequestError>>,
    waker: Option<Waker>,
    timeout: Option<Scheduled>,
    delivery_timer: Option<Scheduled>,
    keepalive: Option<LocalStrongKeepalive>,
}

impl PendingSlot {
    #[inline]
    fn take_resources(&mut self) -> ReleasedResources {
        ReleasedResources {
            timeout: self.timeout.take(),
            delivery_timer: self.delivery_timer.take(),
            keepalive: self.keepalive.take(),
            waker: self.waker.take(),
            discarded_outcome: self.outcome.take(),
            mismatch_warn: None,
        }
    }

    /// Detaches timers and strong keepalive on completion without disturbing
    /// the just-stored `outcome` or the separately extracted `waker`.
    #[inline]
    fn take_completion_resources(&mut self) -> ReleasedResources {
        ReleasedResources {
            timeout: self.timeout.take(),
            delivery_timer: self.delivery_timer.take(),
            keepalive: self.keepalive.take(),
            waker: None,
            discarded_outcome: None,
            mismatch_warn: None,
        }
    }
}

/// Zero-`oneshot` O(1) generational-slab per-endpoint pending request table with
/// strict endpoint + system-wide quota enforcement.
pub(crate) struct PendingTable {
    slab: SlotGenSlab<PendingSlot>,
    /// Opt-in O(1) completed `MessageId` queue populated on `complete()` for
    /// pull-based blocking endpoints (`BlockingCtx` / `ScopedActor`, `S3P-06`),
    /// avoiding `O(N)` linear scans of `message_ids` on every wakeup.
    track_ready_ids: bool,
    ready_ids: VecDeque<MessageId>,
    user_limit: usize,
    internal_limit: usize,
    user_active: usize,
    scheduled_active: usize,
    internal_active: usize,
    system_quota: Arc<SystemPendingQuota>,
}

impl PendingTable {
    /// Returns the number of active user-class pending requests (immediate +
    /// scheduled delayed + external monitor reservations).
    #[inline]
    pub(crate) fn active_user_requests(&self) -> usize {
        self.user_active + self.scheduled_active
    }

    /// Creates a new empty `PendingTable` bound to `system_quota`.
    pub(crate) fn new(user_limit: usize, system_quota: Arc<SystemPendingQuota>) -> Self {
        Self {
            slab: SlotGenSlab::new(0),
            track_ready_ids: false,
            ready_ids: VecDeque::new(),
            user_limit,
            internal_limit: INTERNAL_RESERVED_PENDING_REQUESTS_PER_ENDPOINT,
            user_active: 0,
            scheduled_active: 0,
            internal_active: 0,
            system_quota,
        }
    }

    /// Enables O(1) completed `MessageId` queueing for `wait_for_any_response` (`S3P-06`).
    #[inline]
    pub(crate) fn enable_ready_queue(&mut self) {
        self.track_ready_ids = true;
    }

    #[inline]
    fn release_quota_for_slot(&mut self, slot: &mut PendingSlot) {
        if slot.quota_released {
            return;
        }
        slot.quota_released = true;
        match slot.quota_class {
            QuotaClass::User => {
                debug_assert!(self.user_active > 0);
                self.user_active = self.user_active.saturating_sub(1);
            }
            QuotaClass::Scheduled => {
                debug_assert!(self.scheduled_active > 0);
                self.scheduled_active = self.scheduled_active.saturating_sub(1);
            }
            QuotaClass::Internal => {
                debug_assert!(self.internal_active > 0);
                self.internal_active = self.internal_active.saturating_sub(1);
            }
        }
        self.system_quota.release(slot.quota_class);
    }

    /// Reserves quota, allocates a fresh O(1) generational [`MessageId`], and
    /// inserts a pending slot holding the optional requester strong keepalive.
    ///
    /// On failure, returns the untouched `keepalive` inside `Err` so the caller
    /// drops it strictly outside any spinlock/mutex.
    #[cfg_attr(feature = "remote", allow(dead_code))]
    pub(crate) fn allocate(
        &mut self,
        class: QuotaClass,
        expected_peer: Option<NodeId>,
        keepalive: Option<LocalStrongKeepalive>,
    ) -> Result<MessageId, (RequestError, Option<LocalStrongKeepalive>)> {
        self.allocate_inner(
            class,
            expected_peer,
            #[cfg(feature = "remote")]
            None,
            keepalive,
        )
    }

    #[cfg(feature = "remote")]
    pub(crate) fn allocate_with_nonce(
        &mut self,
        class: QuotaClass,
        expected_peer: Option<NodeId>,
        expected_peer_nonce: Option<crate::id::InstanceNonce>,
        keepalive: Option<LocalStrongKeepalive>,
    ) -> Result<MessageId, (RequestError, Option<LocalStrongKeepalive>)> {
        self.allocate_inner(class, expected_peer, expected_peer_nonce, keepalive)
    }

    fn allocate_inner(
        &mut self,
        class: QuotaClass,
        expected_peer: Option<NodeId>,
        #[cfg(feature = "remote")] expected_peer_nonce: Option<crate::id::InstanceNonce>,
        keepalive: Option<LocalStrongKeepalive>,
    ) -> Result<MessageId, (RequestError, Option<LocalStrongKeepalive>)> {
        match class {
            QuotaClass::User | QuotaClass::Scheduled => {
                if self.user_active + self.scheduled_active >= self.user_limit {
                    return Err((RequestError::TooManyPendingRequests, keepalive));
                }
            }
            QuotaClass::Internal => {
                if self.internal_active >= self.internal_limit {
                    return Err((RequestError::TooManyPendingRequests, keepalive));
                }
            }
        }

        // System-wide atomic quota check before mutating endpoint state.
        if let Err(err) = self.system_quota.try_acquire(class) {
            return Err((err, keepalive));
        }

        let slot = PendingSlot {
            quota_class: class,
            quota_released: false,
            expected_peer,
            #[cfg(feature = "remote")]
            expected_peer_nonce,
            outcome: None,
            waker: None,
            timeout: None,
            delivery_timer: None,
            keepalive,
        };
        let id = match self.slab.insert(slot) {
            Ok(id) => id,
            Err(mut rejected_slot) => {
                self.system_quota.release(class);
                return Err((
                    RequestError::TooManyPendingRequests,
                    rejected_slot.keepalive.take(),
                ));
            }
        };

        match class {
            QuotaClass::User => self.user_active += 1,
            QuotaClass::Scheduled => self.scheduled_active += 1,
            QuotaClass::Internal => self.internal_active += 1,
        }
        Ok(id)
    }

    /// Reserves one shared endpoint + system user quota slot for an external
    /// non-request consumer (e.g., `ScopedActor` monitor/node-monitor) so
    /// requests and monitors share the exact per-endpoint user limit (SPEC §9.2).
    pub(crate) fn try_reserve_external_user_slot(&mut self) -> Result<(), RequestError> {
        if self.user_active + self.scheduled_active >= self.user_limit {
            return Err(RequestError::TooManyPendingRequests);
        }
        self.system_quota.try_acquire(QuotaClass::User)?;
        self.user_active += 1;
        Ok(())
    }

    /// Releases one shared endpoint + system user quota slot previously
    /// reserved via [`Self::try_reserve_external_user_slot`].
    pub(crate) fn release_external_user_slot(&mut self) {
        debug_assert!(self.user_active > 0, "external user quota underflow");
        self.user_active = self.user_active.saturating_sub(1);
        self.system_quota.release(QuotaClass::User);
    }

    /// Attaches a timeout timer handle to an active pending slot, returning any
    /// displaced or unattached [`Scheduled`] handle so the caller can invoke
    /// `.cancel()` strictly **outside** locks/spinlocks.
    #[must_use]
    pub(crate) fn attach_timeout(
        &mut self,
        id: MessageId,
        timeout: Scheduled,
    ) -> Option<Scheduled> {
        if let Some(slot) = self.slab.get_mut(id)
            && slot.outcome.is_none()
        {
            return slot.timeout.replace(timeout);
        }
        Some(timeout)
    }

    /// Attaches a delayed-request dispatch timer handle to an active slot,
    /// returning any displaced or unattached [`Scheduled`] handle so the caller
    /// can invoke `.cancel()` strictly **outside** locks/spinlocks.
    #[must_use]
    pub(crate) fn attach_delivery_timer(
        &mut self,
        id: MessageId,
        timer: Scheduled,
    ) -> Option<Scheduled> {
        if let Some(slot) = self.slab.get_mut(id)
            && slot.outcome.is_none()
        {
            return slot.delivery_timer.replace(timer);
        }
        Some(timer)
    }

    /// Completes a pending slot with `outcome` (first-come wins).
    ///
    /// - Late/stale-generation/unknown `MessageId`s are discarded in O(1)
    ///   without touching quota.
    /// - When `inbound_remote_peer` is `Some(peer)`, strictly verifies
    ///   `slot.expected_peer == Some(peer)` before accepting the response.
    /// - Immediately releases quota, detaches timers and strong keepalive, and
    ///   returns the waiter's [`Waker`] to be woken outside the lock.
    pub(crate) fn complete(
        &mut self,
        id: MessageId,
        inbound_remote_peer: Option<NodeId>,
        outcome: Result<Box<dyn Any + Send>, RequestError>,
    ) -> CompleteOutcome {
        self.complete_with_nonce(
            id,
            inbound_remote_peer,
            #[cfg(feature = "remote")]
            None,
            outcome,
        )
    }

    pub(crate) fn complete_with_nonce(
        &mut self,
        id: MessageId,
        inbound_remote_peer: Option<NodeId>,
        #[cfg(feature = "remote")] inbound_remote_nonce: Option<crate::id::InstanceNonce>,
        outcome: Result<Box<dyn Any + Send>, RequestError>,
    ) -> CompleteOutcome {
        let Some(slot) = self.slab.get_mut(id) else {
            // Late, stale-generation, or already-cancelled response -> O(1) discard outside lock.
            return CompleteOutcome {
                waker: None,
                _released: ReleasedResources::discarded(outcome),
            };
        };

        if let Some(remote_peer) = inbound_remote_peer
            && slot.expected_peer != Some(remote_peer)
        {
            let warn = MismatchWarn::Peer {
                id,
                expected: slot.expected_peer,
                got: remote_peer,
            };
            return CompleteOutcome {
                waker: None,
                _released: ReleasedResources::discarded_with_warn(outcome, warn),
            };
        }

        #[cfg(feature = "remote")]
        if inbound_remote_peer.is_some()
            && let Some(expected_nonce) = slot.expected_peer_nonce
            && inbound_remote_nonce != Some(expected_nonce)
        {
            let warn = MismatchWarn::Nonce {
                id,
                expected: expected_nonce,
                got: inbound_remote_nonce,
            };
            return CompleteOutcome {
                waker: None,
                _released: ReleasedResources::discarded_with_warn(outcome, warn),
            };
        }

        if slot.outcome.is_some() {
            // Race between normal reply and timeout/bounce -> first-come wins; drop outside lock.
            return CompleteOutcome {
                waker: None,
                _released: ReleasedResources::discarded(outcome),
            };
        }

        if matches!(outcome, Err(RequestError::Timeout)) {
            crate::telemetry::record_request_timeout();
        }
        slot.outcome = Some(outcome);
        if self.track_ready_ids {
            self.ready_ids.push_back(id);
        }
        let waker = slot.waker.take();
        let released = slot.take_completion_resources();
        // Release quota immediately upon terminal completion (SPEC §5.1).
        let quota_class = slot.quota_class;
        let already_released = slot.quota_released;
        slot.quota_released = true;
        if !already_released {
            match quota_class {
                QuotaClass::User => {
                    debug_assert!(self.user_active > 0);
                    self.user_active = self.user_active.saturating_sub(1);
                }
                QuotaClass::Scheduled => {
                    debug_assert!(self.scheduled_active > 0);
                    self.scheduled_active = self.scheduled_active.saturating_sub(1);
                }
                QuotaClass::Internal => {
                    debug_assert!(self.internal_active > 0);
                    self.internal_active = self.internal_active.saturating_sub(1);
                }
            }
            self.system_quota.release(quota_class);
        }

        CompleteOutcome {
            waker,
            _released: released,
        }
    }

    #[inline]
    fn remove_ready_id(&mut self, id: MessageId) {
        if !self.track_ready_ids || self.ready_ids.is_empty() {
            return;
        }
        if self.slab.len() == 0 {
            self.ready_ids.clear();
            if self.ready_ids.capacity() > SLAB_IDLE_SHRINK_THRESHOLD {
                self.ready_ids.shrink_to(SLAB_IDLE_RETAIN_SLOTS);
            }
            return;
        }
        if self.ready_ids.front() == Some(&id) {
            self.ready_ids.pop_front();
        } else if self.ready_ids.back() == Some(&id) {
            self.ready_ids.pop_back();
        } else if let Some(pos) = self.ready_ids.iter().rposition(|&x| x == id) {
            self.ready_ids.remove(pos);
        }
    }

    /// Harvests an already-completed pending slot without registering or cloning
    /// any [`Waker`] when still pending (`R4-PERF-03`).
    pub(crate) fn try_take_ready_slot(&mut self, id: MessageId) -> Option<PollSlotOutcome> {
        let is_ready = match self.slab.get(id) {
            Some(slot) => slot.outcome.is_some(),
            None => return Some(PollSlotOutcome::Cancelled),
        };
        if !is_ready {
            return None;
        }
        let mut slot = self
            .slab
            .remove(id)
            .expect("slot verified present just above");
        self.remove_ready_id(id);
        self.release_quota_for_slot(&mut slot);
        let outcome = slot
            .outcome
            .take()
            .expect("slot outcome verified Some just above");
        let released = slot.take_resources();
        Some(PollSlotOutcome::Ready {
            outcome,
            _released: released,
        })
    }

    /// Scans `ready_ids` in-place under a single lock and harvests the first
    /// completed slot matching any ID in `message_ids`, rotating valid unmatched
    /// ready IDs to the back in O(1) with zero temporary `Vec` allocation (`BLK-P3`).
    pub(crate) fn take_matching_ready_slot(
        &mut self,
        message_ids: &[MessageId],
    ) -> Option<(usize, PollSlotOutcome)> {
        if !self.track_ready_ids || self.ready_ids.is_empty() || message_ids.is_empty() {
            return None;
        }
        let initial_len = self.ready_ids.len();
        for _ in 0..initial_len {
            let ready_mid = self.ready_ids.pop_front()?;
            if let Some(idx) = message_ids.iter().position(|&m| m == ready_mid) {
                let is_ready = match self.slab.get(ready_mid) {
                    Some(slot) => slot.outcome.is_some(),
                    None => return Some((idx, PollSlotOutcome::Cancelled)),
                };
                if is_ready {
                    let mut slot = self
                        .slab
                        .remove(ready_mid)
                        .expect("slot verified present just above");
                    self.release_quota_for_slot(&mut slot);
                    let outcome = slot
                        .outcome
                        .take()
                        .expect("slot outcome verified Some just above");
                    let released = slot.take_resources();
                    if self.slab.len() == 0
                        && self.ready_ids.capacity() > SLAB_IDLE_SHRINK_THRESHOLD
                    {
                        self.ready_ids.clear();
                        self.ready_ids.shrink_to(SLAB_IDLE_RETAIN_SLOTS);
                    }
                    return Some((
                        idx,
                        PollSlotOutcome::Ready {
                            outcome,
                            _released: released,
                        },
                    ));
                }
                continue;
            }
            if self
                .slab
                .get(ready_mid)
                .is_some_and(|s| s.outcome.is_some())
            {
                self.ready_ids.push_back(ready_mid);
            }
        }
        None
    }

    /// Polls a pending slot from [`crate::request::future::RequestFuture`] with
    /// a single slab lookup on the common `Pending` path (`REQ-P2`).
    pub(crate) fn poll_slot(&mut self, id: MessageId, cx: &mut Context<'_>) -> PollSlotOutcome {
        let Some(slot) = self.slab.get_mut(id) else {
            return PollSlotOutcome::Cancelled;
        };

        if slot.outcome.is_none() {
            let replaced_waker = match &mut slot.waker {
                Some(existing) if existing.will_wake(cx.waker()) => None,
                slot_waker => slot_waker.replace(cx.waker().clone()),
            };
            return PollSlotOutcome::Pending {
                _replaced_waker: replaced_waker,
            };
        }

        let mut slot = self
            .slab
            .remove(id)
            .expect("slot verified present just above");
        self.remove_ready_id(id);
        self.release_quota_for_slot(&mut slot);
        let outcome = slot
            .outcome
            .take()
            .expect("slot outcome verified Some just above");
        let released = slot.take_resources();
        PollSlotOutcome::Ready {
            outcome,
            _released: released,
        }
    }

    /// Cancels and removes a pending slot (called on `RequestFuture::drop` or
    /// immediate send failure), releasing quota, timers, and strong keepalive.
    pub(crate) fn cancel(&mut self, id: MessageId) -> ReleasedResources {
        let Some(mut slot) = self.slab.remove(id) else {
            return ReleasedResources::empty();
        };
        if slot.outcome.is_some() || self.slab.len() == 0 {
            self.remove_ready_id(id);
        }
        self.release_quota_for_slot(&mut slot);
        slot.take_resources()
    }

    /// Returns all active uncompleted `MessageId`s waiting on `peer` matching
    /// `scope` (`R2-BUG-02`, `W2-B12`) so peer disconnects, fast-restart
    /// incarnation reaps, and unbound lazy-dial/routed teardowns only fail
    /// requests belonging to the affected scope.
    #[cfg(feature = "remote")]
    pub(crate) fn pending_ids_for_peer_incarnation(
        &self,
        peer: NodeId,
        scope: PeerRequestFailScope,
    ) -> Vec<MessageId> {
        self.slab
            .iter()
            .filter_map(|(id, slot)| {
                if slot.expected_peer == Some(peer)
                    && slot.outcome.is_none()
                    && scope.matches(slot.expected_peer_nonce)
                {
                    Some(id)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Returns `true` if `id` is still awaiting a reply (used by shared
    /// fan-out timeout timers so already-completed slots never receive stale
    /// timeout envelopes, `REQ-P2`).
    #[inline]
    pub(crate) fn is_slot_pending(&self, id: MessageId) -> bool {
        self.slab.get(id).is_some_and(|slot| slot.outcome.is_none())
    }

    /// Returns all active uncompleted `MessageId`s across all targets (used on
    /// `ActorSystem::shutdown()` Step 5 after `TokioClock::stop()` so external
    /// `ScopedActor` / `sync_request` / `BlockingActor` waiters never hang).
    pub(crate) fn all_pending_ids(&self) -> Vec<MessageId> {
        self.slab
            .iter()
            .filter_map(|(id, slot)| {
                if slot.outcome.is_none() {
                    Some(id)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Cancels and drains every remaining slot (called on actor exit step 2 and `Drop`).
    pub(crate) fn clear_all(&mut self) -> Vec<ReleasedResources> {
        let slots = self.slab.drain_all();
        if !self.ready_ids.is_empty() {
            self.ready_ids.clear();
            if self.ready_ids.capacity() > SLAB_IDLE_SHRINK_THRESHOLD {
                self.ready_ids.shrink_to(SLAB_IDLE_RETAIN_SLOTS);
            }
        }
        let mut released = Vec::with_capacity(slots.len());
        for mut slot in slots {
            self.release_quota_for_slot(&mut slot);
            released.push(slot.take_resources());
        }
        released
    }

    /// Returns the number of slots currently stored in the table (including
    /// completed-but-unpolled slots).
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn stored_len(&self) -> usize {
        self.slab.len()
    }

    /// Returns the number of currently active (quota-holding) user requests.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn active_user(&self) -> usize {
        self.user_active
    }

    /// Returns the number of currently active (quota-holding) internal requests.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn active_internal(&self) -> usize {
        self.internal_active
    }
}

impl Drop for PendingTable {
    fn drop(&mut self) {
        let _ = self.clear_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_gen_slab_reuses_slots_and_rejects_stale_generations() {
        let sys_quota = Arc::new(SystemPendingQuota::new(1024));
        let mut table = PendingTable::new(64, Arc::clone(&sys_quota));

        let id1 = table.allocate(QuotaClass::User, None, None).unwrap();
        assert_eq!(id1.slot_index(), 0);
        assert_eq!(id1.generation(), 1);
        assert!(!id1.is_none());

        let _ = table.cancel(id1);
        assert_eq!(table.stored_len(), 0);

        // Next allocation reuses slot 0 with bumped generation 2!
        let id2 = table.allocate(QuotaClass::User, None, None).unwrap();
        assert_eq!(id2.slot_index(), 0);
        assert_eq!(id2.generation(), 2);
        assert_ne!(id1, id2);

        // Stale response for id1 MUST NOT complete id2!
        let _ = table.complete(id1, None, Ok(Box::new(999u32)));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(
            table.poll_slot(id2, &mut cx),
            PollSlotOutcome::Pending { .. }
        ));

        // Real response for id2 succeeds cleanly!
        let _ = table.complete(id2, None, Ok(Box::new(42u32)));
        match table.poll_slot(id2, &mut cx) {
            PollSlotOutcome::Ready { outcome, .. } => {
                assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), 42);
            }
            _ => panic!("expected Ready(42)"),
        }

        // Fill 32 concurrent entries, cancel all, verify zero quota leak.
        let mut ids = Vec::new();
        for _ in 0..32 {
            ids.push(table.allocate(QuotaClass::User, None, None).unwrap());
        }
        assert_eq!(table.active_user(), 32);
        assert_eq!(sys_quota.active_user(), 32);
        drop(table);
        assert_eq!(sys_quota.active_user(), 0);
    }

    #[test]
    fn endpoint_and_system_quotas_enforce_limits_and_preserve_internal_reserve() {
        let sys_quota = Arc::new(SystemPendingQuota::new(3));
        let mut t1 = PendingTable::new(2, Arc::clone(&sys_quota));
        let mut t2 = PendingTable::new(2, Arc::clone(&sys_quota));

        // t1 takes 2 user slots (hits endpoint limit = 2).
        let id1 = t1.allocate(QuotaClass::User, None, None).unwrap();
        let _id2 = t1.allocate(QuotaClass::User, None, None).unwrap();
        assert_eq!(
            t1.allocate(QuotaClass::User, None, None).unwrap_err().0,
            RequestError::TooManyPendingRequests
        );

        // t2 takes 1 user slot (hits system limit = 3).
        let _id3 = t2.allocate(QuotaClass::User, None, None).unwrap();
        assert_eq!(
            t2.allocate(QuotaClass::User, None, None).unwrap_err().0,
            RequestError::TooManyPendingRequests
        );

        // Even when BOTH endpoint & system user quotas are exhausted, Internal reserve STILL succeeds!
        let int_id = t1.allocate(QuotaClass::Internal, None, None).unwrap();
        assert_eq!(t1.active_internal(), 1);
        assert_eq!(sys_quota.active_internal(), 1);

        // Completing id1 releases user quota immediately (even before poll_slot removes the slot!).
        let _ = t1.complete(id1, None, Ok(Box::new(42u32)));
        assert_eq!(t1.active_user(), 1);
        assert_eq!(sys_quota.active_user(), 2);

        // Late duplicate completion does NOT touch quota or overwrite first outcome.
        let _ = t1.complete(id1, None, Err(RequestError::Timeout));
        assert_eq!(t1.active_user(), 1);
        assert_eq!(sys_quota.active_user(), 2);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match t1.poll_slot(id1, &mut cx) {
            PollSlotOutcome::Ready { outcome, .. } => {
                assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), 42);
            }
            _ => panic!("expected Ready(42)"),
        }

        let _ = t1.cancel(int_id);
        drop(t1);
        drop(t2);
        assert_eq!(sys_quota.active_total(), 0);
    }

    #[test]
    fn remote_peer_verification_blocks_spoofed_responses_and_accepts_matching_peer() {
        let sys_quota = Arc::new(SystemPendingQuota::new(64));
        let mut table = PendingTable::new(16, sys_quota);

        let id = table
            .allocate(QuotaClass::User, Some(NodeId(200)), None)
            .unwrap();

        // Wrong peer NodeId(300) is discarded!
        let _ = table.complete(id, Some(NodeId(300)), Ok(Box::new(999u32)));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(
            table.poll_slot(id, &mut cx),
            PollSlotOutcome::Pending { .. }
        ));

        // Matching peer NodeId(200) completes cleanly!
        let _ = table.complete(id, Some(NodeId(200)), Ok(Box::new(77u32)));
        match table.poll_slot(id, &mut cx) {
            PollSlotOutcome::Ready { outcome, .. } => {
                assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), 77);
            }
            _ => panic!("expected Ready(77)"),
        }
    }

    #[cfg(feature = "remote")]
    #[test]
    fn k_bug02_internal_quota_permit_enforces_cap_and_releases_on_drop() {
        let sys_quota = Arc::new(SystemPendingQuota::new(1));
        // User quota is saturated at 1, yet Internal reserve (`128 * 16 = 2,048`) stays isolated.
        sys_quota.try_acquire(QuotaClass::User).unwrap();
        assert_eq!(
            sys_quota.try_acquire(QuotaClass::User).unwrap_err(),
            RequestError::TooManyPendingRequests
        );

        let expected_cap = INTERNAL_RESERVED_PENDING_REQUESTS_PER_ENDPOINT * 16;
        let mut permits = Vec::with_capacity(expected_cap);
        for _ in 0..expected_cap {
            permits.push(sys_quota.try_acquire_internal_permit().unwrap());
        }
        assert_eq!(sys_quota.active_internal(), expected_cap);
        assert_eq!(
            sys_quota.try_acquire_internal_permit().err(),
            Some(RequestError::TooManyPendingRequests)
        );

        drop(permits);
        assert_eq!(sys_quota.active_internal(), 0);
        sys_quota.release(QuotaClass::User);
        assert_eq!(sys_quota.active_total(), 0);
    }

    #[test]
    fn blk_p3_take_matching_ready_slot_rotates_in_place_and_preserves_unmatched_ids_miri_safe() {
        let sys_quota = Arc::new(SystemPendingQuota::new(64));
        let mut table = PendingTable::new(32, Arc::clone(&sys_quota));
        table.enable_ready_queue();

        // Complete 4 background slots so they sit at the front of `ready_ids`.
        let mut bg = Vec::new();
        for i in 0..4u32 {
            let id = table.allocate(QuotaClass::User, None, None).unwrap();
            let _ = table.complete(id, None, Ok(Box::new(i)));
            bg.push(id);
        }
        // Allocate 3 fan-out slots and complete only the 2nd and 3rd.
        let f0 = table.allocate(QuotaClass::User, None, None).unwrap();
        let f1 = table.allocate(QuotaClass::User, None, None).unwrap();
        let f2 = table.allocate(QuotaClass::User, None, None).unwrap();
        let _ = table.complete(f1, None, Ok(Box::new(101u32)));
        let _ = table.complete(f2, None, Ok(Box::new(102u32)));

        // Non-matching subset returns None while preserving all 6 ready IDs.
        assert!(table.take_matching_ready_slot(&[f0]).is_none());

        // Matching subset harvests `f1` then `f2` via in-place rotation.
        let (idx1, out1) = table.take_matching_ready_slot(&[f0, f1, f2]).unwrap();
        assert_eq!(idx1, 1);
        match out1 {
            PollSlotOutcome::Ready { outcome, .. } => {
                assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), 101);
            }
            _ => panic!("expected Ready(101)"),
        }
        let (idx2, out2) = table.take_matching_ready_slot(&[f0, f2]).unwrap();
        assert_eq!(idx2, 1);
        match out2 {
            PollSlotOutcome::Ready { outcome, .. } => {
                assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), 102);
            }
            _ => panic!("expected Ready(102)"),
        }

        // Complete `f0` and harvest via `try_take_ready_slot`.
        let _ = table.complete(f0, None, Ok(Box::new(100u32)));
        match table.try_take_ready_slot(f0).unwrap() {
            PollSlotOutcome::Ready { outcome, .. } => {
                assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), 100);
            }
            _ => panic!("expected Ready(100)"),
        }

        // Every background ready slot MUST still be intact!
        for (i, id) in bg.into_iter().enumerate() {
            match table.try_take_ready_slot(id).unwrap() {
                PollSlotOutcome::Ready { outcome, .. } => {
                    assert_eq!(*outcome.unwrap().downcast::<u32>().unwrap(), i as u32);
                }
                _ => panic!("expected preserved background Ready({i})"),
            }
        }
        assert_eq!(table.stored_len(), 0);
        assert_eq!(sys_quota.active_total(), 0);
    }

    #[test]
    fn req_b2_slab_retired_saturated_tail_updates_compact_threshold_miri_safe() {
        // 1. Normal burst (> SLAB_IDLE_SHRINK_THRESHOLD = 128) shrinks back to
        //    SLAB_IDLE_RETAIN_SLOTS and advances `min_next_gen` to prevent ABA.
        let mut slab = SlotGenSlab::<u32>::new(0);
        let mut ids = Vec::with_capacity(150);
        for i in 0..150u32 {
            ids.push(slab.insert(i).unwrap());
        }
        assert!(slab.slots.capacity() > SLAB_IDLE_SHRINK_THRESHOLD);
        for id in ids {
            assert!(slab.remove(id).is_some());
        }
        assert_eq!(slab.len(), 0);
        assert_eq!(slab.slots.len(), SLAB_IDLE_RETAIN_SLOTS);
        assert!(slab.min_next_gen >= 2);
        assert_eq!(slab.compact_threshold as usize, SLAB_IDLE_SHRINK_THRESHOLD);

        // 2. Saturated (`u32::MAX`) slot at index 140 (> 128) is retained across
        //    compaction AND raises `compact_threshold >= slots.capacity()`, so
        //    subsequent idle `remove()`s on slot 0 do NOT re-trigger O(N) compaction!
        let mut ids2 = Vec::with_capacity(150);
        for i in 0..150u32 {
            ids2.push(slab.insert(i).unwrap());
        }
        slab.slots[140].generation = u32::MAX;
        let retired_id = MessageId::pack(140, 0, u32::MAX);
        for (idx, id) in ids2.into_iter().enumerate() {
            let remove_id = if idx == 140 { retired_id } else { id };
            assert!(slab.remove(remove_id).is_some());
        }
        assert_eq!(slab.len(), 0);
        assert_eq!(slab.slots.len(), 141);
        assert_eq!(slab.slots[140].generation, u32::MAX);
        assert!(
            slab.compact_threshold as usize >= slab.slots.capacity(),
            "compact_threshold ({}) must cover retained capacity ({}) to prevent per-remove O(N) compaction",
            slab.compact_threshold,
            slab.slots.capacity()
        );
        // Subsequent single-slot insert/remove reuses slot 0 cleanly without shrinking.
        let reused = slab.insert(777).unwrap();
        assert_eq!(reused.slot_index(), 0);
        assert_eq!(slab.remove(reused), Some(777));
        assert_eq!(slab.slots.len(), 141);
    }
}
