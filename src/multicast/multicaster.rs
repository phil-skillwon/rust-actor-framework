//! Local [`Multicaster<P>`] fan-out primitive and zero-allocation
//! [`BroadcastReport`].
//!
//! Design invariants (SPEC §11.2 & §11.4, Q69 & Q79):
//! - Holds **strong** [`ActorRef<P>`] handles to subscribers (matching CAF's
//!   strong group keepalive so background subscribers do not unexpectedly exit
//!   with `Unreachable`).
//! - Attaches lightweight `attach_on_terminate` atomic flags on `subscribe` so
//!   terminated subscribers are lazily compacted out without requiring the
//!   host to be an Actor or implement `on_watched_down`.
//! - Zero-clone fan-out via `Payload::Shared(Arc<P>)` and zero-allocation
//!   [`BroadcastReport`].

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::actor::{Actor, ActorRef, Context};
use crate::blocking::{BlockingActor, BlockingCtx};
use crate::error::SendError;
use crate::id::ActorAddr;
use crate::mailbox::{Envelope, MessageOrigin, Priority};
use crate::protocol::{BroadcastPayload, Payload, Protocol};
use crate::runtime::control_block::AttachmentId;

/// Stack-allocated, zero-heap-allocation aggregate report returned by
/// [`Multicaster`] fan-out operations.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct BroadcastReport {
    /// Number of subscribers whose mailbox / send queue accepted the message.
    pub accepted: usize,
    /// Number of subscribers skipped because their bounded mailbox or remote
    /// write queue was full.
    pub mailbox_full: usize,
    /// Number of subscribers skipped (and lazily pruned) because they had
    /// terminated or closed.
    pub closed: usize,
    /// Number of remote subscribers skipped because encoding or framing the
    /// broadcast payload failed (e.g. `FrameTooLarge` or unexported embedded
    /// `ActorRef`).
    pub encode_failed: usize,
}

struct MemberSlot<P: Protocol> {
    slot_id: u64,
    addr: ActorAddr,
    actor: ActorRef<P>,
    attachment_id: AttachmentId,
}

#[derive(Default)]
struct DeadTrackerSync {
    /// Slots whose `on_terminate` callback already incremented `dead_count`
    /// and have not yet been removed from `Multicaster::members`.
    fired_unclaimed: HashSet<u64>,
    /// Slots removed from `Multicaster::members` after `detach_on_terminate`
    /// returned `false` while their `on_terminate` callback was still in flight.
    /// When that callback executes, it consumes its entry here instead of
    /// incrementing `dead_count` (`BUG-03`).
    cancelled_in_flight: HashSet<u64>,
}

/// Shared dead-subscriber tracker preserving `GP1`'s zero per-member allocation
/// and lock-free `len()` / `is_empty()` / `push()` hot paths while closing the
/// in-flight `detach_on_terminate() == false` counter race (`BUG-03`).
struct DeadTracker {
    dead_count: AtomicUsize,
    sync: Mutex<DeadTrackerSync>,
}

impl DeadTracker {
    fn new() -> Self {
        Self {
            dead_count: AtomicUsize::new(0),
            sync: Mutex::new(DeadTrackerSync::default()),
        }
    }

    fn on_member_terminated(&self, slot_id: u64) {
        let mut st = self.sync.lock().unwrap_or_else(|p| p.into_inner());
        if st.cancelled_in_flight.remove(&slot_id) {
            return;
        }
        if st.fired_unclaimed.insert(slot_id) {
            self.dead_count.fetch_add(1, Ordering::Release);
        }
    }

    fn on_undetached_slot_removed(&self, slot_id: u64) {
        let mut st = self.sync.lock().unwrap_or_else(|p| p.into_inner());
        if st.fired_unclaimed.remove(&slot_id) {
            self.dead_count.fetch_sub(1, Ordering::Release);
        } else {
            st.cancelled_in_flight.insert(slot_id);
        }
    }

    /// Reconciles a batch of removed undetached slots under a single mutex
    /// acquisition and a single atomic decrement (`MC-P3`).
    fn on_undetached_slots_removed_batch(&self, slot_ids: &[u64]) {
        if slot_ids.is_empty() {
            return;
        }
        let mut st = self.sync.lock().unwrap_or_else(|p| p.into_inner());
        let mut dec = 0usize;
        for &slot_id in slot_ids {
            if st.fired_unclaimed.remove(&slot_id) {
                dec += 1;
            } else {
                st.cancelled_in_flight.insert(slot_id);
            }
        }
        if dec > 0 {
            self.dead_count.fetch_sub(dec, Ordering::Release);
        }
    }

    #[inline]
    fn dead_count(&self) -> usize {
        self.dead_count.load(Ordering::Acquire)
    }

    fn maybe_shrink(&self) {
        if self.dead_count.load(Ordering::Acquire) != 0 {
            return;
        }
        let mut st = self.sync.lock().unwrap_or_else(|p| p.into_inner());
        if st.fired_unclaimed.is_empty() && st.fired_unclaimed.capacity() > 64 {
            st.fired_unclaimed.shrink_to_fit();
        }
        if st.cancelled_in_flight.is_empty() && st.cancelled_in_flight.capacity() > 64 {
            st.cancelled_in_flight.shrink_to_fit();
        }
    }
}

/// Zero-allocation stack batcher amortizing `DeadTracker::sync` lock and
/// `dead_count` atomic updates across bulk dead-member compaction (`MC-P3`).
/// Auto-flushes on drop so `dead_count` remains accurate even on unwind.
struct UndetachedBatch<'a> {
    tracker: Option<&'a DeadTracker>,
    buf: [u64; 64],
    len: usize,
}

impl<'a> UndetachedBatch<'a> {
    #[inline]
    const fn new(tracker: Option<&'a DeadTracker>) -> Self {
        Self {
            tracker,
            buf: [0; 64],
            len: 0,
        }
    }

    #[inline]
    fn push(&mut self, slot_id: u64) {
        if self.tracker.is_none() {
            return;
        }
        self.buf[self.len] = slot_id;
        self.len += 1;
        if self.len == self.buf.len() {
            self.flush();
        }
    }

    #[inline]
    fn flush(&mut self) {
        if self.len > 0 {
            if let Some(tracker) = self.tracker {
                tracker.on_undetached_slots_removed_batch(&self.buf[..self.len]);
            }
            self.len = 0;
        }
    }
}

impl Drop for UndetachedBatch<'_> {
    #[inline]
    fn drop(&mut self) {
        self.flush();
    }
}

#[inline]
fn swap_remove_slot_parts<P: Protocol>(
    members: &mut Vec<MemberSlot<P>>,
    index: &mut Option<HashMap<ActorAddr, usize>>,
    pos: usize,
) -> MemberSlot<P> {
    let removed = members.swap_remove(pos);
    if let Some(map) = index.as_mut() {
        map.remove(&removed.addr);
        if pos < members.len() {
            map.insert(members[pos].addr, pos);
        }
    }
    removed
}

/// Subscriber count threshold above which `Multicaster` lazily builds an
/// `O(1)` address-to-slot index map, avoiding `O(N^2)` subscribe/unsubscribe
/// churn while keeping small groups (`<= 16`) zero-overhead and `const fn new()`.
const INDEX_PROMOTE_THRESHOLD: usize = 16;

/// Hysteresis threshold below which `Multicaster` drops its auxiliary index map
/// to reclaim memory after bulk unsubscriptions (`GP4`).
const INDEX_DEMOTE_THRESHOLD: usize = INDEX_PROMOTE_THRESHOLD / 2;

/// Embeddable single-protocol multicast fan-out container holding strong
/// [`ActorRef<P>`] subscriber references with automatic lazy termination cleanup
/// and zero-residue revocable termination hooks.
///
/// Can live inside any `Actor`, `BlockingActor`, or ordinary non-actor Rust
/// struct without adding an extra actor hop.
///
/// # Example
///
/// ```rust
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::sync::{Arc, Mutex};
/// use std::time::Duration;
/// use raf::prelude::*;
///
/// #[derive(Debug)]
/// struct PriceTick(u64);
///
/// #[derive(Debug)]
/// struct GetCount;
///
/// #[derive(Debug, Protocol)]
/// #[protocol(name = "doc.multicaster.ticks")]
/// enum TickProto {
///     #[broadcast]
///     Tick(PriceTick),
///     #[request(reply = usize)]
///     GetCount(GetCount),
/// }
///
/// struct Listener(Arc<Mutex<Vec<u64>>>);
/// impl Actor for Listener { type Protocol = TickProto; }
/// impl TickProtoHandler for Listener {
///     fn handle_tick(&mut self, _ctx: &mut Context<Self>, msg: &PriceTick) {
///         self.0.lock().unwrap().push(msg.0);
///     }
///     fn handle_get_count(&mut self, _ctx: &mut Context<Self>, _msg: GetCount) -> usize {
///         self.0.lock().unwrap().len()
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig {
///     worker_threads: Some(1),
///     ..Default::default()
/// }).unwrap();
/// sys.block_on(async {
///     let log = Arc::new(Mutex::new(Vec::new()));
///     let sub = sys.spawn_ready(Listener(Arc::clone(&log))).await.unwrap();
///
///     let mut mc = Multicaster::<TickProto>::new();
///     assert!(mc.subscribe(sub.clone()));
///     let report = mc.push_msg(PriceTick(42));
///     assert_eq!(report.accepted, 1);
///
///     let count = sys
///         .async_client()
///         .mail(GetCount)
///         .request(&sub, Duration::from_secs(5))
///         .await
///         .unwrap();
///     assert_eq!(count, 1);
///     assert_eq!(*log.lock().unwrap(), vec![42]);
///     assert!(mc.unsubscribe(sub.addr()));
///     assert!(mc.is_empty());
/// });
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct Multicaster<P: Protocol> {
    members: Vec<MemberSlot<P>>,
    index: Option<HashMap<ActorAddr, usize>>,
    next_slot_id: u64,
    /// Lazily allocated single shared dead-member tracker updated by each
    /// member's `attach_on_terminate` callback and reconciled whenever a slot
    /// whose callback could not be detached is removed. Eliminates per-member
    /// `Arc<AtomicBool>` allocations and pointer chasing during fan-out while
    /// keeping `len()` / `is_empty()` strictly `O(1)` lock-free, `new()`
    /// `const fn` (`GP1`), and immune to premature decrements when a callback
    /// is already in flight (`BUG-03`).
    dead_tracker: Option<Arc<DeadTracker>>,
}

impl<P: Protocol> Multicaster<P> {
    /// Creates an empty `Multicaster<P>`.
    #[inline]
    pub const fn new() -> Self {
        Self {
            members: Vec::new(),
            index: None,
            next_slot_id: 1,
            dead_tracker: None,
        }
    }

    #[inline]
    fn find_slot(&self, addr: ActorAddr) -> Option<usize> {
        if let Some(ref map) = self.index {
            map.get(&addr).copied()
        } else {
            self.members.iter().position(|m| m.addr == addr)
        }
    }

    /// Removes `members[pos]` via `swap_remove` and keeps `self.index` consistent in O(1).
    #[inline]
    fn swap_remove_slot(&mut self, pos: usize) -> MemberSlot<P> {
        swap_remove_slot_parts(&mut self.members, &mut self.index, pos)
    }

    /// Removes `members[pos]`, revokes its termination hook, and reconciles
    /// `dead_tracker` if the callback had already been drained by termination.
    /// Returns `true` if the hook was still live and revoked cleanly.
    #[inline]
    fn remove_slot_and_detach(&mut self, pos: usize) -> (MemberSlot<P>, bool) {
        let removed = self.swap_remove_slot(pos);
        let was_detached = removed.actor.detach_on_terminate(removed.attachment_id);
        if !was_detached && let Some(ref tracker) = self.dead_tracker {
            tracker.on_undetached_slot_removed(removed.slot_id);
        }
        (removed, was_detached)
    }

    fn ensure_index(&mut self) {
        if self.index.is_none() && self.members.len() >= INDEX_PROMOTE_THRESHOLD {
            let mut map = HashMap::with_capacity(self.members.len() * 2);
            for (idx, slot) in self.members.iter().enumerate() {
                map.insert(slot.addr, idx);
            }
            self.index = Some(map);
        }
    }

    /// Reclaims over-allocated `members` / `index` capacity after bulk removal
    /// with hysteresis to avoid allocation oscillation (`GP4`).
    fn maybe_shrink(&mut self) {
        if let Some(ref tracker) = self.dead_tracker {
            tracker.maybe_shrink();
        }
        let len = self.members.len();
        if len == 0 {
            self.index = None;
            if self.members.capacity() > 64 {
                self.members.shrink_to_fit();
            }
            return;
        }
        if len <= INDEX_DEMOTE_THRESHOLD && self.index.is_some() {
            self.index = None;
        }
        if self.members.capacity() >= 128 && len.saturating_mul(4) <= self.members.capacity() {
            self.members.shrink_to(len.saturating_mul(2).max(16));
        }
        if let Some(ref mut map) = self.index
            && map.capacity() >= 128
            && map.len().saturating_mul(4) <= map.capacity()
        {
            map.shrink_to(map.len().saturating_mul(2).max(32));
        }
    }

    /// Subscribes `member` to this multicaster, returning `true` if newly added
    /// or `false` if already subscribed, already closed (including during
    /// `on_exit`), or already terminated (`G1`).
    ///
    /// Keeps `member` strongly alive until unsubscribed, dropped, or `member`
    /// terminates via `quit`/`kill`/panic/shutdown.
    pub fn subscribe(&mut self, member: ActorRef<P>) -> bool {
        if member.is_closed() {
            return false;
        }
        let addr = member.addr();
        if let Some(pos) = self.find_slot(addr) {
            if !self.members[pos].actor.is_closed() {
                return false;
            }
            let _ = self.remove_slot_and_detach(pos);
        }

        let slot_id = self.next_slot_id;
        self.next_slot_id = self.next_slot_id.wrapping_add(1).max(1);
        let tracker_for_cb = Arc::clone(
            self.dead_tracker
                .get_or_insert_with(|| Arc::new(DeadTracker::new())),
        );
        let attachment_id = member.attach_on_terminate(move |_| {
            tracker_for_cb.on_member_terminated(slot_id);
        });
        if attachment_id.is_none() {
            // `attach_on_terminate` ran the callback synchronously before
            // returning `AttachmentId::NONE`; reclaim the recorded slot.
            if let Some(ref tracker) = self.dead_tracker {
                tracker.on_undetached_slot_removed(slot_id);
            }
            return false;
        }
        // Reject actors that entered `on_exit` (`CLOSED_BIT` set) concurrently
        // right before `attach_on_terminate` (`G1`).
        if member.is_closed() {
            if !member.detach_on_terminate(attachment_id)
                && let Some(ref tracker) = self.dead_tracker
            {
                tracker.on_undetached_slot_removed(slot_id);
            }
            return false;
        }

        let new_idx = self.members.len();
        self.members.push(MemberSlot {
            slot_id,
            addr,
            actor: member,
            attachment_id,
        });
        if let Some(ref mut map) = self.index {
            map.insert(addr, new_idx);
        } else if self.members.len() >= INDEX_PROMOTE_THRESHOLD {
            self.ensure_index();
        }
        true
    }

    /// Removes the subscriber with address `addr` and revokes its termination
    /// hook immediately (zero-residue cleanup), returning `true` if present
    /// and still live.
    pub fn unsubscribe(&mut self, addr: ActorAddr) -> bool {
        if let Some(pos) = self.find_slot(addr) {
            let (removed, was_detached) = self.remove_slot_and_detach(pos);
            let was_live = was_detached && !removed.actor.is_closed();
            self.maybe_shrink();
            was_live
        } else {
            false
        }
    }

    /// Immediately compacts all closed/terminated subscribers out of this
    /// multicaster, releasing their strong references and shrinking excess
    /// buffer capacity, returning the number of pruned slots (`GP4`, `MC-P3`).
    pub fn prune(&mut self) -> usize {
        if self.members.is_empty() {
            return 0;
        }
        let dead = self
            .dead_tracker
            .as_ref()
            .map_or(0usize, |t| t.dead_count());
        // When at least half the table is already dead, drop the auxiliary
        // index up front to avoid `2 * dead` per-slot HashMap churn during
        // `swap_remove`, then rebuild once if enough live members survive (`MC-P3`).
        let dropped_index = self.index.is_some() && dead.saturating_mul(2) >= self.members.len();
        if dropped_index {
            self.index = None;
        }
        let mut pruned = 0usize;
        {
            let mut batch = UndetachedBatch::new(self.dead_tracker.as_deref());
            let mut i = 0;
            while i < self.members.len() {
                if self.members[i].actor.is_closed() {
                    let removed = swap_remove_slot_parts(&mut self.members, &mut self.index, i);
                    if !removed.actor.detach_on_terminate(removed.attachment_id) {
                        batch.push(removed.slot_id);
                    }
                    pruned += 1;
                } else {
                    i += 1;
                }
            }
        }
        if dropped_index && self.members.len() >= INDEX_PROMOTE_THRESHOLD {
            self.ensure_index();
        }
        if pruned > 0 {
            self.maybe_shrink();
        }
        pruned
    }

    /// Returns the number of currently live subscribers in `O(1)` (`GP1`).
    #[inline]
    pub fn len(&self) -> usize {
        let dead = self
            .dead_tracker
            .as_ref()
            .map_or(0usize, |t| t.dead_count());
        self.members.len().saturating_sub(dead)
    }

    /// Returns `true` if there are no live subscribers in `O(1)` (`GP1`).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Broadcasts a `#[broadcast]`-typed message outside an actor context
    /// (`sender = None`, `broadcaster = None`, `Priority::Normal`), wrapping it
    /// in a single `Arc<P>` for zero-clone local fan-out.
    #[inline]
    pub fn push_msg<B: BroadcastPayload<P>>(&mut self, msg: B) -> BroadcastReport {
        self.push(msg.into_shared_protocol())
    }

    /// Broadcasts a `#[broadcast]`-typed message at [`Priority::High`] outside
    /// an actor context (`sender = None`, `broadcaster = None`, `G2`).
    #[inline]
    pub fn push_msg_urgent<B: BroadcastPayload<P>>(&mut self, msg: B) -> BroadcastReport {
        self.push_urgent(msg.into_shared_protocol())
    }

    /// Broadcasts a `#[broadcast]`-typed message from inside an event-based
    /// actor, setting `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())`.
    #[inline]
    pub fn push_msg_from<A: Actor, B: BroadcastPayload<P>>(
        &mut self,
        ctx: &Context<A>,
        msg: B,
    ) -> BroadcastReport {
        self.push_from(ctx, msg.into_shared_protocol())
    }

    /// Broadcasts a `#[broadcast]`-typed message at [`Priority::High`] from
    /// inside an event-based actor (`G2`).
    #[inline]
    pub fn push_msg_urgent_from<A: Actor, B: BroadcastPayload<P>>(
        &mut self,
        ctx: &Context<A>,
        msg: B,
    ) -> BroadcastReport {
        self.push_urgent_from(ctx, msg.into_shared_protocol())
    }

    /// Broadcasts a `#[broadcast]`-typed message from inside a `BlockingActor`,
    /// recording `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())` (`GP4`).
    #[inline]
    pub fn push_msg_from_blocking<A: BlockingActor, B: BroadcastPayload<P>>(
        &mut self,
        ctx: &BlockingCtx<A>,
        msg: B,
    ) -> BroadcastReport {
        self.push_from_blocking(ctx, msg.into_shared_protocol())
    }

    /// Broadcasts a `#[broadcast]`-typed message at [`Priority::High`] from
    /// inside a `BlockingActor`, recording `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())` (`MC-API-1`).
    #[inline]
    pub fn push_msg_urgent_from_blocking<A: BlockingActor, B: BroadcastPayload<P>>(
        &mut self,
        ctx: &BlockingCtx<A>,
        msg: B,
    ) -> BroadcastReport {
        self.push_urgent_from_blocking(ctx, msg.into_shared_protocol())
    }

    /// Broadcasts a pre-wrapped `Arc<P>` outside an actor context
    /// (`sender = None`, `broadcaster = None`, `Priority::Normal`).
    #[inline]
    pub fn push(&mut self, msg: Arc<P>) -> BroadcastReport {
        self.push_internal(msg, None, MessageOrigin::Direct, Priority::Normal)
    }

    /// Broadcasts a pre-wrapped `Arc<P>` at [`Priority::High`] outside an actor
    /// context (`sender = None`, `broadcaster = None`, `G2`).
    #[inline]
    pub fn push_urgent(&mut self, msg: Arc<P>) -> BroadcastReport {
        self.push_internal(msg, None, MessageOrigin::Direct, Priority::High)
    }

    /// Broadcasts a pre-wrapped `Arc<P>` from inside an event-based actor,
    /// recording `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())`.
    #[inline]
    pub fn push_from<A: Actor>(&mut self, ctx: &Context<A>, msg: Arc<P>) -> BroadcastReport {
        let addr = ctx.self_addr();
        self.push_internal(
            msg,
            Some(addr),
            MessageOrigin::Multicast { broadcaster: addr },
            Priority::Normal,
        )
    }

    /// Broadcasts a pre-wrapped `Arc<P>` at [`Priority::High`] from inside an
    /// event-based actor (`G2`).
    #[inline]
    pub fn push_urgent_from<A: Actor>(&mut self, ctx: &Context<A>, msg: Arc<P>) -> BroadcastReport {
        let addr = ctx.self_addr();
        self.push_internal(
            msg,
            Some(addr),
            MessageOrigin::Multicast { broadcaster: addr },
            Priority::High,
        )
    }

    /// Broadcasts a pre-wrapped `Arc<P>` from inside a `BlockingActor`,
    /// recording `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())`.
    #[inline]
    pub fn push_from_blocking<A: BlockingActor>(
        &mut self,
        ctx: &BlockingCtx<A>,
        msg: Arc<P>,
    ) -> BroadcastReport {
        let addr = ctx.self_addr();
        self.push_internal(
            msg,
            Some(addr),
            MessageOrigin::Multicast { broadcaster: addr },
            Priority::Normal,
        )
    }

    /// Broadcasts a pre-wrapped `Arc<P>` at [`Priority::High`] from inside a
    /// `BlockingActor` (`G2`).
    #[inline]
    pub fn push_urgent_from_blocking<A: BlockingActor>(
        &mut self,
        ctx: &BlockingCtx<A>,
        msg: Arc<P>,
    ) -> BroadcastReport {
        let addr = ctx.self_addr();
        self.push_internal(
            msg,
            Some(addr),
            MessageOrigin::Multicast { broadcaster: addr },
            Priority::High,
        )
    }

    /// Internal fan-out entry preserving an explicit logical `sender`,
    /// `origin`, and `priority` (used by `BroadcastActor` to keep the original
    /// publisher's `sender` and `.urgent()` priority while recording itself as
    /// `broadcaster`).
    pub(crate) fn push_internal(
        &mut self,
        msg: Arc<P>,
        sender: Option<ActorAddr>,
        origin: MessageOrigin,
        priority: Priority,
    ) -> BroadcastReport {
        let mut report = BroadcastReport::default();
        if !msg.is_broadcast_variant() {
            log::error!(
                "Multicaster rejected non-#[broadcast] variant on protocol `{}` (SPEC §11.2)",
                P::WIRE_NAME
            );
            return report;
        }
        if self.members.is_empty() {
            return report;
        }

        // Single-encode remote broadcast cache: serializes `msg` at most ONCE
        // per local `ActorSystem` instance across all N remote proxy subscribers
        // (zero-allocation single-slot fast path; spills lazily to a small Vec
        // only when proxies from multiple ActorSystems appear interleaved).
        #[cfg(feature = "remote")]
        enum CachedRemoteEntry {
            Encoded {
                variant_id: crate::id::VariantId,
                body: crate::remote::proxy::PreencodedBroadcastBody,
            },
            CodecFailed,
        }
        #[cfg(feature = "remote")]
        enum RemoteCache {
            Empty,
            Single(usize, CachedRemoteEntry),
            Multi(Vec<(usize, CachedRemoteEntry)>),
        }
        #[cfg(feature = "remote")]
        impl RemoteCache {
            #[inline]
            fn get(&self, key: usize) -> Option<&CachedRemoteEntry> {
                match self {
                    Self::Empty => None,
                    Self::Single(k, entry) => (*k == key).then_some(entry),
                    Self::Multi(entries) => entries.iter().find(|(k, _)| *k == key).map(|(_, e)| e),
                }
            }

            fn insert(&mut self, key: usize, entry: CachedRemoteEntry) {
                match self {
                    Self::Empty => *self = Self::Single(key, entry),
                    Self::Single(_, _) => {
                        let prev = std::mem::replace(self, Self::Empty);
                        if let Self::Single(k0, e0) = prev {
                            *self = Self::Multi(vec![(k0, e0), (key, entry)]);
                        }
                    }
                    Self::Multi(entries) => entries.push((key, entry)),
                }
            }
        }
        #[cfg(feature = "remote")]
        let mut remote_cache = RemoteCache::Empty;

        // Fast-path skip of per-member dead checks when zero termination
        // callbacks have fired (`GP1`); if a member closed mid-flight,
        // `push_envelope` / `encode_broadcast_body` / `send_preencoded_one_way`
        // still detects it immediately and evicts the slot cleanly.
        let dead = self
            .dead_tracker
            .as_ref()
            .map_or(0usize, |t| t.dead_count());
        let has_dead = dead > 0;
        let dropped_index = self.index.is_some() && dead.saturating_mul(2) >= self.members.len();
        if dropped_index {
            self.index = None;
        }
        let mut msg = Some(msg);
        {
            let mut batch = UndetachedBatch::new(self.dead_tracker.as_deref());
            let mut i = 0;
            while i < self.members.len() {
                if has_dead && self.members[i].actor.is_closed() {
                    report.closed += 1;
                    let removed = swap_remove_slot_parts(&mut self.members, &mut self.index, i);
                    if !removed.actor.detach_on_terminate(removed.attachment_id) {
                        batch.push(removed.slot_id);
                    }
                    continue;
                }

                #[cfg(feature = "remote")]
                if let Some(proxy) = self.members[i].actor.remote_proxy() {
                    let sys_key = proxy.local_system_key();
                    if remote_cache.get(sys_key).is_none() {
                        let has_broadcaster = origin.broadcaster().is_some();
                        let has_source_node =
                            sender.is_some_and(|s| s.node_id != proxy.local_node_id());
                        let msg_ref = msg.as_ref().expect("broadcast Arc still owned");
                        match proxy.encode_broadcast_body(msg_ref, has_broadcaster, has_source_node)
                        {
                            Ok((variant_id, body)) => {
                                remote_cache.insert(
                                    sys_key,
                                    CachedRemoteEntry::Encoded { variant_id, body },
                                );
                            }
                            Err(crate::remote::proxy::RemoteEncodeError::Codec(_err)) => {
                                remote_cache.insert(sys_key, CachedRemoteEntry::CodecFailed);
                            }
                            Err(crate::remote::proxy::RemoteEncodeError::Send(send_err)) => {
                                match send_err {
                                    SendError::MailboxFull | SendError::WriteQueueFull => {
                                        report.mailbox_full += 1;
                                        i += 1;
                                    }
                                    SendError::ActorStopped
                                    | SendError::ProxyUnreachable
                                    | SendError::ActorUnpublished
                                    | SendError::NoRouteToReceivingNode
                                    | SendError::SystemShutdown => {
                                        report.closed += 1;
                                        let removed = swap_remove_slot_parts(
                                            &mut self.members,
                                            &mut self.index,
                                            i,
                                        );
                                        if !removed.actor.detach_on_terminate(removed.attachment_id)
                                        {
                                            batch.push(removed.slot_id);
                                        }
                                    }
                                }
                                continue;
                            }
                        }
                    }

                    let send_res = match remote_cache
                        .get(sys_key)
                        .expect("cache entry inserted above")
                    {
                        CachedRemoteEntry::Encoded { variant_id, body } => proxy
                            .send_preencoded_one_way(sender, origin, priority, *variant_id, body),
                        CachedRemoteEntry::CodecFailed => {
                            // Even when payload encoding already failed for this
                            // ActorSystem, still evict and count proxies that are
                            // already closed or whose system has shut down (`MC-B2`).
                            if proxy.is_closed() || proxy.is_system_shutdown() {
                                report.closed += 1;
                                let removed =
                                    swap_remove_slot_parts(&mut self.members, &mut self.index, i);
                                if !removed.actor.detach_on_terminate(removed.attachment_id) {
                                    batch.push(removed.slot_id);
                                }
                                continue;
                            }
                            // Codec failure (e.g. FrameTooLarge or unpublished ActorRef):
                            // do NOT evict healthy remote subscribers from the group, and
                            // report accurately under `encode_failed` rather than `mailbox_full`.
                            report.encode_failed += 1;
                            i += 1;
                            continue;
                        }
                    };

                    match send_res {
                        Ok(()) => {
                            report.accepted += 1;
                            i += 1;
                        }
                        Err(crate::remote::proxy::RemoteEncodeError::Codec(_)) => {
                            report.encode_failed += 1;
                            i += 1;
                        }
                        Err(crate::remote::proxy::RemoteEncodeError::Send(
                            SendError::MailboxFull | SendError::WriteQueueFull,
                        )) => {
                            report.mailbox_full += 1;
                            i += 1;
                        }
                        Err(crate::remote::proxy::RemoteEncodeError::Send(
                            SendError::ActorStopped
                            | SendError::ProxyUnreachable
                            | SendError::ActorUnpublished
                            | SendError::NoRouteToReceivingNode
                            | SendError::SystemShutdown,
                        )) => {
                            report.closed += 1;
                            let removed =
                                swap_remove_slot_parts(&mut self.members, &mut self.index, i);
                            if !removed.actor.detach_on_terminate(removed.attachment_id) {
                                batch.push(removed.slot_id);
                            }
                        }
                    }
                    continue;
                }

                let target_addr = self.members[i].addr;
                // Move the original `Arc<P>` directly into the final local slot to
                // avoid an unnecessary `Arc::clone` + `Arc::drop` atomic RMW pair (`GP5`).
                let shared = if i + 1 == self.members.len() {
                    msg.take().expect("broadcast Arc still owned")
                } else {
                    Arc::clone(msg.as_ref().expect("broadcast Arc still owned"))
                };
                let env = Envelope::one_way(sender, priority, origin, Payload::Shared(shared));

                match self.members[i].actor.push_envelope(env) {
                    Ok(_) => {
                        report.accepted += 1;
                        i += 1;
                    }
                    Err((SendError::MailboxFull | SendError::WriteQueueFull, undelivered)) => {
                        report.mailbox_full += 1;
                        undelivered.discard_on_close(target_addr);
                        i += 1;
                    }
                    Err((
                        SendError::ActorStopped
                        | SendError::ProxyUnreachable
                        | SendError::ActorUnpublished
                        | SendError::NoRouteToReceivingNode
                        | SendError::SystemShutdown,
                        undelivered,
                    )) => {
                        report.closed += 1;
                        undelivered.discard_on_close(target_addr);
                        let removed = swap_remove_slot_parts(&mut self.members, &mut self.index, i);
                        if !removed.actor.detach_on_terminate(removed.attachment_id) {
                            batch.push(removed.slot_id);
                        }
                    }
                }
            }
        }

        if dropped_index && self.members.len() >= INDEX_PROMOTE_THRESHOLD {
            self.ensure_index();
        }
        if report.closed > 0 {
            self.maybe_shrink();
        }
        report
    }
}

impl<P: Protocol> Drop for Multicaster<P> {
    fn drop(&mut self) {
        for slot in self.members.drain(..) {
            slot.actor.detach_on_terminate(slot.attachment_id);
        }
    }
}

impl<P: Protocol> Default for Multicaster<P> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Protocol> std::fmt::Debug for Multicaster<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Multicaster")
            .field("protocol", &P::WIRE_NAME)
            .field("live_members", &self.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{ActorId, CodecId, NodeId, ProtocolId, ProtocolVersion};
    use crate::mailbox::WakeSlot;
    use crate::protocol::stable_protocol_id;
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::control_block::HostAnchor;

    #[derive(Debug)]
    enum McProto {
        Tick,
    }

    impl Protocol for McProto {
        const WIRE_NAME: &'static str = "raf.test.multicaster.proto";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = Self;
        fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
            match payload {
                Payload::Owned(v) => v,
                Payload::Shared(_) => Self::Tick,
            }
        }
        fn is_broadcast_variant(&self) -> bool {
            true
        }
    }

    #[test]
    fn multicaster_subscribe_unsubscribe_and_drop_leave_zero_terminate_hooks() {
        let addr = ActorAddr::new(NodeId(1), ActorId(200));
        let (strong, _anchor) =
            HostAnchor::<McProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let member = ActorRef::from_local(strong);
        let hdr = member.local_weak_header();

        let mut mc = Multicaster::<McProto>::new();
        for _ in 0..10_000 {
            assert!(mc.subscribe(member.clone()));
            assert_eq!(hdr.on_terminate_len(), 1);
            assert!(mc.unsubscribe(addr));
            assert_eq!(hdr.on_terminate_len(), 0);
        }

        // Dropping Multicaster with active subscribers detaches all hooks.
        assert!(mc.subscribe(member.clone()));
        assert_eq!(hdr.on_terminate_len(), 1);
        drop(mc);
        assert_eq!(hdr.on_terminate_len(), 0);
    }

    #[test]
    fn g1_subscribe_rejects_closed_actor_in_on_exit_without_leaking_hooks() {
        let addr = ActorAddr::new(NodeId(1), ActorId(201));
        let (strong, anchor) =
            HostAnchor::<McProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let member = ActorRef::from_local(strong);
        let hdr = member.local_weak_header();

        // Simulate `on_exit` window: `CLOSED_BIT` set while `terminated_reason` is still `None`.
        anchor.header().mark_closed();
        assert!(member.is_closed());

        let mut mc = Multicaster::<McProto>::new();
        assert!(!mc.subscribe(member.clone()));
        assert_eq!(mc.len(), 0);
        assert!(mc.is_empty());
        assert_eq!(hdr.on_terminate_len(), 0);

        // Already-subscribed member entering `on_exit` is cleanly rejected on
        // `unsubscribe` (returns `false`) and detaches its hook without drifting `dead_count`.
        let addr2 = ActorAddr::new(NodeId(1), ActorId(202));
        let (strong2, anchor2) =
            HostAnchor::<McProto, ()>::allocate(addr2, None, WakeSlot::new_async(), ());
        let member2 = ActorRef::from_local(strong2);
        let hdr2 = member2.local_weak_header();
        assert!(mc.subscribe(member2.clone()));
        assert_eq!(mc.len(), 1);
        anchor2.header().mark_closed();
        assert!(!mc.unsubscribe(addr2));
        assert_eq!(hdr2.on_terminate_len(), 0);
        assert_eq!(mc.len(), 0);
        assert_eq!(mc.dead_tracker.as_ref().map_or(0, |t| t.dead_count()), 0);
    }

    #[test]
    fn gp1_gp4_gp5_shared_dead_count_o1_len_prune_shrink_and_last_arc_move() {
        let mut mc = Multicaster::<McProto>::new();
        let mut anchors = Vec::with_capacity(256);
        let mut refs = Vec::with_capacity(256);
        for i in 0..256u64 {
            let addr = ActorAddr::new(NodeId(1), ActorId(300 + i));
            let (strong, anchor) =
                HostAnchor::<McProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
            let r = ActorRef::from_local(strong);
            assert!(mc.subscribe(r.clone()));
            anchors.push(anchor);
            refs.push(r);
        }
        assert_eq!(mc.len(), 256);
        assert!(mc.index.is_some());

        // Terminate 250 subscribers: `len()` MUST drop to 6 in O(1) without calling `push()`.
        for anchor in anchors.iter().take(250) {
            anchor.header().mark_closed();
            anchor
                .header()
                .notify_terminated(&crate::error::ExitReason::Normal);
        }
        assert_eq!(mc.len(), 6);
        assert!(!mc.is_empty());

        // `prune()` removes all 250 dead slots, resets `dead_count` to 0, demotes
        // `index`, and shrinks excess Vec capacity (`GP4`).
        let pruned = mc.prune();
        assert_eq!(pruned, 250);
        assert_eq!(mc.len(), 6);
        assert_eq!(mc.members.len(), 6);
        assert!(mc.index.is_none());
        assert!(mc.members.capacity() <= 64);
        assert_eq!(mc.dead_tracker.as_ref().map_or(0, |t| t.dead_count()), 0);

        let report = mc.push(Arc::new(McProto::Tick));
        assert_eq!(report.accepted, 6);
        assert_eq!(report.closed, 0);

        // Unsubscribe down to 1 live subscriber and verify GP5 moves the sole
        // `Arc<McProto>` directly without an extra `Arc::clone`!
        for r in &refs[250..255] {
            assert!(mc.unsubscribe(r.addr()));
        }
        assert_eq!(mc.len(), 1);
        let msg = Arc::new(McProto::Tick);
        let weak = Arc::downgrade(&msg);
        let report_last = mc.push(msg);
        assert_eq!(report_last.accepted, 1);
        assert_eq!(
            weak.strong_count(),
            1,
            "GP5: final local subscriber must receive original Arc without extra clone"
        );
    }

    #[test]
    fn bug03_shared_dead_tracker_handles_in_flight_terminate_callback_without_underflow() {
        use std::sync::mpsc;

        // Exercise BOTH `unsubscribe()` and `prune()` while subscriber A is
        // already dead (`dead_count == 1`) and subscriber B has already passed
        // `attachments.take()` inside `notify_terminated` (so `detach_on_terminate`
        // returns `false`) but has NOT yet executed `Multicaster`'s callback.
        for use_prune in [false, true] {
            let mut mc = Multicaster::<McProto>::new();

            let addr_a = ActorAddr::new(NodeId(1), ActorId(401));
            let (strong_a, anchor_a) =
                HostAnchor::<McProto, ()>::allocate(addr_a, None, WakeSlot::new_async(), ());
            let sub_a = ActorRef::from_local(strong_a);

            let addr_b = ActorAddr::new(NodeId(1), ActorId(402));
            let (strong_b, anchor_b) =
                HostAnchor::<McProto, ()>::allocate(addr_b, None, WakeSlot::new_async(), ());
            let sub_b = ActorRef::from_local(strong_b);

            assert!(mc.subscribe(sub_a));

            // Install a deterministic barrier callback BEFORE subscribing `sub_b`
            // so `notify_terminated` drains BOTH callbacks atomically and blocks
            // strictly before `Multicaster`'s callback executes!
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let _barrier_id = sub_b.attach_on_terminate(move |_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            assert!(mc.subscribe(sub_b));
            assert_eq!(mc.len(), 2);

            // Subscriber A terminates completely (`dead_count == 1`).
            anchor_a.header().mark_closed();
            anchor_a
                .header()
                .notify_terminated(&crate::error::ExitReason::Normal);
            assert_eq!(mc.len(), 1);
            assert!(!mc.is_empty());

            // Subscriber B starts terminating on another thread and pauses after
            // draining its attachment list but before running `Multicaster`'s hook.
            let b_thread = std::thread::spawn(move || {
                anchor_b.header().mark_closed();
                anchor_b
                    .header()
                    .notify_terminated(&crate::error::ExitReason::Normal);
            });
            entered_rx.recv().unwrap();

            if use_prune {
                // `prune()` sees both closed slots (`A` already fired, `B` in-flight).
                assert_eq!(mc.prune(), 2);
            } else {
                // `unsubscribe(B)` removes only `B`; dead `A` still occupies `members`.
                assert!(!mc.unsubscribe(addr_b));
            }

            // CRITICAL `BUG-03` assertion: while `B`'s callback is still blocked
            // in flight, `len()` MUST immediately be `0` and `is_empty()` MUST be
            // `true` (never `1` / `false` due to premature `dead_count` underflow!).
            assert_eq!(
                mc.len(),
                0,
                "BUG-03 (use_prune={use_prune}): len() must be 0 with 0 live subscribers"
            );
            assert!(
                mc.is_empty(),
                "BUG-03 (use_prune={use_prune}): is_empty() must be true with 0 live subscribers"
            );

            // Release `B`'s delayed termination callback and join cleanly.
            release_tx.send(()).unwrap();
            b_thread.join().unwrap();

            assert_eq!(mc.len(), 0);
            assert!(mc.is_empty());

            if !use_prune {
                assert_eq!(mc.prune(), 1);
            }
            let tracker = mc.dead_tracker.as_ref().expect("tracker initialized");
            assert_eq!(tracker.dead_count(), 0);
            let sync = tracker.sync.lock().unwrap();
            assert!(
                sync.fired_unclaimed.is_empty(),
                "BUG-03: fired_unclaimed must drain cleanly"
            );
            assert!(
                sync.cancelled_in_flight.is_empty(),
                "BUG-03: cancelled_in_flight must drain cleanly once delayed callback runs"
            );
        }
    }

    #[test]
    fn mc_p3_batch_prune_and_push_compact_rebuild_and_demote_index_with_in_flight_callbacks() {
        use std::sync::mpsc;

        // 1. 200 dead + 20 live: `prune()` drops the auxiliary index up front,
        //    batch-reconciles DeadTracker (crossing multiple 64-slot batches),
        //    rebuilds the index because 20 >= INDEX_PROMOTE_THRESHOLD, and keeps
        //    in-flight callbacks race-free.
        let mut mc = Multicaster::<McProto>::new();
        let mut live_anchors = Vec::with_capacity(20);
        let mut live_refs = Vec::with_capacity(20);
        for i in 0..20u64 {
            let addr = ActorAddr::new(NodeId(1), ActorId(500 + i));
            let (strong, anchor) =
                HostAnchor::<McProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
            let r = ActorRef::from_local(strong);
            assert!(mc.subscribe(r.clone()));
            live_anchors.push(anchor);
            live_refs.push(r);
        }

        let mut dead_anchors = Vec::with_capacity(200);
        for i in 0..200u64 {
            let addr = ActorAddr::new(NodeId(1), ActorId(600 + i));
            let (strong, anchor) =
                HostAnchor::<McProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
            let r = ActorRef::from_local(strong);
            assert!(mc.subscribe(r));
            dead_anchors.push(anchor);
        }

        // One extra dying actor whose `on_terminate` callback is paused in flight.
        let addr_inflight = ActorAddr::new(NodeId(1), ActorId(999));
        let (strong_inf, anchor_inf) =
            HostAnchor::<McProto, ()>::allocate(addr_inflight, None, WakeSlot::new_async(), ());
        let ref_inf = ActorRef::from_local(strong_inf);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let _barrier = ref_inf.attach_on_terminate(move |_| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        assert!(mc.subscribe(ref_inf));
        assert_eq!(mc.len(), 221);
        assert!(mc.index.is_some());

        for a in &dead_anchors {
            a.header().mark_closed();
            a.header()
                .notify_terminated(&crate::error::ExitReason::Normal);
        }
        let inf_thread = std::thread::spawn(move || {
            anchor_inf.header().mark_closed();
            anchor_inf
                .header()
                .notify_terminated(&crate::error::ExitReason::Normal);
        });
        entered_rx.recv().unwrap();

        assert_eq!(mc.prune(), 201);
        assert_eq!(mc.len(), 20);
        assert_eq!(mc.members.len(), 20);
        assert!(
            mc.index.is_some(),
            "MC-P3: index must be rebuilt when >= INDEX_PROMOTE_THRESHOLD live members remain"
        );
        for r in &live_refs {
            assert!(mc.find_slot(r.addr()).is_some());
        }

        release_tx.send(()).unwrap();
        inf_thread.join().unwrap();

        let tracker = Arc::clone(mc.dead_tracker.as_ref().expect("tracker present"));
        assert_eq!(tracker.dead_count(), 0);
        {
            let st = tracker.sync.lock().unwrap();
            assert!(st.fired_unclaimed.is_empty());
            assert!(st.cancelled_in_flight.is_empty());
        }

        // 2. Kill 16 of the 20 remaining live members and verify `push()` compacts
        //    all 16 in batch, demotes `index` (4 <= 8), and delivers to the 4 survivors.
        for a in live_anchors.iter().take(16) {
            a.header().mark_closed();
            a.header()
                .notify_terminated(&crate::error::ExitReason::Normal);
        }
        let rep = mc.push(Arc::new(McProto::Tick));
        assert_eq!(rep.closed, 16);
        assert_eq!(rep.accepted, 4);
        assert_eq!(mc.len(), 4);
        assert!(mc.index.is_none());
        assert_eq!(tracker.dead_count(), 0);
    }

    #[cfg(feature = "remote")]
    #[test]
    fn mc_b2_and_mc_b3_codec_failed_evicts_closed_proxy_and_detached_body_enforces_overhead() {
        use bytes::Bytes;
        use std::sync::mpsc;

        use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
        use crate::config::ActorSystemConfig;
        use crate::error::{ActorError, ErrorCode, ExitReason};
        use crate::id::{ExportGeneration, ProtocolId, ProtocolVersion, VariantId};
        use crate::remote::proxy::{PreencodedBroadcastBody, RemoteEncodeError};
        use crate::runtime::ActorSystem;

        #[derive(Clone, Debug)]
        struct BytesProto(Bytes);

        impl Protocol for BytesProto {
            const WIRE_NAME: &'static str = "raf.test.mc_b2_b3.bytes";
            const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
            const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
            const CODEC_ID: CodecId = CodecId::RAF_BINARY;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(s) => (*s).clone(),
                }
            }
            fn is_broadcast_variant(&self) -> bool {
                true
            }
            fn encode_remote_variant(
                &self,
                dst: &mut bytes::BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
            }
            fn remote_wire_encode_plan(&self) -> crate::codec::WireEncodePlan {
                <Self as RemoteProtocol>::encode_plan(self)
            }
        }

        impl RemoteProtocol for BytesProto {
            fn encode_plan(msg: &Self) -> crate::codec::WireEncodePlan {
                msg.0.wire_encode_plan()
            }
            fn encode_variant(
                msg: &Self,
                dst: &mut bytes::BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                if Bytes::MAY_DETACH_TAIL && ctx.can_detach_tail() {
                    msg.0.wire_encode_tail(dst, ctx)?;
                } else {
                    msg.0.wire_encode(dst, ctx)?;
                }
                ctx.check_frame_budget(dst)?;
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _vid: VariantId,
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self(Bytes::wire_decode(src, ctx)?))
            }
        }

        let sys = ActorSystem::new(ActorSystemConfig {
            worker_threads: Some(1),
            max_frame_size: 20_480, // 20 KiB
            ..Default::default()
        })
        .unwrap();

        let mk_connecting_proxy = |actor_id: u64| {
            let wire = crate::codec::WireActorRef {
                addr: ActorAddr::new(NodeId::new(99_001), ActorId::new(actor_id)),
                protocol_id: BytesProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: crate::AdvertisedEndpoint::tcp("127.0.0.1:9".parse().unwrap()),
                advertised_host: None,
            };
            sys.remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy::<BytesProto>(
                    &sys,
                    wire,
                    BytesProto::encode_variant,
                )
                .unwrap()
                .0
        };

        // 1. MC-B3 + MC-P1: verify exact overhead cap (20_480 - 46 = 20_434 max body)
        //    and zero-copy Detached encoding for >= 16 KiB Bytes.
        let p_probe = mk_connecting_proxy(1);
        let rp_probe = p_probe.remote_proxy().expect("remote proxy");

        // 16 KiB Bytes -> body = 4 + 16_384 = 16_388 <= 20_434 -> Detached!
        let big = Bytes::from(vec![0xABu8; 16 * 1024]);
        let (vid, body) = rp_probe
            .encode_broadcast_body(&BytesProto(big.clone()), false, false)
            .ok()
            .expect("16 KiB detached broadcast must succeed");
        assert_eq!(vid, VariantId::new(1));
        match body {
            PreencodedBroadcastBody::Detached { prefix, tail } => {
                assert_eq!(prefix.as_ref(), &(16 * 1024u32).to_le_bytes());
                assert_eq!(tail.as_ptr(), big.as_ptr(), "MC-P1: tail must be zero-copy");
            }
            PreencodedBroadcastBody::Contiguous(_) => {
                panic!("MC-P1: >= 16 KiB trailing Bytes must use Detached broadcast body");
            }
        }

        // Exact boundary: 20_480 - 46 (direct no broadcaster/no source_node) - 4 (len) = 20_430.
        assert!(
            rp_probe
                .encode_broadcast_body(&BytesProto(Bytes::from(vec![0u8; 20_430])), false, false)
                .is_ok()
        );
        // +1 byte (20_431): total wire = 20_481 > 20_480, even though body (20_435) < 20_480!
        match rp_probe.encode_broadcast_body(
            &BytesProto(Bytes::from(vec![0u8; 20_431])),
            false,
            false,
        ) {
            Err(RemoteEncodeError::Codec(err)) => assert_eq!(err.code, ErrorCode::FrameTooLarge),
            _ => panic!("MC-B3: must reject body exceeding max_frame_size - wire_overhead"),
        }
        // With broadcaster (+16 B) and source_node (+8 B): max data = 20_430 - 24 = 20_406.
        assert!(
            rp_probe
                .encode_broadcast_body(&BytesProto(Bytes::from(vec![0u8; 20_406])), true, true)
                .is_ok()
        );
        assert!(matches!(
            rp_probe.encode_broadcast_body(&BytesProto(Bytes::from(vec![0u8; 20_407])), true, true),
            Err(RemoteEncodeError::Codec(err)) if err.code == ErrorCode::FrameTooLarge
        ));

        // 2. MC-B2: when `CodecFailed` is cached on `sys_key`, a subsequent closed
        //    proxy whose `on_terminate` callback is still in flight (`has_dead == false`)
        //    MUST be counted under `report.closed` and evicted, NOT `report.encode_failed`!
        let p_live = mk_connecting_proxy(10);
        let p_dying = mk_connecting_proxy(11);
        let pcb_dying = p_dying.try_remote_pcb().expect("remote pcb");

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let _barrier = p_dying.attach_on_terminate(move |_| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });

        let mut mc = Multicaster::<BytesProto>::new();
        assert!(mc.subscribe(p_live));
        assert!(mc.subscribe(p_dying));
        assert_eq!(mc.len(), 2);

        // Terminate `p_dying` on a background thread so `closed_fast == true` while
        // `Multicaster`'s `on_terminate` callback is blocked (`dead_count == 0`, `has_dead == false`).
        let term_thread = std::thread::spawn(move || {
            pcb_dying.terminate(ExitReason::RemoteLinkUnreachable);
        });
        entered_rx.recv().unwrap();

        let rep = mc.push(Arc::new(BytesProto(Bytes::from(vec![0xFFu8; 21_000]))));
        assert_eq!(
            rep,
            BroadcastReport {
                accepted: 0,
                mailbox_full: 0,
                closed: 1,
                encode_failed: 1,
            },
            "MC-B2: closed second proxy under cached CodecFailed must be evicted and counted as closed"
        );
        assert_eq!(mc.len(), 1);

        release_tx.send(()).unwrap();
        term_thread.join().unwrap();

        assert_eq!(mc.len(), 1);
        // 3. MC-P1: verify a `Connecting` proxy accepts a >= 16 KiB Detached broadcast
        //    cleanly (flattening into its pre-connect queue without error).
        let rep_conn_detached = mc.push(Arc::new(BytesProto(Bytes::from(vec![0x55u8; 16 * 1024]))));
        assert_eq!(rep_conn_detached.accepted, 1);
        assert_eq!(rep_conn_detached.encode_failed, 0);

        let tracker = mc.dead_tracker.as_ref().expect("tracker present");
        assert_eq!(tracker.dead_count(), 0);
        {
            let st = tracker.sync.lock().unwrap();
            assert!(st.fired_unclaimed.is_empty());
            assert!(st.cancelled_in_flight.is_empty());
        }

        drop(mc);
        drop(p_probe);
        sys.shutdown_blocking().unwrap();
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn mc_b1_indirect_next_hop_never_returns_direct_connection() {
        use crate::DeterministicIdentityGenerator;
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::id::ApplicationId;
        use crate::runtime::ActorSystem;

        let mk = |nid: u64, nonce: u64| {
            ActorSystem::new(ActorSystemConfig {
                application_id: ApplicationId::new(0x710B),
                worker_threads: Some(1),
                allow_indirect_routing: true,
                node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
                ..Default::default()
            })
            .unwrap()
        };
        let node_a = mk(961, 9610);
        let node_b = mk(962, 9620);
        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        node_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();

        // Direct connection exists: `get_routed_next_hop_connection` returns it,
        // while `get_indirect_next_hop_connection` MUST return `None` so callers
        // never wrap a direct peer send in `ReservedRouted (0xFF)` (`MC-B1`).
        assert!(
            node_a
                .remote_manager()
                .get_routed_next_hop_connection(&node_a, node_b.node_id())
                .is_some()
        );
        assert!(
            node_a
                .remote_manager()
                .get_indirect_next_hop_connection(&node_a, node_b.node_id())
                .is_none()
        );

        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }
}
