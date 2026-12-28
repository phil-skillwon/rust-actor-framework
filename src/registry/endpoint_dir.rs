//! Weak-referenced, 64-shard local endpoint directory (`EndpointDirectory`).
//!
//! Tracks every live local endpoint (`Actor`, `BlockingActor`, `Probe`,
//! `AsyncClient`, `ScopedActor`) by [`ActorId`] using strictly **weak**
//! references so it NEVER prevents [`crate::ExitReason::Unreachable`] GC.
//!
//! Serves two roles (SPEC §10.1 / Q74):
//! 1. Powers `ActorSystem::find::<P>(addr)` for local actor handles (validating
//!    both `P::PROTOCOL_ID` and concrete `TypeId::of::<P>()` via zero-allocation
//!    [`LocalWeakHeader::try_upgrade_typed`] and never matching external endpoints).
//! 2. Powers inbound remote `ResponseOk`/`ResponseErr` delivery in M4 (S23)
//!    even for private unexported actors and external endpoints, executing all
//!    response deliveries and drops strictly OUTSIDE shard locks to prevent
//!    re-entrancy self-deadlocks.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering, fence};
use std::sync::{Arc, RwLock};

use crate::actor::ActorRef;
use crate::actor::context::LocalRequesterCell;
use crate::error::RequestError;
use crate::id::ActorId;
#[cfg(feature = "remote")]
use crate::id::NodeId;
use crate::mailbox::{Priority, ResponseEnvelope};
use crate::protocol::Protocol;
#[cfg(feature = "remote")]
use crate::request::pending::PeerRequestFailScope;
use crate::runtime::control_block::LocalWeakHeader;

const ENDPOINT_DIR_SHARDS: usize = 64;

#[repr(align(64))]
struct CachePadded<T>(T);

/// Type-erased weak response delivery target stored for inbound response routing.
#[allow(dead_code)]
pub(crate) trait ResponseEndpoint: Send + Sync + 'static {
    fn deliver_response(&self, resp: ResponseEnvelope) -> bool;

    #[cfg(feature = "remote")]
    fn fail_requests_for_peer_incarnation(
        &self,
        peer: NodeId,
        scope: PeerRequestFailScope,
        error: RequestError,
    );

    fn fail_all_pending(&self, error: RequestError);
}

enum EndpointEntry {
    /// Typed local actor (`EventActor`, `BlockingActor`, `ActorCompanion`, or `Probe<P>`).
    /// Zero heap allocation beyond the map entry itself.
    TypedActor(LocalWeakHeader),
    /// Protocol-less external endpoint (`AsyncClient` or `ScopedActor`).
    /// Never returned by `system.find::<P>(addr)`.
    External {
        response_target: Arc<dyn ResponseEndpoint>,
    },
}

enum ActiveRequesterEntry {
    Typed(LocalWeakHeader, Arc<LocalRequesterCell>),
    External(Arc<dyn ResponseEndpoint>),
}

struct EndpointShardState {
    endpoints: HashMap<ActorId, EndpointEntry>,
    /// Shard-local secondary index tracking ONLY endpoints in this shard that
    /// have initialized a [`LocalRequesterCell`] or registered as an external
    /// client (`AsyncClient` / `ScopedActor`), eliminating global write-lock
    /// contention and nested locks while keeping disconnect/shutdown sweeps
    /// `O(K_active_requesters)` (`P3`, `REG-P1`).
    active_requesters: HashMap<ActorId, ActiveRequesterEntry>,
    /// High-water marks since last shrink so empty-shard reclamation is not
    /// fooled by hashbrown tombstones lowering `HashMap::capacity()` (`REG-P1`).
    peak_endpoints: usize,
    peak_requesters: usize,
}

struct EndpointShardInner {
    state: RwLock<EndpointShardState>,
    endpoint_count: AtomicUsize,
    requester_count: AtomicUsize,
}

type ActiveRequesterSnapshot = (
    Vec<(LocalWeakHeader, Arc<LocalRequesterCell>)>,
    Vec<Arc<dyn ResponseEndpoint>>,
);

type EndpointShard = CachePadded<EndpointShardInner>;

/// Sharded weak-reference directory of all live local endpoints in an [`crate::ActorSystem`].
///
/// Every shard is self-contained (zero nested locks, zero global contention):
/// `shards[idx].state` protects both `endpoints` and `active_requesters` for
/// that shard, and per-shard atomic counters make `len()`, `active_requester_len()`,
/// and empty-shard skipping completely lock-free (`REG-P1`).
pub(crate) struct EndpointDirectory {
    shards: Box<[EndpointShard; ENDPOINT_DIR_SHARDS]>,
}

impl EndpointDirectory {
    pub(crate) fn new() -> Self {
        let mut v = Vec::with_capacity(ENDPOINT_DIR_SHARDS);
        for _ in 0..ENDPOINT_DIR_SHARDS {
            v.push(CachePadded(EndpointShardInner {
                state: RwLock::new(EndpointShardState {
                    endpoints: HashMap::new(),
                    active_requesters: HashMap::new(),
                    peak_endpoints: 0,
                    peak_requesters: 0,
                }),
                endpoint_count: AtomicUsize::new(0),
                requester_count: AtomicUsize::new(0),
            }));
        }
        let shards = v
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exact shard count"));
        Self { shards }
    }

    #[inline]
    fn shard(&self, actor_id: ActorId) -> &EndpointShardInner {
        // Fibonacci multiply-shift maps any `u64` into `0..64` (top 6 bits).
        let idx = (actor_id.as_u64().wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize;
        &self.shards[idx].0
    }

    /// Registers a typed local actor using ONLY its weak control-block header
    /// (zero extra `Box` allocation).
    #[inline]
    pub(crate) fn register_actor(&self, actor_id: ActorId, response_target: LocalWeakHeader) {
        let registered_requester = {
            let shard = self.shard(actor_id);
            let mut st = shard.state.write().unwrap_or_else(|p| p.into_inner());
            let had_req = if let Some(req_arc) = response_target.requester_arc() {
                st.active_requesters.insert(
                    actor_id,
                    ActiveRequesterEntry::Typed(response_target.clone(), req_arc),
                );
                let req_len = st.active_requesters.len();
                st.peak_requesters = st.peak_requesters.max(req_len);
                shard.requester_count.store(req_len, Ordering::Release);
                true
            } else {
                false
            };
            st.endpoints
                .insert(actor_id, EndpointEntry::TypedActor(response_target));
            let ep_len = st.endpoints.len();
            st.peak_endpoints = st.peak_endpoints.max(ep_len);
            shard.endpoint_count.store(ep_len, Ordering::Release);
            had_req
        };
        if registered_requester {
            // Pair with `snapshot_active_requesters`'s leading `fence(SeqCst)` so
            // a subsequent `is_shutting_down()` / `conn.is_closed()` Acquire load
            // cannot both miss shutdown/close AND have the sweep skip this shard
            // via `requester_count.load(Acquire) == 0` on weak-memory CPUs (`REG-B4`).
            fence(Ordering::SeqCst);
        }
    }

    /// Lazily records a typed local actor in its shard's `active_requesters`
    /// on first [`LocalRequesterCell`] initialization under a single shard
    /// write lock (`P3`, `REG-P1`).
    pub(crate) fn register_active_requester(
        &self,
        actor_id: ActorId,
        response_target: LocalWeakHeader,
        requester: Arc<LocalRequesterCell>,
    ) {
        let inserted = {
            let shard = self.shard(actor_id);
            let mut st = shard.state.write().unwrap_or_else(|p| p.into_inner());
            if !st.endpoints.contains_key(&actor_id) {
                false
            } else {
                st.active_requesters.insert(
                    actor_id,
                    ActiveRequesterEntry::Typed(response_target, requester),
                );
                let req_len = st.active_requesters.len();
                st.peak_requesters = st.peak_requesters.max(req_len);
                shard.requester_count.store(req_len, Ordering::Release);
                true
            }
        };
        if inserted {
            // Symmetric Dekker fence paired with `snapshot_active_requesters` (`REG-B4`).
            fence(Ordering::SeqCst);
        }
    }

    /// Registers a protocol-less external endpoint (`AsyncClient` / `ScopedActor`)
    /// using ONLY weak references under a single shard write lock (`REG-P1`).
    #[allow(dead_code)]
    pub(crate) fn register_external<E: ResponseEndpoint>(&self, actor_id: ActorId, target: E) {
        let response_target: Arc<dyn ResponseEndpoint> = Arc::new(target);
        {
            let shard = self.shard(actor_id);
            let mut st = shard.state.write().unwrap_or_else(|p| p.into_inner());
            st.active_requesters.insert(
                actor_id,
                ActiveRequesterEntry::External(Arc::clone(&response_target)),
            );
            st.endpoints
                .insert(actor_id, EndpointEntry::External { response_target });
            let req_len = st.active_requesters.len();
            let ep_len = st.endpoints.len();
            st.peak_requesters = st.peak_requesters.max(req_len);
            st.peak_endpoints = st.peak_endpoints.max(ep_len);
            shard.requester_count.store(req_len, Ordering::Release);
            shard.endpoint_count.store(ep_len, Ordering::Release);
        }
        // Symmetric Dekker fence paired with `snapshot_active_requesters` (`REG-B4`).
        fence(Ordering::SeqCst);
    }

    /// Removes `actor_id` when the endpoint exits (dropping any removed entry
    /// strictly outside the shard lock and reclaiming oversized empty map
    /// capacity after spikes, `P3`, `REG-P1`).
    #[inline]
    pub(crate) fn remove(&self, actor_id: ActorId) {
        let (removed, removed_req) = {
            let shard = self.shard(actor_id);
            let mut st = shard.state.write().unwrap_or_else(|p| p.into_inner());
            let removed = st.endpoints.remove(&actor_id);
            let had_requester = match &removed {
                Some(EndpointEntry::External { .. }) => true,
                Some(EndpointEntry::TypedActor(hdr)) => hdr.requester().is_some(),
                None => false,
            };
            let removed_req = if had_requester {
                let r = st.active_requesters.remove(&actor_id);
                if r.is_some() {
                    if st.active_requesters.is_empty() && st.peak_requesters > 32 {
                        st.active_requesters.shrink_to_fit();
                        st.peak_requesters = 0;
                    }
                    shard
                        .requester_count
                        .store(st.active_requesters.len(), Ordering::Release);
                }
                r
            } else {
                None
            };
            if removed.is_some() {
                if st.endpoints.is_empty() && st.peak_endpoints > 64 {
                    st.endpoints.shrink_to_fit();
                    st.peak_endpoints = 0;
                }
                shard
                    .endpoint_count
                    .store(st.endpoints.len(), Ordering::Release);
            }
            (removed, removed_req)
        };
        drop(removed_req);
        drop(removed);
    }

    /// Looks up a live local actor by `actor_id`, verifying `P::PROTOCOL_ID`
    /// and concrete `TypeId::of::<P>()` and upgrading its weak handle.
    ///
    /// Returns `None` if absent, protocol-mismatched, external (`AsyncClient` /
    /// `ScopedActor`), or already exiting (`upgrade() == None`).
    pub(crate) fn find<P: Protocol>(&self, actor_id: ActorId) -> Option<ActorRef<P>> {
        let st = self
            .shard(actor_id)
            .state
            .read()
            .unwrap_or_else(|p| p.into_inner());
        match st.endpoints.get(&actor_id)? {
            EndpointEntry::TypedActor(weak_header) => weak_header
                .try_upgrade_typed::<P>()
                .map(ActorRef::from_local),
            EndpointEntry::External { .. } => None,
        }
    }

    /// Routes an inbound response envelope to a live local endpoint by `ActorId`
    /// (used in M4 S23 for remote `ResponseOk`/`ResponseErr` split-routing).
    ///
    /// Clones the lightweight endpoint target under the shard read lock and
    /// releases the lock BEFORE invoking `deliver_response` or dropping `resp`
    /// so user/client drops calling `endpoint_dir().remove()` can never deadlock.
    #[allow(dead_code)]
    pub(crate) fn deliver_response(&self, actor_id: ActorId, resp: ResponseEnvelope) -> bool {
        enum DeliveryTarget {
            Typed(LocalWeakHeader),
            External(Arc<dyn ResponseEndpoint>),
        }
        let target = {
            let st = self
                .shard(actor_id)
                .state
                .read()
                .unwrap_or_else(|p| p.into_inner());
            match st.endpoints.get(&actor_id) {
                Some(EndpointEntry::TypedActor(response_target)) => {
                    DeliveryTarget::Typed(response_target.clone())
                }
                Some(EndpointEntry::External { response_target }) => {
                    DeliveryTarget::External(Arc::clone(response_target))
                }
                None => return false,
            }
        };
        match target {
            DeliveryTarget::Typed(hdr) => hdr.push_response_if_open(resp),
            DeliveryTarget::External(ext) => ext.deliver_response(resp),
        }
    }

    /// Collects a snapshot of all currently active requester endpoints across
    /// non-empty shards (skipping empty shards lock-free via `requester_count`).
    fn snapshot_active_requesters(&self) -> ActiveRequesterSnapshot {
        // Symmetric Dekker fence paired with requester registration (`REG-B4`) so
        // callers that published `SYS_SHUTDOWN` or `CONN_CLOSED_BIT` before calling
        // `fail_all_pending` / `fail_requests_for_peer_incarnation` cannot skip a
        // newly populated shard while the requester also missed shutdown/close.
        fence(Ordering::SeqCst);
        let mut typed_targets = Vec::new();
        let mut external_targets = Vec::new();
        for shard in self.shards.iter() {
            if shard.0.requester_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let st = shard.0.state.read().unwrap_or_else(|p| p.into_inner());
            for entry in st.active_requesters.values() {
                match entry {
                    ActiveRequesterEntry::Typed(response_target, req_arc) => {
                        typed_targets.push((response_target.clone(), Arc::clone(req_arc)));
                    }
                    ActiveRequesterEntry::External(response_target) => {
                        external_targets.push(Arc::clone(response_target));
                    }
                }
            }
        }
        (typed_targets, external_targets)
    }

    /// Fails all in-flight remote requests targeting `peer` across every live
    /// local endpoint (`EventActor`, `BlockingActor`, `AsyncClient`, `ScopedActor`)
    /// so disconnects fail fast with `RemoteLinkUnreachable` instead of stalling
    /// until request timeout.
    ///
    /// Snapshots endpoint handles shard-by-shard and executes all callbacks,
    /// user drops, and `Waker::wake()` calls strictly OUTSIDE every lock.
    #[cfg(feature = "remote")]
    pub(crate) fn fail_requests_for_peer_incarnation(
        &self,
        peer: NodeId,
        scope: PeerRequestFailScope,
        error: RequestError,
    ) {
        let (typed_targets, external_targets) = self.snapshot_active_requesters();
        for (response_target, req_arc) in typed_targets {
            for id in req_arc.pending_ids_for_peer_incarnation(peer, scope) {
                let _ = response_target.push_response_if_open(ResponseEnvelope::new(
                    id,
                    None,
                    Priority::High,
                    Err(error.clone()),
                ));
            }
        }
        for response_target in external_targets {
            response_target.fail_requests_for_peer_incarnation(peer, scope, error.clone());
        }
    }

    #[cfg(feature = "remote")]
    #[allow(dead_code)]
    pub(crate) fn fail_requests_for_peer(&self, peer: NodeId, error: RequestError) {
        self.fail_requests_for_peer_incarnation(peer, PeerRequestFailScope::All, error);
    }

    /// Fails all remaining in-flight pending requests across every live local
    /// endpoint during `ActorSystem::shutdown()` Step 5 (`SYS_SHUTDOWN`).
    ///
    /// Snapshots active requester handles and executes all deliveries and user
    /// drops strictly OUTSIDE every lock (`P3`, `REG-P1`).
    pub(crate) fn fail_all_pending(&self, error: RequestError) {
        let (typed_targets, external_targets) = self.snapshot_active_requesters();
        for (response_target, req_arc) in typed_targets {
            for id in req_arc.all_pending_ids() {
                let _ = response_target.push_response_if_open(ResponseEnvelope::new(
                    id,
                    None,
                    Priority::High,
                    Err(error.clone()),
                ));
            }
        }
        for response_target in external_targets {
            response_target.fail_all_pending(error.clone());
        }
    }

    /// Returns the number of tracked active requester endpoints lock-free (`REG-P1`).
    #[cfg(test)]
    pub(crate) fn active_requester_len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.0.requester_count.load(Ordering::Acquire))
            .sum()
    }

    /// Returns the number of currently tracked weak endpoints lock-free (`REG-P1`).
    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.0.endpoint_count.load(Ordering::Acquire))
            .sum()
    }

    #[cfg(all(test, feature = "macros", feature = "test-util"))]
    pub(crate) fn contains(&self, actor_id: ActorId) -> bool {
        self.shard(actor_id)
            .state
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .endpoints
            .contains_key(&actor_id)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::request::MessageId;

    struct ReentrantDropPayload {
        dir: Arc<EndpointDirectory>,
        same_shard_id: ActorId,
        ran: Arc<AtomicBool>,
    }

    impl Drop for ReentrantDropPayload {
        fn drop(&mut self) {
            // Re-enter the EXACT same shard of `EndpointDirectory` (write lock
            // via `remove` + read lock via `deliver_response`). Before C1 fix
            // this deadlocked because `deliver_response` held the shard lock
            // while executing `deliver_response` / dropping the payload.
            self.dir.remove(self.same_shard_id);
            let _ = self.dir.deliver_response(
                self.same_shard_id,
                ResponseEnvelope::new(
                    MessageId::from_raw(99),
                    None,
                    Priority::High,
                    Err(RequestError::Timeout),
                ),
            );
            self.ran.store(true, Ordering::Release);
        }
    }

    struct DroppingEndpoint;

    impl ResponseEndpoint for DroppingEndpoint {
        fn deliver_response(&self, resp: ResponseEnvelope) -> bool {
            drop(resp);
            false
        }

        #[cfg(feature = "remote")]
        fn fail_requests_for_peer_incarnation(
            &self,
            _peer: NodeId,
            _scope: PeerRequestFailScope,
            _error: RequestError,
        ) {
        }

        fn fail_all_pending(&self, _error: RequestError) {}
    }

    #[test]
    fn c1_endpoint_dir_deliver_response_reentrant_drop_no_deadlock() {
        let dir = Arc::new(EndpointDirectory::new());
        // Pick two distinct IDs that genuinely hash to the EXACT same shard
        // under `EndpointDirectory::shard`'s Fibonacci multiply-shift!
        let target_id = ActorId::new(100);
        let same_shard_id = (101u64..10_000)
            .map(ActorId::new)
            .find(|&cand| std::ptr::eq(dir.shard(target_id), dir.shard(cand)))
            .expect("must find a distinct ActorId on the exact same shard");
        assert_ne!(target_id, same_shard_id);
        assert!(std::ptr::eq(dir.shard(target_id), dir.shard(same_shard_id)));

        dir.register_external(target_id, DroppingEndpoint);
        dir.register_external(same_shard_id, DroppingEndpoint);

        let ran = Arc::new(AtomicBool::new(false));
        let payload: Box<dyn std::any::Any + Send> = Box::new(ReentrantDropPayload {
            dir: Arc::clone(&dir),
            same_shard_id,
            ran: Arc::clone(&ran),
        });
        let delivered = dir.deliver_response(
            target_id,
            ResponseEnvelope::new(MessageId::from_raw(1), None, Priority::High, Ok(payload)),
        );
        assert!(!delivered);
        assert!(ran.load(Ordering::Acquire));
        assert_eq!(dir.len(), 1);
    }

    #[test]
    fn reg_p1_sharded_requesters_lock_free_counts_fail_all_and_shrink() {
        use std::sync::atomic::AtomicUsize;

        struct CountingEndpoint {
            failed: Arc<AtomicUsize>,
        }

        impl ResponseEndpoint for CountingEndpoint {
            fn deliver_response(&self, _resp: ResponseEnvelope) -> bool {
                true
            }

            #[cfg(feature = "remote")]
            fn fail_requests_for_peer_incarnation(
                &self,
                _peer: NodeId,
                _scope: PeerRequestFailScope,
                _error: RequestError,
            ) {
            }

            fn fail_all_pending(&self, _error: RequestError) {
                self.failed.fetch_add(1, Ordering::Relaxed);
            }
        }

        let dir = Arc::new(EndpointDirectory::new());
        let failed = Arc::new(AtomicUsize::new(0));
        assert_eq!(dir.len(), 0);
        assert_eq!(dir.active_requester_len(), 0);

        for i in 1..=16u64 {
            dir.register_external(
                ActorId::new(i),
                CountingEndpoint {
                    failed: Arc::clone(&failed),
                },
            );
        }
        assert_eq!(dir.len(), 16);
        assert_eq!(dir.active_requester_len(), 16);

        dir.fail_all_pending(RequestError::SystemShutdown);
        assert_eq!(failed.load(Ordering::Relaxed), 16);

        // Removing entries updates both lock-free atomic counters consistently.
        for i in 1..=16u64 {
            dir.remove(ActorId::new(i));
        }
        assert_eq!(dir.len(), 0);
        assert_eq!(dir.active_requester_len(), 0);

        // Spike > 64 entries on a SINGLE shard, then drain to verify empty-shard
        // capacity reclamation (`endpoints.capacity() == 0 && active_requesters.capacity() == 0`).
        #[cfg(not(miri))]
        {
            let target_shard = dir.shard(ActorId::new(1));
            let same_shard_ids: Vec<ActorId> = (1u64..20_000)
                .map(ActorId::new)
                .filter(|&id| std::ptr::eq(dir.shard(id), target_shard))
                .take(100)
                .collect();
            assert_eq!(same_shard_ids.len(), 100);

            for &id in &same_shard_ids {
                dir.register_external(
                    id,
                    CountingEndpoint {
                        failed: Arc::clone(&failed),
                    },
                );
            }
            assert_eq!(dir.len(), 100);
            assert_eq!(dir.active_requester_len(), 100);
            {
                let st = target_shard.state.read().unwrap();
                assert!(st.endpoints.capacity() > 64);
                assert!(st.active_requesters.capacity() > 32);
            }
            for &id in &same_shard_ids {
                dir.remove(id);
            }
            assert_eq!(dir.len(), 0);
            assert_eq!(dir.active_requester_len(), 0);
            {
                let st = target_shard.state.read().unwrap();
                assert_eq!(st.endpoints.capacity(), 0);
                assert_eq!(st.active_requesters.capacity(), 0);
            }

            // 8-thread concurrent sharded churn (register, len, fail_all_pending, remove).
            std::thread::scope(|scope| {
                for t in 0..8u64 {
                    let d = Arc::clone(&dir);
                    let f = Arc::clone(&failed);
                    scope.spawn(move || {
                        let base = 100_000 + t * 1_000;
                        for i in 0..250u64 {
                            let id = ActorId::new(base + i);
                            d.register_external(
                                id,
                                CountingEndpoint {
                                    failed: Arc::clone(&f),
                                },
                            );
                            let _ = d.len();
                            let _ = d.active_requester_len();
                            if i % 50 == 0 {
                                d.fail_all_pending(RequestError::Timeout);
                            }
                            d.remove(id);
                        }
                    });
                }
            });
            assert_eq!(dir.len(), 0);
            assert_eq!(dir.active_requester_len(), 0);
        }
    }
}
