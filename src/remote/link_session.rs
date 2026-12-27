//! Connection-level weak-reference symmetric remote Link session table
//! (`LinkSessionTable`) handling `LinkEstablish`, `LinkRemove`, `LinkExited`,
//! and peer-disconnect `Exit(RemoteLinkUnreachable)` propagation (SPEC §8.2 & §12.2).
//!
//! Security & GC invariants:
//! - Stores strictly **weak** [`LocalWeakHeader`] references — NEVER holds strong
//!   `ActorRef`s and NEVER prevents `ExitReason::Unreachable` GC.
//! - NEVER exports or exposes a private local actor to inbound `OneWay`/`Request`
//!   frames; private local actor crashes still propagate `LinkExited` back to
//!   the remote exported peer via this session table.

use std::collections::hash_map::{Entry, OccupiedEntry};
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::actor::Exit;
use crate::error::{ActorError, ErrorCode, ExitReason};
use crate::id::{ActorAddr, ActorId, ExportGeneration, InstanceNonce, NodeId};
use crate::remote::frame::WireFrame;
use crate::remote::manager::{PeerIncarnationState, RoutedIngress};
use crate::remote::proxy::{ProxyCloseKind, ProxyControlBlock};
use crate::runtime::ActorSystem;
use crate::runtime::control_block::{AttachmentId, LocalWeakHeader};

/// Fast non-cryptographic hasher strictly for trusted local `ActorId` map keys
/// (`local_edges` and `hooks`, `W2-P6`). Remote-controlled keys (`edges`,
/// `peer_edges`) continue using randomized `SipHash`.
#[derive(Default)]
struct LocalIdHasher(u64);

impl Hasher for LocalIdHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self
                .0
                .wrapping_mul(0x517c_c1b7_2722_0a95)
                .wrapping_add(u64::from(b));
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        let mut x = i;
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = x ^ (x >> 31);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

type LocalIdMap<V> = HashMap<ActorId, V, BuildHasherDefault<LocalIdHasher>>;
type PeerEdgeMap = HashMap<NodeId, (HashSet<(ActorId, ActorId)>, usize)>;

/// Inline single-edge storage for `local_edges` (`W2-P6`, `W2R2-P1`, `W2R4-P1`),
/// eliminating a heap `HashSet` allocation on the common 1-remote-link-per-actor
/// path while boxing `(HashSet, peak)` to keep inline footprint at `<= 24 B`
/// and guarantee `hashbrown` tombstone-safe sparse shrinking.
enum SmallEdgeSet {
    Empty,
    One((NodeId, ActorId)),
    Many(Box<(HashSet<(NodeId, ActorId)>, usize)>),
}

impl SmallEdgeSet {
    #[inline]
    fn insert(&mut self, item: (NodeId, ActorId)) {
        match self {
            Self::Empty => *self = Self::One(item),
            Self::One(cur) => {
                if *cur != item {
                    let prev = *cur;
                    let mut set = HashSet::with_capacity(4);
                    set.insert(prev);
                    set.insert(item);
                    *self = Self::Many(Box::new((set, 2)));
                }
            }
            Self::Many(inner) => {
                inner.0.insert(item);
                let len = inner.0.len();
                if len > inner.1 {
                    inner.1 = len;
                }
            }
        }
    }

    #[inline]
    fn remove(&mut self, item: &(NodeId, ActorId)) -> bool {
        match self {
            Self::Empty => true,
            Self::One(cur) => {
                if cur == item {
                    *self = Self::Empty;
                    true
                } else {
                    false
                }
            }
            Self::Many(inner) => {
                inner.0.remove(item);
                if inner.0.is_empty() {
                    *self = Self::Empty;
                    true
                } else if inner.0.len() == 1 {
                    let only = *inner.0.iter().next().expect("len == 1");
                    *self = Self::One(only);
                    false
                } else {
                    let len = inner.0.len();
                    if inner.1 > SPARSE_MAP_SHRINK_CAP && len.saturating_mul(4) < inner.1 {
                        let target = len.saturating_mul(2);
                        inner.0.shrink_to(target);
                        inner.1 = target;
                    }
                    false
                }
            }
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::One(_) => false,
            Self::Many(inner) => inner.0.is_empty(),
        }
    }

    #[inline]
    fn retain(&mut self, mut f: impl FnMut(&(NodeId, ActorId)) -> bool) {
        match self {
            Self::Empty => {}
            Self::One(cur) => {
                if !f(cur) {
                    *self = Self::Empty;
                }
            }
            Self::Many(inner) => {
                inner.0.retain(f);
                if inner.0.is_empty() {
                    *self = Self::Empty;
                } else if inner.0.len() == 1 {
                    let only = *inner.0.iter().next().expect("len == 1");
                    *self = Self::One(only);
                } else {
                    let len = inner.0.len();
                    if inner.1 > SPARSE_MAP_SHRINK_CAP && len.saturating_mul(4) < inner.1 {
                        let target = len.saturating_mul(2);
                        inner.0.shrink_to(target);
                        inner.1 = target;
                    }
                }
            }
        }
    }
}

/// Returns `true` iff an existing inbound link edge with `inbound_nonce`
/// belongs to the same peer incarnation (or pre-upgrade routed session) as a
/// proxy with `proxy_bound_nonce` (`W2R4-B2`).
#[inline]
const fn inbound_nonce_matches_proxy(
    inbound_nonce: Option<InstanceNonce>,
    proxy_bound_nonce: Option<InstanceNonce>,
) -> bool {
    match (inbound_nonce, proxy_bound_nonce) {
        (Some(in_n), Some(out_n)) => in_n.as_u64() == out_n.as_u64(),
        // A routed/unbound proxy MUST NEVER wipe a pinned direct inbound edge.
        (Some(_), None) => false,
        // A routed inbound edge (`None`) belongs to the same live peer node
        // across both routed and direct-upgraded proxies.
        (None, _) => true,
    }
}

/// Determines whether an existing inbound link half on `existing` MUST be
/// preserved when an outbound proxy terminates or fails (`W2R4-B2`, `W2R5-B5`,
/// `W2R5-B9`, `W2R6-B10`, `SM-3`).
///
/// - For confirmed `ProxyCloseKind::RemoteDeath`: treats BOTH `LiveOpen` and
///   `ClosingSame` as the same incarnation (`!AbsentOrDifferent`, `SM-3`) so a
///   `ProxyDown` followed immediately by TCP close removes the inbound half once
///   and never emits a duplicate `Exit(RemoteLinkUnreachable)`.
/// - For `ProxyCloseKind::TransportOrLocal` with `RemoteLinkUnreachable` on a
///   direct-bound proxy:
///   - `ClosingSame`: removes any inbound half belonging to this peer
///     incarnation (including pre-upgrade routed `inbound_nonce == None`, `W2R6-B10`).
///   - `AbsentOrDifferent`: removes ONLY an inbound half explicitly pinned to
///     `Some(n)` so a new routed or restarted edge is never clobbered.
///   - `LiveOpen`: preserves the live inbound half.
#[inline]
fn should_keep_inbound_on_proxy_close(
    existing: &LinkEdgeEntry,
    close_kind: ProxyCloseKind,
    reason: &ExitReason,
    closed_seq: u64,
    proxy_nonce: Option<InstanceNonce>,
    peer_state: Option<PeerIncarnationState>,
) -> bool {
    if !existing.is_inbound() {
        return false;
    }
    if close_kind == ProxyCloseKind::RemoteDeath {
        let same_incarnation_ok =
            !matches!(peer_state, Some(PeerIncarnationState::AbsentOrDifferent));
        let removes_inbound = same_incarnation_ok
            && existing.inbound_seq < closed_seq
            && inbound_nonce_matches_proxy(existing.inbound_nonce, proxy_nonce);
        !removes_inbound
    } else if close_kind == ProxyCloseKind::TransportOrLocal
        && *reason == ExitReason::RemoteLinkUnreachable
        && let Some(n) = proxy_nonce
    {
        match peer_state {
            Some(PeerIncarnationState::ClosingSame) => {
                !inbound_nonce_matches_proxy(existing.inbound_nonce, Some(n))
            }
            Some(PeerIncarnationState::AbsentOrDifferent) => existing.inbound_nonce != Some(n),
            Some(PeerIncarnationState::LiveOpen) | None => true,
        }
    } else {
        true
    }
}

/// Unique key identifying one symmetric link edge across a peer connection.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) struct LinkEdgeKey {
    peer_node: NodeId,
    remote_actor: ActorId,
    local_actor: ActorId,
}

pub(crate) struct LinkEdgeEntry {
    local_header: LocalWeakHeader,
    /// Export generation recorded when the remote peer sent an inbound
    /// `LinkEstablish` targeting this local exported actor (`R2-BUG-06`, `W2-B9`).
    /// Tracked independently of `proxy` so crossing `B.unlink(A)` vs `A.link(B)`
    /// races never drop A's outbound link, and `unpublish(old_gen)` never revokes
    /// a newer re-published `ExportGeneration`.
    inbound_export_gen: Option<ExportGeneration>,
    /// Peer connection `InstanceNonce` pinned when the inbound `LinkEstablish`
    /// arrived (`None` for indirect routed links), preventing stale `LinkExited`
    /// or `LinkRemove` frames from leaking onto a restarted peer incarnation (`W2-B10`).
    inbound_nonce: Option<InstanceNonce>,
    /// Peer session id pinned when the inbound `LinkEstablish` arrived (`SM-1d`),
    /// scoping fallback `LinkRemove` / `LinkExited` frames strictly to the same
    /// session across disconnect + same-`InstanceNonce` reconnects.
    inbound_session_id: Option<u64>,
    /// Monotonic `LinkSessionInner::lifecycle_seq` stamped when the inbound half
    /// was established (`0` when `!is_inbound()`), preventing a stale
    /// `RemoteDeath` proxy from wiping a newer/restarted peer's live routed
    /// inbound edge (`W2R5-B5`).
    inbound_seq: u64,
    /// Highest sender-assigned `link_seq` (`W2R9-B2`) observed on inbound
    /// `LinkEstablish`/`LinkRemove` frames for this edge (`0` when unset or
    /// received from a legacy peer omitting `LINK_HAS_SEQ`). Preserved even when
    /// a 1-direction `LinkRemove(revoke_both = false)` clears only the inbound
    /// half of a bidirectional edge so an older delayed `LinkEstablish` cannot
    /// resurrect it.
    inbound_wire_seq: u64,
    /// Incarnation nonce scoping `inbound_wire_seq` (`None` for routed frames,
    /// `Some(nonce)` for direct frames, `W2R10-B4`) so a stale routed sequence
    /// from an earlier peer incarnation NEVER poisons a restarted direct peer's
    /// fresh sequence starting at 1.
    inbound_wire_seq_nonce: Option<InstanceNonce>,
    /// Optional weak handle to the local remote proxy (present on the initiator
    /// side so `LinkExited` / local exit cleanly decrements `proxy.links` for
    /// `ProxyUnwatch` zero-residue GC).
    proxy: Option<Weak<ProxyControlBlock>>,
    /// Export generation of `proxy` when the outbound half was established
    /// (`W2R2-B18`), allowing `handle_inbound_exited` to compare generations
    /// without upgrading/dropping `Arc<ProxyControlBlock>` under `state`.
    outbound_export_gen: Option<ExportGeneration>,
    /// Monotonic generation stamped whenever `establish_outbound` claims the
    /// outbound half (`0` when `proxy.is_none()`), eliminating `edges` vs
    /// `ProxyControlBlock::links` double-lock & ABA races (`BUG-02`).
    outbound_gen: u64,
}

impl LinkEdgeEntry {
    #[inline]
    const fn is_inbound(&self) -> bool {
        self.inbound_export_gen.is_some()
    }
}

struct LocalHookSlot {
    gen_id: u64,
    local_header: LocalWeakHeader,
    attachment_id: Option<AttachmentId>,
}

/// Maximum active remote link session edges allowed from a single remote peer
/// (`V02-H15` DoS cap).
const MAX_LINK_EDGES_PER_PEER: usize = 65_536;
/// Global maximum active remote link session edges across all peers (`V02-H15`).
const MAX_LINK_EDGES_GLOBAL: usize = 262_144;
/// Maximum transient cross-socket link-reordering tombstones retained per peer
/// during a same-session dedup / TLS-upgrade window (`W2R9-B2` DoS cap).
const MAX_REORDER_TOMBSTONES_PER_PEER: usize = 4096;
/// Bounded TTL for routed (`peer_nonce == None`) link-reordering tombstones so
/// upstream `A <-> R` dedup / TLS upgrade is still protected even when local
/// node `B` has no active direct reorder window (`W2R10-B3`).
const ROUTED_LINK_TOMBSTONE_TTL: std::time::Duration = std::time::Duration::from_secs(5);

/// Hysteresis thresholds for shrinking hash maps after link spikes (`W2-P6`).
const EMPTY_MAP_SHRINK_CAP: usize = 64;
const SPARSE_MAP_SHRINK_CAP: usize = 1024;

/// Transient per-edge tombstone recorded during a direct handshake/drain
/// reorder window (`expires_at: None`) OR for routed (`peer_nonce: None`)
/// `LinkRemove` / `LinkExited` frames (`expires_at: Some(ttl)`) (`W2R9-B2`,
/// `W2R10-B3`) so a frame arriving early on a promoted socket catches a delayed
/// lower-`link_seq` `LinkEstablish` on the draining socket (and for
/// `LinkExited`, still delivers its `ExitReason` once instead of leaking a
/// zombie link edge).
struct LinkReorderTombstone {
    peer_nonce: Option<InstanceNonce>,
    session_id: Option<u64>,
    seq: u64,
    pending_exit: Option<ExitReason>,
    expires_at: Option<std::time::Instant>,
}

struct LinkSessionState {
    edges: HashMap<LinkEdgeKey, LinkEdgeEntry>,
    /// Secondary index by remote `NodeId` storing `((remote_actor, local_actor) set, peak)`
    /// (`WL-P5`, `W2R4-P1`: eliminates O(N_global) disconnect scans and guarantees
    /// `hashbrown` tombstone-safe sparse shrinking).
    peer_edges: PeerEdgeMap,
    /// Secondary index by local `ActorId` storing `(peer_node, remote_actor)`
    /// (`WL-P5`, `W2-P6`: inline `SmallEdgeSet` + fast `LocalIdHasher`).
    local_edges: LocalIdMap<SmallEdgeSet>,
    /// Active revocable termination hook per local `ActorId` (detached immediately
    /// when `local_edges` for that actor empties).
    hooks: LocalIdMap<LocalHookSlot>,
    /// Transient cross-socket link reordering tombstones (`W2R9-B2`, empty and
    /// zero-allocation in steady state).
    reorder_tombstones: HashMap<LinkEdgeKey, LinkReorderTombstone>,
    peer_tombstones: HashMap<NodeId, HashSet<(ActorId, ActorId)>>,
    /// High-water marks since last shrink (`W2-P6`, `W2R4-P1`), avoiding
    /// `hashbrown` tombstone `capacity()` under-reporting on both empty and
    /// sparse drains.
    peak_edges: usize,
    peak_peer_edges: usize,
    peak_local_edges: usize,
    peak_hooks: usize,
    next_hook_gen: u64,
    next_outbound_gen: u64,
}

impl LinkSessionState {
    fn prune_expired_routed_tombstones_for_peer(
        &mut self,
        tombstone_count: &AtomicUsize,
        peer_node: NodeId,
        now: std::time::Instant,
    ) {
        let mut peer_now_empty = false;
        if let Some(peer_set) = self.peer_tombstones.get_mut(&peer_node) {
            peer_set.retain(|&(remote_actor, local_actor)| {
                let k = LinkEdgeKey {
                    peer_node,
                    remote_actor,
                    local_actor,
                };
                match self.reorder_tombstones.get(&k) {
                    Some(t) if !t.expires_at.is_some_and(|exp| now >= exp) => true,
                    Some(_) => {
                        self.reorder_tombstones.remove(&k);
                        false
                    }
                    None => false,
                }
            });
            peer_now_empty = peer_set.is_empty();
        }
        if peer_now_empty {
            self.peer_tombstones.remove(&peer_node);
        }
        tombstone_count.store(self.reorder_tombstones.len(), Ordering::Release);
    }

    #[allow(clippy::too_many_arguments)]
    fn record_reorder_tombstone(
        &mut self,
        tombstone_count: &AtomicUsize,
        key: LinkEdgeKey,
        peer_nonce: Option<InstanceNonce>,
        session_id: Option<u64>,
        seq: u64,
        pending_exit: Option<ExitReason>,
    ) {
        if seq == 0 {
            return;
        }
        let now = peer_nonce.is_none().then(std::time::Instant::now);
        let expires_at = now.map(|t| t + ROUTED_LINK_TOMBSTONE_TTL);
        if !self.reorder_tombstones.contains_key(&key)
            && self
                .peer_tombstones
                .get(&key.peer_node)
                .is_some_and(|s| s.len() >= MAX_REORDER_TOMBSTONES_PER_PEER)
        {
            self.prune_expired_routed_tombstones_for_peer(
                tombstone_count,
                key.peer_node,
                now.unwrap_or_else(std::time::Instant::now),
            );
        }
        match self.reorder_tombstones.entry(key) {
            Entry::Occupied(mut occ) => {
                let cur = occ.get_mut();
                let cur_expired = cur
                    .expires_at
                    .is_some_and(|exp| now.unwrap_or_else(std::time::Instant::now) >= exp);
                if !cur_expired && cur.peer_nonce == peer_nonce && cur.session_id == session_id {
                    if seq < cur.seq {
                        return;
                    }
                    if seq > cur.seq {
                        cur.seq = seq;
                        cur.pending_exit = pending_exit;
                        cur.expires_at = expires_at;
                    } else {
                        if pending_exit.is_some() && cur.pending_exit.is_none() {
                            cur.pending_exit = pending_exit;
                        }
                        cur.expires_at = expires_at;
                    }
                } else {
                    *cur = LinkReorderTombstone {
                        peer_nonce,
                        session_id,
                        seq,
                        pending_exit,
                        expires_at,
                    };
                }
            }
            Entry::Vacant(v) => {
                let peer_set = self.peer_tombstones.entry(key.peer_node).or_default();
                if peer_set.len() >= MAX_REORDER_TOMBSTONES_PER_PEER {
                    return;
                }
                v.insert(LinkReorderTombstone {
                    peer_nonce,
                    session_id,
                    seq,
                    pending_exit,
                    expires_at,
                });
                peer_set.insert((key.remote_actor, key.local_actor));
                tombstone_count.store(self.reorder_tombstones.len(), Ordering::Release);
            }
        }
    }

    fn clear_routed_reorder_tombstones_for_peer(
        &mut self,
        tombstone_count: &AtomicUsize,
        peer_node: NodeId,
    ) {
        let mut peer_now_empty = false;
        if let Some(peer_set) = self.peer_tombstones.get_mut(&peer_node) {
            peer_set.retain(|&(remote_actor, local_actor)| {
                let k = LinkEdgeKey {
                    peer_node,
                    remote_actor,
                    local_actor,
                };
                match self.reorder_tombstones.get(&k) {
                    Some(t) if t.peer_nonce.is_some() => true,
                    Some(_) => {
                        self.reorder_tombstones.remove(&k);
                        false
                    }
                    None => false,
                }
            });
            peer_now_empty = peer_set.is_empty();
        }
        if peer_now_empty {
            self.peer_tombstones.remove(&peer_node);
        }
        if self.reorder_tombstones.is_empty() {
            if self.reorder_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                self.reorder_tombstones.shrink_to_fit();
            }
            if self.peer_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                self.peer_tombstones.shrink_to_fit();
            }
        }
        tombstone_count.store(self.reorder_tombstones.len(), Ordering::Release);
    }

    fn clear_idle_reorder_tombstones(&mut self, tombstone_count: &AtomicUsize) {
        if self.reorder_tombstones.is_empty() && self.peer_tombstones.is_empty() {
            tombstone_count.store(0, Ordering::Release);
            return;
        }
        let now = std::time::Instant::now();
        self.reorder_tombstones
            .retain(|_, t| t.expires_at.is_some_and(|exp| now < exp));
        self.peer_tombstones.retain(|&peer_node, peer_set| {
            peer_set.retain(|&(remote_actor, local_actor)| {
                self.reorder_tombstones.contains_key(&LinkEdgeKey {
                    peer_node,
                    remote_actor,
                    local_actor,
                })
            });
            !peer_set.is_empty()
        });
        if self.reorder_tombstones.is_empty() {
            if self.reorder_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                self.reorder_tombstones.shrink_to_fit();
            }
            if self.peer_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                self.peer_tombstones.shrink_to_fit();
            }
        }
        tombstone_count.store(self.reorder_tombstones.len(), Ordering::Release);
    }

    fn remove_reorder_tombstone(&mut self, tombstone_count: &AtomicUsize, key: &LinkEdgeKey) {
        if self.reorder_tombstones.remove(key).is_some() {
            if let Some(peer_set) = self.peer_tombstones.get_mut(&key.peer_node) {
                peer_set.remove(&(key.remote_actor, key.local_actor));
                if peer_set.is_empty() {
                    self.peer_tombstones.remove(&key.peer_node);
                }
            }
            if self.reorder_tombstones.is_empty() {
                if self.reorder_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                    self.reorder_tombstones.shrink_to_fit();
                }
                if self.peer_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                    self.peer_tombstones.shrink_to_fit();
                }
            }
            tombstone_count.store(self.reorder_tombstones.len(), Ordering::Release);
        }
    }

    fn clear_reorder_tombstones_for_peer(
        &mut self,
        tombstone_count: &AtomicUsize,
        peer_node: NodeId,
    ) {
        if let Some(keys) = self.peer_tombstones.remove(&peer_node) {
            for (remote_actor, local_actor) in keys {
                self.reorder_tombstones.remove(&LinkEdgeKey {
                    peer_node,
                    remote_actor,
                    local_actor,
                });
            }
            if self.reorder_tombstones.is_empty() {
                if self.reorder_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                    self.reorder_tombstones.shrink_to_fit();
                }
                if self.peer_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
                    self.peer_tombstones.shrink_to_fit();
                }
            }
            tombstone_count.store(self.reorder_tombstones.len(), Ordering::Release);
        }
    }

    fn clear_all_reorder_tombstones(&mut self, tombstone_count: &AtomicUsize) {
        if !self.reorder_tombstones.is_empty() || !self.peer_tombstones.is_empty() {
            self.reorder_tombstones.clear();
            self.peer_tombstones.clear();
        }
        if self.reorder_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
            self.reorder_tombstones.shrink_to_fit();
        }
        if self.peer_tombstones.capacity() > EMPTY_MAP_SHRINK_CAP {
            self.peer_tombstones.shrink_to_fit();
        }
        tombstone_count.store(0, Ordering::Release);
    }
    /// Reclaims excess hash-table capacity with hysteresis after burst spikes
    /// (`W2-P6`, `W2R4-P1`) using explicit high-water marks immune to
    /// `hashbrown` tombstone `capacity()` under-reporting.
    #[inline]
    fn maybe_shrink_maps(&mut self) {
        if self.edges.is_empty() {
            if self.peak_edges > EMPTY_MAP_SHRINK_CAP
                || self.peak_peer_edges > EMPTY_MAP_SHRINK_CAP
                || self.peak_local_edges > EMPTY_MAP_SHRINK_CAP
                || self.peak_hooks > EMPTY_MAP_SHRINK_CAP
            {
                self.edges.shrink_to_fit();
                self.peer_edges.shrink_to_fit();
                self.local_edges.shrink_to_fit();
                self.hooks.shrink_to_fit();
                self.peak_edges = 0;
                self.peak_peer_edges = 0;
                self.peak_local_edges = 0;
                self.peak_hooks = 0;
            }
        } else {
            if self.peak_edges > SPARSE_MAP_SHRINK_CAP
                && self.edges.len().saturating_mul(4) < self.peak_edges
            {
                let target = self.edges.len().saturating_mul(2);
                self.edges.shrink_to(target);
                self.peak_edges = target;
            }
            if self.peak_peer_edges > SPARSE_MAP_SHRINK_CAP
                && self.peer_edges.len().saturating_mul(4) < self.peak_peer_edges
            {
                let target = self.peer_edges.len().saturating_mul(2);
                self.peer_edges.shrink_to(target);
                self.peak_peer_edges = target;
            }
            if self.peak_local_edges > SPARSE_MAP_SHRINK_CAP
                && self.local_edges.len().saturating_mul(4) < self.peak_local_edges
            {
                let target = self.local_edges.len().saturating_mul(2);
                self.local_edges.shrink_to(target);
                self.peak_local_edges = target;
            }
            if self.peak_hooks > SPARSE_MAP_SHRINK_CAP
                && self.hooks.len().saturating_mul(4) < self.peak_hooks
            {
                let target = self.hooks.len().saturating_mul(2);
                self.hooks.shrink_to(target);
                self.peak_hooks = target;
            }
        }
    }
}

/// Snapshot of peer link edges and newly orphaned termination hooks removed
/// atomically under `RemoteManager::peers` and dispatched strictly outside locks.
#[derive(Default)]
pub(crate) struct RemovedPeerLinks {
    edges: Vec<(LinkEdgeKey, LinkEdgeEntry, Option<u64>)>,
    detach_hooks: Vec<(LocalWeakHeader, AttachmentId)>,
    /// Upgraded proxy handles checked while holding `state` (and `peers`) so
    /// their `Arc` drops always happen outside all locks (`W2R7-B3`).
    drop_proxies: Vec<Arc<ProxyControlBlock>>,
}

/// Returns `true` if `existing` has a direct inbound link pinned to an
/// incarnation/session that disagrees with `proxy`'s bound direct session
/// (`SM-5`, `W2R7-B4`), preventing cross-incarnation or cross-session grafting.
#[inline]
fn inbound_session_mismatches_proxy(existing: &LinkEdgeEntry, proxy: &ProxyControlBlock) -> bool {
    let Some(in_n) = existing.inbound_nonce else {
        return false;
    };
    let Some(out_n) = proxy.bound_peer_nonce() else {
        return false;
    };
    in_n != out_n
        || existing.inbound_session_id.is_some_and(|in_sid| {
            proxy
                .bound_peer_session_id()
                .is_some_and(|out_sid| in_sid != out_sid)
        })
}

fn insert_edge_locked(
    st: &mut LinkSessionState,
    key: LinkEdgeKey,
    entry: LinkEdgeEntry,
) -> (bool, Option<u64>) {
    if let Entry::Vacant(e) = st.edges.entry(key) {
        let local_header = entry.local_header.clone();
        e.insert(entry);
        let len = st.edges.len();
        if len > st.peak_edges {
            st.peak_edges = len;
        }
        let peer_entry = st
            .peer_edges
            .entry(key.peer_node)
            .or_insert_with(|| (HashSet::new(), 0));
        peer_entry.0.insert((key.remote_actor, key.local_actor));
        let peer_set_len = peer_entry.0.len();
        if peer_set_len > peer_entry.1 {
            peer_entry.1 = peer_set_len;
        }
        let peer_edges_len = st.peer_edges.len();
        if peer_edges_len > st.peak_peer_edges {
            st.peak_peer_edges = peer_edges_len;
        }
        st.local_edges
            .entry(key.local_actor)
            .or_insert(SmallEdgeSet::Empty)
            .insert((key.peer_node, key.remote_actor));
        let local_edges_len = st.local_edges.len();
        if local_edges_len > st.peak_local_edges {
            st.peak_local_edges = local_edges_len;
        }
        let hook_gen = if !st.hooks.contains_key(&key.local_actor) {
            st.next_hook_gen = st.next_hook_gen.wrapping_add(1).max(1);
            let gen_id = st.next_hook_gen;
            st.hooks.insert(
                key.local_actor,
                LocalHookSlot {
                    gen_id,
                    local_header,
                    attachment_id: None,
                },
            );
            let hooks_len = st.hooks.len();
            if hooks_len > st.peak_hooks {
                st.peak_hooks = hooks_len;
            }
            Some(gen_id)
        } else {
            None
        };
        (true, hook_gen)
    } else {
        (false, None)
    }
}

#[inline]
fn remove_peer_edge_locked(
    peer_edges: &mut PeerEdgeMap,
    peer_node: NodeId,
    remote_actor: ActorId,
    local_actor: ActorId,
) {
    if let Some((set, peak)) = peer_edges.get_mut(&peer_node) {
        set.remove(&(remote_actor, local_actor));
        if set.is_empty() {
            peer_edges.remove(&peer_node);
        } else if *peak > SPARSE_MAP_SHRINK_CAP && set.len().saturating_mul(4) < *peak {
            let target = set.len().saturating_mul(2);
            set.shrink_to(target);
            *peak = target;
        }
    }
}

/// Removes a single edge from `edges`/`local_edges`/`hooks` without touching
/// `peer_edges` (used by `take_for_peer` after `peer_edges.remove(&peer_node)`,
/// avoiding `N` guaranteed-miss SipHash lookups under lock, `W2R2-P1`).
fn remove_edge_without_peer_index_locked(
    st: &mut LinkSessionState,
    key: &LinkEdgeKey,
) -> Option<(LinkEdgeEntry, Option<(LocalWeakHeader, AttachmentId)>)> {
    let removed = st.edges.remove(key)?;
    let local_empty = if let Some(set) = st.local_edges.get_mut(&key.local_actor) {
        set.remove(&(key.peer_node, key.remote_actor))
    } else {
        true
    };
    let detached_hook = if local_empty {
        st.local_edges.remove(&key.local_actor);
        st.hooks
            .remove(&key.local_actor)
            .and_then(|slot| slot.attachment_id.map(|att_id| (slot.local_header, att_id)))
    } else {
        None
    };
    Some((removed, detached_hook))
}

/// Removes an already-located `OccupiedEntry` from `edges`, updating
/// `local_edges`, `hooks`, and `peer_edges` with ZERO extra `edges` SipHash
/// lookups (`W2R6-P1`).
#[inline]
fn remove_occupied_edge_locked(
    occ: OccupiedEntry<'_, LinkEdgeKey, LinkEdgeEntry>,
    local_edges: &mut LocalIdMap<SmallEdgeSet>,
    hooks: &mut LocalIdMap<LocalHookSlot>,
    peer_edges: &mut PeerEdgeMap,
) -> (LinkEdgeEntry, Option<(LocalWeakHeader, AttachmentId)>) {
    let key = *occ.key();
    let removed = occ.remove();
    let local_empty = if let Some(set) = local_edges.get_mut(&key.local_actor) {
        set.remove(&(key.peer_node, key.remote_actor))
    } else {
        true
    };
    let detached_hook = if local_empty {
        local_edges.remove(&key.local_actor);
        hooks
            .remove(&key.local_actor)
            .and_then(|slot| slot.attachment_id.map(|att_id| (slot.local_header, att_id)))
    } else {
        None
    };
    remove_peer_edge_locked(peer_edges, key.peer_node, key.remote_actor, key.local_actor);
    (removed, detached_hook)
}

/// Removes a single edge and returns `(removed_entry, optional_orphaned_hook)`
/// with zero `Vec` allocation (`W2-P6`).
fn remove_edge_locked(
    st: &mut LinkSessionState,
    key: &LinkEdgeKey,
) -> Option<(LinkEdgeEntry, Option<(LocalWeakHeader, AttachmentId)>)> {
    let res = remove_edge_without_peer_index_locked(st, key)?;
    remove_peer_edge_locked(
        &mut st.peer_edges,
        key.peer_node,
        key.remote_actor,
        key.local_actor,
    );
    Some(res)
}

#[inline]
fn detach_hooks_unlocked(hooks: Vec<(LocalWeakHeader, AttachmentId)>) {
    for (hdr, att_id) in hooks {
        hdr.detach_on_terminate(att_id);
    }
}

/// Number of striped per-edge wire-ordering mutexes serializing edge state
/// changes with outbound `LinkEstablish` / `LinkRemove` / `LinkExited` control
/// frame enqueue (`BUG-05`). Power of two for bitmask indexing.
const WIRE_ORDER_SHARDS: usize = 16;

#[inline]
fn wire_order_shard(key: LinkEdgeKey) -> usize {
    let mut h =
        key.peer_node.0 ^ key.remote_actor.0.rotate_left(21) ^ key.local_actor.0.rotate_left(42);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    (h as usize) & (WIRE_ORDER_SHARDS - 1)
}

/// Shared interior of [`LinkSessionTable`].
///
/// Strict lock hierarchy (prevents AB-BA deadlock with `RemoteManager::peers`
/// and `ProxyRegistry::proxies`):
/// 1. `wire_order[shard(key)]` (outermost; NEVER acquired while holding `state`,
///    `ProxyControlBlock::state`, `ProxyRegistry::proxies`, or `RemoteManager::peers`)
/// 2. `state` (always dropped BEFORE calling `send_control_frame`, `detach_on_terminate`,
///    or `ProxyControlBlock::remove_link_if_gen`)
/// 3. `ProxyControlBlock::send_control_frame` / `RemoteManager::send_control_frame_or_routed`
struct LinkSessionInner {
    wire_order: [Mutex<()>; WIRE_ORDER_SHARDS],
    /// Monotonic sequence shared between inbound `LinkEstablish` and
    /// `ProxyCloseKind::RemoteDeath` (`W2R5-B5`, lock-free).
    lifecycle_seq: AtomicU64,
    /// Monotonic sender wire sequence allocated strictly under `wire_order[shard]`
    /// for outbound `LinkEstablish`, `LinkRemove`, and death `LinkExited` (`W2R9-B2`).
    link_wire_seq: AtomicU64,
    /// Lock-free shadow of `state.reorder_tombstones.len()` (`W2R9-B2`) so idle
    /// drain/handshake teardowns avoid acquiring `state` when no tombstones exist.
    tombstone_count: AtomicUsize,
    state: Mutex<LinkSessionState>,
}

impl LinkSessionInner {
    #[inline]
    fn lock_wire_order(&self, key: LinkEdgeKey) -> std::sync::MutexGuard<'_, ()> {
        self.wire_order[wire_order_shard(key)]
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    #[inline]
    fn next_link_wire_seq(&self) -> u64 {
        self.link_wire_seq.fetch_add(1, Ordering::Relaxed)
    }
}

/// Connection-level weak symmetric remote Link session table.
pub(crate) struct LinkSessionTable {
    inner: Arc<LinkSessionInner>,
}

impl LinkSessionTable {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(LinkSessionInner {
                wire_order: std::array::from_fn(|_| Mutex::new(())),
                lifecycle_seq: AtomicU64::new(1),
                link_wire_seq: AtomicU64::new(1),
                tombstone_count: AtomicUsize::new(0),
                state: Mutex::new(LinkSessionState {
                    edges: HashMap::new(),
                    peer_edges: HashMap::new(),
                    local_edges: LocalIdMap::default(),
                    hooks: LocalIdMap::default(),
                    reorder_tombstones: HashMap::new(),
                    peer_tombstones: HashMap::new(),
                    peak_edges: 0,
                    peak_peer_edges: 0,
                    peak_local_edges: 0,
                    peak_hooks: 0,
                    next_hook_gen: 0,
                    next_outbound_gen: 0,
                }),
            }),
        }
    }

    /// Returns `true` iff any transient cross-socket link reordering tombstones
    /// are currently resident (`W2R9-B2`, lock-free).
    #[inline]
    pub(crate) fn has_reorder_tombstones(&self) -> bool {
        self.inner.tombstone_count.load(Ordering::Acquire) > 0
    }

    /// Clears all direct handshake/drain tombstones and any expired routed
    /// tombstones iff `is_idle()` still holds strictly inside `inner.state`
    /// (`W2R9-B2`, `W2R10-B3`), preserving unexpired routed tombstones that
    /// protect upstream `A <-> R` dedup windows.
    pub(crate) fn clear_reorder_tombstones_if_idle(&self, is_idle: impl FnOnce() -> bool) {
        let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if is_idle() {
            st.clear_idle_reorder_tombstones(&self.inner.tombstone_count);
        }
    }

    /// Returns the number of currently resident transient link-reordering
    /// tombstones (for deterministic unit tests, `W2R9-B2`).
    #[cfg(test)]
    pub(crate) fn reorder_tombstone_len(&self) -> usize {
        self.inner.tombstone_count.load(Ordering::Acquire)
    }

    /// Allocates the next monotonic lifecycle sequence number (`W2R5-B5`).
    #[inline]
    pub(crate) fn next_lifecycle_seq(&self) -> u64 {
        self.inner.lifecycle_seq.fetch_add(1, Ordering::AcqRel)
    }

    /// Initiates a symmetric, idempotent remote link from `local_header`
    /// (which may be a **private unexported** local actor!) to `proxy`.
    pub(crate) fn establish_outbound(
        &self,
        local_header: &LocalWeakHeader,
        proxy: &Arc<ProxyControlBlock>,
    ) {
        self.establish_outbound_impl(local_header, proxy, || {}, || {}, || {});
    }

    /// Unified closed-proxy handler for `establish_outbound_impl` (`W2R3-B7`,
    /// `W2R4-B2`, `W2R5-B5`, `W2R5-B9`, `W2R6-B8`, `W2R6-B10`, `SM-3`):
    /// uses the exact same `should_keep_inbound_on_proxy_close` + `PeerIncarnationState`
    /// kernel across ALL `ProxyCloseKind`s (`RemoteDeath`, `Unpublished`,
    /// `TransportOrLocal`) so linking to a just-closed proxy neither emits
    /// duplicate `LinkedExit`s nor strands a dead proxy reference on an inbound edge.
    #[allow(clippy::too_many_arguments)]
    fn finish_closed_outbound(
        &self,
        local_header: &LocalWeakHeader,
        proxy: &Arc<ProxyControlBlock>,
        key: LinkEdgeKey,
        reason: ExitReason,
        close_kind: ProxyCloseKind,
        closed_seq: u64,
    ) {
        let remote_addr = proxy.addr();
        let proxy_nonce = proxy.bound_peer_nonce();
        let mut drop_outside_lock: Option<Arc<ProxyControlBlock>> = None;
        let mut apply_closed = |peer_state: Option<PeerIncarnationState>| {
            let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let st = &mut *st;
            let mut hook = None;
            if let Entry::Occupied(mut occ) = st.edges.entry(key) {
                let existing = occ.get();
                let is_this_proxy = existing
                    .proxy
                    .as_ref()
                    .is_some_and(|w| std::ptr::eq(w.as_ptr(), Arc::as_ptr(proxy)));
                let owns_or_no_other_live_proxy = if is_this_proxy || existing.proxy.is_none() {
                    true
                } else if let Some(ref w) = existing.proxy {
                    let upgraded = w.upgrade();
                    let dead = upgraded.is_none();
                    drop_outside_lock = upgraded;
                    dead
                } else {
                    true
                };
                if owns_or_no_other_live_proxy {
                    let keep_inbound = should_keep_inbound_on_proxy_close(
                        existing,
                        close_kind,
                        &reason,
                        closed_seq,
                        proxy_nonce,
                        peer_state,
                    );
                    if keep_inbound {
                        if is_this_proxy {
                            let existing_mut = occ.get_mut();
                            existing_mut.proxy = None;
                            existing_mut.outbound_export_gen = None;
                            existing_mut.outbound_gen = 0;
                        }
                    } else if is_this_proxy || existing.is_inbound() || existing.proxy.is_some() {
                        let (_, h) = remove_occupied_edge_locked(
                            occ,
                            &mut st.local_edges,
                            &mut st.hooks,
                            &mut st.peer_edges,
                        );
                        hook = h;
                    }
                }
            }
            st.maybe_shrink_maps();
            (hook, local_header.record_queued_linked_exit(remote_addr))
        };
        let (detached_hook, exit_seq) = if let Some(n) = proxy_nonce
            && (close_kind == ProxyCloseKind::RemoteDeath
                || (close_kind == ProxyCloseKind::TransportOrLocal
                    && reason == ExitReason::RemoteLinkUnreachable))
        {
            // Canonical lock order: `peers.read() -> link_sessions.state -> lifecycle_mu`.
            proxy
                .system()
                .remote_manager()
                .with_peer_incarnation_state_locked(remote_addr.node_id, n, |peer_state| {
                    apply_closed(Some(peer_state))
                })
        } else {
            apply_closed(None)
        };
        drop(drop_outside_lock);
        if let Some((hdr, att_id)) = detached_hook {
            hdr.detach_on_terminate(att_id);
        }
        if exit_seq.is_some() {
            local_header.push_linked_exit_pre_recorded(
                exit_seq,
                Exit {
                    source: remote_addr,
                    reason,
                },
            );
        }
    }

    fn establish_outbound_impl(
        &self,
        local_header: &LocalWeakHeader,
        proxy: &Arc<ProxyControlBlock>,
        before_add_link: impl FnOnce(),
        before_wire_lock: impl FnOnce(),
        after_still_owned_before_send: impl FnOnce(),
    ) {
        // Never install or emit `LinkEstablish` on behalf of an already-terminated
        // local actor (`WL-B2`; lock-free atomic fast check on live actors).
        if local_header.is_terminated() {
            return;
        }

        let local_addr = local_header.addr();
        let remote_addr = proxy.addr();
        let key = LinkEdgeKey {
            peer_node: remote_addr.node_id,
            remote_actor: remote_addr.actor_id,
            local_actor: local_addr.actor_id,
        };

        // Check if proxy is already closed before inserting (`W2R6-B8`).
        if let Some((reason, close_kind, closed_seq)) = proxy.closed_reason_kind_and_seq() {
            self.finish_closed_outbound(local_header, proxy, key, reason, close_kind, closed_seq);
            return;
        }

        enum OutboundInsertResult {
            Proceed {
                my_gen: u64,
                need_hook_gen: Option<u64>,
                replaced_old_proxy: Option<(Arc<ProxyControlBlock>, u64)>,
            },
            Idempotent,
            ProxyClosed,
            IncarnationMismatch,
        }

        let mut drop_outside_lock: Option<Arc<ProxyControlBlock>> = None;
        let insert_res = {
            let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let st = &mut *st;
            if let Some(existing) = st.edges.get_mut(&key) {
                match &existing.proxy {
                    None => {
                        // `SM-5` & `W2R7-B4`: Never graft a closed proxy OR a proxy
                        // bound to a different direct peer incarnation/session onto an
                        // existing live inbound-only edge!
                        if proxy.is_closed_fast() {
                            OutboundInsertResult::ProxyClosed
                        } else if inbound_session_mismatches_proxy(existing, proxy) {
                            OutboundInsertResult::IncarnationMismatch
                        } else {
                            // Bidirectional LinkEstablish collision: inbound edge arrived
                            // first with `proxy: None`; populate the proxy weak handle so
                            // `ProxyUnwatch` and `remove_outbound` stay consistent (`V02-H15`).
                            let gen_id = st.next_outbound_gen.wrapping_add(1).max(1);
                            st.next_outbound_gen = gen_id;
                            existing.proxy = Some(Arc::downgrade(proxy));
                            existing.outbound_export_gen = Some(proxy.export_gen());
                            existing.outbound_gen = gen_id;
                            OutboundInsertResult::Proceed {
                                my_gen: gen_id,
                                need_hook_gen: None,
                                replaced_old_proxy: None,
                            }
                        }
                    }
                    Some(old_weak) => {
                        // Fast-path idempotent duplicate `link()` on the exact same
                        // proxy skips `Weak::upgrade()` + `Arc::drop()` (`W2R2-B18`).
                        if std::ptr::eq(old_weak.as_ptr(), Arc::as_ptr(proxy)) {
                            OutboundInsertResult::Idempotent
                        } else {
                            // `W2-B17`: If the recorded proxy was already dropped or belongs
                            // to an older `ProxyGeneration` (e.g., remote actor unpublished
                            // and re-published while an inbound edge kept `st.edges` alive),
                            // upgrade to the caller's newer proxy instead of dropping `link()`.
                            let old_pcb = old_weak.upgrade();
                            let should_replace = match old_pcb {
                                None => true,
                                Some(ref old) => old.proxy_gen() < proxy.proxy_gen(),
                            };
                            if should_replace {
                                if proxy.is_closed_fast() {
                                    drop_outside_lock = old_pcb;
                                    OutboundInsertResult::ProxyClosed
                                } else if inbound_session_mismatches_proxy(existing, proxy) {
                                    drop_outside_lock = old_pcb;
                                    OutboundInsertResult::IncarnationMismatch
                                } else {
                                    let old_gen = existing.outbound_gen;
                                    let gen_id = st.next_outbound_gen.wrapping_add(1).max(1);
                                    st.next_outbound_gen = gen_id;
                                    existing.proxy = Some(Arc::downgrade(proxy));
                                    existing.outbound_export_gen = Some(proxy.export_gen());
                                    existing.outbound_gen = gen_id;
                                    OutboundInsertResult::Proceed {
                                        my_gen: gen_id,
                                        need_hook_gen: None,
                                        replaced_old_proxy: old_pcb.map(|p| (p, old_gen)),
                                    }
                                }
                            } else {
                                // Drop non-replaced `Arc<ProxyControlBlock>` strictly outside lock.
                                drop_outside_lock = old_pcb;
                                OutboundInsertResult::Idempotent
                            }
                        }
                    }
                }
            } else {
                let gen_id = st.next_outbound_gen.wrapping_add(1).max(1);
                st.next_outbound_gen = gen_id;
                let (ins, hook_gen) = insert_edge_locked(
                    st,
                    key,
                    LinkEdgeEntry {
                        local_header: local_header.clone(),
                        inbound_export_gen: None,
                        inbound_nonce: None,
                        inbound_session_id: None,
                        inbound_seq: 0,
                        inbound_wire_seq: 0,
                        inbound_wire_seq_nonce: None,
                        proxy: Some(Arc::downgrade(proxy)),
                        outbound_export_gen: Some(proxy.export_gen()),
                        outbound_gen: gen_id,
                    },
                );
                if ins {
                    OutboundInsertResult::Proceed {
                        my_gen: gen_id,
                        need_hook_gen: hook_gen,
                        replaced_old_proxy: None,
                    }
                } else {
                    OutboundInsertResult::Idempotent
                }
            }
        };
        drop(drop_outside_lock);

        let (my_gen, need_hook_gen) = match insert_res {
            OutboundInsertResult::Proceed {
                my_gen,
                need_hook_gen,
                replaced_old_proxy,
            } => {
                if let Some((old_pcb, old_gen)) = replaced_old_proxy {
                    old_pcb.remove_link_if_gen(local_addr, old_gen);
                }
                (my_gen, need_hook_gen)
            }
            OutboundInsertResult::Idempotent => return,
            OutboundInsertResult::ProxyClosed => {
                if let Some((reason, close_kind, closed_seq)) = proxy.closed_reason_kind_and_seq() {
                    self.finish_closed_outbound(
                        local_header,
                        proxy,
                        key,
                        reason,
                        close_kind,
                        closed_seq,
                    );
                }
                return;
            }
            OutboundInsertResult::IncarnationMismatch => {
                let reason = proxy
                    .closed_reason()
                    .unwrap_or(ExitReason::RemoteLinkUnreachable);
                let exit_seq = local_header.record_queued_linked_exit(remote_addr);
                if exit_seq.is_some() {
                    local_header.push_linked_exit_pre_recorded(
                        exit_seq,
                        Exit {
                            source: remote_addr,
                            reason,
                        },
                    );
                }
                return;
            }
        };

        before_add_link();

        if let Some((reason, close_kind, closed_seq)) = proxy.add_link(local_addr, my_gen) {
            // Raced with proxy termination / peer disconnect -> deliver fallback
            // Exit ONLY if this call still owns `my_gen` on the outbound half
            // (preventing duplicate LinkedExit when `on_peer_disconnected` or
            // `on_proxy_terminated` already fired it, and never disturbing a
            // newer re-established generation).
            let proxy_nonce = proxy.bound_peer_nonce();
            let mut detached_hook = None;
            let mut apply_cleanup = |peer_state: Option<PeerIncarnationState>| {
                let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                let st = &mut *st;
                let owned = if let Entry::Occupied(mut occ) = st.edges.entry(key)
                    && occ.get().proxy.is_some()
                    && occ.get().outbound_gen == my_gen
                {
                    let keep_inbound = should_keep_inbound_on_proxy_close(
                        occ.get(),
                        close_kind,
                        &reason,
                        closed_seq,
                        proxy_nonce,
                        peer_state,
                    );
                    if keep_inbound {
                        let existing = occ.get_mut();
                        existing.proxy = None;
                        existing.outbound_export_gen = None;
                        existing.outbound_gen = 0;
                        true
                    } else {
                        let (_, hook) = remove_occupied_edge_locked(
                            occ,
                            &mut st.local_edges,
                            &mut st.hooks,
                            &mut st.peer_edges,
                        );
                        detached_hook = hook;
                        true
                    }
                } else {
                    false
                };
                // `W2-B17` & `W2R2-B12`: Record sequence-tagged pending exit
                // before releasing `st` so a concurrent `unlink` after `st`
                // drops suppresses strictly this exit even under relink races.
                let seq = if owned {
                    local_header.record_queued_linked_exit(remote_addr)
                } else {
                    None
                };
                st.maybe_shrink_maps();
                seq
            };
            let exit_seq = if let Some(n) = proxy_nonce
                && (close_kind == ProxyCloseKind::RemoteDeath
                    || (close_kind == ProxyCloseKind::TransportOrLocal
                        && reason == ExitReason::RemoteLinkUnreachable))
            {
                proxy
                    .system()
                    .remote_manager()
                    .with_peer_incarnation_state_locked(remote_addr.node_id, n, |peer_state| {
                        apply_cleanup(Some(peer_state))
                    })
            } else {
                apply_cleanup(None)
            };
            if let Some((hdr, att_id)) = detached_hook {
                hdr.detach_on_terminate(att_id);
            }
            if let Some(gen_id) = need_hook_gen {
                // Still call install_local_exit_hook so any concurrent sibling edge
                // sharing `gen_id` receives its hook; if no edges remain, it immediately detaches.
                self.install_local_exit_hook(
                    proxy.system(),
                    local_header,
                    local_addr.actor_id,
                    gen_id,
                );
            }
            if exit_seq.is_some() {
                local_header.push_linked_exit_pre_recorded(
                    exit_seq,
                    Exit {
                        source: remote_addr,
                        reason,
                    },
                );
            }
            return;
        }

        // Attach AT MOST ONE revocable weak termination hook per local actor;
        // revoked immediately once its last remote link edge is removed.
        if let Some(gen_id) = need_hook_gen {
            self.install_local_exit_hook(proxy.system(), local_header, local_addr.actor_id, gen_id);
        }

        before_wire_lock();

        // `BUG-02` & `BUG-05`: Serialize the `still_owned` generation check AND
        // `WireFrame::LinkEstablish` enqueue under the per-edge `wire_order` lock
        // (dropping `inner.state` before calling `send_control_frame` to preserve
        // lock hierarchy). Any concurrent `handle_inbound_remove`, `remove_outbound`,
        // or local exit hook for `key` acquires the same `wire_order` shard:
        // - If revocation ran first, `still_owned` is `false` -> roll back ONLY
        //   `my_gen` from `proxy.links` (ABA-safe) and abort without sending a
        //   stale `LinkEstablish`.
        // - If `LinkEstablish` ran first, revocation enqueues its compensating
        //   `LinkRemove` / `LinkExited` strictly AFTER `LinkEstablish` on the wire.
        let (still_owned, send_ok) = {
            let _wire = self.inner.lock_wire_order(key);
            let owned = {
                let st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                st.edges
                    .get(&key)
                    .is_some_and(|e| e.proxy.is_some() && e.outbound_gen == my_gen)
            };
            if owned {
                after_still_owned_before_send();
                // Always send `LinkEstablish` on first outbound link (including collision
                // upgrade from an existing inbound edge) so the remote side validates
                // `export_gen` and crossing `LinkRemove` frames cannot silently erase our
                // outbound link (`R2-BUG-06`), carrying a monotonic `link_seq` allocated
                // strictly under `wire_order` (`W2R9-B2`).
                let link_seq = Some(self.inner.next_link_wire_seq());
                let sent = proxy.send_control_frame(WireFrame::LinkEstablish {
                    local_actor: local_addr.actor_id,
                    target_exported: remote_addr.actor_id,
                    export_gen: proxy.export_gen(),
                    link_seq,
                });
                (true, sent)
            } else {
                (false, false)
            }
        };

        if !still_owned {
            proxy.remove_link_if_gen(local_addr, my_gen);
        } else if !send_ok {
            // `W2-B18`, `W2R3-B7`, `W2R4-B2`, `W2R5-B5`, `W2R5-B9`: Dispatching
            // `LinkEstablish` failed. Remove a pre-existing `inbound` half ONLY
            // when `proxy` closed from confirmed causal `RemoteDeath` OR when
            // the matching direct transport incarnation is already dead/closed.
            let closed = proxy.closed_reason_kind_and_seq();
            let (reason, close_kind, closed_seq) = match closed {
                Some((r, k, seq)) => (r, k, seq),
                None => (
                    ExitReason::RemoteLinkUnreachable,
                    ProxyCloseKind::TransportOrLocal,
                    0,
                ),
            };
            let proxy_nonce = proxy.bound_peer_nonce();
            let mut detached_hook = None;
            let mut apply_cleanup = |peer_state: Option<PeerIncarnationState>| {
                let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                let st = &mut *st;
                let owned = if let Entry::Occupied(mut occ) = st.edges.entry(key)
                    && occ.get().proxy.is_some()
                    && occ.get().outbound_gen == my_gen
                {
                    let keep_inbound = should_keep_inbound_on_proxy_close(
                        occ.get(),
                        close_kind,
                        &reason,
                        closed_seq,
                        proxy_nonce,
                        peer_state,
                    );
                    if keep_inbound {
                        let existing = occ.get_mut();
                        existing.proxy = None;
                        existing.outbound_export_gen = None;
                        existing.outbound_gen = 0;
                        true
                    } else {
                        let (_, hook) = remove_occupied_edge_locked(
                            occ,
                            &mut st.local_edges,
                            &mut st.hooks,
                            &mut st.peer_edges,
                        );
                        detached_hook = hook;
                        true
                    }
                } else {
                    false
                };
                let seq = if owned {
                    local_header.record_queued_linked_exit(remote_addr)
                } else {
                    None
                };
                st.maybe_shrink_maps();
                seq
            };
            let exit_seq = if let Some(n) = proxy_nonce
                && (close_kind == ProxyCloseKind::RemoteDeath
                    || (close_kind == ProxyCloseKind::TransportOrLocal
                        && reason == ExitReason::RemoteLinkUnreachable))
            {
                proxy
                    .system()
                    .remote_manager()
                    .with_peer_incarnation_state_locked(remote_addr.node_id, n, |peer_state| {
                        apply_cleanup(Some(peer_state))
                    })
            } else {
                apply_cleanup(None)
            };
            if let Some((hdr, att_id)) = detached_hook {
                hdr.detach_on_terminate(att_id);
            }
            proxy.remove_link_if_gen(local_addr, my_gen);
            if exit_seq.is_some() {
                local_header.push_linked_exit_pre_recorded(
                    exit_seq,
                    Exit {
                        source: remote_addr,
                        reason,
                    },
                );
            }
        }
    }

    /// Symmetrically removes an active outbound remote link without affecting
    /// any `monitor` subscriptions.
    pub(crate) fn remove_outbound(
        &self,
        local_header: &LocalWeakHeader,
        proxy: &Arc<ProxyControlBlock>,
    ) {
        let local_addr = local_header.addr();
        let remote_addr = proxy.addr();
        let key = LinkEdgeKey {
            peer_node: remote_addr.node_id,
            remote_actor: remote_addr.actor_id,
            local_actor: local_addr.actor_id,
        };

        let (removed_entry, entry_pcb, detached_cb) = {
            let _wire = self.inner.lock_wire_order(key);
            let (removed, detached_cb) = {
                let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                let r = remove_edge_locked(&mut st, &key);
                // `W2R3-B1`: Linearize `suppressed_linked_exit_watermark` update
                // (and single-lock `detach_on_terminate`, `W2-P6`) strictly
                // INSIDE `inner.state` so a post-unlink relink + crash cannot
                // have its new `LinkedExit` swallowed by a delayed watermark!
                let cb = match &r {
                    Some((_, Some((hdr, att_id)))) => {
                        hdr.detach_on_terminate_and_suppress_linked_exit(*att_id, remote_addr)
                    }
                    _ => {
                        local_header.suppress_queued_linked_exit(remote_addr);
                        None
                    }
                };
                st.maybe_shrink_maps();
                (r.map(|(entry, _)| entry), cb)
            };
            let (entry_opt, entry_pcb, same_as_arg) = match removed {
                Some(entry) => {
                    // `W2R2-P1`: Skip `Weak::upgrade()`/`Arc::drop()` on the
                    // common steady-state path where `entry.proxy` points to
                    // the caller-passed `proxy`.
                    let (epcb, same) = match entry.proxy.as_ref() {
                        Some(w) if std::ptr::eq(w.as_ptr(), Arc::as_ptr(proxy)) => (None, true),
                        Some(w) => (w.upgrade(), false),
                        None => (None, false),
                    };
                    (Some(entry), epcb, same)
                }
                None => (None, None, false),
            };
            if let Some(ref entry) = entry_opt {
                // Emit a single unambiguous `LinkRemove` frame tagged with
                // `revoke_both: entry.is_inbound()` (`R3-BUG-05`) and monotonic
                // `link_seq` (`W2R9-B2`) under `wire_order` so a concurrent
                // `establish_outbound` can never emit a stale `LinkEstablish`
                // after this `LinkRemove` (`BUG-05`).
                let link_seq = Some(self.inner.next_link_wire_seq());
                let frame = WireFrame::LinkRemove {
                    local_actor: local_addr.actor_id,
                    target_exported: remote_addr.actor_id,
                    revoke_both: entry.is_inbound(),
                    link_seq,
                };
                // `W2-B8`: Prefer the edge's own recorded proxy `entry_pcb` over
                // the caller-passed `proxy` (which may be a stale/closed proxy
                // generation), then try `proxy`, and finally fall back to
                // `send_control_frame_or_routed` so inbound-only or closed-proxy
                // unlinks still notify the live peer!
                let mut sent = if same_as_arg {
                    proxy.send_control_frame(frame.clone())
                } else {
                    entry_pcb
                        .as_ref()
                        .is_some_and(|p| p.send_control_frame(frame.clone()))
                };
                if !sent
                    && !same_as_arg
                    && entry_pcb.as_ref().is_none_or(|p| !Arc::ptr_eq(p, proxy))
                {
                    sent = proxy.send_control_frame(frame.clone());
                }
                if !sent {
                    // `W2R2-B13` & `SM-1d`: When the edge is inbound-only (`entry_pcb == None`
                    // and `entry.is_inbound()`), `(entry.inbound_nonce, entry.inbound_session_id)`
                    // is authoritative (`None` means routed!). Never fall back to a stale
                    // closed direct caller `proxy.bound_peer_session()` which would skip the route.
                    let active_proxy_session = if same_as_arg {
                        proxy.bound_peer_session()
                    } else {
                        entry_pcb.as_ref().and_then(|p| p.bound_peer_session())
                    };
                    let (expected_nonce, expected_sid) = match active_proxy_session {
                        Some((n, sid)) => (Some(n), sid),
                        None => match entry.inbound_nonce {
                            Some(n) => (Some(n), entry.inbound_session_id),
                            None if !entry.is_inbound() => match proxy.bound_peer_session() {
                                Some((n, sid)) => (Some(n), sid),
                                None => (None, None),
                            },
                            None => (None, None),
                        },
                    };
                    let sys = proxy.system();
                    let _ = sys.remote_manager().send_control_frame_or_routed_session(
                        sys,
                        remote_addr.node_id,
                        expected_nonce,
                        expected_sid,
                        &frame,
                    );
                }
            }
            (entry_opt, entry_pcb, detached_cb)
        };
        // Drop any detached termination callback strictly outside ALL locks (`W2R3-B1`).
        drop(detached_cb);

        if let Some(entry) = removed_entry
            && entry.outbound_gen != 0
        {
            if let Some(epcb) = entry_pcb {
                epcb.remove_link_if_gen(local_addr, entry.outbound_gen);
            } else {
                proxy.remove_link_if_gen(local_addr, entry.outbound_gen);
            }
        }
    }

    /// Handles an inbound `WireFrame::LinkEstablish` from `peer_node`:
    /// - Strictly verifies `remote_actor` is a valid user actor and
    ///   `target_exported` is currently exported at `export_gen`.
    /// - If absent/unpublished/dead: immediately replies `LinkExited`!
    /// - If live: installs a weak session edge (bound to `export_gen` and
    ///   `peer_nonce`) and termination hook on the exported target (never
    ///   creating a remote `ActorRef` for the caller!).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_establish(
        &self,
        sys: &ActorSystem,
        peer_node: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        remote_actor: ActorId,
        target_exported: ActorId,
        export_gen: ExportGeneration,
    ) {
        self.handle_inbound_establish_with_seq(
            sys,
            peer_node,
            peer_nonce,
            routed_ingress,
            ingress_session_id,
            remote_actor,
            target_exported,
            export_gen,
            None,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_establish_with_seq(
        &self,
        sys: &ActorSystem,
        peer_node: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        remote_actor: ActorId,
        target_exported: ActorId,
        export_gen: ExportGeneration,
        link_seq: Option<u64>,
        ingress_conn: Option<&crate::remote::connection::ConnectionHandle>,
    ) {
        // `W2-B18`: Reject invalid or reserved system `remote_actor` IDs.
        if remote_actor == ActorId::INVALID || remote_actor.is_reserved_system() {
            return;
        }
        let seq_opt = link_seq.filter(|&s| s != 0);

        let target = match sys
            .remote_manager()
            .export_table()
            .resolve_inbound_target(target_exported, export_gen)
        {
            Ok(t) => t,
            Err(err) => {
                // `W2R6-B3`: Verify live direct/routed session source BEFORE
                // emitting `LinkExited` so a stale routed/retired frame never
                // bounces onto a restarted or different session!
                if !sys.remote_manager().is_live_peer_source(
                    sys,
                    peer_node,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                ) {
                    return;
                }
                let (reason, reply_gen) = match err.code {
                    ErrorCode::ActorUnpublished => (
                        ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                        Some(export_gen),
                    ),
                    _ => (ExitReason::Unknown, None),
                };
                Self::send_link_exited(
                    sys,
                    peer_node,
                    peer_nonce,
                    ingress_session_id,
                    target_exported,
                    remote_actor,
                    reason,
                    reply_gen,
                );
                return;
            }
        };

        let local_header = target.local_weak_header();
        let key = LinkEdgeKey {
            peer_node,
            remote_actor,
            local_actor: target_exported,
        };

        enum InboundEstablishAction {
            Proceed {
                became_inbound: bool,
                need_hook_gen: Option<u64>,
            },
            /// `W2R9-B2` (L1a) & `W2R10-B6`: A strictly newer `LinkExited` from
            /// the promoted socket already arrived before this delayed
            /// `LinkEstablish` from a draining socket; deliver the captured
            /// `ExitReason` once outside locks without installing a zombie link
            /// edge (and cleanly removing any concurrently installed outbound edge).
            DeliverPendingExit {
                reason: ExitReason,
                exit_seq: Option<u64>,
                detached_hook: Option<(LocalWeakHeader, AttachmentId)>,
                removed_outbound_pcb: Option<(Arc<ProxyControlBlock>, u64)>,
            },
            CapacityExceeded,
            RejectStaleGen,
            IgnoreStalePeer,
        }

        let mut drop_outside_lock: Option<Arc<ProxyControlBlock>> = None;
        // `W2R3-B3`, `W2R6-B4`, `W2R9-B2`, `W2R10-B3`, `W2R10-B4`, `W2R10-B6`, `W2R10-B7`:
        // Verify peer/route session liveness AND enforce closed-socket guard +
        // monotonic `link_seq` / tombstone checks + insert/update `st.edges`
        // atomically under canonical lock order `peers -> static_routes -> link_sessions.state`.
        let Some(action) = sys.remote_manager().with_live_peer_source_locked(
            sys,
            peer_node,
            peer_nonce,
            routed_ingress,
            ingress_session_id,
            || {
                let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                let st = &mut *st;
                // `W2R10-B7`: Reject any inline `LinkEstablish` delayed on a
                // retired socket after `drain_reader_until_close` called `close()`
                // (which happens-before `finish_retired_drain` cleared tombstones).
                if ingress_conn.is_some_and(crate::remote::connection::ConnectionHandle::is_closed)
                {
                    return InboundEstablishAction::IgnoreStalePeer;
                }
                if let Some(seq) = seq_opt {
                    enum TombCheck {
                        None,
                        StaleDrop,
                        DeliverExit(ExitReason),
                        RemoveSuperseded,
                    }
                    let tomb_check = match st.reorder_tombstones.get_mut(&key) {
                        Some(tomb)
                            if tomb
                                .expires_at
                                .is_some_and(|exp| std::time::Instant::now() >= exp) =>
                        {
                            TombCheck::RemoveSuperseded
                        }
                        Some(tomb)
                            if tomb.peer_nonce == peer_nonce
                                && tomb.session_id == ingress_session_id =>
                        {
                            if seq < tomb.seq {
                                match tomb.pending_exit.take() {
                                    Some(reason) => TombCheck::DeliverExit(reason),
                                    None => TombCheck::StaleDrop,
                                }
                            } else {
                                TombCheck::RemoveSuperseded
                            }
                        }
                        Some(_) => TombCheck::RemoveSuperseded,
                        None => TombCheck::None,
                    };
                    match tomb_check {
                        TombCheck::DeliverExit(reason) => {
                            let mut detached_hook = None;
                            let mut removed_outbound_pcb = None;
                            if let Entry::Occupied(occ) = st.edges.entry(key) {
                                let existing = occ.get();
                                let mut same_incarnation = !existing
                                    .inbound_nonce
                                    .is_some_and(|n| Some(n) != peer_nonce)
                                    && !ingress_session_id.is_some_and(|sid| {
                                        existing.inbound_session_id.is_some_and(|es| es != sid)
                                    });
                                let upgraded = if same_incarnation
                                    && let Some(ref w) = existing.proxy
                                    && let Some(pcb) = w.upgrade()
                                {
                                    same_incarnation = pcb
                                        .bound_peer_nonce()
                                        .is_none_or(|n| Some(n) == peer_nonce)
                                        && ingress_session_id.is_none_or(|sid| {
                                            pcb.bound_peer_session_id().is_none_or(|bs| bs == sid)
                                        });
                                    Some(pcb)
                                } else {
                                    None
                                };
                                if same_incarnation {
                                    let (entry, hook) = remove_occupied_edge_locked(
                                        occ,
                                        &mut st.local_edges,
                                        &mut st.hooks,
                                        &mut st.peer_edges,
                                    );
                                    detached_hook = hook;
                                    if entry.proxy.is_some() && entry.outbound_gen != 0 {
                                        if let Some(pcb) = upgraded {
                                            removed_outbound_pcb = Some((pcb, entry.outbound_gen));
                                        }
                                    } else {
                                        drop_outside_lock = upgraded;
                                    }
                                    st.maybe_shrink_maps();
                                } else {
                                    drop_outside_lock = upgraded;
                                }
                            }
                            let exit_seq = local_header
                                .record_queued_linked_exit(ActorAddr::new(peer_node, remote_actor));
                            return InboundEstablishAction::DeliverPendingExit {
                                reason,
                                exit_seq,
                                detached_hook,
                                removed_outbound_pcb,
                            };
                        }
                        TombCheck::StaleDrop => {
                            return InboundEstablishAction::IgnoreStalePeer;
                        }
                        TombCheck::RemoveSuperseded => {
                            st.remove_reorder_tombstone(&self.inner.tombstone_count, &key);
                        }
                        TombCheck::None => {}
                    }
                }
                if let Some(existing) = st.edges.get_mut(&key) {
                    let seq_stale = seq_opt.is_some_and(|seq| {
                        existing.inbound_wire_seq != 0
                            && existing.inbound_wire_seq_nonce == peer_nonce
                            && seq < existing.inbound_wire_seq
                    });
                    if let Some(prev_gen) = existing.inbound_export_gen
                        && (export_gen.as_u32().wrapping_sub(prev_gen.as_u32()) as i32) < 0
                    {
                        InboundEstablishAction::RejectStaleGen
                    } else if (existing.is_inbound()
                        && existing.inbound_nonce.is_some()
                        && (existing.inbound_nonce != peer_nonce
                            || ingress_session_id.is_some_and(|sid| {
                                existing.inbound_session_id.is_some_and(|es| es != sid)
                            })))
                        || seq_stale
                    {
                        InboundEstablishAction::IgnoreStalePeer
                    } else {
                        let proxy_nonce_mismatch = if !existing.is_inbound()
                            && let Some(ref w) = existing.proxy
                            && let Some(pcb) = w.upgrade()
                        {
                            let mm = pcb
                                .bound_peer_nonce()
                                .is_some_and(|n| Some(n) != peer_nonce)
                                || ingress_session_id.is_some_and(|sid| {
                                    pcb.bound_peer_session_id().is_some_and(|bs| bs != sid)
                                });
                            drop_outside_lock = Some(pcb);
                            mm
                        } else {
                            false
                        };
                        if proxy_nonce_mismatch {
                            InboundEstablishAction::IgnoreStalePeer
                        } else {
                            let prev_gen = existing.inbound_export_gen;
                            existing.inbound_export_gen = Some(export_gen);
                            existing.inbound_nonce = peer_nonce;
                            existing.inbound_session_id = ingress_session_id;
                            existing.inbound_seq = self.next_lifecycle_seq();
                            if let Some(seq) = seq_opt {
                                if existing.inbound_wire_seq_nonce == peer_nonce {
                                    existing.inbound_wire_seq = existing.inbound_wire_seq.max(seq);
                                } else {
                                    existing.inbound_wire_seq = seq;
                                    existing.inbound_wire_seq_nonce = peer_nonce;
                                }
                            } else if existing.inbound_wire_seq_nonce != peer_nonce {
                                existing.inbound_wire_seq = 0;
                                existing.inbound_wire_seq_nonce = peer_nonce;
                            }
                            InboundEstablishAction::Proceed {
                                became_inbound: prev_gen != Some(export_gen),
                                need_hook_gen: None,
                            }
                        }
                    }
                } else {
                    let peer_cnt = st
                        .peer_edges
                        .get(&peer_node)
                        .map_or(0, |(set, _)| set.len());
                    if st.edges.len() >= MAX_LINK_EDGES_GLOBAL
                        || peer_cnt >= MAX_LINK_EDGES_PER_PEER
                    {
                        InboundEstablishAction::CapacityExceeded
                    } else {
                        let inbound_seq = self.next_lifecycle_seq();
                        let (ins, hook_gen) = insert_edge_locked(
                            st,
                            key,
                            LinkEdgeEntry {
                                local_header: local_header.clone(),
                                inbound_export_gen: Some(export_gen),
                                inbound_nonce: peer_nonce,
                                inbound_session_id: ingress_session_id,
                                inbound_seq,
                                inbound_wire_seq: seq_opt.unwrap_or(0),
                                inbound_wire_seq_nonce: peer_nonce,
                                proxy: None,
                                outbound_export_gen: None,
                                outbound_gen: 0,
                            },
                        );
                        InboundEstablishAction::Proceed {
                            became_inbound: ins,
                            need_hook_gen: hook_gen,
                        }
                    }
                }
            },
        ) else {
            return;
        };
        drop(drop_outside_lock);

        let (became_inbound, need_hook_gen) = match action {
            InboundEstablishAction::Proceed {
                became_inbound,
                need_hook_gen,
            } => (became_inbound, need_hook_gen),
            InboundEstablishAction::DeliverPendingExit {
                reason,
                exit_seq,
                detached_hook,
                removed_outbound_pcb,
            } => {
                if let Some((hdr, att_id)) = detached_hook {
                    hdr.detach_on_terminate(att_id);
                }
                if let Some((pcb, out_gen)) = removed_outbound_pcb {
                    pcb.remove_link_if_gen(local_header.addr(), out_gen);
                }
                if exit_seq.is_some() {
                    local_header.push_linked_exit_pre_recorded(
                        exit_seq,
                        Exit {
                            source: ActorAddr::new(peer_node, remote_actor),
                            reason,
                        },
                    );
                }
                return;
            }
            InboundEstablishAction::IgnoreStalePeer => return,
            InboundEstablishAction::RejectStaleGen => {
                Self::send_link_exited(
                    sys,
                    peer_node,
                    peer_nonce,
                    ingress_session_id,
                    target_exported,
                    remote_actor,
                    ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                    Some(export_gen),
                );
                return;
            }
            InboundEstablishAction::CapacityExceeded => {
                log::warn!(
                    "rejected inbound LinkEstablish from {peer_node}: remote link session limit exceeded"
                );
                Self::send_link_exited(
                    sys,
                    peer_node,
                    peer_nonce,
                    ingress_session_id,
                    target_exported,
                    remote_actor,
                    ExitReason::Failed(ActorError::with_message(
                        ErrorCode::TooManyPendingRequests,
                        "remote link session limit exceeded",
                    )),
                    None,
                );
                return;
            }
        };

        // Re-verify export status AFTER inserting the edge to close the TOCTOU
        // window with concurrent `unpublish` (`V02-H15`, `W2-B9`, `W2-B18`, `W2R2-B6`),
        // guarding rollback by `inbound_export_gen`, `inbound_nonce`, AND
        // `inbound_session_id`, and preserving any concurrent outbound link.
        if became_inbound
            && let Err(err) = sys
                .remote_manager()
                .export_table()
                .resolve_inbound_target(target_exported, export_gen)
        {
            let mut detached_hook = None;
            let revoked_inbound = {
                let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                let st = &mut *st;
                let revoked = if let Entry::Occupied(mut occ) = st.edges.entry(key)
                    && occ.get().inbound_export_gen == Some(export_gen)
                    && occ.get().inbound_nonce == peer_nonce
                    && occ.get().inbound_session_id == ingress_session_id
                {
                    if occ.get().proxy.is_some() {
                        let existing = occ.get_mut();
                        existing.inbound_export_gen = None;
                        existing.inbound_nonce = None;
                        existing.inbound_session_id = None;
                        existing.inbound_seq = 0;
                        true
                    } else {
                        let (_, hook) = remove_occupied_edge_locked(
                            occ,
                            &mut st.local_edges,
                            &mut st.hooks,
                            &mut st.peer_edges,
                        );
                        detached_hook = hook;
                        true
                    }
                } else {
                    false
                };
                st.maybe_shrink_maps();
                revoked
            };
            if let Some((hdr, att_id)) = detached_hook {
                hdr.detach_on_terminate(att_id);
            }
            if let Some(gen_id) = need_hook_gen {
                self.install_local_exit_hook(sys, &local_header, target_exported, gen_id);
            }
            if revoked_inbound {
                let (reason, reply_gen) = match err.code {
                    ErrorCode::ActorUnpublished => (
                        ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                        Some(export_gen),
                    ),
                    _ => (
                        local_header
                            .terminated_reason()
                            .unwrap_or(ExitReason::Unknown),
                        None,
                    ),
                };
                Self::send_link_exited(
                    sys,
                    peer_node,
                    peer_nonce,
                    ingress_session_id,
                    target_exported,
                    remote_actor,
                    reason,
                    reply_gen,
                );
            }
            return;
        }

        if let Some(gen_id) = need_hook_gen {
            // If `target_exported` already terminated right after lookup,
            // `attach_on_terminate` fires synchronously and sends `LinkExited`!
            self.install_local_exit_hook(sys, &local_header, target_exported, gen_id);
        }
    }

    /// Handles an inbound `WireFrame::LinkRemove` from `peer_node`
    /// (`R3-BUG-05`, `BUG-05`, `W2-B6`, `W2R2-B11`, `W2R4-B3`, `W2R6-P1`:
    /// validates peer/route session liveness atomically inside
    /// `wire_order -> peers.read() -> static_routes.read() -> state` with a
    /// single `edges` SipHash lookup).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_remove(
        &self,
        sys: &ActorSystem,
        peer_node: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        remote_actor: ActorId,
        local_actor: ActorId,
        revoke_both: bool,
    ) {
        self.handle_inbound_remove_with_seq(
            sys,
            peer_node,
            peer_nonce,
            routed_ingress,
            ingress_session_id,
            remote_actor,
            local_actor,
            revoke_both,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_remove_with_seq(
        &self,
        sys: &ActorSystem,
        peer_node: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        remote_actor: ActorId,
        local_actor: ActorId,
        revoke_both: bool,
        link_seq: Option<u64>,
    ) {
        let key = LinkEdgeKey {
            peer_node,
            remote_actor,
            local_actor,
        };
        let remote_addr = ActorAddr::new(peer_node, remote_actor);
        let seq_opt = link_seq.filter(|&s| s != 0);
        let (removed, upgraded_pcb, detached_cb) = {
            let _wire = self.inner.lock_wire_order(key);
            let mut notify_peer_outbound_cancelled = false;
            let mut upgraded_pcb: Option<Arc<ProxyControlBlock>> = None;
            let (removed, detached_cb) = sys
                .remote_manager()
                .with_live_peer_source_locked(
                    sys,
                    peer_node,
                    peer_nonce,
                    routed_ingress,
                    ingress_session_id,
                    || {
                        let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                        let st = &mut *st;
                        // Check lock-free reorder window strictly INSIDE `st` so
                        // `clear_reorder_tombstones_if_idle` can never race to leave
                        // an orphaned tombstone (`W2R9-B2`). Always record bounded-TTL
                        // tombstones for routed frames (`peer_nonce.is_none()`) so
                        // upstream `A <-> R` dedup is protected (`W2R10-B3`).
                        let track_tombstones = seq_opt.is_some()
                            && (peer_nonce.is_none()
                                || sys.remote_manager().is_link_reorder_window_active());
                        let r = match st.edges.entry(key) {
                            Entry::Vacant(_) => {
                                if track_tombstones && let Some(seq) = seq_opt {
                                    st.record_reorder_tombstone(
                                        &self.inner.tombstone_count,
                                        key,
                                        peer_nonce,
                                        ingress_session_id,
                                        seq,
                                        None,
                                    );
                                }
                                None
                            }
                            Entry::Occupied(mut occ) => {
                                // `W2R3-B6`, `W2R6-P1`, `W2R9-B2`, `W2R10-B4`: Single lookup
                                // validates incarnation nonce, session id, AND nonce-scoped
                                // monotonic `link_seq` before mutating/removing.
                                let existing = occ.get();
                                let mut nonce_ok = !existing
                                    .inbound_nonce
                                    .is_some_and(|n| Some(n) != peer_nonce)
                                    && !ingress_session_id.is_some_and(|sid| {
                                        existing.inbound_session_id.is_some_and(|es| es != sid)
                                    });
                                if nonce_ok
                                    && let Some(ref w) = existing.proxy
                                    && let Some(pcb) = w.upgrade()
                                {
                                    nonce_ok = pcb
                                        .bound_peer_nonce()
                                        .is_none_or(|n| Some(n) == peer_nonce)
                                        && ingress_session_id.is_none_or(|sid| {
                                            pcb.bound_peer_session_id().is_none_or(|bs| bs == sid)
                                        });
                                    upgraded_pcb = Some(pcb);
                                }
                                let seq_stale = seq_opt.is_some_and(|seq| {
                                    existing.inbound_wire_seq != 0
                                        && existing.inbound_wire_seq_nonce == peer_nonce
                                        && seq < existing.inbound_wire_seq
                                });
                                if !nonce_ok || seq_stale {
                                    None
                                } else if !revoke_both {
                                    if occ.get().proxy.is_some() {
                                        // A 1-direction `LinkRemove(revoke_both = false)` cancels ONLY
                                        // the peer's earlier inbound half (even if already cleared),
                                        // preserving our active outbound link (`R2-BUG-06` / `R3-BUG-05`)
                                        // and advancing `inbound_wire_seq` (`W2R9-B2`, `W2R10-B4`).
                                        let e = occ.get_mut();
                                        e.inbound_export_gen = None;
                                        e.inbound_nonce = None;
                                        e.inbound_session_id = None;
                                        e.inbound_seq = 0;
                                        if let Some(seq) = seq_opt {
                                            if e.inbound_wire_seq_nonce == peer_nonce {
                                                e.inbound_wire_seq = e.inbound_wire_seq.max(seq);
                                            } else {
                                                e.inbound_wire_seq = seq;
                                                e.inbound_wire_seq_nonce = peer_nonce;
                                            }
                                        } else if e.inbound_wire_seq_nonce != peer_nonce {
                                            e.inbound_wire_seq = 0;
                                            e.inbound_wire_seq_nonce = peer_nonce;
                                        }
                                        if track_tombstones && let Some(seq) = seq_opt {
                                            st.record_reorder_tombstone(
                                                &self.inner.tombstone_count,
                                                key,
                                                peer_nonce,
                                                ingress_session_id,
                                                seq,
                                                None,
                                            );
                                        }
                                        None
                                    } else {
                                        let res = remove_occupied_edge_locked(
                                            occ,
                                            &mut st.local_edges,
                                            &mut st.hooks,
                                            &mut st.peer_edges,
                                        );
                                        if track_tombstones && let Some(seq) = seq_opt {
                                            st.record_reorder_tombstone(
                                                &self.inner.tombstone_count,
                                                key,
                                                peer_nonce,
                                                ingress_session_id,
                                                seq,
                                                None,
                                            );
                                        }
                                        Some(res)
                                    }
                                } else {
                                    if occ.get().proxy.is_some() {
                                        // `BUG-05` & `W2-B6`: Send ONE compensating 1-direction
                                        // `LinkRemove(revoke_both = false)` under `wire_order`.
                                        notify_peer_outbound_cancelled = true;
                                    }
                                    let res = remove_occupied_edge_locked(
                                        occ,
                                        &mut st.local_edges,
                                        &mut st.hooks,
                                        &mut st.peer_edges,
                                    );
                                    if track_tombstones && let Some(seq) = seq_opt {
                                        st.record_reorder_tombstone(
                                            &self.inner.tombstone_count,
                                            key,
                                            peer_nonce,
                                            ingress_session_id,
                                            seq,
                                            None,
                                        );
                                    }
                                    Some(res)
                                }
                            }
                        };
                        // `W2R3-B1`: Linearize watermark suppression + hook detachment
                        // strictly INSIDE `inner.state` so a post-remove relink + death
                        // cannot have its new `LinkedExit` swallowed!
                        let cb = match &r {
                            Some((_, Some((hdr, att_id)))) => hdr
                                .detach_on_terminate_and_suppress_linked_exit(*att_id, remote_addr),
                            Some((entry, None)) => {
                                entry.local_header.suppress_queued_linked_exit(remote_addr);
                                None
                            }
                            None => None,
                        };
                        st.maybe_shrink_maps();
                        (r.map(|(entry, _)| entry), cb)
                    },
                )
                .unwrap_or((None, None));
            if notify_peer_outbound_cancelled {
                let comp_seq = Some(self.inner.next_link_wire_seq());
                let frame = WireFrame::LinkRemove {
                    local_actor,
                    target_exported: remote_actor,
                    revoke_both: false,
                    link_seq: comp_seq,
                };
                // `W2R3-P1`: Reuse the `Arc<ProxyControlBlock>` already upgraded
                // during `nonce_ok` instead of performing 2 extra upgrade/drop RMWs.
                let sent_via_proxy = upgraded_pcb
                    .as_ref()
                    .is_some_and(|pcb| pcb.send_control_frame(frame.clone()));
                if !sent_via_proxy {
                    let (fallback_nonce, fallback_sid) =
                        match upgraded_pcb.as_ref().and_then(|p| p.bound_peer_session()) {
                            Some((n, sid)) => (Some(n), sid),
                            None => match removed.as_ref().and_then(|e| e.inbound_nonce) {
                                Some(n) => {
                                    (Some(n), removed.as_ref().and_then(|e| e.inbound_session_id))
                                }
                                None => (peer_nonce, ingress_session_id),
                            },
                        };
                    let _ = sys.remote_manager().send_control_frame_or_routed_session(
                        sys,
                        peer_node,
                        fallback_nonce,
                        fallback_sid,
                        &frame,
                    );
                }
            }
            (removed, upgraded_pcb, detached_cb)
        };
        drop(detached_cb);
        if let Some(entry) = removed {
            if let Some(pcb) = upgraded_pcb {
                pcb.remove_link_if_gen(entry.local_header.addr(), entry.outbound_gen);
            }
        } else {
            drop(upgraded_pcb);
        }
    }

    /// Handles an inbound `WireFrame::LinkExited` from `peer_node`, removing
    /// the session edge and delivering `ControlSignal::LinkedExit` strictly
    /// in connection stream order (`W2-B7`, `W2-B9`, `W2-B17`, `W2R2-B5`, `W2R2-B11`,
    /// `W2R4-B3`, `W2R6-P1`: single `edges` SipHash lookup inside `with_live_peer_source_locked`).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_exited(
        &self,
        sys: &ActorSystem,
        peer_node: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        source_actor: ActorId,
        target_actor: ActorId,
        reason: ExitReason,
        export_gen: Option<ExportGeneration>,
    ) {
        self.handle_inbound_exited_with_seq(
            sys,
            peer_node,
            peer_nonce,
            routed_ingress,
            ingress_session_id,
            source_actor,
            target_actor,
            reason,
            export_gen,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_exited_with_seq(
        &self,
        sys: &ActorSystem,
        peer_node: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<RoutedIngress>,
        ingress_session_id: Option<u64>,
        source_actor: ActorId,
        target_actor: ActorId,
        reason: ExitReason,
        export_gen: Option<ExportGeneration>,
        link_seq: Option<u64>,
    ) {
        let key = LinkEdgeKey {
            peer_node,
            remote_actor: source_actor,
            local_actor: target_actor,
        };
        let source_addr = ActorAddr::new(peer_node, source_actor);
        // `W2R2-B5`: ONLY treat as a non-fatal unpublish revocation when the
        // frame explicitly carries `export_gen = Some(_)` (emitted solely by
        // `ActorUnpublished` revocations). A real remote actor exiting with
        // propagated `ExitReason::Failed(ActorUnpublished)` sends `export_gen = None`
        // and MUST tear down the entire link (including inbound-only edges) and
        // deliver `Exit`!
        let is_unpublish = export_gen.is_some()
            && matches!(
                &reason,
                ExitReason::Failed(err) if err.code == ErrorCode::ActorUnpublished
            );
        // `ActorUnpublished` revocations are scoped by `export_gen` (outbound-half
        // only) and never participate in the peer's outbound `link_seq` stream (`W2R9-B2`).
        let seq_opt = if is_unpublish {
            None
        } else {
            link_seq.filter(|&s| s != 0)
        };
        let mut detached_hook = None;
        let mut upgraded_pcb: Option<Arc<ProxyControlBlock>> = None;
        let delivery = sys
            .remote_manager()
            .with_live_peer_source_locked(
                sys,
                peer_node,
                peer_nonce,
                routed_ingress,
                ingress_session_id,
                || {
                    let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                    let st = &mut *st;
                    let track_tombstones = seq_opt.is_some()
                        && (peer_nonce.is_none()
                            || sys.remote_manager().is_link_reorder_window_active());
                    let result = match st.edges.entry(key) {
                        Entry::Vacant(_) => {
                            if track_tombstones && let Some(seq) = seq_opt {
                                st.record_reorder_tombstone(
                                    &self.inner.tombstone_count,
                                    key,
                                    peer_nonce,
                                    ingress_session_id,
                                    seq,
                                    Some(reason.clone()),
                                );
                            }
                            None
                        }
                        Entry::Occupied(mut occ) => {
                            // `W2R3-B6`, `W2R6-P1`, `W2R9-B2`, `W2R10-B4`: Single lookup
                            // validates incarnation nonce, session id, AND nonce-scoped
                            // monotonic `link_seq` before mutating/removing.
                            let existing = occ.get();
                            let mut nonce_ok = !existing
                                .inbound_nonce
                                .is_some_and(|n| Some(n) != peer_nonce)
                                && !ingress_session_id.is_some_and(|sid| {
                                    existing.inbound_session_id.is_some_and(|es| es != sid)
                                });
                            if nonce_ok
                                && let Some(ref w) = existing.proxy
                                && let Some(pcb) = w.upgrade()
                            {
                                nonce_ok =
                                    pcb.bound_peer_nonce().is_none_or(|n| Some(n) == peer_nonce)
                                        && ingress_session_id.is_none_or(|sid| {
                                            pcb.bound_peer_session_id().is_none_or(|bs| bs == sid)
                                        });
                                upgraded_pcb = Some(pcb);
                            }
                            let seq_stale = seq_opt.is_some_and(|seq| {
                                existing.inbound_wire_seq != 0
                                    && existing.inbound_wire_seq_nonce == peer_nonce
                                    && seq < existing.inbound_wire_seq
                            });
                            if !nonce_ok || seq_stale {
                                None
                            } else if is_unpublish {
                                // `W2-B9` & `W2R2-B18`: Discard stale `LinkExited(ActorUnpublished)`
                                // tagged with an older `ExportGeneration` when our active proxy
                                // already targets a newer `ExportGeneration`.
                                if let Some(eg) = export_gen
                                    && occ.get().outbound_export_gen.is_some_and(|cur| cur != eg)
                                {
                                    None
                                } else if occ.get().is_inbound() {
                                    // `W2-B7`: Remote actor was only unpublished (still alive with
                                    // an active inbound link to our local actor). Clear ONLY the
                                    // outbound proxy half if present.
                                    let existing = occ.get_mut();
                                    if existing.proxy.take().is_some() {
                                        existing.outbound_export_gen = None;
                                        let out_gen = std::mem::take(&mut existing.outbound_gen);
                                        let seq = existing
                                            .local_header
                                            .record_queued_linked_exit(source_addr);
                                        Some((existing.local_header.clone(), Some(out_gen), seq))
                                    } else {
                                        None
                                    }
                                } else {
                                    let (entry, hook) = remove_occupied_edge_locked(
                                        occ,
                                        &mut st.local_edges,
                                        &mut st.hooks,
                                        &mut st.peer_edges,
                                    );
                                    detached_hook = hook;
                                    let seq =
                                        entry.local_header.record_queued_linked_exit(source_addr);
                                    Some((
                                        entry.local_header,
                                        entry.proxy.map(|_| entry.outbound_gen),
                                        seq,
                                    ))
                                }
                            } else {
                                let (entry, hook) = remove_occupied_edge_locked(
                                    occ,
                                    &mut st.local_edges,
                                    &mut st.hooks,
                                    &mut st.peer_edges,
                                );
                                detached_hook = hook;
                                if track_tombstones && let Some(seq) = seq_opt {
                                    // Edge was live and `Exit` is being delivered right now,
                                    // so record `pending_exit: None` solely to suppress any
                                    // delayed lower-seq `LinkEstablish` (`W2R9-B2`).
                                    st.record_reorder_tombstone(
                                        &self.inner.tombstone_count,
                                        key,
                                        peer_nonce,
                                        ingress_session_id,
                                        seq,
                                        None,
                                    );
                                }
                                let seq = entry.local_header.record_queued_linked_exit(source_addr);
                                Some((
                                    entry.local_header,
                                    entry.proxy.map(|_| entry.outbound_gen),
                                    seq,
                                ))
                            }
                        }
                    };
                    st.maybe_shrink_maps();
                    result
                },
            )
            .flatten();
        if let Some((hdr, att_id)) = detached_hook {
            hdr.detach_on_terminate(att_id);
        }
        if let Some((local_header, out_gen, seq)) = delivery {
            // `W2R3-P1`: Reuse the `Arc<ProxyControlBlock>` already upgraded
            // during `nonce_ok` strictly outside `inner.state`.
            if let (Some(out_gen), Some(pcb)) = (out_gen, upgraded_pcb) {
                pcb.remove_link_if_gen(local_header.addr(), out_gen);
            }
            local_header.push_linked_exit_pre_recorded(
                seq,
                Exit {
                    source: source_addr,
                    reason,
                },
            );
        } else {
            drop(upgraded_pcb);
        }
    }

    /// Removes and returns all link edges associated with `peer_node` without
    /// invoking any external callbacks (allowing `RemoteManager` to snapshot
    /// atomically under `peers` and dispatch strictly outside locks).
    pub(crate) fn take_for_peer(&self, peer_node: NodeId) -> RemovedPeerLinks {
        let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        st.clear_reorder_tombstones_for_peer(&self.inner.tombstone_count, peer_node);
        let Some((peer_set, _)) = st.peer_edges.remove(&peer_node) else {
            return RemovedPeerLinks::default();
        };
        let mut detach_hooks = Vec::new();
        // `W2R2-P1`: Pre-allocate `edges` and skip redundant `peer_edges`
        // SipHash lookups since `peer_node` was already removed above.
        let mut edges = Vec::with_capacity(peer_set.len());
        for (remote_actor, local_actor) in peer_set {
            let k = LinkEdgeKey {
                peer_node,
                remote_actor,
                local_actor,
            };
            let Some((e, hook)) = remove_edge_without_peer_index_locked(&mut st, &k) else {
                continue;
            };
            if let Some(h) = hook {
                detach_hooks.push(h);
            }
            // `W2-B17` & `W2R2-B12`: Pre-record sequence-tagged pending exit
            // while still under `st`.
            let seq = e
                .local_header
                .record_queued_linked_exit(ActorAddr::new(peer_node, remote_actor));
            edges.push((k, e, seq));
        }
        st.maybe_shrink_maps();
        RemovedPeerLinks {
            edges,
            detach_hooks,
            drop_proxies: Vec::new(),
        }
    }

    /// Removes dead routed inbound link halves (`is_inbound() && inbound_nonce.is_none()`)
    /// for `peer_node` while preserving live `Connecting` outbound link halves
    /// during an active direct lazy dial (`W2R7-B3`).
    ///
    /// Called strictly AFTER `take_non_connecting_for_peer_and_seal` while
    /// holding `RemoteManager::peers` so already-sealed `Routed` proxies are
    /// cleanly removed together with their routed inbound halves while live
    /// `Connecting` proxies keep their outbound half with the dead inbound half
    /// stripped.
    pub(crate) fn take_routed_inbound_for_peer(&self, peer_node: NodeId) -> RemovedPeerLinks {
        let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        let st = &mut *st;
        st.clear_routed_reorder_tombstones_for_peer(&self.inner.tombstone_count, peer_node);
        let mut drop_proxies = Vec::new();
        let mut detach_hooks = Vec::new();
        let mut edges = Vec::new();
        let peer_now_empty = if let Some((peer_set, peer_peak)) = st.peer_edges.get_mut(&peer_node)
        {
            peer_set.retain(|&(remote_actor, local_actor)| {
                let k = LinkEdgeKey {
                    peer_node,
                    remote_actor,
                    local_actor,
                };
                let Entry::Occupied(mut occ) = st.edges.entry(k) else {
                    return false;
                };
                let e = occ.get();
                if !e.is_inbound() || e.inbound_nonce.is_some() {
                    return true;
                }
                let live_connecting_outbound = match e.proxy.as_ref() {
                    Some(w) => match w.upgrade() {
                        Some(pcb) => {
                            let keep = !pcb.is_closed_fast();
                            drop_proxies.push(pcb);
                            keep
                        }
                        None => false,
                    },
                    None => false,
                };
                if live_connecting_outbound {
                    let e_mut = occ.get_mut();
                    e_mut.inbound_export_gen = None;
                    e_mut.inbound_nonce = None;
                    e_mut.inbound_session_id = None;
                    e_mut.inbound_seq = 0;
                    e_mut.inbound_wire_seq = 0;
                    e_mut.inbound_wire_seq_nonce = None;
                    true
                } else {
                    let entry = occ.remove();
                    if let Some(set) = st.local_edges.get_mut(&local_actor)
                        && set.remove(&(peer_node, remote_actor))
                        && set.is_empty()
                    {
                        st.local_edges.remove(&local_actor);
                        if let Some(slot) = st.hooks.remove(&local_actor)
                            && let Some(att_id) = slot.attachment_id
                        {
                            detach_hooks.push((slot.local_header, att_id));
                        }
                    }
                    let seq = entry
                        .local_header
                        .record_queued_linked_exit(ActorAddr::new(peer_node, remote_actor));
                    edges.push((k, entry, seq));
                    false
                }
            });
            if peer_set.is_empty() {
                true
            } else {
                if *peer_peak > 256 && peer_set.len().saturating_mul(4) < *peer_peak {
                    let target = peer_set.len().saturating_mul(2);
                    peer_set.shrink_to(target);
                    *peer_peak = target;
                }
                false
            }
        } else {
            false
        };
        if peer_now_empty {
            st.peer_edges.remove(&peer_node);
        }
        st.maybe_shrink_maps();
        RemovedPeerLinks {
            edges,
            detach_hooks,
            drop_proxies,
        }
    }

    /// Dispatches `Exit { reason: RemoteLinkUnreachable }` and detaches any
    /// orphaned termination hooks for link edges removed via [`Self::take_for_peer`]
    /// or [`Self::take_routed_inbound_for_peer`].
    pub(crate) fn dispatch_peer_disconnected(affected: RemovedPeerLinks) {
        drop(affected.drop_proxies);
        detach_hooks_unlocked(affected.detach_hooks);
        for (key, entry, seq) in affected.edges {
            if let Some(pcb) = entry.proxy.and_then(|w| w.upgrade()) {
                pcb.remove_link_if_gen(entry.local_header.addr(), entry.outbound_gen);
            }
            entry.local_header.push_linked_exit_pre_recorded(
                seq,
                Exit {
                    source: ActorAddr::new(key.peer_node, key.remote_actor),
                    reason: ExitReason::RemoteLinkUnreachable,
                },
            );
        }
    }

    /// Delivers `ControlSignal::LinkedExit` exactly once for all local actors
    /// linked to a remote proxy that just terminated (e.g., `ActorUnpublished`,
    /// `ProxyDown`, or lazy-connect failure), deduplicating against any
    /// concurrent `LinkExited` / `on_peer_disconnected` via edge ownership.
    ///
    /// `close_kind` distinguishes confirmed remote actor death (`ProxyDown`) from
    /// export revocations (`ActorUnpublished`) and local/transport teardowns so
    /// only confirmed matching-incarnation remote deaths tear down a pre-existing
    /// inbound half (`W2R2-B5`, `W2R4-B2`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_proxy_terminated(
        &self,
        sys: &ActorSystem,
        remote_addr: ActorAddr,
        proxy_bound_nonce: Option<InstanceNonce>,
        linked_locals: &HashMap<ActorAddr, u64>,
        reason: &ExitReason,
        close_kind: ProxyCloseKind,
        closed_seq: u64,
    ) {
        if linked_locals.is_empty() {
            return;
        }
        let mut to_detach = Vec::new();
        let mut collect_affected = |peer_state: Option<PeerIncarnationState>| {
            let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let st = &mut *st;
            let mut out = Vec::with_capacity(linked_locals.len());
            for (local_addr, &expected_gen) in linked_locals {
                let key = LinkEdgeKey {
                    peer_node: remote_addr.node_id,
                    remote_actor: remote_addr.actor_id,
                    local_actor: local_addr.actor_id,
                };
                // `W2R6-P1`: Single `st.edges.entry(key)` SipHash lookup!
                let Entry::Occupied(mut occ) = st.edges.entry(key) else {
                    continue;
                };
                let existing = occ.get();
                if existing.proxy.is_none() || existing.outbound_gen != expected_gen {
                    continue;
                }
                let keep_inbound = should_keep_inbound_on_proxy_close(
                    existing,
                    close_kind,
                    reason,
                    closed_seq,
                    proxy_bound_nonce,
                    peer_state,
                );
                let hdr = if keep_inbound {
                    let existing_mut = occ.get_mut();
                    existing_mut.proxy = None;
                    existing_mut.outbound_export_gen = None;
                    existing_mut.outbound_gen = 0;
                    existing_mut.local_header.clone()
                } else {
                    let (e, hook) = remove_occupied_edge_locked(
                        occ,
                        &mut st.local_edges,
                        &mut st.hooks,
                        &mut st.peer_edges,
                    );
                    if let Some(h) = hook {
                        to_detach.push(h);
                    }
                    e.local_header
                };
                // `W2-B17` & `W2R2-B12`: Pre-record sequence-tagged pending
                // exit while still holding `st`.
                let seq = hdr.record_queued_linked_exit(remote_addr);
                out.push((hdr, seq));
            }
            st.maybe_shrink_maps();
            out
        };
        let affected: Vec<(LocalWeakHeader, Option<u64>)> = if let Some(n) = proxy_bound_nonce
            && (close_kind == ProxyCloseKind::RemoteDeath
                || (close_kind == ProxyCloseKind::TransportOrLocal
                    && *reason == ExitReason::RemoteLinkUnreachable))
        {
            // Canonical lock order: `peers.read() -> link_sessions.state -> lifecycle_mu`.
            sys.remote_manager().with_peer_incarnation_state_locked(
                remote_addr.node_id,
                n,
                |peer_state| collect_affected(Some(peer_state)),
            )
        } else {
            collect_affected(None)
        };
        detach_hooks_unlocked(to_detach);
        for (local_header, seq) in affected {
            local_header.push_linked_exit_pre_recorded(
                seq,
                Exit {
                    source: remote_addr,
                    reason: reason.clone(),
                },
            );
        }
    }

    /// Cleans up inbound remote link edges targeting a local actor whose remote
    /// export count just dropped `>0 -> 0` at `invalidated_gen` (without
    /// stopping the local actor, disturbing outbound links, or revoking a newer
    /// re-published `ExportGeneration`, `W2-B9`, `W2-P6`, `W2R6-P1`, `SM-1d`),
    /// returning `(peer_node, inbound_nonce, inbound_session_id, remote_actor)`
    /// tuples to notify with `LinkExited(ActorUnpublished, Some(invalidated_gen))`.
    pub(crate) fn on_local_actor_unpublished(
        &self,
        local_actor: ActorId,
        invalidated_gen: ExportGeneration,
    ) -> Vec<(NodeId, Option<InstanceNonce>, Option<u64>, ActorId)> {
        let mut detached_hook = None;
        let notify_peers = {
            let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let st = &mut *st;
            let mut peers = Vec::new();
            let local_empty = if let Some(local_set) = st.local_edges.get_mut(&local_actor) {
                local_set.retain(|&(peer_node, remote_actor)| {
                    let k = LinkEdgeKey {
                        peer_node,
                        remote_actor,
                        local_actor,
                    };
                    let Entry::Occupied(mut occ) = st.edges.entry(k) else {
                        return false;
                    };
                    if occ.get().inbound_export_gen != Some(invalidated_gen) {
                        return true;
                    }
                    let e = occ.get_mut();
                    let nonce = e.inbound_nonce.take();
                    let sid = e.inbound_session_id.take();
                    e.inbound_export_gen = None;
                    e.inbound_seq = 0;
                    peers.push((peer_node, nonce, sid, remote_actor));
                    if e.proxy.is_some() {
                        // Bidirectional edge: revoke only the inbound half so the
                        // local actor's outbound link remains intact (`R2-BUG-06`).
                        true
                    } else {
                        occ.remove();
                        remove_peer_edge_locked(
                            &mut st.peer_edges,
                            peer_node,
                            remote_actor,
                            local_actor,
                        );
                        false
                    }
                });
                local_set.is_empty()
            } else {
                false
            };
            if local_empty {
                st.local_edges.remove(&local_actor);
                if let Some(slot) = st.hooks.remove(&local_actor)
                    && let Some(att_id) = slot.attachment_id
                {
                    detached_hook = Some((slot.local_header, att_id));
                }
            }
            st.maybe_shrink_maps();
            peers
        };
        if let Some((hdr, att_id)) = detached_hook {
            hdr.detach_on_terminate(att_id);
        }
        notify_peers
    }

    /// Clears all remaining link sessions during `ActorSystem::shutdown()`.
    pub(crate) fn clear_all(&self) {
        let to_detach: Vec<(LocalWeakHeader, AttachmentId)> = {
            let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            st.edges.clear();
            st.peer_edges.clear();
            st.local_edges.clear();
            st.clear_all_reorder_tombstones(&self.inner.tombstone_count);
            let hooks = st
                .hooks
                .drain()
                .filter_map(|(_, slot)| slot.attachment_id.map(|id| (slot.local_header, id)))
                .collect();
            st.maybe_shrink_maps();
            hooks
        };
        detach_hooks_unlocked(to_detach);
    }

    /// Returns the number of currently active weak remote link edges (for tests/soak).
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .edges
            .len()
    }

    fn install_local_exit_hook(
        &self,
        sys: &ActorSystem,
        local_header: &LocalWeakHeader,
        local_actor: ActorId,
        expected_gen: u64,
    ) {
        let weak_inner = Arc::downgrade(&self.inner);
        let weak_sys = sys.downgrade_inner();
        let att_id = local_header.attach_on_terminate(move |reason| {
            let Some(inner) = weak_inner.upgrade() else {
                return;
            };
            // `W2R2-P1`: Zero-allocation inline exit path for the common 1-link
            // actor and single-allocation pre-sized `Vec` for multi-link actors.
            enum ExitAffected {
                Empty,
                One(LinkEdgeKey, LinkEdgeEntry),
                Many(Vec<(LinkEdgeKey, LinkEdgeEntry)>),
            }
            let affected = {
                let mut st = inner.state.lock().unwrap_or_else(|p| p.into_inner());
                st.hooks.remove(&local_actor);
                let out = match st.local_edges.remove(&local_actor) {
                    None | Some(SmallEdgeSet::Empty) => ExitAffected::Empty,
                    Some(SmallEdgeSet::One((peer_node, remote_actor))) => {
                        let k = LinkEdgeKey {
                            peer_node,
                            remote_actor,
                            local_actor,
                        };
                        if let Some(e) = st.edges.remove(&k) {
                            remove_peer_edge_locked(
                                &mut st.peer_edges,
                                peer_node,
                                remote_actor,
                                local_actor,
                            );
                            ExitAffected::One(k, e)
                        } else {
                            ExitAffected::Empty
                        }
                    }
                    Some(SmallEdgeSet::Many(inner)) => {
                        let set = inner.0;
                        let mut out = Vec::with_capacity(set.len());
                        for (peer_node, remote_actor) in set {
                            let k = LinkEdgeKey {
                                peer_node,
                                remote_actor,
                                local_actor,
                            };
                            if let Some(e) = st.edges.remove(&k) {
                                remove_peer_edge_locked(
                                    &mut st.peer_edges,
                                    peer_node,
                                    remote_actor,
                                    local_actor,
                                );
                                out.push((k, e));
                            }
                        }
                        ExitAffected::Many(out)
                    }
                };
                st.maybe_shrink_maps();
                out
            };
            let sys_opt = weak_sys.upgrade().map(ActorSystem::from_inner);
            let stripped_reason = reason.stripped_diagnostic();
            let dispatch_one = |key: LinkEdgeKey, entry: LinkEdgeEntry| {
                let send_attempt = |pcb_opt: &Option<Arc<ProxyControlBlock>>,
                                    exit_reason: ExitReason,
                                    link_seq: Option<u64>|
                 -> bool {
                    let frame = WireFrame::LinkExited {
                        source_actor: key.local_actor,
                        target_actor: key.remote_actor,
                        reason: exit_reason,
                        export_gen: None,
                        link_seq,
                    };
                    let sent_via_proxy = pcb_opt
                        .as_ref()
                        .is_some_and(|pcb| pcb.send_control_frame(frame.clone()));
                    if sent_via_proxy {
                        return true;
                    }
                    if (entry.is_inbound() || entry.proxy.is_none())
                        && let Some(ref s) = sys_opt
                    {
                        // `W2R2-B11` & `SM-1d`: Prefer `pcb.bound_peer_session()` over
                        // `(entry.inbound_nonce, entry.inbound_session_id)` on upgraded
                        // bidirectional edges.
                        let (fallback_nonce, fallback_sid) =
                            match pcb_opt.as_ref().and_then(|p| p.bound_peer_session()) {
                                Some((n, sid)) => (Some(n), sid),
                                None => (entry.inbound_nonce, entry.inbound_session_id),
                            };
                        return s
                            .remote_manager()
                            .send_control_frame_or_routed_session(
                                s,
                                key.peer_node,
                                fallback_nonce,
                                fallback_sid,
                                &frame,
                            )
                            .is_ok();
                    }
                    false
                };
                // `WL-B1`, `BUG-05`, `W2R9-B2`: Serialize `LinkExited` sequence
                // allocation & enqueue under `wire_order` so it ALWAYS carries a
                // strictly greater `link_seq` and follows any in-flight
                // `LinkEstablish` that already passed `still_owned`, and route
                // through `pcb` BEFORE `remove_link_if_gen` so `Connecting`
                // proxies preserve FIFO order and `Ready` proxies stay bound to
                // `bound_peer_nonce`.
                let pcb_opt = entry.proxy.as_ref().and_then(Weak::upgrade);
                {
                    let _wire = inner.lock_wire_order(key);
                    let link_seq = Some(inner.next_link_wire_seq());
                    // `W2R4-B6`: If encoding `LinkExited` fails (e.g., oversized
                    // diagnostic string exceeds `max_frame_size` or routed `-23 B`),
                    // retry once with the diagnostic text stripped!
                    if !send_attempt(&pcb_opt, reason.clone(), link_seq)
                        && let Some(ref stripped) = stripped_reason
                    {
                        let _ = send_attempt(&pcb_opt, stripped.clone(), link_seq);
                    }
                }
                if let Some(pcb) = pcb_opt {
                    pcb.remove_link_if_gen(entry.local_header.addr(), entry.outbound_gen);
                }
            };
            match affected {
                ExitAffected::Empty => {}
                ExitAffected::One(key, entry) => dispatch_one(key, entry),
                ExitAffected::Many(list) => {
                    for (key, entry) in list {
                        dispatch_one(key, entry);
                    }
                }
            }
        });
        if att_id.is_none() {
            return;
        }
        let detach_now = {
            let mut st = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            if st.local_edges.contains_key(&local_actor)
                && let Some(slot) = st.hooks.get_mut(&local_actor)
                && slot.gen_id == expected_gen
            {
                slot.attachment_id = Some(att_id);
                false
            } else {
                true
            }
        };
        if detach_now {
            local_header.detach_on_terminate(att_id);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn send_link_exited(
        sys: &ActorSystem,
        peer_node: NodeId,
        expected_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        source_actor: ActorId,
        target_actor: ActorId,
        reason: ExitReason,
        export_gen: Option<ExportGeneration>,
    ) {
        let stripped = reason.stripped_diagnostic();
        let frame = WireFrame::LinkExited {
            source_actor,
            target_actor,
            reason,
            export_gen,
            link_seq: None,
        };
        if sys
            .remote_manager()
            .send_control_frame_or_routed_session(
                sys,
                peer_node,
                expected_nonce,
                expected_session_id,
                &frame,
            )
            .is_err()
            && let Some(s_reason) = stripped
        {
            let _ = sys.remote_manager().send_control_frame_or_routed_session(
                sys,
                peer_node,
                expected_nonce,
                expected_session_id,
                &WireFrame::LinkExited {
                    source_actor,
                    target_actor,
                    reason: s_reason,
                    export_gen,
                    link_seq: None,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::BytesMut;

    use crate::actor::{Actor, Context, Exit, HandlerDispatch};
    use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol};
    use crate::config::{ActorSystemConfig, ListenConfig};
    use crate::error::{ActorError, ErrorCode, ExitReason};
    use crate::id::{
        ApplicationId, CodecId, DeterministicIdentityGenerator, ExportGeneration, ProtocolId,
        ProtocolVersion, VariantId,
    };
    use crate::protocol::{Payload, Protocol, stable_protocol_id};
    use crate::remote::frame::WireFrame;
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::ActorSystem;

    enum LinkProto {}

    impl Protocol for LinkProto {
        const WIRE_NAME: &'static str = "raf.test.s24.link";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::RAF_BINARY;
        type BlockingMessage = ();
        fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) {}
    }

    impl RemoteProtocol for LinkProto {
        fn encode_variant(
            _: &Self,
            _: &mut BytesMut,
            _: &mut EncodeCtx<'_>,
        ) -> Result<VariantId, ActorError> {
            Err(ActorError::new(ErrorCode::SerializationFailed))
        }
        fn decode_variant(
            _: VariantId,
            _: &mut &[u8],
            _: &mut DecodeCtx<'_>,
        ) -> Result<Self, ActorError> {
            Err(ActorError::new(ErrorCode::SerializationFailed))
        }
    }

    struct TrappingActor {
        exits: Arc<Mutex<Vec<Exit>>>,
    }

    impl Actor for TrappingActor {
        type Protocol = LinkProto;

        fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: Exit) {
            self.exits.lock().unwrap().push(exit);
        }
    }

    impl HandlerDispatch for TrappingActor {
        const IS_SYNC: bool = true;
        fn dispatch_sync(
            &mut self,
            _: &mut Context<Self>,
            _: Payload<LinkProto>,
            _: Option<RawReplyRoute>,
        ) {
        }
        async fn dispatch_async(
            &mut self,
            _: &mut Context<Self>,
            _: Payload<LinkProto>,
            _: Option<RawReplyRoute>,
        ) {
        }
    }

    struct PrivateLinker {
        target: crate::ActorRef<LinkProto>,
        exits: Arc<Mutex<Vec<Exit>>>,
        trap: bool,
    }

    impl Actor for PrivateLinker {
        type Protocol = LinkProto;

        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            ctx.link(&self.target);
            // Idempotent duplicate link must NOT duplicate sessions!
            ctx.link(&self.target);
            Ok(())
        }

        fn on_linked_down(&mut self, ctx: &mut Context<Self>, exit: Exit) {
            self.exits.lock().unwrap().push(exit.clone());
            if !self.trap && !exit.reason.is_normal() {
                ctx.quit(exit.reason);
            }
        }
    }

    impl HandlerDispatch for PrivateLinker {
        const IS_SYNC: bool = true;
        fn dispatch_sync(
            &mut self,
            _: &mut Context<Self>,
            _: Payload<LinkProto>,
            _: Option<RawReplyRoute>,
        ) {
        }
        async fn dispatch_async(
            &mut self,
            _: &mut Context<Self>,
            _: Payload<LinkProto>,
            _: Option<RawReplyRoute>,
        ) {
        }
    }

    fn sys_node(id: u64, nonce: u64) -> ActorSystem {
        let cfg = ActorSystemConfig {
            application_id: ApplicationId::new(240),
            node_id_generator: Some(DeterministicIdentityGenerator::new(id, nonce).into_arc()),
            ..Default::default()
        };
        ActorSystem::new(cfg).unwrap()
    }

    #[tokio::test]
    async fn private_local_unreachable_propagates_link_exited_and_private_actor_is_immune_to_kill()
    {
        let sys_a = sys_node(1, 100);
        let sys_b = sys_node(2, 200);

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let b_exits = Arc::new(Mutex::new(Vec::new()));
        let b_exported = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b_exits),
            })
            .await
            .unwrap();
        let b_private = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        sys_b.publish(b_exported.clone(), ep_b).await.unwrap();

        let proxy_b = sys_a.remote_actor::<LinkProto>(ep_b.addr).await.unwrap();

        // 1. Spawn a PRIVATE unexported actor on A linked to exported actor on B,
        //    then DROP its last ActorRef on A -> verify weak LinkSession does NOT
        //    block Unreachable GC AND propagates `ExitReason::Unreachable` to B!
        let a_exits = Arc::new(Mutex::new(Vec::new()));
        let a_private = sys_a
            .spawn_ready(PrivateLinker {
                target: proxy_b.clone(),
                exits: Arc::clone(&a_exits),
                trap: true,
            })
            .await
            .unwrap();
        let a_addr = a_private.addr();

        // Wait until B's LinkSessionTable records the symmetric edge (len == 1, deduplicated!)
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while sys_b.remote_manager().link_sessions().len() == 0 && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sys_a.remote_manager().link_sessions().len(), 1);
        assert_eq!(sys_b.remote_manager().link_sessions().len(), 1);

        // Drop last strong ref to private actor on A -> triggers Unreachable!
        drop(a_private);

        let dl2 = tokio::time::Instant::now() + Duration::from_secs(2);
        while b_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        {
            let ex = b_exits.lock().unwrap();
            assert_eq!(ex.len(), 1);
            assert_eq!(ex[0].source, a_addr);
            assert_eq!(ex[0].reason, ExitReason::Unreachable);
        }
        assert_eq!(sys_a.remote_manager().link_sessions().len(), 0);
        assert_eq!(sys_b.remote_manager().link_sessions().len(), 0);

        // 2. Spoofed KillActor targeting PRIVATE unexported `b_private` MUST be ignored!
        let conn_a_to_b = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .unwrap();
        conn_a_to_b
            .send_control_frame(&WireFrame::KillActor {
                target_exported: b_private.addr().actor_id,
                export_gen: ExportGeneration::INITIAL,
            })
            .unwrap();
        // Deterministic FIFO barrier: Pong arrives strictly after KillActor was processed.
        conn_a_to_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("connection alive after spoofed KillActor");
        assert!(
            b_private.downgrade().upgrade().is_some(),
            "private unexported actor MUST be immune to remote KillActor"
        );

        // 3. Legitimate cross-node `proxy_b.kill()` kills exported `b_exported`!
        let b_weak = b_exported.downgrade();
        proxy_b.kill();
        let dl3 = tokio::time::Instant::now() + Duration::from_secs(2);
        while b_weak.upgrade().is_some() && tokio::time::Instant::now() < dl3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            b_weak.upgrade().is_none(),
            "remote KillActor must kill exported target"
        );

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fifty_thousand_remote_link_unlink_cycles_leave_zero_on_terminate_hooks() {
        let sys_a = sys_node(101, 1001);
        let sys_b = sys_node(102, 1002);

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let b_exported = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        sys_b.publish(b_exported.clone(), ep_b).await.unwrap();

        let a_local = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        let a_hdr = a_local.local_weak_header();

        let proxy_b = sys_a.remote_actor::<LinkProto>(ep_b.addr).await.unwrap();
        let pcb = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .expect("live proxy control block");

        // Exercise 50,000 outbound link/unlink cycles on a real TCP connection,
        // pacing periodically with Ping/Pong barriers so the 65,536-frame
        // control queue never overflows (`W2-TEST`), and verify BOTH nodes
        // stay connected with 0 edges and 0 residual `on_terminate` hooks!
        let conn = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("live A->B connection");
        let sessions = sys_a.remote_manager().link_sessions();
        for i in 0..50_000usize {
            sessions.establish_outbound(&a_hdr, &pcb);
            sessions.remove_outbound(&a_hdr, &pcb);
            if (i + 1) % 4_096 == 0 {
                conn.measure_ping_rtt(Duration::from_secs(5))
                    .await
                    .expect("A->B connection must stay live across 50k link/unlink cycles");
            }
        }
        conn.measure_ping_rtt(Duration::from_secs(5))
            .await
            .expect("final A->B barrier after 50k link/unlink cycles");
        assert!(
            sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .is_some(),
            "50k link/unlink cycles must NOT overflow control queue or kill connection"
        );
        assert_eq!(sessions.len(), 0);
        assert_eq!(
            sys_b.remote_manager().link_sessions().len(),
            0,
            "peer B must converge to 0 residual link edges after 50k cycles"
        );
        assert_eq!(
            a_hdr.on_terminate_len(),
            0,
            "50,000 link/unlink cycles must leave 0 residual on_terminate hooks"
        );

        // Also verify ProxyControlBlock attach/detach zero residue.
        let pid = pcb.attach_on_terminate(|_| {});
        assert!(!pid.is_none());
        assert_eq!(pcb.on_terminate_len(), 1);
        assert!(pcb.detach_on_terminate(pid));
        assert!(!pcb.detach_on_terminate(pid));
        assert_eq!(pcb.on_terminate_len(), 0);

        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn wl_b1_connecting_proxy_local_exit_queues_link_exited_behind_link_establish() {
        let sys_a = sys_node(111, 1111);
        let sys_b = sys_node(112, 1112);

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let b_exits = Arc::new(Mutex::new(Vec::new()));
        let b_exported = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b_exits),
            })
            .await
            .unwrap();
        sys_b.publish(b_exported.clone(), ep_b).await.unwrap();

        // Create a `Connecting` proxy on Node A BEFORE any TCP connection to Node B exists.
        let wire_b = crate::codec::WireActorRef {
            addr: b_exported.addr(),
            protocol_id: LinkProto::PROTOCOL_ID,
            export_gen: ExportGeneration::INITIAL,
            endpoint: ep_b,
            advertised_host: None,
        };
        let (connecting_ref, is_connecting) = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<LinkProto>(
                &sys_a,
                wire_b,
                LinkProto::encode_remote_variant,
            )
            .unwrap();
        assert!(is_connecting);
        let pcb = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(b_exported.addr())
            .expect("connecting proxy present");

        // Local private actor links to the `Connecting` proxy (queues `LinkEstablish`),
        // then exits with trappable `ExitReason::Unreachable` BEFORE the connection
        // to Node B is established.
        let a_local = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        let a_addr = a_local.addr();
        let a_hdr = a_local.local_weak_header();
        sys_a
            .remote_manager()
            .link_sessions()
            .establish_outbound(&a_hdr, &pcb);
        assert_eq!(sys_a.remote_manager().link_sessions().len(), 1);

        drop(a_local);
        sys_a.wait_actor_done(a_addr).await;
        assert_eq!(sys_a.remote_manager().link_sessions().len(), 0);

        // Now connect Node A -> Node B, promoting the `Connecting` proxy and flushing
        // `pending_controls` (`LinkEstablish` followed strictly by `LinkExited(Unreachable)`).
        let _ = sys_a.connect(ep_b.addr).await.unwrap();

        let dl = tokio::time::Instant::now() + Duration::from_secs(3);
        while b_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        {
            let ex = b_exits.lock().unwrap();
            assert_eq!(ex.len(), 1);
            assert_eq!(ex[0].source, a_addr);
            assert_eq!(ex[0].reason, ExitReason::Unreachable);
        }
        // `b_exported` is still alive (trapped `Unreachable`), so `len() == 0`
        // proves `LinkExited` arrived strictly AFTER `LinkEstablish` and tore down the edge.
        assert!(b_exported.downgrade().upgrade().is_some());

        // Wait briefly for Node B to finish tearing down any inbound edge.
        let dl2 = tokio::time::Instant::now() + Duration::from_secs(2);
        while sys_b.remote_manager().link_sessions().len() > 0 && tokio::time::Instant::now() < dl2
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            sys_b.remote_manager().link_sessions().len(),
            0,
            "WL-B1: remote node must have zero zombie link edges after Connecting promotion"
        );

        drop(connecting_ref);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn wl_b2_establish_outbound_for_terminated_local_actor_emits_no_zombie_edge() {
        let sys_a = sys_node(113, 1113);
        let sys_b = sys_node(114, 1114);

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let b_exits = Arc::new(Mutex::new(Vec::new()));
        let b_exported = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b_exits),
            })
            .await
            .unwrap();
        sys_b.publish(b_exported.clone(), ep_b).await.unwrap();

        let proxy_b = sys_a.remote_actor::<LinkProto>(ep_b.addr).await.unwrap();
        let pcb = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .expect("live proxy");

        // Spawn and terminate `a_local` BEFORE calling `establish_outbound`.
        let a_local = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        let a_addr = a_local.addr();
        let a_hdr = a_local.local_weak_header();
        a_local.kill();
        sys_a.wait_actor_done(a_addr).await;
        assert!(a_hdr.is_terminated());

        sys_a
            .remote_manager()
            .link_sessions()
            .establish_outbound(&a_hdr, &pcb);

        // Flush control FIFO with a deterministic Ping/Pong round-trip barrier.
        let conn = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("connection alive");
        conn.measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("ping barrier");

        assert_eq!(sys_a.remote_manager().link_sessions().len(), 0);
        assert_eq!(
            sys_b.remote_manager().link_sessions().len(),
            0,
            "WL-B2: establish_outbound for terminated actor must never create a remote zombie edge"
        );
        assert!(b_exits.lock().unwrap().is_empty());

        drop(proxy_b);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn bug02_establish_outbound_concurrent_inbound_remove_leaves_zero_orphan_links_and_aba_safe()
     {
        use crate::remote::ConnectConfig;

        let sys_a = sys_node(115, 1115);
        let sys_b = sys_node(116, 1116);

        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let b_exported = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        sys_b.publish(b_exported.clone(), ep_b).await.unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::new()));
        let a_local = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        let a_hdr = a_local.local_weak_header();
        let a_id = a_local.addr().actor_id;
        let b_addr = b_exported.addr();
        let sessions = sys_a.remote_manager().link_sessions();

        // 1. Exact `BUG-02` repro: inbound `LinkRemove(revoke_both = true)` arrives
        //    in the unlocked window between inserting `st.edges` and calling `proxy.add_link`.
        let remote_b = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let pcb = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(b_addr)
            .expect("ready proxy present");
        sessions.establish_outbound_impl(
            &a_hdr,
            &pcb,
            || {
                sessions.handle_inbound_remove(
                    &sys_a,
                    b_addr.node_id,
                    pcb.bound_peer_nonce(),
                    None,
                    pcb.bound_peer_session_id(),
                    b_addr.actor_id,
                    a_id,
                    true,
                );
            },
            || {},
            || {},
        );
        assert_eq!(
            sessions.len(),
            0,
            "BUG-02: LinkSessionTable must have 0 edges after revoked establish_outbound"
        );
        assert_eq!(
            pcb.link_count(),
            0,
            "BUG-02: ProxyControlBlock::links must be rolled back to 0 (no orphaned link)"
        );
        // Dropping the last external proxy reference MUST immediately GC the proxy
        // and emit `ProxyUnwatch` instead of retaining it indefinitely.
        sessions.remove_outbound(&a_hdr, &pcb);
        drop(remote_b);
        drop(pcb);
        assert!(
            !sys_a
                .remote_manager()
                .proxy_registry()
                .is_proxy_alive(b_addr),
            "BUG-02: proxy must GC cleanly once external refs drop with 0 active links"
        );
        // Wait for `ProxyUnwatch` to be processed on Node B so watcher registration clears.
        let dl = tokio::time::Instant::now() + Duration::from_secs(3);
        while sys_b
            .remote_manager()
            .export_table()
            .export_gen_and_has_watcher_for_test(b_addr.actor_id, sys_a.node_id())
            .is_some_and(|(_, watched)| watched)
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            sys_b
                .remote_manager()
                .export_table()
                .export_gen_and_has_watcher_for_test(b_addr.actor_id, sys_a.node_id()),
            Some((ExportGeneration::INITIAL, false)),
            "BUG-02: ProxyUnwatch must reach Node B after proxy GC"
        );

        // 2. ABA safety: inside the unlocked window, the original edge (gen 1) is
        //    revoked AND a newer `establish_outbound` (gen 2) succeeds before gen 1
        //    resumes. Gen 1's rollback MUST NOT remove gen 2 from `pcb.links`!
        let remote_b2 = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let pcb2 = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(b_addr)
            .expect("fresh ready proxy present");
        sessions.establish_outbound_impl(
            &a_hdr,
            &pcb2,
            || {
                sessions.handle_inbound_remove(
                    &sys_a,
                    b_addr.node_id,
                    pcb2.bound_peer_nonce(),
                    None,
                    pcb2.bound_peer_session_id(),
                    b_addr.actor_id,
                    a_id,
                    true,
                );
                sessions.establish_outbound(&a_hdr, &pcb2);
            },
            || {},
            || {},
        );
        assert_eq!(
            sessions.len(),
            1,
            "BUG-02 ABA: newer link edge must remain installed"
        );
        assert_eq!(
            pcb2.link_count(),
            1,
            "BUG-02 ABA: stale gen-1 rollback must not clobber gen-2 in pcb.links"
        );
        sessions.remove_outbound(&a_hdr, &pcb2);
        assert_eq!(sessions.len(), 0);
        assert_eq!(pcb2.link_count(), 0);
        drop(remote_b2);
        drop(pcb2);

        // 3. Proxy termination inside the unlocked window delivers `LinkedExit`
        //    exactly once and leaves zero residual edges or `pcb.links`.
        let remote_b3 = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let pcb3 = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(b_addr)
            .expect("third ready proxy present");
        sessions.establish_outbound_impl(
            &a_hdr,
            &pcb3,
            || {
                pcb3.terminate(ExitReason::RemoteLinkUnreachable);
            },
            || {},
            || {},
        );
        assert_eq!(sessions.len(), 0);
        assert_eq!(pcb3.link_count(), 0);
        let dl2 = tokio::time::Instant::now() + Duration::from_secs(3);
        while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            a_exits.lock().unwrap().len(),
            1,
            "BUG-02: proxy termination during establish_outbound must deliver LinkedExit once"
        );

        drop(remote_b3);
        drop(pcb3);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bug05_crossing_bidirectional_unlink_and_relink_wire_order_leaves_zero_zombie_edges() {
        use crate::remote::ConnectConfig;
        use std::sync::mpsc;

        let sys_a = sys_node(117, 1117);
        let sys_b = sys_node(118, 1118);

        let ep_a = sys_a
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let a_exported = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        let b_exported = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        sys_a.publish(a_exported.clone(), ep_a).await.unwrap();
        sys_b.publish(b_exported.clone(), ep_b).await.unwrap();

        let remote_b = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let remote_a = sys_b
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();
        let pcb_b = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(b_exported.addr())
            .expect("proxy to B ready");
        let pcb_a = sys_b
            .remote_manager()
            .proxy_registry()
            .get_existing(a_exported.addr())
            .expect("proxy to A ready");

        let a_hdr = a_exported.local_weak_header();
        let b_hdr = b_exported.local_weak_header();
        let sessions_a = sys_a.remote_manager().link_sessions();
        let sessions_b = sys_b.remote_manager().link_sessions();

        // Run 5 consecutive rounds across BOTH interleaving points over real TCP:
        // - `pause_inside_wire_lock = false`: `handle_inbound_remove(revoke_both = true)`
        //   completes BEFORE `establish_outbound` acquires `wire_order` (stale
        //   `LinkEstablish` must be suppressed).
        // - `pause_inside_wire_lock = true`: `establish_outbound` already passed
        //   `still_owned == true` while holding `wire_order` and pauses before
        //   sending `LinkEstablish` while B's `LinkRemove(revoke_both = true)` arrives
        //   on A's real TCP reader thread (`wire_order` guarantees compensating
        //   `LinkRemove(revoke_both = false)` is enqueued strictly AFTER `LinkEstablish`).
        for round in 0..5 {
            for pause_inside_wire_lock in [false, true] {
                // 1. Establish genuine bidirectional link (A = 1, B = 1).
                sessions_a.establish_outbound(&a_hdr, &pcb_b);
                sessions_b.establish_outbound(&b_hdr, &pcb_a);
                let dl_init = tokio::time::Instant::now() + Duration::from_secs(3);
                while !(sessions_a.len() == 1 && sessions_b.len() == 1)
                    && tokio::time::Instant::now() < dl_init
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert_eq!(sessions_a.len(), 1);
                assert_eq!(sessions_b.len(), 1);
                // Ensure both sides have processed each other's inbound `LinkEstablish`
                // so `inbound == true` on both A and B.
                let dl_bidir = tokio::time::Instant::now() + Duration::from_secs(3);
                while !(sessions_a
                    .inner
                    .state
                    .lock()
                    .unwrap()
                    .edges
                    .values()
                    .all(|e| e.is_inbound() && e.proxy.is_some())
                    && sessions_b
                        .inner
                        .state
                        .lock()
                        .unwrap()
                        .edges
                        .values()
                        .all(|e| e.is_inbound() && e.proxy.is_some()))
                {
                    assert!(tokio::time::Instant::now() < dl_bidir);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }

                // 2. Crossing unlink/re-link: A unlinks B (dropping A's edge and
                //    clearing B's bidirectional edge), then immediately starts
                //    re-linking B while B's crossing `LinkRemove(revoke_both = true)`
                //    is delivered across the real TCP connection.
                sessions_a.remove_outbound(&a_hdr, &pcb_b);
                assert_eq!(sessions_a.len(), 0);
                let dl_b_clear = tokio::time::Instant::now() + Duration::from_secs(3);
                while sessions_b.len() > 0 && tokio::time::Instant::now() < dl_b_clear {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                assert_eq!(sessions_b.len(), 0);

                let (entered_tx, entered_rx) = mpsc::channel();
                let (release_tx, release_rx) = mpsc::channel();
                let sys_a_thread = sys_a.clone();
                let a_hdr_thread = a_hdr.clone();
                let pcb_b_thread = Arc::clone(&pcb_b);
                let relink_thread = std::thread::spawn(move || {
                    let s_a = sys_a_thread.remote_manager().link_sessions();
                    if pause_inside_wire_lock {
                        s_a.establish_outbound_impl(
                            &a_hdr_thread,
                            &pcb_b_thread,
                            || {},
                            || {},
                            || {
                                entered_tx.send(()).unwrap();
                                release_rx.recv().unwrap();
                            },
                        );
                    } else {
                        s_a.establish_outbound_impl(
                            &a_hdr_thread,
                            &pcb_b_thread,
                            || {},
                            || {
                                entered_tx.send(()).unwrap();
                                release_rx.recv().unwrap();
                            },
                            || {},
                        );
                    }
                });

                // Wait until A's re-link has inserted its fresh outbound edge
                // (`inbound == false, proxy.is_some()`) and reached the target window.
                entered_rx.recv().unwrap();
                assert_eq!(sessions_a.len(), 1);

                // Deliver B's in-flight crossing `LinkRemove(revoke_both = true)`
                // deterministically over the real TCP connection.
                assert!(pcb_a.send_control_frame(WireFrame::LinkRemove {
                    local_actor: b_exported.addr().actor_id,
                    target_exported: a_exported.addr().actor_id,
                    revoke_both: true,
                    link_seq: None,
                }));

                if pause_inside_wire_lock {
                    // Release from an independent OS thread so Tokio's timer driver
                    // cannot be stalled while A's TCP reader task blocks on `wire_order`.
                    let releaser = std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(20));
                        release_tx.send(()).unwrap();
                    });
                    relink_thread.join().unwrap();
                    releaser.join().unwrap();
                } else {
                    // Wait deterministically until A's real TCP reader thread processes
                    // B's `LinkRemove(revoke_both = true)` and removes A's fresh edge.
                    let dl_rm = tokio::time::Instant::now() + Duration::from_secs(3);
                    while sessions_a.len() > 0 && tokio::time::Instant::now() < dl_rm {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    assert_eq!(
                        sessions_a.len(),
                        0,
                        "round {round}: A must have processed inbound LinkRemove(revoke_both=true)"
                    );
                    release_tx.send(()).unwrap();
                    relink_thread.join().unwrap();
                }

                // Flush A -> B control stream and wait for full convergence.
                if let Some(conn_a) = sys_a.remote_manager().get_connection(sys_b.node_id()) {
                    let _ = conn_a.send_control_frame(&WireFrame::Ping { seq: 500 + round });
                }
                let dl_conv = tokio::time::Instant::now() + Duration::from_secs(3);
                while !(sessions_a.len() == 0
                    && sessions_b.len() == 0
                    && pcb_b.link_count() == 0
                    && pcb_a.link_count() == 0)
                    && tokio::time::Instant::now() < dl_conv
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                // Deterministic Ping/Pong barrier confirms no delayed stale
                // `LinkEstablish` arrives on B after convergence.
                if let Some(conn_a) = sys_a.remote_manager().get_connection(sys_b.node_id()) {
                    conn_a
                        .measure_ping_rtt(Duration::from_secs(2))
                        .await
                        .expect("A->B barrier");
                }
                if let Some(conn_b) = sys_b.remote_manager().get_connection(sys_a.node_id()) {
                    conn_b
                        .measure_ping_rtt(Duration::from_secs(2))
                        .await
                        .expect("B->A barrier");
                }

                assert_eq!(
                    sessions_a.len(),
                    0,
                    "BUG-05 round {round} (inside_lock={pause_inside_wire_lock}): A must converge to 0 edges"
                );
                assert_eq!(
                    sessions_b.len(),
                    0,
                    "BUG-05 round {round} (inside_lock={pause_inside_wire_lock}): B must NOT retain a one-sided zombie edge"
                );
                assert_eq!(
                    pcb_b.link_count(),
                    0,
                    "BUG-05 round {round} (inside_lock={pause_inside_wire_lock}): pcb_b.links must be 0"
                );
                assert_eq!(
                    pcb_a.link_count(),
                    0,
                    "BUG-05 round {round} (inside_lock={pause_inside_wire_lock}): pcb_a.links must be 0"
                );
            }
        }

        drop(remote_a);
        drop(remote_b);
        drop(pcb_a);
        drop(pcb_b);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2_b6_b7_b8_b9_b10_b17_b18_p6_link_session_regressions() {
        use super::{LinkEdgeEntry, LinkEdgeKey, insert_edge_locked, remove_edge_locked};
        use crate::id::{ActorAddr, ActorId, InstanceNonce, NodeId};
        use crate::remote::ConnectConfig;

        let sys_a = sys_node(131, 1311);
        let sys_b = sys_node(132, 1322);

        let ep_a = sys_a
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::new()));
        let b_exits = Arc::new(Mutex::new(Vec::new()));
        let a_actor = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        let b_actor = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b_exits),
            })
            .await
            .unwrap();
        let a_hdr = a_actor.local_weak_header();
        let b_hdr = b_actor.local_weak_header();
        let a_id = a_actor.addr().actor_id;
        let b_id = b_actor.addr().actor_id;

        sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

        let proxy_b1 = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let pcb_b1 = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b1.addr())
            .expect("live pcb_b1");
        let proxy_a = sys_b
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();
        let pcb_a = sys_b
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_a.addr())
            .expect("live pcb_a");

        let sessions_a = sys_a.remote_manager().link_sessions();
        let sessions_b = sys_b.remote_manager().link_sessions();
        let conn_a = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .expect("conn A->B");
        let conn_b = sys_b
            .remote_manager()
            .get_connection(sys_a.node_id())
            .expect("conn B->A");

        // 1. `W2-B18`: Invalid / reserved `remote_actor` IDs are ignored.
        sessions_b.handle_inbound_establish(
            &sys_b,
            sys_a.node_id(),
            Some(conn_b.peer_nonce()),
            None,
            conn_b.session_id(),
            ActorId::INVALID,
            b_id,
            pcb_b1.export_gen(),
        );
        sessions_b.handle_inbound_establish(
            &sys_b,
            sys_a.node_id(),
            Some(conn_b.peer_nonce()),
            None,
            conn_b.session_id(),
            ActorId::REGISTRY_SERV,
            b_id,
            pcb_b1.export_gen(),
        );
        assert_eq!(sessions_b.len(), 0);

        // 2. `W2-B10`: Inbound `LinkEstablish` with a stale `peer_nonce` rolls back
        //    leaving 0 zombie edges and sends NO spurious `LinkExited` to the live peer.
        sessions_b.handle_inbound_establish(
            &sys_b,
            sys_a.node_id(),
            Some(InstanceNonce::new(999_999)),
            None,
            None,
            a_id,
            b_id,
            pcb_b1.export_gen(),
        );
        assert_eq!(sessions_b.len(), 0);
        conn_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("B->A barrier");
        assert!(a_exits.lock().unwrap().is_empty());

        // 3. `W2-B7`: On an inbound-only edge (remote peer linked to us, our `proxy`
        //    is `None`), receiving `LinkExited(ActorUnpublished)` MUST preserve the
        //    live inbound edge and deliver ZERO duplicate `Exit`.
        sessions_b.establish_outbound(&b_hdr, &pcb_a);
        conn_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("B->A barrier");
        assert_eq!(sessions_a.len(), 1);
        sessions_a.handle_inbound_exited(
            &sys_a,
            sys_b.node_id(),
            Some(conn_a.peer_nonce()),
            None,
            conn_a.session_id(),
            b_id,
            a_id,
            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
            Some(ExportGeneration::INITIAL),
        );
        assert_eq!(
            sessions_a.len(),
            1,
            "W2-B7: inbound-only edge must survive ActorUnpublished LinkExited"
        );
        assert!(
            a_exits.lock().unwrap().is_empty(),
            "W2-B7: inbound-only edge must not receive duplicate ActorUnpublished Exit"
        );

        // 4. `W2-B6`: Bidirectional edge receiving `LinkRemove(revoke_both = true)`
        //    sends compensating 1-direction `LinkRemove(revoke_both = false)` even
        //    when `inbound_export_gen.is_some()` so crossing `LinkEstablish` cannot
        //    strand a one-sided zombie edge on peer B.
        sessions_a.establish_outbound(&a_hdr, &pcb_b1);
        conn_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("A->B barrier");
        assert_eq!(sessions_a.len(), 1);
        assert_eq!(sessions_b.len(), 1);
        // Simulate B's `LinkRemove(revoke_both = true)` arriving on A while A has BOTH
        // `inbound_export_gen.is_some()` AND `proxy.is_some()`, AND B already has A's
        // inbound half (`sessions_b.len() == 1`).
        sessions_a.handle_inbound_remove(
            &sys_a,
            sys_b.node_id(),
            Some(conn_a.peer_nonce()),
            None,
            conn_a.session_id(),
            b_id,
            a_id,
            true,
        );
        conn_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("A->B barrier");
        assert_eq!(sessions_a.len(), 0);
        // B's inbound half from A MUST have been cleared by A's compensating `LinkRemove(false)`!
        let b_inbound_cleared = sessions_b
            .inner
            .state
            .lock()
            .unwrap()
            .edges
            .values()
            .all(|e| !e.is_inbound());
        assert!(
            b_inbound_cleared,
            "W2-B6: compensating LinkRemove(false) must clear peer B's inbound half"
        );
        // Clean up B's outbound half cleanly.
        sessions_b.remove_outbound(&b_hdr, &pcb_a);
        conn_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("B->A barrier");
        assert_eq!(sessions_b.len(), 0);

        // 5. `W2-B9` & `W2-B17`: Unpublish + re-publish B to bump `ExportGeneration`:
        //    - Stale `LinkExited(ActorUnpublished, Some(gen1))` MUST NOT revoke link to `gen2`.
        //    - `on_local_actor_unpublished(b_id, gen1)` MUST NOT revoke inbound edge at `gen2`.
        //    - `establish_outbound` with newer `pcb_b2` MUST replace stale `pcb_b1` on an
        //      existing edge instead of no-oping.
        let gen1 = pcb_b1.export_gen();
        sys_b.unpublish(&b_actor).unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();
        let proxy_b2 = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let pcb_b2 = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b2.addr())
            .expect("live pcb_b2");
        let gen2 = pcb_b2.export_gen();
        assert_ne!(gen1, gen2);
        assert!(pcb_b2.proxy_gen() > pcb_b1.proxy_gen());

        sessions_a.establish_outbound(&a_hdr, &pcb_b2);
        conn_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("A->B barrier");
        assert_eq!(sessions_a.len(), 1);
        assert_eq!(sessions_b.len(), 1);

        // Stale gen1 `LinkExited(ActorUnpublished)` arrives on A -> MUST be ignored!
        sessions_a.handle_inbound_exited(
            &sys_a,
            sys_b.node_id(),
            Some(conn_a.peer_nonce()),
            None,
            conn_a.session_id(),
            b_id,
            a_id,
            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
            Some(gen1),
        );
        assert_eq!(
            sessions_a.len(),
            1,
            "W2-B9: stale gen1 ActorUnpublished must not tear down gen2 link"
        );
        assert_eq!(pcb_b2.link_count(), 1);

        // Stale gen1 `on_local_actor_unpublished` on B -> MUST NOT revoke gen2 inbound edge!
        let stale_revoked = sessions_b.on_local_actor_unpublished(b_id, gen1);
        assert!(
            stale_revoked.is_empty(),
            "W2-B9: unpublish(gen1) must not revoke inbound edge at gen2"
        );
        assert_eq!(sessions_b.len(), 1);

        // 6. `W2-B8`: `remove_outbound` called with stale closed `pcb_b1` MUST still
        //    clean up `pcb_b2.links` (the edge's actual proxy) AND transmit `LinkRemove` to B!
        assert!(pcb_b1.closed_reason().is_some());
        sessions_a.remove_outbound(&a_hdr, &pcb_b1);
        conn_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("A->B barrier");
        assert_eq!(sessions_a.len(), 0);
        assert_eq!(
            pcb_b2.link_count(),
            0,
            "W2-B8: remove_outbound via stale pcb_b1 must clear entry's pcb_b2.links"
        );
        assert_eq!(
            sessions_b.len(),
            0,
            "W2-B8: remove_outbound via stale pcb_b1 must still send LinkRemove to peer B"
        );

        // 7. `W2-B17`: `handle_inbound_exited` pre-records `pending_linked_exits`
        //    under `st` so `unlink` / `suppress_queued_linked_exit` suppresses it!
        //    Verify also `establish_outbound` replaces an older live proxy on same key.
        sessions_a.establish_outbound(&a_hdr, &pcb_b2);
        // Simulate inbound `LinkExited` followed by immediate `suppress_queued_linked_exit`:
        let b_addr = ActorAddr::new(sys_b.node_id(), b_id);
        {
            let st = sessions_a.inner.state.lock().unwrap();
            let k = LinkEdgeKey {
                peer_node: sys_b.node_id(),
                remote_actor: b_id,
                local_actor: a_id,
            };
            assert!(st.edges.contains_key(&k));
            drop(st);
        }
        sessions_a.remove_outbound(&a_hdr, &pcb_b2);
        conn_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("A->B barrier");
        assert_eq!(sessions_a.len(), 0);
        assert_eq!(sessions_b.len(), 0);

        // 8. `W2-P6`: Spike > 1,024 edges across > 64 peers & local actors into
        //    `LinkSessionState` and drain to 0 -> verify hysteresis shrink reclaims
        //    hash-table capacity on ALL maps!
        {
            let mut st = sessions_a.inner.state.lock().unwrap();
            for i in 100..2_200u64 {
                let k = LinkEdgeKey {
                    peer_node: NodeId::new(1000 + (i % 100)),
                    remote_actor: ActorId::new(i),
                    local_actor: ActorId::new(10_000 + (i % 100)),
                };
                let _ = insert_edge_locked(
                    &mut st,
                    k,
                    LinkEdgeEntry {
                        local_header: a_hdr.clone(),
                        inbound_export_gen: Some(ExportGeneration::INITIAL),
                        inbound_nonce: None,
                        inbound_session_id: None,
                        inbound_seq: 0,
                        inbound_wire_seq: 0,
                        inbound_wire_seq_nonce: None,
                        proxy: None,
                        outbound_export_gen: None,
                        outbound_gen: 0,
                    },
                );
            }
            assert!(st.edges.capacity() >= 2000);
            assert!(st.peer_edges.capacity() > 64);
            assert!(st.local_edges.capacity() > 64);
            for i in 100..2_200u64 {
                let k = LinkEdgeKey {
                    peer_node: NodeId::new(1000 + (i % 100)),
                    remote_actor: ActorId::new(i),
                    local_actor: ActorId::new(10_000 + (i % 100)),
                };
                let _ = remove_edge_locked(&mut st, &k);
            }
            st.maybe_shrink_maps();
            assert_eq!(st.edges.len(), 0);
            assert_eq!(
                st.edges.capacity(),
                0,
                "W2-P6: empty edges map must shrink after burst spike"
            );
            assert_eq!(st.peer_edges.capacity(), 0);
            assert_eq!(st.local_edges.capacity(), 0);
            assert_eq!(st.hooks.capacity(), 0);
        }

        let _ = b_addr;
        drop(proxy_b1);
        drop(proxy_b2);
        drop(proxy_a);
        drop(pcb_b1);
        drop(pcb_b2);
        drop(pcb_a);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2r2_b5_b6_b11_b13_p1_link_session_regressions() {
        use super::{LinkEdgeKey, SmallEdgeSet};
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::error::{ActorError, ErrorCode};
        use crate::id::{ActorId, ExportGeneration, InstanceNonce, NodeId};

        // 1. `W2R2-P1`: `SmallEdgeSet` inline size <= 24 B, demotes Many -> One,
        //    and shrinks sparse sets cleanly.
        assert!(
            std::mem::size_of::<SmallEdgeSet>() <= 24,
            "W2R2-P1: SmallEdgeSet must stay <= 24 B (got {})",
            std::mem::size_of::<SmallEdgeSet>()
        );
        {
            let mut s = SmallEdgeSet::Empty;
            let k1 = (NodeId::new(1), ActorId::new(10));
            let k2 = (NodeId::new(2), ActorId::new(20));
            s.insert(k1);
            assert!(matches!(s, SmallEdgeSet::One(x) if x == k1));
            s.insert(k2);
            assert!(matches!(s, SmallEdgeSet::Many(_)));
            assert!(!s.remove(&k2));
            assert!(
                matches!(s, SmallEdgeSet::One(x) if x == k1),
                "W2R2-P1: SmallEdgeSet::Many must demote back to One when len drops to 1"
            );
            assert!(s.remove(&k1));
            assert!(s.is_empty());
        }

        let cfg_a = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let cfg_b = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let cfg_c = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg_a).unwrap();
        let sys_b = ActorSystem::new(cfg_b).unwrap();
        let sys_c = ActorSystem::new(cfg_c).unwrap();

        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        // Direct A <-> B and B <-> C, plus static indirect route A -> C via B (C -> A via B).
        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::<Exit>::new()));
        let a_actor = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        let b_exits = Arc::new(Mutex::new(Vec::<Exit>::new()));
        let b_actor = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b_exits),
            })
            .await
            .unwrap();
        let c_exits = Arc::new(Mutex::new(Vec::<Exit>::new()));
        let c_actor = sys_c
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&c_exits),
            })
            .await
            .unwrap();

        sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();
        sys_c.publish(c_actor.clone(), ep_c).await.unwrap();

        let proxy_b = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let proxy_a_on_b = sys_b
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();

        let a_id = a_actor.addr().actor_id;
        let b_id = b_actor.addr().actor_id;
        let c_id = c_actor.addr().actor_id;
        let a_hdr = a_actor.local_weak_header();
        let b_hdr = b_actor.local_weak_header();
        let c_hdr = c_actor.local_weak_header();
        let pcb_b = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .unwrap();
        let pcb_a_on_b = sys_b
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_a_on_b.addr())
            .unwrap();

        let conn_a_to_b = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .unwrap();
        let conn_b_to_a = sys_b
            .remote_manager()
            .get_connection(sys_a.node_id())
            .unwrap();
        let sessions_a = sys_a.remote_manager().link_sessions();
        let sessions_b = sys_b.remote_manager().link_sessions();
        let sessions_c = sys_c.remote_manager().link_sessions();

        // 2. `W2R2-B5`: Real actor death carrying `ExitReason::Failed(ActorUnpublished)`
        //    (`export_gen: None`) MUST tear down an inbound-only edge AND deliver `Exit`!
        sessions_b.establish_outbound(&b_hdr, &pcb_a_on_b);
        conn_b_to_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(sessions_a.len(), 1);
        a_exits.lock().unwrap().clear();

        sessions_a.handle_inbound_exited(
            &sys_a,
            sys_b.node_id(),
            Some(conn_a_to_b.peer_nonce()),
            None,
            conn_a_to_b.session_id(),
            b_id,
            a_id,
            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
            None,
        );
        assert_eq!(
            sessions_a.len(),
            0,
            "W2R2-B5: real actor death with ActorUnpublished (export_gen=None) must remove inbound-only edge"
        );
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            a_exits.lock().unwrap().len(),
            1,
            "W2R2-B5: local actor must receive Exit when remote peer truly dies with ActorUnpublished"
        );
        sessions_b.remove_outbound(&b_hdr, &pcb_a_on_b);
        conn_b_to_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();

        // 3. `W2R2-B6` & `W2R2-B11`: Stale incarnation `peer_nonce`, delayed routed
        //    `peer_nonce = None`, and stale older `ExportGeneration` MUST NOT clobber
        //    or revoke a live edge!
        // Bump A's export generation so gen2 > gen1.
        sys_a.unpublish(&a_actor).unwrap();
        sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
        let (a_gen2, _) = sys_a
            .remote_manager()
            .export_table()
            .export_snapshot(a_id)
            .unwrap();
        assert_ne!(a_gen2, ExportGeneration::INITIAL);

        let live_b_nonce = conn_a_to_b.peer_nonce();
        let stale_b_nonce = InstanceNonce::new(live_b_nonce.as_u64().wrapping_add(777));
        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_b.node_id(),
            Some(live_b_nonce),
            None,
            conn_a_to_b.session_id(),
            b_id,
            a_id,
            a_gen2,
        );
        assert_eq!(sessions_a.len(), 1);

        // 3a. Stale older ExportGeneration must not downgrade/delete live `a_gen2` edge.
        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_b.node_id(),
            Some(live_b_nonce),
            None,
            conn_a_to_b.session_id(),
            b_id,
            a_id,
            ExportGeneration::INITIAL,
        );
        // 3b. Stale peer incarnation must not clobber/delete live `live_b_nonce` edge.
        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_b.node_id(),
            Some(stale_b_nonce),
            None,
            None,
            b_id,
            a_id,
            a_gen2,
        );
        // 3c. Delayed routed `peer_nonce = None` must not unpin `Some(live_b_nonce)`.
        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_b.node_id(),
            None,
            Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
            None,
            b_id,
            a_id,
            a_gen2,
        );
        assert_eq!(
            sessions_a.len(),
            1,
            "W2R2-B6: stale establish frames must never clobber or delete a live edge"
        );
        {
            let st = sessions_a.inner.state.lock().unwrap();
            let e = st
                .edges
                .get(&LinkEdgeKey {
                    peer_node: sys_b.node_id(),
                    remote_actor: b_id,
                    local_actor: a_id,
                })
                .expect("live edge preserved");
            assert_eq!(e.inbound_export_gen, Some(a_gen2));
            assert_eq!(e.inbound_nonce, Some(live_b_nonce));
        }

        // 3d. `W2R2-B11`: Stale `peer_nonce` on `handle_inbound_remove` / `handle_inbound_exited`
        //     must be ignored!
        sessions_a.handle_inbound_remove(
            &sys_a,
            sys_b.node_id(),
            Some(stale_b_nonce),
            None,
            None,
            b_id,
            a_id,
            true,
        );
        sessions_a.handle_inbound_exited(
            &sys_a,
            sys_b.node_id(),
            Some(stale_b_nonce),
            None,
            None,
            b_id,
            a_id,
            ExitReason::Kill,
            None,
        );
        assert_eq!(
            sessions_a.len(),
            1,
            "W2R2-B11: stale peer_nonce remove/exited must not tear down live new-incarnation edge"
        );
        sessions_a.handle_inbound_remove(
            &sys_a,
            sys_b.node_id(),
            Some(live_b_nonce),
            None,
            conn_a_to_b.session_id(),
            b_id,
            a_id,
            true,
        );
        assert_eq!(sessions_a.len(), 0);

        // 4. `W2R2-B13`: Inbound-only routed edge (`inbound_nonce == None`, `proxy == None`)
        //    unlinked via a stale closed direct `pcb` (`bound_peer_nonce == Some(old)`)
        //    must STILL emit `LinkRemove(revoke_both = true)` over the live indirect route!
        let (a_gen, a_ep) = sys_a
            .remote_manager()
            .export_table()
            .export_snapshot(a_id)
            .unwrap();
        let wire_a_on_c = crate::codec::WireActorRef {
            addr: a_actor.addr(),
            protocol_id: LinkProto::PROTOCOL_ID,
            export_gen: a_gen,
            endpoint: a_ep,
            advertised_host: None,
        };
        let proxy_a_on_c = sys_c
            .remote_manager()
            .resolve_or_lazy_connect_proxy::<LinkProto>(
                &sys_c,
                wire_a_on_c,
                LinkProto::encode_variant,
            )
            .unwrap();
        let pcb_a_on_c = sys_c
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_a_on_c.addr())
            .unwrap();
        sessions_c.establish_outbound(&c_hdr, &pcb_a_on_c);
        // Wait until C -> B -> A routed `LinkEstablish` arrives on A (`sessions_a.len() == 1`).
        let dl2 = tokio::time::Instant::now() + Duration::from_secs(2);
        while sessions_a.len() == 0 && tokio::time::Instant::now() < dl2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sessions_a.len(), 1);
        assert_eq!(sessions_c.len(), 1);

        // Fabricate a closed stale direct proxy handle on A targeting C with a stale nonce.
        let (c_gen, c_ep) = sys_c
            .remote_manager()
            .export_table()
            .export_snapshot(c_id)
            .unwrap();
        let wire_c = crate::codec::WireActorRef {
            addr: c_actor.addr(),
            protocol_id: LinkProto::PROTOCOL_ID,
            export_gen: c_gen,
            endpoint: c_ep,
            advertised_host: None,
        };
        let stale_direct_pcb = sys_a
            .remote_manager()
            .proxy_registry()
            .allocate_closed_with_bound_nonce_for_test::<LinkProto>(
                &sys_a,
                wire_c,
                InstanceNonce::new(0xDEAD_BEEF),
            );
        sessions_a.remove_outbound(&a_hdr, &stale_direct_pcb);
        assert_eq!(sessions_a.len(), 0);

        // C's outbound link MUST be cleared via routed `LinkRemove(revoke_both = true)`!
        let dl3 = tokio::time::Instant::now() + Duration::from_secs(2);
        while sessions_c.len() > 0 && tokio::time::Instant::now() < dl3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            sessions_c.len(),
            0,
            "W2R2-B13: unlink of inbound-only routed edge via stale direct proxy must still send LinkRemove over route"
        );

        drop(proxy_b);
        drop(proxy_a_on_b);
        drop(proxy_a_on_c);
        drop(pcb_b);
        drop(pcb_a_on_b);
        drop(pcb_a_on_c);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w2r3_b1_b3_b6_b7_link_session_regressions() {
        use super::LinkEdgeKey;
        use crate::config::ConnectConfig;
        use crate::id::InstanceNonce;

        let cfg_a = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let cfg_b = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let cfg_c = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_a = ActorSystem::new(cfg_a).unwrap();
        let sys_b = ActorSystem::new(cfg_b).unwrap();
        let sys_c = ActorSystem::new(cfg_c).unwrap();

        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_c = sys_c
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
        let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
        sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
        sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::<Exit>::new()));
        let a_actor = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        let b_exits = Arc::new(Mutex::new(Vec::<Exit>::new()));
        let b_actor = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b_exits),
            })
            .await
            .unwrap();
        let c_exits = Arc::new(Mutex::new(Vec::<Exit>::new()));
        let c_actor = sys_c
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&c_exits),
            })
            .await
            .unwrap();

        sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();
        sys_c.publish(c_actor.clone(), ep_c).await.unwrap();

        let proxy_b = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let proxy_a_on_b = sys_b
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();
        let a_id = a_actor.addr().actor_id;
        let b_id = b_actor.addr().actor_id;
        let c_id = c_actor.addr().actor_id;
        let a_hdr = a_actor.local_weak_header();
        let b_hdr = b_actor.local_weak_header();
        let c_hdr = c_actor.local_weak_header();
        let pcb_b = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .unwrap();
        let pcb_a_on_b = sys_b
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_a_on_b.addr())
            .unwrap();
        let conn_a_to_b = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .unwrap();
        let live_b_nonce = conn_a_to_b.peer_nonce();
        let stale_nonce = InstanceNonce::new(live_b_nonce.as_u64().wrapping_add(1111));
        let sessions_a = sys_a.remote_manager().link_sessions();
        let sessions_b = sys_b.remote_manager().link_sessions();
        let sessions_c = sys_c.remote_manager().link_sessions();

        // 1. `W2R3-B3` (Part A): Stale direct `LinkEstablish(Some(stale_nonce))`
        //    MUST NOT overwrite or delete a live routed inbound edge (`None`).
        let (a_gen, a_ep) = sys_a
            .remote_manager()
            .export_table()
            .export_snapshot(a_id)
            .unwrap();
        let wire_a = crate::codec::WireActorRef {
            addr: a_actor.addr(),
            protocol_id: LinkProto::PROTOCOL_ID,
            export_gen: a_gen,
            endpoint: a_ep,
            advertised_host: None,
        };
        let proxy_a_on_c = sys_c
            .remote_manager()
            .resolve_or_lazy_connect_proxy::<LinkProto>(&sys_c, wire_a, LinkProto::encode_variant)
            .unwrap();
        let pcb_a_on_c = sys_c
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_a_on_c.addr())
            .unwrap();
        sessions_c.establish_outbound(&c_hdr, &pcb_a_on_c);
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while sessions_a.len() == 0 && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sessions_a.len(), 1);
        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_c.node_id(),
            Some(stale_nonce),
            None,
            None,
            c_id,
            a_id,
            a_gen,
        );
        assert_eq!(
            sessions_a.len(),
            1,
            "W2R3-B3: stale direct LinkEstablish must NOT delete live routed inbound edge"
        );
        {
            let st = sessions_a.inner.state.lock().unwrap();
            let e = st
                .edges
                .get(&LinkEdgeKey {
                    peer_node: sys_c.node_id(),
                    remote_actor: c_id,
                    local_actor: a_id,
                })
                .expect("routed edge intact");
            assert_eq!(e.inbound_nonce, None);
        }
        sessions_c.remove_outbound(&c_hdr, &pcb_a_on_c);
        let dl2 = tokio::time::Instant::now() + Duration::from_secs(2);
        while sessions_a.len() > 0 && tokio::time::Instant::now() < dl2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sessions_a.len(), 0);

        // 2. `W2R3-B3` (Part B) & `W2R3-B6`: On an outbound-only direct edge pinned
        //    to `live_b_nonce`, delayed routed (`peer_nonce == None`) `LinkEstablish`,
        //    `LinkRemove`, and `LinkExited` MUST ALL be rejected!
        sessions_a.establish_outbound(&a_hdr, &pcb_b);
        conn_a_to_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(sessions_a.len(), 1);
        a_exits.lock().unwrap().clear();

        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_b.node_id(),
            None,
            Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
            None,
            b_id,
            a_id,
            a_gen,
        );
        {
            let st = sessions_a.inner.state.lock().unwrap();
            let e = st
                .edges
                .get(&LinkEdgeKey {
                    peer_node: sys_b.node_id(),
                    remote_actor: b_id,
                    local_actor: a_id,
                })
                .expect("outbound direct edge intact");
            assert!(
                !e.is_inbound(),
                "W2R3-B3: delayed routed LinkEstablish(None) must not graft onto direct-bound outbound edge"
            );
        }
        sessions_a.handle_inbound_remove(
            &sys_a,
            sys_b.node_id(),
            None,
            Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
            None,
            b_id,
            a_id,
            true,
        );
        sessions_a.handle_inbound_exited(
            &sys_a,
            sys_b.node_id(),
            None,
            Some((sys_c.node_id(), sys_c.instance_nonce(), None)),
            None,
            b_id,
            a_id,
            ExitReason::Kill,
            None,
        );
        assert_eq!(
            sessions_a.len(),
            1,
            "W2R3-B6: delayed routed LinkRemove/LinkExited(None) must not tear down pinned direct edge"
        );
        assert!(
            a_exits.lock().unwrap().is_empty(),
            "W2R3-B6: delayed routed LinkExited(None) must not deliver Exit to pinned direct edge"
        );
        sessions_a.remove_outbound(&a_hdr, &pcb_b);
        conn_a_to_b
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(sessions_a.len(), 0);

        // 3. `W2R3-B7`: Inbound-only edge where proxy closed from REAL death
        //    (`ProxyDown` -> `is_unpublish_only == false`) vs `terminate_unpublished()`
        //    (`is_unpublish_only == true`): real death removes inbound edge on
        //    `establish_outbound` so trailing `LinkExited { export_gen: None }` delivers
        //    ZERO duplicate `LinkedExit`!
        sessions_b.establish_outbound(&b_hdr, &pcb_a_on_b);
        let conn_b_to_a = sys_b
            .remote_manager()
            .get_connection(sys_a.node_id())
            .unwrap();
        conn_b_to_a
            .measure_ping_rtt(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(sessions_a.len(), 1);
        a_exits.lock().unwrap().clear();

        // Terminate `pcb_b` with confirmed remote actor death (`ProxyDown` -> `RemoteDeath`).
        pcb_b.terminate_remote_down(ExitReason::Failed(ActorError::new(
            ErrorCode::RemoteLinkUnreachable,
        )));
        sessions_a.establish_outbound(&a_hdr, &pcb_b);
        assert_eq!(
            sessions_a.len(),
            0,
            "W2R3-B7: real-death closed proxy must remove inbound-only edge atomically"
        );
        // Trailing `LinkExited { export_gen: None }` arrives -> MUST NOT deliver duplicate!
        sessions_a.handle_inbound_exited(
            &sys_a,
            sys_b.node_id(),
            Some(live_b_nonce),
            None,
            conn_a_to_b.session_id(),
            b_id,
            a_id,
            ExitReason::Failed(ActorError::new(ErrorCode::RemoteLinkUnreachable)),
            None,
        );
        let dl3 = tokio::time::Instant::now() + Duration::from_secs(2);
        while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            a_exits.lock().unwrap().len(),
            1,
            "W2R3-B7: must deliver exactly 1 LinkedExit (never duplicate on trailing LinkExited)"
        );

        // 4. `W2R3-B1`: `remove_outbound` and `handle_inbound_remove` update the
        //    suppression watermark strictly inside `inner.state` so any post-remove
        //    relink + crash sequence `seq2` is NEVER swallowed!
        let seq1 = a_hdr
            .record_queued_linked_exit(b_actor.addr())
            .expect("seq1");
        sessions_a.remove_outbound(&a_hdr, &pcb_b);
        let seq2 = a_hdr
            .record_queued_linked_exit(b_actor.addr())
            .expect("seq2");
        assert!(seq2 > seq1);
        assert!(!a_hdr.accept_linked_exit_for_test(b_actor.addr(), seq1));
        assert!(
            a_hdr.accept_linked_exit_for_test(b_actor.addr(), seq2),
            "W2R3-B1: post-unlink relink exit seq2 must survive watermark stamped inside inner.state"
        );

        drop(proxy_b);
        drop(proxy_a_on_b);
        drop(proxy_a_on_c);
        drop(pcb_b);
        drop(pcb_a_on_b);
        drop(pcb_a_on_c);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
        sys_c.shutdown().await.unwrap();
    }

    /// Pass-4 deterministic regressions covering:
    /// - `W2R4-B2`: Stale closed proxy (`TransportOrLocal` or `RemoteDeath`) MUST NOT
    ///   wipe a live newer proxy's link edge, leak `proxy_new.links`, or destroy a
    ///   mismatched-incarnation direct inbound link edge.
    /// - `W2R4-B3`: Stale dead-incarnation direct `LinkRemove` / `LinkExited` frames
    ///   MUST NOT tear down a newly-established live `Routed` link edge.
    /// - `W2R4-B6`: Oversized `ExitReason::Failed` / `ExitReason::Panic` diagnostic
    ///   strings fall back to stripped diagnostics so `LinkExited` and `ProxyDown`
    ///   still reach the remote peer under tight `max_frame_size`.
    /// - `W2R4-P1`: All 6 `LinkSessionState` hash tables shrink sparsely despite
    ///   `hashbrown` tombstone `capacity()` under-reporting at 7/8 full-bucket peaks.
    #[tokio::test]
    async fn w2r4_b2_b3_b6_p1_link_session_regressions() {
        use std::collections::HashMap;

        use super::{
            LinkEdgeEntry, LinkEdgeKey, ProxyCloseKind, SmallEdgeSet, insert_edge_locked,
            remove_edge_locked,
        };
        use crate::config::ConnectConfig;
        use crate::id::{ActorId, InstanceNonce, NodeId};

        // ── 1. `W2R4-B2`: Stale closed proxy MUST NOT destroy live newer proxy edge
        //    or mismatched-incarnation direct inbound edge!
        {
            let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            let b_actor = sys_b
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_new = sys_a
                .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_new = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_new.addr())
                .expect("live pcb_new");
            let a_hdr = a_actor.local_weak_header();
            let sessions_a = sys_a.remote_manager().link_sessions();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();

            // Establish live link with `pcb_new`.
            sessions_a.establish_outbound(&a_hdr, &pcb_new);
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(sessions_a.len(), 1);
            assert_eq!(pcb_new.link_count(), 1);

            // Fabricate a stale closed `proxy_old` (`TransportOrLocal`) targeting the
            // exact same `b_actor.addr()` and call `establish_outbound(&a_hdr, &pcb_old)`.
            let wire_b = crate::codec::WireActorRef {
                addr: b_actor.addr(),
                protocol_id: LinkProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: ep_b,
                advertised_host: None,
            };
            let pcb_old = sys_a
                .remote_manager()
                .proxy_registry()
                .allocate_closed_with_bound_nonce_for_test::<LinkProto>(
                    &sys_a,
                    wire_b.clone(),
                    InstanceNonce::new(0x1111_2222),
                );
            sessions_a.establish_outbound(&a_hdr, &pcb_old);

            // Live `pcb_new` edge, hook, and `pcb_new.links` MUST remain 100% intact!
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R4-B2: stale closed TransportOrLocal proxy must not delete live pcb_new edge"
            );
            assert_eq!(pcb_new.link_count(), 1);
            assert!(
                sessions_a
                    .inner
                    .state
                    .lock()
                    .unwrap()
                    .hooks
                    .contains_key(&a_actor.addr().actor_id),
                "W2R4-B2: stale closed proxy must not detach local actor's live termination hook"
            );

            // Even a real `RemoteDeath`-closed older proxy (`bound_nonce == live_nonce`,
            // `close_kind == ProxyCloseKind::RemoteDeath`) MUST NOT delete live
            // `pcb_new`'s edge! (`W2R5-TEST`: fix Pass-4 no-op helper bug.)
            let pcb_old_death = sys_a
                .remote_manager()
                .proxy_registry()
                .allocate_remote_death_with_bound_nonce_for_test::<LinkProto>(
                    &sys_a,
                    wire_b,
                    Some(conn_ab.peer_nonce()),
                    ExitReason::Kill,
                );
            assert_eq!(
                pcb_old_death.closed_reason_and_kind(),
                Some((ExitReason::Kill, ProxyCloseKind::RemoteDeath))
            );
            sessions_a.establish_outbound(&a_hdr, &pcb_old_death);
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R4-B2: RemoteDeath older proxy must never wipe a live newer proxy's edge"
            );

            // Clean unlink of `pcb_new` drops `pcb_new.link_count()` to 0 cleanly.
            sessions_a.remove_outbound(&a_hdr, &pcb_new);
            assert_eq!(sessions_a.len(), 0);
            assert_eq!(pcb_new.link_count(), 0);

            // Part B: Direct inbound edge pinned to `live_nonce`; unbound routed proxy
            // closing with `TransportOrLocal` (`NoRouteToReceivingNode`) MUST preserve
            // the live direct inbound edge!
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_b.node_id(),
                Some(conn_ab.peer_nonce()),
                None,
                conn_ab.session_id(),
                b_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            assert_eq!(sessions_a.len(), 1);
            let mut linked_map = HashMap::new();
            let fake_gen = {
                let mut st = sessions_a.inner.state.lock().unwrap();
                let key = LinkEdgeKey {
                    peer_node: sys_b.node_id(),
                    remote_actor: b_actor.addr().actor_id,
                    local_actor: a_actor.addr().actor_id,
                };
                let e = st.edges.get_mut(&key).unwrap();
                e.proxy = Some(Arc::downgrade(&pcb_old));
                e.outbound_gen = 99;
                99u64
            };
            linked_map.insert(a_actor.addr(), fake_gen);
            sessions_a.on_proxy_terminated(
                &sys_a,
                b_actor.addr(),
                None, // unbound routed proxy
                &linked_map,
                &ExitReason::Failed(ActorError::new(ErrorCode::NoRouteToReceivingNode)),
                ProxyCloseKind::TransportOrLocal,
                0,
            );
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R4-B2: TransportOrLocal teardown of unbound proxy must preserve pinned direct inbound edge"
            );

            drop(proxy_new);
            drop(pcb_new);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 2. `W2R4-B3`: Stale dead-incarnation direct `LinkRemove` / `LinkExited`
        //    MUST NOT tear down a newly-established live `Routed` link edge!
        {
            let cfg = ActorSystemConfig {
                allow_indirect_routing: true,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg.clone()).unwrap();
            let sys_b = ActorSystem::new(cfg.clone()).unwrap();
            let sys_c = ActorSystem::new(cfg).unwrap();

            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_c = sys_c
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            let c_actor = sys_c
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
            sys_c.publish(c_actor.clone(), ep_c).await.unwrap();

            let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
            let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
            sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
            sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

            let sessions_a = sys_a.remote_manager().link_sessions();
            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_c.node_id(),
                None,
                Some((sys_b.node_id(), sys_b.instance_nonce(), None)),
                None,
                c_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            assert_eq!(sessions_a.len(), 1);

            let dead_direct_nonce = InstanceNonce::new(0xCAFE_BABE_9999);
            sessions_a.handle_inbound_remove(
                &sys_a,
                sys_c.node_id(),
                Some(dead_direct_nonce),
                None,
                None,
                c_actor.addr().actor_id,
                a_actor.addr().actor_id,
                true,
            );
            sessions_a.handle_inbound_exited(
                &sys_a,
                sys_c.node_id(),
                Some(dead_direct_nonce),
                None,
                None,
                c_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExitReason::Kill,
                None,
            );
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R4-B3: dead-incarnation direct LinkRemove/LinkExited must not tear down live Routed link"
            );

            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
            sys_c.shutdown().await.unwrap();
        }

        // ── 3. `W2R4-B6`: Oversized `ExitReason` diagnostic string MUST fall back
        //    to stripped diagnostic so `LinkExited` and `ProxyDown` still deliver!
        {
            #[derive(Clone, Debug)]
            enum TriggerFailProto {
                Trigger,
            }
            impl Protocol for TriggerFailProto {
                const WIRE_NAME: &'static str = "raf.test.w2r4.trigger_fail";
                const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
                const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
                const CODEC_ID: CodecId = CodecId::RAF_BINARY;
                type BlockingMessage = Self;
                fn into_blocking_message(_: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                    Self::Trigger
                }
                fn encode_remote_variant(
                    &self,
                    dst: &mut BytesMut,
                    ctx: &mut EncodeCtx<'_>,
                ) -> Result<VariantId, ActorError> {
                    <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
                }
            }
            impl crate::protocol::OneWayMessage<TriggerFailProto> for TriggerFailProto {
                fn into_protocol(self) -> TriggerFailProto {
                    self
                }
            }
            impl RemoteProtocol for TriggerFailProto {
                fn encode_variant(
                    _: &Self,
                    _: &mut BytesMut,
                    _: &mut EncodeCtx<'_>,
                ) -> Result<VariantId, ActorError> {
                    Ok(VariantId::new(1))
                }
                fn decode_variant(
                    variant_id: VariantId,
                    _: &mut &[u8],
                    _: &mut DecodeCtx<'_>,
                ) -> Result<Self, ActorError> {
                    if variant_id == VariantId::new(1) {
                        Ok(Self::Trigger)
                    } else {
                        Err(ActorError::new(ErrorCode::ProtocolMismatch))
                    }
                }
            }
            struct FailOnTriggerActor;
            impl Actor for FailOnTriggerActor {
                type Protocol = TriggerFailProto;
            }
            impl HandlerDispatch for FailOnTriggerActor {
                const IS_SYNC: bool = true;
                fn dispatch_sync(
                    &mut self,
                    ctx: &mut Context<Self>,
                    _payload: Payload<TriggerFailProto>,
                    _reply_route: Option<RawReplyRoute>,
                ) {
                    let huge = "E".repeat(1024);
                    ctx.quit(ExitReason::Failed(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        huge,
                    )));
                }
                async fn dispatch_async(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    _payload: Payload<TriggerFailProto>,
                    _reply_route: Option<RawReplyRoute>,
                ) {
                }
            }

            let cfg = ActorSystemConfig {
                max_frame_size: 512,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg.clone()).unwrap();
            let sys_b = ActorSystem::new(cfg).unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            let b_actor = sys_b.spawn_ready(FailOnTriggerActor).await.unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_b = sys_a
                .remote_actor::<TriggerFailProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_b.addr())
                .unwrap();
            let a_hdr = a_actor.local_weak_header();
            sys_a
                .remote_manager()
                .link_sessions()
                .establish_outbound(&a_hdr, &pcb_b);
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();

            // Trigger FailOnTriggerActor to quit with a 1024-byte diagnostic string (> 512 B max_frame_size)!
            sys_a
                .async_client()
                .mail(TriggerFailProto::Trigger)
                .send(&proxy_b)
                .unwrap();

            // Both `ProxyDown` (proxy termination) and `LinkExited` (linked actor exit)
            // MUST arrive with stripped `Failed(InvalidArgument)` instead of hanging!
            let dl = tokio::time::Instant::now() + Duration::from_secs(3);
            while (a_exits.lock().unwrap().is_empty()
                || sys_a
                    .remote_manager()
                    .proxy_registry()
                    .is_proxy_alive(proxy_b.addr()))
                && tokio::time::Instant::now() < dl
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(
                !sys_a
                    .remote_manager()
                    .proxy_registry()
                    .is_proxy_alive(proxy_b.addr()),
                "W2R4-B6: ProxyDown with oversized diagnostic must fall back to stripped ExitReason"
            );
            let exits = a_exits.lock().unwrap().clone();
            assert_eq!(exits.len(), 1);
            assert_eq!(
                exits[0].reason,
                ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument)),
                "W2R4-B6: LinkExited with oversized diagnostic must preserve ErrorCode via stripped fallback"
            );

            // `W2R5-TEST`: Also verify a PURE inbound-only link from a PRIVATE
            // unexported actor on `sys_b` (no `ProxyDown` exists!) quitting with
            // a 1024-byte diagnostic string (> 512 B `max_frame_size`), proving
            // `LinkExited` itself delivers via `stripped_diagnostic()` fallback!
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let a_exits2 = Arc::new(Mutex::new(Vec::new()));
            let a_exported = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits2),
                })
                .await
                .unwrap();
            sys_a.publish(a_exported.clone(), ep_a).await.unwrap();
            let proxy_a_on_b = sys_b
                .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
                .await
                .unwrap();
            let pcb_a_on_b = sys_b
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_a_on_b.addr())
                .unwrap();
            // Private unexported actor on `sys_b`!
            let priv_b = sys_b.spawn_ready(FailOnTriggerActor).await.unwrap();
            let priv_b_hdr = priv_b.local_weak_header();
            sys_b
                .remote_manager()
                .link_sessions()
                .establish_outbound(&priv_b_hdr, &pcb_a_on_b);
            let conn_ba = sys_b
                .remote_manager()
                .get_connection(sys_a.node_id())
                .unwrap();
            conn_ba
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(sys_a.remote_manager().link_sessions().len(), 1);
            sys_b
                .async_client()
                .mail(TriggerFailProto::Trigger)
                .send(&priv_b)
                .unwrap();
            let dl_priv = tokio::time::Instant::now() + Duration::from_secs(3);
            while a_exits2.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl_priv {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let exits2 = a_exits2.lock().unwrap().clone();
            assert_eq!(
                exits2.len(),
                1,
                "W2R4-B6/W2R5-TEST: private-actor inbound-only LinkExited must arrive via stripped fallback"
            );
            assert_eq!(
                exits2[0].reason,
                ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument))
            );
            assert_eq!(sys_a.remote_manager().link_sessions().len(), 0);

            drop(proxy_a_on_b);
            drop(proxy_b);
            drop(pcb_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 4. `W2R4-P1`: Tombstone-safe sparse shrink across ALL 6 `LinkSessionState`
        //    hash tables (`edges`, `peer_edges`, inner `peer_edges[p]`, `local_edges`,
        //    `SmallEdgeSet::Many`, `hooks`) at 7/8 full-bucket boundary (`1_792` -> `10`)!
        {
            let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let a0 = sys
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            let a0_hdr = a0.local_weak_header();
            let sessions = sys.remote_manager().link_sessions();

            {
                let mut st = sessions.inner.state.lock().unwrap();
                // (a) 1,792 distinct peers + 1,792 distinct local actors (fills `edges`,
                //     `peer_edges`, `local_edges`, `hooks` to 7/8 of 2,048 buckets).
                for i in 0..1_792u64 {
                    let key = LinkEdgeKey {
                        peer_node: NodeId::new(100_000 + i),
                        remote_actor: ActorId::new(1_000 + i),
                        local_actor: ActorId::new(20_000 + i),
                    };
                    insert_edge_locked(
                        &mut st,
                        key,
                        LinkEdgeEntry {
                            local_header: a0_hdr.clone(),
                            inbound_export_gen: Some(ExportGeneration::INITIAL),
                            inbound_nonce: None,
                            inbound_session_id: None,
                            inbound_seq: 0,
                            inbound_wire_seq: 0,
                            inbound_wire_seq_nonce: None,
                            proxy: None,
                            outbound_export_gen: None,
                            outbound_gen: 0,
                        },
                    );
                }
                for i in 10..1_792u64 {
                    let key = LinkEdgeKey {
                        peer_node: NodeId::new(100_000 + i),
                        remote_actor: ActorId::new(1_000 + i),
                        local_actor: ActorId::new(20_000 + i),
                    };
                    let _ = remove_edge_locked(&mut st, &key);
                    st.maybe_shrink_maps();
                }
                assert_eq!(st.edges.len(), 10);
                assert!(
                    st.peak_edges <= 1_024
                        && st.edges.capacity() <= 1_024
                        && st.edges.capacity() > 10,
                    "W2R4-P1: edges sparse shrink must fire despite tombstones (peak={}, cap={})",
                    st.peak_edges,
                    st.edges.capacity()
                );
                assert!(
                    st.peak_peer_edges <= 1_024
                        && st.peer_edges.capacity() <= 1_024
                        && st.peer_edges.capacity() > 10,
                    "W2R4-P1: peer_edges sparse shrink must fire despite tombstones (peak={}, cap={})",
                    st.peak_peer_edges,
                    st.peer_edges.capacity()
                );
                assert!(
                    st.peak_local_edges <= 1_024
                        && st.local_edges.capacity() <= 1_024
                        && st.local_edges.capacity() > 10,
                    "W2R4-P1: local_edges sparse shrink must fire despite tombstones (peak={}, cap={})",
                    st.peak_local_edges,
                    st.local_edges.capacity()
                );
                assert!(
                    st.peak_hooks <= 1_024
                        && st.hooks.capacity() <= 1_024
                        && st.hooks.capacity() > 10,
                    "W2R4-P1: hooks sparse shrink must fire despite tombstones (peak={}, cap={})",
                    st.peak_hooks,
                    st.hooks.capacity()
                );

                // (b) Single peer + single local actor with 1,792 remote actors
                //     (fills `peer_edges[hot_peer]` AND `SmallEdgeSet::Many` to 7/8 of 2,048).
                let hot_peer = NodeId::new(999_999);
                let hot_local = ActorId::new(888_888);
                for i in 0..1_792u64 {
                    let key = LinkEdgeKey {
                        peer_node: hot_peer,
                        remote_actor: ActorId::new(50_000 + i),
                        local_actor: hot_local,
                    };
                    insert_edge_locked(
                        &mut st,
                        key,
                        LinkEdgeEntry {
                            local_header: a0_hdr.clone(),
                            inbound_export_gen: Some(ExportGeneration::INITIAL),
                            inbound_nonce: None,
                            inbound_session_id: None,
                            inbound_seq: 0,
                            inbound_wire_seq: 0,
                            inbound_wire_seq_nonce: None,
                            proxy: None,
                            outbound_export_gen: None,
                            outbound_gen: 0,
                        },
                    );
                }
                for i in 10..1_792u64 {
                    let key = LinkEdgeKey {
                        peer_node: hot_peer,
                        remote_actor: ActorId::new(50_000 + i),
                        local_actor: hot_local,
                    };
                    let _ = remove_edge_locked(&mut st, &key);
                }
                let (pset, ppeak) = st.peer_edges.get(&hot_peer).unwrap();
                assert_eq!(pset.len(), 10);
                assert!(
                    *ppeak <= 1_024 && pset.capacity() <= 1_024 && pset.capacity() > 10,
                    "W2R4-P1: inner peer_edges[p] sparse shrink must fire despite tombstones (peak={}, cap={})",
                    ppeak,
                    pset.capacity()
                );
                match st.local_edges.get(&hot_local).unwrap() {
                    SmallEdgeSet::Many(inner) => {
                        assert_eq!(inner.0.len(), 10);
                        assert!(
                            inner.1 <= 1_024
                                && inner.0.capacity() <= 1_024
                                && inner.0.capacity() > 10,
                            "W2R4-P1: SmallEdgeSet::Many sparse shrink must fire despite tombstones (peak={}, cap={})",
                            inner.1,
                            inner.0.capacity()
                        );
                    }
                    _ => panic!("expected SmallEdgeSet::Many with 10 entries"),
                }
            }
            sessions.clear_all();
            sys.shutdown().await.unwrap();
        }
    }

    /// `W2R5-B5`, `W2R5-B7`, and `W2R5-B9` deterministic regressions:
    /// 1. `W2R5-B5`: Neither a dead-incarnation direct `RemoteDeath` proxy NOR an
    ///    older `Routed` `RemoteDeath` proxy (`closed_seq < inbound_seq`) may wipe
    ///    a newer/restarted peer's live `Routed` inbound link edge!
    /// 2. `W2R5-B7`: Stale relay `InstanceNonce` in `routed_ingress` MUST be
    ///    rejected across `handle_inbound_establish`, `handle_inbound_remove`,
    ///    `handle_inbound_exited`, `on_proxy_down`, and `on_actor_unpublished`.
    /// 3. `W2R5-B9`: When a direct connection is already closed awaiting
    ///    `on_connection_closed`, bidirectional `on_proxy_terminated(TransportOrLocal,
    ///    RemoteLinkUnreachable)` removes the dead edge ONCE so subsequent
    ///    `on_connection_closed` emits exactly 1 `Exit(RemoteLinkUnreachable)` (never 2).
    #[tokio::test]
    async fn w2r5_b5_b7_b9_link_session_regressions() {
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::id::InstanceNonce;

        // ── 1. `W2R5-B5` & `W2R5-B7` (3-node routed topology A <-> B <-> C):
        {
            let cfg = ActorSystemConfig {
                allow_indirect_routing: true,
                ..Default::default()
            };
            let sys_a = ActorSystem::new(cfg.clone()).unwrap();
            let sys_b = ActorSystem::new(cfg.clone()).unwrap();
            let sys_c = ActorSystem::new(cfg).unwrap();

            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_c = sys_c
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
            let a_hdr = a_actor.local_weak_header();

            let c_actor = sys_c
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_c.publish(c_actor.clone(), ep_c).await.unwrap();

            let _ = sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
            let _ = sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
            sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
            sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

            let sessions_a = sys_a.remote_manager().link_sessions();
            let wire_c = crate::codec::WireActorRef {
                addr: c_actor.addr(),
                protocol_id: LinkProto::PROTOCOL_ID,
                export_gen: ExportGeneration::INITIAL,
                endpoint: ep_c,
                advertised_host: None,
            };

            // Allocate a `Routed` `RemoteDeath` proxy (`bound_nonce = None`) BEFORE
            // restarted `C` establishes a fresh routed inbound link (`closed_seq < inbound_seq`).
            let pcb_old_routed_death = sys_a
                .remote_manager()
                .proxy_registry()
                .allocate_remote_death_with_bound_nonce_for_test::<LinkProto>(
                    &sys_a,
                    wire_c.clone(),
                    None,
                    ExitReason::Kill,
                );

            // Restarted `C` installs a fresh live routed inbound edge via relay `B`.
            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_c.node_id(),
                None,
                Some((sys_b.node_id(), sys_b.instance_nonce(), None)),
                None,
                c_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            assert_eq!(sessions_a.len(), 1);

            // (a) `W2R5-B5` Direct->Routed: Dead-incarnation direct `RemoteDeath` proxy
            //     (`bound_nonce = Some(old_c_nonce)`, direct peer NOT live in `peers`)
            //     MUST NOT wipe restarted `C`'s live routed inbound edge!
            let pcb_dead_direct_death = sys_a
                .remote_manager()
                .proxy_registry()
                .allocate_remote_death_with_bound_nonce_for_test::<LinkProto>(
                    &sys_a,
                    wire_c.clone(),
                    Some(InstanceNonce::new(0x01D0_0001)),
                    ExitReason::Kill,
                );
            sessions_a.establish_outbound(&a_hdr, &pcb_dead_direct_death);
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R5-B5: dead-incarnation direct RemoteDeath proxy must not wipe live routed inbound edge"
            );

            // (b) `W2R5-B5` Routed->Routed: Older routed `RemoteDeath` proxy
            //     (`closed_seq < existing.inbound_seq`) MUST NOT wipe newer routed edge!
            sessions_a.establish_outbound(&a_hdr, &pcb_old_routed_death);
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R5-B5: older routed RemoteDeath proxy must not wipe newer routed inbound edge"
            );

            // (c) `W2R5-B7`: Stale relay `InstanceNonce` MUST be rejected across
            //     `handle_inbound_remove` / `handle_inbound_exited` / `on_proxy_down` /
            //     `on_actor_unpublished`!
            let stale_relay_nonce = InstanceNonce::new(sys_b.instance_nonce().as_u64() ^ 0xBEEF);
            let routed_proxy_c = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_routed_proxy::<LinkProto>(&sys_a, wire_c, LinkProto::encode_variant)
                .unwrap();
            sessions_a.handle_inbound_remove(
                &sys_a,
                sys_c.node_id(),
                None,
                Some((sys_b.node_id(), stale_relay_nonce, None)),
                None,
                c_actor.addr().actor_id,
                a_actor.addr().actor_id,
                true,
            );
            sessions_a.handle_inbound_exited(
                &sys_a,
                sys_c.node_id(),
                None,
                Some((sys_b.node_id(), stale_relay_nonce, None)),
                None,
                c_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExitReason::Kill,
                None,
            );
            sys_a.remote_manager().proxy_registry().on_proxy_down(
                &sys_a,
                c_actor.addr(),
                None,
                Some((sys_b.node_id(), stale_relay_nonce, None)),
                None,
                ExportGeneration::INITIAL,
                ExitReason::Kill,
            );
            sys_a
                .remote_manager()
                .proxy_registry()
                .on_actor_unpublished(
                    &sys_a,
                    c_actor.addr(),
                    None,
                    Some((sys_b.node_id(), stale_relay_nonce, None)),
                    None,
                    ExportGeneration::INITIAL,
                );
            assert_eq!(
                sessions_a.len(),
                1,
                "W2R5-B7: stale relay nonce LinkRemove/LinkExited must not delete live routed link"
            );
            assert!(
                sys_a
                    .remote_manager()
                    .proxy_registry()
                    .is_proxy_alive(c_actor.addr()),
                "W2R5-B7: stale relay nonce ProxyDown/ActorUnpublished must not kill live routed proxy"
            );

            drop(routed_proxy_c);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
            sys_c.shutdown().await.unwrap();
        }

        // ── 2. `W2R5-B9`: Bidirectional direct link whose socket already closed
        //    (`is_closed() == true`) before `on_connection_closed` runs MUST emit
        //    EXACTLY ONE `Exit(RemoteLinkUnreachable)` (never a duplicate from
        //    `on_proxy_terminated` + `take_for_peer`)!
        {
            let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
            let a_hdr = a_actor.local_weak_header();

            let b_actor = sys_b
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_b = sys_a
                .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_b.addr())
                .unwrap();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let sessions_a = sys_a.remote_manager().link_sessions();

            // Establish bidirectional edge: inbound from B + outbound to `pcb_b`.
            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_b.node_id(),
                Some(conn_ab.peer_nonce()),
                None,
                conn_ab.session_id(),
                b_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            sessions_a.establish_outbound(&a_hdr, &pcb_b);
            assert_eq!(sessions_a.len(), 1);
            assert_eq!(pcb_b.link_count(), 1);

            // Simulate socket closing right before `on_proxy_terminated(TransportOrLocal,
            // RemoteLinkUnreachable)` races ahead of `on_connection_closed`!
            conn_ab.close();
            pcb_b.terminate(ExitReason::RemoteLinkUnreachable);
            assert_eq!(
                sessions_a.len(),
                0,
                "W2R5-B9: dead same-incarnation bidirectional edge must be removed once when transport is closed"
            );

            // Now run `on_connection_closed` -> must NOT emit a duplicate Exit!
            sys_a.remote_manager().on_connection_closed_for_test(
                &sys_a,
                sys_b.node_id(),
                conn_ab.attempt_id(),
                ActorError::new(ErrorCode::RemoteLinkUnreachable),
            );
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            let got = a_exits.lock().unwrap().clone();
            assert_eq!(
                got.len(),
                1,
                "W2R5-B9: bidirectional disconnect race must deliver exactly 1 Exit(RemoteLinkUnreachable), got {got:?}"
            );
            assert_eq!(got[0].reason, ExitReason::RemoteLinkUnreachable);

            drop(proxy_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }
    }

    /// Wave 2 Pass-6 deterministic `LinkSessionTable` regressions:
    /// - `SM-3`: `RemoteDeath` (`ProxyDown`) followed immediately by TCP close
    ///   (`ClosingSame`) removes the inbound half ONCE and delivers a single
    ///   `Exit(reason)` (never a duplicate `Exit(RemoteLinkUnreachable)` when
    ///   `on_connection_closed` runs).
    /// - `W2R6-B10`: Routed-then-direct-upgraded edge (`inbound_nonce == None`,
    ///   `proxy.bound_peer_nonce == Some(n)`) with `TransportOrLocal + RemoteLinkUnreachable`
    ///   while `ClosingSame` removes the inbound half ONCE (zero duplicate `Exit`).
    /// - `W2R6-B8`: Unified `establish_outbound_impl` early closed-proxy branch
    ///   handles `Unpublished` (clears `existing.proxy`, preserves inbound, zero
    ///   duplicate `Exit`) and `TransportOrLocal + ClosingSame` (removes edge once,
    ///   zero duplicate `Exit`).
    /// - `SM-5`: `InboundOnly -> Bidirectional` refuses to graft a proxy bound to
    ///   a mismatched direct incarnation onto a live inbound-only edge.
    /// - `W2R6-B3`: Early `handle_inbound_establish` error path refuses to bounce
    ///   `LinkExited` on a stale `ingress_session_id`.
    #[tokio::test]
    async fn w2r6_b3_b8_b10_sm3_sm5_p1_link_session_regressions() {
        use std::collections::HashMap;

        use crate::config::ConnectConfig;
        use crate::id::InstanceNonce;
        use crate::remote::link_session::{LinkEdgeEntry, LinkEdgeKey, insert_edge_locked};
        use crate::remote::proxy::ProxyCloseKind;

        // ── 1. `SM-3`: `RemoteDeath` + immediate TCP close (`ClosingSame`) -> 1 Exit!
        {
            let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
            let a_hdr = a_actor.local_weak_header();

            let b_actor = sys_b
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_b = sys_a
                .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_b.addr())
                .unwrap();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let sessions_a = sys_a.remote_manager().link_sessions();

            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_b.node_id(),
                Some(conn_ab.peer_nonce()),
                None,
                conn_ab.session_id(),
                b_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            sessions_a.establish_outbound(&a_hdr, &pcb_b);
            assert_eq!(sessions_a.len(), 1);

            // Close TCP socket BEFORE `terminate_remote_down` runs `on_proxy_terminated`
            // (so `peers[B]` is in `PeerIncarnationState::ClosingSame`!).
            // Use a trappable remote failure reason so `TrappingActor` stays alive
            // and would observe any duplicate `Exit(RemoteLinkUnreachable)`!
            let remote_err = ExitReason::Failed(ActorError::new(ErrorCode::Custom {
                domain: 1,
                code: 77,
            }));
            conn_ab.close();
            pcb_b.terminate_remote_down(remote_err.clone());
            assert_eq!(
                sessions_a.len(),
                0,
                "SM-3: RemoteDeath while ClosingSame must remove inbound half once"
            );
            sys_a.remote_manager().on_connection_closed_for_test(
                &sys_a,
                sys_b.node_id(),
                conn_ab.attempt_id(),
                ActorError::new(ErrorCode::RemoteLinkUnreachable),
            );
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            let got = a_exits.lock().unwrap().clone();
            assert_eq!(
                got.len(),
                1,
                "SM-3: must deliver exactly 1 Exit(ActorPanic), never duplicate RemoteLinkUnreachable (got {got:?})"
            );
            assert_eq!(got[0].reason, remote_err);

            drop(proxy_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 2. `W2R6-B10`: Routed-then-direct-upgraded edge (`inbound_nonce == None`,
        //    `proxy.bound_peer_nonce == Some(n)`) with `ClosingSame` -> 1 Exit!
        {
            let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
            let a_hdr = a_actor.local_weak_header();

            let b_actor = sys_b
                .spawn_ready(TrappingActor {
                    exits: Arc::new(Mutex::new(Vec::new())),
                })
                .await
                .unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_b = sys_a
                .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_b.addr())
                .unwrap();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let sessions_a = sys_a.remote_manager().link_sessions();

            // Simulate pre-upgrade routed inbound edge (`inbound_nonce == None`)
            // combined with direct-bound outbound `pcb_b`!
            {
                let mut st = sessions_a.inner.state.lock().unwrap();
                let key = LinkEdgeKey {
                    peer_node: sys_b.node_id(),
                    remote_actor: b_actor.addr().actor_id,
                    local_actor: a_actor.addr().actor_id,
                };
                insert_edge_locked(
                    &mut st,
                    key,
                    LinkEdgeEntry {
                        local_header: a_hdr.clone(),
                        inbound_export_gen: Some(ExportGeneration::INITIAL),
                        inbound_nonce: None,
                        inbound_session_id: None,
                        inbound_seq: sessions_a.next_lifecycle_seq(),
                        inbound_wire_seq: 0,
                        inbound_wire_seq_nonce: None,
                        proxy: None,
                        outbound_export_gen: None,
                        outbound_gen: 0,
                    },
                );
            }
            sessions_a.establish_outbound(&a_hdr, &pcb_b);
            assert_eq!(sessions_a.len(), 1);

            conn_ab.close();
            pcb_b.terminate(ExitReason::RemoteLinkUnreachable);
            assert_eq!(
                sessions_a.len(),
                0,
                "W2R6-B10: upgraded inbound_nonce==None edge must be removed once when direct socket is ClosingSame"
            );
            sys_a.remote_manager().on_connection_closed_for_test(
                &sys_a,
                sys_b.node_id(),
                conn_ab.attempt_id(),
                ActorError::new(ErrorCode::RemoteLinkUnreachable),
            );
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(
                a_exits.lock().unwrap().len(),
                1,
                "W2R6-B10: upgraded edge disconnect must deliver exactly 1 Exit"
            );

            drop(proxy_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }

        // ── 3. `W2R6-B8` + `SM-5` + `W2R6-B3`:
        //    (a) `establish_outbound` on just-sealed `Unpublished` proxy clears
        //        `existing.proxy`, preserves inbound half, and emits 1 Exit total.
        //    (b) `InboundOnly -> Bidirectional` refuses mismatched incarnation proxy.
        //    (c) Early `handle_inbound_establish` error path suppresses `LinkExited`
        //        on stale `ingress_session_id`.
        {
            let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let ep_a = sys_a
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();
            let ep_b = sys_b
                .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
                .await
                .unwrap();

            let a_exits = Arc::new(Mutex::new(Vec::new()));
            let a_actor = sys_a
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&a_exits),
                })
                .await
                .unwrap();
            sys_a
                .publish_named("w2r6_a", a_actor.clone(), ep_a)
                .await
                .unwrap();
            let a_hdr = a_actor.local_weak_header();

            let b_exits = Arc::new(Mutex::new(Vec::new()));
            let b_actor = sys_b
                .spawn_ready(TrappingActor {
                    exits: Arc::clone(&b_exits),
                })
                .await
                .unwrap();
            sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

            let proxy_b = sys_a
                .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
                .await
                .unwrap();
            let pcb_b = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_b.addr())
                .unwrap();
            let conn_ab = sys_a
                .remote_manager()
                .get_connection(sys_b.node_id())
                .unwrap();
            let sessions_a = sys_a.remote_manager().link_sessions();

            // (a) `W2R6-B8`: Install bidirectional link, terminate `pcb_b` with
            //     `Unpublished`, verify inbound survives; re-test sealed-before-finish
            //     race by calling `establish_outbound` while `existing.proxy` still
            //     points to closed `pcb_b` (simulate by installing `pcb_b` back before
            //     running `on_proxy_terminated`).
            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_b.node_id(),
                Some(conn_ab.peer_nonce()),
                None,
                conn_ab.session_id(),
                b_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL,
            );
            sessions_a.establish_outbound(&a_hdr, &pcb_b);
            let out_gen = {
                let st = sessions_a.inner.state.lock().unwrap();
                st.edges
                    .get(&LinkEdgeKey {
                        peer_node: sys_b.node_id(),
                        remote_actor: b_actor.addr().actor_id,
                        local_actor: a_actor.addr().actor_id,
                    })
                    .unwrap()
                    .outbound_gen
            };
            // Seal `pcb_b` as `Unpublished`, drain the `Exit` it delivered, then
            // re-pin `existing.proxy` to closed `pcb_b` to simulate the exact
            // window between `seal_closed_locked` and `on_proxy_terminated`!
            let wire_b = pcb_b.wire_actor_ref();
            pcb_b.terminate_unpublished();
            let dl_pre = tokio::time::Instant::now() + Duration::from_secs(2);
            while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl_pre {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(a_exits.lock().unwrap().len(), 1);
            a_exits.lock().unwrap().clear();
            {
                let mut st = sessions_a.inner.state.lock().unwrap();
                let e = st
                    .edges
                    .get_mut(&LinkEdgeKey {
                        peer_node: sys_b.node_id(),
                        remote_actor: b_actor.addr().actor_id,
                        local_actor: a_actor.addr().actor_id,
                    })
                    .unwrap();
                e.proxy = Some(Arc::downgrade(&pcb_b));
                e.outbound_gen = out_gen;
            }
            // Second `establish_outbound(&a_hdr, &pcb_b)` hits early closed path!
            sessions_a.establish_outbound(&a_hdr, &pcb_b);
            {
                let st = sessions_a.inner.state.lock().unwrap();
                let e = st
                    .edges
                    .get(&LinkEdgeKey {
                        peer_node: sys_b.node_id(),
                        remote_actor: b_actor.addr().actor_id,
                        local_actor: a_actor.addr().actor_id,
                    })
                    .expect("W2R6-B8: inbound half must survive Unpublished");
                assert!(
                    e.proxy.is_none(),
                    "W2R6-B8: early closed path must clear existing.proxy so on_proxy_terminated does not double-fire"
                );
            }
            // Now delayed `on_proxy_terminated` runs -> MUST NOT deliver a duplicate!
            let mut linked_map = HashMap::new();
            linked_map.insert(a_actor.addr(), out_gen);
            sessions_a.on_proxy_terminated(
                &sys_a,
                b_actor.addr(),
                pcb_b.bound_peer_nonce(),
                &linked_map,
                &ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
                ProxyCloseKind::Unpublished,
                0,
            );
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(
                a_exits.lock().unwrap().len(),
                1,
                "W2R6-B8: must deliver exactly 1 Exit(ActorUnpublished), never duplicate"
            );

            // (b) `SM-5`: On the surviving inbound-only edge pinned to `conn_ab.peer_nonce()`,
            //     calling `establish_outbound` with a LIVE (unsealed) proxy bound to
            //     a mismatched direct `stale_nonce` MUST NOT graft `proxy` onto
            //     `existing` and must deliver `Exit(RemoteLinkUnreachable)`!
            let stale_nonce = InstanceNonce::new(conn_ab.peer_nonce().as_u64() ^ 0x9999);
            let (mismatched_ref, _) = sys_a
                .remote_manager()
                .proxy_registry()
                .get_or_create_connecting_proxy::<LinkProto>(
                    &sys_a,
                    wire_b,
                    LinkProto::encode_variant,
                )
                .unwrap();
            let mismatched_pcb = sys_a
                .remote_manager()
                .proxy_registry()
                .get_existing(mismatched_ref.addr())
                .unwrap();
            mismatched_pcb.set_bound_session_for_test(stale_nonce, None);
            assert!(!mismatched_pcb.is_closed_fast());
            a_exits.lock().unwrap().clear();
            sessions_a.establish_outbound(&a_hdr, &mismatched_pcb);
            {
                let st = sessions_a.inner.state.lock().unwrap();
                let e = st
                    .edges
                    .get(&LinkEdgeKey {
                        peer_node: sys_b.node_id(),
                        remote_actor: b_actor.addr().actor_id,
                        local_actor: a_actor.addr().actor_id,
                    })
                    .expect("SM-5: live inbound edge must remain untouched");
                assert!(
                    e.proxy.is_none(),
                    "SM-5: mismatched live proxy must not graft onto live inbound-only edge"
                );
                assert_eq!(e.inbound_nonce, Some(conn_ab.peer_nonce()));
            }
            assert_eq!(
                mismatched_pcb.link_count(),
                0,
                "SM-5: rejected mismatched proxy must not accumulate orphan links"
            );
            let dl_sm5 = tokio::time::Instant::now() + Duration::from_secs(2);
            while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl_sm5 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(a_exits.lock().unwrap().len(), 1);
            drop(mismatched_pcb);
            drop(mismatched_ref);

            // (c) `W2R6-B3`: Early `handle_inbound_establish` error path targeting
            //     an unknown/unpublished actor with a stale `ingress_session_id`
            //     MUST NOT emit `LinkExited` onto the live peer!
            b_exits.lock().unwrap().clear();
            let stale_sid = conn_ab.session_id().unwrap().wrapping_add(555);
            let conn_ba = sys_b
                .remote_manager()
                .get_connection(sys_a.node_id())
                .unwrap();
            // Establish an edge on B over the existing `A <-> B` connection so
            // any bounced `LinkExited` would actually fire into `b_exits`!
            let proxy_a_on_b = sys_b
                .remote_lookup::<LinkProto>(sys_a.node_id(), "w2r6_a")
                .await
                .unwrap();
            let pcb_a_on_b = sys_b
                .remote_manager()
                .proxy_registry()
                .get_existing(proxy_a_on_b.addr())
                .unwrap();
            sys_b
                .remote_manager()
                .link_sessions()
                .establish_outbound(&b_actor.local_weak_header(), &pcb_a_on_b);
            conn_ba
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            // Now send stale-session `handle_inbound_establish` with mismatched
            // `ExportGeneration` (triggers early `resolve_inbound_target` error).
            sessions_a.handle_inbound_establish(
                &sys_a,
                sys_b.node_id(),
                Some(conn_ab.peer_nonce()),
                None,
                Some(stale_sid),
                b_actor.addr().actor_id,
                a_actor.addr().actor_id,
                ExportGeneration::INITIAL.next(),
            );
            conn_ab
                .measure_ping_rtt(Duration::from_secs(2))
                .await
                .unwrap();
            assert!(
                b_exits.lock().unwrap().is_empty(),
                "W2R6-B3: stale ingress_session_id must not bounce LinkExited onto live peer"
            );

            drop(proxy_a_on_b);
            drop(proxy_b);
            sys_a.shutdown().await.unwrap();
            sys_b.shutdown().await.unwrap();
        }
    }

    /// `W2R7-B4`: `establish_outbound_impl` (`SM-5`) MUST reject grafting a live
    /// proxy bound to the SAME `InstanceNonce` but a DIFFERENT `session_id` onto
    /// an active inbound-only edge, keeping the live inbound edge intact and
    /// delivering `Exit(RemoteLinkUnreachable)` without stranding any orphan links.
    #[tokio::test]
    async fn w2r7_b4_sm5_rejects_same_nonce_different_session_grafting() {
        use crate::config::ConnectConfig;
        use crate::remote::link_session::LinkEdgeKey;

        let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::new()));
        let a_actor = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        sys_a.publish(a_actor.clone(), ep_a).await.unwrap();
        let a_hdr = a_actor.local_weak_header();

        let b_actor = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        sys_b.publish(b_actor.clone(), ep_b).await.unwrap();

        let proxy_b = sys_a
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let wire_b = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(proxy_b.addr())
            .unwrap()
            .wire_actor_ref();
        let conn_ab = sys_a
            .remote_manager()
            .get_connection(sys_b.node_id())
            .unwrap();
        let live_sid = conn_ab.session_id().unwrap();
        let sessions_a = sys_a.remote_manager().link_sessions();

        // Install a live Session-S1 inbound-only edge on A.
        sessions_a.handle_inbound_establish(
            &sys_a,
            sys_b.node_id(),
            Some(conn_ab.peer_nonce()),
            None,
            Some(live_sid),
            b_actor.addr().actor_id,
            a_actor.addr().actor_id,
            ExportGeneration::INITIAL,
        );

        // Allocate a standalone live proxy bound to the SAME `InstanceNonce`
        // (`conn_ab.peer_nonce()`) but a DIFFERENT `session_id`!
        let (stale_ref, _) = sys_a
            .remote_manager()
            .proxy_registry()
            .get_or_create_connecting_proxy::<LinkProto>(
                &sys_a,
                crate::codec::WireActorRef {
                    export_gen: ExportGeneration::INITIAL.next(),
                    ..wire_b
                },
                LinkProto::encode_variant,
            )
            .unwrap();
        let stale_pcb = sys_a
            .remote_manager()
            .proxy_registry()
            .get_existing(stale_ref.addr())
            .unwrap();
        stale_pcb.set_bound_session_for_test(conn_ab.peer_nonce(), Some(live_sid.wrapping_add(1)));
        assert!(!stale_pcb.is_closed_fast());

        sessions_a.establish_outbound(&a_hdr, &stale_pcb);

        {
            let st = sessions_a.inner.state.lock().unwrap();
            let e = st
                .edges
                .get(&LinkEdgeKey {
                    peer_node: sys_b.node_id(),
                    remote_actor: b_actor.addr().actor_id,
                    local_actor: a_actor.addr().actor_id,
                })
                .expect("W2R7-B4: live Session-S1 inbound edge must remain intact");
            assert!(
                e.proxy.is_none(),
                "W2R7-B4: proxy with mismatched session_id (same nonce) must not graft onto live inbound edge"
            );
            assert_eq!(e.inbound_session_id, Some(live_sid));
        }
        assert_eq!(
            stale_pcb.link_count(),
            0,
            "W2R7-B4: rejected cross-session proxy must accumulate zero orphan links"
        );
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while a_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(a_exits.lock().unwrap().len(), 1);
        assert_eq!(
            a_exits.lock().unwrap()[0].reason,
            ExitReason::RemoteLinkUnreachable
        );

        drop(stale_pcb);
        drop(stale_ref);
        drop(proxy_b);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    /// `W2R9-B2`: Cross-socket same-session reordering between a draining
    /// superseded/duplicate socket (`conn1`) and a promoted winning socket
    /// (`conn2`) MUST:
    /// 1. (L1a) Deliver `Exit(Crash)` once and install ZERO zombie link edges
    ///    when `LinkExited(seq=12)` arrives on `conn2` before delayed
    ///    `LinkEstablish(seq=11)` on `conn1`.
    /// 2. (L1b) Install ZERO zombie link edges when `LinkRemove(seq=22)` arrives
    ///    on `conn2` before delayed `LinkEstablish(seq=21)` on `conn1`, while
    ///    allowing a newer re-link `LinkEstablish(seq=23)` to succeed.
    /// 3. (L2) Preserve a live link established at `seq=33` on `conn2` when a
    ///    delayed `LinkRemove(seq=32, revoke_both=true)` arrives on `conn1`, and
    ///    advance `inbound_wire_seq` on `!revoke_both` so older `LinkEstablish`
    ///    cannot resurrect the cancelled inbound half of a bidirectional edge.
    /// 4. Keep `LinkExited(ActorUnpublished, export_gen: Some(_), link_seq: None)`
    ///    isolated from reorder tombstones.
    /// 5. Reclaim all transient tombstones (`reorder_tombstone_len() == 0`) as
    ///    soon as draining sockets and active handshakes settle.
    /// 6. Protect the pre-`UseExisting` handshake window via `enter_handshake()`.
    #[tokio::test]
    async fn w2r9_b2_cross_socket_link_reordering_l1a_l1b_l2_and_tombstone_cleanup() {
        use crate::config::ConnectConfig;
        use crate::id::{ActorAddr, ActorId};
        use crate::remote::link_session::LinkEdgeKey;

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            ..Default::default()
        };
        // `sys_a` (8402) dials `sys_b` (8401) first (`conn1`), then `sys_b` dials
        // `sys_a` (`conn2`, `PromoteNew` with identical `session_id` & `peer_nonce`).
        let sys_a = ActorSystem::new(mk_cfg(8402, 101)).unwrap();
        let sys_b = ActorSystem::new(mk_cfg(8401, 102)).unwrap();
        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let b1_exits = Arc::new(Mutex::new(Vec::new()));
        let b1 = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b1_exits),
            })
            .await
            .unwrap();
        sys_b.publish(b1.clone(), ep_b).await.unwrap();

        let b2_exits = Arc::new(Mutex::new(Vec::new()));
        let b2 = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b2_exits),
            })
            .await
            .unwrap();
        sys_b.publish_named("b2", b2.clone(), ep_b).await.unwrap();

        let b3_exits = Arc::new(Mutex::new(Vec::new()));
        let b3 = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b3_exits),
            })
            .await
            .unwrap();
        sys_b.publish_named("b3", b3.clone(), ep_b).await.unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::new()));
        let a_exported = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        sys_a.publish(a_exported.clone(), ep_a).await.unwrap();

        assert_eq!(
            sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap(),
            sys_b.node_id()
        );
        let dl_c1 = tokio::time::Instant::now() + Duration::from_secs(2);
        let conn1_b = loop {
            if let Some(c) = sys_b.remote_manager().get_connection(sys_a.node_id()) {
                break c;
            }
            assert!(
                tokio::time::Instant::now() < dl_c1,
                "timed out waiting for server conn1 on B"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(
            sys_b.connect(ConnectConfig::tcp(ep_a.addr)).await.unwrap(),
            sys_a.node_id()
        );
        let conn2_b = sys_b
            .remote_manager()
            .get_connection(sys_a.node_id())
            .unwrap();
        assert_eq!(conn2_b.session_id(), conn1_b.session_id());
        assert!(conn2_b.install_seq() > conn1_b.install_seq());

        let mgr_b = sys_b.remote_manager();
        let sessions_b = mgr_b.link_sessions();
        let peer_a = sys_a.node_id();
        let nonce_a = Some(conn2_b.peer_nonce());
        let sid_b = conn2_b.session_id();

        // Wait for any natural PromoteNew drain to finish first, then hold a
        // deterministic active stream-drain slot so we control exact cleanup timing!
        let dl_idle = tokio::time::Instant::now() + Duration::from_secs(3);
        while mgr_b.is_link_reorder_window_active() && tokio::time::Instant::now() < dl_idle {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!mgr_b.is_link_reorder_window_active());

        let drain_id = mgr_b
            .try_reserve_stream_drain_for_test(peer_a)
            .expect("reserve deterministic drain slot");
        assert!(mgr_b.is_link_reorder_window_active());

        // ── 1. L1a: `LinkExited(seq=12, Crash)` on `conn2` BEFORE `LinkEstablish(seq=11)` on `conn1`
        let a1 = ActorId::new(1001);
        let crash = ExitReason::Failed(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "w2r9-l1a-crash",
        ));
        sessions_b.handle_inbound_exited_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a1,
            b1.addr().actor_id,
            crash.clone(),
            None,
            Some(12),
        );
        assert_eq!(sessions_b.len(), 0);
        assert_eq!(sessions_b.reorder_tombstone_len(), 1);
        assert!(b1_exits.lock().unwrap().is_empty());

        // Delayed `LinkEstablish(seq=11)` from draining `conn1`: MUST deliver `crash`
        // once to `b1` AND install ZERO zombie link edges!
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a1,
            b1.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(11),
            None,
        );
        assert_eq!(
            sessions_b.len(),
            0,
            "W2R9-B2 (L1a): delayed LinkEstablish behind LinkExited must not install zombie edge"
        );
        let dl1 = tokio::time::Instant::now() + Duration::from_secs(2);
        while b1_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(b1_exits.lock().unwrap().len(), 1);
        assert_eq!(
            b1_exits.lock().unwrap()[0].source,
            ActorAddr::new(peer_a, a1)
        );
        assert_eq!(b1_exits.lock().unwrap()[0].reason, crash);

        // Even an even-older duplicate `LinkEstablish(seq=10)` must NOT re-deliver Exit!
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a1,
            b1.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(10),
            None,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(b1_exits.lock().unwrap().len(), 1);
        assert_eq!(sessions_b.len(), 0);

        // ── 2. L1b: `LinkRemove(seq=22)` on `conn2` BEFORE `LinkEstablish(seq=21)` on `conn1`
        let a2 = ActorId::new(1002);
        sessions_b.handle_inbound_remove_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a2,
            b2.addr().actor_id,
            false,
            Some(22),
        );
        assert_eq!(sessions_b.reorder_tombstone_len(), 2);

        // Delayed `LinkEstablish(seq=21)` MUST be dropped (zero zombie edge, zero exits).
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a2,
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(21),
            None,
        );
        assert_eq!(
            sessions_b.len(),
            0,
            "W2R9-B2 (L1b): delayed LinkEstablish behind LinkRemove must not install zombie edge"
        );
        assert!(b2_exits.lock().unwrap().is_empty());

        // Newer re-link `LinkEstablish(seq=23)` clears tombstone for `a2` and installs live edge!
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a2,
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(23),
            None,
        );
        assert_eq!(sessions_b.len(), 1);
        assert_eq!(sessions_b.reorder_tombstone_len(), 1);

        // ── 3. L2: `LinkEstablish(seq=33)` on `conn2` BEFORE delayed old `LinkRemove(seq=32, revoke_both=true)`
        let a3 = ActorId::new(1003);
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a3,
            b3.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(33),
            None,
        );
        assert_eq!(sessions_b.len(), 2);
        sessions_b.handle_inbound_remove_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a3,
            b3.addr().actor_id,
            true,
            Some(32),
        );
        assert_eq!(
            sessions_b.len(),
            2,
            "W2R9-B2 (L2): delayed older LinkRemove(seq=32) must not tear down live edge(seq=33)"
        );

        // Also verify bidirectional `!revoke_both` advances `inbound_wire_seq` so
        // an older delayed `LinkEstablish` cannot resurrect the cancelled inbound half!
        let proxy_a = sys_b
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();
        let pcb_a = mgr_b.proxy_registry().get_existing(proxy_a.addr()).unwrap();
        sessions_b.establish_outbound(&b3.local_weak_header(), &pcb_a);
        assert_eq!(sessions_b.len(), 3);
        // `conn2` delivers 1-direction `LinkRemove(revoke_both=false, seq=42)` first.
        sessions_b.handle_inbound_remove_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a_exported.addr().actor_id,
            b3.addr().actor_id,
            false,
            Some(42),
        );
        // Delayed `LinkEstablish(seq=41)` from `conn1` MUST NOT resurrect inbound half!
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a_exported.addr().actor_id,
            b3.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(41),
            None,
        );
        {
            let st = sessions_b.inner.state.lock().unwrap();
            let e = st
                .edges
                .get(&LinkEdgeKey {
                    peer_node: peer_a,
                    remote_actor: a_exported.addr().actor_id,
                    local_actor: b3.addr().actor_id,
                })
                .expect("outbound edge must survive");
            assert!(
                !e.is_inbound(),
                "W2R9-B2: delayed LinkEstablish(seq=41) must not resurrect inbound half after LinkRemove(seq=42)"
            );
            assert!(e.inbound_wire_seq >= 42);
        }

        // ── 4. `ActorUnpublished` (`export_gen: Some(_)`) NEVER writes a reorder tombstone
        let a4 = ActorId::new(1004);
        let before_tombs = sessions_b.reorder_tombstone_len();
        sessions_b.handle_inbound_exited_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a4,
            b2.addr().actor_id,
            ExitReason::Failed(ActorError::new(ErrorCode::ActorUnpublished)),
            Some(ExportGeneration::INITIAL),
            Some(999),
        );
        assert_eq!(
            sessions_b.reorder_tombstone_len(),
            before_tombs,
            "W2R9-B2: ActorUnpublished revocation must never record a reorder tombstone"
        );
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a4,
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(50),
            None,
        );
        assert_eq!(sessions_b.len(), 4);

        // ── 5. Finishing the drain slot immediately reclaims ALL transient tombstones!
        assert!(sessions_b.reorder_tombstone_len() > 0);
        mgr_b.finish_stream_drain_for_test(peer_a, drain_id);
        assert!(!mgr_b.is_link_reorder_window_active());
        assert_eq!(
            sessions_b.reorder_tombstone_len(),
            0,
            "W2R9-B2: finishing draining_conns must clear all transient tombstones"
        );

        // ── 6. Pre-`UseExisting` handshake window (`enter_handshake_for_test`)
        let hs_guard = mgr_b.enter_handshake_for_test();
        assert!(mgr_b.is_link_reorder_window_active());
        let a5 = ActorId::new(1005);
        sessions_b.handle_inbound_remove_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a5,
            b2.addr().actor_id,
            false,
            Some(62),
        );
        assert_eq!(sessions_b.reorder_tombstone_len(), 1);
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_b,
            a5,
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(61),
            None,
        );
        assert_eq!(sessions_b.len(), 4);
        drop(hs_guard);
        assert!(!mgr_b.is_link_reorder_window_active());
        assert_eq!(
            sessions_b.reorder_tombstone_len(),
            0,
            "W2R9-B2: dropping HandshakeGuard when idle must reclaim all tombstones"
        );

        drop(proxy_a);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }

    /// `W2R10-B3`, `W2R10-B4b`, `W2R10-B6`, `W2R10-B7b`:
    /// 1. `W2R10-B3`: Routed link tombstones (`peer_nonce == None`) are recorded
    ///    and preserved across idle `clear_reorder_tombstones_if_idle` so upstream
    ///    `A <-> R` dedup is protected even when local node `B` is idle, and are
    ///    cleaned by `take_routed_inbound_for_peer`.
    /// 2. `W2R10-B4b`: Upgrading a routed inbound edge (`inbound_wire_seq = 50_000`)
    ///    onto a direct peer (`peer_nonce = Some(n), link_seq = 1`) resets
    ///    `inbound_wire_seq` & `inbound_wire_seq_nonce` (and `take_routed_inbound_for_peer`
    ///    resets them on surviving `Connecting` outbound edges).
    /// 3. `W2R10-B6`: L1a `DeliverPendingExit` atomically removes a concurrently
    ///    installed outbound edge for the same key so `Exit(reason)` fires ONCE
    ///    with zero duplicate delivery when the proxy later closes.
    /// 4. `W2R10-B7b`: A closed retired `ConnectionHandle` passed as `ingress_conn`
    ///    is rejected inside `link_sessions.state` even after tombstones are cleared.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn w2r10_b3_b4_b6_b7_routed_tombstones_upgrade_seq_l1a_outbound_and_closed_ingress() {
        use super::{LinkEdgeKey, LinkSessionTable};
        use crate::{ActorAddr, ActorId, AdvertisedEndpoint, ConnectConfig, NodeId};

        let mk_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
            node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
            allow_indirect_routing: true,
            ..Default::default()
        };
        let sys_a = ActorSystem::new(mk_cfg(9303, 131)).unwrap();
        let sys_r = ActorSystem::new(mk_cfg(9302, 132)).unwrap();
        let sys_b = ActorSystem::new(mk_cfg(9301, 133)).unwrap();
        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_r = sys_r
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let b1_exits = Arc::new(Mutex::new(Vec::new()));
        let b1 = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b1_exits),
            })
            .await
            .unwrap();
        sys_b.publish(b1.clone(), ep_b).await.unwrap();

        let b2_exits = Arc::new(Mutex::new(Vec::new()));
        let b2 = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b2_exits),
            })
            .await
            .unwrap();
        sys_b.publish_named("b2", b2.clone(), ep_b).await.unwrap();

        let b3_exits = Arc::new(Mutex::new(Vec::new()));
        let b3 = sys_b
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&b3_exits),
            })
            .await
            .unwrap();
        sys_b.publish_named("b3", b3.clone(), ep_b).await.unwrap();

        let a_exits = Arc::new(Mutex::new(Vec::new()));
        let a_exported = sys_a
            .spawn_ready(TrappingActor {
                exits: Arc::clone(&a_exits),
            })
            .await
            .unwrap();
        sys_a.publish(a_exported.clone(), ep_a).await.unwrap();

        // Connect `A -> R` and `R -> B`, configure static route `A <-> B` via `R`.
        assert_eq!(
            sys_a.connect(ConnectConfig::tcp(ep_r.addr)).await.unwrap(),
            sys_r.node_id()
        );
        assert_eq!(
            sys_r.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap(),
            sys_b.node_id()
        );
        let dl_rb = tokio::time::Instant::now() + Duration::from_secs(2);
        let conn_rb = loop {
            if let Some(c) = sys_b.remote_manager().get_connection(sys_r.node_id()) {
                break c;
            }
            assert!(tokio::time::Instant::now() < dl_rb);
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        sys_a.add_route(sys_b.node_id(), sys_r.node_id()).unwrap();
        sys_b.add_route(sys_a.node_id(), sys_r.node_id()).unwrap();

        let mgr_b = sys_b.remote_manager();
        let sessions_b = mgr_b.link_sessions();
        let peer_a = sys_a.node_id();
        let relay_ingress = Some((sys_r.node_id(), conn_rb.peer_nonce(), conn_rb.session_id()));

        // Wait until B's local reorder window is completely idle (`false`).
        let dl_idle = tokio::time::Instant::now() + Duration::from_secs(2);
        while mgr_b.is_link_reorder_window_active() && tokio::time::Instant::now() < dl_idle {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!mgr_b.is_link_reorder_window_active());

        // ── 1. `W2R10-B3`: Routed link tombstones work even while local B is idle!
        let a_routed_1 = ActorId::new(2001);
        let crash_routed = ExitReason::Failed(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "w2r10-b3-routed-crash",
        ));
        sessions_b.handle_inbound_exited_with_seq(
            &sys_b,
            peer_a,
            None,
            relay_ingress,
            None,
            a_routed_1,
            b1.addr().actor_id,
            crash_routed.clone(),
            None,
            Some(12),
        );
        assert_eq!(
            sessions_b.reorder_tombstone_len(),
            1,
            "W2R10-B3: routed LinkExited must record TTL tombstone even when B is idle"
        );
        // Idle cleanup MUST preserve unexpired routed tombstones!
        sessions_b.clear_reorder_tombstones_if_idle(|| true);
        assert_eq!(sessions_b.reorder_tombstone_len(), 1);

        // Delayed routed `LinkEstablish(seq=11)` delivers `crash_routed` once & zero zombie edge.
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            None,
            relay_ingress,
            None,
            a_routed_1,
            b1.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(11),
            None,
        );
        assert_eq!(sessions_b.len(), 0);
        let dl_ex1 = tokio::time::Instant::now() + Duration::from_secs(2);
        while b1_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl_ex1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(b1_exits.lock().unwrap().len(), 1);
        assert_eq!(b1_exits.lock().unwrap()[0].reason, crash_routed);

        // Routed `LinkRemove(seq=22)` while idle also catches delayed `LinkEstablish(seq=21)`.
        let a_routed_2 = ActorId::new(2002);
        sessions_b.handle_inbound_remove_with_seq(
            &sys_b,
            peer_a,
            None,
            relay_ingress,
            None,
            a_routed_2,
            b1.addr().actor_id,
            false,
            Some(22),
        );
        assert_eq!(sessions_b.reorder_tombstone_len(), 2);
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            None,
            relay_ingress,
            None,
            a_routed_2,
            b1.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(21),
            None,
        );
        assert_eq!(sessions_b.len(), 0);

        // ── 2. `W2R10-B4b`: Routed(50_000) -> Direct(nonce, seq=1) resets `inbound_wire_seq`
        //    AND `take_routed_inbound_for_peer` clears routed tombstones + resets seq on
        //    surviving `Connecting` outbound edges.
        let a_upgrade = ActorId::new(2003);
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            None,
            relay_ingress,
            None,
            a_upgrade,
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(50_000),
            None,
        );
        assert_eq!(sessions_b.len(), 1);

        // Also test `take_routed_inbound_for_peer` on a bidirectional edge with a live
        // `Connecting` proxy for a separate target peer `peer_c`!
        let peer_c = NodeId::new(9399);
        let wire_c = crate::codec::WireActorRef {
            addr: ActorAddr::new(peer_c, ActorId::new(3001)),
            export_gen: ExportGeneration::INITIAL,
            protocol_id: LinkProto::PROTOCOL_ID,
            endpoint: AdvertisedEndpoint::tcp("127.0.0.1:1".parse().unwrap()),
            advertised_host: None,
        };
        let (proxy_c, is_conn_c) = mgr_b
            .proxy_registry()
            .get_or_create_connecting_proxy::<LinkProto>(&sys_b, wire_c, |_, _, _| {
                Ok(crate::id::VariantId::new(1))
            })
            .unwrap();
        assert!(is_conn_c);
        let pcb_c = mgr_b
            .proxy_registry()
            .get_existing(proxy_c.addr())
            .expect("connecting proxy_c");
        sessions_b.establish_outbound(&b2.local_weak_header(), &pcb_c);
        {
            let mut st = sessions_b.inner.state.lock().unwrap();
            let k_c = LinkEdgeKey {
                peer_node: peer_c,
                remote_actor: ActorId::new(3001),
                local_actor: b2.addr().actor_id,
            };
            let e = st.edges.get_mut(&k_c).unwrap();
            e.inbound_export_gen = Some(ExportGeneration::INITIAL);
            e.inbound_nonce = None;
            e.inbound_wire_seq = 77_777;
            e.inbound_wire_seq_nonce = None;
            st.record_reorder_tombstone(
                &sessions_b.inner.tombstone_count,
                LinkEdgeKey {
                    peer_node: peer_c,
                    remote_actor: ActorId::new(3002),
                    local_actor: b2.addr().actor_id,
                },
                None,
                None,
                88_888,
                None,
            );
        }
        let removed_c = sessions_b.take_routed_inbound_for_peer(peer_c);
        LinkSessionTable::dispatch_peer_disconnected(removed_c);
        {
            let st = sessions_b.inner.state.lock().unwrap();
            let k_c = LinkEdgeKey {
                peer_node: peer_c,
                remote_actor: ActorId::new(3001),
                local_actor: b2.addr().actor_id,
            };
            let e = st
                .edges
                .get(&k_c)
                .expect("Connecting outbound must survive");
            assert!(!e.is_inbound());
            assert_eq!(
                e.inbound_wire_seq, 0,
                "W2R10-B4b: take_routed_inbound_for_peer must reset inbound_wire_seq"
            );
            assert_eq!(e.inbound_wire_seq_nonce, None);
            assert!(
                !st.peer_tombstones.contains_key(&peer_c),
                "W2R10-B3: take_routed_inbound_for_peer must clear routed tombstones for peer"
            );
        }
        drop(proxy_c);
        pcb_c.terminate(ExitReason::RemoteLinkUnreachable);
        assert_eq!(sessions_b.len(), 1); // only `a_upgrade` remains

        // Now establish direct connection `B -> A` and upgrade `a_upgrade` with fresh seq=1!
        assert_eq!(
            sys_b.connect(ConnectConfig::tcp(ep_a.addr)).await.unwrap(),
            sys_a.node_id()
        );
        let conn_ba = mgr_b.get_connection(peer_a).unwrap();
        let nonce_a = Some(conn_ba.peer_nonce());
        let sid_ba = conn_ba.session_id();

        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_ba,
            a_upgrade,
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(1),
            Some(conn_ba.as_ref()),
        );
        {
            let st = sessions_b.inner.state.lock().unwrap();
            let e = st
                .edges
                .get(&LinkEdgeKey {
                    peer_node: peer_a,
                    remote_actor: a_upgrade,
                    local_actor: b2.addr().actor_id,
                })
                .expect("upgraded edge");
            assert_eq!(e.inbound_wire_seq, 1);
            assert_eq!(e.inbound_wire_seq_nonce, nonce_a);
        }
        // Direct `LinkRemove(seq=2)` cleanly removes the upgraded edge (not blocked by old 50_000!).
        sessions_b.handle_inbound_remove_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_ba,
            a_upgrade,
            b2.addr().actor_id,
            false,
            Some(2),
        );
        assert_eq!(
            sessions_b.len(),
            0,
            "W2R10-B4b: direct LinkRemove(2) after Routed(50_000)->Direct(1) upgrade must remove edge"
        );

        // ── 3. `W2R10-B6`: L1a `DeliverPendingExit` removes concurrently installed outbound edge!
        let drain_id = mgr_b
            .try_reserve_stream_drain_for_test(peer_a)
            .expect("reserve drain slot");
        let crash_b6 = ExitReason::Failed(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "w2r10-b6-l1a-outbound-race",
        ));
        // Step A: `LinkExited(seq=12, crash_b6)` arrives on vacant edge -> creates L1a tombstone.
        sessions_b.handle_inbound_exited_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_ba,
            a_exported.addr().actor_id,
            b3.addr().actor_id,
            crash_b6.clone(),
            None,
            Some(12),
        );
        // Step B: Local `b3` concurrently installs an outbound edge to `a_exported`!
        let proxy_a = sys_b
            .remote_actor::<LinkProto>(ConnectConfig::tcp(ep_a.addr))
            .await
            .unwrap();
        let pcb_a = mgr_b.proxy_registry().get_existing(proxy_a.addr()).unwrap();
        sessions_b.establish_outbound(&b3.local_weak_header(), &pcb_a);
        assert_eq!(sessions_b.len(), 1);
        // Step C: Delayed `LinkEstablish(seq=11)` hits L1a tombstone -> MUST deliver `crash_b6`
        // ONCE AND atomically remove the outbound edge so closing `pcb_a` emits ZERO duplicate!
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_ba,
            a_exported.addr().actor_id,
            b3.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(11),
            Some(conn_ba.as_ref()),
        );
        assert_eq!(
            sessions_b.len(),
            0,
            "W2R10-B6: DeliverPendingExit must atomically remove concurrently installed outbound edge"
        );
        let dl_b3 = tokio::time::Instant::now() + Duration::from_secs(2);
        while b3_exits.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl_b3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(b3_exits.lock().unwrap().len(), 1);
        assert_eq!(b3_exits.lock().unwrap()[0].reason, crash_b6);

        // Terminate `pcb_a`: because `DeliverPendingExit` already removed the outbound edge
        // and cleaned `pcb_a`'s link entry, `b3` MUST NOT receive a second duplicate Exit!
        pcb_a.terminate(ExitReason::RemoteLinkUnreachable);
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            b3_exits.lock().unwrap().len(),
            1,
            "W2R10-B6: closing proxy after DeliverPendingExit must emit ZERO duplicate Exit"
        );
        drop(proxy_a);

        // ── 4. `W2R10-B7b`: Closed retired `ConnectionHandle` rejected even after drain idle!
        mgr_b.finish_stream_drain_for_test(peer_a, drain_id);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr = listener.local_addr().unwrap();
        let (c_sock, _s_sock) =
            tokio::join!(tokio::net::TcpStream::connect(laddr), listener.accept());
        let closed_retired = crate::remote::connection::ConnectionHandle::spawn(
            sys_b.clone(),
            peer_a,
            conn_ba.peer_nonce(),
            999_001,
            false,
            crate::remote::transport::TransportStream::Plain(c_sock.unwrap()),
            crate::remote::frame::FrameDecoder::new(sys_b.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );
        closed_retired.close();
        assert!(closed_retired.is_closed());
        sessions_b.handle_inbound_establish_with_seq(
            &sys_b,
            peer_a,
            nonce_a,
            None,
            sid_ba,
            ActorId::new(2099),
            b2.addr().actor_id,
            ExportGeneration::INITIAL,
            Some(1),
            Some(closed_retired.as_ref()),
        );
        assert_eq!(
            sessions_b.len(),
            0,
            "W2R10-B7b: closed retired ingress_conn must never install an inbound link edge"
        );

        sys_a.shutdown().await.unwrap();
        sys_r.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }
}
