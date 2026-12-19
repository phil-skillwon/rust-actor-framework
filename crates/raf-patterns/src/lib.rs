#![forbid(unsafe_code)]
//! Zero-invasive worker pool routers and backpressured pull-based work distribution
//! patterns for `rust-actor-framework` (`raf`).
//!
//! # Provided Patterns
//!
//! - [`RoundRobinPool<P>`]: Lock-free atomic cursor round-robin routing over `ActorRef<P>`.
//! - [`RandomPool<P>`]: Lock-free SplitMix64 pseudo-random routing over `ActorRef<P>`.
//! - [`ConsistentHashPool<P>`]: Deterministic virtual-node consistent hash ring routing
//!   sticky keys across dynamic worker sets with minimal remapping.
//! - [`ScatterGatherPool<P>`]: Concurrent fan-out/gather wrapper around RAF's zero-`oneshot`
//!   `fan_out_request` (`select_all` and `select_any`).
//! - [`WorkPullingCoordinator<Job, Res>`]: Akka / Tellus-inspired pull-based worker pool
//!   coordinator with bounded job queue backpressure, dynamic worker registration/removal,
//!   and automatic `Down` monitoring & dead-worker eviction.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raf::prelude::*;

// ── Deterministic FNV-1a + SplitMix64 Hasher ────────────────────────────────

const FNV_OFFSET_BASIS_64: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME_64: u64 = 0x0000_0100_0000_01b3;

/// Default number of virtual tokens placed on [`ConsistentHashPool`] per member.
pub const DEFAULT_VIRTUAL_NODES: usize = 64;

struct DeterministicHasher {
    state: u64,
    len: u64,
}

impl DeterministicHasher {
    #[inline]
    const fn new() -> Self {
        Self {
            state: FNV_OFFSET_BASIS_64,
            len: 0,
        }
    }
}

impl Hasher for DeterministicHasher {
    #[inline]
    fn finish(&self) -> u64 {
        raf::const_mix64(self.state, self.len)
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.state ^= u64::from(b);
            self.state = self.state.wrapping_mul(FNV_PRIME_64);
        }
        self.len = self.len.wrapping_add(bytes.len() as u64);
    }
}

#[inline]
fn hash_key_deterministic<K: Hash + ?Sized>(key: &K) -> u64 {
    let mut hasher = DeterministicHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

#[inline]
fn vnode_token(addr: ActorAddr, replica: usize) -> u64 {
    let mixed_addr = raf::const_mix64(addr.node_id.as_u64(), addr.actor_id.as_u64());
    raf::const_mix64(mixed_addr, (replica as u64).wrapping_add(1))
}

// ── 1. RoundRobinPool<P> ────────────────────────────────────────────────────

/// Lock-free round-robin router pool over a dynamic set of [`ActorRef<P>`] workers.
pub struct RoundRobinPool<P: Protocol> {
    members: Vec<ActorRef<P>>,
    cursor: AtomicUsize,
}

impl<P: Protocol> RoundRobinPool<P> {
    /// Creates a new round-robin pool deduplicating any repeated [`ActorAddr`]s
    /// while preserving input order.
    pub fn new(members: impl IntoIterator<Item = ActorRef<P>>) -> Self {
        let mut pool = Self::empty();
        for member in members {
            pool.add(member);
        }
        pool
    }

    /// Creates an empty round-robin pool.
    #[inline]
    pub const fn empty() -> Self {
        Self {
            members: Vec::new(),
            cursor: AtomicUsize::new(0),
        }
    }

    /// Returns the number of workers currently in the pool.
    #[inline]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Returns `true` if the pool has no workers.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Returns a read-only slice of current pool members.
    #[inline]
    pub fn members(&self) -> &[ActorRef<P>] {
        &self.members
    }

    /// Adds `actor` to the pool if its [`ActorAddr`] is not already present.
    ///
    /// Returns `true` if added, or `false` if already present.
    pub fn add(&mut self, actor: ActorRef<P>) -> bool {
        let addr = actor.addr();
        if self.members.iter().any(|m| m.addr() == addr) {
            return false;
        }
        self.members.push(actor);
        true
    }

    /// Removes the worker with `addr`, preserving relative member order.
    ///
    /// Returns `true` if a matching worker was removed.
    pub fn remove(&mut self, addr: ActorAddr) -> bool {
        if let Some(pos) = self.members.iter().position(|m| m.addr() == addr) {
            self.members.remove(pos);
            true
        } else {
            false
        }
    }

    /// Selects the next target [`ActorRef<P>`] in cyclic round-robin order,
    /// or `None` if the pool is empty.
    #[inline]
    pub fn next_target(&self) -> Option<&ActorRef<P>> {
        let len = self.members.len();
        if len == 0 {
            return None;
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % len;
        self.members.get(idx)
    }

    /// Sends an anonymous one-way message to the next worker in round-robin order.
    #[inline]
    pub fn send<M: OneWayMessage<P>>(&self, msg: M) -> Result<(), SendError> {
        let Some(target) = self.next_target() else {
            return Err(SendError::ActorStopped);
        };
        anon_mail(msg).send(target)
    }

    /// Sends an actor-attributed one-way message from `ctx` to the next worker.
    #[inline]
    pub fn send_from<A: Actor, M: OneWayMessage<P>>(
        &self,
        ctx: &Context<A>,
        msg: M,
    ) -> Result<(), SendError> {
        let Some(target) = self.next_target() else {
            return Err(SendError::ActorStopped);
        };
        ctx.mail(msg).send(target)
    }

    /// Sends a client-attributed one-way message via `client` to the next worker.
    #[inline]
    pub fn send_with_client<M: OneWayMessage<P>>(
        &self,
        client: &AsyncClient,
        msg: M,
    ) -> Result<(), SendError> {
        let Some(target) = self.next_target() else {
            return Err(SendError::ActorStopped);
        };
        client.mail(msg).send(target)
    }

    /// Asynchronously sends a one-way message awaiting bounded mailbox capacity.
    pub async fn send_async_with_client<M: OneWayMessage<P>>(
        &self,
        client: &AsyncClient,
        msg: M,
    ) -> Result<(), SendError> {
        let Some(target) = self.next_target() else {
            return Err(SendError::ActorStopped);
        };
        client.mail(msg).send_async(target).await
    }

    /// Dispatches a typed request from `ctx` to the next worker.
    pub async fn request_from<A: Actor, Req: RequestMessage<P>>(
        &self,
        ctx: &Context<A>,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        let Some(target) = self.next_target() else {
            return Err(RequestError::ReceiverDown);
        };
        ctx.mail(req).request(target, timeout).await
    }

    /// Dispatches a typed request via `client` to the next worker.
    pub async fn request_with_client<Req: RequestMessage<P>>(
        &self,
        client: &AsyncClient,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        let Some(target) = self.next_target() else {
            return Err(RequestError::ReceiverDown);
        };
        client.mail(req).request(target, timeout).await
    }
}

impl<P: Protocol> Clone for RoundRobinPool<P> {
    fn clone(&self) -> Self {
        Self {
            members: self.members.clone(),
            cursor: AtomicUsize::new(self.cursor.load(Ordering::Relaxed)),
        }
    }
}

impl<P: Protocol> Default for RoundRobinPool<P> {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl<P: Protocol> fmt::Debug for RoundRobinPool<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RoundRobinPool")
            .field("len", &self.members.len())
            .field("cursor", &self.cursor.load(Ordering::Relaxed))
            .finish()
    }
}

// ── 2. RandomPool<P> ────────────────────────────────────────────────────────

/// Lock-free SplitMix64 pseudo-random router pool over [`ActorRef<P>`] workers.
pub struct RandomPool<P: Protocol> {
    members: Vec<ActorRef<P>>,
    state: AtomicU64,
}

impl<P: Protocol> RandomPool<P> {
    /// Creates a new random pool seeded from OS cryptographic randomness.
    pub fn new(members: impl IntoIterator<Item = ActorRef<P>>) -> Self {
        Self::with_seed(members, NodeId::random().as_u64())
    }

    /// Creates a new random pool with an explicit deterministic 64-bit `seed`.
    pub fn with_seed(members: impl IntoIterator<Item = ActorRef<P>>, seed: u64) -> Self {
        let non_zero = if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        };
        let mut pool = Self {
            members: Vec::new(),
            state: AtomicU64::new(non_zero),
        };
        for member in members {
            pool.add(member);
        }
        pool
    }

    /// Creates an empty random pool seeded from OS randomness.
    pub fn empty() -> Self {
        Self::with_seed(std::iter::empty(), NodeId::random().as_u64())
    }

    /// Returns the number of workers currently in the pool.
    #[inline]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Returns `true` if the pool has no workers.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Returns a read-only slice of current pool members.
    #[inline]
    pub fn members(&self) -> &[ActorRef<P>] {
        &self.members
    }

    /// Adds `actor` if its [`ActorAddr`] is not already present.
    pub fn add(&mut self, actor: ActorRef<P>) -> bool {
        let addr = actor.addr();
        if self.members.iter().any(|m| m.addr() == addr) {
            return false;
        }
        self.members.push(actor);
        true
    }

    /// Removes the worker matching `addr` (`O(1)` swap-remove).
    pub fn remove(&mut self, addr: ActorAddr) -> bool {
        if let Some(pos) = self.members.iter().position(|m| m.addr() == addr) {
            self.members.swap_remove(pos);
            true
        } else {
            false
        }
    }

    #[inline]
    fn next_rand_u64(&self) -> u64 {
        let prev = self
            .state
            .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
        raf::const_mix64(prev, 0xbf58_476d_1ce4_e5b9)
    }

    /// Picks a pseudo-random worker from the pool, or `None` if empty.
    #[inline]
    pub fn pick(&self) -> Option<&ActorRef<P>> {
        let len = self.members.len();
        if len == 0 {
            return None;
        }
        let idx = (self.next_rand_u64() as usize) % len;
        self.members.get(idx)
    }

    /// Sends an anonymous one-way message to a randomly chosen worker.
    #[inline]
    pub fn send<M: OneWayMessage<P>>(&self, msg: M) -> Result<(), SendError> {
        let Some(target) = self.pick() else {
            return Err(SendError::ActorStopped);
        };
        anon_mail(msg).send(target)
    }

    /// Sends a client-attributed one-way message via `client` to a randomly chosen worker.
    #[inline]
    pub fn send_with_client<M: OneWayMessage<P>>(
        &self,
        client: &AsyncClient,
        msg: M,
    ) -> Result<(), SendError> {
        let Some(target) = self.pick() else {
            return Err(SendError::ActorStopped);
        };
        client.mail(msg).send(target)
    }

    /// Dispatches a typed request from `ctx` to a randomly chosen worker.
    pub async fn request_from<A: Actor, Req: RequestMessage<P>>(
        &self,
        ctx: &Context<A>,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        let Some(target) = self.pick() else {
            return Err(RequestError::ReceiverDown);
        };
        ctx.mail(req).request(target, timeout).await
    }

    /// Dispatches a typed request via `client` to a randomly chosen worker.
    pub async fn request_with_client<Req: RequestMessage<P>>(
        &self,
        client: &AsyncClient,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        let Some(target) = self.pick() else {
            return Err(RequestError::ReceiverDown);
        };
        client.mail(req).request(target, timeout).await
    }
}

impl<P: Protocol> Clone for RandomPool<P> {
    fn clone(&self) -> Self {
        Self {
            members: self.members.clone(),
            state: AtomicU64::new(raf::const_mix64(
                self.state.load(Ordering::Relaxed),
                0x94d0_49bb_1331_11eb,
            )),
        }
    }
}

impl<P: Protocol> Default for RandomPool<P> {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl<P: Protocol> fmt::Debug for RandomPool<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RandomPool")
            .field("len", &self.members.len())
            .finish()
    }
}

// ── 3. ConsistentHashPool<P> ────────────────────────────────────────────────

/// Virtual-node consistent hash ring router over [`ActorRef<P>`] workers.
///
/// Uses deterministic FNV-1a + SplitMix64 hashing so identical keys route to
/// identical ring positions independent of process-randomized `RandomState`.
#[derive(Clone)]
pub struct ConsistentHashPool<P: Protocol> {
    virtual_nodes: usize,
    nodes: HashMap<ActorAddr, ActorRef<P>>,
    ring: BTreeMap<u64, ActorAddr>,
}

impl<P: Protocol> ConsistentHashPool<P> {
    /// Creates a consistent hash pool with [`DEFAULT_VIRTUAL_NODES`] (`64`)
    /// virtual ring tokens per worker.
    pub fn new(members: impl IntoIterator<Item = ActorRef<P>>) -> Self {
        Self::with_virtual_nodes(members, DEFAULT_VIRTUAL_NODES)
    }

    /// Creates a consistent hash pool with `virtual_nodes` (`>= 1`) virtual tokens
    /// per worker.
    pub fn with_virtual_nodes(
        members: impl IntoIterator<Item = ActorRef<P>>,
        virtual_nodes: usize,
    ) -> Self {
        let mut pool = Self {
            virtual_nodes: virtual_nodes.max(1),
            nodes: HashMap::new(),
            ring: BTreeMap::new(),
        };
        for member in members {
            pool.add(member);
        }
        pool
    }

    /// Creates an empty consistent hash pool with [`DEFAULT_VIRTUAL_NODES`].
    pub fn empty() -> Self {
        Self::with_virtual_nodes(std::iter::empty(), DEFAULT_VIRTUAL_NODES)
    }

    /// Returns the number of physical workers in the pool.
    #[inline]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Returns `true` if no physical workers are present.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Returns the configured number of virtual tokens per physical worker.
    #[inline]
    pub const fn virtual_nodes_per_member(&self) -> usize {
        self.virtual_nodes
    }

    /// Inserts `actor` onto the consistent hash ring if not already present.
    pub fn add(&mut self, actor: ActorRef<P>) -> bool {
        let addr = actor.addr();
        if self.nodes.contains_key(&addr) {
            return false;
        }
        for replica in 0..self.virtual_nodes {
            let mut token = vnode_token(addr, replica);
            let mut probe = 0u64;
            while self.ring.contains_key(&token) {
                probe = probe.wrapping_add(1);
                token = raf::const_mix64(token, probe);
            }
            self.ring.insert(token, addr);
        }
        self.nodes.insert(addr, actor);
        true
    }

    /// Removes the worker with `addr` and all of its virtual tokens from the ring.
    pub fn remove(&mut self, addr: ActorAddr) -> bool {
        if self.nodes.remove(&addr).is_none() {
            return false;
        }
        let mut removed = 0usize;
        for replica in 0..self.virtual_nodes {
            let token = vnode_token(addr, replica);
            if self.ring.get(&token) == Some(&addr) {
                self.ring.remove(&token);
                removed += 1;
            }
        }
        if removed < self.virtual_nodes {
            // Fallback for rare 64-bit collision-probed tokens (`const_mix64` probe chain).
            self.ring.retain(|_, owner| *owner != addr);
        }
        true
    }

    /// Resolves the worker responsible for an arbitrary hashable `key`.
    pub fn pick<K: Hash + ?Sized>(&self, key: &K) -> Option<&ActorRef<P>> {
        self.pick_by_hash(hash_key_deterministic(key))
    }

    /// Resolves the worker responsible for raw byte slice `key`.
    #[inline]
    pub fn pick_by_bytes(&self, key: &[u8]) -> Option<&ActorRef<P>> {
        self.pick_by_hash(raf::stable_hash64(key))
    }

    /// Resolves the worker clockwise from 64-bit `hash` on the virtual-node ring.
    pub fn pick_by_hash(&self, hash: u64) -> Option<&ActorRef<P>> {
        if self.ring.is_empty() {
            return None;
        }
        let addr = self
            .ring
            .range(hash..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, &addr)| addr)?;
        self.nodes.get(&addr)
    }

    /// Sends an anonymous one-way message routed deterministically by `key`.
    #[inline]
    pub fn send<K: Hash + ?Sized, M: OneWayMessage<P>>(
        &self,
        key: &K,
        msg: M,
    ) -> Result<(), SendError> {
        let Some(target) = self.pick(key) else {
            return Err(SendError::ActorStopped);
        };
        anon_mail(msg).send(target)
    }

    /// Sends a client-attributed one-way message routed deterministically by `key`.
    #[inline]
    pub fn send_with_client<K: Hash + ?Sized, M: OneWayMessage<P>>(
        &self,
        client: &AsyncClient,
        key: &K,
        msg: M,
    ) -> Result<(), SendError> {
        let Some(target) = self.pick(key) else {
            return Err(SendError::ActorStopped);
        };
        client.mail(msg).send(target)
    }

    /// Dispatches a typed request from `ctx` routed deterministically by `key`.
    pub async fn request_from<A: Actor, K: Hash + ?Sized, Req: RequestMessage<P>>(
        &self,
        ctx: &Context<A>,
        key: &K,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        let Some(target) = self.pick(key) else {
            return Err(RequestError::ReceiverDown);
        };
        ctx.mail(req).request(target, timeout).await
    }

    /// Dispatches a typed request via `client` routed deterministically by `key`.
    pub async fn request_with_client<K: Hash + ?Sized, Req: RequestMessage<P>>(
        &self,
        client: &AsyncClient,
        key: &K,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        let Some(target) = self.pick(key) else {
            return Err(RequestError::ReceiverDown);
        };
        client.mail(req).request(target, timeout).await
    }
}

impl<P: Protocol> Default for ConsistentHashPool<P> {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl<P: Protocol> fmt::Debug for ConsistentHashPool<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsistentHashPool")
            .field("members", &self.nodes.len())
            .field("virtual_nodes", &self.virtual_nodes)
            .field("ring_tokens", &self.ring.len())
            .finish()
    }
}

// ── 4. ScatterGatherPool<P> ─────────────────────────────────────────────────

/// Concurrent scatter-gather pool wrapping RAF's zero-`oneshot` `fan_out_request`.
///
/// Supports both `gather_all_*` (`select_all`: order-preserving, fail-fast) and
/// `gather_any_*` (`select_any`: first-`Ok` tail-latency hedging, cancelling
/// slower peers immediately).
#[derive(Clone)]
pub struct ScatterGatherPool<P: Protocol> {
    members: Vec<ActorRef<P>>,
}

impl<P: Protocol> ScatterGatherPool<P> {
    /// Creates a new scatter-gather pool deduplicating repeated [`ActorAddr`]s.
    pub fn new(members: impl IntoIterator<Item = ActorRef<P>>) -> Self {
        let mut pool = Self::empty();
        for member in members {
            pool.add(member);
        }
        pool
    }

    /// Creates an empty scatter-gather pool.
    #[inline]
    pub const fn empty() -> Self {
        Self {
            members: Vec::new(),
        }
    }

    /// Returns the number of target members in the pool.
    #[inline]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Returns `true` if the pool is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Returns a slice of all pool members in gather order.
    #[inline]
    pub fn members(&self) -> &[ActorRef<P>] {
        &self.members
    }

    /// Adds `actor` if its [`ActorAddr`] is not already in the pool.
    pub fn add(&mut self, actor: ActorRef<P>) -> bool {
        let addr = actor.addr();
        if self.members.iter().any(|m| m.addr() == addr) {
            return false;
        }
        self.members.push(actor);
        true
    }

    /// Removes the member matching `addr`, preserving remaining member order.
    pub fn remove(&mut self, addr: ActorAddr) -> bool {
        if let Some(pos) = self.members.iter().position(|m| m.addr() == addr) {
            self.members.remove(pos);
            true
        } else {
            false
        }
    }

    /// Broadcasts a cloneable one-way message to all members, returning the
    /// number of successful immediate enqueues.
    pub fn broadcast_one_way<M: OneWayMessage<P> + Clone>(&self, msg: M) -> usize {
        let Some((last, prefix)) = self.members.split_last() else {
            return 0;
        };
        let mut delivered = 0usize;
        for target in prefix {
            if anon_mail(msg.clone()).send(target).is_ok() {
                delivered += 1;
            }
        }
        if anon_mail(msg).send(last).is_ok() {
            delivered += 1;
        }
        delivered
    }

    /// Scatters `req` from `ctx` to all members and awaits all replies in exact
    /// member order (`fan_out_request(...).select_all()`).
    pub async fn gather_all_from<A: Actor, Req: RequestMessage<P> + Clone>(
        &self,
        ctx: &Context<A>,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Vec<Req::Reply>, RequestError> {
        ctx.mail(req)
            .fan_out_request(&self.members, timeout)
            .select_all()
            .await
    }

    /// Scatters `req` from `ctx` to all members and returns the fastest `Ok`
    /// reply (`fan_out_request(...).select_any()`), cancelling remaining peers.
    pub async fn gather_any_from<A: Actor, Req: RequestMessage<P> + Clone>(
        &self,
        ctx: &Context<A>,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        ctx.mail(req)
            .fan_out_request(&self.members, timeout)
            .select_any()
            .await
    }

    /// Scatters `req` via `client` to all members and awaits all replies in exact
    /// member order (`fan_out_request(...).select_all()`).
    pub async fn gather_all_with_client<Req: RequestMessage<P> + Clone>(
        &self,
        client: &AsyncClient,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Vec<Req::Reply>, RequestError> {
        client
            .mail(req)
            .fan_out_request(&self.members, timeout)
            .select_all()
            .await
    }

    /// Scatters `req` via `client` to all members and resolves on the first `Ok`
    /// reply (`fan_out_request(...).select_any()`), cancelling remaining peers.
    pub async fn gather_any_with_client<Req: RequestMessage<P> + Clone>(
        &self,
        client: &AsyncClient,
        req: Req,
        timeout: impl Into<Timeout>,
    ) -> Result<Req::Reply, RequestError> {
        client
            .mail(req)
            .fan_out_request(&self.members, timeout)
            .select_any()
            .await
    }
}

impl<P: Protocol> Default for ScatterGatherPool<P> {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl<P: Protocol> fmt::Debug for ScatterGatherPool<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScatterGatherPool")
            .field("len", &self.members.len())
            .finish()
    }
}

// ── 5. WorkPullingCoordinator<Job, Res> ─────────────────────────────────────

/// Configuration for [`WorkPullingCoordinator`].
#[derive(Clone, Copy, Debug)]
pub struct WorkPullingConfig {
    /// Maximum number of unassigned jobs buffered inside the coordinator before
    /// rejecting new submissions with [`ErrorCode::MailboxFull`] backpressure.
    pub max_queued_jobs: usize,
    /// Optional bounded mailbox capacity override for the coordinator actor itself.
    ///
    /// Defaults to `None` so pending job backpressure is governed accurately by
    /// [`Self::max_queued_jobs`] without starving internal lease completion or
    /// timeout-requeue control messages. Even when explicitly set to `Some(cap)`,
    /// internal lease completion and requeue operations fall back to a lossless
    /// sideband channel so in-flight leases can never leak.
    pub mailbox_capacity: Option<usize>,
}

impl Default for WorkPullingConfig {
    #[inline]
    fn default() -> Self {
        Self {
            max_queued_jobs: 256,
            mailbox_capacity: None,
        }
    }
}

impl WorkPullingConfig {
    /// Creates a configuration with `max_queued_jobs` pending queue capacity.
    #[inline]
    pub const fn new(max_queued_jobs: usize) -> Self {
        Self {
            max_queued_jobs,
            mailbox_capacity: None,
        }
    }

    /// Sets the coordinator actor's mailbox capacity override.
    #[inline]
    pub const fn with_mailbox_capacity(mut self, capacity: Option<usize>) -> Self {
        self.mailbox_capacity = capacity;
        self
    }
}

/// Monotonic lease identifier for a job pulled from [`WorkPullingCoordinator`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct JobId(pub u64);

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "job-{}", self.0)
    }
}

/// Leased work item returned to an idle worker by [`WorkPullingCoordinator::pull`].
#[derive(Debug)]
pub struct PulledJob<Job> {
    /// Unique lease identifier passed back to [`WorkPullingCoordinator::complete_job`]
    /// or [`WorkPullingCoordinator::fail_job`].
    pub job_id: JobId,
    /// Typed job payload.
    pub job: Job,
}

/// Point-in-time diagnostic counters for a [`WorkPullingCoordinator`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct WorkPullingStats {
    /// Number of currently registered live workers.
    pub registered_workers: usize,
    /// Number of idle workers currently parked waiting for work.
    pub idle_workers: usize,
    /// Number of unassigned jobs queued inside the coordinator.
    pub queued_jobs: usize,
    /// Number of jobs currently leased to active workers.
    pub in_flight_jobs: usize,
    /// Cumulative number of jobs completed with a reply.
    pub completed_jobs: u64,
    /// Cumulative number of workers automatically evicted due to `Down`.
    pub evicted_dead_workers: u64,
}

const PULL_WAITING: u8 = 0;
const PULL_ASSIGNED: u8 = 1;
const PULL_CANCELLED: u8 = 2;

/// Zero-heap-allocation `Send + Sync` inline wrapper enabling `!Sync` `Job` and
/// `Res` payloads (e.g., `Cell<T>`) to traverse static `Protocol: Send + Sync`
/// messages safely without `Box<dyn Any>` boxing or runtime `TypeId` downcasting.
struct InlineSyncSlot<T>(Mutex<Option<T>>);

impl<T: Send> InlineSyncSlot<T> {
    #[inline]
    const fn new(val: T) -> Self {
        Self(Mutex::new(Some(val)))
    }

    #[inline]
    fn take_owned(&mut self) -> Option<T> {
        match self.0.get_mut() {
            Ok(opt) => opt.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        }
    }
}

impl<T> fmt::Debug for InlineSyncSlot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InlineSyncSlot(..)")
    }
}

type MonitorInstallerFn<Job, Res> =
    Box<dyn FnOnce(&Context<CoordinatorActor<Job, Res>>) -> MonitorId + Send>;

struct MonitorInstaller<Job: Send + 'static, Res: Send + 'static>(
    Mutex<Option<MonitorInstallerFn<Job, Res>>>,
);

impl<Job: Send + 'static, Res: Send + 'static> fmt::Debug for MonitorInstaller<Job, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MonitorInstaller(..)")
    }
}

impl<Job: Send + 'static, Res: Send + 'static> MonitorInstaller<Job, Res> {
    #[inline]
    fn new(f: MonitorInstallerFn<Job, Res>) -> Self {
        Self(Mutex::new(Some(f)))
    }

    #[inline]
    fn take(&self) -> Option<MonitorInstallerFn<Job, Res>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).take()
    }
}

enum SidebandOp<Job, Res> {
    RequeueUnclaimed {
        job_id: JobId,
        job: Job,
    },
    Complete {
        job_id: JobId,
        outcome: Result<Res, ActorError>,
    },
    Shutdown,
}

/// Lossless control sideband active when a caller explicitly configures a bounded
/// `mailbox_capacity: Some(cap)` on [`WorkPullingConfig`]. Prevents `SubmitJob`
/// floods from ever dropping internal lease completions or unclaimed-pull requeues.
struct CoordinatorSideband<Job, Res> {
    has_pending: AtomicBool,
    closed: AtomicBool,
    queue: Mutex<VecDeque<SidebandOp<Job, Res>>>,
}

impl<Job: Send + 'static, Res: Send + 'static> CoordinatorSideband<Job, Res> {
    fn new() -> Self {
        Self {
            has_pending: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            queue: Mutex::new(VecDeque::new()),
        }
    }

    fn push_and_wake(
        &self,
        coordinator: &ActorRef<CoordinatorProto<Job, Res>>,
        op: SidebandOp<Job, Res>,
    ) -> Result<(), SendError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(SendError::ActorStopped);
        }
        {
            let mut guard = self.queue.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                return Err(SendError::ActorStopped);
            }
            guard.push_back(op);
            self.has_pending.store(true, Ordering::SeqCst);
        }
        // `G17-BUG-17`: Full barrier between storing `has_pending = true` and
        // probing the coordinator's mailbox full/empty state so a concurrent
        // consumer draining the last normal message cannot miss `has_pending`
        // while `WakeSidebandMsg` observes `MailboxFull` on weakly ordered CPUs.
        std::sync::atomic::fence(Ordering::SeqCst);
        match anon_mail(WakeSidebandMsg).urgent().send(coordinator) {
            Ok(()) | Err(SendError::MailboxFull) => Ok(()),
            Err(err) => Err(err),
        }
    }
}

struct RegisterWorkerReq<Job: Send + 'static, Res: Send + 'static> {
    worker_addr: ActorAddr,
    installer: Arc<MonitorInstaller<Job, Res>>,
}

#[derive(Debug)]
struct RemoveWorkerReq {
    worker_addr: ActorAddr,
}

#[derive(Debug)]
struct SubmitJobReq<Job> {
    job: InlineSyncSlot<Job>,
    cancelled: Arc<AtomicBool>,
}

#[derive(Debug)]
struct PullJobReq {
    worker_addr: ActorAddr,
    claim_state: Arc<AtomicU8>,
}

struct AssignedRawJob<Job: Send + 'static, Res: Send + 'static> {
    coordinator: Option<ActorRef<CoordinatorProto<Job, Res>>>,
    sideband: Option<Arc<CoordinatorSideband<Job, Res>>>,
    job_id: JobId,
    job: Option<InlineSyncSlot<Job>>,
}

impl<Job: Send + 'static, Res: Send + 'static> fmt::Debug for AssignedRawJob<Job, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssignedRawJob")
            .field("job_id", &self.job_id)
            .finish()
    }
}

impl<Job: Send + 'static, Res: Send + 'static> Drop for AssignedRawJob<Job, Res> {
    fn drop(&mut self) {
        if let (Some(coordinator), Some(mut job_slot)) = (self.coordinator.take(), self.job.take())
            && let Some(job) = job_slot.take_owned()
        {
            if let Some(ref sb) = self.sideband {
                let _ = sb.push_and_wake(
                    &coordinator,
                    SidebandOp::RequeueUnclaimed {
                        job_id: self.job_id,
                        job,
                    },
                );
            } else {
                let _ = anon_mail(RequeueUnclaimedJobMsg {
                    job_id: self.job_id,
                    job: InlineSyncSlot::new(job),
                })
                .urgent()
                .send(&coordinator);
            }
        }
    }
}

#[derive(Debug)]
struct RequeueUnclaimedJobMsg<Job> {
    job_id: JobId,
    job: InlineSyncSlot<Job>,
}

#[derive(Debug)]
struct CompleteJobMsg<Res> {
    job_id: JobId,
    outcome: Result<InlineSyncSlot<Res>, ActorError>,
}

#[derive(Clone, Copy, Debug)]
struct WakeSidebandMsg;

#[derive(Debug)]
struct QueryStatsReq;

#[derive(Debug)]
struct ShutdownCoordinatorMsg;

enum CoordinatorProto<Job: Send + 'static, Res: Send + 'static> {
    RegisterWorker(RegisterWorkerReq<Job, Res>),
    RemoveWorker(RemoveWorkerReq),
    SubmitJob(SubmitJobReq<Job>),
    PullJob(PullJobReq),
    RequeueUnclaimedJob(RequeueUnclaimedJobMsg<Job>),
    CompleteJob(CompleteJobMsg<Res>),
    WakeSideband(WakeSidebandMsg),
    QueryStats(QueryStatsReq),
    Shutdown(ShutdownCoordinatorMsg),
}

impl<Job: Send + 'static, Res: Send + 'static> Protocol for CoordinatorProto<Job, Res> {
    const WIRE_NAME: &'static str = "raf.patterns.work_pulling";
    const PROTOCOL_ID: ProtocolId = raf::stable_protocol_id(Self::WIRE_NAME);
    const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
    const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;

    type BlockingMessage = ();

    #[inline]
    fn into_blocking_message(
        _payload: Payload<Self>,
        _reply_route: Option<raf::internal::RawReplyRoute>,
    ) -> Self::BlockingMessage {
    }
}

impl<Job: Send + 'static, Res: Send + 'static> OneWayMessage<CoordinatorProto<Job, Res>>
    for CoordinatorProto<Job, Res>
{
    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        self
    }
}

impl<Job: Send + 'static, Res: Send + 'static> OneWayMessage<CoordinatorProto<Job, Res>>
    for RequeueUnclaimedJobMsg<Job>
{
    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::RequeueUnclaimedJob(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> OneWayMessage<CoordinatorProto<Job, Res>>
    for CompleteJobMsg<Res>
{
    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::CompleteJob(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> OneWayMessage<CoordinatorProto<Job, Res>>
    for WakeSidebandMsg
{
    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::WakeSideband(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> OneWayMessage<CoordinatorProto<Job, Res>>
    for ShutdownCoordinatorMsg
{
    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::Shutdown(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> RequestMessage<CoordinatorProto<Job, Res>>
    for RegisterWorkerReq<Job, Res>
{
    type Reply = Result<(), ActorError>;
    const VARIANT_ID: VariantId =
        raf::stable_variant_id("raf.patterns.work_pulling", "RegisterWorker");

    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::RegisterWorker(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> RequestMessage<CoordinatorProto<Job, Res>>
    for RemoveWorkerReq
{
    type Reply = bool;
    const VARIANT_ID: VariantId =
        raf::stable_variant_id("raf.patterns.work_pulling", "RemoveWorker");

    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::RemoveWorker(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> RequestMessage<CoordinatorProto<Job, Res>>
    for SubmitJobReq<Job>
{
    type Reply = Result<InlineSyncSlot<Res>, ActorError>;
    const VARIANT_ID: VariantId = raf::stable_variant_id("raf.patterns.work_pulling", "SubmitJob");

    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::SubmitJob(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> RequestMessage<CoordinatorProto<Job, Res>>
    for PullJobReq
{
    type Reply = Result<Option<AssignedRawJob<Job, Res>>, ActorError>;
    const VARIANT_ID: VariantId = raf::stable_variant_id("raf.patterns.work_pulling", "PullJob");

    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::PullJob(self)
    }
}

impl<Job: Send + 'static, Res: Send + 'static> RequestMessage<CoordinatorProto<Job, Res>>
    for QueryStatsReq
{
    type Reply = WorkPullingStats;
    const VARIANT_ID: VariantId = raf::stable_variant_id("raf.patterns.work_pulling", "QueryStats");

    #[inline]
    fn into_protocol(self) -> CoordinatorProto<Job, Res> {
        CoordinatorProto::QueryStats(self)
    }
}

type SubmitJobReply<Res> = Result<InlineSyncSlot<Res>, ActorError>;
type PullJobReply<Job, Res> = Result<Option<AssignedRawJob<Job, Res>>, ActorError>;

struct QueuedJobEntry<Job: Send + 'static, Res: Send + 'static> {
    job: Job,
    cancelled: Arc<AtomicBool>,
    client_promise: ResponsePromise<SubmitJobReply<Res>>,
}

struct IdlePullWaiter<Job: Send + 'static, Res: Send + 'static> {
    worker_addr: ActorAddr,
    claim_state: Arc<AtomicU8>,
    worker_promise: Option<ResponsePromise<PullJobReply<Job, Res>>>,
}

struct InFlightLease<Res: Send + 'static> {
    worker_addr: ActorAddr,
    cancelled: Arc<AtomicBool>,
    client_promise: Option<ResponsePromise<SubmitJobReply<Res>>>,
}

struct CoordinatorActor<Job: Send + 'static, Res: Send + 'static> {
    max_queued_jobs: usize,
    sideband: Option<Arc<CoordinatorSideband<Job, Res>>>,
    closing: bool,
    next_job_id: u64,
    workers: HashMap<ActorAddr, MonitorId>,
    monitor_to_worker: HashMap<MonitorId, ActorAddr>,
    queued_jobs: VecDeque<QueuedJobEntry<Job, Res>>,
    idle_waiters: VecDeque<IdlePullWaiter<Job, Res>>,
    in_flight: HashMap<JobId, InFlightLease<Res>>,
    completed_jobs: u64,
    evicted_dead_workers: u64,
}

impl<Job: Send + 'static, Res: Send + 'static> CoordinatorActor<Job, Res> {
    #[inline]
    fn new(cfg: WorkPullingConfig, sideband: Option<Arc<CoordinatorSideband<Job, Res>>>) -> Self {
        Self {
            max_queued_jobs: cfg.max_queued_jobs.max(1),
            sideband,
            closing: false,
            next_job_id: 1,
            workers: HashMap::new(),
            monitor_to_worker: HashMap::new(),
            queued_jobs: VecDeque::new(),
            idle_waiters: VecDeque::new(),
            in_flight: HashMap::new(),
            completed_jobs: 0,
            evicted_dead_workers: 0,
        }
    }

    fn allocate_job_id(&mut self) -> JobId {
        let id = JobId(self.next_job_id);
        self.next_job_id = self.next_job_id.wrapping_add(1);
        id
    }

    fn prune_cancelled_jobs(&mut self) {
        self.queued_jobs
            .retain(|q| !q.cancelled.load(Ordering::Acquire));
    }

    #[inline]
    fn drain_sideband(&mut self, ctx: &mut Context<Self>) {
        let Some(ref sb) = self.sideband else {
            return;
        };
        // `G17-BUG-17`: Symmetric Dekker `SeqCst` fence pairing with
        // `CoordinatorSideband::push_and_wake`'s `fence(SeqCst)` before reading
        // `queued_len` (`C++11/C++20 [atomics.order]` p4.5, Loom-verified).
        // Guarantees that once a message pop decrements `queued_len`, EITHER
        // this fence + load observes `has_pending == true` OR the producer's
        // `WakeSidebandMsg` observes the freed slot (or another queued message
        // remains that will invoke `drain_sideband` again).
        std::sync::atomic::fence(Ordering::SeqCst);
        if !sb.has_pending.load(Ordering::Acquire) {
            return;
        }
        let ops = {
            let mut guard = sb.queue.lock().unwrap_or_else(|p| p.into_inner());
            sb.has_pending.store(false, Ordering::Release);
            std::mem::take(&mut *guard)
        };
        for op in ops {
            match op {
                SidebandOp::RequeueUnclaimed { job_id, job } => {
                    self.apply_requeue_unclaimed(ctx, job_id, job);
                }
                SidebandOp::Complete { job_id, outcome } => {
                    self.apply_complete_job(job_id, outcome.map(InlineSyncSlot::new));
                }
                SidebandOp::Shutdown => {
                    self.handle_shutdown(ctx, ShutdownCoordinatorMsg);
                }
            }
        }
    }

    fn try_assign_to_idle_worker(
        &mut self,
        ctx: &Context<Self>,
        entry: QueuedJobEntry<Job, Res>,
    ) -> Result<(), QueuedJobEntry<Job, Res>> {
        if entry.cancelled.load(Ordering::Acquire) {
            return Ok(());
        }
        let QueuedJobEntry {
            job,
            cancelled,
            client_promise,
        } = entry;
        while let Some(mut waiter) = self.idle_waiters.pop_front() {
            let Some(worker_promise) = waiter.worker_promise.take() else {
                continue;
            };
            if !self.workers.contains_key(&waiter.worker_addr) {
                worker_promise.deliver(Ok(None));
                continue;
            }
            if waiter
                .claim_state
                .compare_exchange(
                    PULL_WAITING,
                    PULL_ASSIGNED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err()
            {
                // Worker's pull timed out or cancelled before assignment; skip without losing job.
                continue;
            }
            let job_id = self.allocate_job_id();
            self.in_flight.insert(
                job_id,
                InFlightLease {
                    worker_addr: waiter.worker_addr,
                    cancelled,
                    client_promise: Some(client_promise),
                },
            );
            worker_promise.deliver(Ok(Some(AssignedRawJob {
                coordinator: Some(ctx.self_ref()),
                sideband: self.sideband.clone(),
                job_id,
                job: Some(InlineSyncSlot::new(job)),
            })));
            return Ok(());
        }
        Err(QueuedJobEntry {
            job,
            cancelled,
            client_promise,
        })
    }

    fn fail_leases_for_worker(&mut self, worker_addr: ActorAddr, reason: &str) {
        self.in_flight.retain(|&jid, lease| {
            if lease.worker_addr == worker_addr {
                if let Some(promise) = lease.client_promise.take() {
                    promise.deliver(Err(ActorError::with_message(
                        ErrorCode::RequestReceiverDown,
                        format!("worker {worker_addr} stopped during {jid}: {reason}"),
                    )));
                }
                false
            } else {
                true
            }
        });
    }

    fn drain_idle_for_worker(&mut self, worker_addr: ActorAddr) {
        self.idle_waiters.retain_mut(|waiter| {
            if waiter.worker_addr == worker_addr {
                if waiter
                    .claim_state
                    .compare_exchange(
                        PULL_WAITING,
                        PULL_ASSIGNED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                    && let Some(promise) = waiter.worker_promise.take()
                {
                    promise.deliver(Ok(None));
                }
                false
            } else {
                true
            }
        });
    }

    fn abort_all_pending(&mut self) {
        while let Some(mut waiter) = self.idle_waiters.pop_front() {
            let _ = waiter.claim_state.compare_exchange(
                PULL_WAITING,
                PULL_ASSIGNED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            if let Some(promise) = waiter.worker_promise.take() {
                promise.deliver(Ok(None));
            }
        }
        while let Some(queued) = self.queued_jobs.pop_front() {
            queued.client_promise.deliver(Err(ActorError::with_message(
                ErrorCode::ActorSystemShutdown,
                "work-pulling coordinator shut down before job assignment",
            )));
        }
        for (_, mut lease) in self.in_flight.drain() {
            if let Some(promise) = lease.client_promise.take() {
                promise.deliver(Err(ActorError::with_message(
                    ErrorCode::ActorSystemShutdown,
                    "work-pulling coordinator shut down while job was in flight",
                )));
            }
        }
    }

    fn handle_register_worker(
        &mut self,
        ctx: &mut Context<Self>,
        msg: RegisterWorkerReq<Job, Res>,
    ) -> Result<(), ActorError> {
        if self.closing {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if self.workers.contains_key(&msg.worker_addr) {
            return Ok(());
        }
        let Some(install) = msg.installer.take() else {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "missing worker monitor installer",
            ));
        };
        let mon_id = install(ctx);
        self.workers.insert(msg.worker_addr, mon_id);
        self.monitor_to_worker.insert(mon_id, msg.worker_addr);
        Ok(())
    }

    fn handle_remove_worker(&mut self, ctx: &mut Context<Self>, msg: RemoveWorkerReq) -> bool {
        let Some(mon_id) = self.workers.remove(&msg.worker_addr) else {
            return false;
        };
        self.monitor_to_worker.remove(&mon_id);
        ctx.demonitor(mon_id);
        self.drain_idle_for_worker(msg.worker_addr);
        self.fail_leases_for_worker(msg.worker_addr, "worker explicitly removed");
        true
    }

    fn handle_submit_job(
        &mut self,
        ctx: &mut Context<Self>,
        mut msg: SubmitJobReq<Job>,
        promise: ResponsePromise<Result<InlineSyncSlot<Res>, ActorError>>,
    ) {
        if self.closing {
            promise.deliver(Err(ActorError::new(ErrorCode::ActorSystemShutdown)));
            return;
        }
        if msg.cancelled.load(Ordering::Acquire) {
            return;
        }
        let Some(job) = msg.job.take_owned() else {
            promise.deliver(Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "empty job slot",
            )));
            return;
        };
        let entry = QueuedJobEntry {
            job,
            cancelled: msg.cancelled,
            client_promise: promise,
        };
        match self.try_assign_to_idle_worker(ctx, entry) {
            Ok(()) => {}
            Err(entry) => {
                self.prune_cancelled_jobs();
                if self.queued_jobs.len() >= self.max_queued_jobs {
                    entry.client_promise.deliver(Err(ActorError::with_message(
                        ErrorCode::MailboxFull,
                        format!(
                            "work-pulling queue reached capacity ({})",
                            self.max_queued_jobs
                        ),
                    )));
                } else {
                    self.queued_jobs.push_back(entry);
                }
            }
        }
    }

    fn handle_pull_job(
        &mut self,
        ctx: &mut Context<Self>,
        msg: PullJobReq,
        promise: ResponsePromise<Result<Option<AssignedRawJob<Job, Res>>, ActorError>>,
    ) {
        if self.closing {
            promise.deliver(Ok(None));
            return;
        }
        if !self.workers.contains_key(&msg.worker_addr) {
            promise.deliver(Err(ActorError::with_message(
                ErrorCode::UnknownActor,
                format!(
                    "worker {} is not registered with coordinator",
                    msg.worker_addr
                ),
            )));
            return;
        }
        self.idle_waiters
            .retain(|w| w.claim_state.load(Ordering::Acquire) == PULL_WAITING);

        while let Some(queued) = self.queued_jobs.pop_front() {
            if queued.cancelled.load(Ordering::Acquire) {
                continue;
            }
            if msg
                .claim_state
                .compare_exchange(
                    PULL_WAITING,
                    PULL_ASSIGNED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                let job_id = self.allocate_job_id();
                self.in_flight.insert(
                    job_id,
                    InFlightLease {
                        worker_addr: msg.worker_addr,
                        cancelled: queued.cancelled,
                        client_promise: Some(queued.client_promise),
                    },
                );
                promise.deliver(Ok(Some(AssignedRawJob {
                    coordinator: Some(ctx.self_ref()),
                    sideband: self.sideband.clone(),
                    job_id,
                    job: Some(InlineSyncSlot::new(queued.job)),
                })));
            } else {
                // Pull cancelled right before popping: preserve job at queue front!
                self.queued_jobs.push_front(queued);
            }
            return;
        }

        if msg.claim_state.load(Ordering::Acquire) == PULL_WAITING {
            self.idle_waiters.push_back(IdlePullWaiter {
                worker_addr: msg.worker_addr,
                claim_state: msg.claim_state,
                worker_promise: Some(promise),
            });
        }
    }

    fn apply_requeue_unclaimed(&mut self, ctx: &Context<Self>, job_id: JobId, job: Job) {
        let Some(mut lease) = self.in_flight.remove(&job_id) else {
            return;
        };
        let Some(client_promise) = lease.client_promise.take() else {
            return;
        };
        if self.closing {
            client_promise.deliver(Err(ActorError::with_message(
                ErrorCode::ActorSystemShutdown,
                "work-pulling coordinator shut down while requeuing unclaimed job",
            )));
            return;
        }
        if lease.cancelled.load(Ordering::Acquire) {
            return;
        }
        let entry = QueuedJobEntry {
            job,
            cancelled: lease.cancelled,
            client_promise,
        };
        if let Err(entry) = self.try_assign_to_idle_worker(ctx, entry) {
            self.queued_jobs.push_front(entry);
        }
    }

    fn apply_complete_job(
        &mut self,
        job_id: JobId,
        outcome: Result<InlineSyncSlot<Res>, ActorError>,
    ) {
        if let Some(mut lease) = self.in_flight.remove(&job_id) {
            if outcome.is_ok() {
                self.completed_jobs += 1;
            }
            if let Some(promise) = lease.client_promise.take() {
                promise.deliver(outcome);
            }
        }
    }

    fn handle_query_stats(&mut self) -> WorkPullingStats {
        self.idle_waiters
            .retain(|w| w.claim_state.load(Ordering::Acquire) == PULL_WAITING);
        self.prune_cancelled_jobs();
        WorkPullingStats {
            registered_workers: self.workers.len(),
            idle_workers: self.idle_waiters.len(),
            queued_jobs: self.queued_jobs.len(),
            in_flight_jobs: self.in_flight.len(),
            completed_jobs: self.completed_jobs,
            evicted_dead_workers: self.evicted_dead_workers,
        }
    }

    fn handle_shutdown(&mut self, ctx: &mut Context<Self>, _msg: ShutdownCoordinatorMsg) {
        self.closing = true;
        if let Some(ref sb) = self.sideband {
            sb.closed.store(true, Ordering::Release);
        }
        self.abort_all_pending();
        ctx.quit(ExitReason::Normal);
    }
}

impl<Job: Send + 'static, Res: Send + 'static> Actor for CoordinatorActor<Job, Res> {
    type Protocol = CoordinatorProto<Job, Res>;

    fn on_watched_down(&mut self, ctx: &mut Context<Self>, down: Down) {
        self.drain_sideband(ctx);
        let Some(worker_addr) = self.monitor_to_worker.remove(&down.monitor_id) else {
            return;
        };
        if self.workers.get(&worker_addr) == Some(&down.monitor_id) {
            self.workers.remove(&worker_addr);
            self.evicted_dead_workers += 1;
            self.drain_idle_for_worker(worker_addr);
            self.fail_leases_for_worker(worker_addr, &down.reason.to_string());
        }
    }

    fn on_exit(&mut self, ctx: &mut Context<Self>, _reason: ExitReason) {
        self.drain_sideband(ctx);
        if let Some(ref sb) = self.sideband {
            sb.closed.store(true, Ordering::Release);
        }
        for (_, mon_id) in self.workers.drain() {
            ctx.demonitor(mon_id);
        }
        self.monitor_to_worker.clear();
        self.abort_all_pending();
    }
}

impl<Job: Send + 'static, Res: Send + 'static> raf::ProtocolDispatch<CoordinatorActor<Job, Res>>
    for CoordinatorProto<Job, Res>
{
    const IS_SYNC: bool = true;
    const MODE: raf::DispatchMode = raf::DispatchMode::AllSync;

    #[inline]
    fn dispatch_sync(
        actor: &mut CoordinatorActor<Job, Res>,
        ctx: &mut Context<CoordinatorActor<Job, Res>>,
        payload: Payload<Self>,
        reply_route: Option<raf::internal::RawReplyRoute>,
    ) {
        actor.drain_sideband(ctx);
        let Ok(msg) = payload.try_into_owned() else {
            return;
        };
        match msg {
            Self::RegisterWorker(req) => {
                let out = actor.handle_register_worker(ctx, req);
                if let Some(route) = reply_route {
                    raf::internal::deliver_reply(route, out);
                }
            }
            Self::RemoveWorker(req) => {
                let out = actor.handle_remove_worker(ctx, req);
                if let Some(route) = reply_route {
                    raf::internal::deliver_reply(route, out);
                }
            }
            Self::SubmitJob(req) => {
                let promise = raf::internal::promise_from_route(reply_route);
                actor.handle_submit_job(ctx, req, promise);
            }
            Self::PullJob(req) => {
                let promise = raf::internal::promise_from_route(reply_route);
                actor.handle_pull_job(ctx, req, promise);
            }
            Self::RequeueUnclaimedJob(mut req) => {
                if let Some(job) = req.job.take_owned() {
                    actor.apply_requeue_unclaimed(ctx, req.job_id, job);
                }
            }
            Self::CompleteJob(req) => {
                actor.apply_complete_job(req.job_id, req.outcome);
            }
            Self::WakeSideband(_) => {}
            Self::QueryStats(_) => {
                let stats = actor.handle_query_stats();
                if let Some(route) = reply_route {
                    raf::internal::deliver_reply(route, stats);
                }
            }
            Self::Shutdown(req) => {
                actor.handle_shutdown(ctx, req);
            }
        }
        actor.drain_sideband(ctx);
    }

    async fn dispatch_async(
        _actor: &mut CoordinatorActor<Job, Res>,
        _ctx: &mut Context<CoordinatorActor<Job, Res>>,
        _payload: Payload<Self>,
        _reply_route: Option<raf::internal::RawReplyRoute>,
    ) {
        unreachable!("CoordinatorProto uses DispatchMode::AllSync")
    }
}

/// Backpressured pull-based worker pool coordinator (Akka / Tellus `work_pulling`).
///
/// Idle workers call [`Self::pull`] on demand and complete leased jobs via
/// [`Self::complete_job`] or [`Self::fail_job`]. Registered workers are monitored
/// via RAF's `Context::monitor`, so crashed workers are automatically evicted and
/// any orphaned in-flight jobs fail immediately with [`ErrorCode::RequestReceiverDown`].
pub struct WorkPullingCoordinator<Job: Send + 'static, Res: Send + 'static> {
    coordinator: ActorRef<CoordinatorProto<Job, Res>>,
    sideband: Option<Arc<CoordinatorSideband<Job, Res>>>,
    client: AsyncClient,
}

impl<Job: Send + 'static, Res: Send + 'static> Clone for WorkPullingCoordinator<Job, Res> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            coordinator: self.coordinator.clone(),
            sideband: self.sideband.clone(),
            client: self.client.clone(),
        }
    }
}

impl<Job: Send + 'static, Res: Send + 'static> fmt::Debug for WorkPullingCoordinator<Job, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkPullingCoordinator")
            .field("addr", &self.coordinator.addr())
            .finish()
    }
}

impl<Job: Send + 'static, Res: Send + 'static> WorkPullingCoordinator<Job, Res> {
    /// Spawns a new `WorkPullingCoordinator` actor on `system` using `cfg`.
    pub async fn start(system: &ActorSystem, cfg: WorkPullingConfig) -> Result<Self, SpawnFailed> {
        // `G17-BUG-10`: Enable the lock-free wake sideband whenever EITHER
        // `cfg.mailbox_capacity` OR `system.config().default_mailbox_capacity`
        // bounds the coordinator mailbox (e.g. `ActorSystemConfig::production_defaults`).
        let effective_bounded = cfg
            .mailbox_capacity
            .or(system.config().default_mailbox_capacity)
            .is_some();
        let sideband = effective_bounded.then(|| Arc::new(CoordinatorSideband::new()));
        let opts = SpawnOptions {
            mailbox_capacity: cfg.mailbox_capacity,
            ..SpawnOptions::default()
        };
        let coordinator = system
            .spawn_ready_with_options(CoordinatorActor::new(cfg, sideband.clone()), opts)
            .await?;
        Ok(Self {
            coordinator,
            sideband,
            client: system.async_client(),
        })
    }

    /// Returns the coordinator actor's [`ActorAddr`].
    #[inline]
    pub fn addr(&self) -> ActorAddr {
        self.coordinator.addr()
    }

    /// Registers `worker` with the coordinator and installs an automatic `Down`
    /// monitor so crashed workers are evicted without manual cleanup.
    pub async fn register_worker<P: Protocol>(
        &self,
        worker: &ActorRef<P>,
        timeout: Duration,
    ) -> Result<(), ActorError> {
        let worker_clone = worker.clone();
        let req = RegisterWorkerReq {
            worker_addr: worker.addr(),
            installer: Arc::new(MonitorInstaller::new(Box::new(move |ctx| {
                ctx.monitor(&worker_clone)
            }))),
        };
        self.client
            .mail(req)
            .urgent()
            .request(&self.coordinator, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))?
    }

    /// Dynamically removes a worker by `worker_addr`, detaching its `Down`
    /// monitor and waking any parked pull on that worker with `Ok(None)`.
    pub async fn remove_worker(
        &self,
        worker_addr: ActorAddr,
        timeout: Duration,
    ) -> Result<bool, ActorError> {
        self.client
            .mail(RemoveWorkerReq { worker_addr })
            .urgent()
            .request(&self.coordinator, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))
    }

    /// Submits `job` for execution by the next available pull worker and awaits
    /// its typed `Res`.
    ///
    /// Rejects immediately with `RequestError::Failed(ErrorCode::MailboxFull)`
    /// if no worker is idle and `max_queued_jobs` are already buffered.
    pub async fn submit(&self, job: Job, timeout: Duration) -> Result<Res, RequestError> {
        struct SubmitCancelGuard {
            cancelled: Arc<AtomicBool>,
            defused: bool,
        }
        impl Drop for SubmitCancelGuard {
            fn drop(&mut self) {
                if !self.defused {
                    self.cancelled.store(true, Ordering::Release);
                }
            }
        }

        let cancelled = Arc::new(AtomicBool::new(false));
        let mut guard = SubmitCancelGuard {
            cancelled: Arc::clone(&cancelled),
            defused: false,
        };
        let raw_res = self
            .client
            .mail(SubmitJobReq {
                job: InlineSyncSlot::new(job),
                cancelled,
            })
            .request(&self.coordinator, timeout)
            .await?;
        guard.defused = true;
        let mut slot = raw_res.map_err(RequestError::Failed)?;
        slot.take_owned().ok_or_else(|| {
            RequestError::Failed(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                "work-pulling result slot already consumed",
            ))
        })
    }

    /// Called by an idle registered worker (`worker_addr`) to pull the next
    /// available job on demand.
    ///
    /// Returns `Ok(None)` if the worker was removed or the coordinator closed.
    /// Cancellation-safe: if `timeout` elapses or the caller drops this future,
    /// no queued job is lost.
    pub async fn pull(
        &self,
        worker_addr: ActorAddr,
        timeout: Duration,
    ) -> Result<Option<PulledJob<Job>>, RequestError> {
        struct PullCancelGuard<Job: Send + 'static, Res: Send + 'static> {
            claim_state: Arc<AtomicU8>,
            coordinator: ActorRef<CoordinatorProto<Job, Res>>,
            sideband: Option<Arc<CoordinatorSideband<Job, Res>>>,
            assigned_id: Option<JobId>,
            defused: bool,
        }
        impl<Job: Send + 'static, Res: Send + 'static> Drop for PullCancelGuard<Job, Res> {
            fn drop(&mut self) {
                if self.defused {
                    return;
                }
                let _ = self.claim_state.compare_exchange(
                    PULL_WAITING,
                    PULL_CANCELLED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                );
                if let Some(job_id) = self.assigned_id.take() {
                    let err = ActorError::with_message(
                        ErrorCode::RequestReceiverDown,
                        "worker pull future cancelled after assignment",
                    );
                    if let Some(ref sb) = self.sideband {
                        let _ = sb.push_and_wake(
                            &self.coordinator,
                            SidebandOp::Complete {
                                job_id,
                                outcome: Err(err),
                            },
                        );
                    } else {
                        let _ = anon_mail(CompleteJobMsg {
                            job_id,
                            outcome: Err(err),
                        })
                        .urgent()
                        .send(&self.coordinator);
                    }
                }
            }
        }

        let claim_state = Arc::new(AtomicU8::new(PULL_WAITING));
        let mut guard = PullCancelGuard {
            claim_state: Arc::clone(&claim_state),
            coordinator: self.coordinator.clone(),
            sideband: self.sideband.clone(),
            assigned_id: None,
            defused: false,
        };

        let reply = self
            .client
            .mail(PullJobReq {
                worker_addr,
                claim_state,
            })
            .request(&self.coordinator, timeout)
            .await?;

        match reply.map_err(RequestError::Failed)? {
            None => {
                guard.defused = true;
                Ok(None)
            }
            Some(mut raw) => {
                guard.assigned_id = Some(raw.job_id);
                let job = raw.job.take().and_then(|mut s| s.take_owned());
                let Some(job) = job else {
                    return Err(RequestError::Failed(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        "work-pulling job payload slot already consumed",
                    )));
                };
                guard.defused = true;
                Ok(Some(PulledJob {
                    job_id: raw.job_id,
                    job,
                }))
            }
        }
    }

    /// Completes a previously pulled `job_id` with `result`, waking the original
    /// submitter immediately.
    #[inline]
    pub fn complete_job(&self, job_id: JobId, result: Res) -> Result<(), SendError> {
        if let Some(ref sb) = self.sideband {
            sb.push_and_wake(
                &self.coordinator,
                SidebandOp::Complete {
                    job_id,
                    outcome: Ok(result),
                },
            )
        } else {
            anon_mail(CompleteJobMsg {
                job_id,
                outcome: Ok(InlineSyncSlot::new(result)),
            })
            .urgent()
            .send(&self.coordinator)
        }
    }

    /// Fails a previously pulled `job_id` with structured `error`.
    #[inline]
    pub fn fail_job(&self, job_id: JobId, error: ActorError) -> Result<(), SendError> {
        if let Some(ref sb) = self.sideband {
            sb.push_and_wake(
                &self.coordinator,
                SidebandOp::Complete {
                    job_id,
                    outcome: Err(error),
                },
            )
        } else {
            anon_mail(CompleteJobMsg {
                job_id,
                outcome: Err(error),
            })
            .urgent()
            .send(&self.coordinator)
        }
    }

    /// Queries live coordinator queue, worker, and dead-worker eviction counters.
    pub async fn stats(&self, timeout: Duration) -> Result<WorkPullingStats, ActorError> {
        self.client
            .mail(QueryStatsReq)
            .urgent()
            .request(&self.coordinator, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))
    }

    /// Gracefully shuts down the coordinator, waking idle workers with `Ok(None)`
    /// and failing any uncompleted queued/in-flight jobs.
    #[inline]
    pub fn shutdown(&self) -> Result<(), SendError> {
        if let Some(ref sb) = self.sideband {
            sb.push_and_wake(&self.coordinator, SidebandOp::Shutdown)
        } else {
            anon_mail(ShutdownCoordinatorMsg)
                .urgent()
                .send(&self.coordinator)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[derive(Clone, Debug)]
    struct Compute(u64);

    #[derive(Clone, Debug)]
    struct TryComputeReq(u64);

    #[derive(Clone, Debug)]
    struct FailOnce;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.patterns.test.worker")]
    enum WorkerProto {
        #[request(reply = (usize, u64))]
        Compute(Compute),
        #[request(reply = Result<u64, ActorError>)]
        TryCompute(TryComputeReq),
        Hit,
        Crash(FailOnce),
    }

    struct WorkerConfig {
        slot: usize,
        hits: Arc<AtomicUsize>,
        fail: bool,
    }

    struct TestWorkerActor {
        slot: usize,
        hits: Arc<AtomicUsize>,
        fail: bool,
    }

    impl TestWorkerActor {
        #[inline]
        fn new(cfg: WorkerConfig) -> Self {
            Self {
                slot: cfg.slot,
                hits: cfg.hits,
                fail: cfg.fail,
            }
        }
    }

    impl Actor for TestWorkerActor {
        type Protocol = WorkerProto;
    }

    impl WorkerProtoHandler for TestWorkerActor {
        fn handle_compute(&mut self, _ctx: &mut Context<Self>, msg: Compute) -> (usize, u64) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            (self.slot, msg.0 * 2)
        }

        fn handle_try_compute(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: TryComputeReq,
        ) -> Result<u64, ActorError> {
            if self.fail {
                Err(ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    "replica unavailable",
                ))
            } else {
                Ok(msg.0 + 100)
            }
        }

        fn handle_hit(&mut self, _ctx: &mut Context<Self>) {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }

        fn handle_crash(&mut self, _ctx: &mut Context<Self>, _msg: FailOnce) {
            panic!("simulated worker crash");
        }
    }

    #[tokio::test]
    async fn s61_round_robin_and_random_pools_route_and_mutate_dynamically() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let client = sys.async_client();

        let mut workers = Vec::new();
        for slot in 0..3 {
            let w = sys
                .spawn_ready(TestWorkerActor::new(WorkerConfig {
                    slot,
                    hits: Arc::new(AtomicUsize::new(0)),
                    fail: false,
                }))
                .await
                .unwrap();
            workers.push(w);
        }

        let mut rr = RoundRobinPool::new(workers.clone());
        assert_eq!(rr.len(), 3);
        assert!(!rr.add(workers[0].clone()));

        let mut seen_slots = Vec::new();
        for i in 0..6u64 {
            let (slot, val) = rr
                .request_with_client(&client, Compute(i), Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(val, i * 2);
            seen_slots.push(slot);
        }
        assert_eq!(seen_slots, vec![0, 1, 2, 0, 1, 2]);

        assert!(rr.remove(workers[1].addr()));
        assert_eq!(rr.len(), 2);
        let (s1, _) = rr
            .request_with_client(&client, Compute(9), Duration::from_secs(2))
            .await
            .unwrap();
        let (s2, _) = rr
            .request_with_client(&client, Compute(9), Duration::from_secs(2))
            .await
            .unwrap();
        assert_ne!(s1, 1);
        assert_ne!(s2, 1);
        assert_ne!(s1, s2);

        let empty_rr = RoundRobinPool::<WorkerProto>::empty();
        assert_eq!(
            empty_rr.send(WorkerProto::Hit),
            Err(SendError::ActorStopped)
        );
        assert_eq!(
            empty_rr
                .request_with_client(&client, Compute(1), Duration::from_secs(1))
                .await,
            Err(RequestError::ReceiverDown)
        );

        let rnd = RandomPool::with_seed(workers, 42);
        let mut counts = [0usize; 3];
        for _ in 0..90 {
            let (slot, _) = rnd
                .request_with_client(&client, Compute(1), Duration::from_secs(2))
                .await
                .unwrap();
            counts[slot] += 1;
        }
        assert!(counts.iter().all(|&c| c >= 10), "counts={counts:?}");

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s61_consistent_hash_pool_preserves_key_affinity_on_membership_change() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let mut workers = Vec::new();
        for slot in 0..4 {
            let w = sys
                .spawn_ready(TestWorkerActor::new(WorkerConfig {
                    slot,
                    hits: Arc::new(AtomicUsize::new(0)),
                    fail: false,
                }))
                .await
                .unwrap();
            workers.push(w);
        }

        let mut ch = ConsistentHashPool::with_virtual_nodes(workers.clone(), 64);
        let before: Vec<ActorAddr> = (0..400u64)
            .map(|k| ch.pick(&format!("tenant-{k}")).unwrap().addr())
            .collect();

        // Removing 1 of 4 nodes must leave the vast majority of keys on their prior owners.
        let removed_addr = workers[2].addr();
        assert!(ch.remove(removed_addr));
        let mut moved = 0usize;
        for (k, &prev_owner) in before.iter().enumerate() {
            let now_owner = ch.pick(&format!("tenant-{k}")).unwrap().addr();
            assert_ne!(now_owner, removed_addr);
            if prev_owner != removed_addr {
                assert_eq!(
                    now_owner, prev_owner,
                    "keys not owned by removed node must not move"
                );
            } else {
                moved += 1;
            }
        }
        assert!(moved > 20 && moved < 200, "moved={moved}");

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s61_scatter_gather_pool_supports_gather_all_and_gather_any() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let client = sys.async_client();

        let w0 = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 0,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        let w1 = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 1,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();

        let sg = ScatterGatherPool::new([w0.clone(), w1.clone()]);
        let all = sg
            .gather_all_with_client(&client, Compute(7), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(all, vec![(0, 14), (1, 14)]);

        // Kill w0: `gather_any_with_client` still succeeds via healthy replica w1!
        w0.kill();
        tokio::time::sleep(Duration::from_millis(10)).await;
        let fastest = sg
            .gather_any_with_client(&client, Compute(21), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(fastest, (1, 42));

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s61_work_pulling_coordinator_handles_backpressure_non_sync_jobs_and_dead_worker_eviction()
     {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // Use `!Sync` `Cell<u64>` inside `Job` and `Res` to prove `Send + 'static` sufficiency!
        let coord =
            WorkPullingCoordinator::<Cell<u64>, Cell<u64>>::start(&sys, WorkPullingConfig::new(2))
                .await
                .unwrap();

        // 1. Bounded queue backpressure: with 0 workers and max_queued_jobs = 2,
        // the 3rd submission immediately bounces with `ErrorCode::MailboxFull`.
        let c1 = coord.clone();
        let j1 =
            tokio::spawn(async move { c1.submit(Cell::new(10), Duration::from_secs(3)).await });
        let c2 = coord.clone();
        let j2 =
            tokio::spawn(async move { c2.submit(Cell::new(20), Duration::from_secs(3)).await });

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while coord
            .stats(Duration::from_secs(1))
            .await
            .unwrap()
            .queued_jobs
            < 2
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let overflow = coord.submit(Cell::new(30), Duration::from_secs(1)).await;
        assert!(
            matches!(overflow, Err(RequestError::Failed(ref e)) if e.code == ErrorCode::MailboxFull),
            "expected MailboxFull backpressure, got {overflow:?}"
        );

        // 2. Register two workers dynamically; w_crash will crash mid-job!
        let w_crash = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 0,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        let w_healthy = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 1,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();

        coord
            .register_worker(&w_crash, Duration::from_secs(1))
            .await
            .unwrap();
        coord
            .register_worker(&w_healthy, Duration::from_secs(1))
            .await
            .unwrap();

        // `w_crash` pulls job #1 (10) and then panics before completing it!
        let leased1 = coord
            .pull(w_crash.addr(), Duration::from_secs(1))
            .await
            .unwrap()
            .expect("job 1 leased");
        assert_eq!(leased1.job.get(), 10);
        anon_mail(FailOnce).send(&w_crash).unwrap();

        // Submitter #1 must fail fast with `RequestReceiverDown` (not hang for 3s!).
        let r1 = j1.await.unwrap();
        assert!(
            matches!(r1, Err(RequestError::Failed(ref e)) if e.code == ErrorCode::RequestReceiverDown),
            "crashed worker lease must fail fast with RequestReceiverDown, got {r1:?}"
        );

        // `w_healthy` pulls job #2 (20) and completes it cleanly.
        let leased2 = coord
            .pull(w_healthy.addr(), Duration::from_secs(1))
            .await
            .unwrap()
            .expect("job 2 leased");
        assert_eq!(leased2.job.get(), 20);
        coord
            .complete_job(leased2.job_id, Cell::new(leased2.job.get() * 3))
            .unwrap();
        assert_eq!(j2.await.unwrap().unwrap().get(), 60);

        let stats = coord.stats(Duration::from_secs(1)).await.unwrap();
        assert_eq!(stats.registered_workers, 1);
        assert_eq!(stats.evicted_dead_workers, 1);
        assert_eq!(stats.completed_jobs, 1);

        // Dynamic removal detaches `w_healthy` cleanly.
        assert!(
            coord
                .remove_worker(w_healthy.addr(), Duration::from_secs(1))
                .await
                .unwrap()
        );
        assert_eq!(
            coord
                .stats(Duration::from_secs(1))
                .await
                .unwrap()
                .registered_workers,
            0
        );

        coord.shutdown().unwrap();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn audit_work_pulling_cancelled_pull_requeues_and_cancelled_submit_pruned() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let coord = WorkPullingCoordinator::<u64, u64>::start(&sys, WorkPullingConfig::new(1))
            .await
            .unwrap();

        // 1. Submit a job that times out before any worker registers; its cancelled
        //    entry MUST be pruned so a subsequent submit succeeds on `max_queued_jobs = 1`!
        let timed_out = coord.submit(111, Duration::from_millis(25)).await;
        assert!(matches!(timed_out, Err(RequestError::Timeout)));

        let c_submit = coord.clone();
        let live_submit =
            tokio::spawn(async move { c_submit.submit(42, Duration::from_secs(3)).await });

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while coord
            .stats(Duration::from_secs(1))
            .await
            .unwrap()
            .queued_jobs
            < 1
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        // 2. Register a worker, lease job 42 via low-level coordinator request, and
        //    drop `AssignedRawJob` WITHOUT claiming `.job` (simulating pull future
        //    cancellation after `deliver()`). The job MUST be requeued and completed
        //    by the next pull with zero lost leases!
        let w = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 0,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        coord
            .register_worker(&w, Duration::from_secs(1))
            .await
            .unwrap();

        {
            let claim_state = Arc::new(AtomicU8::new(PULL_WAITING));
            let unclaimed = coord
                .client
                .mail(PullJobReq {
                    worker_addr: w.addr(),
                    claim_state,
                })
                .request(&coord.coordinator, Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap()
                .expect("job 42 assigned");
            // Drop `unclaimed` without taking `unclaimed.job` -> triggers requeue!
            drop(unclaimed);
        }

        // Wait until the requeued job is pulled by the worker and completed.
        let leased = coord
            .pull(w.addr(), Duration::from_secs(2))
            .await
            .unwrap()
            .expect("requeued job 42 must be delivered to next pull");
        assert_eq!(leased.job, 42);
        coord.complete_job(leased.job_id, 84).unwrap();
        assert_eq!(live_submit.await.unwrap().unwrap(), 84);

        // 3. Verify `fail_job` does NOT increment `completed_jobs`.
        let c_fail = coord.clone();
        let failed_submit =
            tokio::spawn(async move { c_fail.submit(7, Duration::from_secs(2)).await });
        let leased_fail = coord
            .pull(w.addr(), Duration::from_secs(2))
            .await
            .unwrap()
            .expect("job 7 leased");
        coord
            .fail_job(
                leased_fail.job_id,
                ActorError::with_message(ErrorCode::InvalidArgument, "bad input"),
            )
            .unwrap();
        assert!(matches!(
            failed_submit.await.unwrap(),
            Err(RequestError::Failed(e)) if e.code == ErrorCode::InvalidArgument
        ));
        let stats = coord.stats(Duration::from_secs(1)).await.unwrap();
        assert_eq!(
            stats.completed_jobs, 1,
            "fail_job must not increment completed_jobs"
        );
        assert_eq!(stats.in_flight_jobs, 0);

        coord.shutdown().unwrap();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn r4_bug10_and_perf06_work_pulling_tiny_bounded_mailbox_and_multi_type_coexistence() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. Two distinct generic `WorkPullingCoordinator<Job, Res>` instantiations
        //    coexist on the SAME `ActorSystem` without `AlreadyRegistered` protocol collisions
        //    and with zero `Box<dyn Any>` allocations (`R4-PERF-06`).
        let coord_num = WorkPullingCoordinator::<u64, u64>::start(
            &sys,
            WorkPullingConfig::new(16).with_mailbox_capacity(Some(1)),
        )
        .await
        .unwrap();
        let coord_str =
            WorkPullingCoordinator::<String, usize>::start(&sys, WorkPullingConfig::new(8))
                .await
                .unwrap();

        let w = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 0,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        coord_num
            .register_worker(&w, Duration::from_secs(2))
            .await
            .unwrap();
        coord_str
            .register_worker(&w, Duration::from_secs(2))
            .await
            .unwrap();

        // Exercise `coord_str`.
        let cs = coord_str.clone();
        let str_sub = tokio::spawn(async move {
            cs.submit("hello-raf".to_owned(), Duration::from_secs(2))
                .await
        });
        let pulled_s = coord_str
            .pull(w.addr(), Duration::from_secs(2))
            .await
            .unwrap()
            .unwrap();
        coord_str
            .complete_job(pulled_s.job_id, pulled_s.job.len())
            .unwrap();
        assert_eq!(str_sub.await.unwrap().unwrap(), 9);

        // 2. Deterministically saturate `coord_num` (configured with extreme 1-slot bounded
        //    `mailbox_capacity = Some(1)`!) while an in-flight job is leased AND while an
        //    unclaimed `AssignedRawJob` drops (`R4-BUG-10`):
        let cn1 = coord_num.clone();
        let sub1 = tokio::spawn(async move { cn1.submit(500, Duration::from_secs(2)).await });
        // Let `sub1` enqueue into the 1-slot coordinator mailbox before polling `stats()`.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let dl1 = std::time::Instant::now() + Duration::from_secs(2);
        while coord_num
            .stats(Duration::from_secs(1))
            .await
            .unwrap()
            .queued_jobs
            < 1
            && std::time::Instant::now() < dl1
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        // Lease job 500 via raw `PullJobReq` and drop `AssignedRawJob` WITHOUT taking `.job`
        // at the exact same instant a burst of background `submit`s saturates the 1-slot mailbox!
        let unclaimed = coord_num
            .client
            .mail(PullJobReq {
                worker_addr: w.addr(),
                claim_state: Arc::new(AtomicU8::new(PULL_WAITING)),
            })
            .request(&coord_num.coordinator, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap()
            .expect("job 500 leased");

        let mut flood = Vec::new();
        for i in 0..16u64 {
            let cn = coord_num.clone();
            flood.push(tokio::spawn(async move {
                cn.submit(1000 + i, Duration::from_millis(80)).await
            }));
        }
        // Drop `unclaimed` amid the 1-slot mailbox flood -> lossless sideband requeues job 500!
        drop(unclaimed);

        // Drain all queued jobs via worker pulls and complete them even under 1-slot mailbox!
        let mut completed_500 = false;
        let drain_dl = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < drain_dl {
            match coord_num.pull(w.addr(), Duration::from_millis(40)).await {
                Ok(Some(leased)) => {
                    if leased.job == 500 {
                        completed_500 = true;
                    }
                    coord_num
                        .complete_job(leased.job_id, leased.job * 2)
                        .expect(
                            "complete_job must never fail with MailboxFull under bounded sideband",
                        );
                }
                _ => {
                    if completed_500 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
        }
        assert!(
            completed_500,
            "unclaimed job 500 must be requeued without lease loss"
        );
        assert_eq!(sub1.await.unwrap().unwrap(), 1000);
        for f in flood {
            let _ = f.await;
        }
        // Drain any remaining flood jobs that entered `queued_jobs`.
        while let Ok(Some(leased)) = coord_num.pull(w.addr(), Duration::from_millis(25)).await {
            coord_num.complete_job(leased.job_id, leased.job).unwrap();
        }

        let stats = coord_num.stats(Duration::from_secs(2)).await.unwrap();
        assert_eq!(
            stats.in_flight_jobs, 0,
            "zero in-flight leases may leak even under 1-slot bounded coordinator mailbox saturation"
        );

        coord_num.shutdown().unwrap();
        coord_str.shutdown().unwrap();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn glm_bug08_work_pulling_cancelled_job_never_dispatched_to_idle_worker() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let coord = WorkPullingCoordinator::<u64, u64>::start(&sys, WorkPullingConfig::new(16))
            .await
            .unwrap();
        let w1 = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 0,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        let w2 = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 1,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        let w1_addr = w1.addr();
        let w2_addr = w2.addr();
        coord
            .register_worker(&w1, Duration::from_secs(2))
            .await
            .unwrap();
        coord
            .register_worker(&w2, Duration::from_secs(2))
            .await
            .unwrap();

        // 1. Submit job 999 with a bounded client timeout and deterministically lease it to `w1`.
        let coord_sub999 = coord.clone();
        let sub999 =
            tokio::spawn(async move { coord_sub999.submit(999, Duration::from_millis(60)).await });
        let leased_999 = coord
            .pull(w1_addr, Duration::from_secs(2))
            .await
            .unwrap()
            .expect("w1 must deterministically lease job 999");
        assert_eq!(leased_999.job, 999);

        // 2. Wait for `sub999` client to time out and flip `cancelled = true` on `leased_999`.
        assert!(sub999.await.unwrap().is_err());

        // 3. Park `w2` as an idle puller (and confirm via `stats()` that it is actually parked),
        //    then kill `w1` so `w1`'s `Down` triggers `try_assign_to_idle_worker` on the cancelled
        //    leased job 999 while `w2` is waiting.
        let coord_pull2 = coord.clone();
        let pull_w2 =
            tokio::spawn(async move { coord_pull2.pull(w2_addr, Duration::from_secs(2)).await });
        while coord
            .stats(Duration::from_secs(2))
            .await
            .unwrap()
            .idle_workers
            != 1
        {
            tokio::task::yield_now().await;
        }
        let client = sys.async_client();
        let mon_w1 = client.monitor(&w1);
        w1.kill();
        let _ = client.wait_down(mon_w1).await.unwrap();
        let post_evict = loop {
            let st = coord.stats(Duration::from_secs(2)).await.unwrap();
            if st.evicted_dead_workers == 1 {
                break st;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(
            post_evict.in_flight_jobs, 0,
            "GLM-BUG-08: cancelled job 999 must be dropped instead of re-leased to idle w2"
        );
        assert_eq!(post_evict.queued_jobs, 0);
        assert_eq!(
            post_evict.idle_workers, 1,
            "GLM-BUG-08: idle w2 must remain parked waiting for a real live job"
        );

        // 4. Submit live job 42 -> idle `w2` MUST receive 42, NOT cancelled 999!
        let coord_sub42 = coord.clone();
        let sub42 =
            tokio::spawn(async move { coord_sub42.submit(42, Duration::from_secs(2)).await });
        let leased_42 = pull_w2
            .await
            .unwrap()
            .unwrap()
            .expect("idle w2 must receive live job 42 instead of cancelled 999");
        assert_eq!(leased_42.job, 42);
        coord.complete_job(leased_42.job_id, 84).unwrap();
        assert_eq!(sub42.await.unwrap().unwrap(), 84);

        coord.shutdown().unwrap();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn g17_bug10_and_bug17_work_pulling_default_bounded_mailbox_enables_sideband_without_leak()
     {
        // `G17-BUG-10`: `WorkPullingConfig::new(8)` leaves `cfg.mailbox_capacity = None`,
        // inheriting `ActorSystemConfig::default_mailbox_capacity = Some(1)` (like
        // `production_defaults`). Coordinator MUST enable its sideband!
        let sys = ActorSystem::new(ActorSystemConfig {
            default_mailbox_capacity: Some(1),
            ..Default::default()
        })
        .unwrap();
        let coord = WorkPullingCoordinator::<u64, u64>::start(&sys, WorkPullingConfig::new(8))
            .await
            .unwrap();
        assert!(
            coord.sideband.is_some(),
            "G17-BUG-10: sideband must be enabled when system.config().default_mailbox_capacity is Some"
        );

        let worker = sys
            .spawn_ready(TestWorkerActor::new(WorkerConfig {
                slot: 0,
                hits: Arc::new(AtomicUsize::new(0)),
                fail: false,
            }))
            .await
            .unwrap();
        let worker_addr = worker.addr();
        coord
            .register_worker(&worker, Duration::from_secs(2))
            .await
            .unwrap();

        // Hammer the cap=1 mailbox with concurrent submits + pulls + completes/fails
        // to stress `G17-BUG-10` & `G17-BUG-17` (SeqCst fence on sideband wake).
        const TOTAL: u64 = 64;
        let coord_worker = coord.clone();
        let worker_task = tokio::spawn(async move {
            let mut processed = 0u64;
            while processed < TOTAL {
                match coord_worker.pull(worker_addr, Duration::from_secs(2)).await {
                    Ok(Some(leased)) => {
                        if leased.job % 2 == 0 {
                            coord_worker
                                .complete_job(leased.job_id, leased.job * 10)
                                .expect(
                                    "sideband complete_job must succeed under cap=1 saturation",
                                );
                        } else {
                            coord_worker
                                .fail_job(
                                    leased.job_id,
                                    ActorError::with_message(ErrorCode::InvalidArgument, "odd"),
                                )
                                .expect("sideband fail_job must succeed under cap=1 saturation");
                        }
                        processed += 1;
                    }
                    Ok(None) => break,
                    Err(err) if err.error_code() == ErrorCode::MailboxFull => {
                        tokio::task::yield_now().await;
                    }
                    Err(err) => panic!("unexpected pull error: {err:?}"),
                }
            }
            processed
        });

        let mut handles = Vec::with_capacity(TOTAL as usize);
        for i in 0..TOTAL {
            let c = coord.clone();
            handles.push(tokio::spawn(async move {
                loop {
                    match c.submit(i, Duration::from_secs(5)).await {
                        Ok(v) => return Ok(v),
                        Err(err) if err.error_code() == ErrorCode::MailboxFull => {
                            tokio::task::yield_now().await;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }));
        }

        for (i, h) in handles.into_iter().enumerate() {
            let res = h.await.unwrap();
            if i % 2 == 0 {
                assert_eq!(res.unwrap(), (i as u64) * 10);
            } else {
                assert_eq!(res.unwrap_err().error_code(), ErrorCode::InvalidArgument);
            }
        }
        assert_eq!(worker_task.await.unwrap(), TOTAL);

        let st = coord.stats(Duration::from_secs(2)).await.unwrap();
        assert_eq!(st.in_flight_jobs, 0, "zero leaked in-flight leases");
        assert_eq!(st.queued_jobs, 0);

        coord.shutdown().unwrap();
        sys.shutdown().await.unwrap();
    }
}
