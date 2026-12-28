//! `FactoryRegistry` (`Event` & `Blocking` actor factories) and reserved system
//! service `SpawnServ (ActorId = 2)` implementing the full A+ Remote Spawn
//! state machine (SPEC §15).
//!
//! Key guarantees:
//! - Static verification of `(ArgsProtocolId, ArgsVersion, ArgsCodec)` and
//!   `(ReplyProtocolId, ReplyVersion, ReplyCodec)` before invoking factories.
//! - Both `Event` (`Actor::on_start().await`) and `Blocking` (`BlockingActor::on_start()`
//!   on dedicated OS thread) execution models are first-class citizens.
//! - Request `MessageId` serves as `SpawnId`, scoped by `(PeerNodeId, SpawnId)`.
//! - Five-state A+ lifecycle: `Initializing`, `ResponsePending`, `Completed`,
//!   `Cancelled`, `Failed`.
//! - Bounded tombstone table (`5 min` TTL / `1,024` max entries): evicts oldest
//!   terminal tombstones first, NEVER evicts active `Initializing`/`ResponsePending`
//!   entries, and returns `ErrorCode::SpawnCapacityExceeded` when saturated.
//! - Effective init timeout = `min(client_timeout, remote_spawn_max_init_timeout)`.
//! - Monitors requester node during `Initializing` & `ResponsePending`; cancels
//!   and cleans up undelivered actors on `CancelSpawn`, requester node disconnect,
//!   init timeout, or `10s` response write timeout/failure.
//! - Once `ResponseOk` flushes to transport, removes requester monitor and
//!   transitions the spawned actor to independent lifecycle.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::sync::{oneshot, watch};

use crate::actor::cell::spawn_event_actor;
use crate::actor::lifecycle::allocate_node_monitor_id;
use crate::actor::{Actor, ActorRef, HandlerDispatch};
use crate::blocking::BlockingActor;
use crate::blocking::runner::spawn_blocking_actor;
use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireActorRef, WireDecode, WireEncode};
use crate::config::{BlockingOptions, FactoryExecution, FactoryOptions, SpawnOptions};
use crate::error::{ActorError, ErrorCode, RequestError, SpawnFailed};
use crate::id::{
    ActorId, CodecId, ExportGeneration, InstanceNonce, NodeId, ProtocolId, ProtocolVersion,
    VariantId,
};
use crate::mailbox::Priority;
use crate::protocol::{Protocol, SpawnArgs, stable_protocol_id};
use crate::remote::frame::{RequestFrame, ResponseErrFrame, ResponseOkFrame, WireFrame};
use crate::remote::{AdvertisedEndpoint, RemoteTarget};
use crate::runtime::ActorSystem;

/// Internal protocol ID for reserved system service `SpawnServ (ActorId = 2)`.
pub(crate) const SPAWN_SERV_PROTOCOL_ID: ProtocolId = stable_protocol_id("raf.internal.spawn_serv");
pub(crate) const SPAWN_SERV_PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
pub(crate) const SPAWN_SERV_CODEC_ID: CodecId = CodecId::RAF_BINARY;

const VARIANT_REMOTE_SPAWN: VariantId = VariantId::new(1);
/// Routed-safe `CancelSpawn` carrying `(spawn_id, requester_nonce)` so
/// multi-hop cancellations preserve exact incarnation identity (`R08`).
const VARIANT_CANCEL_SPAWN: VariantId = VariantId::new(2);
/// Maximum number of duplicate in-flight waiters coalesced onto a single
/// `(peer, spawn_id)` entry before rejecting with `SpawnCapacityExceeded`.
const MAX_EXTRA_SPAWN_WAITERS: usize = 64;

// ── RemoteSpawnable Trait & Blocking Factory Wrapper ─────────────────────────

type ExportSpawnedFn = Box<
    dyn FnOnce(
            &ActorSystem,
            AdvertisedEndpoint,
            Option<AdvertisedEndpoint>,
        ) -> Result<WireActorRef, ActorError>
        + Send,
>;

/// Internal type-erased handle to a freshly launched actor awaiting `on_start`
/// readiness (sealed implementation detail of [`RemoteSpawnable`]).
#[doc(hidden)]
pub struct SpawnedInstance {
    pub(crate) actor_id: ActorId,
    pub(crate) ready_rx: oneshot::Receiver<Result<(), SpawnFailed>>,
    pub(crate) kill_fn: Arc<dyn Fn() + Send + Sync>,
    pub(crate) export_fn: ExportSpawnedFn,
    pub(crate) into_any_ref: Box<dyn FnOnce() -> Box<dyn Any + Send + Sync> + Send>,
}

/// Trait implemented by actors eligible to be spawned via `register_factory` /
/// `remote_spawn` (SPEC §15.1).
///
/// Automatically implemented for every event-based `Actor + HandlerDispatch`
/// whose `Protocol: RemoteProtocol`. For dedicated OS-thread `BlockingActor`s,
/// wrap the constructed actor in [`BlockingFactoryActor`] (or use
/// [`ActorSystem::register_blocking_factory`]).
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "macros")]
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::time::Duration;
/// use raf::config::{ActorSystemConfig, FactoryOptions};
/// use raf::prelude::*;
///
/// #[derive(Clone, Debug, raf::WireCodec)]
/// struct GetSeed;
///
/// #[derive(Protocol, Clone, Debug)]
/// #[protocol(name = "doctest.remote_spawnable.seed", codec = "raf_binary", remote)]
/// enum SeedProto {
///     #[request(reply = u64)]
///     Get(GetSeed),
/// }
///
/// struct SeedActor(u64);
/// impl Actor for SeedActor {
///     type Protocol = SeedProto;
/// }
/// impl SeedProtoHandler for SeedActor {
///     fn handle_get(&mut self, _ctx: &mut Context<Self>, _req: GetSeed) -> u64 {
///         self.0
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default())?;
/// sys.register_factory("seed", |seed: u64| Ok(SeedActor(seed)), FactoryOptions::default())?;
/// let actor = sys.block_on(sys.remote_spawn::<u64, SeedProto>(
///     sys.node_id(),
///     "seed",
///     42u64,
///     Duration::from_secs(2),
/// ))?;
/// let got = sys.block_on(
///     sys.async_client()
///         .mail(GetSeed)
///         .request(&actor, Duration::from_secs(2)),
/// )?;
/// assert_eq!(got, 42);
/// drop(actor);
/// sys.shutdown_blocking()?;
/// # Ok(())
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub trait RemoteSpawnable: Send + Sized + 'static {
    /// Remote protocol implemented by the spawned actor.
    type Protocol: RemoteProtocol;
    /// Required [`FactoryExecution`] mode (`Event` or `Blocking`).
    const EXECUTION: FactoryExecution;

    #[doc(hidden)]
    fn __spawn_for_factory(
        self,
        sys: &ActorSystem,
        opts: &FactoryOptions,
    ) -> Result<SpawnedInstance, ActorError>;
}

impl<A> RemoteSpawnable for A
where
    A: Actor + HandlerDispatch,
    A::Protocol: RemoteProtocol,
{
    type Protocol = A::Protocol;
    const EXECUTION: FactoryExecution = FactoryExecution::Event;

    fn __spawn_for_factory(
        self,
        sys: &ActorSystem,
        opts: &FactoryOptions,
    ) -> Result<SpawnedInstance, ActorError> {
        let (tx, rx) = oneshot::channel();
        let spawn_opts = SpawnOptions {
            mailbox_capacity: opts.mailbox_capacity,
            mailbox_policy: opts.mailbox_policy,
            hidden: false,
        };
        let actor_ref = spawn_event_actor(sys, self, spawn_opts, Some(tx))?;
        let actor_id = actor_ref.addr().actor_id;
        let weak_kill = actor_ref.downgrade();
        let kill_fn: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if let Some(strong) = weak_kill.upgrade() {
                strong.kill();
            }
        });
        let export_ref = actor_ref.clone();
        let export_fn = Box::new(
            move |s: &ActorSystem,
                  ep: AdvertisedEndpoint,
                  wire_ep_override: Option<AdvertisedEndpoint>| {
                s.remote_manager().export_table().export_remote_spawned(
                    s,
                    export_ref,
                    ep,
                    wire_ep_override,
                )
            },
        );
        let into_any_ref = Box::new(move || -> Box<dyn Any + Send + Sync> { Box::new(actor_ref) });
        Ok(SpawnedInstance {
            actor_id,
            ready_rx: rx,
            kill_fn,
            export_fn,
            into_any_ref,
        })
    }
}

/// Wrapper allowing any [`BlockingActor`] (whose `Protocol: RemoteProtocol`)
/// to be returned from [`ActorSystem::register_factory`] with
/// `FactoryOptions { execution: FactoryExecution::Blocking, .. }`.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "macros")]
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::time::Duration;
/// use raf::config::{ActorSystemConfig, FactoryExecution, FactoryOptions};
/// use raf::prelude::*;
///
/// #[derive(Clone, Debug, raf::WireCodec)]
/// struct Double(i64);
///
/// #[derive(Protocol, Clone, Debug)]
/// #[protocol(name = "doctest.blocking_factory.worker", codec = "raf_binary", remote)]
/// enum BlockingWorkerProto {
///     #[request(reply = i64)]
///     Double(Double),
/// }
///
/// struct BlockingWorker(i64);
/// impl BlockingActor for BlockingWorker {
///     type Protocol = BlockingWorkerProto;
///     fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
///         while let BlockingEvent::Message(msg) = ctx.receive() {
///             match msg {
///                 BlockingWorkerProtoBlockingMessage::Double(Double(x), promise) => {
///                     promise.deliver(x * 2 + self.0);
///                 }
///             }
///         }
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default())?;
/// sys.register_factory(
///     "blocking_worker",
///     |bias: i64| Ok(BlockingFactoryActor(BlockingWorker(bias))),
///     FactoryOptions {
///         execution: FactoryExecution::Blocking,
///         ..FactoryOptions::default()
///     },
/// )?;
/// let actor = sys.block_on(sys.remote_spawn::<i64, BlockingWorkerProto>(
///     sys.node_id(),
///     "blocking_worker",
///     1i64,
///     Duration::from_secs(2),
/// ))?;
/// let ans = sys.block_on(
///     sys.async_client()
///         .mail(Double(20))
///         .request(&actor, Duration::from_secs(2)),
/// )?;
/// assert_eq!(ans, 41);
/// drop(actor);
/// sys.shutdown_blocking()?;
/// # Ok(())
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct BlockingFactoryActor<A: BlockingActor>(pub A);

impl<A> RemoteSpawnable for BlockingFactoryActor<A>
where
    A: BlockingActor,
    A::Protocol: RemoteProtocol,
{
    type Protocol = A::Protocol;
    const EXECUTION: FactoryExecution = FactoryExecution::Blocking;

    fn __spawn_for_factory(
        self,
        sys: &ActorSystem,
        opts: &FactoryOptions,
    ) -> Result<SpawnedInstance, ActorError> {
        let mut blocking_opts = BlockingOptions::default();
        if let Some(sz) = opts.stack_size {
            blocking_opts.stack_size = sz;
        }
        blocking_opts.mailbox_capacity = opts.mailbox_capacity;
        blocking_opts.mailbox_policy = opts.mailbox_policy;
        let (tx, rx) = oneshot::channel();
        let actor_ref = spawn_blocking_actor(sys, self.0, blocking_opts, Some(tx))?;
        let actor_id = actor_ref.addr().actor_id;
        let weak_kill = actor_ref.downgrade();
        let kill_fn: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if let Some(strong) = weak_kill.upgrade() {
                strong.kill();
            }
        });
        let export_ref = actor_ref.clone();
        let export_fn = Box::new(
            move |s: &ActorSystem,
                  ep: AdvertisedEndpoint,
                  wire_ep_override: Option<AdvertisedEndpoint>| {
                s.remote_manager().export_table().export_remote_spawned(
                    s,
                    export_ref,
                    ep,
                    wire_ep_override,
                )
            },
        );
        let into_any_ref = Box::new(move || -> Box<dyn Any + Send + Sync> { Box::new(actor_ref) });
        Ok(SpawnedInstance {
            actor_id,
            ready_rx: rx,
            kill_fn,
            export_fn,
            into_any_ref,
        })
    }
}

// ── FactoryRegistry ──────────────────────────────────────────────────────────

type ErasedFactoryFn =
    Arc<dyn Fn(&ActorSystem, Bytes) -> Result<SpawnedInstance, ActorError> + Send + Sync + 'static>;

#[derive(Clone)]
struct RegisteredFactory {
    args_protocol_id: ProtocolId,
    args_version: ProtocolVersion,
    args_min_version: ProtocolVersion,
    args_codec: CodecId,
    reply_protocol_id: ProtocolId,
    reply_version: ProtocolVersion,
    reply_min_version: ProtocolVersion,
    reply_codec: CodecId,
    spawn_fn: ErasedFactoryFn,
}

struct FactoryRegistryState {
    closed: bool,
    factories: HashMap<String, RegisteredFactory>,
}

/// Per-node actor factory registry (separate from actor instance `NameTable`).
pub(crate) struct FactoryRegistry {
    state: Mutex<FactoryRegistryState>,
}

impl FactoryRegistry {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(FactoryRegistryState {
                closed: false,
                factories: HashMap::new(),
            }),
        }
    }

    pub(crate) fn register<Args, A, F>(
        &self,
        name: String,
        factory: F,
        opts: FactoryOptions,
        allow_replace: bool,
    ) -> Result<(), ActorError>
    where
        Args: SpawnArgs,
        A: RemoteSpawnable,
        F: Fn(Args) -> Result<A, ActorError> + Send + Sync + 'static,
    {
        if name.is_empty() {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "factory name must not be empty",
            ));
        }
        opts.validate()?;
        // Eagerly validate the merged `(Protocol::MAILBOX_POLICY, opts.mailbox_capacity)`
        // tuple so invalid `BoundedRing` overrides fail at registration time (`R2-BUG-15`).
        SpawnOptions {
            mailbox_capacity: opts.mailbox_capacity,
            mailbox_policy: Some(opts.mailbox_policy.unwrap_or(A::Protocol::MAILBOX_POLICY)),
            hidden: false,
        }
        .validate()?;
        if A::EXECUTION != opts.execution {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                format!(
                    "factory `{name}` actor execution {:?} does not match FactoryOptions::execution {:?}",
                    A::EXECUTION,
                    opts.execution
                ),
            ));
        }

        let factory = Arc::new(factory);
        let spawn_fn: ErasedFactoryFn = Arc::new(move |sys: &ActorSystem, raw_args: Bytes| {
            // `REM-P5` & `REM-B20`: Attach `raw_args` as zero-copy backing buffer
            // so `Bytes` fields inside `Args` slice in O(1), and wrap BOTH user
            // `Args::decode_spawn_args` AND `(factory)(args)` inside `catch_unwind`
            // so panicking user decoders fail cleanly without crashing the coordinator.
            let actor = match catch_unwind(AssertUnwindSafe(|| {
                let mut src: &[u8] = &raw_args;
                let mut dec = DecodeCtx::new(sys).with_backing_bytes(raw_args.clone());
                let args = Args::decode_spawn_args(&mut src, &mut dec)?;
                if !src.is_empty() {
                    return Err(ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        format!("trailing {} bytes in remote_spawn arguments", src.len()),
                    ));
                }
                (factory)(args)
            })) {
                Ok(Ok(a)) => a,
                Ok(Err(err)) => return Err(err),
                Err(payload) => {
                    let panic_err = crate::error::PanicError::from_panic_payload(&*payload);
                    return Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        format!("actor factory panicked: {panic_err}"),
                    ));
                }
            };
            actor.__spawn_for_factory(sys, &opts)
        });

        let entry = RegisteredFactory {
            args_protocol_id: Args::ARGS_PROTOCOL_ID,
            args_version: Args::ARGS_PROTOCOL_VERSION,
            args_min_version: Args::ARGS_MIN_COMPATIBLE_VERSION,
            args_codec: Args::ARGS_CODEC_ID,
            reply_protocol_id: A::Protocol::PROTOCOL_ID,
            reply_version: A::Protocol::PROTOCOL_VERSION,
            reply_min_version: A::Protocol::MIN_COMPATIBLE_VERSION,
            reply_codec: A::Protocol::CODEC_ID,
            spawn_fn,
        };

        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if st.closed {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        if !allow_replace && st.factories.contains_key(&name) {
            return Err(ActorError::with_message(
                ErrorCode::AlreadyRegistered,
                format!("factory `{name}` is already registered; use replace_factory to overwrite"),
            ));
        }
        st.factories.insert(name, entry);
        Ok(())
    }

    fn lookup_and_validate(
        &self,
        name: &str,
        args_pid: ProtocolId,
        args_ver: ProtocolVersion,
        args_codec: CodecId,
        reply_pid: ProtocolId,
        reply_ver: ProtocolVersion,
        reply_codec: CodecId,
    ) -> Result<ErasedFactoryFn, ActorError> {
        let st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = st.factories.get(name) else {
            return Err(ActorError::with_message(
                ErrorCode::UnknownActor,
                format!("unknown actor factory `{name}`"),
            ));
        };
        let args_ver_ok = args_ver.as_u32() >= entry.args_min_version.as_u32()
            && args_ver.as_u32() <= entry.args_version.as_u32();
        if entry.args_protocol_id != args_pid || !args_ver_ok || entry.args_codec != args_codec {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "factory `{name}` args mismatch: expected ({}, {}..={}, {}), got ({args_pid}, {args_ver}, {args_codec})",
                    entry.args_protocol_id,
                    entry.args_min_version,
                    entry.args_version,
                    entry.args_codec
                ),
            ));
        }
        let reply_ver_ok = reply_ver.as_u32() >= entry.reply_min_version.as_u32()
            && reply_ver.as_u32() <= entry.reply_version.as_u32();
        if entry.reply_protocol_id != reply_pid || !reply_ver_ok || entry.reply_codec != reply_codec
        {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "factory `{name}` reply protocol mismatch: expected ({}, {}..={}, {}), got ({reply_pid}, {reply_ver}, {reply_codec})",
                    entry.reply_protocol_id,
                    entry.reply_min_version,
                    entry.reply_version,
                    entry.reply_codec
                ),
            ));
        }
        Ok(Arc::clone(&entry.spawn_fn))
    }

    pub(crate) fn clear_all(&self) {
        let dropped: Vec<RegisteredFactory> = {
            let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
            st.closed = true;
            st.factories.drain().map(|(_, v)| v).collect()
        };
        drop(dropped);
    }
}

// ── SpawnServ (ActorId = 2) A+ State Machine ─────────────────────────────────

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct SpawnKey {
    peer: NodeId,
    peer_nonce: Option<InstanceNonce>,
    spawn_id: u64,
}

/// Static factory & protocol signature recorded on each spawn entry so
/// duplicate/tombstone hits reject mismatched factory/protocol tuples with
/// `ErrorCode::ProtocolMismatch` (`V02-H16`).
#[derive(Clone, PartialEq, Eq, Debug)]
struct SpawnSignature {
    factory_name: Arc<str>,
    args_pid: ProtocolId,
    args_ver: ProtocolVersion,
    args_codec: CodecId,
    reply_pid: ProtocolId,
    reply_ver: ProtocolVersion,
    reply_codec: CodecId,
}

struct SpawnEntry {
    signature: Option<SpawnSignature>,
    /// Monotonic sequence assigned when this entry transitions into a terminal
    /// state (`Completed` / `Cancelled` / `Failed`), linking it to FIFO
    /// expiration/eviction entries in `global_terminals` and `peer_terminals` (`REM-P5`).
    terminal_seq: Option<u64>,
    state: SpawnEntryState,
}

/// Coalesced duplicate waiter carrying its own routing/session identity so a
/// same-nonce reconnect duplicate is never misrouted via a dead predecessor
/// session (`W3-B3`).
struct DuplicateSpawnWaiter {
    source_actor: Option<ActorId>,
    message_id: crate::request::MessageId,
    priority: Priority,
    ingress_session_id: Option<u64>,
    allow_routed_reply: bool,
}

enum SpawnEntryState {
    Initializing {
        cancel_tx: watch::Sender<Option<ActorError>>,
        /// Additional duplicate callers arriving with the same `(peer, spawn_id)`.
        extra_waiters: Vec<DuplicateSpawnWaiter>,
    },
    ResponsePending {
        #[allow(dead_code)]
        wire: WireActorRef,
        cancel_tx: watch::Sender<Option<ActorError>>,
        /// Duplicate callers waiting for transport flush confirmation.
        extra_waiters: Vec<DuplicateSpawnWaiter>,
    },
    Completed {
        wire: WireActorRef,
        finished_at: Instant,
    },
    Cancelled {
        error: ActorError,
        finished_at: Instant,
    },
    Failed {
        error: ActorError,
        finished_at: Instant,
    },
}

impl SpawnEntryState {
    #[inline]
    fn terminal_finished_at(&self) -> Option<Instant> {
        match self {
            Self::Completed { finished_at, .. }
            | Self::Cancelled { finished_at, .. }
            | Self::Failed { finished_at, .. } => Some(*finished_at),
            Self::Initializing { .. } | Self::ResponsePending { .. } => None,
        }
    }
}

struct ParsedSpawnRequest {
    factory_name: Arc<str>,
    target_endpoint: Option<AdvertisedEndpoint>,
    args_pid: ProtocolId,
    args_ver: ProtocolVersion,
    args_codec: CodecId,
    reply_pid: ProtocolId,
    reply_ver: ProtocolVersion,
    reply_codec: CodecId,
    client_timeout: Duration,
    args_bytes: Bytes,
    requester_nonce: Option<InstanceNonce>,
}

/// Sealed table state for `SpawnServ` entries (`S3-7`, `REM-P5`):
/// - `clear_all()` sets `closed = true` so late inbound/coordinator paths can
///   never re-insert entries after `ActorSystem::shutdown()`.
/// - `global_terminals` and `peer_terminals` store monotonically ordered
///   terminal tombstones for amortized `O(1)` TTL expiry and eviction with
///   zero per-spawn `Vec` allocation or full-map scan on the reader thread.
struct SpawnEntriesState {
    closed: bool,
    next_terminal_seq: u64,
    map: HashMap<SpawnKey, SpawnEntry>,
    peer_counts: HashMap<NodeId, usize>,
    global_terminals: VecDeque<(Instant, u64, SpawnKey)>,
    peer_terminals: HashMap<NodeId, VecDeque<(Instant, u64, SpawnKey)>>,
}

impl SpawnEntriesState {
    fn new() -> Self {
        Self {
            closed: false,
            next_terminal_seq: 0,
            map: HashMap::new(),
            peer_counts: HashMap::new(),
            global_terminals: VecDeque::new(),
            peer_terminals: HashMap::new(),
        }
    }

    fn insert_entry(
        &mut self,
        key: SpawnKey,
        signature: Option<SpawnSignature>,
        state: SpawnEntryState,
    ) {
        let terminal_seq = state.terminal_finished_at().map(|ts| {
            self.next_terminal_seq = self.next_terminal_seq.wrapping_add(1).max(1);
            let seq = self.next_terminal_seq;
            self.global_terminals.push_back((ts, seq, key));
            self.peer_terminals
                .entry(key.peer)
                .or_default()
                .push_back((ts, seq, key));
            seq
        });
        let existed = self
            .map
            .insert(
                key,
                SpawnEntry {
                    signature,
                    terminal_seq,
                    state,
                },
            )
            .is_some();
        if !existed {
            *self.peer_counts.entry(key.peer).or_insert(0) += 1;
        }
    }

    fn remove_entry(&mut self, key: &SpawnKey) -> Option<SpawnEntry> {
        let removed = self.map.remove(key)?;
        if let Some(cnt) = self.peer_counts.get_mut(&key.peer) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.peer_counts.remove(&key.peer);
                self.peer_terminals.remove(&key.peer);
            }
        }
        Some(removed)
    }

    #[inline]
    fn is_live_terminal(&self, key: &SpawnKey, seq: u64) -> bool {
        self.map
            .get(key)
            .is_some_and(|e| e.terminal_seq == Some(seq))
    }

    fn sweep_expired(&mut self, now: Instant, ttl: Duration) {
        while let Some(&(ts, seq, key)) = self.global_terminals.front() {
            if !self.is_live_terminal(&key, seq) {
                self.global_terminals.pop_front();
                continue;
            }
            if now.saturating_duration_since(ts) >= ttl {
                self.global_terminals.pop_front();
                let _ = self.remove_entry(&key);
            } else {
                break;
            }
        }
    }

    fn evict_one_for_peer(&mut self, peer: NodeId) -> bool {
        loop {
            let next = self
                .peer_terminals
                .get_mut(&peer)
                .and_then(VecDeque::pop_front);
            let Some((_, seq, key)) = next else {
                self.peer_terminals.remove(&peer);
                return false;
            };
            if self.is_live_terminal(&key, seq) {
                let _ = self.remove_entry(&key);
                return true;
            }
        }
    }

    fn evict_one_global(&mut self) -> bool {
        while let Some((_, seq, key)) = self.global_terminals.pop_front() {
            if self.is_live_terminal(&key, seq) {
                let _ = self.remove_entry(&key);
                return true;
            }
        }
        false
    }

    fn compact_queues_if_bloated(&mut self, peer: NodeId, max_total: usize, per_peer_cap: usize) {
        let global_limit = max_total.saturating_mul(2).saturating_add(32);
        if self.global_terminals.len() > global_limit {
            let map = &self.map;
            self.global_terminals
                .retain(|(_, seq, k)| map.get(k).is_some_and(|e| e.terminal_seq == Some(*seq)));
            if self.global_terminals.capacity() > global_limit.saturating_mul(2) {
                self.global_terminals.shrink_to_fit();
            }
        }
        let peer_limit = per_peer_cap.saturating_mul(2).saturating_add(16);
        if let Some(pq) = self.peer_terminals.get_mut(&peer)
            && pq.len() > peer_limit
        {
            let map = &self.map;
            pq.retain(|(_, seq, k)| map.get(k).is_some_and(|e| e.terminal_seq == Some(*seq)));
            if pq.is_empty() {
                self.peer_terminals.remove(&peer);
            } else if pq.capacity() > peer_limit.saturating_mul(2) {
                pq.shrink_to_fit();
            }
        }
    }

    fn sweep_and_make_room(
        &mut self,
        peer: NodeId,
        cfg: &crate::config::ActorSystemConfig,
    ) -> bool {
        let now = Instant::now();
        let ttl = cfg.remote_spawn_tombstone_ttl;
        let max_total = cfg.remote_spawn_max_tombstones;
        let per_peer_cap = (max_total / 4).max(16).min(max_total);

        self.sweep_expired(now, ttl);

        while self.peer_counts.get(&peer).copied().unwrap_or(0) >= per_peer_cap {
            if !self.evict_one_for_peer(peer) {
                return false;
            }
        }
        while self.map.len() >= max_total {
            if !self.evict_one_global() {
                return false;
            }
        }
        self.compact_queues_if_bloated(peer, max_total, per_peer_cap);
        true
    }

    fn clear_and_seal(&mut self) {
        self.closed = true;
        self.map.clear();
        self.peer_counts.clear();
        self.global_terminals.clear();
        self.peer_terminals.clear();
        if self.map.capacity() > 64 {
            self.map.shrink_to_fit();
        }
        if self.global_terminals.capacity() > 64 {
            self.global_terminals.shrink_to_fit();
        }
    }
}

/// Built-in reserved system service `SpawnServ (ActorId = 2)` implementing the
/// A+ Remote Spawn protocol with bounded tombstones and automatic orphan cleanup.
pub(crate) struct SpawnServ {
    factories: FactoryRegistry,
    entries: Arc<Mutex<SpawnEntriesState>>,
}

impl SpawnServ {
    pub(crate) fn new() -> Self {
        Self {
            factories: FactoryRegistry::new(),
            entries: Arc::new(Mutex::new(SpawnEntriesState::new())),
        }
    }

    #[inline]
    pub(crate) fn factories(&self) -> &FactoryRegistry {
        &self.factories
    }

    /// Returns the number of entries currently stored in the A+ tombstone/active
    /// table (for unit tests and soak diagnostics).
    #[allow(dead_code)]
    pub(crate) fn entry_count(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .map
            .len()
    }

    /// Handles an inbound `WireFrame::OneWay` targeting `ActorId::SPAWN_SERV`
    /// (routed incarnation-authenticated `VARIANT_CANCEL_SPAWN`, `R08`).
    pub(crate) fn handle_inbound_one_way(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        frame: crate::remote::frame::OneWayFrame,
    ) {
        if frame.protocol_id != SPAWN_SERV_PROTOCOL_ID
            || frame.protocol_version != SPAWN_SERV_PROTOCOL_VERSION
            || frame.codec_id != SPAWN_SERV_CODEC_ID
            || frame.variant_id != VARIANT_CANCEL_SPAWN
            || frame.payload.len() != 16
        {
            return;
        }
        let mut src = frame.payload.as_ref();
        let Ok(spawn_id) = crate::codec::wire_buf::get_u64_le(&mut src) else {
            return;
        };
        let Ok(raw_nonce) = crate::codec::wire_buf::get_u64_le(&mut src) else {
            return;
        };
        let effective_nonce = match peer_nonce {
            Some(verified) => {
                if raw_nonce != 0 && raw_nonce != verified.as_u64() {
                    return;
                }
                Some(verified)
            }
            None => {
                if raw_nonce == 0 {
                    None
                } else {
                    Some(InstanceNonce::new(raw_nonce))
                }
            }
        };
        self.handle_cancel_spawn(sys, peer, effective_nonce, spawn_id);
    }

    /// Handles an inbound `WireFrame::CancelSpawn { spawn_id }` (idempotent).
    ///
    /// Matches ONLY the exact `(peer, peer_nonce, spawn_id)` identity so a
    /// restarted incarnation reusing a numeric `spawn_id` can NEVER cancel
    /// another incarnation's in-flight routed spawn (`R08`).
    pub(crate) fn handle_cancel_spawn(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        spawn_id: u64,
    ) {
        let key = SpawnKey {
            peer,
            peer_nonce,
            spawn_id,
        };
        let cancel_err = ActorError::with_message(
            ErrorCode::RequestTimeout,
            format!("remote spawn {spawn_id} cancelled by requester {peer}"),
        );
        let cancel_tx = {
            let mut state = self.entries.lock().unwrap_or_else(|p| p.into_inner());
            if state.closed {
                return;
            }
            if let Some(entry) = state.map.get_mut(&key) {
                match &mut entry.state {
                    SpawnEntryState::Initializing { cancel_tx, .. }
                    | SpawnEntryState::ResponsePending { cancel_tx, .. } => Some(cancel_tx.clone()),
                    SpawnEntryState::Completed { .. }
                    | SpawnEntryState::Cancelled { .. }
                    | SpawnEntryState::Failed { .. } => None,
                }
            } else {
                // Record a short Cancelled tombstone so a racing late duplicate
                // Request for the exact same `(peer, peer_nonce, spawn_id)`
                // does NOT start a fresh spawn!
                if state.sweep_and_make_room(peer, sys.config()) {
                    state.insert_entry(
                        key,
                        None,
                        SpawnEntryState::Cancelled {
                            error: cancel_err,
                            finished_at: Instant::now(),
                        },
                    );
                }
                return;
            }
        };

        if let Some(tx) = cancel_tx {
            tx.send_if_modified(|slot| {
                if slot.is_none() {
                    *slot = Some(cancel_err);
                    true
                } else {
                    false
                }
            });
        }
    }

    /// Handles an inbound `WireFrame::Request` targeting `ActorId::SPAWN_SERV`
    /// without blocking other concurrent spawn requests!
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_inbound_request(
        &self,
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        routed_ingress: Option<crate::remote::manager::RoutedIngress>,
        ingress_session_id: Option<u64>,
        req: RequestFrame,
    ) {
        let spawn_id = req.message_id.as_raw();
        let source_actor = req.source_actor;
        let priority = req.priority;

        if sys.is_shutting_down() {
            Self::send_err_now(
                sys,
                peer,
                peer_nonce,
                ingress_session_id,
                peer_nonce.is_none(),
                source_actor,
                req.message_id,
                priority,
                ActorError::new(ErrorCode::ActorSystemShutdown),
            );
            return;
        }

        if req.protocol_id != SPAWN_SERV_PROTOCOL_ID
            || req.protocol_version != SPAWN_SERV_PROTOCOL_VERSION
            || req.codec_id != SPAWN_SERV_CODEC_ID
            || req.variant_id != VARIANT_REMOTE_SPAWN
        {
            Self::send_err_now(
                sys,
                peer,
                peer_nonce,
                ingress_session_id,
                peer_nonce.is_none(),
                source_actor,
                req.message_id,
                priority,
                ActorError::with_message(
                    ErrorCode::ProtocolMismatch,
                    "invalid SpawnServ protocol metadata",
                ),
            );
            return;
        }

        // Network boundary (SPEC §15.1): node MUST have an open listening endpoint!
        let parsed = match Self::decode_spawn_request(sys, req.payload) {
            Ok(p) => p,
            Err(err) => {
                Self::send_err_now(
                    sys,
                    peer,
                    peer_nonce,
                    ingress_session_id,
                    peer_nonce.is_none(),
                    source_actor,
                    req.message_id,
                    priority,
                    err,
                );
                return;
            }
        };

        let (export_ep, wire_ep_override) = match parsed.target_endpoint {
            Some(ep) => {
                if let Some(bound_ep) = sys.remote_manager().resolve_open_listener(ep) {
                    let wire_override = if bound_ep.addr.ip().is_unspecified()
                        && !ep.addr.ip().is_unspecified()
                        && ep.addr.port() != 0
                    {
                        Some(ep)
                    } else {
                        None
                    };
                    (bound_ep, wire_override)
                } else {
                    Self::send_err_now(
                        sys,
                        peer,
                        peer_nonce,
                        ingress_session_id,
                        peer_nonce.is_none(),
                        source_actor,
                        req.message_id,
                        priority,
                        ActorError::with_message(
                            ErrorCode::NoRouteToReceivingNode,
                            format!("endpoint {ep} is not open for remote_spawn"),
                        ),
                    );
                    return;
                }
            }
            None => match sys.remote_manager().primary_advertised_endpoint() {
                Some(ep) => (ep, None),
                None => {
                    Self::send_err_now(
                        sys,
                        peer,
                        peer_nonce,
                        ingress_session_id,
                        peer_nonce.is_none(),
                        source_actor,
                        req.message_id,
                        priority,
                        ActorError::with_message(
                            ErrorCode::NoRouteToReceivingNode,
                            "node has no open listener; call open(endpoint) to accept remote_spawn",
                        ),
                    );
                    return;
                }
            },
        };

        // Resolve transport-independent requester incarnation identity (`R08`):
        // - Direct links ALWAYS use the handshake-verified `peer_nonce` and
        //   reject any conflicting payload `requester_nonce`.
        // - Routed links adopt the optional `requester_nonce` embedded in the
        //   SpawnServ payload so same-incarnation direct/routed cancellations
        //   and early tombstones share one exact `SpawnKey`, while restarted
        //   incarnations with different nonces can NEVER collide.
        let allow_routed_reply = peer_nonce.is_none();
        let effective_nonce = match peer_nonce {
            Some(verified) => {
                if let Some(claimed) = parsed.requester_nonce
                    && claimed != verified
                {
                    Self::send_err_now(
                        sys,
                        peer,
                        Some(verified),
                        ingress_session_id,
                        false,
                        source_actor,
                        req.message_id,
                        priority,
                        ActorError::with_message(
                            ErrorCode::ProtocolMismatch,
                            "SpawnServ requester_nonce does not match verified link incarnation",
                        ),
                    );
                    return;
                }
                Some(verified)
            }
            None => parsed.requester_nonce,
        };

        let key = SpawnKey {
            peer,
            peer_nonce: effective_nonce,
            spawn_id,
        };
        let incoming_sig = SpawnSignature {
            factory_name: parsed.factory_name,
            args_pid: parsed.args_pid,
            args_ver: parsed.args_ver,
            args_codec: parsed.args_codec,
            reply_pid: parsed.reply_pid,
            reply_ver: parsed.reply_ver,
            reply_codec: parsed.reply_codec,
        };

        // 1. Check idempotency & bounded tombstone capacity under lock!
        let cancel_notify = {
            let mut state = self.entries.lock().unwrap_or_else(|p| p.into_inner());
            if state.closed || sys.is_shutting_down() {
                drop(state);
                Self::send_err_now(
                    sys,
                    peer,
                    effective_nonce,
                    ingress_session_id,
                    allow_routed_reply,
                    source_actor,
                    req.message_id,
                    priority,
                    ActorError::new(ErrorCode::ActorSystemShutdown),
                );
                return;
            }
            let now = Instant::now();
            let ttl = sys.config().remote_spawn_tombstone_ttl;

            let expired_existing = state.map.get(&key).is_some_and(|existing| {
                existing
                    .state
                    .terminal_finished_at()
                    .is_some_and(|t| now.saturating_duration_since(t) >= ttl)
            });
            if expired_existing {
                let _ = state.remove_entry(&key);
            } else if let Some(existing) = state.map.get_mut(&key) {
                // Verify factory name & protocol tuple match when present on
                // the existing entry (`V02-H16`).
                if let Some(ref existing_sig) = existing.signature
                    && *existing_sig != incoming_sig
                {
                    let bad_name = Arc::clone(&incoming_sig.factory_name);
                    drop(state);
                    Self::send_err_now(
                        sys,
                        peer,
                        effective_nonce,
                        ingress_session_id,
                        allow_routed_reply,
                        source_actor,
                        req.message_id,
                        priority,
                        ActorError::with_message(
                            ErrorCode::ProtocolMismatch,
                            format!(
                                "duplicate spawn_id {spawn_id} reused with mismatched factory/protocol (`{bad_name}`)",
                            ),
                        ),
                    );
                    return;
                }
                match &mut existing.state {
                    SpawnEntryState::Completed { wire, .. } => {
                        let w = wire.clone();
                        drop(state);
                        Self::send_ok_now(
                            sys,
                            peer,
                            effective_nonce,
                            ingress_session_id,
                            allow_routed_reply,
                            source_actor,
                            req.message_id,
                            priority,
                            w,
                        );
                        return;
                    }
                    SpawnEntryState::Cancelled { error, .. }
                    | SpawnEntryState::Failed { error, .. } => {
                        let err = error.clone();
                        drop(state);
                        Self::send_err_now(
                            sys,
                            peer,
                            effective_nonce,
                            ingress_session_id,
                            allow_routed_reply,
                            source_actor,
                            req.message_id,
                            priority,
                            err,
                        );
                        return;
                    }
                    SpawnEntryState::Initializing { extra_waiters, .. }
                    | SpawnEntryState::ResponsePending { extra_waiters, .. } => {
                        if extra_waiters.len() >= MAX_EXTRA_SPAWN_WAITERS {
                            drop(state);
                            Self::send_err_now(
                                sys,
                                peer,
                                effective_nonce,
                                ingress_session_id,
                                allow_routed_reply,
                                source_actor,
                                req.message_id,
                                priority,
                                ActorError::with_message(
                                    ErrorCode::SpawnCapacityExceeded,
                                    format!(
                                        "too many duplicate waiters ({MAX_EXTRA_SPAWN_WAITERS}) for spawn_id {spawn_id}"
                                    ),
                                ),
                            );
                            return;
                        }
                        extra_waiters.push(DuplicateSpawnWaiter {
                            source_actor,
                            message_id: req.message_id,
                            priority,
                            ingress_session_id,
                            allow_routed_reply,
                        });
                        return;
                    }
                }
            }

            // Sweep expired tombstones & enforce per-peer + global capacity in amortized O(1) (`V02-H16`, `REM-P5`).
            if !state.sweep_and_make_room(peer, sys.config()) {
                drop(state);
                Self::send_err_now(
                    sys,
                    peer,
                    effective_nonce,
                    ingress_session_id,
                    allow_routed_reply,
                    source_actor,
                    req.message_id,
                    priority,
                    ActorError::with_message(
                        ErrorCode::SpawnCapacityExceeded,
                        format!(
                            "SpawnServ active table saturated ({} active spawns)",
                            sys.config().remote_spawn_max_tombstones
                        ),
                    ),
                );
                return;
            }

            // Validate factory name & static arg/reply protocol tuples BEFORE inserting!
            let factory_fn = match self.factories.lookup_and_validate(
                &incoming_sig.factory_name,
                parsed.args_pid,
                parsed.args_ver,
                parsed.args_codec,
                parsed.reply_pid,
                parsed.reply_ver,
                parsed.reply_codec,
            ) {
                Ok(f) => f,
                Err(err) => {
                    state.insert_entry(
                        key,
                        Some(incoming_sig),
                        SpawnEntryState::Failed {
                            error: err.clone(),
                            finished_at: Instant::now(),
                        },
                    );
                    drop(state);
                    Self::send_err_now(
                        sys,
                        peer,
                        effective_nonce,
                        ingress_session_id,
                        allow_routed_reply,
                        source_actor,
                        req.message_id,
                        priority,
                        err,
                    );
                    return;
                }
            };

            let (cancel_tx, cancel_rx) = watch::channel(None);
            state.insert_entry(
                key,
                Some(incoming_sig.clone()),
                SpawnEntryState::Initializing {
                    cancel_tx: cancel_tx.clone(),
                    extra_waiters: Vec::new(),
                },
            );
            (cancel_tx, cancel_rx, factory_fn)
        };

        let (cancel_tx, cancel_rx, factory_fn) = cancel_notify;
        let entries = Arc::clone(&self.entries);
        let sys_task = sys.internal_view();

        // `W2R4-B9`: Register the requester node monitor and construct
        // `CoordinatorCleanupGuard` SYNCHRONOUSLY on the reader thread BEFORE
        // spawning `run_spawn_coordinator` (SPEC §15.5 A+ orphan-actor guarantee):
        // 1. If the connection drops right behind this request (before Tokio polls
        //    the spawned task) and the same-nonce client reconnects, `node_mon_id`
        //    has ALREADY fired `cancel_tx`, preventing an independent orphan actor!
        // 2. If the spawned task is aborted/dropped before its first poll,
        //    `cleanup_guard` still cleans up `Initializing` and any `extra_waiters`!
        let node_mon_id = allocate_node_monitor_id();
        let cancel_on_disconnect = cancel_tx.clone();
        sys.register_node_monitor(
            node_mon_id,
            key.peer,
            Box::new(move |_nd| {
                let disc_err = ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    format!(
                        "requester node {} disconnected during remote_spawn",
                        key.peer
                    ),
                );
                cancel_on_disconnect.send_if_modified(|slot| {
                    if slot.is_none() {
                        *slot = Some(disc_err);
                        true
                    } else {
                        false
                    }
                });
            }),
        );

        // Immediately verify BOTH direct AND routed requester session liveness
        // right after registering `node_mon_id` so neither a fast peer/relay
        // restart nor a disconnect + same-`InstanceNonce` reconnect on a
        // superseded/draining socket can slip between disconnect and register
        // (`W2R4-B9`, `W2R5-B8`, `W2R6-B3`).
        let source_still_live = if !allow_routed_reply {
            key.peer_nonce.is_none_or(|expected_nonce| {
                sys.remote_manager().is_active_peer_session(
                    key.peer,
                    expected_nonce,
                    ingress_session_id,
                )
            })
        } else {
            sys.remote_manager()
                .is_live_peer_source(sys, key.peer, None, routed_ingress, None)
        };
        if !source_still_live {
            let disc_err = ActorError::with_message(
                ErrorCode::RemoteLinkUnreachable,
                format!(
                    "requester node {} session is no longer active during remote_spawn",
                    key.peer
                ),
            );
            cancel_tx.send_if_modified(|slot| {
                if slot.is_none() {
                    *slot = Some(disc_err);
                    true
                } else {
                    false
                }
            });
        }

        let cleanup_guard = CoordinatorCleanupGuard {
            sys: sys.internal_view(),
            entries: Arc::clone(&entries),
            key,
            ingress_session_id,
            allow_routed_reply,
            source_actor,
            message_id: req.message_id,
            priority,
            node_mon_id,
            spawned: None,
            completed: false,
        };

        // Spawn non-blocking coordinator task so SpawnServ handles concurrent spawns!
        sys.handle().spawn(async move {
            run_spawn_coordinator(
                sys_task,
                entries,
                key,
                ingress_session_id,
                allow_routed_reply,
                incoming_sig,
                source_actor,
                req.message_id,
                priority,
                export_ep,
                wire_ep_override,
                parsed.client_timeout,
                parsed.args_bytes,
                factory_fn,
                cancel_tx,
                cancel_rx,
                cleanup_guard,
            )
            .await;
        });
    }

    fn decode_spawn_request(
        sys: &ActorSystem,
        payload: Bytes,
    ) -> Result<ParsedSpawnRequest, ActorError> {
        let mut src: &[u8] = &payload;
        // `REM-P5`: Attach `payload` as backing buffer so `args_bytes` slices
        // zero-copy without allocating or memcpying large argument payloads!
        let mut dec = DecodeCtx::new(sys).with_backing_bytes(payload.clone());
        let factory_name = Arc::<str>::wire_decode(&mut src, &mut dec)?;
        let target_endpoint = Option::<AdvertisedEndpoint>::wire_decode(&mut src, &mut dec)?;
        let args_pid = ProtocolId::new(u64::wire_decode(&mut src, &mut dec)?);
        let args_ver = ProtocolVersion::new(u32::wire_decode(&mut src, &mut dec)?);
        let args_codec = CodecId::new(u16::wire_decode(&mut src, &mut dec)?);
        let reply_pid = ProtocolId::new(u64::wire_decode(&mut src, &mut dec)?);
        let reply_ver = ProtocolVersion::new(u32::wire_decode(&mut src, &mut dec)?);
        let reply_codec = CodecId::new(u16::wire_decode(&mut src, &mut dec)?);
        let timeout_ms = u64::wire_decode(&mut src, &mut dec)?;
        // Opaque `args_bytes` wrapper: bounded strictly by `max_frame_size`
        // (already validated by `FrameDecoder`) rather than `MAX_COLLECTION_LEN`,
        // while inner `Args::decode_spawn_args` enforces `MAX_COLLECTION_LEN`
        // and `MAX_NESTING_DEPTH` on actual user collections (`W3R2-B1`).
        let args_len = crate::codec::wire_buf::get_u32_le(&mut src)? as usize;
        let raw_args = crate::codec::wire_buf::take_slice(&mut src, args_len)?;
        let args_bytes = dec.slice_or_copy(raw_args);
        let requester_nonce = if src.is_empty() {
            None
        } else if src.len() == 8 {
            let raw = u64::wire_decode(&mut src, &mut dec)?;
            if raw == 0 {
                return Err(ActorError::with_message(
                    ErrorCode::SerializationFailed,
                    "invalid zero requester_nonce in SpawnServ request",
                ));
            }
            Some(InstanceNonce::new(raw))
        } else {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                "trailing bytes in SpawnServ request",
            ));
        };
        Ok(ParsedSpawnRequest {
            factory_name,
            target_endpoint,
            args_pid,
            args_ver,
            args_codec,
            reply_pid,
            reply_ver,
            reply_codec,
            client_timeout: Duration::from_millis(timeout_ms),
            args_bytes,
            requester_nonce,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn send_ok_now(
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        allow_routed_fallback: bool,
        dest_actor: Option<ActorId>,
        message_id: crate::request::MessageId,
        priority: Priority,
        wire: WireActorRef,
    ) {
        let dest = dest_actor.unwrap_or(ActorId::SPAWN_SERV);
        let exact_resp_len = crate::remote::frame::FRAME_HEADER_LEN
            .saturating_add(24)
            .saturating_add(wire.encoded_len());
        // `CW-B2`: Single-buffer `ResponseOk` encoding symmetric with
        // `RegistryServ` (`W3R2-P1`, `W3R3-B1`): if direct framing or routed
        // `+23 B` wrapping exceeds `max_frame_size`, immediately bounce a
        // compact `ResponseErr(FrameTooLarge)` instead of silently dropping the
        // reply and hanging duplicate/coalesced `remote_spawn` waiters until
        // timeout (while leaving the already-independent `Completed` actor alive).
        if exact_resp_len > sys.config().max_frame_size {
            Self::send_err_now(
                sys,
                peer,
                peer_nonce,
                expected_session_id,
                allow_routed_fallback,
                dest_actor,
                message_id,
                priority,
                ActorError::new(ErrorCode::FrameTooLarge),
            );
            return;
        }
        let mut frame_buf = BytesMut::with_capacity(exact_resp_len);
        let mut enc = EncodeCtx::new(sys);
        match WireFrame::encode_response_ok_in_place(
            &mut frame_buf,
            &mut enc,
            Some(ActorId::SPAWN_SERV),
            dest,
            message_id,
            priority,
            |dst, ctx| {
                ctx.check_additional_budget(dst, wire.encoded_len())?;
                wire.encode_wire(dst);
                Ok(())
            },
        ) {
            Ok(()) => {
                if let Err(err) = sys.remote_manager().send_control_bytes_for_spawn(
                    sys,
                    peer,
                    peer_nonce,
                    expected_session_id,
                    allow_routed_fallback,
                    frame_buf.freeze(),
                ) && err.code == ErrorCode::FrameTooLarge
                {
                    Self::send_err_now(
                        sys,
                        peer,
                        peer_nonce,
                        expected_session_id,
                        allow_routed_fallback,
                        dest_actor,
                        message_id,
                        priority,
                        ActorError::new(ErrorCode::FrameTooLarge),
                    );
                }
            }
            Err(err) => {
                let bounced = if err.code == ErrorCode::FrameTooLarge {
                    ActorError::new(ErrorCode::FrameTooLarge)
                } else {
                    err
                };
                Self::send_err_now(
                    sys,
                    peer,
                    peer_nonce,
                    expected_session_id,
                    allow_routed_fallback,
                    dest_actor,
                    message_id,
                    priority,
                    bounced,
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn send_err_now(
        sys: &ActorSystem,
        peer: NodeId,
        peer_nonce: Option<InstanceNonce>,
        expected_session_id: Option<u64>,
        allow_routed_fallback: bool,
        dest_actor: Option<ActorId>,
        message_id: crate::request::MessageId,
        priority: Priority,
        error: ActorError,
    ) {
        let err_code = error.code;
        let has_msg = error.message.is_some();
        let dest = dest_actor.unwrap_or(ActorId::SPAWN_SERV);
        let frame = WireFrame::ResponseErr(ResponseErrFrame {
            source_actor: Some(ActorId::SPAWN_SERV),
            dest_actor: dest,
            message_id,
            priority,
            error: RequestError::Failed(error),
        });
        // `W3R4-B1`: If a factory error/panic diagnostic string or long
        // factory-name mismatch exceeds `max_frame_size`, retry once with the
        // diagnostic text stripped so the requester receives the exact
        // `ErrorCode` immediately instead of hanging until `remote_spawn` timeout.
        if sys
            .remote_manager()
            .send_control_frame_for_spawn(
                sys,
                peer,
                peer_nonce,
                expected_session_id,
                allow_routed_fallback,
                &frame,
            )
            .is_err()
            && has_msg
        {
            let stripped = WireFrame::ResponseErr(ResponseErrFrame {
                source_actor: Some(ActorId::SPAWN_SERV),
                dest_actor: dest,
                message_id,
                priority,
                error: RequestError::Failed(ActorError::new(err_code)),
            });
            let _ = sys.remote_manager().send_control_frame_for_spawn(
                sys,
                peer,
                peer_nonce,
                expected_session_id,
                allow_routed_fallback,
                &stripped,
            );
        }
    }

    /// Client-side `remote_spawn`: encodes `args`, dispatches to `SpawnServ(id=2)`
    /// (or local `FactoryRegistry` on self-node short-circuit), and atomically
    /// coordinates response reception vs timeout + best-effort `CancelSpawn`!
    pub(crate) async fn remote_spawn<Args, P>(
        sys: &ActorSystem,
        target: RemoteTarget,
        factory_name: &str,
        args: Args,
        timeout: Duration,
    ) -> Result<ActorRef<P>, ActorError>
    where
        Args: SpawnArgs,
        P: RemoteProtocol,
    {
        if timeout.is_zero() {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "remote_spawn timeout must be > 0",
            ));
        }
        if sys.is_shutting_down() {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }

        // Encode spawn arguments upfront (rejecting private ActorRef args immediately!).
        // Start with an empty `BytesMut` so `()` does zero allocations and large
        // payloads reserve their exact size once without a throwaway 64B alloc (`W3R2-P1`).
        let mut args_buf = BytesMut::new();
        let mut enc = EncodeCtx::new(sys);
        args.encode_spawn_args(&mut args_buf, &mut enc)?;
        let args_bytes = args_buf.freeze();

        let deadline = Instant::now().checked_add(timeout);

        // Resolve target node connection bounded by overall `timeout`!
        let connect_fut = async {
            match target {
                RemoteTarget::Node(nid) => Ok::<_, ActorError>((nid, None)),
                RemoteTarget::Connect(cfg) => {
                    let (nid, ep) = sys.remote_manager().connect_resolved(sys, &cfg).await?;
                    Ok((nid, Some(ep)))
                }
                RemoteTarget::Advertised(ep) => {
                    let nid = sys.remote_manager().connect_to_advertised(sys, ep).await?;
                    Ok((nid, Some(ep)))
                }
                RemoteTarget::Host {
                    host,
                    port,
                    transport,
                } => {
                    let (nid, ep) = sys
                        .remote_manager()
                        .connect_to_host(sys, host, port, transport)
                        .await?;
                    Ok((nid, Some(ep)))
                }
            }
        };
        let (peer_node_id, target_ep) = match deadline {
            Some(d) => {
                let remaining_for_connect = d.saturating_duration_since(Instant::now());
                tokio::time::timeout(remaining_for_connect, connect_fut)
                    .await
                    .map_err(|_| {
                        ActorError::with_message(
                            ErrorCode::RequestTimeout,
                            format!(
                                "remote_spawn(`{factory_name}`) connect timed out after {timeout:?}"
                            ),
                        )
                    })??
            }
            None => connect_fut.await?,
        };

        // Self-node short-circuit: invoke local FactoryRegistry directly!
        if peer_node_id == sys.node_id() {
            let spawn_fn = sys
                .remote_manager()
                .spawn_serv()
                .factories
                .lookup_and_validate(
                    factory_name,
                    Args::ARGS_PROTOCOL_ID,
                    Args::ARGS_PROTOCOL_VERSION,
                    Args::ARGS_CODEC_ID,
                    P::PROTOCOL_ID,
                    P::PROTOCOL_VERSION,
                    P::CODEC_ID,
                )?;
            let inst = spawn_fn(sys, args_bytes)?;
            let mut kill_guard = Some(inst.kill_fn);
            struct SelfSpawnKillGuard(Option<Arc<dyn Fn() + Send + Sync>>);
            impl Drop for SelfSpawnKillGuard {
                fn drop(&mut self) {
                    if let Some(kill) = self.0.take() {
                        kill();
                    }
                }
            }
            let mut guard = SelfSpawnKillGuard(kill_guard.take());
            let init_limit = match deadline {
                Some(d) => d
                    .saturating_duration_since(Instant::now())
                    .min(sys.config().remote_spawn_max_init_timeout),
                None => sys.config().remote_spawn_max_init_timeout,
            };
            match tokio::time::timeout(init_limit, inst.ready_rx).await {
                Ok(Ok(Ok(()))) => {
                    // `REM-B20`: Validate concrete Rust protocol type BEFORE
                    // exporting or disarming `SelfSpawnKillGuard` so a
                    // version-compatible but distinct Rust marker type never
                    // leaks a live exported orphan actor!
                    let boxed = (inst.into_any_ref)();
                    let typed = match boxed.downcast::<ActorRef<P>>() {
                        Ok(t) => t,
                        Err(_) => {
                            drop(guard);
                            return Err(ActorError::new(ErrorCode::ProtocolMismatch));
                        }
                    };
                    // When this node has an open listener, export the self-spawned
                    // actor symmetrically so it can be forwarded over the wire or
                    // unpublished just like a cross-node `remote_spawn` result.
                    let export_ep = target_ep
                        .or_else(|| sys.remote_manager().primary_advertised_endpoint())
                        .and_then(|ep| sys.remote_manager().resolve_open_listener(ep));
                    let wire_ep_override = target_ep.filter(|ep| {
                        export_ep.is_some_and(|bound| bound.addr.ip().is_unspecified())
                            && !ep.addr.ip().is_unspecified()
                            && ep.addr.port() != 0
                    });
                    if let Some(ep) = export_ep
                        && let Err(err) = (inst.export_fn)(sys, ep, wire_ep_override)
                    {
                        drop(guard);
                        return Err(err);
                    }
                    guard.0 = None;
                    return Ok(*typed);
                }
                Ok(Ok(Err(failed))) => {
                    guard.0 = None;
                    return Err(spawn_failed_to_actor_error(failed));
                }
                Ok(Err(_)) => {
                    guard.0 = None;
                    return Err(ActorError::new(ErrorCode::RequestReceiverDown));
                }
                Err(_) => {
                    // `guard` drop immediately kills the timed-out local actor.
                    drop(guard);
                    return Err(ActorError::new(ErrorCode::RequestTimeout));
                }
            }
        }

        let mgr = sys.remote_manager();
        // `W2R2-B9`: Single atomic direct-vs-indirect resolution eliminates
        // spurious `NoRouteToReceivingNode` on live direct peers.
        let (direct_conn, peer_nonce) = match mgr.resolve_direct_or_indirect_hop(sys, peer_node_id)
        {
            Some(crate::remote::manager::HopTarget::Direct(conn)) => {
                let nonce = conn.peer_nonce();
                (Some(conn), Some(nonce))
            }
            Some(crate::remote::manager::HopTarget::Indirect(_)) => (None, None),
            None => {
                return Err(ActorError::with_message(
                    ErrorCode::NoRouteToReceivingNode,
                    format!("no active connection or static route to node {peer_node_id}"),
                ));
            }
        };

        let remaining = match deadline {
            Some(d) => {
                let r = d.saturating_duration_since(Instant::now());
                if r.is_zero() {
                    return Err(ActorError::new(ErrorCode::RequestTimeout));
                }
                Some(r)
            }
            None => None,
        };

        // `W3R3-B2`: Validate `factory_name` length and exact total frame size
        // BEFORE acquiring a waiter slot or pre-allocating `req_buf` so
        // oversized requests fail with zero heap allocation and zero slab churn.
        if factory_name.len() > crate::constants::MAX_COLLECTION_LEN {
            return Err(ActorError::with_message(
                ErrorCode::CollectionTooLarge,
                format!(
                    "factory name length {} exceeds MAX_COLLECTION_LEN ({})",
                    factory_name.len(),
                    crate::constants::MAX_COLLECTION_LEN
                ),
            ));
        }
        let exact_frame_len = crate::remote::frame::FRAME_HEADER_LEN
            .saturating_add(46)
            .saturating_add(4)
            .saturating_add(factory_name.len())
            .saturating_add(target_ep.wire_size_hint())
            .saturating_add(48)
            .saturating_add(args_bytes.len());
        if exact_frame_len > sys.config().max_frame_size {
            return Err(ActorError::with_message(
                ErrorCode::FrameTooLarge,
                format!(
                    "SpawnServ request frame size {exact_frame_len} exceeds max_frame_size ({})",
                    sys.config().max_frame_size
                ),
            ));
        }

        let (msg_id, rx) = mgr.system_service_client().register_waiter(
            sys,
            peer_node_id,
            peer_nonce,
            ActorId::SPAWN_SERV,
        )?;
        let remaining_ms = match remaining {
            Some(r) => r.as_millis().max(1).min(u128::from(u64::MAX)) as u64,
            None => u64::MAX,
        };
        // `REM-B20`, `W3R2-B1`, `W3R2-B2`, `W3R2-P1`:
        // 1. Encode the full `Request` wire frame directly into one pre-sized buffer
        //    via `WireFrame::encode_request_in_place` so we eliminate intermediate
        //    `req_payload` + `send_control_frame` copies AND enforce `max_frame_size`
        //    on the true total frame length (preserving `ErrorCode::FrameTooLarge`).
        // 2. Use a fresh `EncodeCtx` and frame opaque `args_bytes` under
        //    `max_frame_size` (NOT `MAX_COLLECTION_LEN`) because inner
        //    `Args::encode_spawn_args` already enforced `MAX_COLLECTION_LEN`.
        let mut req_buf = BytesMut::with_capacity(exact_frame_len);
        let mut req_enc = EncodeCtx::new(sys);
        WireFrame::encode_request_in_place(
            &mut req_buf,
            &mut req_enc,
            Some(ActorId::SPAWN_SERV),
            ActorId::SPAWN_SERV,
            ExportGeneration::INITIAL,
            SPAWN_SERV_PROTOCOL_ID,
            SPAWN_SERV_PROTOCOL_VERSION,
            SPAWN_SERV_CODEC_ID,
            msg_id,
            Priority::High,
            |dst, enc| {
                enc.consume_collection_elements(factory_name.len())?;
                let fname_bytes = 4usize.saturating_add(factory_name.len());
                enc.check_additional_budget(dst, fname_bytes)?;
                crate::codec::wire_buf::put_u32_le(dst, factory_name.len() as u32);
                crate::codec::wire_buf::put_bytes(dst, factory_name.as_bytes());
                target_ep.wire_encode(dst, enc)?;
                Args::ARGS_PROTOCOL_ID.as_u64().wire_encode(dst, enc)?;
                Args::ARGS_PROTOCOL_VERSION.as_u32().wire_encode(dst, enc)?;
                Args::ARGS_CODEC_ID.as_u16().wire_encode(dst, enc)?;
                P::PROTOCOL_ID.as_u64().wire_encode(dst, enc)?;
                P::PROTOCOL_VERSION.as_u32().wire_encode(dst, enc)?;
                P::CODEC_ID.as_u16().wire_encode(dst, enc)?;
                remaining_ms.wire_encode(dst, enc)?;
                let args_wire_bytes = 4usize.saturating_add(args_bytes.len());
                enc.check_additional_budget(dst, args_wire_bytes)?;
                crate::codec::wire_buf::put_u32_le(dst, args_bytes.len() as u32);
                crate::codec::wire_buf::put_bytes(dst, &args_bytes);
                // Embed requester incarnation nonce so routed spawns carry exact
                // transport-independent identity across path switches and restarts (`R08`).
                sys.instance_nonce().as_u64().wire_encode(dst, enc)?;
                Ok(VARIANT_REMOTE_SPAWN)
            },
        )?;
        let encoded_req = req_buf.freeze();

        let sent_routed = direct_conn.is_none();
        if let Some(ref conn) = direct_conn {
            match conn.send_control_bytes_or_return(encoded_req) {
                Ok(()) => {}
                Err((_, returned)) if conn.is_writes_retired() => {
                    mgr.send_control_bytes_or_routed_session(
                        sys,
                        peer_node_id,
                        Some(peer_nonce.expect("direct nonce present")),
                        conn.session_id(),
                        returned,
                    )?;
                }
                Err((err, _)) => {
                    let code = if err == crate::error::SendError::NoRouteToReceivingNode {
                        ErrorCode::NoRouteToReceivingNode
                    } else {
                        ErrorCode::RemoteLinkUnreachable
                    };
                    return Err(ActorError::with_message(
                        code,
                        format!("failed to send remote_spawn request to {peer_node_id}: {err}"),
                    ));
                }
            }
        } else {
            // `W2R3-B13` & `W3R2-B2`: Route pre-encoded bytes directly if a
            // direct link opened after `resolve_direct_or_indirect_hop`, or
            // zero-copy wrap via `split_encoded_for_routed` preserving exact
            // `FrameTooLarge` when routed framing exceeds `max_frame_size`.
            mgr.send_control_bytes_or_routed_session(sys, peer_node_id, None, None, encoded_req)?;
        }

        // ATOMIC coordination (SPEC §15.5): `biased` select guarantees receiving
        // `ResponseOk` immediately disarms the guard and NEVER sends CancelSpawn;
        // external cancellation (`Drop` while armed) cancels the local waiter AND
        // sends best-effort `CancelSpawn` so the remote actor is not leaked!
        struct SpawnWaiterGuard<'a> {
            sys: &'a ActorSystem,
            mgr: &'a crate::remote::manager::RemoteManager,
            peer_node_id: NodeId,
            peer_nonce: Option<InstanceNonce>,
            sent_routed: bool,
            fallback_conn: Option<&'a std::sync::Arc<crate::remote::connection::ConnectionHandle>>,
            msg_id: crate::request::MessageId,
            armed: bool,
        }
        impl SpawnWaiterGuard<'_> {
            fn send_cancel(&self, context: &str) {
                let spawn_id = self.msg_id.as_raw();
                let direct_frame = WireFrame::CancelSpawn { spawn_id };
                // Direct path carries handshake-verified `instance_nonce`.
                // When purely routed (no direct link), send incarnation-tagged
                // `VARIANT_CANCEL_SPAWN` over the static route so the remote
                // `SpawnServ` matches our exact `(peer, Some(nonce), spawn_id)`
                // key regardless of whether a direct link opened mid-flight (`R08`).
                let primary_res = if !self.sent_routed {
                    // `W2R7-B7`: Scope direct cancel frames to the exact `session_id`
                    // so a stale S1 drop after disconnect + same-nonce reconnect never
                    // plants a Cancelled tombstone onto S2.
                    self.mgr.send_control_frame_or_routed_session(
                        self.sys,
                        self.peer_node_id,
                        self.peer_nonce,
                        self.fallback_conn.and_then(|c| c.session_id()),
                        &direct_frame,
                    )
                } else if self
                    .mgr
                    .send_control_frame_to_peer(self.peer_node_id, &direct_frame)
                    .is_ok()
                {
                    Ok(())
                } else {
                    let mut payload = BytesMut::with_capacity(16);
                    crate::codec::wire_buf::write_fixed_with(&mut payload, 16, |w| {
                        w.put_u64_le(spawn_id);
                        w.put_u64_le(self.sys.instance_nonce().as_u64());
                    });
                    let routed_cancel = WireFrame::OneWay(crate::remote::frame::OneWayFrame {
                        source_actor: Some(ActorId::SPAWN_SERV),
                        source_node: None,
                        broadcaster: None,
                        dest_actor: ActorId::SPAWN_SERV,
                        export_gen: ExportGeneration::INITIAL,
                        protocol_id: SPAWN_SERV_PROTOCOL_ID,
                        protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
                        codec_id: SPAWN_SERV_CODEC_ID,
                        variant_id: VARIANT_CANCEL_SPAWN,
                        priority: Priority::High,
                        payload: payload.freeze(),
                    });
                    self.mgr.send_routed_control_frame_only(
                        self.sys,
                        self.peer_node_id,
                        &routed_cancel,
                    )
                };
                if primary_res.is_err()
                    && let Some(conn) = self.fallback_conn
                    && let Err(err) = conn.send_control_frame(&direct_frame)
                {
                    log::warn!(
                        "failed to send CancelSpawn(spawn_id={spawn_id}) to {}{context}: {err}",
                        self.peer_node_id
                    );
                }
            }
        }
        impl Drop for SpawnWaiterGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.send_cancel("");
                }
            }
        }
        let mut waiter_guard = SpawnWaiterGuard {
            sys,
            mgr,
            peer_node_id,
            peer_nonce,
            sent_routed,
            fallback_conn: direct_conn.as_ref(),
            msg_id,
            armed: true,
        };
        let sleep_fut = async move {
            match remaining {
                Some(r) => tokio::time::sleep(r).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(sleep_fut);
        tokio::select! {
            biased;
            res = rx => {
                waiter_guard.armed = false;
                match res {
                    Ok(bytes) => {
                        let mut rd: &[u8] = &bytes;
                        let wire = WireActorRef::decode_wire(&mut rd)?;
                        if !rd.is_empty() {
                            return Err(ActorError::new(ErrorCode::SerializationFailed));
                        }
                        if wire.addr.node_id != peer_node_id {
                            return Err(ActorError::with_message(
                                ErrorCode::ProtocolMismatch,
                                format!(
                                    "SpawnServ on {peer_node_id} returned spoofed actor address {} belonging to another node",
                                    wire.addr
                                ),
                            ));
                        }
                        mgr.resolve_wire_actor_ref::<P>(sys, wire)
                    }
                    Err(err) => Err(err),
                }
            }
            _ = &mut sleep_fut => {
                waiter_guard.armed = false;
                // Best-effort CancelSpawn preserving routed vs direct origin (`G17-BUG-09`).
                waiter_guard.send_cancel(" on timeout");
                Err(ActorError::with_message(
                    ErrorCode::RequestTimeout,
                    format!("remote_spawn(`{factory_name}`) timed out after {timeout:?}"),
                ))
            }
        }
    }

    pub(crate) fn clear_all(&self) {
        self.factories.clear_all();
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear_and_seal();
    }
}

/// RAII cleanup guard ensuring coordinator panic or task abort never leaks
/// active `SpawnServ` table slots, `node_mon_id`, or an exported orphan actor,
/// and ALWAYS notifies BOTH the primary requester AND any coalesced duplicate
/// waiters (`V02-M26`, `REM-B20`, `W3-B3`).
struct CoordinatorCleanupGuard {
    sys: ActorSystem,
    entries: Arc<Mutex<SpawnEntriesState>>,
    key: SpawnKey,
    ingress_session_id: Option<u64>,
    allow_routed_reply: bool,
    source_actor: Option<ActorId>,
    message_id: crate::request::MessageId,
    priority: Priority,
    node_mon_id: crate::id::NodeMonitorId,
    spawned: Option<(ActorId, Arc<dyn Fn() + Send + Sync>)>,
    completed: bool,
}

impl CoordinatorCleanupGuard {
    #[inline]
    fn set_spawned(&mut self, actor_id: ActorId, kill_fn: Arc<dyn Fn() + Send + Sync>) {
        self.spawned = Some((actor_id, kill_fn));
    }

    #[inline]
    fn defuse(&mut self) {
        self.completed = true;
    }
}

impl Drop for CoordinatorCleanupGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.sys.demonitor_node(self.node_mon_id);
        if let Some((actor_id, kill_fn)) = self.spawned.take() {
            let _ = self
                .sys
                .remote_manager()
                .export_table()
                .unpublish_all(&self.sys, actor_id);
            (kill_fn)();
        }
        let extra_waiters = {
            let mut state = self.entries.lock().unwrap_or_else(|p| p.into_inner());
            let should_remove = state.map.get(&self.key).is_some_and(|e| {
                matches!(
                    e.state,
                    SpawnEntryState::Initializing { .. } | SpawnEntryState::ResponsePending { .. }
                )
            });
            if should_remove {
                match state.remove_entry(&self.key).map(|e| e.state) {
                    Some(
                        SpawnEntryState::Initializing { extra_waiters, .. }
                        | SpawnEntryState::ResponsePending { extra_waiters, .. },
                    ) => extra_waiters,
                    _ => Vec::new(),
                }
            } else {
                Vec::new()
            }
        };
        let err = ActorError::with_message(
            ErrorCode::RequestReceiverDown,
            "remote_spawn coordinator aborted unexpectedly",
        );
        SpawnServ::send_err_now(
            &self.sys,
            self.key.peer,
            self.key.peer_nonce,
            self.ingress_session_id,
            self.allow_routed_reply,
            self.source_actor,
            self.message_id,
            self.priority,
            err.clone(),
        );
        for waiter in extra_waiters {
            SpawnServ::send_err_now(
                &self.sys,
                self.key.peer,
                self.key.peer_nonce,
                waiter.ingress_session_id,
                waiter.allow_routed_reply,
                waiter.source_actor,
                waiter.message_id,
                waiter.priority,
                err.clone(),
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_spawn_coordinator(
    sys: ActorSystem,
    entries: Arc<Mutex<SpawnEntriesState>>,
    key: SpawnKey,
    ingress_session_id: Option<u64>,
    allow_routed_reply: bool,
    signature: SpawnSignature,
    source_actor: Option<ActorId>,
    message_id: crate::request::MessageId,
    priority: Priority,
    export_ep: AdvertisedEndpoint,
    wire_ep_override: Option<AdvertisedEndpoint>,
    client_timeout: Duration,
    args_bytes: Bytes,
    factory_fn: ErasedFactoryFn,
    cancel_tx: watch::Sender<Option<ActorError>>,
    mut cancel_rx: watch::Receiver<Option<ActorError>>,
    mut cleanup_guard: CoordinatorCleanupGuard,
) {
    let node_mon_id = cleanup_guard.node_mon_id;

    // Check if already cancelled or shutting down before invoking user factory (`S3-7`)!
    if let Some(err) = cancel_rx.borrow().clone() {
        cleanup_guard.defuse();
        finalize_terminal_err(
            &sys,
            &entries,
            key,
            ingress_session_id,
            allow_routed_reply,
            signature,
            source_actor,
            message_id,
            priority,
            node_mon_id,
            err,
            true,
        );
        return;
    }
    if sys.is_shutting_down() {
        cleanup_guard.defuse();
        finalize_terminal_err(
            &sys,
            &entries,
            key,
            ingress_session_id,
            allow_routed_reply,
            signature,
            source_actor,
            message_id,
            priority,
            node_mon_id,
            ActorError::new(ErrorCode::ActorSystemShutdown),
            true,
        );
        return;
    }

    // Step 1: Synchronously invoke factory & spawn actor (waiting on `on_start`).
    let inst = match factory_fn(&sys, args_bytes) {
        Ok(i) => i,
        Err(err) => {
            cleanup_guard.defuse();
            finalize_terminal_err(
                &sys,
                &entries,
                key,
                ingress_session_id,
                allow_routed_reply,
                signature,
                source_actor,
                message_id,
                priority,
                node_mon_id,
                err,
                false,
            );
            return;
        }
    };

    let actor_id = inst.actor_id;
    let kill_fn = Arc::clone(&inst.kill_fn);
    cleanup_guard.set_spawned(actor_id, Arc::clone(&kill_fn));

    // Step 2: Await `on_start` readiness bounded by `min(client_timeout, max_init_timeout)`!
    // Level-triggered `watch::Receiver::wait_for` guarantees zero lost wakeups
    // even if `CancelSpawn` or requester `NodeDown` raced with `factory_fn`!
    let effective_init_timeout = client_timeout.min(sys.config().remote_spawn_max_init_timeout);
    let init_ok = tokio::select! {
        biased;
        res = cancel_rx.wait_for(|r| r.is_some()) => {
            let err = res
                .ok()
                .and_then(|g| g.clone())
                .unwrap_or_else(|| ActorError::new(ErrorCode::RequestTimeout));
            Err((true, err))
        }
        ready = inst.ready_rx => {
            match ready {
                Ok(Ok(())) => Ok(()),
                Ok(Err(failed)) => Err((false, spawn_failed_to_actor_error(failed))),
                Err(_) => Err((
                    false,
                    ActorError::with_message(
                        ErrorCode::RequestReceiverDown,
                        "remote_spawn actor terminated before completing on_start",
                    ),
                )),
            }
        }
        _ = tokio::time::sleep(effective_init_timeout) => {
            Err((
                true,
                ActorError::with_message(
                    ErrorCode::RequestTimeout,
                    format!("remote_spawn on_start exceeded init timeout {effective_init_timeout:?}"),
                ),
            ))
        }
    };

    if let Err((is_cancel, err)) = init_ok {
        // Kill initializing actor and clean up!
        cleanup_guard.defuse();
        (kill_fn)();
        finalize_terminal_err(
            &sys,
            &entries,
            key,
            ingress_session_id,
            allow_routed_reply,
            signature,
            source_actor,
            message_id,
            priority,
            node_mon_id,
            err,
            is_cancel,
        );
        return;
    }

    // Re-check cancellation right after `on_start` before exporting!
    if let Some(err) = cancel_rx.borrow().clone() {
        cleanup_guard.defuse();
        (kill_fn)();
        finalize_terminal_err(
            &sys,
            &entries,
            key,
            ingress_session_id,
            allow_routed_reply,
            signature,
            source_actor,
            message_id,
            priority,
            node_mon_id,
            err,
            true,
        );
        return;
    }

    // Step 3: Export the ready actor on `export_ep` (without modifying default slot!).
    let wire = match (inst.export_fn)(&sys, export_ep, wire_ep_override) {
        Ok(w) => w,
        Err(err) => {
            cleanup_guard.defuse();
            (kill_fn)();
            finalize_terminal_err(
                &sys,
                &entries,
                key,
                ingress_session_id,
                allow_routed_reply,
                signature,
                source_actor,
                message_id,
                priority,
                node_mon_id,
                err,
                false,
            );
            return;
        }
    };

    // Step 4: Transition `Initializing -> ResponsePending` and flush `ResponseOk`
    //         within `remote_spawn_response_write_timeout` (10s)!
    {
        let mut state = entries.lock().unwrap_or_else(|p| p.into_inner());
        let abort_err = cancel_rx.borrow().clone().or_else(|| {
            (state.closed || sys.is_shutting_down())
                .then(|| ActorError::new(ErrorCode::ActorSystemShutdown))
        });
        if let Some(err) = abort_err {
            drop(state);
            cleanup_guard.defuse();
            let _ = sys
                .remote_manager()
                .export_table()
                .unpublish_all(&sys, actor_id);
            (kill_fn)();
            finalize_terminal_err(
                &sys,
                &entries,
                key,
                ingress_session_id,
                allow_routed_reply,
                signature,
                source_actor,
                message_id,
                priority,
                node_mon_id,
                err,
                true,
            );
            return;
        }
        let extras = match state.map.get_mut(&key).map(|e| &mut e.state) {
            Some(SpawnEntryState::Initializing { extra_waiters, .. }) => {
                std::mem::take(extra_waiters)
            }
            _ => Vec::new(),
        };
        state.insert_entry(
            key,
            Some(signature.clone()),
            SpawnEntryState::ResponsePending {
                wire: wire.clone(),
                cancel_tx: cancel_tx.clone(),
                extra_waiters: extras,
            },
        );
    }

    let mut payload = BytesMut::with_capacity(wire.encoded_len());
    wire.encode_wire(&mut payload);
    let payload_bytes = payload.freeze();
    let resp_frame = WireFrame::ResponseOk(ResponseOkFrame {
        source_actor: Some(ActorId::SPAWN_SERV),
        dest_actor: source_actor.unwrap_or(ActorId::SPAWN_SERV),
        message_id,
        priority,
        payload: payload_bytes.clone(),
    });

    let write_timeout = sys.config().remote_spawn_response_write_timeout;
    let write_deadline = tokio::time::Instant::now().checked_add(write_timeout);
    // `W2R2-B8`: Atomically resolve direct vs indirect hop under a single
    // `peers.read()` lock so we NEVER wrap `WireFrame::Routed` onto a direct
    // link (which `W2-B1` RPF drops) and NEVER fall back to an indirect route
    // when a different live direct incarnation (`peer_nonce` mismatch) exists.
    let write_outcome = match sys
        .remote_manager()
        .resolve_direct_or_indirect_hop(&sys, key.peer)
    {
        Some(crate::remote::manager::HopTarget::Direct(conn)) => {
            let session_mismatch =
                ingress_session_id.is_some_and(|sid| conn.session_id().is_some_and(|cs| cs != sid));
            if key
                .peer_nonce
                .is_some_and(|expected| conn.peer_nonce() != expected)
                || session_mismatch
            {
                Err(ActorError::new(ErrorCode::RemoteLinkUnreachable))
            } else {
                let first = conn
                    .send_control_frame_confirmed_until(&resp_frame, write_timeout, &mut cancel_rx)
                    .await;
                // Only retry on a superseding connection when the retired socket failed
                // with `RemoteLinkUnreachable` (never after `RequestTimeout` / cancel),
                // bounded strictly by the remaining total deadline (`W1R2-B2`, `SM-1b`).
                if matches!(&first, Err(e) if e.code == ErrorCode::RemoteLinkUnreachable)
                    && conn.is_writes_retired()
                    && cancel_rx.borrow().is_none()
                {
                    let rem_timeout = match write_deadline {
                        Some(d) => d.saturating_duration_since(tokio::time::Instant::now()),
                        None => write_timeout,
                    };
                    if !rem_timeout.is_zero()
                        && let Some(next_conn) = sys.remote_manager().get_connection_for_session(
                            key.peer,
                            conn.peer_nonce(),
                            conn.session_id(),
                        )
                        && next_conn.attempt_id() != conn.attempt_id()
                    {
                        next_conn
                            .send_control_frame_confirmed_until(
                                &resp_frame,
                                rem_timeout,
                                &mut cancel_rx,
                            )
                            .await
                    } else {
                        first
                    }
                } else {
                    first
                }
            }
        }
        Some(crate::remote::manager::HopTarget::Indirect(relay_conn)) if allow_routed_reply => {
            let routed_resp = WireFrame::Routed(crate::remote::frame::RoutedFrame {
                origin_node: sys.node_id(),
                final_node: key.peer,
                hop_ttl: sys.config().max_route_hops,
                inner_kind: crate::remote::frame::FrameKind::ResponseOk,
                inner_flags: {
                    let mut fl = crate::remote::frame::frame_flags::HAS_SENDER;
                    if priority.is_high() {
                        fl |= crate::remote::frame::frame_flags::URGENT;
                    }
                    fl
                },
                inner_payload: {
                    let mut inner = BytesMut::with_capacity(24 + payload_bytes.len());
                    crate::codec::wire_buf::write_fixed_with(&mut inner, 24, |w| {
                        w.put_u64_le(ActorId::SPAWN_SERV.as_u64());
                        w.put_u64_le(source_actor.unwrap_or(ActorId::SPAWN_SERV).as_u64());
                        w.put_u64_le(message_id.as_raw());
                    });
                    inner.extend_from_slice(&payload_bytes);
                    inner.freeze()
                },
            });
            let first = relay_conn
                .send_control_frame_confirmed_until(&routed_resp, write_timeout, &mut cancel_rx)
                .await;
            if matches!(&first, Err(e) if e.code == ErrorCode::RemoteLinkUnreachable)
                && relay_conn.is_writes_retired()
                && cancel_rx.borrow().is_none()
            {
                let rem_timeout = match write_deadline {
                    Some(d) => d.saturating_duration_since(tokio::time::Instant::now()),
                    None => write_timeout,
                };
                if !rem_timeout.is_zero()
                    && let Some(next_conn) = sys.remote_manager().get_connection_for_session(
                        relay_conn.peer_node_id(),
                        relay_conn.peer_nonce(),
                        relay_conn.session_id(),
                    )
                    && next_conn.attempt_id() != relay_conn.attempt_id()
                {
                    next_conn
                        .send_control_frame_confirmed_until(
                            &routed_resp,
                            rem_timeout,
                            &mut cancel_rx,
                        )
                        .await
                } else {
                    first
                }
            } else {
                first
            }
        }
        Some(crate::remote::manager::HopTarget::Indirect(_)) | None => {
            Err(ActorError::new(if allow_routed_reply {
                ErrorCode::NoRouteToReceivingNode
            } else {
                ErrorCode::RemoteLinkUnreachable
            }))
        }
    };

    // Always remove requester ownership monitor now!
    cleanup_guard.defuse();
    sys.demonitor_node(node_mon_id);

    match write_outcome {
        Ok(()) => {
            // Transition `ResponsePending -> Completed`! Actor is now INDEPENDENT!
            let extra_waiters = {
                let mut state = entries.lock().unwrap_or_else(|p| p.into_inner());
                let extras = match state.map.get_mut(&key).map(|e| &mut e.state) {
                    Some(SpawnEntryState::ResponsePending { extra_waiters, .. }) => {
                        std::mem::take(extra_waiters)
                    }
                    _ => Vec::new(),
                };
                if !state.closed {
                    state.insert_entry(
                        key,
                        Some(signature),
                        SpawnEntryState::Completed {
                            wire: wire.clone(),
                            finished_at: Instant::now(),
                        },
                    );
                }
                extras
            };
            // Reply to any duplicate SpawnId waiters using EACH waiter's own `MessageId` & session!
            for waiter in extra_waiters {
                SpawnServ::send_ok_now(
                    &sys,
                    key.peer,
                    key.peer_nonce,
                    waiter.ingress_session_id,
                    waiter.allow_routed_reply,
                    waiter.source_actor,
                    waiter.message_id,
                    waiter.priority,
                    wire.clone(),
                );
            }
        }
        Err(err) => {
            // Response write failed, timed out, or cancelled before transport flush ->
            // unpublish + kill undelivered actor and record `Cancelled` tombstone!
            let _ = sys
                .remote_manager()
                .export_table()
                .unpublish_all(&sys, actor_id);
            (kill_fn)();
            let extra_waiters = {
                let mut state = entries.lock().unwrap_or_else(|p| p.into_inner());
                let extras = match state.map.get_mut(&key).map(|e| &mut e.state) {
                    Some(SpawnEntryState::ResponsePending { extra_waiters, .. }) => {
                        std::mem::take(extra_waiters)
                    }
                    _ => Vec::new(),
                };
                if !state.closed {
                    state.insert_entry(
                        key,
                        Some(signature),
                        SpawnEntryState::Cancelled {
                            error: err.clone(),
                            finished_at: Instant::now(),
                        },
                    );
                }
                extras
            };
            SpawnServ::send_err_now(
                &sys,
                key.peer,
                key.peer_nonce,
                ingress_session_id,
                allow_routed_reply,
                source_actor,
                message_id,
                priority,
                err.clone(),
            );
            for waiter in extra_waiters {
                SpawnServ::send_err_now(
                    &sys,
                    key.peer,
                    key.peer_nonce,
                    waiter.ingress_session_id,
                    waiter.allow_routed_reply,
                    waiter.source_actor,
                    waiter.message_id,
                    waiter.priority,
                    err.clone(),
                );
            }
        }
    }
}

fn spawn_failed_to_actor_error(failed: crate::error::SpawnFailed) -> ActorError {
    match failed.reason {
        crate::error::ExitReason::Failed(err) => err,
        crate::error::ExitReason::Kill => ActorError::with_message(
            ErrorCode::RequestReceiverDown,
            "remote_spawn actor killed during on_start",
        ),
        crate::error::ExitReason::UserShutdown => ActorError::new(ErrorCode::ActorSystemShutdown),
        other => ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("remote_spawn on_start failed: {other}"),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn finalize_terminal_err(
    sys: &ActorSystem,
    entries: &Mutex<SpawnEntriesState>,
    key: SpawnKey,
    ingress_session_id: Option<u64>,
    allow_routed_reply: bool,
    signature: SpawnSignature,
    source_actor: Option<ActorId>,
    message_id: crate::request::MessageId,
    priority: Priority,
    node_mon_id: crate::id::NodeMonitorId,
    error: ActorError,
    is_cancel: bool,
) {
    sys.demonitor_node(node_mon_id);
    let extra_waiters = {
        let mut state = entries.lock().unwrap_or_else(|p| p.into_inner());
        let extras = match state.map.get_mut(&key).map(|e| &mut e.state) {
            Some(
                SpawnEntryState::Initializing { extra_waiters, .. }
                | SpawnEntryState::ResponsePending { extra_waiters, .. },
            ) => std::mem::take(extra_waiters),
            _ => Vec::new(),
        };
        if !state.closed {
            let finished_at = Instant::now();
            let next_state = if is_cancel {
                SpawnEntryState::Cancelled {
                    error: error.clone(),
                    finished_at,
                }
            } else {
                SpawnEntryState::Failed {
                    error: error.clone(),
                    finished_at,
                }
            };
            state.insert_entry(key, Some(signature), next_state);
        }
        extras
    };

    SpawnServ::send_err_now(
        sys,
        key.peer,
        key.peer_nonce,
        ingress_session_id,
        allow_routed_reply,
        source_actor,
        message_id,
        priority,
        error.clone(),
    );
    for waiter in extra_waiters {
        SpawnServ::send_err_now(
            sys,
            key.peer,
            key.peer_nonce,
            waiter.ingress_session_id,
            waiter.allow_routed_reply,
            waiter.source_actor,
            waiter.message_id,
            waiter.priority,
            error.clone(),
        );
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::BytesMut;
    use serde::{Deserialize, Serialize};
    use tokio::sync::Notify;
    use tokio::sync::watch;

    use crate::actor::{Actor, Context, HandlerDispatch};
    use crate::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
    use crate::config::{ActorSystemConfig, FactoryOptions, ListenConfig};
    use crate::error::{ActorError, ErrorCode};
    use crate::id::{
        ActorId, ApplicationId, CodecId, DeterministicIdentityGenerator, ExportGeneration,
        ProtocolId, ProtocolVersion, VariantId,
    };
    use crate::mailbox::Priority;
    use crate::protocol::{Payload, Protocol, RequestMessage, SpawnArgs, stable_protocol_id};
    use crate::remote::frame::{RequestFrame, WireFrame};
    use crate::remote::spawn_serv::{
        SPAWN_SERV_CODEC_ID, SPAWN_SERV_PROTOCOL_ID, SPAWN_SERV_PROTOCOL_VERSION,
        VARIANT_REMOTE_SPAWN,
    };
    use crate::request::MessageId;
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::ActorSystem;

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct CounterArgs {
        base: i64,
    }
    impl SpawnArgs for CounterArgs {
        const ARGS_PROTOCOL_ID: ProtocolId = stable_protocol_id("raf.test.s26.counter_args");
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct WrongArgs(u32);
    impl SpawnArgs for WrongArgs {
        const ARGS_PROTOCOL_ID: ProtocolId = stable_protocol_id("raf.test.s26.wrong_args");
    }

    #[derive(Clone, Debug)]
    struct GetVal;

    #[derive(Clone, Debug)]
    enum CounterProto {
        Get(GetVal),
    }

    impl Protocol for CounterProto {
        const WIRE_NAME: &'static str = "raf.test.s26.counter";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::RAF_BINARY;
        type BlockingMessage = Self;
        fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
            match payload {
                Payload::Owned(v) => v,
                Payload::Shared(_) => Self::Get(GetVal),
            }
        }
        fn encode_remote_variant(
            &self,
            dst: &mut BytesMut,
            ctx: &mut EncodeCtx<'_>,
        ) -> Result<VariantId, ActorError> {
            <Self as RemoteProtocol>::encode_variant(self, dst, ctx)
        }
    }

    impl RequestMessage<CounterProto> for GetVal {
        type Reply = i64;
        const VARIANT_ID: VariantId = VariantId::new(1);
        fn into_protocol(self) -> CounterProto {
            CounterProto::Get(self)
        }
        fn decode_remote_reply(
            src: &mut &[u8],
            ctx: &mut DecodeCtx<'_>,
        ) -> Result<i64, ActorError> {
            i64::wire_decode(src, ctx)
        }
    }

    impl RemoteProtocol for CounterProto {
        fn encode_variant(
            _: &Self,
            _: &mut BytesMut,
            _: &mut EncodeCtx<'_>,
        ) -> Result<VariantId, ActorError> {
            Ok(VariantId::new(1))
        }
        fn decode_variant(
            _: VariantId,
            _: &mut &[u8],
            _: &mut DecodeCtx<'_>,
        ) -> Result<Self, ActorError> {
            Ok(Self::Get(GetVal))
        }
        fn encode_reply_for_variant(
            _: VariantId,
            reply: &dyn std::any::Any,
            dst: &mut BytesMut,
            ctx: &mut EncodeCtx<'_>,
        ) -> Result<(), ActorError> {
            let v = reply
                .downcast_ref::<i64>()
                .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?;
            v.wire_encode(dst, ctx)
        }
    }

    struct SpawnGate {
        entered: Arc<AtomicUsize>,
        entered_notify: Arc<Notify>,
        release_rx: watch::Receiver<bool>,
    }

    struct CounterActor {
        val: i64,
        gate: Option<SpawnGate>,
    }

    impl Actor for CounterActor {
        type Protocol = CounterProto;
        async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
            if let Some(ref mut g) = self.gate {
                g.entered.fetch_add(1, Ordering::AcqRel);
                g.entered_notify.notify_one();
                let _ = g.release_rx.wait_for(|&open| open).await;
            }
            Ok(())
        }
    }

    impl HandlerDispatch for CounterActor {
        const IS_SYNC: bool = true;
        fn dispatch_sync(
            &mut self,
            _ctx: &mut Context<Self>,
            payload: Payload<CounterProto>,
            reply: Option<RawReplyRoute>,
        ) {
            if let Payload::Owned(CounterProto::Get(GetVal)) = payload
                && let Some(r) = reply
            {
                r.deliver(self.val);
            }
        }
        async fn dispatch_async(
            &mut self,
            _: &mut Context<Self>,
            _: Payload<CounterProto>,
            _: Option<RawReplyRoute>,
        ) {
        }
    }

    fn sys_node(id: u64, nonce: u64, max_tombstones: usize) -> ActorSystem {
        let cfg = ActorSystemConfig {
            application_id: ApplicationId::new(260),
            node_id_generator: Some(DeterministicIdentityGenerator::new(id, nonce).into_arc()),
            remote_spawn_max_tombstones: max_tombstones,
            remote_spawn_max_init_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        ActorSystem::new(cfg).unwrap()
    }

    #[tokio::test]
    async fn factory_registration_idempotent_spawn_id_and_capacity_eviction() {
        let srv = sys_node(1, 100, 2);
        let cli = sys_node(2, 200, 16);

        let ep_srv = srv
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_f = Arc::clone(&calls);
        srv.register_factory(
            "counter",
            move |args: CounterArgs| {
                calls_f.fetch_add(1, Ordering::Relaxed);
                Ok(CounterActor {
                    val: args.base,
                    gate: None,
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

        // Duplicate register_factory -> AlreadyRegistered!
        assert_eq!(
            srv.register_factory(
                "counter",
                |args: CounterArgs| Ok(CounterActor {
                    val: args.base,
                    gate: None
                }),
                FactoryOptions::default(),
            )
            .unwrap_err()
            .code,
            ErrorCode::AlreadyRegistered
        );

        // Explicit replace_factory succeeds!
        let calls_f2 = Arc::clone(&calls);
        srv.replace_factory(
            "counter",
            move |args: CounterArgs| {
                calls_f2.fetch_add(1, Ordering::Relaxed);
                Ok(CounterActor {
                    val: args.base + 10,
                    gate: None,
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

        // Static Args mismatch -> ProtocolMismatch!
        assert_eq!(
            cli.remote_spawn::<WrongArgs, CounterProto>(
                ep_srv,
                "counter",
                WrongArgs(1),
                Duration::from_secs(2),
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::ProtocolMismatch
        );

        // Unknown factory -> UnknownActor!
        assert_eq!(
            cli.remote_spawn::<CounterArgs, CounterProto>(
                srv.node_id(),
                "no_such_factory",
                CounterArgs { base: 1 },
                Duration::from_secs(2),
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::UnknownActor
        );

        // Duplicate SpawnId idempotency test (sending exact same SpawnId=777 twice!):
        let conn = cli.remote_manager().get_connection(srv.node_id()).unwrap();
        let mut args_buf = BytesMut::new();
        let mut enc = EncodeCtx::new(&cli);
        CounterArgs { base: 32 }
            .encode_spawn_args(&mut args_buf, &mut enc)
            .unwrap();
        let mut payload = BytesMut::new();
        "counter"
            .to_owned()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        Some(ep_srv).wire_encode(&mut payload, &mut enc).unwrap();
        CounterArgs::ARGS_PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_CODEC_ID
            .as_u16()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        CounterProto::CODEC_ID
            .as_u16()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        2000u64.wire_encode(&mut payload, &mut enc).unwrap();
        args_buf
            .freeze()
            .wire_encode(&mut payload, &mut enc)
            .unwrap();
        let raw_payload = payload.freeze();

        let before = calls.load(Ordering::Relaxed);
        let dup_frame = WireFrame::Request(RequestFrame {
            source_actor: Some(ActorId::SPAWN_SERV),
            dest_actor: ActorId::SPAWN_SERV,
            export_gen: ExportGeneration::INITIAL,
            protocol_id: SPAWN_SERV_PROTOCOL_ID,
            protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
            codec_id: SPAWN_SERV_CODEC_ID,
            variant_id: VARIANT_REMOTE_SPAWN,
            message_id: MessageId::from_raw(777),
            priority: Priority::High,
            payload: raw_payload.clone(),
        });
        conn.send_control_frame(&dup_frame).unwrap();
        conn.send_control_frame(&dup_frame).unwrap();
        // Deterministic FIFO barrier guarantees server reader processed both frames (`W3-TEST`).
        conn.measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("FIFO ping barrier after duplicate SpawnId");
        tokio::time::timeout(Duration::from_secs(2), async {
            while calls.load(Ordering::Acquire) - before < 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("initial SpawnId=777 factory invocation must run");
        conn.measure_ping_rtt(Duration::from_secs(2))
            .await
            .expect("second FIFO ping barrier");
        assert_eq!(
            calls.load(Ordering::Acquire) - before,
            1,
            "duplicate SpawnId MUST invoke factory at most once!"
        );

        // Capacity saturation test (`max_tombstones = 2`):
        // Register a gated slow factory, launch 2 active spawns filling both slots ->
        // 3rd spawn MUST fail immediately with `SpawnCapacityExceeded` (NEVER evicting active!)
        let entered = Arc::new(AtomicUsize::new(0));
        let entered_notify = Arc::new(Notify::new());
        let (release_tx, release_rx) = watch::channel(false);
        let entered_f = Arc::clone(&entered);
        let entered_notify_f = Arc::clone(&entered_notify);
        srv.register_factory(
            "gated",
            move |args: CounterArgs| {
                Ok(CounterActor {
                    val: args.base,
                    gate: Some(SpawnGate {
                        entered: Arc::clone(&entered_f),
                        entered_notify: Arc::clone(&entered_notify_f),
                        release_rx: release_rx.clone(),
                    }),
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

        let s1 = tokio::spawn({
            let c = cli.clone();
            let nid = srv.node_id();
            async move {
                c.remote_spawn::<CounterArgs, CounterProto>(
                    nid,
                    "gated",
                    CounterArgs { base: 1 },
                    Duration::from_secs(5),
                )
                .await
            }
        });
        let s2 = tokio::spawn({
            let c = cli.clone();
            let nid = srv.node_id();
            async move {
                c.remote_spawn::<CounterArgs, CounterProto>(
                    nid,
                    "gated",
                    CounterArgs { base: 2 },
                    Duration::from_secs(5),
                )
                .await
            }
        });
        // Deterministic barrier: wait until BOTH spawns have entered `on_start`
        // (eliminates 60ms sleep race and `notify_waiters()` lost-wakeup hazard!).
        tokio::time::timeout(Duration::from_secs(3), async {
            while entered.load(Ordering::Acquire) < 2 {
                let notified = entered_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if entered.load(Ordering::Acquire) >= 2 {
                    break;
                }
                notified.await;
            }
        })
        .await
        .expect("both gated spawns must enter on_start");

        let cap_err = cli
            .remote_spawn::<CounterArgs, CounterProto>(
                srv.node_id(),
                "gated",
                CounterArgs { base: 3 },
                Duration::from_secs(5),
            )
            .await
            .expect_err("saturated active spawns must return SpawnCapacityExceeded");
        assert_eq!(cap_err.code, ErrorCode::SpawnCapacityExceeded);

        // Level-triggered watch release -> s1 and s2 succeed; then a 4th spawn evicts oldest Completed tombstone!
        release_tx.send(true).unwrap();
        let a1 = s1.await.unwrap().expect("s1 ok");
        let a2 = s2.await.unwrap().expect("s2 ok");
        let ac = cli.async_client();
        assert_eq!(
            ac.mail(GetVal)
                .request(&a1, Duration::from_secs(2))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            ac.mail(GetVal)
                .request(&a2, Duration::from_secs(2))
                .await
                .unwrap(),
            2
        );

        let a4 = cli
            .remote_spawn::<CounterArgs, CounterProto>(
                srv.node_id(),
                "counter",
                CounterArgs { base: 32 },
                Duration::from_secs(2),
            )
            .await
            .expect("evicting completed tombstone allows new spawn");
        assert_eq!(
            ac.mail(GetVal)
                .request(&a4, Duration::from_secs(2))
                .await
                .unwrap(),
            42
        );
        assert!(srv.remote_manager().spawn_serv().entry_count() <= 2);

        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn r08_spawn_serv_identity_blocks_cross_incarnation_cancel_and_seeds_service_ids() {
        use super::{
            SPAWN_SERV_CODEC_ID, SPAWN_SERV_PROTOCOL_ID, SPAWN_SERV_PROTOCOL_VERSION,
            SpawnEntryState, SpawnKey, SpawnServ, VARIANT_REMOTE_SPAWN,
        };
        use crate::id::{ActorId, ExportGeneration, InstanceNonce, NodeId};
        use crate::mailbox::Priority;
        use crate::remote::AdvertisedEndpoint;
        use crate::remote::frame::RequestFrame;
        use crate::remote::registry_serv::SystemServiceClient;
        use crate::request::pending::SlotGenSlab;
        use tokio::sync::watch;

        // 1. Independent `SystemServiceClient` instances with distinct `InstanceNonce`s
        //    allocate disjoint initial `MessageId` / `SpawnId`s (`R08`).
        let sys1 = ActorSystem::new(crate::ActorSystemConfig {
            allow_indirect_routing: true,
            node_id_generator: Some(
                crate::id::DeterministicIdentityGenerator::new(300, 100).into_arc(),
            ),
            ..Default::default()
        })
        .unwrap();
        let sys2 = ActorSystem::new(crate::ActorSystemConfig {
            allow_indirect_routing: true,
            node_id_generator: Some(
                crate::id::DeterministicIdentityGenerator::new(300, 200).into_arc(),
            ),
            ..Default::default()
        })
        .unwrap();
        let c1 = SystemServiceClient::with_nonce(sys1.instance_nonce());
        let c2 = SystemServiceClient::with_nonce(sys2.instance_nonce());
        let (id1, _r1) = c1
            .register_waiter(&sys1, NodeId::new(900), None, ActorId::SPAWN_SERV)
            .unwrap();
        let (id2, _r2) = c2
            .register_waiter(&sys2, NodeId::new(900), None, ActorId::SPAWN_SERV)
            .unwrap();
        assert_ne!(
            id1, id2,
            "R08: distinct incarnations must not start with identical service MessageId"
        );

        // 2. Exact `G17-recheck` R08 white-box proof: even if a raw numeric
        //    `spawn_id` collides, a direct cancel with `Some(nonce=200)` MUST
        //    NOT cancel an existing routed `(peer, None, id)` OR `(peer, Some(100), id)`.
        let a = SlotGenSlab::<()>::new(0).insert(()).unwrap().as_raw();
        let b = SlotGenSlab::<()>::new(0).insert(()).unwrap().as_raw();
        assert_eq!(a, b);
        let serv = SpawnServ::new();
        let peer = NodeId::new(300);

        let (tx_legacy, rx_legacy) = watch::channel(None);
        let (tx_old, rx_old) = watch::channel(None);
        {
            let mut state = serv.entries.lock().unwrap();
            state.insert_entry(
                SpawnKey {
                    peer,
                    peer_nonce: None,
                    spawn_id: a,
                },
                None,
                SpawnEntryState::Initializing {
                    cancel_tx: tx_legacy,
                    extra_waiters: vec![],
                },
            );
            state.insert_entry(
                SpawnKey {
                    peer,
                    peer_nonce: Some(InstanceNonce::new(100)),
                    spawn_id: a,
                },
                None,
                SpawnEntryState::Initializing {
                    cancel_tx: tx_old,
                    extra_waiters: vec![],
                },
            );
        }

        // Different incarnation `nonce=200` MUST NOT cancel either entry!
        serv.handle_cancel_spawn(&sys1, peer, Some(InstanceNonce::new(200)), b);
        assert!(
            rx_legacy.borrow().is_none(),
            "R08: incarnation 200 must never cancel legacy routed entry (peer_nonce=None)"
        );
        assert!(
            rx_old.borrow().is_none(),
            "R08: incarnation 200 must never cancel incarnation 100 entry"
        );

        // Same incarnation `nonce=100` DOES cancel its exact entry!
        serv.handle_cancel_spawn(&sys1, peer, Some(InstanceNonce::new(100)), b);
        assert!(
            rx_old.borrow().is_some(),
            "R08: matching incarnation 100 must cancel its exact entry"
        );
        assert!(
            rx_legacy.borrow().is_none(),
            "R08: cancelling incarnation 100 must leave legacy None entry untouched"
        );

        // 3. Early cancel tombstone for `(peer, Some(100), early_id)` blocks a
        //    late routed `remote_spawn` carrying `requester_nonce = 100` without
        //    ever invoking the factory!
        let srv_early = ActorSystem::new(crate::ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        })
        .unwrap();
        srv_early
            .open(crate::ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let factory_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fc = Arc::clone(&factory_calls);
        srv_early
            .register_factory::<CounterArgs, CounterActor, _>(
                "early_cancel_probe",
                move |args| {
                    fc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(CounterActor {
                        val: args.base,
                        gate: None,
                    })
                },
                FactoryOptions::default(),
            )
            .unwrap();

        let early_mid = crate::request::MessageId::pack(7, 0, 99);
        let early_nonce = InstanceNonce::new(100);
        srv_early.remote_manager().spawn_serv().handle_cancel_spawn(
            &srv_early,
            peer,
            Some(early_nonce),
            early_mid.as_raw(),
        );

        // Build late routed SpawnServ request carrying trailing `requester_nonce = 100`.
        let mut args_buf = BytesMut::new();
        let mut enc = EncodeCtx::new(&srv_early);
        CounterArgs { base: 1 }
            .encode_spawn_args(&mut args_buf, &mut enc)
            .unwrap();
        let mut req_payload = BytesMut::new();
        "early_cancel_probe"
            .to_owned()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        Option::<AdvertisedEndpoint>::None
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        1_000u64.wire_encode(&mut req_payload, &mut enc).unwrap();
        args_buf
            .freeze()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        early_nonce
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();

        srv_early
            .remote_manager()
            .spawn_serv()
            .handle_inbound_request(
                &srv_early,
                peer,
                None, // arrived routed!
                None,
                None,
                RequestFrame {
                    source_actor: Some(ActorId::SPAWN_SERV),
                    dest_actor: ActorId::SPAWN_SERV,
                    export_gen: ExportGeneration::INITIAL,
                    protocol_id: SPAWN_SERV_PROTOCOL_ID,
                    protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
                    codec_id: SPAWN_SERV_CODEC_ID,
                    variant_id: VARIANT_REMOTE_SPAWN,
                    message_id: early_mid,
                    priority: Priority::High,
                    payload: req_payload.freeze(),
                },
            );
        tokio::task::yield_now().await;
        assert_eq!(
            factory_calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "R08: early direct CancelSpawn tombstone must prevent late routed SpawnServ request from running factory"
        );

        drop(_r1);
        drop(_r2);
        srv_early.shutdown().await.unwrap();
        sys1.shutdown().await.unwrap();
        sys2.shutdown().await.unwrap();
    }

    #[test]
    fn r3_factory_registry_clear_all_seals_against_late_registration() {
        let reg = super::FactoryRegistry::new();
        reg.clear_all();
        let err = reg
            .register::<CounterArgs, CounterActor, _>(
                "late_factory".to_owned(),
                |args| {
                    Ok(CounterActor {
                        val: args.base,
                        gate: None,
                    })
                },
                crate::config::FactoryOptions::default(),
                false,
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ActorSystemShutdown);
    }

    /// `W2R4-B9`: `SpawnServ::handle_inbound_request` MUST register its requester
    /// `node_mon_id` SYNCHRONOUSLY before spawning `run_spawn_coordinator`, so an
    /// immediate disconnect followed by a same-`InstanceNonce` reconnect before the
    /// spawned coordinator task is ever polled cancels the spawn cleanly with ZERO
    /// leaked independent orphan actor (SPEC §15.5 A+).
    #[tokio::test]
    async fn w2r4_b9_spawn_serv_registers_node_monitor_before_first_poll() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::AdvertisedEndpoint;
        use crate::codec::{EncodeCtx, WireEncode};
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::remote::frame::RequestFrame;

        // Attach `srv` to the current-thread `#[tokio::test]` runtime so
        // `handle_inbound_request`'s spawned coordinator task CANNOT execute
        // its first poll until we explicitly yield/await — deterministically
        // reproducing the synchronous reader-loop RST + `on_connection_closed`
        // + same-`InstanceNonce` reconnect interleaving!
        let srv = ActorSystem::with_handle(
            tokio::runtime::Handle::current(),
            ActorSystemConfig::default(),
        )
        .unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let fc = Arc::clone(&factory_calls);
        srv.register_factory::<CounterArgs, CounterActor, _>(
            "w2r4_b9_orphan_guard",
            move |args| {
                fc.fetch_add(1, Ordering::SeqCst);
                Ok(CounterActor {
                    val: args.base,
                    gate: None,
                })
            },
            crate::config::FactoryOptions::default(),
        )
        .unwrap();

        let ep_srv = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let _ = cli.connect(ConnectConfig::tcp(ep_srv.addr)).await.unwrap();

        // Wait until `srv` has installed the inbound connection from `cli`.
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while srv.remote_manager().get_connection(cli.node_id()).is_none()
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let conn_srv_to_cli = srv
            .remote_manager()
            .get_connection(cli.node_id())
            .expect("srv connected to cli");
        let cli_nonce = conn_srv_to_cli.peer_nonce();
        let cli_node = cli.node_id();

        let mut enc = EncodeCtx::new(&cli);
        let mut args_buf = BytesMut::new();
        CounterArgs { base: 7 }
            .encode_spawn_args(&mut args_buf, &mut enc)
            .unwrap();
        let mut req_payload = BytesMut::new();
        "w2r4_b9_orphan_guard"
            .to_owned()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        Option::<AdvertisedEndpoint>::None
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        5_000u64.wire_encode(&mut req_payload, &mut enc).unwrap();
        args_buf
            .freeze()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        cli_nonce
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();

        let spawn_mid = MessageId::from_raw(909_091);
        let baseline_monitors = srv.remote_manager().node_monitor_count_for_test(cli_node);
        // Dispatch `handle_inbound_request` synchronously AND immediately disconnect
        // WITHOUT yielding first — simulating TCP RST right behind the request frame!
        srv.remote_manager().spawn_serv().handle_inbound_request(
            &srv,
            cli_node,
            Some(cli_nonce),
            None,
            conn_srv_to_cli.session_id(),
            RequestFrame {
                source_actor: Some(ActorId::SPAWN_SERV),
                dest_actor: ActorId::SPAWN_SERV,
                export_gen: ExportGeneration::INITIAL,
                protocol_id: SPAWN_SERV_PROTOCOL_ID,
                protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
                codec_id: SPAWN_SERV_CODEC_ID,
                variant_id: VARIANT_REMOTE_SPAWN,
                message_id: spawn_mid,
                priority: Priority::High,
                payload: req_payload.freeze(),
            },
        );
        // Monitor MUST ALREADY be registered synchronously BEFORE any `.await`!
        assert_eq!(
            srv.remote_manager().node_monitor_count_for_test(cli_node),
            baseline_monitors + 1,
            "W2R4-B9: SpawnServ must register node_mon_id synchronously before spawning coordinator"
        );

        // Immediately invoke `on_connection_closed` synchronously BEFORE
        // yielding to the spawned coordinator task (matching `run_reader_loop`
        // exiting on TCP RST right behind the request frame), then reconnect
        // the EXACT SAME `cli` (same `InstanceNonce`)!
        conn_srv_to_cli.close();
        srv.remote_manager().on_connection_closed_for_test(
            &srv,
            cli_node,
            conn_srv_to_cli.attempt_id(),
            ActorError::new(ErrorCode::RemoteLinkUnreachable),
        );
        // Reconnect same client (same `InstanceNonce`)!
        let _ = cli.connect(ConnectConfig::tcp(ep_srv.addr)).await.unwrap();
        // Wait for the coordinator task to run and finish cleanly.
        let dl_done = tokio::time::Instant::now() + Duration::from_secs(2);
        while srv.remote_manager().node_monitor_count_for_test(cli_node) > baseline_monitors
            && tokio::time::Instant::now() < dl_done
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Also yield a bit to confirm `factory_fn` is never invoked.
        tokio::task::yield_now().await;
        // Factory MUST NOT have spawned an independent orphan actor!
        assert_eq!(
            factory_calls.load(Ordering::SeqCst),
            0,
            "W2R4-B9: immediate disconnect + same-nonce reconnect must cancel spawn with zero orphan actors"
        );
        assert_eq!(
            srv.remote_manager().export_table().exported_actor_count(),
            0
        );

        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    /// `W2R5-B8`: A `SpawnServ` request pipelined on a superseded/draining socket
    /// whose `session_id` belongs to the pre-disconnect session MUST be cancelled
    /// with ZERO orphan actors even after `on_connection_closed` + reconnect by
    /// the EXACT SAME client with the EXACT SAME `InstanceNonce`!
    #[tokio::test]
    async fn w2r5_b8_stale_session_same_nonce_reconnect_cancels_spawn_zero_orphans() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::AdvertisedEndpoint;
        use crate::codec::{EncodeCtx, WireEncode};
        use crate::config::{ActorSystemConfig, ConnectConfig, ListenConfig};
        use crate::remote::frame::RequestFrame;

        let srv = ActorSystem::with_handle(
            tokio::runtime::Handle::current(),
            ActorSystemConfig::default(),
        )
        .unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let fc = Arc::clone(&factory_calls);
        srv.register_factory::<CounterArgs, CounterActor, _>(
            "w2r5_b8_session_guard",
            move |args| {
                fc.fetch_add(1, Ordering::SeqCst);
                Ok(CounterActor {
                    val: args.base,
                    gate: None,
                })
            },
            crate::config::FactoryOptions::default(),
        )
        .unwrap();

        let ep_srv = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let _ = cli.connect(ConnectConfig::tcp(ep_srv.addr)).await.unwrap();
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while srv.remote_manager().get_connection(cli.node_id()).is_none()
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let conn1 = srv
            .remote_manager()
            .get_connection(cli.node_id())
            .expect("initial connection installed");
        let old_session_id = conn1.session_id().expect("real connection has session_id");
        let cli_nonce = conn1.peer_nonce();
        let cli_node = cli.node_id();

        // Simulate conn_winner dropping and the EXACT SAME client (same InstanceNonce!)
        // reconnecting BEFORE a delayed request from superseded `conn_loser` reaches
        // `SpawnServ::handle_inbound_request`!
        conn1.close();
        srv.remote_manager().on_connection_closed_for_test(
            &srv,
            cli_node,
            conn1.attempt_id(),
            ActorError::new(ErrorCode::RemoteLinkUnreachable),
        );
        // Wait for `cli` to observe TCP EOF and clear its stale peer entry so
        // `cli.connect(...)` opens a fresh TCP connection (still same `InstanceNonce`).
        let dl_cli = tokio::time::Instant::now() + Duration::from_secs(2);
        while cli.remote_manager().get_connection(srv.node_id()).is_some()
            && tokio::time::Instant::now() < dl_cli
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = cli.connect(ConnectConfig::tcp(ep_srv.addr)).await.unwrap();
        let dl2 = tokio::time::Instant::now() + Duration::from_secs(2);
        while srv
            .remote_manager()
            .get_connection(cli_node)
            .is_none_or(|c| c.attempt_id() == conn1.attempt_id())
            && tokio::time::Instant::now() < dl2
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let conn2 = srv
            .remote_manager()
            .get_connection(cli_node)
            .expect("reconnected session installed");
        assert_eq!(
            conn2.peer_nonce(),
            cli_nonce,
            "same InstanceNonce reconnect"
        );
        assert_ne!(
            conn2.session_id(),
            Some(old_session_id),
            "W2R5-B8: reconnect after disconnect MUST allocate a strictly new session_id"
        );

        let mut enc = EncodeCtx::new(&cli);
        let mut args_buf = BytesMut::new();
        CounterArgs { base: 9 }
            .encode_spawn_args(&mut args_buf, &mut enc)
            .unwrap();
        let mut req_payload = BytesMut::new();
        "w2r5_b8_session_guard"
            .to_owned()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        Option::<AdvertisedEndpoint>::None
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        5_000u64.wire_encode(&mut req_payload, &mut enc).unwrap();
        args_buf
            .freeze()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        cli_nonce
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();

        let baseline_monitors = srv.remote_manager().node_monitor_count_for_test(cli_node);
        // Dispatch delayed request carrying `Some(old_session_id)` against the active
        // same-nonce reconnected session `conn2`!
        srv.remote_manager().spawn_serv().handle_inbound_request(
            &srv,
            cli_node,
            Some(cli_nonce),
            None,
            Some(old_session_id),
            RequestFrame {
                source_actor: Some(ActorId::SPAWN_SERV),
                dest_actor: ActorId::SPAWN_SERV,
                export_gen: ExportGeneration::INITIAL,
                protocol_id: SPAWN_SERV_PROTOCOL_ID,
                protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
                codec_id: SPAWN_SERV_CODEC_ID,
                variant_id: VARIANT_REMOTE_SPAWN,
                message_id: MessageId::from_raw(909_092),
                priority: Priority::High,
                payload: req_payload.freeze(),
            },
        );
        let dl_done = tokio::time::Instant::now() + Duration::from_secs(2);
        while srv.remote_manager().node_monitor_count_for_test(cli_node) > baseline_monitors
            && tokio::time::Instant::now() < dl_done
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::task::yield_now().await;
        assert_eq!(
            factory_calls.load(Ordering::SeqCst),
            0,
            "W2R5-B8: stale session_id must cancel spawn immediately even across same-InstanceNonce reconnect"
        );
        assert_eq!(
            srv.remote_manager().export_table().exported_actor_count(),
            0
        );

        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    /// `W2R6-B3` & `S3-7` deterministic `SpawnServ` regressions:
    /// 1. `W2R6-B3`: Routed `SpawnServ::handle_inbound_request` arriving over a
    ///    stale relay `session_id` MUST cancel synchronously after registering
    ///    `node_mon_id`, spawning ZERO orphan actors.
    /// 2. `S3-7`: `SpawnServ::clear_all()` seals `entries` permanently so late
    ///    `handle_cancel_spawn` / `handle_inbound_request` can NEVER re-insert
    ///    entries after shutdown.
    #[tokio::test]
    async fn w2r6_b3_s3_7_routed_stale_relay_and_clear_all_seal() {
        use crate::config::ConnectConfig;
        use crate::remote::AdvertisedEndpoint;

        let cfg = ActorSystemConfig {
            allow_indirect_routing: true,
            ..Default::default()
        };
        let srv = ActorSystem::new(cfg.clone()).unwrap();
        let relay = ActorSystem::new(cfg.clone()).unwrap();
        let cli = ActorSystem::new(cfg).unwrap();

        let ep_srv = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_relay = relay
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let _ = relay
            .connect(ConnectConfig::tcp(ep_srv.addr))
            .await
            .unwrap();
        let _ = cli
            .connect(ConnectConfig::tcp(ep_relay.addr))
            .await
            .unwrap();
        srv.add_route(cli.node_id(), relay.node_id()).unwrap();
        cli.add_route(srv.node_id(), relay.node_id()).unwrap();

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&factory_calls);
        srv.register_factory::<CounterArgs, CounterActor, _>(
            "w2r6_routed_probe",
            move |args| {
                calls_c.fetch_add(1, Ordering::SeqCst);
                Ok(CounterActor {
                    val: args.base,
                    gate: None,
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

        let conn_srv_relay = srv
            .remote_manager()
            .get_connection(relay.node_id())
            .expect("srv -> relay conn");
        let stale_relay_sid = conn_srv_relay.session_id().unwrap().wrapping_add(777);

        let mut args_buf = BytesMut::new();
        let mut enc = EncodeCtx::new(&srv);
        CounterArgs { base: 7 }
            .encode_spawn_args(&mut args_buf, &mut enc)
            .unwrap();
        let mut req_payload = BytesMut::new();
        "w2r6_routed_probe"
            .to_owned()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        Option::<AdvertisedEndpoint>::None
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterArgs::ARGS_CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_ID
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::PROTOCOL_VERSION
            .as_u32()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        CounterProto::CODEC_ID
            .as_u16()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        2_000u64.wire_encode(&mut req_payload, &mut enc).unwrap();
        args_buf
            .freeze()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        cli.instance_nonce()
            .as_u64()
            .wire_encode(&mut req_payload, &mut enc)
            .unwrap();
        let payload_bytes = req_payload.freeze();

        // ── 1. `W2R6-B3`: Routed SpawnServ request with stale relay session_id
        //    MUST cancel immediately without invoking the user factory!
        let baseline_mons = srv
            .remote_manager()
            .node_monitor_count_for_test(cli.node_id());
        srv.remote_manager().spawn_serv().handle_inbound_request(
            &srv,
            cli.node_id(),
            None,
            Some((
                relay.node_id(),
                conn_srv_relay.peer_nonce(),
                Some(stale_relay_sid),
            )),
            None,
            RequestFrame {
                source_actor: Some(ActorId::SPAWN_SERV),
                dest_actor: ActorId::SPAWN_SERV,
                export_gen: ExportGeneration::INITIAL,
                protocol_id: SPAWN_SERV_PROTOCOL_ID,
                protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
                codec_id: SPAWN_SERV_CODEC_ID,
                variant_id: VARIANT_REMOTE_SPAWN,
                message_id: MessageId::from_raw(960_001),
                priority: Priority::High,
                payload: payload_bytes.clone(),
            },
        );
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while srv
            .remote_manager()
            .node_monitor_count_for_test(cli.node_id())
            > baseline_mons
            && tokio::time::Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::task::yield_now().await;
        assert_eq!(
            factory_calls.load(Ordering::SeqCst),
            0,
            "W2R6-B3: stale routed relay session_id must cancel SpawnServ without invoking factory"
        );
        assert_eq!(
            srv.remote_manager().export_table().exported_actor_count(),
            0
        );

        // ── 2. `S3-7`: `SpawnServ::clear_all()` seals `entries` permanently!
        srv.remote_manager().spawn_serv().clear_all();
        assert_eq!(srv.remote_manager().spawn_serv().entry_count(), 0);
        srv.remote_manager().spawn_serv().handle_cancel_spawn(
            &srv,
            cli.node_id(),
            Some(cli.instance_nonce()),
            960_002,
        );
        srv.remote_manager().spawn_serv().handle_inbound_request(
            &srv,
            cli.node_id(),
            Some(cli.instance_nonce()),
            None,
            None,
            RequestFrame {
                source_actor: Some(ActorId::SPAWN_SERV),
                dest_actor: ActorId::SPAWN_SERV,
                export_gen: ExportGeneration::INITIAL,
                protocol_id: SPAWN_SERV_PROTOCOL_ID,
                protocol_version: SPAWN_SERV_PROTOCOL_VERSION,
                codec_id: SPAWN_SERV_CODEC_ID,
                variant_id: VARIANT_REMOTE_SPAWN,
                message_id: MessageId::from_raw(960_003),
                priority: Priority::High,
                payload: payload_bytes,
            },
        );
        assert_eq!(
            srv.remote_manager().spawn_serv().entry_count(),
            0,
            "S3-7: SpawnServ::clear_all() must seal entries against late inserts"
        );

        cli.shutdown().await.unwrap();
        relay.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w3_rem_b20_rem_p5_w3_b3_encode_budget_downcast_guard_panic_and_fifo_eviction() {
        use super::{
            CoordinatorCleanupGuard, DuplicateSpawnWaiter, SpawnEntriesState, SpawnEntryState,
            SpawnKey,
        };
        use crate::actor::lifecycle::allocate_node_monitor_id;
        use crate::codec::{DecodeCtx, EncodeCtx, WireDecode, WireEncode};
        use crate::config::{ActorSystemConfig, FactoryOptions, ListenConfig};
        use crate::error::{ActorError, ErrorCode};
        use crate::id::{ActorId, CodecId, NodeId, ProtocolId, ProtocolVersion, VariantId};
        use crate::mailbox::Priority;
        use crate::protocol::{Payload, Protocol, SpawnArgs, stable_protocol_id};
        use crate::request::MessageId;
        use crate::request::promise::RawReplyRoute;
        use bytes::{Bytes, BytesMut};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::sync::watch;

        // ── 1. `REM-B20①` + `REM-P5`: 600 KiB `Bytes` SpawnArgs succeeds under default
        //       `max_collection_elements = 1_000_000` (no double deduction) and slices zero-copy!
        #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
        struct LargeBlobArgs {
            #[serde(skip)]
            blob: Bytes,
        }
        impl SpawnArgs for LargeBlobArgs {
            const ARGS_PROTOCOL_ID: ProtocolId = stable_protocol_id("raf.test.w3.large_blob_args");
            const ARGS_CODEC_ID: CodecId = CodecId::RAF_BINARY;
            fn encode_spawn_args(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                self.blob.wire_encode(dst, ctx)
            }
            fn decode_spawn_args(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self {
                    blob: Bytes::wire_decode(src, ctx)?,
                })
            }
        }

        let srv = sys_node(31, 3100, 16);
        let cli = sys_node(32, 3200, 16);
        let ep_srv = srv
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let observed_len = Arc::new(AtomicUsize::new(0));
        let observed_len_f = Arc::clone(&observed_len);
        srv.register_factory(
            "large_blob",
            move |args: LargeBlobArgs| {
                observed_len_f.store(args.blob.len(), Ordering::Release);
                Ok(CounterActor {
                    val: args.blob.len() as i64,
                    gate: None,
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

        let big_payload = Bytes::from(vec![0x5Au8; 600 * 1024]);
        let spawned = cli
            .remote_spawn::<LargeBlobArgs, CounterProto>(
                ep_srv,
                "large_blob",
                LargeBlobArgs { blob: big_payload },
                Duration::from_secs(5),
            )
            .await
            .expect("REM-B20①: 600 KiB SpawnArgs must NOT double-deduct max_collection_elements");
        assert_eq!(observed_len.load(Ordering::Acquire), 600 * 1024);
        assert_eq!(
            cli.async_client()
                .mail(GetVal)
                .request(&spawned, Duration::from_secs(2))
                .await
                .unwrap(),
            (600 * 1024) as i64
        );
        drop(spawned);

        // ── 2. `REM-B20②`: Self-node `remote_spawn` with matching wire tuple but distinct
        //       Rust protocol marker type fails `downcast` BEFORE exporting or disarming kill guard!
        #[derive(Clone, Debug)]
        enum ShadowCounterProto {
            Get(GetVal),
        }
        impl Protocol for ShadowCounterProto {
            const WIRE_NAME: &'static str = CounterProto::WIRE_NAME;
            const PROTOCOL_ID: ProtocolId = CounterProto::PROTOCOL_ID;
            const PROTOCOL_VERSION: ProtocolVersion = CounterProto::PROTOCOL_VERSION;
            const CODEC_ID: CodecId = CounterProto::CODEC_ID;
            type BlockingMessage = Self;
            fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
                match payload {
                    Payload::Owned(v) => v,
                    Payload::Shared(_) => Self::Get(GetVal),
                }
            }
            fn encode_remote_variant(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                <Self as crate::codec::RemoteProtocol>::encode_variant(self, dst, ctx)
            }
        }
        impl crate::codec::RemoteProtocol for ShadowCounterProto {
            fn encode_variant(
                _: &Self,
                _: &mut BytesMut,
                _: &mut EncodeCtx<'_>,
            ) -> Result<VariantId, ActorError> {
                Ok(VariantId::new(1))
            }
            fn decode_variant(
                _: VariantId,
                _: &mut &[u8],
                _: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self::Get(GetVal))
            }
            fn encode_reply_for_variant(
                _: VariantId,
                reply: &dyn std::any::Any,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                let v = reply
                    .downcast_ref::<i64>()
                    .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?;
                v.wire_encode(dst, ctx)
            }
        }

        let self_sys = sys_node(33, 3300, 16);
        let _ep_self = self_sys
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let orphan_killed = Arc::new(AtomicBool::new(false));
        let orphan_killed_f = Arc::clone(&orphan_killed);
        struct ExitTrackActor(Arc<AtomicBool>);
        impl Actor for ExitTrackActor {
            type Protocol = CounterProto;
            fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: crate::error::ExitReason) {
                self.0.store(true, Ordering::Release);
            }
        }
        impl HandlerDispatch for ExitTrackActor {
            const IS_SYNC: bool = true;
            fn dispatch_sync(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<CounterProto>,
                _: Option<RawReplyRoute>,
            ) {
            }
            async fn dispatch_async(
                &mut self,
                _: &mut Context<Self>,
                _: Payload<CounterProto>,
                _: Option<RawReplyRoute>,
            ) {
            }
        }
        self_sys
            .register_factory(
                "self_counter",
                move |_: CounterArgs| Ok(ExitTrackActor(Arc::clone(&orphan_killed_f))),
                FactoryOptions::default(),
            )
            .unwrap();

        let mismatch_err = self_sys
            .remote_spawn::<CounterArgs, ShadowCounterProto>(
                self_sys.node_id(),
                "self_counter",
                CounterArgs { base: 7 },
                Duration::from_secs(2),
            )
            .await
            .expect_err("distinct Rust marker type must fail self-node downcast");
        assert_eq!(mismatch_err.code, ErrorCode::ProtocolMismatch);
        assert_eq!(
            self_sys
                .remote_manager()
                .export_table()
                .exported_actor_count(),
            0,
            "REM-B20②: failed self-node downcast must NEVER export the actor"
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while !orphan_killed.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect(
            "REM-B20②: failed self-node downcast must kill spawned actor via SelfSpawnKillGuard",
        );
        self_sys.shutdown().await.unwrap();

        // ── 3. `REM-B20③`: Panicking `Args::decode_spawn_args` returns clean InvalidArgument,
        //       AND `CoordinatorCleanupGuard::drop` notifies BOTH primary AND extra waiters
        //       (with each extra waiter routed on its own `session_id`, `W3-B3`)!
        #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
        struct PanicDecodeArgs(u32);
        impl SpawnArgs for PanicDecodeArgs {
            const ARGS_PROTOCOL_ID: ProtocolId =
                stable_protocol_id("raf.test.w3.panic_decode_args");
            const ARGS_CODEC_ID: CodecId = CodecId::RAF_BINARY;
            fn encode_spawn_args(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                self.0.wire_encode(dst, ctx)
            }
            fn decode_spawn_args(
                _src: &mut &[u8],
                _ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                panic!("injected decode_spawn_args panic for REM-B20③");
            }
        }
        srv.register_factory(
            "panic_decode",
            |_: PanicDecodeArgs| Ok(CounterActor { val: 0, gate: None }),
            FactoryOptions::default(),
        )
        .unwrap();
        let panic_err = cli
            .remote_spawn::<PanicDecodeArgs, CounterProto>(
                srv.node_id(),
                "panic_decode",
                PanicDecodeArgs(1),
                Duration::from_secs(3),
            )
            .await
            .expect_err("panicking decode_spawn_args must return InvalidArgument");
        assert_eq!(panic_err.code, ErrorCode::InvalidArgument);

        // Direct `CoordinatorCleanupGuard::drop` test proving BOTH primary waiter AND
        // coalesced duplicate waiter (on a newer live session `S_live`) fail fast!
        let srv_conn_to_cli = srv
            .remote_manager()
            .get_connection(cli.node_id())
            .expect("live srv->cli conn");
        let live_sid = srv_conn_to_cli.session_id();
        let stale_sid = live_sid.map(|s| s.wrapping_add(999));
        let (primary_mid, primary_rx) = cli
            .remote_manager()
            .system_service_client()
            .register_waiter(
                &cli,
                srv.node_id(),
                Some(srv.instance_nonce()),
                ActorId::SPAWN_SERV,
            )
            .unwrap();
        let (extra_mid, extra_rx) = cli
            .remote_manager()
            .system_service_client()
            .register_waiter(
                &cli,
                srv.node_id(),
                Some(srv.instance_nonce()),
                ActorId::SPAWN_SERV,
            )
            .unwrap();
        let guard_entries = Arc::new(std::sync::Mutex::new(SpawnEntriesState::new()));
        let guard_key = SpawnKey {
            peer: cli.node_id(),
            peer_nonce: Some(cli.instance_nonce()),
            spawn_id: primary_mid.as_raw(),
        };
        let (cancel_tx, _cancel_rx) = watch::channel(None);
        {
            let mut st = guard_entries.lock().unwrap();
            st.insert_entry(
                guard_key,
                None,
                SpawnEntryState::Initializing {
                    cancel_tx,
                    extra_waiters: vec![DuplicateSpawnWaiter {
                        source_actor: Some(ActorId::SPAWN_SERV),
                        message_id: extra_mid,
                        priority: Priority::High,
                        ingress_session_id: live_sid,
                        allow_routed_reply: false,
                    }],
                },
            );
        }
        // Drop guard where primary uses `live_sid`: BOTH primary and extra receive RequestReceiverDown!
        drop(CoordinatorCleanupGuard {
            sys: srv.internal_view(),
            entries: Arc::clone(&guard_entries),
            key: guard_key,
            ingress_session_id: live_sid,
            allow_routed_reply: false,
            source_actor: Some(ActorId::SPAWN_SERV),
            message_id: primary_mid,
            priority: Priority::High,
            node_mon_id: allocate_node_monitor_id(),
            spawned: None,
            completed: false,
        });
        let p_err = tokio::time::timeout(Duration::from_secs(2), primary_rx)
            .await
            .expect("REM-B20③: primary requester must be notified on CoordinatorCleanupGuard::drop")
            .expect_err("expected RequestReceiverDown");
        assert_eq!(p_err.code, ErrorCode::RequestReceiverDown);
        let e_err = tokio::time::timeout(Duration::from_secs(2), extra_rx)
            .await
            .expect("W3-B3: extra waiter must be notified via its own live session_id")
            .expect_err("expected RequestReceiverDown");
        assert_eq!(e_err.code, ErrorCode::RequestReceiverDown);

        // Verify `W3-B3` specifically: primary has `stale_sid`, extra waiter has `live_sid` ->
        // extra waiter STILL receives the reply on `live_sid` even though primary's `stale_sid` is dead!
        let (extra2_mid, extra2_rx) = cli
            .remote_manager()
            .system_service_client()
            .register_waiter(
                &cli,
                srv.node_id(),
                Some(srv.instance_nonce()),
                ActorId::SPAWN_SERV,
            )
            .unwrap();
        let guard_key2 = SpawnKey {
            peer: cli.node_id(),
            peer_nonce: Some(cli.instance_nonce()),
            spawn_id: 888_002,
        };
        let (cancel_tx2, _cancel_rx2) = watch::channel(None);
        {
            let mut st = guard_entries.lock().unwrap();
            st.insert_entry(
                guard_key2,
                None,
                SpawnEntryState::Initializing {
                    cancel_tx: cancel_tx2,
                    extra_waiters: vec![DuplicateSpawnWaiter {
                        source_actor: Some(ActorId::SPAWN_SERV),
                        message_id: extra2_mid,
                        priority: Priority::High,
                        ingress_session_id: live_sid,
                        allow_routed_reply: false,
                    }],
                },
            );
        }
        drop(CoordinatorCleanupGuard {
            sys: srv.internal_view(),
            entries: Arc::clone(&guard_entries),
            key: guard_key2,
            ingress_session_id: stale_sid,
            allow_routed_reply: false,
            source_actor: Some(ActorId::SPAWN_SERV),
            message_id: MessageId::from_raw(888_002),
            priority: Priority::High,
            node_mon_id: allocate_node_monitor_id(),
            spawned: None,
            completed: false,
        });
        let e2_err = tokio::time::timeout(Duration::from_secs(2), extra2_rx)
            .await
            .expect("W3-B3: extra waiter on S2 must not be dropped when primary S1 is stale")
            .expect_err("expected RequestReceiverDown");
        assert_eq!(e2_err.code, ErrorCode::RequestReceiverDown);

        // ── 4. `REM-P5`: White-box verification of `SpawnEntriesState` O(1) FIFO eviction,
        //       active-entry immunity, per-peer cap isolation, TTL expiry, and queue compaction!
        let mut st = SpawnEntriesState::new();
        let cfg = ActorSystemConfig {
            remote_spawn_max_tombstones: 20, // per_peer_cap = (20/4).max(16).min(20) = 16
            remote_spawn_tombstone_ttl: Duration::from_secs(60),
            ..Default::default()
        };
        let p1 = NodeId::new(101);
        let p2 = NodeId::new(102);

        // Insert 1 active entry for p1 (spawn_id = 0) + 15 terminal tombstones (1..=15) -> hits per_peer_cap=16.
        let (active_tx, _active_rx) = watch::channel(None);
        let active_key = SpawnKey {
            peer: p1,
            peer_nonce: None,
            spawn_id: 0,
        };
        st.insert_entry(
            active_key,
            None,
            SpawnEntryState::Initializing {
                cancel_tx: active_tx,
                extra_waiters: vec![],
            },
        );
        for id in 1..=15u64 {
            assert!(st.sweep_and_make_room(p1, &cfg));
            st.insert_entry(
                SpawnKey {
                    peer: p1,
                    peer_nonce: None,
                    spawn_id: id,
                },
                None,
                SpawnEntryState::Failed {
                    error: ActorError::new(ErrorCode::UnknownActor),
                    finished_at: Instant::now(),
                },
            );
        }
        assert_eq!(st.map.len(), 16);
        // Next insert for p1 must evict oldest terminal (spawn_id=1), NEVER active (spawn_id=0)!
        assert!(st.sweep_and_make_room(p1, &cfg));
        assert!(st.map.contains_key(&active_key));
        assert!(!st.map.contains_key(&SpawnKey {
            peer: p1,
            peer_nonce: None,
            spawn_id: 1,
        }));
        // Churn 200 global entries across p1 & p2 and verify queues stay compacted & exact!
        for i in 100..300u64 {
            let peer = if i % 2 == 0 { p1 } else { p2 };
            assert!(st.sweep_and_make_room(peer, &cfg));
            st.insert_entry(
                SpawnKey {
                    peer,
                    peer_nonce: None,
                    spawn_id: i,
                },
                None,
                SpawnEntryState::Failed {
                    error: ActorError::new(ErrorCode::UnknownActor),
                    finished_at: Instant::now(),
                },
            );
            assert!(st.map.len() <= cfg.remote_spawn_max_tombstones);
            assert!(st.map.contains_key(&active_key));
        }
        assert!(st.global_terminals.len() <= cfg.remote_spawn_max_tombstones * 2 + 32);
        st.clear_and_seal();
        assert!(st.closed);
        assert!(st.map.is_empty());
        assert!(st.peer_counts.is_empty());
        assert!(st.global_terminals.is_empty());
        assert!(st.peer_terminals.is_empty());

        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w3r2_b1_and_b2_large_spawn_args_over_1m_bytes_and_frame_too_large_direct_routed() {
        // ── 1. `W3R2-B1`: Valid `SpawnArgs` whose serialized byte length exceeds
        //       `MAX_COLLECTION_LEN (1_000_000)` while its real collection element
        //       count stays well below `MAX_COLLECTION_LEN`:
        //       (a) `Vec<u64>` with 150_000 elements -> 1_200_004 bytes (> 1_000_000);
        //       (b) `Bytes` with 999_990 bytes + 20-byte `factory_name`
        //           -> `20 + (4 + 999_990) = 1_000_014 > 1_000_000`.
        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct U64VecArgs(Vec<u64>);

        impl SpawnArgs for U64VecArgs {
            const ARGS_PROTOCOL_ID: ProtocolId =
                stable_protocol_id("raf.test.spawn_serv.w3r2_b1.u64_vec_args");
            const ARGS_CODEC_ID: CodecId = CodecId::RAF_BINARY;

            fn encode_spawn_args(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                self.0.wire_encode(dst, ctx)
            }

            fn decode_spawn_args(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self(Vec::<u64>::wire_decode(src, ctx)?))
            }
        }

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct LargeBytesArgs {
            #[serde(skip)]
            blob: bytes::Bytes,
        }

        impl SpawnArgs for LargeBytesArgs {
            const ARGS_PROTOCOL_ID: ProtocolId =
                stable_protocol_id("raf.test.spawn_serv.w3r2_b1.large_bytes_args");
            const ARGS_CODEC_ID: CodecId = CodecId::RAF_BINARY;

            fn encode_spawn_args(
                &self,
                dst: &mut BytesMut,
                ctx: &mut EncodeCtx<'_>,
            ) -> Result<(), ActorError> {
                self.blob.wire_encode(dst, ctx)
            }

            fn decode_spawn_args(
                src: &mut &[u8],
                ctx: &mut DecodeCtx<'_>,
            ) -> Result<Self, ActorError> {
                Ok(Self {
                    blob: bytes::Bytes::wire_decode(src, ctx)?,
                })
            }
        }

        let lo = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let srv = ActorSystem::new(ActorSystemConfig {
            application_id: ApplicationId::new(209),
            ..Default::default()
        })
        .unwrap();
        let cli = ActorSystem::new(ActorSystemConfig {
            application_id: ApplicationId::new(209),
            ..Default::default()
        })
        .unwrap();
        let ep_srv = srv.open(ListenConfig::tcp(lo)).await.unwrap();

        srv.register_factory(
            "vec_sum_worker",
            |args: U64VecArgs| {
                let sum = args.0.len() as i64 + args.0.first().copied().unwrap_or(0) as i64;
                Ok(CounterActor {
                    val: sum,
                    gate: None,
                })
            },
            FactoryOptions::event(),
        )
        .unwrap();
        srv.register_factory(
            "w3r2_b1_long_factory",
            |args: LargeBytesArgs| {
                Ok(CounterActor {
                    val: args.blob.len() as i64,
                    gate: None,
                })
            },
            FactoryOptions::event(),
        )
        .unwrap();

        // (a) 150_000 u64s = 1_200_004 encoded bytes (> MAX_COLLECTION_LEN = 1_000_000)
        let mut big_vec = vec![0u64; 150_000];
        big_vec[0] = 7;
        let a_vec = cli
            .remote_spawn::<U64VecArgs, CounterProto>(
                ep_srv,
                "vec_sum_worker",
                U64VecArgs(big_vec),
                Duration::from_secs(5),
            )
            .await
            .expect("W3R2-B1: 1.2 MiB Vec<u64> (150k elems) SpawnArgs must succeed");
        let got_vec = cli
            .async_client()
            .mail(GetVal)
            .request(&a_vec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(got_vec, 150_007);

        // (b) 999_990 bytes + 20-byte factory_name = 1_000_014 > MAX_COLLECTION_LEN
        let near_cap = bytes::Bytes::from(vec![0x5Au8; 999_990]);
        let a_blob = cli
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                ep_srv,
                "w3r2_b1_long_factory",
                LargeBytesArgs { blob: near_cap },
                Duration::from_secs(5),
            )
            .await
            .expect("W3R2-B1: 999_990-byte Bytes + 20B factory_name must succeed");
        let got_blob = cli
            .async_client()
            .mail(GetVal)
            .request(&a_blob, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(got_blob, 999_990);

        drop(a_vec);
        drop(a_blob);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();

        // ── 2. `W3R2-B2`: Boundary `max_frame_size = 512` on both direct and
        //       routed `remote_spawn` must preserve `ErrorCode::FrameTooLarge`
        //       (never misreporting `RemoteLinkUnreachable`) and leave links healthy!
        let mk_small = |node: u64| {
            let mut cfg = ActorSystemConfig {
                application_id: ApplicationId::new(210),
                max_frame_size: 512,
                max_write_queue_bytes: 64 * 1024,
                allow_indirect_routing: true,
                ..Default::default()
            };
            cfg.node_id_generator = Some(Arc::new(DeterministicIdentityGenerator::new(
                node,
                node * 100,
            )));
            ActorSystem::new(cfg).unwrap()
        };
        let srv2 = mk_small(11);
        let relay2 = mk_small(12);
        let cli_dir = mk_small(13);
        let cli_rt = mk_small(14);
        let ep_srv2 = srv2.open(ListenConfig::tcp(lo)).await.unwrap();
        let ep_relay2 = relay2.open(ListenConfig::tcp(lo)).await.unwrap();

        srv2.register_factory(
            "bytes_w",
            |args: LargeBytesArgs| {
                Ok(CounterActor {
                    val: args.blob.len() as i64,
                    gate: None,
                })
            },
            FactoryOptions::event(),
        )
        .unwrap();
        srv2.register_factory(
            "long_err_w",
            |_args: LargeBytesArgs| -> Result<CounterActor, ActorError> {
                Err(ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    "E".repeat(600),
                ))
            },
            FactoryOptions::event(),
        )
        .unwrap();

        // Direct link: 430-byte blob fits inside `512` for inner payload (~495 B)
        // but total `FrameHeader(8) + RequestFrame(46) + payload(~495) = ~549 > 512`!
        let srv2_nid = cli_dir.connect(ep_srv2.addr).await.unwrap();
        let dir_err = cli_dir
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2_nid,
                "bytes_w",
                LargeBytesArgs {
                    blob: bytes::Bytes::from(vec![1u8; 430]),
                },
                Duration::from_secs(2),
            )
            .await
            .expect_err("W3R2-B2: direct oversized remote_spawn must return FrameTooLarge");
        assert_eq!(dir_err.code, ErrorCode::FrameTooLarge);

        // `W3R3-B2`: Factory name > MAX_COLLECTION_LEN is rejected upfront before pre-allocation.
        let huge_factory = "f".repeat(crate::constants::MAX_COLLECTION_LEN + 1);
        let huge_factory_err = cli_dir
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2_nid,
                &huge_factory,
                LargeBytesArgs {
                    blob: bytes::Bytes::new(),
                },
                Duration::from_secs(2),
            )
            .await
            .expect_err("W3R3-B2: oversized factory_name must return CollectionTooLarge");
        assert_eq!(huge_factory_err.code, ErrorCode::CollectionTooLarge);

        // `W3R4-B1` (direct): Factory returning 600B diagnostic message under
        // `max_frame_size = 512` must strip diagnostic text and deliver exact
        // `ErrorCode::InvalidArgument` immediately (never RequestTimeout)!
        let long_err_dir = cli_dir
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2_nid,
                "long_err_w",
                LargeBytesArgs {
                    blob: bytes::Bytes::new(),
                },
                Duration::from_secs(2),
            )
            .await
            .expect_err("W3R4-B1: direct oversized factory error must return InvalidArgument");
        assert_eq!(long_err_dir.code, ErrorCode::InvalidArgument);

        // Same direct link remains healthy for a small spawn immediately afterwards.
        let ok_dir = cli_dir
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2_nid,
                "bytes_w",
                LargeBytesArgs {
                    blob: bytes::Bytes::from_static(b"tiny"),
                },
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(
            cli_dir
                .async_client()
                .mail(GetVal)
                .request(&ok_dir, Duration::from_secs(2))
                .await
                .unwrap(),
            4
        );

        // Routed link (`cli_rt -> relay2 -> srv2`):
        // 385-byte blob produces direct frame `8 + 46 + (4+7 + 1 + 48 + 4+385) = 503 <= 512`,
        // but wrapping in `ReservedRouted (+23 B)` produces `526 > 512`!
        let _ = relay2.connect(ep_srv2.addr).await.unwrap();
        let relay2_nid = cli_rt.connect(ep_relay2.addr).await.unwrap();
        cli_rt.add_route(srv2.node_id(), relay2_nid).unwrap();
        srv2.add_route(cli_rt.node_id(), relay2_nid).unwrap();

        let rt_err = cli_rt
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2.node_id(),
                "bytes_w",
                LargeBytesArgs {
                    blob: bytes::Bytes::from(vec![2u8; 385]),
                },
                Duration::from_secs(2),
            )
            .await
            .expect_err("W3R2-B2: routed oversized remote_spawn must return FrameTooLarge");
        assert_eq!(rt_err.code, ErrorCode::FrameTooLarge);

        // `W3R4-B1` (routed): Factory returning 600B diagnostic message over
        // relay under `max_frame_size = 512` must strip diagnostic text and
        // deliver exact `ErrorCode::InvalidArgument` immediately!
        let long_err_rt = cli_rt
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2.node_id(),
                "long_err_w",
                LargeBytesArgs {
                    blob: bytes::Bytes::new(),
                },
                Duration::from_secs(2),
            )
            .await
            .expect_err("W3R4-B1: routed oversized factory error must return InvalidArgument");
        assert_eq!(long_err_rt.code, ErrorCode::InvalidArgument);

        // Same routed path remains healthy for a small routed spawn immediately afterwards.
        let ok_rt = cli_rt
            .remote_spawn::<LargeBytesArgs, CounterProto>(
                srv2.node_id(),
                "bytes_w",
                LargeBytesArgs {
                    blob: bytes::Bytes::from_static(b"ok!"),
                },
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(
            cli_rt
                .async_client()
                .mail(GetVal)
                .request(&ok_rt, Duration::from_secs(2))
                .await
                .unwrap(),
            3
        );

        drop(ok_dir);
        drop(ok_rt);
        cli_dir.shutdown().await.unwrap();
        cli_rt.shutdown().await.unwrap();
        relay2.shutdown().await.unwrap();
        srv2.shutdown().await.unwrap();
    }

    #[cfg(feature = "macros")]
    #[tokio::test]
    async fn cw_b2_spawn_serv_send_ok_now_bounces_oversized_routed_and_direct_replies() {
        use super::{SpawnEntryState, SpawnKey, SpawnServ};
        use crate::remote::AdvertisedEndpoint;

        let lo = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let mk_node = |node: u64| {
            let mut cfg = ActorSystemConfig {
                application_id: ApplicationId::new(211),
                max_frame_size: 256,
                max_write_queue_bytes: 64 * 1024,
                allow_indirect_routing: true,
                ..Default::default()
            };
            cfg.node_id_generator = Some(Arc::new(DeterministicIdentityGenerator::new(
                node,
                node * 100,
            )));
            ActorSystem::new(cfg).unwrap()
        };

        let srv = mk_node(21);
        let relay = mk_node(22);
        let cli = mk_node(23);

        // 175-byte RFC 1123 hostname -> IPv4 WireActorRef is 215 B:
        // - Direct ResponseOk = 8 + 24 + 215 = 247 B <= 256 B (fits!)
        // - Routed ResponseOk = 247 + 23 = 270 B > 256 B (exceeds!)
        let host_175 = format!(
            "{}.{}.{}.example",
            "a".repeat(60),
            "b".repeat(60),
            "c".repeat(45)
        );
        assert_eq!(host_175.len(), 175);
        let ep_srv = srv
            .open(ListenConfig::tcp(lo).with_advertised_host(host_175.clone(), 0))
            .await
            .unwrap();
        let ep_relay = relay.open(ListenConfig::tcp(lo)).await.unwrap();

        srv.register_factory(
            "cw_b2_w",
            |_args: ()| {
                Ok(CounterActor {
                    val: 42,
                    gate: None,
                })
            },
            FactoryOptions::event(),
        )
        .unwrap();

        let _ = cli.connect(ep_srv.addr).await.unwrap();
        let _ = relay.connect(ep_srv.addr).await.unwrap();
        let relay_nid = cli.connect(ep_relay.addr).await.unwrap();
        cli.add_route(srv.node_id(), relay_nid).unwrap();
        srv.add_route(cli.node_id(), relay_nid).unwrap();

        // 1) Real direct `remote_spawn` succeeds at 247 B <= 256 B and records
        //    `SpawnEntryState::Completed { wire }` on `srv`.
        let ok_actor = cli
            .remote_spawn::<(), CounterProto>(srv.node_id(), "cw_b2_w", (), Duration::from_secs(2))
            .await
            .expect("247 B direct ResponseOk must succeed under max_frame_size = 256");
        assert_eq!(
            cli.async_client()
                .mail(GetVal)
                .request(&ok_actor, Duration::from_secs(2))
                .await
                .unwrap(),
            42
        );
        let spawned_addr = ok_actor.addr();
        let (orig_key, orig_sig, completed_wire) = {
            let st = srv.remote_manager().spawn_serv().entries.lock().unwrap();
            st.map
                .iter()
                .find_map(|(&k, e)| match &e.state {
                    SpawnEntryState::Completed { wire, .. } if wire.addr == spawned_addr => {
                        Some((k, e.signature.clone(), wire.clone()))
                    }
                    _ => None,
                })
                .expect("direct remote_spawn must record Completed entry on srv")
        };
        assert_eq!(orig_key.peer, cli.node_id());
        assert_eq!(completed_wire.encoded_len(), 215);
        assert!(
            srv.find::<CounterProto>(completed_wire.addr).is_some(),
            "completed actor must be alive on srv"
        );

        // Tear down the direct `cli <-> srv` link so traffic uses `cli <-> relay <-> srv`.
        drop(ok_actor);
        if let Some(dir_conn) = cli.remote_manager().get_connection(srv.node_id()) {
            dir_conn.close();
        }
        if let Some(srv_dir) = srv.remote_manager().get_connection(cli.node_id()) {
            srv_dir.close();
        }
        let close_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while cli.remote_manager().get_connection(srv.node_id()).is_some()
            || srv.remote_manager().get_connection(cli.node_id()).is_some()
        {
            assert!(
                tokio::time::Instant::now() < close_deadline,
                "timed out waiting for direct connection teardown"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // 2) Register a routed waiter AFTER direct link teardown, bind the
        //    real `Completed { wire }` entry to `spawn_msg_id`, and send a real
        //    routed duplicate `SpawnServ` request over `cli -> relay -> srv`.
        //    `send_ok_now` must immediately bounce compact `ResponseErr(FrameTooLarge)`
        //    over the relay instead of silently dropping the 270 B routed `ResponseOk`!
        let (spawn_msg_id, rx_routed) = cli
            .remote_manager()
            .system_service_client()
            .register_waiter(&cli, srv.node_id(), None, ActorId::SPAWN_SERV)
            .unwrap();
        {
            let mut st = srv.remote_manager().spawn_serv().entries.lock().unwrap();
            st.insert_entry(
                SpawnKey {
                    peer: cli.node_id(),
                    peer_nonce: Some(cli.instance_nonce()),
                    spawn_id: spawn_msg_id.as_raw(),
                },
                orig_sig,
                SpawnEntryState::Completed {
                    wire: completed_wire.clone(),
                    finished_at: Instant::now(),
                },
            );
        }

        let mut req_buf = BytesMut::with_capacity(160);
        let mut enc = EncodeCtx::new(&cli);
        WireFrame::encode_request_in_place(
            &mut req_buf,
            &mut enc,
            Some(ActorId::SPAWN_SERV),
            ActorId::SPAWN_SERV,
            ExportGeneration::INITIAL,
            SPAWN_SERV_PROTOCOL_ID,
            SPAWN_SERV_PROTOCOL_VERSION,
            SPAWN_SERV_CODEC_ID,
            spawn_msg_id,
            Priority::High,
            |dst, ctx| {
                let fname = "cw_b2_w";
                ctx.consume_collection_elements(fname.len())?;
                crate::codec::wire_buf::put_u32_le(dst, fname.len() as u32);
                crate::codec::wire_buf::put_bytes(dst, fname.as_bytes());
                Option::<AdvertisedEndpoint>::None.wire_encode(dst, ctx)?;
                <() as SpawnArgs>::ARGS_PROTOCOL_ID
                    .as_u64()
                    .wire_encode(dst, ctx)?;
                <() as SpawnArgs>::ARGS_PROTOCOL_VERSION
                    .as_u32()
                    .wire_encode(dst, ctx)?;
                <() as SpawnArgs>::ARGS_CODEC_ID
                    .as_u16()
                    .wire_encode(dst, ctx)?;
                CounterProto::PROTOCOL_ID.as_u64().wire_encode(dst, ctx)?;
                CounterProto::PROTOCOL_VERSION
                    .as_u32()
                    .wire_encode(dst, ctx)?;
                CounterProto::CODEC_ID.as_u16().wire_encode(dst, ctx)?;
                5_000u64.wire_encode(dst, ctx)?;
                crate::codec::wire_buf::put_u32_le(dst, 0);
                cli.instance_nonce().as_u64().wire_encode(dst, ctx)?;
                Ok(VARIANT_REMOTE_SPAWN)
            },
        )
        .unwrap();

        cli.remote_manager()
            .send_control_bytes_or_routed_session(&cli, srv.node_id(), None, None, req_buf.freeze())
            .unwrap();
        let routed_err = tokio::time::timeout(Duration::from_secs(2), rx_routed)
            .await
            .expect("CW-B2: routed Completed replay must fail fast instead of timing out")
            .expect_err("270 B routed ResponseOk must return FrameTooLarge");
        assert_eq!(routed_err.code, ErrorCode::FrameTooLarge);
        assert!(
            srv.find::<CounterProto>(completed_wire.addr).is_some(),
            "CW-B2: oversized duplicate reply must NOT kill the already-independent actor"
        );

        // 3) Upfront direct `exact_resp_len > max_frame_size` branch in `send_ok_now`:
        //    a 200-byte host yields `encoded_len = 241` -> `8 + 24 + 241 = 273 > 256`;
        //    verify `send_ok_now` bounces `FrameTooLarge` immediately without pre-allocating.
        let (direct_msg_id, rx_direct_oversized) = cli
            .remote_manager()
            .system_service_client()
            .register_waiter(&cli, srv.node_id(), None, ActorId::SPAWN_SERV)
            .unwrap();
        let mut oversized_wire = completed_wire.clone();
        oversized_wire.advertised_host = Some((
            Arc::<str>::from(format!(
                "{}.{}.{}.{}.example",
                "x".repeat(50),
                "y".repeat(50),
                "z".repeat(50),
                "w".repeat(39)
            )),
            ep_srv.addr.port(),
        ));
        assert!(8 + 24 + oversized_wire.encoded_len() > 256);
        SpawnServ::send_ok_now(
            &srv,
            cli.node_id(),
            Some(cli.instance_nonce()),
            None,
            true,
            Some(ActorId::SPAWN_SERV),
            direct_msg_id,
            Priority::High,
            oversized_wire,
        );
        let direct_err = tokio::time::timeout(Duration::from_secs(2), rx_direct_oversized)
            .await
            .expect("CW-B2: upfront oversized send_ok_now must bounce FrameTooLarge immediately")
            .expect_err("273 B ResponseOk must return FrameTooLarge");
        assert_eq!(direct_err.code, ErrorCode::FrameTooLarge);

        cli.shutdown().await.unwrap();
        relay.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }
}
