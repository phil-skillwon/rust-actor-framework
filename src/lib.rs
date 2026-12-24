#![deny(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! `raf` (`rust-actor-framework`) — A high-performance, static-protocol Rust Actor Framework
//! inspired by C++ Actor Framework (CAF).
//!
//! # Quick Start
//!
//! Recommended actor construction style (`XxxConfig + XxxActor::new(cfg)` — inlined to zero
//! runtime overhead under `--release`):
//!
//! ```rust
//! # #[cfg(feature = "macros")]
//! # fn main() {
//! use std::time::Duration;
//! use raf::prelude::*;
//!
//! #[derive(Clone, Debug)]
//! struct Add { a: i64, b: i64 }
//!
//! #[derive(Protocol, Clone, Debug)]
//! #[protocol(name = "example.calc")]
//! enum CalcProto {
//!     #[request(reply = i64)]
//!     Add(Add),
//!     Reset,
//! }
//!
//! struct CalcConfig {
//!     initial_total: i64,
//! }
//!
//! struct CalcActor {
//!     total: i64,
//! }
//!
//! impl CalcActor {
//!     #[inline]
//!     const fn new(cfg: CalcConfig) -> Self {
//!         Self { total: cfg.initial_total }
//!     }
//! }
//!
//! impl Actor for CalcActor {
//!     type Protocol = CalcProto;
//! }
//!
//! impl CalcProtoHandler for CalcActor {
//!     fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
//!         self.total += msg.a + msg.b;
//!         self.total
//!     }
//!
//!     fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
//!         self.total = 0;
//!     }
//! }
//!
//! let system = ActorSystem::new(ActorSystemConfig::default()).unwrap();
//! system.block_on(async {
//!     let calc = system
//!         .spawn_ready(CalcActor::new(CalcConfig { initial_total: 0 }))
//!         .await
//!         .unwrap();
//!     let client = system.async_client();
//!     let sum = client
//!         .mail(Add { a: 20, b: 22 })
//!         .request(&calc, Duration::from_secs(5))
//!         .await
//!         .unwrap();
//!     assert_eq!(sum, 42);
//! });
//! system.shutdown_blocking().unwrap();
//! # }
//! # #[cfg(not(feature = "macros"))]
//! # fn main() {}
//! ```
//!
//! # Feature Flags
//!
//! - `macros` *(default)*: `#[derive(Protocol)]` (and `#[derive(WireCodec)]` with `remote`)
//!   with sync, async, and per-variant `#[variant(async)]` mixed dispatch.
//! - `io`: Optional 100% Safe Rust high-performance TCP/UDP IO Broker (`raf::io::{TcpServer, TcpClient, UdpEndpoint}`) with `ReadPolicy`, `ReadControlHandle`, bounded lock-free writes, and optional TLS.
//! - `remote`: BASP-inspired TCP remoting, `WireCodec` (`raf_binary`) + `SerdeWincodeCodec`,
//!   async DNS / RFC 8305 Happy-Eyeballs, third-node lazy connect, and A+ `remote_spawn`.
//! - `tls` / `tls-native-roots`: TLS/mTLS transport with DNS SNI & IP SAN verification,
//!   ALPN `"raf/1"`, `from_rustls` escape hatches, and OS trust-store integration.
//! - `metrics`: Zero-overhead conditional `metrics` facade (0-byte ZST when disabled)
//!   alongside always-on `ActorSystem::snapshot()`.
//! - `serde-config`: `Serialize`/`Deserialize` on `ActorSystemConfig` & `BlockingOptions`.
//! - `test-util`: Deterministic virtual-time `TestSystem`, `MockClock`, and `Probe<P>`.
//!
//! # Safety Policy
//!
//! This crate enforces `#![deny(unsafe_code)]` at the crate root, while `raf-macros` and
//! companion crates (`raf-metrics-prometheus`) enforce `#![forbid(unsafe_code)]`. Scoped
//! `unsafe` is strictly restricted to audited hot-path and lock-free infrastructure submodules
//! (enforced by `scripts/check_unsafe_whitelist.sh`, with mandatory `// SAFETY:` comments,
//! `loom`, and dual-mode Stacked/Tree Borrows `Miri` verification):
//! - `runtime::control_block`
//! - `mailbox::queue_backend`
//! - `actor::context`
//! - `actor::recipient`
//! - `codec::wire_buf` (under `remote`)
//! - `lockfree::{free_list, spsc_ring, mpmc_ring, sharded_mpsc, sharded_mpmc}`
//!
//! All other modules — including `io`, `runtime::timing_wheel`, `actor::stash`,
//! `actor::companion`, `request::fan_out`, `telemetry`, and `runtime::introspection` — are
//! 100% Safe Rust.

extern crate self as raf;

pub mod actor;
pub mod blocking;
#[cfg(feature = "remote")]
pub mod codec;
pub mod config;
pub mod constants;
pub mod error;
pub mod external;
pub mod id;
#[cfg(feature = "io")]
pub mod io;
pub mod lockfree;
pub(crate) mod mailbox;
pub mod multicast;
pub mod prelude;
pub mod protocol;
pub(crate) mod registry;
#[cfg(feature = "remote")]
pub mod remote;
pub mod request;
pub mod runtime;
pub(crate) mod telemetry;
#[cfg(feature = "test-util")]
pub mod test_util;

/// Internal glue types used by `#[derive(Protocol)]` generated code.
///
/// Not part of the semver-stable public API.
#[doc(hidden)]
pub mod internal {
    #[cfg(feature = "remote")]
    pub use crate::codec::WireEncodePlan;
    #[cfg(feature = "remote")]
    pub use crate::codec::wire_buf;
    #[cfg(feature = "io")]
    pub use crate::io::extract_frame_for_fuzz;
    pub use crate::protocol::StaticArcProjector;
    pub use crate::request::promise::RawReplyRoute;
    #[cfg(feature = "remote")]
    pub use bytes::BytesMut;

    #[inline]
    pub fn deliver_reply<R: Send + 'static>(route: RawReplyRoute, value: R) {
        route.deliver(value);
    }

    #[inline]
    pub fn promise_from_route<R: Send + 'static>(
        route: Option<RawReplyRoute>,
    ) -> crate::request::promise::ResponsePromise<R> {
        crate::request::promise::ResponsePromise::from_raw_route(route)
    }

    #[cfg(loom)]
    pub use crate::lockfree::free_list::{FreeList, FreeListHeader, FreeListNode};
    #[cfg(loom)]
    pub use crate::lockfree::sharded_mpsc::loom_mpsc_seal::LoomMpscQueue;
    pub use crate::mailbox::envelope::Priority;
    #[cfg(loom)]
    pub use crate::mailbox::queue_backend::{SingleConsumerWaker, SingleNotified};
    #[cfg(loom)]
    pub use crate::mailbox::waker::BlockingParker;
    pub use crate::runtime::clock::TokioClock;
    #[cfg(loom)]
    pub use crate::runtime::control_block::{DecStrongOutcome, ParkDecision, RefCountCore};
    pub use crate::runtime::timing_wheel::ShardedWheelClock;
}

pub use actor::{
    Actor, ActorCompanion, ActorRef, CompanionEvent, Context, DispatchMode, Down, Exit,
    HandlerDispatch, IdleRefMode, IdleRepeat, NodeDown, OneWayTarget, ProtocolDispatch, Recipient,
    RequestRecipient, RequestTarget, Stash, StashFullError, StreamSubscription, WeakActorRef,
    WeakRecipient, WeakRequestRecipient,
};
pub use blocking::{
    BlockingActor, BlockingCtx, BlockingDelayedMailBuilder, BlockingEvent, BlockingMailBuilder,
    BlockingRequestHandle, ReceiveTimeout,
};
#[cfg(feature = "remote")]
pub use codec::{
    DecodeCtx, EncodeCtx, RemoteProtocol, RemoteRequestMessage, SerdeWincodeCodec, WincodeCodec,
    WincodePayload, WireDecode, WireEncode,
};
pub use config::{ActorSystemConfig, BlockingOptions, MailboxPolicy, SpawnOptions};
#[cfg(feature = "remote")]
pub use config::{
    ConnectConfig, ConnectTransport, FactoryExecution, FactoryOptions, ListenConfig,
    ListenTransport, RetryPolicy,
};
#[cfg(feature = "tls")]
pub use config::{TlsCaBundle, TlsClientConfig, TlsConfigError, TlsIdentity, TlsServerConfig};
pub use error::{
    ActorError, ErrorCode, ExitReason, PanicError, RequestError, SendError, ShutdownError,
    SpawnFailed,
};
pub use external::{
    AsyncClient, ClientDelayedMailBuilder, ClientMailBuilder, ClientRequestFuture, ScopedActor,
    sync_request,
};
pub use id::{
    ActorAddr, ActorId, ApplicationId, CodecId, DeterministicIdentityGenerator, ExportGeneration,
    InstanceNonce, MonitorId, NodeId, NodeIdGenerator, NodeMonitorId, OsRandomIdentityGenerator,
    ProtocolId, ProtocolVersion, TIMEOUT_INFINITE, Timeout, VariantId,
};
pub use mailbox::Priority;
pub use multicast::{
    BroadcastActor, BroadcastMessage, BroadcastReport, GroupRef, Multicaster, RAF_BROADCAST_MAGIC,
};
pub use protocol::{
    BroadcastPayload, OneWayMessage, Payload, Protocol, RequestMessage, Shared, SpawnArgs,
    const_mix64, stable_hash64, stable_protocol_id, stable_variant_id, tuple_spawn_args_id,
};
#[cfg(feature = "macros")]
pub use raf_macros::Protocol;
#[cfg(all(feature = "macros", feature = "remote"))]
pub use raf_macros::WireCodec;
#[cfg(feature = "remote")]
pub use remote::{
    AdvertisedEndpoint, BlockingFactoryActor, EndpointAddr, EndpointSpec, RemoteSpawnable,
    RemoteTarget, TransportKind,
};
pub use request::{
    AnonDelayedMailBuilder, AnonMailBuilder, AsyncFanOutRequest, BlockingFanOutRequest,
    DelayedMailBuilder, MailBuilder, MessageId, RequestFuture, ResponsePromise, anon_mail,
};
#[cfg(feature = "remote")]
pub use runtime::PeerSnapshot;
pub use runtime::{
    ActorSystem, Clock, DetachedHandle, Scheduled, ShutdownSignal, Spawner, SystemSnapshot,
    TaskFailed, TimerAction,
};
#[cfg(feature = "tls")]
pub use tokio_rustls::rustls;
