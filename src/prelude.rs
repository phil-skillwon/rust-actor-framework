//! Convenience re-exports of the most commonly used RAF types, traits, and macros.
//!
//! ```rust
//! use raf::prelude::*;
//! ```

pub use crate::actor::{
    Actor, ActorCompanion, ActorRef, CompanionEvent, Context, DispatchMode, Down, Exit,
    HandlerDispatch, IdleRefMode, IdleRepeat, NodeDown, OneWayTarget, ProtocolDispatch, Recipient,
    RequestRecipient, RequestTarget, Stash, StashFullError, StreamSubscription, WeakActorRef,
    WeakRecipient, WeakRequestRecipient,
};
pub use crate::blocking::{
    BlockingActor, BlockingCtx, BlockingEvent, BlockingRequestHandle, ReceiveTimeout,
};
pub use crate::config::{ActorSystemConfig, BlockingOptions, MailboxPolicy, SpawnOptions};
pub use crate::error::{
    ActorError, ErrorCode, ExitReason, PanicError, RequestError, SendError, ShutdownError,
    SpawnFailed,
};
pub use crate::external::{AsyncClient, ScopedActor, sync_request};
pub use crate::id::{
    ActorAddr, ActorId, ApplicationId, CodecId, MonitorId, NodeId, NodeMonitorId, ProtocolId,
    ProtocolVersion, TIMEOUT_INFINITE, Timeout, VariantId,
};
pub use crate::mailbox::Priority;
pub use crate::multicast::{
    BroadcastActor, BroadcastMessage, BroadcastReport, GroupRef, Multicaster,
};
pub use crate::protocol::{
    BroadcastPayload, OneWayMessage, Payload, Protocol, RequestMessage, Shared, SpawnArgs,
    stable_protocol_id,
};
pub use crate::request::{
    AsyncFanOutRequest, BlockingFanOutRequest, MessageId, RequestFuture, ResponsePromise, anon_mail,
};
pub use crate::runtime::{
    ActorSystem, Clock, DetachedHandle, Scheduled, ShutdownSignal, Spawner, SystemSnapshot,
    TaskFailed, TimerAction,
};

#[cfg(feature = "macros")]
pub use raf_macros::Protocol;

#[cfg(all(feature = "macros", feature = "remote"))]
pub use raf_macros::WireCodec;

#[cfg(feature = "remote")]
pub use crate::codec::{
    DecodeCtx, EncodeCtx, RemoteProtocol, RemoteRequestMessage, SerdeWincodeCodec, WincodeCodec,
    WincodePayload, WireDecode, WireEncode,
};

#[cfg(feature = "remote")]
pub use crate::config::{
    ConnectConfig, ConnectTransport, FactoryExecution, FactoryOptions, ListenConfig,
    ListenTransport, RetryPolicy,
};

#[cfg(feature = "remote")]
pub use crate::remote::{
    AdvertisedEndpoint, BlockingFactoryActor, EndpointAddr, EndpointSpec, RemoteSpawnable,
    RemoteTarget, TransportKind,
};
#[cfg(feature = "remote")]
pub use crate::runtime::PeerSnapshot;

#[cfg(feature = "tls")]
pub use crate::config::{
    TlsCaBundle, TlsClientConfig, TlsConfigError, TlsIdentity, TlsServerConfig,
};

#[cfg(feature = "test-util")]
pub use crate::test_util::{MockClock, Probe, TestActorHarness, TestSystem};
