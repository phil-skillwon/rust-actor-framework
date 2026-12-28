//! Structured CAF-inspired errors, exit reasons, and send/request error hierarchies.
//!
//! Design invariants:
//! - [`ActorError`] equality (`PartialEq`/`Eq`) and hashing (`Hash`) compare
//!   **only** [`ErrorCode`], deliberately ignoring diagnostic `message` strings.
//! - Neither [`ExitReason`] nor any remote-transmissible error embeds
//!   `Box<dyn std::error::Error>`.

use std::any::Any;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::id::ActorAddr;

/// Stable error categories used across local and distributed RAF subsystems.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub enum ErrorCode {
    /// Invalid argument or misconfigured option.
    InvalidArgument,
    /// Request timed out waiting for a reply.
    RequestTimeout,
    /// Request receiver stopped before completing the request.
    RequestReceiverDown,
    /// Response promise was dropped without delivering a reply or error.
    BrokenPromise,
    /// Endpoint or system-wide pending request quota was exceeded.
    TooManyPendingRequests,
    /// Target actor's bounded mailbox is full.
    MailboxFull,
    /// Remote connection outbound business write queue is full.
    WriteQueueFull,
    /// Target actor address or name could not be found.
    UnknownActor,
    /// Local name is already registered.
    AlreadyRegistered,
    /// Actor or name is already published on the target endpoint.
    AlreadyPublished,
    /// Actor is private and has not been remotely exported.
    ActorNotExported,
    /// Actor was previously exported but has since been unpublished.
    ActorUnpublished,
    /// No default actor is published on the queried listening endpoint.
    NoActorPublishedAtEndpoint,
    /// No active or connectable route exists to the target node.
    NoRouteToReceivingNode,
    /// Remote transport connection broke or remote proxy became unreachable.
    RemoteLinkUnreachable,
    /// Transport connection or handshake timed out.
    ConnectionTimeout,
    /// Protocol ID, version, codec, or spawn-argument signature mismatch.
    ProtocolMismatch,
    /// Remote peer presented a different `ApplicationId`.
    ApplicationIdMismatch,
    /// Remote peer collided on `NodeId` with a different `InstanceNonce`.
    NodeIdCollision,
    /// Inbound or outbound wire frame exceeded the configured size limit.
    FrameTooLarge,
    /// Decoded collection exceeded the 1,000,000 element security bound.
    CollectionTooLarge,
    /// Decoded structure exceeded the 32-level nesting depth security bound.
    NestingTooDeep,
    /// Wire encoding or decoding failed.
    SerializationFailed,
    /// Remote spawn tombstone table is saturated with active spawns.
    SpawnCapacityExceeded,
    /// The local `ActorSystem` is shutting down or has already shut down.
    ActorSystemShutdown,
    /// Application-defined namespaced error code.
    Custom {
        /// Application or subsystem domain identifier.
        domain: u16,
        /// Domain-specific error code.
        code: u16,
    },
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument => f.write_str("invalid argument"),
            Self::RequestTimeout => f.write_str("request timeout"),
            Self::RequestReceiverDown => f.write_str("request receiver down"),
            Self::BrokenPromise => f.write_str("broken response promise"),
            Self::TooManyPendingRequests => f.write_str("too many pending requests"),
            Self::MailboxFull => f.write_str("mailbox full"),
            Self::WriteQueueFull => f.write_str("remote write queue full"),
            Self::UnknownActor => f.write_str("unknown actor"),
            Self::AlreadyRegistered => f.write_str("already registered"),
            Self::AlreadyPublished => f.write_str("already published"),
            Self::ActorNotExported => f.write_str("actor not exported"),
            Self::ActorUnpublished => f.write_str("actor unpublished"),
            Self::NoActorPublishedAtEndpoint => f.write_str("no actor published at endpoint"),
            Self::NoRouteToReceivingNode => f.write_str("no route to receiving node"),
            Self::RemoteLinkUnreachable => f.write_str("remote link unreachable"),
            Self::ConnectionTimeout => f.write_str("connection timeout"),
            Self::ProtocolMismatch => f.write_str("protocol mismatch"),
            Self::ApplicationIdMismatch => f.write_str("application id mismatch"),
            Self::NodeIdCollision => f.write_str("node id collision"),
            Self::FrameTooLarge => f.write_str("frame too large"),
            Self::CollectionTooLarge => f.write_str("collection too large"),
            Self::NestingTooDeep => f.write_str("nesting too deep"),
            Self::SerializationFailed => f.write_str("serialization failed"),
            Self::SpawnCapacityExceeded => f.write_str("spawn capacity exceeded"),
            Self::ActorSystemShutdown => f.write_str("actor system shutdown"),
            Self::Custom { domain, code } => write!(f, "custom({domain}:{code})"),
        }
    }
}

/// Structured actor error pairing a stable [`ErrorCode`] with optional
/// diagnostic context.
///
/// Equality (`PartialEq`/`Eq`) and hashing (`Hash`) consider **only** `code`,
/// intentionally ignoring `message`.
///
/// # Example
///
/// ```
/// use raf::{ActorError, ErrorCode};
///
/// let a = ActorError::new(ErrorCode::InvalidArgument);
/// let b = ActorError::with_message(ErrorCode::InvalidArgument, "port must be non-zero");
/// assert_eq!(a, b);
/// assert_eq!(b.code, ErrorCode::InvalidArgument);
/// assert_eq!(b.message.as_deref(), Some("port must be non-zero"));
/// ```
#[derive(Clone, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub struct ActorError {
    /// Stable error category and code.
    pub code: ErrorCode,
    /// Optional human-readable diagnostic context (ignored in equality/hash).
    pub message: Option<Arc<str>>,
}

impl ActorError {
    /// Creates an `ActorError` without a diagnostic message.
    #[inline]
    pub const fn new(code: ErrorCode) -> Self {
        Self {
            code,
            message: None,
        }
    }

    /// Creates an `ActorError` with diagnostic context.
    #[inline]
    pub fn with_message(code: ErrorCode, message: impl Into<Arc<str>>) -> Self {
        Self {
            code,
            message: Some(message.into()),
        }
    }

    /// Creates a namespaced custom error without a diagnostic message.
    #[inline]
    pub const fn custom(domain: u16, code: u16) -> Self {
        Self::new(ErrorCode::Custom { domain, code })
    }

    /// Creates a namespaced custom error with diagnostic context.
    #[inline]
    pub fn custom_with_message(domain: u16, code: u16, message: impl Into<Arc<str>>) -> Self {
        Self::with_message(ErrorCode::Custom { domain, code }, message)
    }
}

impl From<ErrorCode> for ActorError {
    #[inline]
    fn from(code: ErrorCode) -> Self {
        Self::new(code)
    }
}

impl PartialEq for ActorError {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.code == other.code
    }
}

impl Eq for ActorError {}

impl Hash for ActorError {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.code.hash(state);
    }
}

impl fmt::Display for ActorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(msg) => write!(f, "{}: {msg}", self.code),
            None => fmt::Display::fmt(&self.code, f),
        }
    }
}

impl std::error::Error for ActorError {}

/// Summary of an unwound actor panic.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub struct PanicError {
    /// Extracted panic message if the panic payload was a string.
    pub summary: Option<Arc<str>>,
}

impl PanicError {
    /// Creates a `PanicError` with a summary string.
    #[inline]
    pub fn new(summary: impl Into<Arc<str>>) -> Self {
        Self {
            summary: Some(summary.into()),
        }
    }

    /// Creates a `PanicError` with no extractable message.
    #[inline]
    pub const fn unknown() -> Self {
        Self { summary: None }
    }

    /// Extracts a best-effort summary from a `catch_unwind` panic payload.
    pub fn from_panic_payload(payload: &(dyn Any + Send)) -> Self {
        if let Some(s) = payload.downcast_ref::<&str>() {
            Self::new(*s)
        } else if let Some(s) = payload.downcast_ref::<String>() {
            Self::new(s.as_str())
        } else {
            Self::unknown()
        }
    }
}

impl fmt::Display for PanicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.summary {
            Some(msg) => write!(f, "actor panicked: {msg}"),
            None => f.write_str("actor panicked (non-string payload)"),
        }
    }
}

impl std::error::Error for PanicError {}

/// Reason why an actor terminated.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub enum ExitReason {
    /// Clean, voluntary termination.
    Normal,
    /// Unspecified exit reason.
    Unknown,
    /// Terminated as part of `ActorSystem::shutdown` draining phase.
    UserShutdown,
    /// Forcefully killed (cancels pending `.await` in event-based actors).
    Kill,
    /// All strong references and pending work vanished (automatic GC exit).
    Unreachable,
    /// Remote transport link dropped or proxy became unreachable.
    RemoteLinkUnreachable,
    /// Actor handler or lifecycle hook panicked (requires `panic = "unwind"`).
    Panic(PanicError),
    /// Actor failed with a structured [`ActorError`] (e.g., `on_start` error).
    Failed(ActorError),
}

impl ExitReason {
    /// Returns `true` if and only if this exit reason is [`ExitReason::Normal`].
    #[inline]
    pub const fn is_normal(&self) -> bool {
        matches!(self, Self::Normal)
    }

    /// Returns `true` for any non-normal exit reason (which propagates across
    /// active links when `trap_exit` is disabled).
    #[inline]
    pub const fn is_abnormal(&self) -> bool {
        !self.is_normal()
    }

    /// Returns a compact clone with long diagnostic strings stripped when
    /// encoding `ProxyDown` or `LinkExited` exceeds frame size limits (`W2R4-B6`),
    /// preserving exact failure semantics (`ErrorCode` or `PanicError::unknown`).
    #[cfg(feature = "remote")]
    #[inline]
    pub(crate) fn stripped_diagnostic(&self) -> Option<Self> {
        match self {
            Self::Failed(err) if err.message.is_some() => {
                Some(Self::Failed(ActorError::new(err.code)))
            }
            Self::Panic(err) if err.summary.is_some() => Some(Self::Panic(PanicError::unknown())),
            _ => None,
        }
    }
}

impl fmt::Display for ExitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => f.write_str("normal"),
            Self::Unknown => f.write_str("unknown"),
            Self::UserShutdown => f.write_str("user shutdown"),
            Self::Kill => f.write_str("kill"),
            Self::Unreachable => f.write_str("unreachable"),
            Self::RemoteLinkUnreachable => f.write_str("remote link unreachable"),
            Self::Panic(err) => fmt::Display::fmt(err, f),
            Self::Failed(err) => write!(f, "failed ({err})"),
        }
    }
}

/// Unified one-way send failure covering both local and remote dead-ends (7 variants).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub enum SendError {
    /// Target actor has already terminated or closed its mailbox.
    ActorStopped,
    /// Target actor's bounded mailbox has reached capacity.
    MailboxFull,
    /// Remote connection outbound business write queue is full.
    WriteQueueFull,
    /// Remote proxy is no longer reachable due to link loss.
    ProxyUnreachable,
    /// Remote target actor was unpublished and its export generation invalidated.
    ActorUnpublished,
    /// No route exists to the target node (or lazy connect / NodeId verification failed).
    NoRouteToReceivingNode,
    /// Local `ActorSystem` is shutting down or already shut down.
    SystemShutdown,
}

impl SendError {
    /// Maps a synchronous [`SendError`] to the corresponding [`RequestError`].
    ///
    /// Used by `ResponsePromise::delegate*` to bounce failed forwards back to
    /// the original requester without triggering `BrokenPromise`.
    #[inline]
    pub const fn into_request_error(self) -> RequestError {
        match self {
            Self::ActorStopped => RequestError::ReceiverDown,
            Self::MailboxFull => RequestError::MailboxFull,
            Self::WriteQueueFull => RequestError::WriteQueueFull,
            Self::ProxyUnreachable => RequestError::RemoteLinkUnreachable,
            Self::ActorUnpublished => RequestError::ActorUnpublished,
            Self::NoRouteToReceivingNode => RequestError::NoRouteToReceivingNode,
            Self::SystemShutdown => RequestError::SystemShutdown,
        }
    }

    /// Returns the corresponding [`ErrorCode`] for diagnostics and telemetry.
    #[inline]
    pub const fn error_code(self) -> ErrorCode {
        match self {
            Self::ActorStopped => ErrorCode::RequestReceiverDown,
            Self::MailboxFull => ErrorCode::MailboxFull,
            Self::WriteQueueFull => ErrorCode::WriteQueueFull,
            Self::ProxyUnreachable => ErrorCode::RemoteLinkUnreachable,
            Self::ActorUnpublished => ErrorCode::ActorUnpublished,
            Self::NoRouteToReceivingNode => ErrorCode::NoRouteToReceivingNode,
            Self::SystemShutdown => ErrorCode::ActorSystemShutdown,
        }
    }
}

impl From<SendError> for RequestError {
    #[inline]
    fn from(err: SendError) -> Self {
        err.into_request_error()
    }
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ActorStopped => f.write_str("target actor stopped"),
            Self::MailboxFull => f.write_str("target mailbox full"),
            Self::WriteQueueFull => f.write_str("remote write queue full"),
            Self::ProxyUnreachable => f.write_str("remote proxy unreachable"),
            Self::ActorUnpublished => f.write_str("remote actor unpublished"),
            Self::NoRouteToReceivingNode => f.write_str("no route to receiving node"),
            Self::SystemShutdown => f.write_str("actor system shutdown"),
        }
    }
}

impl std::error::Error for SendError {}

/// Unified request-response failure covering all 11 termination branches.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub enum RequestError {
    /// Request deadline expired before a response arrived.
    Timeout,
    /// Target actor terminated before completing the request.
    ReceiverDown,
    /// Target acquired a `ResponsePromise` and dropped it without responding.
    BrokenPromise,
    /// Requester or system-wide pending request quota was exceeded.
    TooManyPendingRequests,
    /// Target actor's bounded mailbox was full when sending the request.
    MailboxFull,
    /// Remote connection outbound business write queue was full.
    WriteQueueFull,
    /// Remote transport connection dropped while the request was in flight.
    RemoteLinkUnreachable,
    /// Remote target actor was unpublished.
    ActorUnpublished,
    /// No route exists to the receiving node (or lazy connect / NodeId check failed).
    NoRouteToReceivingNode,
    /// Local `ActorSystem` is shutting down or already shut down.
    SystemShutdown,
    /// Explicit framework rejection or `ResponsePromise::fail(ActorError)`.
    Failed(ActorError),
}

impl RequestError {
    /// Returns the corresponding [`ErrorCode`].
    #[inline]
    pub const fn error_code(&self) -> ErrorCode {
        match self {
            Self::Timeout => ErrorCode::RequestTimeout,
            Self::ReceiverDown => ErrorCode::RequestReceiverDown,
            Self::BrokenPromise => ErrorCode::BrokenPromise,
            Self::TooManyPendingRequests => ErrorCode::TooManyPendingRequests,
            Self::MailboxFull => ErrorCode::MailboxFull,
            Self::WriteQueueFull => ErrorCode::WriteQueueFull,
            Self::RemoteLinkUnreachable => ErrorCode::RemoteLinkUnreachable,
            Self::ActorUnpublished => ErrorCode::ActorUnpublished,
            Self::NoRouteToReceivingNode => ErrorCode::NoRouteToReceivingNode,
            Self::SystemShutdown => ErrorCode::ActorSystemShutdown,
            Self::Failed(err) => err.code,
        }
    }
}

impl From<ActorError> for RequestError {
    #[inline]
    fn from(err: ActorError) -> Self {
        Self::Failed(err)
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("request timed out"),
            Self::ReceiverDown => f.write_str("request receiver down"),
            Self::BrokenPromise => f.write_str("response promise broken"),
            Self::TooManyPendingRequests => f.write_str("too many pending requests"),
            Self::MailboxFull => f.write_str("target mailbox full"),
            Self::WriteQueueFull => f.write_str("remote write queue full"),
            Self::RemoteLinkUnreachable => f.write_str("remote link unreachable"),
            Self::ActorUnpublished => f.write_str("remote actor unpublished"),
            Self::NoRouteToReceivingNode => f.write_str("no route to receiving node"),
            Self::SystemShutdown => f.write_str("actor system shutdown"),
            Self::Failed(err) => write!(f, "request failed: {err}"),
        }
    }
}

impl std::error::Error for RequestError {}

/// Failure returned by `spawn_ready` or `spawn_blocking_ready` when an actor
/// fails during `on_start` before reaching the ready state.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct SpawnFailed {
    /// Reason the actor failed to initialize.
    pub reason: ExitReason,
}

impl SpawnFailed {
    /// Constructs a `SpawnFailed` error wrapping `reason`.
    #[inline]
    pub const fn new(reason: ExitReason) -> Self {
        Self { reason }
    }
}

impl From<ExitReason> for SpawnFailed {
    #[inline]
    fn from(reason: ExitReason) -> Self {
        Self { reason }
    }
}

impl fmt::Display for SpawnFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "actor spawn failed: {}", self.reason)
    }
}

impl std::error::Error for SpawnFailed {}

/// Error returned when `ActorSystem::shutdown` exceeds its grace timeout and
/// some actors (typically stuck `BlockingActor` threads) still have not exited.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ShutdownError {
    /// Graceful shutdown timed out with actors still alive.
    Timeout {
        /// Addresses of actors still active when the shutdown deadline expired.
        remaining_actors: Vec<ActorAddr>,
    },
}

impl fmt::Display for ShutdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout { remaining_actors } => write!(
                f,
                "actor system shutdown timed out with {} remaining actor(s)",
                remaining_actors.len()
            ),
        }
    }
}

impl std::error::Error for ShutdownError {}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    use super::*;
    use crate::id::{ActorId, NodeId};

    fn assert_send_sync_clone<T: Send + Sync + Clone + 'static>() {}

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut h = DefaultHasher::new();
        value.hash(&mut h);
        h.finish()
    }

    #[test]
    fn error_types_satisfy_thread_safety_bounds() {
        assert_send_sync_clone::<ErrorCode>();
        assert_send_sync_clone::<ActorError>();
        assert_send_sync_clone::<PanicError>();
        assert_send_sync_clone::<ExitReason>();
        assert_send_sync_clone::<SendError>();
        assert_send_sync_clone::<RequestError>();
        assert_send_sync_clone::<SpawnFailed>();
        assert_send_sync_clone::<ShutdownError>();
    }

    #[test]
    fn actor_error_equality_and_hash_ignore_diagnostic_message() {
        let e1 = ActorError::new(ErrorCode::InvalidArgument);
        let e2 = ActorError::with_message(ErrorCode::InvalidArgument, "missing port");
        let e3 = ActorError::with_message(ErrorCode::InvalidArgument, "different detail");
        let e4 = ActorError::new(ErrorCode::UnknownActor);

        assert_eq!(e1, e2);
        assert_eq!(e2, e3);
        assert_ne!(e1, e4);

        assert_eq!(hash_of(&e1), hash_of(&e2));
        assert_eq!(hash_of(&e2), hash_of(&e3));

        let c1 = ActorError::custom(7, 42);
        let c2 = ActorError::custom_with_message(7, 42, "custom detail");
        let c3 = ActorError::custom(7, 43);
        assert_eq!(c1, c2);
        assert_eq!(hash_of(&c1), hash_of(&c2));
        assert_ne!(c1, c3);
        assert_eq!(c1.to_string(), "custom(7:42)");
        assert_eq!(c2.to_string(), "custom(7:42): custom detail");
    }

    #[test]
    fn exit_reason_is_normal_and_panic_payload_extraction() {
        assert!(ExitReason::Normal.is_normal());
        assert!(!ExitReason::Normal.is_abnormal());

        let abnormal_reasons = [
            ExitReason::Unknown,
            ExitReason::UserShutdown,
            ExitReason::Kill,
            ExitReason::Unreachable,
            ExitReason::RemoteLinkUnreachable,
            ExitReason::Panic(PanicError::new("boom")),
            ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument)),
        ];
        for reason in abnormal_reasons {
            assert!(!reason.is_normal());
            assert!(reason.is_abnormal());
            assert!(!reason.to_string().is_empty());
        }

        let str_payload: Box<dyn Any + Send> = Box::new("static panic");
        assert_eq!(
            PanicError::from_panic_payload(&*str_payload),
            PanicError::new("static panic")
        );

        let string_payload: Box<dyn Any + Send> = Box::new(String::from("owned panic"));
        assert_eq!(
            PanicError::from_panic_payload(&*string_payload),
            PanicError::new("owned panic")
        );

        let other_payload: Box<dyn Any + Send> = Box::new(12345u32);
        assert_eq!(
            PanicError::from_panic_payload(&*other_payload),
            PanicError::unknown()
        );
    }

    #[test]
    fn send_error_to_request_error_exact_bounce_mapping() {
        let cases = [
            (SendError::ActorStopped, RequestError::ReceiverDown),
            (SendError::MailboxFull, RequestError::MailboxFull),
            (SendError::WriteQueueFull, RequestError::WriteQueueFull),
            (
                SendError::ProxyUnreachable,
                RequestError::RemoteLinkUnreachable,
            ),
            (SendError::ActorUnpublished, RequestError::ActorUnpublished),
            (
                SendError::NoRouteToReceivingNode,
                RequestError::NoRouteToReceivingNode,
            ),
            (SendError::SystemShutdown, RequestError::SystemShutdown),
        ];

        for (send_err, expected_req_err) in cases {
            assert_eq!(send_err.into_request_error(), expected_req_err);
            assert_eq!(RequestError::from(send_err), expected_req_err);
            assert_eq!(send_err.error_code(), expected_req_err.error_code());
            assert!(!send_err.to_string().is_empty());
            assert!(!expected_req_err.to_string().is_empty());
        }
    }

    #[test]
    fn all_eleven_request_errors_and_lifecycle_errors_format_cleanly() {
        let req_errors = [
            RequestError::Timeout,
            RequestError::ReceiverDown,
            RequestError::BrokenPromise,
            RequestError::TooManyPendingRequests,
            RequestError::MailboxFull,
            RequestError::WriteQueueFull,
            RequestError::RemoteLinkUnreachable,
            RequestError::ActorUnpublished,
            RequestError::NoRouteToReceivingNode,
            RequestError::SystemShutdown,
            RequestError::Failed(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                "v1 != v2",
            )),
        ];
        assert_eq!(req_errors.len(), 11);
        for err in &req_errors {
            assert!(!err.to_string().is_empty());
            let _ = err.error_code();
        }

        let spawn_err = SpawnFailed::from(ExitReason::Failed(ActorError::new(
            ErrorCode::InvalidArgument,
        )));
        assert!(spawn_err.to_string().contains("invalid argument"));

        let shutdown_err = ShutdownError::Timeout {
            remaining_actors: vec![ActorAddr::new(NodeId(1), ActorId(16))],
        };
        assert!(shutdown_err.to_string().contains("1 remaining actor"));
    }
}
