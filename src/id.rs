//! Identity, addressing, protocol metadata, and generation primitives.
//!
//! All types in this module are zero-dependency value types free of any runtime
//! locks or Tokio coupling.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Unique identifier for a single `ActorSystem` runtime instance.
///
/// Generated from OS cryptographically secure randomness on startup. Every node
/// restart MUST produce a new `NodeId`. Used for routing only — security
/// authentication is handled by TLS certificates.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct NodeId(pub u64);

impl NodeId {
    /// Sentinel value representing an unassigned or invalid node.
    pub const INVALID: Self = Self(0);

    /// Constructs a `NodeId` from a raw `u64`.
    #[inline]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Generates a non-zero `NodeId` using OS randomness (`getrandom`).
    ///
    /// # Panics
    ///
    /// Panics if the underlying OS random number generator fails.
    pub fn random() -> Self {
        Self(random_nonzero_u64())
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// Per-instance handshake nonce distinguishing two processes that might collide
/// on a randomly generated `NodeId`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct InstanceNonce(pub u64);

impl InstanceNonce {
    /// Constructs an `InstanceNonce` from a raw `u64`.
    #[inline]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Generates a non-zero `InstanceNonce` using OS randomness (`getrandom`).
    ///
    /// # Panics
    ///
    /// Panics if the underlying OS random number generator fails.
    pub fn random() -> Self {
        Self(random_nonzero_u64())
    }
}

impl fmt::Display for InstanceNonce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// Strategy trait for generating `NodeId` and `InstanceNonce` values.
///
/// Production systems use [`OsRandomIdentityGenerator`]; tests can inject a
/// deterministic generator (such as [`DeterministicIdentityGenerator`]) via
/// `ActorSystemConfig`.
pub trait NodeIdGenerator: Send + Sync + fmt::Debug + 'static {
    /// Generates a `NodeId` for a newly created `ActorSystem`.
    fn next_node_id(&self) -> NodeId;

    /// Generates an `InstanceNonce` for a newly created `ActorSystem`.
    fn next_instance_nonce(&self) -> InstanceNonce;
}

/// Production identity generator backed by OS cryptographic randomness (`getrandom`).
#[derive(Clone, Copy, Default, Debug)]
pub struct OsRandomIdentityGenerator;

impl NodeIdGenerator for OsRandomIdentityGenerator {
    fn next_node_id(&self) -> NodeId {
        NodeId::random()
    }

    fn next_instance_nonce(&self) -> InstanceNonce {
        InstanceNonce::random()
    }
}

/// Deterministic identity generator intended for reproducible tests.
#[derive(Debug)]
pub struct DeterministicIdentityGenerator {
    next_node: AtomicU64,
    next_nonce: AtomicU64,
}

impl DeterministicIdentityGenerator {
    /// Creates a deterministic generator starting at `start_node_id` and `start_nonce`.
    ///
    /// Values increment monotonically by 1 on each call.
    pub const fn new(start_node_id: u64, start_nonce: u64) -> Self {
        Self {
            next_node: AtomicU64::new(start_node_id),
            next_nonce: AtomicU64::new(start_nonce),
        }
    }

    /// Wraps this generator in an `Arc<dyn NodeIdGenerator>`.
    pub fn into_arc(self) -> Arc<dyn NodeIdGenerator> {
        Arc::new(self)
    }
}

impl NodeIdGenerator for DeterministicIdentityGenerator {
    fn next_node_id(&self) -> NodeId {
        NodeId(self.next_node.fetch_add(1, Ordering::Relaxed))
    }

    fn next_instance_nonce(&self) -> InstanceNonce {
        InstanceNonce(self.next_nonce.fetch_add(1, Ordering::Relaxed))
    }
}

/// Node-local monotonically increasing actor identifier.
///
/// IDs `1` and `2` are reserved for built-in remote system services (`RegistryServ`
/// and `SpawnServ`). User-spawned actors start from [`ActorId::FIRST_USER_ID`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct ActorId(pub u64);

impl ActorId {
    /// Sentinel value representing no actor.
    pub const INVALID: Self = Self(0);
    /// Reserved system actor ID for `RegistryServ` (remote lookup service).
    pub const REGISTRY_SERV: Self = Self(1);
    /// Reserved system actor ID for `SpawnServ` (remote spawn service).
    pub const SPAWN_SERV: Self = Self(2);
    /// First ID allocated to user-created actors and endpoints.
    pub const FIRST_USER_ID: u64 = 16;

    /// Constructs an `ActorId` from a raw `u64`.
    #[inline]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Returns `true` if this ID belongs to a reserved built-in system service.
    #[inline]
    pub const fn is_reserved_system(self) -> bool {
        self.0 > 0 && self.0 < Self::FIRST_USER_ID
    }
}

impl fmt::Display for ActorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Compact 16-byte global actor address (`NodeId` + `ActorId`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(C)]
pub struct ActorAddr {
    /// Node instance hosting this actor.
    pub node_id: NodeId,
    /// Node-local actor identifier.
    pub actor_id: ActorId,
}

const _: () = assert!(std::mem::size_of::<ActorAddr>() == 16);
const _: () = assert!(std::mem::align_of::<ActorAddr>() == 8);

impl ActorAddr {
    /// Sentinel invalid actor address.
    pub const INVALID: Self = Self {
        node_id: NodeId::INVALID,
        actor_id: ActorId::INVALID,
    };

    /// Constructs an `ActorAddr` from its node and actor IDs.
    #[inline]
    pub const fn new(node_id: NodeId, actor_id: ActorId) -> Self {
        Self { node_id, actor_id }
    }

    /// Returns `true` if either component is zero/invalid.
    #[inline]
    pub const fn is_invalid(self) -> bool {
        self.node_id.0 == 0 || self.actor_id.0 == 0
    }
}

impl fmt::Display for ActorAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.node_id, self.actor_id)
    }
}

/// Cluster/application namespace identifier checked during remote handshake.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
#[cfg_attr(
    any(feature = "remote", feature = "serde-config"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(transparent)]
pub struct ApplicationId(pub u64);

impl ApplicationId {
    /// Default application ID (`0`).
    pub const DEFAULT: Self = Self(0);

    /// Constructs an `ApplicationId` from a raw `u64`.
    #[inline]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ApplicationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "app-{:016x}", self.0)
    }
}

/// Deterministic 64-bit hash identifying a static actor protocol.
///
/// Computed at compile time from the explicit wire protocol name — never from
/// `std::any::type_name()`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct ProtocolId(pub u64);

impl ProtocolId {
    /// Constructs a `ProtocolId` from a raw `u64`.
    #[inline]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ProtocolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{:016x}", self.0)
    }
}

/// Explicit protocol schema version exchanged during lookup and handshake.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct ProtocolVersion(pub u32);

impl ProtocolVersion {
    /// Default initial protocol version (`1`).
    pub const V1: Self = Self(1);

    /// Constructs a `ProtocolVersion` from a raw `u32`.
    #[inline]
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    /// Returns the raw `u32` value.
    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl fmt::Display for ProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.0)
    }
}

/// Deterministic 32-bit identifier for a message variant within a protocol.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct VariantId(pub u32);

impl VariantId {
    /// Constructs a `VariantId` from a raw `u32`.
    #[inline]
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    /// Returns the raw `u32` value.
    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl fmt::Display for VariantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{:08x}", self.0)
    }
}

/// Wire codec identifier negotiated per protocol.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct CodecId(pub u16);

impl CodecId {
    /// First-class handwritten zero-overhead binary wire codec.
    pub const RAF_BINARY: Self = Self(1);
    /// Native wincode schema with the variant ID in the RAF header.
    pub const WINCODE: Self = Self(2);
    /// Default Serde bridge using wincode primitives.
    pub const WINCODE_SERDE: Self = Self(3);

    /// Constructs a custom `CodecId` from a raw `u16`.
    #[inline]
    pub const fn new(raw: u16) -> Self {
        Self(raw)
    }

    /// Returns the raw `u16` value.
    #[inline]
    pub const fn as_u16(self) -> u16 {
        self.0
    }
}

impl fmt::Display for CodecId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::RAF_BINARY => f.write_str("raf_binary(1)"),
            Self::WINCODE => f.write_str("wincode(2)"),
            Self::WINCODE_SERDE => f.write_str("wincode_serde(3)"),
            Self(other) => write!(f, "codec({other})"),
        }
    }
}

/// Opaque handle identifying a single `monitor` registration.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[repr(transparent)]
pub struct MonitorId(pub(crate) u64);

impl MonitorId {
    /// Creates a new `MonitorId` (internal to `raf`).
    #[allow(dead_code)]
    #[inline]
    pub(crate) const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value for diagnostics and logging.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for MonitorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mon#{}", self.0)
    }
}

/// Opaque handle identifying a single `monitor_node` registration.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[repr(transparent)]
pub struct NodeMonitorId(pub(crate) u64);

impl NodeMonitorId {
    /// Creates a new `NodeMonitorId` (internal to `raf`).
    #[allow(dead_code)]
    #[inline]
    pub(crate) const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw `u64` value for diagnostics and logging.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for NodeMonitorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "node-mon#{}", self.0)
    }
}

/// Monotonic export generation for a remotely exported actor.
///
/// Incremented only when an actor's active remote export binding count drops
/// from `> 0` to `0`, preventing stale remote proxies from reaching a
/// subsequently re-published actor.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
#[repr(transparent)]
pub struct ExportGeneration(pub u32);

impl ExportGeneration {
    /// Initial generation before any export withdrawal occurs.
    pub const INITIAL: Self = Self(0);

    /// Constructs an `ExportGeneration` from a raw `u32`.
    #[inline]
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    /// Returns the raw `u32` value.
    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }

    /// Returns the next generation, saturating at `u32::MAX` so generation
    /// numbers can never wrap back to [`Self::INITIAL`] (`0`) and alias stale
    /// proxies.
    #[inline]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for ExportGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "gen#{}", self.0)
    }
}

/// Request timeout specification.
///
/// Pass either a `Duration` (via [`From<Duration>`]), [`Timeout::Infinite`], or
/// the prelude convenience alias [`TIMEOUT_INFINITE`] to request APIs.
///
/// Note: [`Timeout::Infinite`] requests still consume the endpoint (1,024) and
/// system-wide (65,536) pending request quotas.
///
/// # Example
///
/// ```
/// use std::time::Duration;
/// use raf::id::{TIMEOUT_INFINITE, Timeout};
///
/// let bounded: Timeout = Duration::from_secs(5).into();
/// assert_eq!(bounded.as_duration(), Some(Duration::from_secs(5)));
/// assert!(!bounded.is_infinite());
///
/// assert!(TIMEOUT_INFINITE.is_infinite());
/// assert_eq!(TIMEOUT_INFINITE.as_duration(), None);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Timeout {
    /// Bounded duration until the request fails with `RequestError::Timeout`.
    Duration(Duration),
    /// Wait indefinitely until a reply arrives, the receiver dies, or the
    /// request future is dropped.
    Infinite,
}

impl Timeout {
    /// Returns the timeout duration if bounded, or `None` if [`Timeout::Infinite`].
    #[inline]
    pub const fn as_duration(self) -> Option<Duration> {
        match self {
            Self::Duration(d) => Some(d),
            Self::Infinite => None,
        }
    }

    /// Returns `true` if this timeout is [`Timeout::Infinite`].
    #[inline]
    pub const fn is_infinite(self) -> bool {
        matches!(self, Self::Infinite)
    }
}

impl From<Duration> for Timeout {
    #[inline]
    fn from(duration: Duration) -> Self {
        Self::Duration(duration)
    }
}

impl fmt::Display for Timeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Duration(d) => write!(f, "{d:?}"),
            Self::Infinite => f.write_str("infinite"),
        }
    }
}

/// Convenience constant alias for [`Timeout::Infinite`].
///
/// Pass `TIMEOUT_INFINITE` (or [`Timeout::Infinite`]) to any request API
/// accepting `impl Into<Timeout>`, such as:
/// - `client.mail(req).request(&target, TIMEOUT_INFINITE).await`
/// - `ctx.mail(req).request(&target, TIMEOUT_INFINITE).await`
/// - `sync_request(&target, req, TIMEOUT_INFINITE)`
/// - `client.mail(req).fan_out_request(&targets, TIMEOUT_INFINITE)`
///
/// Even with an infinite timeout, the request never hangs permanently when the
/// receiver dies or drops a deferred promise: RAF immediately returns
/// `RequestError::ReceiverDown` or `RequestError::BrokenPromise`, and dropping
/// the request future cancels and reclaims the pending slot cleanly.
pub const TIMEOUT_INFINITE: Timeout = Timeout::Infinite;

fn random_nonzero_u64() -> u64 {
    let mut buf = [0u8; 8];
    loop {
        getrandom::getrandom(&mut buf)
            .expect("OS cryptographic RNG (getrandom) failed while generating node identity");
        let val = u64::from_le_bytes(buf);
        if val != 0 {
            return val;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::mem::{align_of, size_of};
    use std::time::Duration;

    use super::*;

    #[test]
    fn actor_addr_layout_is_16_bytes() {
        assert_eq!(size_of::<NodeId>(), 8);
        assert_eq!(size_of::<ActorId>(), 8);
        assert_eq!(size_of::<ActorAddr>(), 16);
        assert_eq!(align_of::<ActorAddr>(), 8);
    }

    #[test]
    fn random_node_id_and_nonce_are_nonzero_and_distinct() {
        let mut nodes = HashSet::new();
        let mut nonces = HashSet::new();
        for _ in 0..64 {
            let node = NodeId::random();
            let nonce = InstanceNonce::random();
            assert_ne!(node, NodeId::INVALID);
            assert_ne!(nonce.as_u64(), 0);
            nodes.insert(node);
            nonces.insert(nonce);
        }
        assert_eq!(nodes.len(), 64);
        assert_eq!(nonces.len(), 64);
    }

    #[test]
    fn deterministic_identity_generator_is_repeatable() {
        let generator = DeterministicIdentityGenerator::new(100, 500);
        assert_eq!(generator.next_node_id(), NodeId(100));
        assert_eq!(generator.next_node_id(), NodeId(101));
        assert_eq!(generator.next_instance_nonce(), InstanceNonce(500));
        assert_eq!(generator.next_instance_nonce(), InstanceNonce(501));

        let os = OsRandomIdentityGenerator;
        assert_ne!(os.next_node_id(), NodeId::INVALID);
        assert_ne!(os.next_instance_nonce().as_u64(), 0);
    }

    #[test]
    fn reserved_actor_ids_and_addr_validity() {
        assert!(!ActorId::INVALID.is_reserved_system());
        assert!(ActorId::REGISTRY_SERV.is_reserved_system());
        assert!(ActorId::SPAWN_SERV.is_reserved_system());
        assert!(!ActorId::new(ActorId::FIRST_USER_ID).is_reserved_system());

        assert!(ActorAddr::INVALID.is_invalid());
        assert!(ActorAddr::new(NodeId(1), ActorId::INVALID).is_invalid());
        assert!(ActorAddr::new(NodeId::INVALID, ActorId(1)).is_invalid());
        assert!(!ActorAddr::new(NodeId(1), ActorId(16)).is_invalid());
    }

    #[test]
    fn codec_generation_timeout_and_display_formatting() {
        assert_eq!(CodecId::RAF_BINARY, CodecId(1));
        assert_eq!(CodecId::WINCODE, CodecId(2));
        assert_eq!(CodecId::WINCODE_SERDE, CodecId(3));
        assert_eq!(CodecId::RAF_BINARY.to_string(), "raf_binary(1)");
        assert_eq!(CodecId::WINCODE.to_string(), "wincode(2)");
        assert_eq!(CodecId::WINCODE_SERDE.to_string(), "wincode_serde(3)");
        assert_eq!(CodecId::new(99).to_string(), "codec(99)");

        let g0 = ExportGeneration::INITIAL;
        assert_eq!(g0.as_u32(), 0);
        assert_eq!(g0.next(), ExportGeneration(1));
        assert_eq!(
            ExportGeneration(u32::MAX).next(),
            ExportGeneration(u32::MAX)
        );
        assert_eq!(g0.next().to_string(), "gen#1");

        let addr = ActorAddr::new(NodeId(0x1a2b), ActorId(42));
        assert_eq!(addr.to_string(), "0000000000001a2b:42");
        assert_eq!(ApplicationId::new(0x10).to_string(), "app-0000000000000010");
        assert_eq!(
            ProtocolId::new(0xdead_beef).to_string(),
            "0x00000000deadbeef"
        );
        assert_eq!(ProtocolVersion::V1.to_string(), "v1");
        assert_eq!(VariantId::new(0xabcd).to_string(), "0x0000abcd");
        assert_eq!(MonitorId::new(7).to_string(), "mon#7");
        assert_eq!(NodeMonitorId::new(9).to_string(), "node-mon#9");

        let bounded: Timeout = Duration::from_millis(250).into();
        assert!(!bounded.is_infinite());
        assert_eq!(bounded.as_duration(), Some(Duration::from_millis(250)));
        assert!(Timeout::Infinite.is_infinite());
        assert_eq!(Timeout::Infinite.as_duration(), None);
        assert_eq!(Timeout::Infinite.to_string(), "infinite");
        assert_eq!(TIMEOUT_INFINITE, Timeout::Infinite);
        assert!(TIMEOUT_INFINITE.is_infinite());
        assert_eq!(TIMEOUT_INFINITE.as_duration(), None);
        assert_eq!(TIMEOUT_INFINITE.to_string(), "infinite");
    }
}
