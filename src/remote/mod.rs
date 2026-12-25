//! BASP-inspired distributed transport, multiplexing, proxies, and system services.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use crate::config::{ConnectConfig, ListenConfig};
use crate::id::NodeId;

pub(crate) mod connection;
pub(crate) mod dns;
pub(crate) mod export;
pub mod frame;
pub(crate) mod handshake;
pub(crate) mod link_session;
pub(crate) mod manager;
pub(crate) mod proxy;
pub(crate) mod registry_serv;
pub(crate) mod spawn_serv;
#[cfg(feature = "tls")]
pub(crate) mod tls;
pub(crate) mod transport;

pub use spawn_serv::{BlockingFactoryActor, RemoteSpawnable};

/// Transport security mode of a listening or advertised endpoint.
///
/// # Examples
///
/// ```
/// use raf::remote::TransportKind;
///
/// assert_eq!(TransportKind::Tcp.to_string(), "tcp");
/// assert_eq!(TransportKind::Tls.to_string(), "tls");
/// ```
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, serde::Serialize, serde::Deserialize,
)]
pub enum TransportKind {
    /// Plain TCP transport.
    Tcp,
    /// TLS-encrypted TCP transport.
    Tls,
}

impl fmt::Display for TransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp => f.write_str("tcp"),
            Self::Tls => f.write_str("tls"),
        }
    }
}

/// Network address target supporting either a direct [`SocketAddr`] (zero DNS
/// overhead) or an asynchronously resolved DNS hostname + port (e.g. Kubernetes
/// Headless Service endpoints).
///
/// # Examples
///
/// ```
/// use std::net::SocketAddr;
/// use raf::remote::EndpointAddr;
///
/// let sock: SocketAddr = "127.0.0.1:9000".parse()?;
/// let direct = EndpointAddr::from(sock);
/// assert_eq!(direct.as_socket(), Some(sock));
/// assert_eq!(direct.port(), 9000);
/// assert_eq!(direct.host_str(), None);
///
/// let dns = EndpointAddr::host("worker-0.raf.internal", 9443);
/// assert_eq!(dns.host_str(), Some("worker-0.raf.internal"));
/// assert_eq!(dns.to_string(), "worker-0.raf.internal:9443");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum EndpointAddr {
    /// Direct IPv4 or IPv6 socket address (bypasses DNS lookup).
    Socket(SocketAddr),
    /// Hostname + port resolved asynchronously via `tokio::net::lookup_host`.
    Host {
        /// RFC 1123 DNS hostname (up to 253 ASCII bytes).
        host: Arc<str>,
        /// Target TCP port.
        port: u16,
    },
}

impl EndpointAddr {
    /// Creates an [`EndpointAddr::Host`] from any hostname string and port.
    #[inline]
    pub fn host(host: impl Into<Arc<str>>, port: u16) -> Self {
        Self::Host {
            host: host.into(),
            port,
        }
    }

    /// Returns the target port.
    #[inline]
    pub const fn port(&self) -> u16 {
        match self {
            Self::Socket(addr) => addr.port(),
            Self::Host { port, .. } => *port,
        }
    }

    /// Returns the concrete [`SocketAddr`] if this is [`EndpointAddr::Socket`].
    #[inline]
    pub const fn as_socket(&self) -> Option<SocketAddr> {
        match self {
            Self::Socket(addr) => Some(*addr),
            Self::Host { .. } => None,
        }
    }

    /// Returns the hostname slice if this is [`EndpointAddr::Host`].
    #[inline]
    pub fn host_str(&self) -> Option<&str> {
        match self {
            Self::Socket(_) => None,
            Self::Host { host, .. } => Some(host.as_ref()),
        }
    }
}

impl fmt::Display for EndpointAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Socket(addr) => fmt::Display::fmt(addr, f),
            Self::Host { host, port } => {
                if host.contains(':') {
                    write!(f, "[{host}]:{port}")
                } else {
                    write!(f, "{host}:{port}")
                }
            }
        }
    }
}

impl From<SocketAddr> for EndpointAddr {
    #[inline]
    fn from(addr: SocketAddr) -> Self {
        Self::Socket(addr)
    }
}

impl From<(&str, u16)> for EndpointAddr {
    #[inline]
    fn from((host, port): (&str, u16)) -> Self {
        Self::Host {
            host: Arc::from(host),
            port,
        }
    }
}

impl From<(String, u16)> for EndpointAddr {
    #[inline]
    fn from((host, port): (String, u16)) -> Self {
        Self::Host {
            host: Arc::from(host),
            port,
        }
    }
}

impl From<(Arc<str>, u16)> for EndpointAddr {
    #[inline]
    fn from((host, port): (Arc<str>, u16)) -> Self {
        Self::Host { host, port }
    }
}

/// Reachable network endpoint advertised for remote actor discovery and
/// cross-node `ActorRef` propagation.
///
/// Remains `Copy` with public `addr: SocketAddr` & `transport: TransportKind`
/// for 100% v0.1.x compatibility; optional DNS hostname metadata travels via
/// [`EndpointAddr`], [`ListenConfig::with_advertised_host`], and
/// `WireActorRef`'s backward-compatible `FLAG_HOST_ADDR` extension.
///
/// # Examples
///
/// ```
/// use std::net::SocketAddr;
/// use raf::remote::{AdvertisedEndpoint, TransportKind};
///
/// let addr: SocketAddr = "127.0.0.1:9001".parse()?;
/// let tcp = AdvertisedEndpoint::tcp(addr);
/// assert_eq!(tcp.transport, TransportKind::Tcp);
/// assert_eq!(tcp.to_string(), "tcp://127.0.0.1:9001");
///
/// let tls = AdvertisedEndpoint::tls(addr);
/// assert_eq!(tls.transport, TransportKind::Tls);
/// assert_eq!(tls.to_string(), "tls://127.0.0.1:9001");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, serde::Serialize, serde::Deserialize,
)]
pub struct AdvertisedEndpoint {
    /// Socket address (IPv4 or IPv6 + port).
    pub addr: SocketAddr,
    /// Transport protocol (`Tcp` or `Tls`).
    pub transport: TransportKind,
}

impl AdvertisedEndpoint {
    /// Creates a plain TCP `AdvertisedEndpoint`.
    #[inline]
    pub const fn tcp(addr: SocketAddr) -> Self {
        Self {
            addr,
            transport: TransportKind::Tcp,
        }
    }

    /// Creates a TLS `AdvertisedEndpoint`.
    #[inline]
    pub const fn tls(addr: SocketAddr) -> Self {
        Self {
            addr,
            transport: TransportKind::Tls,
        }
    }
}

impl fmt::Display for AdvertisedEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.transport, self.addr)
    }
}

/// Listening endpoint specification passed to [`crate::ActorSystem::publish`] and
/// [`crate::ActorSystem::publish_named`].
///
/// Accepts a full [`ListenConfig`] (auto-opening the listener if not yet open),
/// an already-opened [`AdvertisedEndpoint`], or a plain TCP [`SocketAddr`].
///
/// # Examples
///
/// ```
/// use std::net::SocketAddr;
/// use raf::remote::{AdvertisedEndpoint, EndpointSpec};
///
/// let addr: SocketAddr = "127.0.0.1:9100".parse()?;
/// assert!(matches!(EndpointSpec::from(addr), EndpointSpec::Listen(_)));
/// assert!(matches!(
///     EndpointSpec::from(AdvertisedEndpoint::tcp(addr)),
///     EndpointSpec::Existing(_)
/// ));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub enum EndpointSpec {
    /// Full listener configuration (reuses existing open listener if identical,
    /// otherwise opens a new listener automatically).
    Listen(ListenConfig),
    /// Reference to a previously opened [`AdvertisedEndpoint`] (or a plain TCP
    /// endpoint that will be auto-opened if not yet listening).
    Existing(AdvertisedEndpoint),
}

impl From<ListenConfig> for EndpointSpec {
    #[inline]
    fn from(listen: ListenConfig) -> Self {
        Self::Listen(listen)
    }
}

impl From<AdvertisedEndpoint> for EndpointSpec {
    #[inline]
    fn from(ep: AdvertisedEndpoint) -> Self {
        Self::Existing(ep)
    }
}

impl From<SocketAddr> for EndpointSpec {
    #[inline]
    fn from(addr: SocketAddr) -> Self {
        Self::Listen(ListenConfig::tcp(addr))
    }
}

/// Target remote node specification for [`crate::ActorSystem::remote_lookup`]
/// and `remote_spawn` (SPEC §14.3 / Q77).
///
/// Supports connecting/reusing via [`ConnectConfig`], [`AdvertisedEndpoint`], or
/// plain TCP [`SocketAddr`], as well as reusing an already-connected peer by
/// [`NodeId`].
///
/// # Examples
///
/// ```
/// use std::net::SocketAddr;
/// use raf::NodeId;
/// use raf::remote::{EndpointAddr, RemoteTarget, TransportKind};
///
/// let sock: SocketAddr = "127.0.0.1:9200".parse()?;
/// assert!(matches!(RemoteTarget::from(sock), RemoteTarget::Connect(_)));
/// assert!(matches!(
///     RemoteTarget::from(("node-a.local", 9200)),
///     RemoteTarget::Host { port: 9200, transport: TransportKind::Tcp, .. }
/// ));
/// assert!(matches!(
///     RemoteTarget::from(EndpointAddr::host("node-b.local", 9201)),
///     RemoteTarget::Host { port: 9201, .. }
/// ));
/// assert!(matches!(RemoteTarget::from(NodeId::new(42)), RemoteTarget::Node(id) if id == NodeId::new(42)));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub enum RemoteTarget {
    /// Connect or reuse a connection using an explicit [`ConnectConfig`] (Plain or TLS).
    Connect(ConnectConfig),
    /// Target an [`AdvertisedEndpoint`] (reuses an existing connection to that
    /// endpoint if available, or auto-connects for plain TCP).
    Advertised(AdvertisedEndpoint),
    /// Target a DNS hostname + port (reuses an existing connection or resolves
    /// asynchronously via DNS + Happy Eyeballs).
    Host {
        /// Target RFC 1123 hostname.
        host: Arc<str>,
        /// Target port.
        port: u16,
        /// Transport mode (`Tcp` or `Tls`).
        transport: TransportKind,
    },
    /// Reuse an already-established connection to the remote peer identified by
    /// [`NodeId`] (or query locally if `NodeId == self.node_id()`).
    Node(NodeId),
}

impl From<ConnectConfig> for RemoteTarget {
    #[inline]
    fn from(cfg: ConnectConfig) -> Self {
        Self::Connect(cfg)
    }
}

impl From<AdvertisedEndpoint> for RemoteTarget {
    #[inline]
    fn from(ep: AdvertisedEndpoint) -> Self {
        Self::Advertised(ep)
    }
}

impl From<SocketAddr> for RemoteTarget {
    #[inline]
    fn from(addr: SocketAddr) -> Self {
        Self::Connect(ConnectConfig::tcp(addr))
    }
}

impl From<EndpointAddr> for RemoteTarget {
    #[inline]
    fn from(addr: EndpointAddr) -> Self {
        match addr {
            EndpointAddr::Socket(sock) => Self::Connect(ConnectConfig::tcp(sock)),
            EndpointAddr::Host { host, port } => Self::Host {
                host,
                port,
                transport: TransportKind::Tcp,
            },
        }
    }
}

impl From<(&str, u16)> for RemoteTarget {
    #[inline]
    fn from((host, port): (&str, u16)) -> Self {
        Self::Host {
            host: Arc::from(host),
            port,
            transport: TransportKind::Tcp,
        }
    }
}

impl From<(String, u16)> for RemoteTarget {
    #[inline]
    fn from((host, port): (String, u16)) -> Self {
        Self::Host {
            host: Arc::from(host),
            port,
            transport: TransportKind::Tcp,
        }
    }
}

impl From<NodeId> for RemoteTarget {
    #[inline]
    fn from(node_id: NodeId) -> Self {
        Self::Node(node_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_address_and_target_types_display_and_conversions() {
        assert_eq!(TransportKind::Tcp.to_string(), "tcp");
        assert_eq!(TransportKind::Tls.to_string(), "tls");

        let sock: SocketAddr = "127.0.0.1:9300".parse().unwrap();
        let ep_sock = EndpointAddr::from(sock);
        assert_eq!(ep_sock.port(), 9300);
        assert_eq!(ep_sock.as_socket(), Some(sock));
        assert_eq!(ep_sock.host_str(), None);
        assert_eq!(ep_sock.to_string(), "127.0.0.1:9300");

        let ep_host = EndpointAddr::from(("svc.local".to_owned(), 9301));
        assert_eq!(ep_host.port(), 9301);
        assert_eq!(ep_host.as_socket(), None);
        assert_eq!(ep_host.host_str(), Some("svc.local"));
        assert_eq!(ep_host.to_string(), "svc.local:9301");

        let ep_v6_host = EndpointAddr::from((Arc::<str>::from("::1"), 9302));
        assert_eq!(ep_v6_host.to_string(), "[::1]:9302");

        let adv_tcp = AdvertisedEndpoint::tcp(sock);
        let adv_tls = AdvertisedEndpoint::tls(sock);
        assert_eq!(adv_tcp.to_string(), "tcp://127.0.0.1:9300");
        assert_eq!(adv_tls.to_string(), "tls://127.0.0.1:9300");

        assert!(matches!(
            EndpointSpec::from(ListenConfig::tcp(sock)),
            EndpointSpec::Listen(_)
        ));
        assert!(matches!(
            EndpointSpec::from(adv_tcp),
            EndpointSpec::Existing(e) if e == adv_tcp
        ));
        assert!(matches!(EndpointSpec::from(sock), EndpointSpec::Listen(_)));

        assert!(matches!(
            RemoteTarget::from(ConnectConfig::tcp(sock)),
            RemoteTarget::Connect(_)
        ));
        assert!(matches!(
            RemoteTarget::from(adv_tls),
            RemoteTarget::Advertised(e) if e == adv_tls
        ));
        assert!(matches!(
            RemoteTarget::from(EndpointAddr::Socket(sock)),
            RemoteTarget::Connect(_)
        ));
        assert!(matches!(
            RemoteTarget::from(("host.local".to_owned(), 9303)),
            RemoteTarget::Host {
                port: 9303,
                transport: TransportKind::Tcp,
                ..
            }
        ));
        assert!(matches!(
            RemoteTarget::from(NodeId::new(7)),
            RemoteTarget::Node(id) if id == NodeId::new(7)
        ));
    }
}
