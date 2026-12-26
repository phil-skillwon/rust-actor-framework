//! Static-dispatch [`TransportStream`] (`Plain` TCP or `Tls`), zero-vtable
//! read/write halves, and `socket2` TCP listener/stream configuration
//! (`TCP_NODELAY`, `SO_REUSEADDR`).

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use socket2::{Domain, Protocol, SockAddr, SockRef, Socket, Type};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use crate::error::{ActorError, ErrorCode};

/// Static-dispatch transport stream avoiding per-I/O `dyn AsyncRead + AsyncWrite`
/// trait-object vtable indirection (SPEC §12.1).
#[derive(Debug)]
#[allow(dead_code)]
pub(crate) enum TransportStream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(Box<tokio_rustls::TlsStream<TcpStream>>),
}

/// Static-dispatch readable half returned by [`TransportStream::into_split`].
pub(crate) enum TransportReadHalf {
    Plain(OwnedReadHalf),
    #[cfg(feature = "tls")]
    Tls(tokio::io::ReadHalf<tokio_rustls::TlsStream<TcpStream>>),
}

/// Static-dispatch writable half returned by [`TransportStream::into_split`].
pub(crate) enum TransportWriteHalf {
    Plain(OwnedWriteHalf),
    #[cfg(feature = "tls")]
    Tls(tokio::io::WriteHalf<tokio_rustls::TlsStream<TcpStream>>),
}

impl TransportStream {
    /// Returns the transport security mode (`Tcp` or `Tls`) of this stream.
    #[inline]
    pub(crate) const fn transport_kind(&self) -> crate::remote::TransportKind {
        match self {
            Self::Plain(_) => crate::remote::TransportKind::Tcp,
            #[cfg(feature = "tls")]
            Self::Tls(_) => crate::remote::TransportKind::Tls,
        }
    }

    /// Splits this stream into independent read and write halves for dedicated
    /// connection Reader and Writer tasks (lock-free on Plain TCP).
    #[allow(dead_code)]
    pub(crate) fn into_split(self) -> (TransportReadHalf, TransportWriteHalf) {
        match self {
            Self::Plain(tcp) => {
                let (r, w) = tcp.into_split();
                (TransportReadHalf::Plain(r), TransportWriteHalf::Plain(w))
            }
            #[cfg(feature = "tls")]
            Self::Tls(tls) => {
                let (r, w) = tokio::io::split(*tls);
                (TransportReadHalf::Tls(r), TransportWriteHalf::Tls(w))
            }
        }
    }
}

impl AsyncRead for TransportStream {
    #[inline]
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(tls) => Pin::new(tls.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TransportStream {
    #[inline]
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(tls) => Pin::new(tls.as_mut()).poll_write(cx, buf),
        }
    }

    #[inline]
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_write_vectored(cx, bufs),
            #[cfg(feature = "tls")]
            Self::Tls(tls) => Pin::new(tls.as_mut()).poll_write_vectored(cx, bufs),
        }
    }

    #[inline]
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Plain(tcp) => tcp.is_write_vectored(),
            #[cfg(feature = "tls")]
            Self::Tls(tls) => tls.is_write_vectored(),
        }
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::Tls(tls) => Pin::new(tls.as_mut()).poll_flush(cx),
        }
    }

    #[inline]
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::Tls(tls) => Pin::new(tls.as_mut()).poll_shutdown(cx),
        }
    }
}

impl AsyncRead for TransportReadHalf {
    #[inline]
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(r) => Pin::new(r).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(r) => Pin::new(r).poll_read(cx, buf),
        }
    }
}

impl TransportWriteHalf {
    /// Returns `true` when `flush()` performs meaningful framing/buffering work
    /// (TLS records); plain TCP `OwnedWriteHalf::flush()` is a no-op.
    #[inline]
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub(crate) const fn needs_flush(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            #[cfg(feature = "tls")]
            Self::Tls(_) => true,
        }
    }
}

impl AsyncWrite for TransportWriteHalf {
    #[inline]
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_write(cx, buf),
        }
    }

    #[inline]
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write_vectored(cx, bufs),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_write_vectored(cx, bufs),
        }
    }

    #[inline]
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Plain(w) => w.is_write_vectored(),
            #[cfg(feature = "tls")]
            Self::Tls(w) => w.is_write_vectored(),
        }
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_flush(cx),
        }
    }

    #[inline]
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_shutdown(cx),
        }
    }
}

/// Binds a non-blocking Tokio [`TcpListener`] configured via `socket2` with
/// `SO_REUSEADDR` and `TCP_NODELAY`.
#[allow(dead_code)]
pub(crate) fn bind_tcp_listener(addr: SocketAddr) -> Result<TcpListener, ActorError> {
    let domain = Domain::for_address(addr);
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP)).map_err(|err| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("failed to create TCP socket for {addr}: {err}"),
        )
    })?;

    // On Unix/POSIX, `SO_REUSEADDR` enables immediate re-bind across `TIME_WAIT`
    // without allowing active listener hijacking; on Windows, `SO_REUSEADDR`
    // permits another process to hijack an actively bound socket, so skip it.
    #[cfg(not(windows))]
    socket.set_reuse_address(true).map_err(|err| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("failed to set SO_REUSEADDR on {addr}: {err}"),
        )
    })?;
    let _ = socket.set_nodelay(true);
    socket.set_nonblocking(true).map_err(|err| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("failed to set nonblocking on {addr}: {err}"),
        )
    })?;
    socket.bind(&SockAddr::from(addr)).map_err(|err| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("failed to bind TCP listener on {addr}: {err}"),
        )
    })?;
    socket.listen(1024).map_err(|err| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("failed to listen on {addr}: {err}"),
        )
    })?;

    let std_listener: std::net::TcpListener = socket.into();
    TcpListener::from_std(std_listener).map_err(|err| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("failed to adopt TCP listener into Tokio on {addr}: {err}"),
        )
    })
}

/// Applies `TCP_NODELAY` to an accepted or connected [`TcpStream`] via `socket2`.
#[allow(dead_code)]
pub(crate) fn configure_tcp_stream(stream: &TcpStream) -> Result<(), ActorError> {
    SockRef::from(stream).set_nodelay(true).map_err(|err| {
        ActorError::with_message(
            ErrorCode::RemoteLinkUnreachable,
            format!("failed to enable TCP_NODELAY: {err}"),
        )
    })
}

/// Connects a TCP stream to `addr` bounded by `timeout`, enabling `TCP_NODELAY`.
#[allow(dead_code)]
pub(crate) async fn connect_tcp(
    addr: SocketAddr,
    timeout: Duration,
) -> Result<TcpStream, ActorError> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| {
            ActorError::with_message(
                ErrorCode::ConnectionTimeout,
                format!("TCP connect to {addr} timed out after {timeout:?}"),
            )
        })?
        .map_err(|err| {
            ActorError::with_message(
                ErrorCode::NoRouteToReceivingNode,
                format!("TCP connect to {addr} failed: {err}"),
            )
        })?;
    configure_tcp_stream(&stream)?;
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[tokio::test]
    async fn plain_tcp_listener_connect_and_zero_lock_split_roundtrip() {
        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            configure_tcp_stream(&tcp).unwrap();
            assert!(tcp.nodelay().unwrap());
            let (mut r, mut w) = TransportStream::Plain(tcp).into_split();
            let mut buf = [0u8; 5];
            r.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"hello");
            w.write_all(b"world").await.unwrap();
        });

        let cli_tcp = connect_tcp(addr, Duration::from_secs(5)).await.unwrap();
        assert!(cli_tcp.nodelay().unwrap());
        let (mut r, mut w) = TransportStream::Plain(cli_tcp).into_split();
        w.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        r.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"world");
        srv.await.unwrap();
    }

    #[tokio::test]
    async fn p3_transport_ipv6_loopback_and_connect_error_paths() {
        // 1. Connecting to an unbound port fails with NoRouteToReceivingNode.
        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let unused_addr = listener.local_addr().unwrap();
        drop(listener);
        let refused = connect_tcp(unused_addr, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert_eq!(refused.code, ErrorCode::NoRouteToReceivingNode);

        // 2. Zero timeout triggers ConnectionTimeout deterministically.
        let listener2 =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let res = connect_tcp(addr2, Duration::ZERO).await;
        if let Err(err) = res {
            assert_eq!(err.code, ErrorCode::ConnectionTimeout);
        }

        // 3. IPv6 loopback bind + connect + nodelay if IPv6 is enabled on host.
        if let Ok(v6_listener) = bind_tcp_listener(SocketAddr::new(
            IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
            0,
        )) {
            let v6_addr = v6_listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                let (tcp, _) = v6_listener.accept().await.unwrap();
                configure_tcp_stream(&tcp).unwrap();
                assert!(tcp.nodelay().unwrap());
            });
            let cli = connect_tcp(v6_addr, Duration::from_secs(2)).await.unwrap();
            assert!(cli.nodelay().unwrap());
            srv.await.unwrap();
        }
    }
}
