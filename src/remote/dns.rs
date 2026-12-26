//! Asynchronous DNS / hostname validation, resolution, and Happy-Eyeballs TCP
//! connector (Stage 2 `S46`, RFC 1123 + RFC 8305).
//!
//! Pure `SocketAddr` endpoints bypass DNS resolution completely with zero extra
//! overhead. Hostname endpoints resolve asynchronously via
//! `tokio::net::lookup_host` and interleave IPv6/IPv4 candidates with staggered
//! concurrent connection attempts so unreachable address families never stall
//! connection establishment.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::task::JoinSet;

use crate::error::{ActorError, ErrorCode};
use crate::remote::EndpointAddr;
use crate::remote::transport::{configure_tcp_stream, connect_tcp};

/// Maximum legal DNS hostname length in bytes (RFC 1035 / RFC 1123).
pub(crate) const MAX_HOSTNAME_LEN: usize = 253;

/// Maximum legal length of a single DNS label between dots (RFC 1035).
const MAX_LABEL_LEN: usize = 63;

/// Stagger delay between interleaved address-family dials (RFC 8305 Happy Eyeballs).
const HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(150);

/// Returns `true` when `ip` (including IPv4-mapped IPv6 addresses such as
/// `::ffff:0.0.0.0`, `::ffff:224.0.0.1`, or `::ffff:255.255.255.255`) is
/// unspecified, multicast, or limited broadcast — and therefore forbidden as a
/// dialable or advertised remote peer target (`REM-B1`).
#[inline]
pub(crate) fn is_forbidden_ip(ip: IpAddr) -> bool {
    let check_ip = match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        v4 => v4,
    };
    let is_broadcast = matches!(check_ip, IpAddr::V4(v4) if v4.is_broadcast());
    check_ip.is_unspecified() || check_ip.is_multicast() || is_broadcast
}

/// Returns `true` when the final DNS label is all-decimal or `0x`/`0X` hex
/// (WHATWG URL Standard "ends in a number" / RFC 3696 §2). OS resolvers such
/// as glibc `getaddrinfo` / `inet_aton` interpret non-canonical numeric
/// shorthand strings (e.g. `"0"`, `"0.0"`, `"0x0"`, `"224.1"`, `"0xffffffff"`,
/// `"0377.0377.0377.0377"`) as IPv4 literals even though `IpAddr::from_str`
/// rejects them (`REM-B1`).
#[inline]
fn ends_in_a_number(trimmed: &str) -> bool {
    let last = trimmed.rsplit('.').next().unwrap_or(trimmed);
    if last.is_empty() {
        return false;
    }
    if last.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    let b = last.as_bytes();
    b.len() >= 2
        && b[0] == b'0'
        && (b[1] == b'x' || b[1] == b'X')
        && b[2..].iter().all(|c| c.is_ascii_hexdigit())
}

/// Validates an RFC 1123 DNS hostname (length `1..=253`, ASCII `[A-Za-z0-9.-]`,
/// labels `1..=63` bytes neither starting nor ending with `-`, no empty labels,
/// no control/whitespace/URI/port characters, and no non-canonical `inet_aton`
/// numeric IPv4 shorthand).
pub(crate) fn validate_hostname_with_code(host: &str, code: ErrorCode) -> Result<(), ActorError> {
    if host.is_empty() || host.len() > MAX_HOSTNAME_LEN {
        return Err(ActorError::with_message(
            code,
            format!(
                "invalid hostname length {}: must be in 1..={MAX_HOSTNAME_LEN}",
                host.len()
            ),
        ));
    }
    if !host.is_ascii() {
        return Err(ActorError::with_message(
            code,
            "hostname must contain only ASCII characters",
        ));
    }

    // Permit at most one trailing dot for FQDN form (e.g. `localhost.`),
    // rejecting bare `.` and double trailing `..`.
    let trimmed = if let Some(stripped) = host.strip_suffix('.') {
        if stripped.is_empty() || stripped.ends_with('.') {
            return Err(ActorError::with_message(
                code,
                format!("invalid hostname `{host}`: empty trailing label"),
            ));
        }
        stripped
    } else {
        host
    };

    for label in trimmed.split('.') {
        if label.is_empty() || label.len() > MAX_LABEL_LEN {
            return Err(ActorError::with_message(
                code,
                format!(
                    "invalid hostname `{host}`: label length {} not in 1..={MAX_LABEL_LEN}",
                    label.len()
                ),
            ));
        }
        let bytes = label.as_bytes();
        if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
            return Err(ActorError::with_message(
                code,
                format!("invalid hostname `{host}`: label `{label}` cannot start or end with '-'"),
            ));
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-')
        {
            return Err(ActorError::with_message(
                code,
                format!("invalid hostname `{host}`: contains disallowed character"),
            ));
        }
    }

    // IP literals never legally take a DNS trailing root dot (e.g. `"127.0.0.1."`
    // fails `rustls-pki-types::ServerName::try_from` after TCP connect, `W1R2-B6`).
    if host.parse::<IpAddr>().is_err() && ends_in_a_number(trimmed) {
        return Err(ActorError::with_message(
            code,
            format!(
                "invalid hostname `{host}`: non-canonical numeric/shorthand IPv4 hostname is forbidden"
            ),
        ));
    }

    Ok(())
}

/// Validates a configuration hostname, returning `ErrorCode::InvalidArgument` on error.
#[inline]
pub(crate) fn validate_hostname(host: &str) -> Result<(), ActorError> {
    validate_hostname_with_code(host, ErrorCode::InvalidArgument)
}

/// Validates an untrusted wire hostname, returning `ErrorCode::SerializationFailed` on error.
///
/// Rejects unroutable IPv4/IPv6 literal strings (`0.0.0.0`, multicast, broadcast)
/// and non-canonical `inet_aton` numeric shorthands (`"0"`, `"0.0"`, `"0x0"`,
/// `"224.1"`, `"0xffffffff"`) so a malicious peer cannot bypass `WireActorRef`
/// socket IP validation via `FLAG_HOST_ADDR` (`R2-BUG-08` / `REM-B1`).
#[inline]
pub(crate) fn validate_wire_hostname(host: &str) -> Result<(), ActorError> {
    validate_hostname_with_code(host, ErrorCode::SerializationFailed)?;
    if let Ok(ip) = host.parse::<IpAddr>()
        && is_forbidden_ip(ip)
    {
        return Err(ActorError::with_message(
            ErrorCode::SerializationFailed,
            format!(
                "invalid wire hostname `{host}`: unspecified, multicast, and broadcast IP literals are forbidden"
            ),
        ));
    }
    Ok(())
}

/// Interleaves IPv4 and IPv6 addresses in RFC 8305 order starting with the
/// family of the first address returned by the OS resolver, deduplicating
/// exact `SocketAddr` duplicates while preserving relative preference.
fn interleave_address_families(addrs: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut primary = Vec::new();
    let mut secondary = Vec::new();
    let mut first_is_v6: Option<bool> = None;

    for addr in addrs {
        let is_v6 = addr.is_ipv6();
        let first_v6 = *first_is_v6.get_or_insert(is_v6);
        let bucket = if is_v6 == first_v6 {
            &mut primary
        } else {
            &mut secondary
        };
        if !bucket.contains(&addr) {
            bucket.push(addr);
        }
    }

    let mut out = Vec::with_capacity(primary.len() + secondary.len());
    let mut p = primary.into_iter();
    let mut s = secondary.into_iter();
    loop {
        let a = p.next();
        let b = s.next();
        if a.is_none() && b.is_none() {
            break;
        }
        if let Some(addr) = a {
            out.push(addr);
        }
        if let Some(addr) = b {
            out.push(addr);
        }
    }
    out
}

/// Asynchronously resolves an [`EndpointAddr`] into ordered candidate
/// [`SocketAddr`]s bounded by `timeout`.
///
/// Pure [`EndpointAddr::Socket`] values bypass DNS entirely.
pub(crate) async fn resolve_endpoint(
    target: &EndpointAddr,
    timeout: Duration,
) -> Result<Vec<SocketAddr>, ActorError> {
    match target {
        EndpointAddr::Socket(addr) => {
            if addr.port() == 0 {
                return Err(ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    format!("target port for socket `{addr}` must be >= 1"),
                ));
            }
            if is_forbidden_ip(addr.ip()) {
                return Err(ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    format!("target socket IP `{addr}` is unspecified, multicast, or broadcast"),
                ));
            }
            Ok(vec![*addr])
        }
        EndpointAddr::Host { host, port } => {
            if *port == 0 {
                return Err(ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    format!("target port for host `{host}` must be >= 1"),
                ));
            }
            // Fast path: allow explicit routable IP literals (without DNS
            // trailing dot, `W1R2-B6`) passed to `tcp_host`/`tls_host` without
            // incurring a DNS lookup, while rejecting forbidden IPs (`REM-B1`).
            if let Ok(ip) = host.parse::<IpAddr>() {
                if is_forbidden_ip(ip) {
                    return Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        format!(
                            "target IP literal `{host}` is unspecified, multicast, or broadcast"
                        ),
                    ));
                }
                return Ok(vec![SocketAddr::new(ip, *port)]);
            }
            validate_hostname(host)?;

            let lookup_res =
                tokio::time::timeout(timeout, tokio::net::lookup_host((host.as_ref(), *port)))
                    .await
                    .map_err(|_| {
                        ActorError::with_message(
                            ErrorCode::ConnectionTimeout,
                            format!("DNS lookup for {host}:{port} timed out after {timeout:?}"),
                        )
                    })?
                    .map_err(|err| {
                        ActorError::with_message(
                            ErrorCode::NoRouteToReceivingNode,
                            format!("DNS lookup for {host}:{port} failed: {err}"),
                        )
                    })?;

            // Filter unroutable/forbidden IPs returned by untrusted DNS responses (`REM-B1`).
            let candidates =
                interleave_address_families(lookup_res.filter(|a| !is_forbidden_ip(a.ip())));
            if candidates.is_empty() {
                return Err(ActorError::with_message(
                    ErrorCode::NoRouteToReceivingNode,
                    format!("DNS lookup for {host}:{port} returned zero routable addresses"),
                ));
            }
            Ok(candidates)
        }
    }
}

/// Connects a TCP stream to `target` bounded by `timeout` (enabling `TCP_NODELAY`),
/// returning both the connected [`TcpStream`] and the concrete remote [`SocketAddr`].
///
/// For multi-address DNS targets, uses RFC 8305 Happy-Eyeballs staggered
/// concurrent dialing across interleaved address families.
pub(crate) async fn connect_tcp_endpoint(
    target: &EndpointAddr,
    timeout: Duration,
) -> Result<(TcpStream, SocketAddr), ActorError> {
    if let EndpointAddr::Socket(addr) = target {
        if addr.port() == 0 {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                format!("target port for socket `{addr}` must be >= 1"),
            ));
        }
        if is_forbidden_ip(addr.ip()) {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                format!("target socket IP `{addr}` is unspecified, multicast, or broadcast"),
            ));
        }
        let stream = connect_tcp(*addr, timeout).await?;
        return Ok((stream, *addr));
    }

    // Use `tokio::time::Instant` consistently with `tokio::time::timeout` so
    // paused virtual clocks never spin-loop on timeout expiry (`W1R2-B7`).
    let deadline = tokio::time::Instant::now().checked_add(timeout);
    let candidates = resolve_endpoint(target, timeout).await?;

    if candidates.len() == 1 {
        let addr = candidates[0];
        let rem = match deadline {
            Some(d) => {
                let r = d.saturating_duration_since(tokio::time::Instant::now());
                if r.is_zero() {
                    return Err(ActorError::with_message(
                        ErrorCode::ConnectionTimeout,
                        format!("TCP connect to {target} timed out after {timeout:?}"),
                    ));
                }
                r
            }
            None => timeout,
        };
        let stream = connect_tcp(addr, rem).await?;
        return Ok((stream, addr));
    }

    let mut pending: JoinSet<Result<(TcpStream, SocketAddr), (SocketAddr, std::io::Error)>> =
        JoinSet::new();
    let mut next_idx = 0usize;
    let mut last_err: Option<(SocketAddr, std::io::Error)> = None;
    let mut last_join_err: Option<String> = None;

    loop {
        if let Some(d) = deadline
            && tokio::time::Instant::now() >= d
        {
            pending.abort_all();
            return Err(ActorError::with_message(
                ErrorCode::ConnectionTimeout,
                format!("TCP connect to {target} timed out after {timeout:?}"),
            ));
        }

        if next_idx < candidates.len() {
            let addr = candidates[next_idx];
            next_idx += 1;
            pending.spawn(async move {
                match TcpStream::connect(addr).await {
                    Ok(stream) => match socket2::SockRef::from(&stream).set_nodelay(true) {
                        Ok(()) => Ok((stream, addr)),
                        Err(err) => Err((addr, err)),
                    },
                    Err(err) => Err((addr, err)),
                }
            });
        } else if pending.is_empty() {
            let detail = match (last_err, last_join_err) {
                (Some((addr, err)), _) => format!("last attempt {addr}: {err}"),
                (None, Some(jerr)) => format!("connect task failed: {jerr}"),
                (None, None) => "all resolved addresses failed".to_owned(),
            };
            return Err(ActorError::with_message(
                ErrorCode::NoRouteToReceivingNode,
                format!("TCP connect to {target} failed: {detail}"),
            ));
        }

        let has_more_candidates = next_idx < candidates.len();
        let wait_window = match deadline {
            Some(d) => {
                let rem = d.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    pending.abort_all();
                    return Err(ActorError::with_message(
                        ErrorCode::ConnectionTimeout,
                        format!("TCP connect to {target} timed out after {timeout:?}"),
                    ));
                }
                if has_more_candidates {
                    // Split remaining budget across pending candidates so short
                    // timeouts (<= 150 ms) still attempt secondary address
                    // families instead of starving them (`W1R2-B7`).
                    let remaining_cands = (candidates.len() - next_idx + 1) as u32;
                    let fair_slice = (rem / remaining_cands).max(Duration::from_millis(1));
                    Some(rem.min(HAPPY_EYEBALLS_DELAY.min(fair_slice)))
                } else {
                    Some(rem)
                }
            }
            None => {
                if has_more_candidates {
                    Some(HAPPY_EYEBALLS_DELAY)
                } else {
                    None
                }
            }
        };

        let next_event = match wait_window {
            Some(w) => tokio::time::timeout(w, pending.join_next()).await,
            None => Ok(pending.join_next().await),
        };

        match next_event {
            Ok(Some(Ok(Ok((stream, addr))))) => {
                // Verify `TCP_NODELAY` before aborting remaining candidates so
                // a peer-RST socket error can still fall back cleanly (`W1R2-B7`).
                if let Err(err) = configure_tcp_stream(&stream) {
                    last_err = Some((addr, std::io::Error::other(err.to_string())));
                    continue;
                }
                pending.abort_all();
                return Ok((stream, addr));
            }
            Ok(Some(Ok(Err(err)))) => {
                last_err = Some(err);
                // Immediately launch next candidate on fast failure (e.g. ECONNREFUSED on ::1).
            }
            Ok(Some(Err(join_err))) => {
                log::warn!(
                    "Happy-Eyeballs TCP connect task for {target} exited abnormally: {join_err}"
                );
                last_join_err = Some(join_err.to_string());
            }
            Ok(None) => {}
            Err(_) => {
                if !has_more_candidates {
                    pending.abort_all();
                    return Err(ActorError::with_message(
                        ErrorCode::ConnectionTimeout,
                        format!("TCP connect to {target} timed out after {timeout:?}"),
                    ));
                }
                // Stagger window elapsed while earlier attempt(s) still pending;
                // loop checks overall deadline and starts the next candidate.
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use crate::remote::transport::bind_tcp_listener;

    #[test]
    fn hostname_validation_enforces_rfc1123_and_length_bounds() {
        for valid in [
            "localhost",
            "localhost.",
            "a",
            "127.0.0.1",
            "worker-0.raf-headless.prod.svc.cluster.local",
            &"a".repeat(63),
            &format!(
                "{}.{}.{}.{}",
                "a".repeat(63),
                "b".repeat(63),
                "c".repeat(63),
                "d".repeat(61)
            ),
        ] {
            assert!(
                validate_hostname(valid).is_ok(),
                "expected valid hostname: `{valid}`"
            );
        }

        for invalid in [
            "",
            ".",
            "..",
            ".localhost",
            "localhost..",
            "a..b",
            "-leading",
            "trailing-",
            "a.-bad.b",
            "a.bad-.b",
            "bad host",
            "bad:9000",
            "bad/path",
            "bad\0nul",
            "bad_underscore",
            "non-ascii-é",
            &"a".repeat(64),
            &format!(
                "{}.{}.{}.{}",
                "a".repeat(63),
                "b".repeat(63),
                "c".repeat(63),
                "d".repeat(62)
            ),
        ] {
            assert_eq!(
                validate_hostname(invalid).unwrap_err().code,
                ErrorCode::InvalidArgument,
                "expected invalid hostname: `{invalid}`"
            );
            assert_eq!(
                validate_wire_hostname(invalid).unwrap_err().code,
                ErrorCode::SerializationFailed,
                "expected wire SerializationFailed for `{invalid}`"
            );
        }
    }

    #[test]
    fn interleave_address_families_alternates_and_deduplicates() {
        let v6_1: SocketAddr = "[::1]:9000".parse().unwrap();
        let v6_2: SocketAddr = "[::2]:9000".parse().unwrap();
        let v4_1: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let v4_2: SocketAddr = "127.0.0.2:9000".parse().unwrap();

        let ordered = interleave_address_families([v6_1, v6_2, v6_1, v4_1, v4_2, v4_1]);
        assert_eq!(ordered, vec![v6_1, v4_1, v6_2, v4_2]);
    }

    #[tokio::test]
    async fn happy_eyeballs_connects_localhost_to_ipv4_listener() {
        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let bound = listener.local_addr().unwrap();

        let accept_task = tokio::spawn(async move { listener.accept().await.unwrap() });
        let target = EndpointAddr::from(("localhost", bound.port()));
        let (stream, connected_addr) = connect_tcp_endpoint(&target, Duration::from_secs(5))
            .await
            .expect("localhost connect to IPv4 listener must succeed via Happy Eyeballs");
        assert!(stream.nodelay().unwrap());
        assert_eq!(connected_addr.port(), bound.port());
        let _ = accept_task.await.unwrap();
    }

    #[tokio::test]
    async fn rem_b1_rejects_shorthand_ipv4_and_forbidden_ips() {
        // Non-canonical `inet_aton` numeric shorthands must be rejected by BOTH
        // config hostname validation and untrusted wire hostname validation.
        for shorthand in [
            "0",
            "0.",
            "0.0",
            "0x0",
            "0X0",
            "0x7f000001",
            "0xffffffff",
            "224.1",
            "127.1",
            "0177.0.0.1",
            "0377.0377.0377.0377",
            "foo.123",
            "foo.0x1",
        ] {
            assert_eq!(
                validate_hostname(shorthand).unwrap_err().code,
                ErrorCode::InvalidArgument,
                "validate_hostname must reject shorthand `{shorthand}`"
            );
            assert_eq!(
                validate_wire_hostname(shorthand).unwrap_err().code,
                ErrorCode::SerializationFailed,
                "validate_wire_hostname must reject shorthand `{shorthand}`"
            );
        }

        // Canonical forbidden IPv4/IPv6 literals (including IPv4-mapped IPv6).
        for bad_ip in [
            "0.0.0.0",
            "::",
            "::ffff:0.0.0.0",
            "224.0.0.1",
            "::ffff:224.0.0.1",
            "ff02::1",
            "255.255.255.255",
            "::ffff:255.255.255.255",
        ] {
            let ip: IpAddr = bad_ip.parse().unwrap();
            assert!(is_forbidden_ip(ip), "expected forbidden IP: {bad_ip}");
            let ep = EndpointAddr::host(bad_ip, 9000);
            assert_eq!(
                resolve_endpoint(&ep, Duration::from_secs(1))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "resolve_endpoint must reject forbidden IP `{bad_ip}`"
            );
        }

        // Trailing-dot IP literals (`"127.0.0.1."`, `"::1."`, `"0.0.0.0."`) and
        // shorthands are rejected everywhere (`W1R2-B6`).
        for bad_host in [
            "127.0.0.1.",
            "::1.",
            "0.0.0.0.",
            "0",
            "0.0",
            "0x0",
            "224.1",
            "0xffffffff",
        ] {
            assert_eq!(
                validate_hostname(bad_host).unwrap_err().code,
                ErrorCode::InvalidArgument,
                "validate_hostname must reject `{bad_host}`"
            );
            assert_eq!(
                validate_wire_hostname(bad_host).unwrap_err().code,
                ErrorCode::SerializationFailed,
                "validate_wire_hostname must reject `{bad_host}`"
            );
            assert_eq!(
                resolve_endpoint(&EndpointAddr::host(bad_host, 9000), Duration::from_secs(1))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "resolve_endpoint must reject `{bad_host}`"
            );
            assert_eq!(
                crate::config::ConnectConfig::tcp_host(bad_host, 9000)
                    .validate()
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "ConnectConfig::validate must reject host `{bad_host}`"
            );
        }

        // Forbidden `EndpointAddr::Socket` and `ConnectConfig::tcp` targets are
        // rejected across `ConnectConfig::validate`, `resolve_endpoint`, and
        // `connect_tcp_endpoint` (`W1R2-B6`).
        for bad_sock in [
            "0.0.0.0:9000",
            "[::]:9000",
            "[::ffff:0.0.0.0]:9000",
            "224.0.0.1:9000",
            "[ff02::1]:9000",
            "255.255.255.255:9000",
            "127.0.0.1:0",
        ] {
            let sock: SocketAddr = bad_sock.parse().unwrap();
            assert_eq!(
                crate::config::ConnectConfig::tcp(sock)
                    .validate()
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "ConnectConfig::validate must reject socket `{bad_sock}`"
            );
            assert_eq!(
                resolve_endpoint(&EndpointAddr::Socket(sock), Duration::from_secs(1))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "resolve_endpoint must reject socket `{bad_sock}`"
            );
            assert_eq!(
                connect_tcp_endpoint(&EndpointAddr::Socket(sock), Duration::from_secs(1))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "connect_tcp_endpoint must reject socket `{bad_sock}`"
            );
        }
        for bad_host_ip in [
            "0.0.0.0",
            "::",
            "::ffff:0.0.0.0",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            assert_eq!(
                crate::config::ConnectConfig::tcp_host(bad_host_ip, 9000)
                    .validate()
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "ConnectConfig::validate must reject forbidden IP host `{bad_host_ip}`"
            );
        }

        // Port 0 rejected.
        assert_eq!(
            resolve_endpoint(&EndpointAddr::host("127.0.0.1", 0), Duration::from_secs(1))
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );

        // Routable canonical IPs remain accepted.
        for ok_ip in ["127.0.0.1", "::1", "10.1.2.3", "::ffff:127.0.0.1"] {
            let ip: IpAddr = ok_ip.parse().unwrap();
            assert!(!is_forbidden_ip(ip), "expected routable IP: {ok_ip}");
            let addrs = resolve_endpoint(&EndpointAddr::host(ok_ip, 9000), Duration::from_secs(1))
                .await
                .unwrap();
            assert_eq!(addrs, vec![SocketAddr::new(ip, 9000)]);
        }
    }

    #[tokio::test]
    async fn w1r2_b7_happy_eyeballs_connects_within_short_sub_150ms_timeout() {
        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let bound = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move { listener.accept().await.unwrap() });
        let target = EndpointAddr::from(("localhost", bound.port()));
        // Short budget (< HAPPY_EYEBALLS_DELAY=150ms) must still stagger cleanly
        // across ::1 / 127.0.0.1 without starving secondary families.
        let (stream, connected_addr) = connect_tcp_endpoint(&target, Duration::from_millis(120))
            .await
            .expect("short-timeout Happy Eyeballs connect to IPv4 listener must succeed");
        assert!(stream.nodelay().unwrap());
        assert_eq!(connected_addr.port(), bound.port());
        let _ = accept_task.await.unwrap();
    }
}
