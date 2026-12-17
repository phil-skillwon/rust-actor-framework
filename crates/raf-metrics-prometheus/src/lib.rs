#![forbid(unsafe_code)]
//! Lightweight, zero-`axum` Prometheus `/metrics` exposition companion crate for
//! `rust-actor-framework` (`raf`).
//!
//! # Features
//! - **100% Safe Rust** (`#![forbid(unsafe_code)]`).
//! - **Zero heavy web framework dependencies** (no `axum`, `hyper`, or `tower`).
//! - Pre-configured microsecond-to-second latency histogram buckets for
//!   `raf.actor.batch_duration_seconds`.
//! - Optional Linux `/proc/self` process telemetry (`raf_process_resident_memory_bytes`,
//!   `raf_process_open_fds`, `raf_process_cpu_seconds_total`) refreshed on scrape
//!   with zero background polling overhead.
//! - Two exposition modes:
//!   1. [`PrometheusExporterHandle::render`] — returns Prometheus exposition text
//!      for embedding into any caller-owned HTTP framework.
//!   2. [`PrometheusExporterHandle::spawn_http_exporter`] /
//!      [`PrometheusExporterHandle::spawn_http_exporter_bound`] — spawns a
//!      minimal standalone `GET /metrics` TCP responder bound to
//!      [`raf::ActorSystem::wait_shutdown`].

use std::fmt;
use std::io::IoSlice;
use std::net::SocketAddr;
#[cfg(target_os = "linux")]
use std::sync::OnceLock;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// Default microsecond-to-second histogram buckets for `raf.actor.batch_duration_seconds`.
pub const DEFAULT_LATENCY_BUCKETS: &[f64] = &[
    10e-6, 50e-6, 100e-6, 250e-6, 500e-6, 1e-3, 5e-3, 10e-3, 50e-3, 250e-3, 1.0,
];

/// Maximum HTTP request header bytes accepted by the standalone `/metrics` responder (`8 KiB`).
const MAX_HTTP_HEADER_BYTES: usize = 8 * 1024;
/// Tight HTTP request header read timeout (`2s`) limiting Slowloris exposure (`V02-M33`).
const SCRAPE_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(2);
/// Per-scrape HTTP response write timeout (`5s`).
const SCRAPE_IO_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum concurrent HTTP connections served simultaneously across `/healthz` and `/metrics`.
const MAX_CONCURRENT_CONNECTIONS: usize = 256;
/// Dedicated cap on concurrent `/metrics` render tasks so heavy scrapes never
/// starve lightweight `/healthz` probes (`V02-M33`).
const MAX_CONCURRENT_METRICS_SCRAPES: usize = 8;
/// Periodic upkeep interval draining `metrics-exporter-prometheus` internal
/// histogram sample queues even when scrapes are infrequent or absent.
const UPKEEP_INTERVAL: Duration = Duration::from_secs(5);
/// Minimum interval between Linux `/proc/self` refreshes so high-frequency
/// scrapes never block Tokio workers scanning large `/proc/self/fd` tables.
#[cfg(target_os = "linux")]
const PROCESS_METRICS_MIN_INTERVAL: Duration = Duration::from_secs(1);

#[cfg(target_os = "linux")]
struct ProcessCollectState {
    last_at: Option<Instant>,
    last_cpu_secs: Option<f64>,
}

#[cfg(target_os = "linux")]
static LAST_PROCESS_COLLECT: Mutex<ProcessCollectState> = Mutex::new(ProcessCollectState {
    last_at: None,
    last_cpu_secs: None,
});

/// Configuration for [`install_recorder_with_config`].
#[derive(Clone, Debug)]
pub struct PrometheusConfig {
    /// Enables on-scrape Linux `/proc/self` process metrics collection
    /// (resident memory bytes, open FDs, and CPU seconds; default: `true`).
    pub process_metrics: bool,
    /// Histogram bucket boundaries (in seconds) applied to
    /// `raf.actor.batch_duration_seconds`.
    pub latency_buckets: Vec<f64>,
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self {
            process_metrics: true,
            latency_buckets: DEFAULT_LATENCY_BUCKETS.to_vec(),
        }
    }
}

/// Cloneable handle to the installed RAF Prometheus metrics recorder.
#[derive(Clone)]
pub struct PrometheusExporterHandle {
    handle: PrometheusHandle,
    process_metrics: bool,
}

impl fmt::Debug for PrometheusExporterHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrometheusExporterHandle")
            .field("process_metrics", &self.process_metrics)
            .finish()
    }
}

/// Installs the global `metrics` Prometheus recorder configured with RAF's
/// default microsecond-to-second histogram buckets and optional Linux
/// `/proc/self` process metrics collection.
pub fn install_recorder(
    process_metrics: bool,
) -> Result<PrometheusExporterHandle, raf::ActorError> {
    install_recorder_with_config(PrometheusConfig {
        process_metrics,
        ..PrometheusConfig::default()
    })
}

/// Validates histogram bucket boundaries (non-empty, finite, strictly positive,
/// strictly monotonically increasing).
fn validate_latency_buckets(buckets: &[f64]) -> Result<(), raf::ActorError> {
    if buckets.is_empty() {
        return Err(raf::ActorError::with_message(
            raf::ErrorCode::InvalidArgument,
            "PrometheusConfig::latency_buckets must not be empty",
        ));
    }
    let mut prev: Option<f64> = None;
    for &b in buckets {
        if !b.is_finite() || b <= 0.0 {
            return Err(raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!("PrometheusConfig::latency_buckets entry {b} must be finite and > 0.0"),
            ));
        }
        if let Some(p) = prev
            && b <= p
        {
            return Err(raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!(
                    "PrometheusConfig::latency_buckets must be strictly increasing ({p} >= {b})"
                ),
            ));
        }
        prev = Some(b);
    }
    Ok(())
}

/// Installs the global `metrics` Prometheus recorder using an explicit
/// [`PrometheusConfig`].
pub fn install_recorder_with_config(
    config: PrometheusConfig,
) -> Result<PrometheusExporterHandle, raf::ActorError> {
    validate_latency_buckets(&config.latency_buckets)?;
    let builder = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Full("raf.actor.batch_duration_seconds".to_owned()),
            &config.latency_buckets,
        )
        .map_err(|err| {
            raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!("invalid Prometheus histogram buckets: {err}"),
            )
        })?;

    let handle = builder.install_recorder().map_err(|err| {
        raf::ActorError::with_message(
            raf::ErrorCode::AlreadyRegistered,
            format!("failed to install global Prometheus metrics recorder: {err}"),
        )
    })?;

    #[cfg(target_os = "linux")]
    if config.process_metrics {
        let mut state = LAST_PROCESS_COLLECT
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        state.last_at = None;
    }

    Ok(PrometheusExporterHandle {
        handle,
        process_metrics: config.process_metrics,
    })
}

impl PrometheusExporterHandle {
    /// Drains buffered histogram observations into bucket counters inside the
    /// underlying Prometheus recorder to keep memory usage bounded between
    /// scrapes.
    ///
    /// Automatically invoked every 5 seconds by [`Self::spawn_http_exporter`] /
    /// [`Self::spawn_http_exporter_bound`]; callers embedding [`Self::render`]
    /// into a custom HTTP server should call this periodically when scrape
    /// intervals may be long or intermittent.
    #[inline]
    pub fn run_upkeep(&self) {
        self.handle.run_upkeep();
    }

    /// Renders all recorded RAF (and optional process) metrics in standard
    /// Prometheus exposition text format (`text/plain; version=0.0.4`).
    ///
    /// Integrates freely with any user-chosen web framework (`axum`, `actix-web`,
    /// `warp`, `hyper`, etc.) without forcing any HTTP dependency into RAF.
    ///
    /// # Blocking I/O Notice
    ///
    /// When `process_metrics` is enabled on Linux, this method performs
    /// synchronous `/proc/self` filesystem reads (throttled to at most once per
    /// second). When calling from an async runtime worker (such as Tokio),
    /// prefer [`Self::render_async`] to avoid blocking the async executor (`V02-M32`).
    pub fn render(&self) -> String {
        let cpu_secs = if self.process_metrics {
            collect_process_metrics()
        } else {
            None
        };
        let mut out = self.handle.render();
        if let Some(secs) = cpu_secs {
            if !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            use std::fmt::Write as _;
            let _ = writeln!(out, "# TYPE raf_process_cpu_seconds_total counter");
            let _ = writeln!(out, "raf_process_cpu_seconds_total {secs:.2}");
        }
        out
    }

    /// Asynchronously renders all recorded RAF (and optional process) metrics
    /// by offloading synchronous `/proc/self` inspection and text formatting
    /// onto Tokio's blocking thread pool (`V02-M32`).
    pub async fn render_async(&self) -> String {
        let this = self.clone();
        match tokio::task::spawn_blocking(move || this.render()).await {
            Ok(rendered) => rendered,
            Err(_) => self.handle.render(),
        }
    }

    /// Spawns a standalone lightweight TCP `GET /metrics` HTTP exporter bound
    /// to `bind_addr`, automatically shutting down cleanly when `system` shuts down.
    ///
    /// # Security Warning
    ///
    /// The standalone HTTP exporter serves `/metrics` and `/healthz` over
    /// **unauthenticated plaintext HTTP** (`V02-L31`). Bind it only to loopback
    /// (`127.0.0.1`) or an isolated internal management interface, or place it
    /// behind an authenticating TLS reverse proxy.
    pub fn spawn_http_exporter(
        &self,
        system: &raf::ActorSystem,
        bind_addr: SocketAddr,
    ) -> Result<raf::DetachedHandle, raf::ActorError> {
        let (_, handle) = self.spawn_http_exporter_bound(system, bind_addr)?;
        Ok(handle)
    }

    /// Identical to [`Self::spawn_http_exporter`], also returning the resolved
    /// local [`SocketAddr`] (useful when binding ephemeral port `0`).
    ///
    /// # Security Warning
    ///
    /// Serves `/metrics` and `/healthz` over **unauthenticated plaintext HTTP**
    /// (`V02-L31`). Bind only to loopback or an internal management network.
    pub fn spawn_http_exporter_bound(
        &self,
        system: &raf::ActorSystem,
        bind_addr: SocketAddr,
    ) -> Result<(SocketAddr, raf::DetachedHandle), raf::ActorError> {
        if system.is_shutting_down() {
            return Err(raf::ActorError::new(raf::ErrorCode::ActorSystemShutdown));
        }
        let std_listener = std::net::TcpListener::bind(bind_addr).map_err(|err| {
            raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!("failed to bind Prometheus HTTP exporter on {bind_addr}: {err}"),
            )
        })?;
        std_listener.set_nonblocking(true).map_err(|err| {
            raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!("failed to set non-blocking Prometheus listener on {bind_addr}: {err}"),
            )
        })?;
        let local_addr = std_listener.local_addr().map_err(|err| {
            raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!("failed to query Prometheus listener local_addr: {err}"),
            )
        })?;

        let rt_handle = system.handle();
        let _enter = rt_handle.enter();
        let listener = TcpListener::from_std(std_listener).map_err(|err| {
            raf::ActorError::with_message(
                raf::ErrorCode::InvalidArgument,
                format!("failed to register Prometheus listener with Tokio: {err}"),
            )
        })?;
        drop(_enter);

        let exporter = self.clone();
        let mut shutdown_sig = system.shutdown_signal();
        let conn_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
        let metrics_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_METRICS_SCRAPES));
        let tokio_handle = system.handle();

        let detached = system.spawn_detached(async move {
            let mut upkeep_tick = tokio::time::interval(UPKEEP_INTERVAL);
            upkeep_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            upkeep_tick.tick().await;

            loop {
                if shutdown_sig.is_triggered() {
                    break;
                }
                let accepted = tokio::select! {
                    biased;
                    _ = shutdown_sig.wait() => break,
                    _ = upkeep_tick.tick() => {
                        exporter.run_upkeep();
                        continue;
                    }
                    res = listener.accept() => res,
                };
                let (stream, _peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        log::debug!("Prometheus exporter accept error on {local_addr}: {err}");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                let Ok(permit) = Arc::clone(&conn_permits).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let exp = exporter.clone();
                let m_permits = Arc::clone(&metrics_permits);
                let scrape_shutdown = shutdown_sig.clone();
                tokio_handle.spawn(async move {
                    let _permit = permit;
                    serve_single_http_scrape(stream, exp, m_permits, scrape_shutdown).await;
                });
            }
            drop(listener);
        });

        Ok((local_addr, detached))
    }
}

enum ScrapeReadResult {
    Complete(usize),
    HeaderTooLarge,
    Aborted,
}

async fn write_response_vectored(
    stream: &mut TcpStream,
    header: &[u8],
    body: &[u8],
) -> std::io::Result<()> {
    let mut h_off = 0usize;
    let mut b_off = 0usize;
    while h_off < header.len() || b_off < body.len() {
        let n = if h_off < header.len() && b_off < body.len() {
            let slices = [IoSlice::new(&header[h_off..]), IoSlice::new(&body[b_off..])];
            stream.write_vectored(&slices).await?
        } else if h_off < header.len() {
            stream.write(&header[h_off..]).await?
        } else {
            stream.write(&body[b_off..]).await?
        };
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write HTTP response bytes",
            ));
        }
        let h_rem = header.len() - h_off;
        if n <= h_rem {
            h_off += n;
        } else {
            h_off = header.len();
            b_off += n - h_rem;
        }
    }
    Ok(())
}

async fn serve_single_http_scrape(
    mut stream: TcpStream,
    exporter: PrometheusExporterHandle,
    metrics_permits: Arc<Semaphore>,
    mut shutdown_sig: raf::ShutdownSignal,
) {
    const INLINE_HEADER_BUF_BYTES: usize = 1024;
    let _ = stream.set_nodelay(true);
    let mut stack_buf = [0u8; INLINE_HEADER_BUF_BYTES];
    let mut spill_buf: Option<Vec<u8>> = None;
    let mut filled = 0usize;

    let read_fut = tokio::time::timeout(SCRAPE_HEADER_READ_TIMEOUT, async {
        loop {
            let cap = if spill_buf.is_some() {
                MAX_HTTP_HEADER_BYTES
            } else {
                INLINE_HEADER_BUF_BYTES
            };
            if filled >= cap {
                if spill_buf.is_none() {
                    let mut v = Vec::with_capacity(MAX_HTTP_HEADER_BYTES);
                    v.extend_from_slice(&stack_buf);
                    v.resize(MAX_HTTP_HEADER_BYTES, 0);
                    spill_buf = Some(v);
                } else {
                    return ScrapeReadResult::HeaderTooLarge;
                }
            }
            let dst: &mut [u8] = match spill_buf.as_mut() {
                Some(v) => &mut v[filled..],
                None => &mut stack_buf[filled..],
            };
            match stream.read(dst).await {
                Ok(0) => return ScrapeReadResult::Aborted,
                Ok(n) => {
                    filled += n;
                    let active: &[u8] = match spill_buf.as_deref() {
                        Some(v) => &v[..filled],
                        None => &stack_buf[..filled],
                    };
                    // RFC 9112 §2.2: skip up to 2 leading empty CRLF lines BEFORE
                    // scanning for the `\r\n\r\n` header terminator so `\r\n\r\nGET ...`
                    // does not terminate the header read prematurely (`R2-BUG-17`).
                    let mut header_start = 0usize;
                    let mut skipped = 0usize;
                    while skipped < 2
                        && filled.saturating_sub(header_start) >= 2
                        && &active[header_start..header_start + 2] == b"\r\n"
                    {
                        header_start += 2;
                        skipped += 1;
                    }
                    if filled > header_start
                        && active[header_start..filled]
                            .windows(4)
                            .any(|w| w == b"\r\n\r\n")
                    {
                        return ScrapeReadResult::Complete(filled);
                    }
                }
                Err(_) => return ScrapeReadResult::Aborted,
            }
        }
    });

    let read_state = tokio::select! {
        biased;
        _ = shutdown_sig.wait() => return,
        res = read_fut => res.unwrap_or(ScrapeReadResult::Aborted),
    };

    let (status, extra_headers, content_type, body, send_body) = match read_state {
        ScrapeReadResult::Aborted => {
            let _ = stream.shutdown().await;
            return;
        }
        ScrapeReadResult::HeaderTooLarge => {
            let buf: &[u8] = match spill_buf.as_deref() {
                Some(v) => v,
                None => &stack_buf,
            };
            let mut header_start = 0usize;
            let mut skipped = 0usize;
            while skipped < 2
                && filled.saturating_sub(header_start) >= 2
                && &buf[header_start..header_start + 2] == b"\r\n"
            {
                header_start += 2;
                skipped += 1;
            }
            let is_head = buf[header_start..filled].starts_with(b"HEAD ");
            (
                "431 Request Header Fields Too Large",
                "",
                "text/plain; charset=utf-8",
                "request header fields too large\n".to_owned(),
                !is_head,
            )
        }
        ScrapeReadResult::Complete(len) => {
            let buf: &[u8] = match spill_buf.as_deref() {
                Some(v) => v,
                None => &stack_buf,
            };
            let req_str = String::from_utf8_lossy(&buf[..len]);
            // RFC 9112 §2.2: tolerate up to 2 leading empty CRLF lines before
            // the request-line, and validate mandatory `Host` header for HTTP/1.1 (`V02-L30`).
            let mut lines = req_str.split('\n').map(|l| l.trim_end_matches('\r'));
            let mut first_line = "";
            let mut skipped_empty = 0usize;
            for line in lines.by_ref() {
                if line.is_empty() && skipped_empty < 2 {
                    skipped_empty += 1;
                    continue;
                }
                first_line = line;
                break;
            }
            let mut parts = first_line.split(' ');
            let method = parts.next();
            let target = parts.next();
            let version = parts.next();
            let extra = parts.next();

            let mut host_count = 0usize;
            for header_line in lines {
                if header_line.is_empty() {
                    break;
                }
                if let Some((name, _val)) = header_line.split_once(':')
                    && name.trim().eq_ignore_ascii_case("host")
                {
                    host_count += 1;
                }
            }

            let host_valid = match version {
                Some("HTTP/1.1") => host_count == 1,
                Some("HTTP/1.0") => host_count <= 1,
                _ => false,
            };

            match (method, target, version, extra, host_valid) {
                (Some(method), Some(target), Some("HTTP/1.0" | "HTTP/1.1"), None, true)
                    if !method.is_empty() && !target.is_empty() =>
                {
                    let path = target.split('?').next().unwrap_or("");
                    match (method, path) {
                        ("GET" | "HEAD", "/metrics") => {
                            let is_get = method == "GET";
                            // Isolate heavy `/metrics` scrapes from `/healthz` probes (`V02-M33`).
                            let Ok(_metrics_permit) = metrics_permits.try_acquire_owned() else {
                                let resp_503 = if is_get {
                                    "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 20\r\nConnection: close\r\n\r\nservice unavailable\n"
                                } else {
                                    "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 20\r\nConnection: close\r\n\r\n"
                                };
                                tokio::select! {
                                    biased;
                                    _ = shutdown_sig.wait() => return,
                                    _ = tokio::time::timeout(SCRAPE_IO_TIMEOUT, async {
                                        if stream.write_all(resp_503.as_bytes()).await.is_ok() {
                                            let _ = stream.shutdown().await;
                                        }
                                    }) => {}
                                }
                                return;
                            };
                            let render_task =
                                tokio::task::spawn_blocking(move || exporter.render());
                            let rendered = tokio::select! {
                                biased;
                                _ = shutdown_sig.wait() => return,
                                res = render_task => match res {
                                    Ok(text) => text,
                                    Err(_) => return,
                                },
                            };
                            (
                                "200 OK",
                                "",
                                "text/plain; version=0.0.4; charset=utf-8",
                                rendered,
                                is_get,
                            )
                        }
                        ("GET", "/healthz") => (
                            "200 OK",
                            "",
                            "text/plain; charset=utf-8",
                            "ok".to_owned(),
                            true,
                        ),
                        ("HEAD", "/healthz") => (
                            "200 OK",
                            "",
                            "text/plain; charset=utf-8",
                            "ok".to_owned(),
                            false,
                        ),
                        ("GET" | "HEAD", _) => (
                            "404 Not Found",
                            "",
                            "text/plain; charset=utf-8",
                            "not found\n".to_owned(),
                            method == "GET",
                        ),
                        _ => (
                            "405 Method Not Allowed",
                            "Allow: GET, HEAD\r\n",
                            "text/plain; charset=utf-8",
                            "method not allowed\n".to_owned(),
                            true,
                        ),
                    }
                }
                _ => (
                    "400 Bad Request",
                    "",
                    "text/plain; charset=utf-8",
                    "bad request\n".to_owned(),
                    method != Some("HEAD"),
                ),
            }
        }
    };

    let header = format!(
        "HTTP/1.1 {status}\r\n{extra_headers}Content-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let body_bytes: &[u8] = if send_body { body.as_bytes() } else { b"" };
    let write_fut = tokio::time::timeout(SCRAPE_IO_TIMEOUT, async {
        write_response_vectored(&mut stream, header.as_bytes(), body_bytes).await?;
        stream.shutdown().await
    });
    tokio::select! {
        biased;
        _ = shutdown_sig.wait() => {}
        _ = write_fut => {}
    }
}

/// Parses `VmRSS: <kib> kB` from `/proc/self/status`, avoiding hardcoded 4096-byte
/// page-size assumptions on ARM64 (64 KiB pages) / PPC64 / LoongArch systems.
#[cfg(target_os = "linux")]
fn parse_vm_rss_bytes_from_status(status: &str) -> Option<u64> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return Some(kib.saturating_mul(1024));
        }
    }
    None
}

/// Reads a key from Linux `/proc/self/auxv` in 100% Safe Rust.
#[cfg(target_os = "linux")]
fn read_linux_auxv(target_key: usize) -> Option<u64> {
    let auxv = std::fs::read("/proc/self/auxv").ok()?;
    let word = std::mem::size_of::<usize>();
    for chunk in auxv.chunks_exact(word * 2) {
        let k_bytes = chunk[..word].try_into().ok()?;
        let v_bytes = chunk[word..].try_into().ok()?;
        let key = usize::from_ne_bytes(k_bytes);
        let val = usize::from_ne_bytes(v_bytes);
        if key == 0 {
            break;
        }
        if key == target_key && val > 0 {
            return Some(val as u64);
        }
    }
    None
}

/// Reads the exact Linux kernel page size (`AT_PAGESZ`) from `/proc/self/auxv`
/// in 100% Safe Rust (cached in `OnceLock`), falling back to 4096 only if
/// `/proc/self/auxv` is unreadable (`V02-L29`).
#[cfg(target_os = "linux")]
fn linux_page_size_bytes() -> u64 {
    static PAGE_SIZE: OnceLock<u64> = OnceLock::new();
    const AT_PAGESZ: usize = 6;
    *PAGE_SIZE.get_or_init(|| read_linux_auxv(AT_PAGESZ).unwrap_or(4096))
}

/// Reads the exact Linux kernel clock tick rate (`AT_CLKTCK`, `USER_HZ`) from
/// `/proc/self/auxv` in 100% Safe Rust (cached in `OnceLock`), falling back to
/// `100` if unreadable (`R2-BUG-17`).
#[cfg(target_os = "linux")]
fn linux_clock_ticks_per_sec() -> u64 {
    static CLK_TCK: OnceLock<u64> = OnceLock::new();
    const AT_CLKTCK: usize = 17;
    *CLK_TCK.get_or_init(|| read_linux_auxv(AT_CLKTCK).unwrap_or(100))
}

/// Refreshes lightweight Linux `/proc/self` process metrics on scrape
/// (throttled to at most once per second, zero background threads, 100% Safe Rust,
/// graceful no-op on non-Linux OSes).
///
/// Returns the latest monotonic sub-second CPU seconds total (`f64`) so
/// [`PrometheusExporterHandle::render`] emits exact fractional counter values
/// instead of integer-truncated seconds (`R2-BUG-17`).
fn collect_process_metrics() -> Option<f64> {
    #[cfg(target_os = "linux")]
    {
        // Serialize the 1 Hz `/proc/self/*` refresh under `LAST_PROCESS_COLLECT` and
        // commit `last_at` ONLY after sampling completes (`R4-BUG-12`): concurrent
        // startup scrapes wait ~50us and receive complete RSS/FD/CPU metrics instead
        // of hitting a premature throttle window and returning `None`.
        let mut state = LAST_PROCESS_COLLECT
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        if let Some(prev) = state.last_at
            && now.saturating_duration_since(prev) < PROCESS_METRICS_MIN_INTERVAL
        {
            return state.last_cpu_secs;
        }

        let rss_bytes = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| parse_vm_rss_bytes_from_status(&s))
            .or_else(|| {
                let page_size = linux_page_size_bytes();
                std::fs::read_to_string("/proc/self/statm")
                    .ok()
                    .and_then(|statm| {
                        statm
                            .split_whitespace()
                            .nth(1)
                            .and_then(|s| s.parse::<u64>().ok())
                            .map(|pages| pages.saturating_mul(page_size))
                    })
            });
        if let Some(bytes) = rss_bytes {
            metrics::gauge!("raf.process.resident_memory_bytes").set(bytes as f64);
        }

        if let Ok(entries) = std::fs::read_dir("/proc/self/fd") {
            // Subtract 1 to exclude the directory FD opened by `read_dir("/proc/self/fd")`.
            let open_fds = entries.count().saturating_sub(1);
            metrics::gauge!("raf.process.open_fds").set(open_fds as f64);
        }

        let mut latest_cpu = None;
        if let Ok(stat) = std::fs::read_to_string("/proc/self/stat")
            && let Some(after_comm) = stat.rsplit_once(')').map(|(_, rest)| rest)
        {
            // After `comm`: index 11 = utime, index 12 = stime (in kernel `AT_CLKTCK` ticks/sec).
            let mut fields = after_comm.split_whitespace();
            if let (Some(utime), Some(stime)) = (
                fields.nth(11).and_then(|s| s.parse::<u64>().ok()),
                fields.next().and_then(|s| s.parse::<u64>().ok()),
            ) {
                let ticks_per_sec = linux_clock_ticks_per_sec() as f64;
                let cpu_secs = utime.saturating_add(stime) as f64 / ticks_per_sec;
                latest_cpu = Some(cpu_secs);
            }
        }

        if let Some(secs) = latest_cpu {
            let monotonic = state.last_cpu_secs.map_or(secs, |prev| prev.max(secs));
            state.last_cpu_secs = Some(monotonic);
        }
        state.last_at = Some(Instant::now());
        state.last_cpu_secs
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use raf::prelude::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    #[derive(Clone, Debug, WireCodec)]
    struct EchoReq(u64);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.s53.prom_echo", codec = "raf_binary", remote)]
    enum PromEchoProto {
        #[request(reply = u64)]
        Echo(EchoReq),
    }

    struct PromEchoActor;

    impl Actor for PromEchoActor {
        type Protocol = PromEchoProto;
    }

    impl PromEchoProtoHandler for PromEchoActor {
        fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: EchoReq) -> u64 {
            msg.0 + 1
        }
    }

    async fn http_raw(addr: SocketAddr, req: &[u8]) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(req).await.unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        resp
    }

    async fn http_get(addr: SocketAddr, path: &str) -> String {
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        http_raw(addr, req.as_bytes()).await
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn m11_parse_vm_rss_bytes_from_proc_status_is_page_size_independent() {
        let sample = "Name:\traf\nVmPeak:\t   65536 kB\nVmRSS:\t   12345 kB\nThreads:\t4\n";
        assert_eq!(parse_vm_rss_bytes_from_status(sample), Some(12_345 * 1024));
        assert_eq!(parse_vm_rss_bytes_from_status("Name:\traf\n"), None);
    }

    #[test]
    fn h1_prometheus_config_rejects_invalid_latency_buckets() {
        for bad in [
            vec![],
            vec![0.0, 0.1],
            vec![-0.01, 0.1],
            vec![f64::NAN, 0.1],
            vec![0.1, f64::INFINITY],
            vec![0.1, 0.1],
            vec![0.2, 0.1],
        ] {
            let err = validate_latency_buckets(&bad).unwrap_err();
            assert_eq!(err.code, raf::ErrorCode::InvalidArgument, "buckets={bad:?}");
        }
        assert!(validate_latency_buckets(&[0.001, 0.01, 0.1, 1.0]).is_ok());
    }

    #[tokio::test]
    async fn s53_prometheus_exporter_scrapes_local_remote_and_process_metrics_and_shuts_down() {
        let prom = install_recorder(true).expect("install global Prometheus recorder");

        let srv_cfg = ActorSystemConfig {
            metrics_sample_rate_mask: 0, // sample every batch for deterministic histogram check
            ..ActorSystemConfig::default()
        };
        let srv = ActorSystem::new(srv_cfg).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let (metrics_addr, exporter_handle) = prom
            .spawn_http_exporter_bound(&srv, "127.0.0.1:0".parse().unwrap())
            .unwrap();

        // Drive both local and remote TCP RPCs to populate all core RAF metrics!
        let ep = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let echo = srv.spawn_ready(PromEchoActor).await.unwrap();
        srv.publish(echo.clone(), ep).await.unwrap();

        let local_client = srv.async_client();
        for i in 0..8u64 {
            let ans = local_client
                .mail(EchoReq(i))
                .request(&echo, Duration::from_secs(3))
                .await
                .unwrap();
            assert_eq!(ans, i + 1);
        }

        let proxy = cli
            .remote_actor::<PromEchoProto>(ConnectConfig::tcp(ep.addr))
            .await
            .unwrap();
        let remote_client = cli.async_client();
        for i in 0..4u64 {
            let ans = remote_client
                .mail(EchoReq(100 + i))
                .request(&proxy, Duration::from_secs(3))
                .await
                .unwrap();
            assert_eq!(ans, 101 + i);
        }

        // Scrape via standalone zero-axum HTTP `GET /metrics`!
        let resp = http_get(metrics_addr, "/metrics").await;
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "resp={resp}");
        assert!(resp.contains("text/plain; version=0.0.4"));
        assert!(resp.contains("raf_system_active_actors"), "body={resp}");
        assert!(
            resp.contains("raf_actor_processed_messages_total"),
            "body={resp}"
        );
        assert!(
            resp.contains("raf_actor_batch_duration_seconds_bucket"),
            "body={resp}"
        );
        assert!(resp.contains("raf_request_in_flight"), "body={resp}");
        assert!(resp.contains("raf_clock_scheduled_entries"), "body={resp}");
        assert!(
            resp.contains("raf_remote_active_connections"),
            "body={resp}"
        );
        assert!(resp.contains("raf_remote_frames_total"), "body={resp}");
        assert!(resp.contains("raf_remote_bytes_total"), "body={resp}");

        #[cfg(target_os = "linux")]
        {
            assert!(
                resp.contains("raf_process_resident_memory_bytes"),
                "body={resp}"
            );
            assert!(resp.contains("raf_process_open_fds"), "body={resp}");
            assert!(
                resp.contains("# TYPE raf_process_cpu_seconds_total counter"),
                "cpu_seconds_total must be exported as counter: body={resp}"
            );
            assert!(
                resp.contains("raf_process_cpu_seconds_total"),
                "body={resp}"
            );
        }

        // Verify RFC 9112 leading CRLF tolerance (1 and 2 leading `\r\n`, `R2-BUG-17`)
        // & mandatory HTTP/1.1 Host check (`V02-L30`).
        let leading_crlf = http_raw(
            metrics_addr,
            b"\r\nGET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            leading_crlf.starts_with("HTTP/1.1 200 OK\r\n"),
            "leading CRLF must be tolerated: {leading_crlf}"
        );
        let double_leading_crlf = http_raw(
            metrics_addr,
            b"\r\n\r\nGET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            double_leading_crlf.starts_with("HTTP/1.1 200 OK\r\n"),
            "double leading CRLF (\\r\\n\\r\\n) must NOT prematurely terminate header scan (R2-BUG-17): {double_leading_crlf}"
        );
        let missing_host = http_raw(
            metrics_addr,
            b"GET /healthz HTTP/1.1\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            missing_host.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "HTTP/1.1 without Host must return 400: {missing_host}"
        );

        // R2-BUG-17: HEAD error responses (`400`, `404`, `431`) must omit response body.
        let head_bad = http_raw(metrics_addr, b"HEAD /metrics\r\n\r\n").await;
        assert!(
            head_bad.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "head_bad={head_bad}"
        );
        assert!(
            head_bad.ends_with("\r\n\r\n"),
            "HEAD 400 must omit body (R2-BUG-17): {head_bad}"
        );
        let head_missing = http_raw(
            metrics_addr,
            b"HEAD /unknown HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            head_missing.starts_with("HTTP/1.1 404 Not Found\r\n"),
            "head_missing={head_missing}"
        );
        assert!(
            head_missing.ends_with("\r\n\r\n"),
            "HEAD 404 must omit body: {head_missing}"
        );
        let mut head_oversized = b"HEAD /metrics HTTP/1.1\r\nX-Pad: ".to_vec();
        head_oversized.extend(std::iter::repeat_n(b'B', MAX_HTTP_HEADER_BYTES + 128));
        head_oversized.extend_from_slice(b"\r\n\r\n");
        let head_431 = http_raw(metrics_addr, &head_oversized).await;
        assert!(
            head_431.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "head_431={head_431}"
        );
        assert!(
            head_431.ends_with("\r\n\r\n"),
            "HEAD 431 must omit body (R2-BUG-17): {head_431}"
        );

        // R2-BUG-17: Linux `raf_process_cpu_seconds_total` must export sub-second f64 precision.
        #[cfg(target_os = "linux")]
        {
            let rendered_cpu = prom.render();
            let cpu_line = rendered_cpu
                .lines()
                .find(|l| l.starts_with("raf_process_cpu_seconds_total "))
                .expect("raf_process_cpu_seconds_total sample line must be present");
            let val: f64 = cpu_line
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .expect("CPU seconds must parse as f64");
            assert!(val.is_finite() && val >= 0.0, "cpu_line={cpu_line}");
            assert!(
                cpu_line.contains('.'),
                "CPU seconds counter must preserve sub-second decimal precision (R2-BUG-17): {cpu_line}"
            );
        }

        // Verify `render_async()` works cleanly from async context (`V02-M32`).
        let async_rendered = prom.render_async().await;
        assert!(async_rendered.contains("raf_actor_processed_messages_total"));

        // Verify `/healthz` (`GET` & `HEAD`), `404`, `405` + `Allow`, `400`, and `431` (M12).
        let health = http_get(metrics_addr, "/healthz").await;
        assert!(health.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(health.ends_with("\r\n\r\nok"));

        let head_health = http_raw(
            metrics_addr,
            b"HEAD /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            head_health.starts_with("HTTP/1.1 200 OK\r\n"),
            "head_health={head_health}"
        );
        assert!(
            head_health.contains("Content-Length: 2\r\n"),
            "head_health={head_health}"
        );
        assert!(
            head_health.ends_with("\r\n\r\n"),
            "HEAD /healthz must omit body: {head_health}"
        );

        let missing = http_get(metrics_addr, "/unknown").await;
        assert!(missing.starts_with("HTTP/1.1 404 Not Found\r\n"));

        let method_err = http_raw(
            metrics_addr,
            b"POST /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            method_err.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
            "method_err={method_err}"
        );
        assert!(
            method_err.contains("Allow: GET, HEAD\r\n"),
            "405 must include Allow header: {method_err}"
        );

        let bad_req = http_raw(metrics_addr, b"GET /metrics\r\n\r\n").await;
        assert!(
            bad_req.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "bad_req={bad_req}"
        );

        // Strict HTTP/1.0 | HTTP/1.1 version & single ASCII-space separator checks.
        let bad_ver = http_raw(
            metrics_addr,
            b"GET /metrics HTTP/1.99\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert!(
            bad_ver.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "bad_ver={bad_ver}"
        );
        let bad_tab = http_raw(
            metrics_addr,
            b"GET\t/metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert!(
            bad_tab.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "bad_tab={bad_tab}"
        );

        // H1: explicit `run_upkeep()` drains histogram buckets cleanly without panic.
        prom.run_upkeep();

        let oversized_header = vec![b'A'; MAX_HTTP_HEADER_BYTES + 128];
        let too_large = http_raw(metrics_addr, &oversized_header).await;
        assert!(
            too_large.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "too_large={too_large}"
        );

        // Verify AsyncClient request timeout increments `raf_request_timeouts_total` (M10).
        #[derive(Clone, Debug)]
        struct SlowPing;
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.s53.prom_slow_timeout", async)]
        enum SlowTimeoutProto {
            #[request(reply = u64)]
            Ping(SlowPing),
        }
        struct NeverReplyActor;
        impl Actor for NeverReplyActor {
            type Protocol = SlowTimeoutProto;
        }
        impl SlowTimeoutProtoHandler for NeverReplyActor {
            async fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: SlowPing) -> u64 {
                tokio::time::sleep(Duration::from_secs(5)).await;
                1
            }
        }
        let slow = srv.spawn_ready(NeverReplyActor).await.unwrap();
        let timeout_res = local_client
            .mail(SlowPing)
            .request(&slow, Duration::from_millis(25))
            .await;
        assert!(matches!(timeout_res, Err(RequestError::Timeout)));
        slow.kill();

        // Verify direct `render()` includes `raf_request_timeouts_total` and core metrics.
        let rendered = prom.render();
        assert!(rendered.contains("raf_actor_processed_messages_total"));
        assert!(
            rendered.contains("raf_request_timeouts_total"),
            "AsyncClient timeout must record raf_request_timeouts_total: {rendered}"
        );

        // Keep an intentionally stalled scrape TCP client open across `srv.shutdown()`
        // and verify it is aborted promptly instead of waiting 5s SCRAPE_IO_TIMEOUT (M12).
        let mut stalled_scrape = TcpStream::connect(metrics_addr).await.unwrap();
        stalled_scrape.write_all(b"GET /metrics ").await.unwrap();

        // Shut down systems -> exporter task exits cleanly and frees port!
        drop(slow);
        drop(proxy);
        cli.shutdown().await.unwrap();
        let sd_start = Instant::now();
        srv.shutdown().await.unwrap();
        assert!(
            sd_start.elapsed() < Duration::from_secs(2),
            "shutdown must not hang on stalled scrape connection"
        );
        let mut eof_buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(1), stalled_scrape.read(&mut eof_buf))
            .await
            .expect("stalled scrape socket must close promptly on shutdown")
            .unwrap_or(0);
        assert_eq!(n, 0);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !exporter_handle.is_finished() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn r4_bug12_concurrent_initial_process_metrics_never_returns_none() {
        {
            let mut state = LAST_PROCESS_COLLECT
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            state.last_at = None;
            state.last_cpu_secs = None;
        }
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
        let mut handles = Vec::new();
        for _ in 0..6 {
            let b = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                collect_process_metrics()
            }));
        }
        for h in handles {
            let sample = h.join().unwrap();
            assert!(
                sample.is_some(),
                "every concurrent initial scrape must observe populated CPU seconds instead of None"
            );
        }
        LAST_PROCESS_COLLECT
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .last_at = None;
    }

    #[tokio::test]
    async fn r4_perf07_spilled_multi_kib_http_header_still_serves_healthz_200() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let fake_exporter = PrometheusExporterHandle {
            handle: PrometheusBuilder::new().build_recorder().handle(),
            process_metrics: false,
        };
        let (addr, _detached) = fake_exporter
            .spawn_http_exporter_bound(&sys, "127.0.0.1:0".parse().unwrap())
            .unwrap();

        // Build a valid ~2.5 KiB HTTP request exceeding the 1 KiB inline stack buffer
        // (`INLINE_HEADER_BUF_BYTES = 1024`) while staying within `MAX_HTTP_HEADER_BYTES = 8192`.
        let mut req = String::from("GET /healthz HTTP/1.1\r\nHost: localhost\r\n");
        for idx in 0..40 {
            req.push_str(&format!(
                "X-Custom-Scrape-Meta-{idx:02}: 0123456789abcdef0123456789abcdef\r\n"
            ));
        }
        req.push_str("Connection: close\r\n\r\n");
        assert!(req.len() > 1500 && req.len() < MAX_HTTP_HEADER_BYTES);

        let resp = http_raw(addr, req.as_bytes()).await;
        assert!(
            resp.starts_with("HTTP/1.1 200 OK\r\n") && resp.ends_with("\r\n\r\nok"),
            "spilled 2.5 KiB request header must succeed cleanly, got: {resp}"
        );

        sys.shutdown().await.unwrap();
    }
}
