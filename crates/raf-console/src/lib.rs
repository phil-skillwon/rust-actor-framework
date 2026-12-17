#![forbid(unsafe_code)]
//! Lightweight, zero-heavy-dependency runtime introspection library and CLI
//! engine for `rust-actor-framework` (`raf`).
//!
//! Combines in-process [`raf::ActorSystem::snapshot`] telemetry with an optional
//! native [`tokio::net::TcpStream`] Prometheus `/metrics` HTTP scraper and
//! renders structured plain-text tables or RFC 8259 JSON.

use std::fmt::Write as _;
use std::time::Duration;

use raf::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Hard upper bound (`4 MiB`) on scraped HTTP `/metrics` responses preventing OOM.
pub const MAX_SCRAPE_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Output serialization format for [`ConsoleReport`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum OutputFormat {
    /// Human-readable aligned plain-text diagnostic table.
    #[default]
    Table,
    /// Machine-readable RFC 8259 JSON object.
    Json,
}

/// Execution cadence for `raf-console`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RunMode {
    /// Captures and prints a single report, then exits immediately.
    SnapshotOnce,
    /// Repeatedly captures and prints reports every `interval`, stopping after
    /// `max_iterations` ticks when specified (`None` runs continuously).
    Watch {
        /// Interval between consecutive snapshots.
        interval: Duration,
        /// Optional finite tick cap for CI smoke tests and scripted sampling.
        max_iterations: Option<usize>,
    },
}

impl Default for RunMode {
    #[inline]
    fn default() -> Self {
        Self::SnapshotOnce
    }
}

/// Parsed command-line options for the `raf-console` binary.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ConsoleCliArgs {
    /// Snapshot cadence (`--snapshot-once` or `--watch <dur>`).
    pub mode: RunMode,
    /// Output rendering format (`table` or `json`).
    pub format: OutputFormat,
    /// Spawns a self-contained in-process demo `ActorSystem` workload.
    pub demo: bool,
    /// Optional HTTP `/metrics` endpoint (`host:port` or `http://host:port/path`).
    pub metrics_url: Option<String>,
    /// Per-scrape TCP/HTTP timeout.
    pub scrape_timeout: Duration,
    /// True when `-h` or `--help` was requested.
    pub help: bool,
}

impl Default for ConsoleCliArgs {
    fn default() -> Self {
        Self {
            mode: RunMode::SnapshotOnce,
            format: OutputFormat::Table,
            demo: false,
            metrics_url: None,
            scrape_timeout: Duration::from_secs(2),
            help: false,
        }
    }
}

impl ConsoleCliArgs {
    /// Usage help text displayed by `raf-console --help`.
    pub const USAGE: &'static str = "\
raf-console — Lightweight runtime introspection CLI for rust-actor-framework (RAF)

USAGE:
    raf-console [OPTIONS]

OPTIONS:
    --demo                     Run an in-process demo ActorSystem workload
    --snapshot-once            Capture a single snapshot and exit (default)
    --watch [DURATION]         Poll continuously at DURATION (e.g. 500ms, 1s; default: 1s)
    --iterations <N>           Stop --watch mode after N snapshots
    --metrics-url <ENDPOINT>   Scrape HTTP Prometheus /metrics (e.g. http://127.0.0.1:9100/metrics)
    --format <table|json>      Select output format (default: table)
    --json                     Shorthand for --format json
    --timeout <DURATION>       HTTP /metrics scrape timeout (default: 2s)
    -h, --help                 Print this help message
";

    /// Parses CLI arguments (excluding `argv[0]`) without external CLI crates.
    pub fn parse_from<I, S>(args: I) -> Result<Self, ActorError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let tokens: Vec<String> = args.into_iter().map(|s| s.as_ref().to_owned()).collect();
        let mut out = Self::default();
        let mut watch_interval: Option<Duration> = None;
        let mut max_iterations: Option<usize> = None;
        let mut explicit_once = false;

        let mut idx = 0usize;
        while idx < tokens.len() {
            match tokens[idx].as_str() {
                "-h" | "--help" => {
                    out.help = true;
                    return Ok(out);
                }
                "--demo" => out.demo = true,
                "--snapshot-once" => {
                    explicit_once = true;
                    watch_interval = None;
                }
                "--watch" => {
                    explicit_once = false;
                    if let Some(next) = tokens.get(idx + 1)
                        && !next.starts_with('-')
                    {
                        watch_interval = Some(parse_duration_str(next)?);
                        idx += 1;
                    } else {
                        watch_interval = Some(Duration::from_secs(1));
                    }
                }
                "--iterations" | "--count" => {
                    let val = next_arg(&tokens, idx, &tokens[idx])?;
                    let parsed = val.parse::<usize>().map_err(|_| {
                        ActorError::with_message(
                            ErrorCode::InvalidArgument,
                            format!("invalid --iterations count `{val}`"),
                        )
                    })?;
                    if parsed == 0 {
                        return Err(ActorError::with_message(
                            ErrorCode::InvalidArgument,
                            "--iterations must be >= 1",
                        ));
                    }
                    max_iterations = Some(parsed);
                    idx += 1;
                }
                "--metrics-url" => {
                    let val = next_arg(&tokens, idx, "--metrics-url")?;
                    out.metrics_url = Some(val.to_owned());
                    idx += 1;
                }
                "--json" => out.format = OutputFormat::Json,
                "--format" => {
                    let val = next_arg(&tokens, idx, "--format")?;
                    out.format = match val {
                        "table" => OutputFormat::Table,
                        "json" => OutputFormat::Json,
                        other => {
                            return Err(ActorError::with_message(
                                ErrorCode::InvalidArgument,
                                format!(
                                    "unsupported --format `{other}` (expected `table` or `json`)"
                                ),
                            ));
                        }
                    };
                    idx += 1;
                }
                "--timeout" => {
                    let val = next_arg(&tokens, idx, "--timeout")?;
                    out.scrape_timeout = parse_duration_str(val)?;
                    idx += 1;
                }
                unknown => {
                    return Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        format!("unrecognized CLI option `{unknown}`"),
                    ));
                }
            }
            idx += 1;
        }

        out.mode = if explicit_once {
            RunMode::SnapshotOnce
        } else if let Some(interval) = watch_interval {
            RunMode::Watch {
                interval,
                max_iterations,
            }
        } else {
            RunMode::SnapshotOnce
        };

        if !out.demo && out.metrics_url.is_none() {
            // Default standalone invocation with no target runs `--demo` once so
            // `raf-console --snapshot-once` works out-of-the-box in CI smoke checks.
            out.demo = true;
        }
        Ok(out)
    }
}

fn next_arg<'a>(tokens: &'a [String], idx: usize, flag: &str) -> Result<&'a str, ActorError> {
    tokens.get(idx + 1).map(String::as_str).ok_or_else(|| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("missing value after `{flag}`"),
        )
    })
}

/// Parses human-readable duration strings (`500us`, `250ms`, `1s`, `2m`, or bare integer seconds).
pub fn parse_duration_str(raw: &str) -> Result<Duration, ActorError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "duration string must not be empty",
        ));
    }
    let (num_str, unit) = if let Some(n) = trimmed.strip_suffix("us") {
        (n, "us")
    } else if let Some(n) = trimmed.strip_suffix("ms") {
        (n, "ms")
    } else if let Some(n) = trimmed.strip_suffix('s') {
        (n, "s")
    } else if let Some(n) = trimmed.strip_suffix('m') {
        (n, "m")
    } else {
        (trimmed, "s")
    };

    let value = num_str.trim().parse::<u64>().map_err(|_| {
        ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("invalid duration `{raw}`"),
        )
    })?;
    let dur = match unit {
        "us" => Duration::from_micros(value),
        "ms" => Duration::from_millis(value),
        "s" => Duration::from_secs(value),
        "m" => Duration::from_secs(value.saturating_mul(60)),
        _ => unreachable!(),
    };
    if dur.is_zero() {
        return Err(ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("duration `{raw}` must be > 0"),
        ));
    }
    Ok(dur)
}

// ── Prometheus Exposition Parser & Native Tokio HTTP Scraper ────────────────

/// Single parsed metric sample from a Prometheus text exposition payload.
#[derive(Clone, PartialEq, Debug)]
pub struct PrometheusSample {
    /// Metric family / sample name (e.g. `raf_actor_processed_messages_total`).
    pub name: String,
    /// Optional sorted/ordered `(key, value)` label pairs.
    pub labels: Vec<(String, String)>,
    /// Parsed floating-point sample value.
    pub value: f64,
}

impl PrometheusSample {
    /// Formats `name{k="v"}` for table rendering.
    pub fn display_key(&self) -> String {
        if self.labels.is_empty() {
            return self.name.clone();
        }
        let mut out = String::with_capacity(self.name.len() + 24);
        out.push_str(&self.name);
        out.push('{');
        for (idx, (k, v)) in self.labels.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(k);
            out.push_str("=\"");
            out.push_str(v);
            out.push('"');
        }
        out.push('}');
        out
    }
}

/// Parses standard Prometheus exposition format (`text/plain; version=0.0.4`)
/// into structured [`PrometheusSample`] entries, ignoring `#` comments and blank lines.
pub fn parse_prometheus_text(body: &str) -> Vec<PrometheusSample> {
    let mut samples = Vec::new();
    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(sample) = parse_single_prometheus_line(line) {
            samples.push(sample);
        }
    }
    samples
}

fn parse_single_prometheus_line(line: &str) -> Option<PrometheusSample> {
    if let Some(open_brace) = line.find('{') {
        let name = line[..open_brace].trim();
        if name.is_empty() {
            return None;
        }
        let after_open = &line[open_brace + 1..];
        let close_offset = find_closing_labels_brace(after_open)?;
        let labels_raw = &after_open[..close_offset];
        let rest = after_open[close_offset + 1..].trim();
        let val_token = rest.split_whitespace().next()?;
        let value = parse_prom_float(val_token)?;
        let labels = parse_prom_labels(labels_raw);
        Some(PrometheusSample {
            name: name.to_owned(),
            labels,
            value,
        })
    } else {
        let mut parts = line.split_whitespace();
        let name = parts.next()?;
        let val_token = parts.next()?;
        let value = parse_prom_float(val_token)?;
        Some(PrometheusSample {
            name: name.to_owned(),
            labels: Vec::new(),
            value,
        })
    }
}

fn find_closing_labels_brace(s: &str) -> Option<usize> {
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && in_quotes {
            escaped = true;
            continue;
        }
        if ch == '"' {
            in_quotes = !in_quotes;
            continue;
        }
        if ch == '}' && !in_quotes {
            return Some(idx);
        }
    }
    None
}

fn parse_prom_labels(raw: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let bytes = raw.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' && bytes[i] != b',' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        if bytes[i] == b',' {
            i += 1;
            continue;
        }
        let key = raw[key_start..i].trim().to_owned();
        i += 1; // skip '='
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'"' {
            break;
        }
        i += 1; // skip opening '"'
        let mut val = String::new();
        let mut chars = raw[i..].char_indices();
        let mut consumed = raw.len() - i;
        while let Some((off, ch)) = chars.next() {
            if ch == '\\' {
                if let Some((_, esc)) = chars.next() {
                    match esc {
                        'n' => val.push('\n'),
                        '\\' => val.push('\\'),
                        '"' => val.push('"'),
                        other => {
                            val.push('\\');
                            val.push(other);
                        }
                    }
                }
            } else if ch == '"' {
                consumed = off + 1;
                break;
            } else {
                val.push(ch);
            }
        }
        i += consumed;
        if !key.is_empty() {
            out.push((key, val));
        }
    }
    out
}

fn parse_prom_float(token: &str) -> Option<f64> {
    match token {
        "+Inf" | "Inf" => Some(f64::INFINITY),
        "-Inf" => Some(f64::NEG_INFINITY),
        "NaN" => Some(f64::NAN),
        other => other.parse::<f64>().ok(),
    }
}

struct ParsedHttpTarget {
    connect_authority: String,
    host_header: String,
    path: String,
}

fn parse_http_target(endpoint: &str) -> Result<ParsedHttpTarget, ActorError> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return Err(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "metrics endpoint must not be empty",
        ));
    }
    if trimmed
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "metrics endpoint must not contain whitespace or control characters",
        ));
    }
    let without_scheme = if let Some((scheme, rest)) = trimmed.split_once("://") {
        if !scheme.eq_ignore_ascii_case("http") {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "raf-console built-in scraper supports plaintext http:// endpoints only",
            ));
        }
        rest
    } else {
        trimmed
    };
    let (authority, path) = match without_scheme.find('/') {
        Some(slash) => (&without_scheme[..slash], &without_scheme[slash..]),
        None => (without_scheme, "/metrics"),
    };
    if authority.is_empty() {
        return Err(ActorError::with_message(
            ErrorCode::InvalidArgument,
            format!("missing host:port in metrics endpoint `{endpoint}`"),
        ));
    }
    let is_bare_ipv6 = !authority.starts_with('[') && authority.matches(':').count() > 1;
    let (connect_authority, host_header) = if is_bare_ipv6 {
        (format!("[{authority}]:80"), format!("[{authority}]"))
    } else if has_explicit_port(authority) {
        (authority.to_owned(), authority.to_owned())
    } else {
        (format!("{authority}:80"), authority.to_owned())
    };
    Ok(ParsedHttpTarget {
        connect_authority,
        host_header,
        path: if path.is_empty() {
            "/metrics".to_owned()
        } else {
            path.to_owned()
        },
    })
}

fn has_explicit_port(authority: &str) -> bool {
    if let Some((_, after_bracket)) = authority.strip_prefix('[').and_then(|s| s.split_once(']')) {
        after_bracket.strip_prefix(':').is_some_and(|p| {
            !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok()
        })
    } else if authority.matches(':').count() == 1 {
        authority.rsplit_once(':').is_some_and(|(host, p)| {
            !host.is_empty()
                && !p.is_empty()
                && p.bytes().all(|b| b.is_ascii_digit())
                && p.parse::<u16>().is_ok()
        })
    } else {
        false
    }
}

struct ParsedResponseMeta {
    is_chunked: bool,
    content_length: Option<usize>,
}

fn parse_http_headers(header_bytes: &[u8]) -> Result<ParsedResponseMeta, ActorError> {
    let header_text = String::from_utf8_lossy(header_bytes);
    let mut lines = header_text.lines();
    let status_line = lines.next().unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    if status_code != 200 {
        return Err(ActorError::with_message(
            ErrorCode::RemoteLinkUnreachable,
            format!("HTTP scrape returned non-200 status `{status_line}`"),
        ));
    }

    let mut is_chunked = false;
    let mut content_length = None;
    for hdr in lines {
        if let Some((k, v)) = hdr.split_once(':') {
            let key = k.trim();
            if key.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if key.eq_ignore_ascii_case("content-length") {
                let parsed = v.trim().parse::<usize>().map_err(|_| {
                    ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        format!("invalid HTTP Content-Length header `{}`", v.trim()),
                    )
                })?;
                if let Some(prev) = content_length
                    && prev != parsed
                {
                    return Err(ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        "conflicting duplicate HTTP Content-Length headers",
                    ));
                }
                content_length = Some(parsed);
            }
        }
    }

    Ok(ParsedResponseMeta {
        is_chunked,
        content_length,
    })
}

/// Offsets are relative to an append-only HTTP body. Remember the partial
/// size line, pending payload or trailer between reads so long split lines
/// and extensions are not scanned or parsed once per read.
#[derive(Default)]
struct ChunkCursor {
    start: usize,
    search: usize,
    payload_end: Option<usize>,
    trailers: bool,
}

impl ChunkCursor {
    fn advance(&mut self, body: &[u8], mut emit: impl FnMut(&[u8])) -> Result<bool, ActorError> {
        loop {
            if let Some(end) = self.payload_end {
                let Some(terminator) = body.get(end..end + 2) else {
                    return Ok(false);
                };
                if terminator != b"\r\n" {
                    return Err(ActorError::with_message(
                        ErrorCode::SerializationFailed,
                        "malformed chunked body: missing CRLF terminator",
                    ));
                }
                emit(&body[self.start..end]);
                self.start = end + 2;
                self.search = self.start;
                self.payload_end = None;
            }
            let Some(offset) = body[self.search..].windows(2).position(|w| w == b"\r\n") else {
                // Keep only a possible first byte of the split delimiter.
                self.search = self.start.max(body.len().saturating_sub(1));
                return Ok(false);
            };
            let end = self.search + offset;
            let line = &body[self.start..end];
            self.start = end + 2;
            self.search = self.start;
            if self.trailers {
                if line.is_empty() {
                    return Ok(true);
                }
                continue;
            }
            let size_line = std::str::from_utf8(line).map_err(|_| {
                ActorError::with_message(ErrorCode::SerializationFailed, "non-UTF8 chunk header")
            })?;
            let hex_part = size_line.split(';').next().unwrap_or("").trim();
            let len = usize::from_str_radix(hex_part, 16).map_err(|_| {
                ActorError::with_message(
                    ErrorCode::SerializationFailed,
                    format!("invalid hex chunk length `{hex_part}`"),
                )
            })?;
            if len == 0 {
                self.trailers = true;
            } else {
                let after_payload = self
                    .start
                    .checked_add(len)
                    .and_then(|n| n.checked_add(2))
                    .ok_or_else(|| {
                        ActorError::with_message(
                            ErrorCode::SerializationFailed,
                            "chunked body length overflow",
                        )
                    })?;
                self.payload_end = Some(after_payload - 2);
            }
        }
    }
}

/// Scrapes a Prometheus HTTP `/metrics` endpoint over a raw [`tokio::net::TcpStream`]
/// with zero HTTP client crate dependencies, enforcing `timeout` and
/// [`MAX_SCRAPE_RESPONSE_BYTES`].
pub async fn scrape_prometheus_http(
    endpoint: &str,
    timeout: Duration,
) -> Result<Vec<PrometheusSample>, ActorError> {
    let target = parse_http_target(endpoint)?;
    let raw_bytes = tokio::time::timeout(timeout, async {
        let mut stream = TcpStream::connect(&target.connect_authority)
            .await
            .map_err(|e| {
                ActorError::with_message(
                    ErrorCode::ConnectionTimeout,
                    format!("failed to connect to {}: {e}", target.connect_authority),
                )
            })?;
        let _ = stream.set_nodelay(true);
        let req = format!(
            "GET {} HTTP/1.1\r\nHost: {}\r\nAccept: text/plain\r\nConnection: close\r\n\r\n",
            target.path, target.host_header
        );
        stream.write_all(req.as_bytes()).await.map_err(|e| {
            ActorError::with_message(
                ErrorCode::RemoteLinkUnreachable,
                format!(
                    "failed to send HTTP GET to {}: {e}",
                    target.connect_authority
                ),
            )
        })?;

        let mut buf = Vec::with_capacity(4096);
        let mut chunk = [0u8; 8192];
        let mut parsed_header: Option<(usize, ParsedResponseMeta)> = None;
        let mut chunked_cursor = ChunkCursor::default();
        loop {
            let n = stream.read(&mut chunk).await.map_err(|e| {
                ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    format!("failed reading HTTP response: {e}"),
                )
            })?;
            if n == 0 {
                break;
            }
            if buf.len() + n > MAX_SCRAPE_RESPONSE_BYTES {
                return Err(ActorError::with_message(
                    ErrorCode::FrameTooLarge,
                    format!(
                        "HTTP /metrics response exceeded {} bytes",
                        MAX_SCRAPE_RESPONSE_BYTES
                    ),
                ));
            }
            let search = buf.len().saturating_sub(3);
            buf.extend_from_slice(&chunk[..n]);

            if parsed_header.is_none()
                && let Some(offset) = buf[search..].windows(4).position(|w| w == b"\r\n\r\n")
            {
                let sep = search + offset;
                let meta = parse_http_headers(&buf[..sep])?;
                if !meta.is_chunked
                    && let Some(cl) = meta.content_length
                    && sep
                        .checked_add(4)
                        .and_then(|v| v.checked_add(cl))
                        .is_none_or(|total| total > MAX_SCRAPE_RESPONSE_BYTES)
                {
                    return Err(ActorError::with_message(
                        ErrorCode::FrameTooLarge,
                        format!(
                            "HTTP /metrics Content-Length exceeds {} bytes",
                            MAX_SCRAPE_RESPONSE_BYTES
                        ),
                    ));
                }
                parsed_header = Some((sep, meta));
            }

            if let Some((sep, ref meta)) = parsed_header {
                let body_start = sep + 4;
                if meta.is_chunked {
                    if chunked_cursor.advance(&buf[body_start..], |_| {})? {
                        break;
                    }
                } else if let Some(cl) = meta.content_length {
                    let expected_total = body_start + cl;
                    if buf.len() >= expected_total {
                        buf.truncate(expected_total);
                        break;
                    }
                }
            }
        }
        Ok(buf)
    })
    .await
    .map_err(|_| {
        ActorError::with_message(
            ErrorCode::RequestTimeout,
            format!("HTTP /metrics scrape timed out after {timeout:?}"),
        )
    })??;

    let body = extract_http_200_body(&raw_bytes)?;
    Ok(parse_prometheus_text(&body))
}

fn extract_http_200_body(raw: &[u8]) -> Result<String, ActorError> {
    let Some(sep) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(ActorError::with_message(
            ErrorCode::SerializationFailed,
            "malformed HTTP response: missing header terminator",
        ));
    };
    let meta = parse_http_headers(&raw[..sep])?;
    let body_bytes = &raw[sep + 4..];
    if meta.is_chunked {
        let decoded = decode_chunked_body(body_bytes)?;
        Ok(String::from_utf8_lossy(&decoded).into_owned())
    } else if let Some(cl) = meta.content_length {
        if body_bytes.len() < cl {
            return Err(ActorError::with_message(
                ErrorCode::SerializationFailed,
                format!(
                    "truncated HTTP response body: expected {cl} bytes, received {}",
                    body_bytes.len()
                ),
            ));
        }
        Ok(String::from_utf8_lossy(&body_bytes[..cl]).into_owned())
    } else {
        Ok(String::from_utf8_lossy(body_bytes).into_owned())
    }
}

fn decode_chunked_body(src: &[u8]) -> Result<Vec<u8>, ActorError> {
    let mut out = Vec::new();
    if !ChunkCursor::default().advance(src, |data| out.extend_from_slice(data))? {
        return Err(ActorError::with_message(
            ErrorCode::SerializationFailed,
            "truncated chunked body",
        ));
    }
    Ok(out)
}

// ── ConsoleReport & Table / JSON Renderers ──────────────────────────────────

/// Combined runtime observation report pairing an optional [`SystemSnapshot`]
/// with optional scraped [`PrometheusSample`] metrics.
#[derive(Clone, Debug)]
pub struct ConsoleReport {
    /// Local in-process `ActorSystem::snapshot()`, when attached to a live runtime.
    pub snapshot: Option<SystemSnapshot>,
    /// Scraped Prometheus metrics samples, when `--metrics-url` was queried.
    pub metrics: Vec<PrometheusSample>,
}

impl ConsoleReport {
    /// Creates a report directly from a [`SystemSnapshot`] and pre-collected metrics.
    #[inline]
    pub const fn from_snapshot(snapshot: SystemSnapshot, metrics: Vec<PrometheusSample>) -> Self {
        Self {
            snapshot: Some(snapshot),
            metrics,
        }
    }

    /// Captures `system.snapshot()` and optionally scrapes `metrics_url`.
    pub async fn capture(
        system: &ActorSystem,
        metrics_url: Option<&str>,
        timeout: Duration,
    ) -> Result<Self, ActorError> {
        let snapshot = system.snapshot();
        let metrics = match metrics_url {
            Some(url) => scrape_prometheus_http(url, timeout).await?,
            None => Vec::new(),
        };
        Ok(Self::from_snapshot(snapshot, metrics))
    }

    /// Renders this report in the requested [`OutputFormat`].
    pub fn render(&self, format: OutputFormat) -> String {
        match format {
            OutputFormat::Table => render_table(self),
            OutputFormat::Json => render_json(self),
        }
    }
}

/// Formats a [`ConsoleReport`] as an aligned plain-text table.
pub fn render_table(report: &ConsoleReport) -> String {
    let mut out = String::with_capacity(512);
    let _ = writeln!(out, "RAF Runtime Console Report");
    let _ = writeln!(out, "==========================");

    if let Some(ref snap) = report.snapshot {
        let state = if snap.is_shutting_down {
            "DRAINING/SHUTDOWN"
        } else {
            "RUNNING"
        };
        let _ = writeln!(out, "Field                         Value");
        let _ = writeln!(out, "----------------------------  --------------------");
        let _ = writeln!(out, "{:<28}  {}", "node_id", snap.node_id);
        let _ = writeln!(out, "{:<28}  {}", "instance_nonce", snap.instance_nonce);
        let _ = writeln!(out, "{:<28}  {}", "application_id", snap.application_id);
        let _ = writeln!(out, "{:<28}  {:.3}s", "uptime", snap.uptime.as_secs_f64());
        let _ = writeln!(out, "{:<28}  {state}", "status");
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "active_user_actors", snap.active_user_actors
        );
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "active_hidden_actors", snap.active_hidden_actors
        );
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "active_blocking_actors", snap.active_blocking_actors
        );
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "active_detached_tasks", snap.active_detached_tasks
        );
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "in_flight_user_requests", snap.in_flight_user_requests
        );
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "in_flight_internal_requests", snap.in_flight_internal_requests
        );
        let _ = writeln!(out, "{:<28}  {}", "registered_names", snap.registered_names);
        let _ = writeln!(
            out,
            "{:<28}  {}",
            "endpoint_directory_entries", snap.endpoint_directory_entries
        );
        #[cfg(feature = "remote")]
        {
            let _ = writeln!(
                out,
                "{:<28}  {}",
                "open_listeners",
                snap.open_listeners.len()
            );
            let _ = writeln!(
                out,
                "{:<28}  {}",
                "connected_peers",
                snap.connected_peers.len()
            );
            let _ = writeln!(out, "{:<28}  {}", "exported_actors", snap.exported_actors);
            let _ = writeln!(
                out,
                "{:<28}  {}",
                "active_remote_proxies", snap.active_remote_proxies
            );
        }
    }

    if !report.metrics.is_empty() {
        if report.snapshot.is_some() {
            out.push('\n');
        }
        let _ = writeln!(out, "Scraped Metrics ({} samples)", report.metrics.len());
        let _ = writeln!(
            out,
            "------------------------------------------------  ------------"
        );
        for sample in &report.metrics {
            let _ = writeln!(out, "{:<48}  {}", sample.display_key(), sample.value);
        }
    }
    out
}

/// Formats a [`ConsoleReport`] as a valid RFC 8259 JSON string without external
/// serialization dependencies.
pub fn render_json(report: &ConsoleReport) -> String {
    let mut out = String::with_capacity(512);
    out.push_str("{\"snapshot\":");
    match &report.snapshot {
        None => out.push_str("null"),
        Some(snap) => {
            out.push('{');
            push_json_kv_str(&mut out, "node_id", &snap.node_id.to_string(), true);
            push_json_kv_str(
                &mut out,
                "instance_nonce",
                &snap.instance_nonce.to_string(),
                false,
            );
            push_json_kv_str(
                &mut out,
                "application_id",
                &snap.application_id.to_string(),
                false,
            );
            let _ = write!(
                out,
                ",\"uptime_ms\":{},\"is_shutting_down\":{},\"active_user_actors\":{},\"active_hidden_actors\":{},\"active_blocking_actors\":{},\"active_detached_tasks\":{},\"in_flight_user_requests\":{},\"in_flight_internal_requests\":{},\"registered_names\":{},\"endpoint_directory_entries\":{}",
                snap.uptime.as_millis(),
                snap.is_shutting_down,
                snap.active_user_actors,
                snap.active_hidden_actors,
                snap.active_blocking_actors,
                snap.active_detached_tasks,
                snap.in_flight_user_requests,
                snap.in_flight_internal_requests,
                snap.registered_names,
                snap.endpoint_directory_entries,
            );
            #[cfg(feature = "remote")]
            {
                let _ = write!(
                    out,
                    ",\"open_listeners\":{},\"connected_peers\":{},\"exported_actors\":{},\"active_remote_proxies\":{}",
                    snap.open_listeners.len(),
                    snap.connected_peers.len(),
                    snap.exported_actors,
                    snap.active_remote_proxies,
                );
            }
            out.push('}');
        }
    }

    out.push_str(",\"metrics\":[");
    for (idx, sample) in report.metrics.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('{');
        push_json_kv_str(&mut out, "name", &sample.name, true);
        out.push_str(",\"labels\":{");
        for (l_idx, (k, v)) in sample.labels.iter().enumerate() {
            push_json_kv_str(&mut out, k, v, l_idx == 0);
        }
        out.push_str("},\"value\":");
        if sample.value.is_finite() {
            let _ = write!(out, "{}", sample.value);
        } else {
            out.push_str("null");
        }
        out.push('}');
    }
    out.push_str("]}");
    out
}

fn push_json_kv_str(out: &mut String, key: &str, val: &str, first: bool) {
    if !first {
        out.push(',');
    }
    push_json_escaped_str(out, key);
    out.push(':');
    push_json_escaped_str(out, val);
}

fn push_json_escaped_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

// ── Built-in Demo Workload & CLI Execution Entry ────────────────────────────

#[derive(Clone, Debug)]
struct DemoTick(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.console.demo_worker")]
enum DemoWorkerProto {
    #[request(reply = u64)]
    Tick(DemoTick),
}

struct DemoWorkerConfig {
    seed: u64,
}

struct DemoWorkerActor {
    acc: u64,
}

impl DemoWorkerActor {
    #[inline]
    const fn new(cfg: DemoWorkerConfig) -> Self {
        Self { acc: cfg.seed }
    }
}

impl Actor for DemoWorkerActor {
    type Protocol = DemoWorkerProto;
}

impl DemoWorkerProtoHandler for DemoWorkerActor {
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, msg: DemoTick) -> u64 {
        self.acc = self.acc.wrapping_add(msg.0);
        self.acc
    }
}

/// Executes `args` and invokes `emit` with each rendered snapshot report.
pub fn run_console_cli<F>(args: &ConsoleCliArgs, mut emit: F) -> Result<(), ActorError>
where
    F: FnMut(&str),
{
    if args.help {
        emit(ConsoleCliArgs::USAGE);
        return Ok(());
    }

    let sys = ActorSystem::new(ActorSystemConfig {
        node_name: Some("raf-console".to_owned()),
        ..ActorSystemConfig::default()
    })?;

    let outcome = sys.block_on(async {
        let mut demo_handles = Vec::new();
        if args.demo {
            let client = sys.async_client();
            for i in 0..2u64 {
                let w = sys
                    .spawn_ready(DemoWorkerActor::new(DemoWorkerConfig { seed: i * 10 }))
                    .await
                    .map_err(|e| {
                        ActorError::with_message(ErrorCode::InvalidArgument, e.to_string())
                    })?;
                sys.register(format!("demo.worker.{i}"), w.clone())?;
                let _ = client
                    .mail(DemoTick(i + 1))
                    .request(&w, Duration::from_secs(1))
                    .await
                    .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))?;
                demo_handles.push(w);
            }
        }

        let capture_once = || async {
            if args.demo {
                ConsoleReport::capture(&sys, args.metrics_url.as_deref(), args.scrape_timeout).await
            } else if let Some(ref url) = args.metrics_url {
                let samples = scrape_prometheus_http(url, args.scrape_timeout).await?;
                Ok(ConsoleReport {
                    snapshot: None,
                    metrics: samples,
                })
            } else {
                ConsoleReport::capture(&sys, None, args.scrape_timeout).await
            }
        };

        match args.mode {
            RunMode::SnapshotOnce => {
                let report = capture_once().await?;
                emit(&report.render(args.format));
            }
            RunMode::Watch {
                interval,
                max_iterations,
            } => {
                let mut tick_idx = 0usize;
                loop {
                    let report = capture_once().await?;
                    emit(&report.render(args.format));
                    tick_idx += 1;
                    if max_iterations.is_some_and(|max| tick_idx >= max) {
                        break;
                    }
                    tokio::time::sleep(interval).await;
                }
            }
        }

        for w in demo_handles {
            w.kill();
        }
        Ok(())
    });

    let _ = sys.shutdown_blocking();
    outcome
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn s64_cli_args_and_duration_parser_cover_modes_and_errors() {
        let a1 = ConsoleCliArgs::parse_from(["--demo", "--snapshot-once", "--json"]).unwrap();
        assert!(a1.demo);
        assert_eq!(a1.mode, RunMode::SnapshotOnce);
        assert_eq!(a1.format, OutputFormat::Json);

        let a2 =
            ConsoleCliArgs::parse_from(["--watch", "25ms", "--iterations", "2", "--demo"]).unwrap();
        assert_eq!(
            a2.mode,
            RunMode::Watch {
                interval: Duration::from_millis(25),
                max_iterations: Some(2),
            }
        );

        let a3 = ConsoleCliArgs::parse_from(["--watch"]).unwrap();
        assert!(a3.demo);
        assert_eq!(
            a3.mode,
            RunMode::Watch {
                interval: Duration::from_secs(1),
                max_iterations: None,
            }
        );

        assert_eq!(
            parse_duration_str("500us").unwrap(),
            Duration::from_micros(500)
        );
        assert_eq!(parse_duration_str("2m").unwrap(), Duration::from_secs(120));
        assert!(parse_duration_str("0ms").is_err());
        assert!(ConsoleCliArgs::parse_from(["--unknown-flag"]).is_err());
        assert!(ConsoleCliArgs::parse_from(["--iterations", "0"]).is_err());
    }

    #[test]
    fn s64_prometheus_parser_handles_labels_escapes_and_comments() {
        let text = "\
# HELP raf_actor_processed_messages_total Processed messages
# TYPE raf_actor_processed_messages_total counter
raf_actor_processed_messages_total{protocol=\"app.\\\"quote\\\"\",lane=\"fast\"} 128 1700000000
raf_process_open_fds 24
raf_actor_batch_duration_seconds_bucket{le=\"+Inf\"} 4
";
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 3);
        assert_eq!(samples[0].name, "raf_actor_processed_messages_total");
        assert_eq!(
            samples[0].labels,
            vec![
                ("protocol".to_owned(), "app.\"quote\"".to_owned()),
                ("lane".to_owned(), "fast".to_owned())
            ]
        );
        assert_eq!(samples[0].value, 128.0);
        assert_eq!(samples[1].name, "raf_process_open_fds");
        assert_eq!(samples[1].value, 24.0);
        assert_eq!(samples[2].value, 4.0);
    }

    #[tokio::test]
    async fn s64_native_http_scraper_and_table_json_renderers_work_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // Serve one standard Content-Length response and one chunked response.
        tokio::spawn(async move {
            // Request 1: Content-Length
            if let Ok((mut s, _)) = listener.accept().await {
                let mut req = [0u8; 512];
                let _ = s.read(&mut req).await;
                let body = "raf_system_active_actors{kind=\"event\"} 2\n";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.shutdown().await;
            }
            // Request 2: Transfer-Encoding: chunked
            if let Ok((mut s, _)) = listener.accept().await {
                let mut req = [0u8; 512];
                let _ = s.read(&mut req).await;
                let chunk = b"raf_request_timeouts_total 3\n";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:X}\r\n{}\r\n0\r\n\r\n",
                    chunk.len(),
                    std::str::from_utf8(chunk).unwrap()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.shutdown().await;
            }
        });

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let url = format!("http://{addr}/metrics");
        let report1 = ConsoleReport::capture(&sys, Some(&url), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(report1.metrics.len(), 1);
        assert_eq!(report1.metrics[0].value, 2.0);

        let table = report1.render(OutputFormat::Table);
        assert!(table.contains("active_user_actors"));
        assert!(table.contains("raf_system_active_actors{kind=\"event\"}"));

        let json = report1.render(OutputFormat::Json);
        assert!(json.starts_with("{\"snapshot\":{"));
        assert!(json.contains("\"name\":\"raf_system_active_actors\""));

        let samples2 = scrape_prometheus_http(&addr.to_string(), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(samples2.len(), 1);
        assert_eq!(samples2[0].name, "raf_request_timeouts_total");
        assert_eq!(samples2[0].value, 3.0);

        sys.shutdown().await.unwrap();
    }

    #[test]
    fn s64_run_console_cli_demo_watch_completes_cleanly() {
        let args = ConsoleCliArgs::parse_from([
            "--demo",
            "--watch",
            "5ms",
            "--iterations",
            "2",
            "--format",
            "json",
        ])
        .unwrap();
        let mut outputs = Vec::new();
        run_console_cli(&args, |rendered| outputs.push(rendered.to_owned())).unwrap();
        assert_eq!(outputs.len(), 2);
        assert!(outputs[0].contains("\"active_user_actors\":2"));
        assert!(outputs[0].contains("\"registered_names\":2"));
    }

    #[test]
    fn chunk_cursor_resumes_split_extensions_payloads_and_trailers() {
        let padding = "x".repeat(16 * 1024);
        let input = format!("3;ext={padding}\r\nabc\r\n2\r\nde\r\n0\r\nKey: {padding}\r\n\r\n");
        let mut cursor = ChunkCursor::default();
        let mut output = Vec::new();
        for end in 0..=input.len() {
            let complete = cursor
                .advance(&input.as_bytes()[..end], |chunk| {
                    output.extend_from_slice(chunk)
                })
                .unwrap();
            assert_eq!(complete, end == input.len());
            if cursor.payload_end.is_none() {
                assert!(cursor.search >= end.saturating_sub(1));
            }
        }
        assert_eq!(output, b"abcde");
        assert_eq!(decode_chunked_body(input.as_bytes()).unwrap(), output);
        assert!(decode_chunked_body(&input.as_bytes()[..input.len() - 1]).is_err());
    }

    #[tokio::test]
    async fn audit_console_http_security_overflow_keepalive_and_truncation() {
        // 1. Chunked integer overflow (`usize::MAX + 2`) & missing CRLF reject without panic.
        assert!(decode_chunked_body(b"FFFFFFFFFFFFFFFF\r\nabc\r\n").is_err());
        assert!(decode_chunked_body(b"3\r\nabcXX0\r\n\r\n").is_err());
        assert!(decode_chunked_body(b"0\r\n").is_err());

        // 2. HTTP CRLF injection, case-insensitive non-http schemes, and bare IPv6 handling.
        assert!(parse_http_target("127.0.0.1:9000/metrics\r\nX-Evil: 1").is_err());
        assert!(parse_http_target("127.0.0.1:9000/a b").is_err());
        assert!(parse_http_target("HTTPS://127.0.0.1:9000/metrics").is_err());
        assert!(parse_http_target("ftp://127.0.0.1:9000/metrics").is_err());
        let http_upper = parse_http_target("HTTP://127.0.0.1:9100/metrics").unwrap();
        assert_eq!(http_upper.connect_authority, "127.0.0.1:9100");
        let bare_v6 = parse_http_target("::1").unwrap();
        assert_eq!(bare_v6.connect_authority, "[::1]:80");
        assert_eq!(bare_v6.host_header, "[::1]");

        // 3. Malformed Prometheus label without `=` does not consume subsequent valid labels.
        let labels = parse_prom_labels("broken,ok=\"yes\"");
        assert_eq!(labels, vec![("ok".to_owned(), "yes".to_owned())]);

        // 4. Keep-alive server (does NOT close socket after Content-Length) returns immediately,
        //    and truncated Content-Length server fails with `SerializationFailed`.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _srv = tokio::spawn(async move {
            // Conn 1: keep-alive Content-Length (holds socket open for 10s!)
            if let Ok((mut s, _)) = listener.accept().await {
                let mut req = [0u8; 512];
                let _ = s.read(&mut req).await;
                let body = "raf_keepalive_metric 7\n";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    drop(s);
                });
            }
            // Conn 2: truncated Content-Length (declares 100 bytes, sends 5, closes)
            if let Ok((mut s, _)) = listener.accept().await {
                let mut req = [0u8; 512];
                let _ = s.read(&mut req).await;
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort")
                    .await;
                let _ = s.shutdown().await;
            }
        });

        let url = format!("http://{addr}/metrics");
        let start = std::time::Instant::now();
        let samples = scrape_prometheus_http(&url, Duration::from_secs(2))
            .await
            .expect("keep-alive Content-Length response must return without waiting for EOF");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "keep-alive scrape must complete immediately"
        );
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].name, "raf_keepalive_metric");
        assert_eq!(samples[0].value, 7.0);

        let trunc_err = scrape_prometheus_http(&url, Duration::from_secs(2))
            .await
            .expect_err("truncated Content-Length response must fail");
        assert_eq!(trunc_err.code, ErrorCode::SerializationFailed);
    }
}
