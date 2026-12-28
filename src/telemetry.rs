//! Zero-overhead conditional-compiled telemetry facade (`feature = "metrics"`).
//!
//! When `feature = "metrics"` is **disabled** (the default), every function in
//! this module compiles down to an empty `#[inline(always)]` no-op and
//! [`BatchTimer`] / [`ActorBatchTelemetry`] are zero-sized types — emitting
//! **strictly zero instructions** on the actor and remote hot paths.
//!
//! When `feature = "metrics"` is **enabled**, reports RAF's 12 standard
//! observability metrics through the lightweight `metrics` facade (`0.24`),
//! using compile-time static metric keys / label arrays (zero per-call `Vec<Label>`
//! heap allocations) and per-actor cached `Counter`/`Histogram` handles so
//! hot-path overhead stays `< 5%`.

/// Standard metric name constants emitted when `feature = "metrics"` is enabled.
#[allow(dead_code)]
pub mod names {
    /// Gauge (`kind="event"|"blocking"|"companion"`, `hidden="true"|"false"`).
    pub const SYSTEM_ACTIVE_ACTORS: &str = "raf.system.active_actors";
    /// Gauge of active `spawn_detached` / `pipe_to_self` tasks.
    pub const SYSTEM_DETACHED_TASKS: &str = "raf.system.detached_tasks";
    /// Counter (`protocol`) of processed business messages (batched per turn).
    pub const ACTOR_PROCESSED_MESSAGES_TOTAL: &str = "raf.actor.processed_messages_total";
    /// Histogram (`protocol`) of sampled actor batch execution durations in seconds.
    pub const ACTOR_BATCH_DURATION_SECONDS: &str = "raf.actor.batch_duration_seconds";
    /// Counter (`protocol`) of bounded mailbox full rejections.
    pub const ACTOR_MAILBOX_FULL_REJECTIONS_TOTAL: &str = "raf.actor.mailbox_full_rejections_total";
    /// Counter (`protocol`, `hook="on_start"|"handler"|"on_exit"|"drop"`) of isolated actor panics.
    pub const ACTOR_PANICS_TOTAL: &str = "raf.actor.panics_total";
    /// Gauge (`class="user"|"internal"`) of in-flight pending request slots.
    pub const REQUEST_IN_FLIGHT: &str = "raf.request.in_flight";
    /// Counter of timed-out pending requests.
    pub const REQUEST_TIMEOUTS_TOTAL: &str = "raf.request.timeouts_total";
    /// Gauge of currently armed timers in the system clock.
    pub const CLOCK_SCHEDULED_ENTRIES: &str = "raf.clock.scheduled_entries";
    /// Gauge (`transport="tcp"|"tls"`) of active remote peer connections.
    pub const REMOTE_ACTIVE_CONNECTIONS: &str = "raf.remote.active_connections";
    /// Counter (`direction="tx"|"rx"`, `lane="control"|"high"|"normal"`) of remote wire frames.
    pub const REMOTE_FRAMES_TOTAL: &str = "raf.remote.frames_total";
    /// Counter (`direction="tx"|"rx"`) of remote wire bytes.
    pub const REMOTE_BYTES_TOTAL: &str = "raf.remote.bytes_total";
}

#[cfg(feature = "metrics")]
static METADATA: metrics::Metadata<'static> =
    metrics::Metadata::new(module_path!(), metrics::Level::INFO, Some(module_path!()));

#[cfg(feature = "metrics")]
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProtocolMetricKind {
    ProcessedMessages = 0,
    BatchDuration = 1,
    MailboxFull = 2,
}

#[cfg(feature = "metrics")]
const PROTOCOL_KEY_CACHE_SLOTS: usize = 64;

#[cfg(feature = "metrics")]
const PANIC_KEY_CACHE_SLOTS: usize = 32;

#[cfg(feature = "metrics")]
struct CachedProtocolKey {
    kind: ProtocolMetricKind,
    protocol: &'static str,
    key: metrics::Key,
}

#[cfg(feature = "metrics")]
struct CachedPanicKey {
    protocol: &'static str,
    hook: &'static str,
    key: metrics::Key,
}

#[cfg(feature = "metrics")]
thread_local! {
    static PROTOCOL_KEY_CACHE: std::cell::RefCell<[Option<CachedProtocolKey>; PROTOCOL_KEY_CACHE_SLOTS]> =
        const { std::cell::RefCell::new([const { None }; PROTOCOL_KEY_CACHE_SLOTS]) };
    static PANIC_KEY_CACHE: std::cell::RefCell<[Option<CachedPanicKey>; PANIC_KEY_CACHE_SLOTS]> =
        const { std::cell::RefCell::new([const { None }; PANIC_KEY_CACHE_SLOTS]) };
}

#[cfg(feature = "metrics")]
#[inline]
fn protocol_slot_index(kind: ProtocolMetricKind, protocol: &'static str) -> usize {
    let mut h = (protocol.as_ptr().addr() as u64)
        ^ ((protocol.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15))
        ^ ((kind as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9));
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    (h as usize) & (PROTOCOL_KEY_CACHE_SLOTS - 1)
}

#[cfg(feature = "metrics")]
#[inline]
fn panic_slot_index(protocol: &'static str, hook: &'static str) -> usize {
    let mut h = (protocol.as_ptr().addr() as u64)
        ^ ((protocol.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15))
        ^ ((hook.as_ptr().addr() as u64).wrapping_mul(0x94D0_49BB_1331_11EB))
        ^ ((hook.len() as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9));
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    (h as usize) & (PANIC_KEY_CACHE_SLOTS - 1)
}

#[cfg(feature = "metrics")]
#[cold]
#[inline(never)]
fn build_protocol_key(kind: ProtocolMetricKind, protocol: &'static str) -> metrics::Key {
    let name = match kind {
        ProtocolMetricKind::ProcessedMessages => names::ACTOR_PROCESSED_MESSAGES_TOTAL,
        ProtocolMetricKind::BatchDuration => names::ACTOR_BATCH_DURATION_SECONDS,
        ProtocolMetricKind::MailboxFull => names::ACTOR_MAILBOX_FULL_REJECTIONS_TOTAL,
    };
    metrics::Key::from_parts(
        metrics::KeyName::from_const_str(name),
        vec![metrics::Label::from_static_parts("protocol", protocol)],
    )
}

#[cfg(feature = "metrics")]
#[cold]
#[inline(never)]
fn build_panic_key(protocol: &'static str, hook: &'static str) -> metrics::Key {
    metrics::Key::from_parts(
        metrics::KeyName::from_const_str(names::ACTOR_PANICS_TOTAL),
        vec![
            metrics::Label::from_static_parts("protocol", protocol),
            metrics::Label::from_static_parts("hook", hook),
        ],
    )
}

/// Resolves an immutable, pre-hashed [`metrics::Key`] from the thread-local
/// direct-mapped cache without allocating a `Vec<Label>` or recomputing
/// `rapidhash` on cache hits.
///
/// Only the immutable `Key` is cached (never a recorder-bound handle), so
/// global and thread-local recorder changes take effect immediately.
#[cfg(feature = "metrics")]
#[inline]
fn with_protocol_key<R>(
    kind: ProtocolMetricKind,
    protocol: &'static str,
    f: impl FnOnce(&metrics::Key) -> R,
) -> R {
    let idx = protocol_slot_index(kind, protocol);
    let mut f = Some(f);
    match PROTOCOL_KEY_CACHE.try_with(|cell| {
        let f = f.take().expect("closure invoked once");
        if let Ok(cache) = cell.try_borrow()
            && let Some(entry) = &cache[idx]
            && entry.kind == kind
            && (std::ptr::eq(entry.protocol, protocol) || entry.protocol == protocol)
        {
            return f(&entry.key);
        }
        let key = build_protocol_key(kind, protocol);
        if let Ok(mut cache) = cell.try_borrow_mut() {
            cache[idx] = Some(CachedProtocolKey {
                kind,
                protocol,
                key,
            });
            drop(cache);
            if let Ok(cache) = cell.try_borrow()
                && let Some(entry) = &cache[idx]
            {
                return f(&entry.key);
            }
            let fallback = build_protocol_key(kind, protocol);
            return f(&fallback);
        }
        f(&key)
    }) {
        Ok(res) => res,
        Err(_) => {
            // Thread-local storage is already torn down during OS thread exit;
            // fall back without panicking.
            let key = build_protocol_key(kind, protocol);
            (f.take().expect("closure not invoked on TLS AccessError"))(&key)
        }
    }
}

#[cfg(feature = "metrics")]
#[inline]
fn with_panic_key<R>(
    protocol: &'static str,
    hook: &'static str,
    f: impl FnOnce(&metrics::Key) -> R,
) -> R {
    let idx = panic_slot_index(protocol, hook);
    let mut f = Some(f);
    match PANIC_KEY_CACHE.try_with(|cell| {
        let f = f.take().expect("closure invoked once");
        if let Ok(cache) = cell.try_borrow()
            && let Some(entry) = &cache[idx]
            && (std::ptr::eq(entry.protocol, protocol) || entry.protocol == protocol)
            && (std::ptr::eq(entry.hook, hook) || entry.hook == hook)
        {
            return f(&entry.key);
        }
        let key = build_panic_key(protocol, hook);
        if let Ok(mut cache) = cell.try_borrow_mut() {
            cache[idx] = Some(CachedPanicKey {
                protocol,
                hook,
                key,
            });
            drop(cache);
            if let Ok(cache) = cell.try_borrow()
                && let Some(entry) = &cache[idx]
            {
                return f(&entry.key);
            }
            let fallback = build_panic_key(protocol, hook);
            return f(&fallback);
        }
        f(&key)
    }) {
        Ok(res) => res,
        Err(_) => {
            let key = build_panic_key(protocol, hook);
            (f.take().expect("closure not invoked on TLS AccessError"))(&key)
        }
    }
}

/// Per-actor lightweight batch telemetry tracker (`0`-byte ZST when
/// `feature = "metrics"` is disabled; lazily caches `Counter` and `Histogram`
/// handles keyed by active recorder identity so late global/local recorder
/// installation takes effect immediately on the next batch).
#[cfg(feature = "metrics")]
pub(crate) struct ActorBatchTelemetry {
    batch_seq: u32,
    cached_recorder_addr: usize,
    processed_counter: Option<metrics::Counter>,
    batch_hist: Option<metrics::Histogram>,
}

/// Per-actor lightweight batch telemetry tracker (`0`-byte ZST when
/// `feature = "metrics"` is disabled).
#[cfg(not(feature = "metrics"))]
pub(crate) struct ActorBatchTelemetry;

impl ActorBatchTelemetry {
    /// Creates a new per-actor batch telemetry state.
    #[inline(always)]
    pub(crate) const fn new() -> Self {
        #[cfg(feature = "metrics")]
        {
            Self {
                batch_seq: 0,
                cached_recorder_addr: 0,
                processed_counter: None,
                batch_hist: None,
            }
        }
        #[cfg(not(feature = "metrics"))]
        {
            Self
        }
    }

    /// Starts a sampled batch timer controlled by `sample_mask`
    /// (`0x3F` = 1 in 64 batches, `0` = every batch).
    #[inline(always)]
    pub(crate) fn start_batch(&mut self, sample_mask: u32) -> BatchTimer {
        #[cfg(feature = "metrics")]
        {
            start_batch(sample_mask, &mut self.batch_seq)
        }
        #[cfg(not(feature = "metrics"))]
        {
            let _ = sample_mask;
            BatchTimer
        }
    }

    /// Records `processed` business messages and, if sampled, emits batch
    /// duration in seconds.
    #[inline(always)]
    pub(crate) fn finish_batch(
        &mut self,
        protocol: &'static str,
        processed: usize,
        timer: BatchTimer,
    ) {
        #[cfg(feature = "metrics")]
        {
            if processed > 0 {
                metrics::with_recorder(|recorder| {
                    let recorder_addr = std::ptr::from_ref(recorder).cast::<()>().addr();
                    if self.cached_recorder_addr != recorder_addr {
                        self.cached_recorder_addr = recorder_addr;
                        self.processed_counter = None;
                        self.batch_hist = None;
                    }
                    let counter = self.processed_counter.get_or_insert_with(|| {
                        with_protocol_key(ProtocolMetricKind::ProcessedMessages, protocol, |key| {
                            recorder.register_counter(key, &METADATA)
                        })
                    });
                    counter.increment(processed as u64);
                    if let Some(started) = timer.0 {
                        let hist = self.batch_hist.get_or_insert_with(|| {
                            with_protocol_key(ProtocolMetricKind::BatchDuration, protocol, |key| {
                                recorder.register_histogram(key, &METADATA)
                            })
                        });
                        hist.record(started.elapsed().as_secs_f64());
                    }
                });
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (protocol, processed, timer);
    }
}

/// Sampled batch execution timer (0-byte ZST when `feature = "metrics"` is disabled).
#[cfg(feature = "metrics")]
pub(crate) struct BatchTimer(Option<std::time::Instant>);

/// Sampled batch execution timer (0-byte ZST when `feature = "metrics"` is disabled).
#[cfg(not(feature = "metrics"))]
pub(crate) struct BatchTimer;

/// Starts a sampled batch timer controlled by `sample_mask` (`0x3F` = 1 in 64 batches, `0` = every batch).
#[inline(always)]
#[cfg(feature = "metrics")]
pub(crate) fn start_batch(sample_mask: u32, batch_seq: &mut u32) -> BatchTimer {
    let seq = *batch_seq;
    *batch_seq = seq.wrapping_add(1);
    if (seq & sample_mask) == 0 {
        BatchTimer(Some(std::time::Instant::now()))
    } else {
        BatchTimer(None)
    }
}

/// Starts a sampled batch timer (no-op when `feature = "metrics"` is disabled).
#[inline(always)]
#[allow(dead_code)]
#[cfg(not(feature = "metrics"))]
pub(crate) fn start_batch(_sample_mask: u32, _batch_seq: &mut u32) -> BatchTimer {
    BatchTimer
}

/// Records processed business messages for a finished batch and, if sampled,
/// emits batch duration in seconds.
#[inline(always)]
#[allow(dead_code)]
#[cfg(feature = "metrics")]
pub(crate) fn finish_batch(protocol: &'static str, processed: usize, timer: BatchTimer) {
    if processed > 0 {
        metrics::with_recorder(|recorder| {
            with_protocol_key(ProtocolMetricKind::ProcessedMessages, protocol, |key| {
                recorder
                    .register_counter(key, &METADATA)
                    .increment(processed as u64);
            });
            if let Some(started) = timer.0 {
                with_protocol_key(ProtocolMetricKind::BatchDuration, protocol, |key| {
                    recorder
                        .register_histogram(key, &METADATA)
                        .record(started.elapsed().as_secs_f64());
                });
            }
        });
    }
}

/// Records processed business messages for a finished batch (no-op when disabled).
#[inline(always)]
#[allow(dead_code)]
#[cfg(not(feature = "metrics"))]
pub(crate) fn finish_batch(_protocol: &'static str, _processed: usize, _timer: BatchTimer) {}

/// Increments `raf.system.active_actors` gauge using zero-allocation static keys.
#[inline(always)]
pub(crate) fn actor_spawned(kind: &'static str, hidden: bool) {
    #[cfg(feature = "metrics")]
    match (kind, hidden) {
        ("event", false) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "event", "hidden" => "false")
                .increment(1.0);
        }
        ("event", true) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "event", "hidden" => "true")
                .increment(1.0);
        }
        ("blocking", false) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "blocking", "hidden" => "false")
                .increment(1.0);
        }
        ("blocking", true) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "blocking", "hidden" => "true")
                .increment(1.0);
        }
        ("companion", false) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "companion", "hidden" => "false")
                .increment(1.0);
        }
        ("companion", true) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "companion", "hidden" => "true")
                .increment(1.0);
        }
        _ => {
            metrics::gauge!(
                "raf.system.active_actors",
                "kind" => kind,
                "hidden" => if hidden { "true" } else { "false" }
            )
            .increment(1.0);
        }
    }
    #[cfg(not(feature = "metrics"))]
    {
        let _ = (kind, hidden);
    }
}

/// Decrements `raf.system.active_actors` gauge using zero-allocation static keys.
#[inline(always)]
pub(crate) fn actor_stopped(kind: &'static str, hidden: bool) {
    #[cfg(feature = "metrics")]
    match (kind, hidden) {
        ("event", false) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "event", "hidden" => "false")
                .decrement(1.0);
        }
        ("event", true) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "event", "hidden" => "true")
                .decrement(1.0);
        }
        ("blocking", false) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "blocking", "hidden" => "false")
                .decrement(1.0);
        }
        ("blocking", true) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "blocking", "hidden" => "true")
                .decrement(1.0);
        }
        ("companion", false) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "companion", "hidden" => "false")
                .decrement(1.0);
        }
        ("companion", true) => {
            metrics::gauge!("raf.system.active_actors", "kind" => "companion", "hidden" => "true")
                .decrement(1.0);
        }
        _ => {
            metrics::gauge!(
                "raf.system.active_actors",
                "kind" => kind,
                "hidden" => if hidden { "true" } else { "false" }
            )
            .decrement(1.0);
        }
    }
    #[cfg(not(feature = "metrics"))]
    {
        let _ = (kind, hidden);
    }
}

/// Increments `raf.system.detached_tasks` gauge.
#[inline(always)]
pub(crate) fn detached_task_spawned() {
    #[cfg(feature = "metrics")]
    metrics::gauge!("raf.system.detached_tasks").increment(1.0);
}

/// Decrements `raf.system.detached_tasks` gauge.
#[inline(always)]
pub(crate) fn detached_task_finished() {
    #[cfg(feature = "metrics")]
    metrics::gauge!("raf.system.detached_tasks").decrement(1.0);
}

/// Increments `raf.actor.processed_messages_total` by `count` (used by blocking/companion actors).
#[inline(always)]
pub(crate) fn record_processed_messages(protocol: &'static str, count: u64) {
    #[cfg(feature = "metrics")]
    if count > 0 {
        with_protocol_key(ProtocolMetricKind::ProcessedMessages, protocol, |key| {
            metrics::with_recorder(|recorder| {
                recorder.register_counter(key, &METADATA).increment(count);
            });
        });
    }
    #[cfg(not(feature = "metrics"))]
    {
        let _ = (protocol, count);
    }
}

/// Increments `raf.actor.mailbox_full_rejections_total`.
#[inline(always)]
pub(crate) fn record_mailbox_full(protocol: &'static str) {
    #[cfg(feature = "metrics")]
    with_protocol_key(ProtocolMetricKind::MailboxFull, protocol, |key| {
        metrics::with_recorder(|recorder| {
            recorder.register_counter(key, &METADATA).increment(1);
        });
    });
    #[cfg(not(feature = "metrics"))]
    let _ = protocol;
}

/// Increments `raf.actor.panics_total`.
#[inline(always)]
pub(crate) fn record_actor_panic(protocol: &'static str, hook: &'static str) {
    #[cfg(feature = "metrics")]
    with_panic_key(protocol, hook, |key| {
        metrics::with_recorder(|recorder| {
            recorder.register_counter(key, &METADATA).increment(1);
        });
    });
    #[cfg(not(feature = "metrics"))]
    let _ = (protocol, hook);
}

/// Increments `raf.request.in_flight` gauge for `class` (zero-allocation static key).
#[inline(always)]
pub(crate) fn request_in_flight_inc(is_internal: bool) {
    #[cfg(feature = "metrics")]
    if is_internal {
        metrics::gauge!("raf.request.in_flight", "class" => "internal").increment(1.0);
    } else {
        metrics::gauge!("raf.request.in_flight", "class" => "user").increment(1.0);
    }
    #[cfg(not(feature = "metrics"))]
    let _ = is_internal;
}

/// Decrements `raf.request.in_flight` gauge for `class` (zero-allocation static key).
#[inline(always)]
pub(crate) fn request_in_flight_dec(is_internal: bool) {
    #[cfg(feature = "metrics")]
    if is_internal {
        metrics::gauge!("raf.request.in_flight", "class" => "internal").decrement(1.0);
    } else {
        metrics::gauge!("raf.request.in_flight", "class" => "user").decrement(1.0);
    }
    #[cfg(not(feature = "metrics"))]
    let _ = is_internal;
}

/// Increments `raf.request.timeouts_total` (zero-allocation static key).
#[inline(always)]
pub(crate) fn record_request_timeout() {
    #[cfg(feature = "metrics")]
    metrics::counter!("raf.request.timeouts_total").increment(1);
}

/// Increments `raf.clock.scheduled_entries` gauge (zero-allocation static key).
#[inline(always)]
pub(crate) fn clock_scheduled_inc() {
    #[cfg(feature = "metrics")]
    metrics::gauge!("raf.clock.scheduled_entries").increment(1.0);
}

/// Decrements `raf.clock.scheduled_entries` gauge (zero-allocation static key).
#[inline(always)]
pub(crate) fn clock_scheduled_dec() {
    #[cfg(feature = "metrics")]
    metrics::gauge!("raf.clock.scheduled_entries").decrement(1.0);
}

/// Increments `raf.remote.active_connections` gauge (zero-allocation static key).
#[cfg(feature = "remote")]
#[inline(always)]
pub(crate) fn remote_connection_inc(transport: &'static str) {
    #[cfg(feature = "metrics")]
    match transport {
        "tcp" => {
            metrics::gauge!("raf.remote.active_connections", "transport" => "tcp").increment(1.0)
        }
        "tls" => {
            metrics::gauge!("raf.remote.active_connections", "transport" => "tls").increment(1.0)
        }
        _ => metrics::gauge!("raf.remote.active_connections", "transport" => transport)
            .increment(1.0),
    }
    #[cfg(not(feature = "metrics"))]
    let _ = transport;
}

/// Decrements `raf.remote.active_connections` gauge (zero-allocation static key).
#[cfg(feature = "remote")]
#[inline(always)]
pub(crate) fn remote_connection_dec(transport: &'static str) {
    #[cfg(feature = "metrics")]
    match transport {
        "tcp" => {
            metrics::gauge!("raf.remote.active_connections", "transport" => "tcp").decrement(1.0)
        }
        "tls" => {
            metrics::gauge!("raf.remote.active_connections", "transport" => "tls").decrement(1.0)
        }
        _ => metrics::gauge!("raf.remote.active_connections", "transport" => transport)
            .decrement(1.0),
    }
    #[cfg(not(feature = "metrics"))]
    let _ = transport;
}

/// Records one remote wire frame (`raf.remote.frames_total` + `raf.remote.bytes_total`)
/// using zero-allocation static keys.
#[cfg(feature = "remote")]
#[inline(always)]
pub(crate) fn record_remote_frame(direction: &'static str, lane: &'static str, bytes: usize) {
    #[cfg(feature = "metrics")]
    {
        match (direction, lane) {
            ("tx", "control") => {
                metrics::counter!("raf.remote.frames_total", "direction" => "tx", "lane" => "control")
                    .increment(1);
                metrics::counter!("raf.remote.bytes_total", "direction" => "tx")
                    .increment(bytes as u64);
            }
            ("tx", "high") => {
                metrics::counter!("raf.remote.frames_total", "direction" => "tx", "lane" => "high")
                    .increment(1);
                metrics::counter!("raf.remote.bytes_total", "direction" => "tx")
                    .increment(bytes as u64);
            }
            ("tx", "normal") => {
                metrics::counter!("raf.remote.frames_total", "direction" => "tx", "lane" => "normal")
                    .increment(1);
                metrics::counter!("raf.remote.bytes_total", "direction" => "tx")
                    .increment(bytes as u64);
            }
            ("rx", "control") => {
                metrics::counter!("raf.remote.frames_total", "direction" => "rx", "lane" => "control")
                    .increment(1);
                metrics::counter!("raf.remote.bytes_total", "direction" => "rx")
                    .increment(bytes as u64);
            }
            ("rx", "high") => {
                metrics::counter!("raf.remote.frames_total", "direction" => "rx", "lane" => "high")
                    .increment(1);
                metrics::counter!("raf.remote.bytes_total", "direction" => "rx")
                    .increment(bytes as u64);
            }
            ("rx", "normal") => {
                metrics::counter!("raf.remote.frames_total", "direction" => "rx", "lane" => "normal")
                    .increment(1);
                metrics::counter!("raf.remote.bytes_total", "direction" => "rx")
                    .increment(bytes as u64);
            }
            _ => {
                metrics::counter!(
                    "raf.remote.frames_total",
                    "direction" => direction,
                    "lane" => lane
                )
                .increment(1);
                metrics::counter!(
                    "raf.remote.bytes_total",
                    "direction" => direction
                )
                .increment(bytes as u64);
            }
        }
    }
    #[cfg(not(feature = "metrics"))]
    let _ = (direction, lane, bytes);
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;

    struct CountFn(Arc<AtomicU64>);
    impl metrics::CounterFn for CountFn {
        fn increment(&self, v: u64) {
            self.0.fetch_add(v, Ordering::Relaxed);
        }
        fn absolute(&self, v: u64) {
            self.0.store(v, Ordering::Relaxed);
        }
    }

    struct HistFn(Arc<AtomicU64>);
    impl metrics::HistogramFn for HistFn {
        fn record(&self, _v: f64) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct MapRecorder {
        counters: Mutex<HashMap<String, Arc<AtomicU64>>>,
        hists: Mutex<HashMap<String, Arc<AtomicU64>>>,
        reentrant_probe: AtomicBool,
    }

    impl MapRecorder {
        fn new(reentrant_probe: bool) -> Self {
            Self {
                counters: Mutex::new(HashMap::new()),
                hists: Mutex::new(HashMap::new()),
                reentrant_probe: AtomicBool::new(reentrant_probe),
            }
        }

        fn key_id(key: &metrics::Key) -> String {
            let mut out = key.name().to_string();
            for label in key.labels() {
                out.push('|');
                out.push_str(label.key());
                out.push('=');
                out.push_str(label.value());
            }
            out
        }

        fn counter_value(&self, id: &str) -> u64 {
            self.counters
                .lock()
                .unwrap()
                .get(id)
                .map_or(0, |a| a.load(Ordering::Relaxed))
        }

        fn hist_count(&self, id: &str) -> u64 {
            self.hists
                .lock()
                .unwrap()
                .get(id)
                .map_or(0, |a| a.load(Ordering::Relaxed))
        }
    }

    impl metrics::Recorder for MapRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            if self.reentrant_probe.swap(false, Ordering::AcqRel) {
                // Re-entrantly invoke another telemetry key cache miss while an
                // outer `with_protocol_key` borrow is active — must never panic!
                record_mailbox_full("reentrant.nested.proto");
            }
            let id = Self::key_id(key);
            let slot = self
                .counters
                .lock()
                .unwrap()
                .entry(id)
                .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                .clone();
            metrics::Counter::from_arc(Arc::new(CountFn(slot)))
        }

        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            let id = Self::key_id(key);
            let slot = self
                .hists
                .lock()
                .unwrap()
                .entry(id)
                .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                .clone();
            metrics::Histogram::from_arc(Arc::new(HistFn(slot)))
        }
    }

    #[test]
    fn tel_b1_actor_batch_telemetry_rebinds_when_recorder_changes() {
        const PROTO: &str = "test.telemetry.rebind";
        let mut tracker = ActorBatchTelemetry::new();

        // Batch 1 runs BEFORE any recorder is installed (`NoopRecorder`).
        let t0 = tracker.start_batch(0);
        tracker.finish_batch(PROTO, 5, t0);

        // Batch 2 runs under recorder A — must NOT remain pinned to `Counter::noop()`.
        let rec_a = MapRecorder::new(false);
        metrics::with_local_recorder(&rec_a, || {
            let t1 = tracker.start_batch(0);
            tracker.finish_batch(PROTO, 7, t1);
            let t2 = tracker.start_batch(0);
            tracker.finish_batch(PROTO, 3, t2);
        });

        // Batch 3 runs under recorder B (distinct stack address) — must rebind again.
        let rec_b = MapRecorder::new(false);
        metrics::with_local_recorder(&rec_b, || {
            let t3 = tracker.start_batch(0);
            tracker.finish_batch(PROTO, 11, t3);
        });

        let proc_key = format!("{}|protocol={PROTO}", names::ACTOR_PROCESSED_MESSAGES_TOTAL);
        let hist_key = format!("{}|protocol={PROTO}", names::ACTOR_BATCH_DURATION_SECONDS);
        assert_eq!(rec_a.counter_value(&proc_key), 10);
        assert_eq!(rec_a.hist_count(&hist_key), 2);
        assert_eq!(rec_b.counter_value(&proc_key), 11);
        assert_eq!(rec_b.hist_count(&hist_key), 1);
    }

    #[test]
    fn tel_p1_key_cache_handles_recorder_switch_and_reentrancy_without_stale_handles() {
        const PROTO: &str = "test.telemetry.key_cache";
        let rec1 = MapRecorder::new(true);
        let rec2 = MapRecorder::new(false);

        metrics::with_local_recorder(&rec1, || {
            for _ in 0..16 {
                record_processed_messages(PROTO, 2);
                record_mailbox_full(PROTO);
            }
            record_actor_panic(PROTO, "handler");
            let mut seq = 0u32;
            let t = start_batch(0, &mut seq);
            finish_batch(PROTO, 4, t);
        });

        metrics::with_local_recorder(&rec2, || {
            record_processed_messages(PROTO, 9);
            record_mailbox_full(PROTO);
            record_actor_panic(PROTO, "on_exit");
        });

        let proc_key = format!("{}|protocol={PROTO}", names::ACTOR_PROCESSED_MESSAGES_TOTAL);
        let full_key = format!(
            "{}|protocol={PROTO}",
            names::ACTOR_MAILBOX_FULL_REJECTIONS_TOTAL
        );
        let nested_full = format!(
            "{}|protocol=reentrant.nested.proto",
            names::ACTOR_MAILBOX_FULL_REJECTIONS_TOTAL
        );
        let panic_handler = format!(
            "{}|protocol={PROTO}|hook=handler",
            names::ACTOR_PANICS_TOTAL
        );
        let panic_exit = format!(
            "{}|protocol={PROTO}|hook=on_exit",
            names::ACTOR_PANICS_TOTAL
        );
        let hist_key = format!("{}|protocol={PROTO}", names::ACTOR_BATCH_DURATION_SECONDS);

        assert_eq!(rec1.counter_value(&proc_key), 36);
        assert_eq!(rec1.counter_value(&full_key), 16);
        assert_eq!(rec1.counter_value(&nested_full), 1);
        assert_eq!(rec1.counter_value(&panic_handler), 1);
        assert_eq!(rec1.hist_count(&hist_key), 1);

        assert_eq!(rec2.counter_value(&proc_key), 9);
        assert_eq!(rec2.counter_value(&full_key), 1);
        assert_eq!(rec2.counter_value(&panic_exit), 1);
    }

    #[test]
    fn tel_r2_b1_key_cache_survives_os_thread_tls_teardown_without_panicking() {
        struct DropTelemetryGuard;
        impl Drop for DropTelemetryGuard {
            fn drop(&mut self) {
                // Invoked during OS thread TLS destruction — may execute after
                // `PROTOCOL_KEY_CACHE` / `PANIC_KEY_CACHE` are already destroyed.
                with_protocol_key(
                    ProtocolMetricKind::ProcessedMessages,
                    "test.telemetry.tls_drop",
                    |k| {
                        assert_eq!(k.name(), names::ACTOR_PROCESSED_MESSAGES_TOTAL);
                    },
                );
                with_panic_key("test.telemetry.tls_drop", "drop", |k| {
                    assert_eq!(k.name(), names::ACTOR_PANICS_TOTAL);
                });
            }
        }
        thread_local! {
            static DROP_GUARD: std::cell::RefCell<Option<DropTelemetryGuard>> =
                const { std::cell::RefCell::new(None) };
        }

        let handle = std::thread::spawn(|| {
            // Initialize DROP_GUARD *before* touching `PROTOCOL_KEY_CACHE`/`PANIC_KEY_CACHE`
            // so LIFO TLS destruction tears down the key caches first and then
            // runs `DropTelemetryGuard::drop`.
            DROP_GUARD.with(|slot| *slot.borrow_mut() = Some(DropTelemetryGuard));
            with_protocol_key(
                ProtocolMetricKind::ProcessedMessages,
                "test.telemetry.tls_drop",
                |k| assert_eq!(k.name(), names::ACTOR_PROCESSED_MESSAGES_TOTAL),
            );
            with_panic_key("test.telemetry.tls_drop", "drop", |k| {
                assert_eq!(k.name(), names::ACTOR_PANICS_TOTAL)
            });
        });
        handle
            .join()
            .expect("telemetry key cache must not panic during OS thread TLS destruction");
    }
}
