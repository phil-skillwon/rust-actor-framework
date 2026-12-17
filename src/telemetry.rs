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

/// Per-actor lightweight batch telemetry tracker (`0`-byte ZST when
/// `feature = "metrics"` is disabled; lazily caches `Counter` and `Histogram`
/// handles when enabled to eliminate per-batch global recorder lookups and
/// `Vec<Label>` heap allocations).
#[cfg(feature = "metrics")]
pub(crate) struct ActorBatchTelemetry {
    batch_seq: u32,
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
                let counter = self.processed_counter.get_or_insert_with(|| {
                    metrics::counter!(
                        "raf.actor.processed_messages_total",
                        "protocol" => protocol
                    )
                });
                counter.increment(processed as u64);
                if let Some(started) = timer.0 {
                    let hist = self.batch_hist.get_or_insert_with(|| {
                        metrics::histogram!(
                            "raf.actor.batch_duration_seconds",
                            "protocol" => protocol
                        )
                    });
                    hist.record(started.elapsed().as_secs_f64());
                }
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
        metrics::counter!(
            "raf.actor.processed_messages_total",
            "protocol" => protocol
        )
        .increment(processed as u64);
        if let Some(started) = timer.0 {
            metrics::histogram!(
                "raf.actor.batch_duration_seconds",
                "protocol" => protocol
            )
            .record(started.elapsed().as_secs_f64());
        }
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
        metrics::counter!(
            "raf.actor.processed_messages_total",
            "protocol" => protocol
        )
        .increment(count);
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
    metrics::counter!(
        "raf.actor.mailbox_full_rejections_total",
        "protocol" => protocol
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = protocol;
}

/// Increments `raf.actor.panics_total`.
#[inline(always)]
pub(crate) fn record_actor_panic(protocol: &'static str, hook: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "raf.actor.panics_total",
        "protocol" => protocol,
        "hook" => hook
    )
    .increment(1);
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
