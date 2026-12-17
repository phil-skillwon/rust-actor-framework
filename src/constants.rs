//! Centralized runtime default constants and security bounds.
//!
//! All production defaults frozen by the RAF design specification live in this
//! single module. Applications override select values via [`crate::config::ActorSystemConfig`]
//! or dedicated subsystem config structs.

use std::time::Duration;

// ── Execution & Actor Scheduling ─────────────────────────────────────────────

/// Maximum number of mailbox envelopes processed in one synchronous actor batch
/// before cooperatively yielding via `tokio::task::yield_now()`.
pub const DEFAULT_BATCH_SIZE: usize = 64;

/// Default OS thread stack size for a [`crate::blocking`] actor (2 MiB).
pub const DEFAULT_BLOCKING_STACK_SIZE: usize = 2 * 1024 * 1024;

/// Default maximum bounded capacity for [`crate::Stash`] (1,024 envelopes).
pub const DEFAULT_STASH_CAPACITY: usize = 1_024;

/// Default overall graceful shutdown timeout covering network flush, draining,
/// kill, and task/thread joins (30 seconds).
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

// ── Pending Request Quotas & AsyncClient Sharding ────────────────────────────

/// Default per-endpoint quota for user-initiated in-flight pending requests.
pub const DEFAULT_MAX_USER_PENDING_REQUESTS_PER_ENDPOINT: usize = 1_024;

/// Internal reserved per-endpoint quota for framework control requests (such as
/// registry lookups and remote spawn handshakes).
pub const INTERNAL_RESERVED_PENDING_REQUESTS_PER_ENDPOINT: usize = 128;

/// Default system-wide ceiling for all in-flight pending requests across every
/// endpoint in an `ActorSystem`.
pub const DEFAULT_MAX_SYSTEM_PENDING_REQUESTS: usize = 65_536;

/// Minimum power-of-two shard count for `AsyncClient`'s concurrent `PendingTable`.
pub const MIN_ASYNC_CLIENT_SHARDS: usize = 8;

/// Maximum power-of-two shard count for `AsyncClient`'s concurrent `PendingTable`.
pub const MAX_ASYNC_CLIENT_SHARDS: usize = 64;

/// Computes the power-of-two `AsyncClient` shard count for the given worker
/// thread count, clamped to `[MIN_ASYNC_CLIENT_SHARDS, MAX_ASYNC_CLIENT_SHARDS]`.
#[inline]
pub const fn async_client_shard_count(worker_threads: usize) -> usize {
    let clamped_input = if worker_threads == 0 {
        1
    } else if worker_threads > MAX_ASYNC_CLIENT_SHARDS {
        MAX_ASYNC_CLIENT_SHARDS
    } else {
        worker_threads
    };
    let pow2 = clamped_input.next_power_of_two();
    if pow2 < MIN_ASYNC_CLIENT_SHARDS {
        MIN_ASYNC_CLIENT_SHARDS
    } else if pow2 > MAX_ASYNC_CLIENT_SHARDS {
        MAX_ASYNC_CLIENT_SHARDS
    } else {
        pow2
    }
}

// ── Wire Protocol, Frames & Security Bounds ──────────────────────────────────

/// Current RAF wire protocol version negotiated during node handshake.
pub const WIRE_PROTOCOL_VERSION: u16 = 1;

/// Default TLS ALPN protocol identifier negotiated on RAF TLS connections.
pub const DEFAULT_TLS_ALPN: &[u8] = b"raf/1";

/// Default maximum total size (including header) of a single wire frame (16 MiB).
pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// Configurable hard upper bound for a single wire frame (64 MiB).
pub const HARD_MAX_FRAME_SIZE: usize = 64 * 1024 * 1024;

/// Maximum allowed size of a handshake control frame (64 KiB).
pub const MAX_HANDSHAKE_FRAME_SIZE: usize = 64 * 1024;

/// Maximum number of elements permitted in any single decoded collection.
pub const MAX_COLLECTION_LEN: usize = 1_000_000;

/// Maximum structural nesting depth permitted when decoding untrusted payloads.
pub const MAX_NESTING_DEPTH: usize = 32;

// ── Remote Connection Write Queue & Heartbeat ────────────────────────────────

/// Default maximum number of queued `High` + `Normal` frames per connection.
pub const DEFAULT_MAX_WRITE_QUEUE_FRAMES: usize = 4_096;

/// Default maximum total encoded bytes in a connection's `High` + `Normal` write queue (64 MiB).
pub const DEFAULT_MAX_WRITE_QUEUE_BYTES: usize = 64 * 1024 * 1024;

/// Default interval between outgoing connection `Ping` frames (5 seconds).
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

/// Default idle duration without any valid inbound frame before closing a
/// connection with `ConnectionTimeout` (15 seconds).
pub const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);

// ── Remote Connection, Lookup & Retry Timeouts ───────────────────────────────

/// Default TCP `connect()` phase timeout (5 seconds).
pub const DEFAULT_TCP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default TLS handshake phase timeout (10 seconds).
pub const DEFAULT_TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default RAF node handshake phase timeout (5 seconds).
pub const DEFAULT_RAF_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default overall timeout for `remote_actor` and `remote_lookup` (30 seconds).
pub const DEFAULT_REMOTE_LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Default maximum retry attempts for `connect_with_retry`.
pub const DEFAULT_CONNECT_MAX_ATTEMPTS: usize = 5;

/// Default initial retry backoff duration (100 ms).
pub const DEFAULT_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(100);

/// Default maximum retry backoff duration (2 seconds).
pub const DEFAULT_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Default exponential backoff multiplier (`×2`).
pub const DEFAULT_RETRY_BACKOFF_MULTIPLIER: u32 = 2;

/// Default retry jitter percentage (`±20%`).
pub const DEFAULT_RETRY_JITTER_PERCENT: u8 = 20;

// ── Remote Spawn A+ Defaults ─────────────────────────────────────────────────

/// Default server-side ceiling for remote actor initialization (`on_start`) (30 seconds).
pub const DEFAULT_REMOTE_SPAWN_MAX_INIT_TIMEOUT: Duration = Duration::from_secs(30);

/// Default timeout for flushing a successful remote spawn response frame (10 seconds).
pub const DEFAULT_REMOTE_SPAWN_RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default retention TTL for `SpawnId` idempotency tombstones (5 minutes).
pub const DEFAULT_REMOTE_SPAWN_TOMBSTONE_TTL: Duration = Duration::from_secs(5 * 60);

/// Default maximum number of `SpawnId` tombstones tracked per node.
pub const DEFAULT_REMOTE_SPAWN_MAX_TOMBSTONES: usize = 1_024;
