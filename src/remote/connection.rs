//! Per-connection independent Reader & Writer tasks, dual-channel write queue
//! (`4,096 frames / 64 MiB` shared High+Normal queue + independent non-blocking
//! Control/Response fast lane), and 5s `Ping`/`Pong` + 15s idle timeout.

use std::collections::{HashMap, VecDeque};
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use concurrent_queue::ConcurrentQueue;
use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::MissedTickBehavior;

use crate::codec::{DecodeCtx, EncodeCtx};
use crate::error::{ActorError, ErrorCode, SendError};
use crate::id::{ActorId, InstanceNonce, NodeId};
use crate::lockfree::{BoundedMpmcRing, CachePadded, PushError as LockfreePushError};
use crate::mailbox::Priority;
use crate::mailbox::backpressure::SpaceWaiterSlot;
use crate::remote::TransportKind;
use crate::remote::frame::{FRAME_HEADER_LEN, FrameDecoder, WireFrame};
use crate::remote::transport::{TransportReadHalf, TransportStream, TransportWriteHalf};
use crate::runtime::ActorSystem;

/// Maximum per-connection `max_write_queue_frames` that uses a pre-allocated
/// zero-malloc [`BoundedMpmcRing`]; larger custom limits transparently fall
/// back to a chunked [`ConcurrentQueue`] to avoid excessive upfront allocation.
const MAX_RING_WRITE_QUEUE_FRAMES: usize = 65_536;

/// Atomic commit-state machine for confirmed control frames (`SpawnServ`
/// `ResponsePending` A+ guarantee):
/// - `PENDING -> COMMITTED`: writer popped the frame and owns writing it onto
///   the wire; a concurrent cancel/timeout MUST await the writer's result so a
///   delivered actor is never killed after `ResponseOk` leaves the socket.
/// - `PENDING -> CANCELLED`: caller cancelled/timed out BEFORE the writer
///   popped the frame; writer skips the frame so `ResponseOk` never leaves.
const CONFIRMED_PENDING: u8 = 0;
const CONFIRMED_COMMITTED: u8 = 1;
const CONFIRMED_CANCELLED: u8 = 2;

/// Bit-packed lifecycle + active-enqueuer word eliminating Dekker races and
/// `SeqCst` enqueue RMWs on `ConnectionHandle`.
/// - `CONN_CLOSED_BIT`: socket is permanently closed; all queues sealed.
/// - `CONN_RETIRED_BIT`: graceful write retirement; new writes rejected,
///   queued frames flush onto the wire.
/// - `CONN_FIN_DEFERRED_BIT`: while set alongside `CONN_RETIRED_BIT`, the
///   writer flushes queued frames but defers `write_half.shutdown()` (TCP FIN /
///   TLS `close_notify`) until `release_deferred_fin()` (`W2R7-B1`).
const CONN_FIN_DEFERRED_BIT: usize = 1usize << (usize::BITS - 3);
const CONN_RETIRED_BIT: usize = 1usize << (usize::BITS - 2);
const CONN_CLOSED_BIT: usize = 1usize << (usize::BITS - 1);
const CONN_ENQ_MASK: usize = CONN_FIN_DEFERRED_BIT - 1;

type ConfirmedControlItem = (Bytes, Arc<AtomicU8>, oneshot::Sender<Result<(), ()>>);

/// Outbound frame unit supporting contiguous buffers, zero-copy segmented
/// `(header, shared_payload)` broadcast frames (`S3P-10`), and inline 31-byte
/// `ReservedRouted (0xFF)` zero-copy relayed/routed frames (`R4-PERF-02`).
#[derive(Clone, Debug)]
pub(crate) enum OutboundFrame {
    Contiguous(Bytes),
    Segmented {
        header: Bytes,
        payload: Bytes,
    },
    Routed {
        header: [u8; WireFrame::ROUTED_OUTER_HEADER_LEN],
        payload: Bytes,
    },
}

impl OutboundFrame {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Contiguous(b) => b.len(),
            Self::Segmented { header, payload } => header.len() + payload.len(),
            Self::Routed { header, payload } => header.len() + payload.len(),
        }
    }

    #[inline]
    pub(crate) fn into_contiguous(self) -> Bytes {
        match self {
            Self::Contiguous(b) => b,
            Self::Segmented { header, payload } => {
                let mut buf = BytesMut::with_capacity(header.len() + payload.len());
                buf.extend_from_slice(&header);
                buf.extend_from_slice(&payload);
                buf.freeze()
            }
            Self::Routed { header, payload } => {
                let mut buf = BytesMut::with_capacity(header.len() + payload.len());
                buf.extend_from_slice(&header);
                buf.extend_from_slice(&payload);
                buf.freeze()
            }
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum OutboundBusinessQueue {
    Ring(BoundedMpmcRing<OutboundFrame>),
    /// Boxed rare fallback (`max_write_queue_frames > 65_536`).
    Unbounded(Box<ConcurrentQueue<OutboundFrame>>),
}

impl OutboundBusinessQueue {
    fn new(max_frames: usize) -> Self {
        if max_frames <= MAX_RING_WRITE_QUEUE_FRAMES {
            Self::Ring(BoundedMpmcRing::with_capacity(max_frames))
        } else {
            Self::Unbounded(Box::new(ConcurrentQueue::unbounded()))
        }
    }

    #[inline]
    fn push_or_return(&self, frame: OutboundFrame) -> Result<(), (SendError, OutboundFrame)> {
        match self {
            Self::Ring(ring) => match ring.try_push(frame) {
                Ok(()) => Ok(()),
                Err(LockfreePushError::Closed(b)) => Err((SendError::ProxyUnreachable, b)),
                Err(LockfreePushError::Full(b)) => Err((SendError::WriteQueueFull, b)),
            },
            Self::Unbounded(q) => q
                .push(frame)
                .map_err(|e| (SendError::ProxyUnreachable, e.into_inner())),
        }
    }

    #[inline]
    fn pop(&self) -> Option<OutboundFrame> {
        match self {
            Self::Ring(ring) => ring.try_pop(),
            Self::Unbounded(q) => q.pop().ok(),
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        match self {
            Self::Ring(ring) => ring.is_empty(),
            Self::Unbounded(q) => q.is_empty(),
        }
    }

    #[inline]
    fn close(&self) {
        match self {
            Self::Ring(ring) => ring.close(),
            Self::Unbounded(q) => {
                q.close();
            }
        }
    }
}

/// Callback invoked by a connection's Reader loop for every decoded non-Ping/Pong
/// inbound wire frame (hooked by `RemoteManager` in S22–S26).
pub(crate) type InboundFrameFn =
    Arc<dyn Fn(&Arc<ConnectionHandle>, WireFrame) + Send + Sync + 'static>;

/// Callback invoked once when a connection terminates (EOF, error, timeout, or
/// explicit close), passing `(peer_node_id, attempt_id, reason)`.
pub(crate) type ConnectionClosedFn = Arc<dyn Fn(NodeId, u64, ActorError) + Send + Sync + 'static>;

/// Thread-safe handle to a single live peer connection supporting:
/// - Non-blocking Control & Response fast lane (never blocked by `WriteQueueFull`).
/// - Bounded `High` + `Normal` business lane sharing `max_write_queue_frames`
///   (default `4,096`) and `max_write_queue_bytes` (default `64 MiB`).
/// - Atomic close & `ConnectionAttemptId` isolation.
pub(crate) struct ConnectionHandle {
    peer_node_id: NodeId,
    #[allow(dead_code)]
    peer_nonce: InstanceNonce,
    attempt_id: u64,
    /// Monotonic peer session id assigned by `RemoteManager::install_verified_connection`
    /// (`0` for standalone unit-test handles; preserved across same-nonce dedup and
    /// changed across every disconnect/reap + reconnect cycle, `W2R5-B8`).
    session_id: u64,
    /// Monotonic installation order assigned by `RemoteManager::install_verified_connection`
    /// BEFORE spawning `run_reader_loop` (`W2R9-B1`) so early pipelined
    /// `ProxyWatch`/`ProxyUnwatch` frames never observe `install_seq == 0` and
    /// out-of-order `promote_connecting_for_peer` calls can never regress a
    /// `Ready` proxy back to a superseded connection.
    install_seq: u64,
    initiated_by_us: bool,
    transport: TransportKind,
    max_frames: usize,
    max_bytes: usize,
    max_control_frames: usize,
    max_control_bytes: usize,
    queued_frames: CachePadded<AtomicUsize>,
    queued_bytes: CachePadded<AtomicUsize>,
    control_queued_frames: CachePadded<AtomicUsize>,
    control_queued_bytes: CachePadded<AtomicUsize>,
    control_queue: ConcurrentQueue<OutboundFrame>,
    /// Control frames awaiting explicit `write_all` + `flush` confirmation
    /// (used by `SpawnServ` A+ `ResponsePending` 10s write timeout).
    confirmed_control_queue: ConcurrentQueue<ConfirmedControlItem>,
    /// Lazily initialized on first `Priority::High` business frame (`S3P-12`) so
    /// connections without urgent business traffic never allocate a second ring.
    high_queue: OnceLock<OutboundBusinessQueue>,
    /// Lazily initialized on first `Priority::Normal` business frame (`S3P-12`) so
    /// idle / inbound-only connections stay under ~4 KiB RSS.
    normal_queue: OnceLock<OutboundBusinessQueue>,
    /// Dekker sleep flag paired with `has_outbound() || is_closed() || is_retired_and_quiescent()`
    /// so concurrent producers skip `writer_wake.notify_one()` RMW contention
    /// while `run_writer_loop` is actively draining (`REM-P2`).
    writer_sleeping: CachePadded<AtomicBool>,
    writer_wake: CachePadded<Notify>,
    write_space: SpaceWaiterSlot,
    /// Bit-packed `(CONN_CLOSED_BIT | CONN_RETIRED_BIT | active_enqueuers)`:
    /// producers atomically enter via `AcqRel` CAS (rejected once retired or
    /// closed), ensuring `run_writer_loop` never sends TCP FIN while an
    /// in-flight producer is pushing a frame, with zero `SeqCst` enqueue RMWs.
    lifecycle_and_enq: CachePadded<AtomicUsize>,
    close_wake: Notify,
    /// Set to `true` once `run_reader_loop` exits its socket read loop and begins
    /// awaiting `offloader.drain_all()` so fast same-`NodeId` restarts see the
    /// dying incarnation instead of spurious `NodeIdCollision` (`R2-BUG-02`).
    reader_draining: AtomicBool,
    /// Tracks blocking workers independently of the reader's bounded grace.
    offload: Option<Arc<OffloadShared>>,
    /// Set after a successful drain or after outstanding work is cancelled.
    /// A user decoder may still be running on a blocking worker at this point.
    reader_drained: AtomicBool,
    reader_drained_notify: Notify,
    /// Set to `true` once `run_writer_loop` exits (after flushing queued frames
    /// and emitting half-close FIN, or on error/close) (`W2R9-B3`).
    writer_finished: AtomicBool,
    writer_finished_notify: Notify,
    /// Set to `true` once `run_reader_loop` receives its first valid post-handshake
    /// frame (including `Ping`/`Pong`) from the peer, proving the peer has installed
    /// this connection handle into `peers` (`W2R7-B1`).
    peer_confirmed_active: AtomicBool,
    peer_confirmed_notify: Notify,
    #[cfg(test)]
    ping_probes: Mutex<HashMap<u64, (Instant, oneshot::Sender<Duration>)>>,
    #[cfg(test)]
    next_probe_seq: AtomicU64,
    sys: ActorSystem,
}

impl ConnectionHandle {
    /// Spawns dedicated Reader and Writer Tokio tasks for an already-handshaked
    /// [`TransportStream`] and returns its shared [`ConnectionHandle`].
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        sys: ActorSystem,
        peer_node_id: NodeId,
        peer_nonce: InstanceNonce,
        attempt_id: u64,
        initiated_by_us: bool,
        stream: TransportStream,
        decoder: FrameDecoder,
        on_inbound: InboundFrameFn,
        on_closed: ConnectionClosedFn,
    ) -> Arc<Self> {
        Self::spawn_with_session(
            sys,
            peer_node_id,
            peer_nonce,
            attempt_id,
            0,
            0,
            initiated_by_us,
            stream,
            decoder,
            on_inbound,
            on_closed,
        )
    }

    /// Test helper spawning a standalone [`ConnectionHandle`] with an immutable
    /// pre-assigned `install_seq` (`W2R9-B1`).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with_install_seq(
        sys: ActorSystem,
        peer_node_id: NodeId,
        peer_nonce: InstanceNonce,
        attempt_id: u64,
        install_seq: u64,
        initiated_by_us: bool,
        stream: TransportStream,
        decoder: FrameDecoder,
        on_inbound: InboundFrameFn,
        on_closed: ConnectionClosedFn,
    ) -> Arc<Self> {
        Self::spawn_with_session(
            sys,
            peer_node_id,
            peer_nonce,
            attempt_id,
            0,
            install_seq,
            initiated_by_us,
            stream,
            decoder,
            on_inbound,
            on_closed,
        )
    }

    /// Spawns dedicated Reader and Writer Tokio tasks tagged with a monotonic
    /// peer `session_id` (`W2R5-B8`) and immutable `install_seq` (`W2R9-B1`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with_session(
        sys: ActorSystem,
        peer_node_id: NodeId,
        peer_nonce: InstanceNonce,
        attempt_id: u64,
        session_id: u64,
        install_seq: u64,
        initiated_by_us: bool,
        stream: TransportStream,
        decoder: FrameDecoder,
        on_inbound: InboundFrameFn,
        on_closed: ConnectionClosedFn,
    ) -> Arc<Self> {
        let cfg = sys.config();
        let transport = match &stream {
            TransportStream::Plain(_) => TransportKind::Tcp,
            #[cfg(feature = "tls")]
            TransportStream::Tls(_) => TransportKind::Tls,
        };
        let handle = Arc::new(Self {
            peer_node_id,
            peer_nonce,
            attempt_id,
            session_id,
            install_seq,
            initiated_by_us,
            transport,
            max_frames: cfg.max_write_queue_frames,
            max_bytes: cfg.max_write_queue_bytes,
            max_control_frames: cfg.max_write_queue_frames.saturating_mul(16).max(65_536),
            max_control_bytes: cfg
                .max_write_queue_bytes
                .saturating_mul(4)
                .max(cfg.max_frame_size.saturating_mul(2))
                .max(16 * 1024 * 1024),
            queued_frames: CachePadded::new(AtomicUsize::new(0)),
            queued_bytes: CachePadded::new(AtomicUsize::new(0)),
            control_queued_frames: CachePadded::new(AtomicUsize::new(0)),
            control_queued_bytes: CachePadded::new(AtomicUsize::new(0)),
            control_queue: ConcurrentQueue::unbounded(),
            confirmed_control_queue: ConcurrentQueue::unbounded(),
            high_queue: OnceLock::new(),
            normal_queue: OnceLock::new(),
            writer_sleeping: CachePadded::new(AtomicBool::new(false)),
            writer_wake: CachePadded::new(Notify::new()),
            write_space: SpaceWaiterSlot::new(),
            lifecycle_and_enq: CachePadded::new(AtomicUsize::new(0)),
            close_wake: Notify::new(),
            reader_draining: AtomicBool::new(false),
            offload: cfg
                .large_frame_decode_offload_bytes
                .map(|_| Arc::new(OffloadShared::default())),
            reader_drained: AtomicBool::new(false),
            reader_drained_notify: Notify::new(),
            writer_finished: AtomicBool::new(false),
            writer_finished_notify: Notify::new(),
            peer_confirmed_active: AtomicBool::new(false),
            peer_confirmed_notify: Notify::new(),
            #[cfg(test)]
            ping_probes: Mutex::new(HashMap::new()),
            #[cfg(test)]
            next_probe_seq: AtomicU64::new(1 << 63),
            sys: sys.internal_view(),
        });

        let (read_half, write_half) = stream.into_split();
        crate::telemetry::remote_connection_inc(handle.transport_label());
        let writer_handle = Arc::clone(&handle);
        let reader_handle = Arc::clone(&handle);
        let tokio_handle = sys.handle();

        tokio_handle.spawn(run_writer_loop(writer_handle, write_half));
        tokio_handle.spawn(run_reader_loop(
            reader_handle,
            read_half,
            decoder,
            on_inbound,
            on_closed,
        ));

        handle
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) const fn peer_node_id(&self) -> NodeId {
        self.peer_node_id
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) const fn peer_nonce(&self) -> InstanceNonce {
        self.peer_nonce
    }

    #[inline]
    pub(crate) const fn attempt_id(&self) -> u64 {
        self.attempt_id
    }

    #[inline]
    pub(crate) const fn install_seq(&self) -> u64 {
        self.install_seq
    }

    #[inline]
    pub(crate) const fn initiated_by_us(&self) -> bool {
        self.initiated_by_us
    }

    #[inline]
    pub(crate) const fn transport(&self) -> TransportKind {
        self.transport
    }

    #[inline]
    const fn transport_label(&self) -> &'static str {
        match self.transport {
            TransportKind::Tcp => "tcp",
            TransportKind::Tls => "tls",
        }
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        (self.lifecycle_and_enq.load(Ordering::Acquire) & CONN_CLOSED_BIT) != 0
    }

    #[inline]
    pub(crate) fn is_writes_retired(&self) -> bool {
        (self.lifecycle_and_enq.load(Ordering::Acquire) & CONN_RETIRED_BIT) != 0
    }

    #[inline]
    pub(crate) fn is_reader_draining(&self) -> bool {
        self.reader_draining.load(Ordering::Acquire)
    }

    /// Returns `true` iff `run_reader_loop` (including any `OrderedOffloadRouter`
    /// drain) has finished and released its `ReaderExitGuard` (`W2R5-B1`).
    #[inline]
    pub(crate) fn is_reader_drained(&self) -> bool {
        self.reader_drained.load(Ordering::Acquire)
    }

    /// Returns the monotonic peer session id assigned by `RemoteManager`
    /// (`None` for standalone unit-test handles without a session, `W2R5-B8`).
    #[inline]
    pub(crate) const fn session_id(&self) -> Option<u64> {
        if self.session_id == 0 {
            None
        } else {
            Some(self.session_id)
        }
    }

    #[inline]
    pub(crate) fn mark_reader_draining(&self) {
        self.reader_draining.store(true, Ordering::Release);
    }

    #[inline]
    fn mark_reader_drained(&self) {
        self.reader_drained.store(true, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        self.reader_drained_notify.notify_waiters();
    }

    /// Revoke delivery for this specific transport attempt, never a new
    /// connection that happens to have the same peer and instance nonce.
    ///
    /// Also wakes any reader awaiting `OrderedOffloadRouter::drain_all()` so
    /// cancelled connections never stall until the full 5s drain grace expires
    /// (`REM-B15`).
    pub(crate) fn cancel_offloads(&self) {
        if let Some(shared) = &self.offload {
            shared.cancelled.store(true, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
            shared.drain_notify.notify_waiters();
        }
    }

    #[inline]
    pub(crate) fn offloads_cancelled(&self) -> bool {
        self.offload
            .as_ref()
            .is_some_and(|s| s.cancelled.load(Ordering::Acquire))
    }

    /// Waits up to `budget` for `run_reader_loop` to finish draining offloaded
    /// frames on a dying incarnation before replacing it with a new `InstanceNonce`
    /// (`R2-BUG-02`).
    pub(crate) async fn wait_reader_drained(&self, budget: Duration) {
        if self.reader_drained.load(Ordering::Acquire) {
            return;
        }
        let notified = self.reader_drained_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.reader_drained.load(Ordering::Acquire) {
            return;
        }
        let _ = tokio::time::timeout(budget, notified).await;
    }

    #[inline]
    pub(crate) fn is_writes_disabled(&self) -> bool {
        (self.lifecycle_and_enq.load(Ordering::Acquire) & (CONN_RETIRED_BIT | CONN_CLOSED_BIT)) != 0
    }

    /// Returns `true` iff `run_reader_loop` has already observed at least one
    /// valid post-handshake frame from the peer on this connection (`W2R7-B1`).
    #[inline]
    pub(crate) fn is_peer_confirmed_active(&self) -> bool {
        self.peer_confirmed_active.load(Ordering::Acquire)
    }

    #[inline]
    fn mark_peer_confirmed_active(&self) {
        self.peer_confirmed_active.store(true, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        self.peer_confirmed_notify.notify_waiters();
    }

    /// Waits up to `budget` for the peer to confirm it has installed this
    /// connection (via any inbound post-handshake frame), or until this handle
    /// closes or the local system shuts down (`W2R7-B1`).
    pub(crate) async fn wait_peer_confirmed_active(&self, budget: Duration) {
        if self.is_peer_confirmed_active() || self.is_closed() || self.sys.is_fully_shutdown() {
            return;
        }
        let notified = self.peer_confirmed_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        // ARM64 Dekker fence paired with `mark_peer_confirmed_active()` / `close()`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.is_peer_confirmed_active() || self.is_closed() || self.sys.is_fully_shutdown() {
            return;
        }
        let _ = tokio::time::timeout(budget, notified).await;
    }

    #[inline]
    fn is_retired_and_quiescent_for_fin(&self) -> bool {
        let st = self.lifecycle_and_enq.load(Ordering::Acquire);
        (st & CONN_RETIRED_BIT) != 0
            && (st & CONN_FIN_DEFERRED_BIT) == 0
            && (st & CONN_ENQ_MASK) == 0
    }

    /// Sends a wire `Ping` frame and resolves with the measured round-trip
    /// latency when the peer's `Pong` arrives in `run_reader_loop`.
    #[cfg(test)]
    pub(crate) async fn measure_ping_rtt(&self, timeout: Duration) -> Option<Duration> {
        let seq = self.next_probe_seq.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let sent_at = Instant::now();
        {
            let mut probes = self.ping_probes.lock().unwrap_or_else(|p| p.into_inner());
            probes.insert(seq, (sent_at, tx));
        }
        if self.send_control_frame(&WireFrame::Ping { seq }).is_err() {
            self.ping_probes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&seq);
            return None;
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(rtt)) => Some(rtt),
            _ => {
                self.ping_probes
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&seq);
                None
            }
        }
    }

    #[inline]
    pub(crate) const fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[inline]
    pub(crate) fn system(&self) -> &ActorSystem {
        &self.sys
    }

    #[inline]
    pub(crate) fn write_space_slot(&self) -> &SpaceWaiterSlot {
        &self.write_space
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn queued_business_frames(&self) -> usize {
        self.queued_frames.load(Ordering::Acquire)
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn queued_business_bytes(&self) -> usize {
        self.queued_bytes.load(Ordering::Acquire)
    }

    /// Wakes `run_writer_loop` only when it has published `writer_sleeping = true`,
    /// avoiding `Notify` RMW cache-line bouncing across concurrent producers
    /// while the writer is actively draining (`REM-P2`).
    #[inline]
    fn wake_writer_if_sleeping(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.writer_sleeping.load(Ordering::Acquire)
            && self
                .writer_sleeping
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            self.writer_wake.notify_one();
        }
    }

    /// Atomically reserves space in the control/response lane bounded by
    /// `(cap_frames, cap_bytes)` so neither local traffic (`V02-H12`) nor
    /// relayed traffic (`REM-B15`) can oversubscribe its budget under concurrency.
    fn try_reserve_control_budget_capped(
        &self,
        len: usize,
        cap_frames: usize,
        cap_bytes: usize,
    ) -> bool {
        if len > cap_bytes {
            return false;
        }
        let mut cur_frames = self.control_queued_frames.load(Ordering::Relaxed);
        loop {
            if cur_frames >= cap_frames {
                return false;
            }
            match self.control_queued_frames.compare_exchange_weak(
                cur_frames,
                cur_frames + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur_frames = actual,
            }
        }
        let mut cur_bytes = self.control_queued_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next_bytes) = cur_bytes.checked_add(len) else {
                self.control_queued_frames.fetch_sub(1, Ordering::Release);
                return false;
            };
            if next_bytes > cap_bytes {
                self.control_queued_frames.fetch_sub(1, Ordering::Release);
                return false;
            }
            match self.control_queued_bytes.compare_exchange_weak(
                cur_bytes,
                next_bytes,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur_bytes = actual,
            }
        }
    }

    /// Reserves space in the hard-capped control/response lane (`V02-H12`) so a
    /// stalled or malicious peer cannot cause unbounded memory growth (OOM DoS).
    #[inline]
    fn try_reserve_control_budget(&self, len: usize) -> bool {
        self.try_reserve_control_budget_capped(len, self.max_control_frames, self.max_control_bytes)
    }

    #[inline]
    fn release_control_budget(&self, frames: usize, bytes: usize) {
        if frames > 0 {
            self.control_queued_frames
                .fetch_sub(frames, Ordering::Release);
        }
        if bytes > 0 {
            self.control_queued_bytes
                .fetch_sub(bytes, Ordering::Release);
        }
    }

    /// Enqueues a pre-encoded control or response frame on the dedicated
    /// fast lane, returning `bytes` back on failure so callers can
    /// retry on a newly promoted connection without cloning or re-encoding.
    ///
    /// If the hard control-lane OOM cap is exceeded, logs a warning and closes
    /// the unruly peer connection (`V02-H12`).
    pub(crate) fn send_control_outbound_or_return(
        &self,
        frame: OutboundFrame,
    ) -> Result<(), (SendError, OutboundFrame)> {
        let Some(_enq) = EnqueueGuard::try_enter(self) else {
            return Err((SendError::ProxyUnreachable, frame));
        };
        let len = frame.len();
        if !self.try_reserve_control_budget(len) {
            log::warn!(
                "control write queue hard cap exceeded for peer {} (frames={}/{}, bytes={}/{}, frame={len}); closing connection",
                self.peer_node_id,
                self.control_queued_frames.load(Ordering::Relaxed),
                self.max_control_frames,
                self.control_queued_bytes.load(Ordering::Relaxed),
                self.max_control_bytes,
            );
            drop(_enq);
            self.close();
            return Err((SendError::ProxyUnreachable, frame));
        }
        if let Err(err) = self.control_queue.push(frame) {
            self.release_control_budget(1, len);
            return Err((SendError::ProxyUnreachable, err.into_inner()));
        }
        crate::telemetry::record_remote_frame("tx", "control", len);
        self.wake_writer_if_sleeping();
        Ok(())
    }

    pub(crate) fn send_control_bytes_or_return(
        &self,
        bytes: Bytes,
    ) -> Result<(), (SendError, Bytes)> {
        self.send_control_outbound_or_return(OutboundFrame::Contiguous(bytes))
            .map_err(|(err, f)| (err, f.into_contiguous()))
    }

    /// Enqueues a relayed control/response [`OutboundFrame`] onto the control
    /// lane WITHOUT closing this egress connection if saturated, enforcing the
    /// 50% relay soft cap atomically inside the CAS reservation (`REM-B15`) and
    /// returning `frame` on error for zero-clone retry on write retirement (`W2-P5`).
    pub(crate) fn try_send_relayed_control_outbound_or_return(
        &self,
        frame: OutboundFrame,
    ) -> Result<(), (SendError, OutboundFrame)> {
        let Some(_enq) = EnqueueGuard::try_enter(self) else {
            return Err((SendError::ProxyUnreachable, frame));
        };
        let len = frame.len();
        let soft_max_frames = (self.max_control_frames / 2).max(1);
        let soft_max_bytes = (self.max_control_bytes / 2).max(1);
        if !self.try_reserve_control_budget_capped(len, soft_max_frames, soft_max_bytes) {
            return Err((SendError::WriteQueueFull, frame));
        }
        if let Err(err) = self.control_queue.push(frame) {
            self.release_control_budget(1, len);
            return Err((SendError::ProxyUnreachable, err.into_inner()));
        }
        crate::telemetry::record_remote_frame("tx", "control", len);
        self.wake_writer_if_sleeping();
        Ok(())
    }

    pub(crate) fn try_send_relayed_control_outbound(
        &self,
        frame: OutboundFrame,
    ) -> Result<(), SendError> {
        self.try_send_relayed_control_outbound_or_return(frame)
            .map_err(|(e, _)| e)
    }

    #[allow(dead_code)]
    pub(crate) fn try_send_relayed_control_bytes(&self, bytes: Bytes) -> Result<(), SendError> {
        self.try_send_relayed_control_outbound(OutboundFrame::Contiguous(bytes))
    }

    /// Enqueues a pre-encoded control or response frame on the dedicated
    /// unbounded fast lane (never rejected by business `WriteQueueFull`).
    pub(crate) fn send_control_bytes(&self, bytes: Bytes) -> Result<(), SendError> {
        self.send_control_bytes_or_return(bytes)
            .map_err(|(err, _)| err)
    }

    /// Encodes and enqueues a control or response [`WireFrame`] on the fast lane.
    pub(crate) fn send_control_frame(&self, frame: &WireFrame) -> Result<(), SendError> {
        if self.is_writes_disabled() {
            return Err(SendError::ProxyUnreachable);
        }
        let mut buf = BytesMut::with_capacity(64);
        let mut enc = EncodeCtx::new(&self.sys);
        if frame.encode_into(&mut buf, &mut enc).is_err() {
            return Err(SendError::ProxyUnreachable);
        }
        self.send_control_bytes(buf.freeze())
    }

    /// Encodes and enqueues a control/response [`WireFrame`] on the fast lane
    /// and awaits transport `write_all` + `flush` confirmation bounded by
    /// a single total `timeout` deadline and `cancel_rx` (used by `SpawnServ`
    /// A+ `ResponsePending`, SPEC §15.5).
    ///
    /// Uses an atomic `PENDING / COMMITTED / CANCELLED` state handoff with
    /// [`run_writer_loop`] so a late cancel arriving AFTER the writer
    /// committed to putting `ResponseOk` onto the wire awaits the actual I/O
    /// outcome within the remaining total deadline instead of killing an
    /// already-delivered actor (and never doubles the total timeout).
    pub(crate) async fn send_control_frame_confirmed_until(
        &self,
        frame: &WireFrame,
        timeout: Duration,
        cancel_rx: &mut watch::Receiver<Option<ActorError>>,
    ) -> Result<(), ActorError> {
        if let Some(err) = cancel_rx.borrow().clone() {
            return Err(err);
        }
        if self.is_writes_disabled() {
            return Err(ActorError::new(ErrorCode::RemoteLinkUnreachable));
        }
        let mut buf = BytesMut::with_capacity(64);
        let mut enc = EncodeCtx::new(&self.sys);
        frame.encode_into(&mut buf, &mut enc)?;

        let commit_state = Arc::new(AtomicU8::new(CONFIRMED_PENDING));
        let (tx, mut rx) = oneshot::channel();
        let bytes = buf.freeze();
        let len = bytes.len();
        {
            let Some(_enq) = EnqueueGuard::try_enter(self) else {
                return Err(ActorError::new(ErrorCode::RemoteLinkUnreachable));
            };
            if !self.try_reserve_control_budget(len) {
                log::warn!(
                    "confirmed control write queue hard cap exceeded for peer {} (frames={}/{}, bytes={}/{}, frame={len}); closing connection",
                    self.peer_node_id,
                    self.control_queued_frames.load(Ordering::Relaxed),
                    self.max_control_frames,
                    self.control_queued_bytes.load(Ordering::Relaxed),
                    self.max_control_bytes,
                );
                drop(_enq);
                self.close();
                return Err(ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    "control write queue hard cap exceeded",
                ));
            }
            if self
                .confirmed_control_queue
                .push((bytes, Arc::clone(&commit_state), tx))
                .is_err()
            {
                self.release_control_budget(1, len);
                return Err(ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    "connection closed before confirmed control frame could be queued",
                ));
            }
            crate::telemetry::record_remote_frame("tx", "control", len);
            self.wake_writer_if_sleeping();
        }

        let deadline = tokio::time::Instant::now().checked_add(timeout);
        let sleep_fut = async move {
            match deadline {
                Some(d) => tokio::time::sleep_until(d).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(sleep_fut);

        let abort_err = tokio::select! {
            biased;
            res = &mut rx => {
                return match res {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(())) | Err(_) => Err(ActorError::with_message(
                        ErrorCode::RemoteLinkUnreachable,
                        "connection closed while flushing confirmed control frame",
                    )),
                };
            }
            wait_res = cancel_rx.wait_for(|r| r.is_some()) => {
                wait_res
                    .ok()
                    .and_then(|g| g.clone())
                    .unwrap_or_else(|| ActorError::new(ErrorCode::RequestTimeout))
            }
            _ = &mut sleep_fut => {
                ActorError::with_message(
                    ErrorCode::RequestTimeout,
                    format!("confirmed control frame write timed out after {timeout:?}"),
                )
            }
        };

        // Try to cancel BEFORE the writer pops this frame.
        if commit_state
            .compare_exchange(
                CONFIRMED_PENDING,
                CONFIRMED_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            return Err(abort_err);
        }

        self.await_committed_confirmation(&mut rx, deadline, abort_err)
            .await
    }

    /// Awaits confirmation for a `CONFIRMED_COMMITTED` control frame without
    /// ever double-polling a terminated `oneshot::Receiver` (`W1R3-B1`), while
    /// preserving `REM-B4` / `W1R2-B2` semantics:
    /// - `Ok(Ok(()))` -> already flushed cleanly, return `Ok(())` without closing;
    /// - `Ok(Err(())) | Err(Closed)` -> writer already failed/dropped `tx`,
    ///   close and return `Err(abort_err)` immediately;
    /// - `Err(Empty)` -> write is still in-flight; close the transport and
    ///   await `rx` to completion so a just-completed write still returns
    ///   `Ok(())`, while a stalled write is aborted by biased `close_notified`
    ///   -> `fail_all_confirmations`.
    async fn await_committed_confirmation(
        &self,
        rx: &mut tokio::sync::oneshot::Receiver<Result<(), ()>>,
        deadline: Option<tokio::time::Instant>,
        abort_err: ActorError,
    ) -> Result<(), ActorError> {
        match deadline {
            Some(d) => {
                let remaining = d.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    match rx.try_recv() {
                        Ok(Ok(())) => return Ok(()),
                        Ok(Err(())) | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                            self.close();
                            return Err(abort_err);
                        }
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
                    }
                } else {
                    match tokio::time::timeout(remaining, &mut *rx).await {
                        Ok(Ok(Ok(()))) => return Ok(()),
                        Ok(_) => {
                            self.close();
                            return Err(abort_err);
                        }
                        Err(_) => match rx.try_recv() {
                            Ok(Ok(())) => return Ok(()),
                            Ok(Err(()))
                            | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                                self.close();
                                return Err(abort_err);
                            }
                            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
                        },
                    }
                }
                self.close();
                match (&mut *rx).await {
                    Ok(Ok(())) => Ok(()),
                    _ => Err(abort_err),
                }
            }
            None => match (&mut *rx).await {
                Ok(Ok(())) => Ok(()),
                _ => {
                    self.close();
                    Err(abort_err)
                }
            },
        }
    }

    /// Synchronously enqueues a pre-encoded business frame (`OneWay` or `Request`)
    /// into the shared bounded `High`/`Normal` write queue (`max_frames` / `max_bytes`).
    ///
    /// Returns the original `Bytes` back on failure so backpressured callers
    /// can retry without cloning or re-encoding.
    #[inline]
    fn high_queue_or_init(&self) -> &OutboundBusinessQueue {
        if let Some(q) = self.high_queue.get() {
            return q;
        }
        let q = self
            .high_queue
            .get_or_init(|| OutboundBusinessQueue::new(self.max_frames));
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.is_closed() {
            q.close();
        }
        q
    }

    #[inline]
    fn normal_queue_or_init(&self) -> &OutboundBusinessQueue {
        if let Some(q) = self.normal_queue.get() {
            return q;
        }
        let q = self
            .normal_queue
            .get_or_init(|| OutboundBusinessQueue::new(self.max_frames));
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.is_closed() {
            q.close();
        }
        q
    }

    #[inline]
    pub(crate) fn available_write_budget(&self) -> (usize, usize) {
        let used_frames = self.queued_frames.load(Ordering::Acquire);
        let used_bytes = self.queued_bytes.load(Ordering::Acquire);
        (
            self.max_frames.saturating_sub(used_frames),
            self.max_bytes.saturating_sub(used_bytes),
        )
    }

    #[inline]
    fn notify_current_write_space(&self) {
        let (avail_frames, avail_bytes) = self.available_write_budget();
        self.write_space
            .notify_bytes_released(avail_frames, avail_bytes);
    }

    pub(crate) fn try_send_business_frame_or_return(
        &self,
        frame: OutboundFrame,
        priority: Priority,
    ) -> Result<(), (SendError, OutboundFrame)> {
        let Some(_enq) = EnqueueGuard::try_enter(self) else {
            return Err((SendError::ProxyUnreachable, frame));
        };
        let len = frame.len();
        let mut cur_bytes = self.queued_bytes.load(Ordering::Acquire);
        if len > self.max_bytes
            || cur_bytes
                .checked_add(len)
                .is_none_or(|next| next > self.max_bytes)
        {
            return Err((SendError::WriteQueueFull, frame));
        }

        let mut cur_frames = self.queued_frames.load(Ordering::Relaxed);
        loop {
            if cur_frames >= self.max_frames {
                return Err((SendError::WriteQueueFull, frame));
            }
            match self.queued_frames.compare_exchange_weak(
                cur_frames,
                cur_frames + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur_frames = actual,
            }
        }

        loop {
            let Some(next_bytes) = cur_bytes.checked_add(len) else {
                let prev_frames = self.queued_frames.fetch_sub(1, Ordering::Release);
                if prev_frames == self.max_frames {
                    std::sync::atomic::fence(Ordering::SeqCst);
                    self.notify_current_write_space();
                }
                return Err((SendError::WriteQueueFull, frame));
            };
            if next_bytes > self.max_bytes {
                let prev_frames = self.queued_frames.fetch_sub(1, Ordering::Release);
                if prev_frames == self.max_frames {
                    std::sync::atomic::fence(Ordering::SeqCst);
                    self.notify_current_write_space();
                }
                return Err((SendError::WriteQueueFull, frame));
            }
            match self.queued_bytes.compare_exchange_weak(
                cur_bytes,
                next_bytes,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur_bytes = actual,
            }
        }

        if self.is_closed() {
            self.queued_frames.fetch_sub(1, Ordering::Release);
            self.queued_bytes.fetch_sub(len, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
            self.write_space.notify_closed();
            return Err((SendError::ProxyUnreachable, frame));
        }

        let push_res = match priority {
            Priority::High => self.high_queue_or_init().push_or_return(frame),
            Priority::Normal => self.normal_queue_or_init().push_or_return(frame),
        };
        if let Err((err, returned)) = push_res {
            self.queued_frames.fetch_sub(1, Ordering::Release);
            self.queued_bytes.fetch_sub(len, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
            self.notify_current_write_space();
            return Err((err, returned));
        }
        let lane = match priority {
            Priority::High => "high",
            Priority::Normal => "normal",
        };
        crate::telemetry::record_remote_frame("tx", lane, len);
        self.wake_writer_if_sleeping();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn try_send_business_bytes_or_return(
        &self,
        bytes: Bytes,
        priority: Priority,
    ) -> Result<(), (SendError, Bytes)> {
        self.try_send_business_frame_or_return(OutboundFrame::Contiguous(bytes), priority)
            .map_err(|(err, f)| (err, f.into_contiguous()))
    }

    /// Synchronously enqueues a pre-encoded business frame (`OneWay` or `Request`)
    /// into the shared bounded `High`/`Normal` write queue (`max_frames` / `max_bytes`).
    ///
    /// Immediately returns `Err(SendError::WriteQueueFull)` if either limit
    /// would be exceeded — never blocks or awaits!
    #[cfg(test)]
    pub(crate) fn try_send_business_bytes(
        &self,
        bytes: Bytes,
        priority: Priority,
    ) -> Result<(), SendError> {
        self.try_send_business_bytes_or_return(bytes, priority)
            .map_err(|(err, _)| err)
    }

    /// Initiates graceful half-close write retirement on a superseded socket:
    /// - Refuses to set `CONN_RETIRED_BIT` if `CONN_CLOSED_BIT` is already set
    ///   (`W2R6-B11a`) so an already-closed socket is never misclassified as
    ///   gracefully retired for cross-socket rerouting.
    /// - Rejects all new outbound writes immediately.
    /// - Wakes `run_writer_loop` to flush any already-queued frames and then
    ///   invoke `write_half.shutdown()` (TCP FIN / TLS `close_notify`).
    /// - Leaves `run_reader_loop` open so in-flight peer `ResponseOk` / `OneWay`
    ///   frames drain cleanly until peer EOF or grace deadline.
    #[cfg(test)]
    pub(crate) fn retire_writes(&self) {
        let mut cur = self.lifecycle_and_enq.load(Ordering::Acquire);
        loop {
            if (cur & CONN_CLOSED_BIT) != 0 {
                return;
            }
            if (cur & CONN_RETIRED_BIT) != 0 {
                if (cur & CONN_FIN_DEFERRED_BIT) != 0 {
                    self.release_deferred_fin();
                }
                return;
            }
            match self.lifecycle_and_enq.compare_exchange_weak(
                cur,
                cur | CONN_RETIRED_BIT,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    // ARM64 Dekker fence paired with sleeper `enable(); fence(SeqCst); load(Acquire)` (`R2-BUG-07`).
                    std::sync::atomic::fence(Ordering::SeqCst);
                    self.write_space.notify_closed();
                    self.writer_wake.notify_waiters();
                    return;
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Atomically marks outbound writes retired while deferring TCP FIN / TLS
    /// `close_notify` without waking user `Waker`s (`W2R7-B1`, `W2R10-B1`,
    /// `W2R10-B2`). Safe to call while holding `RemoteManager::peers.write()`;
    /// caller MUST invoke [`Self::notify_retired_waiters`] strictly outside
    /// locks whenever this returns `true`.
    pub(crate) fn seal_retired_deferred_fin_atomic(&self) -> bool {
        let mut cur = self.lifecycle_and_enq.load(Ordering::Acquire);
        loop {
            if (cur & (CONN_CLOSED_BIT | CONN_RETIRED_BIT)) != 0 {
                return false;
            }
            match self.lifecycle_and_enq.compare_exchange_weak(
                cur,
                cur | CONN_RETIRED_BIT | CONN_FIN_DEFERRED_BIT,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    std::sync::atomic::fence(Ordering::SeqCst);
                    return true;
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Wakes write-space waiters and `run_writer_loop` after
    /// [`Self::seal_retired_deferred_fin_atomic`] strictly outside locks
    /// (`W2R10-B1`).
    #[inline]
    pub(crate) fn notify_retired_waiters(&self) {
        self.write_space.notify_closed();
        self.writer_wake.notify_waiters();
    }

    /// Retires outbound writes immediately (blocking new enqueues and flushing
    /// all already-queued frames onto the wire) while deferring TCP FIN / TLS
    /// `close_notify` until `release_deferred_fin()` (`W2R7-B1`).
    pub(crate) fn retire_writes_deferred_fin(&self) {
        if self.seal_retired_deferred_fin_atomic() {
            self.notify_retired_waiters();
        }
    }

    /// Releases a deferred half-close FIN so `run_writer_loop` emits TCP FIN /
    /// TLS `close_notify` once all queued frames are flushed (`W2R7-B1`).
    pub(crate) fn release_deferred_fin(&self) {
        let prev = self
            .lifecycle_and_enq
            .fetch_and(!CONN_FIN_DEFERRED_BIT, Ordering::AcqRel);
        if (prev & CONN_FIN_DEFERRED_BIT) != 0 {
            std::sync::atomic::fence(Ordering::SeqCst);
            self.writer_wake.notify_waiters();
        }
    }

    /// Retires outbound writes while deferring TCP FIN until `winner` confirms
    /// the peer has installed the replacement socket (or `self` already sees
    /// peer EOF / bounded `grace/2`), then releases FIN and drains until
    /// `is_reader_drained()` or `grace` (`W2-B11`, `W2R5-B1`, `W2R7-B1`).
    pub(crate) async fn retire_writes_and_drain_after_peer_install(
        &self,
        winner: &Arc<ConnectionHandle>,
        grace: Duration,
    ) {
        self.retire_writes_deferred_fin();
        let deadline = tokio::time::Instant::now() + grace;
        if !self.is_reader_drained()
            && !self.is_closed()
            && !winner.is_peer_confirmed_active()
            && !winner.is_closed()
            && !self.sys.is_fully_shutdown()
        {
            // Prompt the peer's reader loop on `winner` to echo `Pong(0)` as
            // soon as the peer finishes installing `winner` into `peers`.
            let _ = winner.send_control_frame(&WireFrame::Ping { seq: 0 });
            let fin_wait = (grace / 2).min(Duration::from_millis(500));
            let close_notified = self.close_wake.notified();
            tokio::pin!(close_notified);
            close_notified.as_mut().enable();
            std::sync::atomic::fence(Ordering::SeqCst);
            if !self.is_closed() && !self.is_reader_drained() && !winner.is_peer_confirmed_active()
            {
                tokio::select! {
                    biased;
                    _ = close_notified => {}
                    _ = self.wait_reader_drained(fin_wait) => {}
                    _ = winner.wait_peer_confirmed_active(fin_wait) => {}
                }
            }
        }
        self.release_deferred_fin();
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        self.drain_reader_until_close(remaining).await;
    }

    #[cfg(test)]
    pub(crate) async fn retire_writes_and_drain(&self, grace: Duration) {
        self.retire_writes();
        self.drain_reader_until_close(grace).await;
    }

    #[inline]
    fn mark_writer_finished(&self) {
        self.writer_finished.store(true, Ordering::Release);
        // ARM64 Dekker fence paired with `wait_writer_finished` (`W2R9-B3`).
        std::sync::atomic::fence(Ordering::SeqCst);
        self.writer_finished_notify.notify_waiters();
    }

    #[inline]
    pub(crate) fn is_writer_finished(&self) -> bool {
        self.writer_finished.load(Ordering::Acquire)
    }

    async fn wait_writer_finished(&self, timeout: Duration) {
        if self.is_writer_finished() {
            return;
        }
        let notified = self.writer_finished_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.is_writer_finished() {
            return;
        }
        if !timeout.is_zero() {
            let _ = tokio::time::timeout(timeout, notified).await;
        }
    }

    async fn drain_reader_until_close(&self, grace: Duration) {
        let deadline = tokio::time::Instant::now() + grace;

        // Phase 1: Drain inbound frames & offloads until peer EOF (or abort/close/shutdown).
        if !self.is_reader_drained() && !self.is_closed() && !self.sys.is_fully_shutdown() {
            let notified = self.reader_drained_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // ARM64 Dekker fence paired with `mark_reader_drained()`
            // (`store(true, Release); fence(SeqCst); notify_waiters()`) (`W2R5-B1`).
            std::sync::atomic::fence(Ordering::SeqCst);
            if !self.is_reader_drained() && !self.is_closed() && !self.sys.is_fully_shutdown() {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !rem.is_zero() {
                    let close_notified = self.close_wake.notified();
                    tokio::pin!(close_notified);
                    close_notified.as_mut().enable();
                    std::sync::atomic::fence(Ordering::SeqCst);
                    if !self.is_closed() && !self.is_reader_drained() {
                        tokio::select! {
                            biased;
                            _ = close_notified => {}
                            _ = tokio::time::timeout(rem, notified) => {}
                        }
                    }
                }
            }
        }

        // Phase 2 (`W2R9-B3`): Even when the peer half-closed first
        // (`is_reader_drained() == true`), wait within the remaining grace
        // budget for `run_writer_loop` to flush all already-queued outbound
        // frames (including `SpawnServ` confirmed ACKs) and emit TCP FIN /
        // TLS `close_notify` BEFORE calling `self.close()`!
        if !self.is_writer_finished() && !self.is_closed() && !self.sys.is_fully_shutdown() {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if !rem.is_zero() {
                let close_notified = self.close_wake.notified();
                tokio::pin!(close_notified);
                close_notified.as_mut().enable();
                std::sync::atomic::fence(Ordering::SeqCst);
                if !self.is_closed() && !self.is_writer_finished() {
                    tokio::select! {
                        biased;
                        _ = close_notified => {}
                        _ = self.wait_writer_finished(rem) => {}
                    }
                }
            }
        }

        if !self.is_reader_drained() {
            // `W2R5-B1`: Cancel any still-draining offloads BEFORE returning
            // and dropping `RetiredDrainGuard` so offloaded frames cannot keep
            // delivering after the retired handle leaves `draining_conns`!
            self.cancel_offloads();
        }
        self.close();
    }

    /// Atomically sets `CONN_CLOSED_BIT` and seals lock-free outbound queues
    /// without invoking any user `Waker::wake()` (`W2R10-B1`). Safe to call
    /// while holding `RemoteManager::peers.write()`; caller MUST invoke
    /// [`Self::notify_closed_waiters`] strictly outside locks whenever this
    /// returns `true`.
    pub(crate) fn seal_closed_atomic(&self) -> bool {
        let prev = self
            .lifecycle_and_enq
            .fetch_or(CONN_CLOSED_BIT, Ordering::AcqRel);
        if (prev & CONN_CLOSED_BIT) == 0 {
            crate::telemetry::remote_connection_dec(self.transport_label());
            std::sync::atomic::fence(Ordering::SeqCst);
            self.control_queue.close();
            self.confirmed_control_queue.close();
            if let Some(hq) = self.high_queue.get() {
                hq.close();
            }
            if let Some(nq) = self.normal_queue.get() {
                nq.close();
            }
            true
        } else {
            false
        }
    }

    /// Wakes all parked write-space waiters, writer, reader, and peer-confirm
    /// tasks strictly outside locks after [`Self::seal_closed_atomic`] (`W2R10-B1`).
    #[inline]
    pub(crate) fn notify_closed_waiters(&self) {
        self.write_space.notify_closed();
        self.writer_wake.notify_waiters();
        self.close_wake.notify_waiters();
        self.peer_confirmed_notify.notify_waiters();
    }

    /// Marks this connection closed, seals all outbound queues so racing
    /// callers fail immediately instead of stalling, and wakes both Reader and
    /// Writer tasks to exit.
    ///
    /// Sets ONLY `CONN_CLOSED_BIT` (preserving any pre-existing `CONN_RETIRED_BIT`
    /// from graceful supersession) so abruptly crashed connections are NEVER
    /// misclassified as gracefully retired for silent cross-incarnation rerouting
    /// (`R2-BUG-02`).
    pub(crate) fn close(&self) {
        if self.seal_closed_atomic() {
            self.notify_closed_waiters();
        }
    }

    /// Pops the next outbound frame together with a boolean indicating whether
    /// it came from the bounded business lanes (`High`/`Normal`) so the writer
    /// can release frame/byte credits once per batch instead of per frame.
    #[inline]
    fn pop_next_outbound(&self) -> Option<(OutboundFrame, bool)> {
        if let Ok(ctrl) = self.control_queue.pop() {
            return Some((ctrl, false));
        }
        if let Some(hq) = self.high_queue.get()
            && let Some(high) = hq.pop()
        {
            return Some((high, true));
        }
        if let Some(nq) = self.normal_queue.get()
            && let Some(normal) = nq.pop()
        {
            return Some((normal, true));
        }
        None
    }

    #[inline]
    fn release_business_budget(&self, frames: usize, bytes: usize) {
        let prev_frames = self.queued_frames.fetch_sub(frames, Ordering::Release);
        let prev_bytes = self.queued_bytes.fetch_sub(bytes, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        let avail_frames = self.max_frames.saturating_sub(prev_frames - frames);
        let avail_bytes = self.max_bytes.saturating_sub(prev_bytes - bytes);
        self.write_space
            .notify_bytes_released(avail_frames, avail_bytes);
    }

    #[inline]
    fn has_outbound(&self) -> bool {
        !self.control_queue.is_empty()
            || !self.confirmed_control_queue.is_empty()
            || self.high_queue.get().is_some_and(|q| !q.is_empty())
            || self.normal_queue.get().is_some_and(|q| !q.is_empty())
    }
}

impl Drop for ConnectionHandle {
    fn drop(&mut self) {
        // Balance `raf.remote.active_connections` gauge even if reader/writer
        // tasks were aborted before calling `close()`.
        self.close();
    }
}

struct EnqueueGuard<'a>(&'a ConnectionHandle);

impl<'a> EnqueueGuard<'a> {
    #[inline]
    fn try_enter(handle: &'a ConnectionHandle) -> Option<Self> {
        let mut cur = handle.lifecycle_and_enq.load(Ordering::Relaxed);
        loop {
            if (cur & (CONN_RETIRED_BIT | CONN_CLOSED_BIT)) != 0 {
                return None;
            }
            match handle.lifecycle_and_enq.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(Self(handle)),
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for EnqueueGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        let prev = self.0.lifecycle_and_enq.fetch_sub(1, Ordering::AcqRel);
        if (prev & CONN_ENQ_MASK) == 1
            && (prev & CONN_RETIRED_BIT) != 0
            && (prev & CONN_FIN_DEFERRED_BIT) == 0
        {
            std::sync::atomic::fence(Ordering::SeqCst);
            self.0.writer_wake.notify_one();
        }
    }
}

const WRITER_FLUSH_BATCH: usize = 64;
const WRITER_COALESCE_MAX_BYTES: usize = 64 * 1024;
/// Maximum per-slice byte length eligible for Plain TCP batch coalescing into
/// `coalesce_buf`; larger slices (e.g. `>= 4 KiB` zero-copy segmented/routed
/// payloads) always stay on zero-copy `writev` (`REM-P2`).
const PLAIN_COALESCE_SLICE_MAX: usize = 4 * 1024;

fn fail_all_confirmations(
    handle: &ConnectionHandle,
    pending_confirmations: &mut Vec<oneshot::Sender<Result<(), ()>>>,
) {
    handle.confirmed_control_queue.close();
    for tx in pending_confirmations.drain(..) {
        let _ = tx.send(Err(()));
    }
    while let Ok((_, _, ack)) = handle.confirmed_control_queue.pop() {
        let _ = ack.send(Err(()));
    }
}

#[derive(Debug)]
enum WriteStallError {
    Io(std::io::Error),
    TimedOut,
}

/// Maximum `coalesce_buf` capacity retained while the connection writer is
/// idle; larger temporary buffers are released before parking (`W1R2-P2`).
const WRITER_IDLE_COALESCE_RETAIN_BYTES: usize = 8 * 1024;

#[inline]
fn check_or_init_stall_deadline(
    deadline_slot: &mut Option<tokio::time::Instant>,
    stall_timeout: Duration,
) -> Result<Option<tokio::time::Instant>, WriteStallError> {
    let now = tokio::time::Instant::now();
    let deadline = match *deadline_slot {
        Some(d) => Some(d),
        None => {
            let d = now.checked_add(stall_timeout);
            *deadline_slot = d;
            d
        }
    };
    if let Some(d) = deadline
        && now >= d
    {
        return Err(WriteStallError::TimedOut);
    }
    Ok(deadline)
}

#[inline]
fn outbound_frame_part(frame: &OutboundFrame, part_idx: usize) -> Option<&[u8]> {
    match (frame, part_idx) {
        (OutboundFrame::Contiguous(b), 0) => Some(b.as_ref()),
        (OutboundFrame::Segmented { header, .. }, 0) => Some(header.as_ref()),
        (OutboundFrame::Segmented { payload, .. }, 1) => Some(payload.as_ref()),
        (OutboundFrame::Routed { header, .. }, 0) => Some(header.as_slice()),
        (OutboundFrame::Routed { payload, .. }, 1) => Some(payload.as_ref()),
        _ => None,
    }
}

/// Writes `data` to `write_half` with per-progress stall timeout (`V02-H18`).
///
/// For normal slices (`<= 64 KiB`), executes a single `write_all` bounded by
/// `stall_timeout`. For large frames (16–64 MiB), loops on `write()` refreshing
/// the stall timer ONLY on non-zero byte progress (so repeated `EINTR` can
/// never reset the stall deadline, `W1R2-B4`).
#[cfg_attr(not(feature = "tls"), allow(dead_code))]
async fn write_all_with_stall_timeout(
    write_half: &mut TransportWriteHalf,
    mut data: &[u8],
    stall_timeout: Duration,
) -> Result<(), WriteStallError> {
    if data.len() <= WRITER_COALESCE_MAX_BYTES {
        return tokio::time::timeout(stall_timeout, write_half.write_all(data))
            .await
            .map_err(|_| WriteStallError::TimedOut)?
            .map_err(WriteStallError::Io);
    }
    let mut stall_deadline: Option<tokio::time::Instant> = None;
    while !data.is_empty() {
        let chunk_len = data.len().min(WRITER_COALESCE_MAX_BYTES);
        let deadline = check_or_init_stall_deadline(&mut stall_deadline, stall_timeout)?;
        let write_res = match deadline {
            Some(d) => tokio::time::timeout_at(d, write_half.write(&data[..chunk_len]))
                .await
                .map_err(|_| WriteStallError::TimedOut)?,
            None => write_half.write(&data[..chunk_len]).await,
        };
        let n = match write_res {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(WriteStallError::Io(e)),
        };
        if n == 0 {
            return Err(WriteStallError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write whole buffer",
            )));
        }
        data = &data[n..];
        stall_deadline = None;
    }
    Ok(())
}

/// Fast non-blocking Plain TCP slice write: calls `try_write` directly without
/// registering a Tokio timer wheel entry unless the socket actually returns
/// `WouldBlock`, keeping a sticky per-progress `stall_deadline` across spurious
/// `writable()` wakeups and `EINTR` (`REM-P2` / `W1R2-B4`).
async fn write_plain_slice_with_stall_timeout(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    mut data: &[u8],
    stall_timeout: Duration,
) -> Result<(), WriteStallError> {
    let mut stall_deadline: Option<tokio::time::Instant> = None;
    while !data.is_empty() {
        match write_half.try_write(data) {
            Ok(0) => {
                return Err(WriteStallError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                )));
            }
            Ok(n) => {
                data = &data[n..];
                stall_deadline = None;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                let deadline = check_or_init_stall_deadline(&mut stall_deadline, stall_timeout)?;
                match deadline {
                    Some(d) => tokio::time::timeout_at(d, write_half.writable())
                        .await
                        .map_err(|_| WriteStallError::TimedOut)?
                        .map_err(WriteStallError::Io)?,
                    None => write_half.writable().await.map_err(WriteStallError::Io)?,
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {
                let _ = check_or_init_stall_deadline(&mut stall_deadline, stall_timeout)?;
            }
            Err(e) => return Err(WriteStallError::Io(e)),
        }
    }
    Ok(())
}

/// Zero-copy vectored Plain TCP batch write using a 24-byte `(frame_idx, part_idx, byte_off)`
/// cursor directly over `batch_frames` so neither `[&[u8]; 128]` nor `[IoSlice; 8]`
/// ever lives across an `.await` point (`W1R2-P2`), keeping each `writev(2)`
/// within Linux's `UIO_FASTIOV = 8` fast stack limit and preserving a sticky
/// per-progress `stall_deadline` across spurious `writable()` wakeups (`W1R2-B4`).
async fn write_vectored_plain_with_stall_timeout(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    batch_frames: &[OutboundFrame],
    stall_timeout: Duration,
) -> Result<(), WriteStallError> {
    const MAX_IOV: usize = 8;
    let mut frame_idx = 0usize;
    let mut part_idx = 0usize;
    let mut byte_off = 0usize;
    let mut stall_deadline: Option<tokio::time::Instant> = None;

    loop {
        // Advance cursor past any empty or finished parts.
        while frame_idx < batch_frames.len() {
            match outbound_frame_part(&batch_frames[frame_idx], part_idx) {
                Some(part) if byte_off < part.len() => break,
                Some(_) => {
                    part_idx += 1;
                    byte_off = 0;
                }
                None => {
                    frame_idx += 1;
                    part_idx = 0;
                    byte_off = 0;
                }
            }
        }
        if frame_idx >= batch_frames.len() {
            return Ok(());
        }

        // Scope `iov` strictly before any `.await` so it stays off the async state machine!
        let write_res = {
            let mut iov = [IoSlice::new(&[]); MAX_IOV];
            let mut count = 0usize;
            let mut fi = frame_idx;
            let mut pi = part_idx;
            let mut off = byte_off;
            while fi < batch_frames.len() && count < MAX_IOV {
                match outbound_frame_part(&batch_frames[fi], pi) {
                    Some(part) if off < part.len() => {
                        iov[count] = IoSlice::new(&part[off..]);
                        count += 1;
                        pi += 1;
                        off = 0;
                    }
                    Some(_) => {
                        pi += 1;
                        off = 0;
                    }
                    None => {
                        fi += 1;
                        pi = 0;
                        off = 0;
                    }
                }
            }
            write_half.try_write_vectored(&iov[..count])
        };

        let n = match write_res {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                let deadline = check_or_init_stall_deadline(&mut stall_deadline, stall_timeout)?;
                match deadline {
                    Some(d) => tokio::time::timeout_at(d, write_half.writable())
                        .await
                        .map_err(|_| WriteStallError::TimedOut)?
                        .map_err(WriteStallError::Io)?,
                    None => write_half.writable().await.map_err(WriteStallError::Io)?,
                }
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {
                let _ = check_or_init_stall_deadline(&mut stall_deadline, stall_timeout)?;
                continue;
            }
            Err(e) => return Err(WriteStallError::Io(e)),
        };
        if n == 0 {
            return Err(WriteStallError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write vectored remote frames",
            )));
        }
        stall_deadline = None;

        let mut rem = n;
        while rem > 0 && frame_idx < batch_frames.len() {
            match outbound_frame_part(&batch_frames[frame_idx], part_idx) {
                Some(part) if byte_off < part.len() => {
                    let avail = part.len() - byte_off;
                    if rem >= avail {
                        rem -= avail;
                        part_idx += 1;
                        byte_off = 0;
                    } else {
                        byte_off += rem;
                        rem = 0;
                    }
                }
                Some(_) => {
                    part_idx += 1;
                    byte_off = 0;
                }
                None => {
                    frame_idx += 1;
                    part_idx = 0;
                    byte_off = 0;
                }
            }
        }
    }
}

async fn write_coalesced_frames(
    write_half: &mut TransportWriteHalf,
    batch_frames: &[OutboundFrame],
    batch_bytes: usize,
    coalesce_buf: &mut Vec<u8>,
    stall_timeout: Duration,
) -> Result<(), WriteStallError> {
    match *write_half {
        TransportWriteHalf::Plain(ref mut tcp_w) => {
            // Fast path 1 (`REM-P2`): single contiguous frame -> direct `try_write`
            // with zero `IoSlice` setup, zero coalescing copy, and zero timer registration.
            if let [OutboundFrame::Contiguous(single)] = batch_frames {
                write_plain_slice_with_stall_timeout(tcp_w, single.as_ref(), stall_timeout).await?;
            } else {
                // Fast path 2 (`REM-P2` / `W1R2-P2`): coalesce small batches ONLY
                // when `total_slices > 2` (1-2 slices such as a single Segmented/
                // Routed frame already fit in a single zero-copy `writev(2)` call
                // without allocating/copying `coalesce_buf`), all slices are `< 4 KiB`,
                // and total bytes `<= 64 KiB`.
                let mut total_slices = 0usize;
                let mut all_small = batch_bytes <= WRITER_COALESCE_MAX_BYTES;
                if all_small {
                    for f in batch_frames {
                        match f {
                            OutboundFrame::Contiguous(b) => {
                                if !b.is_empty() {
                                    total_slices += 1;
                                    if b.len() >= PLAIN_COALESCE_SLICE_MAX {
                                        all_small = false;
                                        break;
                                    }
                                }
                            }
                            OutboundFrame::Segmented { header, payload } => {
                                if !header.is_empty() {
                                    total_slices += 1;
                                }
                                if !payload.is_empty() {
                                    total_slices += 1;
                                }
                                if header.len() >= PLAIN_COALESCE_SLICE_MAX
                                    || payload.len() >= PLAIN_COALESCE_SLICE_MAX
                                {
                                    all_small = false;
                                    break;
                                }
                            }
                            OutboundFrame::Routed { header, payload } => {
                                total_slices += 1;
                                if !payload.is_empty() {
                                    total_slices += 1;
                                }
                                if header.len() >= PLAIN_COALESCE_SLICE_MAX
                                    || payload.len() >= PLAIN_COALESCE_SLICE_MAX
                                {
                                    all_small = false;
                                    break;
                                }
                            }
                        }
                    }
                }
                if all_small && total_slices > 2 {
                    coalesce_buf.clear();
                    coalesce_buf.reserve(batch_bytes);
                    for frame in batch_frames {
                        match frame {
                            OutboundFrame::Contiguous(b) => coalesce_buf.extend_from_slice(b),
                            OutboundFrame::Segmented { header, payload } => {
                                coalesce_buf.extend_from_slice(header);
                                coalesce_buf.extend_from_slice(payload);
                            }
                            OutboundFrame::Routed { header, payload } => {
                                coalesce_buf.extend_from_slice(header);
                                coalesce_buf.extend_from_slice(payload);
                            }
                        }
                    }
                    write_plain_slice_with_stall_timeout(tcp_w, coalesce_buf, stall_timeout)
                        .await?;
                    coalesce_buf.clear();
                } else {
                    write_vectored_plain_with_stall_timeout(tcp_w, batch_frames, stall_timeout)
                        .await?;
                }
            }
            #[cfg(feature = "tls")]
            {
                return Ok(());
            }
            #[cfg(not(feature = "tls"))]
            {
                Ok(())
            }
        }
        #[cfg(feature = "tls")]
        TransportWriteHalf::Tls(_) => {}
    }

    #[cfg(feature = "tls")]
    {
        // TLS record coalescing path: coalesce small slices (`< 64 KiB`) into
        // `coalesce_buf` and stream large slices (`>= 64 KiB`, including shared
        // segmented broadcast payloads) directly without per-subscriber deep copies!
        coalesce_buf.clear();
        for frame in batch_frames {
            let (first, second): (&[u8], Option<&[u8]>) = match frame {
                OutboundFrame::Contiguous(b) => (b.as_ref(), None),
                OutboundFrame::Segmented { header, payload } => {
                    (header.as_ref(), Some(payload.as_ref()))
                }
                OutboundFrame::Routed { header, payload } => {
                    (header.as_slice(), Some(payload.as_ref()))
                }
            };
            for s in [Some(first), second].into_iter().flatten() {
                if s.len() >= WRITER_COALESCE_MAX_BYTES {
                    if !coalesce_buf.is_empty() {
                        write_all_with_stall_timeout(write_half, coalesce_buf, stall_timeout)
                            .await?;
                        coalesce_buf.clear();
                    }
                    write_all_with_stall_timeout(write_half, s, stall_timeout).await?;
                } else {
                    if coalesce_buf.len() + s.len() > WRITER_COALESCE_MAX_BYTES {
                        write_all_with_stall_timeout(write_half, coalesce_buf, stall_timeout)
                            .await?;
                        coalesce_buf.clear();
                    }
                    coalesce_buf.extend_from_slice(s);
                }
            }
        }
        if !coalesce_buf.is_empty() {
            write_all_with_stall_timeout(write_half, coalesce_buf, stall_timeout).await?;
            coalesce_buf.clear();
        }
        if write_half.needs_flush() {
            tokio::time::timeout(stall_timeout, write_half.flush())
                .await
                .map_err(|_| WriteStallError::TimedOut)?
                .map_err(WriteStallError::Io)?;
        }
        Ok(())
    }
}

async fn run_writer_loop(handle: Arc<ConnectionHandle>, mut write_half: TransportWriteHalf) {
    struct WriterExitGuard(Arc<ConnectionHandle>);
    impl Drop for WriterExitGuard {
        fn drop(&mut self) {
            self.0.mark_writer_finished();
        }
    }
    let _writer_exit_guard = WriterExitGuard(Arc::clone(&handle));

    let mut pending_confirmations: Vec<oneshot::Sender<Result<(), ()>>> = Vec::new();
    let mut batch_frames: Vec<OutboundFrame> = Vec::with_capacity(WRITER_FLUSH_BATCH);
    let mut coalesce_buf: Vec<u8> = Vec::new();
    let write_timeout = handle.sys.config().connection_timeout;

    // Hoist `close_wake` registration outside the hot loop (zero per-batch Notify lock).
    // `W2R3-B13`: Pair `SeqCst` Dekker fence with `ConnectionHandle::close()` so
    // weak-memory CPUs (ARM64) cannot reorder `enable()` after `handle.is_closed()`.
    let close_notified = handle.close_wake.notified();
    tokio::pin!(close_notified);
    close_notified.as_mut().enable();
    std::sync::atomic::fence(Ordering::SeqCst);

    loop {
        if handle.is_closed() {
            fail_all_confirmations(&handle, &mut pending_confirmations);
            return;
        }

        batch_frames.clear();
        let mut batch_bytes = 0usize;
        let mut batch_biz_frames = 0usize;
        let mut batch_biz_bytes = 0usize;
        let mut batch_ctrl_frames = 0usize;
        let mut batch_ctrl_bytes = 0usize;

        while batch_frames.len() < WRITER_FLUSH_BATCH {
            if let Ok((frame, commit_state, ack)) = handle.confirmed_control_queue.pop() {
                let flen = frame.len();
                batch_ctrl_frames += 1;
                batch_ctrl_bytes = batch_ctrl_bytes.saturating_add(flen);
                // Atomically claim the right to transmit this frame. If the
                // caller (`SpawnServ` ResponsePending) already cancelled or
                // timed out before we claimed it, skip it without putting a
                // stale `ResponseOk` onto the wire!
                if ack.is_closed()
                    || commit_state
                        .compare_exchange(
                            CONFIRMED_PENDING,
                            CONFIRMED_COMMITTED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_err()
                {
                    continue;
                }
                batch_bytes = batch_bytes.saturating_add(flen);
                batch_frames.push(OutboundFrame::Contiguous(frame));
                pending_confirmations.push(ack);
                continue;
            }
            // Never starve `SpawnServ` confirmed-write ACKs behind sustained business traffic!
            if !pending_confirmations.is_empty() {
                break;
            }
            if let Some((frame, is_business)) = handle.pop_next_outbound() {
                let flen = frame.len();
                batch_bytes = batch_bytes.saturating_add(flen);
                if is_business {
                    batch_biz_frames += 1;
                    batch_biz_bytes = batch_biz_bytes.saturating_add(flen);
                } else {
                    batch_ctrl_frames += 1;
                    batch_ctrl_bytes = batch_ctrl_bytes.saturating_add(flen);
                }
                batch_frames.push(frame);
                if batch_bytes >= WRITER_COALESCE_MAX_BYTES {
                    break;
                }
                continue;
            }
            break;
        }

        if batch_biz_frames > 0 {
            handle.release_business_budget(batch_biz_frames, batch_biz_bytes);
        }
        if batch_ctrl_frames > 0 {
            handle.release_control_budget(batch_ctrl_frames, batch_ctrl_bytes);
        }

        if !batch_frames.is_empty() {
            if handle.is_closed() {
                fail_all_confirmations(&handle, &mut pending_confirmations);
                return;
            }

            let hit_batch_limit = batch_frames.len() >= WRITER_FLUSH_BATCH
                || batch_bytes >= WRITER_COALESCE_MAX_BYTES;

            let write_outcome = tokio::select! {
                biased;
                _ = &mut close_notified => None,
                res = write_coalesced_frames(
                    &mut write_half,
                    &batch_frames,
                    batch_bytes,
                    &mut coalesce_buf,
                    write_timeout,
                ) => Some(res),
            };

            match write_outcome {
                Some(Ok(())) => {
                    for tx in pending_confirmations.drain(..) {
                        let _ = tx.send(Ok(()));
                    }
                }
                Some(Err(WriteStallError::Io(err))) => {
                    log::debug!(
                        "connection writer to {} (attempt {}) failed: {err}",
                        handle.peer_node_id,
                        handle.attempt_id
                    );
                    handle.close();
                    fail_all_confirmations(&handle, &mut pending_confirmations);
                    return;
                }
                Some(Err(WriteStallError::TimedOut)) => {
                    log::debug!(
                        "connection writer to {} (attempt {}) stalled for {write_timeout:?}",
                        handle.peer_node_id,
                        handle.attempt_id
                    );
                    handle.close();
                    fail_all_confirmations(&handle, &mut pending_confirmations);
                    return;
                }
                None => {
                    fail_all_confirmations(&handle, &mut pending_confirmations);
                    return;
                }
            }

            batch_frames.clear();
            if coalesce_buf.capacity() > WRITER_COALESCE_MAX_BYTES * 2 {
                coalesce_buf.clear();
                coalesce_buf.shrink_to_fit();
            }
            if handle.has_outbound() && !handle.is_closed() {
                if hit_batch_limit {
                    tokio::task::yield_now().await;
                }
                continue;
            }
        }

        if handle.is_closed() {
            fail_all_confirmations(&handle, &mut pending_confirmations);
            return;
        }
        if handle.is_retired_and_quiescent_for_fin() && !handle.has_outbound() {
            // Half-close write retirement: all previously queued and in-flight
            // enqueuing frames have been flushed onto the wire and any deferred
            // FIN gate (`W2R7-B1`) has been released; send bounded TCP FIN /
            // TLS close_notify while leaving `run_reader_loop` open to drain
            // peer responses until EOF!
            let shutdown_budget = Duration::from_secs(2).min(write_timeout);
            tokio::select! {
                biased;
                _ = &mut close_notified => {}
                _ = tokio::time::timeout(shutdown_budget, write_half.shutdown()) => {}
            }
            return;
        }

        let notified = handle.writer_wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        // Publish `writer_sleeping = true` AFTER enabling `notified` and BEFORE
        // the `SeqCst` Dekker fence + final queue/lifecycle re-check (`REM-P2`).
        handle.writer_sleeping.swap(true, Ordering::AcqRel);
        std::sync::atomic::fence(Ordering::SeqCst);

        if handle.is_closed() {
            handle.writer_sleeping.swap(false, Ordering::AcqRel);
            continue;
        }
        if handle.has_outbound() {
            // A concurrent producer in `BoundedMpmcRing` may still be completing
            // its slot write; yield cooperatively rather than busy-spinning.
            handle.writer_sleeping.swap(false, Ordering::AcqRel);
            tokio::task::yield_now().await;
            continue;
        }
        if handle.is_retired_and_quiescent_for_fin() {
            handle.writer_sleeping.swap(false, Ordering::AcqRel);
            continue;
        }
        // Release large temporary coalescing buffers before parking idle (`W1R2-P2`).
        if coalesce_buf.capacity() > WRITER_IDLE_COALESCE_RETAIN_BYTES {
            coalesce_buf.clear();
            coalesce_buf.shrink_to_fit();
        }
        tokio::select! {
            biased;
            _ = &mut close_notified => {
                handle.writer_sleeping.swap(false, Ordering::AcqRel);
                fail_all_confirmations(&handle, &mut pending_confirmations);
                return;
            }
            _ = notified => {
                handle.writer_sleeping.swap(false, Ordering::AcqRel);
            }
        }
    }
}

type OffloadKey = (NodeId, Option<ActorId>, ActorId);

/// Maximum concurrent offload lanes per connection to bound blocking-pool load.
const MAX_OFFLOAD_LANES: usize = 8;

/// Maximum aggregate buffered payload bytes across offload lanes per connection
/// (32 MiB) so TCP backpressure propagates instead of growing unboundedly.
const MAX_OFFLOAD_PENDING_BYTES: usize = 32 * 1024 * 1024;

struct OrderedLaneState {
    queue: VecDeque<(WireFrame, usize)>,
    running: bool,
}

struct OrderedOffloadLane {
    state: Mutex<OrderedLaneState>,
}

/// Shared per-connection offload accounting & drain notification.
#[derive(Default)]
struct OffloadShared {
    cancelled: AtomicBool,
    active_lanes: AtomicUsize,
    pending_bytes: AtomicUsize,
    drain_notify: Notify,
}

/// Per-connection ordered large-frame decode offloader (`S48`).
///
/// Guarantees:
/// - Strict `(source_actor, dest_actor)` FIFO delivery.
/// - Causal ordering for control/response frames (`ProxyDown`, `ActorUnpublished`,
///   `LinkExited`, `KillActor`, `ResponseOk`, etc.) by draining active offload
///   lanes before dispatching control frames.
/// - Bounded offload memory (`MAX_OFFLOAD_PENDING_BYTES`) and concurrency
///   (`MAX_OFFLOAD_LANES`) so TCP backpressure propagates cleanly.
/// - Drain before `on_closed` within the grace period. On expiry, revoke
///   delivery, discard queued frames and let running decoders unwind normally.
/// - Panic isolation so a panicking decode handler can never strand a lane or
///   hang `drain_all()`.
struct OrderedOffloadRouter {
    lanes: HashMap<OffloadKey, Arc<OrderedOffloadLane>>,
    shared: Arc<OffloadShared>,
}

impl OrderedOffloadRouter {
    #[inline]
    fn offload_meta(handle: &ConnectionHandle, frame: &WireFrame) -> Option<(OffloadKey, usize)> {
        match frame {
            WireFrame::OneWay(f)
                if f.dest_actor != ActorId::REGISTRY_SERV
                    && f.dest_actor != ActorId::SPAWN_SERV =>
            {
                // For multicast deliveries from a remote `BroadcastActor` on
                // `peer_node_id`, key offload FIFO by `broadcaster.actor_id` so
                // `ProxyDown` / `ActorUnpublished` for the broadcaster drains
                // in-flight broadcasts causally (`REM-B5`).
                let eff_src = f
                    .broadcaster
                    .filter(|b| {
                        b.node_id == handle.peer_node_id
                            && b.actor_id != ActorId::INVALID
                            && !b.actor_id.is_reserved_system()
                    })
                    .map(|b| b.actor_id)
                    .or(f.source_actor);
                Some((
                    (handle.peer_node_id, eff_src, f.dest_actor),
                    f.payload.len(),
                ))
            }
            WireFrame::Request(req)
                if req.dest_actor != ActorId::REGISTRY_SERV
                    && req.dest_actor != ActorId::SPAWN_SERV =>
            {
                Some((
                    (handle.peer_node_id, req.source_actor, req.dest_actor),
                    req.payload.len(),
                ))
            }
            WireFrame::Routed(r) if r.final_node == handle.sys.node_id() => {
                let (src_actor, dst_actor, len) = WireFrame::peek_routed_offload_meta(r)?;
                Some(((r.origin_node, src_actor, dst_actor), len))
            }
            _ => None,
        }
    }

    /// Awaits completion of all currently active offload workers on this
    /// connection, exiting immediately if `cancel_offloads()` was invoked
    /// (`REM-B15`, 0 overhead fast path when `active_lanes == 0`).
    async fn drain_all(&mut self) {
        while self.shared.active_lanes.load(Ordering::Acquire) > 0
            && !self.shared.cancelled.load(Ordering::Acquire)
        {
            let notified = self.shared.drain_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            std::sync::atomic::fence(Ordering::SeqCst);
            if self.shared.active_lanes.load(Ordering::Acquire) == 0
                || self.shared.cancelled.load(Ordering::Acquire)
            {
                break;
            }
            notified.await;
        }
        if self.shared.active_lanes.load(Ordering::Acquire) == 0 {
            self.lanes.clear();
        }
    }

    /// Returns `true` if any offload lane matching `pred` is still running or queued.
    #[inline]
    fn any_matching_lane_active(&self, pred: impl Fn(&OffloadKey) -> bool) -> bool {
        self.lanes.iter().any(|(k, lane)| {
            if !pred(k) {
                return false;
            }
            let st = lane.state.lock().unwrap_or_else(|p| p.into_inner());
            st.running || !st.queue.is_empty()
        })
    }

    /// Awaits completion of only the offload lanes matching `pred`, keeping
    /// heartbeat Pings alive and aborting immediately if the connection closes
    /// locally. Unrelated Actor offload lanes never block (`R2-PERF-02`).
    #[allow(clippy::too_many_arguments)]
    async fn drain_matching_lanes_while_open(
        &mut self,
        pred: impl Fn(&OffloadKey) -> bool,
        handle: &ConnectionHandle,
        close_notified: &mut Pin<&mut tokio::sync::futures::Notified<'_>>,
        hb_tick: &mut tokio::time::Interval,
        next_ping_seq: &mut u64,
        start: Instant,
        last_seen_ms: &AtomicU64,
    ) -> bool {
        let mut waited = false;
        while self.any_matching_lane_active(&pred) {
            if handle.is_closed() {
                return true;
            }
            let notified = self.shared.drain_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            std::sync::atomic::fence(Ordering::SeqCst);
            if !self.any_matching_lane_active(&pred) {
                break;
            }
            if handle.is_closed() {
                return true;
            }
            waited = true;
            tokio::select! {
                biased;
                _ = close_notified.as_mut() => return true,
                _ = hb_tick.tick() => {
                    if !handle.is_writes_disabled() {
                        let seq = *next_ping_seq;
                        *next_ping_seq = next_ping_seq.wrapping_add(1);
                        let _ = handle.send_control_frame(&WireFrame::Ping { seq });
                    }
                }
                _ = notified => {}
            }
        }
        if waited {
            last_seen_ms.store(start.elapsed().as_millis() as u64, Ordering::Relaxed);
        }
        false
    }

    /// Only the reader reserves space. Workers can only release it. Count
    /// the complete wire frame plus the queue entry, even for empty messages
    /// and responses that follow an offloaded request on the same FIFO.
    #[inline]
    fn has_capacity(&self, cost: usize, new_lane: bool) -> bool {
        let lanes = self.shared.active_lanes.load(Ordering::Acquire);
        let bytes = self.shared.pending_bytes.load(Ordering::Acquire);
        // Allow a single frame larger than the budget on an idle connection.
        lanes == 0
            || ((!new_lane || lanes < MAX_OFFLOAD_LANES)
                && cost <= MAX_OFFLOAD_PENDING_BYTES.saturating_sub(bytes))
    }

    #[allow(clippy::too_many_arguments)]
    async fn wait_for_capacity(
        &self,
        cost: usize,
        new_lane: bool,
        handle: &ConnectionHandle,
        close_notified: &mut Pin<&mut tokio::sync::futures::Notified<'_>>,
        hb_tick: &mut tokio::time::Interval,
        next_ping_seq: &mut u64,
        start: Instant,
        last_seen_ms: &AtomicU64,
    ) -> bool {
        let mut waited = false;
        loop {
            if self.has_capacity(cost, new_lane) {
                break;
            }
            if handle.is_closed() {
                return true;
            }
            let notified = self.shared.drain_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            std::sync::atomic::fence(Ordering::SeqCst);
            if self.has_capacity(cost, new_lane) {
                break;
            }
            if handle.is_closed() {
                return true;
            }
            waited = true;
            tokio::select! {
                biased;
                _ = close_notified.as_mut() => return true,
                _ = hb_tick.tick() => {
                    if !handle.is_writes_disabled() {
                        let seq = *next_ping_seq;
                        *next_ping_seq = next_ping_seq.wrapping_add(1);
                        let _ = handle.send_control_frame(&WireFrame::Ping { seq });
                    }
                }
                _ = notified => {}
            }
        }
        if waited {
            last_seen_ms.store(start.elapsed().as_millis() as u64, Ordering::Relaxed);
        }
        false
    }

    #[inline]
    fn invoke_inbound_guarded(
        on_inbound: &InboundFrameFn,
        handle: &Arc<ConnectionHandle>,
        frame: WireFrame,
    ) {
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            on_inbound(handle, frame);
        })) {
            let msg = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("unknown panic payload");
            log::error!(
                "inline inbound frame handler panicked for peer {}: {msg}",
                handle.peer_node_id
            );
        }
    }

    /// Dispatches `frame` either inline (fast path) or onto an ordered
    /// `(source_actor, dest_actor)` `spawn_blocking` worker when `threshold` is
    /// exceeded or an active offload lane for that pair is still draining.
    ///
    /// Returns `true` if interrupted by local connection close.
    #[allow(clippy::too_many_arguments)]
    async fn dispatch(
        &mut self,
        handle: &Arc<ConnectionHandle>,
        on_inbound: &InboundFrameFn,
        limit: usize,
        wire_bytes: usize,
        frame: WireFrame,
        close_notified: &mut Pin<&mut tokio::sync::futures::Notified<'_>>,
        hb_tick: &mut tokio::time::Interval,
        next_ping_seq: &mut u64,
        start: Instant,
        last_seen_ms: &AtomicU64,
    ) -> bool {
        let cost = wire_bytes.saturating_add(std::mem::size_of::<(WireFrame, usize)>());
        let (key, start_lane) = if let Some((key, payload_len)) = Self::offload_meta(handle, &frame)
        {
            (key, payload_len >= limit)
        } else {
            // Targeted causal ordering without whole-connection head-of-line
            // blocking (`R2-PERF-02` + `R4-BUG-07` node-scoped direct & routed):
            if self.lanes.is_empty() || self.shared.active_lanes.load(Ordering::Acquire) == 0 {
                Self::invoke_inbound_guarded(on_inbound, handle, frame);
                return false;
            }
            let pair_key: Option<OffloadKey> = match &frame {
                WireFrame::ResponseOk(r) => {
                    Some((handle.peer_node_id, r.source_actor, r.dest_actor))
                }
                WireFrame::ResponseErr(r) => {
                    Some((handle.peer_node_id, r.source_actor, r.dest_actor))
                }
                WireFrame::LinkExited {
                    source_actor,
                    target_actor,
                    ..
                } => Some((handle.peer_node_id, Some(*source_actor), *target_actor)),
                WireFrame::LinkEstablish {
                    local_actor,
                    target_exported,
                    ..
                }
                | WireFrame::LinkRemove {
                    local_actor,
                    target_exported,
                    ..
                } => Some((handle.peer_node_id, Some(*local_actor), *target_exported)),
                WireFrame::Routed(r) if r.final_node == handle.sys.node_id() => {
                    WireFrame::peek_routed_causal_pair(r)
                        .map(|(src, dst)| (r.origin_node, src, dst))
                }
                _ => None,
            };
            if let Some(pk) = pair_key {
                (pk, false)
            } else {
                let actor_drain: Option<Result<(NodeId, ActorId), ActorId>> = match &frame {
                    WireFrame::ProxyDown { source, .. }
                    | WireFrame::ActorUnpublished { source, .. } => {
                        Some(Ok((handle.peer_node_id, *source)))
                    }
                    WireFrame::KillActor {
                        target_exported, ..
                    } => Some(Err(*target_exported)),
                    WireFrame::Routed(r) if r.final_node == handle.sys.node_id() => {
                        WireFrame::peek_routed_causal_actor_drain(r).map(|res| match res {
                            Ok(src) => Ok((r.origin_node, src)),
                            Err(dst) => Err(dst),
                        })
                    }
                    _ => None,
                };
                let closed = match actor_drain {
                    Some(Ok((src_node, src))) => {
                        self.drain_matching_lanes_while_open(
                            |k| k.0 == src_node && k.1 == Some(src),
                            handle,
                            close_notified,
                            hb_tick,
                            next_ping_seq,
                            start,
                            last_seen_ms,
                        )
                        .await
                    }
                    Some(Err(dst)) => {
                        self.drain_matching_lanes_while_open(
                            |k| k.2 == dst,
                            handle,
                            close_notified,
                            hb_tick,
                            next_ping_seq,
                            start,
                            last_seen_ms,
                        )
                        .await
                    }
                    None => false,
                };
                if closed {
                    return true;
                }
                Self::invoke_inbound_guarded(on_inbound, handle, frame);
                return false;
            }
        };

        // Fast skip when no offload lanes exist (0 HashMap hash/lookup on common small frames).
        if !self.lanes.is_empty()
            && let Some(lane) = self.lanes.get(&key).cloned()
        {
            // Check liveness BEFORE waiting on global offload capacity so a stale
            // finished lane never head-of-line blocks small inline frames behind
            // unrelated saturated offload lanes (`W1R3-B6`).
            let still_active = {
                let mut st = lane.state.lock().unwrap_or_else(|p| p.into_inner());
                if !st.running && st.queue.is_empty() {
                    false
                } else if self.has_capacity(cost, false) {
                    self.shared.pending_bytes.fetch_add(cost, Ordering::AcqRel);
                    st.queue.push_back((frame, cost));
                    return false;
                } else {
                    true
                }
            };
            if !still_active {
                self.lanes.remove(&key);
            } else {
                // Backpressure: lane is genuinely active and offload buffers are
                // saturated; pause reading from the TCP socket until budget frees.
                if self
                    .wait_for_capacity(
                        cost,
                        false,
                        handle,
                        close_notified,
                        hb_tick,
                        next_ping_seq,
                        start,
                        last_seen_ms,
                    )
                    .await
                {
                    return true;
                }
                let mut st = lane.state.lock().unwrap_or_else(|p| p.into_inner());
                if st.running || !st.queue.is_empty() {
                    self.shared.pending_bytes.fetch_add(cost, Ordering::AcqRel);
                    st.queue.push_back((frame, cost));
                    return false;
                }
                drop(st);
                self.lanes.remove(&key);
            }
        }

        if !start_lane {
            Self::invoke_inbound_guarded(on_inbound, handle, frame);
            return false;
        }

        // Bound total concurrent offload lanes and pending bytes: wait for an
        // offload slot while keeping heartbeats alive rather than decoding a
        // giant frame synchronously on the Tokio I/O worker (`R2-BUG-20`).
        if self
            .wait_for_capacity(
                cost,
                true,
                handle,
                close_notified,
                hb_tick,
                next_ping_seq,
                start,
                last_seen_ms,
            )
            .await
        {
            return true;
        }

        let mut queue = VecDeque::with_capacity(4);
        queue.push_back((frame, cost));
        let lane = Arc::new(OrderedOffloadLane {
            state: Mutex::new(OrderedLaneState {
                queue,
                running: true,
            }),
        });
        self.lanes.insert(key, Arc::clone(&lane));
        self.shared.active_lanes.fetch_add(1, Ordering::AcqRel);
        self.shared.pending_bytes.fetch_add(cost, Ordering::AcqRel);

        // Lazily prune any finished idle lanes to keep map memory O(active).
        if self.lanes.len() > 16 {
            self.lanes.retain(|k, l| {
                if *k == key {
                    return true;
                }
                let st = l.state.lock().unwrap_or_else(|p| p.into_inner());
                st.running || !st.queue.is_empty()
            });
        }

        let lane_bg = Arc::clone(&lane);
        let shared_bg = Arc::clone(&self.shared);
        let on_inbound_bg = Arc::clone(on_inbound);
        let handle_bg = Arc::clone(handle);
        handle.sys.handle().spawn_blocking(move || {
            struct LaneExitGuard {
                lane: Arc<OrderedOffloadLane>,
                shared: Arc<OffloadShared>,
                clean_exit: bool,
            }
            impl Drop for LaneExitGuard {
                fn drop(&mut self) {
                    if !self.clean_exit {
                        let mut st = self.lane.state.lock().unwrap_or_else(|p| p.into_inner());
                        let dropped_bytes: usize = st.queue.drain(..).map(|(_, len)| len).sum();
                        st.running = false;
                        drop(st);
                        if dropped_bytes > 0 {
                            self.shared
                                .pending_bytes
                                .fetch_sub(dropped_bytes, Ordering::AcqRel);
                        }
                    }
                    self.shared.active_lanes.fetch_sub(1, Ordering::AcqRel);
                    std::sync::atomic::fence(Ordering::SeqCst);
                    self.shared.drain_notify.notify_waiters();
                }
            }

            let mut guard = LaneExitGuard {
                lane: Arc::clone(&lane_bg),
                shared: Arc::clone(&shared_bg),
                clean_exit: false,
            };

            while !shared_bg.cancelled.load(Ordering::Acquire) {
                let (next_frame, frame_bytes) = {
                    let mut st = lane_bg.state.lock().unwrap_or_else(|p| p.into_inner());
                    match st.queue.pop_front() {
                        Some(item) => item,
                        None => {
                            st.running = false;
                            guard.clean_exit = true;
                            return;
                        }
                    }
                };
                if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    on_inbound_bg(&handle_bg, next_frame);
                })) {
                    let msg = payload
                        .downcast_ref::<&str>()
                        .copied()
                        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                        .unwrap_or("unknown panic payload");
                    log::error!(
                        "offloaded inbound frame handler panicked for peer {}: {msg}",
                        handle_bg.peer_node_id
                    );
                }
                shared_bg
                    .pending_bytes
                    .fetch_sub(frame_bytes, Ordering::AcqRel);
                // One reader, one waiting reservation. Any decrement may now
                // make its particular incoming frame fit.
                shared_bg.drain_notify.notify_one();
            }
        });
        false
    }
}

impl Drop for OrderedOffloadRouter {
    fn drop(&mut self) {
        self.shared.cancelled.store(true, Ordering::Release);
        // A decoder may block indefinitely. Reclaim its queued tail now,
        // leaving only the running frame charged to the worker's exit guard.
        for lane in self.lanes.values() {
            let queued = {
                let mut st = lane.state.lock().unwrap_or_else(|p| p.into_inner());
                std::mem::take(&mut st.queue)
            };
            let bytes: usize = queued.into_iter().map(|(_, cost)| cost).sum();
            self.shared.pending_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}

const READER_BUFFERED_BURST: usize = 32;

struct ReaderExitGuard {
    handle: Arc<ConnectionHandle>,
    on_closed: Option<ConnectionClosedFn>,
    close_reason: Option<ActorError>,
    /// Set to `false` ONLY on clean peer half-close EOF (`Ok(None)`) so a
    /// gracefully retired handle (`is_writes_retired() == true`) can finish
    /// flushing its outbound queues + emitting half-close FIN instead of
    /// prematurely aborting `run_writer_loop` (`W2R9-B3`).
    close_handle_on_drop: bool,
}

impl Drop for ReaderExitGuard {
    fn drop(&mut self) {
        self.handle.mark_reader_draining();
        if self.close_handle_on_drop || !self.handle.is_writes_retired() {
            self.handle.close();
        }
        self.handle.mark_reader_drained();
        if let Some(cb) = self.on_closed.take() {
            let reason = self.close_reason.take().unwrap_or_else(|| {
                ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    format!(
                        "reader task for peer {} exited unexpectedly (cancelled or panicked)",
                        self.handle.peer_node_id
                    ),
                )
            });
            cb(self.handle.peer_node_id, self.handle.attempt_id, reason);
        }
    }
}

async fn run_reader_loop(
    handle: Arc<ConnectionHandle>,
    mut read_half: TransportReadHalf,
    mut decoder: FrameDecoder,
    on_inbound: InboundFrameFn,
    on_closed: ConnectionClosedFn,
) {
    // RAII exit guard ensures `handle.close()`, `mark_reader_drained()`, and
    // `on_closed` ALWAYS execute even on panic or task cancellation (`R2-BUG-10`).
    let mut exit_guard = ReaderExitGuard {
        handle: Arc::clone(&handle),
        on_closed: Some(on_closed),
        close_reason: None,
        close_handle_on_drop: true,
    };
    let start = Instant::now();
    let last_seen_ms = AtomicU64::new(0);
    let heartbeat_interval = handle.sys.config().heartbeat_interval;
    let heartbeat_ms = heartbeat_interval.as_millis() as u64;
    let connection_timeout = handle.sys.config().connection_timeout;
    let offload_threshold = handle.sys.config().large_frame_decode_offload_bytes;
    let timeout_ms = connection_timeout.as_millis() as u64;
    let mut offloader = handle
        .offload
        .as_ref()
        .zip(offload_threshold)
        .map(|(shared, limit)| {
            (
                OrderedOffloadRouter {
                    lanes: HashMap::new(),
                    shared: Arc::clone(shared),
                },
                limit,
            )
        });

    let mut hb_tick = tokio::time::interval(heartbeat_interval);
    // SPEC §12.2: skip missed ticks instead of bursting Pings after stalls!
    hb_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // Consume the immediate first tick so first Ping fires after `heartbeat_interval`.
    hb_tick.tick().await;
    let mut next_ping_seq: u64 = 1;

    // Hoist `close_wake` registration outside the reader loop (zero per-frame Notify lock).
    // `W2R3-B13`: Pair `SeqCst` Dekker fence with `ConnectionHandle::close()` so
    // weak-memory CPUs (ARM64) cannot reorder `enable()` after `handle.is_closed()`.
    let close_notified = handle.close_wake.notified();
    tokio::pin!(close_notified);
    close_notified.as_mut().enable();
    std::sync::atomic::fence(Ordering::SeqCst);

    let (close_reason, close_writes_before_drain, revoke_offloads_immediately): (
        ActorError,
        bool,
        bool,
    ) = loop {
        if handle.is_closed() {
            break (
                ActorError::with_message(
                    ErrorCode::RemoteLinkUnreachable,
                    "connection closed locally",
                ),
                false,
                false,
            );
        }

        tokio::select! {
            biased;
            _ = &mut close_notified => {
                break (
                    ActorError::with_message(
                        ErrorCode::RemoteLinkUnreachable,
                        "connection closed locally",
                    ),
                    false,
                    false,
                );
            }
            // Poll heartbeat timer ahead of continuous inbound streams so outbound
            // Ping ticks are never starved under unidirectional flood load.
            _ = hb_tick.tick() => {
                let now_ms = start.elapsed().as_millis() as u64;
                let idle_ms = now_ms.saturating_sub(last_seen_ms.load(Ordering::Relaxed));
                if idle_ms >= timeout_ms {
                    log::warn!(
                        "connection to {} timed out after {}ms idle (limit {}ms)",
                        handle.peer_node_id,
                        idle_ms,
                        timeout_ms
                    );
                    break (
                        ActorError::with_message(
                            ErrorCode::ConnectionTimeout,
                            format!(
                                "no valid frame received from {} for {connection_timeout:?}",
                                handle.peer_node_id
                            ),
                        ),
                        true,
                        false,
                    );
                }
                if idle_ms >= heartbeat_ms {
                    decoder.shrink_if_idle();
                }
                if !handle.is_writes_disabled() {
                    let seq = next_ping_seq;
                    next_ping_seq = next_ping_seq.wrapping_add(1);
                    let _ = handle.send_control_frame(&WireFrame::Ping { seq });
                }
            }
            read_res = decoder.read_next_frame_with_progress(&mut read_half, || {
                last_seen_ms.store(start.elapsed().as_millis() as u64, Ordering::Relaxed);
            }) => {
                match read_res {
                    Ok(Some(first_raw)) => {
                        // SPEC §12.2: ANY valid inbound frame refreshes `last_seen`!
                        last_seen_ms.store(start.elapsed().as_millis() as u64, Ordering::Relaxed);
                        if !handle.peer_confirmed_active.load(Ordering::Relaxed) {
                            handle.mark_peer_confirmed_active();
                        }

                        let mut current_raw = Some(first_raw);
                        let mut burst_count = 0usize;
                        let mut loop_break: Option<(ActorError, bool, bool)> = None;

                        while let Some(raw) = current_raw.take() {
                            let raw_kind = raw.header.kind;
                            let raw_priority = raw.header.priority();
                            let rx_bytes = raw.body.len() + FRAME_HEADER_LEN;
                            let mut dec_ctx = DecodeCtx::new(&handle.sys);
                            match WireFrame::decode_raw(raw, &mut dec_ctx) {
                                Ok(WireFrame::Ping { seq }) => {
                                    crate::telemetry::record_remote_frame("rx", "control", rx_bytes);
                                    let _ = handle.send_control_frame(&WireFrame::Pong { seq });
                                }
                                Ok(WireFrame::Pong { seq }) => {
                                    crate::telemetry::record_remote_frame("rx", "control", rx_bytes);
                                    #[cfg(test)]
                                    if let Some((sent_at, tx)) = handle
                                        .ping_probes
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .remove(&seq)
                                    {
                                        let _ = tx.send(sent_at.elapsed());
                                    }
                                    #[cfg(not(test))]
                                    let _ = seq;
                                }
                                Ok(frame) => {
                                    let rx_lane = match &frame {
                                        WireFrame::Routed(r) => {
                                            if r.inner_kind.is_control_or_response() {
                                                "control"
                                            } else if r.priority() == Priority::High {
                                                "high"
                                            } else {
                                                "normal"
                                            }
                                        }
                                        _ => {
                                            if raw_kind.is_control_or_response() {
                                                "control"
                                            } else if raw_priority == Priority::High {
                                                "high"
                                            } else {
                                                "normal"
                                            }
                                        }
                                    };
                                    crate::telemetry::record_remote_frame("rx", rx_lane, rx_bytes);
                                    let closed = if let Some((router, limit)) = &mut offloader {
                                        router.dispatch(
                                            &handle,
                                            &on_inbound,
                                            *limit,
                                            rx_bytes,
                                            frame,
                                            &mut close_notified,
                                            &mut hb_tick,
                                            &mut next_ping_seq,
                                            start,
                                            &last_seen_ms,
                                        )
                                        .await
                                    } else {
                                        OrderedOffloadRouter::invoke_inbound_guarded(&on_inbound, &handle, frame);
                                        false
                                    };
                                    if closed {
                                        loop_break = Some((
                                            ActorError::with_message(
                                                ErrorCode::RemoteLinkUnreachable,
                                                "connection closed locally",
                                            ),
                                            false,
                                            false,
                                        ));
                                        break;
                                    }
                                }
                                Err(err) => {
                                    log::warn!(
                                        "malformed inbound wire frame from {}: {err}",
                                        handle.peer_node_id
                                    );
                                    loop_break = Some((err, true, true));
                                    break;
                                }
                            }

                            burst_count += 1;
                            if burst_count >= READER_BUFFERED_BURST || handle.is_closed() {
                                break;
                            }
                            match decoder.try_decode_next() {
                                Ok(Some(next_raw)) => current_raw = Some(next_raw),
                                Ok(None) => break,
                                Err(err) => {
                                    loop_break = Some((err, true, true));
                                    break;
                                }
                            }
                        }

                        if let Some(exit) = loop_break {
                            break exit;
                        }
                    }
                    Ok(None) => {
                        exit_guard.close_handle_on_drop = false;
                        break (
                            ActorError::with_message(
                                ErrorCode::RemoteLinkUnreachable,
                                format!("peer {} closed connection (EOF)", handle.peer_node_id),
                            ),
                            false,
                            false,
                        );
                    }
                    Err(err) => {
                        let is_proto_err = !matches!(err.code, ErrorCode::RemoteLinkUnreachable);
                        break (err, true, is_proto_err);
                    }
                }
            }
        }
    };

    // Mark draining BEFORE awaiting `offloader.drain_all()` so fast same-NodeId
    // restarts observe the dying incarnation instead of returning `NodeIdCollision`
    // (`R2-BUG-02`). For fatal read errors, idle timeouts, and protocol violations,
    // close outbound writes immediately before draining (and immediately revoke
    // offloads on protocol violations so untrusted peers cannot stall teardown, `REM-B15`).
    handle.mark_reader_draining();
    if close_writes_before_drain {
        handle.close();
    }
    if revoke_offloads_immediately {
        handle.cancel_offloads();
    }
    let drain_grace = handle
        .sys
        .config()
        .connection_timeout
        .min(Duration::from_secs(5))
        .max(Duration::from_millis(250));
    if let Some((router, _)) = &mut offloader {
        let _ = tokio::time::timeout(drain_grace, router.drain_all()).await;
    }
    // Revoke outstanding deliveries before ReaderExitGuard publishes closure.
    drop(offloader);
    exit_guard.close_reason = Some(close_reason);
    drop(exit_guard);
}

#[cfg(test)]
mod offload_tests {
    use super::*;

    #[test]
    fn reserve_includes_the_incoming_frame_and_allows_one_oversized_frame() {
        let router = OrderedOffloadRouter {
            lanes: HashMap::new(),
            shared: Arc::new(OffloadShared::default()),
        };
        assert!(router.has_capacity(MAX_OFFLOAD_PENDING_BYTES + 1, true));
        router.shared.active_lanes.store(1, Ordering::Relaxed);
        router
            .shared
            .pending_bytes
            .store(MAX_OFFLOAD_PENDING_BYTES - 100, Ordering::Relaxed);
        assert!(router.has_capacity(100, true));
        assert!(!router.has_capacity(101, true));
        assert!(!router.has_capacity(101, false));
        router
            .shared
            .active_lanes
            .store(MAX_OFFLOAD_LANES, Ordering::Relaxed);
        assert!(!router.has_capacity(1, true));
        assert!(router.has_capacity(1, false));
    }

    #[cfg(feature = "macros")]
    #[tokio::test]
    async fn drain_timeout_discards_queued_and_late_decoded_frames() {
        use crate::config::{ActorSystemConfig, ListenConfig};
        use crate::remote::frame::ResponseOkFrame;
        use crate::request::{MessageId, anon_mail};
        use raf_macros::Protocol;
        use serde::{Deserialize, Deserializer, Serialize};
        use std::sync::mpsc;

        static ENTERED: AtomicUsize = AtomicUsize::new(0);
        static GATE: OnceLock<Mutex<mpsc::Receiver<()>>> = OnceLock::new();
        #[derive(Debug, Clone, Serialize)]
        struct Delayed(u8);
        impl<'de> Deserialize<'de> for Delayed {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let value = u8::deserialize(d)?;
                ENTERED.fetch_add(1, Ordering::Release);
                // Dropping the sender on any test failure also unblocks both workers.
                let _ = GATE
                    .get()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10));
                Ok(Self(value))
            }
        }
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct Ask(Delayed);
        #[derive(Debug, Clone, Serialize, Deserialize, Protocol)]
        #[protocol(name = "test.drain_timeout", remote)]
        enum Slow {
            Tell(Delayed),
            #[request(reply = u32)]
            Ask(Ask),
        }

        let (release, gate) = mpsc::channel();
        GATE.set(Mutex::new(gate)).unwrap();
        let timeout = Duration::from_secs(3);
        let server = ActorSystem::new(ActorSystemConfig {
            large_frame_decode_offload_bytes: Some(1),
            heartbeat_interval: Duration::from_millis(100),
            connection_timeout: Duration::from_millis(500),
            ..Default::default()
        })
        .unwrap();
        let client = ActorSystem::new(Default::default()).unwrap();
        let ep = server
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let (actor, mut companion) = server.spawn_companion::<Slow>(Some(8)).unwrap();
        server.publish(actor, ep).await.unwrap();
        let proxy = client.remote_actor::<Slow>(ep.addr).await.unwrap();
        let inbound = server
            .remote_manager()
            .get_connection(client.node_id())
            .unwrap();
        let outbound = client
            .remote_manager()
            .get_connection(server.node_id())
            .unwrap();
        let shared = inbound.offload.as_ref().unwrap();
        let ac = client.async_client();
        anon_mail(Delayed(1)).send(&proxy).unwrap();
        let request = ac.mail(Ask(Delayed(2))).request(&proxy, timeout);
        tokio::time::timeout(timeout, async {
            while ENTERED.load(Ordering::Acquire) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // A response queued on the same (source, target) lane counts against
        // the budget even though the response itself would never start a lane.
        let running_bytes = shared.pending_bytes.load(Ordering::Acquire);
        outbound
            .send_control_frame(&WireFrame::ResponseOk(ResponseOkFrame {
                source_actor: Some(ac.addr().actor_id),
                dest_actor: proxy.addr().actor_id,
                message_id: MessageId::from_raw(1),
                priority: Priority::Normal,
                payload: Bytes::from(vec![0; 4096]),
            }))
            .unwrap();
        outbound.measure_ping_rtt(timeout).await.unwrap();
        assert!(shared.pending_bytes.load(Ordering::Acquire) >= running_bytes + 4096);
        inbound.close();
        inbound.wait_reader_drained(timeout).await;
        assert!(inbound.reader_drained.load(Ordering::Acquire));
        assert_eq!(shared.active_lanes.load(Ordering::Acquire), 2);
        assert_eq!(shared.pending_bytes.load(Ordering::Acquire), running_bytes);
        drop(release);
        tokio::time::timeout(timeout, async {
            while shared.active_lanes.load(Ordering::Acquire) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(shared.pending_bytes.load(Ordering::Acquire), 0);
        assert!(
            companion.try_next().is_none(),
            "retired connection delivered a late frame"
        );
        drop(request);
        drop(companion);
        client.shutdown().await.unwrap();
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rem_b4_confirmed_control_committed_timeout_closes_connection() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        use crate::config::ActorSystemConfig;
        use crate::remote::transport::{bind_tcp_listener, configure_tcp_stream, connect_tcp};

        let sys = ActorSystem::new(ActorSystemConfig {
            heartbeat_interval: Duration::from_secs(2),
            connection_timeout: Duration::from_secs(10),
            ..Default::default()
        })
        .unwrap();

        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let peer_accept = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let _ = socket2::SockRef::from(&sock).set_recv_buffer_size(16 * 1024);
            // Intentionally NEVER read from `sock` so TCP send/recv buffers fill
            // and the confirmed write stalls AFTER `CONFIRMED_COMMITTED`!
            sock
        });

        let cli_tcp = connect_tcp(addr, Duration::from_secs(2)).await.unwrap();
        configure_tcp_stream(&cli_tcp).unwrap();
        let _ = socket2::SockRef::from(&cli_tcp).set_send_buffer_size(16 * 1024);
        let _peer_sock = peer_accept.await.unwrap();

        let handle = ConnectionHandle::spawn(
            sys.clone(),
            NodeId::new(202),
            InstanceNonce::new(2020),
            1,
            true,
            TransportStream::Plain(cli_tcp),
            FrameDecoder::new(sys.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        // Send a 4 MiB confirmed frame while the peer never reads: the writer
        // pops it immediately (`CONFIRMED_PENDING -> CONFIRMED_COMMITTED`) and
        // stalls inside `WouldBlock` on the small kernel socket buffers. When
        // the caller's deadline expires, `REM-B4` MUST close `handle` so the
        // stalled `ResponseOk` can never finish flushing later onto a live socket.
        let (_cancel_tx, mut cancel_rx) = watch::channel(None);
        let big_confirmed = WireFrame::ResponseOk(crate::remote::frame::ResponseOkFrame {
            source_actor: None,
            dest_actor: ActorId::new(16),
            message_id: crate::request::MessageId::from_raw(99),
            priority: Priority::Normal,
            payload: Bytes::from(vec![0xABu8; 4 * 1024 * 1024]),
        });
        let res = handle
            .send_control_frame_confirmed_until(
                &big_confirmed,
                Duration::from_millis(80),
                &mut cancel_rx,
            )
            .await;
        assert!(res.is_err(), "stalled confirmed control frame must fail");
        assert!(
            handle.is_closed(),
            "REM-B4: committed confirmed-control timeout must close connection"
        );

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rem_b5_and_rem_b15_offload_broadcaster_key_cancel_wakes_drain_and_atomic_relay_cap() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        use crate::config::ActorSystemConfig;
        use crate::id::{
            ActorAddr, CodecId, ExportGeneration, ProtocolId, ProtocolVersion, VariantId,
        };
        use crate::remote::frame::OneWayFrame;
        use crate::remote::transport::{bind_tcp_listener, configure_tcp_stream, connect_tcp};

        let sys = ActorSystem::new(ActorSystemConfig {
            large_frame_decode_offload_bytes: Some(64),
            max_write_queue_frames: 64,
            ..Default::default()
        })
        .unwrap();

        let listener =
            bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let cli_tcp = connect_tcp(addr, Duration::from_secs(2)).await.unwrap();
        configure_tcp_stream(&cli_tcp).unwrap();
        let mut peer_sock = accept_task.await.unwrap();

        let peer_node = NodeId::new(303);
        let handle = ConnectionHandle::spawn(
            sys.clone(),
            peer_node,
            InstanceNonce::new(3030),
            1,
            true,
            TransportStream::Plain(cli_tcp),
            FrameDecoder::new(sys.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        // 1. `REM-B5`: `OrderedOffloadRouter::offload_meta` keys peer BroadcastActor
        //    multicast frames by `broadcaster.actor_id` instead of `source_actor`.
        let bc_actor = ActorId::new(901);
        let orig_sender = ActorId::new(902);
        let dst_actor = ActorId::new(903);
        let mc_peer_frame = WireFrame::OneWay(OneWayFrame {
            source_actor: Some(orig_sender),
            source_node: Some(NodeId::new(404)),
            dest_actor: dst_actor,
            export_gen: ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: Priority::Normal,
            broadcaster: Some(ActorAddr::new(peer_node, bc_actor)),
            payload: Bytes::from(vec![0u8; 128]),
        });
        assert_eq!(
            OrderedOffloadRouter::offload_meta(&handle, &mc_peer_frame),
            Some(((peer_node, Some(bc_actor), dst_actor), 128))
        );
        // Foreign broadcaster falls back to `source_actor`.
        let mc_foreign_frame = WireFrame::OneWay(OneWayFrame {
            source_actor: Some(orig_sender),
            source_node: Some(NodeId::new(404)),
            dest_actor: dst_actor,
            export_gen: ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: Priority::Normal,
            broadcaster: Some(ActorAddr::new(NodeId::new(404), bc_actor)),
            payload: Bytes::from(vec![0u8; 128]),
        });
        assert_eq!(
            OrderedOffloadRouter::offload_meta(&handle, &mc_foreign_frame),
            Some(((peer_node, Some(orig_sender), dst_actor), 128))
        );
        // `W1R2-B5`: `broadcaster.actor_id == ActorId::INVALID` falls back to `source_actor`.
        let mc_invalid_bc_frame = WireFrame::OneWay(OneWayFrame {
            source_actor: Some(orig_sender),
            source_node: Some(NodeId::new(404)),
            dest_actor: dst_actor,
            export_gen: ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: Priority::Normal,
            broadcaster: Some(ActorAddr::new(peer_node, ActorId::INVALID)),
            payload: Bytes::from(vec![0u8; 128]),
        });
        assert_eq!(
            OrderedOffloadRouter::offload_meta(&handle, &mc_invalid_bc_frame),
            Some(((peer_node, Some(orig_sender), dst_actor), 128))
        );

        // 2. `REM-B15` + `W1R2-B1`: `cancel_offloads()` immediately wakes
        //    `drain_all()` while preserving `self.lanes` so `Drop` immediately
        //    reclaims all queued tail frames and `pending_bytes`!
        let shared = Arc::clone(handle.offload.as_ref().unwrap());
        shared.active_lanes.store(1, Ordering::Release);
        shared.pending_bytes.store(4096, Ordering::Release);
        let mut queued = VecDeque::new();
        queued.push_back((WireFrame::Ping { seq: 1 }, 3072));
        let lane = Arc::new(OrderedOffloadLane {
            state: Mutex::new(OrderedLaneState {
                queue: queued,
                running: true,
            }),
        });
        let mut lanes = HashMap::new();
        lanes.insert((peer_node, Some(orig_sender), dst_actor), Arc::clone(&lane));
        let mut router = OrderedOffloadRouter {
            lanes,
            shared: Arc::clone(&shared),
        };
        let cancel_handle = Arc::clone(&handle);
        let cancel_task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            cancel_handle.cancel_offloads();
        });
        tokio::time::timeout(Duration::from_millis(500), router.drain_all())
            .await
            .expect("REM-B15: cancel_offloads() must wake drain_all() immediately");
        cancel_task.await.unwrap();
        assert!(
            !router.lanes.is_empty(),
            "W1R2-B1: early cancelled drain_all() must preserve lanes for Drop tail reclamation"
        );
        drop(router);
        assert_eq!(
            shared.pending_bytes.load(Ordering::Acquire),
            1024,
            "W1R2-B1: OrderedOffloadRouter::drop must immediately reclaim queued tail bytes (3072) leaving only running frame (1024)"
        );
        assert!(lane.state.lock().unwrap().queue.is_empty());
        shared.active_lanes.store(0, Ordering::Release);
        shared.pending_bytes.store(0, Ordering::Release);

        // 2b. `W1R2-B4` & `W1R2-P2`: sticky stall deadline expires deterministically
        //     and `write_vectored_plain_with_stall_timeout` stays compact (< 512 B,
        //     zero 2 KiB `[&[u8]; 128]` / `IoSlice` Future bloat).
        let mut dl_slot = None;
        let first_dl = check_or_init_stall_deadline(&mut dl_slot, Duration::from_millis(20))
            .expect("first deadline init succeeds")
            .expect("finite deadline");
        let second_dl = check_or_init_stall_deadline(&mut dl_slot, Duration::from_millis(20))
            .expect("second call reuses same deadline")
            .expect("finite deadline");
        assert_eq!(
            first_dl, second_dl,
            "W1R2-B4: repeated WouldBlock must reuse sticky deadline without resetting"
        );
        let mut expired_slot = Some(tokio::time::Instant::now() - Duration::from_millis(1));
        assert!(matches!(
            check_or_init_stall_deadline(&mut expired_slot, Duration::from_secs(5)),
            Err(WriteStallError::TimedOut)
        ));
        {
            let l_sz =
                bind_tcp_listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
            let a_sz = l_sz.local_addr().unwrap();
            let acc = tokio::spawn(async move { l_sz.accept().await.unwrap().0 });
            let s_sz = connect_tcp(a_sz, Duration::from_secs(2)).await.unwrap();
            let _peer_sz = acc.await.unwrap();
            let (_, mut wh) = s_sz.into_split();
            let empty_batch: [OutboundFrame; 0] = [];
            let fut = write_vectored_plain_with_stall_timeout(
                &mut wh,
                &empty_batch,
                Duration::from_secs(1),
            );
            assert!(
                std::mem::size_of_val(&fut) < 512,
                "W1R2-P2: vectored writer future must stay compact (< 512 B), got {} B",
                std::mem::size_of_val(&fut)
            );
            let _ = fut.await;
        }

        // 3. `REM-B15` (part 2): `try_reserve_control_budget_capped` enforces the
        //    50% relay cap atomically under concurrent contention.
        let cap_frames = (handle.max_control_frames / 2).max(1);
        let cap_bytes = (handle.max_control_bytes / 2).max(1);
        // Set queued frames to `cap_frames - 4` and race 16 threads reserving 1 each.
        handle
            .control_queued_frames
            .store(cap_frames - 4, Ordering::Release);
        let winners = Arc::new(AtomicUsize::new(0));
        std::thread::scope(|s| {
            for _ in 0..16 {
                let h = Arc::clone(&handle);
                let w = Arc::clone(&winners);
                s.spawn(move || {
                    if h.try_reserve_control_budget_capped(16, cap_frames, cap_bytes) {
                        w.fetch_add(1, Ordering::AcqRel);
                    }
                });
            }
        });
        assert_eq!(
            winners.load(Ordering::Acquire),
            4,
            "REM-B15: atomic 50% relay cap must allow exact remaining slots only"
        );
        handle.control_queued_frames.store(0, Ordering::Release);
        handle.control_queued_bytes.store(0, Ordering::Release);

        // 4. `REM-B15` (part 3): fatal protocol violation closes outbound writes
        //    immediately even if an offload lane is currently active!
        shared.cancelled.store(false, Ordering::Release);
        shared.active_lanes.store(1, Ordering::Release);
        // Send invalid magic header from peer to trigger protocol violation in reader.
        peer_sock.write_all(&[0x00u8; 8]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !handle.is_closed() || !handle.offloads_cancelled() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("REM-B15: protocol violation must immediately close handle and cancel offloads");
        shared.active_lanes.store(0, Ordering::Release);

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn w1r3_b1_and_b6_confirmed_control_failed_try_recv_no_panic_and_idle_lane_no_hol_stall()
    {
        use crate::config::ActorSystemConfig;
        use crate::id::{CodecId, ExportGeneration, ProtocolId, ProtocolVersion, VariantId};
        use crate::remote::frame::OneWayFrame;

        let sys = ActorSystem::new(ActorSystemConfig {
            large_frame_decode_offload_bytes: Some(64 * 1024),
            ..Default::default()
        })
        .unwrap();

        async fn make_live_handle(
            sys: &ActorSystem,
        ) -> (Arc<ConnectionHandle>, tokio::net::TcpStream) {
            let listener = crate::remote::transport::bind_tcp_listener(std::net::SocketAddr::new(
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                0,
            ))
            .unwrap();
            let addr = listener.local_addr().unwrap();
            let accept_task = tokio::spawn(async move { listener.accept().await.unwrap().0 });
            let client_sock = crate::remote::transport::connect_tcp(addr, Duration::from_secs(2))
                .await
                .unwrap();
            let peer_sock = accept_task.await.unwrap();
            let h = ConnectionHandle::spawn(
                sys.clone(),
                NodeId::new(9801),
                InstanceNonce::new(1),
                1,
                true,
                TransportStream::Plain(client_sock),
                FrameDecoder::new(64 * 1024),
                Arc::new(|_, _| {}),
                Arc::new(|_, _, _| {}),
            );
            (h, peer_sock)
        }

        // 1. `W1R3-B1`: expired deadline when writer already sent `Err(())` MUST
        //    return `Err(abort_err)` without double-polling `rx` (no panic).
        let (h1, _peer1) = make_live_handle(&sys).await;
        let (tx1, mut rx1) = tokio::sync::oneshot::channel::<Result<(), ()>>();
        tx1.send(Err(())).unwrap();
        let err1 = h1
            .await_committed_confirmation(
                &mut rx1,
                Some(tokio::time::Instant::now()),
                ActorError::new(ErrorCode::RequestTimeout),
            )
            .await
            .unwrap_err();
        assert_eq!(err1.code, ErrorCode::RequestTimeout);
        assert!(h1.is_closed());

        // 2. `W1R3-B1`: expired deadline when writer dropped `tx` (`Closed`) MUST
        //    return `Err(abort_err)` without panicking.
        let (h2, _peer2) = make_live_handle(&sys).await;
        let (tx2, mut rx2) = tokio::sync::oneshot::channel::<Result<(), ()>>();
        drop(tx2);
        let err2 = h2
            .await_committed_confirmation(
                &mut rx2,
                Some(tokio::time::Instant::now()),
                ActorError::new(ErrorCode::RequestTimeout),
            )
            .await
            .unwrap_err();
        assert_eq!(err2.code, ErrorCode::RequestTimeout);
        assert!(h2.is_closed());

        // 3. `W1R3-B1` / `W1R2-B2`: expired deadline when writer ALREADY flushed
        //    `Ok(())` returns `Ok(())` WITHOUT closing the live connection!
        let (h3, _peer3) = make_live_handle(&sys).await;
        let (tx3, mut rx3) = tokio::sync::oneshot::channel::<Result<(), ()>>();
        tx3.send(Ok(())).unwrap();
        h3.await_committed_confirmation(
            &mut rx3,
            Some(tokio::time::Instant::now()),
            ActorError::new(ErrorCode::RequestTimeout),
        )
        .await
        .expect("already-flushed confirmation must return Ok");
        assert!(
            !h3.is_closed(),
            "already-flushed confirmation must not close a live connection"
        );

        // 4. `W1R3-B1` / `W1R2-B2`: expired deadline with still-pending (`Empty`)
        //    `rx` closes the transport and awaits `rx`, returning `Ok(())` if the
        //    in-flight write completes right as close happens.
        let (h4, _peer4) = make_live_handle(&sys).await;
        let (tx4, mut rx4) = tokio::sync::oneshot::channel::<Result<(), ()>>();
        let h4_watch = Arc::clone(&h4);
        let finisher = tokio::spawn(async move {
            while !h4_watch.is_closed() {
                tokio::task::yield_now().await;
            }
            let _ = tx4.send(Ok(()));
        });
        h4.await_committed_confirmation(
            &mut rx4,
            Some(tokio::time::Instant::now()),
            ActorError::new(ErrorCode::RequestTimeout),
        )
        .await
        .expect("late-completing committed write must still return Ok");
        finisher.await.unwrap();
        assert!(h4.is_closed());

        // 5. `W1R3-B6`: stale finished offload lane in `OrderedOffloadRouter::lanes`
        //    MUST NOT head-of-line block a small inline frame behind unrelated
        //    saturated offload lanes (`pending_bytes == MAX_OFFLOAD_PENDING_BYTES`).
        let shared = Arc::clone(h3.offload.as_ref().unwrap());
        let idle_key = (NodeId::new(9801), Some(ActorId::new(10)), ActorId::new(20));
        let mut lanes = HashMap::new();
        lanes.insert(
            idle_key,
            Arc::new(OrderedOffloadLane {
                state: Mutex::new(OrderedLaneState {
                    queue: VecDeque::new(),
                    running: false,
                }),
            }),
        );
        let mut offloader = OrderedOffloadRouter {
            lanes,
            shared: Arc::clone(&shared),
        };
        // Saturate global offload budget with an unrelated lane.
        shared.active_lanes.store(1, Ordering::Release);
        shared
            .pending_bytes
            .store(MAX_OFFLOAD_PENDING_BYTES, Ordering::Release);

        let delivered = Arc::new(AtomicUsize::new(0));
        let delivered_cb = Arc::clone(&delivered);
        let on_inbound: InboundFrameFn = Arc::new(move |_h, _frame| {
            delivered_cb.fetch_add(1, Ordering::AcqRel);
        });
        let small_frame = WireFrame::OneWay(OneWayFrame {
            source_actor: Some(ActorId::new(10)),
            source_node: None,
            dest_actor: ActorId::new(20),
            export_gen: ExportGeneration::INITIAL,
            protocol_id: ProtocolId::new(1),
            protocol_version: ProtocolVersion::V1,
            codec_id: CodecId::RAF_BINARY,
            variant_id: VariantId::new(1),
            priority: Priority::Normal,
            broadcaster: None,
            payload: Bytes::from_static(b"tiny-inline"),
        });
        let close_notified = h3.close_wake.notified();
        tokio::pin!(close_notified);
        let mut hb_tick = tokio::time::interval(Duration::from_secs(60));
        let mut next_ping_seq = 1u64;
        let start = Instant::now();
        let last_seen_ms = AtomicU64::new(0);

        let closed = tokio::time::timeout(
            Duration::from_millis(250),
            offloader.dispatch(
                &h3,
                &on_inbound,
                64 * 1024,
                64,
                small_frame,
                &mut close_notified,
                &mut hb_tick,
                &mut next_ping_seq,
                start,
                &last_seen_ms,
            ),
        )
        .await
        .expect("W1R3-B6: stale idle lane must not stall small inline frame behind saturated offload budget");
        assert!(!closed);
        assert_eq!(delivered.load(Ordering::Acquire), 1);
        assert!(
            !offloader.lanes.contains_key(&idle_key),
            "W1R3-B6: stale idle lane must be pruned immediately"
        );
        // Clean up simulated unrelated lane counters before teardown.
        shared.active_lanes.store(0, Ordering::Release);
        shared.pending_bytes.store(0, Ordering::Release);
        h3.close();
        sys.shutdown().await.unwrap();
    }

    /// `W2R9-B3`: When a peer half-closes first (sending TCP FIN -> reader sees
    /// clean `Ok(None)`) on a gracefully retired connection (`is_writes_retired()`),
    /// neither `ReaderExitGuard::drop` nor `drain_reader_until_close` may abort
    /// `run_writer_loop` before all already-queued frames (including `SpawnServ`
    /// confirmed control writes) are flushed and half-close FIN is sent.
    /// Conversely, clean peer EOF on a NON-retired connection must still close
    /// immediately.
    #[tokio::test]
    async fn w2r9_b3_retired_half_close_peer_eof_first_flushes_queued_and_confirmed_frames() {
        use crate::config::ActorSystemConfig;
        use crate::id::{CodecId, ExportGeneration, ProtocolId, ProtocolVersion, VariantId};
        use crate::remote::frame::OneWayFrame;
        use tokio::io::AsyncWriteExt;

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // ── Part 1: Retired connection receives peer FIN FIRST while outbound
        //    frames (confirmed control + 16×64 KiB business frames) are still queued.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cli_sock = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = cli_sock.set_send_buffer_size(8192);
        let (cli_res, srv_res) = tokio::join!(cli_sock.connect(addr), listener.accept());
        let cli = cli_res.unwrap();
        let (srv, _) = srv_res.unwrap();
        let (mut srv_read, mut srv_write) = srv.into_split();

        let h = ConnectionHandle::spawn(
            sys.clone(),
            NodeId::new(9101),
            InstanceNonce::new(91010),
            1,
            true,
            TransportStream::Plain(cli),
            FrameDecoder::new(sys.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );

        // Queue 16 × 64 KiB business frames (filling the small kernel TCP send
        // buffer so multiple frames remain queued inside `h`) + 1 confirmed control frame.
        let payload = Bytes::from(vec![0xABu8; 64 * 1024]);
        let mut enc_ctx = crate::codec::EncodeCtx::new(&sys);
        let mut encoded_biz = Vec::with_capacity(16);
        for i in 0u64..16 {
            let f = WireFrame::OneWay(OneWayFrame {
                source_actor: Some(ActorId::new(10)),
                source_node: None,
                dest_actor: ActorId::new(100 + i),
                export_gen: ExportGeneration::INITIAL,
                protocol_id: ProtocolId::new(1),
                protocol_version: ProtocolVersion::V1,
                codec_id: CodecId::RAF_BINARY,
                variant_id: VariantId::new(1),
                priority: Priority::Normal,
                broadcaster: None,
                payload: payload.clone(),
            });
            let mut buf = bytes::BytesMut::new();
            f.encode_into(&mut buf, &mut enc_ctx).unwrap();
            encoded_biz.push(buf.freeze());
        }
        for raw in encoded_biz {
            h.try_send_business_bytes(raw, Priority::Normal).unwrap();
        }
        let (_cancel_tx, mut cancel_rx) = watch::channel(None);
        let confirm_handle = Arc::clone(&h);
        let mut confirm_fut = Box::pin(async move {
            confirm_handle
                .send_control_frame_confirmed_until(
                    &WireFrame::Ping { seq: 0xC0FF_EE01 },
                    Duration::from_secs(3),
                    &mut cancel_rx,
                )
                .await
        });
        // `W2R10-TEST`: Poll once synchronously so the confirmed `Ping` is
        // deterministically enqueued BEFORE `retire_writes_deferred_fin()`,
        // eliminating any timing dependency on a slow CI scheduler.
        let mut noop_cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            matches!(
                std::future::Future::poll(confirm_fut.as_mut(), &mut noop_cx),
                std::task::Poll::Pending
            ),
            "confirmed Ping must enqueue synchronously before awaiting writer flush"
        );
        let confirm_task = tokio::spawn(confirm_fut);

        // Retire outbound writes with deferred FIN, then send peer FIN FIRST
        // BEFORE `srv_read` drains a single byte!
        h.retire_writes_deferred_fin();
        srv_write.shutdown().await.unwrap();

        // Wait until `h`'s reader has observed peer EOF and dropped `ReaderExitGuard`.
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while !h.is_reader_drained() && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(h.is_reader_drained());
        assert!(
            !h.is_closed(),
            "W2R9-B3: clean peer half-close EOF on a retired handle MUST NOT call handle.close()"
        );

        // Start `retire_writes_and_drain` (which releases deferred FIN and enters
        // `drain_reader_until_close` while `is_reader_drained()` is ALREADY true!).
        let h_drain = Arc::clone(&h);
        let drain_task = tokio::spawn(async move {
            h_drain
                .retire_writes_and_drain(Duration::from_secs(3))
                .await;
        });

        // Now drain ALL frames on `srv_read` until clean TCP FIN from `h`!
        let mut srv_dec = FrameDecoder::new(sys.config().max_frame_size);
        let mut got_ping = false;
        let mut got_biz = 0usize;
        while let Some(raw) = tokio::time::timeout(
            Duration::from_secs(3),
            srv_dec.read_next_frame(&mut srv_read),
        )
        .await
        .expect("peer read must not hang waiting for writer FIN")
        .expect("peer read must not fail or see truncated frame")
        {
            let mut dec_ctx = crate::codec::DecodeCtx::new(&sys);
            match WireFrame::decode_raw(raw, &mut dec_ctx).unwrap() {
                WireFrame::Ping { seq: 0xC0FF_EE01 } => got_ping = true,
                WireFrame::OneWay(ow) => {
                    assert_eq!(ow.payload.len(), 64 * 1024);
                    got_biz += 1;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }

        assert!(
            got_ping,
            "W2R9-B3: confirmed control frame must survive peer-first half-close EOF"
        );
        assert_eq!(
            got_biz, 16,
            "W2R9-B3: all 16 queued business frames must flush intact after peer-first half-close EOF"
        );
        assert!(
            confirm_task.await.unwrap().is_ok(),
            "W2R9-B3: confirmed control write ACK must return Ok(()) after peer-first half-close"
        );
        drain_task.await.unwrap();
        assert!(h.is_writer_finished());
        assert!(h.is_closed());

        // ── Part 2: Non-retired connection receiving peer EOF MUST still close immediately.
        let (cli2_res, srv2_res) =
            tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept(),);
        let (srv2, _) = srv2_res.unwrap();
        let (_srv2_r, mut srv2_w) = srv2.into_split();
        let h2 = ConnectionHandle::spawn(
            sys.clone(),
            NodeId::new(9102),
            InstanceNonce::new(91020),
            2,
            true,
            TransportStream::Plain(cli2_res.unwrap()),
            FrameDecoder::new(sys.config().max_frame_size),
            Arc::new(|_, _| {}),
            Arc::new(|_, _, _| {}),
        );
        srv2_w.shutdown().await.unwrap();
        let dl2 = tokio::time::Instant::now() + Duration::from_secs(2);
        while !h2.is_closed() && tokio::time::Instant::now() < dl2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            h2.is_closed(),
            "W2R9-B3: non-retired connection must still close immediately on peer EOF"
        );

        sys.shutdown().await.unwrap();
    }
}
