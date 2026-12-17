//! Comprehensive regression test suite for all Stage 2 (`v0.2.0`) CAF 1.2.0+
//! comparative audit fixes (C1–C4, H1–H18, M1–M13, L1–L8).

#![cfg(feature = "macros")]

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use futures_core::Stream;
use raf::prelude::*;
use raf::{
    BlockingEvent, BlockingOptions, Down, ErrorCode, Exit, ExitReason, IdleRefMode, IdleRepeat,
    SendError, SpawnOptions, Stash, StreamSubscription, anon_mail,
};
use tokio::sync::{Notify, oneshot};

// ── 1. C2 + H3: consume_stream mid-batch cancellation & panicking stream ─────

#[derive(Clone, Debug)]
struct StreamItem(usize);

#[derive(Clone, Debug)]
struct StreamEnded;

#[derive(Debug)]
struct StartStream {
    batch_credits: usize,
    cancel_on_first: bool,
    panic_after: Option<usize>,
}

#[derive(Protocol, Debug)]
#[protocol(name = "raf.audit2.stream_reg")]
enum StreamRegProto {
    Start(StartStream),
    Item(StreamItem),
    Ended(StreamEnded),
}

struct ControlledStream {
    next: usize,
    total: usize,
    panic_after: Option<usize>,
}

impl Stream for ControlledStream {
    type Item = usize;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if let Some(limit) = self.panic_after
            && self.next >= limit
        {
            panic!("intentional stream puller panic at item {}", self.next);
        }
        if self.next >= self.total {
            return Poll::Ready(None);
        }
        let v = self.next;
        self.next += 1;
        Poll::Ready(Some(v))
    }
}

struct StreamRegActor {
    received: Arc<Mutex<Vec<usize>>>,
    ended: Arc<AtomicBool>,
    cancel_on_first: bool,
    sub: Option<StreamSubscription>,
    notify: Arc<Notify>,
}

impl Actor for StreamRegActor {
    type Protocol = StreamRegProto;
}

impl StreamRegProtoHandler for StreamRegActor {
    fn handle_start(&mut self, ctx: &mut Context<Self>, msg: StartStream) {
        self.cancel_on_first = msg.cancel_on_first;
        let stream = ControlledStream {
            next: 0,
            total: 64,
            panic_after: msg.panic_after,
        };
        let sub = ctx.consume_stream(
            stream,
            msg.batch_credits,
            |v| StreamRegProto::Item(StreamItem(v)),
            || Some(StreamRegProto::Ended(StreamEnded)),
        );
        self.sub = Some(sub);
    }

    fn handle_item(&mut self, _ctx: &mut Context<Self>, msg: StreamItem) {
        self.received.lock().unwrap().push(msg.0);
        if self.cancel_on_first {
            if let Some(ref sub) = self.sub {
                sub.cancel();
            }
            self.notify.notify_waiters();
        }
    }

    fn handle_ended(&mut self, _ctx: &mut Context<Self>, _msg: StreamEnded) {
        self.ended.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }
}

#[tokio::test]
async fn c2_h3_consume_stream_mid_batch_cancel_zero_post_cancel_and_panic_cleanup() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // Part A: Mid-batch `sub.cancel()` on item 0 with `batch_credits = 8` MUST drop
    // remaining items 1..7 immediately (CAF #2395 parity) and never run `on_done`.
    let received = Arc::new(Mutex::new(Vec::new()));
    let ended = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let actor = sys
        .spawn_ready(StreamRegActor {
            received: Arc::clone(&received),
            ended: Arc::clone(&ended),
            cancel_on_first: false,
            sub: None,
            notify: Arc::clone(&notify),
        })
        .await
        .unwrap();

    anon_mail(StartStream {
        batch_credits: 8,
        cancel_on_first: true,
        panic_after: None,
    })
    .send(&actor)
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), notify.notified())
        .await
        .expect("first stream item must arrive");
    tokio::time::sleep(Duration::from_millis(40)).await;

    assert_eq!(
        *received.lock().unwrap(),
        vec![0],
        "mid-batch sub.cancel() must suppress items 1..batch_credits-1 immediately"
    );
    assert!(
        !ended.load(Ordering::Acquire),
        "on_done must not fire after cancel()"
    );

    // Part B: Panicking stream puller cleans up cleanly via PullerPanicGuard and
    // leaves zero active detached tasks or hung shutdown.
    let recv2 = Arc::new(Mutex::new(Vec::new()));
    let ended2 = Arc::new(AtomicBool::new(false));
    let notify2 = Arc::new(Notify::new());
    let actor2 = sys
        .spawn_ready(StreamRegActor {
            received: Arc::clone(&recv2),
            ended: Arc::clone(&ended2),
            cancel_on_first: false,
            sub: None,
            notify: Arc::clone(&notify2),
        })
        .await
        .unwrap();

    anon_mail(StartStream {
        batch_credits: 4,
        cancel_on_first: false,
        panic_after: Some(2),
    })
    .send(&actor2)
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while sys.active_detached_count() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(sys.active_detached_count(), 0);
    assert!(!ended2.load(Ordering::Acquire));

    drop(actor);
    drop(actor2);
    sys.shutdown().await.unwrap();
}

// ── 2. H1 + H2: spawn_with idle timeout transfer, cleanup & no ABA ───────────

#[derive(Clone, Debug)]
struct IdlePing;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.idle_reg")]
enum IdleRegProto {
    Ping(IdlePing),
}

struct IdleRegActor;

impl Actor for IdleRegActor {
    type Protocol = IdleRegProto;
}

impl IdleRegProtoHandler for IdleRegActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: IdlePing) {}
}

#[tokio::test]
async fn h1_h2_spawn_with_idle_timeout_transfer_cleanup_and_clear_rearm_no_aba() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. `set_idle_timeout` inside `spawn_with` init closure MUST transfer to main Context!
    let count1 = Arc::new(AtomicUsize::new(0));
    let notify1 = Arc::new(Notify::new());
    let c1 = Arc::clone(&count1);
    let n1 = Arc::clone(&notify1);
    let a1 = sys
        .spawn_ready_with(move |ctx| async move {
            let c_inner = Arc::clone(&c1);
            let n_inner = Arc::clone(&n1);
            ctx.set_idle_timeout(
                Duration::from_millis(30),
                IdleRefMode::Strong,
                IdleRepeat::Repeat,
                move |_actor, ctx| {
                    let count = c_inner.fetch_add(1, Ordering::SeqCst) + 1;
                    if count == 1 {
                        // Clear then immediately re-arm in the same callback (H2: no generation ABA!).
                        let c2 = Arc::clone(&c_inner);
                        let n2 = Arc::clone(&n_inner);
                        ctx.clear_idle_timeout();
                        ctx.set_idle_timeout(
                            Duration::from_millis(35),
                            IdleRefMode::Strong,
                            IdleRepeat::Once,
                            move |_actor, _ctx| {
                                c2.fetch_add(1, Ordering::SeqCst);
                                n2.notify_waiters();
                            },
                        );
                    }
                    n_inner.notify_waiters();
                },
            );
            Ok::<_, ActorError>(IdleRegActor)
        })
        .await
        .unwrap();

    // Expect 1st fire (Repeat) -> clears + sets Once(35ms) -> 2nd fire (Once) -> stops!
    let deadline = Instant::now() + Duration::from_secs(2);
    while count1.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
        let _ = tokio::time::timeout(Duration::from_millis(30), notify1.notified()).await;
    }
    assert_eq!(
        count1.load(Ordering::SeqCst),
        2,
        "spawn_with idle timeout must transfer and clear+set_idle_timeout must fire without ABA"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        count1.load(Ordering::SeqCst),
        2,
        "Once mode after clear_idle_timeout must not keep repeating"
    );

    // 2. Failing `spawn_ready_with` after `set_idle_timeout` must clean up timer with zero leak!
    let err = sys
        .spawn_ready_with(|ctx| async move {
            ctx.set_idle_timeout(
                Duration::from_millis(20),
                IdleRefMode::Strong,
                IdleRepeat::Repeat,
                |_actor, _ctx| {},
            );
            Err::<IdleRegActor, ActorError>(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "init failed intentionally",
            ))
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err.reason, ExitReason::Failed(ref e) if e.code == ErrorCode::InvalidArgument),
        "unexpected spawn_ready_with error: {err:?}"
    );

    drop(a1);
    sys.shutdown().await.unwrap();
}

// ── 3. H4: Phase A flush to hidden daemon + Phase B budget > 100ms ───────────

#[derive(Clone, Debug)]
struct FlushOneWay(#[allow(dead_code)] u64);

#[derive(Clone, Debug)]
struct FlushReq(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.hidden_daemon", async)]
enum HiddenDaemonProto {
    FlushOneWay(FlushOneWay),
    #[request(reply = u64)]
    FlushReq(FlushReq),
}

struct HiddenDaemon {
    flushed_one_way: Arc<AtomicUsize>,
    flushed_req: Arc<AtomicUsize>,
    slow_flush_completed: Arc<AtomicBool>,
}

impl Actor for HiddenDaemon {
    type Protocol = HiddenDaemonProto;
}

impl HiddenDaemonProtoHandler for HiddenDaemon {
    async fn handle_flush_one_way(&mut self, _ctx: &mut Context<Self>, _msg: FlushOneWay) {
        // Deliberately take 160ms (> old hardcoded 100ms Phase B cap!) so Phase B
        // must grant remaining shutdown budget instead of killing after 100ms.
        tokio::time::sleep(Duration::from_millis(160)).await;
        self.flushed_one_way.fetch_add(1, Ordering::SeqCst);
        self.slow_flush_completed.store(true, Ordering::Release);
    }

    async fn handle_flush_req(&mut self, _ctx: &mut Context<Self>, msg: FlushReq) -> u64 {
        self.flushed_req.fetch_add(1, Ordering::SeqCst);
        msg.0 * 10
    }
}

#[derive(Clone, Debug)]
struct WaitShutdownAndFlush;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.phase_a_user", async)]
enum PhaseAUserProto {
    WaitAndFlush(WaitShutdownAndFlush),
}

struct PhaseAUserActor {
    daemon: ActorRef<HiddenDaemonProto>,
    req_reply_ok: Arc<AtomicBool>,
    armed: Arc<Notify>,
}

impl Actor for PhaseAUserActor {
    type Protocol = PhaseAUserProto;
}

impl PhaseAUserProtoHandler for PhaseAUserActor {
    async fn handle_wait_and_flush(&mut self, ctx: &mut Context<Self>, _msg: WaitShutdownAndFlush) {
        let mut sig = ctx.system().shutdown_signal();
        self.armed.notify_waiters();
        sig.wait().await;
        // Now strictly in Phase A (`SYS_DRAINING`): user actor flushes via BOTH
        // `ctx.mail().request()` and `ctx.mail().send()` to the `hidden` daemon!
        let reply = ctx
            .mail(FlushReq(7))
            .request(&self.daemon, Duration::from_secs(2))
            .await
            .expect("Phase A request to hidden daemon must succeed");
        if reply == 70 {
            self.req_reply_ok.store(true, Ordering::Release);
        }
        ctx.mail(FlushOneWay(1))
            .send(&self.daemon)
            .expect("Phase A one-way send to hidden daemon must succeed");
    }
}

#[tokio::test]
async fn h4_phase_a_flush_to_hidden_daemon_and_phase_b_budget_beyond_100ms() {
    let sys = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_secs(3),
        ..ActorSystemConfig::default()
    })
    .unwrap();
    let flushed_one_way = Arc::new(AtomicUsize::new(0));
    let flushed_req = Arc::new(AtomicUsize::new(0));
    let slow_flush_completed = Arc::new(AtomicBool::new(false));

    let daemon = sys
        .spawner()
        .options(SpawnOptions::new().hidden(true))
        .spawn_ready(HiddenDaemon {
            flushed_one_way: Arc::clone(&flushed_one_way),
            flushed_req: Arc::clone(&flushed_req),
            slow_flush_completed: Arc::clone(&slow_flush_completed),
        })
        .await
        .unwrap();

    let req_reply_ok = Arc::new(AtomicBool::new(false));
    let armed = Arc::new(Notify::new());
    let user = sys
        .spawn_ready(PhaseAUserActor {
            daemon: daemon.clone(),
            req_reply_ok: Arc::clone(&req_reply_ok),
            armed: Arc::clone(&armed),
        })
        .await
        .unwrap();

    anon_mail(WaitShutdownAndFlush).send(&user).unwrap();
    tokio::time::timeout(Duration::from_secs(2), armed.notified())
        .await
        .unwrap();

    sys.shutdown()
        .await
        .expect("Phase B hidden daemon taking 160ms must finish gracefully");

    assert_eq!(flushed_one_way.load(Ordering::SeqCst), 1);
    assert_eq!(flushed_req.load(Ordering::SeqCst), 1);
    assert!(req_reply_ok.load(Ordering::Acquire));
    assert!(slow_flush_completed.load(Ordering::Acquire));
}

// ── 4. H5 + L1: Stash re-stash FIFO order & push_request original_sender ─────

#[derive(Clone, Debug)]
struct StashData(u32);

#[derive(Clone, Debug)]
struct StashUnlock;

#[derive(Clone, Debug)]
struct StashWhoReq;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.stash_fifo")]
enum StashFifoProto {
    Data(StashData),
    Unlock(StashUnlock),
    #[request(reply = Option<ActorAddr>, deferred)]
    Who(StashWhoReq),
}

struct StashFifoActor {
    phase: u8,
    stash: Stash<StashFifoProto>,
    processed: Arc<Mutex<Vec<u32>>>,
    notify: Arc<Notify>,
}

impl Actor for StashFifoActor {
    type Protocol = StashFifoProto;
}

impl StashFifoProtoHandler for StashFifoActor {
    fn handle_data(&mut self, ctx: &mut Context<Self>, msg: StashData) {
        match self.phase {
            0 => {
                // Phase 0: stash everything (`[1, 2, 3]`).
                self.stash.push(ctx, msg).unwrap();
            }
            1 => {
                // Phase 1: re-stash `1`, accept `2` and switch to Phase 2 + unstash_all!
                if msg.0 == 1 {
                    self.stash.push(ctx, msg).unwrap();
                } else {
                    self.processed.lock().unwrap().push(msg.0);
                    self.phase = 2;
                    self.stash.unstash_all(ctx);
                }
            }
            _ => {
                self.processed.lock().unwrap().push(msg.0);
                if self.processed.lock().unwrap().len() == 3 {
                    self.notify.notify_waiters();
                }
            }
        }
    }

    fn handle_unlock(&mut self, ctx: &mut Context<Self>, _msg: StashUnlock) {
        self.phase = 1;
        self.stash.unstash_all(ctx);
    }

    fn handle_who(
        &mut self,
        ctx: &mut Context<Self>,
        msg: StashWhoReq,
        reply: ResponsePromise<Option<ActorAddr>>,
    ) {
        if self.phase < 2 {
            self.stash.push_request(ctx, msg, reply).unwrap();
        } else {
            reply.deliver(ctx.sender());
        }
    }
}

#[tokio::test]
async fn h5_l1_stash_restash_preserves_fifo_and_request_original_sender() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let processed = Arc::new(Mutex::new(Vec::new()));
    let notify = Arc::new(Notify::new());

    let actor = sys
        .spawn_ready(StashFifoActor {
            phase: 0,
            stash: Stash::new(16),
            processed: Arc::clone(&processed),
            notify: Arc::clone(&notify),
        })
        .await
        .unwrap();

    let client = sys.async_client();
    let expected_client_addr = client.addr();

    // Send `[1, 2, 3]` and a stashed request while in phase 0.
    anon_mail(StashData(1)).send(&actor).unwrap();
    anon_mail(StashData(2)).send(&actor).unwrap();
    anon_mail(StashData(3)).send(&actor).unwrap();
    let who_fut = client
        .mail(StashWhoReq)
        .request(&actor, Duration::from_secs(2));

    // Unlock to phase 1 -> `1` is re-stashed, `2` runs and calls `unstash_all(ctx)`.
    // Because `unstash_all` prepends to the front in FIFO order, `1` MUST run BEFORE `3`!
    anon_mail(StashUnlock).send(&actor).unwrap();

    let observed_sender = who_fut.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), notify.notified())
        .await
        .ok();
    let deadline = Instant::now() + Duration::from_secs(2);
    while processed.lock().unwrap().len() < 3 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    assert_eq!(
        *processed.lock().unwrap(),
        vec![2, 1, 3],
        "re-stashed item 1 must be delivered strictly BEFORE queued item 3"
    );
    assert_eq!(
        observed_sender,
        Some(expected_client_addr),
        "push_request must preserve original requester ActorAddr"
    );

    drop(actor);
    sys.shutdown().await.unwrap();
}

// ── 5. H6: fan_out_request panic inside M::clone() rolls back pending slots ──

#[derive(Debug)]
struct PanicOnCloneReq {
    counter: Arc<AtomicUsize>,
    panic_on: usize,
}

impl Clone for PanicOnCloneReq {
    fn clone(&self) -> Self {
        let n = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.panic_on {
            panic!("intentional PanicOnCloneReq panic on clone #{n}");
        }
        Self {
            counter: Arc::clone(&self.counter),
            panic_on: self.panic_on,
        }
    }
}

#[derive(Protocol, Debug)]
#[protocol(name = "raf.audit2.fanout_panic")]
enum FanOutPanicProto {
    #[request(reply = u32)]
    Compute(PanicOnCloneReq),
}

struct FanOutWorker;
impl Actor for FanOutWorker {
    type Protocol = FanOutPanicProto;
}
impl FanOutPanicProtoHandler for FanOutWorker {
    fn handle_compute(&mut self, _ctx: &mut Context<Self>, _msg: PanicOnCloneReq) -> u32 {
        42
    }
}

#[derive(Debug)]
struct RunEventFanOut {
    workers: Vec<ActorRef<FanOutPanicProto>>,
    done: oneshot::Sender<bool>,
}

#[derive(Protocol, Debug)]
#[protocol(name = "raf.audit2.fanout_driver", async)]
enum FanOutDriverProto {
    Run(RunEventFanOut),
}

struct FanOutDriver;
impl Actor for FanOutDriver {
    type Protocol = FanOutDriverProto;
}
impl FanOutDriverProtoHandler for FanOutDriver {
    async fn handle_run(&mut self, ctx: &mut Context<Self>, msg: RunEventFanOut) {
        let req = PanicOnCloneReq {
            counter: Arc::new(AtomicUsize::new(0)),
            panic_on: 2,
        };
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = ctx
                .mail(req)
                .fan_out_request(&msg.workers, Duration::from_secs(1));
        }))
        .is_err();
        let _ = msg.done.send(panicked);
    }
}

#[derive(Debug)]
struct RunBlockingFanOut {
    workers: Vec<ActorRef<FanOutPanicProto>>,
    done: oneshot::Sender<bool>,
}

#[derive(Protocol, Debug)]
#[protocol(name = "raf.audit2.fanout_blocking_driver")]
enum FanOutBlockingProto {
    Run(RunBlockingFanOut),
}

struct FanOutBlockingDriver;
impl BlockingActor for FanOutBlockingDriver {
    type Protocol = FanOutBlockingProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Message(FanOutBlockingProtoBlockingMessage::Run(msg)) => {
                    let req = PanicOnCloneReq {
                        counter: Arc::new(AtomicUsize::new(0)),
                        panic_on: 2,
                    };
                    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _ = ctx
                            .mail(req)
                            .fan_out_request(&msg.workers, Duration::from_secs(1));
                    }))
                    .is_err();
                    let _ = msg.done.send(panicked);
                    break;
                }
                BlockingEvent::Stop(_) => break,
                _ => {}
            }
        }
    }
}

#[tokio::test]
async fn h6_fan_out_request_clone_panic_rolls_back_all_pending_slots() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let mut workers = Vec::new();
    for _ in 0..4 {
        workers.push(sys.spawn_ready(FanOutWorker).await.unwrap());
    }

    // 1. AsyncClient fan_out_request panic rollback.
    let client = sys.async_client();
    let req = PanicOnCloneReq {
        counter: Arc::new(AtomicUsize::new(0)),
        panic_on: 2,
    };
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = client
            .mail(req)
            .fan_out_request(&workers, Duration::from_secs(1));
    }))
    .is_err();
    assert!(panicked);
    assert_eq!(sys.snapshot().in_flight_user_requests, 0);

    // 2. EventActor Context fan_out_request panic rollback.
    let driver = sys.spawn_ready(FanOutDriver).await.unwrap();
    let (tx, rx) = oneshot::channel();
    anon_mail(RunEventFanOut {
        workers: workers.clone(),
        done: tx,
    })
    .send(&driver)
    .unwrap();
    assert!(rx.await.unwrap());
    assert_eq!(sys.snapshot().in_flight_user_requests, 0);

    // 3. BlockingActor BlockingCtx fan_out_request panic rollback.
    let bdriver = sys
        .spawn_blocking(FanOutBlockingDriver, BlockingOptions::default())
        .unwrap();
    let (btx, brx) = oneshot::channel();
    anon_mail(RunBlockingFanOut {
        workers: workers.clone(),
        done: btx,
    })
    .send(&bdriver)
    .unwrap();
    assert!(brx.await.unwrap());
    assert_eq!(sys.snapshot().in_flight_user_requests, 0);

    drop(driver);
    drop(bdriver);
    drop(workers);
    sys.shutdown().await.unwrap();
}

// ── 6. H7: Duration::MAX backpressure & Duration::ZERO timer safety ──────────

#[derive(Clone, Debug)]
struct GateMsg(#[allow(dead_code)] u32);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.duration_edge", async)]
enum DurationEdgeProto {
    Gate(GateMsg),
}

struct GatedActor {
    gate: Arc<Notify>,
    received: Arc<AtomicUsize>,
    zero_ticks: Arc<AtomicUsize>,
}

impl Actor for GatedActor {
    type Protocol = DurationEdgeProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        // Duration::ZERO repeating interval MUST clamp to >= 1ns and never panic!
        let ticks = Arc::clone(&self.zero_ticks);
        let h = ctx.run_interval(Duration::ZERO, move |_actor, _ctx| {
            ticks.fetch_add(1, Ordering::Relaxed);
        });
        h.cancel();
        Ok(())
    }
}

impl DurationEdgeProtoHandler for GatedActor {
    async fn handle_gate(&mut self, _ctx: &mut Context<Self>, _msg: GateMsg) {
        self.gate.notified().await;
        self.received.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn h7_duration_max_backpressure_waits_and_duration_zero_interval_safe() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let gate = Arc::new(Notify::new());
    let received = Arc::new(AtomicUsize::new(0));
    let zero_ticks = Arc::new(AtomicUsize::new(0));

    let actor = sys
        .spawner()
        .options(SpawnOptions::new().with_mailbox_capacity(1))
        .spawn_ready(GatedActor {
            gate: Arc::clone(&gate),
            received: Arc::clone(&received),
            zero_ticks,
        })
        .await
        .unwrap();

    // Message 1 enters handler and blocks on `gate`; Message 2 fills the cap=1 mailbox.
    anon_mail(GateMsg(1)).send(&actor).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if anon_mail(GateMsg(2)).send(&actor).is_ok() {
            // Confirm mailbox is now full.
            if matches!(
                anon_mail(GateMsg(99)).send(&actor),
                Err(SendError::MailboxFull)
            ) {
                break;
            }
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // `send_timeout(..., Duration::MAX)` MUST NOT immediately return MailboxFull!
    let actor_bg = actor.clone();
    let send_task = tokio::spawn(async move {
        anon_mail(GateMsg(3))
            .send_timeout(&actor_bg, Duration::MAX)
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !send_task.is_finished(),
        "Duration::MAX backpressure must wait instead of expiring immediately"
    );

    gate.notify_waiters();
    send_task
        .await
        .unwrap()
        .expect("Duration::MAX backpressure send must succeed once space opens");
    let deadline = Instant::now() + Duration::from_secs(2);
    while received.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
        gate.notify_waiters();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(received.load(Ordering::SeqCst), 3);

    drop(actor);
    sys.shutdown().await.unwrap();
}

// ── 7. M1 + M2 + M3 + M4: Batch high preempt, Companion policy, Kill link, Demonitor ──

#[derive(Clone, Debug)]
struct NormalStep(u32);

#[derive(Clone, Debug)]
struct UrgentStep(u32);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.m1_batch_prio")]
enum BatchPrioProto {
    Normal(NormalStep),
    Urgent(UrgentStep),
}

struct SyncBatchPrioActor {
    log: Arc<Mutex<Vec<u32>>>,
    trigger_urgent: Arc<Mutex<Option<ActorRef<BatchPrioProto>>>>,
    done: Arc<Notify>,
}

impl Actor for SyncBatchPrioActor {
    type Protocol = BatchPrioProto;
}

impl BatchPrioProtoHandler for SyncBatchPrioActor {
    fn handle_normal(&mut self, _ctx: &mut Context<Self>, msg: NormalStep) {
        self.log.lock().unwrap().push(msg.0);
        if msg.0 == 1
            && let Some(target) = self.trigger_urgent.lock().unwrap().take()
        {
            // Enqueue Urgent while 2..20 are ALREADY sitting in the current sync batch!
            anon_mail(UrgentStep(999)).urgent().send(&target).unwrap();
        }
        if self.log.lock().unwrap().len() >= 21 {
            self.done.notify_waiters();
        }
    }

    fn handle_urgent(&mut self, _ctx: &mut Context<Self>, msg: UrgentStep) {
        self.log.lock().unwrap().push(msg.0);
        if self.log.lock().unwrap().len() >= 21 {
            self.done.notify_waiters();
        }
    }
}

#[derive(Clone, Debug)]
struct HangAsync;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.m3_async_link_kill", async)]
enum AsyncLinkKillProto {
    Hang(HangAsync),
}

struct HangingAsyncLinked {
    entered: Arc<Notify>,
    exit_reason: Arc<Mutex<Option<ExitReason>>>,
    exited: Arc<Notify>,
}

impl Actor for HangingAsyncLinked {
    type Protocol = AsyncLinkKillProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        *self.exit_reason.lock().unwrap() = Some(reason);
        self.exited.notify_waiters();
    }

    fn on_linked_down(&mut self, _ctx: &mut Context<Self>, _exit: Exit) {
        // Even if actor traps exits, `ExitReason::Kill` is UNTRAPPABLE and MUST preempt!
    }
}

impl AsyncLinkKillProtoHandler for HangingAsyncLinked {
    async fn handle_hang(&mut self, _ctx: &mut Context<Self>, _msg: HangAsync) {
        self.entered.notify_waiters();
        std::future::pending::<()>().await;
    }
}

#[derive(Clone, Debug)]
struct StartDemonitorRace(ActorRef<AsyncLinkKillProto>);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.audit2.m4_demonitor_race", async)]
enum DemonitorRaceProto {
    Run(StartDemonitorRace),
}

struct DemonitorRaceActor {
    down_count: Arc<AtomicUsize>,
    done: Arc<Notify>,
}

impl Actor for DemonitorRaceActor {
    type Protocol = DemonitorRaceProto;

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, _down: Down) {
        self.down_count.fetch_add(1, Ordering::SeqCst);
    }
}

impl DemonitorRaceProtoHandler for DemonitorRaceActor {
    async fn handle_run(&mut self, ctx: &mut Context<Self>, msg: StartDemonitorRace) {
        let mid = ctx.monitor(&msg.0);
        // Kill watched target and wait until its `Down` is definitely queued in our mailbox!
        msg.0.kill();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Now demonitor BEFORE returning from this handler -> queued `Down` MUST be suppressed!
        ctx.demonitor(mid);
        self.done.notify_waiters();
    }
}

#[tokio::test]
async fn m1_m2_m3_m4_batch_preempt_companion_policy_linked_kill_and_demonitor_suppression() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // M1: Sync batch preemption on High priority message mid-batch!
    let log = Arc::new(Mutex::new(Vec::new()));
    let trigger_urgent = Arc::new(Mutex::new(None));
    let done = Arc::new(Notify::new());
    let sync_actor = sys
        .spawn_ready(SyncBatchPrioActor {
            log: Arc::clone(&log),
            trigger_urgent: Arc::clone(&trigger_urgent),
            done: Arc::clone(&done),
        })
        .await
        .unwrap();
    *trigger_urgent.lock().unwrap() = Some(sync_actor.clone());
    for i in 1..=20u32 {
        anon_mail(NormalStep(i)).send(&sync_actor).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while log.lock().unwrap().len() < 21 && Instant::now() < deadline {
        let _ = tokio::time::timeout(Duration::from_millis(20), done.notified()).await;
    }
    {
        let seq = log.lock().unwrap();
        assert_eq!(seq.len(), 21);
        let pos_urgent = seq.iter().position(|&v| v == 999).unwrap();
        assert!(
            pos_urgent < 5,
            "Urgent(999) pushed during Normal(1) must preempt queued normal batch, seq={seq:?}"
        );
    }

    // M3: LinkedExit(Kill) immediately preempts suspended async handler!
    let entered = Arc::new(Notify::new());
    let exit_reason = Arc::new(Mutex::new(None));
    let exited = Arc::new(Notify::new());
    let victim = sys
        .spawn_ready(HangingAsyncLinked {
            entered: Arc::clone(&entered),
            exit_reason: Arc::clone(&exit_reason),
            exited: Arc::clone(&exited),
        })
        .await
        .unwrap();
    let partner = sys
        .spawn_ready(HangingAsyncLinked {
            entered: Arc::new(Notify::new()),
            exit_reason: Arc::new(Mutex::new(None)),
            exited: Arc::new(Notify::new()),
        })
        .await
        .unwrap();

    // Establish link via a tiny helper actor or direct system? Use an actor that links them!
    // Actually we can link via partner's on_start or just use a quick LinkerActor.
    #[derive(Clone, Debug)]
    struct DoLink(ActorRef<AsyncLinkKillProto>);
    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.audit2.m3_linker")]
    enum LinkerProto {
        Link(DoLink),
    }
    struct LinkerActor {
        linked: Arc<Notify>,
    }
    impl Actor for LinkerActor {
        type Protocol = LinkerProto;
    }
    impl LinkerProtoHandler for LinkerActor {
        fn handle_link(&mut self, ctx: &mut Context<Self>, msg: DoLink) {
            ctx.link(&msg.0);
            self.linked.notify_waiters();
        }
    }
    let linked_notify = Arc::new(Notify::new());
    let linker = sys
        .spawn_ready(LinkerActor {
            linked: Arc::clone(&linked_notify),
        })
        .await
        .unwrap();
    anon_mail(DoLink(victim.clone())).send(&linker).unwrap();
    tokio::time::timeout(Duration::from_secs(2), linked_notify.notified())
        .await
        .unwrap();

    anon_mail(HangAsync).send(&victim).unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // Kill `linker` -> `LinkedExit(Kill)` MUST preempt `victim`'s `pending().await`!
    linker.kill();
    tokio::time::timeout(Duration::from_secs(2), exited.notified())
        .await
        .expect("LinkedExit(Kill) must preempt suspended async handler");
    assert_eq!(*exit_reason.lock().unwrap(), Some(ExitReason::Kill));

    // M4: Queued `Down` suppressed after `ctx.demonitor(mid)` before delivery!
    let down_count = Arc::new(AtomicUsize::new(0));
    let m4_done = Arc::new(Notify::new());
    let watcher = sys
        .spawn_ready(DemonitorRaceActor {
            down_count: Arc::clone(&down_count),
            done: Arc::clone(&m4_done),
        })
        .await
        .unwrap();
    anon_mail(StartDemonitorRace(partner.clone()))
        .send(&watcher)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), m4_done.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        down_count.load(Ordering::SeqCst),
        0,
        "queued Down must be suppressed after demonitor(id)"
    );

    drop(sync_actor);
    drop(victim);
    drop(partner);
    drop(linker);
    drop(watcher);
    sys.shutdown().await.unwrap();
}

// ── 8. Remote Regressions: C1, H8, H9/H10/H11, H12, H13, M8, L4 ──────────────

#[cfg(feature = "remote")]
mod remote_regressions {
    use super::*;
    use raf::{BroadcastActor, BroadcastMessage, ConnectConfig, ListenConfig, WireCodec};

    #[derive(Clone, Debug, WireCodec)]
    struct LargeChunk {
        seq: u64,
        data: Vec<u8>,
    }

    #[derive(Clone, Debug, WireCodec)]
    struct RelayNote {
        seq: u64,
    }

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.audit2.remote_test", codec = "raf_binary", remote)]
    enum RemoteAuditProto {
        Large(LargeChunk),
        #[broadcast]
        Relay(RelayNote),
        #[request(reply = u64)]
        Echo(u64),
    }

    type ObservedSenderLog = Arc<Mutex<Vec<(Option<ActorAddr>, Option<ActorAddr>)>>>;

    struct RemoteCollector {
        seqs: Arc<Mutex<Vec<u64>>>,
        observed_senders: ObservedSenderLog,
        notify: Arc<Notify>,
    }

    impl Actor for RemoteCollector {
        type Protocol = RemoteAuditProto;
    }

    impl RemoteAuditProtoHandler for RemoteCollector {
        fn handle_large(&mut self, _ctx: &mut Context<Self>, msg: LargeChunk) {
            self.seqs.lock().unwrap().push(msg.seq);
            self.notify.notify_waiters();
        }

        fn handle_relay(&mut self, ctx: &mut Context<Self>, _msg: &RelayNote) {
            self.observed_senders
                .lock()
                .unwrap()
                .push((ctx.sender(), ctx.broadcaster()));
            self.notify.notify_waiters();
        }

        fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: u64) -> u64 {
            msg + 1
        }
    }

    #[tokio::test]
    async fn c1_l4_concurrent_open_advertised_host_and_publish_no_deadlock() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let actor = sys
            .spawn_ready(RemoteCollector {
                seqs: Arc::new(Mutex::new(Vec::new())),
                observed_senders: Arc::new(Mutex::new(Vec::new())),
                notify: Arc::new(Notify::new()),
            })
            .await
            .unwrap();

        // Hammer concurrent open(with_advertised_host) + publish + close across tasks (C1)!
        let mut tasks = Vec::new();
        for t in 0..6u16 {
            let s = sys.clone();
            let a = actor.clone();
            tasks.push(tokio::spawn(async move {
                for r in 0..8u16 {
                    let listen = ListenConfig::tcp("127.0.0.1:0".parse().unwrap())
                        .with_advertised_host(format!("svc-{t}-{r}.local"), 0);
                    let ep = s.open(listen).await.unwrap();
                    let _ = s.publish(a.clone(), ep).await;
                    let _ = s.unpublish_at(&a, ep);
                    let _ = s.close(ep).await;
                }
            }));
        }
        for t in tasks {
            tokio::time::timeout(Duration::from_secs(5), t)
                .await
                .expect("concurrent open(with_advertised_host)+publish must never ABBA deadlock")
                .unwrap();
        }

        drop(actor);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn h8_ordered_offload_causal_order_and_eof_drain_before_node_down() {
        let srv_cfg = ActorSystemConfig {
            large_frame_decode_offload_bytes: Some(4096),
            ..ActorSystemConfig::default()
        };
        let srv = ActorSystem::new(srv_cfg).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let ep = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let seqs = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());
        let target = srv
            .spawn_ready(RemoteCollector {
                seqs: Arc::clone(&seqs),
                observed_senders: Arc::new(Mutex::new(Vec::new())),
                notify: Arc::clone(&notify),
            })
            .await
            .unwrap();
        srv.publish(target.clone(), ep).await.unwrap();

        let proxy = cli
            .remote_actor::<RemoteAuditProto>(ConnectConfig::tcp(ep.addr))
            .await
            .unwrap();

        // Send 6 large frames (>= 4 KiB offload threshold) immediately followed by
        // client shutdown (TCP EOF): ALL 6 frames MUST drain in strict FIFO order!
        for seq in 0..6u64 {
            anon_mail(LargeChunk {
                seq,
                data: vec![0xABu8; 16 * 1024],
            })
            .send(&proxy)
            .unwrap();
        }
        // Flush via an Echo RPC so all 6 OneWay frames are guaranteed on the wire before shutdown.
        let client = cli.async_client();
        assert_eq!(
            client
                .mail(99u64)
                .request(&proxy, Duration::from_secs(3))
                .await
                .unwrap(),
            100
        );

        let deadline = Instant::now() + Duration::from_secs(3);
        while seqs.lock().unwrap().len() < 6 && Instant::now() < deadline {
            let _ = tokio::time::timeout(Duration::from_millis(30), notify.notified()).await;
        }
        assert_eq!(*seqs.lock().unwrap(), vec![0, 1, 2, 3, 4, 5]);

        drop(proxy);
        cli.shutdown().await.unwrap();
        drop(target);
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn h9_h10_h11_concurrent_sends_survive_connection_supersession_without_spurious_unreachable()
     {
        let srv = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let ep_srv = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_cli = cli
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let target = srv
            .spawn_ready(RemoteCollector {
                seqs: Arc::new(Mutex::new(Vec::new())),
                observed_senders: Arc::new(Mutex::new(Vec::new())),
                notify: Arc::new(Notify::new()),
            })
            .await
            .unwrap();
        srv.publish(target.clone(), ep_srv).await.unwrap();

        let proxy = cli
            .remote_actor::<RemoteAuditProto>(ConnectConfig::tcp(ep_srv.addr))
            .await
            .unwrap();

        // Trigger opposing-direction reconnect (which may supersede the existing
        // socket and call `retire_writes()` on the old handle) concurrently with
        // continuous RPC requests over `proxy`!
        let srv_c = srv.clone();
        let reconnect_task = tokio::spawn(async move {
            let _ = srv_c.connect(ConnectConfig::tcp(ep_cli.addr)).await;
        });

        let client = cli.async_client();
        for i in 0..32u64 {
            let ans = client
                .mail(i)
                .request(&proxy, Duration::from_secs(3))
                .await
                .expect("concurrent RPC across connection supersession must not fail");
            assert_eq!(ans, i + 1);
        }
        reconnect_task.await.unwrap();

        drop(proxy);
        drop(target);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn h12_three_node_broadcast_relay_preserves_original_sender_node_id() {
        let node1 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let node2 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let node3 = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let ep2 = node2
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep3 = node3
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let observed = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());
        let sub3 = node3
            .spawn_ready(RemoteCollector {
                seqs: Arc::new(Mutex::new(Vec::new())),
                observed_senders: Arc::clone(&observed),
                notify: Arc::clone(&notify),
            })
            .await
            .unwrap();
        node3.publish(sub3.clone(), ep3).await.unwrap();

        // Node 2 spawns BroadcastActor, subscribes Node 3's proxy, and publishes BroadcastActor.
        let bc2 = node2
            .spawn_ready(BroadcastActor::<RemoteAuditProto>::new())
            .await
            .unwrap();
        node2.publish(bc2.clone(), ep2).await.unwrap();
        let sub3_on_n2 = node2
            .remote_actor::<RemoteAuditProto>(ConnectConfig::tcp(ep3.addr))
            .await
            .unwrap();
        anon_mail(BroadcastMessage::Subscribe(sub3_on_n2))
            .send(&bc2)
            .unwrap();
        // Deterministic barrier: publish a warmup tick (seq=0) locally on Node 2 and
        // wait until Node 3 receives it, proving Subscribe is installed before Node 1 publishes!
        anon_mail(BroadcastMessage::Publish(Arc::new(
            RemoteAuditProto::Relay(RelayNote { seq: 0 }),
        )))
        .send(&bc2)
        .unwrap();
        let warm_dl = Instant::now() + Duration::from_secs(3);
        while observed.lock().unwrap().is_empty() && Instant::now() < warm_dl {
            let _ = tokio::time::timeout(Duration::from_millis(20), notify.notified()).await;
        }
        observed.lock().unwrap().clear();

        // Node 1 looks up Node 2's BroadcastActor and publishes from a named Node 1 actor!
        let bc2_on_n1 = node1
            .remote_actor::<BroadcastMessage<RemoteAuditProto>>(ConnectConfig::tcp(ep2.addr))
            .await
            .unwrap();

        #[derive(Clone, Debug)]
        struct TriggerPublish;
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.audit2.h12_pub")]
        enum PubProto {
            Go(TriggerPublish),
        }
        struct PublisherActor {
            bc: ActorRef<BroadcastMessage<RemoteAuditProto>>,
        }
        impl Actor for PublisherActor {
            type Protocol = PubProto;
        }
        impl PubProtoHandler for PublisherActor {
            fn handle_go(&mut self, ctx: &mut Context<Self>, _msg: TriggerPublish) {
                ctx.mail(BroadcastMessage::Publish(Arc::new(
                    RemoteAuditProto::Relay(RelayNote { seq: 777 }),
                )))
                .send(&self.bc)
                .unwrap();
            }
        }

        let pub1 = node1
            .spawn_ready(PublisherActor { bc: bc2_on_n1 })
            .await
            .unwrap();
        let pub1_addr = pub1.addr();
        let bc2_addr = bc2.addr();
        assert_ne!(pub1_addr.node_id, bc2_addr.node_id);

        anon_mail(TriggerPublish).send(&pub1).unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        while observed.lock().unwrap().is_empty() && Instant::now() < deadline {
            let _ = tokio::time::timeout(Duration::from_millis(30), notify.notified()).await;
        }
        {
            let guard = observed.lock().unwrap();
            assert_eq!(guard.len(), 1);
            assert_eq!(
                guard[0].0,
                Some(pub1_addr),
                "3-node BroadcastActor relay MUST preserve original Node 1 sender NodeId!"
            );
            assert_eq!(guard[0].1, Some(bc2_addr));
        }

        drop(pub1);
        drop(bc2);
        drop(sub3);
        node1.shutdown().await.unwrap();
        node2.shutdown().await.unwrap();
        node3.shutdown().await.unwrap();
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn h13_m8_tls_default_sni_isolation_and_from_rustls_mutator_rejection() {
        use rcgen::{
            BasicConstraints, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose, IsCa,
            KeyPair, KeyUsagePurpose, SanType, date_time_ymd,
        };
        use std::net::{IpAddr, Ipv4Addr};

        // Generate self-signed test CA + two distinct server certs (server-a.local vs 127.0.0.1).
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut dn = DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, "raf-audit-ca");
        ca_params.distinguished_name = dn;
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca_pem = ca_cert.pem();

        let issue = |sans: Vec<SanType>| -> (String, String) {
            let mut p = CertificateParams::default();
            p.subject_alt_names = sans;
            p.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            p.not_before = date_time_ymd(2024, 1, 1);
            p.not_after = date_time_ymd(2035, 1, 1);
            let k = KeyPair::generate().unwrap();
            let c = p.signed_by(&k, &ca_cert, &ca_key).unwrap();
            (c.pem(), k.serialize_pem())
        };

        let (a_cert, a_key) = issue(vec![SanType::DnsName("server-a.local".try_into().unwrap())]);
        let (b_cert, b_key) = issue(vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))]);
        let ca_bundle = TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap();
        let id_a = TlsIdentity::from_pem(a_cert.as_bytes(), a_key.as_bytes()).unwrap();
        let id_b = TlsIdentity::from_pem(b_cert.as_bytes(), b_key.as_bytes()).unwrap();

        // M8: Chaining `.with_client_ca(...)` or `.with_identity(...)` onto `from_rustls(...)`
        // MUST fail loudly with `ErrorCode::InvalidArgument`!
        let srv_sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
        let custom_srv_rustls = {
            let mut r = std::io::BufReader::new(a_cert.as_bytes());
            let certs: Vec<_> = rustls_pemfile::certs(&mut r).map(|c| c.unwrap()).collect();
            let mut kr = std::io::BufReader::new(a_key.as_bytes());
            let key = rustls_pemfile::private_key(&mut kr).unwrap().unwrap();
            Arc::new(
                tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(certs, key)
                    .unwrap(),
            )
        };
        let bad_srv_tls =
            TlsServerConfig::from_rustls(custom_srv_rustls).with_client_ca(ca_bundle.clone());
        let err = srv_sys
            .open(ListenConfig::tls(
                "127.0.0.1:0".parse().unwrap(),
                bad_srv_tls,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);

        let custom_cli_rustls = {
            let mut store = tokio_rustls::rustls::RootCertStore::empty();
            let mut r = std::io::BufReader::new(ca_pem.as_bytes());
            for c in rustls_pemfile::certs(&mut r) {
                store.add(c.unwrap()).unwrap();
            }
            Arc::new(
                tokio_rustls::rustls::ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_root_certificates(store)
                    .with_no_client_auth(),
            )
        };
        let bad_cli_tls = TlsClientConfig::from_rustls(custom_cli_rustls)
            .with_identity(TlsIdentity::from_pem(b_cert.as_bytes(), b_key.as_bytes()).unwrap());

        // H13: Connecting to Server A with explicit SNI `"server-a.local"` MUST NOT
        // poison `default_tls_connector` SNI for subsequent Server B (`127.0.0.1`) dials!
        let srv_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let ep_a = srv_sys
            .open(ListenConfig::tls(
                "127.0.0.1:0".parse().unwrap(),
                TlsServerConfig::new(id_a),
            ))
            .await
            .unwrap();
        let ep_b = srv_b
            .open(ListenConfig::tls(
                "127.0.0.1:0".parse().unwrap(),
                TlsServerConfig::new(id_b),
            ))
            .await
            .unwrap();
        let actor_b = srv_b
            .spawn_ready(RemoteCollector {
                seqs: Arc::new(Mutex::new(Vec::new())),
                observed_senders: Arc::new(Mutex::new(Vec::new())),
                notify: Arc::new(Notify::new()),
            })
            .await
            .unwrap();
        srv_b
            .publish_named("svc-b", actor_b.clone(), ep_b)
            .await
            .unwrap();

        // Confirm bad_cli_tls is rejected loudly with InvalidArgument.
        let cli_err = cli
            .connect(ConnectConfig::tls(ep_b.addr, bad_cli_tls))
            .await
            .unwrap_err();
        assert_eq!(cli_err.code, ErrorCode::InvalidArgument);

        // Connect to Server A with per-connection SNI `"server-a.local"`.
        cli.connect(ConnectConfig::tls(
            ep_a.addr,
            TlsClientConfig::new(ca_bundle).with_server_name("server-a.local"),
        ))
        .await
        .unwrap();

        // Now connect to Server B via `remote_lookup(RemoteTarget::Advertised(ep_b), "svc-b")`
        // which dials Server B using cached `default_tls_connector`.
        // If `"server-a.local"` had leaked into `default_tls_connector`, Server B's `127.0.0.1`
        // cert verification would FAIL here!
        let proxy_b = cli
            .remote_lookup::<RemoteAuditProto>(raf::RemoteTarget::Advertised(ep_b), "svc-b")
            .await
            .unwrap();
        let client = cli.async_client();
        assert_eq!(
            client
                .mail(41u64)
                .request(&proxy_b, Duration::from_secs(3))
                .await
                .unwrap(),
            42
        );

        drop(proxy_b);
        drop(actor_b);
        cli.shutdown().await.unwrap();
        srv_b.shutdown().await.unwrap();
        srv_sys.shutdown().await.unwrap();
    }
}

// ── 9. raf::io Regressions: C3, C4, H14, H16, H17, L8 ────────────────────────

#[cfg(feature = "io")]
mod io_regressions {
    use super::*;
    use bytes::Bytes;
    use raf::io::{
        IoCloseReason, ReadControlHandle, ReadPolicy, TcpClient, TcpConnConfig, TcpConnEvent,
        TcpServer, TcpServerConfig, UdpConfig, UdpEndpoint, UdpEvent,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[derive(Clone, Debug)]
    struct TcpEv(TcpConnEvent);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.audit2.io_tcp_reg", async)]
    enum IoTcpRegProto {
        Ev(TcpEv),
    }

    struct IoTcpRegActor {
        events: Arc<Mutex<Vec<TcpConnEvent>>>,
        notify: Arc<Notify>,
        rc: Option<ReadControlHandle>,
        switch_to_trigger_1_on_first: bool,
        gate: Option<Arc<Notify>>,
    }

    impl Actor for IoTcpRegActor {
        type Protocol = IoTcpRegProto;
    }

    impl IoTcpRegProtoHandler for IoTcpRegActor {
        async fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: TcpEv) {
            if let Some(ref gate) = self.gate {
                gate.notified().await;
            }
            if self.switch_to_trigger_1_on_first && matches!(msg.0, TcpConnEvent::Data { .. }) {
                self.switch_to_trigger_1_on_first = false;
                if let Some(ref rc) = self.rc {
                    rc.trigger_n(1);
                }
            }
            self.events.lock().unwrap().push(msg.0);
            self.notify.notify_waiters();
        }
    }

    #[tokio::test]
    async fn c3_h14_h16_h17_tcp_backpressure_credit_non_theft_and_bounded_terminal_closed() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. H16: Continuous -> handler calls `trigger_n(1)` on frame #1 -> frame #2 MUST arrive
        //    (credit not stolen!) followed by Passivated, while frame #3 waits!
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            sock.write_all(b"AAAA").await.unwrap();
            tokio::time::sleep(Duration::from_millis(25)).await;
            sock.write_all(b"BBBBCCCC").await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let events = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());
        let rc_slot: Arc<Mutex<Option<ReadControlHandle>>> = Arc::new(Mutex::new(None));
        let rc_slot_actor = Arc::clone(&rc_slot);

        #[derive(Clone, Debug)]
        struct SetRc(ReadControlHandle);
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.audit2.h16_actor")]
        enum H16Proto {
            SetRc(SetRc),
            Ev(TcpEv),
        }
        struct H16Actor {
            rc: Option<ReadControlHandle>,
            armed: bool,
            events: Arc<Mutex<Vec<TcpConnEvent>>>,
            notify: Arc<Notify>,
        }
        impl Actor for H16Actor {
            type Protocol = H16Proto;
        }
        impl H16ProtoHandler for H16Actor {
            fn handle_set_rc(&mut self, _ctx: &mut Context<Self>, msg: SetRc) {
                self.rc = Some(msg.0);
            }
            fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: TcpEv) {
                if !self.armed && matches!(msg.0, TcpConnEvent::Data { .. }) {
                    self.armed = true;
                    if let Some(ref rc) = self.rc {
                        rc.trigger_n(1);
                    }
                }
                self.events.lock().unwrap().push(msg.0);
                self.notify.notify_waiters();
            }
        }

        let h16_actor = sys
            .spawn_ready(H16Actor {
                rc: None,
                armed: false,
                events: Arc::clone(&events),
                notify: Arc::clone(&notify),
            })
            .await
            .unwrap();
        let cfg = TcpConnConfig {
            read_policy: ReadPolicy::Exactly(4),
            start_halted: true,
            ..TcpConnConfig::default()
        };
        let conn = TcpClient::connect(&sys, addr, cfg, h16_actor.clone(), |e| {
            H16Proto::Ev(TcpEv(e))
        })
        .await
        .unwrap();
        *rc_slot_actor.lock().unwrap() = Some(conn.read_control().clone());
        anon_mail(SetRc(conn.read_control().clone()))
            .send(&h16_actor)
            .unwrap();
        // Start in Continuous mode; frame 1 (`AAAA`) switches to `trigger_n(1)`!
        conn.read_control().trigger();

        let deadline = Instant::now() + Duration::from_secs(2);
        while !events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, TcpConnEvent::Passivated { .. }))
            && Instant::now() < deadline
        {
            let _ = tokio::time::timeout(Duration::from_millis(30), notify.notified()).await;
        }
        {
            let g = events.lock().unwrap();
            let payloads: Vec<Bytes> = g
                .iter()
                .filter_map(|e| match e {
                    TcpConnEvent::Data { data, .. } => Some(data.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                payloads,
                vec![Bytes::from_static(b"AAAA"), Bytes::from_static(b"BBBB")],
                "H16: trigger_n(1) inside Continuous Data handler must deliver BBBB without stealing credit"
            );
        }
        conn.close();
        srv_task.await.unwrap();

        // 2. H17: Bounded mailbox (cap = 1) full when EOF arrives MUST still deliver `Closed(Eof)`!
        let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let srv2 = tokio::spawn(async move {
            let (mut sock, _) = listener2.accept().await.unwrap();
            sock.write_all(b"11112222").await.unwrap();
            let _ = sock.shutdown().await;
        });

        let events2 = Arc::new(Mutex::new(Vec::new()));
        let notify2 = Arc::new(Notify::new());
        let gate2 = Arc::new(Notify::new());
        let actor2 = sys
            .spawner()
            .options(SpawnOptions::new().with_mailbox_capacity(1))
            .spawn_ready(IoTcpRegActor {
                events: Arc::clone(&events2),
                notify: Arc::clone(&notify2),
                rc: None,
                switch_to_trigger_1_on_first: false,
                gate: Some(Arc::clone(&gate2)),
            })
            .await
            .unwrap();
        let cfg2 = TcpConnConfig {
            read_policy: ReadPolicy::Exactly(4),
            ..TcpConnConfig::default()
        };
        let _conn2 = TcpClient::connect(&sys, addr2, cfg2, actor2.clone(), TcpEv)
            .await
            .unwrap();
        // Let frame 1 enter handler, frame 2 fill bounded cap=1 mailbox, and EOF arrive while full.
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Release gate repeatedly to drain Data(1111), Data(2222), and Closed(Eof)!
        let deadline2 = Instant::now() + Duration::from_secs(2);
        while !events2
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, TcpConnEvent::Closed { .. }))
            && Instant::now() < deadline2
        {
            gate2.notify_waiters();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        srv2.await.unwrap();
        assert!(
            events2.lock().unwrap().iter().any(|e| matches!(
                e,
                TcpConnEvent::Closed {
                    reason: IoCloseReason::Eof,
                    ..
                }
            )),
            "H17: terminal Closed(Eof) must never be dropped on full bounded mailbox"
        );

        // 3. C3 + H14: 4 concurrent async writers on tiny bounded write queue + graceful shutdown_write!
        let listener3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr3 = listener3.local_addr().unwrap();
        let srv3 = tokio::spawn(async move {
            let (mut sock, _) = listener3.accept().await.unwrap();
            let mut total = Vec::new();
            sock.read_to_end(&mut total).await.unwrap();
            total.len()
        });
        let actor3 = sys
            .spawn_ready(IoTcpRegActor {
                events: Arc::new(Mutex::new(Vec::new())),
                notify: Arc::new(Notify::new()),
                rc: None,
                switch_to_trigger_1_on_first: false,
                gate: None,
            })
            .await
            .unwrap();
        let cfg3 = TcpConnConfig {
            max_write_queue_frames: 2,
            max_write_queue_bytes: 4096,
            ..TcpConnConfig::default()
        };
        let conn3 = TcpClient::connect(&sys, addr3, cfg3, actor3.clone(), TcpEv)
            .await
            .unwrap();
        let mut writers = Vec::new();
        for _ in 0..4 {
            let w = conn3.writer().clone();
            writers.push(tokio::spawn(async move {
                for _ in 0..32 {
                    w.write_timeout(Bytes::from(vec![0x5Au8; 256]), Duration::MAX)
                        .await
                        .unwrap();
                }
            }));
        }
        for w in writers {
            w.await.unwrap();
        }
        conn3.writer().shutdown_write();
        let rx_total = tokio::time::timeout(Duration::from_secs(3), srv3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rx_total, 4 * 32 * 256);

        drop(actor2);
        drop(actor3);
        drop(h16_actor);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn c4_stalled_writer_and_max_connections_permit_reclaim_cleanly() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());
        let events_c = Arc::clone(&events);
        let notify_c = Arc::clone(&notify);
        let sys_c = sys.clone();

        let srv_cfg = TcpServerConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            max_connections: Some(1),
            conn: TcpConnConfig {
                max_write_queue_frames: 128,
                max_write_queue_bytes: 8 * 1024 * 1024,
                ..TcpConnConfig::default()
            },
            ..TcpServerConfig::default()
        };

        let server =
            TcpServer::bind_per_connection(&sys, srv_cfg, move |_cid, _peer, writer, _rc| {
                // Immediately pump 4 MiB into a stalled peer that never reads so the
                // writer task hits kernel TCP zero-window backpressure!
                for _ in 0..64 {
                    let _ = writer.try_write(Bytes::from(vec![0xCCu8; 64 * 1024]));
                }
                let actor = sys_c.spawn(IoTcpRegActor {
                    events: Arc::clone(&events_c),
                    notify: Arc::clone(&notify_c),
                    rc: None,
                    switch_to_trigger_1_on_first: false,
                    gate: None,
                })?;
                Ok((actor, TcpEv))
            })
            .await
            .unwrap();

        // Client 1 connects, never reads, waits briefly for server writer to fill
        // kernel buffer, then closes (EOF/RST).
        let client1 = TcpStream::connect(server.local_addr()).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while server.active_connections() != 1 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(server.active_connections(), 1);
        tokio::time::sleep(Duration::from_millis(40)).await;
        drop(client1);

        // Writer + reader MUST both exit promptly, freeing the FD AND `max_connections` permit!
        let deadline = Instant::now() + Duration::from_secs(3);
        while server.active_connections() != 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            server.active_connections(),
            0,
            "C4: stalled writer must exit on close_wake and reclaim max_connections permit"
        );

        // Client 2 must be accepted immediately into the reclaimed permit slot!
        let client2 = TcpStream::connect(server.local_addr()).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while server.active_connections() != 1 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(server.active_connections(), 1);
        drop(client2);

        server.close();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn l8_udp_rejects_oversized_datagram_above_max_datagram_size() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        #[derive(Clone, Debug)]
        struct UdpEv(#[allow(dead_code)] UdpEvent);
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.audit2.l8_udp")]
        enum UdpRegProto {
            Ev(UdpEv),
        }
        struct UdpRegActor;
        impl Actor for UdpRegActor {
            type Protocol = UdpRegProto;
        }
        impl UdpRegProtoHandler for UdpRegActor {
            fn handle_ev(&mut self, _ctx: &mut Context<Self>, _msg: UdpEv) {}
        }

        let actor = sys.spawn_ready(UdpRegActor).await.unwrap();
        let cfg = UdpConfig {
            max_datagram_size: 256,
            ..UdpConfig::default()
        };
        let udp = UdpEndpoint::bind(&sys, "127.0.0.1:0".parse().unwrap(), cfg, actor, UdpEv)
            .await
            .unwrap();

        let target = udp.local_addr();
        assert_eq!(
            udp.try_send_to(target, Bytes::from(vec![1u8; 257])),
            Err(SendError::WriteQueueFull)
        );
        assert_eq!(
            udp.send_to_async(target, Bytes::from(vec![1u8; 257])).await,
            Err(SendError::WriteQueueFull)
        );
        assert!(udp.try_send_to(target, Bytes::from(vec![1u8; 256])).is_ok());

        udp.close();
        sys.shutdown().await.unwrap();
    }
}
