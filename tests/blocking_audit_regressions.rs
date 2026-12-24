#![cfg(feature = "macros")]
//! Deterministic regression and coverage suite for the `src/blocking` audit
//! (`BLK-B2`..`BLK-B5`, `BLK-P3`, `BlockingDelayedMailBuilder`, multi-policy
//! mailboxes, and `BlockingCtx` child spawning).

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use raf::prelude::*;
use raf::{BroadcastActor, BroadcastMessage, Clock, MailboxPolicy, Scheduled, TimerAction};
use tokio::sync::{Notify, oneshot};

// ── Shared Test Protocols ────────────────────────────────────────────────────

#[derive(Clone, Debug)]
struct EchoReq(u64);

#[derive(Clone, Debug)]
struct TagMsg(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.blocking_audit.echo")]
enum EchoProto {
    #[request(reply = u64)]
    Echo(EchoReq),
    Tag(TagMsg),
    QuitNormal,
}

struct EchoActor {
    bias: u64,
    received_tags: Arc<Mutex<Vec<u64>>>,
    tag_notify: Arc<Notify>,
}

impl Actor for EchoActor {
    type Protocol = EchoProto;
}

impl EchoProtoHandler for EchoActor {
    fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: EchoReq) -> u64 {
        msg.0 + self.bias
    }

    fn handle_tag(&mut self, _ctx: &mut Context<Self>, msg: TagMsg) {
        self.received_tags.lock().unwrap().push(msg.0);
        self.tag_notify.notify_waiters();
    }

    fn handle_quit_normal(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

#[derive(Debug)]
struct TrackedReq {
    val: u64,
    _drop_counter: DropGuard,
}

#[derive(Debug)]
struct DropGuard(Arc<AtomicUsize>);

impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Protocol, Debug)]
#[protocol(name = "test.blocking_audit.tracked")]
enum TrackedProto {
    #[request(reply = u64)]
    Tracked(TrackedReq),
}

struct TrackedActor;
impl Actor for TrackedActor {
    type Protocol = TrackedProto;
}
impl TrackedProtoHandler for TrackedActor {
    fn handle_tracked(&mut self, _ctx: &mut Context<Self>, msg: TrackedReq) -> u64 {
        msg.val
    }
}

// ── BLK-B2: Kill During Blocking `on_start` Fails `spawn_blocking_ready` ─────

#[tokio::test]
async fn blk_b2_kill_during_blocking_on_start_fails_spawn_ready_and_skips_run() {
    #[derive(Protocol, Debug)]
    #[protocol(name = "test.blocking_audit.blk_b2")]
    #[allow(dead_code)]
    enum InitProto {
        Noop,
    }

    struct BlockingInitActor {
        started_tx: Option<oneshot::Sender<ActorAddr>>,
        gate_rx: Option<mpsc::Receiver<()>>,
        quit_normal_in_start: bool,
        run_entered: Arc<AtomicBool>,
        exit_tx: Option<oneshot::Sender<ExitReason>>,
    }

    impl BlockingActor for BlockingInitActor {
        type Protocol = InitProto;

        fn on_start(&mut self, ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
            if let Some(tx) = self.started_tx.take() {
                let _ = tx.send(ctx.self_addr());
            }
            if let Some(rx) = self.gate_rx.take() {
                let _ = rx.recv();
            }
            if self.quit_normal_in_start {
                ctx.quit(ExitReason::Normal);
            }
            Ok(())
        }

        fn run(&mut self, _ctx: &mut BlockingCtx<Self>) {
            self.run_entered.store(true, Ordering::SeqCst);
        }

        fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
            if let Some(tx) = self.exit_tx.take() {
                let _ = tx.send(reason);
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. `spawn_blocking_ready`: kill while `on_start` is blocked on sync I/O ->
    //    must return `Err(SpawnFailed { reason: ExitReason::Kill })`, skip `run`,
    //    and invoke `on_exit(ExitReason::Kill)`.
    let (started_tx, started_rx) = oneshot::channel();
    let (gate_tx, gate_rx) = mpsc::channel();
    let (exit_tx, exit_rx) = oneshot::channel();
    let run_entered = Arc::new(AtomicBool::new(false));

    let sys_spawn = sys.clone();
    let run_entered_c = Arc::clone(&run_entered);
    let spawn_task = tokio::spawn(async move {
        sys_spawn
            .spawn_blocking_ready(
                BlockingInitActor {
                    started_tx: Some(started_tx),
                    gate_rx: Some(gate_rx),
                    quit_normal_in_start: false,
                    run_entered: run_entered_c,
                    exit_tx: Some(exit_tx),
                },
                BlockingOptions::default(),
            )
            .await
    });

    let addr = started_rx.await.unwrap();
    let found = sys
        .find::<InitProto>(addr)
        .expect("initializing blocking actor is registered in EndpointDirectory");
    found.kill();
    drop(found);
    let _ = gate_tx.send(());

    let spawn_err = spawn_task
        .await
        .unwrap()
        .expect_err("BLK-B2: spawn_blocking_ready must fail when killed during on_start");
    assert_eq!(spawn_err.reason, ExitReason::Kill);
    assert!(
        !run_entered.load(Ordering::SeqCst),
        "BLK-B2: run() must be skipped when killed during on_start"
    );
    assert_eq!(exit_rx.await.unwrap(), ExitReason::Kill);

    // 2. `spawn_blocking` (non-ready): same guarantee via direct `ActorRef::kill()`.
    let (s2_tx, s2_rx) = oneshot::channel();
    let (g2_tx, g2_rx) = mpsc::channel();
    let (e2_tx, e2_rx) = oneshot::channel();
    let run2 = Arc::new(AtomicBool::new(false));
    let actor_ref = sys
        .spawn_blocking(
            BlockingInitActor {
                started_tx: Some(s2_tx),
                gate_rx: Some(g2_rx),
                quit_normal_in_start: false,
                run_entered: Arc::clone(&run2),
                exit_tx: Some(e2_tx),
            },
            BlockingOptions::default(),
        )
        .unwrap();
    let _ = s2_rx.await.unwrap();
    actor_ref.kill();
    let _ = g2_tx.send(());
    assert_eq!(e2_rx.await.unwrap(), ExitReason::Kill);
    assert!(!run2.load(Ordering::SeqCst));

    // 3. `Kill` arriving during `on_start` preempts voluntary `ctx.quit(Normal)`.
    let (s3_tx, s3_rx) = oneshot::channel();
    let (g3_tx, g3_rx) = mpsc::channel();
    let (e3_tx, e3_rx) = oneshot::channel();
    let run3 = Arc::new(AtomicBool::new(false));
    let actor_ref3 = sys
        .spawn_blocking(
            BlockingInitActor {
                started_tx: Some(s3_tx),
                gate_rx: Some(g3_rx),
                quit_normal_in_start: true,
                run_entered: Arc::clone(&run3),
                exit_tx: Some(e3_tx),
            },
            BlockingOptions::default(),
        )
        .unwrap();
    let _ = s3_rx.await.unwrap();
    actor_ref3.kill();
    let _ = g3_tx.send(());
    assert_eq!(e3_rx.await.unwrap(), ExitReason::Kill);
    assert!(!run3.load(Ordering::SeqCst));

    drop(actor_ref3);
    drop(actor_ref);
    sys.shutdown().await.unwrap();
}

// ── BLK-B3: Custom `Clock::schedule` Panic Rollback on Delayed Requests ──────

struct PanickingClock {
    inner: Arc<dyn Clock>,
    panic_on_call: AtomicUsize,
    calls: AtomicUsize,
}

impl PanickingClock {
    fn new(inner: Arc<dyn Clock>, panic_on_call: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            panic_on_call: AtomicUsize::new(panic_on_call),
            calls: AtomicUsize::new(0),
        })
    }

    fn reset(&self, panic_on_call: usize) {
        self.calls.store(0, Ordering::SeqCst);
        self.panic_on_call.store(panic_on_call, Ordering::SeqCst);
    }
}

impl fmt::Debug for PanickingClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PanickingClock").finish()
    }
}

impl Clock for PanickingClock {
    fn now(&self) -> Instant {
        self.inner.now()
    }

    fn schedule(&self, deadline: Instant, action: TimerAction) -> Scheduled {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let target_panic = self.panic_on_call.load(Ordering::SeqCst);
        if target_panic != 0 && idx == target_panic {
            drop(action);
            panic!("injected Clock::schedule panic on call #{idx}");
        }
        // Delegate to a real owned-runtime `Clock` so `Scheduled::cancel()`
        // synchronously drops the captured `action` (and `DropGuard`) across ALL
        // feature matrices (with or without `test-util` and on sync threads).
        self.inner.schedule(deadline, action)
    }
}

#[test]
fn blk_b3_delayed_request_rolls_back_quota_and_delivery_timer_when_clock_panics() {
    let base_sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..Default::default()
    })
    .unwrap();
    let clock = PanickingClock::new(Arc::clone(base_sys.clock()), 1);
    let sys = ActorSystem::new(ActorSystemConfig {
        clock: Some(clock.clone()),
        ..Default::default()
    })
    .unwrap();
    let target = sys.block_on(sys.spawn_ready(TrackedActor)).unwrap();

    // 1. `BlockingDelayedMailBuilder::request` via `ScopedActor`:
    //    panic on 1st `schedule()` (delivery timer) and on 2nd `schedule()` (timeout timer).
    {
        let scoped = sys.scoped();
        for panic_call in [1usize, 2usize] {
            clock.reset(panic_call);
            let drops = Arc::new(AtomicUsize::new(0));
            let res = catch_unwind(AssertUnwindSafe(|| {
                let _handle = scoped
                    .mail(TrackedReq {
                        val: 7,
                        _drop_counter: DropGuard(Arc::clone(&drops)),
                    })
                    .delay(Duration::from_secs(60))
                    .request(&target, Duration::from_secs(10));
            }));
            let payload = res.expect_err("expected injected panic");
            let panic_msg = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("");
            assert!(
                panic_msg.contains("injected Clock::schedule panic"),
                "unexpected panic payload on call #{panic_call}: {panic_msg}"
            );
            assert_eq!(
                clock.calls.load(Ordering::SeqCst),
                panic_call,
                "BLK-B3: expected schedule() to reach call #{panic_call}"
            );
            assert_eq!(
                scoped.active_pending_requests(),
                0,
                "BLK-B3: ScopedActor pending slot must roll back on panic call #{panic_call}"
            );
            assert_eq!(
                sys.active_pending_requests(),
                0,
                "BLK-B3: system pending quota must roll back on panic call #{panic_call}"
            );
            assert_eq!(
                drops.load(Ordering::SeqCst),
                1,
                "BLK-B3: delivery timer must be cancelled and payload dropped on panic call #{panic_call}"
            );
        }
    }

    // 2. `DelayedMailBuilder::request` via Event Actor `Context`:
    #[derive(Protocol, Debug)]
    #[protocol(name = "test.blocking_audit.blk_b3_ev")]
    enum EvDriverProto {
        Run(ActorRef<TrackedProto>),
    }
    struct EvDriver(Arc<AtomicUsize>);
    impl Actor for EvDriver {
        type Protocol = EvDriverProto;
    }
    impl EvDriverProtoHandler for EvDriver {
        fn handle_run(&mut self, ctx: &mut Context<Self>, target: ActorRef<TrackedProto>) {
            let res = catch_unwind(AssertUnwindSafe(|| {
                let _fut = ctx
                    .mail(TrackedReq {
                        val: 9,
                        _drop_counter: DropGuard(Arc::clone(&self.0)),
                    })
                    .delay(Duration::from_secs(60))
                    .request(&target, Duration::from_secs(10));
            }));
            let payload = res.expect_err("expected injected panic in Event actor");
            let panic_msg = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("");
            assert!(
                panic_msg.contains("injected Clock::schedule panic"),
                "unexpected Event panic payload: {panic_msg}"
            );
            assert_eq!(
                ctx.active_pending_requests(),
                0,
                "BLK-B3: event actor pending slot must roll back when Clock::schedule panics"
            );
            ctx.quit(ExitReason::Normal);
        }
    }

    for panic_call in [1usize, 2usize] {
        clock.reset(panic_call);
        let drops = Arc::new(AtomicUsize::new(0));
        let drv = sys
            .block_on(sys.spawn_ready(EvDriver(Arc::clone(&drops))))
            .unwrap();
        let drv_addr = drv.addr();
        anon_mail(EvDriverProto::Run(target.clone()))
            .send(&drv)
            .unwrap();
        sys.block_on(sys.wait_actor_done(drv_addr));
        assert_eq!(clock.calls.load(Ordering::SeqCst), panic_call);
        assert_eq!(sys.active_pending_requests(), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    drop(target);
    sys.shutdown_blocking().unwrap();
    base_sys.shutdown_blocking().unwrap();
}

// ── BLK-B5 End-to-End: `receive_timeout` Resets `sender()` / `broadcaster()` ─

#[tokio::test]
async fn blk_b5_blocking_receive_timeout_clears_sender_and_broadcaster_end_to_end() {
    #[derive(Clone, Debug)]
    struct FeedTick(#[allow(dead_code)] u64);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "test.blocking_audit.blk_b5_feed")]
    enum FeedProto {
        #[broadcast]
        Tick(FeedTick),
    }

    type MetaTriple = (
        (Option<ActorAddr>, Option<ActorAddr>),
        (Option<ActorAddr>, Option<ActorAddr>),
        (Option<ActorAddr>, Option<ActorAddr>),
    );

    struct MetaObserver {
        report_tx: Option<oneshot::Sender<MetaTriple>>,
    }

    impl BlockingActor for MetaObserver {
        type Protocol = FeedProto;

        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            let ev = ctx.receive();
            assert!(matches!(
                ev,
                BlockingEvent::Message(FeedProtoBlockingMessage::Tick(_))
            ));
            let after_msg = (ctx.sender(), ctx.broadcaster());

            assert!(matches!(
                ctx.receive_timeout(Duration::ZERO),
                Err(ReceiveTimeout)
            ));
            let after_zero = (ctx.sender(), ctx.broadcaster());

            assert!(matches!(
                ctx.receive_timeout(Duration::from_millis(2)),
                Err(ReceiveTimeout)
            ));
            let after_wait = (ctx.sender(), ctx.broadcaster());

            if let Some(tx) = self.report_tx.take() {
                let _ = tx.send((after_msg, after_zero, after_wait));
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let bcast = sys
        .spawn_ready(BroadcastActor::<FeedProto>::new())
        .await
        .unwrap();
    let (tx, rx) = oneshot::channel();
    let obs = sys
        .spawn_blocking_ready(
            MetaObserver {
                report_tx: Some(tx),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap();
    let client = sys.async_client();
    client
        .mail(BroadcastMessage::Subscribe(obs.clone()))
        .send(&bcast)
        .unwrap();
    client
        .mail(BroadcastMessage::publish_msg(FeedTick(1)))
        .send(&bcast)
        .unwrap();

    let (after_msg, after_zero, after_wait) = rx.await.unwrap();
    assert_eq!(after_msg, (Some(client.addr()), Some(bcast.addr())));
    assert_eq!(after_zero, (None, None));
    assert_eq!(after_wait, (None, None));

    drop(obs);
    drop(bcast);
    drop(client);
    sys.shutdown().await.unwrap();
}

// ── BlockingDelayedMailBuilder Full Matrix (MockClock, Zero Real Sleeps) ─────

#[cfg(feature = "test-util")]
#[test]
fn blocking_delayed_mail_builder_full_matrix_on_blocking_ctx_and_scoped_actor() {
    use raf::test_util::TestSystem;

    let ts = TestSystem::new();
    let clock = Arc::clone(ts.clock());
    let tags = Arc::new(Mutex::new(Vec::new()));
    let tag_notify = Arc::new(Notify::new());
    let echo = ts
        .block_on(ts.system().spawn_ready(EchoActor {
            bias: 100,
            received_tags: Arc::clone(&tags),
            tag_notify: Arc::clone(&tag_notify),
        }))
        .unwrap();

    // 1. ScopedActor `.delay().send()`, `.at().urgent().send()`, `.delay().request()`,
    //    `.weak_receiver().request()` bouncing `ReceiverDown`, and timeout at `delivery + timeout`.
    let sys_c = ts.system().clone();
    let echo_c = echo.clone();
    let dead_target = ts
        .block_on(ts.system().spawn_ready(EchoActor {
            bias: 1,
            received_tags: Arc::new(Mutex::new(Vec::new())),
            tag_notify: Arc::new(Notify::new()),
        }))
        .unwrap();
    let dead_c = dead_target.clone();

    let base = clock.now();
    let scoped_thread = std::thread::spawn(move || {
        let scoped = sys_c.scoped();

        let _s1 = scoped
            .mail(TagMsg(10))
            .delay(Duration::from_secs(10))
            .send(&echo_c)
            .unwrap();
        let _s2 = scoped
            .mail(TagMsg(20))
            .at(base + Duration::from_secs(20))
            .urgent()
            .send(&echo_c)
            .unwrap();

        let req_ok = scoped
            .mail(EchoReq(23))
            .delay(Duration::from_secs(30))
            .request(&echo_c, Duration::from_secs(5));
        let req_dead = scoped
            .mail(EchoReq(1))
            .delay(Duration::from_secs(40))
            .weak_receiver()
            .request(&dead_c, Duration::from_secs(5));
        drop(dead_c);

        let r_ok = req_ok.receive();
        let r_dead = req_dead.receive();
        (r_ok, r_dead)
    });

    // Wait until all 6 timers (2 sends + 2 delivery + 2 timeout) are armed on MockClock.
    let wait_timers = |n: usize| {
        let dl = Instant::now() + Duration::from_secs(5);
        while clock.pending_timers() < n && Instant::now() < dl {
            std::thread::yield_now();
        }
        assert!(
            clock.pending_timers() >= n,
            "expected >= {n} timers, got {}",
            clock.pending_timers()
        );
    };
    let wait_tags_len = |expected: usize| {
        ts.block_on(async {
            let notified = tag_notify.notified();
            tokio::pin!(notified);
            loop {
                notified.as_mut().enable();
                if tags.lock().unwrap().len() >= expected {
                    break;
                }
                tokio::time::timeout(Duration::from_secs(5), notified.as_mut())
                    .await
                    .expect("timed out waiting for delayed TagMsg delivery");
                notified.set(tag_notify.notified());
            }
        });
    };
    wait_timers(6);

    // Stop `dead_target` BEFORE its 40s weak_receiver delayed request fires.
    let dead_addr = dead_target.addr();
    anon_mail(EchoProto::QuitNormal).send(&dead_target).unwrap();
    drop(dead_target);
    ts.block_on(ts.system().wait_actor_done(dead_addr));

    // Advance virtual clock step by step and verify deterministic deliveries.
    clock.advance(Duration::from_secs(10));
    wait_tags_len(1);
    assert_eq!(*tags.lock().unwrap(), vec![10]);

    clock.advance(Duration::from_secs(10));
    wait_tags_len(2);
    assert_eq!(*tags.lock().unwrap(), vec![10, 20]);

    clock.advance(Duration::from_secs(10)); // +30s -> req_ok fires
    // Pump the `TestSystem` current-thread Tokio runtime until `EchoActor` replies
    // and `scoped_thread` harvests `req_ok` (cancelling its +35s timeout timer).
    ts.block_on(async {
        let dl = Instant::now() + Duration::from_secs(5);
        while clock.pending_timers() > 2 && Instant::now() < dl {
            tokio::task::yield_now().await;
            std::thread::yield_now();
        }
    });
    assert!(
        clock.pending_timers() <= 2,
        "req_ok did not cancel its timeout timer cleanly (pending={})",
        clock.pending_timers()
    );
    clock.advance(Duration::from_secs(10)); // +40s -> req_dead bounces ReceiverDown

    let (r_ok, r_dead) = scoped_thread.join().unwrap();
    assert_eq!(r_ok, Ok(123));
    assert_eq!(r_dead, Err(RequestError::ReceiverDown));

    // 2. BlockingCtx `.delay(1h).weak_self().send(&other)` allows `Unreachable` GC
    //    before the timer fires, while still delivering the delayed message at +1h!
    #[derive(Protocol, Debug)]
    #[protocol(name = "test.blocking_audit.weak_self_sender")]
    enum WeakSenderProto {
        Arm,
    }
    struct WeakSelfSender {
        target: ActorRef<EchoProto>,
        armed_tx: Option<oneshot::Sender<()>>,
        exit_tx: Option<oneshot::Sender<ExitReason>>,
    }
    impl BlockingActor for WeakSelfSender {
        type Protocol = WeakSenderProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            loop {
                match ctx.receive() {
                    BlockingEvent::Message(WeakSenderProtoBlockingMessage::Arm) => {
                        let _ = ctx
                            .mail(TagMsg(99))
                            .delay(Duration::from_secs(3600))
                            .weak_self()
                            .send(&self.target)
                            .unwrap();
                        if let Some(tx) = self.armed_tx.take() {
                            let _ = tx.send(());
                        }
                    }
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
        fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
            if let Some(tx) = self.exit_tx.take() {
                let _ = tx.send(reason);
            }
        }
    }

    let (armed_tx, armed_rx) = oneshot::channel();
    let (exit_tx, exit_rx) = oneshot::channel();
    let sender_ref = ts
        .block_on(ts.system().spawn_blocking_ready(
            WeakSelfSender {
                target: echo.clone(),
                armed_tx: Some(armed_tx),
                exit_tx: Some(exit_tx),
            },
            BlockingOptions::default(),
        ))
        .unwrap();
    anon_mail(WeakSenderProto::Arm).send(&sender_ref).unwrap();
    ts.block_on(armed_rx).unwrap();
    // Drop last ref -> MUST exit `Unreachable` immediately despite the 1h delayed send!
    drop(sender_ref);
    assert_eq!(ts.block_on(exit_rx).unwrap(), ExitReason::Unreachable);

    // Advancing 1 virtual hour still delivers `TagMsg(99)` to `echo`!
    clock.advance(Duration::from_secs(3600));
    wait_tags_len(3);
    assert_eq!(*tags.lock().unwrap(), vec![10, 20, 99]);

    // 3. BlockingCtx `.delay(10s).request(&stalled, 5s)` times out at +15s on MockClock!
    #[derive(Debug)]
    struct StallReq;
    #[derive(Protocol, Debug)]
    #[protocol(name = "test.blocking_audit.stalled")]
    enum StallProto {
        #[request(reply = u64, deferred)]
        Stall(StallReq),
    }
    struct StallActor {
        held: Vec<ResponsePromise<u64>>,
        received: Arc<AtomicBool>,
        received_notify: Arc<Notify>,
    }
    impl Actor for StallActor {
        type Protocol = StallProto;
    }
    impl StallProtoHandler for StallActor {
        fn handle_stall(
            &mut self,
            _ctx: &mut Context<Self>,
            _msg: StallReq,
            promise: ResponsePromise<u64>,
        ) {
            self.held.push(promise);
            self.received.store(true, Ordering::SeqCst);
            self.received_notify.notify_waiters();
        }
    }

    let stall_received = Arc::new(AtomicBool::new(false));
    let stall_notify = Arc::new(Notify::new());
    let stalled = ts
        .block_on(ts.system().spawn_ready(StallActor {
            held: Vec::new(),
            received: Arc::clone(&stall_received),
            received_notify: Arc::clone(&stall_notify),
        }))
        .unwrap();
    let stalled_c = stalled.clone();
    let sys_c2 = ts.system().clone();
    let timeout_thread = std::thread::spawn(move || {
        let scoped = sys_c2.scoped();
        scoped
            .mail(StallReq)
            .delay(Duration::from_secs(10))
            .request(&stalled_c, Duration::from_secs(5))
            .receive()
    });
    wait_timers(2);
    // +10s delivers the request; deterministically wait until StallActor holds it;
    // +4s is still before timeout (+15s); +1s triggers Timeout!
    clock.advance(Duration::from_secs(10));
    ts.block_on(async {
        let notified = stall_notify.notified();
        tokio::pin!(notified);
        loop {
            notified.as_mut().enable();
            if stall_received.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::timeout(Duration::from_secs(5), notified.as_mut())
                .await
                .expect("timed out waiting for StallActor to receive delayed request");
            notified.set(stall_notify.notified());
        }
    });
    clock.advance(Duration::from_secs(4));
    assert_eq!(clock.pending_timers(), 1);
    clock.advance(Duration::from_secs(1));
    assert_eq!(timeout_thread.join().unwrap(), Err(RequestError::Timeout));

    drop(stalled);
    drop(echo);
    ts.shutdown().unwrap();
}

// ── Multi-MailboxPolicy (`BoundedRing` / `UnorderedSharded`) & Child Spawning ─

#[tokio::test]
async fn blocking_actor_bounded_ring_unordered_sharded_and_child_spawning() {
    #[derive(Clone, Debug)]
    struct Item(u64);

    #[derive(Clone, Debug)]
    struct DrainAllReq;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "test.blocking_audit.policy_worker")]
    enum PolicyProto {
        Item(Item),
        #[request(reply = Vec<u64>)]
        DrainAll(DrainAllReq),
    }

    struct PolicyBlocking {
        gate_rx: Option<mpsc::Receiver<()>>,
        ready_target: usize,
        ready_tx: Option<oneshot::Sender<()>>,
        seen: Vec<u64>,
    }

    impl BlockingActor for PolicyBlocking {
        type Protocol = PolicyProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            if let Some(rx) = self.gate_rx.take() {
                let _ = rx.recv();
            }
            loop {
                match ctx.receive() {
                    BlockingEvent::Message(PolicyProtoBlockingMessage::Item(it)) => {
                        self.seen.push(it.0);
                        if self.seen.len() >= self.ready_target
                            && let Some(tx) = self.ready_tx.take()
                        {
                            let _ = tx.send(());
                        }
                    }
                    BlockingEvent::Message(PolicyProtoBlockingMessage::DrainAll(_, reply)) => {
                        reply.deliver(std::mem::take(&mut self.seen));
                    }
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. `MailboxPolicy::BoundedRing(2)` enforces bounded capacity & High > Normal priority.
    let (gate_tx, gate_rx) = mpsc::channel();
    let (bounded_ready_tx, bounded_ready_rx) = oneshot::channel();
    let bounded = sys
        .spawn_blocking_ready(
            PolicyBlocking {
                gate_rx: Some(gate_rx),
                ready_target: 2,
                ready_tx: Some(bounded_ready_tx),
                seen: Vec::new(),
            },
            BlockingOptions::default().with_mailbox_policy(MailboxPolicy::BoundedRing(2)),
        )
        .await
        .unwrap();

    anon_mail(Item(1)).send(&bounded).unwrap();
    anon_mail(Item(2)).urgent().send(&bounded).unwrap();
    assert_eq!(
        anon_mail(Item(3)).send(&bounded),
        Err(SendError::MailboxFull)
    );

    // Release consumer and deterministically wait until both queued items are
    // drained (freeing the 2-slot ring) before sending `DrainAllReq`!
    let _ = gate_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), bounded_ready_rx)
        .await
        .expect("timed out waiting for BoundedRing worker to drain 2 items")
        .unwrap();
    let client = sys.async_client();
    let seen = client
        .mail(DrainAllReq)
        .request(&bounded, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(seen, vec![2, 1]);

    // 2. `MailboxPolicy::UnorderedSharded` handles multi-producer bursts with zero loss.
    //    Wait deterministically for all 1,000 items before sending `DrainAllReq`,
    //    because `UnorderedSharded` does not order across distinct producer shards.
    let (sharded_ready_tx, sharded_ready_rx) = oneshot::channel();
    let sharded = sys
        .spawn_blocking_ready(
            PolicyBlocking {
                gate_rx: None,
                ready_target: 1_000,
                ready_tx: Some(sharded_ready_tx),
                seen: Vec::new(),
            },
            BlockingOptions::default().with_mailbox_policy(MailboxPolicy::UnorderedSharded),
        )
        .await
        .unwrap();

    let mut prod_handles = Vec::new();
    for p in 0..4u64 {
        let target = sharded.clone();
        prod_handles.push(tokio::spawn(async move {
            for i in 0..250u64 {
                anon_mail(Item(p * 1_000 + i)).send(&target).unwrap();
            }
        }));
    }
    for h in prod_handles {
        h.await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), sharded_ready_rx)
        .await
        .expect("timed out waiting for UnorderedSharded worker to drain 1,000 items")
        .unwrap();
    let sharded_seen = client
        .mail(DrainAllReq)
        .request(&sharded, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(sharded_seen.len(), 1_000);
    let expected_sum: u64 = (0..4u64)
        .flat_map(|p| (0..250u64).map(move |i| p * 1_000 + i))
        .sum();
    assert_eq!(sharded_seen.iter().sum::<u64>(), expected_sum);

    // 3. `BlockingCtx::{spawn_linked, spawn_monitored/spawn_watched, spawn_with, spawn_blocking, spawn_detached}`
    #[derive(Debug)]
    struct ExerciseChildrenReq;

    #[derive(Protocol, Debug)]
    #[protocol(name = "test.blocking_audit.parent")]
    enum ParentProto {
        #[request(reply = (u64, u64, bool, bool))]
        ExerciseChildren(ExerciseChildrenReq),
    }

    struct SubBlocking;
    impl BlockingActor for SubBlocking {
        type Protocol = EchoProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            loop {
                match ctx.receive() {
                    BlockingEvent::Message(EchoProtoBlockingMessage::Echo(req, reply)) => {
                        reply.deliver(req.0 * 3);
                    }
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
    }

    struct ParentBlocking;
    impl BlockingActor for ParentBlocking {
        type Protocol = ParentProto;

        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            ctx.set_trap_exit(true);
            loop {
                match ctx.receive() {
                    BlockingEvent::Message(ParentProtoBlockingMessage::ExerciseChildren(
                        _,
                        reply,
                    )) => {
                        // spawn_with
                        let child_with = ctx
                            .spawn_with::<EchoActor, _, _>(|_c| async {
                                Ok(EchoActor {
                                    bias: 50,
                                    received_tags: Arc::new(Mutex::new(Vec::new())),
                                    tag_notify: Arc::new(Notify::new()),
                                })
                            })
                            .unwrap();
                        let v_with = ctx
                            .mail(EchoReq(7))
                            .request(&child_with, Duration::from_secs(5))
                            .receive()
                            .unwrap();

                        // spawn_blocking child
                        let child_blk = ctx
                            .spawn_blocking(SubBlocking, BlockingOptions::default())
                            .unwrap();
                        let v_blk = ctx
                            .mail(EchoReq(11))
                            .request(&child_blk, Duration::from_secs(5))
                            .receive()
                            .unwrap();

                        // spawn_linked + spawn_watched
                        let linked = ctx
                            .spawn_linked(EchoActor {
                                bias: 0,
                                received_tags: Arc::new(Mutex::new(Vec::new())),
                                tag_notify: Arc::new(Notify::new()),
                            })
                            .unwrap();
                        let (watched, watch_id) = ctx
                            .spawn_watched(EchoActor {
                                bias: 0,
                                received_tags: Arc::new(Mutex::new(Vec::new())),
                                tag_notify: Arc::new(Notify::new()),
                            })
                            .unwrap();

                        // spawn_detached
                        let detached_flag = Arc::new(AtomicBool::new(false));
                        let df = Arc::clone(&detached_flag);
                        let (dt_tx, dt_rx) = mpsc::channel();
                        let _dh = ctx.spawn_detached(async move {
                            df.store(true, Ordering::SeqCst);
                            let _ = dt_tx.send(());
                        });
                        dt_rx.recv().unwrap();

                        ctx.mail(EchoProto::QuitNormal).send(&linked).unwrap();
                        ctx.mail(EchoProto::QuitNormal).send(&watched).unwrap();

                        let mut saw_linked = false;
                        let mut saw_watched = false;
                        while !(saw_linked && saw_watched) {
                            match ctx.receive() {
                                BlockingEvent::LinkedDown(ex) if ex.source == linked.addr() => {
                                    saw_linked = true;
                                }
                                BlockingEvent::WatchedDown(d)
                                    if d.source == watched.addr() && d.monitor_id == watch_id =>
                                {
                                    saw_watched = true;
                                }
                                BlockingEvent::Stop(_) => break,
                                _ => {}
                            }
                        }

                        reply.deliver((
                            v_with,
                            v_blk,
                            saw_linked && saw_watched,
                            detached_flag.load(Ordering::SeqCst),
                        ));
                    }
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
    }

    let parent = sys
        .spawn_blocking_ready(ParentBlocking, BlockingOptions::default())
        .await
        .unwrap();
    let (v_with, v_blk, saw_lifecycle, detached_ok) = client
        .mail(ExerciseChildrenReq)
        .request(&parent, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(v_with, 57);
    assert_eq!(v_blk, 33);
    assert!(saw_lifecycle);
    assert!(detached_ok);

    drop(parent);
    drop(bounded);
    drop(sharded);
    drop(client);
    sys.shutdown().await.unwrap();
}

// ── BLK-P3: Multi-Handle Ready Rotation & Preserved Deferred Controls ────────

#[tokio::test]
async fn blk_p3_fanout_preserves_preexisting_ready_handles_and_deferred_controls() {
    #[derive(Debug)]
    struct RunFanout {
        backends: Vec<ActorRef<EchoProto>>,
        peer_to_exit: ActorRef<EchoProto>,
    }

    #[derive(Protocol, Debug)]
    #[protocol(name = "test.blocking_audit.blk_p3_coord")]
    enum CoordProto {
        #[request(reply = (Vec<u64>, Vec<u64>, bool))]
        Run(RunFanout),
    }

    struct CoordBlocking;
    impl BlockingActor for CoordBlocking {
        type Protocol = CoordProto;

        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            ctx.set_trap_exit(true);
            loop {
                match ctx.receive() {
                    BlockingEvent::Message(CoordProtoBlockingMessage::Run(cmd, reply)) => {
                        ctx.link(&cmd.peer_to_exit);

                        // Issue 8 background handles and wait for a 9th probe so all 8
                        // background replies sit completed in `PendingTable::ready_ids`.
                        let mut bg = Vec::with_capacity(8);
                        for i in 0..8u64 {
                            bg.push(
                                ctx.mail(EchoReq(i))
                                    .request(&cmd.backends[0], Duration::from_secs(5)),
                            );
                        }
                        let _ = ctx
                            .mail(EchoReq(0))
                            .request(&cmd.backends[0], Duration::from_secs(5))
                            .receive()
                            .unwrap();

                        // Trigger linked peer exit while executing fan-out `select_all`:
                        // under `trap_exit = true`, the `LinkedExit` must be deferred
                        // across `wait_for_any_response` and delivered by `ctx.receive()`.
                        ctx.mail(EchoProto::QuitNormal)
                            .send(&cmd.peer_to_exit)
                            .unwrap();

                        let fanout_vals = ctx
                            .mail(EchoReq(10))
                            .fan_out_request(&cmd.backends, Duration::from_secs(5))
                            .select_all()
                            .unwrap();

                        let mut bg_vals = Vec::with_capacity(8);
                        for h in bg {
                            bg_vals.push(h.receive().unwrap());
                        }
                        assert_eq!(ctx.active_pending_requests(), 0);

                        let mut saw_linked = false;
                        while !saw_linked {
                            match ctx.receive() {
                                BlockingEvent::LinkedDown(ex)
                                    if ex.source == cmd.peer_to_exit.addr() =>
                                {
                                    saw_linked = true;
                                }
                                BlockingEvent::Stop(_) => break,
                                _ => {}
                            }
                        }

                        reply.deliver((fanout_vals, bg_vals, saw_linked));
                    }
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let mut backends = Vec::new();
    for i in 1..=8u64 {
        backends.push(
            sys.spawn_ready(EchoActor {
                bias: i * 10,
                received_tags: Arc::new(Mutex::new(Vec::new())),
                tag_notify: Arc::new(Notify::new()),
            })
            .await
            .unwrap(),
        );
    }
    let peer = sys
        .spawn_ready(EchoActor {
            bias: 0,
            received_tags: Arc::new(Mutex::new(Vec::new())),
            tag_notify: Arc::new(Notify::new()),
        })
        .await
        .unwrap();
    let coord = sys
        .spawn_blocking_ready(CoordBlocking, BlockingOptions::default())
        .await
        .unwrap();

    let client = sys.async_client();
    let (fanout_vals, bg_vals, saw_linked) = client
        .mail(RunFanout {
            backends: backends.clone(),
            peer_to_exit: peer,
        })
        .request(&coord, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(fanout_vals, vec![20, 30, 40, 50, 60, 70, 80, 90]);
    assert_eq!(bg_vals, vec![10, 11, 12, 13, 14, 15, 16, 17]);
    assert!(saw_linked);

    // Same pre-existing ready handle preservation on `ScopedActor`:
    let sys_s = sys.clone();
    let backends_s = backends.clone();
    let (sf, sb) = tokio::task::spawn_blocking(move || {
        let scoped = sys_s.scoped();
        let mut bg = Vec::with_capacity(8);
        for i in 0..8u64 {
            bg.push(
                scoped
                    .mail(EchoReq(i))
                    .request(&backends_s[0], Duration::from_secs(5)),
            );
        }
        let _ = scoped
            .mail(EchoReq(0))
            .request(&backends_s[0], Duration::from_secs(5))
            .receive()
            .unwrap();
        let fvals = scoped
            .mail(EchoReq(10))
            .fan_out_request(&backends_s, Duration::from_secs(5))
            .select_all()
            .unwrap();
        let bvals: Vec<u64> = bg.into_iter().map(|h| h.receive().unwrap()).collect();
        assert_eq!(scoped.active_pending_requests(), 0);
        (fvals, bvals)
    })
    .await
    .unwrap();
    assert_eq!(sf, vec![20, 30, 40, 50, 60, 70, 80, 90]);
    assert_eq!(sb, vec![10, 11, 12, 13, 14, 15, 16, 17]);

    drop(coord);
    drop(backends);
    drop(client);
    sys.shutdown().await.unwrap();
}
