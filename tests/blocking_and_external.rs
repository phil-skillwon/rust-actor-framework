#![cfg(feature = "macros")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use raf::{
    Actor, ActorAddr, ActorError, ActorRef, ActorSystem, ActorSystemConfig, AsyncClient,
    BlockingActor, BlockingCtx, BlockingEvent, BlockingOptions, Context, ErrorCode, ExitReason,
    NodeId, Protocol, ReceiveTimeout, RequestError, ResponsePromise, Timeout, anon_mail,
    sync_request,
};
use tokio::sync::{Notify, oneshot};

// ── Shared Protocols ─────────────────────────────────────────────────────────

/// Non-Clone payload proving `#[broadcast]` works with zero-copy `Shared<NonCloneTick>`!
#[derive(Debug)]
struct NonCloneTick {
    seq: u64,
}

#[derive(Debug)]
struct AddReq {
    a: i64,
    b: i64,
}

#[derive(Debug)]
struct DropReq;

#[derive(Debug)]
struct SlowReq {
    gate: oneshot::Receiver<i64>,
}

#[derive(Debug)]
struct Note(u32);

type TripleReply = (
    Result<i64, RequestError>,
    Result<i64, RequestError>,
    Result<i64, RequestError>,
);

#[derive(Debug)]
struct FanoutReq {
    backend: ActorRef<EventBackendProto>,
    out: oneshot::Sender<TripleReply>,
}

#[derive(Debug)]
struct InterruptibleReq {
    backend: ActorRef<EventBackendProto>,
    gate: oneshot::Receiver<i64>,
    started: Arc<Notify>,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.blocking.worker")]
#[allow(dead_code)]
enum BlockingProto {
    #[request(reply = i64)]
    Add(AddReq),
    #[request(reply = i64, deferred)]
    DropMe(DropReq),
    #[broadcast]
    Tick(NonCloneTick),
    Note(Note),
    Fanout(FanoutReq),
    Interruptible(InterruptibleReq),
    LinkPeer(ActorRef<EventBackendProto>),
    WatchPeer(ActorRef<EventBackendProto>),
    SetTrapExit(bool),
    QuitWith(ExitReason),
    Boom,
}

#[derive(Debug)]
struct BackendMul {
    val: i64,
    factor: i64,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.blocking.event_backend")]
enum EventBackendProto {
    #[request(reply = i64)]
    Mul(BackendMul),
    #[request(reply = i64, deferred)]
    Slow(SlowReq),
    Crash,
    QuitNormal,
}

struct EventBackendActor;

impl Actor for EventBackendActor {
    type Protocol = EventBackendProto;
}

impl EventBackendProtoHandler for EventBackendActor {
    fn handle_mul(&mut self, _ctx: &mut Context<Self>, msg: BackendMul) -> i64 {
        msg.val * msg.factor
    }

    fn handle_slow(
        &mut self,
        ctx: &mut Context<Self>,
        msg: SlowReq,
        promise: ResponsePromise<i64>,
    ) {
        ctx.spawn_detached(async move {
            if let Ok(v) = msg.gate.await {
                promise.deliver(v);
            }
        });
    }

    fn handle_crash(&mut self, _ctx: &mut Context<Self>) {
        panic!("event backend intentional crash");
    }

    fn handle_quit_normal(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

// ── General-Purpose Test BlockingActor ───────────────────────────────────────

enum BlockingStartMode {
    Ok,
    Fail(ActorError),
    Quit(ExitReason),
    Panic(&'static str),
}

#[derive(Clone, Default)]
struct BlockingLog {
    thread_name: Arc<Mutex<Option<String>>>,
    events: Arc<Mutex<Vec<String>>>,
    senders: Arc<Mutex<Vec<Option<ActorAddr>>>>,
    exits: Arc<Mutex<Vec<ExitReason>>>,
    exit_notify: Arc<Notify>,
    exited: Arc<AtomicBool>,
}

impl BlockingLog {
    fn push(&self, s: impl Into<String>) {
        self.events.lock().unwrap().push(s.into());
    }

    async fn wait_exit(&self) -> ExitReason {
        let notified = self.exit_notify.notified();
        tokio::pin!(notified);
        loop {
            notified.as_mut().enable();
            if self.exited.load(Ordering::SeqCst) {
                return self.exits.lock().unwrap()[0].clone();
            }
            tokio::time::timeout(Duration::from_secs(3), notified.as_mut())
                .await
                .expect("timed out waiting for BlockingActor on_exit");
            notified.set(self.exit_notify.notified());
        }
    }
}

struct TestBlockingActor {
    start_mode: BlockingStartMode,
    use_timeout_receive: Option<Duration>,
    timeout_hits: Arc<AtomicUsize>,
    dropped_flag: Option<Arc<AtomicBool>>,
    log: BlockingLog,
}

impl Drop for TestBlockingActor {
    fn drop(&mut self) {
        if let Some(ref flag) = self.dropped_flag {
            flag.store(true, Ordering::SeqCst);
        }
    }
}

impl BlockingActor for TestBlockingActor {
    type Protocol = BlockingProto;

    fn on_start(&mut self, ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
        *self.log.thread_name.lock().unwrap() = thread::current().name().map(str::to_owned);
        self.log.push("on_start");
        match &self.start_mode {
            BlockingStartMode::Ok => Ok(()),
            BlockingStartMode::Fail(err) => Err(err.clone()),
            BlockingStartMode::Quit(reason) => {
                ctx.quit(reason.clone());
                Ok(())
            }
            BlockingStartMode::Panic(msg) => panic!("{msg}"),
        }
    }

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        self.log.push("run:enter");
        loop {
            let ev = match self.use_timeout_receive {
                Some(dur) => match ctx.receive_timeout(dur) {
                    Ok(ev) => ev,
                    Err(ReceiveTimeout) => {
                        self.timeout_hits.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                },
                None => ctx.receive(),
            };

            match ev {
                BlockingEvent::Message(msg) => match msg {
                    BlockingProtoBlockingMessage::Add(req, promise) => {
                        self.log.senders.lock().unwrap().push(ctx.sender());
                        self.log.push(format!("add:{}+{}", req.a, req.b));
                        promise.deliver(req.a + req.b);
                    }
                    BlockingProtoBlockingMessage::DropMe(_req, promise) => {
                        self.log.push("drop_me");
                        drop(promise);
                    }
                    BlockingProtoBlockingMessage::Tick(shared_tick) => {
                        self.log.push(format!("tick:{}", shared_tick.seq));
                    }
                    BlockingProtoBlockingMessage::Note(n) => {
                        self.log.push(format!("note:{}", n.0));
                    }
                    BlockingProtoBlockingMessage::Fanout(f) => {
                        // Issue 3 concurrent requests before calling .receive() out-of-order!
                        let h1 = ctx
                            .mail(BackendMul { val: 2, factor: 10 })
                            .request(&f.backend, Duration::from_secs(5));
                        let h2 = ctx
                            .mail(BackendMul { val: 3, factor: 10 })
                            .urgent()
                            .request(&f.backend, Duration::from_secs(5));
                        let h3 = ctx
                            .mail(BackendMul { val: 4, factor: 10 })
                            .request(&f.backend, Duration::from_secs(5));
                        // Receive out-of-order (3, 1, 2) to prove PendingTable demux!
                        let r3 = h3.receive();
                        let r1 = h1.receive();
                        let r2 = h2.receive();
                        let _ = f.out.send((r1, r2, r3));
                    }
                    BlockingProtoBlockingMessage::Interruptible(req) => {
                        let handle = ctx
                            .mail(SlowReq { gate: req.gate })
                            .request(&req.backend, Timeout::Infinite);
                        req.started.notify_one();
                        let res = handle.receive();
                        let _ = req.out.send(res);
                    }
                    BlockingProtoBlockingMessage::LinkPeer(peer) => {
                        ctx.link(&peer);
                        self.log.push("linked");
                    }
                    BlockingProtoBlockingMessage::WatchPeer(peer) => {
                        let _ = ctx.monitor(&peer);
                        self.log.push("watched");
                    }
                    BlockingProtoBlockingMessage::SetTrapExit(trap) => {
                        ctx.set_trap_exit(trap);
                        self.log.push(format!("trap:{trap}"));
                    }
                    BlockingProtoBlockingMessage::QuitWith(reason) => {
                        ctx.quit(reason);
                    }
                    BlockingProtoBlockingMessage::Boom => {
                        panic!("blocking run exploded");
                    }
                },
                BlockingEvent::WatchedDown(down) => {
                    self.log.push(format!("down:{}", down.reason));
                }
                BlockingEvent::LinkedDown(exit) => {
                    self.log.push(format!("linked_down:{}", exit.reason));
                }
                BlockingEvent::NodeDown(nd) => {
                    self.log.push(format!("node_down:{}", nd.node_id));
                }
                BlockingEvent::Stop(reason) => {
                    self.log.push(format!("stop:{reason}"));
                    break;
                }
            }
        }
    }

    fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
        self.log.push(format!("on_exit:{reason}"));
        self.log.exits.lock().unwrap().push(reason);
        self.log.exited.store(true, Ordering::SeqCst);
        self.log.exit_notify.notify_waiters();
    }
}

// ── Async Caller Helper to Send Requests to BlockingActor ────────────────────

#[derive(Debug)]
struct AskBlockingAdd {
    worker: ActorRef<BlockingProto>,
    a: i64,
    b: i64,
    drop_me: bool,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.blocking.asker", async)]
enum AskerProto {
    Ask(AskBlockingAdd),
}

struct AskerActor;
impl Actor for AskerActor {
    type Protocol = AskerProto;
}
impl AskerProtoHandler for AskerActor {
    async fn handle_ask(&mut self, ctx: &mut Context<Self>, msg: AskBlockingAdd) {
        let res = if msg.drop_me {
            ctx.mail(DropReq)
                .request(&msg.worker, Duration::from_secs(5))
                .await
        } else {
            ctx.mail(AddReq { a: msg.a, b: msg.b })
                .request(&msg.worker, Duration::from_secs(5))
                .await
        };
        let _ = msg.out.send(res);
    }
}

// ── S15 Tests ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn blocking_actor_runs_on_dedicated_os_thread_handles_requests_broadcast_and_timeout() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let log = BlockingLog::default();
    let timeout_hits = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));

    let worker = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Ok,
                use_timeout_receive: Some(Duration::from_millis(15)),
                timeout_hits: Arc::clone(&timeout_hits),
                dropped_flag: Some(Arc::clone(&dropped)),
                log: log.clone(),
            },
            BlockingOptions::default()
                .with_thread_name("my-custom-blocking-worker")
                .with_stack_size(2 * 1024 * 1024),
        )
        .await
        .unwrap();

    assert_eq!(
        log.thread_name.lock().unwrap().as_deref(),
        Some("my-custom-blocking-worker")
    );

    // Let receive_timeout hit at least twice (verifying ACTIVE_BIT is restored after timeout!)
    let deadline = Instant::now() + Duration::from_secs(2);
    while timeout_hits.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(timeout_hits.load(Ordering::SeqCst) >= 2);
    assert!(!log.exited.load(Ordering::SeqCst));

    // Send a request from an Event Actor to the BlockingActor!
    let asker = sys.spawn_ready(AskerActor).await.unwrap();
    let (tx, rx) = oneshot::channel();
    anon_mail(AskBlockingAdd {
        worker: worker.clone(),
        a: 19,
        b: 23,
        drop_me: false,
        out: tx,
    })
    .send(&asker)
    .unwrap();
    assert_eq!(rx.await.unwrap(), Ok(42));
    assert_eq!(*log.senders.lock().unwrap(), vec![Some(asker.addr())]);

    // Dropped ResponsePromise inside BlockingActor automatically bounces BrokenPromise!
    let (drop_tx, drop_rx) = oneshot::channel();
    anon_mail(AskBlockingAdd {
        worker: worker.clone(),
        a: 0,
        b: 0,
        drop_me: true,
        out: drop_tx,
    })
    .send(&asker)
    .unwrap();
    assert_eq!(drop_rx.await.unwrap(), Err(RequestError::BrokenPromise));

    // Send a non-Clone #[broadcast] message (Shared<NonCloneTick>) + priority ordering
    anon_mail(NonCloneTick { seq: 777 }).send(&worker).unwrap();
    anon_mail(Note(1)).send(&worker).unwrap();

    // Wait for Tick + Note to be processed, then drop last ActorRef -> Unreachable GC!
    let deadline = Instant::now() + Duration::from_secs(2);
    while !log.events.lock().unwrap().iter().any(|e| e == "note:1") && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(log.events.lock().unwrap().iter().any(|e| e == "tick:777"));

    drop(worker);
    assert_eq!(log.wait_exit().await, ExitReason::Unreachable);

    let deadline = Instant::now() + Duration::from_secs(2);
    while (!dropped.load(Ordering::SeqCst) || sys.active_actor_count() > 1)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(dropped.load(Ordering::SeqCst));

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocking_actor_on_start_failures_skip_run_and_invoke_on_exit_once() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. on_start returns Err
    let log1 = BlockingLog::default();
    let err1 = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Fail(ActorError::new(ErrorCode::InvalidArgument)),
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: log1.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err1.reason,
        ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument))
    );
    assert_eq!(
        *log1.events.lock().unwrap(),
        vec!["on_start", "on_exit:failed (invalid argument)"]
    );

    // 2. on_start calls ctx.quit
    let log2 = BlockingLog::default();
    let err2 = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Quit(ExitReason::Normal),
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: log2.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err2.reason, ExitReason::Normal);
    assert_eq!(
        *log2.events.lock().unwrap(),
        vec!["on_start", "on_exit:normal"]
    );

    // 3. on_start panics
    let log3 = BlockingLog::default();
    let err3 = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Panic("blocking init panic"),
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: log3.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err3.reason, ExitReason::Panic(_)));
    assert_eq!(log3.exits.lock().unwrap().len(), 1);
    assert!(!log3.events.lock().unwrap().iter().any(|e| e == "run:enter"));

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocking_request_handle_fanout_preserves_business_messages_and_interrupts_on_kill_or_link()
{
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let backend = sys.spawn_ready(EventBackendActor).await.unwrap();
    let log = BlockingLog::default();

    let worker = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Ok,
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: log.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap();

    // 1. Concurrent 3-way fanout received out-of-order while Note(88) arrives in mailbox!
    let (fan_tx, fan_rx) = oneshot::channel();
    anon_mail(FanoutReq {
        backend: backend.clone(),
        out: fan_tx,
    })
    .send(&worker)
    .unwrap();
    anon_mail(Note(88)).send(&worker).unwrap();

    assert_eq!(fan_rx.await.unwrap(), (Ok(20), Ok(30), Ok(40)));
    // Business message Note(88) MUST still be delivered by the next ctx.receive()!
    let deadline = Instant::now() + Duration::from_secs(2);
    while !log.events.lock().unwrap().iter().any(|e| e == "note:88") && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // 2. Kill immediately interrupts a blocked `BlockingRequestHandle::receive()`!
    let (_gate_tx, gate_rx) = oneshot::channel::<i64>();
    let started = Arc::new(Notify::new());
    let (int_tx, int_rx) = oneshot::channel();
    anon_mail(InterruptibleReq {
        backend: backend.clone(),
        gate: gate_rx,
        started: Arc::clone(&started),
        out: int_tx,
    })
    .send(&worker)
    .unwrap();
    started.notified().await;

    let t0 = Instant::now();
    worker.kill();
    assert_eq!(int_rx.await.unwrap(), Err(RequestError::SystemShutdown));
    assert_eq!(log.wait_exit().await, ExitReason::Kill);
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert_eq!(sys.active_pending_requests(), 0);

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocking_actor_default_trap_exit_false_vs_true_and_graceful_shutdown() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Default trap_exit = false: normal linked exit ignored, abnormal linked exit -> Stop(Panic)!
    let log1 = BlockingLog::default();
    let w1 = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Ok,
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: log1.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap();

    let normal_peer = sys.spawn_ready(EventBackendActor).await.unwrap();
    anon_mail(BlockingProto::LinkPeer(normal_peer.clone()))
        .send(&w1)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !log1.events.lock().unwrap().iter().any(|e| e == "linked") && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let normal_peer_addr = normal_peer.addr();
    anon_mail(EventBackendProto::QuitNormal)
        .send(&normal_peer)
        .unwrap();
    sys.wait_actor_done(normal_peer_addr).await;
    assert!(!log1.exited.load(Ordering::SeqCst));

    let crash_peer = sys.spawn_ready(EventBackendActor).await.unwrap();
    anon_mail(BlockingProto::LinkPeer(crash_peer.clone()))
        .send(&w1)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while log1
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.as_str() == "linked")
        .count()
        < 2
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    anon_mail(EventBackendProto::Crash)
        .send(&crash_peer)
        .unwrap();
    assert!(matches!(log1.wait_exit().await, ExitReason::Panic(_)));

    // 2. set_trap_exit(true): receives BlockingEvent::LinkedDown(exit) and stays alive until shutdown!
    let log2 = BlockingLog::default();
    let w2 = sys
        .spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Ok,
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: log2.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap();

    let crash_peer2 = sys.spawn_ready(EventBackendActor).await.unwrap();
    anon_mail(BlockingProto::SetTrapExit(true))
        .send(&w2)
        .unwrap();
    anon_mail(BlockingProto::LinkPeer(crash_peer2.clone()))
        .send(&w2)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !log2.events.lock().unwrap().iter().any(|e| e == "linked") && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    anon_mail(EventBackendProto::Crash)
        .send(&crash_peer2)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !log2
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e.starts_with("linked_down:"))
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(!log2.exited.load(Ordering::SeqCst));

    // Graceful system shutdown stops w2 cleanly with ExitReason::UserShutdown!
    sys.shutdown().await.unwrap();
    assert_eq!(log2.wait_exit().await, ExitReason::UserShutdown);
}

// ── S16 Tests: Sharded AsyncClient, ScopedActor, and 3-arg sync_request ──────

#[tokio::test]
async fn async_client_sharded_fanout_group_quota_monitor_and_router_cleanup() {
    fn assert_send_sync_clone<T: Clone + Send + Sync>() {}
    assert_send_sync_clone::<AsyncClient>();

    let sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 2,
        ..Default::default()
    })
    .unwrap();
    let backend = sys.spawn_ready(EventBackendActor).await.unwrap();

    let client = sys.async_client();
    let shards = client.shard_count();
    assert!(shards.is_power_of_two() && (8..=64).contains(&shards));
    assert!(client.is_router_alive());

    // 1. Concurrent fan-out across cloned handles sharing one ActorAddr
    let c2 = client.clone();
    assert_eq!(client.addr(), c2.addr());
    let sem = Arc::new(tokio::sync::Semaphore::new(2));
    let mut handles = Vec::new();
    for i in 1..=16i64 {
        let c = client.clone();
        let b = backend.clone();
        let sem_c = Arc::clone(&sem);
        handles.push(tokio::spawn(async move {
            let _permit = sem_c.acquire().await.unwrap();
            let reply = c
                .mail(BackendMul { val: i, factor: 10 })
                .request(&b, Duration::from_secs(2))
                .await
                .unwrap();
            assert_eq!(reply, i * 10);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // 2. Shared 2-slot group quota across clones (requests + monitors share quota!)
    let (_g1_tx, g1_rx) = oneshot::channel::<i64>();
    let f1 = client
        .mail(SlowReq { gate: g1_rx })
        .request(&backend, Timeout::Infinite);
    // 2nd slot consumed by a monitor on clone `c2`!
    let mid = c2.monitor(&backend);
    // 3rd request on `client` MUST fail immediately with TooManyPendingRequests!
    let (_g3_tx, g3_rx) = oneshot::channel::<i64>();
    let err = client
        .mail(SlowReq { gate: g3_rx })
        .request(&backend, Timeout::Infinite)
        .await
        .unwrap_err();
    assert_eq!(err, RequestError::TooManyPendingRequests);

    // A 2nd monitor while full also surfaces TooManyPendingRequests on wait_down!
    let overflow_mid = client.monitor(&backend);
    assert_eq!(
        client.wait_down(overflow_mid).await.unwrap_err(),
        RequestError::TooManyPendingRequests
    );

    // Dropping f1 and demonitoring `mid` immediately frees BOTH quota slots!
    drop(f1);
    c2.demonitor(mid);
    assert_eq!(sys.active_pending_requests(), 0);

    // 3. `monitor` + `wait_down` and `monitor_node` + `wait_node_down`
    let ephemeral = sys.spawn_ready(EventBackendActor).await.unwrap();
    let watch_id = client.monitor(&ephemeral);
    anon_mail(EventBackendProto::QuitNormal)
        .send(&ephemeral)
        .unwrap();
    let down = client.wait_down(watch_id).await.unwrap();
    assert_eq!(down.source, ephemeral.addr());
    assert_eq!(down.reason, ExitReason::Normal);
    assert_eq!(down.monitor_id, watch_id);

    let remote_nid = client.monitor_node(NodeId(999_999));
    let nd = client.wait_node_down(remote_nid).await.unwrap();
    assert_eq!(nd.node_id, NodeId(999_999));
    assert_eq!(nd.error.code, ErrorCode::NoRouteToReceivingNode);

    // 4. `'static + Send` ClientRequestFuture outlives dropped AsyncClient handles,
    //    and once the future resolves, the response-router stops automatically!
    let (gate_tx, gate_rx) = oneshot::channel::<i64>();
    let detached_fut = client
        .mail(SlowReq { gate: gate_rx })
        .request(&backend, Duration::from_secs(5));
    drop(c2);
    drop(client);

    // Deliver reply AFTER all AsyncClient handles have dropped!
    gate_tx.send(555).unwrap();
    assert_eq!(detached_fut.await, Ok(555));
    assert_eq!(sys.active_pending_requests(), 0);

    // 5. High-concurrency multi-task fan-out on a normal-quota client
    let sys2 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let b2 = sys2.spawn_ready(EventBackendActor).await.unwrap();
    let big_client = sys2.async_client();
    let mut join_handles = Vec::new();
    for i in 0..64i64 {
        let c = big_client.clone();
        let target = b2.clone();
        join_handles.push(tokio::spawn(async move {
            c.mail(BackendMul { val: i, factor: 3 })
                .request(&target, Duration::from_secs(5))
                .await
                .unwrap()
        }));
    }
    for (i, jh) in join_handles.into_iter().enumerate() {
        assert_eq!(jh.await.unwrap(), (i as i64) * 3);
    }
    assert_eq!(sys2.active_pending_requests(), 0);
    drop(big_client);

    sys.shutdown().await.unwrap();
    sys2.shutdown().await.unwrap();
}

#[test]
fn scoped_actor_and_sync_request_work_from_synchronous_threads_without_extra_threads() {
    // Run completely outside Tokio (`Owned` ActorSystem mode)!
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    assert!(sys.is_owned_runtime());

    let backend = sys.block_on(sys.spawn_ready(EventBackendActor)).unwrap();
    let worker_log = BlockingLog::default();
    let worker = sys
        .block_on(sys.spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Ok,
                use_timeout_receive: None,
                timeout_hits: Arc::new(AtomicUsize::new(0)),
                dropped_flag: None,
                log: worker_log.clone(),
            },
            BlockingOptions::default(),
        ))
        .unwrap();

    // 1. ScopedActor concurrent fan-out received out-of-order + attributed sender
    {
        let scoped = sys.scoped();
        let h1 = scoped
            .mail(BackendMul { val: 5, factor: 2 })
            .request(&backend, Duration::from_secs(5));
        let h2 = scoped
            .mail(BackendMul { val: 6, factor: 2 })
            .urgent()
            .request(&backend, Duration::from_secs(5));
        let h3 = scoped
            .mail(AddReq { a: 100, b: 23 })
            .request(&worker, Duration::from_secs(5));

        assert_eq!(h3.receive(), Ok(123));
        assert_eq!(h2.receive(), Ok(12));
        assert_eq!(h1.receive(), Ok(10));
        assert_eq!(
            *worker_log.senders.lock().unwrap(),
            vec![Some(scoped.addr())]
        );

        // 2. ScopedActor monitor + wait_down_timeout -> Timeout, then wait_down -> Ok(Down)
        let ephemeral = sys.block_on(sys.spawn_ready(EventBackendActor)).unwrap();
        let mid = scoped.monitor(&ephemeral);
        assert_eq!(
            scoped.wait_down_timeout(mid, Duration::from_millis(15)),
            Err(RequestError::Timeout)
        );
        scoped
            .mail(EventBackendProto::QuitNormal)
            .send(&ephemeral)
            .unwrap();
        let down = scoped.wait_down(mid).unwrap();
        assert_eq!(down.source, ephemeral.addr());
        assert_eq!(down.reason, ExitReason::Normal);

        // 3. ScopedActor monitor_node + wait_node_down
        let nid = scoped.monitor_node(NodeId(4242));
        let nd = scoped.wait_node_down(nid).unwrap();
        assert_eq!(nd.node_id, NodeId(4242));
        assert_eq!(nd.error.code, ErrorCode::NoRouteToReceivingNode);

        // Leave an active monitor unawaited -> Drop must clean it up & release quota!
        let _dangling = scoped.monitor(&backend);
        assert_eq!(sys.active_pending_requests(), 1);
    }
    assert_eq!(sys.active_pending_requests(), 0);

    // 4. Three-argument free function `sync_request(&who, msg, timeout)` (no &ActorSystem!)
    assert_eq!(
        sync_request(
            &backend,
            BackendMul { val: 7, factor: 9 },
            Duration::from_secs(5)
        ),
        Ok(63)
    );
    assert_eq!(
        sync_request(&worker, AddReq { a: 40, b: 2 }, Duration::from_secs(5)),
        Ok(42)
    );
    assert_eq!(sys.active_pending_requests(), 0);

    sys.shutdown_blocking().unwrap();
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn sync_request_inside_event_actor_trips_debug_guard() {
    #[derive(Debug, Protocol)]
    #[protocol(name = "test.blocking.misuse")]
    enum MisuseProto {
        CallSync(ActorRef<EventBackendProto>),
    }

    struct MisuseActor {
        exit_tx: Option<oneshot::Sender<ExitReason>>,
    }

    impl Actor for MisuseActor {
        type Protocol = MisuseProto;

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            if let Some(tx) = self.exit_tx.take() {
                let _ = tx.send(reason);
            }
        }
    }

    impl MisuseProtoHandler for MisuseActor {
        fn handle_call_sync(
            &mut self,
            _ctx: &mut Context<Self>,
            target: ActorRef<EventBackendProto>,
        ) {
            // Forbidden inside Event Actor -> debug_assert! panics and actor exits with Panic!
            let _ = sync_request(
                &target,
                BackendMul { val: 1, factor: 2 },
                Duration::from_secs(1),
            );
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let backend = sys.spawn_ready(EventBackendActor).await.unwrap();
    let (tx, rx) = oneshot::channel();
    let bad = sys
        .spawn_ready(MisuseActor { exit_tx: Some(tx) })
        .await
        .unwrap();

    anon_mail(MisuseProto::CallSync(backend))
        .send(&bad)
        .unwrap();
    let reason = rx.await.unwrap();
    match reason {
        ExitReason::Panic(p) => {
            let msg = p.summary.unwrap_or_default();
            assert!(
                msg.contains("sync_request"),
                "expected debug guard panic mentioning sync_request, got: {msg}"
            );
        }
        other => panic!("expected ExitReason::Panic from debug guard, got {other:?}"),
    }

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn s33_drop_auto_shutdown_reaps_blocking_threads_and_wakes_external_wait_down() {
    // 1. Dropping last external ActorSystem while Event + Blocking actors + AsyncClient + ScopedActor
    //    all exist must auto-trigger graceful shutdown, exit all actors, and reap blocking OS threads.
    let event_exit = Arc::new(AtomicBool::new(false));
    let blocking_exit = Arc::new(AtomicBool::new(false));
    let (sys_sig, client, scoped_thread) = {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let sig = sys.shutdown_signal();

        // Spawn & exit 10 short-lived blocking actors to exercise opportunistic JoinHandle reaping.
        for _ in 0..10 {
            let short_log = BlockingLog::default();
            let b = sys
                .spawn_blocking_ready(
                    TestBlockingActor {
                        start_mode: BlockingStartMode::Ok,
                        use_timeout_receive: None,
                        timeout_hits: Arc::new(AtomicUsize::new(0)),
                        dropped_flag: None,
                        log: short_log.clone(),
                    },
                    BlockingOptions::default(),
                )
                .await
                .unwrap();
            anon_mail(BlockingProto::QuitWith(ExitReason::Normal))
                .send(&b)
                .unwrap();
            let _ = short_log.wait_exit().await;
        }

        let event_exit_c = Arc::clone(&event_exit);
        #[derive(Debug, Protocol)]
        #[protocol(name = "test.s33.watch_shutdown")]
        enum WatchShutdownProto {
            Ping,
        }
        struct WatchShutdown(Arc<AtomicBool>);
        impl Actor for WatchShutdown {
            type Protocol = WatchShutdownProto;
            fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        impl WatchShutdownProtoHandler for WatchShutdown {
            fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
        }
        let _ev = sys.spawn_ready(WatchShutdown(event_exit_c)).await.unwrap();
        anon_mail(WatchShutdownProto::Ping).send(&_ev).unwrap();

        let _blk = sys
            .spawn_blocking_ready(
                TestBlockingActor {
                    start_mode: BlockingStartMode::Ok,
                    use_timeout_receive: None,
                    timeout_hits: Arc::new(AtomicUsize::new(0)),
                    dropped_flag: Some(Arc::clone(&blocking_exit)),
                    log: BlockingLog::default(),
                },
                BlockingOptions::default(),
            )
            .await
            .unwrap();

        let client = sys.async_client();
        let local_node = sys.node_id();
        let scoped = sys.scoped();
        let scoped_thread = tokio::task::spawn_blocking(move || {
            let nid = scoped.monitor_node(local_node);
            scoped.wait_node_down(nid)
        });
        // Give the blocking thread a moment to park inside `wait_node_down(local_node)`.
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Drop `sys` WITHOUT calling `sys.shutdown().await`!
        // `client`, `scoped`, `_ev`, and `_blk` only hold internal views, so Drop triggers shutdown!
        (sig, client, scoped_thread)
    };

    let mut sig = sys_sig;
    sig.wait().await;
    // ScopedActor waiting on local_node MUST wake immediately with SystemShutdown!
    assert_eq!(
        scoped_thread.await.unwrap(),
        Err(RequestError::SystemShutdown)
    );
    // AsyncClient monitoring local_node MUST also return SystemShutdown without hanging!
    let local_nid = client.monitor_node(client.addr().node_id);
    assert_eq!(
        client.wait_node_down(local_nid).await,
        Err(RequestError::SystemShutdown)
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    while (!event_exit.load(Ordering::SeqCst) || !blocking_exit.load(Ordering::SeqCst))
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(event_exit.load(Ordering::SeqCst));
    assert!(blocking_exit.load(Ordering::SeqCst));
    drop(client);

    // 2. Normal actor monitored by AsyncClient & ScopedActor during graceful shutdown STILL
    //    delivers `Ok(Down(UserShutdown))`, while a stuck actor wakes both with `SystemShutdown`!
    let sys2 = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_millis(120),
        ..Default::default()
    })
    .unwrap();
    let normal_actor = sys2.spawn_ready(EventBackendActor).await.unwrap();

    // Stuck BlockingActor that sleeps 350ms ignoring UserShutdown/Kill past shutdown_timeout (120ms).
    let (stuck_release_tx, stuck_release_rx) = std::sync::mpsc::channel::<()>();
    struct StuckBlockingActor(Option<std::sync::mpsc::Receiver<()>>);
    impl BlockingActor for StuckBlockingActor {
        type Protocol = EventBackendProto;
        fn run(&mut self, _ctx: &mut BlockingCtx<Self>) {
            if let Some(rx) = self.0.take() {
                let _ = rx.recv_timeout(Duration::from_secs(2));
            }
        }
    }
    let stuck_actor = sys2
        .spawn_blocking_ready(
            StuckBlockingActor(Some(stuck_release_rx)),
            BlockingOptions::default(),
        )
        .await
        .unwrap();
    let stuck_addr = stuck_actor.addr();

    let client2 = sys2.async_client();
    let ac_normal_mon = client2.monitor(&normal_actor);
    let ac_stuck_mon = client2.monitor(&stuck_actor);
    let ac_local_node_mon = client2.monitor_node(sys2.node_id());

    let scoped2 = sys2.scoped();
    let (scoped_armed_tx, scoped_armed_rx) = oneshot::channel();
    let scoped_handle = tokio::task::spawn_blocking(move || {
        let sc_normal_mon = scoped2.monitor(&normal_actor);
        let sc_stuck_mon = scoped2.monitor(&stuck_actor);
        let _ = scoped_armed_tx.send(());
        let normal_res = scoped2.wait_down(sc_normal_mon);
        let stuck_res = scoped2.wait_down(sc_stuck_mon);
        (normal_res, stuck_res)
    });
    tokio::time::timeout(Duration::from_secs(5), scoped_armed_rx)
        .await
        .expect("timed out waiting for ScopedActor to register monitors")
        .unwrap();

    let ac_normal_fut = tokio::spawn({
        let c = client2.clone();
        async move { c.wait_down(ac_normal_mon).await }
    });
    let ac_stuck_fut = tokio::spawn({
        let c = client2.clone();
        async move { c.wait_down(ac_stuck_mon).await }
    });
    let ac_local_fut = tokio::spawn({
        let c = client2.clone();
        async move { c.wait_node_down(ac_local_node_mon).await }
    });
    tokio::task::yield_now().await;

    let shutdown_err = sys2.shutdown().await.unwrap_err();
    assert!(matches!(
        shutdown_err,
        raf::ShutdownError::Timeout { ref remaining_actors } if remaining_actors.contains(&stuck_addr)
    ));

    // Normal actor drained cleanly -> `Ok(Down(UserShutdown))`!
    let ac_normal_down = ac_normal_fut.await.unwrap().unwrap();
    assert_eq!(ac_normal_down.reason, ExitReason::UserShutdown);
    // Stuck actor & local node monitor MUST immediately wake with `Err(SystemShutdown)`!
    assert_eq!(
        ac_stuck_fut.await.unwrap(),
        Err(RequestError::SystemShutdown)
    );
    assert_eq!(
        ac_local_fut.await.unwrap(),
        Err(RequestError::SystemShutdown)
    );

    let (sc_normal_res, sc_stuck_res) = scoped_handle.await.unwrap();
    assert_eq!(sc_normal_res.unwrap().reason, ExitReason::UserShutdown);
    assert_eq!(sc_stuck_res, Err(RequestError::SystemShutdown));
    assert_eq!(sys2.active_pending_requests(), 0);

    // Release the stuck thread cleanly so test exits with zero background threads.
    let _ = stuck_release_tx.send(());
}

#[cfg(feature = "test-util")]
#[test]
fn s36_blocking_ctx_receive_timeout_advances_deterministically_with_mock_clock() {
    let ts = raf::test_util::TestSystem::new();
    let mock_clock = Arc::clone(ts.clock());
    let timeout_hits = Arc::new(AtomicUsize::new(0));
    let log = BlockingLog::default();

    // BlockingActor waiting up to 1 VIRTUAL HOUR per receive_timeout!
    let worker = ts
        .block_on(ts.system().spawn_blocking_ready(
            TestBlockingActor {
                start_mode: BlockingStartMode::Ok,
                use_timeout_receive: Some(Duration::from_secs(3600)),
                timeout_hits: Arc::clone(&timeout_hits),
                dropped_flag: None,
                log: log.clone(),
            },
            BlockingOptions::default(),
        ))
        .unwrap();

    // Wait for the blocking actor thread to arm its 1-hour virtual timer on MockClock.
    let wait_armed = |expected: usize| {
        let dl = Instant::now() + Duration::from_secs(5);
        while mock_clock.pending_timers() < expected && Instant::now() < dl {
            std::thread::yield_now();
        }
        assert!(
            mock_clock.pending_timers() >= expected,
            "blocking actor did not arm MockClock timer in time"
        );
    };

    wait_armed(1);

    // 1. Advancing 30 virtual minutes (< 1 hour) must NOT trigger timeout!
    assert_eq!(mock_clock.advance(Duration::from_secs(1800)), 0);
    std::thread::yield_now();
    assert_eq!(timeout_hits.load(Ordering::SeqCst), 0);
    assert_eq!(mock_clock.pending_timers(), 1);

    // 2. Advancing another 30 virtual minutes reaches 1 hour -> wakes OS thread immediately!
    let t0 = Instant::now();
    assert_eq!(mock_clock.advance(Duration::from_secs(1800)), 1);
    let dl = Instant::now() + Duration::from_secs(5);
    while timeout_hits.load(Ordering::SeqCst) < 1 && Instant::now() < dl {
        std::thread::yield_now();
    }
    assert_eq!(timeout_hits.load(Ordering::SeqCst), 1);
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "1-hour virtual timeout must complete without real sleep"
    );

    // 3. Re-armed for a second 1-hour wait: delivering a real request wakes early & cancels timer!
    wait_armed(1);
    let sum = sync_request(&worker, AddReq { a: 19, b: 23 }, Duration::from_secs(10)).unwrap();
    assert_eq!(sum, 42);
    assert_eq!(timeout_hits.load(Ordering::SeqCst), 1);

    // 4. Graceful shutdown wakes the 1-hour parked blocking actor immediately!
    wait_armed(1);
    let t_sd = Instant::now();
    ts.shutdown().unwrap();
    assert!(
        t_sd.elapsed() < Duration::from_secs(5),
        "shutdown must wake BlockingActor parked on 1-hour MockClock receive_timeout"
    );
    assert_eq!(mock_clock.pending_timers(), 0);
}

#[cfg(feature = "test-util")]
#[test]
fn paused_test_system_shutdown_waits_for_os_thread_blocking_actor_and_enforces_real_timeout() {
    use std::sync::mpsc;

    struct SlowExitBlocking {
        exit_delay: Duration,
        exited: Arc<AtomicBool>,
    }

    impl BlockingActor for SlowExitBlocking {
        type Protocol = BlockingProto;

        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            loop {
                match ctx.receive() {
                    BlockingEvent::Stop(_) => break,
                    BlockingEvent::Message(_)
                    | BlockingEvent::WatchedDown(_)
                    | BlockingEvent::LinkedDown(_)
                    | BlockingEvent::NodeDown(_) => {}
                }
            }
        }

        fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, _reason: ExitReason) {
            std::thread::sleep(self.exit_delay);
            self.exited.store(true, Ordering::SeqCst);
        }
    }

    // 1. A BlockingActor taking 30ms of real wall-clock time in `on_exit` on a
    //    `start_paused(true)` `TestSystem` must NOT prematurely hit `ShutdownError::Timeout`
    //    due to Tokio paused-time auto-advancing `shutdown_timeout` in microseconds.
    let ts1 = raf::test_util::TestSystem::new();
    let exited = Arc::new(AtomicBool::new(false));
    let _worker = ts1
        .block_on(ts1.system().spawn_blocking_ready(
            SlowExitBlocking {
                exit_delay: Duration::from_millis(30),
                exited: Arc::clone(&exited),
            },
            BlockingOptions::default(),
        ))
        .unwrap();
    ts1.shutdown()
        .expect("paused TestSystem shutdown must wait real wall-clock time for BlockingActor");
    assert!(exited.load(Ordering::SeqCst));

    // 2. A genuinely wedged BlockingActor on `TestSystem` still obeys `shutdown_timeout`
    //    in real wall-clock time and returns `ShutdownError::Timeout`.
    struct WedgedBlocking {
        release: mpsc::Receiver<()>,
    }

    impl BlockingActor for WedgedBlocking {
        type Protocol = BlockingProto;

        fn run(&mut self, _ctx: &mut BlockingCtx<Self>) {
            let _ = self.release.recv();
        }
    }

    let (release_tx, release_rx) = mpsc::channel();
    let ts2 = raf::test_util::TestSystem::with_config(ActorSystemConfig {
        shutdown_timeout: Duration::from_millis(60),
        ..Default::default()
    })
    .unwrap();
    let wedged = ts2
        .block_on(ts2.system().spawn_blocking_ready(
            WedgedBlocking {
                release: release_rx,
            },
            BlockingOptions::default(),
        ))
        .unwrap();
    let wedged_addr = wedged.addr();
    let t0 = Instant::now();
    let err = ts2
        .shutdown()
        .expect_err("wedged BlockingActor must time out on TestSystem shutdown");
    assert!(
        t0.elapsed() >= Duration::from_millis(50),
        "paused TestSystem shutdown must honor real shutdown_timeout before timing out wedged BlockingActor"
    );
    assert!(matches!(
        err,
        raf::ShutdownError::Timeout { ref remaining_actors } if remaining_actors.contains(&wedged_addr)
    ));
    let _ = release_tx.send(());
}

// ── S43: BlockingFanOutRequest for BlockingCtx & ScopedActor ─────────────────

#[test]
fn s43_blocking_fan_out_request_for_blocking_ctx_and_scoped_actor() {
    use raf::RequestRecipient;

    #[derive(Debug, Clone)]
    struct ReplicaRead(u32);

    #[derive(Debug, Protocol)]
    #[protocol(name = "s43.blocking.replica", async)]
    enum ReplicaProto {
        #[request(reply = u32, deferred)]
        Read(ReplicaRead),
    }

    enum ReplicaBehavior {
        Immediate(u32),
        Delayed { delay: Duration, val: u32 },
        Fail,
        Hang(Arc<tokio::sync::Notify>),
    }

    struct ReplicaActor {
        behavior: ReplicaBehavior,
        hits: Arc<AtomicUsize>,
    }

    impl Actor for ReplicaActor {
        type Protocol = ReplicaProto;
    }

    impl ReplicaProtoHandler for ReplicaActor {
        async fn handle_read(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: ReplicaRead,
            promise: ResponsePromise<u32>,
        ) {
            self.hits.fetch_add(1, Ordering::SeqCst);
            match &self.behavior {
                ReplicaBehavior::Immediate(bias) => promise.deliver(msg.0 + *bias),
                ReplicaBehavior::Delayed { delay, val } => {
                    tokio::time::sleep(*delay).await;
                    promise.deliver(msg.0 + *val);
                }
                ReplicaBehavior::Fail => promise.fail(ActorError::new(ErrorCode::InvalidArgument)),
                ReplicaBehavior::Hang(gate) => {
                    gate.notified().await;
                    promise.deliver(999);
                }
            }
        }
    }

    #[derive(Debug)]
    struct RunBlockingFanOut {
        ordered: Vec<RequestRecipient<ReplicaRead, u32>>,
        fail_fast: Vec<RequestRecipient<ReplicaRead, u32>>,
        hedged: Vec<RequestRecipient<ReplicaRead, u32>>,
        hang_pair: Vec<RequestRecipient<ReplicaRead, u32>>,
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "s43.blocking.coordinator")]
    enum CoordProto {
        #[request(reply = (Vec<u32>, u32, usize))]
        Run(RunBlockingFanOut),
    }

    struct CoordBlockingActor;
    impl BlockingActor for CoordBlockingActor {
        type Protocol = CoordProto;

        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            while let BlockingEvent::Message(msg) = ctx.receive() {
                match msg {
                    CoordProtoBlockingMessage::Run(cmd, reply) => {
                        // 1. select_all preserves order
                        let all = ctx
                            .mail(ReplicaRead(10))
                            .fan_out_request(&cmd.ordered, Duration::from_secs(3))
                            .select_all()
                            .unwrap();
                        assert_eq!(ctx.active_pending_requests(), 0);

                        // 2. select_all fail-fast
                        let ff = ctx
                            .mail(ReplicaRead(10))
                            .fan_out_request(&cmd.fail_fast, Duration::from_secs(30))
                            .select_all();
                        assert!(matches!(
                            ff,
                            Err(RequestError::Failed(ref e)) if e.code == ErrorCode::InvalidArgument
                        ));
                        assert_eq!(ctx.active_pending_requests(), 0);

                        // 3. select_any hedged read wins immediately & cancels slow replica
                        let winner = ctx
                            .mail(ReplicaRead(10))
                            .fan_out_request(&cmd.hedged, Duration::from_secs(30))
                            .select_any()
                            .unwrap();
                        assert_eq!(ctx.active_pending_requests(), 0);

                        // 4. Drop cleanup releases all pending slots
                        let unconsumed = ctx
                            .mail(ReplicaRead(1))
                            .fan_out_request(&cmd.hang_pair, Duration::from_secs(30));
                        assert_eq!(ctx.active_pending_requests(), 2);
                        drop(unconsumed);
                        let after_drop = ctx.active_pending_requests();

                        reply.deliver((all, winner, after_drop));
                    }
                }
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let r0 = sys
        .block_on(sys.spawn_ready(ReplicaActor {
            behavior: ReplicaBehavior::Delayed {
                delay: Duration::from_millis(25),
                val: 1,
            },
            hits: Arc::new(AtomicUsize::new(0)),
        }))
        .unwrap();
    let r1 = sys
        .block_on(sys.spawn_ready(ReplicaActor {
            behavior: ReplicaBehavior::Immediate(2),
            hits: Arc::new(AtomicUsize::new(0)),
        }))
        .unwrap();
    let r_fail = sys
        .block_on(sys.spawn_ready(ReplicaActor {
            behavior: ReplicaBehavior::Fail,
            hits: Arc::new(AtomicUsize::new(0)),
        }))
        .unwrap();
    let r_hang = sys
        .block_on(sys.spawn_ready(ReplicaActor {
            behavior: ReplicaBehavior::Hang(Arc::clone(&gate)),
            hits: Arc::new(AtomicUsize::new(0)),
        }))
        .unwrap();

    // A. Test ScopedActor blocking fan_out_request (Owned runtime sync thread!).
    {
        let scoped = sys.scoped();
        let empty: &[ActorRef<ReplicaProto>] = &[];
        assert_eq!(
            scoped
                .mail(ReplicaRead(1))
                .fan_out_request(empty, Duration::from_secs(1))
                .select_all(),
            Ok(Vec::new())
        );
        assert_eq!(
            scoped
                .mail(ReplicaRead(1))
                .fan_out_request(empty, Duration::from_secs(1))
                .select_any(),
            Err(RequestError::ReceiverDown)
        );

        let ordered = [r0.clone(), r1.clone()];
        let vals = scoped
            .mail(ReplicaRead(10))
            .fan_out_request(&ordered, Duration::from_secs(3))
            .select_all()
            .unwrap();
        assert_eq!(vals, vec![11, 12]);
        assert_eq!(scoped.active_pending_requests(), 0);

        let t0 = Instant::now();
        let hedged = [r_fail.clone(), r_hang.clone(), r1.clone()];
        let fast = scoped
            .mail(ReplicaRead(10))
            .fan_out_request(&hedged, Duration::from_secs(30))
            .select_any()
            .unwrap();
        assert_eq!(fast, 12);
        assert!(t0.elapsed() < Duration::from_secs(5));
        assert_eq!(scoped.active_pending_requests(), 0);

        // Drop unconsumed handle releases pending quota cleanly.
        let unconsumed = scoped
            .mail(ReplicaRead(1))
            .fan_out_request(&[r_hang.clone(), r_hang.clone()], Duration::from_secs(30));
        assert_eq!(scoped.active_pending_requests(), 2);
        drop(unconsumed);
        assert_eq!(scoped.active_pending_requests(), 0);
    }

    // B. Test BlockingCtx blocking fan_out_request inside dedicated OS-thread BlockingActor.
    let coord = sys
        .block_on(sys.spawn_blocking_ready(CoordBlockingActor, BlockingOptions::default()))
        .unwrap();
    let (all, winner, after_drop) = sync_request(
        &coord,
        RunBlockingFanOut {
            ordered: vec![r0.request_recipient(), r1.request_recipient()],
            fail_fast: vec![r_hang.request_recipient(), r_fail.request_recipient()],
            hedged: vec![
                r_fail.request_recipient(),
                r_hang.request_recipient(),
                r1.request_recipient(),
            ],
            hang_pair: vec![r_hang.request_recipient(), r_hang.request_recipient()],
        },
        Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(all, vec![11, 12]);
    assert_eq!(winner, 12);
    assert_eq!(after_drop, 0);

    // C. Atomic quota rollback on ScopedActor: quota = 2, fan-out across 3 targets -> 0 hits!
    let tiny_sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 2,
        ..Default::default()
    })
    .unwrap();
    let tiny_hits = Arc::new(AtomicUsize::new(0));
    let tiny_rep = tiny_sys
        .block_on(tiny_sys.spawn_ready(ReplicaActor {
            behavior: ReplicaBehavior::Immediate(1),
            hits: Arc::clone(&tiny_hits),
        }))
        .unwrap();
    {
        let scoped = tiny_sys.scoped();
        let err = scoped
            .mail(ReplicaRead(5))
            .fan_out_request(
                &[tiny_rep.clone(), tiny_rep.clone(), tiny_rep.clone()],
                Duration::from_secs(2),
            )
            .select_all()
            .unwrap_err();
        assert_eq!(err, RequestError::TooManyPendingRequests);
        assert_eq!(scoped.active_pending_requests(), 0);
    }
    std::thread::sleep(Duration::from_millis(15));
    assert_eq!(tiny_hits.load(Ordering::SeqCst), 0);
    assert_eq!(tiny_sys.active_pending_requests(), 0);
    drop(tiny_rep);
    tiny_sys.shutdown_blocking().unwrap();

    r_hang.kill();
    gate.notify_waiters();
    assert_eq!(sys.active_pending_requests(), 0);
    drop(coord);
    drop(r0);
    drop(r1);
    drop(r_fail);
    drop(r_hang);
    sys.shutdown_blocking().unwrap();
}
