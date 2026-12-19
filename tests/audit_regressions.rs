//! Targeted regression tests for every bug uncovered during the Miri,
//! SPEC compliance, and C++ CAF 1.1.0 comparative audits.

#![cfg(all(feature = "macros", feature = "remote"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use raf::prelude::*;
use raf::{
    BlockingEvent, BroadcastActor, BroadcastMessage, ConnectConfig, Down, ErrorCode, Exit,
    FactoryOptions, ListenConfig, Multicaster, RequestError, ResponsePromise, anon_mail,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};

// ── Shared Test Protocols ────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WorkReq {
    x: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Tick {
    seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Hold {
    id: u32,
}

#[derive(Protocol, Debug, Serialize, Deserialize)]
#[protocol(name = "raf.audit.worker.v1", remote)]
enum WorkerProto {
    Hold(Hold),
    #[broadcast]
    Tick(Tick),
    #[request(reply = u32)]
    Compute(WorkReq),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ForwardReq {
    x: u32,
    delayed: bool,
}

#[derive(Protocol, Debug, Serialize, Deserialize)]
#[protocol(name = "raf.audit.frontend.v1", remote)]
enum FrontendProto {
    #[request(reply = u32, deferred)]
    Forward(ForwardReq),
}

// ── 1. Bounded Mailbox Never Drops Ordered `Down` or `run_delayed` ───────────

#[derive(Protocol, Debug)]
#[protocol(name = "raf.audit.async_bounded.v1", async)]
enum AsyncBoundedProto {
    Pause,
    Fill,
}

struct AsyncBoundedActor {
    release_gate: Arc<Notify>,
    entered_tx: Option<oneshot::Sender<()>>,
    target_to_watch: ActorRef<WorkerProto>,
    down_seen: Arc<AtomicBool>,
    delayed_ran: Arc<AtomicBool>,
    both_done: Arc<Notify>,
}

impl Actor for AsyncBoundedActor {
    type Protocol = AsyncBoundedProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let _ = ctx.monitor(&self.target_to_watch);
        Ok(())
    }

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, _down: Down) {
        self.down_seen.store(true, Ordering::SeqCst);
        if self.delayed_ran.load(Ordering::SeqCst) {
            self.both_done.notify_one();
        }
    }
}

impl AsyncBoundedProtoHandler for AsyncBoundedActor {
    async fn handle_pause(&mut self, ctx: &mut Context<Self>) {
        let delayed_ran = Arc::clone(&self.delayed_ran);
        let down_seen = Arc::clone(&self.down_seen);
        let both_done = Arc::clone(&self.both_done);
        let _ = ctx.run_delayed(Duration::from_millis(5), move |_actor, _ctx| {
            delayed_ran.store(true, Ordering::SeqCst);
            if down_seen.load(Ordering::SeqCst) {
                both_done.notify_one();
            }
        });
        if let Some(tx) = self.entered_tx.take() {
            let _ = tx.send(());
        }
        self.release_gate.notified().await;
    }

    async fn handle_fill(&mut self, _ctx: &mut Context<Self>) {}
}

struct SimpleWorker {
    drop_counter: Option<Arc<AtomicUsize>>,
}

impl Actor for SimpleWorker {
    type Protocol = WorkerProto;
}

impl Drop for SimpleWorker {
    fn drop(&mut self) {
        if let Some(c) = &self.drop_counter {
            c.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl WorkerProtoHandler for SimpleWorker {
    fn handle_hold(&mut self, _ctx: &mut Context<Self>, _msg: Hold) {}
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, _msg: &Tick) {}
    fn handle_compute(&mut self, _ctx: &mut Context<Self>, req: WorkReq) -> u32 {
        req.x.wrapping_mul(2)
    }
}

#[tokio::test]
async fn bounded_mailbox_full_never_drops_ordered_down_or_run_delayed_and_rejects_zero() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // `Some(0)` capacity MUST fail with InvalidArgument (B13).
    let zero_err = sys
        .spawn_with_capacity(SimpleWorker { drop_counter: None }, Some(0))
        .unwrap_err();
    assert_eq!(zero_err.code, ErrorCode::InvalidArgument);

    let watched = sys.spawn(SimpleWorker { drop_counter: None }).unwrap();
    let release_gate = Arc::new(Notify::new());
    let (entered_tx, entered_rx) = oneshot::channel();
    let down_seen = Arc::new(AtomicBool::new(false));
    let delayed_ran = Arc::new(AtomicBool::new(false));
    let both_done = Arc::new(Notify::new());

    let watcher = sys
        .spawn_ready_with_capacity(
            AsyncBoundedActor {
                release_gate: Arc::clone(&release_gate),
                entered_tx: Some(entered_tx),
                target_to_watch: watched.clone(),
                down_seen: Arc::clone(&down_seen),
                delayed_ran: Arc::clone(&delayed_ran),
                both_done: Arc::clone(&both_done),
            },
            Some(1),
        )
        .await
        .unwrap();

    // Park watcher inside `handle_pause`.
    anon_mail(AsyncBoundedProto::Pause).send(&watcher).unwrap();
    entered_rx.await.unwrap();

    // Fill the bounded(1) business mailbox to 100% capacity!
    anon_mail(AsyncBoundedProto::Fill).send(&watcher).unwrap();
    assert_eq!(
        anon_mail(AsyncBoundedProto::Fill).send(&watcher),
        Err(SendError::MailboxFull)
    );

    // While business mailbox is FULL, kill `watched` (enqueuing ordered `Down`)
    // AND wait deterministically for `watched` to exit and `run_delayed` (5ms) to enqueue!
    let watched_weak = watched.downgrade();
    watched.kill();
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while watched_weak.upgrade().is_some() && tokio::time::Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(watched_weak.upgrade().is_none());
    // Ensure the 5ms `run_delayed` action has fired into the full mailbox before unparking.
    tokio::time::sleep(Duration::from_millis(15)).await;

    // Now release the watcher; BOTH `Down` and `run_delayed` MUST arrive!
    release_gate.notify_one();
    tokio::time::timeout(Duration::from_secs(2), both_done.notified())
        .await
        .expect("both ordered Down and run_delayed must be delivered despite full bounded mailbox");
    assert!(down_seen.load(Ordering::SeqCst));
    assert!(delayed_ran.load(Ordering::SeqCst));

    sys.shutdown().await.unwrap();
}

// ── 2. Linked `ExitReason::Kill` Is Unconditionally Fatal (Event & Blocking) ─

struct TrappingBlockingActor {
    partner: ActorRef<WorkerProto>,
    exited_tx: Option<oneshot::Sender<ExitReason>>,
}

impl BlockingActor for TrappingBlockingActor {
    type Protocol = WorkerProto;

    fn on_start(&mut self, ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
        ctx.set_trap_exit(true);
        ctx.link(&self.partner);
        Ok(())
    }

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Stop(_) => break,
                BlockingEvent::LinkedDown(exit) => {
                    assert_ne!(
                        exit.reason,
                        ExitReason::Kill,
                        "blocking actor with trap_exit=true must never trap ExitReason::Kill"
                    );
                }
                _ => {}
            }
        }
    }

    fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
        if let Some(tx) = self.exited_tx.take() {
            let _ = tx.send(reason);
        }
    }
}

struct LinkingTrapper {
    partner: ActorRef<WorkerProto>,
    exited_tx: Option<oneshot::Sender<ExitReason>>,
}

impl Actor for LinkingTrapper {
    type Protocol = WorkerProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        ctx.link(&self.partner);
        Ok(())
    }

    fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: Exit) {
        panic!("ExitReason::Kill must not reach on_linked_down, got {exit:?}");
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        if let Some(tx) = self.exited_tx.take() {
            let _ = tx.send(reason);
        }
    }
}

impl WorkerProtoHandler for LinkingTrapper {
    fn handle_hold(&mut self, _ctx: &mut Context<Self>, _msg: Hold) {}
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, _msg: &Tick) {}
    fn handle_compute(&mut self, _ctx: &mut Context<Self>, req: WorkReq) -> u32 {
        req.x
    }
}

#[tokio::test]
async fn linked_kill_cannot_be_trapped_by_event_or_blocking_actors() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let partner = sys.spawn(SimpleWorker { drop_counter: None }).unwrap();

    let (blk_tx, blk_rx) = oneshot::channel();
    let _blk = sys
        .spawn_blocking_ready(
            TrappingBlockingActor {
                partner: partner.clone(),
                exited_tx: Some(blk_tx),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap();

    let (link_ev_tx, link_ev_rx) = oneshot::channel();
    let _link_ev = sys
        .spawn_ready(LinkingTrapper {
            partner: partner.clone(),
            exited_tx: Some(link_ev_tx),
        })
        .await
        .unwrap();

    partner.kill();

    let ev_reason = tokio::time::timeout(Duration::from_secs(2), link_ev_rx)
        .await
        .expect("linked event actor must exit on Kill")
        .unwrap();
    assert_eq!(ev_reason, ExitReason::Kill);

    let blk_reason = tokio::time::timeout(Duration::from_secs(2), blk_rx)
        .await
        .expect("linked blocking actor must exit on Kill even with trap_exit=true")
        .unwrap();
    assert_eq!(blk_reason, ExitReason::Kill);

    sys.shutdown().await.unwrap();
}

// ── 3. Non-#[broadcast] Variant Rejected Safely by Multicaster (No Panic!) ───

#[tokio::test]
async fn multicaster_push_rejects_non_broadcast_variant_without_panicking_subscribers() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let worker = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();

    let mut mc = Multicaster::<WorkerProto>::new();
    mc.subscribe(worker.clone());

    // Passing a non-#[broadcast] variant into `push(Arc<P>)` must NOT panic the subscriber!
    let report = mc.push(Arc::new(WorkerProto::Hold(Hold { id: 7 })));
    assert_eq!(report.accepted, 0);

    // Passing a valid #[broadcast] variant still succeeds and subscriber is alive!
    let ok_report = mc.push(Arc::new(WorkerProto::Tick(Tick { seq: 1 })));
    assert_eq!(ok_report.accepted, 1);

    let client = sys.async_client();
    let reply = client
        .mail(WorkReq { x: 21 })
        .request(&worker, Duration::from_secs(1))
        .await
        .expect("subscriber must still be alive");
    assert_eq!(reply, 42);

    sys.shutdown().await.unwrap();
}

// ── 4. ScopedActor Shared Quota & Local `monitor_node` No-Op ─────────────────

#[test]
fn scoped_actor_shares_quota_between_monitors_and_requests_and_ignores_local_node() {
    let cfg = ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 4,
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).unwrap();
    let worker = sys.spawn(SimpleWorker { drop_counter: None }).unwrap();
    let scoped = sys.scoped();

    // `monitor_node(local_node)` must not consume quota!
    for _ in 0..10 {
        let _ = scoped.monitor_node(sys.node_id());
    }
    assert_eq!(sys.active_pending_requests(), 0);

    // Consume 3 of 4 endpoint user slots via `monitor`.
    let m1 = scoped.monitor(&worker);
    let m2 = scoped.monitor(&worker);
    let m3 = scoped.monitor(&worker);
    assert_eq!(sys.active_pending_requests(), 3);

    // 4th slot succeeds via pending request (delayed so it stays in-flight).
    let r4 = scoped
        .mail(WorkReq { x: 1 })
        .delay(Duration::from_secs(30))
        .request(&worker, Duration::from_secs(30));
    assert_eq!(sys.active_pending_requests(), 4);

    // 5th slot MUST fail with `TooManyPendingRequests` (proving shared 4-slot cap, not 8!).
    let r5 = scoped
        .mail(WorkReq { x: 2 })
        .delay(Duration::from_secs(30))
        .request(&worker, Duration::from_secs(30));
    assert_eq!(r5.receive(), Err(RequestError::TooManyPendingRequests));

    drop(r4);
    scoped.demonitor(m1);
    scoped.demonitor(m2);
    scoped.demonitor(m3);
    assert_eq!(sys.active_pending_requests(), 0);

    drop(scoped);
    sys.shutdown_blocking().unwrap();
}

// ── 5. Cross-Node 2-Node & 3-Node `ResponsePromise::delegate` + Remote Broadcast ─

struct DelegatingFrontend {
    backend: ActorRef<WorkerProto>,
}

impl Actor for DelegatingFrontend {
    type Protocol = FrontendProto;
}

impl FrontendProtoHandler for DelegatingFrontend {
    fn handle_forward(
        &mut self,
        _ctx: &mut Context<Self>,
        req: ForwardReq,
        promise: ResponsePromise<u32>,
    ) {
        if req.delayed {
            let _ = promise.delegate_delayed(
                &self.backend,
                WorkReq { x: req.x },
                Duration::from_millis(15),
            );
        } else {
            let _ = promise.delegate(&self.backend, WorkReq { x: req.x });
        }
    }
}

struct RecordingSubscriber {
    received_tx: Option<oneshot::Sender<u64>>,
}

impl Actor for RecordingSubscriber {
    type Protocol = WorkerProto;
}

impl WorkerProtoHandler for RecordingSubscriber {
    fn handle_hold(&mut self, _ctx: &mut Context<Self>, _msg: Hold) {}
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, msg: &Tick) {
        if let Some(tx) = self.received_tx.take() {
            let _ = tx.send(msg.seq);
        }
    }
    fn handle_compute(&mut self, _ctx: &mut Context<Self>, req: WorkReq) -> u32 {
        req.x
    }
}

struct FailingInitActor;

impl Actor for FailingInitActor {
    type Protocol = WorkerProto;

    async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
        Err(ActorError::with_message(
            ErrorCode::Custom {
                domain: 7,
                code: 42,
            },
            "custom init fail",
        ))
    }
}

impl WorkerProtoHandler for FailingInitActor {
    fn handle_hold(&mut self, _ctx: &mut Context<Self>, _msg: Hold) {}
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, _msg: &Tick) {}
    fn handle_compute(&mut self, _ctx: &mut Context<Self>, req: WorkReq) -> u32 {
        req.x
    }
}

#[tokio::test]
async fn cross_node_two_and_three_node_delegate_remote_broadcast_and_factory_fixes() {
    let node_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let node_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let node_c = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // Node C hosts the remote backend worker.
    let ep_c = node_c
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let backend_c = node_c
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    node_c.publish(backend_c.clone(), ep_c).await.unwrap();

    // Node B connects to Node C and hosts a Frontend that delegates to C!
    let ep_b = node_b
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let proxy_c_on_b = node_b
        .remote_actor::<WorkerProto>(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    let frontend_b = node_b
        .spawn_ready(DelegatingFrontend {
            backend: proxy_c_on_b,
        })
        .await
        .unwrap();
    node_b.publish(frontend_b.clone(), ep_b).await.unwrap();

    // 2-Node Delegate: Local client on Node B -> Local Frontend B -> Remote Backend C!
    let client_b = node_b.async_client();
    let r2_imm = client_b
        .mail(ForwardReq {
            x: 15,
            delayed: false,
        })
        .request(&frontend_b, Duration::from_secs(3))
        .await
        .expect("2-node local->local->remote delegate must succeed");
    assert_eq!(r2_imm, 30);

    let r2_del = client_b
        .mail(ForwardReq {
            x: 16,
            delayed: true,
        })
        .request(&frontend_b, Duration::from_secs(3))
        .await
        .expect("2-node local->local->remote delegate_delayed must succeed");
    assert_eq!(r2_del, 32);

    // 3-Node Delegate: Node A -> Node B Frontend -> Node C Backend!
    let proxy_b_on_a = node_a
        .remote_actor::<FrontendProto>(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();
    let client_a = node_a.async_client();
    let r3_imm = client_a
        .mail(ForwardReq {
            x: 25,
            delayed: false,
        })
        .request(&proxy_b_on_a, Duration::from_secs(3))
        .await
        .expect("3-node A->B->C delegate must succeed");
    assert_eq!(r3_imm, 50);

    let r3_del = client_a
        .mail(ForwardReq {
            x: 26,
            delayed: true,
        })
        .request(&proxy_b_on_a, Duration::from_secs(3))
        .await
        .expect("3-node A->B->C delegate_delayed must succeed");
    assert_eq!(r3_del, 52);

    // Remote `BroadcastActor<WorkerProto>` published on Node C, subscribed by exported actor on Node A!
    let group_c = node_c
        .spawn_ready(BroadcastActor::<WorkerProto>::new())
        .await
        .unwrap();
    node_c
        .publish_named("ticks", group_c.clone(), ep_c)
        .await
        .unwrap();

    let ep_a = node_a
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let (tick_tx, tick_rx) = oneshot::channel();
    let sub_a = node_a
        .spawn_ready(RecordingSubscriber {
            received_tx: Some(tick_tx),
        })
        .await
        .unwrap();
    node_a.publish(sub_a.clone(), ep_a).await.unwrap();

    let remote_group = node_a
        .remote_lookup::<BroadcastMessage<WorkerProto>>(ConnectConfig::tcp(ep_c.addr), "ticks")
        .await
        .expect("BroadcastMessage<P> must support remote_lookup");
    anon_mail(BroadcastMessage::Subscribe(sub_a.clone()))
        .send(&remote_group)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    anon_mail(BroadcastMessage::publish_msg(Tick { seq: 999 }))
        .send(&remote_group)
        .unwrap();

    let got_seq = tokio::time::timeout(Duration::from_secs(3), tick_rx)
        .await
        .expect("remote BroadcastActor must deliver published Tick to remote subscriber")
        .unwrap();
    assert_eq!(got_seq, 999);

    // Remote spawn with preserved custom `ErrorCode` on `on_start` failure + `FactoryOptions::mailbox_capacity`!
    node_c
        .register_factory(
            "fail_custom",
            |_args: ()| Ok(FailingInitActor),
            FactoryOptions {
                mailbox_capacity: Some(2),
                ..Default::default()
            },
        )
        .unwrap();

    let fail_err = node_a
        .remote_spawn::<(), WorkerProto>(ep_c, "fail_custom", (), Duration::from_secs(3))
        .await
        .unwrap_err();
    assert_eq!(
        fail_err.code,
        ErrorCode::Custom {
            domain: 7,
            code: 42
        }
    );

    // `ActorRef<P>` directly as `SpawnArgs`!
    node_c
        .register_factory(
            "ref_arg_frontend",
            |target: ActorRef<WorkerProto>| Ok(DelegatingFrontend { backend: target }),
            FactoryOptions {
                mailbox_capacity: Some(4),
                ..Default::default()
            },
        )
        .unwrap();

    let spawned_fe = node_a
        .remote_spawn::<ActorRef<WorkerProto>, FrontendProto>(
            ep_c,
            "ref_arg_frontend",
            sub_a.clone(),
            Duration::from_secs(3),
        )
        .await
        .expect("remote_spawn with ActorRef<P> SpawnArgs must succeed");
    let echo = client_a
        .mail(ForwardReq {
            x: 77,
            delayed: false,
        })
        .request(&spawned_fe, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(echo, 77);

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

// ── 6. Round 2 Pre-v0.2.0 Hardening Regressions ──────────────────────────────

#[derive(Protocol)]
#[protocol(name = "raf.test.audit2.pipe_cancel")]
enum PipeCancelProto {
    Start,
    PipeDone(Result<u32, raf::TaskFailed>),
}

struct PipeCancelActor {
    handle: Option<raf::DetachedHandle>,
    result_tx: Option<oneshot::Sender<Result<u32, raf::TaskFailed>>>,
}

impl Actor for PipeCancelActor {
    type Protocol = PipeCancelProto;
}

impl PipeCancelProtoHandler for PipeCancelActor {
    fn handle_start(&mut self, ctx: &mut Context<Self>) {
        let h = ctx.pipe_to_self(std::future::pending::<u32>(), PipeCancelProto::PipeDone);
        // Immediately aborting the detached task MUST deliver `Err(TaskFailed::Cancelled)`!
        h.abort();
        self.handle = Some(h);
    }

    fn handle_pipe_done(&mut self, _ctx: &mut Context<Self>, res: Result<u32, raf::TaskFailed>) {
        if let Some(tx) = self.result_tx.take() {
            let _ = tx.send(res);
        }
    }
}

#[tokio::test]
async fn pipe_to_self_abort_delivers_task_failed_cancelled() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let (tx, rx) = oneshot::channel();
    let actor = sys
        .spawn_ready(PipeCancelActor {
            handle: None,
            result_tx: Some(tx),
        })
        .await
        .unwrap();
    anon_mail(PipeCancelProto::Start).send(&actor).unwrap();
    let got = tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .expect("pipe_to_self abort must deliver TaskFailed::Cancelled")
        .unwrap();
    assert_eq!(got, Err(raf::TaskFailed::Cancelled));
    sys.shutdown().await.unwrap();
}

#[derive(Protocol)]
#[protocol(name = "raf.test.audit2.parked_worker", async)]
enum ParkedWorkerProto {
    #[request(reply = i64)]
    SlowEcho(SlowEchoReq),
}

struct SlowEchoReq {
    x: i64,
}

type PairReply = (Result<i64, RequestError>, Result<i64, RequestError>);

struct MultiFanoutBlockingActor {
    slow_target: ActorRef<ParkedWorkerProto>,
    entered_tx: Option<oneshot::Sender<()>>,
    done_tx: Option<oneshot::Sender<PairReply>>,
}

impl BlockingActor for MultiFanoutBlockingActor {
    type Protocol = WorkerProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        let h1 = ctx
            .mail(SlowEchoReq { x: 1 })
            .request(&self.slow_target, Timeout::Infinite);
        let h2 = ctx
            .mail(SlowEchoReq { x: 2 })
            .request(&self.slow_target, Timeout::Infinite);
        if let Some(tx) = self.entered_tx.take() {
            let _ = tx.send(());
        }
        let r1 = h1.receive();
        let r2 = h2.receive();
        if let Some(tx) = self.done_tx.take() {
            let _ = tx.send((r1, r2));
        }
    }
}

struct ParkedWorkerActor {
    released: Arc<AtomicBool>,
    gate: Arc<tokio::sync::Notify>,
}

impl Actor for ParkedWorkerActor {
    type Protocol = ParkedWorkerProto;
}

impl ParkedWorkerProtoHandler for ParkedWorkerActor {
    async fn handle_slow_echo(&mut self, _ctx: &mut Context<Self>, msg: SlowEchoReq) -> i64 {
        loop {
            let notified = self.gate.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.released.load(Ordering::Acquire) {
                break;
            }
            notified.await;
        }
        msg.x
    }
}

#[tokio::test]
async fn blocking_multi_handle_fanout_exits_immediately_on_kill_without_hanging() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let released = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(tokio::sync::Notify::new());
    let slow_target = sys
        .spawn_ready(ParkedWorkerActor {
            released: Arc::clone(&released),
            gate: Arc::clone(&gate),
        })
        .await
        .unwrap();
    let (entered_tx, entered_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    let blocker = sys
        .spawn_blocking(
            MultiFanoutBlockingActor {
                slow_target,
                entered_tx: Some(entered_tx),
                done_tx: Some(done_tx),
            },
            BlockingOptions::default(),
        )
        .unwrap();

    entered_rx.await.unwrap();
    blocker.kill();

    let (r1, r2) = tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("second handle.receive() MUST observe pending_stop and return immediately")
        .unwrap();
    assert_eq!(r1, Err(RequestError::SystemShutdown));
    assert_eq!(r2, Err(RequestError::SystemShutdown));

    released.store(true, Ordering::Release);
    gate.notify_waiters();
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn local_node_monitor_uses_zero_quota_and_scoped_wait_times_out() {
    let sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 1,
        ..Default::default()
    })
    .unwrap();
    let local_node = sys.node_id();

    // 1. AsyncClient: monitoring local_node 100 times MUST consume ZERO quota!
    let client = sys.async_client();
    for _ in 0..100 {
        let mid = client.monitor_node(local_node);
        client.demonitor_node(mid);
    }
    // Even without demonitoring, local_node monitor MUST NOT consume the 1-slot user quota!
    let local_mid = client.monitor_node(local_node);
    let worker = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    let got = client
        .mail(WorkReq { x: 21 })
        .request(&worker, Duration::from_secs(2))
        .await
        .expect("local_node monitor must not consume AsyncClient user quota");
    assert_eq!(got, 42);
    assert!(
        tokio::time::timeout(Duration::from_millis(25), client.wait_node_down(local_mid))
            .await
            .is_err(),
        "local node monitor must never fire NodeDown"
    );

    // 2. ScopedActor: wait_node_down_timeout(local_node) MUST return Timeout (not BrokenPromise)!
    let sys_for_thread = sys.clone();
    let scoped_res = tokio::task::spawn_blocking(move || {
        let scoped = sys_for_thread.scoped();
        let nid = scoped.monitor_node(local_node);
        let res = scoped.wait_node_down_timeout(nid, Duration::from_millis(20));
        scoped.demonitor_node(nid);
        res
    })
    .await
    .unwrap();
    assert_eq!(scoped_res, Err(RequestError::Timeout));

    sys.shutdown().await.unwrap();
}

/// Reply whose `Drop` cancels another `ClientRequestFuture` on the SAME `AsyncClient`
/// (and therefore can re-enter the exact same shard `Mutex` if dropped inside the lock!).
struct ReentrantDropReply {
    sibling: Option<raf::ClientRequestFuture<u32>>,
    dropped: Arc<AtomicBool>,
}

impl Drop for ReentrantDropReply {
    fn drop(&mut self) {
        let _ = self.sibling.take();
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[derive(Protocol)]
#[protocol(name = "raf.test.audit2.reentrant_drop", async)]
enum ReentrantProto {
    #[request(reply = ReentrantDropReply)]
    MakeDropReply(MakeDropReplyReq),
    #[request(reply = u32)]
    Hold(HoldReq),
}

struct MakeDropReplyReq {
    sibling: Option<raf::ClientRequestFuture<u32>>,
    dropped: Arc<AtomicBool>,
    gate: Arc<tokio::sync::Notify>,
}

struct HoldReq {
    gate: Arc<tokio::sync::Notify>,
}

struct ReentrantActor;

impl Actor for ReentrantActor {
    type Protocol = ReentrantProto;
}

impl ReentrantProtoHandler for ReentrantActor {
    async fn handle_make_drop_reply(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: MakeDropReplyReq,
    ) -> ReentrantDropReply {
        msg.gate.notified().await;
        ReentrantDropReply {
            sibling: msg.sibling,
            dropped: msg.dropped,
        }
    }

    async fn handle_hold(&mut self, _ctx: &mut Context<Self>, msg: HoldReq) -> u32 {
        msg.gate.notified().await;
        7
    }
}

#[tokio::test]
async fn async_client_user_reply_drop_cancelling_same_shard_future_never_deadlocks() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let hold_actor = sys.spawn_ready(ReentrantActor).await.unwrap();
    let drop_actor = sys.spawn_ready(ReentrantActor).await.unwrap();
    let client = sys.async_client();

    let hold_gate = Arc::new(tokio::sync::Notify::new());
    let reply_gate = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));

    // Allocate both requests on the same thread (same pinned shard!).
    let sibling_fut = client
        .mail(HoldReq {
            gate: Arc::clone(&hold_gate),
        })
        .request(&hold_actor, Timeout::Infinite);
    let main_fut = client
        .mail(MakeDropReplyReq {
            sibling: Some(sibling_fut),
            dropped: Arc::clone(&dropped),
            gate: Arc::clone(&reply_gate),
        })
        .request(&drop_actor, Timeout::Infinite);

    // Ensure `drop_actor` has entered `handle_make_drop_reply` or wake it right after dropping `main_fut`.
    drop(main_fut);
    tokio::time::sleep(Duration::from_millis(10)).await;
    reply_gate.notify_waiters();

    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while !dropped.load(Ordering::SeqCst) && tokio::time::Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        dropped.load(Ordering::SeqCst),
        "re-entrant reply Drop on same AsyncClient shard must complete without deadlock"
    );

    hold_gate.notify_waiters();
    sys.shutdown().await.unwrap();
}

#[cfg(feature = "remote")]
#[derive(raf::WireCodec, Debug, PartialEq, Eq)]
struct HygieneWireStruct {
    src: u32,
    dst: String,
    ctx: u64,
}

#[cfg(feature = "remote")]
#[derive(raf::WireCodec, Debug, PartialEq, Eq)]
enum HygieneWireEnum {
    Named { src: u32, dst: String, ctx: u64 },
}

#[cfg(feature = "remote")]
#[derive(Protocol)]
#[protocol(name = "raf.test.audit2.hygiene", codec = "raf_binary", remote)]
enum HygieneProto {
    NamedFields {
        ctx: u32,
        payload: String,
        reply_route: u64,
        src: u16,
        dst: u8,
    },
}

#[cfg(feature = "remote")]
#[derive(Protocol, Debug)]
#[protocol(name = "raf.test.audit2.empty_binary", codec = "raf_binary", remote)]
enum EmptyBinaryRemoteProto {}

#[cfg(feature = "remote")]
type HygieneSeen = Arc<std::sync::Mutex<Option<(u32, String, u64, u16, u8)>>>;

#[cfg(feature = "remote")]
struct HygieneActor {
    seen: HygieneSeen,
}

#[cfg(feature = "remote")]
impl Actor for HygieneActor {
    type Protocol = HygieneProto;
}

#[cfg(feature = "remote")]
impl HygieneProtoHandler for HygieneActor {
    fn handle_named_fields(
        &mut self,
        _raf_ctx: &mut Context<Self>,
        ctx: u32,
        payload: String,
        reply_route: u64,
        src: u16,
        dst: u8,
    ) {
        *self.seen.lock().unwrap() = Some((ctx, payload, reply_route, src, dst));
    }
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn macro_hygiene_and_empty_raf_binary_and_wincode_serde_dos_limits() {
    use bytes::BytesMut;
    use raf::{DecodeCtx, EncodeCtx, RemoteProtocol, SerdeWincodeCodec, WireDecode, WireEncode};

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Macro hygiene: WireCodec struct & enum with `src`/`dst`/`ctx` field names round-trip!
    let ws = HygieneWireStruct {
        src: 11,
        dst: "hello".into(),
        ctx: 22,
    };
    let mut buf = BytesMut::new();
    let mut enc = EncodeCtx::new(&sys);
    ws.wire_encode(&mut buf, &mut enc).unwrap();
    let mut rd: &[u8] = &buf;
    let mut dec = DecodeCtx::new(&sys);
    assert_eq!(
        HygieneWireStruct::wire_decode(&mut rd, &mut dec).unwrap(),
        ws
    );

    let we = HygieneWireEnum::Named {
        src: 33,
        dst: "world".into(),
        ctx: 44,
    };
    buf.clear();
    we.wire_encode(&mut buf, &mut enc).unwrap();
    let mut rd: &[u8] = &buf;
    assert_eq!(HygieneWireEnum::wire_decode(&mut rd, &mut dec).unwrap(), we);

    // 2. Macro hygiene: Protocol with fields `ctx`/`payload`/`reply_route`/`src`/`dst` compiles & dispatches!
    let seen = Arc::new(std::sync::Mutex::new(None));
    let actor = sys
        .spawn_ready(HygieneActor {
            seen: Arc::clone(&seen),
        })
        .await
        .unwrap();
    anon_mail(HygieneProto::NamedFields {
        ctx: 1,
        payload: "ok".into(),
        reply_route: 2,
        src: 3,
        dst: 4,
    })
    .send(&actor)
    .unwrap();
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while seen.lock().unwrap().is_none() && tokio::time::Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(*seen.lock().unwrap(), Some((1, "ok".into(), 2, 3, 4)));

    // 3. Empty `raf_binary` remote enum compiles and returns ProtocolMismatch on decode!
    let mut empty_rd: &[u8] = &[];
    let mut empty_dec = DecodeCtx::new(&sys);
    let err = EmptyBinaryRemoteProto::decode_variant(
        raf::VariantId::new(1),
        &mut empty_rd,
        &mut empty_dec,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::ProtocolMismatch);

    // 4. SerdeWincodeCodec DoS guard: 8-byte crafted `Vec<()>` claiming `u64::MAX` elements
    //    MUST fail immediately with `CollectionTooLarge` (NOT infinite CPU loop)!
    let crafted_zst = u64::MAX.to_le_bytes();
    let mut zst_rd: &[u8] = &crafted_zst;
    let mut zst_dec = DecodeCtx::new(&sys);
    let zst_err = SerdeWincodeCodec::decode::<Vec<()>>(&mut zst_rd, &mut zst_dec).unwrap_err();
    assert_eq!(zst_err.code, ErrorCode::CollectionTooLarge);

    // 5. SerdeWincodeCodec DoS guard: deeply nested recursive enum (> MAX_NESTING_DEPTH = 32)
    //    MUST fail cleanly with `NestingTooDeep` (NOT stack overflow)!
    #[derive(serde::Serialize, serde::Deserialize, Debug)]
    enum DeepNode {
        Leaf,
        Wrap(Box<DeepNode>),
    }
    let mut deep = DeepNode::Leaf;
    for _ in 0..40 {
        deep = DeepNode::Wrap(Box::new(deep));
    }
    let mut deep_buf = BytesMut::new();
    let mut deep_enc = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&deep, &mut deep_buf, &mut deep_enc)
            .unwrap_err()
            .code,
        ErrorCode::NestingTooDeep
    );
    assert!(deep_buf.is_empty());
    // Craft hostile raw wincode_serde bytes (40x variant 1 = Wrap, followed by variant 0 = Leaf)
    // to verify the decode path ALSO rejects deeply nested input cleanly.
    let mut deep_raw = Vec::with_capacity(41 * 4);
    for _ in 0..40 {
        deep_raw.extend_from_slice(&1u32.to_le_bytes());
    }
    deep_raw.extend_from_slice(&0u32.to_le_bytes());
    let mut deep_rd: &[u8] = &deep_raw;
    let mut deep_dec = DecodeCtx::new(&sys);
    let deep_err = SerdeWincodeCodec::decode::<DeepNode>(&mut deep_rd, &mut deep_dec).unwrap_err();
    assert_eq!(deep_err.code, ErrorCode::NestingTooDeep);

    // 6. WireDecode ZST Vec<()> cap: 4-byte packet claiming 100_000 `()` fails with CollectionTooLarge!
    let crafted_wire_zst = 100_000u32.to_le_bytes();
    let mut wz_rd: &[u8] = &crafted_wire_zst;
    let mut wz_dec = DecodeCtx::new(&sys);
    let wz_err = Vec::<()>::wire_decode(&mut wz_rd, &mut wz_dec).unwrap_err();
    assert_eq!(wz_err.code, ErrorCode::CollectionTooLarge);

    sys.shutdown().await.unwrap();
}

#[cfg(feature = "remote")]
#[derive(Protocol, serde::Serialize, serde::Deserialize)]
#[protocol(name = "raf.test.audit2.introducer", codec = "wincode_serde", remote)]
enum IntroducerProto {
    #[request(reply = ActorRef<WorkerProto>)]
    GetWorker(GetWorkerReq),
}

#[cfg(feature = "remote")]
#[derive(serde::Serialize, serde::Deserialize, Debug)]
struct GetWorkerReq;

#[cfg(feature = "remote")]
struct IntroducerActor {
    worker_c: ActorRef<WorkerProto>,
}

#[cfg(feature = "remote")]
impl Actor for IntroducerActor {
    type Protocol = IntroducerProto;
}

#[cfg(feature = "remote")]
impl IntroducerProtoHandler for IntroducerActor {
    fn handle_get_worker(
        &mut self,
        _ctx: &mut Context<Self>,
        _msg: GetWorkerReq,
    ) -> ActorRef<WorkerProto> {
        self.worker_c.clone()
    }
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn connecting_proxy_dropped_after_queuing_request_still_delivers_reply() {
    let node_a = ActorSystem::new(ActorSystemConfig {
        application_id: raf::ApplicationId::new(902),
        node_id_generator: Some(Arc::new(raf::DeterministicIdentityGenerator::new(11, 1))),
        ..Default::default()
    })
    .unwrap();
    let node_b = ActorSystem::new(ActorSystemConfig {
        application_id: raf::ApplicationId::new(902),
        node_id_generator: Some(Arc::new(raf::DeterministicIdentityGenerator::new(22, 2))),
        ..Default::default()
    })
    .unwrap();
    let node_c = ActorSystem::new(ActorSystemConfig {
        application_id: raf::ApplicationId::new(902),
        node_id_generator: Some(Arc::new(raf::DeterministicIdentityGenerator::new(33, 3))),
        ..Default::default()
    })
    .unwrap();

    let ep_b = node_b
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let ep_c = node_c
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();

    let worker_c = node_c
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    node_c.publish(worker_c, ep_c).await.unwrap();

    // B knows C, A knows B (A has NO connection to C yet!)
    let worker_c_on_b = node_b
        .remote_actor::<WorkerProto>(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    let intro = node_b
        .spawn_ready(IntroducerActor {
            worker_c: worker_c_on_b,
        })
        .await
        .unwrap();
    node_b.publish(intro, ep_b).await.unwrap();

    let intro_on_a = node_a
        .remote_actor::<IntroducerProto>(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();
    let client_a = node_a.async_client();

    // Deserializing `ActorRef<WorkerProto>` on A creates a `Connecting` proxy to C!
    let proxy_c = client_a
        .mail(GetWorkerReq)
        .request(&intro_on_a, Duration::from_secs(3))
        .await
        .unwrap();

    // Queue a Request onto the `Connecting` proxy AND IMMEDIATELY DROP `proxy_c`!
    // Before our fix, `maybe_unwatch_and_gc` closed the `Connecting` proxy, dropped
    // the queued Request without bouncing, and hung `fut.await` until timeout!
    let req_fut = client_a
        .mail(WorkReq { x: 6172 })
        .request(&proxy_c, Duration::from_secs(3));
    drop(proxy_c);

    let reply = req_fut
        .await
        .expect("dropped Connecting proxy MUST still flush queued Request once connected");
    assert_eq!(reply, 12344);

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

#[tokio::test]
async fn system_shutdown_immediately_releases_closures_in_held_scheduled_handles() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let actor = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();

    // Schedule a far-future delayed message holding a strong `ActorRef` inside
    // the clock timer closure, and KEEP the returned `Scheduled` handle alive!
    let sentinel = Arc::new(AtomicBool::new(false));
    let weak_sentinel = Arc::downgrade(&sentinel);
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let _flag = DropFlag(Arc::clone(&sentinel));
    let sched = sys.clock().schedule(
        sys.clock().now() + Duration::from_secs(3600),
        Box::new(move || {
            let _keep = sentinel;
            let _keep_actor = actor;
        }),
    );

    // Shutdown stops TokioClock and MUST cancel & drop all queued TimerActions
    // even while the caller still holds `sched`!
    sys.shutdown().await.unwrap();
    assert!(
        sched.is_cancelled(),
        "held Scheduled handle must be marked cancelled on clock stop"
    );
    assert_eq!(
        weak_sentinel.strong_count(),
        1,
        "TimerAction closure captured Arc must be dropped on TokioClock::stop() even while Scheduled is held"
    );
    drop(sched);
}

#[tokio::test]
async fn queued_system_down_does_not_consume_bounded_business_capacity() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let watched = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    let release_gate = Arc::new(Notify::new());
    let (entered_tx, entered_rx) = oneshot::channel();
    let down_seen = Arc::new(AtomicBool::new(false));
    let delayed_ran = Arc::new(AtomicBool::new(false));
    let both_done = Arc::new(Notify::new());

    let watcher = sys
        .spawn_ready_with_capacity(
            AsyncBoundedActor {
                release_gate: Arc::clone(&release_gate),
                entered_tx: Some(entered_tx),
                target_to_watch: watched.clone(),
                down_seen: Arc::clone(&down_seen),
                delayed_ran: Arc::clone(&delayed_ran),
                both_done: Arc::clone(&both_done),
            },
            Some(1),
        )
        .await
        .unwrap();

    // Park watcher inside `handle_pause`, leaving its bounded(1) business queue EMPTY.
    anon_mail(AsyncBoundedProto::Pause).send(&watcher).unwrap();
    entered_rx.await.unwrap();

    // Kill `watched` so an ordered `Down` (System) envelope sits in the queue!
    let watched_weak = watched.downgrade();
    watched.kill();
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while watched_weak.upgrade().is_some() && tokio::time::Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(watched_weak.upgrade().is_none());

    // Even with ordered `Down` + `run_delayed` queued, the 1 business slot MUST
    // still accept 1 business message without falsely returning `MailboxFull`!
    anon_mail(AsyncBoundedProto::Fill)
        .send(&watcher)
        .expect("system Down/Action envelopes must not consume bounded business capacity");
    assert_eq!(
        anon_mail(AsyncBoundedProto::Fill).send(&watcher),
        Err(SendError::MailboxFull)
    );

    release_gate.notify_one();
    tokio::time::timeout(Duration::from_secs(2), both_done.notified())
        .await
        .unwrap();
    sys.shutdown().await.unwrap();
}

// ── Audit Round 2 Regressions (CRITICAL #1-#7, HIGH #1-#15, MEDIUM/LOW) ─────

#[tokio::test]
async fn shutdown_fails_inflight_scoped_and_async_client_requests_and_is_cancellation_safe() {
    let sys = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_millis(60),
        ..Default::default()
    })
    .unwrap();
    let released = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Notify::new());
    let slow = sys
        .spawn_ready(ParkedWorkerActor {
            released: Arc::clone(&released),
            gate: Arc::clone(&gate),
        })
        .await
        .unwrap();

    // 1. In-flight AsyncClient infinite-timeout request.
    let client = sys.async_client();
    let slow_for_ac = slow.clone();
    let ac_task = tokio::spawn(async move {
        client
            .mail(SlowEchoReq { x: 77 })
            .request(&slow_for_ac, Timeout::Infinite)
            .await
    });

    // 2. In-flight ScopedActor infinite-timeout request on an OS thread.
    let sys_for_scoped = sys.clone();
    let slow_for_scoped = slow.clone();
    let (scoped_started_tx, scoped_started_rx) = oneshot::channel();
    let scoped_join = std::thread::spawn(move || {
        let scoped = sys_for_scoped.scoped();
        let _ = scoped_started_tx.send(());
        scoped
            .mail(SlowEchoReq { x: 88 })
            .request(&slow_for_scoped, Timeout::Infinite)
            .receive()
    });
    scoped_started_rx.await.unwrap();
    // Yield briefly so both requests enter PendingTable before shutdown.
    tokio::time::sleep(Duration::from_millis(15)).await;

    // 3. Cancellation-safe shutdown: abort the first caller future mid-grace,
    //    then call `sys.shutdown().await` a second time and verify clean completion.
    let first_attempt = tokio::time::timeout(Duration::from_millis(10), sys.shutdown()).await;
    assert!(
        first_attempt.is_err(),
        "first shutdown call times out mid-grace while parked actor blocks"
    );

    // Unblock parked actor and finish shutdown via a second caller.
    released.store(true, Ordering::Release);
    gate.notify_waiters();
    tokio::time::timeout(Duration::from_secs(3), sys.shutdown())
        .await
        .expect("second shutdown call must complete via background shutdown driver")
        .unwrap();

    // Both requests must have completed (never hanging after shutdown!).
    let ac_res = tokio::time::timeout(Duration::from_secs(2), ac_task)
        .await
        .expect("AsyncClient request must not hang after shutdown")
        .unwrap();
    assert!(
        matches!(
            ac_res,
            Ok(77) | Err(RequestError::SystemShutdown) | Err(RequestError::ReceiverDown)
        ),
        "unexpected AsyncClient result: {ac_res:?}"
    );

    let scoped_res = tokio::task::spawn_blocking(move || scoped_join.join().unwrap())
        .await
        .unwrap();
    assert!(
        matches!(
            scoped_res,
            Ok(88) | Err(RequestError::SystemShutdown) | Err(RequestError::ReceiverDown)
        ),
        "unexpected ScopedActor result: {scoped_res:?}"
    );
}

#[tokio::test]
async fn shutdown_forces_system_shutdown_for_stuck_scoped_and_async_client_requests() {
    // Test when a target BlockingActor stays stuck across `shutdown_timeout` while
    // still holding the `ResponsePromise` (so `BrokenPromise`/`ReceiverDown` never
    // fires and `TokioClock::stop()` already ran): Step 5
    // `endpoint_dir.fail_all_pending(SystemShutdown)` MUST wake both AsyncClient
    // and ScopedActor immediately with `RequestError::SystemShutdown`!
    struct StuckPromiseBlocking {
        got_both_tx: Option<oneshot::Sender<()>>,
        release_rx: Option<oneshot::Receiver<()>>,
    }
    impl BlockingActor for StuckPromiseBlocking {
        type Protocol = WorkerProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            let mut held_promises = Vec::new();
            while held_promises.len() < 2 {
                if let BlockingEvent::Message(WorkerProtoBlockingMessage::Compute(_, promise)) =
                    ctx.receive()
                {
                    held_promises.push(promise);
                }
            }
            if let Some(tx) = self.got_both_tx.take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release_rx.take() {
                let _ = rx.blocking_recv();
            }
            drop(held_promises);
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_millis(40),
        ..Default::default()
    })
    .unwrap();
    let (got_both_tx, got_both_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let stuck = sys
        .spawn_blocking(
            StuckPromiseBlocking {
                got_both_tx: Some(got_both_tx),
                release_rx: Some(release_rx),
            },
            BlockingOptions::default(),
        )
        .unwrap();

    let client = sys.async_client();
    let stuck_ac = stuck.clone();
    let ac_task = tokio::spawn(async move {
        client
            .mail(WorkReq { x: 1 })
            .request(&stuck_ac, Timeout::Infinite)
            .await
    });

    let sys_scoped = sys.clone();
    let stuck_scoped = stuck.clone();
    let scoped_thread = std::thread::spawn(move || {
        let scoped = sys_scoped.scoped();
        scoped
            .mail(WorkReq { x: 2 })
            .request(&stuck_scoped, Timeout::Infinite)
            .receive()
    });

    // Wait until the stuck BlockingActor holds BOTH promises!
    tokio::time::timeout(Duration::from_secs(2), got_both_rx)
        .await
        .expect("stuck blocking actor must receive both requests")
        .unwrap();

    // Shutdown times out grace period because `stuck` stays blocked -> returns GracePeriodTimeout
    // while Step 5 still fails ALL external pending requests with `SystemShutdown`!
    let shutdown_res = sys.shutdown().await;
    assert!(shutdown_res.is_err());

    let ac_res = tokio::time::timeout(Duration::from_secs(2), ac_task)
        .await
        .expect("AsyncClient must fail promptly even on GracePeriodTimeout")
        .unwrap();
    assert_eq!(ac_res, Err(RequestError::SystemShutdown));

    let scoped_res = tokio::task::spawn_blocking(move || scoped_thread.join().unwrap())
        .await
        .unwrap();
    assert_eq!(scoped_res, Err(RequestError::SystemShutdown));

    // Release the stuck background thread cleanly.
    let _ = release_tx.send(());
}

#[tokio::test]
async fn unreachable_event_and_blocking_actors_drain_enqueued_messages_before_exiting() {
    #[derive(Protocol)]
    #[protocol(name = "raf.audit2.drain_unreach_async.v1", async)]
    enum DrainAsyncProto {
        Count(u32),
    }

    #[derive(Protocol)]
    #[protocol(name = "raf.audit2.drain_unreach_blk.v1")]
    enum DrainBlkProto {
        Count(u32),
    }

    struct DrainEventActor {
        entered_tx: Option<oneshot::Sender<()>>,
        release_gate: Arc<Notify>,
        seen: Arc<AtomicUsize>,
        exit_tx: Option<oneshot::Sender<ExitReason>>,
    }
    impl Actor for DrainEventActor {
        type Protocol = DrainAsyncProto;
        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            if let Some(tx) = self.exit_tx.take() {
                let _ = tx.send(reason);
            }
        }
    }
    impl DrainAsyncProtoHandler for DrainEventActor {
        async fn handle_count(&mut self, _ctx: &mut Context<Self>, _v: u32) {
            if let Some(tx) = self.entered_tx.take() {
                let _ = tx.send(());
                self.release_gate.notified().await;
            }
            self.seen.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct DrainBlockingActor {
        entered_tx: Option<oneshot::Sender<()>>,
        release_rx: Option<oneshot::Receiver<()>>,
        seen: Arc<AtomicUsize>,
        exit_tx: Option<oneshot::Sender<ExitReason>>,
    }
    impl BlockingActor for DrainBlockingActor {
        type Protocol = DrainBlkProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            loop {
                match ctx.receive() {
                    BlockingEvent::Message(_) => {
                        if let Some(tx) = self.entered_tx.take() {
                            let _ = tx.send(());
                            if let Some(rx) = self.release_rx.take() {
                                let _ = rx.blocking_recv();
                            }
                        }
                        self.seen.fetch_add(1, Ordering::SeqCst);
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

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. EventActor drains all 20 enqueued messages before ExitReason::Unreachable.
    let ev_seen = Arc::new(AtomicUsize::new(0));
    let ev_gate = Arc::new(Notify::new());
    let (ev_entered_tx, ev_entered_rx) = oneshot::channel();
    let (ev_tx, ev_rx) = oneshot::channel();
    {
        let ev = sys
            .spawn_ready(DrainEventActor {
                entered_tx: Some(ev_entered_tx),
                release_gate: Arc::clone(&ev_gate),
                seen: Arc::clone(&ev_seen),
                exit_tx: Some(ev_tx),
            })
            .await
            .unwrap();
        anon_mail(DrainAsyncProto::Count(0)).send(&ev).unwrap();
        ev_entered_rx.await.unwrap();
        for i in 1..20u32 {
            anon_mail(DrainAsyncProto::Count(i)).send(&ev).unwrap();
        }
        // Drop last ActorRef BEFORE releasing the actor from msg #0!
        drop(ev);
        ev_gate.notify_one();
    }
    let ev_reason = tokio::time::timeout(Duration::from_secs(2), ev_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev_reason, ExitReason::Unreachable);
    assert_eq!(ev_seen.load(Ordering::SeqCst), 20);

    // 2. BlockingActor drains all 20 enqueued messages before ExitReason::Unreachable.
    let blk_seen = Arc::new(AtomicUsize::new(0));
    let (blk_entered_tx, blk_entered_rx) = oneshot::channel();
    let (blk_release_tx, blk_release_rx) = oneshot::channel();
    let (blk_tx, blk_rx) = oneshot::channel();
    {
        let blk = sys
            .spawn_blocking(
                DrainBlockingActor {
                    entered_tx: Some(blk_entered_tx),
                    release_rx: Some(blk_release_rx),
                    seen: Arc::clone(&blk_seen),
                    exit_tx: Some(blk_tx),
                },
                BlockingOptions::default(),
            )
            .unwrap();
        anon_mail(DrainBlkProto::Count(0)).send(&blk).unwrap();
        blk_entered_rx.await.unwrap();
        for i in 1..20u32 {
            anon_mail(DrainBlkProto::Count(i)).send(&blk).unwrap();
        }
        drop(blk);
        let _ = blk_release_tx.send(());
    }
    let blk_reason = tokio::time::timeout(Duration::from_secs(2), blk_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(blk_reason, ExitReason::Unreachable);
    assert_eq!(blk_seen.load(Ordering::SeqCst), 20);

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocking_on_exit_request_zero_timeout_unreachable_and_deferred_kill() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let worker = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();

    // 1. BlockingActor calling request() inside on_exit MUST fail fast (no deadlock!).
    struct OnExitReqBlocking {
        target: ActorRef<WorkerProto>,
        res_tx: Option<oneshot::Sender<Result<u32, RequestError>>>,
    }
    impl BlockingActor for OnExitReqBlocking {
        type Protocol = WorkerProto;
        fn run(&mut self, _ctx: &mut BlockingCtx<Self>) {}
        fn on_exit(&mut self, ctx: &mut BlockingCtx<Self>, _reason: ExitReason) {
            let r = ctx
                .mail(WorkReq { x: 5 })
                .request(&self.target, Timeout::Infinite)
                .receive();
            if let Some(tx) = self.res_tx.take() {
                let _ = tx.send(r);
            }
        }
    }
    let (res_tx, res_rx) = oneshot::channel();
    let _blk1 = sys
        .spawn_blocking(
            OnExitReqBlocking {
                target: worker.clone(),
                res_tx: Some(res_tx),
            },
            BlockingOptions::default(),
        )
        .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(2), res_rx)
        .await
        .expect("on_exit request in BlockingActor must not deadlock")
        .unwrap();
    assert_eq!(got, Err(RequestError::SystemShutdown));

    // 2. BlockingActor polling `receive_timeout(Duration::ZERO)` after last ref drops
    //    MUST observe `Stop(Unreachable)` rather than spinning forever on `None`!
    struct ZeroTimeoutUnreach {
        done_tx: Option<oneshot::Sender<ExitReason>>,
    }
    impl BlockingActor for ZeroTimeoutUnreach {
        type Protocol = WorkerProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            for _ in 0..10_000 {
                match ctx.receive_timeout(Duration::ZERO) {
                    Ok(BlockingEvent::Stop(r)) => {
                        if let Some(tx) = self.done_tx.take() {
                            let _ = tx.send(r);
                        }
                        return;
                    }
                    Err(_) => std::thread::yield_now(),
                    Ok(_) => {}
                }
            }
        }
    }
    let (z_tx, z_rx) = oneshot::channel();
    {
        let b2 = sys
            .spawn_blocking(
                ZeroTimeoutUnreach {
                    done_tx: Some(z_tx),
                },
                BlockingOptions::default(),
            )
            .unwrap();
        drop(b2);
    }
    let z_reason = tokio::time::timeout(Duration::from_secs(2), z_rx)
        .await
        .expect("receive_timeout(ZERO) must detect Unreachable")
        .unwrap();
    assert_eq!(z_reason, ExitReason::Unreachable);

    // 3. BlockingActor with deferred LinkedExit(Kill) in `deferred_controls` must
    //    interrupt `wait_for_response` immediately instead of hanging!
    let released = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Notify::new());
    let slow = sys
        .spawn_ready(ParkedWorkerActor {
            released: Arc::clone(&released),
            gate: Arc::clone(&gate),
        })
        .await
        .unwrap();
    let peer_to_kill = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    let (linked_tx, linked_rx) = oneshot::channel();
    let (killed_tx, killed_rx) = oneshot::channel();
    let (res3_tx, res3_rx) = oneshot::channel();

    struct DeferredKillBlocking {
        peer: ActorRef<WorkerProto>,
        slow: ActorRef<ParkedWorkerProto>,
        linked_tx: Option<oneshot::Sender<()>>,
        killed_rx: Option<oneshot::Receiver<()>>,
        res_tx: Option<oneshot::Sender<Result<i64, RequestError>>>,
    }
    impl BlockingActor for DeferredKillBlocking {
        type Protocol = WorkerProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            ctx.link(&self.peer);
            if let Some(tx) = self.linked_tx.take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.killed_rx.take() {
                let _ = rx.blocking_recv();
            }
            // Request with infinite timeout; `LinkedExit(Kill)` from `peer` must interrupt it!
            let r = ctx
                .mail(SlowEchoReq { x: 9 })
                .request(&self.slow, Timeout::Infinite)
                .receive();
            if let Some(tx) = self.res_tx.take() {
                let _ = tx.send(r);
            }
        }
    }
    let _b3 = sys
        .spawn_blocking(
            DeferredKillBlocking {
                peer: peer_to_kill.clone(),
                slow,
                linked_tx: Some(linked_tx),
                killed_rx: Some(killed_rx),
                res_tx: Some(res3_tx),
            },
            BlockingOptions::default(),
        )
        .unwrap();
    linked_rx.await.unwrap();
    peer_to_kill.kill();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let _ = killed_tx.send(());
    let r3 = tokio::time::timeout(Duration::from_secs(2), res3_rx)
        .await
        .expect("deferred LinkedExit(Kill) must interrupt wait_for_response")
        .unwrap();
    assert_eq!(r3, Err(RequestError::SystemShutdown));

    released.store(true, Ordering::Release);
    gate.notify_waiters();
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn async_client_panicking_reply_drop_survives_for_sibling_clones() {
    struct PanicDropReply {
        armed: bool,
        val: u32,
    }
    impl Drop for PanicDropReply {
        fn drop(&mut self) {
            if self.armed {
                panic!("injected PanicDropReply::drop panic");
            }
        }
    }

    struct FetchReq {
        armed: bool,
    }

    #[derive(Protocol)]
    #[protocol(name = "raf.audit2.panic_drop.v1", async)]
    enum PanicDropProto {
        #[request(reply = PanicDropReply)]
        Fetch(FetchReq),
    }

    struct PanicDropActor {
        gate: Arc<Notify>,
    }
    impl Actor for PanicDropActor {
        type Protocol = PanicDropProto;
    }
    impl PanicDropProtoHandler for PanicDropActor {
        async fn handle_fetch(
            &mut self,
            _ctx: &mut Context<Self>,
            req: FetchReq,
        ) -> PanicDropReply {
            if req.armed {
                self.gate.notified().await;
            }
            PanicDropReply {
                armed: req.armed,
                val: 99,
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let gate = Arc::new(Notify::new());
    let actor = sys
        .spawn_ready(PanicDropActor {
            gate: Arc::clone(&gate),
        })
        .await
        .unwrap();

    let client1 = sys.async_client();
    let client2 = client1.clone();

    // Start a request whose reply will panic in `Drop` when delivered to a cancelled slot!
    let fut = client1
        .mail(FetchReq { armed: true })
        .request(&actor, Duration::from_secs(5));
    let timed = tokio::time::timeout(Duration::from_millis(15), fut).await;
    assert!(timed.is_err()); // Future dropped -> slot removed!

    // Release actor so `PanicDropReply { armed: true }` arrives at router and panics in Drop!
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Sibling clone `client2` MUST remain fully operational!
    let ok_reply = tokio::time::timeout(
        Duration::from_secs(2),
        client2
            .mail(FetchReq { armed: false })
            .request(&actor, Duration::from_secs(2)),
    )
    .await
    .expect("AsyncClient router must survive panicking R::drop")
    .unwrap();
    assert_eq!(ok_reply.val, 99);

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn name_table_and_multicaster_reject_dead_actors_and_dedup_hooks() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let live = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    let dead = sys
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    let dead_weak = dead.downgrade();
    dead.kill();
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while dead_weak.upgrade().is_some() && tokio::time::Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // 1. Registering a dead actor must return Err(UnknownActor).
    let err = sys.register("dead_svc", dead.clone()).unwrap_err();
    assert_eq!(err.code, ErrorCode::UnknownActor);

    // 2. Repeated register/unregister churn on a live actor must succeed without hook leaks.
    for _ in 0..50 {
        sys.register("live_svc", live.clone()).unwrap();
        sys.unregister("live_svc").unwrap();
    }

    // 3. Multicaster::unsubscribe(dead.addr()) returns false, and subscribe/unsubscribe churn deduplicates hooks.
    let mut mc = Multicaster::<WorkerProto>::new();
    assert!(!mc.subscribe(dead.clone()));
    assert!(!mc.unsubscribe(dead.addr()));
    for _ in 0..50 {
        assert!(mc.subscribe(live.clone()));
        assert!(mc.unsubscribe(live.addr()));
    }
    assert_eq!(mc.len(), 0);

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn config_request_raw_ident_and_test_util_hardening() {
    // 1. BoundedRing(usize::MAX) validation fails cleanly instead of panicking.
    let err = MailboxPolicy::BoundedRing(usize::MAX)
        .validate()
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);

    // 2. BlockingOptions with interior NUL byte fails validation cleanly.
    let nul_opts = BlockingOptions {
        thread_name: Some("bad\0name".to_owned()),
        ..Default::default()
    };
    assert_eq!(
        nul_opts.validate().unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 3. Raw-identifier protocol variant (`r#type`) compiles and dispatches `handle_type`.
    #[allow(non_camel_case_types)]
    mod raw_ident_mod {
        use raf::prelude::*;

        pub struct RawTypeReq(pub u32);

        #[derive(Protocol)]
        #[protocol(name = "raf.audit2.raw_ident.v1")]
        pub enum RawIdentProto {
            #[request(reply = u32)]
            r#type(RawTypeReq),
        }
        pub struct RawIdentActor;
        impl Actor for RawIdentActor {
            type Protocol = RawIdentProto;
        }
        impl RawIdentProtoHandler for RawIdentActor {
            fn handle_type(&mut self, _ctx: &mut Context<Self>, msg: RawTypeReq) -> u32 {
                msg.0 + 1
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let actor = sys.spawn_ready(raw_ident_mod::RawIdentActor).await.unwrap();
    let client = sys.async_client();
    let got = client
        .mail(raw_ident_mod::RawTypeReq(41))
        .request(&actor, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(got, 42);

    // 4. Duration::MAX request timeout must not panic on Instant::now() + Duration::MAX!
    let got_max = client
        .mail(raw_ident_mod::RawTypeReq(99))
        .request(&actor, Duration::MAX)
        .await
        .unwrap();
    assert_eq!(got_max, 100);

    sys.shutdown().await.unwrap();

    // 5. TestSystem::with_config rejects pre-populated config.clock (when test-util enabled).
    #[cfg(feature = "test-util")]
    {
        let err = raf::test_util::TestSystem::with_config(ActorSystemConfig {
            clock: Some(raf::test_util::MockClock::new()),
            ..Default::default()
        })
        .err()
        .expect("pre-populated config.clock must be rejected by TestSystem::with_config");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
    }
}

#[tokio::test]
async fn codec_hostile_wincode_serde_zst_string_size_hint_and_raf_binary_limits() {
    use bytes::BytesMut;
    use raf::codec::{DecodeCtx, EncodeCtx, SerdeWincodeCodec, WireDecode, WireEncode};

    let sys = ActorSystem::new(ActorSystemConfig {
        max_frame_size: 256,
        ..Default::default()
    })
    .unwrap();

    // 1. SerdeWincodeCodec: 8-byte Vec<()> claiming 1_000_000_000 ZST elements -> instant CollectionTooLarge!
    let zst_bomb = 1_000_000_000u64.to_le_bytes();
    let mut rd: &[u8] = &zst_bomb;
    let mut dec = DecodeCtx::new(&sys);
    let err = SerdeWincodeCodec::decode::<Vec<()>>(&mut rd, &mut dec).unwrap_err();
    assert_eq!(err.code, ErrorCode::CollectionTooLarge);

    // 2. SerdeWincodeCodec: 8-byte String claiming MAX_COLLECTION_LEN + 1 bytes -> rejected!
    let huge_str_hdr = ((raf::constants::MAX_COLLECTION_LEN as u64) + 1).to_le_bytes();
    let mut rd: &[u8] = &huge_str_hdr;
    let mut dec = DecodeCtx::new(&sys);
    assert!(SerdeWincodeCodec::decode::<String>(&mut rd, &mut dec).is_err());

    // 3. SerdeWincodeCodec: truncated 8-byte Vec<u64> claiming 1_000_000_000 elements -> no OOM, fast error!
    let mut rd: &[u8] = &zst_bomb;
    let mut dec = DecodeCtx::new(&sys);
    assert!(SerdeWincodeCodec::decode::<Vec<u64>>(&mut rd, &mut dec).is_err());

    // 4. SerdeWincodeCodec: nested Vec<Vec<()>> exceeding cumulative 4_096 ZST cap -> CollectionTooLarge
    //    on BOTH encode (`GLM-BUG-13`) and hostile raw decode!
    let nested: Vec<Vec<()>> = (0..10).map(|_| vec![(); 500]).collect(); // 5,000 total > 4,096
    let mut buf = BytesMut::new();
    let sys_big = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let mut enc_big = EncodeCtx::new(&sys_big);
    assert_eq!(
        SerdeWincodeCodec::encode(&nested, &mut buf, &mut enc_big)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    assert!(buf.is_empty());
    let mut nested_raw = Vec::with_capacity(11 * 8);
    nested_raw.extend_from_slice(&10u64.to_le_bytes());
    for _ in 0..10 {
        nested_raw.extend_from_slice(&500u64.to_le_bytes());
    }
    let mut rd: &[u8] = &nested_raw;
    let mut dec = DecodeCtx::new(&sys_big);
    let err = SerdeWincodeCodec::decode::<Vec<Vec<()>>>(&mut rd, &mut dec).unwrap_err();
    assert_eq!(err.code, ErrorCode::CollectionTooLarge);

    // 5. raf_binary: Vec<[u8; 16]> roundtrips cleanly, while Vec<Box<()>> & Vec<((),)> hit ZST cap!
    let valid_arrays: Vec<[u8; 16]> = (0..8u8).map(|i| [i; 16]).collect();
    let mut raw = BytesMut::new();
    let mut enc = EncodeCtx::new(&sys_big);
    valid_arrays.wire_encode(&mut raw, &mut enc).unwrap();
    let mut rd: &[u8] = &raw;
    let mut dec = DecodeCtx::new(&sys_big);
    let decoded_arrays = Vec::<[u8; 16]>::wire_decode(&mut rd, &mut dec).unwrap();
    assert_eq!(decoded_arrays, valid_arrays);

    let zst_wire = 5_000u32.to_le_bytes();
    let mut rd1: &[u8] = &zst_wire;
    let mut dec1 = DecodeCtx::new(&sys_big);
    assert_eq!(
        Vec::<Box<()>>::wire_decode(&mut rd1, &mut dec1)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    let mut rd2: &[u8] = &zst_wire;
    let mut dec2 = DecodeCtx::new(&sys_big);
    assert_eq!(
        Vec::<((),)>::wire_decode(&mut rd2, &mut dec2)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );

    // 6. Bounded reserve / encode budget on raf_binary refuses > max_frame_size cleanly.
    let big_vec = vec![42u64; 128]; // 1024 bytes > 256 max_frame_size
    let mut small_buf = BytesMut::new();
    let mut small_enc = EncodeCtx::new(&sys);
    assert_eq!(
        big_vec
            .wire_encode(&mut small_buf, &mut small_enc)
            .unwrap_err()
            .code,
        ErrorCode::FrameTooLarge
    );

    sys.shutdown().await.unwrap();
    sys_big.shutdown().await.unwrap();
}

#[tokio::test]
async fn remote_actor_unpublished_delivers_linked_exit_while_target_stays_alive() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    let ep_b = sys_b
        .open(ListenConfig::tcp(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            0,
        )))
        .await
        .unwrap();

    let target_b = sys_b
        .spawn_ready(SimpleWorker { drop_counter: None })
        .await
        .unwrap();
    sys_b.publish(target_b.clone(), ep_b).await.unwrap();

    let proxy_b = sys_a
        .remote_actor::<WorkerProto>(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();

    struct LinkedWatcherActor {
        remote_target: ActorRef<WorkerProto>,
        linked_tx: Option<oneshot::Sender<()>>,
        exit_tx: Option<oneshot::Sender<Exit>>,
    }
    impl Actor for LinkedWatcherActor {
        type Protocol = WorkerProto;
        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            ctx.link(&self.remote_target);
            if let Some(tx) = self.linked_tx.take() {
                let _ = tx.send(());
            }
            Ok(())
        }
        fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: Exit) {
            if let Some(tx) = self.exit_tx.take() {
                let _ = tx.send(exit);
            }
        }
    }
    impl WorkerProtoHandler for LinkedWatcherActor {
        fn handle_hold(&mut self, _: &mut Context<Self>, _: Hold) {}
        fn handle_tick(&mut self, _: &mut Context<Self>, _: &Tick) {}
        fn handle_compute(&mut self, _: &mut Context<Self>, msg: WorkReq) -> u32 {
            msg.x
        }
    }

    let (linked_tx, linked_rx) = oneshot::channel();
    let (exit_tx, exit_rx) = oneshot::channel();
    let _watcher_a = sys_a
        .spawn_ready(LinkedWatcherActor {
            remote_target: proxy_b.clone(),
            linked_tx: Some(linked_tx),
            exit_tx: Some(exit_tx),
        })
        .await
        .unwrap();
    linked_rx.await.unwrap();
    // Give LinkEstablish frame time to settle on B.
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Unpublish target on B (actor stays alive locally on B!).
    sys_b.unpublish(&target_b).unwrap();

    // Linked actor on A MUST receive `Exit { reason: Failed(ActorUnpublished) }`!
    let got_exit = tokio::time::timeout(Duration::from_secs(2), exit_rx)
        .await
        .expect("linked actor on A must receive LinkedExit(ActorUnpublished)")
        .unwrap();
    assert_eq!(got_exit.source, target_b.addr());
    assert!(matches!(
        got_exit.reason,
        ExitReason::Failed(ref e) if e.code == ErrorCode::ActorUnpublished
    ));

    // Meanwhile, target_b MUST still be alive locally on B!
    let local_reply = sys_b
        .async_client()
        .mail(WorkReq { x: 11 })
        .request(&target_b, Duration::from_secs(2))
        .await
        .expect("unpublish must keep target alive locally on B");
    assert_eq!(local_reply, 22);

    // Self-node remote_spawn on a listening node exports symmetrically so unpublish works!
    sys_b
        .register_factory::<(), SimpleWorker, _>(
            "self-export-worker",
            |()| Ok(SimpleWorker { drop_counter: None }),
            FactoryOptions::default(),
        )
        .unwrap();
    let self_spawned: ActorRef<WorkerProto> = sys_b
        .remote_spawn(ep_b, "self-export-worker", (), Duration::from_secs(2))
        .await
        .unwrap();
    sys_b
        .unpublish(&self_spawned)
        .expect("self-node remote_spawn on listening node must be exported");

    sys_a.shutdown().await.unwrap();
    sys_b.shutdown().await.unwrap();
}
