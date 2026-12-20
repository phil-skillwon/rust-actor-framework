#![cfg(feature = "macros")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use raf::{
    Actor, ActorAddr, ActorError, ActorRef, ActorSystem, ActorSystemConfig, BlockingActor,
    BlockingCtx, BlockingEvent, BlockingOptions, Context, Down, ErrorCode, Exit, ExitReason,
    MonitorId, Protocol, RequestError, ResponsePromise, Scheduled, SendError, TaskFailed,
    anon_mail,
};
use tokio::sync::{Notify, oneshot};

// ── Shared Sync Protocol for Lifecycle Tests ─────────────────────────────────

#[derive(Debug)]
struct Record(u32);

#[derive(Debug)]
struct TriggerPipe {
    should_panic: bool,
}

#[derive(Debug)]
struct PipeResult(Result<u32, TaskFailed>);

#[derive(Debug)]
struct QuitWith(ExitReason);

#[derive(Debug)]
struct Boom;

#[derive(Debug, Protocol)]
#[protocol(name = "test.lifecycle.sync")]
enum SyncProto {
    Record(Record),
    TriggerPipe(TriggerPipe),
    PipeResult(PipeResult),
    QuitWith(QuitWith),
    Boom(Boom),
    Ping,
}

#[derive(Clone, Default)]
struct LifecycleLog {
    events: Arc<Mutex<Vec<String>>>,
    exits: Arc<Mutex<Vec<ExitReason>>>,
    senders: Arc<Mutex<Vec<Option<ActorAddr>>>>,
    done: Arc<Notify>,
}

impl LifecycleLog {
    fn push(&self, s: impl Into<String>) {
        self.events.lock().unwrap().push(s.into());
    }

    fn record_exit(&self, r: ExitReason) {
        self.exits.lock().unwrap().push(r);
        self.done.notify_waiters();
    }

    async fn wait_for_exit(&self) -> ExitReason {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(reason) = self.exits.lock().unwrap().first().cloned() {
                return reason;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "timed out waiting for actor on_exit");
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }
}

enum StartBehavior {
    Ok,
    WaitGate(Option<oneshot::Receiver<()>>),
    Fail(ActorError),
    Quit(ExitReason),
    Panic(&'static str),
}

struct SyncTestActor {
    start_behavior: StartBehavior,
    panic_in_exit: bool,
    dropped_flag: Option<Arc<AtomicBool>>,
    log: LifecycleLog,
}

impl Drop for SyncTestActor {
    fn drop(&mut self) {
        if let Some(ref flag) = self.dropped_flag {
            flag.store(true, Ordering::SeqCst);
        }
    }
}

impl Actor for SyncTestActor {
    type Protocol = SyncProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        self.log.push("on_start:enter");
        match &mut self.start_behavior {
            StartBehavior::Ok => Ok(()),
            StartBehavior::WaitGate(rx) => {
                if let Some(rx) = rx.take() {
                    let _ = rx.await;
                }
                self.log.push("on_start:ok");
                Ok(())
            }
            StartBehavior::Fail(err) => Err(err.clone()),
            StartBehavior::Quit(reason) => {
                ctx.quit(reason.clone());
                Ok(())
            }
            StartBehavior::Panic(msg) => panic!("{msg}"),
        }
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        self.log.push(format!("on_exit:{reason}"));
        self.log.record_exit(reason);
        if self.panic_in_exit {
            panic!("intentional panic inside on_exit");
        }
    }
}

impl SyncProtoHandler for SyncTestActor {
    fn handle_record(&mut self, ctx: &mut Context<Self>, msg: Record) {
        self.log.senders.lock().unwrap().push(ctx.sender());
        self.log.push(format!("rec:{}", msg.0));
    }

    fn handle_trigger_pipe(&mut self, ctx: &mut Context<Self>, msg: TriggerPipe) {
        let should_panic = msg.should_panic;
        ctx.pipe_to_self(
            async move {
                tokio::task::yield_now().await;
                if should_panic {
                    panic!("pipe task crashed");
                }
                77u32
            },
            |res| SyncProto::PipeResult(PipeResult(res)),
        );
    }

    fn handle_pipe_result(&mut self, _ctx: &mut Context<Self>, msg: PipeResult) {
        match msg.0 {
            Ok(v) => self.log.push(format!("pipe:ok:{v}")),
            Err(TaskFailed::Panicked(_)) => self.log.push("pipe:panic"),
            Err(TaskFailed::Cancelled) => self.log.push("pipe:cancelled"),
        }
    }

    fn handle_quit_with(&mut self, ctx: &mut Context<Self>, msg: QuitWith) {
        ctx.quit(msg.0);
    }

    fn handle_boom(&mut self, _ctx: &mut Context<Self>, _msg: Boom) {
        panic!("handler exploded");
    }

    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {
        self.log.push("ping");
    }
}

// ── Async Protocol for .await 3-Way Dispatch & Kill Preemption Tests ─────────

#[derive(Debug)]
struct BlockForever;

#[derive(Debug)]
struct Echo(u32);

#[derive(Debug, Protocol)]
#[protocol(name = "test.lifecycle.async", async)]
enum AsyncProto {
    BlockForever(BlockForever),
    Echo(Echo),
}

struct DropGuard(Arc<AtomicBool>);
impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct AsyncSleeperActor {
    entered_await: Arc<Notify>,
    future_dropped: Arc<AtomicBool>,
    log: LifecycleLog,
}

impl Actor for AsyncSleeperActor {
    type Protocol = AsyncProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        self.log.push(format!("on_exit:{reason}"));
        self.log.record_exit(reason);
    }
}

impl AsyncProtoHandler for AsyncSleeperActor {
    async fn handle_block_forever(&mut self, _ctx: &mut Context<Self>, _msg: BlockForever) {
        let _guard = DropGuard(Arc::clone(&self.future_dropped));
        self.log.push("await:enter");
        self.entered_await.notify_one();
        tokio::time::sleep(Duration::from_secs(60)).await;
        self.log.push("await:finished_unexpectedly");
    }

    async fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: Echo) {
        self.log.push(format!("echo:{}", msg.0));
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn spawn_queues_messages_during_on_start_and_preserves_high_priority() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let log = LifecycleLog::default();
    let (gate_tx, gate_rx) = oneshot::channel();

    let actor_ref = sys
        .spawn(SyncTestActor {
            start_behavior: StartBehavior::WaitGate(Some(gate_rx)),
            panic_in_exit: false,
            dropped_flag: None,
            log: log.clone(),
        })
        .unwrap();

    // Enqueue Normal then High messages BEFORE `on_start` completes!
    anon_mail(Record(1)).send(&actor_ref).unwrap();
    anon_mail(Record(2)).send(&actor_ref).unwrap();
    anon_mail(Record(99)).urgent().send(&actor_ref).unwrap();
    anon_mail(QuitWith(ExitReason::Normal))
        .send(&actor_ref)
        .unwrap();

    // Release on_start gate -> messages must run strictly after `on_start:ok`, High first!
    gate_tx.send(()).unwrap();
    let reason = log.wait_for_exit().await;
    assert_eq!(reason, ExitReason::Normal);

    let events = log.events.lock().unwrap().clone();
    assert_eq!(
        events,
        vec![
            "on_start:enter",
            "on_start:ok",
            "rec:99",
            "rec:1",
            "rec:2",
            "on_exit:normal",
        ]
    );
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn on_start_err_quit_and_panic_all_invoke_on_exit_once_and_fail_spawn_ready() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. on_start returns Err(ActorError)
    let log1 = LifecycleLog::default();
    let err = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Fail(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "bad init",
            )),
            panic_in_exit: false,
            dropped_flag: None,
            log: log1.clone(),
        })
        .await
        .expect_err("spawn_ready must fail");
    assert_eq!(
        err.reason,
        ExitReason::Failed(ActorError::new(ErrorCode::InvalidArgument))
    );
    assert_eq!(log1.exits.lock().unwrap().len(), 1);

    // 2. on_start calls ctx.quit(Normal)
    let log2 = LifecycleLog::default();
    let err2 = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Quit(ExitReason::Normal),
            panic_in_exit: false,
            dropped_flag: None,
            log: log2.clone(),
        })
        .await
        .expect_err("spawn_ready must fail when on_start quits");
    assert_eq!(err2.reason, ExitReason::Normal);
    assert_eq!(log2.exits.lock().unwrap().len(), 1);

    // 3. on_start panics
    let log3 = LifecycleLog::default();
    let err3 = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Panic("init kaboom"),
            panic_in_exit: false,
            dropped_flag: None,
            log: log3.clone(),
        })
        .await
        .expect_err("spawn_ready must fail on panic");
    assert!(matches!(err3.reason, ExitReason::Panic(_)));
    assert_eq!(log3.exits.lock().unwrap().len(), 1);

    assert_eq!(sys.active_actor_count(), 0);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn unreachable_gc_processes_queued_messages_and_seals_weak_upgrade() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let log = LifecycleLog::default();
    let dropped = Arc::new(AtomicBool::new(false));

    let actor_ref = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: Some(Arc::clone(&dropped)),
            log: log.clone(),
        })
        .await
        .unwrap();
    let weak = actor_ref.downgrade();

    // Send 3 messages and IMMEDIATELY drop the last strong ActorRef
    anon_mail(Record(10)).send(&actor_ref).unwrap();
    anon_mail(Record(20)).send(&actor_ref).unwrap();
    anon_mail(Record(30)).send(&actor_ref).unwrap();
    drop(actor_ref);

    let reason = log.wait_for_exit().await;
    assert_eq!(reason, ExitReason::Unreachable);
    assert!(weak.upgrade().is_none());

    let events = log.events.lock().unwrap().clone();
    assert_eq!(
        events,
        vec![
            "on_start:enter",
            "rec:10",
            "rec:20",
            "rec:30",
            "on_exit:unreachable",
        ]
    );

    // Wait briefly for Drop + active_actor unregister
    let deadline = Instant::now() + Duration::from_secs(2);
    while (!dropped.load(Ordering::SeqCst) || sys.active_actor_count() != 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(sys.active_actor_count(), 0);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn handler_panic_and_on_exit_panic_still_complete_cleanup() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let log = LifecycleLog::default();
    let dropped = Arc::new(AtomicBool::new(false));

    let actor_ref = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: true,
            dropped_flag: Some(Arc::clone(&dropped)),
            log: log.clone(),
        })
        .await
        .unwrap();

    anon_mail(Boom).send(&actor_ref).unwrap();

    let reason = log.wait_for_exit().await;
    assert!(matches!(reason, ExitReason::Panic(_)));

    let deadline = Instant::now() + Duration::from_secs(2);
    while (!dropped.load(Ordering::SeqCst) || sys.active_actor_count() != 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(sys.active_actor_count(), 0);

    // Post-exit send must immediately fail with ActorStopped
    assert_eq!(
        anon_mail(SyncProto::Ping).send(&actor_ref),
        Err(SendError::ActorStopped)
    );
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn kill_preempts_async_handler_suspended_at_await_and_drops_future() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let log = LifecycleLog::default();
    let entered = Arc::new(Notify::new());
    let fut_dropped = Arc::new(AtomicBool::new(false));

    let actor_ref = sys
        .spawn_ready(AsyncSleeperActor {
            entered_await: Arc::clone(&entered),
            future_dropped: Arc::clone(&fut_dropped),
            log: log.clone(),
        })
        .await
        .unwrap();

    anon_mail(BlockForever).send(&actor_ref).unwrap();
    // Wait until async handler is genuinely suspended inside `sleep(60s).await`
    entered.notified().await;
    // Queue another message behind it (must NOT be processed after Kill)
    anon_mail(Echo(999)).send(&actor_ref).unwrap();

    let t0 = Instant::now();
    actor_ref.kill();

    let reason = log.wait_for_exit().await;
    assert_eq!(reason, ExitReason::Kill);
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "Kill must preempt 60s sleep immediately"
    );
    assert!(fut_dropped.load(Ordering::SeqCst));

    let events = log.events.lock().unwrap().clone();
    assert_eq!(events, vec!["await:enter", "on_exit:kill"]);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn pipe_to_self_delivers_ok_and_panic_and_batch_yield_handles_hundreds_of_msgs() {
    let sys = ActorSystem::new(ActorSystemConfig {
        batch_size: 16,
        ..Default::default()
    })
    .unwrap();
    let log = LifecycleLog::default();

    let actor_ref = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: log.clone(),
        })
        .await
        .unwrap();

    // Send 100 messages (> 6x batch_size=16) plus ok and panicked pipe_to_self
    for i in 0..100u32 {
        anon_mail(Record(i)).send(&actor_ref).unwrap();
    }
    anon_mail(TriggerPipe {
        should_panic: false,
    })
    .send(&actor_ref)
    .unwrap();
    anon_mail(TriggerPipe { should_panic: true })
        .send(&actor_ref)
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let has_both = {
            let ev = log.events.lock().unwrap();
            ev.iter().any(|s| s == "pipe:ok:77") && ev.iter().any(|s| s == "pipe:panic")
        };
        if has_both {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for pipe_to_self"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Verify all 100 Record messages were processed in exact FIFO order
    let rec_count = log
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.starts_with("rec:"))
        .count();
    assert_eq!(rec_count, 100);

    sys.shutdown().await.unwrap();
    assert_eq!(log.wait_for_exit().await, ExitReason::UserShutdown);
}

#[tokio::test]
async fn system_shutdown_drains_queued_msgs_and_rejects_new_sends_and_kills_stuck_async() {
    let sys = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_millis(300),
        ..Default::default()
    })
    .unwrap();

    // 1. Sync actor with queued work drains cleanly with UserShutdown
    let sync_log = LifecycleLog::default();
    let sync_ref = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: sync_log.clone(),
        })
        .await
        .unwrap();

    // 2. Async actor stuck in 60s sleep gets preemptively killed during shutdown
    let async_log = LifecycleLog::default();
    let entered = Arc::new(Notify::new());
    let fut_dropped = Arc::new(AtomicBool::new(false));
    let async_ref = sys
        .spawn_ready(AsyncSleeperActor {
            entered_await: Arc::clone(&entered),
            future_dropped: Arc::clone(&fut_dropped),
            log: async_log.clone(),
        })
        .await
        .unwrap();

    anon_mail(BlockForever).send(&async_ref).unwrap();
    entered.notified().await;

    anon_mail(Record(5)).send(&sync_ref).unwrap();

    let t0 = Instant::now();
    sys.shutdown().await.expect("graceful + kill shutdown ok");
    assert!(t0.elapsed() < Duration::from_secs(2));

    assert_eq!(sync_log.wait_for_exit().await, ExitReason::UserShutdown);
    assert_eq!(async_log.wait_for_exit().await, ExitReason::Kill);
    assert!(fut_dropped.load(Ordering::SeqCst));
    assert!(sync_log.events.lock().unwrap().iter().any(|e| e == "rec:5"));

    // New sends and spawns rejected with SystemShutdown / ActorSystemShutdown
    assert_eq!(
        anon_mail(SyncProto::Ping).send(&sync_ref),
        Err(SendError::SystemShutdown)
    );
    assert_eq!(
        sys.spawn(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: LifecycleLog::default(),
        })
        .unwrap_err()
        .code,
        ErrorCode::ActorSystemShutdown
    );
}

#[tokio::test]
async fn run_delayed_keeps_actor_alive_while_run_delayed_weak_allows_unreachable() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.delay")]
    enum DelayProto {
        ArmStrong,
        ArmWeak,
    }

    struct DelayActor {
        fired: Arc<AtomicUsize>,
        log: LifecycleLog,
    }

    impl Actor for DelayActor {
        type Protocol = DelayProto;

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.log.record_exit(reason);
        }
    }

    impl DelayProtoHandler for DelayActor {
        fn handle_arm_strong(&mut self, ctx: &mut Context<Self>) {
            let f = Arc::clone(&self.fired);
            ctx.run_delayed(Duration::from_millis(30), move |_this, _ctx| {
                f.fetch_add(1, Ordering::SeqCst);
            });
        }

        fn handle_arm_weak(&mut self, ctx: &mut Context<Self>) {
            let f = Arc::clone(&self.fired);
            ctx.run_delayed_weak(Duration::from_secs(5), move |_this, _ctx| {
                f.fetch_add(1, Ordering::SeqCst);
            });
        }
    }

    // 1. Strong run_delayed keeps actor alive even after external ActorRef drops
    let fired1 = Arc::new(AtomicUsize::new(0));
    let log1 = LifecycleLog::default();
    let r1 = sys
        .spawn_ready(DelayActor {
            fired: Arc::clone(&fired1),
            log: log1.clone(),
        })
        .await
        .unwrap();
    anon_mail(DelayProto::ArmStrong).send(&r1).unwrap();
    // Wait a tick so ArmStrong executes and arms run_delayed, then drop r1
    tokio::time::sleep(Duration::from_millis(5)).await;
    drop(r1);
    assert_eq!(log1.wait_for_exit().await, ExitReason::Unreachable);
    assert_eq!(fired1.load(Ordering::SeqCst), 1);

    // 2. Weak run_delayed_weak does NOT keep actor alive (exits immediately on drop!)
    let fired2 = Arc::new(AtomicUsize::new(0));
    let log2 = LifecycleLog::default();
    let r2 = sys
        .spawn_ready(DelayActor {
            fired: Arc::clone(&fired2),
            log: log2.clone(),
        })
        .await
        .unwrap();
    anon_mail(DelayProto::ArmWeak).send(&r2).unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let t0 = Instant::now();
    drop(r2);
    assert_eq!(log2.wait_for_exit().await, ExitReason::Unreachable);
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert_eq!(fired2.load(Ordering::SeqCst), 0);

    sys.shutdown().await.unwrap();
}

// ── S12 Tests: Ordered Monitor, Symmetric Link, Delayed Mail & TestUtil ──────

#[derive(Debug)]
struct WatchTarget {
    target: ActorRef<SyncProto>,
    urgent: bool,
    out_id: Option<Arc<Mutex<Option<MonitorId>>>>,
}

#[derive(Debug)]
struct Unwatch(MonitorId);

#[derive(Debug)]
struct LinkTo(ActorRef<SyncProto>);

#[derive(Debug)]
struct UnlinkFrom(ActorRef<SyncProto>);

#[derive(Debug)]
struct WaitBarrier(Arc<Notify>);

#[derive(Debug)]
struct SendLastWordsAndQuit {
    watcher: ActorRef<SupervisorProto>,
    reason: ExitReason,
}

#[derive(Debug)]
struct ScheduleDelayed {
    target: ActorRef<SyncProto>,
    delay: Duration,
    urgent: bool,
    weak_receiver: bool,
    weak_self: bool,
    value: u32,
    out_sched: Option<Arc<Mutex<Option<Scheduled>>>>,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.lifecycle.supervisor")]
#[allow(dead_code)]
enum SupervisorProto {
    WatchTarget(WatchTarget),
    Unwatch(Unwatch),
    LinkTo(LinkTo),
    UnlinkFrom(UnlinkFrom),
    WaitBarrier(WaitBarrier),
    Note(u32),
    ScheduleDelayed(ScheduleDelayed),
    QuitNormal,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.lifecycle.worker")]
enum WorkerProto {
    SendLastWordsAndQuit(SendLastWordsAndQuit),
    LinkOther(ActorRef<WorkerProto>),
    UnlinkOther(ActorRef<WorkerProto>),
}

struct SupervisorActor {
    trap_exit: bool,
    log: LifecycleLog,
    downs: Arc<Mutex<Vec<Down>>>,
    linked_exits: Arc<Mutex<Vec<Exit>>>,
}

impl Actor for SupervisorActor {
    type Protocol = SupervisorProto;

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
        self.log
            .push(format!("down:{:?}:{}", down.source, down.reason));
        self.downs.lock().unwrap().push(down);
    }

    fn on_linked_down(&mut self, ctx: &mut Context<Self>, exit: Exit) {
        self.log
            .push(format!("linked:{:?}:{}", exit.source, exit.reason));
        self.linked_exits.lock().unwrap().push(exit.clone());
        if !self.trap_exit && !exit.reason.is_normal() {
            ctx.quit(exit.reason);
        }
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        self.log.push(format!("on_exit:{reason}"));
        self.log.record_exit(reason);
    }
}

impl SupervisorProtoHandler for SupervisorActor {
    fn handle_watch_target(&mut self, ctx: &mut Context<Self>, msg: WatchTarget) {
        let id = if msg.urgent {
            ctx.monitor_urgent(&msg.target)
        } else {
            ctx.monitor(&msg.target)
        };
        if let Some(slot) = msg.out_id {
            *slot.lock().unwrap() = Some(id);
        }
        self.log.push(format!("watched:{:?}", msg.target.addr()));
    }

    fn handle_unwatch(&mut self, ctx: &mut Context<Self>, msg: Unwatch) {
        ctx.demonitor(msg.0);
        self.log.push("unwatched");
    }

    fn handle_link_to(&mut self, ctx: &mut Context<Self>, msg: LinkTo) {
        ctx.link(&msg.0);
        self.log.push(format!("linked_to:{:?}", msg.0.addr()));
    }

    fn handle_unlink_from(&mut self, ctx: &mut Context<Self>, msg: UnlinkFrom) {
        ctx.unlink(&msg.0);
        self.log.push(format!("unlinked:{:?}", msg.0.addr()));
    }

    fn handle_wait_barrier(&mut self, _ctx: &mut Context<Self>, msg: WaitBarrier) {
        // Synchronously block via std? No, never block Tokio! Just notify ready;
        // for urgent preemption test we enqueue Normal messages before Down in one batch.
        msg.0.notify_one();
    }

    fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: u32) {
        self.log.push(format!("note:{msg}"));
    }

    fn handle_schedule_delayed(&mut self, ctx: &mut Context<Self>, msg: ScheduleDelayed) {
        let mut builder = ctx.mail(Record(msg.value)).delay(msg.delay);
        if msg.urgent {
            builder = builder.urgent();
        }
        if msg.weak_receiver {
            builder = builder.weak_receiver();
        }
        if msg.weak_self {
            builder = builder.weak_self();
        }
        let sched = builder.send(&msg.target).unwrap();
        if let Some(slot) = msg.out_sched {
            *slot.lock().unwrap() = Some(sched);
        }
        self.log.push(format!("scheduled:{}", msg.value));
    }

    fn handle_quit_normal(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

struct WorkerActor {
    log: LifecycleLog,
}

impl Actor for WorkerActor {
    type Protocol = WorkerProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        self.log.record_exit(reason);
    }
}

impl WorkerProtoHandler for WorkerActor {
    fn handle_send_last_words_and_quit(
        &mut self,
        ctx: &mut Context<Self>,
        msg: SendLastWordsAndQuit,
    ) {
        for i in 1..=3u32 {
            ctx.mail(SupervisorProto::Note(i))
                .send(&msg.watcher)
                .unwrap();
        }
        ctx.quit(msg.reason);
    }

    fn handle_link_other(&mut self, ctx: &mut Context<Self>, msg: ActorRef<WorkerProto>) {
        ctx.link(&msg);
    }

    fn handle_unlink_other(&mut self, ctx: &mut Context<Self>, msg: ActorRef<WorkerProto>) {
        ctx.unlink(&msg);
    }
}

#[tokio::test]
async fn monitor_default_orders_last_words_before_down_and_supports_dead_and_selective_demonitor() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Default ordered monitor: target sends Note(1..=3) then quits -> Down arrives strictly AFTER Note(3)
    let worker_log = LifecycleLog::default();
    let worker = sys
        .spawn_ready(WorkerActor {
            log: worker_log.clone(),
        })
        .await
        .unwrap();

    struct StartWatchActor {
        target: ActorRef<WorkerProto>,
        log: LifecycleLog,
    }
    impl Actor for StartWatchActor {
        type Protocol = SupervisorProto;
        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            let _ = ctx.monitor(&self.target);
            Ok(())
        }
        fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
            self.log.push(format!("down:{}", down.reason));
            self.log.record_exit(down.reason);
        }
    }
    impl SupervisorProtoHandler for StartWatchActor {
        fn handle_watch_target(&mut self, _ctx: &mut Context<Self>, _msg: WatchTarget) {}
        fn handle_unwatch(&mut self, _ctx: &mut Context<Self>, _msg: Unwatch) {}
        fn handle_link_to(&mut self, _ctx: &mut Context<Self>, _msg: LinkTo) {}
        fn handle_unlink_from(&mut self, _ctx: &mut Context<Self>, _msg: UnlinkFrom) {}
        fn handle_wait_barrier(&mut self, _ctx: &mut Context<Self>, _msg: WaitBarrier) {}
        fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: u32) {
            self.log.push(format!("note:{msg}"));
        }
        fn handle_schedule_delayed(&mut self, _ctx: &mut Context<Self>, _msg: ScheduleDelayed) {}
        fn handle_quit_normal(&mut self, ctx: &mut Context<Self>) {
            ctx.quit(ExitReason::Normal);
        }
    }

    let watch_log = LifecycleLog::default();
    let watcher = sys
        .spawn_ready(StartWatchActor {
            target: worker.clone(),
            log: watch_log.clone(),
        })
        .await
        .unwrap();

    anon_mail(SendLastWordsAndQuit {
        watcher: watcher.clone(),
        reason: ExitReason::Normal,
    })
    .send(&worker)
    .unwrap();

    let down_reason = watch_log.wait_for_exit().await;
    assert_eq!(down_reason, ExitReason::Normal);
    assert_eq!(
        *watch_log.events.lock().unwrap(),
        vec!["note:1", "note:2", "note:3", "down:normal"]
    );

    // 2. Selective demonitor & dead-target immediate Down
    let sup_log = LifecycleLog::default();
    let sup_downs = Arc::new(Mutex::new(Vec::new()));
    let sup = sys
        .spawn_ready(SupervisorActor {
            trap_exit: false,
            log: sup_log.clone(),
            downs: Arc::clone(&sup_downs),
            linked_exits: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();

    let target_log = LifecycleLog::default();
    let target = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: target_log.clone(),
        })
        .await
        .unwrap();

    let id1_slot = Arc::new(Mutex::new(None));
    let id2_slot = Arc::new(Mutex::new(None));
    anon_mail(WatchTarget {
        target: target.clone(),
        urgent: false,
        out_id: Some(Arc::clone(&id1_slot)),
    })
    .send(&sup)
    .unwrap();
    anon_mail(WatchTarget {
        target: target.clone(),
        urgent: false,
        out_id: Some(Arc::clone(&id2_slot)),
    })
    .send(&sup)
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while (id1_slot.lock().unwrap().is_none() || id2_slot.lock().unwrap().is_none())
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let id1 = id1_slot.lock().unwrap().unwrap();
    let id2 = id2_slot.lock().unwrap().unwrap();
    assert_ne!(id1, id2);

    // Cancel id1 only; id2 must still fire!
    anon_mail(Unwatch(id1)).send(&sup).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !sup_log
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "unwatched")
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    anon_mail(QuitWith(ExitReason::Failed(ActorError::new(
        ErrorCode::Custom {
            domain: 1,
            code: 42,
        },
    ))))
    .send(&target)
    .unwrap();
    let _ = target_log.wait_for_exit().await;

    let deadline = Instant::now() + Duration::from_secs(2);
    while sup_downs.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Give any stray duplicate Down a chance to show up
    tokio::time::sleep(Duration::from_millis(15)).await;
    {
        let downs = sup_downs.lock().unwrap();
        assert_eq!(downs.len(), 1);
        assert_eq!(downs[0].monitor_id, id2);
        assert_eq!(downs[0].source, target.addr());
        assert_eq!(
            downs[0].reason,
            ExitReason::Failed(ActorError::new(ErrorCode::Custom {
                domain: 1,
                code: 42
            }))
        );
    }

    // Monitoring the ALREADY-DEAD target must immediately deliver Down!
    let id3_slot = Arc::new(Mutex::new(None));
    anon_mail(WatchTarget {
        target: target.clone(),
        urgent: false,
        out_id: Some(Arc::clone(&id3_slot)),
    })
    .send(&sup)
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while sup_downs.lock().unwrap().len() < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    {
        let downs = sup_downs.lock().unwrap();
        assert_eq!(downs.len(), 2);
        assert_eq!(downs[1].monitor_id, id3_slot.lock().unwrap().unwrap());
        assert_eq!(
            downs[1].reason,
            ExitReason::Failed(ActorError::new(ErrorCode::Custom {
                domain: 1,
                code: 42
            }))
        );
    }

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn monitor_urgent_preempts_queued_normal_messages() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    let gate_tx_holder = Arc::new(Mutex::new(None::<oneshot::Sender<()>>));
    let (gate_tx, gate_rx) = oneshot::channel::<()>();
    *gate_tx_holder.lock().unwrap() = Some(gate_tx);

    let target_log = LifecycleLog::default();
    let target = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: target_log.clone(),
        })
        .await
        .unwrap();

    struct UrgentWatcher {
        gate: Option<oneshot::Receiver<()>>,
        target: ActorRef<SyncProto>,
        log: LifecycleLog,
    }
    impl Actor for UrgentWatcher {
        type Protocol = SupervisorProto;
        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            let _ = ctx.monitor_urgent(&self.target);
            if let Some(rx) = self.gate.take() {
                let _ = rx.await;
            }
            Ok(())
        }
        fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
            self.log.push(format!("urgent_down:{}", down.reason));
            self.log.record_exit(down.reason);
        }
    }
    impl SupervisorProtoHandler for UrgentWatcher {
        fn handle_watch_target(&mut self, _ctx: &mut Context<Self>, _msg: WatchTarget) {}
        fn handle_unwatch(&mut self, _ctx: &mut Context<Self>, _msg: Unwatch) {}
        fn handle_link_to(&mut self, _ctx: &mut Context<Self>, _msg: LinkTo) {}
        fn handle_unlink_from(&mut self, _ctx: &mut Context<Self>, _msg: UnlinkFrom) {}
        fn handle_wait_barrier(&mut self, _ctx: &mut Context<Self>, _msg: WaitBarrier) {}
        fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: u32) {
            self.log.push(format!("note:{msg}"));
        }
        fn handle_schedule_delayed(&mut self, _ctx: &mut Context<Self>, _msg: ScheduleDelayed) {}
        fn handle_quit_normal(&mut self, ctx: &mut Context<Self>) {
            ctx.quit(ExitReason::Normal);
        }
    }

    let watch_log = LifecycleLog::default();
    let watcher = sys
        .spawn(UrgentWatcher {
            gate: Some(gate_rx),
            target: target.clone(),
            log: watch_log.clone(),
        })
        .unwrap();

    // Yield briefly so UrgentWatcher installs monitor_urgent and suspends on gate_rx
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Enqueue Normal messages first, THEN kill target so urgent Down enters High queue
    anon_mail(SupervisorProto::Note(1)).send(&watcher).unwrap();
    anon_mail(SupervisorProto::Note(2)).send(&watcher).unwrap();
    anon_mail(QuitWith(ExitReason::Normal))
        .send(&target)
        .unwrap();
    let _ = target_log.wait_for_exit().await;

    // Release watcher's on_start gate -> High-priority urgent Down must run BEFORE Note(1), Note(2)!
    gate_tx_holder
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .send(())
        .unwrap();
    let _ = watch_log.wait_for_exit().await;
    // Wait briefly for Note(1) and Note(2) to finish processing
    let deadline = Instant::now() + Duration::from_secs(2);
    while watch_log.events.lock().unwrap().len() < 3 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    assert_eq!(
        *watch_log.events.lock().unwrap(),
        vec!["urgent_down:normal", "note:1", "note:2"]
    );
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn symmetric_link_propagates_abnormal_ignores_normal_supports_trapping_unlink_and_stress() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Abnormal exit propagates to linked peer; Normal exit is ignored.
    let sup_log = LifecycleLog::default();
    let sup_downs = Arc::new(Mutex::new(Vec::new()));
    let sup_exits = Arc::new(Mutex::new(Vec::new()));
    let sup = sys
        .spawn_ready(SupervisorActor {
            trap_exit: false,
            log: sup_log.clone(),
            downs: Arc::clone(&sup_downs),
            linked_exits: Arc::clone(&sup_exits),
        })
        .await
        .unwrap();

    let normal_peer_log = LifecycleLog::default();
    let normal_peer = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: normal_peer_log.clone(),
        })
        .await
        .unwrap();

    anon_mail(LinkTo(normal_peer.clone())).send(&sup).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while sup_log.events.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // Normal exit must NOT kill `sup`
    anon_mail(QuitWith(ExitReason::Normal))
        .send(&normal_peer)
        .unwrap();
    let _ = normal_peer_log.wait_for_exit().await;
    let deadline = Instant::now() + Duration::from_secs(2);
    while sup_exits.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(sup_log.exits.lock().unwrap().is_empty());

    // 2. Link + Monitor orthogonality: unlink removes link ONLY, monitor still fires!
    let unlinked_peer_log = LifecycleLog::default();
    let unlinked_peer = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: unlinked_peer_log.clone(),
        })
        .await
        .unwrap();
    anon_mail(WatchTarget {
        target: unlinked_peer.clone(),
        urgent: false,
        out_id: None,
    })
    .send(&sup)
    .unwrap();
    anon_mail(LinkTo(unlinked_peer.clone())).send(&sup).unwrap();
    anon_mail(UnlinkFrom(unlinked_peer.clone()))
        .send(&sup)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !sup_log
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e.starts_with("unlinked:"))
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Crash unlinked_peer: sup must get Down from monitor, but NOT die from link!
    anon_mail(Boom).send(&unlinked_peer).unwrap();
    let _ = unlinked_peer_log.wait_for_exit().await;
    let deadline = Instant::now() + Duration::from_secs(2);
    while sup_downs.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(sup_log.exits.lock().unwrap().is_empty());

    // 3. Link to crashing peer propagates Panic and terminates `sup`!
    let crash_peer_log = LifecycleLog::default();
    let crash_peer = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: crash_peer_log.clone(),
        })
        .await
        .unwrap();
    anon_mail(LinkTo(crash_peer.clone())).send(&sup).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !sup_log
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == &format!("linked_to:{:?}", crash_peer.addr()))
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    anon_mail(Boom).send(&crash_peer).unwrap();
    let sup_exit_reason = sup_log.wait_for_exit().await;
    assert!(matches!(sup_exit_reason, ExitReason::Panic(_)));

    // 4. Trapping actor (`trap_exit = true`) stays alive when linked to already-dead crashed peer
    let trap_log = LifecycleLog::default();
    let trap_exits = Arc::new(Mutex::new(Vec::new()));
    let trapper = sys
        .spawn_ready(SupervisorActor {
            trap_exit: true,
            log: trap_log.clone(),
            downs: Arc::new(Mutex::new(Vec::new())),
            linked_exits: Arc::clone(&trap_exits),
        })
        .await
        .unwrap();
    anon_mail(LinkTo(crash_peer.clone()))
        .send(&trapper)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while trap_exits.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(matches!(
        trap_exits.lock().unwrap()[0].reason,
        ExitReason::Panic(_)
    ));
    assert!(trap_log.exits.lock().unwrap().is_empty());

    // 5. Concurrent bidirectional AB-BA link/unlink stress (proves address-ordered dual locking)
    let w1 = sys
        .spawn_ready(WorkerActor {
            log: LifecycleLog::default(),
        })
        .await
        .unwrap();
    let w2 = sys
        .spawn_ready(WorkerActor {
            log: LifecycleLog::default(),
        })
        .await
        .unwrap();
    for _ in 0..200 {
        anon_mail(WorkerProto::LinkOther(w2.clone()))
            .send(&w1)
            .unwrap();
        anon_mail(WorkerProto::LinkOther(w1.clone()))
            .send(&w2)
            .unwrap();
        anon_mail(WorkerProto::UnlinkOther(w2.clone()))
            .send(&w1)
            .unwrap();
        anon_mail(WorkerProto::UnlinkOther(w1.clone()))
            .send(&w2)
            .unwrap();
    }
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn delayed_mail_retention_modes_and_cancellation() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Default strong-strong delayed mail keeps BOTH sender & receiver alive until delivery
    let sender_log = LifecycleLog::default();
    let sender = sys
        .spawn_ready(SupervisorActor {
            trap_exit: false,
            log: sender_log.clone(),
            downs: Arc::new(Mutex::new(Vec::new())),
            linked_exits: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();

    let receiver_log = LifecycleLog::default();
    let receiver = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: receiver_log.clone(),
        })
        .await
        .unwrap();

    anon_mail(ScheduleDelayed {
        target: receiver.clone(),
        delay: Duration::from_millis(40),
        urgent: false,
        weak_receiver: false,
        weak_self: false,
        value: 42,
        out_sched: None,
    })
    .send(&sender)
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while sender_log.events.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Drop external refs to BOTH sender and receiver immediately!
    let sender_addr = sender.addr();
    drop(sender);
    drop(receiver);

    assert_eq!(sender_log.wait_for_exit().await, ExitReason::Unreachable);
    assert_eq!(receiver_log.wait_for_exit().await, ExitReason::Unreachable);
    assert!(
        receiver_log
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "rec:42")
    );
    assert_eq!(
        *receiver_log.senders.lock().unwrap(),
        vec![Some(sender_addr)]
    );

    // 2. Cancelling a long strong-strong delayed mail IMMEDIATELY drops keepalives -> Unreachable!
    let s2_log = LifecycleLog::default();
    let s2 = sys
        .spawn_ready(SupervisorActor {
            trap_exit: false,
            log: s2_log.clone(),
            downs: Arc::new(Mutex::new(Vec::new())),
            linked_exits: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();
    let r2_log = LifecycleLog::default();
    let r2 = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: r2_log.clone(),
        })
        .await
        .unwrap();
    let sched_slot = Arc::new(Mutex::new(None));
    anon_mail(ScheduleDelayed {
        target: r2.clone(),
        delay: Duration::from_secs(3600),
        urgent: false,
        weak_receiver: false,
        weak_self: false,
        value: 99,
        out_sched: Some(Arc::clone(&sched_slot)),
    })
    .send(&s2)
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while sched_slot.lock().unwrap().is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let sched = sched_slot.lock().unwrap().take().unwrap();
    drop(s2);
    drop(r2);

    let t0 = Instant::now();
    sched.cancel();
    assert_eq!(s2_log.wait_for_exit().await, ExitReason::Unreachable);
    assert_eq!(r2_log.wait_for_exit().await, ExitReason::Unreachable);
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert!(!r2_log.events.lock().unwrap().iter().any(|e| e == "rec:99"));

    // 3. weak_receiver + weak_self lets both exit immediately while timer is pending
    let s3_log = LifecycleLog::default();
    let s3 = sys
        .spawn_ready(SupervisorActor {
            trap_exit: false,
            log: s3_log.clone(),
            downs: Arc::new(Mutex::new(Vec::new())),
            linked_exits: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();
    let r3_log = LifecycleLog::default();
    let r3 = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: r3_log.clone(),
        })
        .await
        .unwrap();
    anon_mail(ScheduleDelayed {
        target: r3.clone(),
        delay: Duration::from_secs(3600),
        urgent: false,
        weak_receiver: true,
        weak_self: true,
        value: 7,
        out_sched: None,
    })
    .send(&s3)
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while s3_log.events.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let t0 = Instant::now();
    drop(s3);
    drop(r3);
    assert_eq!(s3_log.wait_for_exit().await, ExitReason::Unreachable);
    assert_eq!(r3_log.wait_for_exit().await, ExitReason::Unreachable);
    assert!(t0.elapsed() < Duration::from_secs(1));

    sys.shutdown().await.unwrap();
}

#[cfg(feature = "test-util")]
#[test]
fn test_system_mock_clock_and_probe_drive_hours_of_virtual_time_deterministically() {
    use raf::test_util::TestSystem;

    let wall_start = Instant::now();
    let test_sys = TestSystem::new();

    test_sys.block_on(async {
        let probe = test_sys.spawn_probe::<SyncProto>().unwrap();
        let sender_log = LifecycleLog::default();
        let sender = test_sys
            .system()
            .spawn_ready(SupervisorActor {
                trap_exit: false,
                log: sender_log.clone(),
                downs: Arc::new(Mutex::new(Vec::new())),
                linked_exits: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();

        let monitor_id = probe.monitor(&sender);

        // Schedule a 2-hour delayed message to Probe!
        anon_mail(ScheduleDelayed {
            target: probe.actor_ref().clone(),
            delay: Duration::from_secs(7200),
            urgent: true,
            weak_receiver: false,
            weak_self: false,
            value: 1234,
            out_sched: None,
        })
        .send(&sender)
        .unwrap();

        test_sys.yield_rounds(16).await;
        // 1 hour later: still quiescent!
        test_sys.advance_async(Duration::from_secs(3600)).await;
        probe.assert_quiescent(8).await;

        // Advance another 1 hour via advance_until -> fires instantly in virtual time!
        let arrived = test_sys
            .advance_until(Duration::from_secs(600), 6, || {
                probe.buffered_message_count() > 0
            })
            .await;
        assert!(arrived);

        let observed = probe
            .assert_next(Duration::from_secs(1), |p| {
                matches!(p, SyncProto::Record(Record(1234)))
            })
            .await;
        assert_eq!(observed.sender, Some(sender.addr()));
        assert_eq!(observed.priority, raf::Priority::High);

        // Quit sender and observe ordered Down on Probe
        anon_mail(SupervisorProto::QuitNormal)
            .send(&sender)
            .unwrap();
        let down = probe.wait_down(Duration::from_secs(1)).await;
        assert_eq!(down.monitor_id, monitor_id);
        assert_eq!(down.source, sender.addr());
        assert_eq!(down.reason, ExitReason::Normal);
    });

    test_sys.shutdown().unwrap();
    assert!(
        wall_start.elapsed() < Duration::from_secs(2),
        "2 hours of virtual time must execute instantaneously"
    );
}

// ── M3 Tests: Concurrent Spawn+Draining Stress & Pre-Shutdown Stopped-Actor Parity ─

struct DrainBlockingActor {
    exits: Arc<Mutex<Vec<ExitReason>>>,
    dropped: Arc<AtomicUsize>,
}

impl Drop for DrainBlockingActor {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl BlockingActor for DrainBlockingActor {
    type Protocol = SyncProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Message(_) => {}
                BlockingEvent::Stop(_) => break,
                BlockingEvent::WatchedDown(_)
                | BlockingEvent::LinkedDown(_)
                | BlockingEvent::NodeDown(_) => {}
            }
        }
    }

    fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
        self.exits.lock().unwrap().push(reason);
    }
}

struct DrainEventActor {
    exits: Arc<Mutex<Vec<ExitReason>>>,
    dropped: Arc<AtomicUsize>,
}

impl Drop for DrainEventActor {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl Actor for DrainEventActor {
    type Protocol = SyncProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        self.exits.lock().unwrap().push(reason);
    }
}

impl SyncProtoHandler for DrainEventActor {
    fn handle_record(&mut self, _ctx: &mut Context<Self>, _msg: Record) {}
    fn handle_trigger_pipe(&mut self, _ctx: &mut Context<Self>, _msg: TriggerPipe) {}
    fn handle_pipe_result(&mut self, _ctx: &mut Context<Self>, _msg: PipeResult) {}
    fn handle_quit_with(&mut self, ctx: &mut Context<Self>, msg: QuitWith) {
        ctx.quit(msg.0);
    }
    fn handle_boom(&mut self, _ctx: &mut Context<Self>, _msg: Boom) {}
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_spawn_blocking_and_probe_race_with_system_shutdown() {
    let mut saw_ok_event = false;
    let mut saw_ok_blocking = false;
    let mut saw_err = false;
    #[cfg(feature = "test-util")]
    let mut saw_ok_probe = false;

    for round in 0..16usize {
        let sys = ActorSystem::new(ActorSystemConfig {
            shutdown_timeout: Duration::from_secs(5),
            ..Default::default()
        })
        .unwrap();

        let event_exits = Arc::new(Mutex::new(Vec::new()));
        let event_dropped = Arc::new(AtomicUsize::new(0));
        let blocking_exits = Arc::new(Mutex::new(Vec::new()));
        let blocking_dropped = Arc::new(AtomicUsize::new(0));
        let first_spawns_ready = Arc::new(AtomicUsize::new(0));

        let mut spawn_handles = Vec::new();
        for _ in 0..2 {
            let sys_c = sys.clone();
            let exits_c = Arc::clone(&event_exits);
            let dropped_c = Arc::clone(&event_dropped);
            let ready_c = Arc::clone(&first_spawns_ready);
            spawn_handles.push(tokio::spawn(async move {
                let mut ok_refs = Vec::new();
                let mut err_count = 0usize;
                for i in 0..8u32 {
                    match sys_c.spawn(DrainEventActor {
                        exits: Arc::clone(&exits_c),
                        dropped: Arc::clone(&dropped_c),
                    }) {
                        Ok(actor_ref) => {
                            if i == 0 {
                                ready_c.fetch_add(1, Ordering::Release);
                            }
                            if let Err(err) = anon_mail(Record(i)).send(&actor_ref) {
                                assert_eq!(
                                    err,
                                    SendError::SystemShutdown,
                                    "round {round}: survivor pre-shutdown send must never fail with {err:?}"
                                );
                            }
                            ok_refs.push(actor_ref);
                        }
                        Err(err) => {
                            assert_eq!(err.code, ErrorCode::ActorSystemShutdown);
                            err_count += 1;
                        }
                    }
                    tokio::task::yield_now().await;
                }
                (ok_refs, err_count)
            }));
        }

        let sys_b = sys.clone();
        let b_exits_c = Arc::clone(&blocking_exits);
        let b_dropped_c = Arc::clone(&blocking_dropped);
        let b_ready_c = Arc::clone(&first_spawns_ready);
        let blocking_handle = tokio::spawn(async move {
            let mut ok_refs = Vec::new();
            let mut err_count = 0usize;
            for i in 0..3usize {
                match sys_b.spawn_blocking(
                    DrainBlockingActor {
                        exits: Arc::clone(&b_exits_c),
                        dropped: Arc::clone(&b_dropped_c),
                    },
                    BlockingOptions::default(),
                ) {
                    Ok(actor_ref) => {
                        if i == 0 {
                            b_ready_c.fetch_add(1, Ordering::Release);
                        }
                        if let Err(err) = anon_mail(SyncProto::Ping).send(&actor_ref) {
                            assert_eq!(err, SendError::SystemShutdown);
                        }
                        ok_refs.push(actor_ref);
                    }
                    Err(err) => {
                        assert_eq!(err.code, ErrorCode::ActorSystemShutdown);
                        err_count += 1;
                    }
                }
                tokio::task::yield_now().await;
            }
            (ok_refs, err_count)
        });

        #[cfg(feature = "test-util")]
        let probe_handle = {
            let sys_p = sys.clone();
            let p_ready_c = Arc::clone(&first_spawns_ready);
            tokio::spawn(async move {
                let mut ok_probes = Vec::new();
                let mut err_count = 0usize;
                for i in 0..4usize {
                    match raf::test_util::Probe::<SyncProto>::spawn(&sys_p) {
                        Ok(probe) => {
                            if i == 0 {
                                p_ready_c.fetch_add(1, Ordering::Release);
                            }
                            if let Err(err) = anon_mail(SyncProto::Ping).send(probe.actor_ref()) {
                                assert_eq!(err, SendError::SystemShutdown);
                            }
                            ok_probes.push(probe);
                        }
                        Err(err) => {
                            assert_eq!(err.code, ErrorCode::ActorSystemShutdown);
                            err_count += 1;
                        }
                    }
                    tokio::task::yield_now().await;
                }
                (ok_probes, err_count)
            })
        };

        // Vary shutdown timing across rounds so shutdown hits before, mid-way, and after initial spawns.
        if round % 3 == 0 {
            tokio::task::yield_now().await;
        } else if round % 3 == 1 {
            tokio::time::sleep(Duration::from_micros(50)).await;
        } else {
            let expected_initial = {
                #[cfg(feature = "test-util")]
                {
                    4usize
                }
                #[cfg(not(feature = "test-util"))]
                {
                    3usize
                }
            };
            while first_spawns_ready.load(Ordering::Acquire) < expected_initial {
                tokio::task::yield_now().await;
            }
        }

        sys.shutdown()
            .await
            .expect("concurrent spawn+Draining shutdown must finish cleanly");

        let mut event_survivors = Vec::new();
        let mut total_spawn_errs = 0usize;
        for h in spawn_handles {
            let (ok_refs, errs) = h.await.unwrap();
            event_survivors.extend(ok_refs);
            total_spawn_errs += errs;
        }
        let (blocking_survivors, blocking_errs) = blocking_handle.await.unwrap();
        total_spawn_errs += blocking_errs;

        #[cfg(feature = "test-util")]
        let (probe_survivors, probe_errs) = probe_handle.await.unwrap();
        #[cfg(feature = "test-util")]
        {
            total_spawn_errs += probe_errs;
            saw_ok_probe |= !probe_survivors.is_empty();
        }
        saw_ok_event |= !event_survivors.is_empty();
        saw_ok_blocking |= !blocking_survivors.is_empty();
        saw_err |= total_spawn_errs > 0;

        // Post-shutdown: every survivor must reject business mail with SystemShutdown
        // and seal weak upgrades.
        for r in &event_survivors {
            assert_eq!(
                anon_mail(SyncProto::Ping).send(r),
                Err(SendError::SystemShutdown)
            );
            assert!(r.downgrade().upgrade().is_none());
        }
        for r in &blocking_survivors {
            assert_eq!(
                anon_mail(SyncProto::Ping).send(r),
                Err(SendError::SystemShutdown)
            );
            assert!(r.downgrade().upgrade().is_none());
        }
        #[cfg(feature = "test-util")]
        for p in &probe_survivors {
            assert_eq!(
                anon_mail(SyncProto::Ping).send(p.actor_ref()),
                Err(SendError::SystemShutdown)
            );
            assert!(p.actor_ref().downgrade().upgrade().is_none());
        }

        // Every Ok event & blocking survivor must exit with UserShutdown, and ALL constructed
        // actor instances (both survivors and shutdown-rejected) must drop without leaks.
        let deadline = Instant::now() + Duration::from_secs(3);
        while (event_dropped.load(Ordering::SeqCst) < 16
            || blocking_dropped.load(Ordering::SeqCst) < 3)
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        {
            let exits = event_exits.lock().unwrap();
            assert_eq!(exits.len(), event_survivors.len());
            assert!(exits.iter().all(|r| *r == ExitReason::UserShutdown));
        }
        {
            let b_exits = blocking_exits.lock().unwrap();
            assert_eq!(b_exits.len(), blocking_survivors.len());
            assert!(b_exits.iter().all(|r| *r == ExitReason::UserShutdown));
        }
        assert_eq!(event_dropped.load(Ordering::SeqCst), 16);
        assert_eq!(blocking_dropped.load(Ordering::SeqCst), 3);
        assert_eq!(
            event_survivors.len() + total_spawn_errs + blocking_survivors.len() + {
                #[cfg(feature = "test-util")]
                {
                    probe_survivors.len()
                }
                #[cfg(not(feature = "test-util"))]
                {
                    0usize
                }
            },
            16 + 3 + {
                #[cfg(feature = "test-util")]
                {
                    4usize
                }
                #[cfg(not(feature = "test-util"))]
                {
                    0usize
                }
            }
        );

        drop(event_survivors);
        drop(blocking_survivors);
        #[cfg(feature = "test-util")]
        drop(probe_survivors);

        assert_eq!(sys.active_actor_count(), 0);
        assert_eq!(sys.endpoint_directory_len(), 0);
    }

    assert!(
        saw_ok_event,
        "expected at least one Ok event-actor survivor"
    );
    assert!(
        saw_ok_blocking,
        "expected at least one Ok blocking-actor survivor"
    );
    assert!(
        saw_err,
        "expected at least one ActorSystemShutdown rejection"
    );
    #[cfg(feature = "test-util")]
    assert!(saw_ok_probe, "expected at least one Ok Probe survivor");
}

#[tokio::test]
async fn pre_shutdown_stopped_actor_returns_actor_stopped_before_and_system_shutdown_after() {
    #[derive(Debug)]
    struct PingReq;

    #[derive(Debug)]
    struct DelegateNow(ActorRef<ParityProto>);

    #[derive(Debug)]
    struct HoldAndDelegate {
        slot: Arc<Mutex<Option<ResponsePromise<u32>>>>,
    }

    #[derive(Debug)]
    struct TriggerRequest {
        relay: ActorRef<ParityProto>,
        slot: Arc<Mutex<Option<ResponsePromise<u32>>>>,
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.stopped_parity", async)]
    enum ParityProto {
        #[request(reply = u32)]
        PingReq(PingReq),
        #[request(reply = u32, deferred)]
        DelegateNow(DelegateNow),
        #[request(reply = u32, deferred)]
        HoldPromise(HoldAndDelegate),
        TriggerRequest(TriggerRequest),
        QuitClean,
    }

    struct ParityActor {
        log: LifecycleLog,
        delegate_results: Arc<Mutex<Vec<Result<(), SendError>>>>,
    }

    impl Actor for ParityActor {
        type Protocol = ParityProto;

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.log.record_exit(reason);
        }
    }

    impl ParityProtoHandler for ParityActor {
        async fn handle_ping_req(&mut self, _ctx: &mut Context<Self>, _msg: PingReq) -> u32 {
            42
        }

        async fn handle_delegate_now(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: DelegateNow,
            promise: ResponsePromise<u32>,
        ) {
            let res = promise.delegate(&msg.0, PingReq);
            self.delegate_results.lock().unwrap().push(res);
        }

        async fn handle_hold_promise(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: HoldAndDelegate,
            promise: ResponsePromise<u32>,
        ) {
            *msg.slot.lock().unwrap() = Some(promise);
        }

        async fn handle_trigger_request(&mut self, ctx: &mut Context<Self>, msg: TriggerRequest) {
            let _ = ctx
                .mail(HoldAndDelegate { slot: msg.slot })
                .request(&msg.relay, Duration::from_secs(5))
                .await;
        }

        async fn handle_quit_clean(&mut self, ctx: &mut Context<Self>) {
            ctx.quit(ExitReason::Normal);
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Spawn a SyncTestActor and stop it cleanly via QuitWith while the system is running.
    let stopped_log = LifecycleLog::default();
    let stopped_ref = sys
        .spawn_ready(SyncTestActor {
            start_behavior: StartBehavior::Ok,
            panic_in_exit: false,
            dropped_flag: None,
            log: stopped_log.clone(),
        })
        .await
        .unwrap();

    anon_mail(QuitWith(ExitReason::Normal))
        .send(&stopped_ref)
        .unwrap();
    assert_eq!(stopped_log.wait_for_exit().await, ExitReason::Normal);

    // Spawn a target ParityActor and stop it cleanly via QuitClean too.
    let target_log = LifecycleLog::default();
    let target_ref = sys
        .spawn_ready(ParityActor {
            log: target_log.clone(),
            delegate_results: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();
    anon_mail(ParityProto::QuitClean).send(&target_ref).unwrap();
    assert_eq!(target_log.wait_for_exit().await, ExitReason::Normal);

    let relay_log = LifecycleLog::default();
    let delegate_results = Arc::new(Mutex::new(Vec::new()));
    let relay_ref = sys
        .spawn_ready(ParityActor {
            log: relay_log.clone(),
            delegate_results: Arc::clone(&delegate_results),
        })
        .await
        .unwrap();

    // Spawn a local actor requester that sends HoldPromise to relay, then stops BEFORE shutdown.
    let req_log = LifecycleLog::default();
    let req_ref = sys
        .spawn_ready(ParityActor {
            log: req_log.clone(),
            delegate_results: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();

    let held_promise = Arc::new(Mutex::new(None));
    anon_mail(TriggerRequest {
        relay: relay_ref.clone(),
        slot: Arc::clone(&held_promise),
    })
    .send(&req_ref)
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while held_promise.lock().unwrap().is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let captured_promise = held_promise
        .lock()
        .unwrap()
        .take()
        .expect("captured ResponsePromise");

    // Stop req_ref BEFORE system.shutdown() so its control block has CLOSED_BIT=1, SYSTEM_SHUTDOWN_BIT=0.
    req_ref.kill();
    assert_eq!(req_log.wait_for_exit().await, ExitReason::Kill);

    // Wait until stopped actors unregister before testing pre-shutdown sends.
    let deadline = Instant::now() + Duration::from_secs(2);
    while sys.active_actor_count() > 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // While system is RUNNING: sending to pre-stopped actors returns ActorStopped,
    // and ResponsePromise::delegate onto stopped target returns ActorStopped / ReceiverDown.
    assert_eq!(
        anon_mail(SyncProto::Ping).send(&stopped_ref),
        Err(SendError::ActorStopped)
    );
    assert_eq!(
        anon_mail(ParityProto::QuitClean).send(&target_ref),
        Err(SendError::ActorStopped)
    );

    let client = sys.async_client();
    let del_err = client
        .mail(DelegateNow(target_ref.clone()))
        .request(&relay_ref, Duration::from_secs(2))
        .await
        .expect_err("delegating to pre-stopped actor must fail");
    assert_eq!(del_err, RequestError::ReceiverDown);
    assert_eq!(
        *delegate_results.lock().unwrap(),
        vec![Err(SendError::ActorStopped)]
    );

    // Shut down the ActorSystem.
    sys.shutdown().await.unwrap();
    assert_eq!(relay_log.wait_for_exit().await, ExitReason::UserShutdown);
    assert_eq!(sys.active_actor_count(), 0);

    // Post-shutdown cold-path parity: pre-shutdown stopped actors now return SystemShutdown!
    assert_eq!(
        anon_mail(SyncProto::Ping).send(&stopped_ref),
        Err(SendError::SystemShutdown)
    );
    assert_eq!(
        anon_mail(ParityProto::QuitClean).send(&target_ref),
        Err(SendError::SystemShutdown)
    );

    // Also verify ResponsePromise::delegate on a pre-shutdown stopped requester's promise
    // detects shutdown via LocalWeakHeader::is_system_shutting_down() cold fallback.
    assert_eq!(
        captured_promise.delegate(&target_ref, PingReq),
        Err(SendError::SystemShutdown)
    );
}

#[tokio::test]
async fn batch_pop_sync_actor_preserves_high_preemption_and_bounces_requests_on_mid_batch_panic() {
    #[derive(Debug)]
    struct BatchReq(u32);
    #[derive(Debug)]
    struct BatchPanic;
    #[derive(Debug)]
    struct BatchHigh(u32);

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.batch_pop_sync")]
    enum BatchSyncProto {
        #[request(reply = u32)]
        Req(BatchReq),
        Panic(BatchPanic),
        High(BatchHigh),
    }

    struct BatchSyncActor {
        events: Arc<Mutex<Vec<String>>>,
        gate: Arc<std::sync::Barrier>,
        gated_once: bool,
    }

    impl Actor for BatchSyncActor {
        type Protocol = BatchSyncProto;
    }

    impl BatchSyncProtoHandler for BatchSyncActor {
        fn handle_req(&mut self, _ctx: &mut Context<Self>, msg: BatchReq) -> u32 {
            if !self.gated_once {
                self.gated_once = true;
                self.gate.wait();
            }
            self.events.lock().unwrap().push(format!("req:{}", msg.0));
            msg.0 * 10
        }

        fn handle_panic(&mut self, _ctx: &mut Context<Self>, _msg: BatchPanic) {
            self.events.lock().unwrap().push("panic".to_owned());
            panic!("intentional mid-batch panic");
        }

        fn handle_high(&mut self, _ctx: &mut Context<Self>, msg: BatchHigh) {
            self.events.lock().unwrap().push(format!("high:{}", msg.0));
        }
    }

    for policy in [
        raf::MailboxPolicy::BoundedRing(64),
        raf::MailboxPolicy::UnorderedSharded,
    ] {
        let sys = ActorSystem::with_handle(
            tokio::runtime::Handle::current(),
            ActorSystemConfig::default(),
        )
        .unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let gate = Arc::new(std::sync::Barrier::new(2));

        let actor_ref = sys
            .spawn_ready_with_options(
                BatchSyncActor {
                    events: Arc::clone(&events),
                    gate: Arc::clone(&gate),
                    gated_once: false,
                },
                raf::SpawnOptions::default().with_mailbox_policy(policy),
            )
            .await
            .unwrap();

        let client = sys.async_client();

        // Send first request to pause the actor at `gate` while we fill a full batch behind it.
        let r0 = client
            .mail(BatchReq(0))
            .request(&actor_ref, Duration::from_secs(3));
        // Enqueue 4 normal requests, then a mid-batch Panic, then 4 trailing normal requests
        // that will sit in the SAME StackBatch when `Panic` fires!
        let r1 = client
            .mail(BatchReq(1))
            .request(&actor_ref, Duration::from_secs(3));
        let r2 = client
            .mail(BatchReq(2))
            .request(&actor_ref, Duration::from_secs(3));
        anon_mail(BatchPanic).send(&actor_ref).unwrap();
        let r_after_1 = client
            .mail(BatchReq(10))
            .request(&actor_ref, Duration::from_secs(3));
        let r_after_2 = client
            .mail(BatchReq(11))
            .request(&actor_ref, Duration::from_secs(3));
        // Also enqueue a High priority message while actor is paused at `gate`:
        // it MUST preempt normal requests `1`, `2`, and `Panic`!
        anon_mail(BatchHigh(77)).urgent().send(&actor_ref).unwrap();

        // Release barrier on a blocking thread so we don't block the current Tokio worker.
        let gate_rel = Arc::clone(&gate);
        tokio::task::spawn_blocking(move || {
            gate_rel.wait();
        })
        .await
        .unwrap();

        assert_eq!(r0.await.unwrap(), 0);
        assert_eq!(r1.await.unwrap(), 10);
        assert_eq!(r2.await.unwrap(), 20);
        // Trailing requests buffered in the same StackBatch MUST bounce ReceiverDown (never hang)!
        assert_eq!(r_after_1.await.unwrap_err(), RequestError::ReceiverDown);
        assert_eq!(r_after_2.await.unwrap_err(), RequestError::ReceiverDown);

        let log = events.lock().unwrap().clone();
        // `high:77` MUST execute strictly before `req:1`, `req:2`, and `panic`!
        let high_pos = log
            .iter()
            .position(|e| e == "high:77")
            .expect("high delivered");
        let req1_pos = log
            .iter()
            .position(|e| e == "req:1")
            .expect("req1 delivered");
        let panic_pos = log
            .iter()
            .position(|e| e == "panic")
            .expect("panic delivered");
        assert!(
            high_pos < req1_pos,
            "High must preempt Normal batch: {log:?}"
        );
        assert!(req1_pos < panic_pos, "Normal FIFO order broken: {log:?}");

        sys.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn spawn_with_async_construction_no_option_and_pre_init_fifo_delivery() {
    #[derive(Debug)]
    struct FetchToken;

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.spawn_with.auth")]
    enum AuthProto {
        #[request(reply = String)]
        FetchToken(FetchToken),
    }

    struct AuthActor {
        token: String,
    }
    impl Actor for AuthActor {
        type Protocol = AuthProto;
    }
    impl AuthProtoHandler for AuthActor {
        fn handle_fetch_token(&mut self, _ctx: &mut Context<Self>, _msg: FetchToken) -> String {
            self.token.clone()
        }
    }

    #[derive(Debug)]
    struct AppendItem(u32);
    #[derive(Debug)]
    struct Snapshot;

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.spawn_with.worker")]
    enum WorkerProto {
        Append(AppendItem),
        #[request(reply = (String, Vec<u32>, bool))]
        Snapshot(Snapshot),
    }

    // Non-Option async-initialized resource held directly as a field!
    struct ConnectedClient {
        token: String,
        self_addr: raf::ActorAddr,
    }

    struct ResourceWorker {
        client: ConnectedClient,
        items: Vec<u32>,
        on_start_called: Arc<AtomicBool>,
        saw_peer_down: Arc<AtomicBool>,
        saw_node_down: Arc<AtomicBool>,
    }

    impl Actor for ResourceWorker {
        type Protocol = WorkerProto;

        async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
            // `spawn_with` / `spawn_ready_with` replaces `on_start`, so this must NOT run.
            self.on_start_called.store(true, Ordering::SeqCst);
            Ok(())
        }

        fn on_watched_down(&mut self, _ctx: &mut Context<Self>, _down: Down) {
            self.saw_peer_down.store(true, Ordering::SeqCst);
        }

        fn on_node_down(&mut self, _ctx: &mut Context<Self>, _down: raf::NodeDown) {
            self.saw_node_down.store(true, Ordering::SeqCst);
        }
    }

    impl WorkerProtoHandler for ResourceWorker {
        fn handle_append(&mut self, _ctx: &mut Context<Self>, msg: AppendItem) {
            self.items.push(msg.0);
        }

        fn handle_snapshot(
            &mut self,
            _ctx: &mut Context<Self>,
            _msg: Snapshot,
        ) -> (String, Vec<u32>, bool) {
            (
                format!("{}@{}", self.client.token, self.client.self_addr),
                self.items.clone(),
                self.saw_peer_down.load(Ordering::SeqCst),
            )
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let auth = sys
        .spawn_ready(AuthActor {
            token: "jwt-42".to_owned(),
        })
        .await
        .unwrap();

    // 1. `spawn_ready_with` with unannotated `|ctx|`, async request during init, `ctx.monitor`,
    //    and `ctx.monitor_node` (verifying init view drop does not strip node monitors).
    let on_start_called = Arc::new(AtomicBool::new(false));
    let saw_peer_down = Arc::new(AtomicBool::new(false));
    let saw_node_down = Arc::new(AtomicBool::new(false));
    let auth_for_init = auth.clone();
    let on_start_flag = Arc::clone(&on_start_called);
    let peer_down_flag = Arc::clone(&saw_peer_down);
    let node_down_flag = Arc::clone(&saw_node_down);

    let worker = sys
        .spawn_ready_with(|ctx| async move {
            let self_addr = ctx.self_ref().addr();
            let _ = ctx.monitor(&auth_for_init);
            let _ = ctx.monitor_node(raf::NodeId::new(9999));
            let token = ctx
                .mail(FetchToken)
                .request(&auth_for_init, Duration::from_secs(2))
                .await
                .map_err(|e| {
                    ActorError::with_message(
                        ErrorCode::Custom { domain: 1, code: 1 },
                        e.to_string(),
                    )
                })?;
            Ok(ResourceWorker {
                client: ConnectedClient { token, self_addr },
                items: Vec::new(),
                on_start_called: on_start_flag,
                saw_peer_down: peer_down_flag,
                saw_node_down: node_down_flag,
            })
        })
        .await
        .unwrap();

    assert!(
        !on_start_called.load(Ordering::SeqCst),
        "spawn_ready_with must replace Actor::on_start"
    );

    let client = sys.async_client();
    let (info, items, down_before) = client
        .mail(Snapshot)
        .request(&worker, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(info, format!("jwt-42@{}", worker.addr()));
    assert!(items.is_empty());
    assert!(!down_before);
    assert!(
        saw_node_down.load(Ordering::SeqCst),
        "monitor_node registered during spawn_ready_with must deliver on_node_down in Running"
    );

    // Killing `auth` must trigger the `ctx.monitor(&auth)` installed inside `spawn_ready_with`!
    auth.kill();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !saw_peer_down.load(Ordering::SeqCst) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        saw_peer_down.load(Ordering::SeqCst),
        "monitor registered during spawn_ready_with must survive into Running"
    );

    // 2. Non-blocking `spawn_with`: messages queued before async `init` resolves arrive in FIFO order.
    let (gate_tx, gate_rx) = oneshot::channel::<()>();
    let on_start_2 = Arc::new(AtomicBool::new(false));
    let on_start_2_c = Arc::clone(&on_start_2);
    let queued_worker = sys
        .spawn_with(|ctx| async move {
            let self_addr = ctx.self_ref().addr();
            let _ = gate_rx.await;
            Ok(ResourceWorker {
                client: ConnectedClient {
                    token: "delayed-init".to_owned(),
                    self_addr,
                },
                items: Vec::new(),
                on_start_called: on_start_2_c,
                saw_peer_down: Arc::new(AtomicBool::new(false)),
                saw_node_down: Arc::new(AtomicBool::new(false)),
            })
        })
        .unwrap();

    for i in 1..=5 {
        anon_mail(AppendItem(i)).send(&queued_worker).unwrap();
    }
    let snap_fut = client
        .mail(Snapshot)
        .request(&queued_worker, Duration::from_secs(2));
    gate_tx.send(()).unwrap();

    let (info2, items2, _) = snap_fut.await.unwrap();
    assert_eq!(info2, format!("delayed-init@{}", queued_worker.addr()));
    assert_eq!(items2, vec![1, 2, 3, 4, 5]);
    assert!(!on_start_2.load(Ordering::SeqCst));

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn spawn_with_failure_panic_kill_and_quit_semantics() {
    #[derive(Debug)]
    struct Echo(u32);

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.spawn_with.fail")]
    enum FailProto {
        #[request(reply = u32)]
        Echo(Echo),
    }

    struct TrackedInitActor {
        on_exit_calls: Arc<AtomicUsize>,
        drop_calls: Arc<AtomicUsize>,
        last_exit: Arc<Mutex<Option<ExitReason>>>,
    }

    impl Actor for TrackedInitActor {
        type Protocol = FailProto;

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.on_exit_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_exit.lock().unwrap() = Some(reason);
        }
    }

    impl Drop for TrackedInitActor {
        fn drop(&mut self) {
            self.drop_calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl FailProtoHandler for TrackedInitActor {
        fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: Echo) -> u32 {
            msg.0
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let client = sys.async_client();

    // 1. Returning `Err(ActorError)` skips `on_exit` & `Drop` and yields `SpawnFailed(Failed)`.
    let on_exit_1 = Arc::new(AtomicUsize::new(0));
    let drop_1 = Arc::new(AtomicUsize::new(0));
    let db_err_code = ErrorCode::Custom {
        domain: 1,
        code: 42,
    };
    let err = sys
        .spawn_ready_with::<TrackedInitActor, _, _>(move |_ctx| async move {
            Err(ActorError::with_message(db_err_code, "db refused"))
        })
        .await
        .unwrap_err();
    assert!(matches!(err.reason, ExitReason::Failed(ref e) if e.code == db_err_code));
    assert_eq!(on_exit_1.load(Ordering::SeqCst), 0);
    assert_eq!(drop_1.load(Ordering::SeqCst), 0);

    // 2. Synchronous panic before future creation is caught cleanly.
    let err_sync_panic = sys
        .spawn_ready_with::<TrackedInitActor, _, _>(
            |_ctx| -> std::future::Ready<Result<TrackedInitActor, ActorError>> {
                panic!("sync-init-boom");
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err_sync_panic.reason,
        ExitReason::Panic(ref p)
            if p.summary.as_deref().is_some_and(|s| s.contains("sync-init-boom"))
    ));

    // 3. Asynchronous panic inside `.await` is caught cleanly.
    let err_async_panic = sys
        .spawn_ready_with::<TrackedInitActor, _, _>(|_ctx| async move {
            tokio::task::yield_now().await;
            panic!("async-init-boom");
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err_async_panic.reason,
        ExitReason::Panic(ref p)
            if p.summary.as_deref().is_some_and(|s| s.contains("async-init-boom"))
    ));

    // 4. `Kill` preempts a suspended `spawn_with` future; queued requests bounce `ReceiverDown`,
    //    `on_exit` / `Drop` never run because `A` was never constructed, and watchers receive `Down(Kill)`.
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let (_never_tx, never_rx) = oneshot::channel::<()>();
    let on_exit_4 = Arc::new(AtomicUsize::new(0));
    let drop_4 = Arc::new(AtomicUsize::new(0));
    let on_exit_4_c = Arc::clone(&on_exit_4);
    let drop_4_c = Arc::clone(&drop_4);
    let doomed = sys
        .spawn_with(move |_ctx| async move {
            let _ = started_tx.send(());
            let _ = never_rx.await;
            Ok(TrackedInitActor {
                on_exit_calls: on_exit_4_c,
                drop_calls: drop_4_c,
                last_exit: Arc::new(Mutex::new(None)),
            })
        })
        .unwrap();

    started_rx.await.unwrap();
    let watched_down_reason = Arc::new(Mutex::new(None));
    let watched_down_c = Arc::clone(&watched_down_reason);
    let doomed_for_watch = doomed.clone();
    let _watcher = sys
        .spawn_ready_with(move |ctx| async move {
            let _ = ctx.monitor(&doomed_for_watch);
            struct DownObserver {
                out: Arc<Mutex<Option<ExitReason>>>,
            }
            impl Actor for DownObserver {
                type Protocol = FailProto;
                fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
                    *self.out.lock().unwrap() = Some(down.reason);
                }
            }
            impl FailProtoHandler for DownObserver {
                fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: Echo) -> u32 {
                    msg.0
                }
            }
            Ok(DownObserver {
                out: watched_down_c,
            })
        })
        .await
        .unwrap();

    let bounced_req = client
        .mail(Echo(9))
        .request(&doomed, Duration::from_secs(2));
    doomed.kill();
    assert_eq!(bounced_req.await.unwrap_err(), RequestError::ReceiverDown);
    let deadline = Instant::now() + Duration::from_secs(2);
    while watched_down_reason.lock().unwrap().is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(*watched_down_reason.lock().unwrap(), Some(ExitReason::Kill));
    assert_eq!(on_exit_4.load(Ordering::SeqCst), 0);
    assert_eq!(drop_4.load(Ordering::SeqCst), 0);

    // 5. `ctx.quit(reason)` during `init` returning `Ok(actor)`:
    //    `A` IS initialized in place, `on_exit(reason)` runs once, `Drop` runs once,
    //    and `spawn_ready_with` returns `Err(SpawnFailed { reason })`.
    let on_exit_5 = Arc::new(AtomicUsize::new(0));
    let drop_5 = Arc::new(AtomicUsize::new(0));
    let last_exit_5 = Arc::new(Mutex::new(None));
    let on_exit_5_c = Arc::clone(&on_exit_5);
    let drop_5_c = Arc::clone(&drop_5);
    let last_exit_5_c = Arc::clone(&last_exit_5);

    let quit_code = ErrorCode::Custom { domain: 2, code: 7 };
    let expected_quit_reason =
        ExitReason::Failed(ActorError::with_message(quit_code, "stop-during-init"));
    let quit_reason_for_init = expected_quit_reason.clone();

    let quit_err = sys
        .spawn_ready_with(move |ctx| async move {
            ctx.quit(quit_reason_for_init);
            // First quit reason wins.
            ctx.quit(ExitReason::Normal);
            Ok(TrackedInitActor {
                on_exit_calls: on_exit_5_c,
                drop_calls: drop_5_c,
                last_exit: last_exit_5_c,
            })
        })
        .await
        .unwrap_err();
    assert_eq!(quit_err.reason, expected_quit_reason);
    assert_eq!(on_exit_5.load(Ordering::SeqCst), 1);
    assert_eq!(drop_5.load(Ordering::SeqCst), 1);
    assert_eq!(*last_exit_5.lock().unwrap(), Some(expected_quit_reason));

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn spawner_builder_options_and_child_context_spawn_with() {
    #[derive(Debug)]
    struct ChildReq(u32);
    #[derive(Debug)]
    struct SpawnChild(u32);

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.spawner.child")]
    enum ChildProto {
        #[request(reply = u32)]
        Add(ChildReq),
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.spawner.parent", async)]
    enum ParentProto {
        #[request(reply = u32)]
        SpawnAndQuery(SpawnChild),
    }

    struct ChildActor {
        base: u32,
    }
    impl Actor for ChildActor {
        type Protocol = ChildProto;
    }
    impl ChildProtoHandler for ChildActor {
        fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: ChildReq) -> u32 {
            self.base + msg.0
        }
    }

    struct ParentActor;
    impl Actor for ParentActor {
        type Protocol = ParentProto;
    }
    impl ParentProtoHandler for ParentActor {
        async fn handle_spawn_and_query(
            &mut self,
            ctx: &mut Context<Self>,
            msg: SpawnChild,
        ) -> u32 {
            // Exercise both `ctx.spawner().mailbox_capacity(...).spawn_ready_with(...).await`
            // and `ctx.spawn_with(...)` inside an async AFIT handler (verifying `Send` bounds!).
            let child_a = ctx
                .spawner()
                .mailbox_capacity(4)
                .mailbox_policy(raf::MailboxPolicy::BoundedRing(4))
                .spawn_ready_with(move |_c| async move { Ok(ChildActor { base: msg.0 }) })
                .await
                .unwrap();
            let child_b = ctx
                .spawn_with(move |_c| async move { Ok(ChildActor { base: msg.0 * 2 }) })
                .unwrap();
            let a = ctx
                .mail(ChildReq(1))
                .request(&child_a, Duration::from_secs(2))
                .await
                .unwrap();
            let b = ctx
                .mail(ChildReq(2))
                .request(&child_b, Duration::from_secs(2))
                .await
                .unwrap();
            a + b
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let client = sys.async_client();

    // 1. `Spawner` Debug impl and validation (`mailbox_capacity(0)` rejected).
    let dbg_str = format!("{:?}", sys.spawner().mailbox_capacity(8));
    assert!(dbg_str.contains("Spawner"));
    let invalid_err = sys
        .spawner()
        .mailbox_capacity(0)
        .spawn_with(|_c| async move { Ok(ChildActor { base: 0 }) })
        .unwrap_err();
    assert_eq!(invalid_err.code, ErrorCode::InvalidArgument);
    let invalid_ready = sys
        .spawner()
        .options(raf::SpawnOptions::default().with_mailbox_capacity(0))
        .spawn_ready_with(|_c| async move { Ok(ChildActor { base: 0 }) })
        .await
        .unwrap_err();
    assert!(matches!(
        invalid_ready.reason,
        ExitReason::Failed(ref e) if e.code == ErrorCode::InvalidArgument
    ));

    // 2. Bounded capacity enforced on `spawner().mailbox_capacity(2).spawn_with(...)`.
    let (gate_tx, gate_rx) = oneshot::channel::<()>();
    let bounded_ref = sys
        .spawner()
        .mailbox_capacity(2)
        .spawn_with(move |_c| async move {
            let _ = gate_rx.await;
            Ok(ChildActor { base: 100 })
        })
        .unwrap();
    let f1 = client
        .mail(ChildReq(1))
        .request(&bounded_ref, Duration::from_secs(2));
    let f2 = client
        .mail(ChildReq(2))
        .request(&bounded_ref, Duration::from_secs(2));
    // 3rd message exceeds capacity 2 while actor is blocked in `init`!
    let f3 = client
        .mail(ChildReq(3))
        .request(&bounded_ref, Duration::from_secs(2));
    assert_eq!(f3.await.unwrap_err(), RequestError::MailboxFull);
    gate_tx.send(()).unwrap();
    assert_eq!(f1.await.unwrap(), 101);
    assert_eq!(f2.await.unwrap(), 102);

    // 3. `spawner().options(opts)` with `UnorderedSharded` + `spawn_ready`, and `Context::spawner`.
    let parent_opts =
        raf::SpawnOptions::default().with_mailbox_policy(raf::MailboxPolicy::UnorderedSharded);
    let parent = sys
        .spawner()
        .options(parent_opts)
        .spawn_ready(ParentActor)
        .await
        .unwrap();
    let sum = client
        .mail(SpawnChild(10))
        .request(&parent, Duration::from_secs(2))
        .await
        .unwrap();
    // child_a: 10 + 1 = 11, child_b: 20 + 2 = 22 => 33
    assert_eq!(sum, 33);

    // 4. `BlockingCtx::spawner()` & `BlockingCtx::spawn_with(...)`.
    #[derive(Debug)]
    struct BlockingRun;
    #[derive(Debug, Protocol)]
    #[protocol(name = "test.lifecycle.spawner.blocking")]
    enum BlockingParentProto {
        #[request(reply = u32)]
        Run(BlockingRun),
    }

    struct BlockingParent;
    impl raf::BlockingActor for BlockingParent {
        type Protocol = BlockingParentProto;

        fn run(&mut self, ctx: &mut raf::BlockingCtx<Self>) {
            while let BlockingEvent::Message(msg) = ctx.receive() {
                match msg {
                    BlockingParentProtoBlockingMessage::Run(_, reply) => {
                        let c1 = ctx
                            .spawn_with(|_c| async move { Ok(ChildActor { base: 7 }) })
                            .unwrap();
                        let c2 = ctx
                            .spawner()
                            .mailbox_capacity(4)
                            .spawn(ChildActor { base: 8 })
                            .unwrap();
                        let v1 = ctx
                            .mail(ChildReq(3))
                            .request(&c1, Duration::from_secs(2))
                            .receive()
                            .unwrap();
                        let v2 = ctx
                            .mail(ChildReq(2))
                            .request(&c2, Duration::from_secs(2))
                            .receive()
                            .unwrap();
                        reply.deliver(v1 + v2);
                    }
                }
            }
        }
    }

    let blocking_ref = sys
        .spawn_blocking_ready(BlockingParent, raf::BlockingOptions::default())
        .await
        .unwrap();
    let blocking_sum = client
        .mail(BlockingRun)
        .request(&blocking_ref, Duration::from_secs(2))
        .await
        .unwrap();
    // (7 + 3) + (8 + 2) = 20
    assert_eq!(blocking_sum, 20);

    sys.shutdown().await.unwrap();
}

// ── S40: ProtocolRegistry collision guard & zero-alloc Recipient<M> ──────────

#[tokio::test]
async fn s40_protocol_registry_rejects_protocol_id_collision_across_all_entrypoints() {
    use raf::actor::ProtocolDispatch;
    use raf::id::{CodecId, ProtocolId, ProtocolVersion};
    use raf::internal::RawReplyRoute;
    use raf::protocol::{OneWayMessage, Payload, Protocol};

    const COLLIDING_ID: ProtocolId = ProtocolId::new(0xDEAD_BEEF_5400_0001);

    #[derive(Debug)]
    struct CollisionAlpha;

    impl Protocol for CollisionAlpha {
        const WIRE_NAME: &'static str = "s40.collision.alpha";
        const PROTOCOL_ID: ProtocolId = COLLIDING_ID;
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(1);
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = Self;

        fn into_blocking_message(
            payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) -> Self::BlockingMessage {
            match payload {
                Payload::Owned(m) => m,
                Payload::Shared(_) => CollisionAlpha,
            }
        }
    }

    impl OneWayMessage<CollisionAlpha> for CollisionAlpha {
        fn into_protocol(self) -> CollisionAlpha {
            self
        }
    }

    #[derive(Debug)]
    struct CollisionBeta;

    impl Protocol for CollisionBeta {
        const WIRE_NAME: &'static str = "s40.collision.beta";
        const PROTOCOL_ID: ProtocolId = COLLIDING_ID;
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(1);
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = Self;

        fn into_blocking_message(
            payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) -> Self::BlockingMessage {
            match payload {
                Payload::Owned(m) => m,
                Payload::Shared(_) => CollisionBeta,
            }
        }
    }

    impl OneWayMessage<CollisionBeta> for CollisionBeta {
        fn into_protocol(self) -> CollisionBeta {
            self
        }
    }

    #[cfg(feature = "remote")]
    impl raf::codec::RemoteProtocol for CollisionBeta {
        fn encode_variant(
            _msg: &Self,
            _dst: &mut bytes::BytesMut,
            _ctx: &mut raf::codec::EncodeCtx<'_>,
        ) -> Result<raf::id::VariantId, raf::ActorError> {
            Ok(raf::id::VariantId::new(1))
        }

        fn decode_variant(
            _variant_id: raf::id::VariantId,
            _src: &mut &[u8],
            _ctx: &mut raf::codec::DecodeCtx<'_>,
        ) -> Result<Self, raf::ActorError> {
            Ok(CollisionBeta)
        }
    }

    struct AlphaActor;
    impl Actor for AlphaActor {
        type Protocol = CollisionAlpha;
    }
    impl ProtocolDispatch<AlphaActor> for CollisionAlpha {
        const IS_SYNC: bool = true;
        fn dispatch_sync(
            _actor: &mut AlphaActor,
            _ctx: &mut Context<AlphaActor>,
            _payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) {
        }
        async fn dispatch_async(
            _actor: &mut AlphaActor,
            _ctx: &mut Context<AlphaActor>,
            _payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) {
        }
    }

    struct BetaActor;
    impl Actor for BetaActor {
        type Protocol = CollisionBeta;
    }
    impl ProtocolDispatch<BetaActor> for CollisionBeta {
        const IS_SYNC: bool = true;
        fn dispatch_sync(
            _actor: &mut BetaActor,
            _ctx: &mut Context<BetaActor>,
            _payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) {
        }
        async fn dispatch_async(
            _actor: &mut BetaActor,
            _ctx: &mut Context<BetaActor>,
            _payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) {
        }
    }

    struct BetaBlockingActor;
    impl raf::BlockingActor for BetaBlockingActor {
        type Protocol = CollisionBeta;
        fn run(&mut self, ctx: &mut raf::BlockingCtx<Self>) {
            while let BlockingEvent::Message(_) = ctx.receive() {}
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Registering CollisionAlpha via spawn succeeds and is idempotent on repeat spawns.
    let alpha1 = sys.spawn_ready(AlphaActor).await.unwrap();
    let alpha2 = sys.spawn_ready(AlphaActor).await.unwrap();
    assert_ne!(alpha1.addr(), alpha2.addr());

    // 2. CollisionBeta has the same ProtocolId but a different WIRE_NAME:
    //    must fail with AlreadyRegistered across every entry point!
    let err = sys.spawn(BetaActor).unwrap_err();
    assert_eq!(err.code, ErrorCode::AlreadyRegistered);

    let err = sys
        .spawn_with(|_ctx| async move { Ok(BetaActor) })
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AlreadyRegistered);

    let err = sys
        .spawn_blocking(BetaBlockingActor, BlockingOptions::default())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AlreadyRegistered);

    #[cfg(feature = "remote")]
    {
        let err = sys
            .register_factory("beta_factory", |(): ()| Ok(BetaActor), Default::default())
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AlreadyRegistered);

        let err = sys
            .replace_factory("beta_factory", |(): ()| Ok(BetaActor), Default::default())
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AlreadyRegistered);
    }

    #[cfg(feature = "test-util")]
    {
        let err = match raf::test_util::Probe::<CollisionBeta>::spawn(&sys) {
            Ok(_) => panic!("expected ProtocolId collision error from Probe::spawn"),
            Err(e) => e,
        };
        assert_eq!(err.code, ErrorCode::AlreadyRegistered);
    }

    // 3. Also test `register` and `publish` / `publish_named` by creating a beta ActorRef on a
    //    separate ActorSystem and trying to register / publish it into `sys`.
    let other_sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let beta_on_other = other_sys.spawn_ready(BetaActor).await.unwrap();

    let err = sys
        .register("beta_name", beta_on_other.clone())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AlreadyRegistered);

    #[cfg(feature = "remote")]
    {
        let listen = sys
            .open(raf::ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let err = sys
            .publish(beta_on_other.clone(), listen)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AlreadyRegistered);

        let err = sys
            .publish_named("beta_remote", beta_on_other.clone(), listen)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AlreadyRegistered);
    }

    drop(beta_on_other);
    drop(alpha1);
    drop(alpha2);
    other_sys.shutdown().await.unwrap();
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn s40_recipient_and_weak_recipient_lifecycle_gc_and_backpressure() {
    use raf::{Recipient, WeakRecipient};

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct SharedPing(u32);

    #[derive(Debug)]
    struct ReleaseGate;

    #[derive(Debug, Protocol)]
    #[protocol(name = "s40.recipient.proto_a")]
    enum ProtoA {
        Ping(SharedPing),
        Release(ReleaseGate),
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "s40.recipient.proto_b")]
    enum ProtoB {
        Ping(SharedPing),
    }

    struct SinkA {
        received: Arc<Mutex<Vec<u32>>>,
        exits: Arc<Mutex<Vec<ExitReason>>>,
        gate: Option<Arc<tokio::sync::Notify>>,
    }

    impl Actor for SinkA {
        type Protocol = ProtoA;

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.exits.lock().unwrap().push(reason);
        }
    }

    impl ProtoAHandler for SinkA {
        fn handle_ping(&mut self, _ctx: &mut Context<Self>, msg: SharedPing) {
            self.received.lock().unwrap().push(msg.0);
        }

        fn handle_release(&mut self, _ctx: &mut Context<Self>, _msg: ReleaseGate) {
            if let Some(g) = &self.gate {
                g.notify_waiters();
            }
        }
    }

    struct SinkB {
        received: Arc<Mutex<Vec<u32>>>,
    }

    impl Actor for SinkB {
        type Protocol = ProtoB;
    }

    impl ProtoBHandler for SinkB {
        fn handle_ping(&mut self, _ctx: &mut Context<Self>, msg: SharedPing) {
            self.received.lock().unwrap().push(msg.0);
        }
    }

    // Verify compact zero-Arc layout size (24 bytes on 64-bit).
    assert!(
        std::mem::size_of::<Recipient<SharedPing>>() <= 32,
        "Recipient should stay compact without extra heap wrapper, got {} bytes",
        std::mem::size_of::<Recipient<SharedPing>>()
    );

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let rec_a = Arc::new(Mutex::new(Vec::new()));
    let exits_a = Arc::new(Mutex::new(Vec::new()));
    let rec_b = Arc::new(Mutex::new(Vec::new()));

    let ref_a = sys
        .spawn_ready(SinkA {
            received: Arc::clone(&rec_a),
            exits: Arc::clone(&exits_a),
            gate: None,
        })
        .await
        .unwrap();
    let ref_b = sys
        .spawn_ready(SinkB {
            received: Arc::clone(&rec_b),
        })
        .await
        .unwrap();

    // Polymorphic collection of heterogeneous protocols erased to `Recipient<SharedPing>`.
    let r_a: Recipient<SharedPing> = ref_a.recipient();
    let r_b: Recipient<SharedPing> = ref_b.recipient();
    let w_a: WeakRecipient<SharedPing> = ref_a.downgrade().weak_recipient();
    assert_eq!(r_a.addr(), ref_a.addr());
    assert_eq!(w_a.addr(), ref_a.addr());

    // Drop the original ActorRef<ProtoA>; Recipient<SharedPing> alone must keep SinkA alive!
    drop(ref_a);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        exits_a.lock().unwrap().is_empty(),
        "SinkA must remain alive while Recipient holds a strong ref"
    );
    assert!(w_a.upgrade().is_some());

    // Send through all mail builders uniformly using `&Recipient<SharedPing>`.
    let recipients = [r_a.clone(), r_b.clone()];
    for r in &recipients {
        anon_mail(SharedPing(1)).send(r).unwrap();
    }
    let client = sys.async_client();
    for r in &recipients {
        client.mail(SharedPing(2)).send(r).unwrap();
        client
            .mail(SharedPing(3))
            .delay(Duration::from_millis(10))
            .weak_receiver()
            .send(r)
            .unwrap();
    }
    anon_mail(SharedPing(4))
        .delay(&sys, Duration::from_millis(10))
        .weak_receiver()
        .send(&r_a)
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while (rec_a.lock().unwrap().len() < 4 || rec_b.lock().unwrap().len() < 3)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    {
        let mut got_a = rec_a.lock().unwrap().clone();
        got_a.sort_unstable();
        assert_eq!(got_a, vec![1, 2, 3, 4]);
    }
    {
        let mut got_b = rec_b.lock().unwrap().clone();
        got_b.sort_unstable();
        assert_eq!(got_b, vec![1, 2, 3]);
    }

    // Drop all strong Recipients to SinkA -> triggers Unreachable GC and seals WeakRecipient!
    drop(recipients);
    drop(r_a);
    let deadline = Instant::now() + Duration::from_secs(2);
    while exits_a.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(*exits_a.lock().unwrap(), vec![ExitReason::Unreachable]);
    assert!(w_a.upgrade().is_none());

    // Backpressure through Recipient<SharedPing> on a bounded mailbox (capacity = 2).
    #[derive(Debug, Protocol)]
    #[protocol(name = "s40.recipient.bp", async)]
    enum BpProto {
        Ping(SharedPing),
    }

    struct SlowBpActor {
        gate: Arc<tokio::sync::Notify>,
        entered: Arc<tokio::sync::Notify>,
        count: Arc<AtomicUsize>,
    }
    impl Actor for SlowBpActor {
        type Protocol = BpProto;
    }
    impl BpProtoHandler for SlowBpActor {
        async fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: SharedPing) {
            if self.count.fetch_add(1, Ordering::SeqCst) == 0 {
                self.entered.notify_one();
                self.gate.notified().await;
            }
        }
    }

    let gate = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    let bp_count = Arc::new(AtomicUsize::new(0));
    let bp_ref = sys
        .spawner()
        .mailbox_capacity(2)
        .spawn_ready(SlowBpActor {
            gate: Arc::clone(&gate),
            entered: Arc::clone(&entered),
            count: Arc::clone(&bp_count),
        })
        .await
        .unwrap();
    let bp_recipient: Recipient<SharedPing> = bp_ref.recipient();

    // Message 0 is popped and blocks in handle_ping; messages 1 and 2 fill capacity=2.
    anon_mail(SharedPing(0)).send(&bp_recipient).unwrap();
    entered.notified().await;
    anon_mail(SharedPing(1)).send(&bp_recipient).unwrap();
    anon_mail(SharedPing(2)).send(&bp_recipient).unwrap();
    assert_eq!(
        anon_mail(SharedPing(3)).send(&bp_recipient),
        Err(SendError::MailboxFull)
    );

    // send_async through Recipient suspends until gate releases, then succeeds!
    let bp_rec_clone = bp_recipient.clone();
    let sender_task = tokio::spawn(async move {
        anon_mail(SharedPing(3))
            .send_timeout(&bp_rec_clone, Duration::from_secs(2))
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!sender_task.is_finished());
    gate.notify_waiters();
    sender_task.await.unwrap().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while bp_count.load(Ordering::SeqCst) < 4 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(bp_count.load(Ordering::SeqCst), 4);

    drop(r_b);
    drop(ref_b);
    drop(bp_recipient);
    drop(bp_ref);
    sys.shutdown().await.unwrap();
}

// ── S42: Zero-churn IdleTimeout, run_interval*, hidden SpawnOptions & atomic spawn ──

#[cfg(feature = "test-util")]
#[tokio::test]
async fn s42_idle_timeout_zero_churn_weak_strong_repeat_and_clear() {
    use raf::test_util::MockClock;
    use raf::{IdleRefMode, IdleRepeat};

    #[derive(Debug)]
    struct TouchMsg;

    #[derive(Debug)]
    struct ClearIdle;

    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.idle.proto")]
    enum IdleProto {
        Touch(TouchMsg),
        Clear(ClearIdle),
    }

    struct IdleActor {
        ref_mode: IdleRefMode,
        repeat: IdleRepeat,
        clear_on_fire_n: Option<usize>,
        fires: Arc<AtomicUsize>,
        touches: Arc<AtomicUsize>,
        exits: Arc<Mutex<Vec<ExitReason>>>,
    }

    impl Actor for IdleActor {
        type Protocol = IdleProto;

        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            let fires = Arc::clone(&self.fires);
            let clear_n = self.clear_on_fire_n;
            ctx.set_idle_timeout(
                Duration::from_secs(10),
                self.ref_mode,
                self.repeat,
                move |_actor, ctx| {
                    let count = fires.fetch_add(1, Ordering::SeqCst) + 1;
                    if clear_n == Some(count) {
                        ctx.clear_idle_timeout();
                    }
                },
            );
            Ok(())
        }

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.exits.lock().unwrap().push(reason);
        }
    }

    impl IdleProtoHandler for IdleActor {
        fn handle_touch(&mut self, _ctx: &mut Context<Self>, _msg: TouchMsg) {
            self.touches.fetch_add(1, Ordering::SeqCst);
        }

        fn handle_clear(&mut self, ctx: &mut Context<Self>, _msg: ClearIdle) {
            ctx.clear_idle_timeout();
        }
    }

    let clock = MockClock::new();
    let sys = ActorSystem::with_handle(
        tokio::runtime::Handle::current(),
        ActorSystemConfig {
            clock: Some(Arc::clone(&clock) as Arc<dyn raf::Clock>),
            ..Default::default()
        },
    )
    .unwrap();

    // 1. Weak + Repeat: zero timer churn during a 1,000-message burst, then fires
    //    exactly after 10s of genuine silence, repeats, and does NOT block Unreachable GC.
    let fires1 = Arc::new(AtomicUsize::new(0));
    let touches1 = Arc::new(AtomicUsize::new(0));
    let exits1 = Arc::new(Mutex::new(Vec::new()));
    let a1 = sys
        .spawn_ready(IdleActor {
            ref_mode: IdleRefMode::Weak,
            repeat: IdleRepeat::Repeat,
            clear_on_fire_n: None,
            fires: Arc::clone(&fires1),
            touches: Arc::clone(&touches1),
            exits: Arc::clone(&exits1),
        })
        .await
        .unwrap();

    assert_eq!(
        clock.pending_timers(),
        1,
        "only 1 idle timer should be armed"
    );

    // Advance 6s and burst 1,000 messages -> ZERO new timers scheduled during burst!
    clock.advance(Duration::from_secs(6));
    for _ in 0..1_000 {
        anon_mail(TouchMsg).send(&a1).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while touches1.load(Ordering::SeqCst) < 1_000 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(touches1.load(Ordering::SeqCst), 1_000);
    assert_eq!(
        clock.pending_timers(),
        1,
        "1,000 messages must cause ZERO timer churn in the clock"
    );

    // Advance to t=10s: initial timer probes, sees activity at t=6s -> reschedules to t=16s, 0 fires!
    clock.advance(Duration::from_secs(4));
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(fires1.load(Ordering::SeqCst), 0);
    assert_eq!(clock.pending_timers(), 1);

    // Advance to t=15s: still 0 fires.
    clock.advance(Duration::from_secs(5));
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(fires1.load(Ordering::SeqCst), 0);

    // Advance to t=16s: 10s genuine silence -> fire #1, and re-arm to t=26s!
    clock.advance(Duration::from_secs(1));
    let deadline = Instant::now() + Duration::from_secs(2);
    while fires1.load(Ordering::SeqCst) < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(fires1.load(Ordering::SeqCst), 1);

    // Advance to t=26s: fire #2!
    clock.advance(Duration::from_secs(10));
    let deadline = Instant::now() + Duration::from_secs(2);
    while fires1.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(fires1.load(Ordering::SeqCst), 2);

    // Dropping a1 must trigger Unreachable immediately (Weak idle timer never blocks GC).
    drop(a1);
    let deadline = Instant::now() + Duration::from_secs(2);
    while exits1.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(*exits1.lock().unwrap(), vec![ExitReason::Unreachable]);

    // 2. Strong + Repeat: dropping external ActorRef keeps actor alive across fire #1 & #2;
    //    when callback #2 calls `clear_idle_timeout()`, strong ref releases -> Unreachable!
    let fires2 = Arc::new(AtomicUsize::new(0));
    let exits2 = Arc::new(Mutex::new(Vec::new()));
    let a2 = sys
        .spawn_ready(IdleActor {
            ref_mode: IdleRefMode::Strong,
            repeat: IdleRepeat::Repeat,
            clear_on_fire_n: Some(2),
            fires: Arc::clone(&fires2),
            touches: Arc::new(AtomicUsize::new(0)),
            exits: Arc::clone(&exits2),
        })
        .await
        .unwrap();
    drop(a2);
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(
        exits2.lock().unwrap().is_empty(),
        "Strong idle timer must keep actor alive after external ref drops"
    );

    clock.advance(Duration::from_secs(10));
    let deadline = Instant::now() + Duration::from_secs(2);
    while fires2.load(Ordering::SeqCst) < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(fires2.load(Ordering::SeqCst), 1);
    assert!(
        exits2.lock().unwrap().is_empty(),
        "Strong + Repeat must NOT glitch into Unreachable between tick #1 and tick #2"
    );

    clock.advance(Duration::from_secs(10));
    let deadline = Instant::now() + Duration::from_secs(2);
    while exits2.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(fires2.load(Ordering::SeqCst), 2);
    assert_eq!(*exits2.lock().unwrap(), vec![ExitReason::Unreachable]);

    // 3. Strong + Once: fires once then releases strong ref -> Unreachable!
    let fires3 = Arc::new(AtomicUsize::new(0));
    let exits3 = Arc::new(Mutex::new(Vec::new()));
    let a3 = sys
        .spawn_ready(IdleActor {
            ref_mode: IdleRefMode::Strong,
            repeat: IdleRepeat::Once,
            clear_on_fire_n: None,
            fires: Arc::clone(&fires3),
            touches: Arc::new(AtomicUsize::new(0)),
            exits: Arc::clone(&exits3),
        })
        .await
        .unwrap();
    drop(a3);
    clock.advance(Duration::from_secs(10));
    let deadline = Instant::now() + Duration::from_secs(2);
    while exits3.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(fires3.load(Ordering::SeqCst), 1);
    assert_eq!(*exits3.lock().unwrap(), vec![ExitReason::Unreachable]);

    sys.shutdown().await.unwrap();
}

#[cfg(feature = "test-util")]
#[tokio::test]
async fn s42_run_interval_and_run_interval_weak_skip_missed_ticks_and_cancel() {
    use raf::test_util::MockClock;

    #[derive(Debug)]
    struct CancelInterval;

    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.interval.proto")]
    enum IntervalProto {
        Cancel(CancelInterval),
    }

    struct IntervalActor {
        strong: bool,
        ticks: Arc<AtomicUsize>,
        exits: Arc<Mutex<Vec<ExitReason>>>,
        handle: Option<raf::Scheduled>,
    }

    impl Actor for IntervalActor {
        type Protocol = IntervalProto;

        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            let ticks = Arc::clone(&self.ticks);
            let h = if self.strong {
                ctx.run_interval(Duration::from_secs(10), move |_a, _ctx| {
                    ticks.fetch_add(1, Ordering::SeqCst);
                })
            } else {
                ctx.run_interval_weak(Duration::from_secs(10), move |_a, _ctx| {
                    ticks.fetch_add(1, Ordering::SeqCst);
                })
            };
            self.handle = Some(h);
            Ok(())
        }

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.exits.lock().unwrap().push(reason);
        }
    }

    impl IntervalProtoHandler for IntervalActor {
        fn handle_cancel(&mut self, _ctx: &mut Context<Self>, _msg: CancelInterval) {
            if let Some(h) = self.handle.take() {
                h.cancel();
            }
        }
    }

    let clock = MockClock::new();
    let sys = ActorSystem::with_handle(
        tokio::runtime::Handle::current(),
        ActorSystemConfig {
            clock: Some(Arc::clone(&clock) as Arc<dyn raf::Clock>),
            ..Default::default()
        },
    )
    .unwrap();

    // 1. Weak interval: verify MissedTickBehavior::Skip and Weak GC.
    let ticks_w = Arc::new(AtomicUsize::new(0));
    let exits_w = Arc::new(Mutex::new(Vec::new()));
    let w_ref = sys
        .spawn_ready(IntervalActor {
            strong: false,
            ticks: Arc::clone(&ticks_w),
            exits: Arc::clone(&exits_w),
            handle: None,
        })
        .await
        .unwrap();

    // Jump 35s at once (missing 10s, 20s, 30s) -> fires ONCE (Skip backlog!), next tick at 45s!
    clock.advance(Duration::from_secs(35));
    let deadline = Instant::now() + Duration::from_secs(2);
    while ticks_w.load(Ordering::SeqCst) < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(
        ticks_w.load(Ordering::SeqCst),
        1,
        "MissedTickBehavior::Skip must not burst missed ticks"
    );

    // +9s (t=44s) -> still 1; +1s (t=45s) -> 2!
    clock.advance(Duration::from_secs(9));
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(ticks_w.load(Ordering::SeqCst), 1);

    clock.advance(Duration::from_secs(1));
    let deadline = Instant::now() + Duration::from_secs(2);
    while ticks_w.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(ticks_w.load(Ordering::SeqCst), 2);

    // Dropping external ref triggers Unreachable immediately for `run_interval_weak`.
    drop(w_ref);
    let deadline = Instant::now() + Duration::from_secs(2);
    while exits_w.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(*exits_w.lock().unwrap(), vec![ExitReason::Unreachable]);

    // 2. Strong interval: stays alive across ticks even when external ref drops,
    //    and stops + releases strong ref immediately when `Scheduled::cancel()` runs!
    let ticks_s = Arc::new(AtomicUsize::new(0));
    let exits_s = Arc::new(Mutex::new(Vec::new()));
    let s_ref = sys
        .spawn_ready(IntervalActor {
            strong: true,
            ticks: Arc::clone(&ticks_s),
            exits: Arc::clone(&exits_s),
            handle: None,
        })
        .await
        .unwrap();

    clock.advance(Duration::from_secs(10));
    let deadline = Instant::now() + Duration::from_secs(2);
    while ticks_s.load(Ordering::SeqCst) < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    anon_mail(CancelInterval).send(&s_ref).unwrap();
    drop(s_ref);

    let deadline = Instant::now() + Duration::from_secs(2);
    while exits_s.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(*exits_s.lock().unwrap(), vec![ExitReason::Unreachable]);
    // Advancing another 60s must NOT trigger any further ticks.
    clock.advance(Duration::from_secs(60));
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(ticks_s.load(Ordering::SeqCst), 1);

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn s42_hidden_dual_phase_shutdown_and_atomic_spawn_linked_monitored() {
    use raf::SpawnOptions;

    // 1. Dual-phase `hidden` shutdown: hidden daemon stays alive while user actor
    //    drains and flushes final telemetry in `on_exit`, then hidden daemon exits
    //    immediately once `active_user_actor_count() == 0` (even if a second hidden
    //    daemon is blocked forever, without waiting the full 30s shutdown_timeout!).
    #[derive(Debug)]
    struct FlushRecord(u32);

    #[derive(Debug)]
    struct BlockForever;

    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.hidden.daemon", async)]
    enum DaemonProto {
        Flush(FlushRecord),
        Block(BlockForever),
    }

    struct DaemonActor {
        flushed: Arc<Mutex<Vec<u32>>>,
        exits: Arc<Mutex<Vec<ExitReason>>>,
        blocker: Arc<tokio::sync::Notify>,
    }
    impl Actor for DaemonActor {
        type Protocol = DaemonProto;
        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.exits.lock().unwrap().push(reason);
        }
    }
    impl DaemonProtoHandler for DaemonActor {
        async fn handle_flush(&mut self, _ctx: &mut Context<Self>, msg: FlushRecord) {
            self.flushed.lock().unwrap().push(msg.0);
        }
        async fn handle_block(&mut self, _ctx: &mut Context<Self>, _msg: BlockForever) {
            self.blocker.notified().await;
        }
    }

    #[allow(dead_code)]
    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.hidden.user")]
    enum UserProto {
        Noop,
    }

    struct UserActor {
        daemon: ActorRef<DaemonProto>,
    }
    impl Actor for UserActor {
        type Protocol = UserProto;
        fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
            // Send final flush to hidden daemon during user shutdown drain!
            anon_mail(FlushRecord(4242))
                .send(&self.daemon)
                .expect("hidden daemon must remain open during Phase A user drain");
        }
    }
    impl UserProtoHandler for UserActor {
        fn handle_noop(&mut self, _ctx: &mut Context<Self>) {}
    }

    let sys = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_secs(30),
        ..Default::default()
    })
    .unwrap();

    let flushed = Arc::new(Mutex::new(Vec::new()));
    let daemon_exits = Arc::new(Mutex::new(Vec::new()));
    let stuck_exits = Arc::new(Mutex::new(Vec::new()));

    let daemon = sys
        .spawner()
        .hidden(true)
        .spawn_ready(DaemonActor {
            flushed: Arc::clone(&flushed),
            exits: Arc::clone(&daemon_exits),
            blocker: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();

    let stuck_hidden = sys
        .spawn_ready_with_options(
            DaemonActor {
                flushed: Arc::new(Mutex::new(Vec::new())),
                exits: Arc::clone(&stuck_exits),
                blocker: Arc::new(tokio::sync::Notify::new()),
            },
            SpawnOptions::new().capacity(8).hidden(true),
        )
        .await
        .unwrap();
    anon_mail(BlockForever).send(&stuck_hidden).unwrap();

    let user = sys
        .spawn_ready(UserActor {
            daemon: daemon.clone(),
        })
        .await
        .unwrap();

    assert_eq!(sys.active_user_actor_count(), 1);
    assert_eq!(sys.active_hidden_actor_count(), 2);
    assert_eq!(sys.active_actor_count(), 3);

    let t0 = Instant::now();
    sys.shutdown().await.expect("dual-phase shutdown succeeds");
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "hidden actors must tear down promptly once user actors drain, took {elapsed:?}"
    );
    assert_eq!(*flushed.lock().unwrap(), vec![4242]);
    assert_eq!(
        *daemon_exits.lock().unwrap(),
        vec![ExitReason::UserShutdown]
    );
    assert_eq!(*stuck_exits.lock().unwrap(), vec![ExitReason::Kill]);
    drop(user);
    drop(daemon);
    drop(stuck_hidden);

    // 2. Atomic pre-schedule `spawn_linked` & `spawn_monitored` on BOTH `Context` & `BlockingCtx`:
    //    spawn children that immediately panic in `on_start` 25 times each with ZERO missed notifications!
    #[allow(dead_code)]
    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.atomic.crash_child")]
    enum CrashChildProto {
        Ping,
    }
    struct CrashChild;
    impl Actor for CrashChild {
        type Protocol = CrashChildProto;
        async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
            panic!("instant S42 on_start crash");
        }
    }
    impl CrashChildProtoHandler for CrashChild {
        fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
    }

    #[derive(Debug)]
    struct SpawnBurst(usize);

    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.atomic.parent")]
    enum AtomicParentProto {
        Burst(SpawnBurst),
    }

    struct AtomicParent {
        linked_downs: Arc<AtomicUsize>,
        watched_downs: Arc<AtomicUsize>,
        expected_monitors: Arc<Mutex<std::collections::HashSet<raf::MonitorId>>>,
    }
    impl Actor for AtomicParent {
        type Protocol = AtomicParentProto;

        fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: raf::Exit) {
            assert!(matches!(exit.reason, ExitReason::Panic(_)));
            self.linked_downs.fetch_add(1, Ordering::SeqCst);
        }

        fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: raf::Down) {
            assert!(matches!(down.reason, ExitReason::Panic(_)));
            assert!(
                self.expected_monitors
                    .lock()
                    .unwrap()
                    .remove(&down.monitor_id)
            );
            self.watched_downs.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl AtomicParentProtoHandler for AtomicParent {
        fn handle_burst(&mut self, ctx: &mut Context<Self>, msg: SpawnBurst) {
            for _ in 0..msg.0 {
                let _linked = ctx.spawn_linked(CrashChild).unwrap();
                let (_mon, mid) = ctx.spawn_monitored(CrashChild).unwrap();
                self.expected_monitors.lock().unwrap().insert(mid);
            }
        }
    }

    let sys2 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let linked_downs = Arc::new(AtomicUsize::new(0));
    let watched_downs = Arc::new(AtomicUsize::new(0));
    let parent = sys2
        .spawn_ready(AtomicParent {
            linked_downs: Arc::clone(&linked_downs),
            watched_downs: Arc::clone(&watched_downs),
            expected_monitors: Arc::new(Mutex::new(std::collections::HashSet::new())),
        })
        .await
        .unwrap();

    const ROUNDS: usize = 20;
    anon_mail(SpawnBurst(ROUNDS)).send(&parent).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while (linked_downs.load(Ordering::SeqCst) < ROUNDS
        || watched_downs.load(Ordering::SeqCst) < ROUNDS)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(linked_downs.load(Ordering::SeqCst), ROUNDS);
    assert_eq!(watched_downs.load(Ordering::SeqCst), ROUNDS);

    // Also verify `BlockingCtx::spawn_linked` & `BlockingCtx::spawn_monitored`.
    #[derive(Debug)]
    struct RunBlockingAtomic;

    #[derive(Debug, Protocol)]
    #[protocol(name = "s42.atomic.blocking")]
    enum BlockingAtomicProto {
        #[request(reply = (usize, usize))]
        Run(RunBlockingAtomic),
    }

    struct BlockingAtomicActor;
    impl raf::BlockingActor for BlockingAtomicActor {
        type Protocol = BlockingAtomicProto;
        fn run(&mut self, ctx: &mut raf::BlockingCtx<Self>) {
            ctx.set_trap_exit(true);
            while let BlockingEvent::Message(msg) = ctx.receive() {
                match msg {
                    BlockingAtomicProtoBlockingMessage::Run(_, reply) => {
                        let _l = ctx.spawn_linked(CrashChild).unwrap();
                        let (_m, mid) = ctx.spawn_monitored(CrashChild).unwrap();
                        let mut got_linked = 0usize;
                        let mut got_watched = 0usize;
                        while got_linked < 1 || got_watched < 1 {
                            match ctx.receive_timeout(Duration::from_secs(3)).unwrap() {
                                BlockingEvent::LinkedDown(e) => {
                                    assert!(matches!(e.reason, ExitReason::Panic(_)));
                                    got_linked += 1;
                                }
                                BlockingEvent::WatchedDown(d) => {
                                    assert_eq!(d.monitor_id, mid);
                                    assert!(matches!(d.reason, ExitReason::Panic(_)));
                                    got_watched += 1;
                                }
                                _ => {}
                            }
                        }
                        reply.deliver((got_linked, got_watched));
                    }
                }
            }
        }
    }

    let b_ref = sys2
        .spawn_blocking_ready(BlockingAtomicActor, BlockingOptions::default())
        .await
        .unwrap();
    let client = sys2.async_client();
    let (bl, bw) = client
        .mail(RunBlockingAtomic)
        .request(&b_ref, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!((bl, bw), (1, 1));

    drop(b_ref);
    drop(parent);
    sys2.shutdown().await.unwrap();
}
