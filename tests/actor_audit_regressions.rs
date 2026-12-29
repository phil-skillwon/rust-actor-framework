#![forbid(unsafe_code)]
#![cfg(feature = "macros")]

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use futures_core::Stream;
use raf::actor::{
    CompanionEvent, Down, Exit, IdleRefMode, IdleRepeat, NodeDown, Stash, StreamSubscription,
};
use raf::prelude::*;
use raf::runtime::TaskFailed;
use tokio::sync::Notify;

// ---------------------------------------------------------------------------
// Safe drop tracker & poll-counting future helpers (zero unsafe)
// ---------------------------------------------------------------------------

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct SafeCountingFuture<F> {
    inner: Pin<Box<F>>,
    polls: Arc<AtomicUsize>,
    on_first_poll: Option<Box<dyn FnOnce() + Send>>,
}

impl<F: Future> SafeCountingFuture<F> {
    fn new(fut: F, polls: Arc<AtomicUsize>) -> Self {
        Self {
            inner: Box::pin(fut),
            polls,
            on_first_poll: None,
        }
    }

    fn with_first_poll_hook(
        fut: F,
        polls: Arc<AtomicUsize>,
        hook: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            inner: Box::pin(fut),
            polls,
            on_first_poll: Some(Box::new(hook)),
        }
    }
}

impl<F: Future> Future for SafeCountingFuture<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        let res = self.inner.as_mut().poll(cx);
        if res.is_pending()
            && let Some(hook) = self.on_first_poll.take()
        {
            hook();
        }
        res
    }
}

// ---------------------------------------------------------------------------
// ACT-B1: pipe_to_self & pipe_to_self_urgent backpressure on full bounded mailbox
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct PipeResult {
    tag: &'static str,
    outcome: Result<u32, TaskFailed>,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.b1.pipe_full")]
enum PipeFullProto {
    #[variant(async)]
    HoldWhileFull {
        entered: Arc<Notify>,
        pipes_launched: Arc<Notify>,
        release: Arc<Notify>,
        all_done: Arc<Notify>,
    },
    Filler,
    Piped(PipeResult),
}

type PipeLog = Arc<Mutex<Vec<(&'static str, Result<u32, TaskFailed>)>>>;

struct PipeFullActor {
    received: PipeLog,
    all_done: Option<Arc<Notify>>,
}

impl Actor for PipeFullActor {
    type Protocol = PipeFullProto;
}

impl PipeFullProtoHandler for PipeFullActor {
    async fn handle_hold_while_full(
        &mut self,
        ctx: &mut Context<Self>,
        entered: Arc<Notify>,
        pipes_launched: Arc<Notify>,
        release: Arc<Notify>,
        all_done: Arc<Notify>,
    ) {
        self.all_done = Some(all_done);
        // Step 1: Let test fill the 1-slot bounded mailbox while we stay in this handler.
        let gate_n = Arc::new(Notify::new());
        let gate_u = Arc::new(Notify::new());
        entered.notify_one();
        pipes_launched.notified().await;

        // Step 2: Mailbox is now 100% full (Filler occupies the sole slot).
        // Launch normal, urgent, and aborted pipe_to_self tasks and wait until
        // the normal & urgent futures finish computing while the mailbox is still full.
        let done_n = Arc::new(Notify::new());
        let done_n_tx = Arc::clone(&done_n);
        let gate_n_rx = Arc::clone(&gate_n);
        let _h1 = ctx.pipe_to_self(
            async move {
                gate_n_rx.notified().await;
                done_n_tx.notify_one();
                101u32
            },
            |outcome| {
                PipeFullProto::Piped(PipeResult {
                    tag: "normal",
                    outcome,
                })
            },
        );

        let done_u = Arc::new(Notify::new());
        let done_u_tx = Arc::clone(&done_u);
        let gate_u_rx = Arc::clone(&gate_u);
        let _h2 = ctx.pipe_to_self_urgent(
            async move {
                gate_u_rx.notified().await;
                done_u_tx.notify_one();
                202u32
            },
            |outcome| {
                PipeFullProto::Piped(PipeResult {
                    tag: "urgent",
                    outcome,
                })
            },
        );

        let h3 = ctx.pipe_to_self(std::future::pending::<u32>(), |outcome| {
            PipeFullProto::Piped(PipeResult {
                tag: "aborted",
                outcome,
            })
        });
        // Abort while the 1-slot mailbox is full.
        h3.abort();
        // Release normal and urgent futures and wait for them to complete while mailbox is STILL full.
        let wn = done_n.notified();
        let wu = done_u.notified();
        gate_n.notify_one();
        gate_u.notify_one();
        wn.await;
        wu.await;

        // Yield once so both tasks enter `send_envelope_async` and hit `MailboxFull`.
        tokio::task::yield_now().await;

        // Wait for caller release (caller verifies mailbox is STILL full), then exit handler.
        release.notified().await;
    }

    fn handle_filler(&mut self, _ctx: &mut Context<Self>) {}

    fn handle_piped(&mut self, _ctx: &mut Context<Self>, res: PipeResult) {
        let mut guard = self.received.lock().unwrap();
        guard.push((res.tag, res.outcome));
        if guard.len() == 3
            && let Some(done) = self.all_done.take()
        {
            done.notify_one();
        }
    }
}

#[test]
fn act_b1_pipe_to_self_delivers_all_results_and_abort_on_full_bounded_mailbox() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let received = Arc::new(Mutex::new(Vec::new()));
        let actor = sys
            .spawn_ready_with_options(
                PipeFullActor {
                    received: Arc::clone(&received),
                    all_done: None,
                },
                SpawnOptions::default().with_mailbox_capacity(1),
            )
            .await
            .unwrap();
        let client = sys.async_client();

        let entered = Arc::new(Notify::new());
        let pipes_launched = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let all_done = Arc::new(Notify::new());

        let wait_entered = entered.notified();
        let wait_all = all_done.notified();

        client
            .mail(PipeFullProto::HoldWhileFull {
                entered: Arc::clone(&entered),
                pipes_launched: Arc::clone(&pipes_launched),
                release: Arc::clone(&release),
                all_done: Arc::clone(&all_done),
            })
            .send(&actor)
            .unwrap();
        wait_entered.await;

        // Fill the single bounded mailbox slot and confirm it is full.
        client.mail(PipeFullProto::Filler).send(&actor).unwrap();
        assert_eq!(
            client.mail(PipeFullProto::Filler).send(&actor),
            Err(SendError::MailboxFull)
        );

        // Let the actor launch & complete its 3 piped tasks while mailbox stays full.
        pipes_launched.notify_one();
        // Release the actor to drain Filler and accept the 3 backpressured pipe deliveries.
        release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), wait_all)
            .await
            .expect("all 3 piped results must be delivered despite full bounded mailbox");

        let mut got = received.lock().unwrap().clone();
        got.sort_by_key(|(tag, _)| *tag);
        assert_eq!(
            got,
            vec![
                ("aborted", Err(TaskFailed::Cancelled)),
                ("normal", Ok(101)),
                ("urgent", Ok(202)),
            ]
        );
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// ACT-B2 / ACT-P2: poll_with_3way_dispatch zero spurious double-polls
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct EchoReq(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.b2.worker")]
enum EchoWorkerProto {
    #[request(reply = u64)]
    Echo(EchoReq),
}

struct EchoWorker;
impl Actor for EchoWorker {
    type Protocol = EchoWorkerProto;
}
impl EchoWorkerProtoHandler for EchoWorker {
    fn handle_echo(&mut self, _ctx: &mut Context<Self>, req: EchoReq) -> u64 {
        req.0 + 1
    }
}

#[derive(Clone, Debug)]
struct Seq3Req(u64);

#[derive(Clone, Debug)]
struct ControlDuringAwaitReq {
    release: Arc<Notify>,
    entered: Arc<Notify>,
}

#[derive(Clone, Debug)]
struct NodeDownCountReq;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.b2.coord")]
enum B2CoordProto {
    #[request(reply = u64, async)]
    Seq3(Seq3Req),
    #[request(reply = usize, async)]
    ControlDuringAwait(ControlDuringAwaitReq),
    #[request(reply = usize)]
    NodeDownCount(NodeDownCountReq),
}

struct B2CoordActor {
    worker: ActorRef<EchoWorkerProto>,
    polls: Arc<AtomicUsize>,
    node_downs: usize,
}

impl Actor for B2CoordActor {
    type Protocol = B2CoordProto;

    fn on_node_down(&mut self, _ctx: &mut Context<Self>, _nd: NodeDown) {
        self.node_downs += 1;
    }
}

impl B2CoordProtoHandler for B2CoordActor {
    async fn handle_seq3(&mut self, ctx: &mut Context<Self>, req: Seq3Req) -> u64 {
        let t = Duration::from_secs(5);
        let a = SafeCountingFuture::new(
            ctx.mail(EchoReq(req.0)).request(&self.worker, t),
            Arc::clone(&self.polls),
        )
        .await
        .unwrap();
        let b = SafeCountingFuture::new(
            ctx.mail(EchoReq(a)).request(&self.worker, t),
            Arc::clone(&self.polls),
        )
        .await
        .unwrap();
        SafeCountingFuture::new(
            ctx.mail(EchoReq(b)).request(&self.worker, t),
            Arc::clone(&self.polls),
        )
        .await
        .unwrap()
    }

    async fn handle_control_during_await(
        &mut self,
        ctx: &mut Context<Self>,
        req: ControlDuringAwaitReq,
    ) -> usize {
        // Trigger a synchronous `ControlSignal::NodeDown` onto our own mailbox
        // while `SafeCountingFuture` returns `Poll::Pending` on its very first poll.
        let sys = ctx.system();
        let fake_remote = NodeId::new(0xBAD_F00D_1234_5678);
        let self_ref = ctx.self_ref();
        let _ = (&sys, &self_ref);
        let entered = Arc::clone(&req.entered);
        let release = Arc::clone(&req.release);
        let polls = Arc::clone(&self.polls);
        let ctx_ptr_nm = ctx.monitor_node(fake_remote);
        let _ = ctx_ptr_nm;
        // Wait until `release` fires; `monitor_node` already enqueued a `ControlSignal::NodeDown`
        // before this `.await`, and we also trigger a second `NodeDown` from inside the
        // first poll via an external notify handoff.
        SafeCountingFuture::with_first_poll_hook(
            async move {
                release.notified().await;
            },
            Arc::clone(&polls),
            move || {
                entered.notify_one();
            },
        )
        .await;
        // `on_node_down` MUST NOT have run re-entrantly during the `.await`.
        assert_eq!(self.node_downs, 0);
        polls.load(Ordering::SeqCst)
    }

    fn handle_node_down_count(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: NodeDownCountReq,
    ) -> usize {
        self.node_downs
    }
}

#[test]
fn act_b2_poll_with_3way_dispatch_eliminates_spurious_double_polls() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let worker = sys.spawn_ready(EchoWorker).await.unwrap();
        let polls = Arc::new(AtomicUsize::new(0));
        let coord = sys
            .spawn_ready(B2CoordActor {
                worker,
                polls: Arc::clone(&polls),
                node_downs: 0,
            })
            .await
            .unwrap();
        let client = sys.async_client();
        let t = Duration::from_secs(5);

        // 1. Sequential 3-RPC handler must perform at most 6 polls (exact minimum: 2 per RPC;
        //    previously performed 8 due to spurious double-poll after every reply).
        for round in 0..20u64 {
            polls.store(0, Ordering::SeqCst);
            let out = client
                .mail(Seq3Req(round))
                .request(&coord, t)
                .await
                .unwrap();
            assert_eq!(out, round + 3);
            let count = polls.load(Ordering::SeqCst);
            assert!(
                count <= 6,
                "expected at most 6 polls for 3 sequential RPCs, got {count} on round {round}"
            );
        }

        // 2. Non-Kill ControlSignal (`NodeDown`) arriving before/during `.await`
        //    is deferred without re-entrancy and without spuriously double-polling `fut`.
        polls.store(0, Ordering::SeqCst);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let wait_entered = entered.notified();
        let req_fut = client
            .mail(ControlDuringAwaitReq {
                release: Arc::clone(&release),
                entered: Arc::clone(&entered),
            })
            .request(&coord, t);
        let handle = tokio::spawn(req_fut);
        wait_entered.await;
        // Release after entering Pending; total polls should be exactly 2 (initial Pending + Ready).
        release.notify_one();
        let observed_polls = handle.await.unwrap().unwrap();
        assert_eq!(
            observed_polls, 2,
            "deferred non-Kill control signal must not cause spurious double-poll"
        );
        // After handler boundary, deferred `NodeDown` executes cleanly.
        let downs = client
            .mail(NodeDownCountReq)
            .request(&coord, t)
            .await
            .unwrap();
        assert_eq!(downs, 1);
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// ACT-B3 & ACT-B4: on_exit scheduling guards + stream_consumer cancellation/EOF
// ---------------------------------------------------------------------------

struct CountingStream {
    polls: Arc<AtomicUsize>,
    _dropped: DropFlag,
}

impl Stream for CountingStream {
    type Item = u32;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Poll::Pending
    }
}

struct PendingCancelStream {
    items_left: usize,
}

impl Stream for PendingCancelStream {
    type Item = u32;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if self.items_left > 0 {
            self.items_left -= 1;
            Poll::Ready(Some(1))
        } else {
            Poll::Pending
        }
    }
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.b3b4.exit_guard")]
enum ExitGuardProto {
    Item(u32),
    StopNow,
}

struct ExitGuardReport {
    delayed_cancelled: bool,
    delayed_weak_cancelled: bool,
    interval_cancelled: bool,
    stream_cancelled: bool,
    stream_polls: Arc<AtomicUsize>,
    delayed_dropped: Arc<AtomicBool>,
    delayed_weak_dropped: Arc<AtomicBool>,
    interval_dropped: Arc<AtomicBool>,
    idle_dropped: Arc<AtomicBool>,
    stream_dropped: Arc<AtomicBool>,
    exited: Arc<Notify>,
}

struct ExitGuardActor {
    report: Arc<Mutex<ExitGuardReport>>,
}

impl Actor for ExitGuardActor {
    type Protocol = ExitGuardProto;

    fn on_exit(&mut self, ctx: &mut Context<Self>, _reason: ExitReason) {
        let r = self.report.lock().unwrap();
        let d1 = DropFlag(Arc::clone(&r.delayed_dropped));
        let d2 = DropFlag(Arc::clone(&r.delayed_weak_dropped));
        let d3 = DropFlag(Arc::clone(&r.interval_dropped));
        let d4 = DropFlag(Arc::clone(&r.idle_dropped));
        let d5 = DropFlag(Arc::clone(&r.stream_dropped));
        let polls = Arc::clone(&r.stream_polls);
        let exited = Arc::clone(&r.exited);
        drop(r);

        let s1 = ctx.run_delayed(Duration::from_secs(3600), move |_, _| {
            let _ = &d1;
        });
        let s2 = ctx.run_delayed_weak(Duration::from_secs(3600), move |_, _| {
            let _ = &d2;
        });
        let s3 = ctx.run_interval(Duration::from_secs(3600), move |_, _| {
            let _ = &d3;
        });
        ctx.set_idle_timeout(
            Duration::from_secs(3600),
            IdleRefMode::Strong,
            IdleRepeat::Once,
            move |_, _| {
                let _ = &d4;
            },
        );
        let _nm = ctx.monitor_node(NodeId::new(0xCAFE_BABE));
        let sub = ctx.consume_stream_with_keepalive(
            CountingStream {
                polls,
                _dropped: d5,
            },
            4,
            ExitGuardProto::Item,
            || None,
        );

        let mut r = self.report.lock().unwrap();
        r.delayed_cancelled = s1.is_cancelled();
        r.delayed_weak_cancelled = s2.is_cancelled();
        r.interval_cancelled = s3.is_cancelled();
        r.stream_cancelled = sub.is_cancelled();
        drop(r);
        exited.notify_one();
    }
}

impl ExitGuardProtoHandler for ExitGuardActor {
    fn handle_item(&mut self, _ctx: &mut Context<Self>, _v: u32) {}

    fn handle_stop_now(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

#[test]
fn act_b3_b4_on_exit_scheduling_returns_cancelled_without_leaks_or_keepalives() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let exited = Arc::new(Notify::new());
        let report = Arc::new(Mutex::new(ExitGuardReport {
            delayed_cancelled: false,
            delayed_weak_cancelled: false,
            interval_cancelled: false,
            stream_cancelled: false,
            stream_polls: Arc::new(AtomicUsize::new(0)),
            delayed_dropped: Arc::new(AtomicBool::new(false)),
            delayed_weak_dropped: Arc::new(AtomicBool::new(false)),
            interval_dropped: Arc::new(AtomicBool::new(false)),
            idle_dropped: Arc::new(AtomicBool::new(false)),
            stream_dropped: Arc::new(AtomicBool::new(false)),
            exited: Arc::clone(&exited),
        }));

        let actor = sys
            .spawn_ready(ExitGuardActor {
                report: Arc::clone(&report),
            })
            .await
            .unwrap();
        let weak = actor.downgrade();
        let wait_exit = exited.notified();
        sys.async_client()
            .mail(ExitGuardProto::StopNow)
            .send(&actor)
            .unwrap();
        wait_exit.await;

        // Wait for actor to complete Steps 4-6 teardown (including `unregister_active_actor`).
        drop(actor);
        tokio::time::timeout(Duration::from_secs(5), async {
            while weak.upgrade().is_some()
                || sys.snapshot().active_user_actors > 0
                || sys.snapshot().active_detached_tasks > 0
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("actor must finish tearing down after on_exit");
        assert!(weak.upgrade().is_none());
        assert_eq!(sys.snapshot().active_user_actors, 0);
        assert_eq!(sys.snapshot().active_detached_tasks, 0);

        let r = report.lock().unwrap();
        assert!(
            r.delayed_cancelled,
            "run_delayed in on_exit must be cancelled"
        );
        assert!(
            r.delayed_weak_cancelled,
            "run_delayed_weak in on_exit must be cancelled"
        );
        assert!(
            r.interval_cancelled,
            "run_interval in on_exit must be cancelled"
        );
        assert!(
            r.stream_cancelled,
            "consume_stream in on_exit must return cancelled"
        );
        assert_eq!(
            r.stream_polls.load(Ordering::SeqCst),
            0,
            "stream passed to consume_stream in on_exit must never be polled"
        );
        assert!(r.delayed_dropped.load(Ordering::SeqCst));
        assert!(r.delayed_weak_dropped.load(Ordering::SeqCst));
        assert!(r.interval_dropped.load(Ordering::SeqCst));
        assert!(r.idle_dropped.load(Ordering::SeqCst));
        assert!(r.stream_dropped.load(Ordering::SeqCst));
    });

    sys.shutdown_blocking().unwrap();
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.b3.stream_cancel")]
enum StreamCancelProto {
    Item(u32),
    Done,
    StartPending {
        item_seen: Arc<Notify>,
        sub_out: Arc<Mutex<Option<StreamSubscription>>>,
    },
    StartFinite {
        count: usize,
        done_notify: Arc<Notify>,
        sub_out: Arc<Mutex<Option<StreamSubscription>>>,
    },
}

struct StreamCancelActor {
    item_seen: Option<Arc<Notify>>,
    done_notify: Option<Arc<Notify>>,
    received: usize,
    expected: usize,
}

impl Actor for StreamCancelActor {
    type Protocol = StreamCancelProto;
}

impl StreamCancelProtoHandler for StreamCancelActor {
    fn handle_item(&mut self, _ctx: &mut Context<Self>, _v: u32) {
        self.received += 1;
        if let Some(n) = self.item_seen.take() {
            n.notify_one();
        }
    }

    fn handle_done(&mut self, _ctx: &mut Context<Self>) {
        assert_eq!(self.received, self.expected);
        if let Some(n) = self.done_notify.take() {
            n.notify_one();
        }
    }

    fn handle_start_pending(
        &mut self,
        ctx: &mut Context<Self>,
        item_seen: Arc<Notify>,
        sub_out: Arc<Mutex<Option<StreamSubscription>>>,
    ) {
        self.item_seen = Some(item_seen);
        let sub = ctx.consume_stream(
            PendingCancelStream { items_left: 1 },
            1,
            StreamCancelProto::Item,
            || None,
        );
        *sub_out.lock().unwrap() = Some(sub);
    }

    fn handle_start_finite(
        &mut self,
        ctx: &mut Context<Self>,
        count: usize,
        done_notify: Arc<Notify>,
        sub_out: Arc<Mutex<Option<StreamSubscription>>>,
    ) {
        self.received = 0;
        self.expected = count;
        self.done_notify = Some(done_notify);
        struct VecStream(VecDeque<u32>);
        impl Stream for VecStream {
            type Item = u32;
            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut TaskContext<'_>,
            ) -> Poll<Option<Self::Item>> {
                Poll::Ready(self.0.pop_front())
            }
        }
        let items: VecDeque<u32> = (0..count as u32).collect();
        let sub =
            ctx.consume_stream_with_keepalive(VecStream(items), 8, StreamCancelProto::Item, || {
                Some(StreamCancelProto::Done)
            });
        *sub_out.lock().unwrap() = Some(sub);
    }
}

#[test]
fn act_b3_stream_cancel_after_credit_release_never_hangs_and_eof_releases_handle() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let actor = sys
            .spawn_ready(StreamCancelActor {
                item_seen: None,
                done_notify: None,
                received: 0,
                expected: 0,
            })
            .await
            .unwrap();
        let client = sys.async_client();

        // 1. Rapid cancel right after item #1 consumes credit and triggers `notify_one()`
        //    while stream is now `Pending` (exercises the `while notified.poll(cx).is_ready()` fix).
        for _ in 0..80 {
            let item_seen = Arc::new(Notify::new());
            let sub_out = Arc::new(Mutex::new(None));
            let wait_item = item_seen.notified();
            client
                .mail(StreamCancelProto::StartPending {
                    item_seen: Arc::clone(&item_seen),
                    sub_out: Arc::clone(&sub_out),
                })
                .send(&actor)
                .unwrap();
            wait_item.await;
            let sub = sub_out.lock().unwrap().take().unwrap();
            sub.cancel();
            assert!(sub.is_cancelled());
        }

        // Wait until all cancelled pullers exit cleanly.
        tokio::time::timeout(Duration::from_secs(5), async {
            while sys.snapshot().active_detached_tasks > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("all cancelled stream pullers must terminate cleanly without lost wakeup");

        // 2. Natural EOF releases keepalive and `task_handle`, allowing Unreachable GC
        //    even while caller still retains `StreamSubscription`.
        let done = Arc::new(Notify::new());
        let sub_out = Arc::new(Mutex::new(None));
        let wait_done = done.notified();
        client
            .mail(StreamCancelProto::StartFinite {
                count: 32,
                done_notify: Arc::clone(&done),
                sub_out: Arc::clone(&sub_out),
            })
            .send(&actor)
            .unwrap();
        wait_done.await;
        let _retained_sub = sub_out.lock().unwrap().take().unwrap();

        let weak = actor.downgrade();
        drop(actor);
        tokio::time::timeout(Duration::from_secs(5), async {
            while weak.upgrade().is_some() || sys.snapshot().active_detached_tasks > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect(
            "actor must reach Unreachable GC cleanly after stream EOF while subscription is held",
        );
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// ACT-B5: spawn_with init_ctx retained past adopt_init_transfer cleans up on drop
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct DropRetainedCtxReq;

#[derive(Clone, Debug)]
struct RetainedPingReq;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.b5.retained_init")]
enum RetainedInitProto {
    #[request(reply = ())]
    DropRetainedCtx(DropRetainedCtxReq),
    #[request(reply = ())]
    Ping(RetainedPingReq),
}

struct RetainedInitActor {
    retained_ctx: Option<Context<Self>>,
}

impl Actor for RetainedInitActor {
    type Protocol = RetainedInitProto;
}

impl RetainedInitProtoHandler for RetainedInitActor {
    fn handle_drop_retained_ctx(&mut self, _ctx: &mut Context<Self>, _req: DropRetainedCtxReq) {
        let _ = self.retained_ctx.take();
    }

    fn handle_ping(&mut self, _ctx: &mut Context<Self>, _req: RetainedPingReq) {}
}

#[test]
fn act_b5_retained_init_ctx_dropped_after_adoption_cleans_up_timers() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let interval_dropped = Arc::new(AtomicBool::new(false));
        let idle_dropped = Arc::new(AtomicBool::new(false));
        let interval_flag = DropFlag(Arc::clone(&interval_dropped));
        let idle_flag = DropFlag(Arc::clone(&idle_dropped));

        let actor = sys
            .spawn_ready_with(|init_ctx: Context<RetainedInitActor>| async move {
                let _iv = init_ctx.run_interval(Duration::from_secs(3600), move |_, _| {
                    let _ = &interval_flag;
                });
                init_ctx.set_idle_timeout(
                    Duration::from_secs(3600),
                    IdleRefMode::Strong,
                    IdleRepeat::Once,
                    move |_, _| {
                        let _ = &idle_flag;
                    },
                );
                let _nm = init_ctx.monitor_node(NodeId::new(0x1234_5678));
                // Retain `init_ctx` inside the actor so it drops AFTER `adopt_init_transfer`!
                Ok(RetainedInitActor {
                    retained_ctx: Some(init_ctx),
                })
            })
            .await
            .unwrap();

        let client = sys.async_client();
        let t = Duration::from_secs(5);
        client
            .mail(DropRetainedCtxReq)
            .request(&actor, t)
            .await
            .unwrap();
        client
            .mail(RetainedPingReq)
            .request(&actor, t)
            .await
            .unwrap();

        // Dropping `retained_ctx` after adoption must immediately cancel & drop its
        // interval and strong idle timeout so the actor is not pinned alive.
        let weak = actor.downgrade();
        drop(actor);
        tokio::time::timeout(Duration::from_secs(5), async {
            while weak.upgrade().is_some()
                || !interval_dropped.load(Ordering::SeqCst)
                || !idle_dropped.load(Ordering::SeqCst)
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("retained init_ctx timers must be cleaned up on drop after adoption");
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// ACT-B7: Recipient::send_async & send_timeout mailbox_full metrics accuracy
// ---------------------------------------------------------------------------

#[cfg(feature = "metrics")]
mod act_b7_metrics_test {
    use std::collections::HashMap;
    use std::sync::OnceLock;

    use metrics::{
        Counter, CounterFn, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    };

    use super::*;

    struct TestCounter(Arc<AtomicUsize>);
    impl CounterFn for TestCounter {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value as usize, Ordering::SeqCst);
        }
        fn absolute(&self, value: u64) {
            self.0.store(value as usize, Ordering::SeqCst);
        }
    }

    struct AuditRecorder {
        mailbox_full: Mutex<HashMap<String, Arc<AtomicUsize>>>,
    }

    impl AuditRecorder {
        fn count_for(&self, protocol: &str) -> usize {
            self.mailbox_full
                .lock()
                .unwrap()
                .get(protocol)
                .map_or(0, |c| c.load(Ordering::SeqCst))
        }
    }

    impl Recorder for AuditRecorder {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
            if key.name() == "raf.actor.mailbox_full_rejections_total"
                && let Some(label) = key.labels().find(|l| l.key() == "protocol")
            {
                let mut map = self.mailbox_full.lock().unwrap();
                let counter = map
                    .entry(label.value().to_owned())
                    .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
                    .clone();
                return Counter::from_arc(Arc::new(TestCounter(counter)));
            }
            Counter::noop()
        }

        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::noop()
        }
    }

    static RECORDER: OnceLock<&'static AuditRecorder> = OnceLock::new();

    fn audit_recorder() -> &'static AuditRecorder {
        RECORDER.get_or_init(|| {
            let rec: &'static AuditRecorder = Box::leak(Box::new(AuditRecorder {
                mailbox_full: Mutex::new(HashMap::new()),
            }));
            metrics::set_global_recorder(rec).expect("install audit metrics recorder");
            rec
        })
    }

    #[derive(Clone, Debug)]
    struct GateMsg {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[derive(Clone, Debug)]
    struct PingMsg(#[allow(dead_code)] u32);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "audit.b7.metrics")]
    enum B7Proto {
        #[variant(async)]
        Gate(GateMsg),
        Ping(PingMsg),
    }

    struct B7Actor {
        pings: Arc<AtomicUsize>,
        two_pings_done: Arc<Notify>,
    }
    impl Actor for B7Actor {
        type Protocol = B7Proto;
    }
    impl B7ProtoHandler for B7Actor {
        async fn handle_gate(&mut self, _ctx: &mut Context<Self>, msg: GateMsg) {
            msg.entered.notify_one();
            msg.release.notified().await;
        }
        fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: PingMsg) {
            if self.pings.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                self.two_pings_done.notify_one();
            }
        }
    }

    #[test]
    fn act_b7_recipient_send_async_and_send_timeout_count_mailbox_full_accurately() {
        let rec = audit_recorder();
        let sys = ActorSystem::new(ActorSystemConfig {
            worker_threads: Some(2),
            ..Default::default()
        })
        .unwrap();

        sys.block_on(async {
            let pings = Arc::new(AtomicUsize::new(0));
            let two_pings_done = Arc::new(Notify::new());
            let actor = sys
                .spawn_ready_with_options(
                    B7Actor {
                        pings: Arc::clone(&pings),
                        two_pings_done: Arc::clone(&two_pings_done),
                    },
                    SpawnOptions::default().with_mailbox_capacity(1),
                )
                .await
                .unwrap();
            let recipient = actor.recipient::<PingMsg>();
            let client = sys.async_client();

            let base = rec.count_for("audit.b7.metrics");

            // Hold actor in Gate and fill its 1-slot bounded mailbox.
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let wait_entered = entered.notified();
            client
                .mail(GateMsg {
                    entered: Arc::clone(&entered),
                    release: Arc::clone(&release),
                })
                .send(&actor)
                .unwrap();
            wait_entered.await;
            client.mail(PingMsg(1)).send(&recipient).unwrap();

            // 1. Poll `send_async` once deterministically so it hits `MailboxFull`
            //    and parks on `SpaceWaiterSlot`, then release the gate and confirm
            //    0 `mailbox_full` increments on backpressured success.
            let wait_two = two_pings_done.notified();
            let mut send_fut = Box::pin(client.mail(PingMsg(2)).send_async(&recipient));
            let first_poll = std::future::poll_fn(|cx| Poll::Ready(send_fut.as_mut().poll(cx))).await;
            assert!(
                first_poll.is_pending(),
                "send_async must observe MailboxFull and suspend while 1-slot mailbox is full"
            );
            release.notify_one();
            send_fut.await.unwrap();
            wait_two.await;
            assert_eq!(
                rec.count_for("audit.b7.metrics") - base,
                0,
                "successful backpressured Recipient::send_async must not increment mailbox_full metric"
            );

            // Re-fill mailbox for timeout tests (mailbox is now guaranteed drained).
            let entered2 = Arc::new(Notify::new());
            let release2 = Arc::new(Notify::new());
            let wait_entered2 = entered2.notified();
            client
                .mail(GateMsg {
                    entered: Arc::clone(&entered2),
                    release: Arc::clone(&release2),
                })
                .send(&actor)
                .unwrap();
            wait_entered2.await;
            client.mail(PingMsg(3)).send(&recipient).unwrap();

            // 2. `send_timeout` with non-zero timeout that times out must record EXACTLY 1 rejection.
            let err = client
                .mail(PingMsg(4))
                .send_timeout(&recipient, Duration::from_millis(15))
                .await;
            assert_eq!(err, Err(SendError::MailboxFull));
            assert_eq!(
                rec.count_for("audit.b7.metrics") - base,
                1,
                "timed-out Recipient::send_timeout must increment mailbox_full exactly once"
            );

            // 3. `send_timeout` with Duration::ZERO when full must record EXACTLY 1 rejection.
            let err0 = client
                .mail(PingMsg(5))
                .send_timeout(&recipient, Duration::ZERO)
                .await;
            assert_eq!(err0, Err(SendError::MailboxFull));
            assert_eq!(
                rec.count_for("audit.b7.metrics") - base,
                2,
                "zero-timeout Recipient::send_timeout on full mailbox must increment mailbox_full once"
            );

            release2.notify_one();
        });

        sys.shutdown_blocking().unwrap();
    }
}

// ---------------------------------------------------------------------------
// ActorCompanion: tokio::select! cancellation safety + watch/unwatch aliases
// ---------------------------------------------------------------------------

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.companion")]
enum AuditCompanionProto {
    Seq(u32),
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.companion_target")]
enum TargetProto {
    QuitNow,
}

struct TargetActor;
impl Actor for TargetActor {
    type Protocol = TargetProto;
}
impl TargetProtoHandler for TargetActor {
    fn handle_quit_now(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

#[test]
fn companion_next_select_cancellation_safety_and_watch_aliases() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let (comp_ref, mut companion) = sys
            .spawn_companion::<AuditCompanionProto>(Some(16))
            .unwrap();
        let client = sys.async_client();

        // 1. Verify `watch` / `watch_urgent` / `unwatch` aliases on `ActorCompanion`.
        let t_watched = sys.spawn_ready(TargetActor).await.unwrap();
        let t_unwatched = sys.spawn_ready(TargetActor).await.unwrap();
        let m_keep = companion.watch_urgent(&t_watched);
        let m_drop = companion.watch(&t_unwatched);
        companion.unwatch(m_drop);

        client
            .mail(TargetProto::QuitNow)
            .send(&t_unwatched)
            .unwrap();
        client.mail(TargetProto::QuitNow).send(&t_watched).unwrap();

        let ev = tokio::time::timeout(Duration::from_secs(5), companion.next())
            .await
            .expect("watched target must deliver WatchedDown")
            .unwrap();
        match ev {
            CompanionEvent::WatchedDown(Down {
                source,
                reason,
                monitor_id,
            }) => {
                assert_eq!(source, t_watched.addr());
                assert_eq!(reason, ExitReason::Normal);
                assert_eq!(monitor_id, m_keep);
            }
            other => panic!("expected WatchedDown for watched target, got {other:?}"),
        }

        // 2. Repeatedly cancel `companion.next()` inside `tokio::select!` while
        //    concurrently sending messages, then verify strict FIFO zero-loss delivery.
        let total = 60u32;
        for i in 0..total {
            let cancel_now = Notify::new();
            cancel_now.notify_one();
            tokio::select! {
                biased;
                _ = cancel_now.notified() => {}
                _ = companion.next() => panic!("mailbox was empty before send"),
            }
            client
                .mail(AuditCompanionProto::Seq(i))
                .send(&comp_ref)
                .unwrap();
            let got = tokio::time::timeout(Duration::from_secs(5), companion.next())
                .await
                .expect("companion.next() must never lose wakeup after select! cancellation")
                .unwrap();
            match got {
                CompanionEvent::Message {
                    msg: AuditCompanionProtoBlockingMessage::Seq(v),
                    ..
                } => assert_eq!(v, i),
                other => panic!("expected Seq({i}), got {other:?}"),
            }
        }

        let comp_weak = comp_ref.downgrade();
        companion.close(ExitReason::Normal);
        assert!(comp_weak.upgrade().is_none());
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// Stash::push_request preserves original Priority::High from Normal handler
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct HighStashReq(u32);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.stash_prio")]
enum StashPrioProto {
    #[request(reply = u32, deferred)]
    HighReq(HighStashReq),
    StashDeferredInNormal,
    NormalMarker,
    FlushAll,
}

struct StashPrioActor {
    held: Option<(HighStashReq, ResponsePromise<u32>)>,
    stash: Stash<StashPrioProto>,
    ready: bool,
    order: Arc<Mutex<Vec<&'static str>>>,
    all_seen: Arc<Notify>,
}

impl Actor for StashPrioActor {
    type Protocol = StashPrioProto;

    fn on_linked_down(&mut self, _ctx: &mut Context<Self>, _exit: Exit) {}
}

impl StashPrioProtoHandler for StashPrioActor {
    fn handle_high_req(
        &mut self,
        _ctx: &mut Context<Self>,
        req: HighStashReq,
        promise: ResponsePromise<u32>,
    ) {
        if !self.ready {
            self.held = Some((req, promise));
        } else {
            let mut o = self.order.lock().unwrap();
            o.push("high_req");
            if o.len() == 2 {
                self.all_seen.notify_one();
            }
            promise.deliver(req.0 * 10);
        }
    }

    fn handle_stash_deferred_in_normal(&mut self, ctx: &mut Context<Self>) {
        // Stash a Normal message FIRST, then stash the deferred High request from
        // this `Priority::Normal` handler. If `push_request` preserves the
        // promise's `Priority::High`, `HighReq` will preempt `NormalMarker` on
        // `unstash_all`; if downgraded to Normal, FIFO would deliver `NormalMarker` first.
        self.stash.push(ctx, StashPrioProto::NormalMarker).unwrap();
        let (req, promise) = self.held.take().expect("high req already arrived");
        self.stash.push_request(ctx, req, promise).unwrap();
    }

    fn handle_normal_marker(&mut self, _ctx: &mut Context<Self>) {
        let mut o = self.order.lock().unwrap();
        o.push("normal_marker");
        if o.len() == 2 {
            self.all_seen.notify_one();
        }
    }

    fn handle_flush_all(&mut self, ctx: &mut Context<Self>) {
        self.ready = true;
        self.stash.unstash_all(ctx);
    }
}

#[test]
fn stash_push_request_preserves_original_high_priority() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let order = Arc::new(Mutex::new(Vec::new()));
        let all_seen = Arc::new(Notify::new());
        let actor = sys
            .spawn_ready(StashPrioActor {
                held: None,
                stash: Stash::new(16),
                ready: false,
                order: Arc::clone(&order),
                all_seen: Arc::clone(&all_seen),
            })
            .await
            .unwrap();
        let client = sys.async_client();

        // `request()` synchronously enqueues `HighReq` into the actor's High lane
        // before returning its future, so subsequent Normal messages are ordered behind it.
        let wait_all = all_seen.notified();
        let req_fut = client
            .mail(HighStashReq(7))
            .urgent()
            .request(&actor, Duration::from_secs(5));
        // `request()` has ALREADY enqueued `HighReq` into the actor's High lane!
        client
            .mail(StashPrioProto::StashDeferredInNormal)
            .send(&actor)
            .unwrap();
        client
            .mail(StashPrioProto::FlushAll)
            .send(&actor)
            .unwrap();

        let reply = req_fut.await.unwrap();
        assert_eq!(reply, 70);
        tokio::time::timeout(Duration::from_secs(5), wait_all)
            .await
            .expect("both messages must be processed");

        assert_eq!(
            *order.lock().unwrap(),
            vec!["high_req", "normal_marker"],
            "stashed Priority::High request must preempt Normal messages even when stashed from a Normal handler"
        );
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// ACT3-B1: pipe_to_self captures internal_view (never blocks drop-shutdown)
// ---------------------------------------------------------------------------

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "audit.act3.b1.pipe_drop")]
enum PipeDropProto {
    StartPending,
    Piped,
}

struct PipeDropActor {
    fut_dropped: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
}

impl Actor for PipeDropActor {
    type Protocol = PipeDropProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
        self.exited.store(true, Ordering::SeqCst);
    }
}

impl PipeDropProtoHandler for PipeDropActor {
    fn handle_start_pending(&mut self, ctx: &mut Context<Self>) {
        let flag = DropFlag(Arc::clone(&self.fut_dropped));
        let _h = ctx.pipe_to_self(
            async move {
                let _keep = flag;
                std::future::pending::<()>().await;
            },
            |_| PipeDropProto::Piped,
        );
    }

    fn handle_piped(&mut self, _ctx: &mut Context<Self>) {}
}

#[test]
fn act3_b1_pipe_to_self_does_not_block_drop_shutdown() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    let fut_dropped = Arc::new(AtomicBool::new(false));
    let exited = Arc::new(AtomicBool::new(false));
    let actor = sys.block_on(async {
        let a = sys
            .spawn_ready(PipeDropActor {
                fut_dropped: Arc::clone(&fut_dropped),
                exited: Arc::clone(&exited),
            })
            .await
            .unwrap();
        sys.async_client()
            .mail(PipeDropProto::StartPending)
            .send(&a)
            .unwrap();
        // Wait until the pipe_to_self detached task is actually registered.
        tokio::time::timeout(Duration::from_secs(2), async {
            while sys.snapshot().active_detached_tasks == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("pipe_to_self detached task must be registered");
        a
    });
    let weak = actor.downgrade();
    drop(actor);
    // Drop the sole external `ActorSystem` handle WITHOUT calling `shutdown()`.
    // Previously `pipe_to_self` promoted `external_owners` via `sys.clone()`,
    // preventing automatic shutdown and leaking the entire runtime forever.
    drop(sys);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while (!fut_dropped.load(Ordering::SeqCst)
        || !exited.load(Ordering::SeqCst)
        || weak.upgrade().is_some())
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        fut_dropped.load(Ordering::SeqCst),
        "drop-triggered shutdown must abort pending pipe_to_self task"
    );
    assert!(
        exited.load(Ordering::SeqCst),
        "actor on_exit must run during drop-triggered shutdown"
    );
    assert!(
        weak.upgrade().is_none(),
        "actor must terminate during drop-triggered shutdown"
    );
}

// ---------------------------------------------------------------------------
// ACT3-B2: panicking Future::drop on Kill, payload Drop on close, discarded
//          reply Drop, and panicking on_start construction never wedge shutdown
// ---------------------------------------------------------------------------

struct PanicOnDropGuard(Arc<AtomicBool>);

impl Drop for PanicOnDropGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        panic!("injected Drop panic inside async handler cancellation");
    }
}

#[derive(Debug)]
struct PanicOnDropPayload {
    armed: Arc<AtomicBool>,
}

impl Drop for PanicOnDropPayload {
    fn drop(&mut self) {
        if self.armed.load(Ordering::Acquire) {
            panic!("injected Drop panic inside queued payload");
        }
    }
}

#[derive(Debug)]
struct PanicReplyReq;

#[derive(Debug)]
struct FollowupReq(u32);

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b2.panic_drop", mailbox = "bounded_ring(32)")]
enum PanicDropProto {
    #[variant(async)]
    HoldPanicGuard {
        entered: Arc<Notify>,
        guard_dropped: Arc<AtomicBool>,
    },
    TriggerQuit,
    BadPayload(PanicOnDropPayload),
    #[request(reply = u32)]
    Followup(FollowupReq),
    #[request(reply = PanicOnDropPayload)]
    GetBadReply(PanicReplyReq),
    #[request(reply = u64)]
    Ping(EchoReq),
}

struct PanicDropActor {
    exit_reason: Arc<Mutex<Option<ExitReason>>>,
}

impl Actor for PanicDropActor {
    type Protocol = PanicDropProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        *self.exit_reason.lock().unwrap() = Some(reason);
    }
}

impl PanicDropProtoHandler for PanicDropActor {
    async fn handle_hold_panic_guard(
        &mut self,
        _ctx: &mut Context<Self>,
        entered: Arc<Notify>,
        guard_dropped: Arc<AtomicBool>,
    ) {
        let _guard = PanicOnDropGuard(guard_dropped);
        entered.notify_one();
        std::future::pending::<()>().await;
    }

    fn handle_trigger_quit(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }

    fn handle_bad_payload(&mut self, _ctx: &mut Context<Self>, _p: PanicOnDropPayload) {}

    fn handle_followup(&mut self, _ctx: &mut Context<Self>, req: FollowupReq) -> u32 {
        req.0
    }

    fn handle_get_bad_reply(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: PanicReplyReq,
    ) -> PanicOnDropPayload {
        PanicOnDropPayload {
            armed: Arc::new(AtomicBool::new(true)),
        }
    }

    fn handle_ping(&mut self, _ctx: &mut Context<Self>, req: EchoReq) -> u64 {
        req.0 + 1
    }
}

#[derive(Debug)]
struct TriggerDiscardedBadReplyReq(ActorRef<PanicDropProto>);

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b2.caller")]
enum BadReplyCallerProto {
    #[request(reply = u64, async)]
    TriggerDiscardedBadReply(TriggerDiscardedBadReplyReq),
}

struct BadReplyCaller;
impl Actor for BadReplyCaller {
    type Protocol = BadReplyCallerProto;
}
impl BadReplyCallerProtoHandler for BadReplyCaller {
    async fn handle_trigger_discarded_bad_reply(
        &mut self,
        ctx: &mut Context<Self>,
        req: TriggerDiscardedBadReplyReq,
    ) -> u64 {
        let target = req.0;
        // Enqueue request to `target`, then immediately drop the RequestFuture
        // before awaiting so `target`'s `Ok(PanicOnDropPayload)` reply arrives
        // as a discarded outcome in `deliver_response`!
        let fut = ctx
            .mail(PanicReplyReq)
            .request(&target, Duration::from_secs(5));
        drop(fut);
        // Follow-up RPC proves both `deliver_response` and this actor stay healthy.
        ctx.mail(EchoReq(41))
            .request(&target, Duration::from_secs(5))
            .await
            .unwrap()
    }
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b2.sync_start_panic")]
enum SyncStartPanicProto {
    #[allow(dead_code)]
    Ping,
}

struct SyncStartPanicActor;
impl Actor for SyncStartPanicActor {
    type Protocol = SyncStartPanicProto;

    #[allow(clippy::manual_async_fn)]
    fn on_start(
        &mut self,
        _ctx: &mut Context<Self>,
    ) -> impl Future<Output = Result<(), ActorError>> + Send {
        panic!("synchronous panic during on_start future construction");
        #[allow(unreachable_code)]
        async {
            Ok(())
        }
    }
}
impl SyncStartPanicProtoHandler for SyncStartPanicActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[test]
fn act3_b2_panicking_future_drop_and_payload_drop_never_wedge_shutdown() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        shutdown_timeout: Duration::from_secs(3),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let client = sys.async_client();

        // Case A: Kill cancels an async handler whose local Drop guard panics.
        let exit_a = Arc::new(Mutex::new(None));
        let a = sys
            .spawn_ready(PanicDropActor {
                exit_reason: Arc::clone(&exit_a),
            })
            .await
            .unwrap();
        let watch_a = client.monitor(&a);
        let entered = Arc::new(Notify::new());
        let guard_dropped = Arc::new(AtomicBool::new(false));
        let wait_entered = entered.notified();
        client
            .mail(PanicDropProto::HoldPanicGuard {
                entered: Arc::clone(&entered),
                guard_dropped: Arc::clone(&guard_dropped),
            })
            .send(&a)
            .unwrap();
        wait_entered.await;
        a.kill();
        let down_a = tokio::time::timeout(Duration::from_secs(2), client.wait_down(watch_a))
            .await
            .expect("Kill must complete teardown despite panicking Future::drop")
            .unwrap();
        assert_eq!(down_a.reason, ExitReason::Kill);
        assert!(guard_dropped.load(Ordering::SeqCst));
        assert_eq!(*exit_a.lock().unwrap(), Some(ExitReason::Kill));

        // Case B: BoundedRing prefetched batch drops a panicking payload on close;
        // subsequent request in the same batch must still bounce ReceiverDown!
        let exit_b = Arc::new(Mutex::new(None));
        let b = sys
            .spawn_ready(PanicDropActor {
                exit_reason: Arc::clone(&exit_b),
            })
            .await
            .unwrap();
        let watch_b = client.monitor(&b);
        let armed = Arc::new(AtomicBool::new(true));
        client.mail(PanicDropProto::TriggerQuit).send(&b).unwrap();
        client
            .mail(PanicDropProto::BadPayload(PanicOnDropPayload { armed }))
            .send(&b)
            .unwrap();
        let followup = client
            .mail(FollowupReq(7))
            .request(&b, Duration::from_secs(2));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), followup)
                .await
                .expect("followup must bounce promptly")
                .unwrap_err(),
            RequestError::ReceiverDown
        );
        let down_b = tokio::time::timeout(Duration::from_secs(2), client.wait_down(watch_b))
            .await
            .expect("watcher must observe Normal exit")
            .unwrap();
        assert_eq!(down_b.reason, ExitReason::Normal);
        assert_eq!(*exit_b.lock().unwrap(), Some(ExitReason::Normal));

        // Case C: Discarded reply payload panics inside Drop during deliver_response.
        let target = sys
            .spawn_ready(PanicDropActor {
                exit_reason: Arc::new(Mutex::new(None)),
            })
            .await
            .unwrap();
        let caller = sys.spawn_ready(BadReplyCaller).await.unwrap();
        let val = client
            .mail(TriggerDiscardedBadReplyReq(target.clone()))
            .request(&caller, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(val, 42);

        // Case D: Synchronous panic before `on_start` returns its Future.
        let err = sys.spawn_ready(SyncStartPanicActor).await.unwrap_err();
        assert!(matches!(err.reason, ExitReason::Panic(_)));

        drop(a);
        drop(b);
        drop(target);
        drop(caller);
    });

    // Shutdown MUST succeed immediately (zero leaked `active_actors` entries!).
    sys.shutdown_blocking()
        .expect("shutdown must never hang after Drop/construction panics");
}

// ---------------------------------------------------------------------------
// ACT3-B4 & ACT3-B5: re-entrant stream cancel Drop deadlock immunity +
//                    infinite stream graceful UserShutdown without Phase A stall
// ---------------------------------------------------------------------------

struct ReentrantCancelItem {
    sub: Arc<Mutex<Option<StreamSubscription>>>,
    dropped: Arc<AtomicUsize>,
}

impl Drop for ReentrantCancelItem {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
        if let Some(sub) = self.sub.lock().unwrap().as_ref() {
            sub.cancel();
        }
    }
}

#[derive(Protocol)]
#[protocol(name = "audit.act3.b4.reentrant_stream")]
enum ReentrantStreamProto {
    Start {
        sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
        dropped: Arc<AtomicUsize>,
        stream_eof: Arc<Notify>,
        block_actor: Arc<Notify>,
        release_actor: Arc<Notify>,
    },
    Item(ReentrantCancelItem),
    #[variant(async)]
    BlockUntil {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
}

struct ReentrantStreamActor;
impl Actor for ReentrantStreamActor {
    type Protocol = ReentrantStreamProto;
}
impl ReentrantStreamProtoHandler for ReentrantStreamActor {
    fn handle_start(
        &mut self,
        ctx: &mut Context<Self>,
        sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
        dropped: Arc<AtomicUsize>,
        stream_eof: Arc<Notify>,
        _block_actor: Arc<Notify>,
        _release_actor: Arc<Notify>,
    ) {
        struct TwoItemStream {
            left: usize,
            sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
            dropped: Arc<AtomicUsize>,
            eof: Option<Arc<Notify>>,
        }
        impl Stream for TwoItemStream {
            type Item = ReentrantCancelItem;
            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut TaskContext<'_>,
            ) -> Poll<Option<Self::Item>> {
                if self.left > 0 {
                    self.left -= 1;
                    Poll::Ready(Some(ReentrantCancelItem {
                        sub: Arc::clone(&self.sub_slot),
                        dropped: Arc::clone(&self.dropped),
                    }))
                } else {
                    if let Some(n) = self.eof.take() {
                        n.notify_one();
                    }
                    Poll::Ready(None)
                }
            }
        }
        let sub = ctx.consume_stream(
            TwoItemStream {
                left: 2,
                sub_slot: Arc::clone(&sub_slot),
                dropped,
                eof: Some(stream_eof),
            },
            4,
            ReentrantStreamProto::Item,
            || None,
        );
        *sub_slot.lock().unwrap() = Some(sub);
    }

    fn handle_item(&mut self, _ctx: &mut Context<Self>, _item: ReentrantCancelItem) {}

    async fn handle_block_until(
        &mut self,
        _ctx: &mut Context<Self>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    ) {
        entered.notify_one();
        release.notified().await;
    }
}

#[test]
fn act3_b4_reentrant_stream_item_drop_calling_cancel_never_deadlocks() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let actor = sys.spawn_ready(ReentrantStreamActor).await.unwrap();
        let client = sys.async_client();

        let sub_slot = Arc::new(Mutex::new(None));
        let dropped = Arc::new(AtomicUsize::new(0));
        let stream_eof = Arc::new(Notify::new());
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let wait_eof = stream_eof.notified();
        let wait_entered = entered.notified();

        client
            .mail(ReentrantStreamProto::Start {
                sub_slot: Arc::clone(&sub_slot),
                dropped: Arc::clone(&dropped),
                stream_eof: Arc::clone(&stream_eof),
                block_actor: Arc::clone(&entered),
                release_actor: Arc::clone(&release),
            })
            .send(&actor)
            .unwrap();
        // Hold the actor busy so the puller reaches EOF and drops SpscProducer
        // while items remain buffered inside SpscRing owned by `ConsumerCell`!
        client
            .mail(ReentrantStreamProto::BlockUntil {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            })
            .send(&actor)
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), wait_entered)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait_eof)
            .await
            .unwrap();
        // Wait for puller task to finish and release `SpscProducer`.
        tokio::time::timeout(Duration::from_secs(2), async {
            while sys.snapshot().active_detached_tasks > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let sub = sub_slot.lock().unwrap().clone().unwrap();
        // Cancelling now drops buffered items via `clear_rx()`, whose `Drop`
        // re-entrantly calls `sub.cancel()` — must NOT self-deadlock!
        sub.cancel();
        assert!(sub.is_cancelled());
        release.notify_one();
        drop(actor);
    });

    sys.shutdown_blocking().unwrap();
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b5.infinite_shutdown")]
enum InfStreamShutdownProto {
    Start { first_seen: Arc<Notify> },
    Item(u64),
}

struct InfStreamShutdownActor {
    first_seen: Option<Arc<Notify>>,
    exit_reason: Arc<Mutex<Option<ExitReason>>>,
}

impl Actor for InfStreamShutdownActor {
    type Protocol = InfStreamShutdownProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        *self.exit_reason.lock().unwrap() = Some(reason);
    }
}

impl InfStreamShutdownProtoHandler for InfStreamShutdownActor {
    fn handle_start(&mut self, ctx: &mut Context<Self>, first_seen: Arc<Notify>) {
        self.first_seen = Some(first_seen);
        struct InfStream(u64);
        impl Stream for InfStream {
            type Item = u64;
            fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<u64>> {
                self.0 = self.0.wrapping_add(1);
                Poll::Ready(Some(self.0))
            }
        }
        // `batch_credits = 128 > MAX_PULL_BURST (64)` previously caused
        // `finish_or_rearm` to keep rescheduling drains during Phase A until
        // the entire ~29.5s timeout expired and forced `ExitReason::Kill`!
        let _sub = ctx.consume_stream_with_keepalive(
            InfStream(0),
            128,
            InfStreamShutdownProto::Item,
            || None,
        );
    }

    fn handle_item(&mut self, _ctx: &mut Context<Self>, _v: u64) {
        if let Some(n) = self.first_seen.take() {
            n.notify_one();
        }
    }
}

#[test]
fn act3_b5_infinite_stream_exits_gracefully_with_user_shutdown_without_stall() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        shutdown_timeout: Duration::from_secs(15),
        ..Default::default()
    })
    .unwrap();

    let exit_reason = Arc::new(Mutex::new(None));
    sys.block_on(async {
        let first_seen = Arc::new(Notify::new());
        let wait_first = first_seen.notified();
        let actor = sys
            .spawn_ready(InfStreamShutdownActor {
                first_seen: None,
                exit_reason: Arc::clone(&exit_reason),
            })
            .await
            .unwrap();
        sys.async_client()
            .mail(InfStreamShutdownProto::Start {
                first_seen: Arc::clone(&first_seen),
            })
            .send(&actor)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait_first)
            .await
            .expect("infinite stream must start delivering items");
        drop(actor);
    });

    let start = std::time::Instant::now();
    sys.shutdown_blocking()
        .expect("shutdown with active infinite stream must complete cleanly");
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "shutdown must NOT stall for Phase A timeout, elapsed={:?}",
        start.elapsed()
    );
    assert_eq!(
        *exit_reason.lock().unwrap(),
        Some(ExitReason::UserShutdown),
        "infinite stream actor must exit gracefully with UserShutdown, not forced Kill"
    );
}

// ---------------------------------------------------------------------------
// ACT3-B6, B8, B9, B10, B11, B13: init_ctx sealing & idle gen ABA, post-init
//   Kill precedence, spawn_with unstash flush, on_exit pipe/unstash ordering,
//   and on_watched_down sender()==None
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct SyncPingReq;

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b6.init_seal")]
enum InitSealProto {
    SetMainIdle {
        fired: Arc<AtomicBool>,
    },
    #[request(reply = bool)]
    TestEscapedSelfRef(EchoReq),
    #[request(reply = ())]
    SyncPing(SyncPingReq),
}

struct InitSealActor {
    escaped_ctx: Option<Context<Self>>,
}

impl Actor for InitSealActor {
    type Protocol = InitSealProto;
}

impl InitSealProtoHandler for InitSealActor {
    fn handle_set_main_idle(&mut self, ctx: &mut Context<Self>, fired: Arc<AtomicBool>) {
        // Long main idle timeout: if `init_ctx`'s stale short probe (`gen=1`)
        // collided with main's generation, this callback would misfire early!
        ctx.set_idle_timeout(
            Duration::from_secs(60),
            IdleRefMode::Weak,
            IdleRepeat::Once,
            move |_, _| {
                fired.store(true, Ordering::SeqCst);
            },
        );
    }

    fn handle_test_escaped_self_ref(&mut self, _ctx: &mut Context<Self>, _req: EchoReq) -> bool {
        let escaped = self.escaped_ctx.as_ref().expect("escaped init_ctx");
        // Scheduling on an adopted init_ctx must return cancelled / no-op.
        let s1 = escaped.run_delayed(Duration::from_secs(60), |_, _| {});
        let s2 = escaped.run_interval(Duration::from_secs(60), |_, _| {});
        assert!(s1.is_cancelled());
        assert!(s2.is_cancelled());
        // Calling `self_ref()` on an adopted `init_ctx` must panic instead of
        // calling host-only `inc_strong_from_host()`!
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = escaped.self_ref();
        }))
        .is_err()
    }

    fn handle_sync_ping(&mut self, _ctx: &mut Context<Self>, _req: SyncPingReq) {}
}

#[test]
fn act3_b6_escaped_init_ctx_seals_self_ref_and_prevents_idle_generation_aba() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let actor = sys
            .spawn_ready_with(|init_ctx: Context<InitSealActor>| async move {
                // Schedule a short idle timer (`gen=1`) on the retained `init_ctx`.
                init_ctx.set_idle_timeout(
                    Duration::from_millis(20),
                    IdleRefMode::Weak,
                    IdleRepeat::Once,
                    |_, _| {},
                );
                Ok(InitSealActor {
                    escaped_ctx: Some(init_ctx),
                })
            })
            .await
            .unwrap();
        let client = sys.async_client();

        let main_idle_fired = Arc::new(AtomicBool::new(false));
        client
            .mail(InitSealProto::SetMainIdle {
                fired: Arc::clone(&main_idle_fired),
            })
            .send(&actor)
            .unwrap();
        let panicked = client
            .mail(EchoReq(0))
            .request(&actor, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(
            panicked,
            "adopted init_ctx.self_ref() must be rejected to prevent Case-1 ABA"
        );

        // Wait past `init_ctx`'s 20ms probe and confirm main's 60s idle callback did NOT misfire.
        tokio::time::sleep(Duration::from_millis(60)).await;
        client
            .mail(SyncPingReq)
            .request(&actor, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(
            !main_idle_fired.load(Ordering::SeqCst),
            "stale init_ctx probe (gen=1) must NEVER collide with main Context idle timeout"
        );
        drop(actor);
    });

    sys.shutdown_blocking().unwrap();
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b8.post_init_kill")]
enum PostInitKillProto {
    #[allow(dead_code)]
    Ping,
}

struct PostInitKillActor;
impl Actor for PostInitKillActor {
    type Protocol = PostInitKillProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        // Voluntary quit followed by synchronous Kill before returning Ok(()):
        // Kill MUST preempt both `spawn_ready` Ok(()) and `ExitReason::Normal`!
        ctx.quit(ExitReason::Normal);
        ctx.self_ref().kill();
        Ok(())
    }
}
impl PostInitKillProtoHandler for PostInitKillActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[test]
fn act3_b8_post_on_start_and_spawn_with_kill_preempts_ready_and_quit() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let err1 = sys.spawn_ready(PostInitKillActor).await.unwrap_err();
        assert_eq!(
            err1.reason,
            ExitReason::Kill,
            "synchronous Kill in on_start must preempt spawn_ready Ok and ctx.quit(Normal)"
        );

        let err2 = sys
            .spawn_ready_with(|ctx: Context<PostInitKillActor>| async move {
                ctx.quit(ExitReason::Normal);
                ctx.self_ref().kill();
                Ok(PostInitKillActor)
            })
            .await
            .unwrap_err();
        assert_eq!(
            err2.reason,
            ExitReason::Kill,
            "synchronous Kill in spawn_with init must preempt spawn_ready_with Ok and quit(Normal)"
        );
    });

    sys.shutdown_blocking().unwrap();
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b9.spawn_with_unstash")]
enum SpawnWithUnstashProto {
    HighInject,
    NormalItem(u32),
    #[request(reply = Vec<u32>)]
    GetOrder(EchoReq),
}

struct SpawnWithUnstashActor {
    stash: Stash<SpawnWithUnstashProto>,
    order: Vec<u32>,
}

impl Actor for SpawnWithUnstashActor {
    type Protocol = SpawnWithUnstashProto;
}

impl SpawnWithUnstashProtoHandler for SpawnWithUnstashActor {
    fn handle_high_inject(&mut self, ctx: &mut Context<Self>) {
        self.stash
            .push(ctx, SpawnWithUnstashProto::NormalItem(2))
            .unwrap();
        self.stash.unstash_all(ctx);
    }

    fn handle_normal_item(&mut self, _ctx: &mut Context<Self>, v: u32) {
        self.order.push(v);
    }

    fn handle_get_order(&mut self, _ctx: &mut Context<Self>, _req: EchoReq) -> Vec<u32> {
        self.order.clone()
    }
}

#[test]
fn act3_b9_spawn_with_unstash_flushes_staging_before_phase2_high_preemption() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let init_gate = Arc::new(Notify::new());
        let init_entered = Arc::new(Notify::new());
        let wait_entered = init_entered.notified();
        let gate_clone = Arc::clone(&init_gate);
        let entered_clone = Arc::clone(&init_entered);

        let actor = sys
            .spawn_with(move |ctx: Context<SpawnWithUnstashActor>| async move {
                let mut stash = Stash::new(8);
                stash
                    .push(&ctx, SpawnWithUnstashProto::NormalItem(1))
                    .unwrap();
                stash.unstash_all(&ctx);
                entered_clone.notify_one();
                gate_clone.notified().await;
                Ok(SpawnWithUnstashActor {
                    stash,
                    order: Vec::new(),
                })
            })
            .unwrap();

        wait_entered.await;
        let client = sys.async_client();
        // Enqueue a High message BEFORE init completes so it preempts Turn-0
        // unstashed NormalItem(1) immediately on Phase 2 entry and unstashes NormalItem(2).
        client
            .mail(SpawnWithUnstashProto::HighInject)
            .urgent()
            .send(&actor)
            .unwrap();
        init_gate.notify_one();

        let order = client
            .mail(EchoReq(0))
            .request(&actor, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            order,
            vec![2, 1],
            "Turn-1 unstashed NormalItem(2) must precede Turn-0 unstashed NormalItem(1)"
        );
        drop(actor);
    });

    sys.shutdown_blocking().unwrap();
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b10_b11.on_exit_order")]
enum OnExitOrderProto {
    #[request(reply = u32, deferred)]
    Hold(EchoReq),
    QuitNow,
    Piped,
}

struct OnExitOrderActor {
    stash: Stash<OnExitOrderProto>,
    pipe_polled: Arc<AtomicBool>,
    pipe_dropped: Arc<AtomicBool>,
}

impl Actor for OnExitOrderActor {
    type Protocol = OnExitOrderProto;

    fn on_exit(&mut self, ctx: &mut Context<Self>, _reason: ExitReason) {
        // ACT3-B10: pipe_to_self in on_exit must not spawn or poll the future.
        let polled = Arc::clone(&self.pipe_polled);
        let dropped = DropFlag(Arc::clone(&self.pipe_dropped));
        let _h = ctx.pipe_to_self(
            async move {
                let _d = dropped;
                polled.store(true, Ordering::SeqCst);
            },
            |_| OnExitOrderProto::Piped,
        );
        // ACT3-B11: unstashing inside on_exit must still bounce ReceiverDown
        // BEFORE Step 4 notify_terminated fires!
        self.stash.unstash_all(ctx);
    }
}

impl OnExitOrderProtoHandler for OnExitOrderActor {
    fn handle_hold(
        &mut self,
        ctx: &mut Context<Self>,
        req: EchoReq,
        promise: ResponsePromise<u32>,
    ) {
        self.stash.push_request(ctx, req, promise).unwrap();
    }

    fn handle_quit_now(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }

    fn handle_piped(&mut self, _ctx: &mut Context<Self>) {}
}

#[test]
fn act3_b10_b11_on_exit_pipe_to_self_guarded_and_unstash_bounces_before_down() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let pipe_polled = Arc::new(AtomicBool::new(false));
        let pipe_dropped = Arc::new(AtomicBool::new(false));
        let actor = sys
            .spawn_ready(OnExitOrderActor {
                stash: Stash::new(4),
                pipe_polled: Arc::clone(&pipe_polled),
                pipe_dropped: Arc::clone(&pipe_dropped),
            })
            .await
            .unwrap();
        let client = sys.async_client();
        let watch_id = client.monitor(&actor);
        let req_fut = client
            .mail(EchoReq(99))
            .request(&actor, Duration::from_secs(5));
        client.mail(OnExitOrderProto::QuitNow).send(&actor).unwrap();

        let down = client.wait_down(watch_id).await.unwrap();
        assert_eq!(down.reason, ExitReason::Normal);
        // By the time `Down` arrived, the request unstashed in `on_exit` must
        // ALREADY have been bounced (strictly before notify_terminated).
        assert_eq!(req_fut.await.unwrap_err(), RequestError::ReceiverDown);
        assert!(
            !pipe_polled.load(Ordering::SeqCst),
            "pipe_to_self called in on_exit must never poll its future"
        );
        assert!(
            pipe_dropped.load(Ordering::SeqCst),
            "pipe_to_self future passed in on_exit must be dropped immediately"
        );
        drop(actor);
    });

    sys.shutdown_blocking().unwrap();
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b13.watcher")]
enum WatchedDownSenderProto {
    WatchTarget(ActorRef<PostInitKillProto>),
}

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b13.watcher_ring", mailbox = "bounded_ring(16)")]
enum WatchedDownSenderRingProto {
    WatchTarget(ActorRef<PostInitKillProto>),
}

struct WatchedDownSenderActor {
    observed_sender: Arc<Mutex<Option<Option<ActorAddr>>>>,
    done: Arc<Notify>,
}

impl Actor for WatchedDownSenderActor {
    type Protocol = WatchedDownSenderProto;

    fn on_watched_down(&mut self, ctx: &mut Context<Self>, _down: Down) {
        *self.observed_sender.lock().unwrap() = Some(ctx.sender());
        self.done.notify_one();
    }
}

impl WatchedDownSenderProtoHandler for WatchedDownSenderActor {
    fn handle_watch_target(
        &mut self,
        ctx: &mut Context<Self>,
        target: ActorRef<PostInitKillProto>,
    ) {
        ctx.monitor(&target);
        target.kill();
    }
}

struct WatchedDownSenderRingActor {
    observed_sender: Arc<Mutex<Option<Option<ActorAddr>>>>,
    done: Arc<Notify>,
}

impl Actor for WatchedDownSenderRingActor {
    type Protocol = WatchedDownSenderRingProto;

    fn on_watched_down(&mut self, ctx: &mut Context<Self>, _down: Down) {
        *self.observed_sender.lock().unwrap() = Some(ctx.sender());
        self.done.notify_one();
    }
}

impl WatchedDownSenderRingProtoHandler for WatchedDownSenderRingActor {
    fn handle_watch_target(
        &mut self,
        ctx: &mut Context<Self>,
        target: ActorRef<PostInitKillProto>,
    ) {
        ctx.monitor(&target);
        target.kill();
    }
}

#[test]
fn act3_b13_on_watched_down_observes_none_sender_on_both_strict_and_batch_paths() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let client = sys.async_client();

        // StrictFifo path
        let obs1 = Arc::new(Mutex::new(None));
        let done1 = Arc::new(Notify::new());
        let wait1 = done1.notified();
        let w1 = sys
            .spawn_ready(WatchedDownSenderActor {
                observed_sender: Arc::clone(&obs1),
                done: Arc::clone(&done1),
            })
            .await
            .unwrap();
        let t1 = sys
            .spawn_with(|_ctx: Context<PostInitKillActor>| async { Ok(PostInitKillActor) })
            .unwrap();
        client
            .mail(WatchedDownSenderProto::WatchTarget(t1))
            .send(&w1)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait1)
            .await
            .unwrap();
        assert_eq!(
            *obs1.lock().unwrap(),
            Some(None),
            "on_watched_down on StrictFifo must see ctx.sender() == None"
        );

        // BoundedRing `run_sync_batch` path
        let obs2 = Arc::new(Mutex::new(None));
        let done2 = Arc::new(Notify::new());
        let wait2 = done2.notified();
        let w2 = sys
            .spawn_ready(WatchedDownSenderRingActor {
                observed_sender: Arc::clone(&obs2),
                done: Arc::clone(&done2),
            })
            .await
            .unwrap();
        let t2 = sys
            .spawn_with(|_ctx: Context<PostInitKillActor>| async { Ok(PostInitKillActor) })
            .unwrap();
        client
            .mail(WatchedDownSenderRingProto::WatchTarget(t2))
            .send(&w2)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait2)
            .await
            .unwrap();
        assert_eq!(
            *obs2.lock().unwrap(),
            Some(None),
            "on_watched_down on BoundedRing batch path must see ctx.sender() == None"
        );

        drop(w1);
        drop(w2);
    });

    sys.shutdown_blocking().unwrap();
}

// ---------------------------------------------------------------------------
// ACT3-B14: Stash cross-actor owner refresh + interval pruning on cancel
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct TakeEmptyStashReq;

#[derive(Debug)]
struct StashAndDropTempReq;

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.b14.stash_transfer")]
enum StashTransferProto {
    PushOneWay,
    #[request(reply = ())]
    ExportEmptyStash(TakeEmptyStashReq),
    #[request(reply = u32, deferred)]
    StashAndDropTemp(StashAndDropTempReq),
    Quit,
}

struct StashTransferActor {
    stash: Option<Stash<StashTransferProto>>,
    handoff: Arc<Mutex<Option<Stash<StashTransferProto>>>>,
}

impl Actor for StashTransferActor {
    type Protocol = StashTransferProto;
}

impl StashTransferProtoHandler for StashTransferActor {
    fn handle_push_one_way(&mut self, ctx: &mut Context<Self>) {
        let stash = self.stash.as_mut().expect("stash present");
        stash.push(ctx, StashTransferProto::PushOneWay).unwrap();
        stash.clear();
    }

    fn handle_export_empty_stash(&mut self, _ctx: &mut Context<Self>, _req: TakeEmptyStashReq) {
        let s = self.stash.take().expect("stash present");
        assert!(s.is_empty());
        *self.handoff.lock().unwrap() = Some(s);
    }

    fn handle_stash_and_drop_temp(
        &mut self,
        ctx: &mut Context<Self>,
        req: StashAndDropTempReq,
        promise: ResponsePromise<u32>,
    ) {
        let mut stash = self
            .handoff
            .lock()
            .unwrap()
            .take()
            .expect("transferred stash present");
        stash.push_request(ctx, req, promise).unwrap();
        // Actor B stays ALIVE when dropping `stash`: must fail with BrokenPromise
        // (NOT ReceiverDown inherited from dead Actor A!).
        drop(stash);
    }

    fn handle_quit(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

#[test]
fn act3_b14_emptied_stash_transferred_across_actors_rebinds_owner() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    sys.block_on(async {
        let client = sys.async_client();
        let handoff = Arc::new(Mutex::new(None));
        let a = sys
            .spawn_ready(StashTransferActor {
                stash: Some(Stash::new(4)),
                handoff: Arc::clone(&handoff),
            })
            .await
            .unwrap();
        let b = sys
            .spawn_ready(StashTransferActor {
                stash: None,
                handoff: Arc::clone(&handoff),
            })
            .await
            .unwrap();

        // Bind stash to Actor A, empty it, hand it off to Actor B, then stop Actor A.
        client
            .mail(StashTransferProto::PushOneWay)
            .send(&a)
            .unwrap();
        client
            .mail(TakeEmptyStashReq)
            .request(&a, Duration::from_secs(2))
            .await
            .unwrap();
        let watch_a = client.monitor(&a);
        client.mail(StashTransferProto::Quit).send(&a).unwrap();
        assert_eq!(
            client.wait_down(watch_a).await.unwrap().reason,
            ExitReason::Normal
        );

        let err = client
            .mail(StashAndDropTempReq)
            .request(&b, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            RequestError::BrokenPromise,
            "transferred Stash dropped on live Actor B must report BrokenPromise, not dead Actor A's ReceiverDown"
        );

        drop(a);
        drop(b);
    });

    sys.shutdown_blocking().unwrap();
}

// ── Diff-Audit Catch: Panicking stream item / on_done Drop on cancel ─────────

#[derive(Debug)]
struct PanicOnDropStreamItem {
    id: usize,
    panic_on_drop: bool,
    dropped: Arc<AtomicUsize>,
}

impl Drop for PanicOnDropStreamItem {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
        if self.panic_on_drop {
            panic!("intentional stream item Drop panic for item {}", self.id);
        }
    }
}

struct PanicOnDropDoneGuard(Arc<AtomicUsize>);

impl Drop for PanicOnDropDoneGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("intentional on_done capture Drop panic");
    }
}

struct BurstPanicStream {
    items: std::collections::VecDeque<PanicOnDropStreamItem>,
    eof: Option<Arc<Notify>>,
}

impl futures_core::Stream for BurstPanicStream {
    type Item = PanicOnDropStreamItem;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if let Some(item) = self.items.pop_front() {
            Poll::Ready(Some(item))
        } else {
            if let Some(eof) = self.eof.take() {
                eof.notify_one();
            }
            Poll::Ready(None)
        }
    }
}

#[derive(Clone, Debug)]
struct AliveCheckReq;

#[derive(Protocol, Debug)]
#[protocol(name = "audit.act3.diff.stream_drop_panic")]
enum StreamDropPanicProto {
    Start {
        sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
        dropped_items: Arc<AtomicUsize>,
        dropped_done: Arc<AtomicUsize>,
        eof: Arc<Notify>,
    },
    #[variant(async)]
    StartWhileBlocked {
        sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
        dropped_items: Arc<AtomicUsize>,
        dropped_done: Arc<AtomicUsize>,
        eof: Arc<Notify>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
    Item(PanicOnDropStreamItem),
    #[request(reply = usize)]
    AliveCheck(AliveCheckReq),
}

struct StreamDropPanicActor {
    seen: usize,
    sub: Option<StreamSubscription>,
    on_exit_ran: Arc<AtomicBool>,
}

impl Actor for StreamDropPanicActor {
    type Protocol = StreamDropPanicProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
        self.on_exit_ran.store(true, Ordering::SeqCst);
    }
}

impl StreamDropPanicProtoHandler for StreamDropPanicActor {
    fn handle_start(
        &mut self,
        ctx: &mut Context<Self>,
        sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
        dropped_items: Arc<AtomicUsize>,
        dropped_done: Arc<AtomicUsize>,
        eof: Arc<Notify>,
    ) {
        // First item runs cleanly and cancels `self.sub` mid-batch; remaining
        // items in `Context::stream_batches` (and, when blocked, in `SpscRing`)
        // panic on Drop, and `on_done` capture also panics on Drop!
        let mut items = std::collections::VecDeque::new();
        for id in 0..6 {
            items.push_back(PanicOnDropStreamItem {
                id,
                panic_on_drop: id > 0,
                dropped: Arc::clone(&dropped_items),
            });
        }
        let done_guard = PanicOnDropDoneGuard(dropped_done);
        let sub = ctx.consume_stream_with_keepalive(
            BurstPanicStream {
                items,
                eof: Some(eof),
            },
            8,
            StreamDropPanicProto::Item,
            move || {
                let _keep = &done_guard;
                None
            },
        );
        self.sub = Some(sub.clone());
        *sub_slot.lock().unwrap() = Some(sub);
    }

    async fn handle_start_while_blocked(
        &mut self,
        ctx: &mut Context<Self>,
        sub_slot: Arc<Mutex<Option<StreamSubscription>>>,
        dropped_items: Arc<AtomicUsize>,
        dropped_done: Arc<AtomicUsize>,
        eof: Arc<Notify>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    ) {
        let mut items = std::collections::VecDeque::new();
        for id in 0..6 {
            items.push_back(PanicOnDropStreamItem {
                id,
                panic_on_drop: id > 0,
                dropped: Arc::clone(&dropped_items),
            });
        }
        let done_guard = PanicOnDropDoneGuard(dropped_done);
        let sub = ctx.consume_stream_with_keepalive(
            BurstPanicStream {
                items,
                eof: Some(eof),
            },
            8,
            StreamDropPanicProto::Item,
            move || {
                let _keep = &done_guard;
                None
            },
        );
        *sub_slot.lock().unwrap() = Some(sub);
        entered.notify_one();
        release.notified().await;
    }

    fn handle_item(&mut self, _ctx: &mut Context<Self>, item: PanicOnDropStreamItem) {
        self.seen += 1;
        if item.id == 0
            && let Some(sub) = self.sub.as_ref()
        {
            // Mid-batch cancel while items 1..6 are waiting in `stream_batches`
            // (and/or `SpscRing`): neither `cancel()` nor `pop_stream_next()`
            // may unwind out of the actor loop or leak `keepalive`!
            sub.cancel();
        }
    }

    fn handle_alive_check(&mut self, _ctx: &mut Context<Self>, _req: AliveCheckReq) -> usize {
        self.seen
    }
}

#[test]
fn act3_diff_audit_panicking_stream_item_drop_on_cancel_never_skips_on_exit_or_leaks_keepalive() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        ..Default::default()
    })
    .unwrap();

    let on_exit_ran = Arc::new(AtomicBool::new(false));
    let dropped_items = Arc::new(AtomicUsize::new(0));
    let dropped_done = Arc::new(AtomicUsize::new(0));

    sys.block_on(async {
        let actor = sys
            .spawn_ready(StreamDropPanicActor {
                seen: 0,
                sub: None,
                on_exit_ran: Arc::clone(&on_exit_ran),
            })
            .await
            .unwrap();
        let client = sys.async_client();
        let sub_slot = Arc::new(Mutex::new(None));
        let eof = Arc::new(Notify::new());

        client
            .mail(StreamDropPanicProto::Start {
                sub_slot: Arc::clone(&sub_slot),
                dropped_items: Arc::clone(&dropped_items),
                dropped_done: Arc::clone(&dropped_done),
                eof: Arc::clone(&eof),
            })
            .send(&actor)
            .unwrap();

        // Wait until item 0 ran and cancelled the subscription; actor MUST
        // remain alive and answer AliveCheck cleanly (no unwind out of run loop!).
        let seen = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let s = client
                    .mail(AliveCheckReq)
                    .request(&actor, Duration::from_secs(2))
                    .await
                    .expect("actor must remain alive after isolated cancelled stream drops");
                if s >= 1 {
                    break s;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            seen, 1,
            "mid-batch cancel on item 0 must suppress items 1..6"
        );
        assert!(sub_slot.lock().unwrap().as_ref().unwrap().is_cancelled());
        assert_eq!(
            dropped_done.load(Ordering::SeqCst),
            1,
            "on_done closure must be dropped even when its Drop panics"
        );

        // Phase 2: Also exercise `StreamBridge::clear_rx()` directly while items
        // remain buffered in `SpscRing` (actor blocked inside `BlockUntil`):
        // cancelling externally must isolate every buffered `P::drop` and
        // `on_done::drop` panic AND release `keepalive`!
        let sub_slot2 = Arc::new(Mutex::new(None));
        let eof2 = Arc::new(Notify::new());
        let wait_eof2 = eof2.notified();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let wait_entered = entered.notified();
        client
            .mail(StreamDropPanicProto::StartWhileBlocked {
                sub_slot: Arc::clone(&sub_slot2),
                dropped_items: Arc::clone(&dropped_items),
                dropped_done: Arc::clone(&dropped_done),
                eof: Arc::clone(&eof2),
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            })
            .send(&actor)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait_entered)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wait_eof2)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while sys.snapshot().active_detached_tasks > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let sub2 = sub_slot2.lock().unwrap().clone().unwrap();
        sub2.cancel();
        assert!(sub2.is_cancelled());
        release.notify_one();
        let seen2 = client
            .mail(AliveCheckReq)
            .request(&actor, Duration::from_secs(2))
            .await
            .expect("actor must stay healthy after clear_rx panic isolation");
        assert_eq!(seen2, 1);
        assert_eq!(dropped_done.load(Ordering::SeqCst), 2);

        let watch = client.monitor(&actor);
        // Drop external strong ref WITHOUT calling Quit: if either stream's
        // `keepalive` leaked when `on_done`/item `Drop` panicked, `Unreachable`
        // would NEVER fire!
        drop(actor);
        let down = tokio::time::timeout(Duration::from_secs(2), client.wait_down(watch))
            .await
            .expect("keepalive must have been released so Unreachable fires")
            .unwrap();
        assert_eq!(down.reason, ExitReason::Unreachable);
        assert!(on_exit_ran.load(Ordering::SeqCst));
        assert!(dropped_items.load(Ordering::SeqCst) >= 12);
    });

    sys.shutdown_blocking().unwrap();
}
