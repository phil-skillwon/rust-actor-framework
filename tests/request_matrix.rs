#![cfg(feature = "macros")]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use raf::{
    Actor, ActorAddr, ActorError, ActorRef, ActorSystem, ActorSystemConfig, Context, ErrorCode,
    ExitReason, Protocol, RequestError, ResponsePromise, Scheduled, SendError, Timeout, anon_mail,
};
use tokio::sync::{Notify, oneshot};

// ── Domain Error Type (Typed Business Error vs Framework RequestError::Failed) ─

#[derive(Clone, Debug, PartialEq, Eq)]
struct DivisionByZero {
    dividend: i64,
}

// ── Backend Protocol B (Distinct Protocol for Cross-Protocol Delegation!) ────

#[derive(Debug)]
struct BackendCompute {
    input: i64,
    out_sender: Option<Arc<Mutex<Option<Option<ActorAddr>>>>>,
}

#[derive(Debug)]
struct BackendDivide {
    lhs: i64,
    rhs: i64,
}

#[derive(Debug)]
struct BackendBlockGate(oneshot::Receiver<()>);

#[derive(Debug)]
struct BackendHold {
    slot: Arc<Mutex<Option<ResponsePromise<i64>>>>,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.reqmatrix.backend", async)]
#[allow(dead_code)]
enum BackendProto {
    #[request(reply = i64)]
    Compute(BackendCompute),
    #[request(reply = Result<i64, DivisionByZero>)]
    Divide(BackendDivide),
    #[request(reply = i64, deferred)]
    Hold(BackendHold),
    BlockGate(BackendBlockGate),
    QuitNow,
}

struct BackendActor {
    order_log: Option<Arc<Mutex<Vec<i64>>>>,
}

impl Actor for BackendActor {
    type Protocol = BackendProto;
}

impl BackendProtoHandler for BackendActor {
    async fn handle_compute(&mut self, ctx: &mut Context<Self>, msg: BackendCompute) -> i64 {
        if let Some(ref slot) = msg.out_sender {
            *slot.lock().unwrap() = Some(ctx.sender());
        }
        if let Some(ref log) = self.order_log {
            log.lock().unwrap().push(msg.input);
        }
        msg.input * 10
    }

    async fn handle_divide(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: BackendDivide,
    ) -> Result<i64, DivisionByZero> {
        if msg.rhs == 0 {
            Err(DivisionByZero { dividend: msg.lhs })
        } else {
            Ok(msg.lhs / msg.rhs)
        }
    }

    async fn handle_hold(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: BackendHold,
        promise: ResponsePromise<i64>,
    ) {
        *msg.slot.lock().unwrap() = Some(promise);
    }

    async fn handle_block_gate(&mut self, _ctx: &mut Context<Self>, msg: BackendBlockGate) {
        let _ = msg.0.await;
    }

    async fn handle_quit_now(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

// ── Frontend Protocol A (Delegates Across Protocol Boundary to BackendProto!) ─

#[derive(Debug)]
struct FrontForward {
    backend: ActorRef<BackendProto>,
    input: i64,
    urgent: bool,
    out_sender: Option<Arc<Mutex<Option<Option<ActorAddr>>>>>,
    out_delegate_res: Option<oneshot::Sender<Result<(), SendError>>>,
}

#[derive(Debug)]
struct FrontForwardDelayed {
    backend: ActorRef<BackendProto>,
    input: i64,
    delay: Duration,
    out_sched: oneshot::Sender<Result<Scheduled, SendError>>,
}

#[derive(Debug)]
struct FrontDropPromise;

#[derive(Debug)]
struct FrontFailPromise(ActorError);

#[derive(Debug)]
struct FrontMovePromiseAndQuit {
    gate: oneshot::Receiver<i64>,
}

#[derive(Debug)]
struct FrontDivideForward {
    backend: ActorRef<BackendProto>,
    lhs: i64,
    rhs: i64,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.reqmatrix.frontend")]
enum FrontendProto {
    #[request(reply = i64, deferred)]
    Forward(FrontForward),
    #[request(reply = i64, deferred)]
    ForwardDelayed(FrontForwardDelayed),
    #[request(reply = i64, deferred)]
    DropPromise(FrontDropPromise),
    #[request(reply = i64, deferred)]
    FailPromise(FrontFailPromise),
    #[request(reply = i64, deferred)]
    MovePromiseAndQuit(FrontMovePromiseAndQuit),
    #[request(reply = Result<i64, DivisionByZero>, deferred)]
    DivideForward(FrontDivideForward),
}

struct FrontendActor {
    exited: Option<Arc<Notify>>,
}

impl Actor for FrontendActor {
    type Protocol = FrontendProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
        if let Some(ref n) = self.exited {
            n.notify_waiters();
        }
    }
}

impl FrontendProtoHandler for FrontendActor {
    fn handle_forward(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: FrontForward,
        promise: ResponsePromise<i64>,
    ) {
        let backend_msg = BackendCompute {
            input: msg.input,
            out_sender: msg.out_sender,
        };
        let res = if msg.urgent {
            promise.delegate_urgent(&msg.backend, backend_msg)
        } else {
            promise.delegate(&msg.backend, backend_msg)
        };
        if let Some(tx) = msg.out_delegate_res {
            let _ = tx.send(res);
        }
    }

    fn handle_forward_delayed(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: FrontForwardDelayed,
        promise: ResponsePromise<i64>,
    ) {
        let res = promise.delegate_delayed(
            &msg.backend,
            BackendCompute {
                input: msg.input,
                out_sender: None,
            },
            msg.delay,
        );
        let _ = msg.out_sched.send(res);
    }

    fn handle_drop_promise(
        &mut self,
        _ctx: &mut Context<Self>,
        _msg: FrontDropPromise,
        promise: ResponsePromise<i64>,
    ) {
        // Deliberately drop without delivering -> BrokenPromise!
        drop(promise);
    }

    fn handle_fail_promise(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: FrontFailPromise,
        promise: ResponsePromise<i64>,
    ) {
        promise.fail(msg.0);
    }

    fn handle_move_promise_and_quit(
        &mut self,
        ctx: &mut Context<Self>,
        msg: FrontMovePromiseAndQuit,
        promise: ResponsePromise<i64>,
    ) {
        // Move promise into a detached task and IMMEDIATELY quit this actor!
        // Per SPEC §5.3: exiting actor MUST NOT double-reply; the task owns final delivery.
        ctx.spawn_detached(async move {
            if let Ok(v) = msg.gate.await {
                promise.deliver(v);
            }
        });
        ctx.quit(ExitReason::Normal);
    }

    fn handle_divide_forward(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: FrontDivideForward,
        promise: ResponsePromise<Result<i64, DivisionByZero>>,
    ) {
        let _ = promise.delegate(
            &msg.backend,
            BackendDivide {
                lhs: msg.lhs,
                rhs: msg.rhs,
            },
        );
    }
}

// ── Async Driver Protocol ────────────────────────────────────────────────────

#[derive(Debug)]
struct AskFrontForward {
    front: ActorRef<FrontendProto>,
    req: FrontForward,
    timeout: Timeout,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug)]
struct AskFrontDelayed {
    front: ActorRef<FrontendProto>,
    req: FrontForwardDelayed,
    timeout: Timeout,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug)]
struct AskDropPromise {
    front: ActorRef<FrontendProto>,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug)]
struct AskFailPromise {
    front: ActorRef<FrontendProto>,
    err: ActorError,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug)]
struct AskMovePromiseAndQuit {
    front: ActorRef<FrontendProto>,
    gate: oneshot::Receiver<i64>,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug)]
struct AskDivide {
    front: ActorRef<FrontendProto>,
    lhs: i64,
    rhs: i64,
    backend: ActorRef<BackendProto>,
    out: oneshot::Sender<Result<Result<i64, DivisionByZero>, RequestError>>,
}

#[derive(Debug)]
struct AskBackendDirect {
    backend: ActorRef<BackendProto>,
    input: i64,
    timeout: Timeout,
    out: oneshot::Sender<Result<i64, RequestError>>,
}

#[derive(Debug)]
struct AskQuotaCheck {
    backend: ActorRef<BackendProto>,
    out: oneshot::Sender<RequestError>,
}

#[derive(Debug, Protocol)]
#[protocol(name = "test.reqmatrix.driver", async)]
#[allow(dead_code, clippy::enum_variant_names)]
enum DriverProto {
    AskFrontForward(AskFrontForward),
    AskFrontDelayed(AskFrontDelayed),
    AskDropPromise(AskDropPromise),
    AskFailPromise(AskFailPromise),
    AskMovePromiseAndQuit(AskMovePromiseAndQuit),
    AskDivide(AskDivide),
    AskBackendDirect(AskBackendDirect),
    AskQuotaCheck(AskQuotaCheck),
}

struct DriverActor;

impl Actor for DriverActor {
    type Protocol = DriverProto;
}

impl DriverProtoHandler for DriverActor {
    async fn handle_ask_front_forward(&mut self, ctx: &mut Context<Self>, msg: AskFrontForward) {
        let res = ctx.mail(msg.req).request(&msg.front, msg.timeout).await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_front_delayed(&mut self, ctx: &mut Context<Self>, msg: AskFrontDelayed) {
        let res = ctx.mail(msg.req).request(&msg.front, msg.timeout).await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_drop_promise(&mut self, ctx: &mut Context<Self>, msg: AskDropPromise) {
        let res = ctx
            .mail(FrontDropPromise)
            .request(&msg.front, Duration::from_secs(5))
            .await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_fail_promise(&mut self, ctx: &mut Context<Self>, msg: AskFailPromise) {
        let res = ctx
            .mail(FrontFailPromise(msg.err))
            .request(&msg.front, Duration::from_secs(5))
            .await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_move_promise_and_quit(
        &mut self,
        ctx: &mut Context<Self>,
        msg: AskMovePromiseAndQuit,
    ) {
        let res = ctx
            .mail(FrontMovePromiseAndQuit { gate: msg.gate })
            .request(&msg.front, Duration::from_secs(5))
            .await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_divide(&mut self, ctx: &mut Context<Self>, msg: AskDivide) {
        let res = ctx
            .mail(FrontDivideForward {
                backend: msg.backend,
                lhs: msg.lhs,
                rhs: msg.rhs,
            })
            .request(&msg.front, Duration::from_secs(5))
            .await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_backend_direct(&mut self, ctx: &mut Context<Self>, msg: AskBackendDirect) {
        let res = ctx
            .mail(BackendCompute {
                input: msg.input,
                out_sender: None,
            })
            .request(&msg.backend, msg.timeout)
            .await;
        let _ = msg.out.send(res);
    }

    async fn handle_ask_quota_check(&mut self, ctx: &mut Context<Self>, msg: AskQuotaCheck) {
        let slot1 = Arc::new(Mutex::new(None));
        let slot2 = Arc::new(Mutex::new(None));
        let f1 = ctx
            .mail(BackendHold { slot: slot1 })
            .request(&msg.backend, Timeout::Infinite);
        let err = ctx
            .mail(BackendHold { slot: slot2 })
            .request(&msg.backend, Timeout::Infinite)
            .await
            .unwrap_err();
        drop(f1);
        let _ = msg.out.send(err);
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn cross_protocol_delegate_preserves_original_sender_and_typed_domain_errors() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let backend = sys
        .spawn_ready(BackendActor { order_log: None })
        .await
        .unwrap();
    let front = sys
        .spawn_ready(FrontendActor { exited: None })
        .await
        .unwrap();
    let driver = sys.spawn_ready(DriverActor).await.unwrap();

    // 1. Cross-protocol `delegate` (FrontendProto -> BackendProto) preserves Driver's ActorAddr!
    let observed_sender = Arc::new(Mutex::new(None));
    let (del_tx, del_rx) = oneshot::channel();
    let (out_tx, out_rx) = oneshot::channel();
    anon_mail(AskFrontForward {
        front: front.clone(),
        req: FrontForward {
            backend: backend.clone(),
            input: 7,
            urgent: false,
            out_sender: Some(Arc::clone(&observed_sender)),
            out_delegate_res: Some(del_tx),
        },
        timeout: Duration::from_secs(5).into(),
        out: out_tx,
    })
    .send(&driver)
    .unwrap();

    assert_eq!(del_rx.await.unwrap(), Ok(()));
    assert_eq!(out_rx.await.unwrap(), Ok(70));
    assert_eq!(*observed_sender.lock().unwrap(), Some(Some(driver.addr())));

    // 2. Typed business Result<i64, DivisionByZero> flows cleanly as Ok(Err(DivisionByZero))!
    let (d_tx, d_rx) = oneshot::channel();
    anon_mail(AskDivide {
        front: front.clone(),
        lhs: 42,
        rhs: 0,
        backend: backend.clone(),
        out: d_tx,
    })
    .send(&driver)
    .unwrap();
    assert_eq!(
        d_rx.await.unwrap(),
        Ok(Err(DivisionByZero { dividend: 42 }))
    );

    let (d2_tx, d2_rx) = oneshot::channel();
    anon_mail(AskDivide {
        front: front.clone(),
        lhs: 42,
        rhs: 6,
        backend: backend.clone(),
        out: d2_tx,
    })
    .send(&driver)
    .unwrap();
    assert_eq!(d2_rx.await.unwrap(), Ok(Ok(7)));

    assert_eq!(sys.active_pending_requests(), 0);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn delegate_urgent_preempts_normal_and_failure_auto_bounces_without_broken_promise() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let order_log = Arc::new(Mutex::new(Vec::new()));
    let backend = sys
        .spawn_ready(BackendActor {
            order_log: Some(Arc::clone(&order_log)),
        })
        .await
        .unwrap();
    let front = sys
        .spawn_ready(FrontendActor { exited: None })
        .await
        .unwrap();
    let driver = sys.spawn_ready(DriverActor).await.unwrap();

    // 1. Block backend on gate, queue Normal(1) then Urgent(99) via delegate_urgent -> 99 runs first!
    let (gate_tx, gate_rx) = oneshot::channel();
    anon_mail(BackendBlockGate(gate_rx)).send(&backend).unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;

    let (del1_tx, del1_rx) = oneshot::channel();
    let (out1_tx, out1_rx) = oneshot::channel();
    anon_mail(AskFrontForward {
        front: front.clone(),
        req: FrontForward {
            backend: backend.clone(),
            input: 1,
            urgent: false,
            out_sender: None,
            out_delegate_res: Some(del1_tx),
        },
        timeout: Duration::from_secs(5).into(),
        out: out1_tx,
    })
    .send(&driver)
    .unwrap();

    // Spawn a second driver so both requests are in-flight concurrently!
    let driver2 = sys.spawn_ready(DriverActor).await.unwrap();
    let (del2_tx, del2_rx) = oneshot::channel();
    let (out2_tx, out2_rx) = oneshot::channel();
    // Wait for Normal(1) delegation to be enqueued into backend BEFORE Urgent(99)
    assert_eq!(del1_rx.await.unwrap(), Ok(()));
    anon_mail(AskFrontForward {
        front: front.clone(),
        req: FrontForward {
            backend: backend.clone(),
            input: 99,
            urgent: true,
            out_sender: None,
            out_delegate_res: Some(del2_tx),
        },
        timeout: Duration::from_secs(5).into(),
        out: out2_tx,
    })
    .send(&driver2)
    .unwrap();
    assert_eq!(del2_rx.await.unwrap(), Ok(()));

    gate_tx.send(()).unwrap();
    assert_eq!(out1_rx.await.unwrap(), Ok(10));
    assert_eq!(out2_rx.await.unwrap(), Ok(990));
    assert_eq!(*order_log.lock().unwrap(), vec![99, 1]);

    // 2. Delegate to STOPPED backend -> auto-bounces ReceiverDown (NEVER BrokenPromise!)
    anon_mail(BackendProto::QuitNow).send(&backend).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while sys.active_actor_count() > 3 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let (del_stop_tx, del_stop_rx) = oneshot::channel();
    let (out_stop_tx, out_stop_rx) = oneshot::channel();
    anon_mail(AskFrontForward {
        front: front.clone(),
        req: FrontForward {
            backend: backend.clone(),
            input: 5,
            urgent: false,
            out_sender: None,
            out_delegate_res: Some(del_stop_tx),
        },
        timeout: Duration::from_secs(5).into(),
        out: out_stop_tx,
    })
    .send(&driver)
    .unwrap();
    assert_eq!(del_stop_rx.await.unwrap(), Err(SendError::ActorStopped));
    assert_eq!(out_stop_rx.await.unwrap(), Err(RequestError::ReceiverDown));

    // 3. Delegate to FULL bounded mailbox -> auto-bounces MailboxFull (NEVER BrokenPromise!)
    let bounded = sys
        .spawn_ready_with_capacity(BackendActor { order_log: None }, Some(1))
        .await
        .unwrap();
    let (b_gate_tx, b_gate_rx) = oneshot::channel();
    anon_mail(BackendBlockGate(b_gate_rx))
        .send(&bounded)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    // Fill its capacity=1 slot
    anon_mail(BackendProto::QuitNow).send(&bounded).unwrap();

    let (del_full_tx, del_full_rx) = oneshot::channel();
    let (out_full_tx, out_full_rx) = oneshot::channel();
    anon_mail(AskFrontForward {
        front: front.clone(),
        req: FrontForward {
            backend: bounded.clone(),
            input: 6,
            urgent: false,
            out_sender: None,
            out_delegate_res: Some(del_full_tx),
        },
        timeout: Duration::from_secs(5).into(),
        out: out_full_tx,
    })
    .send(&driver)
    .unwrap();
    assert_eq!(del_full_rx.await.unwrap(), Err(SendError::MailboxFull));
    assert_eq!(out_full_rx.await.unwrap(), Err(RequestError::MailboxFull));

    b_gate_tx.send(()).unwrap();
    assert_eq!(sys.active_pending_requests(), 0);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn moved_promise_survives_actor_exit_and_fail_and_broken_promise_work_cleanly() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let driver = sys.spawn_ready(DriverActor).await.unwrap();

    // 1. Dropped promise -> BrokenPromise
    let front = sys
        .spawn_ready(FrontendActor { exited: None })
        .await
        .unwrap();
    let (tx1, rx1) = oneshot::channel();
    anon_mail(AskDropPromise {
        front: front.clone(),
        out: tx1,
    })
    .send(&driver)
    .unwrap();
    assert_eq!(rx1.await.unwrap(), Err(RequestError::BrokenPromise));

    // 2. promise.fail(ActorError) -> RequestError::Failed(ActorError)
    let (tx2, rx2) = oneshot::channel();
    let err = ActorError::with_message(ErrorCode::InvalidArgument, "bad input");
    anon_mail(AskFailPromise {
        front: front.clone(),
        err: err.clone(),
        out: tx2,
    })
    .send(&driver)
    .unwrap();
    assert_eq!(rx2.await.unwrap(), Err(RequestError::Failed(err)));

    // 3. Moved promise survives FrontendActor exiting! (SPEC §5.3: zero double-reply!)
    let front_exited = Arc::new(Notify::new());
    let wait_exit = front_exited.notified();
    tokio::pin!(wait_exit);
    wait_exit.as_mut().enable();
    let ephemeral_front = sys
        .spawn_ready(FrontendActor {
            exited: Some(Arc::clone(&front_exited)),
        })
        .await
        .unwrap();

    let (gate_tx, gate_rx) = oneshot::channel();
    let (tx3, mut rx3) = oneshot::channel();
    anon_mail(AskMovePromiseAndQuit {
        front: ephemeral_front,
        gate: gate_rx,
        out: tx3,
    })
    .send(&driver)
    .unwrap();

    // Wait until ephemeral_front has COMPLETELY EXITED before delivering!
    tokio::time::timeout(Duration::from_secs(2), wait_exit)
        .await
        .expect("ephemeral_front must exit while detached task still holds promise");
    // Request must STILL be pending (NOT prematurely failed with ReceiverDown)!
    assert!(rx3.try_recv().is_err());

    gate_tx.send(777).unwrap();
    assert_eq!(rx3.await.unwrap(), Ok(777));
    assert_eq!(sys.active_pending_requests(), 0);
    sys.shutdown().await.unwrap();
}

#[cfg(feature = "test-util")]
#[test]
fn delegate_delayed_fires_and_cancels_cleanly_under_mock_clock() {
    use raf::test_util::TestSystem;

    let wall = Instant::now();
    let test_sys = TestSystem::new();

    test_sys.block_on(async {
        let backend = test_sys
            .system()
            .spawn_ready(BackendActor { order_log: None })
            .await
            .unwrap();
        let front = test_sys
            .system()
            .spawn_ready(FrontendActor { exited: None })
            .await
            .unwrap();
        let driver = test_sys.system().spawn_ready(DriverActor).await.unwrap();

        // 1. 1-hour delegate_delayed fires instantaneously on MockClock advance!
        let (sched_tx, sched_rx) = oneshot::channel();
        let (out_tx, mut out_rx) = oneshot::channel();
        anon_mail(AskFrontDelayed {
            front: front.clone(),
            req: FrontForwardDelayed {
                backend: backend.clone(),
                input: 12,
                delay: Duration::from_secs(3600),
                out_sched: sched_tx,
            },
            timeout: Duration::from_secs(7200).into(),
            out: out_tx,
        })
        .send(&driver)
        .unwrap();

        let _sched = sched_rx.await.unwrap().unwrap();
        test_sys.yield_rounds(16).await;
        assert!(out_rx.try_recv().is_err());

        test_sys.advance_async(Duration::from_secs(3600)).await;
        assert_eq!(out_rx.await.unwrap(), Ok(120));

        // 2. Cancelling delegate_delayed before deadline immediately delivers BrokenPromise!
        let (sched2_tx, sched2_rx) = oneshot::channel();
        let (out2_tx, out2_rx) = oneshot::channel();
        anon_mail(AskFrontDelayed {
            front: front.clone(),
            req: FrontForwardDelayed {
                backend: backend.clone(),
                input: 99,
                delay: Duration::from_secs(3600),
                out_sched: sched2_tx,
            },
            timeout: Duration::from_secs(7200).into(),
            out: out2_tx,
        })
        .send(&driver)
        .unwrap();

        let sched2 = sched2_rx.await.unwrap().unwrap();
        sched2.cancel();
        assert_eq!(out2_rx.await.unwrap(), Err(RequestError::BrokenPromise));
        assert_eq!(test_sys.system().active_pending_requests(), 0);
    });

    test_sys.shutdown().unwrap();
    assert!(wall.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn request_error_full_11_variant_matrix_coverage() {
    // End-to-end verification of all 11 RequestError variants (local + exact SendError bounces):
    // 1. Timeout
    // 2. ReceiverDown
    // 3. BrokenPromise
    // 4. TooManyPendingRequests
    // 5. MailboxFull
    // 6. WriteQueueFull (SendError bounce verified until M4 remote transport)
    // 7. RemoteLinkUnreachable (SendError bounce verified until M4 remote transport)
    // 8. ActorUnpublished (SendError bounce verified until M4 remote transport)
    // 9. NoRouteToReceivingNode (SendError bounce verified until M4 remote transport)
    // 10. SystemShutdown
    // 11. Failed(ActorError)

    let sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 1,
        ..Default::default()
    })
    .unwrap();
    let backend = sys
        .spawn_ready(BackendActor { order_log: None })
        .await
        .unwrap();
    let front = sys
        .spawn_ready(FrontendActor { exited: None })
        .await
        .unwrap();
    let driver = sys.spawn_ready(DriverActor).await.unwrap();

    let mut observed: Vec<RequestError> = Vec::new();

    // (1) Timeout
    let (t_tx, t_rx) = oneshot::channel();
    let (gate_tx, gate_rx) = oneshot::channel();
    anon_mail(BackendBlockGate(gate_rx)).send(&backend).unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    anon_mail(AskBackendDirect {
        backend: backend.clone(),
        input: 1,
        timeout: Duration::from_millis(20).into(),
        out: t_tx,
    })
    .send(&driver)
    .unwrap();
    let e_timeout = t_rx.await.unwrap().unwrap_err();
    assert_eq!(e_timeout, RequestError::Timeout);
    observed.push(e_timeout);
    gate_tx.send(()).unwrap();

    // (4) TooManyPendingRequests (endpoint limit = 1)
    let (q_tx, q_rx) = oneshot::channel();
    anon_mail(AskQuotaCheck {
        backend: backend.clone(),
        out: q_tx,
    })
    .send(&driver)
    .unwrap();
    let e_quota = q_rx.await.unwrap();
    assert_eq!(e_quota, RequestError::TooManyPendingRequests);
    observed.push(e_quota);

    // (5) MailboxFull (bounded capacity = 1)
    let bounded = sys
        .spawn_ready_with_capacity(BackendActor { order_log: None }, Some(1))
        .await
        .unwrap();
    let (bg_tx, bg_rx) = oneshot::channel();
    anon_mail(BackendBlockGate(bg_rx)).send(&bounded).unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    anon_mail(BackendProto::QuitNow).send(&bounded).unwrap();
    let (mf_tx, mf_rx) = oneshot::channel();
    anon_mail(AskBackendDirect {
        backend: bounded.clone(),
        input: 2,
        timeout: Duration::from_secs(5).into(),
        out: mf_tx,
    })
    .send(&driver)
    .unwrap();
    let e_full = mf_rx.await.unwrap().unwrap_err();
    assert_eq!(e_full, RequestError::MailboxFull);
    observed.push(e_full);
    bg_tx.send(()).unwrap();

    // (2) ReceiverDown (target stopped)
    let ephemeral = sys
        .spawn_ready(BackendActor { order_log: None })
        .await
        .unwrap();
    anon_mail(BackendProto::QuitNow).send(&ephemeral).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while sys.active_actor_count() > 3 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let (rd_tx, rd_rx) = oneshot::channel();
    anon_mail(AskBackendDirect {
        backend: ephemeral,
        input: 3,
        timeout: Duration::from_secs(5).into(),
        out: rd_tx,
    })
    .send(&driver)
    .unwrap();
    let e_down = rd_rx.await.unwrap().unwrap_err();
    assert_eq!(e_down, RequestError::ReceiverDown);
    observed.push(e_down);

    // (3) BrokenPromise
    let (bp_tx, bp_rx) = oneshot::channel();
    anon_mail(AskDropPromise {
        front: front.clone(),
        out: bp_tx,
    })
    .send(&driver)
    .unwrap();
    let e_broken = bp_rx.await.unwrap().unwrap_err();
    assert_eq!(e_broken, RequestError::BrokenPromise);
    observed.push(e_broken);

    // (11) Failed(ActorError)
    let (fl_tx, fl_rx) = oneshot::channel();
    let fail_err = ActorError::new(ErrorCode::Custom {
        domain: 7,
        code: 99,
    });
    anon_mail(AskFailPromise {
        front: front.clone(),
        err: fail_err.clone(),
        out: fl_tx,
    })
    .send(&driver)
    .unwrap();
    let e_failed = fl_rx.await.unwrap().unwrap_err();
    assert_eq!(e_failed, RequestError::Failed(fail_err));
    observed.push(e_failed);

    // (6)-(9) Remote-origin SendError -> RequestError exact bounce mappings
    observed.push(SendError::WriteQueueFull.into_request_error());
    observed.push(SendError::ProxyUnreachable.into_request_error());
    observed.push(SendError::ActorUnpublished.into_request_error());
    observed.push(SendError::NoRouteToReceivingNode.into_request_error());

    // (10) SystemShutdown (verify via live shutdown + SendError bounce)
    assert_eq!(sys.active_pending_requests(), 0);
    sys.shutdown().await.unwrap();
    observed.push(SendError::SystemShutdown.into_request_error());

    // Verify all 11 distinct variants were covered!
    assert_eq!(observed.len(), 11);
    assert!(observed.contains(&RequestError::Timeout));
    assert!(observed.contains(&RequestError::ReceiverDown));
    assert!(observed.contains(&RequestError::BrokenPromise));
    assert!(observed.contains(&RequestError::TooManyPendingRequests));
    assert!(observed.contains(&RequestError::MailboxFull));
    assert!(observed.contains(&RequestError::WriteQueueFull));
    assert!(observed.contains(&RequestError::RemoteLinkUnreachable));
    assert!(observed.contains(&RequestError::ActorUnpublished));
    assert!(observed.contains(&RequestError::NoRouteToReceivingNode));
    assert!(observed.contains(&RequestError::SystemShutdown));
    assert!(
        observed
            .iter()
            .any(|e| matches!(e, RequestError::Failed(_)))
    );
}

#[test]
fn request_future_cannot_escape_into_spawn_detached_compile_fail() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/request_future_escape.rs");
}

// ── S38: Explicit Async & Blocking Backpressure (.send_async / .send_timeout) ─

#[derive(Debug)]
struct BpGate(oneshot::Receiver<()>);

#[derive(Debug)]
struct BpRecord(u32);

#[derive(Debug)]
struct BpGetLog;

#[derive(Debug, Protocol)]
#[protocol(name = "raf.test.s38.sink")]
enum BpSinkProto {
    #[variant(async)]
    Gate(BpGate),
    Record(BpRecord),
    #[request(reply = Vec<u32>)]
    GetLog(BpGetLog),
}

struct BpSinkActor {
    log: Vec<u32>,
    gate_entered: Option<oneshot::Sender<()>>,
}

impl Actor for BpSinkActor {
    type Protocol = BpSinkProto;
}

impl BpSinkProtoHandler for BpSinkActor {
    async fn handle_gate(&mut self, _ctx: &mut Context<Self>, msg: BpGate) {
        if let Some(tx) = self.gate_entered.take() {
            let _ = tx.send(());
        }
        let _ = msg.0.await;
    }

    fn handle_record(&mut self, _ctx: &mut Context<Self>, msg: BpRecord) {
        self.log.push(msg.0);
    }

    fn handle_get_log(&mut self, _ctx: &mut Context<Self>, _msg: BpGetLog) -> Vec<u32> {
        self.log.clone()
    }
}

#[derive(Debug)]
struct StartJoinBackpressure {
    sink: ActorRef<BpSinkProto>,
    helper: ActorRef<BackendProto>,
    helper_reply_tx: oneshot::Sender<Result<i64, RequestError>>,
    send_res_tx: oneshot::Sender<Result<(), SendError>>,
}

#[derive(Debug)]
struct StartKillableBackpressure {
    sink: ActorRef<BpSinkProto>,
    entered_tx: oneshot::Sender<()>,
}

#[derive(Debug, Protocol)]
#[protocol(name = "raf.test.s38.sender")]
enum BpSenderProto {
    #[variant(async)]
    JoinBackpressure(StartJoinBackpressure),
    #[variant(async)]
    KillableBackpressure(StartKillableBackpressure),
}

struct BpSenderActor;

impl Actor for BpSenderActor {
    type Protocol = BpSenderProto;
}

impl BpSenderProtoHandler for BpSenderActor {
    async fn handle_join_backpressure(
        &mut self,
        ctx: &mut Context<Self>,
        msg: StartJoinBackpressure,
    ) {
        // Run a slow backpressured send_async concurrently with a live RPC request:
        // Response envelopes MUST still be delivered inline via poll_with_3way_dispatch
        // even while send_async is parked on `sink`'s full bounded mailbox!
        let req_fut = ctx
            .mail(BackendCompute {
                input: 7,
                out_sender: None,
            })
            .request(&msg.helper, Duration::from_secs(5));
        let send_fut = ctx.mail(BpRecord(777)).send_async(&msg.sink);
        let (req_res, send_res) = tokio::join!(req_fut, send_fut);
        let _ = msg.helper_reply_tx.send(req_res);
        let _ = msg.send_res_tx.send(send_res);
    }

    async fn handle_killable_backpressure(
        &mut self,
        ctx: &mut Context<Self>,
        msg: StartKillableBackpressure,
    ) {
        let _ = msg.entered_tx.send(());
        let _ = ctx.mail(BpRecord(888)).send_async(&msg.sink).await;
    }
}

#[tokio::test]
async fn s38_bounded_mailbox_backpressure_send_async_timeout_kill_and_blocking() {
    let sys = ActorSystem::with_handle(
        tokio::runtime::Handle::current(),
        ActorSystemConfig::default(),
    )
    .unwrap();
    let client = sys.async_client();

    let (entered_tx, entered_rx) = oneshot::channel();
    let (gate_tx, gate_rx) = oneshot::channel();
    let sink = sys
        .spawner()
        .mailbox_capacity(2)
        .spawn_ready(BpSinkActor {
            log: Vec::new(),
            gate_entered: Some(entered_tx),
        })
        .await
        .unwrap();

    // Park sink inside handle_gate so its 2-slot mailbox stays full.
    client.mail(BpGate(gate_rx)).send(&sink).unwrap();
    entered_rx.await.unwrap();

    // Fill capacity = 2; 3rd sync send immediately returns MailboxFull.
    client.mail(BpRecord(1)).send(&sink).unwrap();
    client.mail(BpRecord(2)).send(&sink).unwrap();
    assert_eq!(
        client.mail(BpRecord(99)).send(&sink),
        Err(SendError::MailboxFull)
    );

    // send_timeout expires cleanly with MailboxFull while sink is blocked.
    assert_eq!(
        client
            .mail(BpRecord(99))
            .send_timeout(&sink, Duration::from_millis(25))
            .await,
        Err(SendError::MailboxFull)
    );
    assert_eq!(
        anon_mail(BpRecord(99))
            .send_timeout(&sink, Duration::from_millis(25))
            .await,
        Err(SendError::MailboxFull)
    );

    // Spawn concurrent Client send_async, Anon send_async, ScopedActor send_blocking_timeout,
    // AND an Event Actor running tokio::join!(request, send_async)!
    let helper = sys
        .spawn_ready(BackendActor { order_log: None })
        .await
        .unwrap();
    let sender_actor = sys.spawn_ready(BpSenderActor).await.unwrap();

    let (helper_reply_tx, helper_reply_rx) = oneshot::channel();
    let (actor_send_tx, actor_send_rx) = oneshot::channel();
    client
        .mail(StartJoinBackpressure {
            sink: sink.clone(),
            helper: helper.clone(),
            helper_reply_tx,
            send_res_tx: actor_send_tx,
        })
        .send(&sender_actor)
        .unwrap();

    let c_clone = client.clone();
    let s1 = sink.clone();
    let t_client = tokio::spawn(async move { c_clone.mail(BpRecord(3)).send_async(&s1).await });
    let s2 = sink.clone();
    let t_anon = tokio::spawn(async move { anon_mail(BpRecord(4)).send_async(&s2).await });

    let sys_blocking = sys.clone();
    let s3 = sink.clone();
    let t_blocking = tokio::task::spawn_blocking(move || {
        let scoped = sys_blocking.scoped();
        scoped
            .mail(BpRecord(5))
            .send_blocking_timeout(&s3, Duration::from_secs(5))
    });

    tokio::time::sleep(Duration::from_millis(25)).await;
    // Release gate -> every parked waiter drains smoothly!
    gate_tx.send(()).unwrap();

    assert_eq!(t_client.await.unwrap(), Ok(()));
    assert_eq!(t_anon.await.unwrap(), Ok(()));
    assert_eq!(t_blocking.await.unwrap(), Ok(()));
    assert_eq!(helper_reply_rx.await.unwrap(), Ok(70));
    assert_eq!(actor_send_rx.await.unwrap(), Ok(()));

    let mut recorded = client
        .mail(BpGetLog)
        .request(&sink, Duration::from_secs(2))
        .await
        .unwrap();
    recorded.sort_unstable();
    assert_eq!(recorded, vec![1, 2, 3, 4, 5, 777]);

    // 2. Target stop immediately wakes async + blocking waiters with ActorStopped,
    //    AND Kill immediately preempts an Event Actor parked inside send_async!
    let (entered2_tx, entered2_rx) = oneshot::channel();
    let (gate2_tx, gate2_rx) = oneshot::channel();
    let sink2 = sys
        .spawner()
        .mailbox_capacity(1)
        .spawn_ready(BpSinkActor {
            log: Vec::new(),
            gate_entered: Some(entered2_tx),
        })
        .await
        .unwrap();
    client.mail(BpGate(gate2_rx)).send(&sink2).unwrap();
    entered2_rx.await.unwrap();
    client.mail(BpRecord(10)).send(&sink2).unwrap(); // fills capacity = 1

    let (kill_entered_tx, kill_entered_rx) = oneshot::channel();
    let kill_watch = client.watch(&sender_actor);
    client
        .mail(StartKillableBackpressure {
            sink: sink2.clone(),
            entered_tx: kill_entered_tx,
        })
        .send(&sender_actor)
        .unwrap();
    kill_entered_rx.await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    sender_actor.kill();
    let down = tokio::time::timeout(Duration::from_secs(2), client.wait_down(kill_watch))
        .await
        .expect("Kill preempted Event Actor parked in send_async")
        .unwrap();
    assert_eq!(down.reason, raf::ExitReason::Kill);

    // Park client send_async + blocking send_blocking_timeout, then kill sink2 -> immediate ActorStopped!
    let c2 = client.clone();
    let s2_a = sink2.clone();
    let parked_async = tokio::spawn(async move { c2.mail(BpRecord(20)).send_async(&s2_a).await });
    let sys_b2 = sys.clone();
    let s2_b = sink2.clone();
    let parked_blocking = tokio::task::spawn_blocking(move || {
        let scoped = sys_b2.scoped();
        scoped
            .mail(BpRecord(21))
            .send_blocking_timeout(&s2_b, Duration::from_secs(30))
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    sink2.kill();
    drop(gate2_tx);

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), parked_async)
            .await
            .unwrap()
            .unwrap(),
        Err(SendError::ActorStopped)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), parked_blocking)
            .await
            .unwrap()
            .unwrap(),
        Err(SendError::ActorStopped)
    );

    sys.shutdown().await.unwrap();
}

#[cfg(feature = "test-util")]
#[tokio::test]
async fn s38_send_timeout_and_send_blocking_timeout_honor_mock_clock_deterministically() {
    use raf::test_util::MockClock;

    let clock = MockClock::new();
    let cfg = ActorSystemConfig {
        clock: Some(clock.clone()),
        ..Default::default()
    };
    let sys = ActorSystem::with_handle(tokio::runtime::Handle::current(), cfg).unwrap();
    let client = sys.async_client();

    let (entered_tx, entered_rx) = oneshot::channel();
    let (_gate_tx, gate_rx) = oneshot::channel();
    let sink = sys
        .spawner()
        .mailbox_capacity(1)
        .spawn_ready(BpSinkActor {
            log: Vec::new(),
            gate_entered: Some(entered_tx),
        })
        .await
        .unwrap();
    client.mail(BpGate(gate_rx)).send(&sink).unwrap();
    entered_rx.await.unwrap();
    client.mail(BpRecord(1)).send(&sink).unwrap(); // full!

    let c1 = client.clone();
    let s1 = sink.clone();
    let async_wait = tokio::spawn(async move {
        c1.mail(BpRecord(2))
            .send_timeout(&s1, Duration::from_secs(3_600))
            .await
    });
    let sys_b = sys.clone();
    let s2 = sink.clone();
    let blocking_wait = tokio::task::spawn_blocking(move || {
        let scoped = sys_b.scoped();
        scoped
            .mail(BpRecord(3))
            .send_blocking_timeout(&s2, Duration::from_secs(3_600))
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    let wall_start = Instant::now();
    clock.advance(Duration::from_secs(3_600));

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), async_wait)
            .await
            .unwrap()
            .unwrap(),
        Err(SendError::MailboxFull)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), blocking_wait)
            .await
            .unwrap()
            .unwrap(),
        Err(SendError::MailboxFull)
    );
    assert!(
        wall_start.elapsed() < Duration::from_millis(500),
        "1h virtual timeout must complete without real sleep"
    );

    sink.kill();
    sys.shutdown().await.unwrap();
}

#[cfg(feature = "remote")]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct RemoteBlob(Vec<u8>);

#[cfg(feature = "remote")]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct RemoteCountReq;

#[cfg(feature = "remote")]
#[derive(Debug, Protocol, serde::Serialize, serde::Deserialize)]
#[protocol(name = "raf.test.s38.remote_sink", remote)]
enum RemoteBpProto {
    Blob(RemoteBlob),
    #[request(reply = usize)]
    Count(RemoteCountReq),
}

#[cfg(feature = "remote")]
struct RemoteBpActor {
    count: usize,
}

#[cfg(feature = "remote")]
impl Actor for RemoteBpActor {
    type Protocol = RemoteBpProto;
}

#[cfg(feature = "remote")]
impl RemoteBpProtoHandler for RemoteBpActor {
    fn handle_blob(&mut self, _ctx: &mut Context<Self>, _msg: RemoteBlob) {
        self.count += 1;
    }

    fn handle_count(&mut self, _ctx: &mut Context<Self>, _msg: RemoteCountReq) -> usize {
        self.count
    }
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn s38_remote_write_queue_backpressure_and_disconnect_wakeup() {
    use raf::{ConnectConfig, ListenConfig};

    let server_sys = ActorSystem::with_handle(
        tokio::runtime::Handle::current(),
        ActorSystemConfig::default(),
    )
    .unwrap();
    // Tiny write queue to trigger real remote backpressure on burst sends!
    let client_cfg = ActorSystemConfig {
        max_frame_size: 64 * 1024,
        max_write_queue_frames: 2,
        max_write_queue_bytes: 64 * 1024,
        ..Default::default()
    };
    let client_sys =
        ActorSystem::with_handle(tokio::runtime::Handle::current(), client_cfg).unwrap();

    let listen = server_sys
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let sink = server_sys
        .spawn_ready(RemoteBpActor { count: 0 })
        .await
        .unwrap();
    server_sys
        .publish_named("bp_sink", sink, listen)
        .await
        .unwrap();

    let peer = client_sys
        .connect(ConnectConfig::tcp(listen.addr))
        .await
        .unwrap();
    let remote_ref: ActorRef<RemoteBpProto> =
        client_sys.remote_lookup(peer, "bp_sink").await.unwrap();

    let ac = client_sys.async_client();
    // Burst 64 frames of 4 KiB each through a 2-frame remote write queue using send_async
    for _ in 0..64 {
        ac.mail(RemoteBlob(vec![0xAB; 4096]))
            .send_timeout(&remote_ref, Duration::from_secs(5))
            .await
            .expect("remote backpressured send_timeout succeeds");
    }

    // Wait for the 2-frame write queue to flush the last 2 backpressured frames, then query count.
    let count = loop {
        match ac
            .mail(RemoteCountReq)
            .request(&remote_ref, Duration::from_secs(5))
            .await
        {
            Ok(c) => break c,
            Err(RequestError::WriteQueueFull) => tokio::time::sleep(Duration::from_millis(5)).await,
            Err(other) => panic!("unexpected count request error: {other:?}"),
        }
    };
    assert_eq!(count, 64);

    // Oversized frame (> max_write_queue_bytes) fails immediately with WriteQueueFull instead of hanging!
    assert_eq!(
        ac.mail(RemoteBlob(vec![0u8; 70 * 1024]))
            .send_async(&remote_ref)
            .await,
        Err(SendError::WriteQueueFull)
    );

    // Disconnect immediately fails remote send_async with ProxyUnreachable / ActorStopped.
    server_sys.shutdown().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let res = ac
            .mail(RemoteBlob(vec![1u8; 16]))
            .send_timeout(&remote_ref, Duration::from_millis(100))
            .await;
        if matches!(
            res,
            Err(SendError::ProxyUnreachable | SendError::ActorStopped | SendError::SystemShutdown)
        ) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected remote proxy close error after server shutdown, got {res:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    client_sys.shutdown().await.unwrap();
}

// ── S40: RequestRecipient<Req, Reply> local, delegation, blocking & remote ───

#[tokio::test]
async fn s40_request_recipient_zero_oneshot_local_delegation_and_sync_request() {
    use raf::{RequestRecipient, WeakRequestRecipient};

    #[derive(Debug, Clone)]
    struct AddReq {
        a: u32,
        b: u32,
    }

    #[derive(Debug)]
    struct ForwardReq {
        target: RequestRecipient<AddReq, u32>,
        req: AddReq,
        mode: u8, // 0 = delegate, 1 = delegate_urgent, 2 = delegate_delayed
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "s40.req_recipient.adder_a")]
    enum AdderAProto {
        #[request(reply = u32)]
        Add(AddReq),
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "s40.req_recipient.adder_b")]
    enum AdderBProto {
        #[request(reply = u32)]
        Add(AddReq),
        #[request(reply = u32, deferred)]
        Forward(ForwardReq),
    }

    struct AdderA {
        bias: u32,
    }
    impl Actor for AdderA {
        type Protocol = AdderAProto;
    }
    impl AdderAProtoHandler for AdderA {
        fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddReq) -> u32 {
            msg.a + msg.b + self.bias
        }
    }

    struct AdderB {
        bias: u32,
    }
    impl Actor for AdderB {
        type Protocol = AdderBProto;
    }
    impl AdderBProtoHandler for AdderB {
        fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddReq) -> u32 {
            msg.a + msg.b + self.bias
        }

        fn handle_forward(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: ForwardReq,
            promise: ResponsePromise<u32>,
        ) {
            match msg.mode {
                0 => promise.delegate(&msg.target, msg.req).unwrap(),
                1 => promise.delegate_urgent(&msg.target, msg.req).unwrap(),
                _ => {
                    let _sched = promise
                        .delegate_delayed(&msg.target, msg.req, Duration::from_millis(10))
                        .unwrap();
                }
            }
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let ref_a = sys.spawn_ready(AdderA { bias: 10 }).await.unwrap();
    let ref_b = sys.spawn_ready(AdderB { bias: 100 }).await.unwrap();

    // Erase two distinct protocols into a homogeneous Vec<RequestRecipient<AddReq, u32>>.
    let rr_a: RequestRecipient<AddReq, u32> = ref_a.request_recipient();
    let rr_b: RequestRecipient<AddReq, u32> = ref_b.request_recipient();
    let weak_rr_a: WeakRequestRecipient<AddReq, u32> = ref_a.downgrade().weak_request_recipient();
    assert_eq!(rr_a.addr(), ref_a.addr());
    assert_eq!(weak_rr_a.addr(), ref_a.addr());
    assert!(weak_rr_a.upgrade().is_some());

    // Drop ActorRef<AdderAProto>; RequestRecipient keeps AdderA alive.
    drop(ref_a);

    let client = sys.async_client();
    let targets = [rr_a.clone(), rr_b.clone()];
    let mut results = Vec::new();
    for t in &targets {
        let sum = client
            .mail(AddReq { a: 2, b: 3 })
            .request(t, Duration::from_secs(2))
            .await
            .unwrap();
        results.push(sum);
    }
    assert_eq!(results, vec![15, 105]);

    // Delayed request with weak_receiver() through RequestRecipient.
    let delayed_sum = client
        .mail(AddReq { a: 4, b: 5 })
        .delay(Duration::from_millis(10))
        .weak_receiver()
        .request(&rr_a, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(delayed_sum, 19);

    // ResponsePromise::delegate / delegate_urgent / delegate_delayed to RequestRecipient.
    for mode in 0..=2u8 {
        let forwarded = client
            .mail(ForwardReq {
                target: rr_a.clone(),
                req: AddReq { a: 7, b: 8 },
                mode,
            })
            .request(&ref_b, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(forwarded, 25, "delegation mode {mode} must return 7+8+10");
    }

    // ScopedActor blocking `.mail().request()` and `.sync_request()` against RequestRecipient.
    let sys_blocking = sys.clone();
    let rr_a_blocking = rr_a.clone();
    let rr_b_blocking = rr_b.clone();
    let (s1, s2) = tokio::task::spawn_blocking(move || {
        let scoped = sys_blocking.scoped();
        let v1 = scoped
            .mail(AddReq { a: 1, b: 2 })
            .request(&rr_a_blocking, Duration::from_secs(2))
            .receive()
            .unwrap();
        let v2 = raf::sync_request(
            &rr_b_blocking,
            AddReq { a: 3, b: 4 },
            Duration::from_secs(2),
        )
        .unwrap();
        (v1, v2)
    })
    .await
    .unwrap();
    assert_eq!(s1, 13);
    assert_eq!(s2, 107);

    // Dropping all strong RequestRecipients to AdderA triggers Unreachable GC & seals WeakRequestRecipient.
    drop(targets);
    drop(rr_a);
    let deadline = Instant::now() + Duration::from_secs(2);
    while weak_rr_a.upgrade().is_some() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(weak_rr_a.upgrade().is_none());

    drop(rr_b);
    drop(ref_b);
    sys.shutdown().await.unwrap();
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn s40_remote_recipient_and_request_recipient_end_to_end() {
    use raf::{
        ConnectConfig, ListenConfig, Recipient, RequestRecipient, WeakRecipient,
        WeakRequestRecipient,
    };
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct RemoteNote(u32);

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct RemoteSumReq {
        a: u32,
        b: u32,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct RemoteCountReq;

    #[derive(Debug, Clone, Serialize, Deserialize, Protocol)]
    #[protocol(name = "s40.remote.recipient.svc", remote)]
    enum RemoteSvcProto {
        Note(RemoteNote),
        #[request(reply = u32)]
        Sum(RemoteSumReq),
        #[request(reply = u32)]
        Count(RemoteCountReq),
    }

    struct RemoteSvcActor {
        notes: u32,
    }
    impl Actor for RemoteSvcActor {
        type Protocol = RemoteSvcProto;
    }
    impl RemoteSvcProtoHandler for RemoteSvcActor {
        fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: RemoteNote) {
            self.notes += msg.0;
        }
        fn handle_sum(&mut self, _ctx: &mut Context<Self>, msg: RemoteSumReq) -> u32 {
            msg.a + msg.b
        }
        fn handle_count(&mut self, _ctx: &mut Context<Self>, _msg: RemoteCountReq) -> u32 {
            self.notes
        }
    }

    // Local forwarder that delegates to a remote RequestRecipient<RemoteSumReq, u32>!
    #[derive(Debug)]
    struct DelegateToRemote {
        remote_target: RequestRecipient<RemoteSumReq, u32>,
        req: RemoteSumReq,
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "s40.remote.recipient.local_relay")]
    enum LocalRelayProto {
        #[request(reply = u32, deferred)]
        Relay(DelegateToRemote),
    }

    struct LocalRelayActor;
    impl Actor for LocalRelayActor {
        type Protocol = LocalRelayProto;
    }
    impl LocalRelayProtoHandler for LocalRelayActor {
        fn handle_relay(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: DelegateToRemote,
            promise: ResponsePromise<u32>,
        ) {
            promise.delegate(&msg.remote_target, msg.req).unwrap();
        }
    }

    let server_sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let listen = server_sys
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let svc = server_sys
        .spawn_ready(RemoteSvcActor { notes: 0 })
        .await
        .unwrap();
    server_sys
        .publish_named("s40_svc", svc, listen)
        .await
        .unwrap();

    let client_sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let peer = client_sys
        .connect(ConnectConfig::tcp(listen.addr))
        .await
        .unwrap();
    let remote_ref: ActorRef<RemoteSvcProto> =
        client_sys.remote_lookup(peer, "s40_svc").await.unwrap();

    let note_rec: Recipient<RemoteNote> = remote_ref.recipient();
    let note_weak: WeakRecipient<RemoteNote> = remote_ref.downgrade().weak_recipient();
    let sum_rec: RequestRecipient<RemoteSumReq, u32> = remote_ref.request_recipient();
    let sum_weak: WeakRequestRecipient<RemoteSumReq, u32> =
        remote_ref.downgrade().weak_request_recipient();
    let count_rec: RequestRecipient<RemoteCountReq, u32> = remote_ref.request_recipient();

    assert_eq!(note_rec.addr(), remote_ref.addr());
    assert_eq!(sum_rec.addr(), remote_ref.addr());
    assert!(note_weak.upgrade().is_some());
    assert!(sum_weak.upgrade().is_some());

    // Drop the typed remote ActorRef; the erased Recipients keep the proxy alive.
    drop(remote_ref);

    let ac = client_sys.async_client();
    ac.mail(RemoteNote(10)).send(&note_rec).unwrap();
    ac.mail(RemoteNote(20))
        .send_timeout(&note_rec, Duration::from_secs(2))
        .await
        .unwrap();

    let total = ac
        .mail(RemoteCountReq)
        .request(&count_rec, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(total, 30);

    let sum = ac
        .mail(RemoteSumReq { a: 40, b: 2 })
        .request(&sum_rec, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(sum, 42);

    // Local actor delegates a ResponsePromise directly to a remote RequestRecipient!
    let relay = client_sys.spawn_ready(LocalRelayActor).await.unwrap();
    let delegated_sum = ac
        .mail(DelegateToRemote {
            remote_target: sum_rec.clone(),
            req: RemoteSumReq { a: 100, b: 23 },
        })
        .request(&relay, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(delegated_sum, 123);

    drop(relay);
    drop(note_rec);
    drop(sum_rec);
    drop(count_rec);
    assert!(note_weak.upgrade().is_none());
    assert!(sum_weak.upgrade().is_none());

    client_sys.shutdown().await.unwrap();
    server_sys.shutdown().await.unwrap();
}

// ── S43: fan_out_request (SelectAll / SelectAny) across Context & AsyncClient ─

#[tokio::test]
async fn s43_async_fan_out_request_select_all_select_any_quota_rollback_and_drop_cleanup() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use raf::RequestRecipient;

    #[derive(Debug, Clone)]
    struct EvalReq(u32);

    #[derive(Debug, Protocol)]
    #[protocol(name = "s43.fanout.worker", async)]
    enum WorkerProto {
        #[request(reply = u32, deferred)]
        Eval(EvalReq),
    }

    enum WorkerMode {
        Immediate(u32),
        Delayed { delay: Duration, value: u32 },
        Fail(ErrorCode),
        Hang,
    }

    struct WorkerActor {
        mode: WorkerMode,
        hits: Arc<AtomicUsize>,
        gate: Arc<tokio::sync::Notify>,
    }

    impl Actor for WorkerActor {
        type Protocol = WorkerProto;
    }

    impl WorkerProtoHandler for WorkerActor {
        async fn handle_eval(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: EvalReq,
            promise: ResponsePromise<u32>,
        ) {
            self.hits.fetch_add(1, Ordering::SeqCst);
            match &self.mode {
                WorkerMode::Immediate(bias) => promise.deliver(msg.0 + *bias),
                WorkerMode::Delayed { delay, value } => {
                    tokio::time::sleep(*delay).await;
                    promise.deliver(msg.0 + *value);
                }
                WorkerMode::Fail(code) => promise.fail(ActorError::new(*code)),
                WorkerMode::Hang => {
                    self.gate.notified().await;
                    promise.deliver(999);
                }
            }
        }
    }

    // Event actor driving `ctx.mail(req).fan_out_request(...)` inside async handlers!
    #[derive(Debug)]
    struct RunActorSelectAll(Vec<RequestRecipient<EvalReq, u32>>);

    #[derive(Debug)]
    struct RunActorSelectAny(Vec<RequestRecipient<EvalReq, u32>>);

    #[derive(Debug)]
    struct RunActorCancelMidFlight(Vec<RequestRecipient<EvalReq, u32>>);

    #[derive(Debug, Protocol)]
    #[protocol(name = "s43.fanout.driver", async)]
    enum DriverProto {
        #[request(reply = (Result<Vec<u32>, RequestError>, usize))]
        SelectAll(RunActorSelectAll),
        #[request(reply = (Result<u32, RequestError>, usize))]
        SelectAny(RunActorSelectAny),
        #[request(reply = usize)]
        CancelMidFlight(RunActorCancelMidFlight),
    }

    struct DriverActor;
    impl Actor for DriverActor {
        type Protocol = DriverProto;
    }
    impl DriverProtoHandler for DriverActor {
        async fn handle_select_all(
            &mut self,
            ctx: &mut Context<Self>,
            msg: RunActorSelectAll,
        ) -> (Result<Vec<u32>, RequestError>, usize) {
            let res = ctx
                .mail(EvalReq(10))
                .fan_out_request(&msg.0, Duration::from_secs(3))
                .select_all()
                .await;
            (res, ctx.active_pending_requests())
        }

        async fn handle_select_any(
            &mut self,
            ctx: &mut Context<Self>,
            msg: RunActorSelectAny,
        ) -> (Result<u32, RequestError>, usize) {
            let res = ctx
                .mail(EvalReq(10))
                .fan_out_request(&msg.0, Duration::from_secs(3))
                .select_any()
                .await;
            (res, ctx.active_pending_requests())
        }

        async fn handle_cancel_mid_flight(
            &mut self,
            ctx: &mut Context<Self>,
            msg: RunActorCancelMidFlight,
        ) -> usize {
            let fan = ctx
                .mail(EvalReq(10))
                .fan_out_request(&msg.0, Duration::from_secs(30));
            assert_eq!(ctx.active_pending_requests(), msg.0.len());
            drop(fan);
            ctx.active_pending_requests()
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let client = sys.async_client();
    let driver = sys.spawn_ready(DriverActor).await.unwrap();

    // Out-of-order completion: index 0 is slowest (30ms), index 1 (15ms), index 2 is fastest (0ms).
    let w0 = sys
        .spawn_ready(WorkerActor {
            mode: WorkerMode::Delayed {
                delay: Duration::from_millis(30),
                value: 1,
            },
            hits: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();
    let w1 = sys
        .spawn_ready(WorkerActor {
            mode: WorkerMode::Delayed {
                delay: Duration::from_millis(15),
                value: 2,
            },
            hits: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();
    let w2 = sys
        .spawn_ready(WorkerActor {
            mode: WorkerMode::Immediate(3),
            hits: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();
    let w_fail = sys
        .spawn_ready(WorkerActor {
            mode: WorkerMode::Fail(ErrorCode::InvalidArgument),
            hits: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();
    let w_hang = sys
        .spawn_ready(WorkerActor {
            mode: WorkerMode::Hang,
            hits: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();

    // 1. Empty slice edge cases (both Context & AsyncClient).
    let empty: &[ActorRef<WorkerProto>] = &[];
    assert_eq!(
        client
            .mail(EvalReq(1))
            .fan_out_request(empty, Duration::from_secs(1))
            .select_all()
            .await,
        Ok(Vec::new())
    );
    assert_eq!(
        client
            .mail(EvalReq(1))
            .fan_out_request(empty, Duration::from_secs(1))
            .select_any()
            .await,
        Err(RequestError::ReceiverDown)
    );
    assert_eq!(client.active_pending_requests(), 0);

    // 2. `select_all` preserves exact input order `[11, 12, 13]` despite reverse reply order.
    let ordered_refs = [w0.clone(), w1.clone(), w2.clone()];
    let client_all = client
        .mail(EvalReq(10))
        .fan_out_request(&ordered_refs, Duration::from_secs(3))
        .select_all()
        .await
        .unwrap();
    assert_eq!(client_all, vec![11, 12, 13]);
    assert_eq!(client.active_pending_requests(), 0);

    let ordered_recs: Vec<RequestRecipient<EvalReq, u32>> =
        ordered_refs.iter().map(|r| r.request_recipient()).collect();
    let (actor_all, actor_pending) = client
        .mail(RunActorSelectAll(ordered_recs.clone()))
        .request(&driver, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(actor_all, Ok(vec![11, 12, 13]));
    assert_eq!(actor_pending, 0);

    // 3. `select_all` fail-fast: `[w_hang, w_fail, w_hang]` returns Failed immediately
    //    (does NOT wait for hang/timeout!) and leaves active_pending_requests() == 0!
    let fail_fast_refs = [w_hang.clone(), w_fail.clone(), w_hang.clone()];
    let t0 = Instant::now();
    let err = client
        .mail(EvalReq(10))
        .fan_out_request(&fail_fast_refs, Duration::from_secs(30))
        .select_all()
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RequestError::Failed(ref e) if e.code == ErrorCode::InvalidArgument
    ));
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert_eq!(client.active_pending_requests(), 0);

    let (actor_ff, actor_ff_pending) = client
        .mail(RunActorSelectAll(
            fail_fast_refs
                .iter()
                .map(|r| r.request_recipient())
                .collect(),
        ))
        .request(&driver, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(matches!(
        actor_ff,
        Err(RequestError::Failed(ref e)) if e.code == ErrorCode::InvalidArgument
    ));
    assert_eq!(actor_ff_pending, 0);

    // 4. `select_any` hedged/quorum read: `[w_fail, w_hang, w2]` wins immediately with Ok(13)
    //    and cancels `w_hang` slot -> active_pending_requests() == 0!
    let hedge_refs = [w_fail.clone(), w_hang.clone(), w2.clone()];
    let t0 = Instant::now();
    let winner = client
        .mail(EvalReq(10))
        .fan_out_request(&hedge_refs, Duration::from_secs(30))
        .select_any()
        .await
        .unwrap();
    assert_eq!(winner, 13);
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert_eq!(client.active_pending_requests(), 0);

    let (actor_any, actor_any_pending) = client
        .mail(RunActorSelectAny(
            hedge_refs.iter().map(|r| r.request_recipient()).collect(),
        ))
        .request(&driver, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(actor_any, Ok(13));
    assert_eq!(actor_any_pending, 0);

    // 5. `select_any` when ALL targets fail returns last error & releases all slots.
    let all_fail = [w_fail.clone(), w_fail.clone()];
    let err = client
        .mail(EvalReq(10))
        .fan_out_request(&all_fail, Duration::from_secs(2))
        .select_any()
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RequestError::Failed(ref e) if e.code == ErrorCode::InvalidArgument
    ));
    assert_eq!(client.active_pending_requests(), 0);

    // 6. Drop cleanup (unconsumed handle + mid-await cancellation) releases 100% of quota!
    let pending_after_drop = client
        .mail(RunActorCancelMidFlight(vec![
            w_hang.request_recipient(),
            w_hang.request_recipient(),
        ]))
        .request(&driver, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(pending_after_drop, 0);

    {
        let fan = client
            .mail(EvalReq(1))
            .fan_out_request(&[w_hang.clone(), w_hang.clone()], Duration::from_secs(30));
        assert_eq!(client.active_pending_requests(), 2);
        drop(fan);
    }
    assert_eq!(client.active_pending_requests(), 0);

    // 7. Atomic quota pre-check & rollback: quota = 2, fan-out across 3 targets ->
    //    TooManyPendingRequests with ZERO partial dispatches to any worker!
    let tiny_sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 2,
        ..Default::default()
    })
    .unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let tw = tiny_sys
        .spawn_ready(WorkerActor {
            mode: WorkerMode::Immediate(1),
            hits: Arc::clone(&hits),
            gate: Arc::new(tokio::sync::Notify::new()),
        })
        .await
        .unwrap();
    let tiny_client = tiny_sys.async_client();
    let quota_err = tiny_client
        .mail(EvalReq(5))
        .fan_out_request(
            &[tw.clone(), tw.clone(), tw.clone()],
            Duration::from_secs(2),
        )
        .select_all()
        .await
        .unwrap_err();
    assert_eq!(quota_err, RequestError::TooManyPendingRequests);
    assert_eq!(tiny_client.active_pending_requests(), 0);
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "atomic quota rollback must dispatch ZERO partial requests"
    );

    w_hang.kill();
    drop(tw);
    drop(tiny_client);
    tiny_sys.shutdown().await.unwrap();

    drop(ordered_refs);
    drop(ordered_recs);
    drop(fail_fast_refs);
    drop(hedge_refs);
    drop(all_fail);
    drop(w0);
    drop(w1);
    drop(w2);
    drop(w_fail);
    drop(w_hang);
    drop(driver);
    drop(client);
    sys.shutdown().await.unwrap();
}
