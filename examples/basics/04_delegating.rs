#![forbid(unsafe_code)]

//! Cross-protocol zero-hop request forwarding via [`ResponsePromise::delegate`]
//! (`examples/basics/04_delegating.rs`).
//!
//! Demonstrates:
//! - A frontend gateway actor (`GatewayProto`) delegating incoming requests to a
//!   backend worker actor (`WorkerProto`) with a completely different protocol
//!   type, as long as the reply type (`i64`) matches.
//! - Zero intermediate waking: the backend delivers its reply straight into the
//!   original caller's `SlotGen64` pending slot.
//! - Automatic error bounce (`RequestError::ReceiverDown`) if the target worker
//!   has already terminated when `delegate` is called (never silently leaking
//!   `BrokenPromise`).
//!
//! Run with:
//! ```bash
//! cargo run --example basics_04_delegating
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct ComputeSquare {
    n: i64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.delegate.worker")]
enum WorkerProto {
    #[request(reply = i64)]
    Square(ComputeSquare),
}

struct WorkerConfig {
    scale: i64,
}

struct WorkerActor {
    scale: i64,
}

impl WorkerActor {
    #[inline]
    const fn new(cfg: WorkerConfig) -> Self {
        Self { scale: cfg.scale }
    }
}

impl Actor for WorkerActor {
    type Protocol = WorkerProto;
}

impl WorkerProtoHandler for WorkerActor {
    fn handle_square(&mut self, _ctx: &mut Context<Self>, req: ComputeSquare) -> i64 {
        req.n * req.n * self.scale
    }
}

#[derive(Clone, Debug)]
struct ClientJob {
    value: i64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.delegate.gateway")]
enum GatewayProto {
    #[request(reply = i64, deferred)]
    Submit(ClientJob),
}

struct GatewayConfig {
    worker: ActorRef<WorkerProto>,
}

struct GatewayActor {
    worker: ActorRef<WorkerProto>,
    forwarded: usize,
}

impl GatewayActor {
    #[inline]
    fn new(cfg: GatewayConfig) -> Self {
        Self {
            worker: cfg.worker,
            forwarded: 0,
        }
    }
}

impl Actor for GatewayActor {
    type Protocol = GatewayProto;
}

impl GatewayProtoHandler for GatewayActor {
    fn handle_submit(
        &mut self,
        _ctx: &mut Context<Self>,
        req: ClientJob,
        promise: ResponsePromise<i64>,
    ) {
        self.forwarded += 1;
        // Forward `promise` across protocols (`GatewayProto` -> `WorkerProto`).
        // If `self.worker` has already stopped, `delegate` automatically fails
        // the original caller with `RequestError::ReceiverDown`.
        let res = promise.delegate(&self.worker, ComputeSquare { n: req.value });
        println!(
            "[gateway] delegated job #{} (value={}) -> {:?}",
            self.forwarded, req.value, res
        );
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let worker = sys
        .spawn_ready(WorkerActor::new(WorkerConfig { scale: 2 }))
        .await
        .expect("spawn WorkerActor");
    let gateway = sys
        .spawn_ready(GatewayActor::new(GatewayConfig {
            worker: worker.clone(),
        }))
        .await
        .expect("spawn GatewayActor");

    let client = sys.async_client();

    // 1. Backend computes `7 * 7 * 2 = 98` and replies directly to `client`.
    let ans = client
        .mail(ClientJob { value: 7 })
        .request(&gateway, Duration::from_secs(5))
        .await
        .expect("delegated reply");
    assert_eq!(ans, 98);
    println!("[main] received direct delegated reply = {ans}");

    // 2. Kill the backend worker and verify `delegate` bounces `ReceiverDown`.
    let mon = client.monitor(&worker);
    worker.kill();
    let _ = client.wait_down(mon).await.expect("worker stopped");

    let bounced = client
        .mail(ClientJob { value: 9 })
        .request(&gateway, Duration::from_secs(5))
        .await
        .expect_err("expected bounced ReceiverDown");
    assert_eq!(bounced, RequestError::ReceiverDown);
    println!("[main] delegation to stopped worker cleanly bounced: {bounced}");

    sys.shutdown().await.expect("graceful shutdown");
}
