#![forbid(unsafe_code)]

//! Infinite-timeout requests with [`Timeout::Infinite`] and [`TIMEOUT_INFINITE`]
//! (`examples/basics/11_infinite_timeout.rs`).
//!
//! Demonstrates:
//! - Passing the prelude convenience constant [`TIMEOUT_INFINITE`] or the explicit
//!   enum variant [`Timeout::Infinite`] (both are identical: `TIMEOUT_INFINITE == Timeout::Infinite`)
//!   anywhere RAF accepts `impl Into<Timeout>`:
//!   1. `AsyncClient::mail(...).request(&target, TIMEOUT_INFINITE).await`
//!   2. `AsyncClient::mail(...).request(&target, Timeout::Infinite).await`
//!   3. Actor-to-actor `ctx.mail(...).request(&target, TIMEOUT_INFINITE).await`
//!   4. Blocking `sync_request(&target, req, TIMEOUT_INFINITE)` &
//!      `ScopedActor::mail(...).request(&target, Timeout::Infinite).receive()`
//!   5. Multi-target `fan_out_request(&targets, TIMEOUT_INFINITE).select_all().await`
//! - Fail-fast safety guarantees even when no deadline is set:
//!   - Dropping a deferred `ResponsePromise` immediately wakes the caller with
//!     [`RequestError::BrokenPromise`].
//!   - Requesting a terminated actor (or when the target exits before replying)
//!     immediately fails with [`RequestError::ReceiverDown`].
//!   - Dropping an in-flight infinite request future immediately cancels the
//!     request and reclaims its pending quota slot.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_11_infinite_timeout
//! ```

use std::collections::HashMap;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct ComputeNow {
    value: u64,
}

#[derive(Clone, Debug)]
struct LongJob {
    job_id: u64,
    value: u64,
}

#[derive(Clone, Debug)]
struct FinishJob {
    job_id: u64,
}

#[derive(Clone, Debug)]
struct DropParkedJobs;

#[derive(Clone, Debug)]
struct StopNow;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.infinite_timeout.worker")]
enum BatchWorkerProto {
    /// Immediate synchronous reply.
    #[request(reply = u64)]
    ComputeNow(ComputeNow),
    /// Deferred long-running job fulfilled later via `FinishJob`.
    #[request(reply = u64, deferred)]
    RunLongJob(LongJob),
    /// Deterministic trigger that completes a parked deferred job.
    FinishJob(FinishJob),
    /// Intentionally drops all parked promises without answering.
    DropParkedJobs(DropParkedJobs),
    /// Stops this worker gracefully.
    StopNow(StopNow),
}

struct BatchWorkerConfig {
    multiplier: u64,
}

struct BatchWorkerActor {
    multiplier: u64,
    parked: HashMap<u64, (u64, ResponsePromise<u64>)>,
}

impl BatchWorkerActor {
    #[inline]
    fn new(cfg: BatchWorkerConfig) -> Self {
        Self {
            multiplier: cfg.multiplier,
            parked: HashMap::new(),
        }
    }
}

impl Actor for BatchWorkerActor {
    type Protocol = BatchWorkerProto;
}

impl BatchWorkerProtoHandler for BatchWorkerActor {
    fn handle_compute_now(&mut self, _ctx: &mut Context<Self>, req: ComputeNow) -> u64 {
        req.value * self.multiplier
    }

    fn handle_run_long_job(
        &mut self,
        _ctx: &mut Context<Self>,
        req: LongJob,
        promise: ResponsePromise<u64>,
    ) {
        self.parked.insert(req.job_id, (req.value, promise));
    }

    fn handle_finish_job(&mut self, _ctx: &mut Context<Self>, msg: FinishJob) {
        if let Some((value, promise)) = self.parked.remove(&msg.job_id) {
            promise.deliver(value * self.multiplier);
        }
    }

    fn handle_drop_parked_jobs(&mut self, _ctx: &mut Context<Self>, _msg: DropParkedJobs) {
        // Dropping `ResponsePromise` automatically notifies callers with
        // `RequestError::BrokenPromise` instead of hanging forever.
        self.parked.clear();
    }

    fn handle_stop_now(&mut self, ctx: &mut Context<Self>, _msg: StopNow) {
        ctx.quit(ExitReason::Normal);
    }
}

#[derive(Clone, Debug)]
struct ForwardCompute {
    value: u64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.infinite_timeout.coordinator")]
enum CoordinatorProto {
    #[request(reply = Result<u64, RequestError>, async)]
    ForwardCompute(ForwardCompute),
}

struct CoordinatorConfig {
    worker: ActorRef<BatchWorkerProto>,
}

struct CoordinatorActor {
    worker: ActorRef<BatchWorkerProto>,
}

impl CoordinatorActor {
    #[inline]
    fn new(cfg: CoordinatorConfig) -> Self {
        Self { worker: cfg.worker }
    }
}

impl Actor for CoordinatorActor {
    type Protocol = CoordinatorProto;
}

impl CoordinatorProtoHandler for CoordinatorActor {
    async fn handle_forward_compute(
        &mut self,
        ctx: &mut Context<Self>,
        req: ForwardCompute,
    ) -> Result<u64, RequestError> {
        // Actor-to-actor request using `TIMEOUT_INFINITE` from `raf::prelude::*`.
        ctx.mail(ComputeNow { value: req.value })
            .request(&self.worker, TIMEOUT_INFINITE)
            .await
    }
}

#[tokio::main]
async fn main() {
    assert_eq!(TIMEOUT_INFINITE, Timeout::Infinite);
    assert!(TIMEOUT_INFINITE.is_infinite());

    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let worker_a = sys
        .spawn_ready(BatchWorkerActor::new(BatchWorkerConfig { multiplier: 2 }))
        .await
        .expect("spawn worker_a");
    let worker_b = sys
        .spawn_ready(BatchWorkerActor::new(BatchWorkerConfig { multiplier: 10 }))
        .await
        .expect("spawn worker_b");
    let coordinator = sys
        .spawn_ready(CoordinatorActor::new(CoordinatorConfig {
            worker: worker_a.clone(),
        }))
        .await
        .expect("spawn coordinator");

    let client = sys.async_client();

    // 1. `AsyncClient` deferred request with the prelude constant `TIMEOUT_INFINITE`.
    //    `request(...)` enqueues `LongJob` eagerly, so under default StrictFifo
    //    `FinishJob` is guaranteed to run right after `LongJob` is parked.
    let job_1 = client
        .mail(LongJob {
            job_id: 1,
            value: 21,
        })
        .request(&worker_a, TIMEOUT_INFINITE);
    client
        .mail(FinishJob { job_id: 1 })
        .send(&worker_a)
        .expect("send FinishJob(1)");
    let res_1 = job_1.await.expect("TIMEOUT_INFINITE job 1 succeeded");
    assert_eq!(res_1, 42);
    println!("[main] AsyncClient + TIMEOUT_INFINITE => {res_1}");

    // 2. `AsyncClient` deferred request with the explicit enum variant `Timeout::Infinite`.
    let job_2 = client
        .mail(LongJob {
            job_id: 2,
            value: 30,
        })
        .request(&worker_a, Timeout::Infinite);
    client
        .mail(FinishJob { job_id: 2 })
        .send(&worker_a)
        .expect("send FinishJob(2)");
    let res_2 = job_2.await.expect("Timeout::Infinite job 2 succeeded");
    assert_eq!(res_2, 60);
    println!("[main] AsyncClient + Timeout::Infinite => {res_2}");

    // 3. Actor-to-actor `ctx.mail(...).request(&worker, TIMEOUT_INFINITE).await`.
    let forwarded = client
        .mail(ForwardCompute { value: 15 })
        .request(&coordinator, Timeout::Infinite)
        .await
        .expect("coordinator transport succeeded")
        .expect("worker compute succeeded");
    assert_eq!(forwarded, 30);
    println!("[main] Actor-to-actor ctx.mail + TIMEOUT_INFINITE => {forwarded}");

    // 4. Blocking thread APIs: `sync_request` (TIMEOUT_INFINITE) & `ScopedActor` (Timeout::Infinite).
    let sys_blocking = sys.clone();
    let worker_blocking = worker_b.clone();
    let (sync_val, scoped_val) = tokio::task::spawn_blocking(move || {
        let a = sync_request(&worker_blocking, ComputeNow { value: 5 }, TIMEOUT_INFINITE)
            .expect("sync_request with TIMEOUT_INFINITE");

        let scoped = sys_blocking.scoped();
        let b = scoped
            .mail(ComputeNow { value: 6 })
            .request(&worker_blocking, Timeout::Infinite)
            .receive()
            .expect("ScopedActor request with Timeout::Infinite");
        (a, b)
    })
    .await
    .expect("blocking task joined");
    assert_eq!(sync_val, 50);
    assert_eq!(scoped_val, 60);
    println!(
        "[main] sync_request(TIMEOUT_INFINITE) => {sync_val}, ScopedActor(Timeout::Infinite) => {scoped_val}"
    );

    // 5. Multi-target `fan_out_request` also accepts `TIMEOUT_INFINITE` / `Timeout::Infinite`.
    let targets = [worker_a.clone(), worker_b.clone()];
    let fan_out_vals = client
        .mail(ComputeNow { value: 7 })
        .fan_out_request(&targets, TIMEOUT_INFINITE)
        .select_all()
        .await
        .expect("fan_out_request with TIMEOUT_INFINITE");
    assert_eq!(fan_out_vals, vec![14, 70]);
    println!("[main] fan_out_request(TIMEOUT_INFINITE) => {fan_out_vals:?}");

    // 6. Fail-fast safety guarantees even without a timeout deadline:
    //    (a) Dropping a deferred promise immediately returns `RequestError::BrokenPromise`.
    let broken_fut = client
        .mail(LongJob {
            job_id: 99,
            value: 1,
        })
        .request(&worker_a, TIMEOUT_INFINITE);
    client
        .mail(DropParkedJobs)
        .send(&worker_a)
        .expect("send DropParkedJobs");
    let broken_err = broken_fut
        .await
        .expect_err("expected BrokenPromise without hanging");
    assert!(matches!(broken_err, RequestError::BrokenPromise));
    println!("[main] infinite request fails fast on dropped promise: {broken_err}");

    //    (b) Dropping an in-flight infinite request future cleanly cancels it and
    //        releases the pending request quota slot immediately.
    let cancelled_fut = client
        .mail(LongJob {
            job_id: 100,
            value: 1,
        })
        .request(&worker_a, TIMEOUT_INFINITE);
    drop(cancelled_fut);
    client
        .mail(FinishJob { job_id: 100 })
        .send(&worker_a)
        .expect("send FinishJob(100) for cancelled request");

    //    (c) Target actor exit immediately returns `RequestError::ReceiverDown`.
    let worker_b_addr = worker_b.addr();
    client
        .mail(StopNow)
        .send(&worker_b)
        .expect("send StopNow to worker_b");
    sys.wait_actor_done(worker_b_addr).await;
    assert!(!sys.is_actor_alive(worker_b_addr));
    let down_err = client
        .mail(ComputeNow { value: 1 })
        .request(&worker_b, Timeout::Infinite)
        .await
        .expect_err("expected ReceiverDown without hanging");
    assert!(matches!(down_err, RequestError::ReceiverDown));
    println!("[main] infinite request fails fast on exited actor: {down_err}");

    sys.shutdown().await.expect("graceful shutdown");
}
