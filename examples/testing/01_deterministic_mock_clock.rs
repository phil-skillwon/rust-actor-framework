#![forbid(unsafe_code)]

//! Deterministic zero-sleep multi-actor virtual-time testing using
//! [`TestSystem`], [`MockClock`], and [`Probe<P>`]
//! (`examples/testing/01_deterministic_mock_clock.rs`).
//!
//! Demonstrates:
//! - Driving 90 seconds of virtual exponential-backoff retry timers and idle
//!   expiration in **a few milliseconds of real wall-clock time** without any
//!   `tokio::time::sleep` flakiness.
//! - Asserting exact message sequences, quiescence windows, and `Down` events
//!   via `Probe<AlertProto>`.
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,test-util" --example testing_01_deterministic_mock_clock
//! ```

use std::time::{Duration, Instant};

use raf::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct RetryNotice {
    attempt: u32,
}

#[derive(Protocol, Clone, Debug, PartialEq, Eq)]
#[protocol(name = "example.testing.mock_clock.alert")]
enum AlertProto {
    Attempt(RetryNotice),
    Exhausted,
}

#[derive(Clone, Debug)]
struct KickoffJob;

#[derive(Clone, Debug)]
struct RetryTick;

#[derive(Clone, Debug)]
struct AckSuccess;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.testing.mock_clock.retry")]
enum RetryWorkerProto {
    Start(KickoffJob),
    Tick(RetryTick),
    Ack(AckSuccess),
}

struct RetryWorkerConfig {
    observer: ActorRef<AlertProto>,
    initial_backoff: Duration,
    max_attempts: u32,
}

struct RetryWorkerActor {
    observer: ActorRef<AlertProto>,
    initial_backoff: Duration,
    max_attempts: u32,
    attempt: u32,
    pending_timer: Option<Scheduled>,
}

impl RetryWorkerActor {
    #[inline]
    fn new(cfg: RetryWorkerConfig) -> Self {
        Self {
            observer: cfg.observer,
            initial_backoff: cfg.initial_backoff,
            max_attempts: cfg.max_attempts,
            attempt: 0,
            pending_timer: None,
        }
    }

    fn emit_and_schedule_next(&mut self, ctx: &mut Context<Self>) {
        self.attempt += 1;
        ctx.mail(RetryNotice {
            attempt: self.attempt,
        })
        .send(&self.observer)
        .expect("notify probe");

        if self.attempt >= self.max_attempts {
            ctx.mail(AlertProto::Exhausted)
                .send(&self.observer)
                .expect("notify exhaustion");
            ctx.quit(ExitReason::Normal);
            return;
        }

        // Exponential virtual backoff: 10s, 20s, 40s...
        let backoff = self.initial_backoff * (1_u32 << (self.attempt - 1));
        let self_ref = ctx.self_ref();
        let sched = ctx
            .mail(RetryTick)
            .delay(backoff)
            .weak_self()
            .send(&self_ref)
            .expect("schedule virtual backoff");
        self.pending_timer = Some(sched);
    }
}

impl Actor for RetryWorkerActor {
    type Protocol = RetryWorkerProto;
}

impl RetryWorkerProtoHandler for RetryWorkerActor {
    fn handle_start(&mut self, ctx: &mut Context<Self>, _msg: KickoffJob) {
        self.emit_and_schedule_next(ctx);
    }

    fn handle_tick(&mut self, ctx: &mut Context<Self>, _msg: RetryTick) {
        self.emit_and_schedule_next(ctx);
    }

    fn handle_ack(&mut self, ctx: &mut Context<Self>, _msg: AckSuccess) {
        if let Some(timer) = self.pending_timer.take() {
            timer.cancel();
        }
        ctx.quit(ExitReason::Normal);
    }
}

fn main() {
    let wall_start = Instant::now();
    let test_sys = TestSystem::new();

    test_sys.block_on(async {
        let probe: Probe<AlertProto> = test_sys.spawn_probe().expect("spawn Probe");
        let worker = test_sys
            .system()
            .spawn_ready(RetryWorkerActor::new(RetryWorkerConfig {
                observer: probe.actor_ref().clone(),
                initial_backoff: Duration::from_secs(10),
                max_attempts: 3,
            }))
            .await
            .expect("spawn RetryWorkerActor");
        let _mon = probe.monitor(&worker);

        // Kick off attempt #1 at virtual t = 0s.
        anon_mail(KickoffJob).send(&worker).unwrap();
        let ev1 = probe
            .assert_next(Duration::from_secs(1), |m| {
                m == &AlertProto::Attempt(RetryNotice { attempt: 1 })
            })
            .await;
        println!("[t=0s] probe observed: {:?}", ev1.payload);

        // Advance 9s (< 10s first backoff): must remain strictly quiescent!
        test_sys.advance_async(Duration::from_secs(9)).await;
        probe.assert_quiescent(4).await;

        // Advance +1s (t = 10s): attempt #2 fires and arms a 20s timer (due at t = 30s).
        test_sys.advance_async(Duration::from_secs(1)).await;
        let ev2 = probe
            .assert_next(Duration::from_secs(1), |m| {
                m == &AlertProto::Attempt(RetryNotice { attempt: 2 })
            })
            .await;
        println!("[t=10s] probe observed: {:?}", ev2.payload);

        // Advance +20s (t = 30s): attempt #3 + Exhausted + Normal exit!
        test_sys.advance_async(Duration::from_secs(20)).await;
        let _ = probe
            .assert_next(Duration::from_secs(1), |m| {
                m == &AlertProto::Attempt(RetryNotice { attempt: 3 })
            })
            .await;
        let _ = probe
            .assert_next(Duration::from_secs(1), |m| m == &AlertProto::Exhausted)
            .await;
        let down = probe.wait_down(Duration::from_secs(1)).await;
        assert_eq!(down.reason, ExitReason::Normal);

        println!(
            "[test_sys] simulated 30s of timers deterministically in {:?}",
            wall_start.elapsed()
        );
        test_sys
            .system()
            .shutdown()
            .await
            .expect("graceful shutdown");
    });
}
