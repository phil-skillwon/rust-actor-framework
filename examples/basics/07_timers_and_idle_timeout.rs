#![forbid(unsafe_code)]

//! Delayed messages, weak periodic intervals, and zero-jitter `IdleTimeout`
//! (`examples/basics/07_timers_and_idle_timeout.rs`).
//!
//! Demonstrates:
//! - `.delay(dur).weak_self()` & `.at(deadline)` scheduled delivery (avoiding
//!   strong reference cycles that would prevent `Unreachable` GC, inspired by
//!   CAF `dancing_kirby.cpp`).
//! - `ctx.run_interval_weak(period, ...)` periodic ticker with cancellation via
//!   [`Scheduled::cancel`].
//! - `ctx.set_idle_timeout(dur, IdleRefMode::Strong, IdleRepeat::Repeat, ...)`
//!   firing on inactivity and cleanly terminating after a max idle streak.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_07_timers_and_idle_timeout
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct StepFrame(usize);

#[derive(Clone, Debug)]
struct DeadlinePing;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.timers_idle")]
enum KirbyProto {
    Step(StepFrame),
    Deadline(DeadlinePing),
}

struct KirbyConfig {
    total_frames: usize,
    frame_delay: Duration,
    heartbeat_period: Duration,
    idle_timeout: Duration,
}

impl Default for KirbyConfig {
    fn default() -> Self {
        Self {
            total_frames: 3,
            frame_delay: Duration::from_millis(8),
            heartbeat_period: Duration::from_millis(10),
            idle_timeout: Duration::from_millis(18),
        }
    }
}

struct KirbyActor {
    total_frames: usize,
    frame_delay: Duration,
    heartbeat_period: Duration,
    idle_timeout: Duration,
    frames_rendered: usize,
    heartbeats: usize,
    idle_strikes: usize,
    interval_handle: Option<Scheduled>,
}

impl KirbyActor {
    #[inline]
    const fn new(cfg: KirbyConfig) -> Self {
        Self {
            total_frames: cfg.total_frames,
            frame_delay: cfg.frame_delay,
            heartbeat_period: cfg.heartbeat_period,
            idle_timeout: cfg.idle_timeout,
            frames_rendered: 0,
            heartbeats: 0,
            idle_strikes: 0,
            interval_handle: None,
        }
    }
}

impl Actor for KirbyActor {
    type Protocol = KirbyProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let self_ref = ctx.self_ref();

        // 1. One-shot monotonic deadline timer via `.at(now + 5ms)`.
        let deadline = ctx.system().clock().now() + Duration::from_millis(5);
        ctx.mail(DeadlinePing)
            .at(deadline)
            .weak_self()
            .send(&self_ref)
            .expect("schedule deadline ping");

        // 2. Weak self-scheduled animation chain (`.delay(...).weak_self()`).
        ctx.mail(StepFrame(1))
            .delay(self.frame_delay)
            .weak_self()
            .send(&self_ref)
            .expect("schedule frame 1");

        // 3. Weak periodic interval timer cancelled once animation completes.
        let handle = ctx.run_interval_weak(self.heartbeat_period, |actor, _c| {
            actor.heartbeats += 1;
        });
        self.interval_handle = Some(handle);

        // 4. Repeating idle timeout: once traffic stops, strikes twice and quits cleanly.
        ctx.set_idle_timeout(
            self.idle_timeout,
            IdleRefMode::Strong,
            IdleRepeat::Repeat,
            |actor, c| {
                actor.idle_strikes += 1;
                println!("[kirby] idle strike #{}", actor.idle_strikes);
                if actor.idle_strikes >= 2 {
                    c.clear_idle_timeout();
                    c.quit(ExitReason::Normal);
                }
            },
        );
        Ok(())
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[kirby] exited ({reason:?}): frames={}, heartbeats={}, idle_strikes={}",
            self.frames_rendered, self.heartbeats, self.idle_strikes
        );
    }
}

impl KirbyProtoHandler for KirbyActor {
    fn handle_step(&mut self, ctx: &mut Context<Self>, msg: StepFrame) {
        const FRAMES: [&str; 3] = ["(>'-')>", "<('-'<)", "^('-')^"];
        let glyph = FRAMES[(msg.0 - 1) % FRAMES.len()];
        self.frames_rendered += 1;
        println!("[kirby] frame #{}: {glyph}", msg.0);

        if msg.0 < self.total_frames {
            let self_ref = ctx.self_ref();
            ctx.mail(StepFrame(msg.0 + 1))
                .delay(self.frame_delay)
                .weak_self()
                .send(&self_ref)
                .expect("schedule next frame");
        } else if let Some(handle) = self.interval_handle.take() {
            // Stop periodic heartbeats so the actor goes idle and triggers IdleTimeout.
            handle.cancel();
        }
    }

    fn handle_deadline(&mut self, _ctx: &mut Context<Self>, _msg: DeadlinePing) {
        println!("[kirby] monotonic `.at(deadline)` ping fired!");
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let kirby = sys
        .spawn_ready(KirbyActor::new(KirbyConfig::default()))
        .await
        .expect("spawn KirbyActor");

    let client = sys.async_client();
    let mon = client.monitor(&kirby);
    let down = client
        .wait_down(mon)
        .await
        .expect("wait for kirby idle exit");
    assert_eq!(down.reason, ExitReason::Normal);

    sys.shutdown().await.expect("graceful shutdown");
}
