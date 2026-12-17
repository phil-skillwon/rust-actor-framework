#![forbid(unsafe_code)]

//! Dedicated OS worker thread management + `spawn_detached` & `pipe_to_self`
//! (`examples/concurrency/05_dedicated_thread_worker.rs`).
//!
//! Demonstrates RAF's idiomatic patterns for integrating external blocking loops
//! (hardware drivers, FFI pollers, dedicated compute threads) and async background
//! tasks under an Actor's lifecycle:
//! 1. An Actor spawns and supervises a `std::thread::JoinHandle` polling loop
//!    controlled by an `AtomicBool` stop flag, receiving frames via `Recipient<RawSample>`.
//! 2. The Actor offloads async post-processing via `ctx.pipe_to_self(fut, map)`
//!    (receiving `Result<T, TaskFailed>` back into its own mailbox without
//!    holding `&mut self` across `.await`) and `ctx.spawn_detached`.
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_05_dedicated_thread_worker
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use raf::prelude::*;
use tokio::sync::Notify;

#[derive(Clone, Debug)]
struct RawSample {
    seq: u64,
    millivolts: i64,
}

#[derive(Clone, Debug)]
struct CalibratedSample {
    seq: u64,
    microvolts: i64,
}

#[derive(Clone, Debug)]
struct GetTelemetry;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.dedicated_thread")]
enum DeviceControllerProto {
    Sample(RawSample),
    Calibrated(Result<CalibratedSample, TaskFailed>),
    StopDevice,
    #[request(reply = Vec<i64>)]
    Snapshot(GetTelemetry),
}

struct DeviceControllerConfig {
    target_samples: usize,
    calibration_factor: i64,
    all_calibrated: Arc<Notify>,
}

struct DeviceControllerActor {
    target_samples: usize,
    calibration_factor: i64,
    all_calibrated: Arc<Notify>,
    stop_flag: Arc<AtomicBool>,
    worker_thread: Option<JoinHandle<usize>>,
    calibrated_values: Vec<i64>,
}

impl DeviceControllerActor {
    #[inline]
    fn new(cfg: DeviceControllerConfig) -> Self {
        Self {
            target_samples: cfg.target_samples,
            calibration_factor: cfg.calibration_factor,
            all_calibrated: cfg.all_calibrated,
            stop_flag: Arc::new(AtomicBool::new(false)),
            worker_thread: None,
            calibrated_values: Vec::with_capacity(cfg.target_samples),
        }
    }

    fn stop_and_join_worker(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        if let Some(handle) = self.worker_thread.take() {
            let emitted = handle.join().expect("dedicated OS worker thread panicked");
            println!("[controller] joined dedicated OS worker thread (emitted={emitted})");
        }
    }
}

impl Actor for DeviceControllerActor {
    type Protocol = DeviceControllerProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let sink: Recipient<RawSample> = ctx.self_ref().recipient();
        let stop = Arc::clone(&self.stop_flag);
        let limit = self.target_samples;

        // Spawn a dedicated OS thread simulating a blocking device / SDK read loop.
        let handle = thread::Builder::new()
            .name("device-poller".to_owned())
            .spawn(move || {
                let mut emitted = 0usize;
                while !stop.load(Ordering::Acquire) && emitted < limit {
                    emitted += 1;
                    let sample = RawSample {
                        seq: emitted as u64,
                        millivolts: (emitted as i64) * 12,
                    };
                    if anon_mail(sample).send(&sink).is_err() {
                        break;
                    }
                }
                emitted
            })
            .expect("spawn device-poller OS thread");
        self.worker_thread = Some(handle);

        // Tracked fire-and-forget background heartbeat task (`DetachedRegistry`).
        let _bg = ctx.spawn_detached(async {
            tokio::task::yield_now().await;
        });
        Ok(())
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
        self.stop_and_join_worker();
    }
}

impl DeviceControllerProtoHandler for DeviceControllerActor {
    fn handle_sample(&mut self, ctx: &mut Context<Self>, raw: RawSample) {
        let factor = self.calibration_factor;
        // Offload async calibration and pipe the result back into `Self`!
        let _h = ctx.pipe_to_self(
            async move {
                tokio::task::yield_now().await;
                CalibratedSample {
                    seq: raw.seq,
                    microvolts: raw.millivolts * factor,
                }
            },
            DeviceControllerProto::Calibrated,
        );
    }

    fn handle_calibrated(
        &mut self,
        _ctx: &mut Context<Self>,
        res: Result<CalibratedSample, TaskFailed>,
    ) {
        let sample = res.expect("calibration task succeeded");
        self.calibrated_values.push(sample.microvolts);
        if self.calibrated_values.len() == self.target_samples {
            println!(
                "[controller] calibrated all {} samples (last seq=#{})",
                self.calibrated_values.len(),
                sample.seq
            );
            self.all_calibrated.notify_one();
        }
    }

    fn handle_stop_device(&mut self, _ctx: &mut Context<Self>) {
        self.stop_and_join_worker();
    }

    fn handle_snapshot(&mut self, _ctx: &mut Context<Self>, _req: GetTelemetry) -> Vec<i64> {
        self.calibrated_values.clone()
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let all_calibrated = Arc::new(Notify::new());

    let controller = sys
        .spawn_ready(DeviceControllerActor::new(DeviceControllerConfig {
            target_samples: 8,
            calibration_factor: 1_000,
            all_calibrated: Arc::clone(&all_calibrated),
        }))
        .await
        .expect("spawn DeviceControllerActor");

    tokio::time::timeout(Duration::from_secs(5), all_calibrated.notified())
        .await
        .expect("all samples calibrated");

    let client = sys.async_client();
    client
        .mail(DeviceControllerProto::StopDevice)
        .send(&controller)
        .unwrap();

    let mut values = client
        .mail(GetTelemetry)
        .request(&controller, Duration::from_secs(2))
        .await
        .unwrap();
    values.sort_unstable();
    assert_eq!(
        values,
        vec![
            12_000, 24_000, 36_000, 48_000, 60_000, 72_000, 84_000, 96_000
        ]
    );

    sys.shutdown().await.expect("graceful shutdown");
}
