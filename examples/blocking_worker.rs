//! Dedicated OS-thread `BlockingActor` (explicit 2 MiB default stack),
//! `ScopedActor`, and three-argument `sync_request` from synchronous threads.
//!
//! Run with:
//!   cargo run --example blocking_worker

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct ComputeHash(u64);

#[derive(Clone, Debug)]
struct GetStats;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.example.blocking_worker")]
enum WorkerProto {
    #[request(reply = u64)]
    Compute(ComputeHash),
    #[request(reply = usize)]
    Stats(GetStats),
}

struct HashWorker {
    jobs_completed: usize,
}

impl BlockingActor for HashWorker {
    type Protocol = WorkerProto;

    fn on_start(&mut self, _ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
        println!(
            "[HashWorker] started on dedicated OS thread {:?}",
            std::thread::current().id()
        );
        Ok(())
    }

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive_timeout(Duration::from_secs(5)) {
                Ok(BlockingEvent::Message(WorkerProtoBlockingMessage::Compute(req, promise))) => {
                    // Simulate CPU/blocking work without stalling Tokio workers
                    let hashed = req.0.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (req.0 >> 32);
                    self.jobs_completed += 1;
                    promise.deliver(hashed);
                }
                Ok(BlockingEvent::Message(WorkerProtoBlockingMessage::Stats(_, promise))) => {
                    promise.deliver(self.jobs_completed);
                }
                Ok(BlockingEvent::Stop(reason)) => {
                    println!("[HashWorker] stopping ({reason:?})");
                    break;
                }
                Ok(_) => {}
                Err(ReceiveTimeout) => {
                    println!("[HashWorker] idle timeout, continuing...");
                }
            }
        }
    }

    fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
        println!(
            "[HashWorker] exited ({reason:?}), jobs completed = {}",
            self.jobs_completed
        );
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let worker = sys.block_on(async {
        sys.spawn_blocking_ready(HashWorker { jobs_completed: 0 }, BlockingOptions::default())
            .await
            .expect("spawn blocking worker")
    });

    // 1. Concurrent synchronous fan-out via `ScopedActor` (zero extra OS threads!)
    {
        let scoped = sys.scoped();
        let h1 = scoped
            .mail(ComputeHash(101))
            .request(&worker, Duration::from_secs(5));
        let h2 = scoped
            .mail(ComputeHash(202))
            .request(&worker, Duration::from_secs(5));
        println!(
            "ScopedActor fan-out results: r1={}, r2={}",
            h1.receive().unwrap(),
            h2.receive().unwrap()
        );
    }

    // 2. One-liner low-frequency synchronous convenience call (`sync_request`)
    let count = sync_request(&worker, GetStats, Duration::from_secs(5)).expect("sync_request ok");
    println!("Total jobs reported by worker via sync_request: {count}");

    sys.shutdown_blocking().expect("graceful shutdown");
}
