#![forbid(unsafe_code)]

//! Dedicated OS-thread [`BlockingActor`], zero-thread external [`ScopedActor`],
//! and three-argument [`sync_request`] (`examples/basics/09_blocking_and_scoped.rs`).
//!
//! Demonstrates:
//! - Spawning a `BlockingActor` on a dedicated 2 MiB stack OS thread via
//!   `spawn_blocking_ready` + `BlockingOptions`, suitable for CPU-bound work,
//!   legacy synchronous SDKs, or blocking file/DB drivers without stalling Tokio.
//! - Reusing `ScopedActor` (`sys.scoped()`) on a synchronous OS thread for
//!   concurrent request fan-out (`BlockingRequestHandle::receive`) and `wait_down`.
//! - One-liner convenience calls with `sync_request(&worker, msg, timeout)`.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_09_blocking_and_scoped
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct HashChunk {
    seed: u64,
    payload: &'static [u8],
}

#[derive(Clone, Debug)]
struct StopWorker;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.blocking_and_scoped")]
enum DigestWorkerProto {
    #[request(reply = u64)]
    Digest(HashChunk),
    Stop(StopWorker),
}

struct DigestWorkerConfig {
    xor_salt: u64,
}

struct DigestWorker {
    xor_salt: u64,
    processed: usize,
}

impl DigestWorker {
    #[inline]
    const fn new(cfg: DigestWorkerConfig) -> Self {
        Self {
            xor_salt: cfg.xor_salt,
            processed: 0,
        }
    }
}

impl BlockingActor for DigestWorker {
    type Protocol = DigestWorkerProto;

    fn on_start(&mut self, _ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
        println!(
            "[blocking-worker] started on OS thread {:?}",
            std::thread::current().name().unwrap_or("unnamed")
        );
        Ok(())
    }

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive_timeout(Duration::from_secs(2)) {
                Ok(BlockingEvent::Message(DigestWorkerProtoBlockingMessage::Digest(
                    req,
                    promise,
                ))) => {
                    // FNV-1a style CPU loop on dedicated OS thread.
                    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ req.seed ^ self.xor_salt;
                    for &byte in req.payload {
                        h ^= u64::from(byte);
                        h = h.wrapping_mul(0x0100_0000_01b3);
                    }
                    self.processed += 1;
                    promise.deliver(h);
                }
                Ok(BlockingEvent::Message(DigestWorkerProtoBlockingMessage::Stop(_))) => {
                    ctx.quit(ExitReason::Normal);
                    break;
                }
                Ok(BlockingEvent::Stop(reason)) => {
                    println!("[blocking-worker] received Stop({reason:?})");
                    break;
                }
                Ok(_) => {}
                Err(ReceiveTimeout) => {}
            }
        }
    }

    fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, reason: ExitReason) {
        println!(
            "[blocking-worker] exited ({reason:?}), total chunks={}",
            self.processed
        );
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let opts = BlockingOptions::default()
        .with_thread_name("raf-digest-worker")
        .with_mailbox_capacity(64);
    let worker = sys.block_on(async {
        sys.spawn_blocking_ready(
            DigestWorker::new(DigestWorkerConfig {
                xor_salt: 0xA5A5_5A5A,
            }),
            opts,
        )
        .await
        .expect("spawn DigestWorker")
    });

    // 1. Synchronous concurrent request handles via zero-thread `ScopedActor`.
    {
        let scoped = sys.scoped();
        let h1 = scoped
            .mail(HashChunk {
                seed: 1,
                payload: b"alpha-block",
            })
            .request(&worker, Duration::from_secs(5));
        let h2 = scoped
            .mail(HashChunk {
                seed: 2,
                payload: b"beta-block",
            })
            .request(&worker, Duration::from_secs(5));

        let d1 = h1.receive().expect("digest 1");
        let d2 = h2.receive().expect("digest 2");
        assert_ne!(d1, d2);
        println!("[scoped] concurrent digests: d1=0x{d1:016x}, d2=0x{d2:016x}");
    }

    // 2. Three-argument `sync_request(&who, msg, timeout)` convenience call.
    let single = sync_request(
        &worker,
        HashChunk {
            seed: 1,
            payload: b"alpha-block",
        },
        Duration::from_secs(5),
    )
    .expect("sync_request ok");
    println!("[sync_request] deterministic digest = 0x{single:016x}");

    // 3. Graceful worker stop observed via `ScopedActor::monitor` + `wait_down_timeout`.
    {
        let scoped = sys.scoped();
        let mon = scoped.monitor(&worker);
        scoped.mail(StopWorker).send(&worker).unwrap();
        let down = scoped
            .wait_down_timeout(mon, Duration::from_secs(2))
            .expect("worker stopped");
        assert_eq!(down.reason, ExitReason::Normal);
    }

    sys.block_on(async {
        sys.shutdown().await.expect("graceful shutdown");
    });
}
