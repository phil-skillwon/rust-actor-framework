#![forbid(unsafe_code)]

//! Pre-allocated bounded ring mailbox (`MailboxPolicy::BoundedRing`) and
//! cooperative asynchronous backpressure (`.send_async()` / `.send_timeout()`)
//! (`examples/concurrency/02_backpressure_send_async.rs`).
//!
//! Demonstrates:
//! - Configuring a strict-FIFO zero-allocation `BoundedRing(4)` mailbox.
//! - Immediate non-blocking `.send()` returning `SendError::MailboxFull` when
//!   saturated, `.send_timeout()` enforcing a bounded deadline while the
//!   consumer is paused, and `.send_async()` suspending producers losslessly
//!   until the consumer drains space.
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_02_backpressure_send_async
//! ```

use std::sync::Arc;
use std::time::Duration;

use raf::prelude::*;
use tokio::sync::Notify;

#[derive(Clone, Debug)]
struct WorkUnit(u64);

#[derive(Clone, Debug)]
struct DrainSummary;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.backpressure", mailbox = "bounded_ring(4)")]
enum BoundedSinkProto {
    #[variant(async)]
    Ingest(WorkUnit),
    #[request(reply = (usize, u64))]
    Summary(DrainSummary),
}

struct BoundedSinkConfig {
    entered: Arc<Notify>,
    gate: Arc<Notify>,
}

struct BoundedSinkActor {
    entered: Arc<Notify>,
    gate: Arc<Notify>,
    gated_first: bool,
    count: usize,
    sum: u64,
}

impl BoundedSinkActor {
    #[inline]
    fn new(cfg: BoundedSinkConfig) -> Self {
        Self {
            entered: cfg.entered,
            gate: cfg.gate,
            gated_first: true,
            count: 0,
            sum: 0,
        }
    }
}

impl Actor for BoundedSinkActor {
    type Protocol = BoundedSinkProto;
}

impl BoundedSinkProtoHandler for BoundedSinkActor {
    async fn handle_ingest(&mut self, _ctx: &mut Context<Self>, item: WorkUnit) {
        if self.gated_first {
            self.gated_first = false;
            // Signal `main` that item #1 is popped and parked, then wait until
            // `main` finishes testing `MailboxFull` & `send_timeout`.
            self.entered.notify_one();
            self.gate.notified().await;
        }
        self.count += 1;
        self.sum += item.0;
    }

    fn handle_summary(&mut self, _ctx: &mut Context<Self>, _req: DrainSummary) -> (usize, u64) {
        (self.count, self.sum)
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());

    let sink = sys
        .spawner()
        .mailbox_policy(MailboxPolicy::BoundedRing(4))
        .spawn_ready(BoundedSinkActor::new(BoundedSinkConfig {
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
        }))
        .await
        .expect("spawn BoundedSinkActor");

    let client = sys.async_client();

    // Item 1 is popped by the actor and pauses on `gate`; items 2..=5 fill the 4 ring slots.
    client.mail(WorkUnit(1)).send(&sink).unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("actor entered first ingest handler");
    for n in 2..=5 {
        client.mail(WorkUnit(n)).send(&sink).unwrap();
    }

    // 1. Non-blocking `.send()` immediately reports `SendError::MailboxFull`.
    let immediate = client.mail(WorkUnit(999)).send(&sink);
    assert_eq!(immediate, Err(SendError::MailboxFull));
    println!("[main] non-blocking send while ring full -> {immediate:?}");

    // 2. `.send_timeout()` waits up to deadline and returns `SendError::MailboxFull`.
    let timed = client
        .mail(WorkUnit(999))
        .send_timeout(&sink, Duration::from_millis(8))
        .await;
    assert_eq!(timed, Err(SendError::MailboxFull));
    println!("[main] bounded send_timeout(8ms) while paused -> {timed:?}");

    // 3. `.send_async()` suspends producers cooperatively with zero message loss!
    let sink_producer = sink.clone();
    let client_producer = sys.async_client();
    let burst_task = tokio::spawn(async move {
        for n in 6..=20 {
            client_producer
                .mail(WorkUnit(n))
                .send_async(&sink_producer)
                .await
                .expect("backpressured send_async succeeded");
        }
    });

    // Release the consumer gate so all 20 items drain in strict FIFO order.
    gate.notify_one();
    burst_task.await.expect("producer burst completed");

    let (count, sum) = client
        .mail(DrainSummary)
        .request(&sink, Duration::from_secs(5))
        .await
        .expect("summary reply");
    assert_eq!(count, 20);
    assert_eq!(sum, (1..=20).sum::<u64>());
    println!("[main] drained all {count} items losslessly (sum={sum})");

    sys.shutdown().await.expect("graceful shutdown");
}
