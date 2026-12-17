//! Demand-driven `raf-flow` multi-operator stream pipeline example (`S63`).
//!
//! Demonstrates:
//! - `XxxConfig + XxxActor::new(cfg)` actor construction.
//! - Merging a pre-loaded `raf::lockfree::SpscRing` (`Flow::from_spsc`) with a
//!   live async `Flow::spsc_channel`.
//! - Chaining `.filter()`, `.map()`, `.throttle()`, `.buffer_bounded()`, `.batch()`,
//!   and `.consume_on()` into an event-based aggregator actor.
//!
//! Run with:
//! ```bash
//! cargo run -p raf-flow --example flow_pipeline
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use raf::lockfree::SpscRing;
use raf::prelude::*;
use raf_flow::Flow;

#[derive(Debug)]
struct MetricBatch(Vec<u64>);

#[derive(Debug)]
struct QuerySummary;

#[derive(Protocol, Debug)]
#[protocol(name = "example.flow.aggregator")]
enum AggregatorProto {
    Ingest(MetricBatch),
    Completed,
    #[request(reply = (usize, u64))]
    Summary(QuerySummary),
}

struct AggregatorConfig {
    done_flag: Arc<AtomicBool>,
}

struct AggregatorActor {
    batches_seen: usize,
    total_sum: u64,
    done_flag: Arc<AtomicBool>,
}

impl AggregatorActor {
    #[inline]
    fn new(cfg: AggregatorConfig) -> Self {
        Self {
            batches_seen: 0,
            total_sum: 0,
            done_flag: cfg.done_flag,
        }
    }
}

impl Actor for AggregatorActor {
    type Protocol = AggregatorProto;
}

impl AggregatorProtoHandler for AggregatorActor {
    fn handle_ingest(&mut self, _ctx: &mut Context<Self>, msg: MetricBatch) {
        self.batches_seen += 1;
        let batch_sum: u64 = msg.0.iter().sum();
        self.total_sum += batch_sum;
        println!(
            "[aggregator] batch #{} ({} items) -> batch_sum={batch_sum}",
            self.batches_seen,
            msg.0.len()
        );
    }

    fn handle_completed(&mut self, _ctx: &mut Context<Self>) {
        self.done_flag.store(true, Ordering::Release);
    }

    fn handle_summary(&mut self, _ctx: &mut Context<Self>, _msg: QuerySummary) -> (usize, u64) {
        (self.batches_seen, self.total_sum)
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let done_flag = Arc::new(AtomicBool::new(false));
        let done_for_actor = Arc::clone(&done_flag);

        // Source A: wait-free pre-buffered `SpscRing`
        let (mut ring_tx, ring_rx) = SpscRing::channel(16);
        ring_tx.push_bulk(1u64..=8);
        drop(ring_tx);
        let historical_flow = Flow::from_spsc(ring_rx);

        // Source B: live async-backpressured `Flow::spsc_channel`
        let (mut live_tx, live_flow) = Flow::spsc_channel(8);
        sys.spawn_detached(async move {
            for sample in 9u64..=16 {
                if live_tx.push_async(sample).await.is_err() {
                    break;
                }
            }
            live_tx.close();
        });

        let flow = historical_flow
            .merge(live_flow)
            .filter(|v| v.is_multiple_of(2))
            .map(|v| v * 100)
            .throttle(8, Duration::from_millis(5))
            .buffer_bounded(8)
            .batch(4, Duration::from_millis(10));

        let aggregator = sys
            .spawn_ready_with(move |ctx| async move {
                let _sub = flow.consume_on(
                    &ctx,
                    8,
                    |batch| AggregatorProto::Ingest(MetricBatch(batch)),
                    || Some(AggregatorProto::Completed),
                );
                Ok(AggregatorActor::new(AggregatorConfig {
                    done_flag: done_for_actor,
                }))
            })
            .await
            .expect("spawn AggregatorActor");

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !done_flag.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let client = sys.async_client();
        let (batches, sum) = client
            .mail(QuerySummary)
            .request(&aggregator, Duration::from_secs(1))
            .await
            .expect("query summary");
        println!("[summary] batches={batches}, total_sum={sum}");
        assert_eq!(sum, (2 + 4 + 6 + 8 + 10 + 12 + 14 + 16) * 100);
        drop(aggregator);
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}
