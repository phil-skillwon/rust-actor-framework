#![forbid(unsafe_code)]

//! Demand-driven bounded stream consumption via [`Context::consume_stream`]
//! (`examples/concurrency/04_consume_stream.rs`, inspired by CAF 1.2 `consume_on`).
//!
//! Demonstrates:
//! - Feeding a fast `futures_core::Stream` (1,000 items) into a tight bounded-mailbox
//!   actor (`mailbox_capacity = 2`) with `batch_credits = 16`: wait-free `SpscRing`
//!   backpressure caps in-flight items at `O(batch_credits)` and coalesces
//!   mailbox wakeups so ordinary control requests are never starved or rejected!
//! - Cancelling an infinite stream mid-batch cleanly via [`StreamSubscription::cancel`].
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_04_consume_stream
//! ```

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use futures_core::Stream;
use raf::prelude::*;
use tokio::sync::Notify;

/// Simple zero-dependency finite/infinite counter `Stream`.
struct RangeStream {
    current: u64,
    end_inclusive: Option<u64>,
}

impl Stream for RangeStream {
    type Item = u64;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if let Some(end) = self.end_inclusive
            && self.current > end
        {
            return Poll::Ready(None);
        }
        let val = self.current;
        self.current += 1;
        Poll::Ready(Some(val))
    }
}

#[derive(Clone, Debug)]
struct FiniteItem(u64);

#[derive(Clone, Debug)]
struct LiveTick(u64);

#[derive(Clone, Debug)]
struct QueryTotals;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.consume_stream")]
enum StreamConsumerProto {
    Finite(FiniteItem),
    FiniteCompleted,
    StartInfinite,
    Live(LiveTick),
    #[request(reply = (u64, usize, usize))]
    Totals(QueryTotals),
}

struct StreamProcessorConfig {
    batch_credits: usize,
    cancel_live_after: usize,
    finite_done: Arc<Notify>,
    live_cancelled: Arc<Notify>,
}

struct StreamProcessorActor {
    batch_credits: usize,
    cancel_live_after: usize,
    finite_done: Arc<Notify>,
    live_cancelled: Arc<Notify>,
    finite_sum: u64,
    finite_count: usize,
    live_count: usize,
    live_sub: Option<StreamSubscription>,
}

impl StreamProcessorActor {
    #[inline]
    fn new(cfg: StreamProcessorConfig) -> Self {
        Self {
            batch_credits: cfg.batch_credits,
            cancel_live_after: cfg.cancel_live_after,
            finite_done: cfg.finite_done,
            live_cancelled: cfg.live_cancelled,
            finite_sum: 0,
            finite_count: 0,
            live_count: 0,
            live_sub: None,
        }
    }
}

impl Actor for StreamProcessorActor {
    type Protocol = StreamConsumerProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let stream = RangeStream {
            current: 1,
            end_inclusive: Some(1_000),
        };
        let _sub = ctx.consume_stream(
            stream,
            self.batch_credits,
            |n| StreamConsumerProto::Finite(FiniteItem(n)),
            || Some(StreamConsumerProto::FiniteCompleted),
        );
        Ok(())
    }
}

impl StreamConsumerProtoHandler for StreamProcessorActor {
    fn handle_finite(&mut self, _ctx: &mut Context<Self>, item: FiniteItem) {
        self.finite_count += 1;
        self.finite_sum += item.0;
    }

    fn handle_finite_completed(&mut self, _ctx: &mut Context<Self>) {
        println!(
            "[consumer] finite stream completed: count={}, sum={}",
            self.finite_count, self.finite_sum
        );
        self.finite_done.notify_one();
    }

    fn handle_start_infinite(&mut self, ctx: &mut Context<Self>) {
        let infinite = RangeStream {
            current: 1,
            end_inclusive: None,
        };
        let sub = ctx.consume_stream(
            infinite,
            self.batch_credits,
            |n| StreamConsumerProto::Live(LiveTick(n)),
            || None,
        );
        self.live_sub = Some(sub);
    }

    fn handle_live(&mut self, _ctx: &mut Context<Self>, tick: LiveTick) {
        debug_assert!(tick.0 >= 1);
        self.live_count += 1;
        if self.live_count >= self.cancel_live_after
            && let Some(sub) = self.live_sub.take()
        {
            sub.cancel();
            assert!(sub.is_cancelled());
            self.live_cancelled.notify_one();
        }
    }

    fn handle_totals(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: QueryTotals,
    ) -> (u64, usize, usize) {
        (self.finite_sum, self.finite_count, self.live_count)
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let finite_done = Arc::new(Notify::new());
    let live_cancelled = Arc::new(Notify::new());

    // Even with a tiny mailbox capacity of 2, `consume_stream` never drops or deadlocks!
    let processor = sys
        .spawner()
        .mailbox_capacity(2)
        .spawn_ready(StreamProcessorActor::new(StreamProcessorConfig {
            batch_credits: 16,
            cancel_live_after: 25,
            finite_done: Arc::clone(&finite_done),
            live_cancelled: Arc::clone(&live_cancelled),
        }))
        .await
        .expect("spawn StreamProcessorActor");

    tokio::time::timeout(Duration::from_secs(5), finite_done.notified())
        .await
        .expect("finite stream finished");

    let client = sys.async_client();
    client
        .mail(StreamConsumerProto::StartInfinite)
        .send(&processor)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), live_cancelled.notified())
        .await
        .expect("infinite stream cancelled mid-batch");

    let (sum, finite_cnt, live_cnt) = client
        .mail(QueryTotals)
        .request(&processor, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(finite_cnt, 1_000);
    assert_eq!(sum, 500_500);
    // Mid-batch cancellation immediately discards any remaining buffered batch items!
    assert_eq!(live_cnt, 25);
    println!("[main] verified exact mid-batch cancellation at live_cnt={live_cnt}");

    sys.shutdown().await.expect("graceful shutdown");
}
