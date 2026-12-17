#![forbid(unsafe_code)]

//! Multi-stage Actor computation pipeline (`Ingest -> Transform -> Aggregate`)
//! with deterministic in-band draining shutdown (`examples/concurrency/06_actor_pipeline.rs`).
//!
//! Demonstrates:
//! - Connecting distinct actor stages via narrowed `Recipient<M>` and
//!   `RequestRecipient<Req, Reply>` handles so upstream stages depend only on
//!   downstream input message types.
//! - Propagating an in-band `FinalizeBarrier` across every FIFO mailbox stage
//!   via chained `ResponsePromise::delegate(...)` so zero in-flight items are
//!   lost before `ActorSystem::shutdown().await`!
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_06_actor_pipeline
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct PipelineSummary {
    accepted_items: usize,
    rejected_items: usize,
    transformed_sum: i64,
}

#[derive(Clone, Copy, Debug)]
struct FinalizeBarrier {
    rejected_at_ingest: usize,
}

// ── Stage 3: Aggregator ──────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug)]
struct EnrichedRecord {
    score: i64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.pipeline.aggregate")]
enum AggregateProto {
    Record(EnrichedRecord),
    #[request(reply = PipelineSummary)]
    Finalize(FinalizeBarrier),
}

struct AggregateConfig {
    initial_offset: i64,
}

struct AggregateActor {
    accepted: usize,
    sum: i64,
}

impl AggregateActor {
    #[inline]
    const fn new(cfg: AggregateConfig) -> Self {
        Self {
            accepted: 0,
            sum: cfg.initial_offset,
        }
    }
}

impl Actor for AggregateActor {
    type Protocol = AggregateProto;
}

impl AggregateProtoHandler for AggregateActor {
    fn handle_record(&mut self, _ctx: &mut Context<Self>, rec: EnrichedRecord) {
        self.accepted += 1;
        self.sum += rec.score;
    }

    fn handle_finalize(
        &mut self,
        ctx: &mut Context<Self>,
        barrier: FinalizeBarrier,
    ) -> PipelineSummary {
        ctx.quit(ExitReason::Normal);
        PipelineSummary {
            accepted_items: self.accepted,
            rejected_items: barrier.rejected_at_ingest,
            transformed_sum: self.sum,
        }
    }
}

// ── Stage 2: Transformer ─────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug)]
struct ValidatedInput(i64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.pipeline.transform")]
enum TransformProto {
    Item(ValidatedInput),
    #[request(reply = PipelineSummary, deferred)]
    Flush(FinalizeBarrier),
}

struct TransformConfig {
    multiplier: i64,
    bias: i64,
    next_record: Recipient<EnrichedRecord>,
    next_flush: RequestRecipient<FinalizeBarrier, PipelineSummary>,
}

struct TransformActor {
    multiplier: i64,
    bias: i64,
    next_record: Recipient<EnrichedRecord>,
    next_flush: RequestRecipient<FinalizeBarrier, PipelineSummary>,
}

impl TransformActor {
    #[inline]
    fn new(cfg: TransformConfig) -> Self {
        Self {
            multiplier: cfg.multiplier,
            bias: cfg.bias,
            next_record: cfg.next_record,
            next_flush: cfg.next_flush,
        }
    }
}

impl Actor for TransformActor {
    type Protocol = TransformProto;
}

impl TransformProtoHandler for TransformActor {
    fn handle_item(&mut self, ctx: &mut Context<Self>, item: ValidatedInput) {
        let score = item.0 * self.multiplier + self.bias;
        ctx.mail(EnrichedRecord { score })
            .send(&self.next_record)
            .expect("forward to Stage 3");
    }

    fn handle_flush(
        &mut self,
        ctx: &mut Context<Self>,
        barrier: FinalizeBarrier,
        promise: ResponsePromise<PipelineSummary>,
    ) {
        promise
            .delegate(&self.next_flush, barrier)
            .expect("delegate flush barrier to Stage 3");
        ctx.quit(ExitReason::Normal);
    }
}

// ── Stage 1: Ingest Filter ───────────────────────────────────────────────────

#[derive(Clone, Copy, Debug)]
struct RawInput(i64);

#[derive(Clone, Copy, Debug)]
struct DrainPipeline;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.pipeline.ingest")]
enum IngestProto {
    Push(RawInput),
    #[request(reply = PipelineSummary, deferred)]
    Drain(DrainPipeline),
}

struct IngestConfig {
    min_valid_value: i64,
    next_item: Recipient<ValidatedInput>,
    next_flush: RequestRecipient<FinalizeBarrier, PipelineSummary>,
}

struct IngestActor {
    min_valid_value: i64,
    rejected: usize,
    next_item: Recipient<ValidatedInput>,
    next_flush: RequestRecipient<FinalizeBarrier, PipelineSummary>,
}

impl IngestActor {
    #[inline]
    fn new(cfg: IngestConfig) -> Self {
        Self {
            min_valid_value: cfg.min_valid_value,
            rejected: 0,
            next_item: cfg.next_item,
            next_flush: cfg.next_flush,
        }
    }
}

impl Actor for IngestActor {
    type Protocol = IngestProto;
}

impl IngestProtoHandler for IngestActor {
    fn handle_push(&mut self, ctx: &mut Context<Self>, raw: RawInput) {
        if raw.0 < self.min_valid_value {
            self.rejected += 1;
            return;
        }
        ctx.mail(ValidatedInput(raw.0))
            .send(&self.next_item)
            .expect("forward to Stage 2");
    }

    fn handle_drain(
        &mut self,
        ctx: &mut Context<Self>,
        _req: DrainPipeline,
        promise: ResponsePromise<PipelineSummary>,
    ) {
        promise
            .delegate(
                &self.next_flush,
                FinalizeBarrier {
                    rejected_at_ingest: self.rejected,
                },
            )
            .expect("delegate flush barrier to Stage 2");
        ctx.quit(ExitReason::Normal);
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let stage3 = sys
        .spawn_ready(AggregateActor::new(AggregateConfig { initial_offset: 0 }))
        .await
        .unwrap();
    let stage2 = sys
        .spawn_ready(TransformActor::new(TransformConfig {
            multiplier: 3,
            bias: 1,
            next_record: stage3.recipient(),
            next_flush: stage3.request_recipient(),
        }))
        .await
        .unwrap();
    let stage1 = sys
        .spawn_ready(IngestActor::new(IngestConfig {
            min_valid_value: 0,
            next_item: stage2.recipient(),
            next_flush: stage2.request_recipient(),
        }))
        .await
        .unwrap();

    let client = sys.async_client();
    for v in [-5_i64, 1, 2, -1, 3, 4] {
        client.mail(RawInput(v)).send(&stage1).unwrap();
    }

    // Send in-band drain barrier: delegates Stage 1 -> Stage 2 -> Stage 3 in FIFO order!
    let summary = client
        .mail(DrainPipeline)
        .request(&stage1, Duration::from_secs(5))
        .await
        .expect("pipeline drained cleanly");

    // Accepted: 1, 2, 3, 4 -> (3+1) + (6+1) + (9+1) + (12+1) = 4 + 7 + 10 + 13 = 34
    println!("[main] pipeline summary: {summary:?}");
    assert_eq!(
        summary,
        PipelineSummary {
            accepted_items: 4,
            rejected_items: 2,
            transformed_sum: 34,
        }
    );

    sys.shutdown().await.expect("graceful shutdown");
}
