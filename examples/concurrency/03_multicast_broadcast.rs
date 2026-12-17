#![forbid(unsafe_code)]

//! Zero-`Clone` `#[broadcast]` multicast (`Multicaster<P>` & `BroadcastActor<P>`)
//! and zero-allocation narrowed `Recipient<M>` heterogeneous fan-out
//! (`examples/concurrency/03_multicast_broadcast.rs`).
//!
//! Demonstrates:
//! - Marking a protocol variant `#[broadcast]` so its payload (`OrderBookSnapshot`)
//!   does **not** implement `Clone`: subscribers borrow `&OrderBookSnapshot`
//!   straight from a single shared `Arc<FeedProto>`.
//! - Direct synchronous fan-out with `Multicaster<P>` vs actor-hosted pub/sub
//!   with `BroadcastActor<P>` (`GroupRef<P>`), inspecting `ctx.broadcaster()`.
//! - Cross-protocol notification fan-out using `Vec<Recipient<RiskAlert>>`.
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_03_multicast_broadcast
//! ```

use std::sync::Arc;
use std::time::Duration;

use raf::prelude::*;

/// Deliberately NOT `Clone`! Shared across all subscribers via single `Arc`.
#[derive(Debug)]
struct OrderBookSnapshot {
    symbol: &'static str,
    best_bid: i64,
    best_ask: i64,
}

#[derive(Clone, Debug)]
struct RiskAlert {
    reason: &'static str,
}

#[derive(Clone, Debug)]
struct GetStats;

#[derive(Protocol, Debug)]
#[protocol(name = "example.concurrency.multicast.feed")]
enum FeedProto {
    #[broadcast]
    Book(OrderBookSnapshot),
    Alert(RiskAlert),
    #[request(reply = (usize, usize))]
    Stats(GetStats),
}

struct StrategyConfig {
    name: &'static str,
}

struct StrategySubscriber {
    name: &'static str,
    books_seen: usize,
    alerts_seen: usize,
}

impl StrategySubscriber {
    #[inline]
    const fn new(cfg: StrategyConfig) -> Self {
        Self {
            name: cfg.name,
            books_seen: 0,
            alerts_seen: 0,
        }
    }
}

impl Actor for StrategySubscriber {
    type Protocol = FeedProto;
}

impl FeedProtoHandler for StrategySubscriber {
    fn handle_book(&mut self, ctx: &mut Context<Self>, book: &OrderBookSnapshot) {
        self.books_seen += 1;
        println!(
            "[{}] book #{} {} {}/{} (broadcaster={:?})",
            self.name,
            self.books_seen,
            book.symbol,
            book.best_bid,
            book.best_ask,
            ctx.broadcaster()
        );
    }

    fn handle_alert(&mut self, _ctx: &mut Context<Self>, alert: RiskAlert) {
        self.alerts_seen += 1;
        println!("[{}] risk alert: {}", self.name, alert.reason);
    }

    fn handle_stats(&mut self, _ctx: &mut Context<Self>, _req: GetStats) -> (usize, usize) {
        (self.books_seen, self.alerts_seen)
    }
}

/// A completely separate protocol that ALSO accepts `RiskAlert` via `Recipient<RiskAlert>`!
#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.multicast.pager")]
enum PagerProto {
    Notify(RiskAlert),
    #[request(reply = usize)]
    Count(GetStats),
}

struct PagerActor {
    alerts: usize,
}

impl PagerActor {
    #[inline]
    const fn new() -> Self {
        Self { alerts: 0 }
    }
}

impl Actor for PagerActor {
    type Protocol = PagerProto;
}

impl PagerProtoHandler for PagerActor {
    fn handle_notify(&mut self, _ctx: &mut Context<Self>, _alert: RiskAlert) {
        self.alerts += 1;
    }

    fn handle_count(&mut self, _ctx: &mut Context<Self>, _req: GetStats) -> usize {
        self.alerts
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let client = sys.async_client();

    let strat_a = sys
        .spawn_ready(StrategySubscriber::new(StrategyConfig { name: "strat-A" }))
        .await
        .unwrap();
    let strat_b = sys
        .spawn_ready(StrategySubscriber::new(StrategyConfig { name: "strat-B" }))
        .await
        .unwrap();
    let pager = sys.spawn_ready(PagerActor::new()).await.unwrap();

    // 1. Direct `Multicaster<FeedProto>`: zero-Clone fan-out with synchronous report.
    let mut mc = Multicaster::<FeedProto>::new();
    mc.subscribe(strat_a.clone());
    mc.subscribe(strat_b.clone());
    let report = mc.push(Arc::new(FeedProto::Book(OrderBookSnapshot {
        symbol: "RAF/USD",
        best_bid: 10_000,
        best_ask: 10_002,
    })));
    assert_eq!(report.accepted, 2);
    drop(mc);

    // 2. Actor-hosted `BroadcastActor<FeedProto>` (`GroupRef<FeedProto>`).
    let group: GroupRef<FeedProto> = sys
        .spawn_ready(BroadcastActor::<FeedProto>::new())
        .await
        .unwrap();
    client
        .mail(BroadcastMessage::Subscribe(strat_a.clone()))
        .send(&group)
        .unwrap();
    client
        .mail(BroadcastMessage::Subscribe(strat_b.clone()))
        .send(&group)
        .unwrap();
    client
        .mail(BroadcastMessage::Publish(Arc::new(FeedProto::Book(
            OrderBookSnapshot {
                symbol: "RAF/USD",
                best_bid: 10_005,
                best_ask: 10_006,
            },
        ))))
        .send(&group)
        .unwrap();

    // 3. Narrowed `Recipient<RiskAlert>` list spanning `FeedProto` AND `PagerProto`!
    let alert_subscribers: Vec<Recipient<RiskAlert>> = vec![
        strat_a.recipient::<RiskAlert>(),
        strat_b.recipient::<RiskAlert>(),
        pager.recipient::<RiskAlert>(),
    ];
    for sub in &alert_subscribers {
        client
            .mail(RiskAlert {
                reason: "spread widened",
            })
            .send(sub)
            .unwrap();
    }

    // Ensure `BroadcastActor` has fanned out its message before asserting counts.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let stats_a = client
            .mail(GetStats)
            .request(&strat_a, Duration::from_secs(2))
            .await
            .unwrap();
        let stats_b = client
            .mail(GetStats)
            .request(&strat_b, Duration::from_secs(2))
            .await
            .unwrap();
        if stats_a == (2, 1) && stats_b == (2, 1) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "broadcast fan-out timed out"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let pager_count = client
        .mail(GetStats)
        .request(&pager, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(pager_count, 1);

    sys.shutdown().await.expect("graceful shutdown");
}
