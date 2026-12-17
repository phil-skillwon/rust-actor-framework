//! Zero-`Clone` `#[broadcast]` multicast fan-out using `Multicaster<P>` and
//! `BroadcastActor<P>` (`GroupRef<P>`), separating `ctx.sender()` from
//! `ctx.broadcaster()`.
//!
//! Run with:
//!   cargo run --example multicast_group

use std::sync::Arc;
use std::time::Duration;

use raf::prelude::*;

/// Intentionally NOT `Clone` — broadcast subscribers borrow `&MarketTick`
/// directly from a single shared `Arc<MarketProto>` with zero heap clones!
#[derive(Debug)]
struct MarketTick {
    symbol: String,
    price: f64,
}

#[derive(Clone, Debug)]
struct SnapshotReq;

#[derive(Protocol, Debug)]
#[protocol(name = "raf.example.market")]
enum MarketProto {
    #[broadcast]
    Tick(MarketTick),
    #[request(reply = usize)]
    Snapshot(SnapshotReq),
}

struct QuoteSubscriber {
    name: &'static str,
    ticks_seen: usize,
}

impl Actor for QuoteSubscriber {
    type Protocol = MarketProto;
}

impl MarketProtoHandler for QuoteSubscriber {
    fn handle_tick(&mut self, ctx: &mut Context<Self>, tick: &MarketTick) {
        self.ticks_seen += 1;
        println!(
            "[{}] tick #{} {}={:.2} (sender={:?}, broadcaster={:?})",
            self.name,
            self.ticks_seen,
            tick.symbol,
            tick.price,
            ctx.sender(),
            ctx.broadcaster()
        );
    }

    fn handle_snapshot(&mut self, _ctx: &mut Context<Self>, _req: SnapshotReq) -> usize {
        self.ticks_seen
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    sys.block_on(async {
        let sub_a = sys
            .spawn_ready(QuoteSubscriber {
                name: "sub-A",
                ticks_seen: 0,
            })
            .await
            .unwrap();
        let sub_b = sys
            .spawn_ready(QuoteSubscriber {
                name: "sub-B",
                ticks_seen: 0,
            })
            .await
            .unwrap();

        // 1. Direct in-process `Multicaster<P>` (holds strong refs; auto-prunes dead members)
        let mut mc = Multicaster::<MarketProto>::new();
        mc.subscribe(sub_a.clone());
        mc.subscribe(sub_b.clone());

        let report = mc.push(Arc::new(MarketProto::Tick(MarketTick {
            symbol: "RAF".to_owned(),
            price: 101.25,
        })));
        println!("Direct Multicaster report: {report:?}");

        // 2. Actor-hosted `BroadcastActor<P>` (`GroupRef<P>`)
        let group: GroupRef<MarketProto> = sys
            .spawn_ready(BroadcastActor::<MarketProto>::new())
            .await
            .unwrap();
        let client = sys.async_client();
        client
            .mail(BroadcastMessage::Subscribe(sub_a.clone()))
            .send(&group)
            .unwrap();
        client
            .mail(BroadcastMessage::Subscribe(sub_b.clone()))
            .send(&group)
            .unwrap();
        client
            .mail(BroadcastMessage::Publish(Arc::new(MarketProto::Tick(
                MarketTick {
                    symbol: "CAF".to_owned(),
                    price: 205.50,
                },
            ))))
            .send(&group)
            .unwrap();

        // Give the group actor a moment to fan out, then query subscribers
        tokio::time::sleep(Duration::from_millis(20)).await;
        let count_a = client
            .mail(SnapshotReq)
            .request(&sub_a, Duration::from_secs(5))
            .await
            .unwrap();
        let count_b = client
            .mail(SnapshotReq)
            .request(&sub_b, Duration::from_secs(5))
            .await
            .unwrap();
        println!("Subscriber totals: sub-A={count_a}, sub-B={count_b}");

        // Note: Multicaster & BroadcastActor hold strong references to subscribers;
        // explicit unsubscribe / shutdown releases them cleanly!
        drop(mc);
    });

    sys.shutdown_blocking().expect("graceful shutdown");
}
