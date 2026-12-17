#![forbid(unsafe_code)]

//! Scatter-gather `fan_out_request` (`select_all` & `select_any`) across both
//! asynchronous (`AsyncClient` / `Context`) and synchronous (`ScopedActor`)
//! endpoints (`examples/concurrency/01_fan_out_select.rs`).
//!
//! Demonstrates:
//! - `select_all`: scatter a query to all shard replicas and gather `Vec<Reply>`
//!   in exact target slice order.
//! - `select_any`: hedged read returning the fastest replica reply and
//!   automatically cancelling remaining in-flight slots.
//! - Homogeneous fan-out across heterogeneous protocols via narrowed
//!   `Vec<RequestRecipient<ShardQuery, ShardReply>>`.
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_01_fan_out_select
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct ShardQuery {
    key: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ShardReply {
    replica_id: usize,
    value: u64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.fan_out.replica")]
enum ReplicaProto {
    #[request(reply = ShardReply, async)]
    Query(ShardQuery),
}

struct ReplicaConfig {
    replica_id: usize,
    simulated_delay: Duration,
}

struct ReplicaActor {
    replica_id: usize,
    simulated_delay: Duration,
}

impl ReplicaActor {
    #[inline]
    const fn new(cfg: ReplicaConfig) -> Self {
        Self {
            replica_id: cfg.replica_id,
            simulated_delay: cfg.simulated_delay,
        }
    }
}

impl Actor for ReplicaActor {
    type Protocol = ReplicaProto;
}

impl ReplicaProtoHandler for ReplicaActor {
    async fn handle_query(&mut self, _ctx: &mut Context<Self>, req: ShardQuery) -> ShardReply {
        if !self.simulated_delay.is_zero() {
            tokio::time::sleep(self.simulated_delay).await;
        }
        ShardReply {
            replica_id: self.replica_id,
            value: req.key * 10 + (self.replica_id as u64),
        }
    }
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.fan_out.cache")]
enum HotCacheProto {
    #[request(reply = ShardReply)]
    Lookup(ShardQuery),
}

struct HotCacheActor;

impl Actor for HotCacheActor {
    type Protocol = HotCacheProto;
}

impl HotCacheProtoHandler for HotCacheActor {
    fn handle_lookup(&mut self, _ctx: &mut Context<Self>, req: ShardQuery) -> ShardReply {
        ShardReply {
            replica_id: 99,
            value: req.key * 10 + 99,
        }
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let (replicas, cache) = sys.block_on(async {
        let r0 = sys
            .spawn_ready(ReplicaActor::new(ReplicaConfig {
                replica_id: 0,
                simulated_delay: Duration::from_millis(12),
            }))
            .await
            .unwrap();
        let r1 = sys
            .spawn_ready(ReplicaActor::new(ReplicaConfig {
                replica_id: 1,
                simulated_delay: Duration::ZERO,
            }))
            .await
            .unwrap();
        let r2 = sys
            .spawn_ready(ReplicaActor::new(ReplicaConfig {
                replica_id: 2,
                simulated_delay: Duration::from_millis(6),
            }))
            .await
            .unwrap();
        let cache = sys.spawn_ready(HotCacheActor).await.unwrap();
        (vec![r0, r1, r2], cache)
    });

    // 1. Asynchronous `select_all` & `select_any` via `AsyncClient` + `RequestRecipient`.
    sys.block_on(async {
        let client = sys.async_client();

        let all = client
            .mail(ShardQuery { key: 4 })
            .fan_out_request(&replicas, Duration::from_secs(2))
            .select_all()
            .await
            .expect("async select_all");
        // `select_all` preserves input slice order regardless of completion speed!
        assert_eq!(all[0].replica_id, 0);
        assert_eq!(all[1].replica_id, 1);
        assert_eq!(all[2].replica_id, 2);
        println!("[async select_all] ordered replies: {all:?}");

        // Heterogeneous fan-out combining `ReplicaProto` + `HotCacheProto` via `RequestRecipient`!
        let mut mixed_targets: Vec<RequestRecipient<ShardQuery, ShardReply>> = replicas
            .iter()
            .map(ActorRef::request_recipient::<ShardQuery>)
            .collect();
        mixed_targets.push(cache.request_recipient::<ShardQuery>());

        let fastest = client
            .mail(ShardQuery { key: 7 })
            .fan_out_request(&mixed_targets, Duration::from_secs(2))
            .select_any()
            .await
            .expect("async select_any");
        println!("[async select_any] fastest responder: {fastest:?}");
        assert!(fastest.replica_id == 1 || fastest.replica_id == 99);
    });

    // 2. Synchronous blocking `select_all` & `select_any` via `ScopedActor`!
    {
        let scoped = sys.scoped();
        let all_sync = scoped
            .mail(ShardQuery { key: 9 })
            .fan_out_request(&replicas, Duration::from_secs(2))
            .select_all()
            .expect("blocking select_all");
        assert_eq!(all_sync.len(), 3);

        let any_sync = scoped
            .mail(ShardQuery { key: 9 })
            .fan_out_request(&replicas, Duration::from_secs(2))
            .select_any()
            .expect("blocking select_any");
        println!(
            "[blocking select_any] winner replica #{}",
            any_sync.replica_id
        );
    }

    sys.block_on(async {
        sys.shutdown().await.expect("graceful shutdown");
    });
}
