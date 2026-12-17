//! Zero-invasive router pools & pull-based `WorkPullingCoordinator` example (`S61`).
//!
//! Demonstrates:
//! - Standard RAF `XxxConfig + XxxActor::new(cfg)` zero-overhead actor construction.
//! - `RoundRobinPool`, `ConsistentHashPool`, and `ScatterGatherPool`.
//! - Demand-driven `WorkPullingCoordinator<Job, Res>` with dynamic worker pull loops.
//!
//! Run with:
//! ```bash
//! cargo run -p raf-patterns --example work_pulling_and_router
//! ```

use std::time::Duration;

use raf::prelude::*;
use raf_patterns::{
    ConsistentHashPool, RoundRobinPool, ScatterGatherPool, WorkPullingConfig,
    WorkPullingCoordinator,
};

#[derive(Clone, Debug)]
struct ScoreReq {
    key: String,
    value: u64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.patterns.scorer")]
enum ScorerProto {
    #[request(reply = (usize, u64))]
    Score(ScoreReq),
}

struct ScorerActorConfig {
    worker_index: usize,
    weight: u64,
}

struct ScorerActor {
    worker_index: usize,
    weight: u64,
}

impl ScorerActor {
    #[inline]
    const fn new(cfg: ScorerActorConfig) -> Self {
        Self {
            worker_index: cfg.worker_index,
            weight: cfg.weight,
        }
    }
}

impl Actor for ScorerActor {
    type Protocol = ScorerProto;
}

impl ScorerProtoHandler for ScorerActor {
    fn handle_score(&mut self, _ctx: &mut Context<Self>, msg: ScoreReq) -> (usize, u64) {
        let _ = msg.key;
        (self.worker_index, msg.value * self.weight)
    }
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.patterns.pull_worker")]
enum PullWorkerProto {
    Stop,
}

struct PullWorkerConfig {
    worker_id: usize,
    coordinator: WorkPullingCoordinator<u64, (usize, u64)>,
}

struct PullWorkerActor {
    worker_id: usize,
    coordinator: WorkPullingCoordinator<u64, (usize, u64)>,
}

impl PullWorkerActor {
    #[inline]
    fn new(cfg: PullWorkerConfig) -> Self {
        Self {
            worker_id: cfg.worker_id,
            coordinator: cfg.coordinator,
        }
    }
}

impl Actor for PullWorkerActor {
    type Protocol = PullWorkerProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let self_ref = ctx.self_ref();
        let self_addr = ctx.self_addr();
        let worker_id = self.worker_id;
        let coordinator = self.coordinator.clone();
        coordinator
            .register_worker(&self_ref, Duration::from_secs(2))
            .await?;

        ctx.spawn_detached(async move {
            while let Ok(Some(leased)) = coordinator.pull(self_addr, Duration::from_secs(2)).await {
                let squared = leased.job * leased.job;
                if coordinator
                    .complete_job(leased.job_id, (worker_id, squared))
                    .is_err()
                {
                    break;
                }
            }
        });
        Ok(())
    }
}

impl PullWorkerProtoHandler for PullWorkerActor {
    fn handle_stop(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let client = sys.async_client();
        let mut scorers = Vec::new();
        for idx in 0..3 {
            let actor = sys
                .spawn_ready(ScorerActor::new(ScorerActorConfig {
                    worker_index: idx,
                    weight: (idx as u64) + 2,
                }))
                .await
                .expect("spawn ScorerActor");
            scorers.push(actor);
        }

        // 1. Round-robin pool
        let rr = RoundRobinPool::new(scorers.clone());
        for i in 1..=3u64 {
            let (idx, score) = rr
                .request_with_client(
                    &client,
                    ScoreReq {
                        key: format!("item-{i}"),
                        value: 10,
                    },
                    Duration::from_secs(2),
                )
                .await
                .expect("round-robin ask");
            println!("[round-robin] req={i} -> worker={idx}, score={score}");
        }

        // 2. Consistent-hash pool (sticky per tenant key)
        let ch = ConsistentHashPool::new(scorers.clone());
        let (owner_a1, _) = ch
            .request_with_client(
                &client,
                "tenant:alpha",
                ScoreReq {
                    key: "tenant:alpha".to_owned(),
                    value: 5,
                },
                Duration::from_secs(2),
            )
            .await
            .expect("consistent-hash ask 1");
        let (owner_a2, _) = ch
            .request_with_client(
                &client,
                "tenant:alpha",
                ScoreReq {
                    key: "tenant:alpha".to_owned(),
                    value: 7,
                },
                Duration::from_secs(2),
            )
            .await
            .expect("consistent-hash ask 2");
        assert_eq!(owner_a1, owner_a2);
        println!("[consistent-hash] tenant:alpha sticky worker={owner_a1}");

        // 3. Scatter-gather pool
        let sg = ScatterGatherPool::new(scorers);
        let all_scores = sg
            .gather_all_with_client(
                &client,
                ScoreReq {
                    key: "fanout".to_owned(),
                    value: 10,
                },
                Duration::from_secs(2),
            )
            .await
            .expect("scatter-gather all");
        println!("[scatter-gather] select_all={all_scores:?}");

        // 4. Demand-driven WorkPullingCoordinator
        let coordinator =
            WorkPullingCoordinator::<u64, (usize, u64)>::start(&sys, WorkPullingConfig::new(32))
                .await
                .expect("start WorkPullingCoordinator");

        let mut pull_workers = Vec::new();
        for worker_id in 0..2 {
            let w = sys
                .spawn_ready(PullWorkerActor::new(PullWorkerConfig {
                    worker_id,
                    coordinator: coordinator.clone(),
                }))
                .await
                .expect("spawn PullWorkerActor");
            pull_workers.push(w);
        }

        for n in 1..=4u64 {
            let (wid, sq) = coordinator
                .submit(n, Duration::from_secs(2))
                .await
                .expect("work-pulling submit");
            println!("[work-pulling] job={n} -> worker={wid}, result={sq}");
        }

        coordinator.shutdown().expect("shutdown coordinator");
        for w in pull_workers {
            let _ = anon_mail(PullWorkerProto::Stop).send(&w);
        }
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}
