#![forbid(unsafe_code)]

//! Classic Dining Philosophers multi-actor coordination & deadlock avoidance
//! (`examples/concurrency/07_dining_philosophers.rs`, inspired by CAF
//! `dining_philosophers.cpp`).
//!
//! Demonstrates:
//! - Coordinating 5 asynchronous `PhilosopherActor`s competing for 5 stateful
//!   `ChopstickActor`s using deferred `ResponsePromise<ChopstickGrant>` queues.
//! - Breaking circular-wait deadlocks deterministically via asymmetric resource
//!   ordering (`first_stick` has the lower index, `second_stick` the higher).
//!
//! Run with:
//! ```bash
//! cargo run --example concurrency_07_dining_philosophers
//! ```

use std::collections::VecDeque;
use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct Acquire {
    philosopher_id: usize,
}

#[derive(Clone, Debug)]
struct Release {
    philosopher_id: usize,
}

#[derive(Clone, Copy, Debug)]
struct ChopstickGrant {
    stick_id: usize,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.dining.chopstick")]
enum ChopstickProto {
    #[request(reply = ChopstickGrant, deferred)]
    Take(Acquire),
    Put(Release),
}

struct ChopstickConfig {
    stick_id: usize,
}

struct ChopstickActor {
    stick_id: usize,
    owner: Option<usize>,
    waiters: VecDeque<(usize, ResponsePromise<ChopstickGrant>)>,
}

impl ChopstickActor {
    #[inline]
    fn new(cfg: ChopstickConfig) -> Self {
        Self {
            stick_id: cfg.stick_id,
            owner: None,
            waiters: VecDeque::new(),
        }
    }
}

impl Actor for ChopstickActor {
    type Protocol = ChopstickProto;
}

impl ChopstickProtoHandler for ChopstickActor {
    fn handle_take(
        &mut self,
        _ctx: &mut Context<Self>,
        req: Acquire,
        promise: ResponsePromise<ChopstickGrant>,
    ) {
        if self.owner.is_none() {
            self.owner = Some(req.philosopher_id);
            promise.deliver(ChopstickGrant {
                stick_id: self.stick_id,
            });
        } else {
            self.waiters.push_back((req.philosopher_id, promise));
        }
    }

    fn handle_put(&mut self, _ctx: &mut Context<Self>, req: Release) {
        debug_assert_eq!(self.owner, Some(req.philosopher_id));
        if let Some((next_phil, next_promise)) = self.waiters.pop_front() {
            self.owner = Some(next_phil);
            next_promise.deliver(ChopstickGrant {
                stick_id: self.stick_id,
            });
        } else {
            self.owner = None;
        }
    }
}

#[derive(Clone, Debug)]
struct DineCourses {
    courses: usize,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.concurrency.dining.philosopher", async)]
enum PhilosopherProto {
    #[request(reply = usize)]
    Dine(DineCourses),
}

struct PhilosopherConfig {
    id: usize,
    name: &'static str,
    first_stick: ActorRef<ChopstickProto>,
    second_stick: ActorRef<ChopstickProto>,
}

struct PhilosopherActor {
    id: usize,
    name: &'static str,
    first_stick: ActorRef<ChopstickProto>,
    second_stick: ActorRef<ChopstickProto>,
    meals_eaten: usize,
}

impl PhilosopherActor {
    #[inline]
    fn new(cfg: PhilosopherConfig) -> Self {
        Self {
            id: cfg.id,
            name: cfg.name,
            first_stick: cfg.first_stick,
            second_stick: cfg.second_stick,
            meals_eaten: 0,
        }
    }
}

impl Actor for PhilosopherActor {
    type Protocol = PhilosopherProto;
}

impl PhilosopherProtoHandler for PhilosopherActor {
    async fn handle_dine(&mut self, ctx: &mut Context<Self>, req: DineCourses) -> usize {
        for _ in 0..req.courses {
            // Think briefly (yield), then acquire lower-ID chopstick before higher-ID.
            tokio::task::yield_now().await;

            let g1 = ctx
                .mail(Acquire {
                    philosopher_id: self.id,
                })
                .request(&self.first_stick, Duration::from_secs(5))
                .await
                .expect("acquire first chopstick");
            let g2 = ctx
                .mail(Acquire {
                    philosopher_id: self.id,
                })
                .request(&self.second_stick, Duration::from_secs(5))
                .await
                .expect("acquire second chopstick");
            debug_assert_ne!(g1.stick_id, g2.stick_id);

            self.meals_eaten += 1;
            tokio::task::yield_now().await;

            ctx.mail(Release {
                philosopher_id: self.id,
            })
            .send(&self.second_stick)
            .unwrap();
            ctx.mail(Release {
                philosopher_id: self.id,
            })
            .send(&self.first_stick)
            .unwrap();
        }
        println!(
            "[philosopher #{}: {}] finished {} meal(s)",
            self.id, self.name, self.meals_eaten
        );
        self.meals_eaten
    }
}

#[tokio::main]
async fn main() {
    const NAMES: [&str; 5] = ["Dijkstra", "Hoare", "Lamport", "Liskov", "Milner"];
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let mut sticks = Vec::with_capacity(NAMES.len());
    for stick_id in 0..NAMES.len() {
        sticks.push(
            sys.spawn_ready(ChopstickActor::new(ChopstickConfig { stick_id }))
                .await
                .unwrap(),
        );
    }

    let mut philosophers = Vec::with_capacity(NAMES.len());
    for (id, &name) in NAMES.iter().enumerate() {
        let left = id;
        let right = (id + 1) % NAMES.len();
        let (first_idx, second_idx) = if left < right {
            (left, right)
        } else {
            (right, left)
        };
        let phil = sys
            .spawn_ready(PhilosopherActor::new(PhilosopherConfig {
                id,
                name,
                first_stick: sticks[first_idx].clone(),
                second_stick: sticks[second_idx].clone(),
            }))
            .await
            .unwrap();
        philosophers.push(phil);
    }

    let client = sys.async_client();
    let results = client
        .mail(DineCourses { courses: 4 })
        .fan_out_request(&philosophers, Duration::from_secs(5))
        .select_all()
        .await
        .expect("all 5 philosophers completed dining without deadlock");

    assert_eq!(results, vec![4, 4, 4, 4, 4]);
    println!("[main] all 5 philosophers dined 4 courses each (total=20 meals)!");

    sys.shutdown().await.expect("graceful shutdown");
}
