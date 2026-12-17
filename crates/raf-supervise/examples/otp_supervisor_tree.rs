//! Two-tier Erlang/OTP supervision tree & `await_all_actors_done` example (`S62`).
//!
//! Demonstrates:
//! - `XxxConfig + XxxActor::new(cfg)` actor construction.
//! - A root `OneForOne` supervisor managing an `AuditActor` alongside a nested
//!   `RestForOne` worker sub-supervisor with exponential backoff (`RestartPolicy`).
//! - Fault injection (`SimulateCrash`), automatic child recovery, live `ActorRef`
//!   re-acquisition, and clean `await_all_actors_done` verification.
//!
//! Run with:
//! ```bash
//! cargo run -p raf-supervise --example otp_supervisor_tree
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use raf::prelude::*;
use raf_supervise::{
    ChildSpec, RestartMode, RestartPolicy, SupervisionStrategy, SupervisorActor, SupervisorConfig,
    SupervisorHandle, SupervisorProto, await_all_actors_done,
};

#[derive(Clone, Debug)]
struct ProcessOrder(u64);

#[derive(Clone, Debug)]
struct SimulateCrash;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.supervise.order_worker")]
enum OrderWorkerProto {
    #[request(reply = (usize, u64))]
    Process(ProcessOrder),
    Crash(SimulateCrash),
}

struct OrderWorkerConfig {
    incarnation_counter: Arc<AtomicUsize>,
    fee_bps: u64,
}

struct OrderWorkerActor {
    incarnation: usize,
    fee_bps: u64,
}

impl OrderWorkerActor {
    #[inline]
    fn new(cfg: OrderWorkerConfig) -> Self {
        let incarnation = cfg.incarnation_counter.fetch_add(1, Ordering::SeqCst) + 1;
        Self {
            incarnation,
            fee_bps: cfg.fee_bps,
        }
    }
}

impl Actor for OrderWorkerActor {
    type Protocol = OrderWorkerProto;
}

impl OrderWorkerProtoHandler for OrderWorkerActor {
    fn handle_process(&mut self, _ctx: &mut Context<Self>, msg: ProcessOrder) -> (usize, u64) {
        (self.incarnation, msg.0 + self.fee_bps)
    }

    fn handle_crash(&mut self, _ctx: &mut Context<Self>, _msg: SimulateCrash) {
        panic!("transient database socket reset");
    }
}

#[derive(Clone, Debug)]
struct RecordEvent(&'static str);

#[derive(Clone, Debug)]
struct QueryCount;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.supervise.audit")]
enum AuditProto {
    Record(RecordEvent),
    #[request(reply = usize)]
    Count(QueryCount),
}

struct AuditConfig {
    initial_events: usize,
}

struct AuditActor {
    events: usize,
}

impl AuditActor {
    #[inline]
    const fn new(cfg: AuditConfig) -> Self {
        Self {
            events: cfg.initial_events,
        }
    }
}

impl Actor for AuditActor {
    type Protocol = AuditProto;
}

impl AuditProtoHandler for AuditActor {
    fn handle_record(&mut self, _ctx: &mut Context<Self>, msg: RecordEvent) {
        let _ = msg.0;
        self.events += 1;
    }

    fn handle_count(&mut self, _ctx: &mut Context<Self>, _msg: QueryCount) -> usize {
        self.events
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let client = sys.async_client();
        let worker_incarnations = Arc::new(AtomicUsize::new(0));
        let inc_for_tree = Arc::clone(&worker_incarnations);

        let root_cfg = SupervisorConfig::new(
            SupervisionStrategy::OneForOne,
            RestartPolicy::new(
                3,
                Duration::from_secs(5),
                Duration::from_millis(5),
                Duration::from_millis(50),
            ),
        )
        .with_child(ChildSpec::new("audit-log", RestartMode::Permanent, || {
            AuditActor::new(AuditConfig { initial_events: 0 })
        }))
        .with_child(ChildSpec::new(
            "order-sub-supervisor",
            RestartMode::Permanent,
            move || {
                let inc_inner = Arc::clone(&inc_for_tree);
                SupervisorActor::new(
                    SupervisorConfig::new(
                        SupervisionStrategy::RestForOne,
                        RestartPolicy::new(
                            3,
                            Duration::from_secs(5),
                            Duration::from_millis(5),
                            Duration::from_millis(40),
                        ),
                    )
                    .with_child(ChildSpec::new(
                        "order-worker",
                        RestartMode::Transient,
                        move || {
                            OrderWorkerActor::new(OrderWorkerConfig {
                                incarnation_counter: Arc::clone(&inc_inner),
                                fee_bps: 25,
                            })
                        },
                    )),
                )
            },
        ));

        let root_sup = SupervisorHandle::start(&sys, root_cfg)
            .await
            .expect("start root supervisor tree");
        let audit = root_sup
            .child_ref::<AuditProto>("audit-log", Duration::from_secs(1))
            .await
            .unwrap()
            .expect("resolve audit actor");
        client
            .mail(RecordEvent("tree_started"))
            .send(&audit)
            .unwrap();

        let sub_sup_addr = root_sup
            .child_addr("order-sub-supervisor", Duration::from_secs(1))
            .await
            .unwrap()
            .expect("sub-supervisor addr");
        let _sub_sup_ref = sys
            .find::<SupervisorProto>(sub_sup_addr)
            .expect("typed sub-supervisor ref");

        // Wait until initial worker incarnation #1 is running, then inject a crash!
        println!(
            "[supervisor] initial worker incarnations={}",
            worker_incarnations.load(Ordering::SeqCst)
        );
        let snap0 = root_sup.snapshot(Duration::from_secs(1)).await.unwrap();
        println!(
            "[supervisor] root strategy={:?}, children={}",
            snap0.strategy,
            snap0.children.len()
        );

        // Also demonstrate direct child crash & exponential backoff recovery on a flat supervisor:
        let direct_inc = Arc::new(AtomicUsize::new(0));
        let direct_inc_cl = Arc::clone(&direct_inc);
        let worker_sup = SupervisorHandle::start(
            &sys,
            SupervisorConfig::new(
                SupervisionStrategy::OneForOne,
                RestartPolicy::new(
                    3,
                    Duration::from_secs(5),
                    Duration::from_millis(5),
                    Duration::from_millis(20),
                ),
            )
            .with_child(ChildSpec::new(
                "primary-worker",
                RestartMode::Transient,
                move || {
                    OrderWorkerActor::new(OrderWorkerConfig {
                        incarnation_counter: Arc::clone(&direct_inc_cl),
                        fee_bps: 15,
                    })
                },
            )),
        )
        .await
        .expect("start worker supervisor");

        let w1 = worker_sup
            .child_ref::<OrderWorkerProto>("primary-worker", Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let (inc1, out1) = client
            .mail(ProcessOrder(100))
            .request(&w1, Duration::from_secs(1))
            .await
            .unwrap();
        println!("[worker] before crash: incarnation={inc1}, total={out1}");

        anon_mail(SimulateCrash).send(&w1).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let w2 = loop {
            if let Some(candidate) = worker_sup
                .child_ref::<OrderWorkerProto>("primary-worker", Duration::from_secs(1))
                .await
                .unwrap()
                && candidate.addr() != w1.addr()
            {
                break candidate;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "worker did not restart"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        };

        let (inc2, out2) = client
            .mail(ProcessOrder(200))
            .request(&w2, Duration::from_secs(1))
            .await
            .unwrap();
        println!("[worker] recovered after backoff: incarnation={inc2}, total={out2}");
        client
            .mail(RecordEvent("worker_recovered"))
            .send(&audit)
            .unwrap();

        let events = client
            .mail(QueryCount)
            .request(&audit, Duration::from_secs(1))
            .await
            .unwrap();
        println!("[audit] recorded_events={events}");

        let tracked = [root_sup.addr(), sub_sup_addr, worker_sup.addr(), w2.addr()];
        drop(w1);
        drop(w2);
        drop(audit);
        worker_sup.shutdown(Duration::from_secs(2)).await.unwrap();
        root_sup.shutdown(Duration::from_secs(2)).await.unwrap();
        await_all_actors_done(&sys, &tracked, Duration::from_secs(2))
            .await
            .expect("all supervised actors drained");
        println!("[supervisor] all actors terminated cleanly");
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}
