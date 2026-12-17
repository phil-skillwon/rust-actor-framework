//! Self-contained three-node distributed cluster demonstrating:
//! - High-performance handwritten binary `#[derive(WireCodec)]` +
//!   `#[protocol(codec = "raf_binary", remote)]` (zero Serde overhead).
//! - `open`, `publish`, `publish_named`, `remote_actor`, and `remote_lookup`.
//! - Cross-node `ActorRef<P>` propagation with non-blocking third-node
//!   `Connecting` lazy direct connect (Node A -> Node B -> Node C).
//! - `register_factory` and A+ `remote_spawn` with `on_start` readiness.
//!
//! Run with:
//!   cargo run --features remote --example distributed_cluster

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
struct ComputeReq {
    x: i64,
    y: i64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "raf.example.cluster.worker",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum WorkerProto {
    #[request(reply = i64)]
    Multiply(ComputeReq),
}

#[derive(Clone, Debug, WireCodec)]
struct GetWorkerReq;

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "raf.example.cluster.broker",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum BrokerProto {
    #[request(reply = ActorRef<WorkerProto>)]
    GetWorker(GetWorkerReq),
}

struct WorkerActor {
    bias: i64,
}

impl Actor for WorkerActor {
    type Protocol = WorkerProto;
}

impl WorkerProtoHandler for WorkerActor {
    fn handle_multiply(&mut self, _ctx: &mut Context<Self>, req: ComputeReq) -> i64 {
        req.x * req.y + self.bias
    }
}

struct BrokerActor {
    remote_worker: ActorRef<WorkerProto>,
}

impl Actor for BrokerActor {
    type Protocol = BrokerProto;
}

impl BrokerProtoHandler for BrokerActor {
    fn handle_get_worker(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: GetWorkerReq,
    ) -> ActorRef<WorkerProto> {
        self.remote_worker.clone()
    }
}

fn make_node(name: &str) -> ActorSystem {
    ActorSystem::new(ActorSystemConfig {
        application_id: ApplicationId::new(0xE001),
        node_name: Some(name.to_owned()),
        worker_threads: Some(2),
        ..Default::default()
    })
    .expect("create node ActorSystem")
}

fn main() {
    let node_c = make_node("node-c-worker");
    let node_b = make_node("node-b-broker");
    let node_a = make_node("node-a-client");

    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    // 1. Node C opens TCP listener, publishes a named worker, and registers a factory.
    let ep_c = node_c.block_on(async {
        let ep = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();
        let w = node_c.spawn_ready(WorkerActor { bias: 1 }).await.unwrap();
        node_c.publish_named("worker", w, ep).await.unwrap();
        node_c
            .register_factory(
                "biased_worker",
                |bias: i64| Ok(WorkerActor { bias }),
                FactoryOptions::event(),
            )
            .unwrap();
        ep
    });
    println!(
        "[Node C] listening at {ep_c} (node_id={})",
        node_c.node_id()
    );

    // 2. Node B looks up Node C's worker and publishes a BrokerActor forwarding that ActorRef.
    let ep_b = node_b.block_on(async {
        let ep = node_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
        let worker_on_c = node_b
            .remote_lookup::<WorkerProto>(ConnectConfig::tcp(ep_c.addr), "worker")
            .await
            .unwrap();
        let broker = node_b
            .spawn_ready(BrokerActor {
                remote_worker: worker_on_c,
            })
            .await
            .unwrap();
        node_b.publish(broker, ep).await.unwrap();
        ep
    });
    println!(
        "[Node B] listening at {ep_b} (node_id={})",
        node_b.node_id()
    );

    // 3. Node A connects ONLY to Node B, obtains Node C's ActorRef via Broker,
    //    auto-establishes a direct A <-> C connection via non-blocking `Connecting` proxy,
    //    AND calls A+ `remote_spawn` on Node C!
    node_a.block_on(async {
        let broker = node_a
            .remote_actor::<BrokerProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let client = node_a.async_client();

        let worker_on_c = client
            .mail(GetWorkerReq)
            .request(&broker, Duration::from_secs(5))
            .await
            .unwrap();

        let prod = client
            .mail(ComputeReq { x: 6, y: 7 })
            .request(&worker_on_c, Duration::from_secs(5))
            .await
            .unwrap();
        println!("[Node A] direct call to propagated Node C worker: 6 * 7 + 1 = {prod}");
        assert_eq!(prod, 43);

        // Now remotely spawn a brand-new WorkerActor with bias=100 directly on Node C!
        let spawned = node_a
            .remote_spawn::<i64, WorkerProto>(
                worker_on_c.addr().node_id,
                "biased_worker",
                100i64,
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        let spawned_res = client
            .mail(ComputeReq { x: 5, y: 8 })
            .request(&spawned, Duration::from_secs(5))
            .await
            .unwrap();
        println!("[Node A] remote_spawn worker on Node C returned: 5 * 8 + 100 = {spawned_res}");
        assert_eq!(spawned_res, 140);
    });

    node_a.shutdown_blocking().unwrap();
    node_b.shutdown_blocking().unwrap();
    node_c.shutdown_blocking().unwrap();
    println!("Distributed 3-node cluster example completed cleanly!");
}
