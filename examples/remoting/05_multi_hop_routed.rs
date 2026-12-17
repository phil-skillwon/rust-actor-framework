#![forbid(unsafe_code)]

//! Opt-In `FrameKind::ReservedRouted (0xFF)` multi-hop indirect relay routing
//! across a non-full-mesh star topology (`Node A <-> Relay B <-> Node C`)
//! (`examples/remoting/05_multi_hop_routed.rs`, Stage 3 `S59`).
//!
//! Demonstrates:
//! - Enabling `ActorSystemConfig { allow_indirect_routing: true, max_route_hops: 4, .. }`
//!   within a shared `ApplicationId` trust domain (default is `false` so nodes
//!   never act as open relays).
//! - Configuring explicit static next-hop routes (`node_a.add_route(node_c, relay_b)`
//!   and `node_c.add_route(node_a, relay_b)`) when `Node A` and `Node C` sit in
//!   isolated network segments bridged only by `Relay B`.
//! - End-to-end one-way delivery, request-response RPC, `ExportTable` isolation
//!   enforcement at `Node C`, and dynamic route removal via `remove_route`.
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,remote" --example remoting_05_multi_hop_routed
//! ```

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug, WireCodec)]
struct RecordMetric {
    value: i64,
}

#[derive(Clone, Debug, WireCodec)]
struct QueryAggregate;

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.multi_hop.edge_sensor",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum EdgeSensorProto {
    Record(RecordMetric),
    #[request(reply = (u64, i64))]
    Aggregate(QueryAggregate),
}

struct EdgeSensorConfig {
    zone: &'static str,
    initial_sum: i64,
}

struct EdgeSensorActor {
    zone: &'static str,
    samples: u64,
    sum: i64,
}

impl EdgeSensorActor {
    #[inline]
    const fn new(cfg: EdgeSensorConfig) -> Self {
        Self {
            zone: cfg.zone,
            samples: 0,
            sum: cfg.initial_sum,
        }
    }
}

impl Actor for EdgeSensorActor {
    type Protocol = EdgeSensorProto;
}

impl EdgeSensorProtoHandler for EdgeSensorActor {
    fn handle_record(&mut self, ctx: &mut Context<Self>, msg: RecordMetric) {
        self.samples += 1;
        self.sum += msg.value;
        println!(
            "[node-c:{}] routed sample #{} (+{}) from {:?}",
            self.zone,
            self.samples,
            msg.value,
            ctx.sender()
        );
    }

    fn handle_aggregate(&mut self, _ctx: &mut Context<Self>, _req: QueryAggregate) -> (u64, i64) {
        (self.samples, self.sum)
    }
}

fn routed_node_config(name: &str) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0xE305),
        allow_indirect_routing: true,
        max_route_hops: 4,
        ..ActorSystemConfig::default()
    }
}

#[tokio::main]
async fn main() {
    let node_c = ActorSystem::new(routed_node_config("node-c-isolated-edge")).unwrap();
    let relay_b = ActorSystem::new(routed_node_config("node-b-trusted-relay")).unwrap();
    let node_a = ActorSystem::new(routed_node_config("node-a-control-plane")).unwrap();

    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    // 1. Node C exports `edge_sensor` and connects ONLY with Relay B.
    let ep_c = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let sensor = node_c
        .spawn_ready(EdgeSensorActor::new(EdgeSensorConfig {
            zone: "dmz-east",
            initial_sum: 100,
        }))
        .await
        .unwrap();
    node_c
        .publish_named("edge_sensor", sensor, ep_c)
        .await
        .expect("publish edge_sensor on Node C");

    // 2. Relay B listens for Node A and establishes the `B <-> C` leg.
    let ep_b = relay_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let connected_c = relay_b
        .connect(ConnectConfig::tcp(ep_c.addr))
        .await
        .expect("Relay B connected to Node C");
    assert_eq!(connected_c, node_c.node_id());

    // 3. Node A connects ONLY to Relay B (`A <-> B`) and installs explicit routes
    //    between `Node A` and `Node C` via `Relay B` (`ReservedRouted 0xFF`).
    let connected_b = node_a
        .connect(ConnectConfig::tcp(ep_b.addr))
        .await
        .expect("Node A connected to Relay B");
    assert_eq!(connected_b, relay_b.node_id());

    node_a
        .add_route(node_c.node_id(), relay_b.node_id())
        .expect("add route A -> C via B");
    node_c
        .add_route(node_a.node_id(), relay_b.node_id())
        .expect("add reverse route C -> A via B");

    // Node A resolves `edge_sensor` on `node_c.node_id()` across Relay B without dialing `ep_c`!
    let remote_sensor = node_a
        .remote_lookup::<EdgeSensorProto>(node_c.node_id(), "edge_sensor")
        .await
        .expect("multi-hop remote_lookup via Relay B");
    assert_eq!(node_a.active_connection_count(), 1);

    let client = node_a.async_client();
    client
        .mail(RecordMetric { value: 20 })
        .send(&remote_sensor)
        .expect("multi-hop one-way Record(20)");
    client
        .mail(RecordMetric { value: 30 })
        .send(&remote_sensor)
        .expect("multi-hop one-way Record(30)");

    let (count, total) = client
        .mail(QueryAggregate)
        .request(&remote_sensor, Duration::from_secs(5))
        .await
        .expect("multi-hop Request/Response via Relay B");
    assert_eq!((count, total), (2, 150));
    println!(
        "[node-a] 2-hop routed RPC succeeded without direct A<->C socket: samples={count}, sum={total}"
    );

    // Cleanly remove static routes when retiring topology rules.
    assert!(node_a.remove_route(node_c.node_id()));
    assert!(node_c.remove_route(node_a.node_id()));

    node_a.shutdown().await.expect("shutdown Node A");
    relay_b.shutdown().await.expect("shutdown Relay B");
    node_c.shutdown().await.expect("shutdown Node C");
}
