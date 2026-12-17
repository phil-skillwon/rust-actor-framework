#![forbid(unsafe_code)]

//! Cross-node `ActorRef<P>` propagation and non-blocking third-node `Connecting`
//! lazy mesh upgrade (`examples/remoting/03_three_node_lazy_mesh.rs`).
//!
//! Demonstrates:
//! - Three independent `ActorSystem` nodes (`Node A`, `Node B`, `Node C`):
//!   - `Node C` exports `KvShardActor`.
//!   - `Node B` connects to `Node C`, holds `ActorRef<KvShardProto>`, and exports
//!     `ShardCoordinatorActor`.
//!   - `Node A` connects **only** to `Node B` (`active_connection_count() == 1`)
//!     and asks `Node B` for the `ActorRef<KvShardProto>` living on `Node C`.
//! - Decoding `WireActorRef` on `Node A` never blocks `Node B`'s reader loop:
//!   it creates a `Connecting` proxy immediately, queues `Node A`'s outbound
//!   messages, lazily establishes a direct `Node A <-> Node C` TCP connection,
//!   verifies `Node C`'s `NodeId`, and flushes all queued RPCs seamlessly!
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,remote" --example remoting_03_three_node_lazy_mesh
//! ```

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug, WireCodec)]
struct PutKey {
    key: String,
    value: i64,
}

#[derive(Clone, Debug, WireCodec)]
struct GetKey {
    key: String,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.lazy_mesh.kv_shard",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum KvShardProto {
    Put(PutKey),
    #[request(reply = Option<i64>)]
    Get(GetKey),
}

struct KvShardConfig {
    shard_name: &'static str,
}

struct KvShardActor {
    shard_name: &'static str,
    store: HashMap<String, i64>,
}

impl KvShardActor {
    #[inline]
    fn new(cfg: KvShardConfig) -> Self {
        Self {
            shard_name: cfg.shard_name,
            store: HashMap::new(),
        }
    }
}

impl Actor for KvShardActor {
    type Protocol = KvShardProto;
}

impl KvShardProtoHandler for KvShardActor {
    fn handle_put(&mut self, _ctx: &mut Context<Self>, msg: PutKey) {
        println!(
            "[node-c:{}] PUT {} = {}",
            self.shard_name, msg.key, msg.value
        );
        self.store.insert(msg.key, msg.value);
    }

    fn handle_get(&mut self, _ctx: &mut Context<Self>, req: GetKey) -> Option<i64> {
        self.store.get(&req.key).copied()
    }
}

#[derive(Clone, Debug, WireCodec)]
struct LocateShard {
    key: String,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.lazy_mesh.coordinator",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum CoordinatorProto {
    #[request(reply = ActorRef<KvShardProto>)]
    Locate(LocateShard),
}

struct CoordinatorConfig {
    shard_on_c: ActorRef<KvShardProto>,
}

struct ShardCoordinatorActor {
    shard_on_c: ActorRef<KvShardProto>,
}

impl ShardCoordinatorActor {
    #[inline]
    fn new(cfg: CoordinatorConfig) -> Self {
        Self {
            shard_on_c: cfg.shard_on_c,
        }
    }
}

impl Actor for ShardCoordinatorActor {
    type Protocol = CoordinatorProto;
}

impl CoordinatorProtoHandler for ShardCoordinatorActor {
    fn handle_locate(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: LocateShard,
    ) -> ActorRef<KvShardProto> {
        self.shard_on_c.clone()
    }
}

fn mesh_node_cfg(name: &str) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0xE303),
        ..ActorSystemConfig::default()
    }
}

#[tokio::main]
async fn main() {
    let node_c = ActorSystem::new(mesh_node_cfg("node-c-storage")).unwrap();
    let node_b = ActorSystem::new(mesh_node_cfg("node-b-coordinator")).unwrap();
    let node_a = ActorSystem::new(mesh_node_cfg("node-a-gateway")).unwrap();

    let any_local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    // 1. Node C hosts and publishes `KvShardActor`.
    let ep_c = node_c.open(ListenConfig::tcp(any_local)).await.unwrap();
    let shard = node_c
        .spawn_ready(KvShardActor::new(KvShardConfig {
            shard_name: "shard-0",
        }))
        .await
        .unwrap();
    node_c
        .publish_named("shard-0", shard, ep_c)
        .await
        .expect("publish shard-0 on Node C");

    // 2. Node B connects to Node C and publishes `ShardCoordinatorActor`.
    let ep_b = node_b.open(ListenConfig::tcp(any_local)).await.unwrap();
    let shard_via_b = node_b
        .remote_lookup::<KvShardProto>(ConnectConfig::tcp(ep_c.addr), "shard-0")
        .await
        .unwrap();
    let coordinator = node_b
        .spawn_ready(ShardCoordinatorActor::new(CoordinatorConfig {
            shard_on_c: shard_via_b,
        }))
        .await
        .unwrap();
    node_b
        .publish(coordinator, ep_b)
        .await
        .expect("publish coordinator on Node B");

    // 3. Node A connects ONLY to Node B, receives Node C's `ActorRef`, and
    //    immediately pipelines a `Put` + `Get` directly to Node C!
    let coord_on_b = node_a
        .remote_actor::<CoordinatorProto>(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();
    assert_eq!(node_a.active_connection_count(), 1);

    let client = node_a.async_client();
    let shard_on_c = client
        .mail(LocateShard {
            key: "raf.version".to_owned(),
        })
        .request(&coord_on_b, Duration::from_secs(5))
        .await
        .expect("receive propagated ActorRef<KvShardProto>");
    assert_eq!(shard_on_c.addr().node_id, node_c.node_id());

    // Sent immediately while the lazy direct connection `Node A -> Node C` dials!
    client
        .mail(PutKey {
            key: "raf.version".to_owned(),
            value: 300,
        })
        .send(&shard_on_c)
        .expect("enqueue Put on Connecting/Ready proxy");

    let fetched = client
        .mail(GetKey {
            key: "raf.version".to_owned(),
        })
        .request(&shard_on_c, Duration::from_secs(5))
        .await
        .expect("direct lazy-connected Get from Node C");
    assert_eq!(fetched, Some(300));
    assert_eq!(node_a.active_connection_count(), 2);
    println!(
        "[node-a] lazy direct mesh established (active_connections={}), value={fetched:?}",
        node_a.active_connection_count()
    );

    node_a.shutdown().await.expect("shutdown Node A");
    node_b.shutdown().await.expect("shutdown Node B");
    node_c.shutdown().await.expect("shutdown Node C");
}
