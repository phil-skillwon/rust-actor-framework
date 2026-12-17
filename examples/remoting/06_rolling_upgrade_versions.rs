#![forbid(unsafe_code)]

//! Cross-generation rolling upgrade protocol version negotiation via
//! `min_compatible_version` (`examples/remoting/06_rolling_upgrade_versions.rs`,
//! Stage 3 `S60`).
//!
//! Demonstrates:
//! - Upgrading a stateful cluster service from `version = 1` to
//!   `#[protocol(..., version = 2, min_compatible_version = 1, codec = "raf_binary", remote)]`
//!   by appending a new variant (`PlaceBatchOrder`) while preserving `v1`
//!   variant names and wire layouts.
//! - Zero-downtime rolling upgrade:
//!   1. A legacy `v1` client node looks up and invokes the upgraded `v2` server.
//!   2. An upgraded `v2` client node invokes the new `v2`-only `PlaceBatchOrder`
//!      on the exact same exported `v2` actor.
//!   3. A `v3` server (`min_compatible_version = 2`) deterministically rejects
//!      an outdated `v1` client with `ErrorCode::ProtocolMismatch`.
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,remote" --example remoting_06_rolling_upgrade_versions
//! ```

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;

/// Shared `v1` wire payload types (`raf_binary`).
#[derive(Clone, Debug, WireCodec)]
pub struct PlaceOrder {
    pub sku: String,
    pub qty: u32,
}

#[derive(Clone, Debug, WireCodec)]
pub struct QueryTotalUnits;

/// New `v2` batch payload added in `version = 2`.
#[derive(Clone, Debug, WireCodec)]
pub struct PlaceBatchOrder {
    pub items: Vec<PlaceOrder>,
}

mod v1 {
    use raf::prelude::*;

    use super::{PlaceOrder, QueryTotalUnits};

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "example.remoting.rolling_order_service",
        version = 1,
        codec = "raf_binary",
        remote
    )]
    pub enum OrderProto {
        #[request(reply = u64)]
        PlaceOrder(PlaceOrder),
        #[request(reply = u64)]
        TotalUnits(QueryTotalUnits),
    }
}

mod v2 {
    use raf::prelude::*;

    use super::{PlaceBatchOrder, PlaceOrder, QueryTotalUnits};

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "example.remoting.rolling_order_service",
        version = 2,
        min_compatible_version = 1,
        codec = "raf_binary",
        remote
    )]
    pub enum OrderProto {
        #[request(reply = u64)]
        PlaceOrder(PlaceOrder),
        #[request(reply = u64)]
        TotalUnits(QueryTotalUnits),
        #[request(reply = u64)]
        PlaceBatchOrder(PlaceBatchOrder),
    }

    pub struct OrderServiceConfig {
        pub initial_units: u64,
    }

    pub struct OrderServiceV2Actor {
        total_units: u64,
    }

    impl OrderServiceV2Actor {
        #[inline]
        pub const fn new(cfg: OrderServiceConfig) -> Self {
            Self {
                total_units: cfg.initial_units,
            }
        }
    }

    impl Actor for OrderServiceV2Actor {
        type Protocol = OrderProto;
    }

    impl OrderProtoHandler for OrderServiceV2Actor {
        fn handle_place_order(&mut self, _ctx: &mut Context<Self>, req: PlaceOrder) -> u64 {
            self.total_units += u64::from(req.qty);
            self.total_units
        }

        fn handle_total_units(&mut self, _ctx: &mut Context<Self>, _req: QueryTotalUnits) -> u64 {
            self.total_units
        }

        fn handle_place_batch_order(
            &mut self,
            _ctx: &mut Context<Self>,
            batch: PlaceBatchOrder,
        ) -> u64 {
            let added: u64 = batch.items.iter().map(|i| u64::from(i.qty)).sum();
            self.total_units += added;
            self.total_units
        }
    }
}

mod v3_strict {
    use raf::prelude::*;

    use super::{PlaceBatchOrder, PlaceOrder, QueryTotalUnits};

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "example.remoting.rolling_order_service",
        version = 3,
        min_compatible_version = 2,
        codec = "raf_binary",
        remote
    )]
    pub enum OrderProto {
        #[request(reply = u64)]
        PlaceOrder(PlaceOrder),
        #[request(reply = u64)]
        TotalUnits(QueryTotalUnits),
        #[request(reply = u64)]
        PlaceBatchOrder(PlaceBatchOrder),
    }

    pub struct OrderServiceV3Actor;

    impl Actor for OrderServiceV3Actor {
        type Protocol = OrderProto;
    }

    impl OrderProtoHandler for OrderServiceV3Actor {
        fn handle_place_order(&mut self, _ctx: &mut Context<Self>, req: PlaceOrder) -> u64 {
            u64::from(req.qty)
        }

        fn handle_total_units(&mut self, _ctx: &mut Context<Self>, _req: QueryTotalUnits) -> u64 {
            0
        }

        fn handle_place_batch_order(
            &mut self,
            _ctx: &mut Context<Self>,
            batch: PlaceBatchOrder,
        ) -> u64 {
            batch.items.iter().map(|i| u64::from(i.qty)).sum()
        }
    }
}

fn upgrade_node_cfg(name: &str) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0xE306),
        ..ActorSystemConfig::default()
    }
}

#[tokio::main]
async fn main() {
    assert_eq!(v2::OrderProto::PROTOCOL_VERSION, ProtocolVersion::new(2));
    assert_eq!(
        v2::OrderProto::MIN_COMPATIBLE_VERSION,
        ProtocolVersion::new(1)
    );

    let server_v2_node = ActorSystem::new(upgrade_node_cfg("server-v2")).unwrap();
    let server_v3_node = ActorSystem::new(upgrade_node_cfg("server-v3")).unwrap();
    let client_v1_node = ActorSystem::new(upgrade_node_cfg("client-v1")).unwrap();
    let client_v2_node = ActorSystem::new(upgrade_node_cfg("client-v2")).unwrap();

    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    // Deploy upgraded v2 server (accepting protocol versions in `1..=2`).
    let ep_v2 = server_v2_node
        .open(ListenConfig::tcp(loop_addr))
        .await
        .unwrap();
    let svc_v2 = server_v2_node
        .spawn_ready(v2::OrderServiceV2Actor::new(v2::OrderServiceConfig {
            initial_units: 0,
        }))
        .await
        .unwrap();
    server_v2_node
        .publish_named("orders", svc_v2, ep_v2)
        .await
        .unwrap();

    // 1. Legacy v1 client connects to v2 server and places an order seamlessly!
    let orders_as_v1 = client_v1_node
        .remote_lookup::<v1::OrderProto>(ConnectConfig::tcp(ep_v2.addr), "orders")
        .await
        .expect("v1 client compatible with v2 server (min_compatible_version = 1)");
    let after_v1 = client_v1_node
        .async_client()
        .mail(PlaceOrder {
            sku: "RAF-CORE".to_owned(),
            qty: 3,
        })
        .request(&orders_as_v1, Duration::from_secs(5))
        .await
        .expect("v1 PlaceOrder on v2 server");
    assert_eq!(after_v1, 3);
    println!("[client-v1 -> server-v2] legacy v1 RPC succeeded: total_units={after_v1}");

    // 2. Upgraded v2 client calls the new `PlaceBatchOrder` variant on the same v2 server!
    let orders_as_v2 = client_v2_node
        .remote_lookup::<v2::OrderProto>(ConnectConfig::tcp(ep_v2.addr), "orders")
        .await
        .expect("v2 client lookup on v2 server");
    let after_v2_batch = client_v2_node
        .async_client()
        .mail(PlaceBatchOrder {
            items: vec![
                PlaceOrder {
                    sku: "RAF-IO".to_owned(),
                    qty: 4,
                },
                PlaceOrder {
                    sku: "RAF-TLS".to_owned(),
                    qty: 5,
                },
            ],
        })
        .request(&orders_as_v2, Duration::from_secs(5))
        .await
        .expect("v2 PlaceBatchOrder on v2 server");
    assert_eq!(after_v2_batch, 12);
    println!("[client-v2 -> server-v2] new v2 batch RPC succeeded: total_units={after_v2_batch}");

    // 3. v3 server (`min_compatible_version = 2`) rejects legacy v1 client with `ProtocolMismatch`!
    let ep_v3 = server_v3_node
        .open(ListenConfig::tcp(loop_addr))
        .await
        .unwrap();
    let svc_v3 = server_v3_node
        .spawn_ready(v3_strict::OrderServiceV3Actor)
        .await
        .unwrap();
    server_v3_node
        .publish_named("orders", svc_v3, ep_v3)
        .await
        .unwrap();

    let v1_to_v3_err = client_v1_node
        .remote_lookup::<v1::OrderProto>(ConnectConfig::tcp(ep_v3.addr), "orders")
        .await
        .expect_err("v3 server (min_compatible_version=2) must reject v1 client");
    assert_eq!(v1_to_v3_err.code, ErrorCode::ProtocolMismatch);
    println!("[client-v1 -> server-v3] out-of-window version rejected: {v1_to_v3_err}");

    client_v1_node.shutdown().await.unwrap();
    client_v2_node.shutdown().await.unwrap();
    server_v2_node.shutdown().await.unwrap();
    server_v3_node.shutdown().await.unwrap();
}
