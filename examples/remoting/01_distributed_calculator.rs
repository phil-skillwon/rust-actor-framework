#![forbid(unsafe_code)]

//! Self-contained two-node distributed calculator using handwritten binary
//! `#[derive(WireCodec)]` (`codec = "raf_binary"`)
//! (`examples/remoting/01_distributed_calculator.rs`).
//!
//! Demonstrates:
//! - Zero-Serde `#[derive(WireCodec)]` + `#[protocol(..., codec = "raf_binary", remote)]`.
//! - Opening an ephemeral loopback TCP listener (`127.0.0.1:0`), publishing an
//!   actor both as the default endpoint actor (`publish`) and by name (`publish_named`).
//! - Remote discovery via `remote_actor` and `remote_lookup`, typed RPC calls,
//!   and dynamic export revocation via `unpublish` (`RequestError::ActorUnpublished`).
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,remote" --example remoting_01_distributed_calculator
//! ```

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, WireCodec)]
enum CalcError {
    DivisionByZero,
}

#[derive(Clone, Debug, WireCodec)]
struct AddReq {
    lhs: i64,
    rhs: i64,
}

#[derive(Clone, Debug, WireCodec)]
struct DivReq {
    lhs: i64,
    rhs: i64,
}

#[derive(Clone, Debug, WireCodec)]
struct AddBias {
    delta: i64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.distributed_calculator",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum DistributedCalcProto {
    #[request(reply = i64)]
    Add(AddReq),
    #[request(reply = Result<i64, CalcError>)]
    Divide(DivReq),
    AdjustBias(AddBias),
}

struct CalcServiceConfig {
    initial_bias: i64,
}

struct CalcServiceActor {
    bias: i64,
}

impl CalcServiceActor {
    #[inline]
    const fn new(cfg: CalcServiceConfig) -> Self {
        Self {
            bias: cfg.initial_bias,
        }
    }
}

impl Actor for CalcServiceActor {
    type Protocol = DistributedCalcProto;
}

impl DistributedCalcProtoHandler for CalcServiceActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, op: AddReq) -> i64 {
        op.lhs + op.rhs + self.bias
    }

    fn handle_divide(&mut self, _ctx: &mut Context<Self>, op: DivReq) -> Result<i64, CalcError> {
        if op.rhs == 0 {
            return Err(CalcError::DivisionByZero);
        }
        Ok((op.lhs / op.rhs) + self.bias)
    }

    fn handle_adjust_bias(&mut self, _ctx: &mut Context<Self>, msg: AddBias) {
        self.bias += msg.delta;
    }
}

fn node_config(name: &str) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0xE301),
        ..ActorSystemConfig::default()
    }
}

#[tokio::main]
async fn main() {
    let server_sys = ActorSystem::new(node_config("calc-server")).expect("create server node");
    let client_sys = ActorSystem::new(node_config("calc-client")).expect("create client node");

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let ep = server_sys
        .open(ListenConfig::tcp(bind_addr))
        .await
        .expect("open server listener");

    let calc = server_sys
        .spawn_ready(CalcServiceActor::new(CalcServiceConfig { initial_bias: 0 }))
        .await
        .expect("spawn CalcServiceActor");

    server_sys
        .publish(calc.clone(), ep)
        .await
        .expect("publish default slot");
    server_sys
        .publish_named("calculator.v1", calc.clone(), ep)
        .await
        .expect("publish named slot");

    // Client discovers the remote actor by name over TCP.
    let remote_calc = client_sys
        .remote_lookup::<DistributedCalcProto>(ConnectConfig::tcp(ep.addr), "calculator.v1")
        .await
        .expect("remote_lookup calculator.v1");

    // Default-slot lookup over the multiplexed connection resolves the same canonical proxy!
    let default_calc = client_sys
        .remote_actor::<DistributedCalcProto>(ConnectConfig::tcp(ep.addr))
        .await
        .expect("remote_actor default slot");
    assert_eq!(remote_calc.addr(), default_calc.addr());

    let client = client_sys.async_client();
    let sum = client
        .mail(AddReq { lhs: 19, rhs: 23 })
        .request(&remote_calc, Duration::from_secs(5))
        .await
        .expect("remote Add RPC");
    assert_eq!(sum, 42);

    // One-way update followed by RPC on the same ordered connection preserves FIFO causality.
    client
        .mail(AddBias { delta: 10 })
        .send(&remote_calc)
        .expect("remote one-way AdjustBias");

    let quot = client
        .mail(DivReq { lhs: 100, rhs: 4 })
        .request(&remote_calc, Duration::from_secs(5))
        .await
        .expect("remote Divide RPC");
    assert_eq!(quot, Ok(35));

    let div_zero = client
        .mail(DivReq { lhs: 100, rhs: 0 })
        .request(&remote_calc, Duration::from_secs(5))
        .await
        .expect("remote Divide domain error");
    assert_eq!(div_zero, Err(CalcError::DivisionByZero));
    println!("[client] verified remote Add={sum}, Divide={quot:?}, DivZero={div_zero:?}");

    // Unpublishing revokes remote access while keeping the local actor alive.
    server_sys.unpublish(&calc).expect("unpublish calc");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let res = client
            .mail(AddReq { lhs: 1, rhs: 1 })
            .request(&remote_calc, Duration::from_secs(2))
            .await;
        if matches!(
            res,
            Err(RequestError::ActorUnpublished)
                | Err(RequestError::Failed(ActorError {
                    code: ErrorCode::ActorUnpublished,
                    ..
                }))
        ) {
            println!("[client] post-unpublish call cleanly rejected: {res:?}");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "unpublish propagation timed out"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    client_sys.shutdown().await.expect("shutdown client node");
    server_sys.shutdown().await.expect("shutdown server node");
}
