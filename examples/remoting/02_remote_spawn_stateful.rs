#![forbid(unsafe_code)]

//! Remote factory registration (`FactoryRegistry`) and stateful A+ `remote_spawn`
//! (`examples/remoting/02_remote_spawn_stateful.rs`).
//!
//! Demonstrates:
//! - Reusing the exact same `AccumulatorConfig + AccumulatorActor::new(cfg)`
//!   pattern for both local spawning and cross-node `remote_spawn` by
//!   implementing `SpawnArgs` (`CodecId::RAF_BINARY`) on `AccumulatorConfig`!
//! - Registering both an event-based factory (`register_factory` +
//!   `FactoryOptions::event()`) and a dedicated OS-thread blocking factory
//!   (`register_blocking_factory` + `FactoryOptions::blocking()`).
//! - Verified `on_start` readiness before `remote_spawn` returns the `ActorRef`.
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,remote" --example remoting_02_remote_spawn_stateful
//! ```

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug, WireCodec)]
struct AddValue(i64);

#[derive(Clone, Debug, WireCodec)]
struct ReadState;

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.remote_spawn.accumulator",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum AccumulatorProto {
    #[request(reply = i64)]
    Add(AddValue),
    #[request(reply = (String, i64))]
    Inspect(ReadState),
}

/// Shared configuration struct used identically for local `spawn_ready` and
/// cross-node `remote_spawn` (`SpawnArgs` over `RAF_BINARY`).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, WireCodec)]
struct AccumulatorConfig {
    label: String,
    initial_value: i64,
    step_multiplier: i64,
}

impl SpawnArgs for AccumulatorConfig {
    const ARGS_PROTOCOL_ID: ProtocolId =
        stable_protocol_id("example.remoting.remote_spawn.accumulator_config");
    const ARGS_CODEC_ID: CodecId = CodecId::RAF_BINARY;

    fn encode_spawn_args(
        &self,
        dst: &mut bytes::BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        self.wire_encode(dst, ctx)
    }

    fn decode_spawn_args(src: &mut &[u8], ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
        Self::wire_decode(src, ctx)
    }
}

struct AccumulatorActor {
    label: String,
    value: i64,
    step_multiplier: i64,
}

impl AccumulatorActor {
    #[inline]
    fn new(cfg: AccumulatorConfig) -> Self {
        Self {
            label: cfg.label,
            value: cfg.initial_value,
            step_multiplier: cfg.step_multiplier,
        }
    }
}

impl Actor for AccumulatorActor {
    type Protocol = AccumulatorProto;

    async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
        if self.step_multiplier == 0 {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "step_multiplier cannot be zero",
            ));
        }
        Ok(())
    }
}

impl AccumulatorProtoHandler for AccumulatorActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddValue) -> i64 {
        self.value += msg.0 * self.step_multiplier;
        self.value
    }

    fn handle_inspect(&mut self, _ctx: &mut Context<Self>, _req: ReadState) -> (String, i64) {
        (self.label.clone(), self.value)
    }
}

// ── Blocking Remote Factory Worker ───────────────────────────────────────────

#[derive(Clone, Debug, WireCodec)]
struct ScaleJob(i64);

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.remote_spawn.blocking_scaler",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum ScalerProto {
    #[request(reply = i64)]
    Scale(ScaleJob),
}

struct ScalerConfig {
    factor: i64,
}

struct BlockingScaler {
    factor: i64,
}

impl BlockingScaler {
    #[inline]
    fn new(cfg: ScalerConfig) -> Self {
        Self { factor: cfg.factor }
    }
}

impl BlockingActor for BlockingScaler {
    type Protocol = ScalerProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Message(ScalerProtoBlockingMessage::Scale(job, promise)) => {
                    promise.deliver(job.0 * self.factor);
                }
                BlockingEvent::Stop(_) => break,
                _ => {}
            }
        }
    }
}

fn make_node(name: &str) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0xE302),
        ..ActorSystemConfig::default()
    }
}

#[tokio::main]
async fn main() {
    let worker_node = ActorSystem::new(make_node("spawn-host")).expect("create worker node");
    let driver_node = ActorSystem::new(make_node("spawn-driver")).expect("create driver node");

    let ep = worker_node
        .open(ListenConfig::tcp(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            0,
        )))
        .await
        .expect("open worker listener");

    // 1. Register stateful event-based actor factory using `AccumulatorConfig`.
    worker_node
        .register_factory(
            "accumulator",
            |cfg: AccumulatorConfig| Ok(AccumulatorActor::new(cfg)),
            FactoryOptions::event().with_mailbox_capacity(128),
        )
        .expect("register event factory");

    // 2. Register dedicated OS-thread blocking actor factory.
    worker_node
        .register_blocking_factory(
            "blocking_scaler",
            |factor: i64| Ok(BlockingScaler::new(ScalerConfig { factor })),
            FactoryOptions::blocking(),
        )
        .expect("register blocking factory");

    // Remotely spawn a configured `AccumulatorActor` on `worker_node`!
    let acc_ref = driver_node
        .remote_spawn::<AccumulatorConfig, AccumulatorProto>(
            ConnectConfig::tcp(ep.addr),
            "accumulator",
            AccumulatorConfig {
                label: "tenant-alpha".to_owned(),
                initial_value: 100,
                step_multiplier: 5,
            },
            Duration::from_secs(5),
        )
        .await
        .expect("remote_spawn accumulator");

    let client = driver_node.async_client();
    let updated = client
        .mail(AddValue(8))
        .request(&acc_ref, Duration::from_secs(5))
        .await
        .expect("remote Add(8)");
    assert_eq!(updated, 140);

    let (label, total) = client
        .mail(ReadState)
        .request(&acc_ref, Duration::from_secs(5))
        .await
        .expect("remote Inspect");
    assert_eq!(label, "tenant-alpha");
    assert_eq!(total, 140);
    println!("[driver] remote_spawn event actor `{label}` total = {total}");

    // Verify `on_start` validation failure propagates back cleanly to caller!
    let bad_err = driver_node
        .remote_spawn::<AccumulatorConfig, AccumulatorProto>(
            worker_node.node_id(),
            "accumulator",
            AccumulatorConfig {
                label: "invalid".to_owned(),
                initial_value: 0,
                step_multiplier: 0,
            },
            Duration::from_secs(5),
        )
        .await
        .expect_err("expected on_start InvalidArgument rejection");
    assert_eq!(bad_err.code, ErrorCode::InvalidArgument);

    // Remotely spawn the `BlockingActor` on `worker_node` reusing its `NodeId`!
    let scaler_ref = driver_node
        .remote_spawn::<i64, ScalerProto>(
            worker_node.node_id(),
            "blocking_scaler",
            7_i64,
            Duration::from_secs(5),
        )
        .await
        .expect("remote_spawn blocking_scaler");
    let scaled = client
        .mail(ScaleJob(6))
        .request(&scaler_ref, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(scaled, 42);
    println!("[driver] remote_spawn blocking actor computed 6 * 7 = {scaled}");

    driver_node.shutdown().await.expect("shutdown driver node");
    worker_node.shutdown().await.expect("shutdown worker node");
}
