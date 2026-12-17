#![cfg(all(
    feature = "macros",
    feature = "remote",
    feature = "io",
    feature = "test-util"
))]

//! Stage 3 (`v0.3.0`) end-to-end integration & Round-3 regression test suite:
//! - `S57`: `TestActorHarness<A>` deterministic single-actor step driver.
//! - `S58` (`S3P-01`..`S3P-15`): Mixed batch dispatch, segmented broadcast,
//!   byte-aware `WriteQueueFull` backpressure, secondary peer indexes, and
//!   zero-allocation DNS host peer cache reuse.
//! - `S59`: Opt-In `FrameKind::ReservedRouted (0xFF)` multi-hop indirect relay
//!   routing (`remote_lookup`, `OneWay`, `Request`, `monitor`, `remote_spawn`,
//!   `hop_ttl` exhaustion bounce, relay-disconnect `NoRouteToReceivingNode`,
//!   and strict open-relay rejection when `allow_indirect_routing == false`).
//! - `S60`: `min_compatible_version` rolling-upgrade version negotiation +
//!   custom `RemoteProtocol::decode_variant_for_version` migration adapter.
//! - `S62`: `ActorSystem::{is_actor_alive, wait_actor_done}` for local actors
//!   and remote proxies.
//! - `R3-BUG-01..08` & closed-queue pointer-untagging regressions.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use raf::Multicaster;
use raf::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
use raf::io::{TcpClient, TcpConnConfig, TcpConnEvent, TcpWriterHandle};
use raf::prelude::*;
use raf::test_util::{TestActorHarness, TestSystem};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

// ── 1. S57: TestActorHarness<A> Deterministic Single-Actor Testing ──────────

#[derive(Clone, Debug)]
struct AddPoints(i64);

#[derive(Clone, Debug)]
struct TickBonus;

#[derive(Clone, Debug)]
struct ReadPoints;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.harness_counter", version = 1)]
enum HarnessCounterProto {
    Add(AddPoints),
    Bonus(TickBonus),
    #[request(reply = i64)]
    Read(ReadPoints),
}

struct HarnessCounterActor {
    points: i64,
    exited_cleanly: Arc<AtomicBool>,
}

impl Actor for HarnessCounterActor {
    type Protocol = HarnessCounterProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        self.points += 10;
        let _ = ctx
            .mail(TickBonus)
            .delay(Duration::from_secs(5))
            .send(&ctx.self_ref());
        Ok(())
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        if matches!(reason, ExitReason::Normal | ExitReason::UserShutdown) {
            self.exited_cleanly.store(true, Ordering::Release);
        }
    }
}

impl HarnessCounterProtoHandler for HarnessCounterActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddPoints) {
        self.points += msg.0;
    }

    fn handle_bonus(&mut self, _ctx: &mut Context<Self>, _msg: TickBonus) {
        self.points += 100;
    }

    fn handle_read(&mut self, _ctx: &mut Context<Self>, _req: ReadPoints) -> i64 {
        self.points
    }
}

#[test]
fn s57_test_actor_harness_drives_messages_and_mock_clock_timers() {
    let test_sys = TestSystem::new();
    let exited_flag = Arc::new(AtomicBool::new(false));
    let mut harness = TestActorHarness::start(
        &test_sys,
        HarnessCounterActor {
            points: 0,
            exited_cleanly: Arc::clone(&exited_flag),
        },
    )
    .expect("start TestActorHarness");

    // `on_start` already ran synchronously inside `TestActorHarness::start`.
    assert_eq!(harness.actor().points, 10);

    harness.push(AddPoints(25)).expect("push AddPoints");
    assert_eq!(harness.actor().points, 10);
    assert!(harness.step_one());
    assert_eq!(harness.actor().points, 35);

    // Advancing 4s must NOT fire the 5s timer yet; advancing +1s fires `TickBonus`!
    assert_eq!(harness.advance_and_drain(Duration::from_secs(4), 16), 0);
    assert_eq!(harness.actor().points, 35);

    let steps = harness.advance_and_drain(Duration::from_secs(1), 16);
    assert_eq!(steps, 1);
    assert_eq!(harness.actor().points, 135);

    let exit_reason = harness.stop(ExitReason::Normal);
    assert_eq!(exit_reason, ExitReason::Normal);
    assert!(exited_flag.load(Ordering::Acquire));
}

// ── 2. R3-BUG-08: Mutually Recursive Struct <-> Box<Enum> WireCodec ─────────

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
struct RecursiveNode {
    label: String,
    branch: Box<RecursiveBranch>,
}

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
enum RecursiveBranch {
    Leaf(u64),
    Nested(RecursiveNode),
}

#[tokio::test]
async fn r3_bug_08_mutually_recursive_struct_and_boxed_enum_wire_codec_roundtrip() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let tree = RecursiveNode {
        label: "root".to_owned(),
        branch: Box::new(RecursiveBranch::Nested(RecursiveNode {
            label: "child".to_owned(),
            branch: Box::new(RecursiveBranch::Leaf(42)),
        })),
    };

    assert!(tree.wire_size_hint() > 0);
    let mut buf = BytesMut::with_capacity(tree.wire_size_hint());
    let mut enc = EncodeCtx::new(&sys);
    tree.wire_encode(&mut buf, &mut enc).unwrap();

    let mut slice: &[u8] = &buf;
    let mut dec = DecodeCtx::new(&sys);
    let decoded = RecursiveNode::wire_decode(&mut slice, &mut dec).unwrap();
    assert!(slice.is_empty());
    assert_eq!(decoded, tree);

    sys.shutdown().await.unwrap();
}

// ── 3. S59: Opt-In ReservedRouted (0xFF) Multi-Hop Star Topology ────────────

#[derive(Clone, Debug, WireCodec)]
struct StarPush(i64);

#[derive(Clone, Debug, WireCodec)]
struct StarQuery;

#[derive(Clone, Debug, WireCodec)]
struct StarStop;

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.star_routed_service",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum StarProto {
    Push(StarPush),
    #[request(reply = i64)]
    Query(StarQuery),
    Stop(StarStop),
}

struct StarActor {
    acc: i64,
}

impl Actor for StarActor {
    type Protocol = StarProto;
}

impl StarProtoHandler for StarActor {
    fn handle_push(&mut self, _ctx: &mut Context<Self>, msg: StarPush) {
        self.acc += msg.0;
    }

    fn handle_query(&mut self, _ctx: &mut Context<Self>, _req: StarQuery) -> i64 {
        self.acc
    }

    fn handle_stop(&mut self, ctx: &mut Context<Self>, _msg: StarStop) {
        ctx.quit(ExitReason::Normal);
    }
}

fn star_cfg(name: &str, allow_routing: bool, max_hops: u8) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0x5903),
        allow_indirect_routing: allow_routing,
        max_route_hops: max_hops,
        ..ActorSystemConfig::default()
    }
}

#[tokio::test]
async fn s59_multi_hop_routed_lookup_rpc_spawn_monitor_ttl_bounce_and_relay_down() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    // 0. Disabled `allow_indirect_routing` MUST reject `add_route`!
    let disabled_node = ActorSystem::new(star_cfg("disabled", false, 4)).unwrap();
    assert_eq!(
        disabled_node
            .add_route(NodeId::new(9001), NodeId::new(9002))
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    disabled_node.shutdown().await.unwrap();

    // 1. Star topology: Node A <-> Relay B <-> Node C (ZERO direct A <-> C connection!).
    let node_c = ActorSystem::new(star_cfg("node-c", true, 4)).unwrap();
    let relay_b = ActorSystem::new(star_cfg("relay-b", true, 4)).unwrap();
    let node_a = ActorSystem::new(star_cfg("node-a", true, 4)).unwrap();

    let ep_c = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let actor_c = node_c.spawn_ready(StarActor { acc: 10 }).await.unwrap();
    node_c
        .publish_named("star_svc", actor_c.clone(), ep_c)
        .await
        .unwrap();
    node_c
        .register_factory(
            "star_factory",
            |(base,): (i64,)| Ok(StarActor { acc: base }),
            FactoryOptions::default(),
        )
        .unwrap();

    let ep_b = relay_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    relay_b
        .connect(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    node_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();

    node_a
        .add_route(node_c.node_id(), relay_b.node_id())
        .unwrap();
    node_c
        .add_route(node_a.node_id(), relay_b.node_id())
        .unwrap();

    // `remote_lookup` over 2 hops without opening any direct A <-> C connection!
    let proxy = node_a
        .remote_lookup::<StarProto>(node_c.node_id(), "star_svc")
        .await
        .expect("multi-hop remote_lookup");
    assert_eq!(node_a.active_connection_count(), 1);
    assert!(node_a.is_actor_alive(proxy.addr()));

    let cli_a = node_a.async_client();
    cli_a.mail(StarPush(15)).send(&proxy).unwrap();
    cli_a.mail(StarPush(25)).send(&proxy).unwrap();
    let sum = cli_a
        .mail(StarQuery)
        .request(&proxy, Duration::from_secs(3))
        .await
        .expect("multi-hop request/response");
    assert_eq!(sum, 50);

    // Multi-hop A+ `remote_spawn` over `ReservedRouted (0xFF)`!
    let spawned_proxy = node_a
        .remote_spawn::<(i64,), StarProto>(
            node_c.node_id(),
            "star_factory",
            (700,),
            Duration::from_secs(3),
        )
        .await
        .expect("multi-hop remote_spawn");
    assert_eq!(node_a.active_connection_count(), 1);
    let spawned_val = cli_a
        .mail(StarQuery)
        .request(&spawned_proxy, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(spawned_val, 700);

    // Multi-hop `monitor` + `wait_actor_done`: stopping `spawned_proxy` delivers `ProxyDown`!
    let mon_id = cli_a.monitor(&spawned_proxy);
    cli_a.mail(StarStop).send(&spawned_proxy).unwrap();
    let down = tokio::time::timeout(Duration::from_secs(3), cli_a.wait_down(mon_id))
        .await
        .expect("ProxyDown routed across Relay B")
        .unwrap();
    assert_eq!(down.monitor_id, mon_id);
    assert_eq!(down.source, spawned_proxy.addr());
    node_a.wait_actor_done(spawned_proxy.addr()).await;
    assert!(!node_a.is_actor_alive(spawned_proxy.addr()));

    // TTL=1 exhaustion test: a node configured with `max_route_hops = 1` cannot cross 2 hops
    // and receives an immediate `NoRouteToReceivingNode` bounce from Relay B!
    let ttl1_node = ActorSystem::new(star_cfg("ttl1-node", true, 1)).unwrap();
    ttl1_node
        .connect(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();
    ttl1_node
        .add_route(node_c.node_id(), relay_b.node_id())
        .unwrap();
    let ttl_err = ttl1_node
        .remote_lookup::<StarProto>(node_c.node_id(), "star_svc")
        .await
        .unwrap_err();
    assert_eq!(ttl_err.code, ErrorCode::NoRouteToReceivingNode);
    ttl1_node.shutdown().await.unwrap();

    // Relay disconnect: shutting down Relay B fires `NodeDown(NoRouteToReceivingNode)` for Node C on Node A!
    let node_mon = cli_a.monitor_node(node_c.node_id());
    relay_b.shutdown().await.unwrap();
    let nd = tokio::time::timeout(Duration::from_secs(3), cli_a.wait_node_down(node_mon))
        .await
        .expect("NodeDown delivered on Relay B disconnect")
        .unwrap();
    assert_eq!(nd.node_id, node_c.node_id());
    assert_eq!(nd.error.code, ErrorCode::NoRouteToReceivingNode);

    node_a.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

// ── 4. S60: Rolling Upgrade `min_compatible_version` + Custom Migration ─────

#[derive(Clone, Debug, WireCodec)]
struct PingV1 {
    val: u32,
}

#[derive(Clone, Debug, WireCodec)]
struct PingV2Batch {
    vals: Vec<u32>,
}

mod rolling_v1 {
    use super::PingV1;
    use raf::prelude::*;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "test.v03.rolling_compat",
        version = 1,
        codec = "raf_binary",
        remote
    )]
    pub enum CompatProto {
        #[request(reply = u32)]
        Single(PingV1),
    }
}

mod rolling_v2 {
    use super::{PingV1, PingV2Batch};
    use raf::prelude::*;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "test.v03.rolling_compat",
        version = 2,
        min_compatible_version = 1,
        codec = "raf_binary",
        remote
    )]
    pub enum CompatProto {
        #[request(reply = u32)]
        Single(PingV1),
        #[request(reply = u32)]
        Batch(PingV2Batch),
    }

    pub struct CompatV2Server;
    impl Actor for CompatV2Server {
        type Protocol = CompatProto;
    }
    impl CompatProtoHandler for CompatV2Server {
        fn handle_single(&mut self, _ctx: &mut Context<Self>, req: PingV1) -> u32 {
            req.val + 100
        }
        fn handle_batch(&mut self, _ctx: &mut Context<Self>, req: PingV2Batch) -> u32 {
            req.vals.iter().sum()
        }
    }
}

mod rolling_v3_strict {
    use super::{PingV1, PingV2Batch};
    use raf::prelude::*;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "test.v03.rolling_compat",
        version = 3,
        min_compatible_version = 2,
        codec = "raf_binary",
        remote
    )]
    pub enum CompatProto {
        #[request(reply = u32)]
        Single(PingV1),
        #[request(reply = u32)]
        Batch(PingV2Batch),
    }

    pub struct CompatV3Server;
    impl Actor for CompatV3Server {
        type Protocol = CompatProto;
    }
    impl CompatProtoHandler for CompatV3Server {
        fn handle_single(&mut self, _ctx: &mut Context<Self>, req: PingV1) -> u32 {
            req.val
        }
        fn handle_batch(&mut self, _ctx: &mut Context<Self>, req: PingV2Batch) -> u32 {
            req.vals.iter().sum()
        }
    }
}

/// Custom manual `RemoteProtocol::decode_variant_for_version` test:
/// `v1` wire payload carried only `u32`, while `v2` upgraded the payload in-place
/// to `(u32, String)` with a default `"migrated-from-v1"` tag for `incoming_version == 1`!
#[derive(Clone, Debug)]
enum CustomMigratedProto {
    Record(u32, String),
}

impl Protocol for CustomMigratedProto {
    const PROTOCOL_ID: ProtocolId = raf::protocol::stable_protocol_id("test.v03.custom_migrated");
    const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(2);
    const MIN_COMPATIBLE_VERSION: ProtocolVersion = ProtocolVersion::new(1);
    const CODEC_ID: CodecId = CodecId::RAF_BINARY;
    const WIRE_NAME: &'static str = "test.v03.custom_migrated";
    type BlockingMessage = Self;

    fn into_blocking_message(
        payload: raf::Payload<Self>,
        _reply_route: Option<raf::internal::RawReplyRoute>,
    ) -> Self::BlockingMessage {
        payload.as_ref().clone()
    }

    fn is_request_variant(&self) -> Option<bool> {
        Some(false)
    }

    fn encode_remote_variant(
        &self,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<VariantId, ActorError> {
        Self::encode_variant(self, dst, ctx)
    }
}

impl RemoteProtocol for CustomMigratedProto {
    fn encode_variant(
        msg: &Self,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<VariantId, ActorError> {
        match msg {
            Self::Record(code, tag) => {
                code.wire_encode(dst, ctx)?;
                tag.wire_encode(dst, ctx)?;
                Ok(VariantId::new(1))
            }
        }
    }

    fn decode_variant(
        variant_id: VariantId,
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self, ActorError> {
        if variant_id != VariantId::new(1) {
            return Err(ActorError::new(ErrorCode::ProtocolMismatch));
        }
        let code = u32::wire_decode(src, ctx)?;
        let tag = String::wire_decode(src, ctx)?;
        Ok(Self::Record(code, tag))
    }

    fn decode_variant_for_version(
        incoming_version: ProtocolVersion,
        variant_id: VariantId,
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self, ActorError> {
        if incoming_version == ProtocolVersion::new(1) && variant_id == VariantId::new(1) {
            let legacy_code = u32::wire_decode(src, ctx)?;
            return Ok(Self::Record(legacy_code, "migrated-from-v1".to_owned()));
        }
        Self::decode_variant(variant_id, src, ctx)
    }

    fn encode_reply_for_variant(
        _variant_id: VariantId,
        _reply: &dyn std::any::Any,
        _dst: &mut BytesMut,
        _ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        Err(ActorError::new(ErrorCode::ProtocolMismatch))
    }
}

#[tokio::test]
async fn s60_rolling_upgrade_min_compatible_version_and_custom_migration_adapter() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let cfg = || ActorSystemConfig {
        application_id: ApplicationId::new(0x6003),
        ..Default::default()
    };

    let srv_v2 = ActorSystem::new(cfg()).unwrap();
    let srv_v3 = ActorSystem::new(cfg()).unwrap();
    let cli_v1 = ActorSystem::new(cfg()).unwrap();
    let cli_v2 = ActorSystem::new(cfg()).unwrap();

    let ep_v2 = srv_v2.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let actor_v2 = srv_v2
        .spawn_ready(rolling_v2::CompatV2Server)
        .await
        .unwrap();
    srv_v2.publish_named("svc", actor_v2, ep_v2).await.unwrap();

    let ep_v3 = srv_v3.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let actor_v3 = srv_v3
        .spawn_ready(rolling_v3_strict::CompatV3Server)
        .await
        .unwrap();
    srv_v3.publish_named("svc", actor_v3, ep_v3).await.unwrap();

    // v1 -> v2 (`min_compatible_version = 1`) succeeds!
    let p_v1 = cli_v1
        .remote_lookup::<rolling_v1::CompatProto>(ConnectConfig::tcp(ep_v2.addr), "svc")
        .await
        .expect("v1 compatible with v2");
    let r1 = cli_v1
        .async_client()
        .mail(PingV1 { val: 7 })
        .request(&p_v1, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(r1, 107);

    // v2 -> v2 new `Batch` variant succeeds!
    let p_v2 = cli_v2
        .remote_lookup::<rolling_v2::CompatProto>(ConnectConfig::tcp(ep_v2.addr), "svc")
        .await
        .unwrap();
    let r2 = cli_v2
        .async_client()
        .mail(PingV2Batch {
            vals: vec![10, 20, 30],
        })
        .request(&p_v2, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(r2, 60);

    // v1 -> v3 (`min_compatible_version = 2`) is rejected with `ProtocolMismatch`!
    let err_v3 = cli_v1
        .remote_lookup::<rolling_v1::CompatProto>(ConnectConfig::tcp(ep_v3.addr), "svc")
        .await
        .unwrap_err();
    assert_eq!(err_v3.code, ErrorCode::ProtocolMismatch);

    // Custom `decode_variant_for_version` adapter migrates v1 4-byte payload into v2!
    let mut legacy_buf = BytesMut::new();
    let mut enc = EncodeCtx::new(&srv_v2);
    99u32.wire_encode(&mut legacy_buf, &mut enc).unwrap();
    let mut src: &[u8] = &legacy_buf;
    let mut dec = DecodeCtx::new(&srv_v2);
    let migrated = CustomMigratedProto::decode_variant_for_version(
        ProtocolVersion::new(1),
        VariantId::new(1),
        &mut src,
        &mut dec,
    )
    .unwrap();
    match migrated {
        CustomMigratedProto::Record(code, tag) => {
            assert_eq!(code, 99);
            assert_eq!(tag, "migrated-from-v1");
        }
    }

    cli_v1.shutdown().await.unwrap();
    cli_v2.shutdown().await.unwrap();
    srv_v2.shutdown().await.unwrap();
    srv_v3.shutdown().await.unwrap();
}

// ── 5. S3P-10 Segmented Broadcast + S3P-15 Host Reuse + R3-BUG-04 TCP Flush ──

#[derive(Clone, Debug, WireCodec)]
struct BigBroadcastBlob(Bytes);

#[derive(Clone, Debug, WireCodec)]
struct QueryBlobBytes;

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.segmented_bcast",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum SegBcastProto {
    #[broadcast]
    Blob(BigBroadcastBlob),
    #[request(reply = u64)]
    CountBytes(QueryBlobBytes),
}

struct SegBcastSub {
    received_bytes: u64,
}

impl Actor for SegBcastSub {
    type Protocol = SegBcastProto;
}

impl SegBcastProtoHandler for SegBcastSub {
    fn handle_blob(&mut self, _ctx: &mut Context<Self>, msg: &BigBroadcastBlob) {
        self.received_bytes += msg.0.len() as u64;
    }

    fn handle_count_bytes(&mut self, _ctx: &mut Context<Self>, _req: QueryBlobBytes) -> u64 {
        self.received_bytes
    }
}

#[tokio::test]
async fn s3p10_segmented_vectored_broadcast_and_s3p15_zero_alloc_host_reuse() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let cfg = || ActorSystemConfig {
        application_id: ApplicationId::new(0x3105),
        ..Default::default()
    };
    let pub_node = ActorSystem::new(cfg()).unwrap();
    let sub1_node = ActorSystem::new(cfg()).unwrap();
    let sub2_node = ActorSystem::new(cfg()).unwrap();

    let ep1 = sub1_node.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let ep2 = sub2_node.open(ListenConfig::tcp(loop_addr)).await.unwrap();

    let s1 = sub1_node
        .spawn_ready(SegBcastSub { received_bytes: 0 })
        .await
        .unwrap();
    let s2 = sub2_node
        .spawn_ready(SegBcastSub { received_bytes: 0 })
        .await
        .unwrap();
    sub1_node.publish_named("sub", s1, ep1).await.unwrap();
    sub2_node.publish_named("sub", s2, ep2).await.unwrap();

    // Connect via hostname `"localhost"` and verify uppercase + trailing dot `"LOCALHOST."`
    // reuses the existing peer connection without opening a duplicate socket (`S3P-15`)!
    let p1 = pub_node
        .remote_lookup::<SegBcastProto>(("localhost", ep1.addr.port()), "sub")
        .await
        .unwrap();
    let p1_reused = pub_node
        .remote_lookup::<SegBcastProto>(("LOCALHOST.", ep1.addr.port()), "sub")
        .await
        .unwrap();
    assert_eq!(p1.addr(), p1_reused.addr());
    assert_eq!(pub_node.active_connection_count(), 1);

    let p2 = pub_node
        .remote_lookup::<SegBcastProto>(ep2, "sub")
        .await
        .unwrap();

    let mut group = Multicaster::<SegBcastProto>::new();
    assert!(group.subscribe(p1.clone()));
    assert!(group.subscribe(p2.clone()));

    // Broadcast a 16 KiB payload (`>= 1024` B `SEGMENTED_BROADCAST_THRESHOLD`) 4 times!
    let payload = Bytes::from(vec![0x7Eu8; 16 * 1024]);
    for _ in 0..4 {
        let report = group.push(Arc::new(SegBcastProto::Blob(BigBroadcastBlob(
            payload.clone(),
        ))));
        assert_eq!(report.accepted, 2);
    }

    let cli = pub_node.async_client();
    assert_eq!(
        cli.mail(QueryBlobBytes)
            .request(&p1, Duration::from_secs(3))
            .await
            .unwrap(),
        64 * 1024
    );
    assert_eq!(
        cli.mail(QueryBlobBytes)
            .request(&p2, Duration::from_secs(3))
            .await
            .unwrap(),
        64 * 1024
    );

    pub_node.shutdown().await.unwrap();
    sub1_node.shutdown().await.unwrap();
    sub2_node.shutdown().await.unwrap();
}

#[derive(Clone, Debug)]
struct BindWriter(TcpWriterHandle);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.io_exit_flush", version = 1)]
enum IoFlushProto {
    Bind(BindWriter),
    Tcp(TcpConnEvent),
}

struct WriteAndStopIoActor {
    writer: Option<TcpWriterHandle>,
    bound_ready: Arc<tokio::sync::Notify>,
}

impl Actor for WriteAndStopIoActor {
    type Protocol = IoFlushProto;
}

impl IoFlushProtoHandler for WriteAndStopIoActor {
    fn handle_bind(&mut self, _ctx: &mut Context<Self>, msg: BindWriter) {
        self.writer = Some(msg.0);
        self.bound_ready.notify_one();
    }

    fn handle_tcp(&mut self, ctx: &mut Context<Self>, ev: TcpConnEvent) {
        if let TcpConnEvent::Data { data, .. } = ev
            && data.as_ref() == b"PING\n"
            && let Some(w) = self.writer.take()
        {
            // Enqueue response and immediately quit (`ExitReason::Normal`)!
            // `R3-BUG-04` guarantees `retire_writes_on_local_exit` flushes `"PONG\n"`
            // onto the TCP socket instead of aborting the writer!
            let _ = w.try_write(Bytes::from_static(b"PONG\n"));
            drop(w);
            ctx.quit(ExitReason::Normal);
        }
    }
}

#[tokio::test]
async fn r3_bug_04_tcp_io_flushes_queued_response_on_normal_actor_exit() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bound_ready = Arc::new(tokio::sync::Notify::new());
    let bound_ready_srv = Arc::clone(&bound_ready);

    let server_task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        // Wait deterministically until `BindWriter` is processed before sending `"PING\n"`.
        bound_ready_srv.notified().await;
        sock.write_all(b"PING\n").await.unwrap();
        let mut reply = Vec::new();
        sock.read_to_end(&mut reply).await.unwrap();
        reply
    });

    let handler = sys
        .spawn_ready(WriteAndStopIoActor {
            writer: None,
            bound_ready: Arc::clone(&bound_ready),
        })
        .await
        .unwrap();
    let handler_addr = handler.addr();
    let conn = TcpClient::connect(
        &sys,
        addr,
        TcpConnConfig::default(),
        handler.clone(),
        IoFlushProto::Tcp,
    )
    .await
    .unwrap();
    sys.async_client()
        .mail(BindWriter(conn.writer().clone()))
        .send(&handler)
        .unwrap();
    drop(conn);
    drop(handler);

    tokio::time::timeout(Duration::from_secs(3), sys.wait_actor_done(handler_addr))
        .await
        .expect("handler actor must finish within timeout");
    let received = tokio::time::timeout(Duration::from_secs(3), server_task)
        .await
        .expect("peer must receive PONG + clean EOF")
        .unwrap();
    assert_eq!(received, b"PONG\n");

    sys.shutdown().await.unwrap();
}

#[test]
fn s3p03_closed_sharded_mpsc_and_mpmc_untag_pointer_on_post_close_pops() {
    use raf::lockfree::{ShardedMpmc, ShardedMpsc};
    use std::mem::MaybeUninit;

    let mpsc = ShardedMpsc::new();
    for i in 0..70usize {
        mpsc.push(i).unwrap();
    }
    mpsc.close();
    // SAFETY: single-threaded exclusive consumer test.
    let first = unsafe { mpsc.pop_unchecked() };
    assert_eq!(first, Some(0));
    let mut batch: [MaybeUninit<usize>; 40] = [const { MaybeUninit::uninit() }; 40];
    // SAFETY: single-threaded exclusive consumer test.
    let n = unsafe { mpsc.pop_batch_unchecked_into(&mut batch) };
    assert_eq!(n, 40);
    for (idx, slot) in batch.iter().enumerate().take(n) {
        // SAFETY: `0..n` initialized by `pop_batch_unchecked_into`.
        assert_eq!(unsafe { slot.assume_init() }, idx + 1);
    }

    // Also verify `ShardedMpmc::drop` cleanly drops remaining items when closed (`LIST_CLOSED_BIT = 1`).
    let dropped = Arc::new(AtomicUsize::new(0));
    struct TrackDrop(Arc<AtomicUsize>);
    impl Drop for TrackDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    {
        let mpmc = ShardedMpmc::new();
        for _ in 0..16 {
            mpmc.push(TrackDrop(Arc::clone(&dropped))).unwrap();
        }
        mpmc.close();
    }
    assert_eq!(dropped.load(Ordering::Relaxed), 16);
}

// ── Post-Stage-3 Deep Audit Regression Tests ────────────────────────────────

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.audit_harness_exit_rt", version = 1)]
enum HarnessExitRtProto {
    Ping,
}

struct HarnessExitRtActor {
    saw_rt_in_exit: Arc<AtomicBool>,
}

impl Actor for HarnessExitRtActor {
    type Protocol = HarnessExitRtProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
        self.saw_rt_in_exit.store(
            tokio::runtime::Handle::try_current().is_ok(),
            Ordering::SeqCst,
        );
    }
}

impl HarnessExitRtProtoHandler for HarnessExitRtActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[test]
fn audit_harness_on_exit_runs_inside_tokio_runtime() {
    let ts = TestSystem::new();
    let saw_rt = Arc::new(AtomicBool::new(false));
    let mut harness = TestActorHarness::start(
        &ts,
        HarnessExitRtActor {
            saw_rt_in_exit: Arc::clone(&saw_rt),
        },
    )
    .unwrap();
    harness.push(HarnessExitRtProto::Ping).unwrap();
    harness.drain_idle(8);
    let reason = harness.stop(ExitReason::Normal);
    assert_eq!(reason, ExitReason::Normal);
    assert!(
        saw_rt.load(Ordering::SeqCst),
        "TestActorHarness::stop() must enter Tokio runtime handle before calling on_exit"
    );
    ts.shutdown().unwrap();
}

#[derive(Clone, Debug, PartialEq, WireCodec)]
struct BoxedPayloadItem {
    id: u32,
    inner: Box<u32>,
}

#[test]
fn audit_codec_box_zst_dos_blocked_and_large_vec_of_boxed_structs_roundtrips() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..ActorSystemConfig::default()
    })
    .unwrap();

    // 1. Hostile 0-byte `Vec<Box<()>>` claiming 10,000 elements MUST be rejected
    //    via ZST work budget (closing the `Box<[(); N]>` CPU DoS vector).
    let mut raw_dos = BytesMut::new();
    raw_dos.extend_from_slice(&10_000u32.to_le_bytes());
    let mut rd = &raw_dos[..];
    let mut dctx = DecodeCtx::new(&sys);
    let err = Vec::<Box<()>>::wire_decode(&mut rd, &mut dctx)
        .expect_err("10,000-element zero-byte Vec<Box<()>> must be rejected");
    assert_eq!(err.code, ErrorCode::CollectionTooLarge);

    // 1b. Hostile `Box<[(); 10_000]>` (zero-byte fixed array inside `Box`) MUST also be rejected!
    let mut rd_arr: &[u8] = &[];
    let mut dctx_arr = DecodeCtx::new(&sys);
    let err_arr = Box::<[(); 10_000]>::wire_decode(&mut rd_arr, &mut dctx_arr)
        .expect_err("zero-byte Box<[(); 10_000]> must be rejected");
    assert_eq!(err_arr.code, ErrorCode::CollectionTooLarge);

    // 2. Legitimate `Vec<BoxedPayloadItem>` with 5,000 elements (> MAX_ZST_DECODE_WORK = 4096)
    //    MUST encode and decode cleanly because each element consumes non-zero wire bytes!
    let items: Vec<BoxedPayloadItem> = (0..5_000u32)
        .map(|i| BoxedPayloadItem {
            id: i,
            inner: Box::new(i.wrapping_mul(3)),
        })
        .collect();
    let mut buf = BytesMut::new();
    let mut ectx = EncodeCtx::new(&sys);
    items.wire_encode(&mut buf, &mut ectx).unwrap();

    let mut rd = &buf[..];
    let mut dctx = DecodeCtx::new(&sys);
    let decoded = Vec::<BoxedPayloadItem>::wire_decode(&mut rd, &mut dctx).unwrap();
    assert_eq!(decoded.len(), 5_000);
    assert_eq!(decoded[0], items[0]);
    assert_eq!(decoded[4_999], items[4_999]);

    sys.shutdown_blocking().unwrap();
}

#[derive(Clone, Debug)]
struct MixedWork(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.audit_mixed_bounded", version = 1)]
enum MixedBoundedProto {
    #[variant(async)]
    Hold(MixedWork),
    SyncPing,
}

struct MixedBoundedActor {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    done_count: Arc<AtomicUsize>,
}

impl Actor for MixedBoundedActor {
    type Protocol = MixedBoundedProto;
}

impl MixedBoundedProtoHandler for MixedBoundedActor {
    async fn handle_hold(&mut self, _ctx: &mut Context<Self>, msg: MixedWork) {
        assert!(msg.0 > 0);
        self.entered.notify_one();
        self.release.notified().await;
        self.done_count.fetch_add(1, Ordering::AcqRel);
    }

    fn handle_sync_ping(&mut self, _ctx: &mut Context<Self>) {
        self.done_count.fetch_add(1, Ordering::AcqRel);
    }
}

#[tokio::test]
async fn audit_mixed_mode_bounded_mailbox_enforces_exact_capacity() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let done_count = Arc::new(AtomicUsize::new(0));

    let actor = sys
        .spawner()
        .mailbox_policy(MailboxPolicy::BoundedRing(2))
        .spawn_ready(MixedBoundedActor {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            done_count: Arc::clone(&done_count),
        })
        .await
        .unwrap();

    // Message 1 enters `handle_hold` and parks on `release`.
    anon_mail(MixedWork(1)).send(&actor).unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // Messages 2 & 3 fill the exact capacity-2 bounded ring.
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();

    // Message 4 MUST be rejected immediately with `SendError::MailboxFull`
    // (previously `DispatchMode::Mixed` 32-item StackBatch prefetch bypassed capacity!).
    assert_eq!(
        anon_mail(MixedBoundedProto::SyncPing).send(&actor),
        Err(SendError::MailboxFull)
    );

    release.notify_one();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while done_count.load(Ordering::Acquire) < 3 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(done_count.load(Ordering::Acquire), 3);

    sys.shutdown().await.unwrap();
}

#[derive(Clone, Debug)]
struct SlowEchoReq(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.audit_scoped_ready_ids", version = 1)]
enum ScopedReadyProto {
    #[request(reply = u64)]
    Echo(SlowEchoReq),
}

struct ScopedReadyEchoActor;

impl Actor for ScopedReadyEchoActor {
    type Protocol = ScopedReadyProto;
}

impl ScopedReadyProtoHandler for ScopedReadyEchoActor {
    fn handle_echo(&mut self, _ctx: &mut Context<Self>, req: SlowEchoReq) -> u64 {
        req.0 * 10
    }
}

#[test]
fn audit_scoped_actor_single_request_preserves_other_ready_ids() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let echo = sys.spawn(ScopedReadyEchoActor).unwrap();
    let scoped = sys.scoped();

    // Launch two overlapping `BlockingRequestHandle`s on the same `ScopedActor`,
    // then receive the SECOND handle first and verify the FIRST handle's reply
    // is still preserved cleanly via `remove_ready_id` (not clobbered by blind pop).
    let h1 = scoped
        .mail(SlowEchoReq(5))
        .request(&echo, Duration::from_secs(2));
    let h2 = scoped
        .mail(SlowEchoReq(9))
        .request(&echo, Duration::from_secs(2));
    assert_eq!(h2.receive().unwrap(), 90);
    assert_eq!(h1.receive().unwrap(), 50);

    let batch = scoped
        .mail(SlowEchoReq(7))
        .fan_out_request(&[echo.clone(), echo.clone()], Duration::from_secs(2))
        .select_all()
        .unwrap();
    assert_eq!(batch, vec![70, 70]);

    let fast = scoped
        .mail(SlowEchoReq(11))
        .fan_out_request(&[echo.clone(), echo.clone()], Duration::from_secs(2))
        .select_any()
        .unwrap();
    assert_eq!(fast, 110);

    let after = scoped
        .mail(SlowEchoReq(3))
        .request(&echo, Duration::from_secs(2))
        .receive()
        .unwrap();
    assert_eq!(after, 30);

    sys.shutdown_blocking().unwrap();
}

#[tokio::test]
async fn perf05_bounded_mixed_sync_prefix_batch_preserves_capacity_across_interleaved_async_and_high_preemption()
 {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let done_count = Arc::new(AtomicUsize::new(0));

    let actor = sys
        .spawner()
        .mailbox_policy(MailboxPolicy::BoundedRing(4))
        .spawn_ready(MixedBoundedActor {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            done_count: Arc::clone(&done_count),
        })
        .await
        .unwrap();

    // 1. Park actor inside `Hold(1)` (`queued_len == 0`).
    anon_mail(MixedWork(1)).send(&actor).unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // 2. Fill the 4-slot bounded ring with `[SyncPing, Hold(2), SyncPing, SyncPing]`.
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();
    anon_mail(MixedWork(2)).send(&actor).unwrap();
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();
    assert_eq!(
        anon_mail(MixedBoundedProto::SyncPing).send(&actor),
        Err(SendError::MailboxFull)
    );

    // 3. Release `Hold(1)`. With `PERF-05`, `fill_normal_sync_prefix_deferred`
    //    pops ONLY the leading `[SyncPing]` prefix, stops BEFORE `Hold(2)`, then
    //    pops `Hold(2)` and suspends on `release` while the 2 trailing `SyncPing`s
    //    STILL occupy 2 of the 4 bounded slots!
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // Exactly 2 slots opened (`SyncPing` + `Hold(2)`), so 2 sends MUST succeed
    // and the 3rd send MUST fail with `MailboxFull`!
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();
    anon_mail(MixedBoundedProto::SyncPing).send(&actor).unwrap();
    assert_eq!(
        anon_mail(MixedBoundedProto::SyncPing).send(&actor),
        Err(SendError::MailboxFull)
    );

    // 4. Release `Hold(2)` and flood 80 mixed sync + urgent async messages via
    //    `.send_async()` backpressure to verify batch slot release wakes all waiters.
    release.notify_one();
    let actor_prod = actor.clone();
    let prod_sys = sys.clone();
    let prod = tokio::spawn(async move {
        let ac = prod_sys.async_client();
        for i in 0..80u64 {
            if i == 40 {
                ac.mail(MixedWork(3))
                    .urgent()
                    .send_async(&actor_prod)
                    .await
                    .unwrap();
            } else {
                ac.mail(MixedBoundedProto::SyncPing)
                    .send_async(&actor_prod)
                    .await
                    .unwrap();
            }
        }
    });

    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(3), prod)
        .await
        .expect("backpressured producer must finish")
        .unwrap();

    let expected_total = 1 + 4 + 2 + 80;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while done_count.load(Ordering::Acquire) < expected_total
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(done_count.load(Ordering::Acquire), expected_total);

    sys.shutdown().await.unwrap();
}

#[derive(Clone, Debug)]
struct SelfLoop(usize);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.audit_cap1_mixed_self_send", version = 1)]
enum Cap1MixedProto {
    Step(SelfLoop),
    #[variant(async)]
    AsyncNoop,
}

struct Cap1MixedActor {
    done: Arc<tokio::sync::Notify>,
    reached: Arc<AtomicUsize>,
}

impl Actor for Cap1MixedActor {
    type Protocol = Cap1MixedProto;
}

impl Cap1MixedProtoHandler for Cap1MixedActor {
    fn handle_step(&mut self, ctx: &mut Context<Self>, msg: SelfLoop) {
        self.reached.fetch_add(1, Ordering::AcqRel);
        if msg.0 > 0 {
            ctx.mail(SelfLoop(msg.0 - 1)).send(&ctx.self_ref()).expect(
                "cap=1 bounded Mixed actor sync self-send must not hit phantom MailboxFull",
            );
        } else {
            self.done.notify_one();
        }
    }

    async fn handle_async_noop(&mut self, _ctx: &mut Context<Self>) {}
}

#[tokio::test]
async fn audit_bounded_cap1_mixed_actor_sync_self_send_succeeds() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let done = Arc::new(tokio::sync::Notify::new());
    let reached = Arc::new(AtomicUsize::new(0));

    let actor = sys
        .spawner()
        .mailbox_policy(MailboxPolicy::BoundedRing(1))
        .spawn_ready(Cap1MixedActor {
            done: Arc::clone(&done),
            reached: Arc::clone(&reached),
        })
        .await
        .unwrap();

    anon_mail(SelfLoop(5)).send(&actor).unwrap();
    tokio::time::timeout(Duration::from_secs(2), done.notified())
        .await
        .expect("cap=1 bounded Mixed self-send chain must complete");
    assert_eq!(reached.load(Ordering::Acquire), 6);

    // Also exercise the async variant so no dead-code warning is emitted.
    anon_mail(Cap1MixedProto::AsyncNoop).send(&actor).unwrap();

    sys.shutdown().await.unwrap();
}
