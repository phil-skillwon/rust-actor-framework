#![cfg(all(feature = "macros", feature = "remote", feature = "io"))]

use std::collections::{BTreeMap, HashMap};
use std::marker::PhantomData;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use raf::codec::wire_buf;
use raf::io::{
    TcpClient, TcpConnConfig, TcpConnEvent, TcpServer, TcpServerConfig, TcpServerEvent,
    TcpWriterHandle, UdpConfig, UdpEndpoint, UdpEvent,
};
use raf::multicast::{BroadcastActor, BroadcastMessage};
use raf::prelude::*;
use raf::runtime::{Clock, Scheduled};
use raf::{
    ActorAddr, ActorError, ActorRef, ActorSystem, ActorSystemConfig, AdvertisedEndpoint,
    ApplicationId, ConnectConfig, DecodeCtx, DeterministicIdentityGenerator, Down, EncodeCtx,
    ErrorCode, Exit, ExitReason, FactoryOptions, ListenConfig, NodeDown, NodeId, ProtocolVersion,
    RemoteProtocol, RemoteRequestMessage, RequestError, RequestMessage, SerdeWincodeCodec,
    TransportKind, VariantId, WireCodec, WireDecode, WireEncode,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

fn routed_cfg(name: &str, app: u64, node_seed: Option<(u64, u64)>) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(app),
        allow_indirect_routing: true,
        max_route_hops: 4,
        node_id_generator: node_seed
            .map(|(n, nonce)| DeterministicIdentityGenerator::new(n, nonce).into_arc()),
        ..ActorSystemConfig::default()
    }
}

// ── G17-BUG-01: Multi-hop segmented broadcast preserves inner flags ─────────

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
struct RoutedBroadcastItem {
    tag: u32,
    body: Bytes,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug01_routed_bc",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum RoutedBcProto {
    #[broadcast]
    Feed(RoutedBroadcastItem),
}

struct RoutedBcSubscriber {
    tx: mpsc::UnboundedSender<(u32, usize, Option<ActorAddr>, Option<ActorAddr>)>,
}

impl Actor for RoutedBcSubscriber {
    type Protocol = RoutedBcProto;
}

impl RoutedBcProtoHandler for RoutedBcSubscriber {
    fn handle_feed(&mut self, ctx: &mut Context<Self>, msg: &RoutedBroadcastItem) {
        let _ = self
            .tx
            .send((msg.tag, msg.body.len(), ctx.sender(), ctx.broadcaster()));
    }
}

#[tokio::test]
async fn g17_bug01_multi_hop_routed_segmented_broadcast_preserves_flags_sender_and_broadcaster() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let node_a = ActorSystem::new(routed_cfg("g17-bc-a", 0x6101, None)).unwrap();
    let relay_b = ActorSystem::new(routed_cfg("g17-bc-b", 0x6101, None)).unwrap();
    let node_c = ActorSystem::new(routed_cfg("g17-bc-c", 0x6101, None)).unwrap();

    let ep_b = relay_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let ep_c = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();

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

    let (rx_tx, mut rx) = mpsc::unbounded_channel();
    let sub_c = node_c
        .spawn_ready(RoutedBcSubscriber { tx: rx_tx })
        .await
        .unwrap();
    node_c
        .publish_named("bc-sub", sub_c.clone(), ep_c)
        .await
        .unwrap();

    // Look up subscriber on C strictly via Relay B (zero direct A <-> C connection).
    let remote_sub_c = node_a
        .remote_lookup::<RoutedBcProto>(node_c.node_id(), "bc-sub")
        .await
        .expect("routed remote_lookup for subscriber");
    assert_eq!(node_a.active_connection_count(), 1);

    let bc_actor = node_a
        .spawn_ready(BroadcastActor::<RoutedBcProto>::new())
        .await
        .unwrap();
    let bc_addr = bc_actor.addr();
    let cli_a = node_a.async_client();
    let sender_addr = cli_a.addr();

    cli_a
        .mail(BroadcastMessage::Subscribe(remote_sub_c.clone()))
        .urgent()
        .send(&bc_actor)
        .unwrap();

    // Test across the 1 KiB segmented-frame threshold (1023 B, 1024 B, 1025 B)
    // with BOTH Normal and High priorities!
    // Send Normal first (ensuring `Subscribe` is already applied ahead of all High
    // publishes in FIFO order), then High!
    let normal_cases = [(1u32, 1023usize), (2u32, 1024usize), (3u32, 1025usize)];
    for &(tag, len) in &normal_cases {
        let msg = BroadcastMessage::publish_msg(RoutedBroadcastItem {
            tag,
            body: Bytes::from(vec![0x5Au8; len]),
        });
        cli_a.mail(msg).send(&bc_actor).unwrap();
    }
    let mut received = HashMap::new();
    for _ in 0..normal_cases.len() {
        let (tag, len, sender, broadcaster) =
            tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("routed normal segmented broadcast must NOT be dropped")
                .expect("channel open");
        assert_eq!(sender, Some(sender_addr));
        assert_eq!(broadcaster, Some(bc_addr));
        received.insert(tag, len);
    }

    let high_cases = [(4u32, 1023usize), (5u32, 1024usize), (6u32, 1025usize)];
    for &(tag, len) in &high_cases {
        let msg = BroadcastMessage::publish_msg(RoutedBroadcastItem {
            tag,
            body: Bytes::from(vec![0x5Au8; len]),
        });
        cli_a.mail(msg).urgent().send(&bc_actor).unwrap();
    }
    for _ in 0..high_cases.len() {
        let (tag, len, sender, broadcaster) =
            tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("routed urgent segmented broadcast must NOT be dropped")
                .expect("channel open");
        assert_eq!(sender, Some(sender_addr));
        assert_eq!(broadcaster, Some(bc_addr));
        received.insert(tag, len);
    }
    for &(tag, len) in normal_cases.iter().chain(high_cases.iter()) {
        assert_eq!(received.get(&tag).copied(), Some(len));
    }

    node_a.shutdown().await.unwrap();
    relay_b.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

// ── G17-BUG-05: TCP server shutdown flushes queued tail bytes (both modes) ──

#[derive(Protocol, Debug)]
#[protocol(name = "test.v03.g17_bug05_per_conn", version = 1)]
enum PerConnFlushProto {
    Tcp(TcpConnEvent),
}

struct PerConnFlushActor {
    writer: TcpWriterHandle,
    queued_done: Arc<Notify>,
    payload_bytes: usize,
}

impl Actor for PerConnFlushActor {
    type Protocol = PerConnFlushProto;
}

impl PerConnFlushProtoHandler for PerConnFlushActor {
    fn handle_tcp(&mut self, _ctx: &mut Context<Self>, ev: TcpConnEvent) {
        if let TcpConnEvent::Data { data, .. } = ev
            && data.as_ref() == b"GO"
        {
            let chunk = Bytes::from(vec![0xCDu8; 64 * 1024]);
            let mut rem = self.payload_bytes;
            while rem > 0 {
                let n = rem.min(chunk.len());
                self.writer.try_write(chunk.slice(..n)).unwrap();
                rem -= n;
            }
            self.queued_done.notify_one();
        }
    }
}

#[derive(Protocol, Debug)]
#[protocol(name = "test.v03.g17_bug05_broker", version = 1)]
enum BrokerFlushProto {
    Srv(TcpServerEvent),
}

struct BrokerFlushActor {
    writers: HashMap<raf::io::ConnId, TcpWriterHandle>,
    queued_done: Arc<Notify>,
    payload_bytes: usize,
}

impl Actor for BrokerFlushActor {
    type Protocol = BrokerFlushProto;
}

impl BrokerFlushProtoHandler for BrokerFlushActor {
    fn handle_srv(&mut self, _ctx: &mut Context<Self>, ev: TcpServerEvent) {
        match ev {
            TcpServerEvent::NewConnection {
                conn_id, writer, ..
            } => {
                self.writers.insert(conn_id, writer);
            }
            TcpServerEvent::Data { conn_id, data } => {
                if data.as_ref() == b"GO"
                    && let Some(w) = self.writers.get(&conn_id)
                {
                    let chunk = Bytes::from(vec![0xEFu8; 64 * 1024]);
                    let mut rem = self.payload_bytes;
                    while rem > 0 {
                        let n = rem.min(chunk.len());
                        w.try_write(chunk.slice(..n)).unwrap();
                        rem -= n;
                    }
                    self.queued_done.notify_one();
                }
            }
            TcpServerEvent::Closed { conn_id, .. } => {
                self.writers.remove(&conn_id);
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn g17_bug05_tcp_server_shutdown_flushes_queued_bytes_both_modes() {
    const TOTAL: usize = 4 * 1024 * 1024; // 4 MiB queued before shutdown

    // Mode 1: `TcpServer::bind_per_connection`
    {
        let sys = ActorSystem::new(ActorSystemConfig {
            shutdown_timeout: Duration::from_secs(10),
            ..Default::default()
        })
        .unwrap();
        let queued_done = Arc::new(Notify::new());
        let q_factory = Arc::clone(&queued_done);
        let sys_factory = sys.clone();
        let mut srv_cfg = TcpServerConfig::default();
        srv_cfg.conn.max_write_queue_frames = 256;
        srv_cfg.conn.max_write_queue_bytes = TOTAL * 2;
        let server =
            TcpServer::bind_per_connection(&sys, srv_cfg, move |_cid, _peer, writer, _rc| {
                let q = Arc::clone(&q_factory);
                let actor = sys_factory.spawn(PerConnFlushActor {
                    writer,
                    queued_done: q,
                    payload_bytes: TOTAL,
                })?;
                Ok((actor, PerConnFlushProto::Tcp))
            })
            .await
            .unwrap();
        let addr = server.local_addr();

        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GO").await.unwrap();
        queued_done.notified().await;

        let reader = tokio::spawn(async move {
            let mut got = Vec::with_capacity(TOTAL);
            client.read_to_end(&mut got).await.unwrap();
            got
        });

        // Shut down system while 4 MiB is queued in writer: MUST flush 100%, never truncate!
        sys.shutdown().await.unwrap();
        drop(server);

        let received = tokio::time::timeout(Duration::from_secs(5), reader)
            .await
            .expect("client must observe clean EOF after full flush")
            .unwrap();
        assert_eq!(received.len(), TOTAL);
        assert!(received.iter().all(|&b| b == 0xCD));
    }

    // Mode 2: `TcpServer::bind_broker`
    {
        let sys = ActorSystem::new(ActorSystemConfig {
            shutdown_timeout: Duration::from_secs(10),
            ..Default::default()
        })
        .unwrap();
        let queued_done = Arc::new(Notify::new());
        let broker = sys
            .spawn_ready(BrokerFlushActor {
                writers: HashMap::new(),
                queued_done: Arc::clone(&queued_done),
                payload_bytes: TOTAL,
            })
            .await
            .unwrap();
        let mut srv_cfg = TcpServerConfig::default();
        srv_cfg.conn.max_write_queue_frames = 256;
        srv_cfg.conn.max_write_queue_bytes = TOTAL * 2;
        let server = TcpServer::bind_broker(&sys, srv_cfg, broker, BrokerFlushProto::Srv)
            .await
            .unwrap();
        let addr = server.local_addr();

        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GO").await.unwrap();
        queued_done.notified().await;

        let reader = tokio::spawn(async move {
            let mut got = Vec::with_capacity(TOTAL);
            client.read_to_end(&mut got).await.unwrap();
            got
        });

        sys.shutdown().await.unwrap();
        drop(server);

        let received = tokio::time::timeout(Duration::from_secs(5), reader)
            .await
            .expect("broker client must observe clean EOF after full flush")
            .unwrap();
        assert_eq!(received.len(), TOTAL);
        assert!(received.iter().all(|&b| b == 0xEF));
    }
}

// ── G17-BUG-06: UDP shutdown releases socket FD for immediate rebind ────────

#[derive(Protocol, Debug)]
#[protocol(name = "test.v03.g17_bug06_udp", version = 1)]
enum UdpSinkProto {
    Udp(UdpEvent),
}

struct UdpSinkActor;

impl Actor for UdpSinkActor {
    type Protocol = UdpSinkProto;
}

impl UdpSinkProtoHandler for UdpSinkActor {
    fn handle_udp(&mut self, _ctx: &mut Context<Self>, _ev: UdpEvent) {}
}

#[tokio::test]
async fn g17_bug06_udp_shutdown_releases_socket_and_allows_immediate_rebind() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let sink = sys.spawn_ready(UdpSinkActor).await.unwrap();
    let handle = UdpEndpoint::bind(
        &sys,
        "127.0.0.1:0".parse().unwrap(),
        UdpConfig::default(),
        sink,
        UdpSinkProto::Udp,
    )
    .await
    .unwrap();
    let bound_addr = handle.local_addr();

    // Keep `handle` alive across `system.shutdown().await`!
    sys.shutdown().await.unwrap();

    // Socket MUST already be released (`set_ttl` fails and OS immediately permits rebinding).
    assert!(
        handle.set_ttl(64).is_err(),
        "UdpHandle must drop underlying socket on SystemShutdown"
    );
    let rebound = std::net::UdpSocket::bind(bound_addr)
        .expect("G17-BUG-06: exact UDP port must be immediately rebindable after shutdown");
    assert_eq!(rebound.local_addr().unwrap(), bound_addr);
    drop(rebound);
    drop(handle);
}

// ── G17-BUG-07: Fast relay restart (`ReapOld`) tears down indirect targets ──

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug07_target",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum Bug07TargetProto {
    Ping,
}

struct Bug07TargetActor;

impl Actor for Bug07TargetActor {
    type Protocol = Bug07TargetProto;
}

impl Bug07TargetProtoHandler for Bug07TargetActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[tokio::test]
async fn g17_bug07_fast_relay_restart_reap_old_tears_down_indirect_routed_targets() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let node_a = ActorSystem::new(routed_cfg("g17-b07-a", 0x6107, Some((101, 1)))).unwrap();
    let relay_b1 = ActorSystem::new(routed_cfg("g17-b07-b1", 0x6107, Some((202, 1)))).unwrap();
    let node_c = ActorSystem::new(routed_cfg("g17-b07-c", 0x6107, Some((303, 1)))).unwrap();

    let ep_a = node_a.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let ep_b1 = relay_b1.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let ep_c = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();

    relay_b1
        .connect(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    node_a
        .connect(ConnectConfig::tcp(ep_b1.addr))
        .await
        .unwrap();
    node_a
        .add_route(node_c.node_id(), relay_b1.node_id())
        .unwrap();
    node_c
        .add_route(node_a.node_id(), relay_b1.node_id())
        .unwrap();

    let target_c = node_c.spawn_ready(Bug07TargetActor).await.unwrap();
    node_c
        .publish_named("target", target_c.clone(), ep_c)
        .await
        .unwrap();

    let proxy_c = node_a
        .remote_lookup::<Bug07TargetProto>(node_c.node_id(), "target")
        .await
        .unwrap();
    let cli_a = node_a.async_client();
    let mon_c = cli_a.monitor(&proxy_c);
    let node_mon_c = cli_a.monitor_node(node_c.node_id());

    // Shut down `relay_b1` and immediately restart `relay_b2` on the EXACT SAME
    // `NodeId (202)` with a new `InstanceNonce (2)` connecting to `node_a`.
    // (Deterministic `Phase1Action::ReapOld` coverage also lives in `manager::tests`.)
    let b1_shut = tokio::spawn(async move {
        let _ = relay_b1.shutdown().await;
    });
    let relay_b2 = ActorSystem::new(routed_cfg("g17-b07-b2", 0x6107, Some((202, 2)))).unwrap();
    let _ = relay_b2.connect(ConnectConfig::tcp(ep_a.addr)).await;
    let _ = b1_shut.await;

    let down = tokio::time::timeout(Duration::from_secs(3), cli_a.wait_down(mon_c))
        .await
        .expect("G17-BUG-07: fast relay restart must tear down indirect routed proxies on C")
        .unwrap();
    assert_eq!(down.source, proxy_c.addr());
    assert_eq!(
        down.reason,
        ExitReason::Failed(ActorError::new(ErrorCode::NoRouteToReceivingNode))
    );

    let nd = tokio::time::timeout(Duration::from_secs(3), cli_a.wait_node_down(node_mon_c))
        .await
        .expect("G17-BUG-07: fast relay restart must notify indirect node monitors for C")
        .unwrap();
    assert_eq!(nd.node_id, node_c.node_id());
    assert_eq!(nd.error.code, ErrorCode::NoRouteToReceivingNode);

    relay_b2.shutdown().await.unwrap();
    node_a.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

// ── G17-BUG-08: Simultaneous bidirectional connect dedup promotes proxy ─────

#[derive(Clone, Debug, WireCodec)]
struct DedupEchoReq(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug08_dedup",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum DedupProto {
    #[request(reply = u64)]
    Echo(DedupEchoReq),
}

struct DedupActor;

impl Actor for DedupActor {
    type Protocol = DedupProto;
}

impl DedupProtoHandler for DedupActor {
    fn handle_echo(&mut self, _ctx: &mut Context<Self>, req: DedupEchoReq) -> u64 {
        req.0 + 1
    }
}

#[tokio::test]
async fn g17_bug08_concurrent_connection_dedup_promotes_ready_proxy_without_false_down() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    for round in 0..5u64 {
        let node_a =
            ActorSystem::new(routed_cfg("g17-b08-a", 0x6108, Some((1000 + round * 2, 1)))).unwrap();
        let node_b =
            ActorSystem::new(routed_cfg("g17-b08-b", 0x6108, Some((1001 + round * 2, 1)))).unwrap();
        let ep_a = node_a.open(ListenConfig::tcp(loop_addr)).await.unwrap();
        let ep_b = node_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
        let act_a = node_a.spawn_ready(DedupActor).await.unwrap();
        let act_b = node_b.spawn_ready(DedupActor).await.unwrap();
        node_a.publish(act_a, ep_a).await.unwrap();
        node_b.publish(act_b, ep_b).await.unwrap();

        // Simultaneous bidirectional connect + immediate remote_actor lookup.
        let (ra, rb) = tokio::join!(
            node_a.remote_actor::<DedupProto>(ConnectConfig::tcp(ep_b.addr)),
            node_b.remote_actor::<DedupProto>(ConnectConfig::tcp(ep_a.addr)),
        );
        let proxy_b = ra.expect("node_a remote_actor after dedup");
        let proxy_a = rb.expect("node_b remote_actor after dedup");

        let cli_a = node_a.async_client();
        let cli_b = node_b.async_client();
        assert_eq!(
            cli_a
                .mail(DedupEchoReq(41))
                .request(&proxy_b, Duration::from_secs(3))
                .await
                .unwrap(),
            42
        );
        assert_eq!(
            cli_b
                .mail(DedupEchoReq(99))
                .request(&proxy_a, Duration::from_secs(3))
                .await
                .unwrap(),
            100
        );
        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }
}

// ── G17-BUG-09: Routed remote_spawn cancel succeeds after direct connect ────

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug09_spawn",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum SlowSpawnProto {
    Ping,
}

struct SlowSpawnActor {
    started: Arc<Notify>,
    release: Arc<Notify>,
    exited: Arc<Notify>,
}

impl Actor for SlowSpawnActor {
    type Protocol = SlowSpawnProto;

    async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(())
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
        self.exited.notify_one();
    }
}

impl SlowSpawnProtoHandler for SlowSpawnActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[tokio::test]
async fn g17_bug09_routed_remote_spawn_cancel_succeeds_after_direct_connection_established() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let node_a = ActorSystem::new(routed_cfg("g17-b09-a", 0x6109, None)).unwrap();
    let relay_b = ActorSystem::new(routed_cfg("g17-b09-b", 0x6109, None)).unwrap();
    let node_c = ActorSystem::new(routed_cfg("g17-b09-c", 0x6109, None)).unwrap();

    let ep_b = relay_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let ep_c = node_c.open(ListenConfig::tcp(loop_addr)).await.unwrap();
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

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let exited = Arc::new(Notify::new());
    let s_c = Arc::clone(&started);
    let r_c = Arc::clone(&release);
    let e_c = Arc::clone(&exited);
    node_c
        .register_factory(
            "slow_actor",
            move |(): ()| {
                Ok(SlowSpawnActor {
                    started: Arc::clone(&s_c),
                    release: Arc::clone(&r_c),
                    exited: Arc::clone(&e_c),
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

    // 1. Issue routed `remote_spawn` A -> B -> C (no direct A <-> C connection yet).
    let node_a_clone = node_a.clone();
    let target_id = node_c.node_id();
    let spawn_task = tokio::spawn(async move {
        node_a_clone
            .remote_spawn::<(), SlowSpawnProto>(target_id, "slow_actor", (), Duration::from_secs(5))
            .await
    });

    // Wait deterministically until C enters `on_start`.
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .expect("routed remote_spawn must reach C");

    // 2. Establish a DIRECT connection A <-> C WHILE the routed spawn is still in-flight!
    node_a.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();

    // 3. Cancel the in-flight `remote_spawn` future -> triggers `CancelSpawn` via
    //    `SpawnWaiterGuard::drop`. With `G17-BUG-09` fixed, `CancelSpawn` preserves
    //    routed origin (`peer_nonce: None`) so C cancels the slow actor cleanly!
    spawn_task.abort();
    let _ = spawn_task.await;

    // Unblock `on_start`? No — `CancelSpawn` aborts `on_start` / kills the actor
    // immediately even while `on_start` is suspended, so `exited` fires WITHOUT `release`!
    tokio::time::timeout(Duration::from_secs(3), exited.notified())
        .await
        .expect("G17-BUG-09: routed CancelSpawn must cancel remote actor even after direct A<->C link opens");

    node_a.shutdown().await.unwrap();
    relay_b.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

// ── G17-BUG-11 & G17-BUG-22: Order-independent fixed size + asymmetric depth ─

#[derive(Clone, Debug, PartialEq, WireCodec)]
struct OrderFirstPhantom(PhantomData<u8>, u64);

#[derive(Clone, Debug, PartialEq, WireCodec)]
struct OrderTwoPhantoms {
    _a: PhantomData<u8>,
    _b: PhantomData<u16>,
    val: u64,
}

#[derive(Clone, Debug, PartialEq, WireCodec)]
enum OrderMixedEnum {
    Tuple(PhantomData<u8>, PhantomData<u16>, u64),
    Named { _a: PhantomData<u8>, val: u64 },
    PureZst(()),
}

/// Synthetic type with intentionally asymmetric encode vs decode fixed depth
/// (`ENCODE_FIXED_WIRE_DEPTH = 40 > 32`, `FIXED_WIRE_DEPTH = 1`) to verify
/// `raf-macros` `MultiTuple` and `Named` encode paths check `ENCODE_FIXED_WIRE_DEPTH`
/// instead of `FIXED_WIRE_DEPTH` (`G17-BUG-22`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AsymDepthVal(u32);

impl WireEncode for AsymDepthVal {
    const FIXED_WIRE_SIZE: Option<usize> = Some(4);
    const ENCODE_FIXED_WIRE_DEPTH: u8 = 40;

    fn wire_encode(&self, dst: &mut BytesMut, ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
        ctx.check_fixed_depth(Self::ENCODE_FIXED_WIRE_DEPTH)?;
        ctx.check_additional_budget(dst, 4)?;
        wire_buf::put_u32_le(dst, self.0);
        Ok(())
    }

    fn wire_encode_fixed(&self, w: &mut wire_buf::FixedBufWriter<'_>) {
        w.put_u32_le(self.0);
    }
}

impl WireDecode for AsymDepthVal {
    const MIN_WIRE_BYTES: usize = 4;
    const FIXED_WIRE_SIZE: Option<usize> = Some(4);
    const FIXED_WIRE_DEPTH: u8 = 1;

    fn wire_decode(src: &mut &[u8], ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
        ctx.check_fixed_depth(Self::FIXED_WIRE_DEPTH)?;
        Ok(Self(wire_buf::get_u32_le(src)?))
    }

    fn wire_decode_fixed(r: &mut wire_buf::FixedBufReader<'_>) -> Result<Self, ActorError> {
        Ok(Self(r.get_u32_le()))
    }
}

#[derive(Protocol, Clone, Debug, PartialEq)]
#[protocol(
    name = "test.v03.g17_bug22_asym",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum AsymDepthProto {
    Multi(AsymDepthVal, u32),
    Named { a: AsymDepthVal, b: u32 },
    OrderTuple(PhantomData<u8>, u64),
    OrderNamed { _m: PhantomData<u8>, v: u64 },
}

#[test]
fn g17_bug11_and_bug22_wire_tuple_and_protocol_fixed_size_order_independent_and_asymmetric_depth() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..Default::default()
    })
    .unwrap();

    // 1. Order-independent fixed size on tuples, WireCodec structs, and WireCodec enums!
    assert_eq!(
        <(PhantomData<u8>, u64) as WireEncode>::FIXED_WIRE_SIZE,
        Some(8)
    );
    assert_eq!(
        <(u64, PhantomData<u8>) as WireEncode>::FIXED_WIRE_SIZE,
        Some(8)
    );
    assert_eq!(
        <(PhantomData<u8>, PhantomData<u16>, u64) as WireEncode>::FIXED_WIRE_SIZE,
        Some(8)
    );
    assert_eq!(<OrderFirstPhantom as WireEncode>::FIXED_WIRE_SIZE, Some(8));
    assert_eq!(<OrderTwoPhantoms as WireEncode>::FIXED_WIRE_SIZE, Some(8));

    let items_5000: Vec<(PhantomData<u8>, u64)> = (0..5_000u64).map(|i| (PhantomData, i)).collect();
    let mut buf = BytesMut::new();
    let mut enc = EncodeCtx::new(&sys);
    items_5000
        .wire_encode(&mut buf, &mut enc)
        .expect("G17-BUG-11: Vec<(PhantomData, u64)> must succeed symmetrically");
    let mut rd: &[u8] = &buf;
    let mut dec = DecodeCtx::new(&sys);
    let out = Vec::<(PhantomData<u8>, u64)>::wire_decode(&mut rd, &mut dec).unwrap();
    assert_eq!(out.len(), 5_000);
    assert_eq!(out[4_999].1, 4_999);

    let items_two_phantoms: Vec<OrderTwoPhantoms> = (0..5_000u64)
        .map(|val| OrderTwoPhantoms {
            _a: PhantomData,
            _b: PhantomData,
            val,
        })
        .collect();
    buf.clear();
    let mut enc2 = EncodeCtx::new(&sys);
    items_two_phantoms.wire_encode(&mut buf, &mut enc2).unwrap();
    let mut rd2: &[u8] = &buf;
    let mut dec2 = DecodeCtx::new(&sys);
    assert_eq!(
        Vec::<OrderTwoPhantoms>::wire_decode(&mut rd2, &mut dec2)
            .unwrap()
            .len(),
        5_000
    );

    let enum_5000: Vec<OrderMixedEnum> = (0..5_000u64)
        .map(|v| {
            if v % 2 == 0 {
                OrderMixedEnum::Tuple(PhantomData, PhantomData, v)
            } else {
                OrderMixedEnum::Named {
                    _a: PhantomData,
                    val: v,
                }
            }
        })
        .collect();
    buf.clear();
    let mut enc3 = EncodeCtx::new(&sys);
    enum_5000.wire_encode(&mut buf, &mut enc3).unwrap();
    let mut rd3: &[u8] = &buf;
    let mut dec3 = DecodeCtx::new(&sys);
    assert_eq!(
        Vec::<OrderMixedEnum>::wire_decode(&mut rd3, &mut dec3)
            .unwrap()
            .len(),
        5_000
    );

    // Pure-ZST enum variant & pure-ZST multi-field tuple MUST STILL be ZST-bounded!
    let pure_zst_enum: Vec<OrderMixedEnum> =
        (0..5_000).map(|_| OrderMixedEnum::PureZst(())).collect();
    buf.clear();
    let mut enc4 = EncodeCtx::new(&sys);
    assert_eq!(
        pure_zst_enum
            .wire_encode(&mut buf, &mut enc4)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    let pure_zst_pair: Vec<((), ())> = vec![((), ()); 2_500];
    buf.clear();
    let mut enc5 = EncodeCtx::new(&sys);
    assert_eq!(
        pure_zst_pair
            .wire_encode(&mut buf, &mut enc5)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    let mut pair_wire = BytesMut::new();
    wire_buf::put_u32_le(&mut pair_wire, 2_500);
    let mut pair_rd: &[u8] = &pair_wire;
    let mut pair_dec = DecodeCtx::new(&sys);
    assert_eq!(
        Vec::<((), ())>::wire_decode(&mut pair_rd, &mut pair_dec)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );

    // 2. `G17-BUG-22`: Protocol `MultiTuple` and `Named` encode MUST check `ENCODE_FIXED_WIRE_DEPTH`!
    for msg in [
        AsymDepthProto::Multi(AsymDepthVal(1), 2),
        AsymDepthProto::Named {
            a: AsymDepthVal(1),
            b: 2,
        },
    ] {
        buf.clear();
        let mut enc_a = EncodeCtx::new(&sys);
        assert_eq!(
            AsymDepthProto::encode_variant(&msg, &mut buf, &mut enc_a)
                .unwrap_err()
                .code,
            ErrorCode::NestingTooDeep,
            "G17-BUG-22: encode_variant must enforce ENCODE_FIXED_WIRE_DEPTH (40 > 32)"
        );
    }

    // Order-independent protocol variants roundtrip cleanly.
    for msg in [
        AsymDepthProto::OrderTuple(PhantomData, 77),
        AsymDepthProto::OrderNamed {
            _m: PhantomData,
            v: 88,
        },
    ] {
        buf.clear();
        let mut enc_ok = EncodeCtx::new(&sys);
        let vid = AsymDepthProto::encode_variant(&msg, &mut buf, &mut enc_ok).unwrap();
        let mut rd_ok: &[u8] = &buf;
        let mut dec_ok = DecodeCtx::new(&sys);
        assert_eq!(
            AsymDepthProto::decode_variant(vid, &mut rd_ok, &mut dec_ok).unwrap(),
            msg
        );
    }

    sys.shutdown_blocking().unwrap();
}

// ── G17-BUG-12: `#[protocol(remote = "manual", codec = 100)]` end-to-end ────

#[derive(Clone, Debug, PartialEq, Eq)]
struct ManualAdd(u32, u32);

#[derive(Clone, Debug, PartialEq, Eq)]
struct ManualNote(u32);

#[derive(Protocol, Clone, Debug, PartialEq, Eq)]
#[protocol(
    name = "test.v03.g17_bug12_manual_custom_codec",
    version = 1,
    codec = 100,
    remote = "manual"
)]
enum ManualCustomProto {
    #[variant(id = 1)]
    Note(ManualNote),
    #[variant(id = 2)]
    #[request(reply = u64)]
    Add(ManualAdd),
}

impl RemoteRequestMessage<ManualCustomProto> for ManualAdd {
    fn encode_reply(
        reply: &u64,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        ctx.check_additional_budget(dst, 8)?;
        wire_buf::put_u64_le(dst, *reply ^ 0xA5A5_A5A5_A5A5_A5A5);
        Ok(())
    }

    fn decode_reply(src: &mut &[u8], _ctx: &mut DecodeCtx<'_>) -> Result<u64, ActorError> {
        Ok(wire_buf::get_u64_le(src)? ^ 0xA5A5_A5A5_A5A5_A5A5)
    }
}

impl RemoteProtocol for ManualCustomProto {
    fn encode_variant(
        msg: &Self,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<VariantId, ActorError> {
        match msg {
            Self::Note(ManualNote(v)) => {
                ctx.check_additional_budget(dst, 4)?;
                wire_buf::put_u32_le(dst, *v);
                Ok(VariantId::new(1))
            }
            Self::Add(ManualAdd(a, b)) => {
                ctx.check_additional_budget(dst, 8)?;
                wire_buf::put_u32_le(dst, *a);
                wire_buf::put_u32_le(dst, *b);
                Ok(VariantId::new(2))
            }
        }
    }

    fn decode_variant(
        variant_id: VariantId,
        src: &mut &[u8],
        _ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self, ActorError> {
        match variant_id.as_u32() {
            1 => Ok(Self::Note(ManualNote(wire_buf::get_u32_le(src)?))),
            2 => Ok(Self::Add(ManualAdd(
                wire_buf::get_u32_le(src)?,
                wire_buf::get_u32_le(src)?,
            ))),
            other => Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!("unknown manual variant {other}"),
            )),
        }
    }

    fn encode_reply_for_variant(
        variant_id: VariantId,
        reply: &dyn std::any::Any,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        match variant_id.as_u32() {
            2 => {
                let v = reply
                    .downcast_ref::<u64>()
                    .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?;
                <ManualAdd as RemoteRequestMessage<ManualCustomProto>>::encode_reply(v, dst, ctx)
            }
            _ => Err(ActorError::new(ErrorCode::ProtocolMismatch)),
        }
    }
}

struct ManualCustomActor {
    bonus: u64,
}

impl Actor for ManualCustomActor {
    type Protocol = ManualCustomProto;
}

impl ManualCustomProtoHandler for ManualCustomActor {
    fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: ManualNote) {
        self.bonus += u64::from(msg.0);
    }

    fn handle_add(&mut self, _ctx: &mut Context<Self>, req: ManualAdd) -> u64 {
        u64::from(req.0) + u64::from(req.1) + self.bonus
    }
}

#[tokio::test]
async fn g17_bug12_manual_remote_custom_codec_end_to_end_tcp() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let srv = ActorSystem::new(routed_cfg("g17-b12-srv", 0x6112, None)).unwrap();
    let cli = ActorSystem::new(routed_cfg("g17-b12-cli", 0x6112, None)).unwrap();

    let ep = srv.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let actor = srv
        .spawn_ready(ManualCustomActor { bonus: 10 })
        .await
        .unwrap();
    srv.publish(actor, ep).await.unwrap();

    let remote = cli
        .remote_actor::<ManualCustomProto>(ConnectConfig::tcp(ep.addr))
        .await
        .expect("G17-BUG-12: remote = \"manual\" with custom codec 100 must wire up end-to-end");

    let ac = cli.async_client();
    ac.mail(ManualNote(5)).send(&remote).unwrap();
    let sum = ac
        .mail(ManualAdd(20, 7))
        .request(&remote, Duration::from_secs(3))
        .await
        .expect("custom codec 100 request/reply must succeed");
    assert_eq!(sum, 42);

    cli.shutdown().await.unwrap();
    srv.shutdown().await.unwrap();
}

// ── G17-BUG-13, G17-BUG-14 & G17-BUG-23: SerdeWincode & WireEncode limits/panic ──

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum SerdeWincodeZstVariantEnum {
    EmptyStruct { _m: PhantomData<u8> },
    EmptyTuple((), ()),
    BombStruct { arr: Vec<()> },
}

#[test]
fn g17_bug13_bug14_bug23_wincode_serde_and_binary_codec_limits_and_panic_restore() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        max_frame_size: 4 * 1024 * 1024,
        ..Default::default()
    })
    .unwrap();

    // 1. `G17-BUG-13`: Cumulative byte/str length across two fields > 1,000,000 MUST be
    //    rejected BEFORE the byte or string visitor allocates/scans!
    #[allow(dead_code)]
    struct RawByteBuf(Vec<u8>);
    impl<'de> Deserialize<'de> for RawByteBuf {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> serde::de::Visitor<'de> for V {
                type Value = RawByteBuf;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("byte buf")
                }
                fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                    Ok(RawByteBuf(v))
                }
                fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                    Ok(RawByteBuf(v.to_vec()))
                }
            }
            deserializer.deserialize_byte_buf(V)
        }
    }

    let mut raw_two_bytes = BytesMut::new();
    wire_buf::put_u64_le(&mut raw_two_bytes, 600_000);
    raw_two_bytes.resize(raw_two_bytes.len() + 600_000, b'a');
    wire_buf::put_u64_le(&mut raw_two_bytes, 400_001);
    raw_two_bytes.resize(raw_two_bytes.len() + 400_001, b'b');

    let mut rd: &[u8] = &raw_two_bytes;
    let mut dctx = DecodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::decode::<(RawByteBuf, RawByteBuf)>(&mut rd, &mut dctx)
            .err()
            .expect("second field must fail CollectionTooLarge")
            .code,
        ErrorCode::CollectionTooLarge
    );

    let mut rd_str: &[u8] = &raw_two_bytes;
    let mut dctx_str = DecodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::decode::<(String, String)>(&mut rd_str, &mut dctx_str)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );

    // 2. `G17-BUG-14`: 5,000 enum variants with 4B discriminant + ZST fields succeed symmetrically,
    //    while `BombStruct { arr: [(); 5_000] }` is STILL rejected with `CollectionTooLarge`!
    let valid_5000: Vec<SerdeWincodeZstVariantEnum> = (0..5_000)
        .map(|i| {
            if i % 2 == 0 {
                SerdeWincodeZstVariantEnum::EmptyStruct { _m: PhantomData }
            } else {
                SerdeWincodeZstVariantEnum::EmptyTuple((), ())
            }
        })
        .collect();
    let mut bbuf = BytesMut::new();
    let mut ectx = EncodeCtx::new(&sys);
    SerdeWincodeCodec::encode(&valid_5000, &mut bbuf, &mut ectx)
        .expect("G17-BUG-14: 4B-discriminant enum variants with ZST fields must encode");
    let mut brd: &[u8] = &bbuf;
    let mut bdctx = DecodeCtx::new(&sys);
    let decoded =
        SerdeWincodeCodec::decode::<Vec<SerdeWincodeZstVariantEnum>>(&mut brd, &mut bdctx)
            .expect("G17-BUG-14: 4B-discriminant enum variants with ZST fields must decode");
    assert_eq!(decoded.len(), 5_000);

    let bomb = SerdeWincodeZstVariantEnum::BombStruct {
        arr: vec![(); 5_000],
    };
    bbuf.clear();
    let mut ectx_bomb = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&bomb, &mut bbuf, &mut ectx_bomb)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );

    // 3. `G17-BUG-23`: Panicking `Deserialize` MUST still restore `the decoder scope`,
    //    and `Vec::wire_encode` / `encode_actor_ref` MUST reject tight budget BEFORE writing bytes!
    struct PanicDe;
    impl<'de> Deserialize<'de> for PanicDe {
        fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            panic!("intentional deserialize panic");
        }
    }
    let mut pctx = DecodeCtx::new(&sys);
    let mut tiny_in: &[u8] = &[1u8, 2, 3, 4];
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = SerdeWincodeCodec::decode::<PanicDe>(&mut tiny_in, &mut pctx);
    }));
    assert!(caught.is_err());
    // Subsequent decode on the SAME `DecodeCtx` must still work cleanly with restored hint cap!
    let mut ok_buf = BytesMut::new();
    let mut ok_enc = EncodeCtx::new(&sys);
    let big_vec: Vec<u32> = (0..100).collect();
    SerdeWincodeCodec::encode(&big_vec, &mut ok_buf, &mut ok_enc).unwrap();
    let mut ok_rd: &[u8] = &ok_buf;
    let decoded_after_panic: Vec<u32> = SerdeWincodeCodec::decode(&mut ok_rd, &mut pctx).unwrap();
    assert_eq!(decoded_after_panic, big_vec);

    let tiny_sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        max_frame_size: 2,
        max_write_queue_bytes: 2,
        ..Default::default()
    })
    .unwrap();
    let mut dst_vec = BytesMut::new();
    let mut vec_enc = EncodeCtx::new(&tiny_sys);
    assert_eq!(
        Vec::<u8>::new()
            .wire_encode(&mut dst_vec, &mut vec_enc)
            .unwrap_err()
            .code,
        ErrorCode::FrameTooLarge
    );
    assert_eq!(
        dst_vec.len(),
        0,
        "G17-BUG-23: Vec::wire_encode must check 4B length budget BEFORE writing prefix"
    );

    tiny_sys.shutdown_blocking().unwrap();
    sys.shutdown_blocking().unwrap();
}

// ── G17-BUG-15: Panicking delegate `into_protocol` releases remote relay ────

#[derive(Clone, Debug, WireCodec)]
struct DelegatePingReq(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug15_del_target",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum DelegateTargetProto {
    #[request(reply = u64)]
    Ping(DelegatePingReq),
}

struct DelegateTargetActor;

impl Actor for DelegateTargetActor {
    type Protocol = DelegateTargetProto;
}

impl DelegateTargetProtoHandler for DelegateTargetActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, req: DelegatePingReq) -> u64 {
        req.0
    }
}

struct PanickingDelegateReq;

impl RequestMessage<DelegateTargetProto> for PanickingDelegateReq {
    type Reply = u64;
    const VARIANT_ID: VariantId =
        <DelegatePingReq as RequestMessage<DelegateTargetProto>>::VARIANT_ID;

    fn into_protocol(self) -> DelegateTargetProto {
        panic!("intentional panic inside RequestMessage::into_protocol during delegation");
    }

    fn decode_remote_reply(
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self::Reply, ActorError> {
        <DelegatePingReq as RequestMessage<DelegateTargetProto>>::decode_remote_reply(src, ctx)
    }
}

#[derive(Clone, Debug)]
struct TriggerPanicDelegate;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.v03.g17_bug15_frontend", version = 1)]
enum FrontendDelegateProto {
    #[request(reply = u64, deferred)]
    Trigger(TriggerPanicDelegate),
}

struct FrontendDelegateActor {
    remote_target: ActorRef<DelegateTargetProto>,
}

impl Actor for FrontendDelegateActor {
    type Protocol = FrontendDelegateProto;
}

impl FrontendDelegateProtoHandler for FrontendDelegateActor {
    fn handle_trigger(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: TriggerPanicDelegate,
        promise: ResponsePromise<u64>,
    ) {
        let _ = promise.delegate(&self.remote_target, PanickingDelegateReq);
    }
}

#[tokio::test]
async fn g17_bug15_panicking_delegate_into_protocol_releases_remote_relay_immediately() {
    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let node_a = ActorSystem::new(routed_cfg("g17-b15-a", 0x6115, None)).unwrap();
    let node_b = ActorSystem::new(routed_cfg("g17-b15-b", 0x6115, None)).unwrap();
    let ep_b = node_b.open(ListenConfig::tcp(loop_addr)).await.unwrap();
    let target_b = node_b.spawn_ready(DelegateTargetActor).await.unwrap();
    node_b.publish(target_b, ep_b).await.unwrap();

    let remote_b = node_a
        .remote_actor::<DelegateTargetProto>(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();

    let frontend = node_a
        .spawn_ready(FrontendDelegateActor {
            remote_target: remote_b,
        })
        .await
        .unwrap();

    let cli = node_a.async_client();
    let err = cli
        .mail(TriggerPanicDelegate)
        .request(&frontend, Duration::from_secs(3))
        .await
        .expect_err("panicking delegate must fail caller immediately with BrokenPromise");
    assert_eq!(err, RequestError::BrokenPromise);
    assert_eq!(
        node_a.snapshot().in_flight_internal_requests,
        0,
        "G17-BUG-15: panicking remote delegation must release relay slot immediately, not wait 300s"
    );

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
}

// ── G17-BUG-16: Bounded `ack_writes` on TCP (lossless byte sum) & UDP ───────

#[derive(Protocol, Debug)]
#[protocol(name = "test.v03.g17_bug16_tcp_ack", version = 1, async)]
enum TcpAckProto {
    Tcp(TcpConnEvent),
}

struct TcpAckActor {
    gate: Arc<Notify>,
    acked_bytes: Arc<AtomicUsize>,
    done: Arc<Notify>,
    expected_bytes: usize,
}

impl Actor for TcpAckActor {
    type Protocol = TcpAckProto;
}

impl TcpAckProtoHandler for TcpAckActor {
    async fn handle_tcp(&mut self, _ctx: &mut Context<Self>, ev: TcpConnEvent) {
        if let TcpConnEvent::WriteAck { written, .. } = ev {
            // Pause on the first ack until all writes have been flushed into the
            // bounded ack queue to force overflow coalescing (`G17-BUG-16`).
            self.gate.notified().await;
            let bytes = written as usize;
            let total = self.acked_bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
            if total >= self.expected_bytes {
                self.done.notify_one();
            }
        }
    }
}

#[tokio::test]
async fn g17_bug16_io_ack_writes_bounded_and_conserves_written_bytes() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    const WRITES: usize = 200;
    const CHUNK: usize = 128;
    const EXPECTED: usize = WRITES * CHUNK;

    let peer_done = Arc::new(Notify::new());
    let peer_done_srv = Arc::clone(&peer_done);
    let srv_task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut total = 0usize;
        let mut buf = [0u8; 4096];
        while total < EXPECTED {
            let n = sock.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            total += n;
        }
        peer_done_srv.notify_one();
        total
    });

    let gate = Arc::new(Notify::new());
    let acked_bytes = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(Notify::new());
    let actor = sys
        .spawn_ready(TcpAckActor {
            gate: Arc::clone(&gate),
            acked_bytes: Arc::clone(&acked_bytes),
            done: Arc::clone(&done),
            expected_bytes: EXPECTED,
        })
        .await
        .unwrap();

    let cfg = TcpConnConfig {
        ack_writes: true,
        max_write_queue_frames: 64,
        ..Default::default()
    };
    let conn = TcpClient::connect(&sys, addr, cfg, actor, TcpAckProto::Tcp)
        .await
        .unwrap();

    let payload = Bytes::from(vec![0x42u8; CHUNK]);
    for _ in 0..WRITES {
        conn.writer().write_async(payload.clone()).await.unwrap();
    }
    // Wait until peer has received ALL 200 writes (so writer pushed 200 acks while
    // actor was blocked at `gate`, forcing bounded ack_queue overflow coalescing!).
    tokio::time::timeout(Duration::from_secs(3), peer_done.notified())
        .await
        .expect("peer must receive all bytes");

    // Release gate repeatedly so every coalesced ack drains cleanly.
    let gate_driver = tokio::spawn({
        let gate = Arc::clone(&gate);
        let done = Arc::clone(&done);
        let acked = Arc::clone(&acked_bytes);
        async move {
            while acked.load(Ordering::Acquire) < EXPECTED {
                gate.notify_one();
                tokio::task::yield_now().await;
            }
            done.notify_one();
        }
    });

    tokio::time::timeout(Duration::from_secs(3), done.notified())
        .await
        .expect(
            "G17-BUG-16: bounded TCP ack_queue must conserve 100% of written bytes across overflow",
        );
    gate_driver.abort();
    assert_eq!(acked_bytes.load(Ordering::Acquire), EXPECTED);
    assert_eq!(srv_task.await.unwrap(), EXPECTED);

    // UDP `ack_writes: true` bounded ack queue smoke test.
    let udp_sink = sys.spawn_ready(UdpSinkActor).await.unwrap();
    let udp_peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = udp_peer.local_addr().unwrap();
    let ucfg = UdpConfig {
        ack_writes: true,
        max_write_queue_datagrams: 64,
        ..Default::default()
    };
    let udp = UdpEndpoint::bind(
        &sys,
        "127.0.0.1:0".parse().unwrap(),
        ucfg,
        udp_sink,
        UdpSinkProto::Udp,
    )
    .await
    .unwrap();
    for _ in 0..150 {
        let _ = udp
            .send_to_async(peer_addr, Bytes::from_static(b"hi"))
            .await;
    }

    drop(conn);
    drop(udp);
    sys.shutdown().await.unwrap();
}

// ── G17-BUG-18: BroadcastActor rolling upgrade forwards min_compatible_version ─

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
struct FeedEventV1 {
    seq: u32,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug18_roll_bc",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum RollBcV1 {
    #[variant(id = 1)]
    #[broadcast]
    Tick(FeedEventV1),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FeedEventV2 {
    seq: u32,
    tag: u16,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "test.v03.g17_bug18_roll_bc",
    version = 2,
    min_compatible_version = 1,
    codec = "raf_binary",
    remote = "manual"
)]
enum RollBcV2 {
    #[variant(id = 1)]
    #[broadcast]
    Tick(FeedEventV2),
}

impl RemoteProtocol for RollBcV2 {
    fn encode_variant(
        msg: &Self,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<VariantId, ActorError> {
        match msg {
            Self::Tick(ev) => {
                ctx.check_additional_budget(dst, 6)?;
                wire_buf::put_u32_le(dst, ev.seq);
                wire_buf::put_u16_le(dst, ev.tag);
                Ok(VariantId::new(1))
            }
        }
    }

    fn decode_variant(
        variant_id: VariantId,
        src: &mut &[u8],
        _ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self, ActorError> {
        match variant_id.as_u32() {
            1 => Ok(Self::Tick(FeedEventV2 {
                seq: wire_buf::get_u32_le(src)?,
                tag: wire_buf::get_u16_le(src)?,
            })),
            _ => Err(ActorError::new(ErrorCode::ProtocolMismatch)),
        }
    }

    fn decode_variant_for_version(
        peer_version: ProtocolVersion,
        variant_id: VariantId,
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self, ActorError> {
        if peer_version == ProtocolVersion::new(1) && variant_id.as_u32() == 1 {
            let v1 = FeedEventV1::wire_decode(src, ctx)?;
            return Ok(Self::Tick(FeedEventV2 {
                seq: v1.seq,
                tag: 999,
            }));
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

struct RollBcV2Sub {
    tx: mpsc::UnboundedSender<FeedEventV2>,
}

impl Actor for RollBcV2Sub {
    type Protocol = RollBcV2;
}

impl RollBcV2Handler for RollBcV2Sub {
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, msg: &FeedEventV2) {
        let _ = self.tx.send(msg.clone());
    }
}

#[tokio::test]
async fn g17_bug18_broadcast_actor_rolling_upgrade_forwards_min_compatible_version() {
    assert_eq!(
        <BroadcastMessage<RollBcV2> as raf::Protocol>::MIN_COMPATIBLE_VERSION,
        ProtocolVersion::new(1)
    );

    let loop_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let node_v2 = ActorSystem::new(routed_cfg("g17-b18-v2", 0x6118, None)).unwrap();
    let node_v1 = ActorSystem::new(routed_cfg("g17-b18-v1", 0x6118, None)).unwrap();
    let ep_v2 = node_v2.open(ListenConfig::tcp(loop_addr)).await.unwrap();

    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub_v2 = node_v2.spawn_ready(RollBcV2Sub { tx }).await.unwrap();
    let bc_v2 = node_v2
        .spawn_ready(BroadcastActor::<RollBcV2>::new())
        .await
        .unwrap();
    node_v2
        .async_client()
        .mail(BroadcastMessage::Subscribe(sub_v2))
        .send(&bc_v2)
        .unwrap();
    node_v2.publish(bc_v2, ep_v2).await.unwrap();

    // v1 node looks up v2 BroadcastActor and publishes a v1 event!
    let remote_bc_v1 = node_v1
        .remote_actor::<BroadcastMessage<RollBcV1>>(ConnectConfig::tcp(ep_v2.addr))
        .await
        .expect(
            "G17-BUG-18: BroadcastMessage<RollBcV2> must accept v1 peer via MIN_COMPATIBLE_VERSION",
        );
    node_v1
        .async_client()
        .mail(BroadcastMessage::publish_msg(FeedEventV1 { seq: 1234 }))
        .send(&remote_bc_v1)
        .unwrap();

    let got = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("v2 subscriber must receive migrated v1 broadcast")
        .unwrap();
    assert_eq!(
        got,
        FeedEventV2 {
            seq: 1234,
            tag: 999
        }
    );

    node_v1.shutdown().await.unwrap();
    node_v2.shutdown().await.unwrap();
}

// ── G17-BUG-19: AsyncClient::monitor / monitor_node shutdown cleanup ────────

#[tokio::test]
async fn g17_bug19_async_client_monitor_shutdown_cleanup() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let target = sys.spawn_ready(Bug07TargetActor).await.unwrap();
    let client = sys.async_client();

    let m1 = client.monitor(&target);
    let nm1 = client.monitor_node(NodeId::new(999_888));
    assert!(client.active_pending_requests() >= 1);

    let c_wait = client.clone();
    let wait_m = tokio::spawn(async move { c_wait.wait_down(m1).await });
    let c_nwait = client.clone();
    let wait_nm = tokio::spawn(async move { c_nwait.wait_node_down(nm1).await });

    sys.shutdown().await.unwrap();

    let _ = tokio::time::timeout(Duration::from_secs(3), wait_m)
        .await
        .expect("wait_down must resolve on shutdown")
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), wait_nm)
        .await
        .expect("wait_node_down must resolve on shutdown")
        .unwrap();

    // Post-shutdown `monitor` and `monitor_node` must fail with `SystemShutdown`
    // and NEVER leak quota.
    let m_after = client.monitor(&target);
    assert_eq!(
        client.wait_down(m_after).await,
        Err(RequestError::SystemShutdown)
    );
    let nm_after = client.monitor_node(NodeId::new(777_666));
    assert_eq!(
        client.wait_node_down(nm_after).await,
        Err(RequestError::SystemShutdown)
    );
    assert_eq!(client.active_pending_requests(), 0);
}

// ── G17-BUG-20: ListenConfig::validate matches WireActorRef IP checks ───────

#[test]
fn g17_bug20_listen_config_validate_matches_wire_actor_ref() {
    let bind: SocketAddr = "0.0.0.0:0".parse().unwrap();

    // Invalid `advertised_addr` without `advertised_host`:
    for bad in [
        "127.0.0.1:0",
        "0.0.0.0:9000",
        "[::]:9000",
        "[::ffff:0.0.0.0]:9000",
        "224.0.0.1:9000",
        "255.255.255.255:9000",
        "[::ffff:224.0.0.1]:9000",
        "[::ffff:255.255.255.255]:9000",
        "[ff02::1]:9000",
    ] {
        let cfg = ListenConfig::tcp(bind).with_advertised_addr(bad.parse().unwrap());
        assert_eq!(
            cfg.validate().unwrap_err().code,
            ErrorCode::InvalidArgument,
            "advertised_addr `{bad}` must be rejected"
        );
    }

    // Multicast/broadcast STILL rejected even when `advertised_host` is present:
    for bad in ["224.0.0.1:9000", "255.255.255.255:9000"] {
        let cfg = ListenConfig::tcp(bind)
            .with_advertised_addr(bad.parse().unwrap())
            .with_advertised_host("svc.cluster.local", 9000);
        assert_eq!(
            cfg.validate().unwrap_err().code,
            ErrorCode::InvalidArgument,
            "multicast/broadcast `{bad}` must be rejected even with advertised_host"
        );
    }

    // Invalid IP literals in `advertised_host`:
    for bad_host in ["0.0.0.0", "224.0.0.1", "255.255.255.255"] {
        let cfg = ListenConfig::tcp(bind).with_advertised_host(bad_host, 9000);
        assert_eq!(
            cfg.validate().unwrap_err().code,
            ErrorCode::InvalidArgument,
            "advertised_host `{bad_host}` must be rejected"
        );
    }

    // Valid configs MUST pass!
    assert!(
        ListenConfig::tcp(bind)
            .with_advertised_host("svc.cluster.local", 9000)
            .validate()
            .is_ok()
    );
    assert!(
        ListenConfig::tcp(bind)
            .with_advertised_addr("127.0.0.1:9000".parse().unwrap())
            .validate()
            .is_ok()
    );
    assert!(
        ListenConfig::tcp(bind)
            .with_advertised_addr("0.0.0.0:9000".parse().unwrap())
            .with_advertised_host("svc.cluster.local", 9000)
            .validate()
            .is_ok()
    );
}

// ── G17-PERF-10 & G17-PERF-13: wire_size_hint & ScopedActor single timer ────

#[derive(Debug)]
struct CountingClock {
    inner: Arc<dyn Clock>,
    schedules: AtomicUsize,
}

impl Clock for CountingClock {
    fn now(&self) -> Instant {
        self.inner.now()
    }

    fn schedule(&self, deadline: Instant, task: Box<dyn FnOnce() + Send + 'static>) -> Scheduled {
        self.schedules.fetch_add(1, Ordering::Relaxed);
        self.inner.schedule(deadline, task)
    }
}

#[test]
fn g17_perf10_and_perf13_size_hints_and_scoped_actor_single_custom_timer() {
    // 1. `G17-PERF-10`: `wire_size_hint` on `Result`, `HashMap`, `BTreeMap`, `ActorError`, etc.
    let ok_res: Result<u64, String> = Ok(42);
    assert_eq!(ok_res.wire_size_hint(), 9);
    let err_res: Result<u64, String> = Err("oops".to_owned());
    assert_eq!(err_res.wire_size_hint(), 1 + 4 + 4);

    let mut hm = HashMap::new();
    hm.insert(1u64, 2u64);
    hm.insert(3u64, 4u64);
    assert_eq!(hm.wire_size_hint(), 4 + 2 * 16);

    let mut bm = BTreeMap::new();
    bm.insert(1u32, "hello".to_owned());
    assert_eq!(bm.wire_size_hint(), 4 + 4 + 9);

    let ep = AdvertisedEndpoint {
        addr: "127.0.0.1:8080".parse().unwrap(),
        transport: TransportKind::Tcp,
    };
    assert_eq!(ep.wire_size_hint(), 8);

    let ae = ActorError::with_message(ErrorCode::Custom { domain: 1, code: 2 }, "fail");
    assert_eq!(ae.wire_size_hint(), 5 + 5 + 4);

    let src_addr = ActorAddr::new(NodeId::new(1), raf::ActorId::new(2));
    let exit = Exit {
        source: src_addr,
        reason: ExitReason::Kill,
    };
    assert_eq!(exit.wire_size_hint(), 17);

    let nd = NodeDown {
        node_id: NodeId::new(1),
        error: ActorError::new(ErrorCode::RemoteLinkUnreachable),
    };
    assert_eq!(nd.wire_size_hint(), 8 + 2);

    // 2. `G17-PERF-13`: `ScopedActor::wait_down_timeout` with custom `Clock` schedules
    //    AT MOST ONE timer even across repeated spurious wakeups!
    let base_sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..Default::default()
    })
    .unwrap();
    let counting = Arc::new(CountingClock {
        inner: Arc::clone(base_sys.clock()),
        schedules: AtomicUsize::new(0),
    });
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(2),
        clock: Some(Arc::clone(&counting) as Arc<dyn Clock>),
        ..Default::default()
    })
    .unwrap();

    let target = sys.spawn(Bug07TargetActor).unwrap();
    let waiter_started = Arc::new(AtomicBool::new(false));
    let waiter_started_t = Arc::clone(&waiter_started);
    let target_t = target.clone();
    let sys_t = sys.clone();

    let jh = std::thread::spawn(move || {
        let scoped = sys_t.scoped();
        let m = scoped.monitor(&target_t);
        waiter_started_t.store(true, Ordering::Release);
        scoped.wait_down_timeout(m, Duration::from_secs(5))
    });

    while !waiter_started.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    // Wait until the single custom-clock timer is registered, then kill target.
    let deadline = Instant::now() + Duration::from_secs(2);
    while counting.schedules.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    target.kill();
    let down_got: Down = jh
        .join()
        .unwrap()
        .expect("wait_down_timeout must observe Down");
    assert_eq!(down_got.source, target.addr());
    assert_eq!(down_got.wire_size_hint(), 25);
    assert!(
        counting.schedules.load(Ordering::Relaxed) <= 1,
        "G17-PERF-13: ScopedActor wait_down_timeout must schedule at most 1 custom-clock timer, saw {}",
        counting.schedules.load(Ordering::Relaxed)
    );

    sys.shutdown_blocking().unwrap();
    base_sys.shutdown_blocking().unwrap();
}

// ============================================================================
// G17 Recheck Regressions (R03, R08, R10, R11, R12, R13 & PERF-03 idle shrink)
// ============================================================================

#[tokio::test]
async fn r03_udp_ack_writes_backpressures_losslessly_across_peers_and_zero_len() {
    #[derive(Protocol)]
    enum UdpAckSink {
        Ack(UdpEvent),
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let (target, mut companion) = sys.spawn_companion::<UdpAckSink>(Some(1)).unwrap();

    let peer1 = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer2 = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr1 = peer1.local_addr().unwrap();
    let addr2 = peer2.local_addr().unwrap();

    let handle = UdpEndpoint::bind(
        &sys,
        "127.0.0.1:0".parse().unwrap(),
        UdpConfig {
            ack_writes: true,
            max_write_queue_datagrams: 16,
            ..Default::default()
        },
        target,
        UdpAckSink::Ack,
    )
    .await
    .unwrap();

    // Build 150 datagrams spanning 2 peers, identical lengths, and 0-byte packets.
    let expected: Vec<(SocketAddr, usize)> = (0..150)
        .map(|i| {
            let peer = if i % 2 == 0 { addr1 } else { addr2 };
            let len = if i == 149 {
                2
            } else if i % 15 == 0 {
                0
            } else {
                1
            };
            (peer, len)
        })
        .collect();

    // Spawn concurrent sender & peer receivers while companion is initially paused,
    // proving bounded ack backpressure pauses the sender instead of silently dropping acks.
    let backpressured_hit = Arc::new(Notify::new());
    let bp_hit_tx = Arc::clone(&backpressured_hit);
    let expected_send = expected.clone();
    let h_send = handle.clone();
    let sender_task = tokio::spawn(async move {
        let mut hit_bp = false;
        for (idx, &(dst, len)) in expected_send.iter().enumerate() {
            let data = Bytes::from(vec![0x5Au8; len]);
            if !hit_bp && idx >= 16 {
                match h_send.try_send_to(dst, data.clone()) {
                    Ok(()) => continue,
                    Err(SendError::WriteQueueFull) => {
                        hit_bp = true;
                        bp_hit_tx.notify_one();
                    }
                    Err(err) => panic!("unexpected UDP try_send_to error: {err}"),
                }
            }
            h_send.send_to_async(dst, data).await.unwrap();
        }
        assert!(
            hit_bp,
            "R03: stalled cap=1 consumer must trigger write-admission backpressure at ack window"
        );
    });

    let recv1 = tokio::spawn(async move {
        let mut buf = [0u8; 16];
        let mut count = 0usize;
        while count < 75 {
            let _ = peer1.recv(&mut buf).await.unwrap();
            count += 1;
        }
    });
    let recv2 = tokio::spawn(async move {
        let mut buf = [0u8; 16];
        let mut count = 0usize;
        while count < 75 {
            let _ = peer2.recv(&mut buf).await.unwrap();
            count += 1;
        }
    });

    // Wait until sender genuinely hits backpressure because companion is paused.
    tokio::time::timeout(Duration::from_secs(3), backpressured_hit.notified())
        .await
        .expect("sender must reach backpressure when companion is paused");

    // Now drain ALL 150 `UdpEvent::Sent` acknowledgements and verify 100% lossless
    // order, exact peer address, and exact length (including 0-byte datagrams)!
    let mut got = Vec::with_capacity(expected.len());
    tokio::time::timeout(Duration::from_secs(5), async {
        while got.len() < expected.len() {
            let ev = companion.next().await.expect("companion alive");
            if let CompanionEvent::Message {
                msg:
                    UdpAckSinkBlockingMessage::Ack(UdpEvent::Sent {
                        peer_addr, written, ..
                    }),
                ..
            } = ev
            {
                got.push((peer_addr.expect("peer_addr present"), written));
            }
        }
    })
    .await
    .expect("all 150 lossless UDP Sent acks must arrive once consumer drains");

    sender_task.await.unwrap();
    recv1.await.unwrap();
    recv2.await.unwrap();
    assert_eq!(
        got, expected,
        "R03: UDP Sent acks must be 100% lossless, ordered, and preserve peer/zero-len boundaries"
    );

    handle.close();
    drop(companion);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn r08_purely_routed_spawn_cancel_works_without_direct_link() {
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, WireCodec)]
    struct PureRoutedArgs {
        tag: u32,
    }
    impl SpawnArgs for PureRoutedArgs {
        const ARGS_PROTOCOL_ID: ProtocolId = stable_protocol_id("test.g17.r08.args");
        const ARGS_PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const ARGS_CODEC_ID: CodecId = CodecId::RAF_BINARY;
        fn encode_spawn_args(
            &self,
            dst: &mut BytesMut,
            ctx: &mut EncodeCtx<'_>,
        ) -> Result<(), ActorError> {
            self.wire_encode(dst, ctx)
        }
        fn decode_spawn_args(src: &mut &[u8], ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
            Self::wire_decode(src, ctx)
        }
    }

    #[derive(Protocol)]
    #[protocol(remote, codec = "raf_binary")]
    enum PureRoutedProto {
        #[request(reply = u32)]
        Ping(u32),
    }

    struct BlockingStartActor {
        started: Arc<Notify>,
        gate: Arc<Notify>,
        exited: Arc<Notify>,
    }
    impl Actor for BlockingStartActor {
        type Protocol = PureRoutedProto;
        async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
            self.started.notify_one();
            self.gate.notified().await;
            Ok(())
        }
        fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
            self.exited.notify_one();
        }
    }
    impl PureRoutedProtoHandler for BlockingStartActor {
        fn handle_ping(&mut self, _ctx: &mut Context<Self>, v: u32) -> u32 {
            v
        }
    }

    let mk_cfg = |name: &str, node: u64, nonce: u64| ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0x0008_0808),
        allow_indirect_routing: true,
        max_route_hops: 4,
        node_id_generator: Some(
            raf::id::DeterministicIdentityGenerator::new(node, nonce).into_arc(),
        ),
        ..Default::default()
    };

    let node_a = ActorSystem::new(mk_cfg("r08-a", 8801, 100)).unwrap();
    let relay_b = ActorSystem::new(mk_cfg("r08-b", 8802, 200)).unwrap();
    let node_c = ActorSystem::new(mk_cfg("r08-c", 8803, 300)).unwrap();

    let ep_b = relay_b
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let ep_c = node_c
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();

    node_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
    relay_b
        .connect(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    node_a
        .add_route(node_c.node_id(), relay_b.node_id())
        .unwrap();
    node_c
        .add_route(node_a.node_id(), relay_b.node_id())
        .unwrap();

    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let exited = Arc::new(Notify::new());
    let (s_f, g_f, e_f) = (Arc::clone(&started), Arc::clone(&gate), Arc::clone(&exited));
    node_c
        .register_factory::<PureRoutedArgs, BlockingStartActor, _>(
            "pure_routed_cancel",
            move |_| {
                Ok(BlockingStartActor {
                    started: Arc::clone(&s_f),
                    gate: Arc::clone(&g_f),
                    exited: Arc::clone(&e_f),
                })
            },
            FactoryOptions::default(),
        )
        .unwrap();

    {
        let spawn_fut = node_a.remote_spawn::<PureRoutedArgs, PureRoutedProto>(
            node_c.node_id(),
            "pure_routed_cancel",
            PureRoutedArgs { tag: 1 },
            Duration::from_secs(10),
        );
        tokio::pin!(spawn_fut);
        tokio::select! {
            res = &mut spawn_fut => panic!("spawn should block on gate, got {res:?}"),
            _ = started.notified() => {}
        }
        // Scope exits here, dropping the pinned `remote_spawn` future WITHOUT
        // opening any direct A <-> C connection. Must send incarnation-tagged
        // routed `VARIANT_CANCEL_SPAWN` and kill the actor on C.
    }
    tokio::time::timeout(Duration::from_secs(3), exited.notified())
        .await
        .expect("R08: purely routed cancel must cancel remote actor without direct link");

    gate.notify_waiters();
    node_a.shutdown().await.unwrap();
    relay_b.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
}

#[tokio::test]
async fn r10_wincode_serde_zst_order_symmetric_across_zero_one_and_full_remaining_budget() {
    use std::marker::PhantomData;

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    fn round<T: Serialize + serde::de::DeserializeOwned>(
        sys: &ActorSystem,
        item: &T,
        bytes: &[u8],
    ) -> (bool, bool) {
        let enc = SerdeWincodeCodec::encode(item, &mut BytesMut::new(), &mut EncodeCtx::new(sys));
        let dec = SerdeWincodeCodec::decode::<T>(&mut &bytes[..], &mut DecodeCtx::new(sys));
        (enc.is_ok(), dec.is_ok())
    }

    for prefix_zsts in [0usize, 4095, 4096] {
        let a = (vec![(); prefix_zsts], (PhantomData::<u8>, 1u64));
        let b = (vec![(); prefix_zsts], (1u64, PhantomData::<u8>));
        let bytes = wincode::serialize(&a).unwrap();
        assert_eq!(bytes, wincode::serialize(&b).unwrap());
        let res_a = round(&sys, &a, &bytes);
        let res_b = round(&sys, &b, &bytes);
        assert_eq!(
            res_a,
            (true, true),
            "R10: (PhantomData, u64) with prefix_zsts={prefix_zsts} must succeed"
        );
        assert_eq!(
            res_a, res_b,
            "R10: SerdeWincode ZST field order must be symmetric at prefix_zsts={prefix_zsts}"
        );
    }

    // Pure-ZST fixed array `[(); 1]` after exhausting all 4,096 ZST units MUST still fail!
    let pure_zst_over = (vec![(); 4096], [(); 1]);
    let over_bytes = wincode::serialize(&pure_zst_over).unwrap();
    assert_eq!(
        SerdeWincodeCodec::encode(
            &pure_zst_over,
            &mut BytesMut::new(),
            &mut EncodeCtx::new(&sys)
        )
        .unwrap_err()
        .code,
        ErrorCode::CollectionTooLarge
    );
    assert_eq!(
        SerdeWincodeCodec::decode::<(Vec<()>, [(); 1])>(
            &mut &over_bytes[..],
            &mut DecodeCtx::new(&sys)
        )
        .unwrap_err()
        .code,
        ErrorCode::CollectionTooLarge
    );

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn r11_direct_wire_encode_enforces_budget_before_mutating_dst() {
    let sys = ActorSystem::new(ActorSystemConfig {
        max_frame_size: 64,
        ..Default::default()
    })
    .unwrap();

    fn assert_rejected_without_mutation<T: WireEncode>(sys: &ActorSystem, item: T) {
        let mut v = BytesMut::zeroed(64);
        let mut ctx = EncodeCtx::new(sys);
        let err = item
            .wire_encode(&mut v, &mut ctx)
            .expect_err("R11: encoding onto full 64B budget must fail with FrameTooLarge");
        assert_eq!(err.code, ErrorCode::FrameTooLarge);
        assert_eq!(
            v.len(),
            64,
            "R11: failed wire_encode must not mutate dst past frame budget"
        );
    }

    assert_rejected_without_mutation(&sys, Vec::<u8>::new());
    assert_rejected_without_mutation(&sys, None::<u8>);
    assert_rejected_without_mutation(&sys, Ok::<(), u32>(()));
    assert_rejected_without_mutation(&sys, Err::<u32, ()>(()));
    assert_rejected_without_mutation(&sys, true);
    assert_rejected_without_mutation(&sys, 1u64);
    assert_rejected_without_mutation(&sys, ExitReason::Normal);
    assert_rejected_without_mutation(&sys, ErrorCode::InvalidArgument);
    assert_rejected_without_mutation(&sys, RequestError::Timeout);
    assert_rejected_without_mutation(
        &sys,
        AdvertisedEndpoint::tcp("127.0.0.1:8080".parse().unwrap()),
    );

    // Exact boundary fit (63 bytes used -> 1-byte bool & None::<u8> succeed at 64B).
    {
        let mut v = BytesMut::zeroed(63);
        let mut ctx = EncodeCtx::new(&sys);
        true.wire_encode(&mut v, &mut ctx).unwrap();
        assert_eq!(v.len(), 64);
    }
    {
        let mut v = BytesMut::zeroed(63);
        let mut ctx = EncodeCtx::new(&sys);
        None::<u8>.wire_encode(&mut v, &mut ctx).unwrap();
        assert_eq!(v.len(), 64);
    }

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn r12_encode_frame_in_place_restores_dst_and_ctx_on_panic_unwind() {
    use raf::remote::frame::{FrameKind, encode_frame_in_place};

    let sys = ActorSystem::new(ActorSystemConfig {
        max_frame_size: 64,
        ..Default::default()
    })
    .unwrap();

    let mut out = BytesMut::from(&b"prior"[..]);
    let mut ctx = EncodeCtx::new(&sys);
    let before_budget = ctx.remaining_frame_budget(&out);
    assert_eq!(before_budget, 59);

    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = encode_frame_in_place(&mut out, FrameKind::OneWay, 0, &mut ctx, |dst, _| {
            dst.extend_from_slice(b"partial");
            panic!("test codec unwind");
        });
    }));
    assert!(panicked.is_err());
    assert_eq!(
        out.as_ref(),
        b"prior",
        "R12: panic inside encode_frame_in_place must roll back dst to prior prefix automatically"
    );
    assert_eq!(
        ctx.remaining_frame_budget(&out),
        before_budget,
        "R12: panic inside encode_frame_in_place must restore EncodeCtx frame_start and quotas"
    );

    // Immediately encode a valid frame into the same buffer & ctx with zero manual cleanup.
    encode_frame_in_place(&mut out, FrameKind::Pong, 0, &mut ctx, |dst, _| {
        dst.extend_from_slice(&42u64.to_le_bytes());
        Ok(())
    })
    .expect("subsequent encode_frame_in_place after caught panic must succeed cleanly");
    assert_eq!(&out[..5], b"prior");
    assert_eq!(out.len(), 5 + 8 + 8);

    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn r13_io_config_rejects_overflow_queue_limits_without_panicking() {
    #[derive(Protocol)]
    enum IoSink {
        Udp(UdpEvent),
        Tcp(TcpConnEvent),
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let (who, companion) = sys.spawn_companion::<IoSink>(None).unwrap();

    let bad_udp = UdpConfig {
        ack_writes: true,
        max_write_queue_datagrams: usize::MAX,
        ..Default::default()
    };
    assert_eq!(
        bad_udp.validate().unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let udp_res = UdpEndpoint::bind(
        &sys,
        "127.0.0.1:0".parse().unwrap(),
        bad_udp,
        who.clone(),
        IoSink::Udp,
    )
    .await;
    assert_eq!(udp_res.unwrap_err().code, ErrorCode::InvalidArgument);

    let bad_tcp = TcpConnConfig {
        ack_writes: true,
        max_write_queue_frames: usize::MAX,
        ..Default::default()
    };
    assert_eq!(
        bad_tcp.validate().unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let tcp_res = TcpClient::connect(
        &sys,
        "127.0.0.1:9".parse().unwrap(),
        bad_tcp,
        who,
        IoSink::Tcp,
    )
    .await;
    assert_eq!(tcp_res.unwrap_err().code, ErrorCode::InvalidArgument);

    drop(companion);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn perf03_frame_decoder_reclaims_buffer_to_2kib_when_hot_stream_goes_idle() {
    use raf::remote::frame::{FrameDecoder, FrameHeader, FrameKind};
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context as TaskCtx, Poll, Waker};
    use tokio::io::{AsyncRead, ReadBuf};

    struct BurstThenIdle {
        data: Vec<u8>,
        pos: usize,
        reads: usize,
    }
    impl AsyncRead for BurstThenIdle {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut TaskCtx<'_>,
            b: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if self.pos == self.data.len() {
                return Poll::Pending;
            }
            self.reads += 1;
            let n = b.remaining().min(self.data.len() - self.pos);
            b.put_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Poll::Ready(Ok(()))
        }
    }

    let mut frame = FrameHeader::new(FrameKind::OneWay, 0, 56)
        .to_bytes()
        .to_vec();
    frame.resize(64, 0);

    for n in [1024usize, 2016usize] {
        let mut input = BurstThenIdle {
            data: frame.repeat(n),
            pos: 0,
            reads: 0,
        };
        let mut decoder = FrameDecoder::new(16 * 1024 * 1024);
        let initial = decoder.buffer_capacity();
        assert_eq!(initial, 2_048);

        for _ in 0..n {
            assert!(decoder.read_next_frame(&mut input).await.unwrap().is_some());
        }
        // Stream now goes idle -> single poll returns Pending AND reclaims
        // buffer capacity back to 2 KiB (`PERF-03`)!
        {
            let mut fut = std::pin::pin!(decoder.read_next_frame(&mut input));
            assert!(
                fut.as_mut()
                    .poll(&mut TaskCtx::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert!(
            input.reads <= 8,
            "PERF-03: adaptive scaling must keep burst reads low for {n} frames, saw {}",
            input.reads
        );
        assert_eq!(decoder.buffered_len(), 0);
        assert_eq!(
            decoder.buffer_capacity(),
            2_048,
            "PERF-03: idle FrameDecoder must shrink buffer capacity back to 2 KiB, got {}",
            decoder.buffer_capacity()
        );
    }
}
