#![cfg(all(feature = "remote", feature = "macros"))]

//! S31 / S55 Multi-Process Chaos Stress & Long-Running Soak Test Driver
//! (SPEC §18, §22.5, `engineering/05-testing-strategy.md` §3.5, `Stage2/05` S55).
//!
//! Provides:
//! 1. `soak_chaos_ci_smoke`: Fast high-intensity multi-process chaos & leak
//!    convergence test executed on every release CI run (~3–8s in `--release`).
//! 2. `soak_chaos_long_running_24h_to_72h` (`#[ignore]`): Long-running
//!    24–72 hour release-gate soak driver (override duration with
//!    `RAF_SOAK_DURATION_SECS`, default 86,400s).
//!
//! Exercises concurrently across multiple OS processes & v0.2 subsystems:
//! - High-frequency ephemeral actor creation, messaging & `Unreachable` GC.
//! - High-frequency `publish_named` / `unpublish_named` & `remote_lookup`.
//! - `Stash<P>` deferred-request + one-way stashing, unstashing, kill-bounce,
//!   and `IdleTimeout` self-termination (`ShardedWheelClock`).
//! - `fan_out_request` (`select_all` + `select_any` early cancellation) across
//!   local and remote actors.
//! - `ActorCompanion<P>` pull-based external event loops & drop-bounce cleanup.
//! - Multi-subscriber `Multicaster<P>` fan-out with dying/slow subscribers.
//! - Cross-process DNS `localhost` + `raf_binary` (`#[derive(WireCodec)]`) RPC,
//!   `remote_spawn`, optional TLS DNS SNI (`feature = "tls"`), and periodic
//!   `SIGKILL` chaos restarts & reconnects.
//! - `raf::io` (`feature = "io"`) `TcpServer` (per-connection + `max_connections`
//!   RAII guard), `TcpClient::connect_host("localhost", ...)` (`LengthPrefixed`
//!   framing + chaotic mid-stream drops + optional mTLS), and `UdpEndpoint`
//!   concurrent datagram bursts.
//! - Linux `/proc/self` telemetry sampling (`VmRSS`, open FDs, OS threads) and
//!   strict `ActorSystem::snapshot()` (`SystemSnapshot`) convergence assertions.

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
#[cfg(feature = "io")]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use raf::{
    Actor, ActorError, ActorRef, ActorSystem, ActorSystemConfig, CompanionEvent, ConnectConfig,
    Context, DeterministicIdentityGenerator, ExitReason, FactoryOptions, IdleRefMode, IdleRepeat,
    ListenConfig, Multicaster, NodeId, Protocol, RequestError, ResponsePromise, Stash,
    SystemSnapshot, WireCodec,
};

// ── 1. High-Performance `raf_binary` Soak Protocol ───────────────────────────

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
pub struct EchoReq {
    pub seq: u64,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
pub struct BroadcastTick {
    pub wave: u64,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
pub struct CountReq;

#[derive(Protocol, Clone, Debug, PartialEq, Eq)]
#[protocol(
    name = "raf.test.s31.soak_worker",
    version = 1,
    codec = "raf_binary",
    remote
)]
pub enum SoakProto {
    #[request(reply = u64)]
    Echo(EchoReq),
    #[broadcast]
    Tick(BroadcastTick),
    #[request(reply = u64)]
    Count(CountReq),
}

struct SoakWorker {
    seed: u64,
    handled: u64,
}

impl Actor for SoakWorker {
    type Protocol = SoakProto;

    async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
        Ok(())
    }
}

impl SoakProtoHandler for SoakWorker {
    fn handle_echo(&mut self, _ctx: &mut Context<Self>, req: EchoReq) -> u64 {
        self.handled += 1;
        req.seq
            .wrapping_add(self.seed)
            .wrapping_add(req.payload.len() as u64)
    }

    fn handle_tick(&mut self, _ctx: &mut Context<Self>, msg: &BroadcastTick) {
        self.handled = self.handled.wrapping_add(1 + (msg.wave & 1));
    }

    fn handle_count(&mut self, _ctx: &mut Context<Self>, _req: CountReq) -> u64 {
        self.handled
    }
}

// ── 2. v0.2 Stash + IdleTimeout Stateful FSM Protocol ────────────────────────

#[derive(Clone, Debug)]
struct AddWork(u64);

#[derive(Clone, Debug)]
struct UnlockFsm;

#[derive(Clone, Debug)]
struct QueryTotal(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.s55.stash_fsm")]
enum StashFsmProto {
    Add(AddWork),
    Unlock(UnlockFsm),
    #[request(reply = u64, deferred)]
    Query(QueryTotal),
}

enum FsmState {
    Locked,
    Ready,
}

struct StashIdleActor {
    state: FsmState,
    acc: u64,
    stash: Stash<StashFsmProto>,
    idle_timeout: Duration,
}

impl StashIdleActor {
    fn new(idle_timeout: Duration) -> Self {
        Self {
            state: FsmState::Locked,
            acc: 0,
            stash: Stash::new(64),
            idle_timeout,
        }
    }
}

impl Actor for StashIdleActor {
    type Protocol = StashFsmProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        ctx.set_idle_timeout(
            self.idle_timeout,
            IdleRefMode::Strong,
            IdleRepeat::Once,
            |_actor, c| {
                c.quit(ExitReason::Normal);
            },
        );
        Ok(())
    }
}

impl StashFsmProtoHandler for StashIdleActor {
    fn handle_add(&mut self, ctx: &mut Context<Self>, msg: AddWork) {
        match self.state {
            FsmState::Locked => {
                let _ = self.stash.push(ctx, msg);
            }
            FsmState::Ready => {
                self.acc = self.acc.wrapping_add(msg.0);
            }
        }
    }

    fn handle_unlock(&mut self, ctx: &mut Context<Self>, _msg: UnlockFsm) {
        if matches!(self.state, FsmState::Locked) {
            self.state = FsmState::Ready;
            self.stash.unstash_all(ctx);
        }
    }

    fn handle_query(
        &mut self,
        ctx: &mut Context<Self>,
        req: QueryTotal,
        promise: ResponsePromise<u64>,
    ) {
        match self.state {
            FsmState::Locked => {
                let _ = self.stash.push_request(ctx, req, promise);
            }
            FsmState::Ready => {
                promise.deliver(self.acc.wrapping_add(req.0));
            }
        }
    }
}

// ── 3. v0.2 `raf::io` TCP / UDP Chaos Actors (`feature = "io"`) ──────────────

#[cfg(feature = "io")]
mod io_chaos {
    use super::*;
    use bytes::Bytes;
    use raf::io::{
        LengthEndian, ReadPolicy, TcpClient, TcpConnConfig, TcpConnEvent, TcpServer,
        TcpServerConfig, TcpWriterHandle, UdpConfig, UdpEndpoint, UdpEvent, UdpHandle,
    };
    use tokio::sync::Notify;

    #[derive(Clone, Debug)]
    struct TcpEv(TcpConnEvent);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.s55.io_tcp")]
    enum IoTcpProto {
        Event(TcpEv),
    }

    struct IoTcpEchoConn {
        writer: TcpWriterHandle,
    }

    impl Actor for IoTcpEchoConn {
        type Protocol = IoTcpProto;
    }

    impl IoTcpProtoHandler for IoTcpEchoConn {
        fn handle_event(&mut self, ctx: &mut Context<Self>, msg: TcpEv) {
            match msg.0 {
                TcpConnEvent::Data { data, .. } => {
                    let _ = self.writer.try_write(data);
                }
                TcpConnEvent::Closed { .. } => {
                    ctx.quit(ExitReason::Normal);
                }
                TcpConnEvent::WriteAck { .. } | TcpConnEvent::Passivated { .. } => {}
            }
        }
    }

    struct IoTcpClientSink {
        received: Arc<AtomicUsize>,
        target: usize,
        done: Arc<Notify>,
    }

    impl Actor for IoTcpClientSink {
        type Protocol = IoTcpProto;
    }

    impl IoTcpProtoHandler for IoTcpClientSink {
        fn handle_event(&mut self, ctx: &mut Context<Self>, msg: TcpEv) {
            match msg.0 {
                TcpConnEvent::Data { .. } => {
                    if self.received.fetch_add(1, Ordering::AcqRel) + 1 >= self.target {
                        self.done.notify_waiters();
                    }
                }
                TcpConnEvent::Closed { .. } => {
                    self.done.notify_waiters();
                    ctx.quit(ExitReason::Normal);
                }
                TcpConnEvent::WriteAck { .. } | TcpConnEvent::Passivated { .. } => {}
            }
        }
    }

    #[derive(Clone, Debug)]
    struct UdpEv(UdpEvent);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.s55.io_udp")]
    enum IoUdpProto {
        Event(UdpEv),
    }

    struct IoUdpEchoActor {
        handle: Arc<std::sync::Mutex<Option<UdpHandle>>>,
    }

    impl Actor for IoUdpEchoActor {
        type Protocol = IoUdpProto;
    }

    impl IoUdpProtoHandler for IoUdpEchoActor {
        fn handle_event(&mut self, ctx: &mut Context<Self>, msg: UdpEv) {
            match msg.0 {
                UdpEvent::Datagram {
                    peer_addr, data, ..
                } => {
                    if let Some(h) = self.handle.lock().unwrap().as_ref() {
                        let _ = h.try_send_to(peer_addr, data);
                    }
                }
                UdpEvent::Closed { .. } => {
                    ctx.quit(ExitReason::Normal);
                }
                UdpEvent::Sent { .. } | UdpEvent::Passivated { .. } => {}
            }
        }
    }

    struct IoUdpClientSink {
        received: Arc<AtomicUsize>,
        target: usize,
        done: Arc<Notify>,
    }

    impl Actor for IoUdpClientSink {
        type Protocol = IoUdpProto;
    }

    impl IoUdpProtoHandler for IoUdpClientSink {
        fn handle_event(&mut self, ctx: &mut Context<Self>, msg: UdpEv) {
            match msg.0 {
                UdpEvent::Datagram { .. } => {
                    if self.received.fetch_add(1, Ordering::AcqRel) + 1 >= self.target {
                        self.done.notify_waiters();
                    }
                }
                UdpEvent::Closed { .. } => {
                    self.done.notify_waiters();
                    ctx.quit(ExitReason::Normal);
                }
                UdpEvent::Sent { .. } | UdpEvent::Passivated { .. } => {}
            }
        }
    }

    #[cfg(feature = "tls")]
    pub(super) struct TlsPair {
        pub server_pem_cert: Vec<u8>,
        pub server_pem_key: Vec<u8>,
        pub client_pem_cert: Vec<u8>,
        pub client_pem_key: Vec<u8>,
        pub ca_pem: Vec<u8>,
    }

    #[cfg(feature = "tls")]
    impl TlsPair {
        pub(super) fn generate_localhost() -> Self {
            let mut ca_params =
                rcgen::CertificateParams::new(vec!["raf-s55-soak-ca".to_owned()]).unwrap();
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let ca_key = rcgen::KeyPair::generate().unwrap();
            let ca_cert = ca_params.self_signed(&ca_key).unwrap();

            let srv_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            let srv_key = rcgen::KeyPair::generate().unwrap();
            let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();

            let cli_params =
                rcgen::CertificateParams::new(vec!["raf-s55-client".to_owned()]).unwrap();
            let cli_key = rcgen::KeyPair::generate().unwrap();
            let cli_cert = cli_params.signed_by(&cli_key, &ca_cert, &ca_key).unwrap();

            Self {
                server_pem_cert: srv_cert.pem().into_bytes(),
                server_pem_key: srv_key.serialize_pem().into_bytes(),
                client_pem_cert: cli_cert.pem().into_bytes(),
                client_pem_key: cli_key.serialize_pem().into_bytes(),
                ca_pem: ca_cert.pem().into_bytes(),
            }
        }

        pub(super) fn server_config(&self, alpn: Vec<Vec<u8>>) -> raf::TlsServerConfig {
            let ca = raf::TlsCaBundle::from_pem(&self.ca_pem).unwrap();
            let id =
                raf::TlsIdentity::from_pem(&self.server_pem_cert, &self.server_pem_key).unwrap();
            raf::TlsServerConfig::new(id)
                .with_client_ca(ca)
                .with_alpn_protocols(alpn)
        }

        pub(super) fn client_config(&self, alpn: Vec<Vec<u8>>) -> raf::TlsClientConfig {
            let ca = raf::TlsCaBundle::from_pem(&self.ca_pem).unwrap();
            let id =
                raf::TlsIdentity::from_pem(&self.client_pem_cert, &self.client_pem_key).unwrap();
            raf::TlsClientConfig::new(ca)
                .with_identity(id)
                .with_alpn_protocols(alpn)
        }
    }

    pub(super) async fn run_io_chaos_wave(
        sys: &ActorSystem,
        wave: usize,
        tcp_clients: usize,
        udp_datagrams: usize,
        #[cfg(feature = "tls")] tls_pair: &TlsPair,
    ) {
        let sys_accept = sys.clone();
        let read_policy = ReadPolicy::LengthPrefixed {
            header_bytes: 4,
            max_frame_len: 8192,
            endian: LengthEndian::Big,
            include_header: true,
        };

        #[cfg(feature = "tls")]
        let use_tls = wave.is_multiple_of(2);
        #[cfg(not(feature = "tls"))]
        let _ = wave;

        #[cfg(feature = "tls")]
        let srv_tls = if use_tls {
            Some(tls_pair.server_config(vec![]))
        } else {
            None
        };

        let srv_cfg = TcpServerConfig {
            max_connections: Some(tcp_clients.max(8) * 2),
            conn: TcpConnConfig {
                read_policy,
                ..TcpConnConfig::default()
            },
            #[cfg(feature = "tls")]
            tls: srv_tls,
            ..TcpServerConfig::default()
        };

        let server = TcpServer::bind_per_connection(
            sys,
            srv_cfg,
            move |_conn_id, _peer, writer, _read_control| {
                let actor = sys_accept.spawn(IoTcpEchoConn { writer })?;
                Ok((actor, TcpEv))
            },
        )
        .await
        .expect("s55 TcpServer bind_per_connection");
        let port = server.local_addr().port();

        // Launch clean framed clients + chaotic mid-stream disconnect clients concurrently.
        let mut join_set = Vec::with_capacity(tcp_clients);
        for c_idx in 0..tcp_clients {
            let sys_c = sys.clone();
            let chaotic_drop = c_idx % 3 == 0;
            #[cfg(feature = "tls")]
            let cli_tls = if use_tls {
                Some(tls_pair.client_config(vec![]))
            } else {
                None
            };
            join_set.push(tokio::spawn(async move {
                let expected = if chaotic_drop { 1 } else { 4 };
                let received = Arc::new(AtomicUsize::new(0));
                let done = Arc::new(Notify::new());
                let sink = sys_c
                    .spawn_ready(IoTcpClientSink {
                        received: Arc::clone(&received),
                        target: expected,
                        done: Arc::clone(&done),
                    })
                    .await
                    .unwrap();
                let cli_cfg = TcpConnConfig {
                    read_policy,
                    #[cfg(feature = "tls")]
                    tls: cli_tls,
                    ..TcpConnConfig::default()
                };
                let conn = TcpClient::connect_host(
                    &sys_c,
                    "localhost",
                    port,
                    cli_cfg,
                    sink.clone(),
                    TcpEv,
                )
                .await
                .expect("s55 TcpClient connect_host localhost");

                for seq in 0..4u32 {
                    let body = format!("s55-tcp-c{c_idx}-m{seq}");
                    let mut frame = Vec::with_capacity(4 + body.len());
                    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
                    frame.extend_from_slice(body.as_bytes());
                    let _ = conn.writer().write_async(Bytes::from(frame)).await;
                    if chaotic_drop && seq == 1 {
                        // Abrupt mid-stream close to stress teardown & RAII permit reclamation.
                        conn.close();
                        break;
                    }
                }

                if !chaotic_drop {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                    while received.load(Ordering::Acquire) < expected {
                        tokio::time::timeout_at(deadline, done.notified())
                            .await
                            .expect("s55 TCP echo timeout");
                    }
                    conn.writer().shutdown_write();
                    conn.close();
                }
                sink.kill();
            }));
        }

        for j in join_set {
            j.await.expect("tcp client task ok");
        }

        // Wait for all per-connection actors and RAII permits to converge to 0.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while server.active_connections() != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "s55 TcpServer active_connections leaked ({})",
                server.active_connections()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        server.close();

        // UDP connectionless server + connected localhost client datagram burst.
        let echo_handle_slot = Arc::new(std::sync::Mutex::new(None));
        let udp_srv_actor = sys
            .spawn_ready(IoUdpEchoActor {
                handle: Arc::clone(&echo_handle_slot),
            })
            .await
            .unwrap();
        let udp_srv = UdpEndpoint::bind(
            sys,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            UdpConfig::default(),
            udp_srv_actor.clone(),
            UdpEv,
        )
        .await
        .expect("s55 UdpEndpoint::bind");
        *echo_handle_slot.lock().unwrap() = Some(udp_srv.clone());

        let udp_received = Arc::new(AtomicUsize::new(0));
        let udp_done = Arc::new(Notify::new());
        let udp_cli_actor = sys
            .spawn_ready(IoUdpClientSink {
                received: Arc::clone(&udp_received),
                target: udp_datagrams,
                done: Arc::clone(&udp_done),
            })
            .await
            .unwrap();
        let udp_cli = UdpEndpoint::connect_host(
            sys,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            "localhost",
            udp_srv.local_addr().port(),
            UdpConfig::default(),
            udp_cli_actor.clone(),
            UdpEv,
        )
        .await
        .expect("s55 UdpEndpoint::connect_host localhost");

        for seq in 0..udp_datagrams {
            let payload = Bytes::from(format!("s55-udp-{seq}"));
            udp_cli
                .send_async(payload)
                .await
                .expect("s55 UDP send_async");
        }

        let udp_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while udp_received.load(Ordering::Acquire) < udp_datagrams {
            tokio::time::timeout_at(udp_deadline, udp_done.notified())
                .await
                .expect("s55 UDP echo timeout");
        }

        udp_cli.close();
        udp_srv.close();
        *echo_handle_slot.lock().unwrap() = None;
        udp_cli_actor.kill();
        udp_srv_actor.kill();
    }
}

// ── 4. Linux `/proc/self` + `SystemSnapshot` Telemetry Sampler ───────────────

#[derive(Clone, Debug)]
struct TelemetrySnapshot {
    rss_kib: u64,
    open_fds: usize,
    os_threads: usize,
    sys: SystemSnapshot,
    spawn_entries: usize,
}

fn read_proc_status_metrics() -> (u64, usize) {
    let Ok(text) = fs::read_to_string("/proc/self/status") else {
        return (0, 0);
    };
    let mut rss_kib = 0u64;
    let mut threads = 0usize;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(num) = rest.split_whitespace().next() {
                rss_kib = num.parse().unwrap_or(0);
            }
        } else if let Some(rest) = line.strip_prefix("Threads:")
            && let Some(num) = rest.split_whitespace().next()
        {
            threads = num.parse().unwrap_or(0);
        }
    }
    (rss_kib, threads)
}

fn read_open_fd_count() -> usize {
    fs::read_dir("/proc/self/fd")
        .map(|rd| rd.count())
        .unwrap_or(0)
}

fn sample_telemetry(sys: &ActorSystem) -> TelemetrySnapshot {
    let (rss_kib, os_threads) = read_proc_status_metrics();
    TelemetrySnapshot {
        rss_kib,
        open_fds: read_open_fd_count(),
        os_threads,
        sys: sys.snapshot(),
        spawn_entries: sys.spawn_serv_entry_count(),
    }
}

// ── 5. Independent Peer OS Process Harness ───────────────────────────────────

struct PeerProc {
    child: Child,
    addr: SocketAddr,
    node_id: NodeId,
}

impl Drop for PeerProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn run_peer_if_requested() -> bool {
    if std::env::var("RAF_S31_ROLE").ok().as_deref() != Some("soak_peer") {
        return false;
    }
    let node_id: u64 = std::env::var("RAF_S31_NODE_ID").unwrap().parse().unwrap();
    let nonce: u64 = std::env::var("RAF_S31_NONCE").unwrap().parse().unwrap();

    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5310),
        node_id_generator: Some(DeterministicIdentityGenerator::new(node_id, nonce).into_arc()),
        worker_threads: Some(2),
        remote_spawn_max_tombstones: 64,
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("peer ActorSystem");

    sys.block_on(async {
        let ep = sys
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .expect("peer open");
        let default_worker = sys
            .spawn_ready(SoakWorker {
                seed: 10,
                handled: 0,
            })
            .await
            .unwrap();
        sys.publish(default_worker, ep).await.unwrap();

        sys.register_factory(
            "soak_worker",
            |seed: u64| Ok(SoakWorker { seed, handled: 0 }),
            FactoryOptions::event(),
        )
        .expect("register soak_worker factory");

        println!("READY {} {}", ep.addr, sys.node_id().as_u64());

        // Stay alive until parent kills/restarts us for chaos testing.
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });

    true
}

fn spawn_peer(test_name: &str, node_id: u64, nonce: u64) -> PeerProc {
    let exe = std::env::current_exe().expect("current test binary");
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg(test_name)
        .arg("--include-ignored")
        .arg("--nocapture")
        .env("RAF_S31_ROLE", "soak_peer")
        .env("RAF_S31_NODE_ID", node_id.to_string())
        .env("RAF_S31_NONCE", nonce.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());

    let mut proc = PeerProc {
        child: cmd.spawn().expect("spawn soak peer"),
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        node_id: NodeId::new(0),
    };
    let stdout = proc.child.stdout.take().expect("stdout piped");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read READY");
        assert!(n > 0, "soak_peer exited before READY");
        if let Some(rest) = line.trim().strip_prefix("READY ") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            assert_eq!(parts.len(), 2);
            proc.addr = parts[0].parse().unwrap();
            proc.node_id = NodeId::new(parts[1].parse().unwrap());
            return proc;
        }
    }
}

// ── 6. In-Process TLS DNS SNI Remote Peer (`feature = "tls"`) ────────────────

#[cfg(feature = "tls")]
struct LocalTlsPeer {
    sys: ActorSystem,
    port: u16,
}

#[cfg(feature = "tls")]
struct RemoteTlsCerts {
    srv_cert: Vec<u8>,
    srv_key: Vec<u8>,
    cli_cert: Vec<u8>,
    cli_key: Vec<u8>,
    ca_pem: Vec<u8>,
}

#[cfg(feature = "tls")]
fn generate_remote_tls_pair() -> RemoteTlsCerts {
    let mut ca_params =
        rcgen::CertificateParams::new(vec!["raf-s55-remote-ca".to_owned()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let srv_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let srv_key = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();

    let cli_params = rcgen::CertificateParams::new(vec!["raf-s55-remote-cli".to_owned()]).unwrap();
    let cli_key = rcgen::KeyPair::generate().unwrap();
    let cli_cert = cli_params.signed_by(&cli_key, &ca_cert, &ca_key).unwrap();

    RemoteTlsCerts {
        srv_cert: srv_cert.pem().into_bytes(),
        srv_key: srv_key.serialize_pem().into_bytes(),
        cli_cert: cli_cert.pem().into_bytes(),
        cli_key: cli_key.serialize_pem().into_bytes(),
        ca_pem: ca_cert.pem().into_bytes(),
    }
}

#[cfg(feature = "tls")]
async fn spawn_local_tls_peer(
    node_id: u64,
    srv_cert: &[u8],
    srv_key: &[u8],
    ca_pem: &[u8],
) -> LocalTlsPeer {
    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5310),
        node_id_generator: Some(DeterministicIdentityGenerator::new(node_id, node_id).into_arc()),
        worker_threads: Some(2),
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("tls peer ActorSystem");
    let ca = raf::TlsCaBundle::from_pem(ca_pem).unwrap();
    let id = raf::TlsIdentity::from_pem(srv_cert, srv_key).unwrap();
    let tls_cfg = raf::TlsServerConfig::new(id).with_client_ca(ca);

    let ep = sys
        .open(ListenConfig::tls(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            tls_cfg,
        ))
        .await
        .expect("tls peer open");
    let worker = sys
        .spawn_ready(SoakWorker {
            seed: 77,
            handled: 0,
        })
        .await
        .unwrap();
    sys.publish(worker, ep).await.unwrap();
    LocalTlsPeer {
        sys,
        port: ep.addr.port(),
    }
}

// ── 7. Core Chaos & Soak Execution Engine ────────────────────────────────────

struct SoakProfile {
    test_name: &'static str,
    min_waves: usize,
    duration: Duration,
    ephemeral_actors_per_wave: usize,
    pub_unpub_per_wave: usize,
    fanout_subscribers: usize,
    stash_actors_per_wave: usize,
    companions_per_wave: usize,
    remote_requests_per_wave: usize,
    remote_spawns_per_wave: usize,
    restart_peer_every_waves: usize,
    #[cfg(feature = "io")]
    io_tcp_clients_per_wave: usize,
    #[cfg(feature = "io")]
    io_udp_datagrams_per_wave: usize,
}

fn run_soak_profile(profile: SoakProfile) {
    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5310),
        node_id_generator: Some(DeterministicIdentityGenerator::new(3100, 3100).into_arc()),
        worker_threads: Some(4),
        remote_spawn_max_tombstones: 64,
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("coordinator ActorSystem");

    let mut peer_gen = 1u64;
    let mut peer = spawn_peer(profile.test_name, 4000 + peer_gen, 4000 + peer_gen);

    #[cfg(feature = "tls")]
    let remote_tls = generate_remote_tls_pair();
    #[cfg(all(feature = "io", feature = "tls"))]
    let io_tls_pair = io_chaos::TlsPair::generate_localhost();

    sys.block_on(async {
        let ep = sys
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ac = sys.async_client();

        #[cfg(feature = "tls")]
        let mut tls_peer_gen = 1u64;
        #[cfg(feature = "tls")]
        let mut tls_peer = spawn_local_tls_peer(
            8000 + tls_peer_gen,
            &remote_tls.srv_cert,
            &remote_tls.srv_key,
            &remote_tls.ca_pem,
        )
        .await;

        let started = Instant::now();
        let mut wave = 0usize;
        let mut warmup_baseline: Option<TelemetrySnapshot> = None;
        let mut peak_rss_kib = 0u64;

        while wave < profile.min_waves || started.elapsed() < profile.duration {
            wave += 1;

            // 1. Ephemeral actors + Unreachable GC storm
            {
                let mut refs = Vec::with_capacity(profile.ephemeral_actors_per_wave);
                for i in 0..profile.ephemeral_actors_per_wave {
                    let a = sys
                        .spawn(SoakWorker {
                            seed: i as u64,
                            handled: 0,
                        })
                        .unwrap();
                    let _ = raf::anon_mail(SoakProto::Tick(BroadcastTick {
                        wave: wave as u64,
                        data: vec![1, 2, 3, 4],
                    }))
                    .send(&a);
                    refs.push(a);
                }
                // Drop all strong refs -> every ephemeral actor MUST exit via Unreachable!
                drop(refs);
            }

            // 2. High-frequency publish_named / unpublish_named churn
            for i in 0..profile.pub_unpub_per_wave {
                let actor = sys
                    .spawn_ready(SoakWorker {
                        seed: i as u64,
                        handled: 0,
                    })
                    .await
                    .unwrap();
                let alias = format!("soak-svc-{wave}-{i}");
                sys.publish_named(alias.clone(), actor.clone(), ep)
                    .await
                    .unwrap();
                sys.unpublish_named(&alias).unwrap();
                drop(actor);
            }

            // 3. Multicaster fan-out with dying subscribers & lazy compaction
            {
                let mut mc = Multicaster::<SoakProto>::new();
                let mut live = Vec::with_capacity(profile.fanout_subscribers);
                for i in 0..profile.fanout_subscribers {
                    let s = sys
                        .spawn_ready(SoakWorker {
                            seed: i as u64,
                            handled: 0,
                        })
                        .await
                        .unwrap();
                    mc.subscribe(s.clone());
                    live.push(s);
                }
                // Kill half of subscribers mid-fanout to verify zero-polling compaction
                for s in live.iter().take(live.len() / 2) {
                    s.kill();
                }
                let shared = Arc::new(SoakProto::Tick(BroadcastTick {
                    wave: wave as u64,
                    data: vec![0xAA; 256],
                }));
                for _ in 0..8 {
                    let _ = mc.push(Arc::clone(&shared));
                }
                for s in live {
                    s.kill();
                }
            }

            // 4. v0.2 Stash<P> + IdleTimeout stateful FSM wave
            {
                let mut unlocked_mons = Vec::new();
                let mut unlocked_futs = Vec::new();
                let mut killed_futs = Vec::new();

                for i in 0..profile.stash_actors_per_wave {
                    let fsm = sys
                        .spawn_ready(StashIdleActor::new(Duration::from_millis(30)))
                        .await
                        .unwrap();
                    let _ = raf::anon_mail(AddWork(10)).send(&fsm);
                    let _ = raf::anon_mail(AddWork(i as u64)).send(&fsm);
                    let fut = ac
                        .mail(QueryTotal(5))
                        .request(&fsm, Duration::from_secs(5));

                    if i % 2 == 0 {
                        // Unlock -> unstashes AddWork + deferred QueryTotal, then self-exits via IdleTimeout!
                        let mon = ac.monitor(&fsm);
                        let _ = raf::anon_mail(UnlockFsm).send(&fsm);
                        unlocked_futs.push((i as u64, fut));
                        unlocked_mons.push((fsm, mon));
                    } else {
                        // Kill while stashed -> deferred promise MUST bounce with ReceiverDown!
                        fsm.kill();
                        killed_futs.push(fut);
                    }
                }

                for (i, fut) in unlocked_futs {
                    let got = fut.await.expect("unstashed deferred query ok");
                    assert_eq!(got, 10 + i + 5);
                }
                for fut in killed_futs {
                    let err = fut.await.expect_err("killed stashed query must fail");
                    assert!(matches!(
                        err,
                        RequestError::ReceiverDown | RequestError::BrokenPromise
                    ));
                }
                // Wait for IdleTimeout (Strong ref!) to terminate unlocked_actors cleanly without kill()
                for (fsm, mon) in unlocked_mons {
                    let down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(mon))
                        .await
                        .expect("IdleTimeout actor failed to self-terminate")
                        .expect("IdleTimeout wait_down ok");
                    assert_eq!(down.reason, ExitReason::Normal);
                    drop(fsm);
                }
            }

            // 5. v0.2 ActorCompanion<P> pull-based gateway & drop-bounce cleanup wave
            {
                for i in 0..profile.companions_per_wave {
                    let (comp_ref, mut companion) = sys
                        .spawn_companion::<SoakProto>(Some(32))
                        .expect("spawn_companion");
                    let _ = raf::anon_mail(BroadcastTick {
                        wave: wave as u64,
                        data: vec![i as u8; 16],
                    })
                    .send(&comp_ref);
                    let answered_fut = ac
                        .mail(EchoReq {
                            seq: i as u64,
                            payload: vec![1, 2, 3],
                        })
                        .request(&comp_ref, Duration::from_secs(5));
                    let bounced_fut = ac
                        .mail(EchoReq {
                            seq: 999,
                            payload: vec![],
                        })
                        .request(&comp_ref, Duration::from_secs(5));

                    // Drain the tick + first request, then drop companion to verify bounce of second request.
                    let mut answered = false;
                    while !answered {
                        match tokio::time::timeout(Duration::from_secs(2), companion.next())
                            .await
                            .expect("companion.next timeout")
                        {
                            Some(CompanionEvent::Message {
                                msg: SoakProtoBlockingMessage::Tick(_),
                                ..
                            }) => {}
                            Some(CompanionEvent::Message {
                                msg: SoakProtoBlockingMessage::Echo(req, promise),
                                ..
                            }) => {
                                promise.deliver(req.seq + req.payload.len() as u64);
                                answered = true;
                            }
                            other => panic!("unexpected companion event: {other:?}"),
                        }
                    }
                    assert_eq!(answered_fut.await.unwrap(), (i as u64) + 3);
                    drop(companion);
                    drop(comp_ref);
                    let err = bounced_fut
                        .await
                        .expect_err("dropped companion must bounce undrained request");
                    assert_eq!(err, RequestError::ReceiverDown);
                }
            }

            // 6. Cross-process DNS `localhost` + `raf_binary` RPC, `fan_out_request` & `remote_spawn`
            {
                let remote_default = sys
                    .remote_actor::<SoakProto>(ConnectConfig::tcp_host(
                        "localhost",
                        peer.addr.port(),
                    ))
                    .await
                    .expect("connect/lookup remote default via DNS localhost");

                // 6a. Concurrent point-to-point asks
                let mut futs = Vec::with_capacity(profile.remote_requests_per_wave);
                for i in 0..profile.remote_requests_per_wave {
                    futs.push(
                        ac.mail(EchoReq {
                            seq: i as u64,
                            payload: vec![7u8; 64],
                        })
                        .request(&remote_default, Duration::from_secs(5)),
                    );
                }
                for (i, fut) in futs.into_iter().enumerate() {
                    let got = fut.await.expect("remote echo ok");
                    assert_eq!(got, (i as u64) + 10 + 64);
                }

                // 6b. v0.2 `fan_out_request`: `select_all` + `select_any` across local + remote targets
                let mut fan_targets: Vec<ActorRef<SoakProto>> = Vec::with_capacity(5);
                for seed in 1..=4u64 {
                    fan_targets.push(
                        sys.spawn_ready(SoakWorker { seed, handled: 0 })
                            .await
                            .unwrap(),
                    );
                }
                fan_targets.push(remote_default.clone());

                let all_replies = ac
                    .mail(EchoReq {
                        seq: 100,
                        payload: vec![9u8; 8],
                    })
                    .fan_out_request(&fan_targets, Duration::from_secs(5))
                    .select_all()
                    .await
                    .expect("fan_out_request select_all ok");
                assert_eq!(all_replies, vec![109, 110, 111, 112, 118]);

                let any_reply = ac
                    .mail(EchoReq {
                        seq: 200,
                        payload: vec![3u8; 4],
                    })
                    .fan_out_request(&fan_targets, Duration::from_secs(5))
                    .select_any()
                    .await
                    .expect("fan_out_request select_any ok");
                assert!((205..=214).contains(&any_reply));

                // Kill local fan-out workers; keep remote_default alive only until block end.
                for local_w in fan_targets.into_iter().take(4) {
                    local_w.kill();
                }

                // 6c. Cross-process `remote_spawn`
                for i in 0..profile.remote_spawns_per_wave {
                    let spawned = sys
                        .remote_spawn::<u64, SoakProto>(
                            peer.node_id,
                            "soak_worker",
                            (wave as u64) * 100 + (i as u64),
                            Duration::from_secs(5),
                        )
                        .await
                        .expect("remote_spawn ok");
                    let ans = ac
                        .mail(EchoReq {
                            seq: 5,
                            payload: vec![1, 2],
                        })
                        .request(&spawned, Duration::from_secs(5))
                        .await
                        .expect("remotely spawned worker echo ok");
                    assert_eq!(ans, 5 + (wave as u64) * 100 + (i as u64) + 2);
                    spawned.kill();
                }
            }

            // 7. v0.2 TLS DNS SNI (`localhost`) Remote RPC & Peer Restart Churn (`feature = "tls"`)
            #[cfg(feature = "tls")]
            {
                let ca = raf::TlsCaBundle::from_pem(&remote_tls.ca_pem).unwrap();
                let id =
                    raf::TlsIdentity::from_pem(&remote_tls.cli_cert, &remote_tls.cli_key).unwrap();
                let cli_tls = raf::TlsClientConfig::new(ca).with_identity(id);

                let tls_remote = sys
                    .remote_actor::<SoakProto>(ConnectConfig::tls_host(
                        "localhost",
                        tls_peer.port,
                        cli_tls,
                    ))
                    .await
                    .expect("TLS DNS SNI localhost remote_actor");
                let ans = ac
                    .mail(EchoReq {
                        seq: wave as u64,
                        payload: vec![0x55; 32],
                    })
                    .request(&tls_remote, Duration::from_secs(5))
                    .await
                    .expect("TLS DNS SNI echo ok");
                assert_eq!(ans, (wave as u64) + 77 + 32);
                drop(tls_remote);

                if profile.restart_peer_every_waves > 0
                    && wave.is_multiple_of(profile.restart_peer_every_waves)
                {
                    let old_node = tls_peer.sys.node_id();
                    let nm = ac.monitor_node(old_node);
                    tls_peer.sys.shutdown().await.expect("tls peer shutdown");
                    let nd = tokio::time::timeout(Duration::from_secs(5), ac.wait_node_down(nm))
                        .await
                        .expect("TLS peer shutdown must deliver NodeDown")
                        .expect("NodeDown ok");
                    assert_eq!(nd.node_id, old_node);

                    tls_peer_gen += 1;
                    tls_peer = spawn_local_tls_peer(
                        8000 + tls_peer_gen,
                        &remote_tls.srv_cert,
                        &remote_tls.srv_key,
                        &remote_tls.ca_pem,
                    )
                    .await;
                }
            }

            // 8. v0.2 `raf::io` TCP Server/Client + UDP Chaos Wave (`feature = "io"`)
            #[cfg(feature = "io")]
            {
                io_chaos::run_io_chaos_wave(
                    &sys,
                    wave,
                    profile.io_tcp_clients_per_wave,
                    profile.io_udp_datagrams_per_wave,
                    #[cfg(feature = "tls")]
                    &io_tls_pair,
                )
                .await;
            }

            // 9. Periodic chaos SIGKILL + restart of independent peer OS process!
            if profile.restart_peer_every_waves > 0
                && wave.is_multiple_of(profile.restart_peer_every_waves)
            {
                let nm = ac.monitor_node(peer.node_id);
                let _ = peer.child.kill();
                let _ = peer.child.wait();
                let nd = tokio::time::timeout(Duration::from_secs(5), ac.wait_node_down(nm))
                    .await
                    .expect("chaos SIGKILL must deliver NodeDown")
                    .expect("NodeDown ok");
                assert_eq!(nd.node_id, peer.node_id);

                peer_gen += 1;
                peer = spawn_peer(profile.test_name, 4000 + peer_gen, 4000 + peer_gen);
            }

            // Wait briefly for ephemeral Unreachable / IO teardown actors from this wave to settle.
            for _ in 0..160 {
                let s = sys.snapshot();
                if s.active_user_actors == 0
                    && s.active_hidden_actors == 0
                    && s.active_blocking_actors == 0
                    && s.active_detached_tasks == 0
                    && s.active_remote_proxies == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }

            let snap = sample_telemetry(&sys);
            peak_rss_kib = peak_rss_kib.max(snap.rss_kib);

            // Strict 100% `SystemSnapshot` active table convergence assertions!
            assert_eq!(
                snap.sys.active_user_actors, 0,
                "wave {wave}: leaked active_user_actors ({})",
                snap.sys.active_user_actors
            );
            assert_eq!(
                snap.sys.active_hidden_actors, 0,
                "wave {wave}: leaked active_hidden_actors ({})",
                snap.sys.active_hidden_actors
            );
            assert_eq!(
                snap.sys.active_blocking_actors, 0,
                "wave {wave}: leaked active_blocking_actors ({})",
                snap.sys.active_blocking_actors
            );
            assert_eq!(
                snap.sys.active_detached_tasks, 0,
                "wave {wave}: leaked active_detached_tasks ({})",
                snap.sys.active_detached_tasks
            );
            assert_eq!(
                snap.sys.in_flight_user_requests, 0,
                "wave {wave}: leaked in_flight_user_requests ({})",
                snap.sys.in_flight_user_requests
            );
            assert_eq!(
                snap.sys.in_flight_internal_requests, 0,
                "wave {wave}: leaked in_flight_internal_requests ({})",
                snap.sys.in_flight_internal_requests
            );
            assert_eq!(
                snap.sys.registered_names, 0,
                "wave {wave}: leaked registered_names ({})",
                snap.sys.registered_names
            );
            assert_eq!(
                snap.sys.exported_actors, 0,
                "wave {wave}: leaked exported_actors ({})",
                snap.sys.exported_actors
            );
            assert_eq!(
                snap.sys.active_remote_proxies, 0,
                "wave {wave}: leaked active_remote_proxies ({})",
                snap.sys.active_remote_proxies
            );
            assert!(
                snap.spawn_entries <= 64,
                "wave {wave}: SpawnServ tombstones exceeded cap ({})",
                snap.spawn_entries
            );

            // Capture post-warmup baseline after wave 2 so one-time allocator/Tokio
            // caches are warm before checking long-term stability!
            if wave == 2 {
                warmup_baseline = Some(snap.clone());
            } else if let Some(ref base) = warmup_baseline {
                assert_eq!(
                    snap.sys.endpoint_directory_entries, base.sys.endpoint_directory_entries,
                    "wave {wave}: EndpointDirectory leaked entries (base={}, cur={})",
                    base.sys.endpoint_directory_entries, snap.sys.endpoint_directory_entries
                );
                assert!(
                    snap.open_fds <= base.open_fds + 16,
                    "wave {wave}: FD leak detected (base={}, cur={})",
                    base.open_fds, snap.open_fds
                );
                // Tokio's `lookup_host` uses `spawn_blocking` threads cached for ~10s,
                // bounded by peak concurrent DNS dials (`io_tcp_clients_per_wave`).
                #[cfg(feature = "io")]
                let max_thread_headroom = 4 + profile.io_tcp_clients_per_wave;
                #[cfg(not(feature = "io"))]
                let max_thread_headroom = 4;
                assert!(
                    snap.os_threads <= base.os_threads + max_thread_headroom,
                    "wave {wave}: OS thread leak detected (base={}, cur={}, headroom={})",
                    base.os_threads, snap.os_threads, max_thread_headroom
                );
                // Allow normal allocator fragmentation headroom, reject unbounded climb (> 2.5x).
                if base.rss_kib > 0 {
                    assert!(
                        snap.rss_kib <= base.rss_kib * 5 / 2 + 32_768,
                        "wave {wave}: RSS runaway detected (base={}KiB, cur={}KiB)",
                        base.rss_kib, snap.rss_kib
                    );
                }
            }

            if wave == 1 || wave.is_multiple_of(4) {
                println!(
                    "[soak wave={wave} elapsed={:.1}s] rss={}KiB fds={} threads={} actors={} pending={} ep_dir={} proxies={} peers={}",
                    started.elapsed().as_secs_f64(),
                    snap.rss_kib,
                    snap.open_fds,
                    snap.os_threads,
                    snap.sys.active_user_actors,
                    snap.sys.in_flight_user_requests,
                    snap.sys.endpoint_directory_entries,
                    snap.sys.active_remote_proxies,
                    snap.sys.connected_peers.len(),
                );
            }
        }

        #[cfg(feature = "tls")]
        tls_peer.sys.shutdown().await.expect("final tls peer shutdown");

        drop(ac);
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while sys.snapshot().endpoint_directory_entries != 0 {
            assert!(
                tokio::time::Instant::now() < drain_deadline,
                "final EndpointDirectory failed to drain to 0 after dropping AsyncClient ({})",
                sys.snapshot().endpoint_directory_entries
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        println!(
            "Soak complete: waves={wave}, elapsed={:.2}s, peak_rss={}KiB",
            started.elapsed().as_secs_f64(),
            peak_rss_kib
        );
    });

    drop(peer);
    sys.shutdown_blocking().expect("soak graceful shutdown");
}

#[test]
fn soak_chaos_ci_smoke() {
    if run_peer_if_requested() {
        return;
    }

    run_soak_profile(SoakProfile {
        test_name: "soak_chaos_ci_smoke",
        min_waves: 8,
        duration: Duration::from_secs(2),
        ephemeral_actors_per_wave: 200,
        pub_unpub_per_wave: 16,
        fanout_subscribers: 16,
        stash_actors_per_wave: 12,
        companions_per_wave: 8,
        remote_requests_per_wave: 64,
        remote_spawns_per_wave: 8,
        restart_peer_every_waves: 3,
        #[cfg(feature = "io")]
        io_tcp_clients_per_wave: 8,
        #[cfg(feature = "io")]
        io_udp_datagrams_per_wave: 16,
    });
}

#[test]
#[ignore = "Long-running 24h-72h release-gate soak test (set RAF_SOAK_DURATION_SECS to customize)"]
fn soak_chaos_long_running_24h_to_72h() {
    if run_peer_if_requested() {
        return;
    }

    let secs: u64 = std::env::var("RAF_SOAK_DURATION_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(24 * 3600);

    run_soak_profile(SoakProfile {
        test_name: "soak_chaos_long_running_24h_to_72h",
        min_waves: 10,
        duration: Duration::from_secs(secs),
        ephemeral_actors_per_wave: 500,
        pub_unpub_per_wave: 32,
        fanout_subscribers: 32,
        stash_actors_per_wave: 24,
        companions_per_wave: 16,
        remote_requests_per_wave: 128,
        remote_spawns_per_wave: 16,
        restart_peer_every_waves: 5,
        #[cfg(feature = "io")]
        io_tcp_clients_per_wave: 16,
        #[cfg(feature = "io")]
        io_udp_datagrams_per_wave: 32,
    });
}
