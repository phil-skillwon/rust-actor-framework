#![cfg(all(feature = "remote", feature = "macros"))]

//! Real three-independent-OS-process integration tests for:
//! - S25: Cross-node `ActorRef<P>` propagation, non-blocking third-node
//!   `Connecting` lazy direct connect, bounded pre-connect write queue, and
//!   same-port restart `NodeId` verification guard (TCP & mTLS).
//! - S26: `FactoryRegistry` & `SpawnServ(ActorId=2)` A+ Remote Spawn tests
//!   (extended in S26).

use std::io::{BufRead, BufReader};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use raf::{
    Actor, ActorError, ActorRef, ActorSystem, ActorSystemConfig, BlockingActor, BlockingCtx,
    BlockingEvent, ConnectConfig, Context, DeterministicIdentityGenerator, ErrorCode, ExitReason,
    FactoryOptions, ListenConfig, NodeId, Protocol, RequestError, SendError, SpawnArgs,
    stable_protocol_id,
};
use serde::{Deserialize, Serialize};

// ── Shared Remote Protocols (Node A <-> Node B <-> Node C) ───────────────────

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEvent(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoubleReq(pub i64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetLogReq;

#[derive(Protocol, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[protocol(
    name = "raf.test.s25.worker",
    version = 1,
    codec = "wincode_serde",
    remote
)]
pub enum WorkerProto {
    Log(LogEvent),
    #[request(reply = i64)]
    Double(DoubleReq),
    #[request(reply = Vec<u32>)]
    GetLog(GetLogReq),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetWorkerReq;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EchoRefReq {
    pub tag: u32,
    pub target: ActorRef<WorkerProto>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EchoRefReply {
    pub tag: u32,
    pub target: ActorRef<WorkerProto>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerPingReq(pub u32);

#[derive(Protocol, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[protocol(
    name = "raf.test.s25.broker",
    version = 1,
    codec = "wincode_serde",
    remote
)]
pub enum BrokerProto {
    #[request(reply = ActorRef<WorkerProto>)]
    GetWorker(GetWorkerReq),
    #[request(reply = EchoRefReply)]
    EchoRef(EchoRefReq),
    #[request(reply = u32)]
    Ping(BrokerPingReq),
}

// ── S26 Remote Spawn Protocols & Custom SpawnArgs ────────────────────────────

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnWorkerArgs {
    pub init_log: u32,
    pub init_delay_ms: u64,
    pub fail_on_start: bool,
    pub panic_on_start: bool,
}

impl SpawnArgs for SpawnWorkerArgs {
    const ARGS_PROTOCOL_ID: raf::ProtocolId = stable_protocol_id("raf.test.s26.spawn_worker_args");
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetActiveCountReq;

#[derive(Protocol, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[protocol(
    name = "raf.test.s26.server_stats",
    version = 1,
    codec = "wincode_serde",
    remote
)]
pub enum ServerStatsProto {
    #[request(reply = u64)]
    ActiveActorCount(GetActiveCountReq),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetSpawnedPairReq;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnedPairReply {
    pub event_worker: ActorRef<WorkerProto>,
    pub blocking_worker: ActorRef<WorkerProto>,
}

#[derive(Protocol, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[protocol(
    name = "raf.test.s26.spawn_broker",
    version = 1,
    codec = "wincode_serde",
    remote
)]
pub enum SpawnBrokerProto {
    #[request(reply = SpawnedPairReply)]
    GetPair(GetSpawnedPairReq),
}

struct SpawnableEventWorker {
    args: SpawnWorkerArgs,
    log: Vec<u32>,
}

impl Actor for SpawnableEventWorker {
    type Protocol = WorkerProto;

    async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
        if self.args.init_delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.args.init_delay_ms)).await;
        }
        if self.args.panic_on_start {
            panic!("injected S26 on_start panic");
        }
        if self.args.fail_on_start {
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                "injected S26 on_start error",
            ));
        }
        self.log.push(self.args.init_log);
        Ok(())
    }
}

impl WorkerProtoHandler for SpawnableEventWorker {
    fn handle_log(&mut self, _ctx: &mut Context<Self>, msg: LogEvent) {
        self.log.push(msg.0);
    }

    fn handle_double(&mut self, _ctx: &mut Context<Self>, req: DoubleReq) -> i64 {
        req.0 * 2
    }

    fn handle_get_log(&mut self, _ctx: &mut Context<Self>, _req: GetLogReq) -> Vec<u32> {
        self.log.clone()
    }
}

struct SpawnableBlockingWorker {
    init_val: u32,
    log: Vec<u32>,
}

impl BlockingActor for SpawnableBlockingWorker {
    type Protocol = WorkerProto;

    fn on_start(&mut self, _ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
        self.log.push(self.init_val);
        Ok(())
    }

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Message(WorkerProtoBlockingMessage::Log(ev)) => {
                    self.log.push(ev.0);
                }
                BlockingEvent::Message(WorkerProtoBlockingMessage::Double(req, promise)) => {
                    promise.deliver(req.0 * 2);
                }
                BlockingEvent::Message(WorkerProtoBlockingMessage::GetLog(_, promise)) => {
                    promise.deliver(self.log.clone());
                }
                BlockingEvent::Stop(_) => break,
                _ => {}
            }
        }
    }
}

struct ServerStatsActor;

impl Actor for ServerStatsActor {
    type Protocol = ServerStatsProto;
}

impl ServerStatsProtoHandler for ServerStatsActor {
    fn handle_active_actor_count(
        &mut self,
        ctx: &mut Context<Self>,
        _req: GetActiveCountReq,
    ) -> u64 {
        ctx.system().active_actor_count() as u64
    }
}

struct SpawnBrokerActor {
    event_worker: ActorRef<WorkerProto>,
    blocking_worker: ActorRef<WorkerProto>,
}

impl Actor for SpawnBrokerActor {
    type Protocol = SpawnBrokerProto;
}

impl SpawnBrokerProtoHandler for SpawnBrokerActor {
    fn handle_get_pair(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: GetSpawnedPairReq,
    ) -> SpawnedPairReply {
        SpawnedPairReply {
            event_worker: self.event_worker.clone(),
            blocking_worker: self.blocking_worker.clone(),
        }
    }
}

// ── Node C (Worker) & Node B (Broker) Actor Implementations ──────────────────

struct WorkerActor {
    log: Vec<u32>,
}

impl Actor for WorkerActor {
    type Protocol = WorkerProto;
}

impl WorkerProtoHandler for WorkerActor {
    fn handle_log(&mut self, _ctx: &mut Context<Self>, msg: LogEvent) {
        self.log.push(msg.0);
    }

    fn handle_double(&mut self, _ctx: &mut Context<Self>, req: DoubleReq) -> i64 {
        req.0 * 2
    }

    fn handle_get_log(&mut self, _ctx: &mut Context<Self>, _req: GetLogReq) -> Vec<u32> {
        self.log.clone()
    }
}

struct BrokerActor {
    worker_on_c: ActorRef<WorkerProto>,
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
        self.worker_on_c.clone()
    }

    fn handle_echo_ref(&mut self, _ctx: &mut Context<Self>, req: EchoRefReq) -> EchoRefReply {
        EchoRefReply {
            tag: req.tag,
            target: req.target,
        }
    }

    fn handle_ping(&mut self, _ctx: &mut Context<Self>, req: BrokerPingReq) -> u32 {
        req.0 + 1
    }
}

// ── Child Process Dispatch (Node B Broker / Node C Worker) ───────────────────

fn run_child_if_requested() -> bool {
    let Ok(role) = std::env::var("RAF_S25_ROLE") else {
        return false;
    };
    let mode = std::env::var("RAF_S25_MODE").unwrap_or_else(|_| "tcp".to_owned());
    let node_id: u64 = std::env::var("RAF_S25_NODE_ID").unwrap().parse().unwrap();
    let nonce: u64 = std::env::var("RAF_S25_NONCE").unwrap().parse().unwrap();
    let bind_port: u16 = std::env::var("RAF_S25_BIND_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(node_id, nonce).into_arc()),
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("child ActorSystem");

    let make_listen = |addr: SocketAddr| -> ListenConfig {
        match mode.as_str() {
            "tcp" => ListenConfig::tcp(addr),
            #[cfg(feature = "tls")]
            "mtls" => {
                let cert = std::env::var("RAF_S25_CERT").unwrap();
                let key = std::env::var("RAF_S25_KEY").unwrap();
                let ca = std::env::var("RAF_S25_CA").unwrap();
                let tls = raf::TlsServerConfig::new(
                    raf::TlsIdentity::from_pem_file(&cert, &key).unwrap(),
                )
                .with_client_ca(raf::TlsCaBundle::from_pem_file(&ca).unwrap());
                ListenConfig::tls(addr, tls)
            }
            other => panic!("unknown RAF_S25_MODE={other}"),
        }
    };

    let make_connect = |addr: SocketAddr| -> ConnectConfig {
        match mode.as_str() {
            "tcp" => ConnectConfig::tcp(addr),
            #[cfg(feature = "tls")]
            "mtls" => {
                let cert = std::env::var("RAF_S25_CERT").unwrap();
                let key = std::env::var("RAF_S25_KEY").unwrap();
                let ca = std::env::var("RAF_S25_CA").unwrap();
                let tls = raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem_file(&ca).unwrap())
                    .with_identity(raf::TlsIdentity::from_pem_file(&cert, &key).unwrap());
                ConnectConfig::tls(addr, tls)
            }
            other => panic!("unknown RAF_S25_MODE={other}"),
        }
    };

    sys.block_on(async {
        let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), bind_port);
        let ep = sys.open(make_listen(bind_addr)).await.expect("child open");

        match role.as_str() {
            "worker_c" => {
                let worker = sys
                    .spawn_ready(WorkerActor { log: Vec::new() })
                    .await
                    .unwrap();
                sys.publish(worker.clone(), ep).await.unwrap();
                println!(
                    "READY {} {} {}",
                    ep.addr,
                    sys.node_id().as_u64(),
                    worker.addr().actor_id.as_u64()
                );
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            "broker_b" => {
                let c_addr: SocketAddr = std::env::var("RAF_S25_WORKER_ADDR")
                    .unwrap()
                    .parse()
                    .unwrap();
                let worker_ref = sys
                    .remote_actor::<WorkerProto>(make_connect(c_addr))
                    .await
                    .expect("broker B connects to worker C");
                let broker = sys
                    .spawn_ready(BrokerActor {
                        worker_on_c: worker_ref,
                    })
                    .await
                    .unwrap();
                sys.publish(broker.clone(), ep).await.unwrap();
                println!(
                    "READY {} {} {}",
                    ep.addr,
                    sys.node_id().as_u64(),
                    broker.addr().actor_id.as_u64()
                );
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            "spawn_server_c" => {
                // Default published actor (MUST remain untouched by remote_spawn!)
                let default_worker = sys
                    .spawn_ready(WorkerActor { log: vec![12345] })
                    .await
                    .unwrap();
                sys.publish(default_worker.clone(), ep).await.unwrap();

                // Named stats actor for parent to inspect active_actor_count()!
                let stats = sys.spawn_ready(ServerStatsActor).await.unwrap();
                sys.publish_named("stats", stats, ep).await.unwrap();

                // Register Event & Blocking factories!
                sys.register_factory(
                    "event_worker",
                    |args: SpawnWorkerArgs| {
                        Ok(SpawnableEventWorker {
                            args,
                            log: Vec::new(),
                        })
                    },
                    FactoryOptions::event(),
                )
                .expect("register event_worker");

                sys.register_blocking_factory(
                    "blocking_worker",
                    |init_val: u32| {
                        Ok(SpawnableBlockingWorker {
                            init_val,
                            log: Vec::new(),
                        })
                    },
                    FactoryOptions::blocking(),
                )
                .expect("register blocking_worker");

                println!(
                    "READY {} {} {}",
                    ep.addr,
                    sys.node_id().as_u64(),
                    default_worker.addr().actor_id.as_u64()
                );
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            "spawn_requester_b" => {
                let c_addr: SocketAddr = std::env::var("RAF_S25_WORKER_ADDR")
                    .unwrap()
                    .parse()
                    .unwrap();

                // 1. Remote spawn Event actor (with 40ms async on_start pushing 77)
                let event_worker = sys
                    .remote_spawn::<SpawnWorkerArgs, WorkerProto>(
                        make_connect(c_addr),
                        "event_worker",
                        SpawnWorkerArgs {
                            init_log: 77,
                            init_delay_ms: 40,
                            fail_on_start: false,
                            panic_on_start: false,
                        },
                        Duration::from_secs(5),
                    )
                    .await
                    .expect("B remote_spawns event_worker on C");

                // 2. Remote spawn Blocking actor on dedicated OS thread
                let blocking_worker = sys
                    .remote_spawn::<u32, WorkerProto>(
                        make_connect(c_addr),
                        "blocking_worker",
                        99u32,
                        Duration::from_secs(5),
                    )
                    .await
                    .expect("B remote_spawns blocking_worker on C");

                // Verify both immediately ready (on_start completed BEFORE return!)
                let ac = sys.async_client();
                assert_eq!(
                    ac.mail(GetLogReq)
                        .request(&event_worker, Duration::from_secs(5))
                        .await
                        .unwrap(),
                    vec![77]
                );
                assert_eq!(
                    ac.mail(GetLogReq)
                        .request(&blocking_worker, Duration::from_secs(5))
                        .await
                        .unwrap(),
                    vec![99]
                );
                assert_eq!(
                    ac.mail(DoubleReq(15))
                        .request(&blocking_worker, Duration::from_secs(5))
                        .await
                        .unwrap(),
                    30
                );

                // Publish SpawnBrokerActor so Node A retrieves BOTH remotely-spawned refs!
                let broker = sys
                    .spawn_ready(SpawnBrokerActor {
                        event_worker,
                        blocking_worker,
                    })
                    .await
                    .unwrap();
                sys.publish(broker.clone(), ep).await.unwrap();

                println!(
                    "READY {} {} {}",
                    ep.addr,
                    sys.node_id().as_u64(),
                    broker.addr().actor_id.as_u64()
                );
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            "spawn_victim_b" => {
                let c_addr: SocketAddr = std::env::var("RAF_S25_WORKER_ADDR")
                    .unwrap()
                    .parse()
                    .unwrap();
                let _c_nid = sys
                    .connect(make_connect(c_addr))
                    .await
                    .expect("victim B connects to C");
                println!("READY {} {} 0", ep.addr, sys.node_id().as_u64());
                // Launch a slow 5s on_start remote_spawn; parent will SIGKILL us mid-on_start!
                let _ = sys
                    .remote_spawn::<SpawnWorkerArgs, WorkerProto>(
                        make_connect(c_addr),
                        "event_worker",
                        SpawnWorkerArgs {
                            init_log: 55,
                            init_delay_ms: 5_000,
                            fail_on_start: false,
                            panic_on_start: false,
                        },
                        Duration::from_secs(10),
                    )
                    .await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            other => panic!("unknown RAF_S25_ROLE={other}"),
        }
    });

    true
}

struct ChildProc {
    child: Child,
    addr: SocketAddr,
    node_id: NodeId,
    actor_id: u64,
}

impl Drop for ChildProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_child(
    test_name: &str,
    role: &str,
    mode: &str,
    node_id: u64,
    nonce: u64,
    extra_env: &[(&str, String)],
) -> ChildProc {
    let exe = std::env::current_exe().expect("current test binary");
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env("RAF_S25_ROLE", role)
        .env("RAF_S25_MODE", mode)
        .env("RAF_S25_NODE_ID", node_id.to_string())
        .env("RAF_S25_NONCE", nonce.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let mut proc = ChildProc {
        child: cmd.spawn().expect("spawn child process"),
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        node_id: NodeId::new(0),
        actor_id: 0,
    };
    let stdout = proc.child.stdout.take().expect("stdout piped");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read child READY");
        assert!(n > 0, "child {role} exited before READY");
        if let Some(rest) = line.trim().strip_prefix("READY ") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            assert_eq!(parts.len(), 3, "malformed READY line: {line}");
            proc.addr = parts[0].parse().unwrap();
            proc.node_id = NodeId::new(parts[1].parse().unwrap());
            proc.actor_id = parts[2].parse().unwrap();
            return proc;
        }
    }
}

#[test]
fn three_process_tcp_nonblocking_actor_ref_propagation_and_lazy_direct_connect() {
    if run_child_if_requested() {
        return;
    }

    let test_name = "three_process_tcp_nonblocking_actor_ref_propagation_and_lazy_direct_connect";
    let worker_c = spawn_child(test_name, "worker_c", "tcp", 300, 3000, &[]);
    let broker_b = spawn_child(
        test_name,
        "broker_b",
        "tcp",
        200,
        2000,
        &[("RAF_S25_WORKER_ADDR", worker_c.addr.to_string())],
    );

    let cfg_a = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(100, 1000).into_arc()),
        ..Default::default()
    };
    let sys_a = ActorSystem::new(cfg_a).expect("Node A ActorSystem");

    sys_a.block_on(async {
        let ep_a = sys_a
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            )))
            .await
            .unwrap();
        let ac = sys_a.async_client();

        // 1. Node A connects ONLY to Node B (NO connection to Node C yet!)
        let broker = sys_a
            .remote_actor::<BrokerProto>(ConnectConfig::tcp(broker_b.addr))
            .await
            .expect("A connects to B");
        assert_eq!(sys_a.active_connection_count(), 1);

        // 2. Node B sends `ActorRef<WorkerProto>` pointing to Node C inside reply to Node A!
        //    Decode MUST NOT block A<->B reader loop: A synchronously receives a `Connecting`
        //    proxy to C and triggers a coalesced background direct connect to C!
        let (worker_from_b, worker_from_b_dup, b_ping) = tokio::join!(
            ac.mail(GetWorkerReq)
                .request(&broker, Duration::from_secs(5)),
            ac.mail(GetWorkerReq)
                .request(&broker, Duration::from_secs(5)),
            ac.mail(BrokerPingReq(41))
                .request(&broker, Duration::from_secs(5)),
        );
        let worker_ref = worker_from_b.expect("GetWorker #1 ok");
        let worker_ref_dup = worker_from_b_dup.expect("GetWorker #2 ok");
        assert_eq!(b_ping.expect("B ping unblocked"), 42);
        assert_eq!(worker_ref, worker_ref_dup);
        assert_eq!(worker_ref.addr().node_id, worker_c.node_id);
        assert_eq!(worker_ref.addr().actor_id.as_u64(), worker_c.actor_id);

        // 3. IMMEDIATELY enqueue tells + request + monitor onto the `Connecting` proxy!
        //    These enter the pre-connect bounded write queue and flush in FIFO order once
        //    the verified direct A <-> C connection completes!
        let worker_mon = ac.monitor(&worker_ref);
        ac.mail(LogEvent(10)).send(&worker_ref).unwrap();
        ac.mail(LogEvent(20)).send(&worker_ref).unwrap();
        let doubled = ac
            .mail(DoubleReq(21))
            .request(&worker_ref, Duration::from_secs(5))
            .await
            .expect("queued request flushed over lazy direct A<->C connection");
        assert_eq!(doubled, 42);

        // Verify direct A <-> C connection is now live (2 active connections: B and C!)
        assert_eq!(sys_a.active_connection_count(), 2);

        // Verify pre-connect queued tells arrived in exact FIFO order [10, 20]!
        let log = ac
            .mail(GetLogReq)
            .request(&worker_ref, Duration::from_secs(5))
            .await
            .expect("GetLog from C ok");
        assert_eq!(log, vec![10, 20]);

        // 4. Local unpublished/dead ActorRef recovery:
        //    Export a local WorkerActor on A, send it to B via EchoRef, unpublish it BEFORE
        //    or roundtrip it while live, then test dead local recovery!
        let local_worker = sys_a
            .spawn_ready(WorkerActor { log: Vec::new() })
            .await
            .unwrap();
        // Private local worker MUST fail serialization before publish!
        let priv_res = ac
            .mail(EchoRefReq {
                tag: 1,
                target: local_worker.clone(),
            })
            .request(&broker, Duration::from_secs(5))
            .await;
        assert!(
            priv_res.is_err(),
            "private local ActorRef must not serialize"
        );

        // Publish local worker -> roundtrip through B back to A recovers LIVE local handle!
        sys_a.publish(local_worker.clone(), ep_a).await.unwrap();
        let echoed = ac
            .mail(EchoRefReq {
                tag: 77,
                target: local_worker.clone(),
            })
            .request(&broker, Duration::from_secs(5))
            .await
            .expect("exported local ActorRef roundtrips through B");
        assert_eq!(echoed.tag, 77);
        assert_eq!(echoed.target, local_worker);
        assert_eq!(
            ac.mail(DoubleReq(5))
                .request(&echoed.target, Duration::from_secs(2))
                .await
                .unwrap(),
            10
        );

        // Clean up monitor & kill C -> verifies ProxyWatch WAS sent on promote!
        drop(worker_c);
        let down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(worker_mon))
            .await
            .expect("ProxyWatch must have been sent upon Connecting -> Ready promotion")
            .expect("Down ok");
        assert_eq!(down.reason, ExitReason::RemoteLinkUnreachable);
    });

    drop(broker_b);
    sys_a.shutdown_blocking().unwrap();
}

#[test]
fn three_process_same_port_restart_node_id_guard_and_unreachable_connecting_bounce() {
    if run_child_if_requested() {
        return;
    }

    let test_name =
        "three_process_same_port_restart_node_id_guard_and_unreachable_connecting_bounce";

    // 1. Spawn C_old (NodeId 701) on a free port P, and B connected to C_old!
    let mut worker_c_old = spawn_child(test_name, "worker_c", "tcp", 701, 7001, &[]);
    let reused_port = worker_c_old.addr.port();
    let broker_b = spawn_child(
        test_name,
        "broker_b",
        "tcp",
        600,
        6000,
        &[("RAF_S25_WORKER_ADDR", worker_c_old.addr.to_string())],
    );

    // 2. Hard-SIGKILL C_old (701) and IMMEDIATELY start C_restarted (NodeId 702) on the
    //    EXACT SAME IP:port (`reused_port`)!
    worker_c_old.child.kill().expect("SIGKILL C_old");
    let _ = worker_c_old.child.wait();
    let worker_c_restarted = spawn_child(
        test_name,
        "worker_c",
        "tcp",
        702,
        7002,
        &[("RAF_S25_BIND_PORT", reused_port.to_string())],
    );
    assert_eq!(worker_c_restarted.addr, worker_c_old.addr);
    assert_ne!(worker_c_restarted.node_id, worker_c_old.node_id);

    // 3. Fresh Node A (never connected to `reused_port`) asks Broker B for the stale
    //    `ActorRef` pointing to C_old (node_id=701, addr=127.0.0.1:reused_port)!
    let cfg_a = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(500, 5000).into_arc()),
        ..Default::default()
    };
    let sys_a = ActorSystem::new(cfg_a).expect("Node A ActorSystem");

    sys_a.block_on(async {
        let ac = sys_a.async_client();
        let broker = sys_a
            .remote_actor::<BrokerProto>(ConnectConfig::tcp(broker_b.addr))
            .await
            .expect("A connects to B");

        // Receive stale C_old ActorRef -> A creates a `Connecting` proxy to 701 & dials reused_port!
        let stale_c_ref = ac
            .mail(GetWorkerReq)
            .request(&broker, Duration::from_secs(5))
            .await
            .expect("B returns stale C_old ActorRef");
        assert_eq!(stale_c_ref.addr().node_id, NodeId::new(701));

        // Immediately attach monitor, monitor_node(701), tell, and request!
        let mon_id = ac.monitor(&stale_c_ref);
        let nm_id = ac.monitor_node(NodeId::new(701));
        let _ = ac.mail(LogEvent(999)).send(&stale_c_ref);
        let req_res = tokio::time::timeout(
            Duration::from_secs(3),
            ac.mail(DoubleReq(55))
                .request(&stale_c_ref, Duration::from_secs(5)),
        )
        .await
        .expect("stale Connecting request must fail fast on NodeId mismatch");

        // MUST bounce with NoRouteToReceivingNode — NEVER misrouted to C_restarted (702)!
        assert_eq!(req_res, Err(RequestError::NoRouteToReceivingNode));

        let down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(mon_id))
            .await
            .expect("wait_down on NodeId mismatch")
            .expect("Down ok");
        assert!(matches!(
            down.reason,
            ExitReason::Failed(ref e) if e.code == ErrorCode::NoRouteToReceivingNode
        ));

        let nd = tokio::time::timeout(Duration::from_secs(3), ac.wait_node_down(nm_id))
            .await
            .expect("wait_node_down on NodeId mismatch")
            .expect("NodeDown ok");
        assert_eq!(nd.node_id, NodeId::new(701));
        assert_eq!(nd.error.code, ErrorCode::NoRouteToReceivingNode);

        // Subsequent send immediately returns NoRouteToReceivingNode!
        assert_eq!(
            ac.mail(LogEvent(888)).send(&stale_c_ref),
            Err(SendError::NoRouteToReceivingNode)
        );

        // Explicitly connect to C_restarted (702) and PROVE it received ZERO misrouted messages!
        let real_c_new = sys_a
            .remote_actor::<WorkerProto>(ConnectConfig::tcp(worker_c_restarted.addr))
            .await
            .expect("explicit connect to C_restarted (702)");
        assert_eq!(real_c_new.addr().node_id, NodeId::new(702));
        let new_log = ac
            .mail(GetLogReq)
            .request(&real_c_new, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            new_log.is_empty(),
            "C_restarted (702) MUST NOT receive any message intended for C_old (701); got {new_log:?}"
        );
    });

    drop(worker_c_restarted);
    drop(broker_b);
    sys_a.shutdown_blocking().unwrap();
}

#[cfg(feature = "tls")]
#[test]
fn three_process_mtls_nonblocking_actor_ref_propagation() {
    if run_child_if_requested() {
        return;
    }

    use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType};
    use std::fs;

    let tmp = tempfile::tempdir().expect("tempdir for 3-node mTLS");
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "RAF S25 3-Node CA");
    ca_params.distinguished_name = ca_dn;
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_pem = ca_cert.pem();

    let sign_leaf = |cn: &str| {
        let mut p = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, cn);
        p.distinguished_name = dn;
        p.subject_alt_names = vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))];
        let kp = KeyPair::generate().unwrap();
        let cert = p.signed_by(&kp, &ca_cert, &ca_key).unwrap();
        (cert.pem(), kp.serialize_pem())
    };
    let (cert_pem, key_pem) = sign_leaf("s25-cluster-node");

    let ca_path = tmp.path().join("ca.pem");
    let cert_path = tmp.path().join("node.crt");
    let key_path = tmp.path().join("node.key");
    fs::write(&ca_path, &ca_pem).unwrap();
    fs::write(&cert_path, &cert_pem).unwrap();
    fs::write(&key_path, &key_pem).unwrap();

    let base_env = vec![
        ("RAF_S25_CA", ca_path.to_string_lossy().into_owned()),
        ("RAF_S25_CERT", cert_path.to_string_lossy().into_owned()),
        ("RAF_S25_KEY", key_path.to_string_lossy().into_owned()),
    ];

    let test_name = "three_process_mtls_nonblocking_actor_ref_propagation";
    let worker_c = spawn_child(test_name, "worker_c", "mtls", 803, 8003, &base_env);
    let mut b_env = base_env.clone();
    b_env.push(("RAF_S25_WORKER_ADDR", worker_c.addr.to_string()));
    let broker_b = spawn_child(test_name, "broker_b", "mtls", 802, 8002, &b_env);

    let cfg_a = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(801, 8001).into_arc()),
        ..Default::default()
    };
    let sys_a = ActorSystem::new(cfg_a).expect("Node A mTLS ActorSystem");

    sys_a.block_on(async {
        let cli_tls =
            raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
                .with_identity(
                    raf::TlsIdentity::from_pem(cert_pem.as_bytes(), key_pem.as_bytes()).unwrap(),
                );
        let broker = sys_a
            .remote_actor::<BrokerProto>(ConnectConfig::tls(broker_b.addr, cli_tls))
            .await
            .expect("A connects to B over mTLS");
        assert_eq!(sys_a.active_connection_count(), 1);

        let ac = sys_a.async_client();
        let worker_ref = ac
            .mail(GetWorkerReq)
            .request(&broker, Duration::from_secs(5))
            .await
            .expect("B forwards TLS ActorRef to C");
        assert_eq!(worker_ref.addr().node_id, worker_c.node_id);

        // Pre-connect queued request flushes cleanly over auto-established mTLS A <-> C!
        let ans = ac
            .mail(DoubleReq(100))
            .request(&worker_ref, Duration::from_secs(5))
            .await
            .expect("mTLS lazy direct A <-> C request ok");
        assert_eq!(ans, 200);
        assert_eq!(sys_a.active_connection_count(), 2);
    });

    drop(worker_c);
    drop(broker_b);
    sys_a.shutdown_blocking().unwrap();
}

// ── S26 Real 3-Process Remote Spawn A+ & Fault Injection Tests ───────────────

#[test]
fn three_process_remote_spawn_event_and_blocking_with_third_node_propagation() {
    if run_child_if_requested() {
        return;
    }

    let test_name = "three_process_remote_spawn_event_and_blocking_with_third_node_propagation";
    let server_c = spawn_child(test_name, "spawn_server_c", "tcp", 903, 9003, &[]);
    let mut requester_b = spawn_child(
        test_name,
        "spawn_requester_b",
        "tcp",
        902,
        9002,
        &[("RAF_S25_WORKER_ADDR", server_c.addr.to_string())],
    );

    let cfg_a = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(901, 9001).into_arc()),
        ..Default::default()
    };
    let sys_a = ActorSystem::new(cfg_a).expect("Node A ActorSystem");

    sys_a.block_on(async {
        let ac = sys_a.async_client();

        // 1. Node A connects ONLY to Requester B (zero connection to Server C yet!)
        let broker = sys_a
            .remote_actor::<SpawnBrokerProto>(ConnectConfig::tcp(requester_b.addr))
            .await
            .expect("A connects to B");
        assert_eq!(sys_a.active_connection_count(), 1);

        // 2. B forwards BOTH remotely-spawned ActorRefs (Event & Blocking on C) to A!
        let pair = ac
            .mail(GetSpawnedPairReq)
            .request(&broker, Duration::from_secs(5))
            .await
            .expect("A receives remotely spawned pair from B");
        assert_eq!(pair.event_worker.addr().node_id, server_c.node_id);
        assert_eq!(pair.blocking_worker.addr().node_id, server_c.node_id);

        // 3. A talks directly to BOTH remotely-spawned actors on C via lazy A <-> C direct connect!
        ac.mail(LogEvent(88)).send(&pair.event_worker).unwrap();
        ac.mail(LogEvent(100)).send(&pair.blocking_worker).unwrap();
        assert_eq!(
            ac.mail(GetLogReq)
                .request(&pair.event_worker, Duration::from_secs(5))
                .await
                .unwrap(),
            vec![77, 88]
        );
        assert_eq!(
            ac.mail(GetLogReq)
                .request(&pair.blocking_worker, Duration::from_secs(5))
                .await
                .unwrap(),
            vec![99, 100]
        );
        assert_eq!(sys_a.active_connection_count(), 2);

        // 4. Hard-SIGKILL Requester B! Because both remote_spawns reached `Completed`,
        //    Server C removed the requester ownership monitor -> both spawned actors
        //    MUST SURVIVE independently and keep serving Node A!
        requester_b.child.kill().expect("kill requester B");
        let _ = requester_b.child.wait();
        tokio::time::sleep(Duration::from_millis(80)).await;

        assert_eq!(
            ac.mail(DoubleReq(21))
                .request(&pair.event_worker, Duration::from_secs(5))
                .await
                .expect("event worker survives requester B disconnect"),
            42
        );
        assert_eq!(
            ac.mail(DoubleReq(33))
                .request(&pair.blocking_worker, Duration::from_secs(5))
                .await
                .expect("blocking worker survives requester B disconnect"),
            66
        );

        // 5. Default published actor on Server C was NEVER overwritten by remote_spawn!
        let default_on_c = sys_a
            .remote_actor::<WorkerProto>(ConnectConfig::tcp(server_c.addr))
            .await
            .expect("default actor on C intact");
        assert_eq!(default_on_c.addr().actor_id.as_u64(), server_c.actor_id);
        assert_eq!(
            ac.mail(GetLogReq)
                .request(&default_on_c, Duration::from_secs(5))
                .await
                .unwrap(),
            vec![12345]
        );
    });

    drop(server_c);
    sys_a.shutdown_blocking().unwrap();
}

#[test]
fn three_process_remote_spawn_a_plus_fault_injection_and_sigkill_orphan_cleanup() {
    if run_child_if_requested() {
        return;
    }

    let test_name = "three_process_remote_spawn_a_plus_fault_injection_and_sigkill_orphan_cleanup";
    let server_c = spawn_child(test_name, "spawn_server_c", "tcp", 913, 9103, &[]);

    let cfg_a = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(911, 9101).into_arc()),
        ..Default::default()
    };
    let sys_a = ActorSystem::new(cfg_a).expect("Node A ActorSystem");

    sys_a.block_on(async {
        let ac = sys_a.async_client();
        let stats = sys_a
            .remote_lookup::<ServerStatsProto>(ConnectConfig::tcp(server_c.addr), "stats")
            .await
            .expect("lookup stats on C");

        let query_count = || async {
            ac.mail(GetActiveCountReq)
                .request(&stats, Duration::from_secs(5))
                .await
                .expect("query active_actor_count on C")
        };

        // Baseline on C = 2 actors (`default_worker` + `stats`)
        let baseline = query_count().await;
        assert_eq!(baseline, 2);

        // 1. on_start returns Err -> remote_spawn fails & zero leaked actor on C!
        let err = sys_a
            .remote_spawn::<SpawnWorkerArgs, WorkerProto>(
                server_c.node_id,
                "event_worker",
                SpawnWorkerArgs {
                    init_log: 1,
                    init_delay_ms: 0,
                    fail_on_start: true,
                    panic_on_start: false,
                },
                Duration::from_secs(5),
            )
            .await
            .expect_err("on_start Err must fail remote_spawn");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(query_count().await, baseline);

        // 2. on_start panics -> remote_spawn fails & zero leaked actor on C!
        let err = sys_a
            .remote_spawn::<SpawnWorkerArgs, WorkerProto>(
                server_c.node_id,
                "event_worker",
                SpawnWorkerArgs {
                    init_log: 2,
                    init_delay_ms: 0,
                    fail_on_start: false,
                    panic_on_start: true,
                },
                Duration::from_secs(5),
            )
            .await
            .expect_err("on_start panic must fail remote_spawn");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(query_count().await, baseline);

        // 3. Client timeout (120ms) on slow 5s on_start -> sends CancelSpawn -> server kills actor!
        let err = sys_a
            .remote_spawn::<SpawnWorkerArgs, WorkerProto>(
                server_c.node_id,
                "event_worker",
                SpawnWorkerArgs {
                    init_log: 3,
                    init_delay_ms: 5_000,
                    fail_on_start: false,
                    panic_on_start: false,
                },
                Duration::from_millis(120),
            )
            .await
            .expect_err("slow on_start must time out");
        assert_eq!(err.code, ErrorCode::RequestTimeout);

        let mut cleaned = false;
        for _ in 0..40 {
            if query_count().await == baseline {
                cleaned = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            cleaned,
            "CancelSpawn must kill & clean up timed-out initializing actor on C"
        );

        // 4. Hard SIGKILL of 3rd OS process (`spawn_victim_b`) MID-`on_start`!
        //    Wait until C's active_actor_count rises to `baseline + 1` (confirming
        //    the slow initializing actor is actually alive in `on_start` on C),
        //    then SIGKILL `spawn_victim_b` and prove C's requester NodeMonitor
        //    immediately kills & cleans up the undelivered orphan actor!
        let mut victim_b = spawn_child(
            test_name,
            "spawn_victim_b",
            "tcp",
            912,
            9102,
            &[("RAF_S25_WORKER_ADDR", server_c.addr.to_string())],
        );

        let mut saw_inflight = false;
        for _ in 0..80 {
            if query_count().await == baseline + 1 {
                saw_inflight = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            saw_inflight,
            "victim_b must have launched slow initializing actor on server C"
        );

        // Hard OS-level SIGKILL (no graceful FIN, no CancelSpawn)!
        victim_b.child.kill().expect("SIGKILL victim_b");
        let _ = victim_b.child.wait();

        let mut orphan_cleaned = false;
        for _ in 0..80 {
            if query_count().await == baseline {
                orphan_cleaned = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            orphan_cleaned,
            "server C requester NodeMonitor MUST clean up undelivered actor after requester SIGKILL"
        );
    });

    drop(server_c);
    sys_a.shutdown_blocking().unwrap();
}

#[cfg(feature = "tls")]
#[test]
fn three_process_mtls_remote_spawn_event_and_blocking() {
    if run_child_if_requested() {
        return;
    }

    use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType};
    use std::fs;

    let tmp = tempfile::tempdir().expect("tempdir for S26 mTLS");
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "RAF S26 mTLS CA");
    ca_params.distinguished_name = ca_dn;
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_pem = ca_cert.pem();

    let mut leaf_p = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(rcgen::DnType::CommonName, "s26-cluster-node");
    leaf_p.distinguished_name = dn;
    leaf_p.subject_alt_names = vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))];
    let leaf_kp = KeyPair::generate().unwrap();
    let leaf_cert = leaf_p.signed_by(&leaf_kp, &ca_cert, &ca_key).unwrap();
    let cert_pem = leaf_cert.pem();
    let key_pem = leaf_kp.serialize_pem();

    let ca_path = tmp.path().join("ca.pem");
    let cert_path = tmp.path().join("node.crt");
    let key_path = tmp.path().join("node.key");
    fs::write(&ca_path, &ca_pem).unwrap();
    fs::write(&cert_path, &cert_pem).unwrap();
    fs::write(&key_path, &key_pem).unwrap();

    let base_env = vec![
        ("RAF_S25_CA", ca_path.to_string_lossy().into_owned()),
        ("RAF_S25_CERT", cert_path.to_string_lossy().into_owned()),
        ("RAF_S25_KEY", key_path.to_string_lossy().into_owned()),
    ];

    let test_name = "three_process_mtls_remote_spawn_event_and_blocking";
    let server_c = spawn_child(test_name, "spawn_server_c", "mtls", 923, 9203, &base_env);
    let mut b_env = base_env.clone();
    b_env.push(("RAF_S25_WORKER_ADDR", server_c.addr.to_string()));
    let requester_b = spawn_child(test_name, "spawn_requester_b", "mtls", 922, 9202, &b_env);

    let cfg_a = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5250),
        node_id_generator: Some(DeterministicIdentityGenerator::new(921, 9201).into_arc()),
        ..Default::default()
    };
    let sys_a = ActorSystem::new(cfg_a).expect("Node A mTLS ActorSystem");

    sys_a.block_on(async {
        let cli_tls =
            raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
                .with_identity(
                    raf::TlsIdentity::from_pem(cert_pem.as_bytes(), key_pem.as_bytes()).unwrap(),
                );
        let broker = sys_a
            .remote_actor::<SpawnBrokerProto>(ConnectConfig::tls(requester_b.addr, cli_tls))
            .await
            .expect("A connects to B over mTLS");

        let ac = sys_a.async_client();
        let pair = ac
            .mail(GetSpawnedPairReq)
            .request(&broker, Duration::from_secs(5))
            .await
            .expect("B forwards mTLS remotely spawned pair to A");
        assert_eq!(
            ac.mail(DoubleReq(50))
                .request(&pair.event_worker, Duration::from_secs(5))
                .await
                .expect("mTLS A -> C event worker ok"),
            100
        );
        assert_eq!(
            ac.mail(DoubleReq(60))
                .request(&pair.blocking_worker, Duration::from_secs(5))
                .await
                .expect("mTLS A -> C blocking worker ok"),
            120
        );
    });

    drop(requester_b);
    drop(server_c);
    sys_a.shutdown_blocking().unwrap();
}

// ── S46: Async DNS / Hostname Resolution & FLAG_HOST_ADDR Third-Node Lazy Dial

#[derive(Clone, Debug, raf::WireCodec)]
pub struct BinGetWorkerReq;

#[derive(Protocol)]
#[protocol(
    name = "raf.test.s46.bin_host_broker",
    version = 1,
    remote,
    codec = "raf_binary"
)]
pub enum BinHostBrokerProto {
    #[request(reply = ActorRef<WorkerProto>)]
    BinGetWorker(BinGetWorkerReq),
}

struct BinHostBrokerActor {
    worker_c: ActorRef<WorkerProto>,
}

impl Actor for BinHostBrokerActor {
    type Protocol = BinHostBrokerProto;
}

impl BinHostBrokerProtoHandler for BinHostBrokerActor {
    fn handle_bin_get_worker(
        &mut self,
        _ctx: &mut Context<Self>,
        _msg: BinGetWorkerReq,
    ) -> ActorRef<WorkerProto> {
        self.worker_c.clone()
    }
}

#[test]
fn s46_three_node_hostname_connect_advertised_host_and_lazy_dns_direct_connect() {
    if run_child_if_requested() {
        return;
    }

    // Static compile-time check: AdvertisedEndpoint MUST remain Copy for v0.1.x compatibility!
    fn assert_copy<T: Copy>() {}
    assert_copy::<raf::AdvertisedEndpoint>();

    let make_sys = |node_id: u64, nonce: u64| {
        ActorSystem::new(ActorSystemConfig {
            application_id: raf::ApplicationId::new(0x5460),
            node_id_generator: Some(DeterministicIdentityGenerator::new(node_id, nonce).into_arc()),
            ..Default::default()
        })
        .expect("create S46 ActorSystem")
    };

    let sys_c = make_sys(963, 9603);
    let sys_b = make_sys(962, 9602);
    let sys_a = make_sys(961, 9601);

    // 1. Node C opens wildcard/loopback listener advertising hostname `localhost` (port 0 inherits bound port!)
    let ep_c = sys_c.block_on(async {
        let ep = sys_c
            .open(
                ListenConfig::tcp(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                    .with_advertised_host("localhost", 0),
            )
            .await
            .expect("Node C open with_advertised_host");
        let worker = sys_c
            .spawn_ready(WorkerActor { log: Vec::new() })
            .await
            .unwrap();
        sys_c.publish(worker.clone(), ep).await.unwrap();
        sys_c
            .publish_named("worker_host", worker, ep)
            .await
            .unwrap();
        ep
    });

    // 2. Node B connects to Node C strictly via hostname (`ConnectConfig::tcp_host` & `RemoteTarget::Host`)
    //    and publishes BOTH a SerdeWincode broker and a `raf_binary` broker holding C's proxy!
    let ep_b = sys_b.block_on(async {
        let ep = sys_b
            .open(
                ListenConfig::tcp(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                    .with_advertised_host("localhost", 0),
            )
            .await
            .expect("Node B open with_advertised_host");

        let worker_by_default = sys_b
            .remote_actor::<WorkerProto>(ConnectConfig::tcp_host("localhost", ep_c.addr.port()))
            .await
            .expect("Node B remote_actor via tcp_host(localhost)");
        let worker_by_host_target = sys_b
            .remote_lookup::<WorkerProto>(("localhost", ep_c.addr.port()), "worker_host")
            .await
            .expect("Node B remote_lookup via (host, port) RemoteTarget::Host");
        assert_eq!(worker_by_default, worker_by_host_target);

        let wincode_serde_broker = sys_b
            .spawn_ready(BrokerActor {
                worker_on_c: worker_by_default.clone(),
            })
            .await
            .unwrap();
        let bin_broker = sys_b
            .spawn_ready(BinHostBrokerActor {
                worker_c: worker_by_default,
            })
            .await
            .unwrap();
        sys_b.publish(wincode_serde_broker, ep).await.unwrap();
        sys_b
            .publish_named("bin_broker", bin_broker, ep)
            .await
            .unwrap();
        ep
    });

    // 3. Node A connects ONLY to Node B via hostname (`ConnectConfig::tcp_host`),
    //    receives Node C's ActorRef carrying `FLAG_HOST_ADDR ("localhost", port_c)`
    //    across BOTH `wincode_serde` AND `raf_binary`, lazily resolves `"localhost"` in
    //    the background without blocking B's reader loop, and executes direct RPCs to C!
    sys_a.block_on(async {
        let wincode_serde_broker = sys_a
            .remote_actor::<BrokerProto>(ConnectConfig::tcp_host("localhost", ep_b.addr.port()))
            .await
            .expect("Node A remote_actor to B via tcp_host(localhost)");
        let bin_broker = sys_a
            .remote_lookup::<BinHostBrokerProto>(("localhost", ep_b.addr.port()), "bin_broker")
            .await
            .expect("Node A remote_lookup bin_broker via RemoteTarget::Host");

        let ac = sys_a.async_client();
        let worker_c_via_wincode_serde = ac
            .mail(GetWorkerReq)
            .request(&wincode_serde_broker, Duration::from_secs(5))
            .await
            .expect("A gets C's ActorRef via B (SerdeWincode + FLAG_HOST_ADDR)");
        let worker_c_via_binary = ac
            .mail(BinGetWorkerReq)
            .request(&bin_broker, Duration::from_secs(5))
            .await
            .expect("A gets C's ActorRef via B (raf_binary + FLAG_HOST_ADDR)");
        assert_eq!(worker_c_via_wincode_serde, worker_c_via_binary);
        assert_eq!(worker_c_via_wincode_serde.addr().node_id, sys_c.node_id());

        // Immediately send request while proxy transitions Connecting -> Ready via async DNS!
        assert_eq!(
            ac.mail(DoubleReq(21))
                .request(&worker_c_via_wincode_serde, Duration::from_secs(5))
                .await
                .expect("A -> C direct RPC after lazy DNS connect"),
            42
        );
        assert_eq!(
            ac.mail(DoubleReq(33))
                .request(&worker_c_via_binary, Duration::from_secs(5))
                .await
                .expect("A -> C second RPC reusing DNS-established connection"),
            66
        );

        // Invalid hostname is rejected cleanly by ConnectConfig::validate!
        let bad = sys_a
            .connect(ConnectConfig::tcp_host("bad host:9999", 9000))
            .await
            .expect_err("invalid hostname must fail validation");
        assert_eq!(bad.code, ErrorCode::InvalidArgument);
    });

    sys_a.shutdown_blocking().unwrap();
    sys_b.shutdown_blocking().unwrap();
    sys_c.shutdown_blocking().unwrap();
}

#[cfg(feature = "tls")]
#[test]
fn s47_three_node_pure_dns_san_mtls_and_lazy_direct_connect() {
    if run_child_if_requested() {
        return;
    }

    use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType};

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "RAF S47 DNS-SAN CA");
    ca_params.distinguished_name = ca_dn;
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_pem = ca_cert.pem();

    // Leaf certificate with PURE DNS SAN `"localhost"` (NO IP SAN at all!)
    let mut leaf_params = CertificateParams::default();
    leaf_params.subject_alt_names = vec![SanType::DnsName("localhost".try_into().unwrap())];
    let leaf_key = KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();
    let leaf_pem = leaf_cert.pem();
    let leaf_key_pem = leaf_key.serialize_pem();

    let make_srv_tls = || {
        raf::TlsServerConfig::new(
            raf::TlsIdentity::from_pem(leaf_pem.as_bytes(), leaf_key_pem.as_bytes()).unwrap(),
        )
        .with_client_ca(raf::TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
    };
    let make_cli_tls = || {
        raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
            .with_identity(
                raf::TlsIdentity::from_pem(leaf_pem.as_bytes(), leaf_key_pem.as_bytes()).unwrap(),
            )
    };

    let make_sys = |node_id: u64, nonce: u64| {
        let mut cfg = ActorSystemConfig::production_defaults(raf::ApplicationId::new(0x5471));
        cfg.node_id_generator =
            Some(DeterministicIdentityGenerator::new(node_id, nonce).into_arc());
        ActorSystem::new(cfg).expect("create S47 TLS ActorSystem")
    };

    let sys_c = make_sys(973, 9703);
    let sys_b = make_sys(972, 9702);
    let sys_a = make_sys(971, 9701);

    let ep_c = sys_c.block_on(async {
        let ep = sys_c
            .open(
                ListenConfig::tls(
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                    make_srv_tls(),
                )
                .with_advertised_host("localhost", 0),
            )
            .await
            .unwrap();
        let worker = sys_c
            .spawn_ready(WorkerActor { log: Vec::new() })
            .await
            .unwrap();
        sys_c.publish(worker, ep).await.unwrap();
        ep
    });

    let ep_b = sys_b.block_on(async {
        let ep = sys_b
            .open(
                ListenConfig::tls(
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                    make_srv_tls(),
                )
                .with_advertised_host("localhost", 0),
            )
            .await
            .unwrap();
        let worker_c = sys_b
            .remote_actor::<WorkerProto>(ConnectConfig::tls_host(
                "localhost",
                ep_c.addr.port(),
                make_cli_tls(),
            ))
            .await
            .expect("B connects to C with pure DNS SAN mTLS");
        let broker = sys_b
            .spawn_ready(BrokerActor {
                worker_on_c: worker_c,
            })
            .await
            .unwrap();
        sys_b.publish(broker, ep).await.unwrap();
        ep
    });

    // Node A connects ONLY to B via `tls_host("localhost")`, receives C's ActorRef
    // with `FLAG_HOST_ADDR ("localhost", port_c)`, and lazily dials C over mTLS
    // verifying C's pure DNS SAN `"localhost"` automatically!
    sys_a.block_on(async {
        let broker = sys_a
            .remote_actor::<BrokerProto>(ConnectConfig::tls_host(
                "localhost",
                ep_b.addr.port(),
                make_cli_tls(),
            ))
            .await
            .expect("A connects to B with pure DNS SAN mTLS");
        let ac = sys_a.async_client();
        let worker_c = ac
            .mail(GetWorkerReq)
            .request(&broker, Duration::from_secs(5))
            .await
            .expect("A receives C's ActorRef from B");
        assert_eq!(
            ac.mail(DoubleReq(45))
                .request(&worker_c, Duration::from_secs(5))
                .await
                .expect("A -> C lazy DNS-SNI mTLS direct RPC must succeed"),
            90
        );
    });

    sys_a.shutdown_blocking().unwrap();
    sys_b.shutdown_blocking().unwrap();
    sys_c.shutdown_blocking().unwrap();
}
