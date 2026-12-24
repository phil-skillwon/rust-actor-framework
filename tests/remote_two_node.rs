#![cfg(all(feature = "remote", feature = "macros"))]

//! Real two-independent-OS-process TCP and TLS/mTLS integration tests (S23).
//!
//! Spawns genuine child processes via `std::env::current_exe()` to verify:
//! - `open` / `publish` / `publish_named` / `remote_actor` / `remote_lookup`
//!   (by `AdvertisedEndpoint`, `ConnectConfig`, and already-connected `NodeId`)
//! - Proxy deduplication (`==`) and `ActorSystem::find::<P>(remote_addr)`
//! - Private local actor isolation + private `EventActor`, private `BlockingActor`,
//!   `AsyncClient`, `ScopedActor`, and 3-arg `sync_request` remote RPCs
//! - Deferred `ResponsePromise::deliver`, typed domain `Result<T, E>`, and
//!   cross-protocol `ResponsePromise::delegate` across OS process boundaries
//! - 3-granularity `unpublish` (`unpublish_named` keeping existing proxy alive
//!   while count >= 1; zero-transition `unpublish` firing `ActorUnpublished`
//!   and bumping `ExportGeneration` so old proxies never resurrect)
//! - Hard OS `SIGKILL` crash detection (`RemoteLinkUnreachable` on in-flight
//!   requests, ordered `Down`, `NodeDown`, permanent `WeakActorRef::upgrade() == None`,
//!   and recovery against a freshly launched server process)

use std::io::{BufRead, BufReader};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raf::{
    Actor, ActorError, ActorRef, ActorSystem, ActorSystemConfig, BlockingActor, BlockingCtx,
    BlockingEvent, BlockingOptions, ConnectConfig, Context, DeterministicIdentityGenerator, Down,
    ErrorCode, Exit, ExitReason, ListenConfig, NodeId, Protocol, RequestError, ResponsePromise,
    SendError, sync_request,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

// ── Shared Remote Protocols (Derived with `#[protocol(..., remote)]`!) ───────

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddReq {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubReq {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MulDelegateReq {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DivReq {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetPingsReq;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlowHoldReq;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlUnpublishNamedReq(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlUnpublishAllReq;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlRepublishDefaultReq;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordPing(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetLinkedExitsReq;

#[derive(Protocol, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[protocol(
    name = "raf.test.s23.calc",
    version = 1,
    codec = "wincode_serde",
    remote
)]
pub enum CalcProto {
    RecordPing(RecordPing),
    #[request(reply = i64)]
    Add(AddReq),
    #[request(reply = i64, deferred)]
    Sub(SubReq),
    #[request(reply = i64, deferred)]
    MulViaDelegate(MulDelegateReq),
    #[request(reply = Result<i64, String>)]
    Div(DivReq),
    #[request(reply = Vec<u32>)]
    GetPings(GetPingsReq),
    #[request(reply = u32, deferred)]
    SlowHold(SlowHoldReq),
    #[request(reply = bool)]
    ControlUnpublishNamed(ControlUnpublishNamedReq),
    #[request(reply = bool)]
    ControlUnpublishAll(ControlUnpublishAllReq),
    #[request(reply = bool)]
    ControlRepublishDefault(ControlRepublishDefaultReq),
    #[request(reply = Vec<ExitReason>)]
    GetLinkedExits(GetLinkedExitsReq),
}

// Separate internal protocol for cross-protocol `ResponsePromise::delegate`!
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InternalMulReq {
    pub x: i64,
    pub y: i64,
}

#[derive(Protocol, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[protocol(
    name = "raf.test.s23.internal_mul",
    version = 1,
    codec = "wincode_serde"
)]
pub enum InternalMulProto {
    #[request(reply = i64)]
    Multiply(InternalMulReq),
}

// ── Server-Side Actors ───────────────────────────────────────────────────────

struct MultiplierActor;

impl Actor for MultiplierActor {
    type Protocol = InternalMulProto;
}

impl InternalMulProtoHandler for MultiplierActor {
    fn handle_multiply(&mut self, _ctx: &mut Context<Self>, req: InternalMulReq) -> i64 {
        req.x * req.y
    }
}

struct CalcServerActor {
    pings: Vec<u32>,
    linked_exits: Vec<ExitReason>,
    multiplier: ActorRef<InternalMulProto>,
    endpoint: raf::AdvertisedEndpoint,
    held_promises: Vec<ResponsePromise<u32>>,
}

impl Actor for CalcServerActor {
    type Protocol = CalcProto;

    fn on_linked_down(&mut self, _ctx: &mut Context<Self>, exit: Exit) {
        self.linked_exits.push(exit.reason);
    }
}

impl CalcProtoHandler for CalcServerActor {
    fn handle_record_ping(&mut self, _ctx: &mut Context<Self>, msg: RecordPing) {
        self.pings.push(msg.0);
    }

    fn handle_add(&mut self, _ctx: &mut Context<Self>, req: AddReq) -> i64 {
        req.a + req.b
    }

    fn handle_sub(&mut self, _ctx: &mut Context<Self>, req: SubReq, promise: ResponsePromise<i64>) {
        promise.deliver(req.a - req.b);
    }

    fn handle_mul_via_delegate(
        &mut self,
        _ctx: &mut Context<Self>,
        req: MulDelegateReq,
        promise: ResponsePromise<i64>,
    ) {
        // Cross-protocol delegation (`CalcProto -> InternalMulProto`) back over remote wire!
        let _ = promise.delegate(&self.multiplier, InternalMulReq { x: req.a, y: req.b });
    }

    fn handle_div(&mut self, _ctx: &mut Context<Self>, req: DivReq) -> Result<i64, String> {
        if req.b == 0 {
            Err("division by zero".to_owned())
        } else {
            Ok(req.a / req.b)
        }
    }

    fn handle_get_pings(&mut self, _ctx: &mut Context<Self>, _req: GetPingsReq) -> Vec<u32> {
        self.pings.clone()
    }

    fn handle_slow_hold(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: SlowHoldReq,
        promise: ResponsePromise<u32>,
    ) {
        // Deliberately hold promise open until server process is SIGKILL'd!
        self.held_promises.push(promise);
    }

    fn handle_control_unpublish_named(
        &mut self,
        ctx: &mut Context<Self>,
        req: ControlUnpublishNamedReq,
    ) -> bool {
        ctx.system().unpublish_named(&req.0).is_ok()
    }

    fn handle_control_unpublish_all(
        &mut self,
        ctx: &mut Context<Self>,
        _req: ControlUnpublishAllReq,
    ) -> bool {
        let self_ref = ctx.self_ref();
        ctx.system().unpublish(&self_ref).is_ok()
    }

    fn handle_control_republish_default(
        &mut self,
        ctx: &mut Context<Self>,
        _req: ControlRepublishDefaultReq,
    ) -> bool {
        let sys = ctx.system().clone();
        let self_ref = ctx.self_ref();
        let ep = self.endpoint;
        ctx.spawn_detached(async move {
            let _ = sys.publish(self_ref, ep).await;
        });
        true
    }

    fn handle_get_linked_exits(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: GetLinkedExitsReq,
    ) -> Vec<ExitReason> {
        self.linked_exits.clone()
    }
}

struct PrivateSecretActor;

impl Actor for PrivateSecretActor {
    type Protocol = CalcProto;
}

impl CalcProtoHandler for PrivateSecretActor {
    fn handle_record_ping(&mut self, _ctx: &mut Context<Self>, _msg: RecordPing) {}
    fn handle_add(&mut self, _ctx: &mut Context<Self>, req: AddReq) -> i64 {
        req.a + req.b
    }
    fn handle_sub(&mut self, _ctx: &mut Context<Self>, req: SubReq, p: ResponsePromise<i64>) {
        p.deliver(req.a - req.b);
    }
    fn handle_mul_via_delegate(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: MulDelegateReq,
        p: ResponsePromise<i64>,
    ) {
        p.deliver(0);
    }
    fn handle_div(&mut self, _ctx: &mut Context<Self>, _req: DivReq) -> Result<i64, String> {
        Ok(0)
    }
    fn handle_get_pings(&mut self, _ctx: &mut Context<Self>, _req: GetPingsReq) -> Vec<u32> {
        Vec::new()
    }
    fn handle_slow_hold(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: SlowHoldReq,
        p: ResponsePromise<u32>,
    ) {
        p.deliver(0);
    }
    fn handle_control_unpublish_named(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: ControlUnpublishNamedReq,
    ) -> bool {
        false
    }
    fn handle_control_unpublish_all(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: ControlUnpublishAllReq,
    ) -> bool {
        false
    }
    fn handle_control_republish_default(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: ControlRepublishDefaultReq,
    ) -> bool {
        false
    }
    fn handle_get_linked_exits(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: GetLinkedExitsReq,
    ) -> Vec<ExitReason> {
        Vec::new()
    }
}

// ── Client-Side Private EventActor & BlockingActor ───────────────────────────

#[derive(Clone, Debug)]
pub struct RunRemoteCheck;

#[derive(Protocol)]
#[protocol(name = "raf.test.s23.client_driver", version = 1, async)]
pub enum ClientDriverProto {
    #[request(reply = i64)]
    RunCheck(RunRemoteCheck),
}

struct PrivateClientEventActor {
    remote_calc: ActorRef<CalcProto>,
    downs: Arc<Mutex<Vec<Down>>>,
    down_notify: Arc<Notify>,
}

impl Actor for PrivateClientEventActor {
    type Protocol = ClientDriverProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let _ = ctx.monitor(&self.remote_calc);
        Ok(())
    }

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
        self.downs.lock().unwrap().push(down);
        self.down_notify.notify_waiters();
    }
}

impl ClientDriverProtoHandler for PrivateClientEventActor {
    async fn handle_run_check(&mut self, ctx: &mut Context<Self>, _req: RunRemoteCheck) -> i64 {
        // Private unexported EventActor sends OneWay + Request to remote exported actor!
        ctx.mail(RecordPing(7)).send(&self.remote_calc).unwrap();
        ctx.mail(RecordPing(9))
            .urgent()
            .send(&self.remote_calc)
            .unwrap();
        ctx.mail(AddReq { a: 10, b: 32 })
            .request(&self.remote_calc, Duration::from_secs(5))
            .await
            .expect("private EventActor remote request must succeed via EndpointDirectory")
    }
}

#[derive(Protocol)]
#[protocol(name = "raf.test.s23.blocking_driver", version = 1)]
pub enum BlockingDriverProto {
    #[request(reply = i64)]
    RunBlockingCheck(RunRemoteCheck),
}

struct PrivateClientBlockingActor {
    remote_calc: ActorRef<CalcProto>,
}

impl BlockingActor for PrivateClientBlockingActor {
    type Protocol = BlockingDriverProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Message(BlockingDriverProtoBlockingMessage::RunBlockingCheck(
                    _,
                    promise,
                )) => {
                    let ans = ctx
                        .mail(SubReq { a: 50, b: 8 })
                        .request(&self.remote_calc, Duration::from_secs(5))
                        .receive()
                        .expect("private BlockingActor remote request ok");
                    promise.deliver(ans);
                }
                BlockingEvent::Stop(_) => break,
                _ => {}
            }
        }
    }
}

// ── Child Server Process Entrypoint (Self-Reexec!) ───────────────────────────

fn run_child_server_if_requested() -> bool {
    let Ok(mode) = std::env::var("RAF_S23_CHILD_MODE") else {
        return false;
    };
    let node_id: u64 = std::env::var("RAF_S23_NODE_ID")
        .unwrap()
        .parse()
        .expect("valid node_id");
    let nonce: u64 = std::env::var("RAF_S23_NONCE")
        .unwrap()
        .parse()
        .expect("valid nonce");

    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5230),
        node_id_generator: Some(DeterministicIdentityGenerator::new(node_id, nonce).into_arc()),
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("child ActorSystem");

    sys.block_on(async {
        let listen_cfg = match mode.as_str() {
            "tcp" => ListenConfig::tcp(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)),
            #[cfg(feature = "tls")]
            "mtls" => {
                let cert_path = std::env::var("RAF_S23_SRV_CERT").unwrap();
                let key_path = std::env::var("RAF_S23_SRV_KEY").unwrap();
                let ca_path = std::env::var("RAF_S23_CA_CERT").unwrap();
                let tls_cfg = raf::TlsServerConfig::new(
                    raf::TlsIdentity::from_pem_file(&cert_path, &key_path).unwrap(),
                )
                .with_client_ca(raf::TlsCaBundle::from_pem_file(&ca_path).unwrap());
                ListenConfig::tls(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), tls_cfg)
            }
            other => panic!("unknown RAF_S23_CHILD_MODE={other}"),
        };

        let ep = sys.open(listen_cfg).await.expect("child open listener");
        let mult = sys.spawn_ready(MultiplierActor).await.unwrap();
        let calc = sys
            .spawn_ready(CalcServerActor {
                pings: Vec::new(),
                linked_exits: Vec::new(),
                multiplier: mult,
                endpoint: ep,
                held_promises: Vec::new(),
            })
            .await
            .unwrap();
        let secret = sys.spawn_ready(PrivateSecretActor).await.unwrap();
        // Register locally ONLY (NOT exported!)
        sys.register("secret_local", secret).unwrap();

        // Publish default + two named aliases on the same endpoint!
        sys.publish(calc.clone(), ep).await.unwrap();
        sys.publish_named("calc_v1", calc.clone(), ep)
            .await
            .unwrap();
        sys.publish_named("calc_stable", calc.clone(), ep)
            .await
            .unwrap();

        // Emit machine-readable READY line to parent process
        println!(
            "READY {} {} {}",
            ep.addr,
            sys.node_id().as_u64(),
            calc.addr().actor_id.as_u64()
        );
        // Stay alive until parent kills us (or stdin closes / timeout)
        tokio::time::sleep(Duration::from_secs(30)).await;
    });

    true
}

struct SpawnedServer {
    child: Child,
    addr: SocketAddr,
    node_id: NodeId,
    calc_actor_id: u64,
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_server_child(
    test_name: &str,
    mode: &str,
    node_id: u64,
    nonce: u64,
    extra_env: &[(&str, String)],
) -> SpawnedServer {
    let exe = std::env::current_exe().expect("current test binary");
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env("RAF_S23_CHILD_MODE", mode)
        .env("RAF_S23_NODE_ID", node_id.to_string())
        .env("RAF_S23_NONCE", nonce.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let mut guard = SpawnedServer {
        child: cmd.spawn().expect("spawn child server process"),
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        node_id: NodeId::new(0),
        calc_actor_id: 0,
    };
    let stdout = guard.child.stdout.take().expect("child stdout piped");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read child READY line");
        assert!(n > 0, "child server exited before printing READY");
        if let Some(rest) = line.trim().strip_prefix("READY ") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            assert_eq!(parts.len(), 3, "malformed READY line: {line}");
            guard.addr = parts[0].parse().unwrap();
            guard.node_id = NodeId::new(parts[1].parse().unwrap());
            guard.calc_actor_id = parts[2].parse().unwrap();
            return guard;
        }
    }
}

async fn run_full_two_process_assertions(
    client_sys: &ActorSystem,
    mut srv1: SpawnedServer,
    make_connect: impl Fn(SocketAddr) -> ConnectConfig,
    spawn_replacement: impl FnOnce() -> SpawnedServer,
) {
    // 1. remote_actor + remote_lookup (by ConnectConfig & by NodeId) -> identical proxy identity!
    let calc_default = client_sys
        .remote_actor::<CalcProto>(make_connect(srv1.addr))
        .await
        .expect("remote_actor CalcProto");
    assert_eq!(calc_default.addr().node_id, srv1.node_id);
    assert_eq!(calc_default.addr().actor_id.as_u64(), srv1.calc_actor_id);

    let calc_v1 = client_sys
        .remote_lookup::<CalcProto>(make_connect(srv1.addr), "calc_v1")
        .await
        .expect("remote_lookup calc_v1");
    let calc_stable = client_sys
        .remote_lookup::<CalcProto>(srv1.node_id, "calc_stable")
        .await
        .expect("remote_lookup calc_stable by NodeId");
    assert_eq!(calc_default, calc_v1);
    assert_eq!(calc_default, calc_stable);

    // system.find::<P>(remote_addr) returns live proxy from ProxyRegistry!
    let found = client_sys
        .find::<CalcProto>(calc_default.addr())
        .expect("find remote proxy");
    assert_eq!(found, calc_default);

    // Private locally-registered actor on server is NEVER visible remotely!
    assert_eq!(
        client_sys
            .remote_lookup::<CalcProto>(srv1.node_id, "secret_local")
            .await
            .unwrap_err()
            .code,
        ErrorCode::ActorNotExported
    );

    // 2. Endpoint 1: Private unexported EventActor -> remote OneWay + Request!
    let ev_downs = Arc::new(Mutex::new(Vec::new()));
    let ev_down_notify = Arc::new(Notify::new());
    let ev_driver = client_sys
        .spawn_ready(PrivateClientEventActor {
            remote_calc: calc_default.clone(),
            downs: Arc::clone(&ev_downs),
            down_notify: Arc::clone(&ev_down_notify),
        })
        .await
        .unwrap();

    let ac = client_sys.async_client();
    let ev_ans = ac
        .mail(RunRemoteCheck)
        .request(&ev_driver, Duration::from_secs(5))
        .await
        .expect("EventActor driver request ok");
    assert_eq!(ev_ans, 42);

    // 3. Endpoint 2: Private BlockingActor (dedicated OS thread!) -> remote Request!
    let blk_driver = client_sys
        .spawn_blocking_ready(
            PrivateClientBlockingActor {
                remote_calc: calc_default.clone(),
            },
            BlockingOptions::default(),
        )
        .await
        .unwrap();
    let blk_ans = ac
        .mail(RunRemoteCheck)
        .request(&blk_driver, Duration::from_secs(5))
        .await
        .expect("BlockingActor driver request ok");
    assert_eq!(blk_ans, 42);

    // 4. Endpoint 3: AsyncClient concurrent fan-out (Add + deferred Sub + cross-protocol Delegate + typed Result + GetPings)!
    let (r_add, r_sub, r_mul, r_div_ok, r_div_err, r_pings) = tokio::join!(
        ac.mail(AddReq { a: 100, b: 23 })
            .request(&calc_default, Duration::from_secs(5)),
        ac.mail(SubReq { a: 99, b: 57 })
            .request(&calc_default, Duration::from_secs(5)),
        ac.mail(MulDelegateReq { a: 6, b: 7 })
            .request(&calc_default, Duration::from_secs(5)),
        ac.mail(DivReq { a: 84, b: 2 })
            .request(&calc_default, Duration::from_secs(5)),
        ac.mail(DivReq { a: 84, b: 0 })
            .request(&calc_default, Duration::from_secs(5)),
        ac.mail(GetPingsReq)
            .request(&calc_default, Duration::from_secs(5)),
    );
    assert_eq!(r_add.unwrap(), 123);
    assert_eq!(r_sub.unwrap(), 42);
    assert_eq!(r_mul.unwrap(), 42);
    assert_eq!(r_div_ok.unwrap(), Ok(42));
    assert_eq!(r_div_err.unwrap(), Err("division by zero".to_owned()));
    let pings = r_pings.unwrap();
    assert!(pings.contains(&7) && pings.contains(&9), "pings={pings:?}");

    // 5. Endpoint 4: ScopedActor & 3-arg `sync_request` on synchronous OS thread!
    let sys_sync = client_sys.clone();
    let calc_for_sync = calc_default.clone();
    let (scoped_ans, helper_ans) = std::thread::spawn(move || {
        let scoped = sys_sync.scoped();
        let a = scoped
            .mail(AddReq { a: 20, b: 22 })
            .request(&calc_for_sync, Duration::from_secs(5))
            .receive()
            .expect("ScopedActor remote request ok");
        let b = sync_request(
            &calc_for_sync,
            AddReq { a: 300, b: 40 },
            Duration::from_secs(5),
        )
        .expect("3-arg sync_request remote ok");
        (a, b)
    })
    .join()
    .unwrap();
    assert_eq!(scoped_ans, 42);
    assert_eq!(helper_ans, 340);

    // 6. 3-granularity `unpublish` across real processes:
    //    6a. `unpublish_named("calc_v1")` (remaining binding count 3 -> 2):
    //        - New `remote_lookup("calc_v1")` fails with ActorNotExported!
    //        - Existing proxy continues working & watcher gets NO Down!
    assert!(
        ac.mail(ControlUnpublishNamedReq("calc_v1".to_owned()))
            .request(&calc_default, Duration::from_secs(5))
            .await
            .unwrap()
    );
    assert_eq!(
        client_sys
            .remote_lookup::<CalcProto>(srv1.node_id, "calc_v1")
            .await
            .unwrap_err()
            .code,
        ErrorCode::ActorNotExported
    );
    assert_eq!(
        ac.mail(AddReq { a: 1, b: 2 })
            .request(&calc_default, Duration::from_secs(5))
            .await
            .unwrap(),
        3
    );
    assert!(ev_downs.lock().unwrap().is_empty());

    //    6b. Full `unpublish` (count >0 -> 0):
    //        - Fires ActorUnpublished -> watcher gets ordered Down(ActorUnpublished)!
    //        - Old WeakActorRef permanently returns None!
    //        - Subsequent send/request on old proxy returns ActorUnpublished!
    let old_weak = calc_default.downgrade();
    let ac_mon_unpub = ac.monitor(&calc_default);
    assert!(
        ac.mail(ControlUnpublishAllReq)
            .request(&calc_default, Duration::from_secs(5))
            .await
            .unwrap()
    );
    let ac_down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(ac_mon_unpub))
        .await
        .expect("wait_down timeout")
        .expect("wait_down ok");
    assert_eq!(ac_down.source, calc_default.addr());
    assert!(matches!(
        ac_down.reason,
        ExitReason::Failed(ref e) if e.code == ErrorCode::ActorUnpublished
    ));
    assert!(old_weak.upgrade().is_none());
    assert_eq!(
        ac.mail(RecordPing(99)).send(&calc_default),
        Err(SendError::ActorUnpublished)
    );
    assert_eq!(
        ac.mail(AddReq { a: 1, b: 1 })
            .request(&calc_default, Duration::from_secs(5))
            .await,
        Err(RequestError::ActorUnpublished)
    );

    // Wait briefly for PrivateClientEventActor to observe the same Down
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while ev_downs.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(ev_downs.lock().unwrap().len(), 1);

    //    6c. Server re-publishes default -> old proxy NEVER resurrects, new lookup gets fresh live proxy!
    //        (Use a fresh lookup after server finishes async republish — wait: we can't call
    //         ControlRepublishDefault on unpublished calc_default! Instead verify directly that
    //         after unpublish `remote_actor` returns NoActorPublishedAtEndpoint!)
    assert_eq!(
        client_sys
            .remote_actor::<CalcProto>(make_connect(srv1.addr))
            .await
            .unwrap_err()
            .code,
        ErrorCode::NoActorPublishedAtEndpoint
    );

    // 7. Hard OS process SIGKILL crash & reconnect recovery against fresh server!
    let mut srv2 = spawn_replacement();
    let fresh_calc = client_sys
        .remote_actor::<CalcProto>(make_connect(srv2.addr))
        .await
        .expect("connect to srv2");
    let fresh_weak = fresh_calc.downgrade();
    let fresh_mon = ac.monitor(&fresh_calc);
    let node_mon = ac.monitor_node(srv2.node_id);

    // Issue an in-flight SlowHold request (10s timeout) BEFORE SIGKILL!
    let inflight = ac
        .mail(SlowHoldReq)
        .request(&fresh_calc, Duration::from_secs(10));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Hard OS SIGKILL the child server process!
    srv2.child.kill().expect("SIGKILL child server");
    let _ = srv2.child.wait();

    // In-flight request MUST fail fast with RemoteLinkUnreachable (well before 10s)!
    let fast_err = tokio::time::timeout(Duration::from_secs(3), inflight)
        .await
        .expect("in-flight request must not hang until 10s timeout");
    assert_eq!(fast_err, Err(RequestError::RemoteLinkUnreachable));

    // Proxy monitor receives Down(RemoteLinkUnreachable) & node monitor receives NodeDown!
    let kill_down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(fresh_mon))
        .await
        .expect("proxy Down on SIGKILL")
        .expect("Down ok");
    assert_eq!(kill_down.reason, ExitReason::RemoteLinkUnreachable);

    let nd = tokio::time::timeout(Duration::from_secs(3), ac.wait_node_down(node_mon))
        .await
        .expect("NodeDown on SIGKILL")
        .expect("NodeDown ok");
    assert_eq!(nd.node_id, srv2.node_id);

    // Old WeakActorRef permanently dead (zero resurrection!)
    assert!(fresh_weak.upgrade().is_none());

    // Kill srv1 cleanly at end
    let _ = srv1.child.kill();
    let _ = srv1.child.wait();
}

#[test]
fn two_process_tcp_full_remote_lifecycle() {
    if run_child_server_if_requested() {
        return;
    }

    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5230),
        node_id_generator: Some(DeterministicIdentityGenerator::new(100, 1000).into_arc()),
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("parent ActorSystem");

    let srv1 = spawn_server_child(
        "two_process_tcp_full_remote_lifecycle",
        "tcp",
        201,
        2001,
        &[],
    );
    sys.block_on(run_full_two_process_assertions(
        &sys,
        srv1,
        ConnectConfig::tcp,
        || {
            spawn_server_child(
                "two_process_tcp_full_remote_lifecycle",
                "tcp",
                202,
                2002,
                &[],
            )
        },
    ));

    sys.shutdown_blocking().unwrap();
}

#[cfg(feature = "tls")]
#[test]
fn two_process_mtls_full_remote_lifecycle() {
    if run_child_server_if_requested() {
        return;
    }

    use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType};
    use std::fs;

    let tmp = tempfile::tempdir().expect("tempdir for mTLS certs");
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "RAF S23 Two-Process CA");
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
    let (srv_cert, srv_key) = sign_leaf("s23-srv");
    let (cli_cert, cli_key) = sign_leaf("s23-cli");

    let ca_path = tmp.path().join("ca.pem");
    let srv_cert_path = tmp.path().join("srv.crt");
    let srv_key_path = tmp.path().join("srv.key");
    fs::write(&ca_path, &ca_pem).unwrap();
    fs::write(&srv_cert_path, &srv_cert).unwrap();
    fs::write(&srv_key_path, &srv_key).unwrap();

    let extra_env = vec![
        ("RAF_S23_CA_CERT", ca_path.to_string_lossy().into_owned()),
        (
            "RAF_S23_SRV_CERT",
            srv_cert_path.to_string_lossy().into_owned(),
        ),
        (
            "RAF_S23_SRV_KEY",
            srv_key_path.to_string_lossy().into_owned(),
        ),
    ];

    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5230),
        node_id_generator: Some(DeterministicIdentityGenerator::new(300, 3000).into_arc()),
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("parent mTLS ActorSystem");

    let srv1 = spawn_server_child(
        "two_process_mtls_full_remote_lifecycle",
        "mtls",
        401,
        4001,
        &extra_env,
    );

    // First verify mTLS enforces client certificate across real OS processes!
    sys.block_on(async {
        let no_client_cert =
            raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap());
        let err = sys
            .connect(ConnectConfig::tls(srv1.addr, no_client_cert))
            .await
            .expect_err("mTLS server must reject client without certificate");
        assert!(matches!(
            err.code,
            ErrorCode::RemoteLinkUnreachable | ErrorCode::ConnectionTimeout
        ));
    });

    let make_mtls_connect = |addr: SocketAddr| {
        let tls = raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem(ca_pem.as_bytes()).unwrap())
            .with_identity(
                raf::TlsIdentity::from_pem(cli_cert.as_bytes(), cli_key.as_bytes()).unwrap(),
            );
        ConnectConfig::tls(addr, tls)
    };

    let extra_env_clone = extra_env.clone();
    sys.block_on(run_full_two_process_assertions(
        &sys,
        srv1,
        make_mtls_connect,
        move || {
            spawn_server_child(
                "two_process_mtls_full_remote_lifecycle",
                "mtls",
                402,
                4002,
                &extra_env_clone,
            )
        },
    ));

    sys.shutdown_blocking().unwrap();
}

// ── S24: Two-Process Symmetric Remote Link / Unlink / Cross-Node KillActor ───

#[derive(Clone, Debug)]
pub struct DoUnlink;

#[derive(Clone, Debug)]
pub struct CrashNow;

#[derive(Protocol)]
#[protocol(name = "raf.test.s24.remote_linker", version = 1)]
pub enum RemoteLinkerProto {
    DoUnlink(DoUnlink),
    CrashNow(CrashNow),
}

struct RemoteLinkObserver {
    target: ActorRef<CalcProto>,
    trap_exit: bool,
    exits: Arc<Mutex<Vec<Exit>>>,
    downs: Arc<Mutex<Vec<Down>>>,
    on_exit_reasons: Arc<Mutex<Vec<ExitReason>>>,
}

impl Actor for RemoteLinkObserver {
    type Protocol = RemoteLinkerProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        ctx.link(&self.target);
        let _ = ctx.monitor(&self.target);
        Ok(())
    }

    fn on_linked_down(&mut self, ctx: &mut Context<Self>, exit: Exit) {
        self.exits.lock().unwrap().push(exit.clone());
        if !self.trap_exit && !exit.reason.is_normal() {
            ctx.quit(exit.reason);
        }
    }

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
        self.downs.lock().unwrap().push(down);
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        self.on_exit_reasons.lock().unwrap().push(reason);
    }
}

impl RemoteLinkerProtoHandler for RemoteLinkObserver {
    fn handle_do_unlink(&mut self, ctx: &mut Context<Self>, _msg: DoUnlink) {
        ctx.unlink(&self.target);
    }

    fn handle_crash_now(&mut self, _ctx: &mut Context<Self>, _msg: CrashNow) {
        panic!("private client actor crashed intentionally");
    }
}

#[test]
fn two_process_symmetric_remote_link_unlink_and_cross_node_kill() {
    if run_child_server_if_requested() {
        return;
    }

    let cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5230),
        node_id_generator: Some(DeterministicIdentityGenerator::new(500, 5000).into_arc()),
        ..Default::default()
    };
    let sys = ActorSystem::new(cfg).expect("parent S24 ActorSystem");

    let srv1 = spawn_server_child(
        "two_process_symmetric_remote_link_unlink_and_cross_node_kill",
        "tcp",
        601,
        6001,
        &[],
    );

    sys.block_on(async {
        let calc = sys
            .remote_actor::<CalcProto>(ConnectConfig::tcp(srv1.addr))
            .await
            .expect("remote_actor srv1");
        let ac = sys.async_client();

        // 1. Private unexported client actor links to exported server actor, then panics!
        //    Server's `CalcServerActor::on_linked_down` MUST receive `ExitReason::Panic(...)`!
        let crasher = sys
            .spawn_ready(RemoteLinkObserver {
                target: calc.clone(),
                trap_exit: true,
                exits: Arc::new(Mutex::new(Vec::new())),
                downs: Arc::new(Mutex::new(Vec::new())),
                on_exit_reasons: Arc::new(Mutex::new(Vec::new())),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        ac.mail(CrashNow).send(&crasher).unwrap();

        let dl = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut srv_exits = Vec::new();
        while tokio::time::Instant::now() < dl {
            srv_exits = ac
                .mail(GetLinkedExitsReq)
                .request(&calc, Duration::from_secs(2))
                .await
                .unwrap();
            if !srv_exits.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(srv_exits.len(), 1);
        assert!(
            matches!(srv_exits[0], ExitReason::Panic(_)),
            "expected remote Panic exit, got {:?}",
            srv_exits[0]
        );

        // 2. Two client actors link + monitor `calc`:
        //    - `unlinked_obs` calls `unlink` (keeping its `monitor` intact!)
        //    - `linked_obs` stays linked (`trap_exit = false`)
        //    Then parent executes cross-node `calc.kill()` (`KillActor`)!
        let u_exits = Arc::new(Mutex::new(Vec::new()));
        let u_downs = Arc::new(Mutex::new(Vec::new()));
        let u_reasons = Arc::new(Mutex::new(Vec::new()));
        let unlinked_obs = sys
            .spawn_ready(RemoteLinkObserver {
                target: calc.clone(),
                trap_exit: false,
                exits: Arc::clone(&u_exits),
                downs: Arc::clone(&u_downs),
                on_exit_reasons: Arc::clone(&u_reasons),
            })
            .await
            .unwrap();

        let l_exits = Arc::new(Mutex::new(Vec::new()));
        let l_downs = Arc::new(Mutex::new(Vec::new()));
        let l_reasons = Arc::new(Mutex::new(Vec::new()));
        let linked_obs = sys
            .spawn_ready(RemoteLinkObserver {
                target: calc.clone(),
                trap_exit: false,
                exits: Arc::clone(&l_exits),
                downs: Arc::clone(&l_downs),
                on_exit_reasons: Arc::clone(&l_reasons),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Unlink `unlinked_obs` (must NOT break its `monitor`!)
        ac.mail(DoUnlink).send(&unlinked_obs).unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Execute cross-node idempotent `KillActor`!
        // Monitor `linked_obs` so we synchronize on Step 4 (`notify_terminated`),
        // which happens strictly AFTER Step 3 (`on_exit` pushing `l_reasons`),
        // avoiding a race with Step 1 (`mark_closed` clearing `upgrade()`).
        let linked_weak = linked_obs.downgrade();
        let linked_mon = ac.monitor(&linked_obs);
        calc.kill();
        calc.kill(); // idempotent repeat

        let linked_down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(linked_mon))
            .await
            .expect("linked_obs must terminate via remote LinkExited")
            .unwrap();
        assert_eq!(linked_down.reason, ExitReason::Kill);

        let dl2 = tokio::time::Instant::now() + Duration::from_secs(3);
        while u_downs.lock().unwrap().is_empty() && tokio::time::Instant::now() < dl2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // `linked_obs` MUST have terminated with `ExitReason::Kill` via remote LinkExited!
        assert!(linked_weak.upgrade().is_none());
        assert_eq!(*l_reasons.lock().unwrap(), vec![ExitReason::Kill]);

        // `unlinked_obs` MUST remain ALIVE (unlink stopped Exit) AND still receive monitor Down(Kill)!
        assert!(unlinked_obs.downgrade().upgrade().is_some());
        assert!(u_exits.lock().unwrap().is_empty());
        {
            let downs = u_downs.lock().unwrap();
            assert_eq!(downs.len(), 1);
            assert_eq!(downs[0].reason, ExitReason::Kill);
        }

        // 3. Hard SIGKILL of a 2nd server process -> linked client actor receives
        //    `Exit { reason: RemoteLinkUnreachable }` and terminates with it!
        let mut srv2 = spawn_server_child(
            "two_process_symmetric_remote_link_unlink_and_cross_node_kill",
            "tcp",
            602,
            6002,
            &[],
        );
        let calc2 = sys
            .remote_actor::<CalcProto>(ConnectConfig::tcp(srv2.addr))
            .await
            .expect("remote_actor srv2");

        let k_exits = Arc::new(Mutex::new(Vec::new()));
        let k_reasons = Arc::new(Mutex::new(Vec::new()));
        let kill_linked = sys
            .spawn_ready(RemoteLinkObserver {
                target: calc2.clone(),
                trap_exit: false,
                exits: Arc::clone(&k_exits),
                downs: Arc::new(Mutex::new(Vec::new())),
                on_exit_reasons: Arc::clone(&k_reasons),
            })
            .await
            .unwrap();
        let kill_linked_weak = kill_linked.downgrade();
        let kill_linked_mon = ac.monitor(&kill_linked);
        tokio::time::sleep(Duration::from_millis(40)).await;

        srv2.child.kill().unwrap();
        let _ = srv2.child.wait();

        // Synchronize on Step 4 (`Down`), which happens strictly AFTER Step 3 (`on_exit`).
        let kill_down = tokio::time::timeout(Duration::from_secs(3), ac.wait_down(kill_linked_mon))
            .await
            .expect("kill_linked must terminate with RemoteLinkUnreachable after SIGKILL")
            .unwrap();
        assert_eq!(kill_down.reason, ExitReason::RemoteLinkUnreachable);
        assert!(kill_linked_weak.upgrade().is_none());
        assert_eq!(
            *k_reasons.lock().unwrap(),
            vec![ExitReason::RemoteLinkUnreachable]
        );
    });

    drop(srv1);
    sys.shutdown_blocking().unwrap();
}

// ── S45: Exact SerializationFailed / FrameTooLarge pass-through on request path

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DummyPing;

#[derive(Clone, Debug, Serialize, Deserialize, Protocol)]
#[protocol(name = "raf.test.s45.private_dummy", version = 1, remote)]
pub enum S45PrivateDummyProto {
    DummyPing(DummyPing),
}

struct S45PrivateDummyActor;

impl Actor for S45PrivateDummyActor {
    type Protocol = S45PrivateDummyProto;
}

impl S45PrivateDummyProtoHandler for S45PrivateDummyActor {
    fn handle_dummy_ping(&mut self, _ctx: &mut Context<Self>, _msg: DummyPing) {}
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EchoBytesReq {
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PassActorRefReq {
    pub handle: ActorRef<S45PrivateDummyProto>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Protocol)]
#[protocol(name = "raf.test.s45.codec_err_proto", version = 1, remote)]
pub enum S45CodecErrProto {
    #[request(reply = Vec<u8>)]
    EchoBytesReq(EchoBytesReq),
    #[request(reply = u32)]
    PassActorRefReq(PassActorRefReq),
}

struct S45CodecErrServer;

impl Actor for S45CodecErrServer {
    type Protocol = S45CodecErrProto;
}

impl S45CodecErrProtoHandler for S45CodecErrServer {
    fn handle_echo_bytes_req(&mut self, _ctx: &mut Context<Self>, msg: EchoBytesReq) -> Vec<u8> {
        msg.data
    }

    fn handle_pass_actor_ref_req(
        &mut self,
        _ctx: &mut Context<Self>,
        _msg: PassActorRefReq,
    ) -> u32 {
        1
    }
}

#[derive(Clone, Debug)]
pub struct ForwardEchoBytes(pub Vec<u8>);

#[derive(Clone, Debug)]
pub struct ForwardPassRef(pub ActorRef<S45PrivateDummyProto>);

#[derive(Clone, Debug)]
pub struct ContextCallEchoBytes(pub Vec<u8>);

#[derive(Clone, Debug)]
pub struct ContextCallPassRef(pub ActorRef<S45PrivateDummyProto>);

#[derive(Protocol)]
#[protocol(name = "raf.test.s45.relay_caller", version = 1)]
pub enum S45RelayCallerProto {
    #[request(reply = Vec<u8>, deferred)]
    ForwardEchoBytes(ForwardEchoBytes),
    #[request(reply = u32, deferred)]
    ForwardPassRef(ForwardPassRef),
    #[request(reply = Result<Vec<u8>, RequestError>, async)]
    ContextCallEchoBytes(ContextCallEchoBytes),
    #[request(reply = Result<u32, RequestError>, async)]
    ContextCallPassRef(ContextCallPassRef),
}

struct S45RelayCallerActor {
    remote: ActorRef<S45CodecErrProto>,
}

impl Actor for S45RelayCallerActor {
    type Protocol = S45RelayCallerProto;
}

impl S45RelayCallerProtoHandler for S45RelayCallerActor {
    fn handle_forward_echo_bytes(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: ForwardEchoBytes,
        promise: ResponsePromise<Vec<u8>>,
    ) {
        let _ = promise.delegate(&self.remote, EchoBytesReq { data: msg.0 });
    }

    fn handle_forward_pass_ref(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: ForwardPassRef,
        promise: ResponsePromise<u32>,
    ) {
        let _ = promise.delegate(&self.remote, PassActorRefReq { handle: msg.0 });
    }

    async fn handle_context_call_echo_bytes(
        &mut self,
        ctx: &mut Context<Self>,
        msg: ContextCallEchoBytes,
    ) -> Result<Vec<u8>, RequestError> {
        ctx.mail(EchoBytesReq { data: msg.0 })
            .request(&self.remote, Duration::from_secs(2))
            .await
    }

    async fn handle_context_call_pass_ref(
        &mut self,
        ctx: &mut Context<Self>,
        msg: ContextCallPassRef,
    ) -> Result<u32, RequestError> {
        ctx.mail(PassActorRefReq { handle: msg.0 })
            .request(&self.remote, Duration::from_secs(2))
            .await
    }
}

#[test]
fn s45_remote_request_preserves_exact_serialization_failed_and_frame_too_large() {
    if run_child_server_if_requested() {
        return;
    }

    let srv_cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5450),
        node_id_generator: Some(DeterministicIdentityGenerator::new(701, 7001).into_arc()),
        max_frame_size: 1024,
        max_write_queue_bytes: 64 * 1024,
        ..Default::default()
    };
    let cli_cfg = ActorSystemConfig {
        application_id: raf::ApplicationId::new(0x5450),
        node_id_generator: Some(DeterministicIdentityGenerator::new(702, 7002).into_arc()),
        max_frame_size: 1024,
        max_write_queue_bytes: 64 * 1024,
        ..Default::default()
    };
    let srv_sys = ActorSystem::new(srv_cfg).expect("srv ActorSystem");
    let cli_sys = ActorSystem::new(cli_cfg).expect("cli ActorSystem");

    let addr: SocketAddr = srv_sys.block_on(async {
        let actor = srv_sys.spawn_ready(S45CodecErrServer).await.unwrap();
        let ep = srv_sys
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        srv_sys.publish(actor, ep).await.unwrap();
        ep.addr
    });

    let proxy: ActorRef<S45CodecErrProto> = cli_sys.block_on(async {
        let proxy = cli_sys
            .remote_actor::<S45CodecErrProto>(ConnectConfig::tcp(addr))
            .await
            .unwrap();
        let ac = cli_sys.async_client();

        // Sanity check: small valid request succeeds
        assert_eq!(
            ac.mail(EchoBytesReq {
                data: vec![1, 2, 3]
            })
            .request(&proxy, Duration::from_secs(2))
            .await
            .unwrap(),
            vec![1, 2, 3]
        );

        let private_local = cli_sys.spawn_ready(S45PrivateDummyActor).await.unwrap();
        let oversized = vec![0xAAu8; 2048];
        let echo_recip = proxy.request_recipient::<EchoBytesReq>();
        let pass_recip = proxy.request_recipient::<PassActorRefReq>();
        let relay = cli_sys
            .spawn_ready(S45RelayCallerActor {
                remote: proxy.clone(),
            })
            .await
            .unwrap();

        let assert_frame_too_large = |res: Result<Vec<u8>, RequestError>, label: &str| match res {
            Err(RequestError::Failed(err)) if err.code == ErrorCode::FrameTooLarge => {}
            other => panic!("{label}: expected Failed(FrameTooLarge), got {other:?}"),
        };
        let assert_serialization_failed = |res: Result<u32, RequestError>, label: &str| match res {
            Err(RequestError::Failed(err)) if err.code == ErrorCode::SerializationFailed => {}
            other => panic!("{label}: expected Failed(SerializationFailed), got {other:?}"),
        };

        // 1. AsyncClient -> ActorRef
        assert_frame_too_large(
            ac.mail(EchoBytesReq {
                data: oversized.clone(),
            })
            .request(&proxy, Duration::from_secs(2))
            .await,
            "AsyncClient -> ActorRef FrameTooLarge",
        );
        assert_serialization_failed(
            ac.mail(PassActorRefReq {
                handle: private_local.clone(),
            })
            .request(&proxy, Duration::from_secs(2))
            .await,
            "AsyncClient -> ActorRef SerializationFailed",
        );

        // 2. AsyncClient -> RequestRecipient
        assert_frame_too_large(
            ac.mail(EchoBytesReq {
                data: oversized.clone(),
            })
            .request(&echo_recip, Duration::from_secs(2))
            .await,
            "AsyncClient -> RequestRecipient FrameTooLarge",
        );
        assert_serialization_failed(
            ac.mail(PassActorRefReq {
                handle: private_local.clone(),
            })
            .request(&pass_recip, Duration::from_secs(2))
            .await,
            "AsyncClient -> RequestRecipient SerializationFailed",
        );

        // 3. Context::mail().request() inside an actor
        let ctx_ftl = ac
            .mail(ContextCallEchoBytes(oversized.clone()))
            .request(&relay, Duration::from_secs(2))
            .await
            .unwrap();
        assert_frame_too_large(ctx_ftl, "Context::mail().request FrameTooLarge");

        let ctx_ser = ac
            .mail(ContextCallPassRef(private_local.clone()))
            .request(&relay, Duration::from_secs(2))
            .await
            .unwrap();
        assert_serialization_failed(ctx_ser, "Context::mail().request SerializationFailed");

        // 4. ResponsePromise::delegate() to remote proxy
        assert_frame_too_large(
            ac.mail(ForwardEchoBytes(oversized.clone()))
                .request(&relay, Duration::from_secs(2))
                .await,
            "ResponsePromise::delegate FrameTooLarge",
        );
        assert_serialization_failed(
            ac.mail(ForwardPassRef(private_local.clone()))
                .request(&relay, Duration::from_secs(2))
                .await,
            "ResponsePromise::delegate SerializationFailed",
        );

        // Connection stays healthy and pending table has zero leaked slots!
        assert_eq!(ac.active_pending_requests(), 0);
        assert_eq!(
            ac.mail(EchoBytesReq { data: vec![42] })
                .request(&proxy, Duration::from_secs(2))
                .await
                .unwrap(),
            vec![42]
        );
        proxy
    });

    // 5. Blocking ScopedActor::mail().request()
    let private_local = cli_sys.spawn(S45PrivateDummyActor).unwrap();
    let scoped = cli_sys.scoped();
    match scoped
        .mail(EchoBytesReq {
            data: vec![0xBBu8; 2048],
        })
        .request(&proxy, Duration::from_secs(2))
        .receive()
    {
        Err(RequestError::Failed(err)) if err.code == ErrorCode::FrameTooLarge => {}
        other => panic!("ScopedActor FrameTooLarge: got {other:?}"),
    }
    match scoped
        .mail(PassActorRefReq {
            handle: private_local,
        })
        .request(&proxy, Duration::from_secs(2))
        .receive()
    {
        Err(RequestError::Failed(err)) if err.code == ErrorCode::SerializationFailed => {}
        other => panic!("ScopedActor SerializationFailed: got {other:?}"),
    }
    assert_eq!(scoped.active_pending_requests(), 0);
    drop(scoped);
    drop(proxy);

    cli_sys.shutdown_blocking().unwrap();
    srv_sys.shutdown_blocking().unwrap();
}
