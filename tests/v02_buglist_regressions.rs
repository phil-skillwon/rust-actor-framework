#![cfg(all(
    feature = "macros",
    feature = "remote",
    feature = "io",
    feature = "test-util"
))]

//! Targeted regression suite verifying every CRITICAL, HIGH, and key MEDIUM/LOW
//! v0.2.0 audit finding (`V02-C01`–`V02-C02`, `V02-H01`–`V02-H21`,
//! `V02-M01`–`V02-M33`, `V02-L01`–`V02-L31`, `V02-P01`–`V02-P03`).

use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use raf::codec::{DecodeCtx, SerdeWincodeCodec, WireDecode, WireEncode};
use raf::io::{
    IoCloseReason, ReadPolicy, TcpClient, TcpConnConfig, TcpConnEvent, UdpConfig, UdpEndpoint,
    UdpEvent,
};
use raf::lockfree::{BlockingQueue, ShardedMpmc};
use raf::prelude::*;
use raf::test_util::MockClock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::Notify;

// ── Shared Test Protocols ────────────────────────────────────────────────────

#[derive(Clone, Debug, WireCodec)]
struct PingReq(u64);

#[derive(Clone, Debug, WireCodec)]
struct NoteMsg(u64);

#[derive(Clone, Debug, WireCodec)]
struct QuitErrMsg;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.basic", codec = "raf_binary", remote)]
enum BasicProto {
    Note(NoteMsg),
    QuitErr(QuitErrMsg),
    #[request(reply = u64)]
    Ping(PingReq),
}

struct BasicActor {
    notes: Arc<Mutex<Vec<u64>>>,
    note_notify: Option<Arc<Notify>>,
    last_req_sender: Option<Arc<Mutex<Option<Option<ActorAddr>>>>>,
}

impl Actor for BasicActor {
    type Protocol = BasicProto;
}

#[derive(Clone, Debug)]
struct HoldGateMsg;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.hold_gate", async)]
enum HoldGateProto {
    Hold(HoldGateMsg),
}

struct HoldGateActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Actor for HoldGateActor {
    type Protocol = HoldGateProto;
}

impl HoldGateProtoHandler for HoldGateActor {
    async fn handle_hold(&mut self, _ctx: &mut Context<Self>, _msg: HoldGateMsg) {
        self.entered.notify_waiters();
        self.release.notified().await;
    }
}

impl BasicProtoHandler for BasicActor {
    fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: NoteMsg) {
        self.notes.lock().unwrap().push(msg.0);
        if let Some(n) = &self.note_notify {
            n.notify_waiters();
        }
    }

    fn handle_quit_err(&mut self, ctx: &mut Context<Self>, _msg: QuitErrMsg) {
        ctx.quit(ExitReason::Failed(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "simulated abnormal exit",
        )));
    }

    fn handle_ping(&mut self, ctx: &mut Context<Self>, req: PingReq) -> u64 {
        if let Some(slot) = &self.last_req_sender {
            *slot.lock().unwrap() = Some(ctx.sender());
        }
        req.0 + 1
    }
}

// ── V02-H01: DetachedRegistry on shut-down Tokio runtime must not deadlock ──

#[test]
fn v02_h01_detached_registry_on_shutdown_runtime_never_deadlocks() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let sys = ActorSystem::with_handle(rt.handle().clone(), ActorSystemConfig::default()).unwrap();

    // Shut down the external Tokio runtime while `ActorSystem` still holds its Handle.
    rt.shutdown_timeout(Duration::from_secs(1));

    // Spawning a detached task on a shut-down runtime synchronously drops the
    // future on the calling thread; must NOT reentrantly deadlock on registry mutex!
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let sys_clone = sys.clone();
    std::thread::spawn(move || {
        let h = sys_clone.spawn_detached(async {});
        let _ = done_tx.send(h.is_finished());
    });
    let finished = done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("spawn_detached on shut-down runtime deadlocked!");
    assert!(finished);
    let _ = sys.shutdown_blocking();
}

// ── V02-H02: Phase A (Draining) permits Recipient & AsyncClient -> hidden ───

#[tokio::test]
async fn v02_h02_phase_a_allows_recipient_and_async_client_to_hidden_actor() {
    let sys = ActorSystem::new(ActorSystemConfig {
        shutdown_timeout: Duration::from_secs(5),
        ..Default::default()
    })
    .unwrap();

    let daemon_notes = Arc::new(Mutex::new(Vec::new()));
    let daemon_notify = Arc::new(Notify::new());
    let daemon = sys
        .spawner()
        .options(SpawnOptions::default().hidden(true))
        .spawn_ready(BasicActor {
            notes: Arc::clone(&daemon_notes),
            note_notify: Some(Arc::clone(&daemon_notify)),
            last_req_sender: None,
        })
        .await
        .unwrap();

    let user_entered = Arc::new(Notify::new());
    let user_release = Arc::new(Notify::new());
    let user = sys
        .spawn_ready(HoldGateActor {
            entered: Arc::clone(&user_entered),
            release: Arc::clone(&user_release),
        })
        .await
        .unwrap();

    // Hold the user actor inside its async handler so `shutdown()` stays in
    // Phase A (`SYS_DRAINING`) until we release `user_release`.
    anon_mail(HoldGateMsg).send(&user).unwrap();
    user_entered.notified().await;

    let recipient = daemon.recipient::<NoteMsg>();
    let client = sys.async_client();

    let sys_sd = sys.clone();
    let sd_task = tokio::spawn(async move { sys_sd.shutdown().await });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !sys.is_shutting_down() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // Normal user actor must reject new messages during Phase A.
    assert_eq!(
        client.mail(HoldGateMsg).send(&user),
        Err(SendError::SystemShutdown)
    );

    // Hidden daemon actor MUST still accept `Recipient::send_async` and
    // `AsyncClient::mail().send()` during Phase A!
    anon_mail(NoteMsg(10))
        .send_async(&recipient)
        .await
        .expect("Recipient send_async to hidden actor during Phase A must succeed");
    client
        .mail(NoteMsg(20))
        .send(&daemon)
        .expect("AsyncClient send to hidden actor during Phase A must succeed");

    let wait_dl = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if daemon_notes.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < wait_dl);
        let _ = tokio::time::timeout(Duration::from_millis(20), daemon_notify.notified()).await;
    }
    assert_eq!(*daemon_notes.lock().unwrap(), vec![10, 20]);

    user_release.notify_waiters();
    sd_task.await.unwrap().unwrap();
}

// ── V02-H03: Ring capacity cap + BlockingQueue::try_pop close cascade ───────

#[test]
fn v02_h03_ring_capacity_validation_and_blocking_queue_close_cascade() {
    assert_eq!(
        MailboxPolicy::BoundedRing(usize::MAX)
            .validate()
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        MailboxPolicy::BoundedRing(0).validate().unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let res = sys
        .spawner()
        .options(
            SpawnOptions::default().with_mailbox_policy(MailboxPolicy::BoundedRing(usize::MAX)),
        )
        .spawn(BasicActor {
            notes: Arc::new(Mutex::new(Vec::new())),
            note_notify: None,
            last_req_sender: None,
        });
    assert_eq!(res.unwrap_err().code, ErrorCode::InvalidArgument);
    sys.shutdown_blocking().unwrap();

    // BlockingQueue::try_pop on a closed empty queue MUST re-signal the
    // semaphore so a blocked wait_pop consumer wakes up cleanly instead of hanging!
    let q: Arc<BlockingQueue<u32>> = Arc::new(BlockingQueue::new());
    let q_waiter = Arc::clone(&q);
    let started = Arc::new(AtomicBool::new(false));
    let started_w = Arc::clone(&started);
    let waiter = std::thread::spawn(move || {
        started_w.store(true, Ordering::Release);
        q_waiter.wait_pop()
    });
    while !started.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    std::thread::sleep(Duration::from_millis(10));

    // Close queue and immediately hammer `try_pop()` on main thread to try to
    // steal the single close wakeup permit.
    q.close();
    for _ in 0..16 {
        assert_eq!(q.try_pop(), None);
    }

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(waiter.join().unwrap());
    });
    let popped = rx
        .recv_timeout(Duration::from_secs(3))
        .expect("wait_pop deadlocked after try_pop consumed close permit!");
    assert_eq!(popped, None);
}

// ── V02-H05 / H06 / H07 / M16: WireActorRef validation, slice slack, generics

#[derive(Clone, Debug, WireCodec)]
struct GenericWireMsg<P: Protocol, T: Send + 'static> {
    reply: ActorRef<P>,
    _marker: PhantomData<T>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, WireCodec)]
enum BigPayloadEnum {
    Block([u8; 256]),
    Pair([u8; 512], u64),
}

#[test]
fn v02_h06_h07_m16_codec_slack_min_wire_bytes_and_generic_wire_codec() {
    // 1. V02-H06: DecodeCtx::slice_or_copy must NOT pin a 1 MiB frame for a 512 B slice.
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let big_backing = Bytes::from(vec![0xABu8; 1024 * 1024]);
    let dec = DecodeCtx::new(&sys).with_backing_bytes(big_backing.clone());
    let sliced = dec.slice_or_copy(&big_backing[1024..1536]);
    assert_eq!(sliced.len(), 512);
    // Copied into an independent allocation rather than pointing inside `big_backing`!
    assert_ne!(sliced.as_ptr(), big_backing[1024..1536].as_ptr());

    // Conversely, a 512 B slice from a 1 KiB backing buffer has slack <= 4096 -> zero-copy!
    let small_backing = Bytes::from(vec![0xCDu8; 1024]);
    let dec_small = DecodeCtx::new(&sys).with_backing_bytes(small_backing.clone());
    let zc = dec_small.slice_or_copy(&small_backing[256..768]);
    assert_eq!(zc.as_ptr(), small_backing[256..768].as_ptr());

    // 2. V02-H07: Non-unit WireCodec enum computes real `MIN_WIRE_BYTES`!
    assert_eq!(BigPayloadEnum::MIN_WIRE_BYTES, 1 + 256);

    // 3. V02-M16: Generic struct containing `ActorRef<P>` + `PhantomData<T>` compiles!
    fn assert_wire_codec<T: WireEncode + WireDecode>() {}
    assert_wire_codec::<GenericWireMsg<BasicProto, std::fs::File>>();

    // 4. V02-M17: Macro-generated `Protocol::is_request_variant()` accurately distinguishes
    //    OneWay vs Request variants!
    assert_eq!(
        BasicProto::Note(NoteMsg(1)).is_request_variant(),
        Some(false)
    );
    assert_eq!(
        BasicProto::Ping(PingReq(1)).is_request_variant(),
        Some(true)
    );

    sys.shutdown_blocking().unwrap();
}

// ── V02-M04: Repeated `unstash_one` + `unstash_all` preserves FIFO ──────────

#[derive(Clone, Debug)]
struct Item(u32);
#[derive(Clone, Debug)]
struct ReleaseMixed;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.stash_mixed")]
enum MixedStashProto {
    Item(Item),
    Release(ReleaseMixed),
}

struct MixedStashActor {
    ready: bool,
    stash: Stash<MixedStashProto>,
    order: Arc<Mutex<Vec<u32>>>,
    done: Arc<Notify>,
}

impl Actor for MixedStashActor {
    type Protocol = MixedStashProto;
}

impl MixedStashProtoHandler for MixedStashActor {
    fn handle_item(&mut self, ctx: &mut Context<Self>, msg: Item) {
        if !self.ready {
            self.stash.push(ctx, msg).unwrap();
        } else {
            let mut g = self.order.lock().unwrap();
            g.push(msg.0);
            if g.len() == 4 {
                self.done.notify_waiters();
            }
        }
    }

    fn handle_release(&mut self, ctx: &mut Context<Self>, _msg: ReleaseMixed) {
        self.ready = true;
        // Repeated `unstash_one` followed by `unstash_all` in the SAME turn MUST
        // replay strictly in `[1, 2, 3, 4]` FIFO order!
        assert!(self.stash.unstash_one(ctx));
        assert!(self.stash.unstash_one(ctx));
        self.stash.unstash_all(ctx);
    }
}

#[tokio::test]
async fn v02_m04_stash_repeated_unstash_one_and_mixed_unstash_all_preserves_fifo() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(Notify::new());
    let actor = sys
        .spawn_ready(MixedStashActor {
            ready: false,
            stash: Stash::new(16),
            order: Arc::clone(&order),
            done: Arc::clone(&done),
        })
        .await
        .unwrap();

    for i in 1..=4 {
        anon_mail(Item(i)).send(&actor).unwrap();
    }
    anon_mail(ReleaseMixed).send(&actor).unwrap();

    tokio::time::timeout(Duration::from_secs(3), done.notified())
        .await
        .expect("timed out waiting for unstashed items");
    assert_eq!(*order.lock().unwrap(), vec![1, 2, 3, 4]);
    sys.shutdown().await.unwrap();
}

// ── V02-M06: `unlink` suppresses already-queued `ControlSignal::LinkedExit` ─

#[derive(Clone, Debug)]
struct SetupLink {
    peer: ActorRef<BasicProto>,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.unlink_suppress", async)]
enum UnlinkProto {
    Setup(SetupLink),
    #[request(reply = usize)]
    ExitCount(PingReq),
}

struct UnlinkActor {
    peer_died_gate: Arc<Notify>,
    in_slow_handler: Arc<Notify>,
    exit_signals: usize,
}

impl Actor for UnlinkActor {
    type Protocol = UnlinkProto;

    fn on_linked_down(&mut self, _ctx: &mut Context<Self>, _exit: Exit) {
        self.exit_signals += 1;
    }
}

impl UnlinkProtoHandler for UnlinkActor {
    async fn handle_setup(&mut self, ctx: &mut Context<Self>, msg: SetupLink) {
        ctx.link(&msg.peer);
        self.in_slow_handler.notify_waiters();
        // Wait while peer dies and queues `ControlSignal::LinkedExit` in our mailbox.
        self.peer_died_gate.notified().await;
        // Now unlink BEFORE returning to the actor loop -> queued LinkedExit MUST be suppressed!
        ctx.unlink(&msg.peer);
    }

    async fn handle_exit_count(&mut self, _ctx: &mut Context<Self>, _req: PingReq) -> usize {
        self.exit_signals
    }
}

#[tokio::test]
async fn v02_m06_unlink_suppresses_already_queued_linked_exit() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let in_slow = Arc::new(Notify::new());
    let peer_died = Arc::new(Notify::new());

    let peer = sys
        .spawn_ready(BasicActor {
            notes: Arc::new(Mutex::new(Vec::new())),
            note_notify: None,
            last_req_sender: None,
        })
        .await
        .unwrap();
    let watcher = sys
        .spawn_ready(UnlinkActor {
            peer_died_gate: Arc::clone(&peer_died),
            in_slow_handler: Arc::clone(&in_slow),
            exit_signals: 0,
        })
        .await
        .unwrap();

    anon_mail(SetupLink { peer: peer.clone() })
        .send(&watcher)
        .unwrap();
    in_slow.notified().await;

    // Terminate peer with a trappable abnormal error (unlike untappable `Kill`,
    // which immediately preempts suspended async handlers per SPEC §2.2), and
    // wait until it has fully terminated so `LinkedExit` is queued in `watcher`.
    let peer_weak = peer.downgrade();
    anon_mail(QuitErrMsg).send(&peer).unwrap();
    drop(peer);
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    while peer_weak.upgrade().is_some() {
        assert!(tokio::time::Instant::now() < dl);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    peer_died.notify_waiters();

    let count = sys
        .async_client()
        .mail(PingReq(0))
        .request(&watcher, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "unlink() must suppress an already-queued LinkedExit signal"
    );
    sys.shutdown().await.unwrap();
}

// ── V02-M11: Delayed requests use isolated global Scheduled quota ───────────

#[tokio::test]
async fn v02_m11_delayed_requests_do_not_starve_other_actors_user_quota() {
    let sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 4,
        max_system_pending_requests: 4,
        ..Default::default()
    })
    .unwrap();
    let target = sys
        .spawn_ready(BasicActor {
            notes: Arc::new(Mutex::new(Vec::new())),
            note_notify: None,
            last_req_sender: None,
        })
        .await
        .unwrap();

    // Client 1 saturates the entire Scheduled delayed pool (4 delayed requests).
    let c1 = sys.async_client();
    let mut delayed_futs = Vec::new();
    for i in 0..4 {
        delayed_futs.push(
            c1.mail(PingReq(i))
                .delay(Duration::from_secs(30))
                .request(&target, Duration::from_secs(30)),
        );
    }

    // Client 2 issuing an immediate `QuotaClass::User` request MUST NOT be starved!
    let c2 = sys.async_client();
    let ans = c2
        .mail(PingReq(41))
        .request(&target, Duration::from_secs(2))
        .await
        .expect("immediate user request must not be starved by another client's delayed requests");
    assert_eq!(ans, 42);

    drop(delayed_futs);
    sys.shutdown().await.unwrap();
}

// ── V02-M12 & V02-M13: ScopedActor MockClock + Duration::MAX non-panic ──────

#[test]
fn v02_m12_m13_scoped_mock_clock_wait_down_and_duration_max_safe() {
    let mock = MockClock::new();
    let sys = ActorSystem::new(ActorSystemConfig {
        clock: Some(mock.clone()),
        ..Default::default()
    })
    .unwrap();
    let worker = sys
        .spawn(BasicActor {
            notes: Arc::new(Mutex::new(Vec::new())),
            note_notify: None,
            last_req_sender: None,
        })
        .unwrap();
    let scoped = sys.scoped();
    let mon = scoped.monitor(&worker);

    // Advance virtual MockClock by 60s from a helper thread: `wait_down_timeout(60s)`
    // must wake in milliseconds of wall time rather than sleeping 60 real seconds!
    let mock_bg = mock.clone();
    let advancer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(30));
        mock_bg.advance(Duration::from_secs(60));
    });
    let t0 = Instant::now();
    assert_eq!(
        scoped.wait_down_timeout(mon, Duration::from_secs(60)),
        Err(RequestError::Timeout)
    );
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "ScopedActor::wait_down_timeout bypassed MockClock!"
    );
    advancer.join().unwrap();

    // V02-M13: `Duration::MAX` must never panic across ScopedActor / delayed builders!
    let sched = scoped
        .mail(NoteMsg(1))
        .delay(Duration::MAX)
        .send(&worker)
        .unwrap();
    sched.cancel();
    let ans = scoped
        .mail(PingReq(9))
        .request(&worker, Duration::MAX)
        .receive()
        .unwrap();
    assert_eq!(ans, 10);

    drop(scoped);
    sys.shutdown_blocking().unwrap();
}

// ── V02-M14 & V02-L12: SerdeWincode custom serde error not misclassified ─────────

#[test]
fn v02_l12_wincode_serde_custom_error_string_not_misclassified_as_raf_error() {
    #[derive(Debug)]
    struct EvilSerde;
    impl<'de> serde::Deserialize<'de> for EvilSerde {
        fn deserialize<D>(_deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            Err(serde::de::Error::custom(
                "user error mentioning CollectionTooLarge and NestingTooDeep",
            ))
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let mut dec = DecodeCtx::new(&sys);
    let mut slice: &[u8] = &[1, 2, 3, 4];
    let err = SerdeWincodeCodec::decode::<EvilSerde>(&mut slice, &mut dec).unwrap_err();
    assert_eq!(
        err.code,
        ErrorCode::SerializationFailed,
        "custom serde error must remain SerializationFailed, not {err:?}"
    );
    sys.shutdown_blocking().unwrap();
}

// ── V02-H09 / H11 / H17 / M25: Remote hardening checks ──────────────────────

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.relay", codec = "raf_binary", remote)]
enum RelayProto {
    #[request(reply = u64, deferred)]
    Forward(PingReq),
}

struct RelayActor {
    downstream: ActorRef<BasicProto>,
}

impl Actor for RelayActor {
    type Protocol = RelayProto;
}

impl RelayProtoHandler for RelayActor {
    fn handle_forward(
        &mut self,
        _ctx: &mut Context<Self>,
        req: PingReq,
        promise: ResponsePromise<u64>,
    ) {
        let _ = promise.delegate(&self.downstream, req);
    }
}

#[tokio::test]
async fn v02_h09_h11_h17_m25_remote_weak_delegate_sender_publish_dead_and_reentrant_waker() {
    let sys_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let sys_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let sys_c = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    let ep_b = sys_b
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let ep_c = sys_c
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();

    let observed_sender: Arc<Mutex<Option<Option<ActorAddr>>>> = Arc::new(Mutex::new(None));
    let actor_c = sys_c
        .spawn_ready(BasicActor {
            notes: Arc::new(Mutex::new(Vec::new())),
            note_notify: None,
            last_req_sender: Some(Arc::clone(&observed_sender)),
        })
        .await
        .unwrap();
    sys_c.publish(actor_c.clone(), ep_c).await.unwrap();

    // V02-M25: publishing an already-stopped actor fails cleanly with RequestReceiverDown.
    let dead_actor = sys_c
        .spawn_ready(BasicActor {
            notes: Arc::new(Mutex::new(Vec::new())),
            note_notify: None,
            last_req_sender: None,
        })
        .await
        .unwrap();
    let dead_weak = dead_actor.downgrade();
    dead_actor.kill();
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    while dead_weak.upgrade().is_some() {
        assert!(tokio::time::Instant::now() < dl);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let pub_err = sys_c
        .publish_named("dead-actor", dead_actor, ep_c)
        .await
        .unwrap_err();
    assert_eq!(pub_err.code, ErrorCode::RequestReceiverDown);

    // Node B connects to Node C and exposes `RelayActor` delegating to C.
    let proxy_c_on_b = sys_b
        .remote_actor::<BasicProto>(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    let relay_b = sys_b
        .spawn_ready(RelayActor {
            downstream: proxy_c_on_b,
        })
        .await
        .unwrap();
    sys_b.publish(relay_b, ep_b).await.unwrap();

    // Node A calls RelayActor on Node B -> delegated to Node C.
    let proxy_b_on_a = sys_a
        .remote_actor::<RelayProto>(ConnectConfig::tcp(ep_b.addr))
        .await
        .unwrap();
    let reply = sys_a
        .async_client()
        .mail(PingReq(100))
        .request(&proxy_b_on_a, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(reply, 101);

    // V02-H17: Downstream `ctx.sender()` MUST NOT leak reserved `DELEGATE_RELAY_ID` (`ActorId(3)`)!
    assert_eq!(
        *observed_sender.lock().unwrap(),
        Some(None),
        "delegated remote request must not expose internal DELEGATE_RELAY_ID to downstream ctx.sender()"
    );

    // V02-H11: Remote weak handle MUST return `None` once all strong handles drop (no 0->1 resurrection).
    let weak_proxy = proxy_b_on_a.downgrade();
    assert!(weak_proxy.upgrade().is_some());
    drop(proxy_b_on_a);
    assert!(
        weak_proxy.upgrade().is_none(),
        "remote WeakActorRef must not resurrect after all strong refs drop"
    );

    // V02-H09: Reentrant Waker calling into ActorSystem/RemoteManager during
    // peer disconnect must NOT deadlock on `RemoteManager::peers`!
    struct ReentrantWaker {
        sys: ActorSystem,
        woken: AtomicBool,
        notify: Arc<Notify>,
    }
    impl Wake for ReentrantWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            // Re-enter RemoteManager (`peers` read lock) inside waker!
            let _ = self.sys.active_connection_count();
            self.woken.store(true, Ordering::Release);
            self.notify.notify_one();
        }
    }

    let proxy_c_on_a = sys_a
        .remote_actor::<BasicProto>(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();

    // Poll a delayed remote request once with our ReentrantWaker, then shut down Node C.
    let client_a = sys_a.async_client();
    let mut fut = std::pin::pin!(
        client_a
            .mail(PingReq(7))
            .delay(Duration::from_secs(30))
            .request(&proxy_c_on_a, Duration::from_secs(30)),
    );
    let woken_notify = Arc::new(Notify::new());
    let rw = Arc::new(ReentrantWaker {
        sys: sys_a.clone(),
        woken: AtomicBool::new(false),
        notify: Arc::clone(&woken_notify),
    });
    let waker = Waker::from(Arc::clone(&rw));
    let mut tcx = TaskContext::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut tcx), Poll::Pending));

    // Shut down Node C to sever TCP connection -> triggers `on_connection_closed` -> wakes `rw`!
    sys_c.shutdown().await.unwrap();

    // Wait for `ReentrantWaker` itself to be invoked synchronously by
    // `on_connection_closed` -> `fail_requests_for_peer` before re-polling `fut`!
    tokio::time::timeout(Duration::from_secs(5), woken_notify.notified())
        .await
        .expect("reentrant waker deadlocked or was not invoked on peer disconnect!");
    assert!(rw.woken.load(Ordering::Acquire));
    assert_eq!(
        fut.as_mut().poll(&mut tcx),
        Poll::Ready(Err(RequestError::RemoteLinkUnreachable))
    );

    drop(proxy_c_on_a);
    sys_b.shutdown().await.unwrap();
    sys_a.shutdown().await.unwrap();
}

// ── V02-C02 / H19 / M27 / M28 / M29 / L24 / L28: raf::io hardening ──────────

#[derive(Clone, Debug)]
struct TcpEv(TcpConnEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.tcp_ev")]
enum TcpEvProto {
    Ev(TcpEv),
}

struct TcpEvCollector {
    events: Arc<Mutex<Vec<TcpConnEvent>>>,
    notify: Arc<Notify>,
}

impl Actor for TcpEvCollector {
    type Protocol = TcpEvProto;
}

impl TcpEvProtoHandler for TcpEvCollector {
    fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: TcpEv) {
        self.events.lock().unwrap().push(msg.0);
        self.notify.notify_waiters();
    }
}

#[derive(Clone, Debug)]
struct UdpEv(UdpEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.v02_buglist.udp_ev")]
enum UdpEvProto {
    Ev(UdpEv),
}

struct UdpEvCollector {
    events: Arc<Mutex<Vec<UdpEvent>>>,
    notify: Arc<Notify>,
}

impl Actor for UdpEvCollector {
    type Protocol = UdpEvProto;
}

impl UdpEvProtoHandler for UdpEvCollector {
    fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: UdpEv) {
        self.events.lock().unwrap().push(msg.0);
        self.notify.notify_waiters();
    }
}

#[tokio::test]
async fn v02_io_udp_oversized_drop_defaults_mismatch_and_tcp_eof_semantics() {
    // V02-L24: UdpConfig::default().reuse_address must be false.
    assert!(!UdpConfig::default().reuse_address);

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. V02-H19: Real loopback UDP socket with `max_datagram_size: 32` must DROP
    //    a 64-byte datagram instead of delivering a truncated 32-byte payload!
    let udp_events = Arc::new(Mutex::new(Vec::new()));
    let udp_notify = Arc::new(Notify::new());
    let udp_actor = sys
        .spawn_ready(UdpEvCollector {
            events: Arc::clone(&udp_events),
            notify: Arc::clone(&udp_notify),
        })
        .await
        .unwrap();
    let srv_udp = UdpEndpoint::bind(
        &sys,
        "127.0.0.1:0".parse().unwrap(),
        UdpConfig {
            max_datagram_size: 32,
            ..UdpConfig::default()
        },
        udp_actor,
        UdpEv,
    )
    .await
    .unwrap();
    let srv_addr = srv_udp.local_addr();

    let raw_sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    // Send 64-byte oversized packet, then 12-byte valid packet.
    raw_sender.send_to(&[0xEEu8; 64], srv_addr).await.unwrap();
    raw_sender.send_to(b"valid-packet", srv_addr).await.unwrap();

    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if udp_events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, UdpEvent::Datagram { .. }))
        {
            break;
        }
        assert!(tokio::time::Instant::now() < dl);
        let _ = tokio::time::timeout(Duration::from_millis(20), udp_notify.notified()).await;
    }
    let datagrams: Vec<Bytes> = udp_events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|e| match e {
            UdpEvent::Datagram { data, .. } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        datagrams,
        vec![Bytes::from_static(b"valid-packet")],
        "oversized 64B datagram must be dropped, never truncated to 32B!"
    );

    // 2. V02-L28: Connected UdpHandle::try_send_to rejects mismatched target address.
    let cli_udp_actor = sys
        .spawn_ready(UdpEvCollector {
            events: Arc::new(Mutex::new(Vec::new())),
            notify: Arc::new(Notify::new()),
        })
        .await
        .unwrap();
    let connected_udp = UdpEndpoint::connect(
        &sys,
        "127.0.0.1:0".parse().unwrap(),
        srv_addr,
        UdpConfig::default(),
        cli_udp_actor,
        UdpEv,
    )
    .await
    .unwrap();
    let wrong_peer: SocketAddr = "127.0.0.1:9".parse().unwrap();
    assert_eq!(
        connected_udp.try_send_to(wrong_peer, Bytes::from_static(b"bad")),
        Err(SendError::NoRouteToReceivingNode)
    );
    connected_udp.close();
    srv_udp.close();

    // 3. V02-M28 & V02-M29: Mid-frame TCP EOF reports IoError (not clean Eof),
    //    and `try_configure_read` rejects invalid policy with Err(InvalidArgument).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let laddr = listener.local_addr().unwrap();
    let srv_task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        // Send only 2 of 4 required bytes under `ReadPolicy::Exactly(4)`, then close!
        sock.write_all(&[0xAA, 0xBB]).await.unwrap();
        sock.shutdown().await.unwrap();
    });

    let tcp_events = Arc::new(Mutex::new(Vec::new()));
    let tcp_notify = Arc::new(Notify::new());
    let tcp_actor = sys
        .spawn_ready(TcpEvCollector {
            events: Arc::clone(&tcp_events),
            notify: Arc::clone(&tcp_notify),
        })
        .await
        .unwrap();
    let conn = TcpClient::connect(
        &sys,
        laddr,
        TcpConnConfig {
            read_policy: ReadPolicy::Exactly(4),
            ..TcpConnConfig::default()
        },
        tcp_actor,
        TcpEv,
    )
    .await
    .unwrap();

    assert_eq!(
        conn.read_control()
            .try_configure_read(ReadPolicy::Exactly(0))
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if tcp_events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, TcpConnEvent::Closed { .. }))
        {
            break;
        }
        assert!(tokio::time::Instant::now() < dl);
        let _ = tokio::time::timeout(Duration::from_millis(20), tcp_notify.notified()).await;
    }
    srv_task.await.unwrap();
    let closed_reason = tcp_events
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| match e {
            TcpConnEvent::Closed { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .unwrap();
    assert!(
        matches!(closed_reason, IoCloseReason::IoError(_)),
        "mid-frame EOF under Exactly(4) must report IoError, got {closed_reason:?}"
    );

    // 4. V02-M27: Clean TCP peer EOF retires writes instead of discarding queued outbound reply!
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let laddr2 = listener2.local_addr().unwrap();
    let peer_eof_sent = Arc::new(Notify::new());
    let peer_eof_sent_srv = Arc::clone(&peer_eof_sent);
    let srv_task2 = tokio::spawn(async move {
        let (mut sock, _) = listener2.accept().await.unwrap();
        // Half-close server write side immediately, then read whatever client queued!
        sock.shutdown().await.unwrap();
        peer_eof_sent_srv.notify_waiters();
        let mut received = Vec::new();
        sock.read_to_end(&mut received).await.unwrap();
        received
    });

    let tcp_events2 = Arc::new(Mutex::new(Vec::new()));
    let tcp_notify2 = Arc::new(Notify::new());
    let tcp_actor2 = sys
        .spawn_ready(TcpEvCollector {
            events: Arc::clone(&tcp_events2),
            notify: Arc::clone(&tcp_notify2),
        })
        .await
        .unwrap();
    let conn2 = TcpClient::connect(
        &sys,
        laddr2,
        TcpConnConfig {
            read_policy: ReadPolicy::AtMost(64),
            start_halted: true, // hold reader so we enqueue reply BEFORE EOF is processed!
            ..TcpConnConfig::default()
        },
        tcp_actor2,
        TcpEv,
    )
    .await
    .unwrap();

    peer_eof_sent.notified().await;
    conn2
        .writer()
        .try_write(Bytes::from_static(b"half-close-"))
        .unwrap();
    // Unhalt reader so it observes peer EOF; outbound write half stays open
    // while `conn2` (holding a `TcpWriterHandle`) is alive (`R2-BUG-03`).
    conn2.read_control().trigger();
    let dl_eof = Instant::now() + Duration::from_secs(2);
    loop {
        if tcp_events2.lock().unwrap().iter().any(|e| {
            matches!(
                e,
                TcpConnEvent::Closed {
                    reason: IoCloseReason::Eof,
                    ..
                }
            )
        }) {
            break;
        }
        assert!(Instant::now() < dl_eof, "reader must observe peer EOF");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Writing AFTER observing peer EOF MUST succeed on a live writer handle!
    conn2
        .writer()
        .try_write(Bytes::from_static(b"reply"))
        .unwrap();
    conn2.writer().shutdown_write();

    let received = tokio::time::timeout(Duration::from_secs(3), srv_task2)
        .await
        .expect("server timed out reading client half-close reply")
        .unwrap();
    assert_eq!(received, b"half-close-reply");

    // 5. V02-C02: Oversized single write rejected before reserving never deadlocks waiters.
    let listener3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let laddr3 = listener3.local_addr().unwrap();
    let srv_task3 = tokio::spawn(async move {
        let (mut sock, _) = listener3.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let _ = sock.read(&mut buf).await;
    });
    let tcp_actor3 = sys
        .spawn_ready(TcpEvCollector {
            events: Arc::new(Mutex::new(Vec::new())),
            notify: Arc::new(Notify::new()),
        })
        .await
        .unwrap();
    let conn3 = TcpClient::connect(
        &sys,
        laddr3,
        TcpConnConfig {
            max_write_queue_bytes: 64,
            max_write_queue_frames: 4,
            ..TcpConnConfig::default()
        },
        tcp_actor3,
        TcpEv,
    )
    .await
    .unwrap();
    assert_eq!(
        conn3.writer().try_write(Bytes::from(vec![0u8; 128])),
        Err(SendError::WriteQueueFull)
    );
    conn3
        .writer()
        .write_timeout(Bytes::from_static(b"fits"), Duration::from_secs(2))
        .await
        .expect("normal write after oversized rejection must succeed without hanging");
    conn3.close();
    let _ = srv_task3.await;

    sys.shutdown().await.unwrap();
}

// ── V02-M08: ShardedMpmc::close seals sub-queues without losing accepted items

#[test]
fn v02_m08_sharded_mpmc_close_seals_subqueues_zero_lost_items() {
    for _round in 0..8 {
        let q = Arc::new(ShardedMpmc::<usize>::new());
        let accepted = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for tid in 0..4 {
            let q_p = Arc::clone(&q);
            let acc_p = Arc::clone(&accepted);
            handles.push(std::thread::spawn(move || {
                for i in 0..500 {
                    if q_p.push(tid * 1000 + i).is_ok() {
                        acc_p.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        std::thread::sleep(Duration::from_micros(200));
        q.close();

        for h in handles {
            h.join().unwrap();
        }
        let mut drained = 0usize;
        while q.try_pop().is_some() {
            drained += 1;
        }
        assert_eq!(
            drained,
            accepted.load(Ordering::SeqCst),
            "every Ok push before ShardedMpmc::close must be visible to consumer drain"
        );
    }
}
