#![cfg(feature = "macros")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use raf::{
    Actor, ActorAddr, ActorRef, ActorSystem, ActorSystemConfig, BlockingActor, BlockingCtx,
    BlockingEvent, BlockingOptions, Context, Down, Multicaster, Protocol,
};

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub struct NoteMsg(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub struct BroadcastTick(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "remote", derive(serde::Serialize, serde::Deserialize))]
pub struct PingReq(pub u32);

#[derive(Clone, Debug)]
pub struct WatchAndPipe {
    pub target: ActorRef<CovProto>,
}

#[derive(Clone, Debug)]
pub struct BroadcastFromCtx {
    pub subscriber: ActorRef<CovProto>,
    pub value: u64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.api_coverage.local")]
pub enum CovProto {
    Note(NoteMsg),
    #[broadcast]
    Tick(BroadcastTick),
    #[request(reply = u32)]
    Ping(PingReq),
    WatchAndPipe(WatchAndPipe),
    BroadcastFromCtx(BroadcastFromCtx),
}

type TickMetaLog = Arc<Mutex<Vec<(Option<ActorAddr>, Option<ActorAddr>, u64)>>>;

struct CovEventActor {
    log: Arc<Mutex<Vec<String>>>,
    observed_addr: Arc<Mutex<Option<ActorAddr>>>,
    watched_downs: Arc<Mutex<Vec<ActorAddr>>>,
    tick_meta: TickMetaLog,
}

impl Actor for CovEventActor {
    type Protocol = CovProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), raf::ActorError> {
        // Exercise `Context::self_addr` and `Context::self_weak`
        let addr = ctx.self_addr();
        let weak = ctx.self_weak();
        assert_eq!(weak.addr(), addr);
        assert!(weak.upgrade().is_some());
        *self.observed_addr.lock().unwrap() = Some(addr);
        Ok(())
    }

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, down: Down) {
        self.watched_downs.lock().unwrap().push(down.source);
    }
}

impl CovProtoHandler for CovEventActor {
    fn handle_note(&mut self, _ctx: &mut Context<Self>, msg: NoteMsg) {
        self.log.lock().unwrap().push(format!("note:{}", msg.0));
    }

    fn handle_tick(&mut self, ctx: &mut Context<Self>, msg: &BroadcastTick) {
        self.tick_meta
            .lock()
            .unwrap()
            .push((ctx.sender(), ctx.broadcaster(), msg.0));
    }

    fn handle_ping(&mut self, _ctx: &mut Context<Self>, req: PingReq) -> u32 {
        req.0 + 10
    }

    fn handle_watch_and_pipe(&mut self, ctx: &mut Context<Self>, msg: WatchAndPipe) {
        let _mid = ctx.watch(&msg.target);
        // Queue a normal note first, then pipe_to_self_urgent with High priority!
        let _ = ctx.mail(NoteMsg(1)).send(&ctx.self_ref());
        let _handle = ctx.pipe_to_self_urgent(async { 99u32 }, |res| {
            CovProto::Note(NoteMsg(res.unwrap_or(0)))
        });
    }

    fn handle_broadcast_from_ctx(&mut self, ctx: &mut Context<Self>, msg: BroadcastFromCtx) {
        let mut mc = Multicaster::<CovProto>::new();
        mc.subscribe(msg.subscriber);
        let report = mc.push_from(ctx, Arc::new(CovProto::Tick(BroadcastTick(msg.value))));
        assert_eq!(report.accepted, 1);
    }
}

struct CovBlockingActor {
    target: ActorRef<CovProto>,
    subscriber: ActorRef<CovProto>,
    observed: Arc<Mutex<(Option<ActorAddr>, Vec<ActorAddr>)>>,
}

impl BlockingActor for CovBlockingActor {
    type Protocol = CovProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        // Exercise `BlockingCtx::self_addr`, `BlockingCtx::self_weak`, `BlockingCtx::watch`,
        // and `Multicaster::push_from_blocking`.
        let addr = ctx.self_addr();
        let weak = ctx.self_weak();
        assert_eq!(weak.addr(), addr);
        assert!(weak.upgrade().is_some());
        self.observed.lock().unwrap().0 = Some(addr);

        let _mid = ctx.watch(&self.target);

        let mut mc = Multicaster::<CovProto>::new();
        mc.subscribe(self.subscriber.clone());
        let report = mc.push_from_blocking(ctx, Arc::new(CovProto::Tick(BroadcastTick(777))));
        assert_eq!(report.accepted, 1);

        // Wait for WatchedDown from watched target
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            match ctx.receive_timeout(Duration::from_millis(500)) {
                Ok(BlockingEvent::WatchedDown(down)) => {
                    self.observed.lock().unwrap().1.push(down.source);
                    break;
                }
                Ok(BlockingEvent::Message(CovProtoBlockingMessage::Ping(req, promise))) => {
                    promise.deliver(req.0 + 1);
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
    }
}

#[tokio::test]
async fn context_blocking_client_scoped_and_multicaster_public_apis() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    let log_a = Arc::new(Mutex::new(Vec::new()));
    let addr_a = Arc::new(Mutex::new(None));
    let downs_a = Arc::new(Mutex::new(Vec::new()));
    let ticks_a = Arc::new(Mutex::new(Vec::new()));

    let actor_a = sys
        .spawn_ready(CovEventActor {
            log: Arc::clone(&log_a),
            observed_addr: Arc::clone(&addr_a),
            watched_downs: Arc::clone(&downs_a),
            tick_meta: Arc::clone(&ticks_a),
        })
        .await
        .unwrap();
    assert_eq!(*addr_a.lock().unwrap(), Some(actor_a.addr()));

    let ticks_sub = Arc::new(Mutex::new(Vec::new()));
    let subscriber = sys
        .spawn_ready(CovEventActor {
            log: Arc::new(Mutex::new(Vec::new())),
            observed_addr: Arc::new(Mutex::new(None)),
            watched_downs: Arc::new(Mutex::new(Vec::new())),
            tick_meta: Arc::clone(&ticks_sub),
        })
        .await
        .unwrap();

    let target = sys
        .spawn_ready(CovEventActor {
            log: Arc::new(Mutex::new(Vec::new())),
            observed_addr: Arc::new(Mutex::new(None)),
            watched_downs: Arc::new(Mutex::new(Vec::new())),
            tick_meta: Arc::new(Mutex::new(Vec::new())),
        })
        .await
        .unwrap();

    // 1. AsyncClient::watch & Context::watch + Context::pipe_to_self_urgent + Multicaster::push_from
    let client = sys.async_client();
    let client_mid = client.watch(&target);

    client
        .mail(WatchAndPipe {
            target: target.clone(),
        })
        .send(&actor_a)
        .unwrap();
    client
        .mail(BroadcastFromCtx {
            subscriber: subscriber.clone(),
            value: 555,
        })
        .send(&actor_a)
        .unwrap();

    // 2. BlockingCtx::{self_addr, self_weak, watch} + Multicaster::push_from_blocking
    let blk_obs = Arc::new(Mutex::new((None, Vec::new())));
    let blk = sys
        .spawn_blocking(
            CovBlockingActor {
                target: target.clone(),
                subscriber: subscriber.clone(),
                observed: Arc::clone(&blk_obs),
            },
            BlockingOptions::default(),
        )
        .unwrap();

    // Wait briefly until blocking actor has registered watch and broadcast tick 777
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if ticks_sub.lock().unwrap().len() >= 2 && blk_obs.lock().unwrap().0.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 3. ScopedActor::watch on dedicated blocking thread (awaited via spawn_blocking so
    //    `#[tokio::test]`'s current_thread runtime stays free to drive actor termination!)
    let target_for_scoped = target.clone();
    let sys_for_scoped = sys.clone();
    let scoped_down = tokio::task::spawn_blocking(move || {
        let scoped = sys_for_scoped.scoped();
        let mid = scoped.watch(&target_for_scoped);
        // Kill target now so Context, BlockingCtx, AsyncClient, and ScopedActor all observe Down
        target_for_scoped.kill();
        scoped
            .wait_down_timeout(mid, Duration::from_secs(3))
            .expect("ScopedActor::watch receives Down")
    })
    .await
    .unwrap();
    assert_eq!(scoped_down.source, target.addr());

    let client_down = tokio::time::timeout(Duration::from_secs(3), client.wait_down(client_mid))
        .await
        .expect("AsyncClient::watch did not time out")
        .expect("AsyncClient::watch receives Down");
    assert_eq!(client_down.source, target.addr());

    // Sync barrier with actor_a & subscriber so queued notes and ticks finish
    assert_eq!(
        client
            .mail(PingReq(5))
            .request(&actor_a, Duration::from_secs(2))
            .await
            .unwrap(),
        15
    );
    assert_eq!(
        client
            .mail(PingReq(7))
            .request(&subscriber, Duration::from_secs(2))
            .await
            .unwrap(),
        17
    );

    // Wait until pipe_to_self_urgent (99) and Context::watch Down arrive on actor_a
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if log_a.lock().unwrap().iter().any(|s| s == "note:99")
            && !downs_a.lock().unwrap().is_empty()
            && !blk_obs.lock().unwrap().1.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert!(log_a.lock().unwrap().iter().any(|s| s == "note:99"));
    assert_eq!(*downs_a.lock().unwrap(), vec![target.addr()]);
    assert_eq!(blk_obs.lock().unwrap().0, Some(blk.addr()));
    assert_eq!(blk_obs.lock().unwrap().1, vec![target.addr()]);

    let sub_ticks = ticks_sub.lock().unwrap().clone();
    assert!(sub_ticks.contains(&(Some(actor_a.addr()), Some(actor_a.addr()), 555)));
    assert!(sub_ticks.contains(&(Some(blk.addr()), Some(blk.addr()), 777)));

    sys.shutdown().await.unwrap();
}

#[cfg(feature = "test-util")]
#[test]
fn test_util_with_config_mock_clock_and_probe_direct_methods() {
    use raf::Clock;
    use raf::test_util::TestSystem;

    let ts = TestSystem::with_config(ActorSystemConfig {
        batch_size: 16,
        ..Default::default()
    })
    .unwrap();
    let clock = ts.clock().clone();

    ts.block_on(async {
        let probe = ts.spawn_probe::<CovProto>().unwrap();
        assert!(probe.try_next_message().is_none());

        let ac = ts.system().async_client();
        ac.mail(NoteMsg(10)).send(probe.actor_ref()).unwrap();
        let m1 = probe
            .next_message(Duration::from_secs(1))
            .await
            .expect("probe next_message receives Note(10)");
        assert!(matches!(*m1.payload, CovProto::Note(NoteMsg(10))));

        // Schedule delayed messages at +20ms and +50ms via MockClock
        let base = clock.now();
        let _h1 = ac
            .mail(NoteMsg(20))
            .delay(Duration::from_millis(20))
            .send(probe.actor_ref());
        let _h2 = ac
            .mail(NoteMsg(50))
            .delay(Duration::from_millis(50))
            .send(probe.actor_ref());
        assert_eq!(clock.pending_timers(), 2);

        // trigger_due at base fires 0
        assert_eq!(clock.trigger_due(), 0);
        assert!(probe.try_next_message().is_none());

        // advance_to(+25ms) fires Note(20) only
        assert_eq!(clock.advance_to(base + Duration::from_millis(25)), 1);
        assert_eq!(clock.pending_timers(), 1);
        let m2 = probe
            .next_message(Duration::from_secs(1))
            .await
            .expect("Note(20) fired");
        assert!(matches!(*m2.payload, CovProto::Note(NoteMsg(20))));

        // advance_next jumps directly to +50ms and fires Note(50)
        let jumped = clock.advance_next().expect("advance_next sees +50ms timer");
        assert_eq!(jumped, Duration::from_millis(25));
        assert_eq!(clock.pending_timers(), 0);
        assert!(clock.advance_next().is_none());
        let m3 = probe
            .next_message(Duration::from_secs(1))
            .await
            .expect("Note(50) fired");
        assert!(matches!(*m3.payload, CovProto::Note(NoteMsg(50))));
    });

    ts.shutdown().unwrap();
}

#[cfg(feature = "remote")]
#[derive(Protocol, Clone, Debug, serde::Serialize, serde::Deserialize)]
#[protocol(name = "raf.test.api_coverage.remote_blk", remote)]
pub enum RemoteBlkProto {
    #[request(reply = u32)]
    Add(PingReq),
}

#[cfg(feature = "remote")]
struct VersionedBlkActor {
    offset: u32,
}

#[cfg(feature = "remote")]
impl BlockingActor for VersionedBlkActor {
    type Protocol = RemoteBlkProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        while let Ok(ev) = ctx.receive_timeout(Duration::from_secs(5)) {
            match ev {
                BlockingEvent::Message(RemoteBlkProtoBlockingMessage::Add(req, promise)) => {
                    promise.deliver(req.0 + self.offset);
                }
                BlockingEvent::Stop(_) => break,
                _ => {}
            }
        }
    }
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn system_replace_blocking_factory_and_tls_default_client_config() {
    use raf::{ErrorCode, ExitReason, FactoryExecution, FactoryOptions, RequestError};

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // Wrong execution kind rejected cleanly
    let bad_err = sys
        .replace_blocking_factory::<u32, VersionedBlkActor, _>(
            "blk-worker",
            |base| Ok(VersionedBlkActor { offset: base }),
            FactoryOptions {
                execution: FactoryExecution::Event,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(bad_err.code, ErrorCode::InvalidArgument);

    // Register v1 (+100), then replace_blocking_factory with v2 (+200)
    sys.register_blocking_factory::<u32, VersionedBlkActor, _>(
        "blk-worker",
        |base| Ok(VersionedBlkActor { offset: base + 100 }),
        FactoryOptions::blocking(),
    )
    .unwrap();
    sys.replace_blocking_factory::<u32, VersionedBlkActor, _>(
        "blk-worker",
        |base| Ok(VersionedBlkActor { offset: base + 200 }),
        FactoryOptions::blocking(),
    )
    .unwrap();

    // Self-node remote_spawn invokes the replaced v2 blocking factory!
    let spawned: ActorRef<RemoteBlkProto> = sys
        .remote_spawn(sys.node_id(), "blk-worker", 5u32, Duration::from_secs(3))
        .await
        .unwrap();
    let reply = sys
        .async_client()
        .mail(PingReq(7))
        .request(&spawned, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(reply, 212);
    spawned.kill();

    #[cfg(feature = "tls")]
    {
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let ca = raf::TlsCaBundle::from_pem(cert.cert.pem().as_bytes()).unwrap();
        let tls_cfg = raf::TlsClientConfig::new(ca);
        sys.set_default_tls_client_config(&tls_cfg).unwrap();
    }

    // Verify dead actor returns terminal RequestError cleanly
    let _ = ExitReason::Normal;
    let err = sys
        .async_client()
        .mail(PingReq(1))
        .request(&spawned, Duration::from_millis(100))
        .await;
    assert!(matches!(
        err,
        Err(RequestError::ReceiverDown | RequestError::Timeout)
    ));

    sys.shutdown().await.unwrap();
}
