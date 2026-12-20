#![cfg(feature = "macros")]

use std::sync::Arc;
use std::time::Duration;

use raf::{
    Actor, ActorRef, ActorSystem, BroadcastPayload, CodecId, Context, DispatchMode, ExitReason,
    HandlerDispatch, OneWayMessage, Payload, Protocol, ProtocolVersion, RequestMessage,
    ResponsePromise, VariantId, stable_protocol_id, stable_variant_id,
};

#[derive(Debug, PartialEq, Eq)]
struct Add {
    lhs: i64,
    rhs: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct DivZero;

#[derive(Debug, PartialEq, Eq)]
struct DivideSlow {
    num: i64,
    den: i64,
}

/// Deliberately NOT `Clone` to prove broadcast & one-way traits do not require `Clone`.
#[derive(Debug, PartialEq, Eq)]
struct CalcConfig {
    precision: u8,
}

#[derive(Debug, PartialEq, Eq)]
struct AuditNote(String);

#[derive(Debug, Protocol)]
#[protocol(
    name = "demo.calculator",
    version = 2,
    codec = "raf_binary",
    max_inline_size = 256
)]
enum CalculatorProtocol {
    #[request(reply = i64)]
    Add(Add),
    #[request(reply = Result<f64, DivZero>, deferred)]
    #[variant(id = 777)]
    DivideSlow(DivideSlow),
    #[broadcast]
    ConfigReload(CalcConfig),
    #[broadcast]
    Tick,
    Audit(AuditNote),
    Pair(u32, u32),
    Named {
        code: u16,
    },
    Reset,
}

#[derive(Debug, Protocol)]
enum DefaultNameProtocol {
    Ping,
    First(u32),
    Second(u32),
}

// ── Sync Actor implementing generated CalculatorProtocolHandler ──────────────

struct SyncCalculator {
    acc: i64,
    precision: u8,
    ticks: u32,
    notes: Vec<String>,
    last_pair: (u32, u32),
    last_code: u16,
    deferred_calls: u32,
}

impl Actor for SyncCalculator {
    type Protocol = CalculatorProtocol;
}

impl CalculatorProtocolHandler for SyncCalculator {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
        self.acc += msg.lhs + msg.rhs;
        self.acc
    }

    fn handle_divide_slow(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: DivideSlow,
        promise: ResponsePromise<Result<f64, DivZero>>,
    ) {
        self.deferred_calls += 1;
        if msg.den == 0 {
            promise.deliver(Err(DivZero));
        } else {
            promise.deliver(Ok(msg.num as f64 / msg.den as f64));
        }
    }

    fn handle_config_reload(&mut self, _ctx: &mut Context<Self>, msg: &CalcConfig) {
        self.precision = msg.precision;
    }

    fn handle_tick(&mut self, _ctx: &mut Context<Self>) {
        self.ticks += 1;
    }

    fn handle_audit(&mut self, _ctx: &mut Context<Self>, msg: AuditNote) {
        self.notes.push(msg.0);
    }

    fn handle_pair(&mut self, _ctx: &mut Context<Self>, arg0: u32, arg1: u32) {
        self.last_pair = (arg0, arg1);
    }

    fn handle_named(&mut self, _ctx: &mut Context<Self>, code: u16) {
        self.last_code = code;
    }

    fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
        self.acc = 0;
    }
}

// ── Native AFIT Async Protocol & Actor (ZERO async-trait!) ───────────────────

#[derive(Debug, Protocol)]
#[protocol(name = "demo.async_calc", async)]
enum AsyncCalcProtocol {
    #[request(reply = i64)]
    Add(Add),
    #[request(reply = i64, deferred)]
    DeferredAdd(DivideSlow),
    #[broadcast]
    ConfigReload(CalcConfig),
    Reset,
}

struct AsyncCalculator {
    acc: i64,
    precision: u8,
}

impl Actor for AsyncCalculator {
    type Protocol = AsyncCalcProtocol;
}

impl AsyncCalcProtocolHandler for AsyncCalculator {
    async fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
        tokio::task::yield_now().await;
        self.acc += msg.lhs + msg.rhs;
        self.acc
    }

    async fn handle_deferred_add(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: DivideSlow,
        promise: ResponsePromise<i64>,
    ) {
        tokio::task::yield_now().await;
        self.acc += msg.num + msg.den;
        promise.deliver(self.acc);
    }

    async fn handle_config_reload(&mut self, _ctx: &mut Context<Self>, msg: &CalcConfig) {
        tokio::task::yield_now().await;
        self.precision = msg.precision;
    }

    async fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
        tokio::task::yield_now().await;
        self.acc = 0;
    }
}

#[test]
fn explicit_protocol_metadata_and_const_hashing_match_runtime_hash() {
    assert_eq!(CalculatorProtocol::WIRE_NAME, "demo.calculator");
    assert_eq!(
        CalculatorProtocol::PROTOCOL_ID,
        stable_protocol_id("demo.calculator")
    );
    assert_eq!(CalculatorProtocol::PROTOCOL_VERSION, ProtocolVersion(2));
    assert_eq!(CalculatorProtocol::CODEC_ID, CodecId::RAF_BINARY);

    assert_eq!(
        <Add as RequestMessage<CalculatorProtocol>>::VARIANT_ID,
        stable_variant_id("demo.calculator", "Add")
    );
    assert_eq!(
        <DivideSlow as RequestMessage<CalculatorProtocol>>::VARIANT_ID,
        VariantId::new(777)
    );

    let add_msg: CalculatorProtocol = Add { lhs: 3, rhs: 4 }.into_protocol();
    assert_eq!(
        add_msg.variant_id(),
        <Add as RequestMessage<CalculatorProtocol>>::VARIANT_ID
    );
    assert_eq!(add_msg.variant_name(), "Add");

    let div_msg: CalculatorProtocol = DivideSlow { num: 10, den: 2 }.into_protocol();
    assert_eq!(div_msg.variant_id(), VariantId::new(777));
    assert_eq!(div_msg.variant_name(), "DivideSlow");

    let note_proto: CalculatorProtocol = AuditNote("ok".to_owned()).into();
    assert_eq!(note_proto.variant_name(), "Audit");
    let cfg_ow: CalculatorProtocol = CalcConfig { precision: 4 }.into_protocol();
    assert_eq!(cfg_ow.variant_name(), "ConfigReload");
    let shared_cfg: Arc<CalculatorProtocol> = CalcConfig { precision: 8 }.into_shared_protocol();
    assert_eq!(shared_cfg.variant_name(), "ConfigReload");
}

#[test]
fn sync_handler_dispatch_and_blocking_message_generation() {
    const { assert!(<SyncCalculator as HandlerDispatch>::IS_SYNC) };

    let mut actor = SyncCalculator {
        acc: 0,
        precision: 0,
        ticks: 0,
        notes: Vec::new(),
        last_pair: (0, 0),
        last_code: 0,
        deferred_calls: 0,
    };
    let mut ctx = Context::<SyncCalculator>::__new_test_context();

    // Request with reply_route == None must NEVER panic
    actor.dispatch_sync(
        &mut ctx,
        Payload::Owned(Add { lhs: 10, rhs: 5 }.into_protocol()),
        None,
    );
    assert_eq!(actor.acc, 15);

    // Deferred request with reply_route == None constructs safe no-op promise
    actor.dispatch_sync(
        &mut ctx,
        Payload::Owned(DivideSlow { num: 10, den: 2 }.into_protocol()),
        None,
    );
    assert_eq!(actor.deferred_calls, 1);

    // Broadcast via Owned AND Shared(Arc<P>) without Clone
    actor.dispatch_sync(
        &mut ctx,
        Payload::Owned(CalcConfig { precision: 3 }.into_protocol()),
        None,
    );
    assert_eq!(actor.precision, 3);

    let shared = CalcConfig { precision: 9 }.into_shared_protocol();
    let keep_alive = Arc::clone(&shared);
    actor.dispatch_sync(&mut ctx, Payload::Shared(shared), None);
    assert_eq!(actor.precision, 9);
    drop(keep_alive);

    actor.dispatch_sync(
        &mut ctx,
        Payload::Shared(Arc::new(CalculatorProtocol::Tick)),
        None,
    );
    assert_eq!(actor.ticks, 1);

    actor.dispatch_sync(
        &mut ctx,
        Payload::Owned(AuditNote("hi".to_owned()).into()),
        None,
    );
    assert_eq!(actor.notes, vec!["hi"]);

    actor.dispatch_sync(
        &mut ctx,
        Payload::Owned(CalculatorProtocol::Pair(7, 8)),
        None,
    );
    assert_eq!(actor.last_pair, (7, 8));

    actor.dispatch_sync(
        &mut ctx,
        Payload::Owned(CalculatorProtocol::Named { code: 42 }),
        None,
    );
    assert_eq!(actor.last_code, 42);

    actor.dispatch_sync(&mut ctx, Payload::Owned(CalculatorProtocol::Reset), None);
    assert_eq!(actor.acc, 0);

    // BlockingMessage companion enum: request carries ResponsePromise<R>, broadcast carries Shared<Inner>
    let blocking_req = CalculatorProtocol::into_blocking_message(
        Payload::Owned(Add { lhs: 2, rhs: 3 }.into_protocol()),
        None,
    );
    assert!(matches!(
        blocking_req,
        CalculatorProtocolBlockingMessage::Add(Add { lhs: 2, rhs: 3 }, _)
    ));
    assert!(matches!(
        CalculatorProtocol::into_blocking_message(
            Payload::Owned(DivideSlow { num: 8, den: 2 }.into_protocol()),
            None,
        ),
        CalculatorProtocolBlockingMessage::DivideSlow(DivideSlow { num: 8, den: 2 }, _)
    ));

    let shared_b = CalcConfig { precision: 6 }.into_shared_protocol();
    let keep = Arc::clone(&shared_b);
    let blocking_bcast = CalculatorProtocol::into_blocking_message(Payload::Shared(shared_b), None);
    match blocking_bcast {
        CalculatorProtocolBlockingMessage::ConfigReload(view) => {
            assert_eq!(view.precision, 6);
        }
        _ => panic!("expected ConfigReload blocking message"),
    }
    drop(keep);

    assert!(matches!(
        CalculatorProtocol::into_blocking_message(Payload::Owned(CalculatorProtocol::Tick), None),
        CalculatorProtocolBlockingMessage::Tick
    ));
    assert!(matches!(
        CalculatorProtocol::into_blocking_message(
            Payload::Owned(AuditNote("b".to_owned()).into()),
            None
        ),
        CalculatorProtocolBlockingMessage::Audit(AuditNote(ref s)) if s == "b"
    ));
    assert!(matches!(
        CalculatorProtocol::into_blocking_message(
            Payload::Owned(CalculatorProtocol::Pair(3, 4)),
            None
        ),
        CalculatorProtocolBlockingMessage::Pair(3, 4)
    ));
    assert!(matches!(
        CalculatorProtocol::into_blocking_message(
            Payload::Owned(CalculatorProtocol::Named { code: 11 }),
            None
        ),
        CalculatorProtocolBlockingMessage::Named { code: 11 }
    ));
    assert!(matches!(
        CalculatorProtocol::into_blocking_message(Payload::Owned(CalculatorProtocol::Reset), None),
        CalculatorProtocolBlockingMessage::Reset
    ));
}

#[tokio::test]
async fn async_afit_handler_is_send_across_tokio_spawn() {
    const { assert!(!<AsyncCalculator as HandlerDispatch>::IS_SYNC) };

    let handle = tokio::spawn(async move {
        let mut actor = AsyncCalculator {
            acc: 0,
            precision: 0,
        };
        let mut ctx = Context::<AsyncCalculator>::__new_test_context();

        actor
            .dispatch_async(
                &mut ctx,
                Payload::Owned(Add { lhs: 20, rhs: 22 }.into_protocol()),
                None,
            )
            .await;
        assert_eq!(actor.acc, 42);

        actor
            .dispatch_async(
                &mut ctx,
                Payload::Owned(DivideSlow { num: 3, den: 5 }.into_protocol()),
                None,
            )
            .await;
        assert_eq!(actor.acc, 50);

        let shared = CalcConfig { precision: 12 }.into_shared_protocol();
        actor
            .dispatch_async(&mut ctx, Payload::Shared(shared), None)
            .await;
        assert_eq!(actor.precision, 12);

        actor
            .dispatch_async(&mut ctx, Payload::Owned(AsyncCalcProtocol::Reset), None)
            .await;
        assert_eq!(actor.acc, 0);
    });

    handle.await.expect("async actor task completed");
}

#[test]
fn default_protocol_attributes_use_module_path_and_allow_duplicate_one_way_structs() {
    assert!(DefaultNameProtocol::WIRE_NAME.ends_with("::DefaultNameProtocol"));
    assert_eq!(
        DefaultNameProtocol::PROTOCOL_ID,
        stable_protocol_id(DefaultNameProtocol::WIRE_NAME)
    );
    assert_eq!(DefaultNameProtocol::PROTOCOL_VERSION, ProtocolVersion::V1);
    assert_eq!(DefaultNameProtocol::CODEC_ID, CodecId::WINCODE_SERDE);

    let p1 = DefaultNameProtocol::First(1).into_protocol();
    let p2 = DefaultNameProtocol::Second(2).into_protocol();
    assert_ne!(p1.variant_id(), p2.variant_id());
    assert_eq!(p1.variant_name(), "First");
    assert_eq!(p2.variant_name(), "Second");
    assert!(matches!(
        DefaultNameProtocol::into_blocking_message(Payload::Owned(p1), None),
        DefaultNameProtocolBlockingMessage::First(1)
    ));
    assert!(matches!(
        DefaultNameProtocol::into_blocking_message(Payload::Owned(p2), None),
        DefaultNameProtocolBlockingMessage::Second(2)
    ));
    assert!(matches!(
        DefaultNameProtocol::into_blocking_message(Payload::Owned(DefaultNameProtocol::Ping), None),
        DefaultNameProtocolBlockingMessage::Ping
    ));
    assert_eq!(
        DefaultNameProtocol::Ping.variant_id(),
        stable_variant_id(DefaultNameProtocol::WIRE_NAME, "Ping")
    );
}

// ── S37: Mixed Per-Variant Sync/Async Protocol Dispatch ──────────────────────

#[derive(Debug, PartialEq, Eq)]
struct GetTotal;

#[derive(Debug, PartialEq, Eq)]
struct AsyncRemoteAdd {
    lhs: i64,
    rhs: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct AsyncDeferredMul {
    factor: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct AsyncBump(i64);

#[derive(Debug, PartialEq, Eq)]
struct HangUntilKilled;

#[derive(Debug, Protocol)]
#[protocol(name = "demo.mixed_calc")]
enum MixedCalcProtocol {
    /// Sync one-way fast path
    SyncAdd(i64),
    /// Sync request fast path
    #[request(reply = i64)]
    GetTotal(GetTotal),
    /// Sync broadcast fast path
    #[broadcast]
    SyncConfig(CalcConfig),
    /// Async one-way
    #[variant(async)]
    AsyncBump(AsyncBump),
    /// Async unit variant with explicit wire ID
    #[variant(id = 9001, async)]
    AsyncReset,
    /// Async broadcast
    #[broadcast]
    #[variant(async)]
    AsyncTick,
    /// Async request (awaits a downstream actor via 3-way dispatch)
    #[request(reply = i64, async)]
    AsyncRemoteAdd(AsyncRemoteAdd),
    /// Async deferred request
    #[request(reply = i64, deferred, async)]
    AsyncDeferredMul(AsyncDeferredMul),
    /// Async one-way that hangs forever to verify Kill preemption
    #[variant(async)]
    HangUntilKilled(HangUntilKilled),
}

#[derive(Debug, Protocol)]
#[protocol(name = "demo.all_variant_async")]
enum AllVariantAsyncProtocol {
    #[variant(async)]
    OnlyUnit,
    #[request(reply = i64, async)]
    OnlyReq(GetTotal),
}

struct AllVariantAsyncActor;

impl Actor for AllVariantAsyncActor {
    type Protocol = AllVariantAsyncProtocol;
}

impl AllVariantAsyncProtocolHandler for AllVariantAsyncActor {
    async fn handle_only_unit(&mut self, _ctx: &mut Context<Self>) {}

    async fn handle_only_req(&mut self, _ctx: &mut Context<Self>, _msg: GetTotal) -> i64 {
        7
    }
}

struct MixedCalculator {
    total: i64,
    precision: u8,
    async_ticks: u32,
    backend: ActorRef<CalculatorProtocol>,
    hang_entered: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Actor for MixedCalculator {
    type Protocol = MixedCalcProtocol;
}

impl MixedCalcProtocolHandler for MixedCalculator {
    fn handle_sync_add(&mut self, _ctx: &mut Context<Self>, msg: i64) {
        self.total += msg;
    }

    fn handle_get_total(&mut self, _ctx: &mut Context<Self>, _msg: GetTotal) -> i64 {
        self.total
    }

    fn handle_sync_config(&mut self, _ctx: &mut Context<Self>, msg: &CalcConfig) {
        self.precision = msg.precision;
    }

    async fn handle_async_bump(&mut self, _ctx: &mut Context<Self>, msg: AsyncBump) {
        tokio::task::yield_now().await;
        self.total += msg.0;
    }

    async fn handle_async_reset(&mut self, _ctx: &mut Context<Self>) {
        tokio::task::yield_now().await;
        self.total = 0;
    }

    async fn handle_async_tick(&mut self, _ctx: &mut Context<Self>) {
        tokio::task::yield_now().await;
        self.async_ticks += 1;
    }

    async fn handle_async_remote_add(
        &mut self,
        ctx: &mut Context<Self>,
        msg: AsyncRemoteAdd,
    ) -> i64 {
        let sum = ctx
            .mail(Add {
                lhs: msg.lhs,
                rhs: msg.rhs,
            })
            .request(&self.backend, Duration::from_secs(2))
            .await
            .expect("downstream Add succeeds");
        self.total += sum;
        self.total
    }

    async fn handle_async_deferred_mul(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: AsyncDeferredMul,
        promise: ResponsePromise<i64>,
    ) {
        tokio::task::yield_now().await;
        self.total *= msg.factor;
        promise.deliver(self.total);
    }

    async fn handle_hang_until_killed(&mut self, _ctx: &mut Context<Self>, _msg: HangUntilKilled) {
        if let Some(tx) = self.hang_entered.take() {
            let _ = tx.send(());
        }
        std::future::pending::<()>().await;
    }
}

#[tokio::test]
async fn s37_mixed_protocol_dispatch_modes_routing_and_kill_preemption() {
    // Compile-time dispatch modes
    const {
        assert!(matches!(
            <SyncCalculator as HandlerDispatch>::MODE,
            DispatchMode::AllSync
        ))
    };
    const {
        assert!(matches!(
            <AsyncCalculator as HandlerDispatch>::MODE,
            DispatchMode::AllAsync
        ))
    };
    const {
        assert!(matches!(
            <AllVariantAsyncActor as HandlerDispatch>::MODE,
            DispatchMode::AllAsync
        ))
    };
    const {
        assert!(matches!(
            <MixedCalculator as HandlerDispatch>::MODE,
            DispatchMode::Mixed
        ))
    };
    const { assert!(!<MixedCalculator as HandlerDispatch>::IS_SYNC) };

    // Runtime discriminant truth table
    assert!(<AllVariantAsyncActor as HandlerDispatch>::is_async_payload(
        &Payload::Owned(AllVariantAsyncProtocol::OnlyUnit)
    ));
    assert!(!<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Owned(MixedCalcProtocol::SyncAdd(1))
    ));
    assert!(!<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Owned(GetTotal.into_protocol())
    ));
    assert!(!<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Shared(CalcConfig { precision: 2 }.into_shared_protocol())
    ));
    assert!(<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Owned(AsyncBump(1).into_protocol())
    ));
    assert!(<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Owned(MixedCalcProtocol::AsyncReset)
    ));
    assert!(<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Shared(Arc::new(MixedCalcProtocol::AsyncTick))
    ));
    assert!(<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Owned(AsyncRemoteAdd { lhs: 1, rhs: 2 }.into_protocol())
    ));
    assert!(<MixedCalculator as HandlerDispatch>::is_async_payload(
        &Payload::Owned(AsyncDeferredMul { factor: 3 }.into_protocol())
    ));
    assert_eq!(
        MixedCalcProtocol::AsyncReset.variant_id(),
        VariantId::new(9001)
    );

    // Live runtime execution: sync fast path + async 3-way request + Kill preemption
    let sys = ActorSystem::with_handle(tokio::runtime::Handle::current(), Default::default())
        .expect("start system");
    let backend = sys
        .spawn(SyncCalculator {
            acc: 0,
            precision: 0,
            ticks: 0,
            notes: Vec::new(),
            last_pair: (0, 0),
            last_code: 0,
            deferred_calls: 0,
        })
        .expect("spawn backend");

    let (hang_tx, hang_rx) = tokio::sync::oneshot::channel();
    let mixed = sys
        .spawn(MixedCalculator {
            total: 0,
            precision: 0,
            async_ticks: 0,
            backend,
            hang_entered: Some(hang_tx),
        })
        .expect("spawn mixed");

    let client = sys.async_client();
    // 1. Sync one-way + sync request + sync broadcast
    client.mail(10i64).send(&mixed).expect("sync add");
    client
        .mail(CalcConfig { precision: 5 })
        .send(&mixed)
        .expect("sync broadcast");
    let v = client
        .mail(GetTotal)
        .request(&mixed, Duration::from_secs(2))
        .await
        .expect("sync get_total");
    assert_eq!(v, 10);

    // 2. Async one-way + async broadcast + async 3-way downstream request + deferred async request
    client.mail(AsyncBump(5)).send(&mixed).expect("async bump");
    client
        .mail(MixedCalcProtocol::AsyncTick)
        .send(&mixed)
        .expect("async tick");
    let v = client
        .mail(AsyncRemoteAdd { lhs: 3, rhs: 4 })
        .request(&mixed, Duration::from_secs(2))
        .await
        .expect("async remote add");
    // backend.acc becomes 7 -> mixed.total = 10 + 5 + 7 = 22
    assert_eq!(v, 22);

    let v = client
        .mail(AsyncDeferredMul { factor: 2 })
        .request(&mixed, Duration::from_secs(2))
        .await
        .expect("async deferred mul");
    assert_eq!(v, 44);

    // 3. Async unit variant (id = 9001) resets total -> verified by sync GetTotal
    client
        .mail(MixedCalcProtocol::AsyncReset)
        .send(&mixed)
        .expect("async reset");
    let v = client
        .mail(GetTotal)
        .request(&mixed, Duration::from_secs(2))
        .await
        .expect("sync get_total after reset");
    assert_eq!(v, 0);

    // 4. Kill immediately preempts a suspended async variant!
    let watch = client.watch(&mixed);
    client
        .mail(HangUntilKilled)
        .send(&mixed)
        .expect("send hang");
    hang_rx.await.expect("entered hang handler");
    mixed.kill();
    let down = tokio::time::timeout(Duration::from_secs(2), client.wait_down(watch))
        .await
        .expect("wait_down completed in time")
        .expect("killed cleanly");
    assert_eq!(down.reason, ExitReason::Kill);

    sys.shutdown().await.expect("clean shutdown");
}
