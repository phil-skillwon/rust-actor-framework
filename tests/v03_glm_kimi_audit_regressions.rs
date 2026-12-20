#![cfg(all(
    feature = "macros",
    feature = "remote",
    feature = "io",
    feature = "test-util"
))]

//! End-to-end regression test suite verifying every confirmed bug fix from the
//! concurrent `2026-12-16-glm` and `2026-12-16-kimi` audits (`v0.3.0`).

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use raf::codec::{DecodeCtx, EncodeCtx, SerdeWincodeCodec, WireDecode, WireEncode};
use raf::io::{
    ConnId, ReadPolicy, TcpConnConfig, TcpConnEvent, TcpServer, TcpServerConfig, TcpServerEvent,
    TcpWriterHandle,
};
use raf::lockfree::MAX_MPMC_RING_CAPACITY;
use raf::prelude::*;
use raf::{
    BlockingActor, BlockingCtx, BlockingOptions, ConnectConfig, DeterministicIdentityGenerator,
    Exit, ListenConfig, MailboxPolicy, RequestMessage, VariantId, WireCodec,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// ── 1. GLM-BUG-01 / K-BUG-01 (End-to-End): UnorderedSharded + Mixed 32-Slot Boundary

#[derive(Clone, Debug)]
struct SyncInc(u64);

#[derive(Clone, Debug)]
struct AsyncAsk(u64);

#[derive(Protocol)]
#[protocol(mailbox = "unordered_sharded")]
enum MixedShardedBoundaryProto {
    Sync(SyncInc),
    #[request(reply = u64, async)]
    Ask(AsyncAsk),
}

struct MixedShardedBoundaryActor {
    seen_sync: Arc<AtomicUsize>,
    sum_sync: Arc<AtomicUsize>,
}

impl Actor for MixedShardedBoundaryActor {
    type Protocol = MixedShardedBoundaryProto;
}

impl MixedShardedBoundaryProtoHandler for MixedShardedBoundaryActor {
    fn handle_sync(&mut self, _ctx: &mut Context<Self>, msg: SyncInc) {
        self.seen_sync.fetch_add(1, Ordering::SeqCst);
        self.sum_sync.fetch_add(msg.0 as usize, Ordering::SeqCst);
    }

    async fn handle_ask(&mut self, _ctx: &mut Context<Self>, msg: AsyncAsk) -> u64 {
        tokio::task::yield_now().await;
        msg.0 + 1_000
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn glm_bug01_kimi_bug01_e2e_unordered_sharded_mixed_actor_32_slot_boundary() {
    let sys = ActorSystem::new(ActorSystemConfig {
        batch_size: 64,
        ..Default::default()
    })
    .unwrap();
    let seen_sync = Arc::new(AtomicUsize::new(0));
    let sum_sync = Arc::new(AtomicUsize::new(0));

    // Start halted? Even better: park actor in an initial `Ask(0)` while a single
    // producer thread pushes `[32 SyncInc, 1 AsyncAsk(32), 32 SyncInc]` into the
    // exact same `ShardedMpsc` subqueue, forcing `fill_normal_sync_prefix_deferred`
    // to stop at slot 0 of block 2 (`index 32`)!
    let actor = sys
        .spawn_with_options(
            MixedShardedBoundaryActor {
                seen_sync: Arc::clone(&seen_sync),
                sum_sync: Arc::clone(&sum_sync),
            },
            SpawnOptions::new().with_mailbox_policy(MailboxPolicy::UnorderedSharded),
        )
        .unwrap();

    let client = sys.async_client();
    let actor_prod = actor.clone();
    let client_prod = sys.async_client();
    let req_fut = std::thread::spawn(move || {
        for i in 1..=32u64 {
            client_prod.mail(SyncInc(i)).send(&actor_prod).unwrap();
        }
        let ask_fut = client_prod
            .mail(AsyncAsk(32))
            .request(&actor_prod, Duration::from_secs(3));
        for i in 33..=64u64 {
            client_prod.mail(SyncInc(i)).send(&actor_prod).unwrap();
        }
        ask_fut
    })
    .join()
    .unwrap();

    assert_eq!(req_fut.await.unwrap(), 1_032);
    // Flush with a trailing request to ensure items 33..=64 are processed.
    assert_eq!(
        client
            .mail(AsyncAsk(99))
            .request(&actor, Duration::from_secs(3))
            .await
            .unwrap(),
        1_099
    );
    assert_eq!(seen_sync.load(Ordering::SeqCst), 64);
    assert_eq!(sum_sync.load(Ordering::SeqCst), (64 * 65) / 2);

    drop(actor);
    sys.shutdown().await.unwrap();
}

// ── 2. GLM-BUG-05: Type-alias indirect recursion with #[wire_codec(variable_only)]

type IndirectExprBox = Box<IndirectExpr>;

#[derive(Debug, Clone, PartialEq, Eq, WireCodec)]
#[wire_codec(variable_only)]
struct IndirectCallNode {
    func: String,
    arg: IndirectExprBox,
}

#[derive(Debug, Clone, PartialEq, Eq, WireCodec)]
#[wire_codec(variable_only)]
enum IndirectExpr {
    Lit(i64),
    Call(IndirectCallNode),
}

#[derive(Debug, Clone, PartialEq, Eq, WireCodec)]
struct GenericWireWrap<T> {
    val: T,
}

#[derive(Debug, Clone, PartialEq, Eq, WireCodec)]
struct GenericTupleWrap<T>(T);

#[derive(Debug, Clone, PartialEq, Eq, WireCodec)]
enum GenericWireOpt<T> {
    Empty,
    Some(T),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, WireCodec)]
#[wire_codec(variable_only)]
enum VarOnlyUnitColor {
    Red,
    Green,
}

#[repr(align(4096))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, WireCodec)]
struct AlignedFlag(bool);

#[derive(Debug, Clone, PartialEq, Eq, WireCodec)]
enum ZstPayloadEnum {
    Empty(()),
    Text(String),
}

#[test]
fn glm_bug05_wire_codec_variable_only_breaks_type_alias_recursion_cycle() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let ast = IndirectExpr::Call(IndirectCallNode {
        func: "neg".to_owned(),
        arg: Box::new(IndirectExpr::Call(IndirectCallNode {
            func: "inc".to_owned(),
            arg: Box::new(IndirectExpr::Lit(41)),
        })),
    });

    let mut buf = BytesMut::new();
    let mut enc = EncodeCtx::new(&sys);
    ast.wire_encode(&mut buf, &mut enc).unwrap();

    let mut src: &[u8] = &buf;
    let mut dec = DecodeCtx::new(&sys);
    let roundtripped = IndirectExpr::wire_decode(&mut src, &mut dec).unwrap();
    assert_eq!(roundtripped, ast);
    assert!(src.is_empty());

    // Over-depth recursive `IndirectExpr` MUST be rejected symmetrically on encode!
    let mut deep_ast = IndirectExpr::Lit(0);
    for _ in 0..35 {
        deep_ast = IndirectExpr::Call(IndirectCallNode {
            func: "f".to_owned(),
            arg: Box::new(deep_ast),
        });
    }
    let mut deep_buf = BytesMut::new();
    let mut deep_enc = EncodeCtx::new(&sys);
    assert_eq!(
        deep_ast
            .wire_encode(&mut deep_buf, &mut deep_enc)
            .unwrap_err()
            .code,
        ErrorCode::NestingTooDeep
    );

    // Generic structs/enums with `#[derive(WireCodec)]` MUST compile & roundtrip!
    let gw = GenericWireWrap { val: 42u64 };
    let mut gbuf = BytesMut::new();
    let mut genc = EncodeCtx::new(&sys);
    gw.wire_encode(&mut gbuf, &mut genc).unwrap();
    let mut gsrc: &[u8] = &gbuf;
    let mut gdec = DecodeCtx::new(&sys);
    assert_eq!(
        GenericWireWrap::<u64>::wire_decode(&mut gsrc, &mut gdec).unwrap(),
        gw
    );

    let gt = GenericTupleWrap("hello".to_owned());
    gbuf.clear();
    let mut genc = EncodeCtx::new(&sys);
    gt.wire_encode(&mut gbuf, &mut genc).unwrap();
    let mut gsrc: &[u8] = &gbuf;
    let mut gdec = DecodeCtx::new(&sys);
    assert_eq!(
        GenericTupleWrap::<String>::wire_decode(&mut gsrc, &mut gdec).unwrap(),
        gt
    );

    let go = GenericWireOpt::Some(99i32);
    gbuf.clear();
    let mut genc = EncodeCtx::new(&sys);
    go.wire_encode(&mut gbuf, &mut genc).unwrap();
    let mut gsrc: &[u8] = &gbuf;
    let mut gdec = DecodeCtx::new(&sys);
    assert_eq!(
        GenericWireOpt::<i32>::wire_decode(&mut gsrc, &mut gdec).unwrap(),
        go
    );

    // All-unit enum annotated with `#[wire_codec(variable_only)]` MUST NOT panic with `unreachable!()`!
    let mut ubuf = BytesMut::new();
    let mut uenc = EncodeCtx::new(&sys);
    VarOnlyUnitColor::Green
        .wire_encode(&mut ubuf, &mut uenc)
        .unwrap();
    let mut usrc: &[u8] = &ubuf;
    let mut udec = DecodeCtx::new(&sys);
    assert_eq!(
        VarOnlyUnitColor::wire_decode(&mut usrc, &mut udec).unwrap(),
        VarOnlyUnitColor::Green
    );

    sys.shutdown_blocking().unwrap();
}

// ── 3. GLM-BUG-12: ControlSignal LinkedExit storm yields at batch_size ───────

#[derive(Debug, Clone)]
struct QuickPing(u32);

#[derive(Protocol)]
enum StormProto {
    Ping(QuickPing),
}

struct ChildDieImmediately;
impl Actor for ChildDieImmediately {
    type Protocol = StormProto;
    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        ctx.quit(ExitReason::Normal);
        Ok(())
    }
}
impl StormProtoHandler for ChildDieImmediately {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: QuickPing) {}
}

struct TrappingSupervisor {
    exits_seen: Arc<AtomicUsize>,
    sibling_ran_mid_storm: Arc<AtomicBool>,
    sibling_ticked: Arc<AtomicBool>,
}

impl Actor for TrappingSupervisor {
    type Protocol = StormProto;

    fn on_linked_down(&mut self, _ctx: &mut Context<Self>, _exit: Exit) {
        let prev = self.exits_seen.fetch_add(1, Ordering::SeqCst);
        if prev >= 8 && self.sibling_ticked.load(Ordering::Acquire) {
            self.sibling_ran_mid_storm.store(true, Ordering::Release);
        }
    }
}

impl StormProtoHandler for TrappingSupervisor {
    fn handle_ping(&mut self, ctx: &mut Context<Self>, msg: QuickPing) {
        let _ = msg.0;
        for _ in 0..32 {
            let _ = ctx.spawn_linked(ChildDieImmediately).unwrap();
        }
    }
}

#[test]
fn glm_bug12_linked_exit_storm_yields_at_batch_size_on_single_thread_runtime() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let cfg = ActorSystemConfig {
            batch_size: 4,
            ..Default::default()
        };
        let sys = ActorSystem::with_handle(tokio::runtime::Handle::current(), cfg).unwrap();
        let exits_seen = Arc::new(AtomicUsize::new(0));
        let sibling_ran_mid_storm = Arc::new(AtomicBool::new(false));
        let sibling_ticked = Arc::new(AtomicBool::new(false));

        let sup = sys
            .spawn(TrappingSupervisor {
                exits_seen: Arc::clone(&exits_seen),
                sibling_ran_mid_storm: Arc::clone(&sibling_ran_mid_storm),
                sibling_ticked: Arc::clone(&sibling_ticked),
            })
            .unwrap();

        let exits_poll = Arc::clone(&exits_seen);
        let ticked_clone = Arc::clone(&sibling_ticked);
        let observer = tokio::spawn(async move {
            loop {
                let n = exits_poll.load(Ordering::Acquire);
                if n > 0 && n < 32 {
                    ticked_clone.store(true, Ordering::Release);
                    break;
                }
                if n >= 32 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        });

        let client = sys.async_client();
        client.mail(QuickPing(1)).send(&sup).unwrap();

        tokio::time::timeout(Duration::from_secs(3), async {
            while exits_seen.load(Ordering::Acquire) < 32 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all 32 LinkedExit signals must be processed");
        let _ = observer.await;

        assert!(
            sibling_ran_mid_storm.load(Ordering::Acquire),
            "TrappingSupervisor must yield at batch_size=4 during 32-child LinkedExit storm"
        );
        drop(sup);
        sys.shutdown().await.unwrap();
    });
}

// ── 4. GLM-BUG-13, GLM-BUG-14, GLM-BUG-15: Symmetrical EncodeCtx & Array Stack Cap

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, WireCodec)]
struct DummyPing(u32);

#[derive(Protocol, serde::Serialize, serde::Deserialize, WireCodec)]
#[protocol(name = "raf.test.glm13.dummy", codec = "raf_binary", remote)]
enum DummyRemoteProto {
    Ping(DummyPing),
}

struct DummyRemoteActor;
impl Actor for DummyRemoteActor {
    type Protocol = DummyRemoteProto;
}
impl DummyRemoteProtoHandler for DummyRemoteActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, msg: DummyPing) {
        let _ = msg.0;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, WireCodec)]
enum DeepWireNode {
    Leaf(u32),
    Wrap(Box<DeepWireNode>),
}

#[tokio::test]
async fn glm_bug13_bug14_bug15_symmetrical_encode_limits_array_stack_cap_and_custom_error_budget() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. `GLM-BUG-13` (Depth > 32): BOTH `WireEncode` and `SerdeWincodeCodec::encode` reject 35-deep `DeepWireNode`!
    let mut deep = DeepWireNode::Leaf(7);
    for _ in 0..35 {
        deep = DeepWireNode::Wrap(Box::new(deep));
    }
    let mut dbuf = BytesMut::new();
    let mut denc = EncodeCtx::new(&sys);
    assert_eq!(
        deep.wire_encode(&mut dbuf, &mut denc).unwrap_err().code,
        ErrorCode::NestingTooDeep
    );
    let mut bdeep_buf = BytesMut::new();
    let mut bdeep_enc = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&deep, &mut bdeep_buf, &mut bdeep_enc)
            .unwrap_err()
            .code,
        ErrorCode::NestingTooDeep
    );
    assert!(bdeep_buf.is_empty());

    // 2. `GLM-BUG-13` (ZST > 4,096): BOTH `WireEncode` and `SerdeWincodeCodec::encode` reject ZST floods!
    let mut zbuf = BytesMut::new();
    let mut zenc = EncodeCtx::new(&sys);
    assert_eq!(
        [(); 5_000]
            .wire_encode(&mut zbuf, &mut zenc)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    let bzst = vec![(); 5_000];
    let mut bzbuf = BytesMut::new();
    let mut bzenc = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&bzst, &mut bzbuf, &mut bzenc)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    assert!(bzbuf.is_empty());

    // `PhantomData` & ZST enum variants also respect encode ZST budget!
    let phantom_5000: Vec<Option<std::marker::PhantomData<u8>>> =
        vec![Some(std::marker::PhantomData); 5_000];
    let mut pbuf = BytesMut::new();
    let mut penc = EncodeCtx::new(&sys);
    assert_eq!(
        phantom_5000
            .wire_encode(&mut pbuf, &mut penc)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    let zst_enum_5000: Vec<ZstPayloadEnum> =
        (0..5_000).map(|_| ZstPayloadEnum::Empty(())).collect();
    let mut zebuf = BytesMut::new();
    let mut zeenc = EncodeCtx::new(&sys);
    assert_eq!(
        zst_enum_5000
            .wire_encode(&mut zebuf, &mut zeenc)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );

    // `GLM-BUG-13` (Collection elements > 1,000,000): SerdeWincodeCodec::encode rejects 1,000,001 bytes;
    // meanwhile `[Vec<u8>; 1]` with exact 1,000,000 bytes MUST succeed symmetrically!
    let over_1m = vec![0u8; 1_000_001];
    let mut obuf = BytesMut::new();
    let mut oenc = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&over_1m, &mut obuf, &mut oenc)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    assert!(obuf.is_empty());

    let exact_1m_arr: [Vec<u8>; 1] = [vec![0x11u8; 1_000_000]];
    let mut exbuf = BytesMut::new();
    let mut exenc = EncodeCtx::new(&sys);
    exact_1m_arr.wire_encode(&mut exbuf, &mut exenc).unwrap();
    let mut exsrc: &[u8] = &exbuf;
    let mut exdec = DecodeCtx::new(&sys);
    let decoded_1m = <[Vec<u8>; 1]>::wire_decode(&mut exsrc, &mut exdec).unwrap();
    assert_eq!(decoded_1m[0].len(), 1_000_000);

    // `GLM-PERF-07` bounded preallocation: 1 MiB forged frame for 4 KiB-aligned `AlignedFlag(bool)`
    // MUST reject invalid byte 0 cleanly without triggering 4 GiB upfront OOM!
    let mut aligned_wire = Vec::with_capacity(4 + 1_000_000);
    aligned_wire.extend_from_slice(&1_000_000u32.to_le_bytes());
    aligned_wire.resize(4 + 1_000_000, 0xFFu8);
    let mut alsrc: &[u8] = &aligned_wire;
    let mut aldec = DecodeCtx::new(&sys);
    assert_eq!(
        <Vec<AlignedFlag>>::wire_decode(&mut alsrc, &mut aldec)
            .unwrap_err()
            .code,
        ErrorCode::SerializationFailed
    );

    // 3. `GLM-BUG-13` (> 256 embedded `ActorRef`s in a single frame): rejected on BOTH
    //    `WireEncode` AND `SerdeWincodeCodec::encode` with `ErrorCode::CollectionTooLarge`!
    let ep = sys
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let actor = sys.spawn(DummyRemoteActor).unwrap();
    sys.publish_named("glm13-dummy", actor.clone(), ep)
        .await
        .unwrap();

    let refs_257: Vec<ActorRef<DummyRemoteProto>> = (0..257).map(|_| actor.clone()).collect();
    let mut rbuf = BytesMut::new();
    let mut renc = EncodeCtx::new(&sys);
    assert_eq!(
        refs_257.wire_encode(&mut rbuf, &mut renc).unwrap_err().code,
        ErrorCode::CollectionTooLarge
    );

    let mut bbuf = BytesMut::new();
    let mut benc = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&refs_257, &mut bbuf, &mut benc)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );

    // 4. `GLM-BUG-14`: `[u64; 33_000]` (264 KiB > 256 KiB inline array stack cap) rejected
    //    cleanly standalone, inside a tuple, AND inside a `#[derive(WireCodec)]` struct without
    //    bypassing `check_inline_array_stack_bytes`, while `[u64; 4_096]` (32 KiB) round-trips
    //    via heap-backed `try_build_array`! Run in a dedicated 8 MiB sync thread so debug async
    //    future state machines never copy 264 KiB temporaries onto a 2 MiB worker stack.
    #[derive(Debug, WireCodec)]
    struct EnclosedBigArr {
        tag: u8,
        arr: [u64; 33_000],
    }
    let sys_arr = sys.clone();
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let big_box: Box<[u64; 33_000]> =
                vec![7u64; 33_000].into_boxed_slice().try_into().unwrap();
            let mut abuf = BytesMut::new();
            let mut aenc = EncodeCtx::new(&sys_arr);
            assert_eq!(
                (*big_box)
                    .wire_encode(&mut abuf, &mut aenc)
                    .unwrap_err()
                    .code,
                ErrorCode::CollectionTooLarge
            );

            let enclosed_tuple: Box<([u64; 33_000],)> = Box::new((*big_box,));
            let mut ebuf = BytesMut::new();
            let mut eenc = EncodeCtx::new(&sys_arr);
            assert_eq!(
                enclosed_tuple
                    .wire_encode(&mut ebuf, &mut eenc)
                    .unwrap_err()
                    .code,
                ErrorCode::CollectionTooLarge
            );

            let enclosed_struct = Box::new(EnclosedBigArr {
                tag: 1,
                arr: *big_box,
            });
            let mut sbuf = BytesMut::new();
            let mut senc = EncodeCtx::new(&sys_arr);
            assert_eq!(
                enclosed_struct
                    .wire_encode(&mut sbuf, &mut senc)
                    .unwrap_err()
                    .code,
                ErrorCode::CollectionTooLarge
            );

            let raw_264k = vec![0u8; 33_000 * 8 + 1];
            let mut asrc: &[u8] = &raw_264k;
            let mut adec = DecodeCtx::new(&sys_arr);
            assert_eq!(
                <Box<[u64; 33_000]>>::wire_decode(&mut asrc, &mut adec)
                    .unwrap_err()
                    .code,
                ErrorCode::CollectionTooLarge
            );
            let mut ssrc: &[u8] = &raw_264k;
            let mut sdec = DecodeCtx::new(&sys_arr);
            assert_eq!(
                <Box<EnclosedBigArr>>::wire_decode(&mut ssrc, &mut sdec)
                    .unwrap_err()
                    .code,
                ErrorCode::CollectionTooLarge
            );
        })
        .unwrap()
        .join()
        .unwrap();

    let med_arr: Box<[u64; 4_096]> = (0..4_096u64)
        .collect::<Vec<_>>()
        .into_boxed_slice()
        .try_into()
        .unwrap();
    let mut mbuf = BytesMut::new();
    let mut menc = EncodeCtx::new(&sys);
    med_arr.wire_encode(&mut mbuf, &mut menc).unwrap();
    let mut msrc: &[u8] = &mbuf;
    let mut mdec = DecodeCtx::new(&sys);
    let mdecoded = <Box<[u64; 4_096]>>::wire_decode(&mut msrc, &mut mdec).unwrap();
    assert_eq!(mdecoded[4_095], 4_095);

    // 5. `GLM-BUG-15`: `ActorError` with `ErrorCode::Custom` (5B code + 1B Some + 4B len + 2B msg = 12B)
    //    rejected up-front by `check_and_reserve` when `max_frame_size == 10` (0 partial bytes written!).
    let sys_10 = ActorSystem::new(ActorSystemConfig {
        max_frame_size: 10,
        ..Default::default()
    })
    .unwrap();
    let custom_err = ActorError::with_message(
        ErrorCode::Custom {
            domain: 3,
            code: 99,
        },
        "hi",
    );
    let mut cbuf = BytesMut::new();
    let mut cenc = EncodeCtx::new(&sys_10);
    assert_eq!(
        custom_err
            .wire_encode(&mut cbuf, &mut cenc)
            .unwrap_err()
            .code,
        ErrorCode::FrameTooLarge
    );
    assert!(
        cbuf.is_empty(),
        "upfront check_and_reserve must reject before mutating buffer"
    );

    drop(actor);
    sys_10.shutdown().await.unwrap();
    sys.shutdown().await.unwrap();
}

// ── 5. GLM-BUG-18, GLM-BUG-19 & K-BUG-02: Routed Oversize, ProxyUnwatch Race & Internal Quota

#[derive(Debug, Clone, WireCodec)]
struct BlobTell(Bytes);

#[derive(Debug, Clone, WireCodec)]
struct SlowReq(u64);

#[derive(Protocol, WireCodec)]
#[protocol(name = "raf.test.glm18.routed", codec = "raf_binary", remote)]
enum RoutedTestProto {
    Blob(BlobTell),
    #[request(reply = u64, deferred)]
    Slow(SlowReq),
}

struct RoutedTargetActor {
    park_arrived: Arc<tokio::sync::Notify>,
    parked: Option<(u64, raf::ResponsePromise<u64>)>,
}
impl Actor for RoutedTargetActor {
    type Protocol = RoutedTestProto;
}
impl RoutedTestProtoHandler for RoutedTargetActor {
    fn handle_blob(&mut self, _ctx: &mut Context<Self>, msg: BlobTell) {
        if msg.0.as_ref() == b"RELEASE"
            && let Some((v, p)) = self.parked.take()
        {
            p.deliver(v + 1);
        }
    }
    fn handle_slow(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: SlowReq,
        promise: raf::ResponsePromise<u64>,
    ) {
        if msg.0 == 777 {
            self.parked = Some((msg.0, promise));
            self.park_arrived.notify_one();
        } else {
            promise.deliver(msg.0 + 1);
        }
    }
}

struct RelayDelegator {
    target_c: ActorRef<RoutedTestProto>,
}
impl Actor for RelayDelegator {
    type Protocol = RoutedTestProto;
}
impl RoutedTestProtoHandler for RelayDelegator {
    fn handle_blob(&mut self, _ctx: &mut Context<Self>, _msg: BlobTell) {}
    fn handle_slow(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: SlowReq,
        promise: raf::ResponsePromise<u64>,
    ) {
        let _ = promise.delegate(&self.target_c, SlowReq(msg.0));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn glm_bug18_bug19_and_kimi_bug02_oversized_routed_send_fast_fail_and_internal_quota() {
    let make_cfg = |nid: u64, nonce: u64| ActorSystemConfig {
        node_id_generator: Some(DeterministicIdentityGenerator::new(nid, nonce).into_arc()),
        allow_indirect_routing: true,
        max_frame_size: 2_048,
        max_write_queue_bytes: 64 * 1024,
        ..Default::default()
    };

    let sys_a = ActorSystem::new(make_cfg(8101, 81010)).unwrap();
    let sys_b = ActorSystem::new(make_cfg(8102, 81020)).unwrap();
    let sys_c = ActorSystem::new(make_cfg(8103, 81030)).unwrap();

    let ep_b = sys_b
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();
    let ep_c = sys_c
        .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
        .await
        .unwrap();

    sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
    sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();

    sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
    sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

    let park_arrived = Arc::new(tokio::sync::Notify::new());
    let target_c = sys_c
        .spawn(RoutedTargetActor {
            park_arrived: Arc::clone(&park_arrived),
            parked: None,
        })
        .unwrap();
    sys_c
        .publish_named("c-target", target_c.clone(), ep_c)
        .await
        .unwrap();

    let proxy_ac: ActorRef<RoutedTestProto> = sys_a
        .remote_lookup(sys_c.node_id(), "c-target")
        .await
        .unwrap();

    // `GLM-BUG-18`: Payload of 1,980 bytes fits inside inner `OneWay` frame (<= 2,048 B),
    // so `encode_envelope_to_wire` succeeds, while `+ 23 B` routed envelope exceeds
    // `max_frame_size` (2,048 B). Both `send_async` and `send_blocking_timeout` MUST
    // fail immediately with `Err(SendError::WriteQueueFull)` instead of hanging forever!
    let client_a = sys_a.async_client();
    let border_payload = Bytes::from(vec![0xABu8; 1_980]);
    let async_res = tokio::time::timeout(
        Duration::from_millis(500),
        client_a
            .mail(BlobTell(border_payload.clone()))
            .send_async(&proxy_ac),
    )
    .await
    .expect("GLM-BUG-18: oversized routed send_async must not hang");
    assert_eq!(async_res, Err(SendError::WriteQueueFull));

    let sys_a_blk = sys_a.clone();
    let proxy_clone = proxy_ac.clone();
    let blk_res = tokio::task::spawn_blocking(move || {
        let scoped_a = sys_a_blk.scoped();
        scoped_a
            .mail(BlobTell(border_payload))
            .send_blocking_timeout(&proxy_clone, Duration::from_secs(5))
    })
    .await
    .unwrap();
    assert_eq!(blk_res, Err(SendError::WriteQueueFull));

    // `K-BUG-02`: Cross-node `delegate` relay acquires `InternalQuotaPermit` (live snapshot >= 1
    // while in-flight), enforces `max_system_pending_requests`, and releases cleanly to 0!
    let c_on_b: ActorRef<RoutedTestProto> = sys_b
        .remote_lookup(sys_c.node_id(), "c-target")
        .await
        .unwrap();
    let delegator_b = sys_b.spawn(RelayDelegator { target_c: c_on_b }).unwrap();
    sys_b
        .publish_named("b-delegator", delegator_b.clone(), ep_b)
        .await
        .unwrap();
    let proxy_ab: ActorRef<RoutedTestProto> = sys_a
        .remote_lookup(sys_b.node_id(), "b-delegator")
        .await
        .unwrap();

    let in_flight_req = client_a
        .mail(SlowReq(777))
        .request(&proxy_ab, Duration::from_secs(5));
    park_arrived.notified().await;
    assert!(
        sys_b.snapshot().in_flight_internal_requests >= 1,
        "K-BUG-02: DelegationRelayTable must report in_flight_internal_requests >= 1 while relay is in flight"
    );
    client_a
        .mail(BlobTell(Bytes::from_static(b"RELEASE")))
        .send(&proxy_ac)
        .unwrap();
    assert_eq!(in_flight_req.await.unwrap(), 778);
    assert_eq!(
        sys_a.snapshot().in_flight_internal_requests,
        0,
        "SystemServiceClient internal quota permit must release to 0 on completion"
    );
    assert_eq!(
        sys_b.snapshot().in_flight_internal_requests,
        0,
        "DelegationRelayTable internal quota permit must release to 0 on completion"
    );

    // Also verify `SystemServiceClient` (`remote_spawn`) acquires `InternalQuotaPermit` live
    // (isolated from saturated `QuotaClass::User`, observable in `in_flight_internal_requests`,
    // and released cleanly to 0 on completion; hard cap exhaustion is verified in
    // `request::pending::tests::k_bug02_internal_quota_permit_enforces_cap_and_releases_on_drop`)!
    struct SlowStartActor {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    impl Actor for SlowStartActor {
        type Protocol = RoutedTestProto;
        async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }
    impl RoutedTestProtoHandler for SlowStartActor {
        fn handle_blob(&mut self, _ctx: &mut Context<Self>, _msg: BlobTell) {}
        fn handle_slow(
            &mut self,
            _ctx: &mut Context<Self>,
            msg: SlowReq,
            promise: raf::ResponsePromise<u64>,
        ) {
            promise.deliver(msg.0);
        }
    }

    let spawn_started = Arc::new(tokio::sync::Notify::new());
    let spawn_release = Arc::new(tokio::sync::Notify::new());
    let s_started = Arc::clone(&spawn_started);
    let s_release = Arc::clone(&spawn_release);
    sys_c
        .register_factory(
            "kbug02-slow-start",
            move |_args: ()| {
                Ok(SlowStartActor {
                    started: Arc::clone(&s_started),
                    release: Arc::clone(&s_release),
                })
            },
            raf::FactoryOptions::default(),
        )
        .unwrap();

    let sys_cap = ActorSystem::new(ActorSystemConfig {
        node_id_generator: Some(DeterministicIdentityGenerator::new(8104, 81040).into_arc()),
        max_system_pending_requests: 1,
        ..Default::default()
    })
    .unwrap();
    sys_cap
        .connect(ConnectConfig::tcp(ep_c.addr))
        .await
        .unwrap();
    let cap_proxy_c: ActorRef<RoutedTestProto> = sys_cap
        .remote_lookup(sys_c.node_id(), "c-target")
        .await
        .unwrap();
    let cap_client = sys_cap.async_client();
    // Saturate the User quota (limit = 1): a second User request fails with TooManyPendingRequests,
    // while Internal `remote_spawn` remains isolated and increments `in_flight_internal_requests`!
    let held_req = cap_client
        .mail(SlowReq(777))
        .request(&cap_proxy_c, Duration::from_secs(5));
    park_arrived.notified().await;
    assert_eq!(
        cap_client
            .mail(SlowReq(1))
            .request(&cap_proxy_c, Duration::from_secs(1))
            .await
            .unwrap_err(),
        RequestError::TooManyPendingRequests
    );

    let sys_cap_spawn = sys_cap.clone();
    let target_nid = sys_c.node_id();
    let spawn_task = tokio::spawn(async move {
        sys_cap_spawn
            .remote_spawn::<(), RoutedTestProto>(
                target_nid,
                "kbug02-slow-start",
                (),
                Duration::from_secs(5),
            )
            .await
    });
    spawn_started.notified().await;
    assert_eq!(
        sys_cap.snapshot().in_flight_internal_requests,
        1,
        "K-BUG-02: SystemServiceClient must report in_flight_internal_requests == 1 while remote_spawn is in flight"
    );
    spawn_release.notify_one();
    let spawned_ref = spawn_task.await.unwrap().unwrap();
    assert_eq!(
        sys_cap.snapshot().in_flight_internal_requests,
        0,
        "K-BUG-02: SystemServiceClient permit must release to 0 on completion"
    );
    drop(spawned_ref);
    cap_client
        .mail(BlobTell(Bytes::from_static(b"RELEASE")))
        .send(&cap_proxy_c)
        .unwrap();
    assert_eq!(held_req.await.unwrap(), 778);
    drop(cap_proxy_c);
    sys_cap.shutdown().await.unwrap();

    // `GLM-BUG-19`: Rapid drop + recreate of routed proxy (`deferred_unwatch` path)
    // preserves remote watcher so `unpublish_named` still fires `ActorUnpublished`!
    drop(proxy_ac);
    let proxy_ac_recreated: ActorRef<RoutedTestProto> = sys_a
        .remote_lookup(sys_c.node_id(), "c-target")
        .await
        .unwrap();
    let mid = client_a.monitor(&proxy_ac_recreated);
    sys_c.unpublish_named("c-target").unwrap();
    let down = tokio::time::timeout(Duration::from_secs(3), client_a.wait_down(mid))
        .await
        .expect("recreated routed proxy must still receive ActorUnpublished Down")
        .unwrap();
    assert!(matches!(
        down.reason,
        ExitReason::Failed(ref e) if e.code == ErrorCode::ActorUnpublished
    ));

    drop(proxy_ac_recreated);
    drop(proxy_ab);
    drop(delegator_b);
    drop(target_c);
    sys_a.shutdown().await.unwrap();
    sys_b.shutdown().await.unwrap();
    sys_c.shutdown().await.unwrap();
}

// ── 6. GLM-BUG-21 & GLM-BUG-22: TCP Local Exit Final Write Flush & Slow EOF Drain

#[derive(Clone, Debug)]
struct SrvEv(TcpServerEvent);

#[derive(Protocol)]
enum IoBrokerProto {
    Ev(SrvEv),
}

struct WriteThenImmediateQuitBroker {
    writers: HashMap<ConnId, TcpWriterHandle>,
}

impl Actor for WriteThenImmediateQuitBroker {
    type Protocol = IoBrokerProto;
}

impl IoBrokerProtoHandler for WriteThenImmediateQuitBroker {
    fn handle_ev(&mut self, ctx: &mut Context<Self>, msg: SrvEv) {
        match msg.0 {
            TcpServerEvent::NewConnection {
                conn_id, writer, ..
            } => {
                self.writers.insert(conn_id, writer);
            }
            TcpServerEvent::Data { conn_id, data } => {
                if data.as_ref() == b"PING"
                    && let Some(writer) = self.writers.get(&conn_id)
                {
                    // Queue 2 MiB (larger than Linux loopback `SO_SNDBUF`) so bytes remain
                    // queued in RAF's `write_queue` when the broker calls `ctx.quit(Normal)`.
                    for _ in 0..512 {
                        writer
                            .try_write(Bytes::from_static(&[0x5Au8; 4096]))
                            .unwrap();
                    }
                    // Quit immediately (`ExitReason::Normal`) right after queuing 2 MiB!
                    ctx.quit(ExitReason::Normal);
                }
            }
            _ => {}
        }
    }
}

struct HalfCloseLargeReplyBroker {
    writers: HashMap<ConnId, TcpWriterHandle>,
}

impl Actor for HalfCloseLargeReplyBroker {
    type Protocol = IoBrokerProto;
}

impl IoBrokerProtoHandler for HalfCloseLargeReplyBroker {
    fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: SrvEv) {
        match msg.0 {
            TcpServerEvent::NewConnection {
                conn_id, writer, ..
            } => {
                self.writers.insert(conn_id, writer);
            }
            TcpServerEvent::Data { conn_id, data } => {
                if data.as_ref() == b"GET"
                    && let Some(writer) = self.writers.remove(&conn_id)
                {
                    // Queue 6 MiB in 64 KiB chunks so server writes span > 2.2s even with
                    // Linux loopback kernel buffers, AND call `shutdown_write()` right away!
                    for _ in 0..96 {
                        writer
                            .try_write(Bytes::from(vec![0x3Cu8; 64 * 1024]))
                            .unwrap();
                    }
                    writer.shutdown_write();
                }
            }
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn glm_bug21_and_bug22_tcp_local_exit_flush_and_slow_peer_eof_progress() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // Part A (`GLM-BUG-21`): `ctx.quit(Normal)` right after queuing 2 MiB flushes ALL 2,097,152 bytes!
    let srv_actor = sys
        .spawn(WriteThenImmediateQuitBroker {
            writers: HashMap::new(),
        })
        .unwrap();
    let srv_addr_id = srv_actor.addr();
    let broker_cfg = TcpServerConfig {
        conn: TcpConnConfig {
            max_write_queue_frames: 1_024,
            max_write_queue_bytes: 4 * 1024 * 1024,
            ..Default::default()
        },
        ..Default::default()
    };
    let server = TcpServer::bind_broker(&sys, broker_cfg, srv_actor, SrvEv)
        .await
        .unwrap();
    let addr = server.local_addr();

    let mut cli = tokio::net::TcpStream::connect(addr).await.unwrap();
    cli.write_all(b"PING").await.unwrap();
    // Wait until the broker actor has actually exited BEFORE draining the socket so
    // any premature hard close on broker exit would immediately truncate the 2 MiB!
    sys.wait_actor_done(srv_addr_id).await;
    let mut received = Vec::new();
    cli.read_to_end(&mut received).await.unwrap();
    assert_eq!(
        received.len(),
        512 * 4096,
        "GLM-BUG-21: queued 2 MiB final response before ctx.quit(Normal) must flush completely"
    );
    server.close();

    // Part B (`GLM-BUG-22`): Client sends `[GET][FIN]` and reads 6 MiB slowly across
    // > 2.2 seconds AFTER server called `writer.shutdown_write()`; writer MUST slide
    // its stall timer on forward progress instead of aborting at the 2.0s mark!
    let slow_actor = sys
        .spawn(HalfCloseLargeReplyBroker {
            writers: HashMap::new(),
        })
        .unwrap();
    let slow_cfg = TcpServerConfig {
        conn: TcpConnConfig {
            read_policy: ReadPolicy::Exactly(3),
            max_write_queue_frames: 256,
            max_write_queue_bytes: 8 * 1024 * 1024,
            ..Default::default()
        },
        ..Default::default()
    };
    let slow_srv = TcpServer::bind_broker(&sys, slow_cfg, slow_actor, SrvEv)
        .await
        .unwrap();

    let std_sock = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    let _ = std_sock.set_recv_buffer_size(16 * 1024);
    std_sock.set_nonblocking(true).unwrap();
    let _ = std_sock.connect(&slow_srv.local_addr().into());
    let mut slow_cli = tokio::net::TcpStream::from_std(std_sock.into()).unwrap();
    let _ = slow_cli.writable().await;
    slow_cli.write_all(b"GET").await.unwrap();
    slow_cli.shutdown().await.unwrap(); // peer EOF (`FIN`)!

    let t_start = std::time::Instant::now();
    let mut total = 0usize;
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        let n = slow_cli.read(&mut chunk).await.unwrap();
        if n == 0 {
            break;
        }
        total += n;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        t_start.elapsed() >= Duration::from_millis(2_200),
        "slow drain test must span past the 2.0s IO_SHUTDOWN_DRAIN_GRACE boundary"
    );
    assert_eq!(
        total,
        96 * 64 * 1024,
        "GLM-BUG-22: active slow reader making forward progress after FIN + shutdown_write() must receive full 6 MiB"
    );

    slow_srv.close();
    let _ = std::mem::size_of::<TcpConnEvent>();
    sys.shutdown().await.unwrap();
}

// ── 7. GLM-BUG-23..30: Companion Kill, Zero NodeId, Capacities, MockClock, Panic Rollback

#[derive(Debug, Clone)]
struct PanicConvertReq;

#[derive(Debug, Clone)]
struct NormalReq(u32);

#[derive(Protocol)]
enum EdgeProto {
    #[request(reply = u32)]
    Ask(NormalReq),
}

impl RequestMessage<EdgeProto> for PanicConvertReq {
    type Reply = u32;
    const VARIANT_ID: VariantId = <NormalReq as RequestMessage<EdgeProto>>::VARIANT_ID;
    fn into_protocol(self) -> EdgeProto {
        panic!("intentional panic inside RequestMessage::into_protocol");
    }
}

struct EdgeWorker;
impl Actor for EdgeWorker {
    type Protocol = EdgeProto;
}
impl EdgeProtoHandler for EdgeWorker {
    fn handle_ask(&mut self, _ctx: &mut Context<Self>, msg: NormalReq) -> u32 {
        msg.0 + 1
    }
}

#[derive(Debug, Clone)]
struct EdgeTell;

#[derive(Protocol)]
enum TellOnlyProto {
    Tell(EdgeTell),
}

struct TellSink;
impl Actor for TellSink {
    type Protocol = TellOnlyProto;
}
impl TellOnlyProtoHandler for TellSink {
    fn handle_tell(&mut self, _ctx: &mut Context<Self>, _msg: EdgeTell) {}
}

struct BlockingSendCheckActor {
    sink: ActorRef<TellOnlyProto>,
    before_close: Option<Result<(), SendError>>,
    tx: std::sync::mpsc::Sender<(Result<(), SendError>, Result<(), SendError>)>,
}

impl BlockingActor for BlockingSendCheckActor {
    type Protocol = TellOnlyProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        self.before_close = Some(
            ctx.mail(EdgeTell)
                .send_blocking_timeout(&self.sink, Duration::from_secs(1)),
        );
        // Returning from `run` triggers `begin_unified_exit`, which marks THIS blocking
        // endpoint closed (`header.mark_closed()`) while `ActorSystem` remains alive.
    }

    fn on_exit(&mut self, ctx: &mut BlockingCtx<Self>, _reason: ExitReason) {
        // Inside `on_exit`, `is_endpoint_closed() == true` while `sys.is_fully_shutdown() == false`:
        // `GLM-BUG-30` MUST return `SendError::ActorStopped` rather than `SendError::SystemShutdown`!
        let after_close = ctx
            .mail(EdgeTell)
            .send_blocking_timeout(&self.sink, Duration::from_secs(1));
        let _ = self
            .tx
            .send((self.before_close.take().unwrap(), after_close));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn glm_bug23_to_bug30_lifecycle_config_mock_clock_and_panic_rollback() {
    // 1. `GLM-BUG-24`: Zero `NodeId` or zero `InstanceNonce` rejected by `ActorSystem::new`!
    let Err(err_nid0) = ActorSystem::new(ActorSystemConfig {
        node_id_generator: Some(DeterministicIdentityGenerator::new(0, 10).into_arc()),
        ..Default::default()
    }) else {
        panic!("NodeId(0) must be rejected");
    };
    assert_eq!(err_nid0.code, ErrorCode::InvalidArgument);

    let Err(err_nonce0) = ActorSystem::new(ActorSystemConfig {
        node_id_generator: Some(DeterministicIdentityGenerator::new(10, 0).into_arc()),
        ..Default::default()
    }) else {
        panic!("InstanceNonce(0) must be rejected");
    };
    assert_eq!(err_nonce0.code, ErrorCode::InvalidArgument);

    // 2. `GLM-BUG-25`: `mailbox_capacity > MAX_MPMC_RING_CAPACITY` rejected across all configs!
    let over = MAX_MPMC_RING_CAPACITY + 1;
    assert_eq!(
        ActorSystemConfig {
            default_mailbox_capacity: Some(over),
            ..Default::default()
        }
        .validate()
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        SpawnOptions::default()
            .with_mailbox_capacity(usize::MAX)
            .validate()
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        BlockingOptions::default()
            .with_mailbox_capacity(usize::MAX)
            .validate()
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 3. `GLM-BUG-26`: `ListenConfig::with_advertised_addr` with `port == 0` rejected!
    let bad_listen = ListenConfig::tcp("127.0.0.1:0".parse().unwrap())
        .with_advertised_addr("127.0.0.1:0".parse().unwrap());
    assert_eq!(
        bad_listen.validate().unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 4. `GLM-BUG-27`: `MockClock::advance(Duration::MAX)` never panics, fires due timers,
    //    AND strictly advances virtual time even when the timer heap is empty!
    {
        use raf::Clock;
        use raf::test_util::MockClock;
        let clock = MockClock::new();
        let t0 = clock.now();
        assert_eq!(clock.advance(Duration::MAX), 0);
        assert!(
            clock.now() > t0,
            "GLM-BUG-27: advance(Duration::MAX) on empty heap must still advance virtual time"
        );
        let fired = Arc::new(AtomicBool::new(false));
        let fired_cb = Arc::clone(&fired);
        let _sched = clock.schedule(
            clock.now() + Duration::from_secs(60),
            Box::new(move || {
                fired_cb.store(true, Ordering::SeqCst);
            }),
        );
        assert_eq!(clock.advance(Duration::MAX), 1);
        assert!(fired.load(Ordering::SeqCst));
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 5. `GLM-BUG-23`: `ActorCompanion` killed via `actor_ref.kill()` before `Drop`
    //    propagates `ExitReason::Kill` to monitors instead of `ExitReason::Normal`!
    let (comp_ref, comp) = sys.spawn_companion::<TellOnlyProto>(None).unwrap();
    let client = sys.async_client();
    let mid = client.monitor(&comp_ref);
    comp_ref.kill();
    drop(comp);
    let down = client.wait_down(mid).await.unwrap();
    assert_eq!(down.reason, ExitReason::Kill);

    // 6. `GLM-BUG-29`: Panicking `RequestMessage::into_protocol()` rolls back allocated
    //    `PendingTable` / `AsyncClient` slots (`active_pending_requests() == 0`)!
    let worker = sys.spawn(EdgeWorker).unwrap();
    let unwind_client = catch_unwind(AssertUnwindSafe(|| {
        std::mem::drop(
            client
                .mail(PanicConvertReq)
                .request(&worker, Duration::from_secs(1)),
        );
    }));
    assert!(unwind_client.is_err());
    assert_eq!(
        sys.active_pending_requests(),
        0,
        "AsyncClient pending request slot must roll back when into_protocol() panics"
    );

    let scoped = sys.scoped();
    let unwind_scoped = catch_unwind(AssertUnwindSafe(|| {
        let _ = scoped
            .mail(PanicConvertReq)
            .request(&worker, Duration::from_secs(1));
    }));
    assert!(unwind_scoped.is_err());
    assert_eq!(
        sys.active_pending_requests(),
        0,
        "ScopedActor PendingTable slot must roll back when into_protocol() panics"
    );
    drop(scoped);

    let sink = sys.spawn(TellSink).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let _blk = sys
        .spawn_blocking(
            BlockingSendCheckActor {
                sink,
                before_close: None,
                tx,
            },
            BlockingOptions::default(),
        )
        .unwrap();
    let (before_close, after_close) = rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(before_close, Ok(()));
    assert_eq!(after_close, Err(SendError::ActorStopped));

    // 7. `GLM-BUG-28`: `sys.async_client()` after `sys.shutdown().await` leaves 0 entries in
    //    `EndpointDirectory` and spawns no orphaned router task!
    drop(worker);
    sys.shutdown().await.unwrap();
    let dir_before = sys.endpoint_directory_len();
    let dead_client = sys.async_client();
    assert_eq!(
        sys.endpoint_directory_len(),
        dir_before,
        "AsyncClient created on shutdown ActorSystem must not leak into EndpointDirectory"
    );
    drop(dead_client);
}
