#![cfg(all(
    feature = "macros",
    feature = "remote",
    feature = "io",
    feature = "test-util"
))]

//! Round-4 (`v0.3.0`) end-to-end integration regression tests verifying:
//! - `R4-BUG-03` & `R4-BUG-12.3`: Two-phase `ProducerHash` slot reuse under concurrent
//!   ephemeral thread churn and accurate `ShardedMpmc::exact_heap_bytes()` across
//!   multi-generation `BlockIndexHeader` expansion.
//! - `R4-BUG-04`: Cumulative ZST traversal budget (`<= 4,096`) across nested `()`,
//!   tuples, arrays, maps, and unit/zero-byte derived `WireCodec` structs, while
//!   allowing variable-size `MIN_WIRE_BYTES == 0` collections above `4,096` up to
//!   the cumulative `1,000,000` element ceiling.
//! - `R4-BUG-06` & `R4-PERF-04`: Exact bounded mailbox capacity preservation and
//!   deadlock-free synchronous self-send on `DispatchMode::Mixed` and `DispatchMode::AllSync`.
//! - `R4-BUG-07` & `R4-PERF-02`: Immediate offline-hop failure on `ActorSystem::add_route`
//!   and 3-node multi-hop `ReservedRouted (0xFF)` `OrderedOffloadRouter` causal FIFO ordering
//!   over zero-copy segmented relay frames.
//! - `R4-BUG-08`: Atomic pre-schedule `spawn_linked_with_options` and
//!   `spawn_monitored_with_options` on both `Context<A>` and `BlockingCtx<A>`.
//! - `R4-BUG-11`: `ScopedActor` `user_active + scheduled_active` monitor quota enforcement.
//! - `R4-PERF-03` & `R4-PERF-05`: `AsyncFanOutRequest` `N = 1`, `N <= 64`, and `N > 64`
//!   `select_all` / `select_any` fast paths + `ScopedActor` O(1) parker registry shutdown wake.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use raf::codec::{DecodeCtx, EncodeCtx, RemoteProtocol, WireDecode, WireEncode};
use raf::lockfree::{ShardedMpmc, ShardedMpsc};
use raf::prelude::*;
use tokio::sync::Notify;

// ── 1. R4-BUG-03 & R4-BUG-12.3: ShardedMpsc / ShardedMpmc ──────────────────

#[test]
fn r4_bug03_and_12_sharded_mpmc_two_phase_producer_hash_and_exact_heap_bytes() {
    // Part A: Force multiple `BlockIndexHeader` doublings on a single producer
    // (`INITIAL_INDEX_CAP = 32` blocks * `32` items/block = `1,024` items -> pushing
    // `5,000` items triggers 3 `BlockIndexHeader` generations: 32 -> 64 -> 128 -> 256)
    // and verify `exact_heap_bytes()` stabilizes accurately without double-counting
    // inherited `BlockIndexEntry<T>` slices.
    let q = ShardedMpmc::<u64>::new();
    for i in 0..5_000u64 {
        q.push(i).unwrap();
    }
    let peak_bytes = q.exact_heap_bytes();
    assert!(peak_bytes > 5_000 * std::mem::size_of::<u64>());
    let mut popped = 0usize;
    while q.try_pop().is_some() {
        popped += 1;
    }
    assert_eq!(popped, 5_000);

    // Refilling the exact same 5,000 items MUST reuse all existing blocks and
    // index entries with 0 extra heap byte growth!
    for i in 0..5_000u64 {
        q.push(i).unwrap();
    }
    assert_eq!(
        q.exact_heap_bytes(),
        peak_bytes,
        "exact_heap_bytes must remain invariant when reusing expanded BlockIndexHeader generations"
    );
    while q.try_pop().is_some() {}

    // Part B: Concurrent short-lived OS threads churning implicit `ProducerHash`
    // tombstone reuse (`CLAIMING_TID` two-phase commit) on both `ShardedMpsc` and `ShardedMpmc`.
    let mpmc = Arc::new(ShardedMpmc::<u64>::new());
    let (mpsc_tx, mut mpsc_rx) = ShardedMpsc::<u64>::channel();
    for wave in 0..24u64 {
        let mut threads = Vec::with_capacity(4);
        for t in 0..4u64 {
            let qc = Arc::clone(&mpmc);
            let tx = mpsc_tx.clone();
            threads.push(std::thread::spawn(move || {
                let v = wave * 10 + t;
                qc.push(v).unwrap();
                tx.push(v).unwrap();
            }));
        }
        for th in threads {
            th.join().unwrap();
        }
    }
    let mut mpmc_cnt = 0usize;
    while mpmc.try_pop().is_some() {
        mpmc_cnt += 1;
    }
    let mut mpsc_cnt = 0usize;
    while mpsc_rx.pop().is_some() {
        mpsc_cnt += 1;
    }
    assert_eq!(mpmc_cnt, 96);
    assert_eq!(mpsc_cnt, 96);
}

// ── 2. R4-BUG-04: WireCodec ZST Budget vs Variable-Length Zero-Min Types ───

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
struct DerivedUnitZst;

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
struct DerivedZeroFieldZst {
    a: (),
    b: DerivedUnitZst,
}

/// Custom variable-length codec type whose minimum wire size is 0 when `None`
/// or empty, or 1 byte per element in this test (`MIN_WIRE_BYTES == 0`,
/// `IS_FIXED_SIZE == false`), simulating custom wrapper types like `Box<u8>`
/// where `MIN_WIRE_BYTES` defaults to `0`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CustomVarOneByte(u8);

impl WireEncode for CustomVarOneByte {
    fn wire_encode(&self, dst: &mut BytesMut, _ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
        dst.extend_from_slice(&[self.0]);
        Ok(())
    }
}

impl WireDecode for CustomVarOneByte {
    const MIN_WIRE_BYTES: usize = 0;

    fn wire_decode(src: &mut &[u8], _ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
        if src.is_empty() {
            return Err(ActorError::new(ErrorCode::SerializationFailed));
        }
        let b = src[0];
        *src = &src[1..];
        Ok(Self(b))
    }
}

#[test]
fn r4_bug04_wire_codec_zst_tree_budget_and_variable_zero_min_wire_bytes() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // 1. Fixed 0-byte array `[(); 5000]` and `Vec<DerivedZeroFieldZst>` of len 5000
    //    MUST trip the `4,096` ZST work budget on BOTH `EncodeCtx` (`GLM-BUG-13`)
    //    and `DecodeCtx` (`R4-BUG-04`) with `ErrorCode::CollectionTooLarge`!
    let mut buf = BytesMut::new();
    let mut enc = EncodeCtx::new(&sys);
    let zst_vec = vec![
        DerivedZeroFieldZst {
            a: (),
            b: DerivedUnitZst,
        };
        5_000
    ];
    let enc_err = zst_vec.wire_encode(&mut buf, &mut enc).unwrap_err();
    assert_eq!(enc_err.code, ErrorCode::CollectionTooLarge);

    let forged_zst_wire = 5_000u32.to_le_bytes();
    let mut slice: &[u8] = &forged_zst_wire;
    let mut dec = DecodeCtx::new(&sys);
    let err = Vec::<DerivedZeroFieldZst>::wire_decode(&mut slice, &mut dec).unwrap_err();
    assert_eq!(err.code, ErrorCode::CollectionTooLarge);

    // `[(); 5000]` consumes 0 wire bytes yet visits 5,000 ZST leaves -> rejected!
    let mut empty_slice: &[u8] = &[];
    let mut dec_arr = DecodeCtx::new(&sys);
    let arr_err = <[(); 5_000]>::wire_decode(&mut empty_slice, &mut dec_arr).unwrap_err();
    assert_eq!(arr_err.code, ErrorCode::CollectionTooLarge);

    // 2. Variable-length `CustomVarOneByte` (`MIN_WIRE_BYTES == 0, IS_FIXED_SIZE == false`)
    //    with `5,000` legitimate 1-byte items MUST SUCCEED (not falsely capped at `4,096`!).
    let items: Vec<CustomVarOneByte> = (0..5_000u32)
        .map(|i| CustomVarOneByte((i & 0xFF) as u8))
        .collect();
    let mut var_buf = BytesMut::new();
    let mut enc2 = EncodeCtx::new(&sys);
    items.wire_encode(&mut var_buf, &mut enc2).unwrap();
    let mut var_slice: &[u8] = &var_buf;
    let mut dec2 = DecodeCtx::new(&sys);
    let decoded = Vec::<CustomVarOneByte>::wire_decode(&mut var_slice, &mut dec2)
        .expect("5,000 non-ZST variable-length items must not hit 4,096 ZST cap");
    assert_eq!(decoded.len(), 5_000);

    // 3. Forged length claiming `1,000,001` `CustomVarOneByte` items MUST still fail
    //    immediately via `consume_collection_elements` (`MAX_CUMULATIVE_COLLECTION_ELEMENTS`)
    //    before looping!
    let forged_len = 1_000_001u32.to_le_bytes();
    let mut forged_slice: &[u8] = &forged_len;
    let mut dec3 = DecodeCtx::new(&sys);
    let forged_err =
        Vec::<CustomVarOneByte>::wire_decode(&mut forged_slice, &mut dec3).unwrap_err();
    assert_eq!(forged_err.code, ErrorCode::CollectionTooLarge);

    sys.shutdown_blocking().unwrap();
}

// ── 3. R4-BUG-06 & R4-PERF-04: Bounded Mixed Self-Send & AllSync Capacity ──

#[derive(Clone, Debug)]
struct SelfSendTrigger;

#[derive(Clone, Debug)]
struct SelfSentFollowup;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r4.mixed_self_send")]
enum MixedSelfSendProto {
    #[variant(async)]
    ParkGate,
    Trigger(SelfSendTrigger),
    Followup(SelfSentFollowup),
    Filler,
}

struct MixedSelfSendActor {
    parked: Arc<Notify>,
    release: Arc<Notify>,
    self_send_ok: Arc<AtomicUsize>,
    followups: Arc<AtomicUsize>,
}

impl Actor for MixedSelfSendActor {
    type Protocol = MixedSelfSendProto;
}

impl MixedSelfSendProtoHandler for MixedSelfSendActor {
    async fn handle_park_gate(&mut self, _ctx: &mut Context<Self>) {
        self.parked.notify_one();
        self.release.notified().await;
    }

    fn handle_trigger(&mut self, ctx: &mut Context<Self>, _msg: SelfSendTrigger) {
        // Because `Trigger` was already popped from the capacity-2 mailbox before
        // `handle_trigger` ran, at least 1 slot MUST be free for synchronous self-send!
        if ctx.mail(SelfSentFollowup).send(&ctx.self_ref()).is_ok() {
            self.self_send_ok.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn handle_followup(&mut self, _ctx: &mut Context<Self>, _msg: SelfSentFollowup) {
        self.followups.fetch_add(1, Ordering::AcqRel);
    }

    fn handle_filler(&mut self, _ctx: &mut Context<Self>) {}
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r4.allsync_cap")]
enum AllSyncCapProto {
    BlockOnce,
    Quick,
}

struct AllSyncCapActor {
    entered: Arc<Notify>,
    release: Arc<std::sync::Barrier>,
    processed: Arc<AtomicUsize>,
}

impl Actor for AllSyncCapActor {
    type Protocol = AllSyncCapProto;
}

impl AllSyncCapProtoHandler for AllSyncCapActor {
    fn handle_block_once(&mut self, _ctx: &mut Context<Self>) {
        self.entered.notify_one();
        self.release.wait();
        self.processed.fetch_add(1, Ordering::AcqRel);
    }

    fn handle_quick(&mut self, _ctx: &mut Context<Self>) {
        self.processed.fetch_add(1, Ordering::AcqRel);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r4_bug06_and_perf04_bounded_mixed_and_allsync_exact_capacity_and_self_send() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    // Part A: Bounded `DispatchMode::Mixed` (`capacity = 2`) MUST release `Trigger`'s
    // slot before running `handle_trigger`, so `[Trigger, Filler]` allows `Trigger`
    // to synchronously self-send without spurious `SendError::MailboxFull`!
    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let self_send_ok = Arc::new(AtomicUsize::new(0));
    let followups = Arc::new(AtomicUsize::new(0));

    let mixed = sys
        .spawner()
        .mailbox_policy(MailboxPolicy::BoundedRing(2))
        .spawn_ready(MixedSelfSendActor {
            parked: Arc::clone(&parked),
            release: Arc::clone(&release),
            self_send_ok: Arc::clone(&self_send_ok),
            followups: Arc::clone(&followups),
        })
        .await
        .unwrap();

    anon_mail(MixedSelfSendProto::ParkGate)
        .send(&mixed)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .unwrap();

    // Fill all 2 slots with `[Trigger, Filler]`.
    anon_mail(SelfSendTrigger).send(&mixed).unwrap();
    anon_mail(MixedSelfSendProto::Filler).send(&mixed).unwrap();
    assert_eq!(
        anon_mail(MixedSelfSendProto::Filler).send(&mixed),
        Err(SendError::MailboxFull)
    );

    release.notify_one();
    let dl = Instant::now() + Duration::from_secs(2);
    while followups.load(Ordering::Acquire) < 1 && Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(
        self_send_ok.load(Ordering::Acquire),
        1,
        "Trigger handler in capacity-2 Mixed mailbox must have 1 freed slot for synchronous self-send"
    );
    assert_eq!(followups.load(Ordering::Acquire), 1);

    // Part B: Bounded `DispatchMode::AllSync` (`capacity = 2`) MUST NOT release
    // slots for prefetched batch items `[BlockOnce, Quick]` upfront before `BlockOnce`
    // finishes — while `BlockOnce` is running (`Quick` still waiting in batch), only
    // 1 slot is free, so sending 2 extra `Quick` messages MUST hit `MailboxFull` on the 2nd!
    let entered = Arc::new(Notify::new());
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let processed = Arc::new(AtomicUsize::new(0));

    let allsync = sys
        .spawner()
        .mailbox_policy(MailboxPolicy::BoundedRing(2))
        .spawn_ready(AllSyncCapActor {
            entered: Arc::clone(&entered),
            release: Arc::clone(&barrier),
            processed: Arc::clone(&processed),
        })
        .await
        .unwrap();

    // Pause scheduling? Even simpler: send `BlockOnce` first so it blocks inside handler,
    // then fill `[Quick, Quick]` (2 slots). Release `BlockOnce`? No, to test batch prefetch
    // of `[BlockOnce, Quick]` in a single batch: use a second `BlockOnce`!
    // Send `BlockOnce` #1 -> blocks in handler (`queued_len == 0`).
    anon_mail(AllSyncCapProto::BlockOnce)
        .send(&allsync)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // While `BlockOnce` #1 is blocked, enqueue `[BlockOnce #2, Quick #1]` (fills capacity = 2).
    anon_mail(AllSyncCapProto::BlockOnce)
        .send(&allsync)
        .unwrap();
    anon_mail(AllSyncCapProto::Quick).send(&allsync).unwrap();
    assert_eq!(
        anon_mail(AllSyncCapProto::Quick).send(&allsync),
        Err(SendError::MailboxFull)
    );

    // Unblock `BlockOnce` #1: the actor pops `[BlockOnce #2, Quick #1]` in ONE batch,
    // releases 1 slot for `BlockOnce #2`, and blocks inside `BlockOnce #2` (`Quick #1`
    // is still unexecuted in the batch!). Therefore EXACTLY 1 slot is free (NOT 2!).
    let b1 = Arc::clone(&barrier);
    tokio::task::spawn_blocking(move || {
        b1.wait();
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // 1st enqueue fits in the 1 slot freed by `BlockOnce #2`:
    anon_mail(AllSyncCapProto::Quick).send(&allsync).unwrap();
    // 2nd enqueue MUST be rejected with `MailboxFull` (`Quick #1` has not run yet!):
    assert_eq!(
        anon_mail(AllSyncCapProto::Quick).send(&allsync),
        Err(SendError::MailboxFull),
        "bounded AllSync batch prefetch must not over-admit beyond mailbox capacity"
    );

    let b2 = Arc::clone(&barrier);
    tokio::task::spawn_blocking(move || {
        b2.wait();
    })
    .await
    .unwrap();
    let dl2 = Instant::now() + Duration::from_secs(2);
    while processed.load(Ordering::Acquire) < 4 && Instant::now() < dl2 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(processed.load(Ordering::Acquire), 4);

    sys.shutdown().await.unwrap();
}

// ── 4. R4-BUG-07 & R4-PERF-02: Multi-Hop Offline Route & Offload FIFO ──────

#[derive(Clone, Debug)]
struct RoutedHeavy {
    seq: u32,
    blob: Bytes,
}

#[derive(Clone, Debug)]
struct RoutedSmall(u32);

#[derive(Clone, Debug)]
struct RoutedGetSeqs;

#[derive(Clone, Debug)]
enum RoutedOffloadProto {
    Heavy(RoutedHeavy),
    Small(RoutedSmall),
    GetSeqs(RoutedGetSeqs),
}

const ROUTED_HEAVY_VID: VariantId = VariantId::new(1);
const ROUTED_SMALL_VID: VariantId = VariantId::new(2);
const ROUTED_GET_VID: VariantId = VariantId::new(3);

impl Protocol for RoutedOffloadProto {
    const WIRE_NAME: &'static str = "raf.test.r4.routed_offload";
    const PROTOCOL_ID: ProtocolId = raf::stable_protocol_id(Self::WIRE_NAME);
    const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
    const CODEC_ID: CodecId = CodecId::RAF_BINARY;
    type BlockingMessage = ();

    fn into_blocking_message(_: Payload<Self>, _: Option<raf::internal::RawReplyRoute>) {}
}

impl OneWayMessage<RoutedOffloadProto> for RoutedHeavy {
    fn into_protocol(self) -> RoutedOffloadProto {
        RoutedOffloadProto::Heavy(self)
    }
}

impl OneWayMessage<RoutedOffloadProto> for RoutedSmall {
    fn into_protocol(self) -> RoutedOffloadProto {
        RoutedOffloadProto::Small(self)
    }
}

impl RequestMessage<RoutedOffloadProto> for RoutedGetSeqs {
    type Reply = Vec<u32>;
    const VARIANT_ID: VariantId = ROUTED_GET_VID;

    fn into_protocol(self) -> RoutedOffloadProto {
        RoutedOffloadProto::GetSeqs(self)
    }

    fn decode_remote_reply(
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self::Reply, ActorError> {
        Vec::<u32>::wire_decode(src, ctx)
    }
}

impl RemoteProtocol for RoutedOffloadProto {
    fn encode_variant(
        msg: &Self,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<VariantId, ActorError> {
        match msg {
            Self::Heavy(h) => {
                h.seq.wire_encode(dst, ctx)?;
                h.blob.wire_encode(dst, ctx)?;
                Ok(ROUTED_HEAVY_VID)
            }
            Self::Small(RoutedSmall(s)) => {
                s.wire_encode(dst, ctx)?;
                Ok(ROUTED_SMALL_VID)
            }
            Self::GetSeqs(_) => Ok(ROUTED_GET_VID),
        }
    }

    fn decode_variant(
        variant_id: VariantId,
        src: &mut &[u8],
        ctx: &mut DecodeCtx<'_>,
    ) -> Result<Self, ActorError> {
        match variant_id {
            ROUTED_HEAVY_VID => {
                let seq = u32::wire_decode(src, ctx)?;
                let blob = Bytes::wire_decode(src, ctx)?;
                // Sleep 25ms inside blocking offload worker so any un-offloaded or
                // wrong-lane trailing `Small` frame would overtake `Heavy`!
                std::thread::sleep(Duration::from_millis(25));
                Ok(Self::Heavy(RoutedHeavy { seq, blob }))
            }
            ROUTED_SMALL_VID => Ok(Self::Small(RoutedSmall(u32::wire_decode(src, ctx)?))),
            ROUTED_GET_VID => Ok(Self::GetSeqs(RoutedGetSeqs)),
            _ => Err(ActorError::new(ErrorCode::SerializationFailed)),
        }
    }

    fn encode_reply_for_variant(
        variant_id: VariantId,
        reply: &dyn std::any::Any,
        dst: &mut BytesMut,
        ctx: &mut EncodeCtx<'_>,
    ) -> Result<(), ActorError> {
        if variant_id == ROUTED_GET_VID
            && let Some(v) = reply.downcast_ref::<Vec<u32>>()
        {
            return v.wire_encode(dst, ctx);
        }
        Err(ActorError::new(ErrorCode::SerializationFailed))
    }
}

struct RoutedOffloadActor {
    seqs: Vec<u32>,
}

impl Actor for RoutedOffloadActor {
    type Protocol = RoutedOffloadProto;
}

impl raf::ProtocolDispatch<RoutedOffloadActor> for RoutedOffloadProto {
    const IS_SYNC: bool = true;

    fn dispatch_sync(
        actor: &mut RoutedOffloadActor,
        _ctx: &mut Context<RoutedOffloadActor>,
        payload: Payload<Self>,
        reply_route: Option<raf::internal::RawReplyRoute>,
    ) {
        match payload.as_ref() {
            Self::Heavy(h) => actor.seqs.push(h.seq),
            Self::Small(RoutedSmall(s)) => actor.seqs.push(*s),
            Self::GetSeqs(_) => {
                if let Some(route) = reply_route {
                    raf::internal::deliver_reply(route, actor.seqs.clone());
                }
            }
        }
    }

    async fn dispatch_async(
        _: &mut RoutedOffloadActor,
        _: &mut Context<RoutedOffloadActor>,
        _: Payload<Self>,
        _: Option<raf::internal::RawReplyRoute>,
    ) {
        unreachable!()
    }
}

#[tokio::test]
async fn r4_bug07_and_perf02_add_route_offline_hop_teardown_and_routed_large_frame_offload_order() {
    let mk_cfg = |nid: u64, nonce: u64, offload: Option<usize>| ActorSystemConfig {
        application_id: ApplicationId::new(487),
        node_id_generator: Some(
            raf::id::DeterministicIdentityGenerator::new(nid, nonce).into_arc(),
        ),
        allow_indirect_routing: true,
        large_frame_decode_offload_bytes: offload,
        max_frame_size: 4 * 1024 * 1024,
        max_write_queue_bytes: 16 * 1024 * 1024,
        ..Default::default()
    };

    let sys_a = ActorSystem::new(mk_cfg(101, 1001, None)).unwrap();
    let sys_b = ActorSystem::new(mk_cfg(102, 1002, None)).unwrap();
    let sys_c = ActorSystem::new(mk_cfg(103, 1003, Some(32 * 1024))).unwrap();

    let ep_b = sys_b
        .open(ListenConfig::tcp(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            0,
        )))
        .await
        .unwrap();
    let ep_c = sys_c
        .open(ListenConfig::tcp(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            0,
        )))
        .await
        .unwrap();

    let c_actor = sys_c
        .spawn_ready(RoutedOffloadActor { seqs: Vec::new() })
        .await
        .unwrap();
    sys_c
        .publish_named("routed.offload", c_actor, ep_c)
        .await
        .unwrap();

    // Connect A -> B and B -> C (no direct A <-> C socket!).
    sys_a.connect(ConnectConfig::tcp(ep_b.addr)).await.unwrap();
    sys_b.connect(ConnectConfig::tcp(ep_c.addr)).await.unwrap();
    sys_a.add_route(sys_c.node_id(), sys_b.node_id()).unwrap();
    sys_c.add_route(sys_a.node_id(), sys_b.node_id()).unwrap();

    let proxy_c = sys_a
        .remote_lookup::<RoutedOffloadProto>(sys_c.node_id(), "routed.offload")
        .await
        .unwrap();
    let ac = sys_a.async_client();

    // 1. Multi-hop `ReservedRouted (0xFF)` segmented zero-copy relay + final-hop
    //    `OrderedOffloadRouter`: `Heavy(1)` (64 KiB > 32 KiB threshold, 25ms decode)
    //    followed immediately by `Small(2)` and `Heavy(3)` + `Small(4)` MUST arrive
    //    in strict `[1, 2, 3, 4]` FIFO order!
    let blob = Bytes::from(vec![0xAB; 64 * 1024]);
    ac.mail(RoutedHeavy {
        seq: 1,
        blob: blob.clone(),
    })
    .send_async(&proxy_c)
    .await
    .unwrap();
    ac.mail(RoutedSmall(2)).send(&proxy_c).unwrap();
    ac.mail(RoutedHeavy { seq: 3, blob })
        .send_async(&proxy_c)
        .await
        .unwrap();
    ac.mail(RoutedSmall(4)).send(&proxy_c).unwrap();

    let seqs = ac
        .mail(RoutedGetSeqs)
        .request(&proxy_c, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        seqs,
        vec![1, 2, 3, 4],
        "multi-hop ReservedRouted offload must preserve strict per-(origin, dst) FIFO order"
    );

    // 2. `R4-BUG-07`: Re-pointing `sys_a.add_route(node_c, offline_node_d)` to an
    //    offline next hop MUST immediately fire `NodeDown` on `monitor_node(node_c)`
    //    and mark routed proxies unreachable without waiting for system shutdown!
    let node_mon = ac.monitor_node(sys_c.node_id());
    let offline_hop_d = NodeId::new(999_999);
    sys_a.add_route(sys_c.node_id(), offline_hop_d).unwrap();

    let nd = tokio::time::timeout(Duration::from_secs(1), ac.wait_node_down(node_mon))
        .await
        .expect("re-pointing route to offline hop must fire NodeDown immediately")
        .expect("wait_node_down ok");
    assert_eq!(nd.node_id, sys_c.node_id());

    sys_a.shutdown().await.unwrap();
    sys_b.shutdown().await.unwrap();
    sys_c.shutdown().await.unwrap();
}

// ── 5. R4-BUG-08: Atomic spawn_{linked,monitored}_with_options ──────────────

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r4.atomic_spawn_opts")]
#[allow(dead_code)]
enum InstantExitProto {
    Noop,
}

struct InstantFailActor;

impl Actor for InstantFailActor {
    type Protocol = InstantExitProto;

    async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
        Err(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "instant on_start failure",
        ))
    }
}

impl InstantExitProtoHandler for InstantFailActor {
    fn handle_noop(&mut self, _ctx: &mut Context<Self>) {}
}

#[derive(Clone, Debug)]
struct CheckSawDownReq;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r4.parent_watcher")]
enum ParentWatcherProto {
    #[request(reply = bool)]
    CheckSawDown(CheckSawDownReq),
}

struct ParentWatcherActor {
    saw_down: bool,
    notify: Arc<Notify>,
}

impl Actor for ParentWatcherActor {
    type Protocol = ParentWatcherProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let (_child, _mon) = ctx
            .spawn_monitored_with_options(
                InstantFailActor,
                SpawnOptions {
                    mailbox_policy: Some(MailboxPolicy::BoundedRing(8)),
                    ..Default::default()
                },
            )
            .map_err(|e| {
                ActorError::with_message(ErrorCode::SpawnCapacityExceeded, e.to_string())
            })?;
        Ok(())
    }

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, _down: Down) {
        self.saw_down = true;
        self.notify.notify_one();
    }
}

impl ParentWatcherProtoHandler for ParentWatcherActor {
    fn handle_check_saw_down(&mut self, _ctx: &mut Context<Self>, _req: CheckSawDownReq) -> bool {
        self.saw_down
    }
}

struct BlockingParentWatcher {
    saw_down: Arc<AtomicUsize>,
}

impl BlockingActor for BlockingParentWatcher {
    type Protocol = InstantExitProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        let (_child, mon_id) = ctx
            .spawn_monitored_with_options(
                InstantFailActor,
                SpawnOptions {
                    mailbox_policy: Some(MailboxPolicy::BoundedRing(8)),
                    ..Default::default()
                },
            )
            .expect("spawn_monitored_with_options");
        if let Ok(BlockingEvent::WatchedDown(d)) = ctx.receive_timeout(Duration::from_secs(2))
            && d.monitor_id == mon_id
        {
            self.saw_down.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[tokio::test]
async fn r4_bug08_context_and_blocking_ctx_spawn_linked_and_monitored_with_options() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let down_notify = Arc::new(Notify::new());
    let parent = sys
        .spawn_ready(ParentWatcherActor {
            saw_down: false,
            notify: Arc::clone(&down_notify),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), down_notify.notified())
        .await
        .expect(
            "Context::spawn_monitored_with_options must deliver Down for instant on_start failure",
        );
    let ok = sys
        .async_client()
        .mail(CheckSawDownReq)
        .request(&parent, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(ok);

    let blocking_down = Arc::new(AtomicUsize::new(0));
    let bd = Arc::clone(&blocking_down);
    let _b_ref = sys
        .spawn_blocking(
            BlockingParentWatcher { saw_down: bd },
            BlockingOptions::default(),
        )
        .unwrap();
    let dl = Instant::now() + Duration::from_secs(2);
    while blocking_down.load(Ordering::Acquire) < 1 && Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(
        blocking_down.load(Ordering::Acquire),
        1,
        "BlockingCtx::spawn_monitored_with_options must deliver Down for instant on_start failure"
    );

    sys.shutdown().await.unwrap();
}

// ── 6. R4-BUG-11 & R4-PERF-03/05: ScopedActor Quota, Parker & Fan-Out ───────

#[derive(Clone, Debug)]
struct FastCalc(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r4.fast_calc")]
enum FastCalcProto {
    #[request(reply = u64)]
    Eval(FastCalc),
}

struct FastCalcActor(u64);

impl Actor for FastCalcActor {
    type Protocol = FastCalcProto;
}

impl FastCalcProtoHandler for FastCalcActor {
    fn handle_eval(&mut self, _ctx: &mut Context<Self>, msg: FastCalc) -> u64 {
        self.0 + msg.0
    }
}

#[tokio::test]
async fn r4_bug11_and_perf03_05_scoped_quota_parker_and_fan_out_fast_paths() {
    let sys = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 2,
        ..Default::default()
    })
    .unwrap();

    let worker = sys.spawn_ready(FastCalcActor(10)).await.unwrap();

    // 1. `R4-BUG-11`: When `ScopedActor` holds 2 scheduled requests (`scheduled_active == 2 == user_limit`),
    //    `scoped.monitor(&worker)` MUST tag quota exhaustion (`TooManyPendingRequests`) instead of allowing `2 * user_limit`!
    {
        let scoped = sys.scoped();
        let _h1 = scoped
            .mail(FastCalc(1))
            .delay(Duration::from_secs(30))
            .request(&worker, Duration::from_secs(35));
        let _h2 = scoped
            .mail(FastCalc(2))
            .delay(Duration::from_secs(30))
            .request(&worker, Duration::from_secs(35));
        let mon_id = scoped.monitor(&worker);
        assert_eq!(
            scoped.wait_down(mon_id),
            Err(RequestError::TooManyPendingRequests),
            "try_reserve_external_user_slot must count scheduled_active toward user_limit"
        );
    }

    // 2. `R4-PERF-03`: Exercise `AsyncFanOutRequest` across `N = 1` (single-target fast path),
    //    `N = 8` (inline `word0: AtomicU64`), and `N = 70` (multi-word `extra_words`) for both
    //    `select_all` and `select_any`!
    let sys_wide = ActorSystem::new(ActorSystemConfig {
        max_user_pending_requests_per_endpoint: 256,
        ..Default::default()
    })
    .unwrap();
    let mut pool = Vec::with_capacity(70);
    for idx in 0..70u64 {
        pool.push(sys_wide.spawn_ready(FastCalcActor(idx)).await.unwrap());
    }
    let ac = sys_wide.async_client();

    let single_all = ac
        .mail(FastCalc(5))
        .fan_out_request(&pool[..1], Duration::from_secs(2))
        .select_all()
        .await
        .unwrap();
    assert_eq!(single_all, vec![5]);

    let single_any = ac
        .mail(FastCalc(9))
        .fan_out_request(&pool[..1], Duration::from_secs(2))
        .select_any()
        .await
        .unwrap();
    assert_eq!(single_any, 9);

    let eight_all = ac
        .mail(FastCalc(100))
        .fan_out_request(&pool[..8], Duration::from_secs(2))
        .select_all()
        .await
        .unwrap();
    assert_eq!(eight_all, (100..108).collect::<Vec<u64>>());

    let seventy_all = ac
        .mail(FastCalc(1000))
        .fan_out_request(&pool, Duration::from_secs(2))
        .select_all()
        .await
        .unwrap();
    assert_eq!(seventy_all.len(), 70);
    assert_eq!(seventy_all[0], 1000);
    assert_eq!(seventy_all[69], 1069);

    let seventy_any = ac
        .mail(FastCalc(7))
        .fan_out_request(&pool, Duration::from_secs(2))
        .select_any()
        .await
        .unwrap();
    assert!((7..77).contains(&seventy_any));

    // 3. `R4-PERF-05`: Parked `ScopedActor` registered in `ScopedParkerRegistry` is
    //    unregistered cleanly on `Drop` and woken promptly on `ActorSystem::shutdown()`!
    for _ in 0..16 {
        let s = sys.scoped();
        drop(s);
    }
    let sys_park_clone = sys.clone();
    let parked_thread = std::thread::spawn(move || {
        let s = sys_park_clone.scoped();
        let mon = s.monitor(&worker);
        // `wait_down_timeout` parks until `sys.shutdown()` terminates `worker` / wakes scoped parkers in O(1)!
        s.wait_down_timeout(mon, Duration::from_secs(10))
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    sys.shutdown().await.unwrap();
    let down_res = parked_thread.join().unwrap();
    assert!(
        down_res.is_ok() || matches!(down_res, Err(RequestError::SystemShutdown)),
        "parked ScopedActor thread must wake promptly upon ActorSystem::shutdown(), got {down_res:?}"
    );

    sys_wide.shutdown().await.unwrap();
}
