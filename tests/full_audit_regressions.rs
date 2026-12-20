//! End-to-end regression suite for the full-codebase bug & performance audit
//! covering runtime/multicaster/clock/AsyncClient, remote export/spawn/reconnect,
//! codec ZST DoS & budget limits, macro fixed-size/jump-table dispatch, config
//! validation, and `raf::io` TCP/UDP fixes.

#![cfg(feature = "macros")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use raf::Multicaster;
use raf::prelude::*;
use tokio::sync::Notify;

// ── 1. Core runtime: Multicaster lazy HashMap index promotion & scale ────────

#[derive(Clone, Debug)]
struct BroadcastTick(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.full_audit.mcast")]
enum McastProto {
    #[broadcast]
    Tick(BroadcastTick),
}

struct McastSubActor {
    counter: Arc<AtomicUsize>,
    target: usize,
    done: Arc<Notify>,
}

impl Actor for McastSubActor {
    type Protocol = McastProto;
}

impl McastProtoHandler for McastSubActor {
    fn handle_tick(&mut self, _ctx: &mut Context<Self>, msg: &BroadcastTick) {
        assert!(msg.0 > 0);
        if self.counter.fetch_add(1, Ordering::AcqRel) + 1 == self.target {
            self.done.notify_waiters();
        }
    }
}

#[tokio::test]
async fn multicaster_scales_past_index_promotion_threshold_and_compacts_cleanly() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let total = 256usize;
    let first_round_received = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(Notify::new());

    let mut refs = Vec::with_capacity(total);
    let mut mcast: Multicaster<McastProto> = Multicaster::new();
    for _ in 0..total {
        let a = sys
            .spawn_ready(McastSubActor {
                counter: Arc::clone(&first_round_received),
                target: total,
                done: Arc::clone(&done),
            })
            .await
            .unwrap();
        // Subscribe twice to verify O(1) dedup after HashMap index promotion (>16).
        assert!(mcast.subscribe(a.clone()));
        assert!(!mcast.subscribe(a.clone()));
        refs.push(a);
    }
    assert_eq!(mcast.len(), total);

    let sent = mcast.push_msg(BroadcastTick(1));
    assert_eq!(sent.accepted, total);
    tokio::time::timeout(Duration::from_secs(5), done.notified())
        .await
        .expect("all 256 subscribers must receive round 1");

    // Unsubscribe 100 subscribers (O(1) swap-remove + index update).
    for r in &refs[0..100] {
        assert!(mcast.unsubscribe(r.addr()));
        assert!(!mcast.unsubscribe(r.addr()));
    }
    assert_eq!(mcast.len(), total - 100);

    // Kill another 56 subscribers so broadcast lazily compacts dead slots.
    for r in &refs[100..156] {
        r.kill();
    }
    // Wait until all 56 are down by checking a brief poll loop on `sys.find`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while refs[100..156]
        .iter()
        .any(|r| sys.find::<McastProto>(r.addr()).is_some())
    {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let before = first_round_received.load(Ordering::Acquire);
    let sent2 = mcast.push_msg(BroadcastTick(2));
    assert_eq!(sent2.accepted, total - 156);
    assert_eq!(mcast.len(), total - 156);

    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while first_round_received.load(Ordering::Acquire) < before + (total - 156) {
        assert!(tokio::time::Instant::now() < wait_deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    drop(refs);
    sys.shutdown().await.unwrap();
}

// ── 2. Core runtime: ShardedWheelClock active-shard bitmap & cancellations ───

#[derive(Clone, Debug)]
struct TimerFire(usize);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.full_audit.timer")]
enum TimerProto {
    Fire(TimerFire),
}

struct TimerActor {
    fired: Arc<std::sync::Mutex<Vec<usize>>>,
    expected: usize,
    done: Arc<Notify>,
}

impl Actor for TimerActor {
    type Protocol = TimerProto;
}

impl TimerProtoHandler for TimerActor {
    fn handle_fire(&mut self, _ctx: &mut Context<Self>, msg: TimerFire) {
        let mut guard = self.fired.lock().unwrap();
        guard.push(msg.0);
        if guard.len() == self.expected {
            self.done.notify_waiters();
        }
    }
}

#[tokio::test]
async fn timing_wheel_active_shard_bitmap_fires_sparse_and_dense_timers() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let fired = Arc::new(std::sync::Mutex::new(Vec::new()));
    let done = Arc::new(Notify::new());
    let live_count = 48usize;
    let actor = sys
        .spawn_ready(TimerActor {
            fired: Arc::clone(&fired),
            expected: live_count,
            done: Arc::clone(&done),
        })
        .await
        .unwrap();

    // Schedule 48 live timers + 48 cancelled timers across diverse delays
    // (spanning multiple shards and sparse 0->1 / 1->0 shard transitions).
    let client = sys.async_client();
    let mut cancelled = Vec::new();
    for i in 0..live_count {
        let delay = Duration::from_millis(10 + (i as u64 % 8) * 5);
        let _keep = client.mail(TimerFire(i)).delay(delay).send(&actor);
        let cancel_handle = client
            .mail(TimerFire(1000 + i))
            .delay(delay + Duration::from_millis(20))
            .send(&actor);
        cancelled.push(cancel_handle);
    }
    for h in cancelled {
        h.unwrap().cancel();
    }

    tokio::time::timeout(Duration::from_secs(5), done.notified())
        .await
        .expect("all 48 live timers must fire via active-shard bitmap");

    // Ensure cancelled timers do not fire after their scheduled window.
    tokio::time::sleep(Duration::from_millis(90)).await;
    let mut got = fired.lock().unwrap().clone();
    got.sort_unstable();
    let expected: Vec<usize> = (0..live_count).collect();
    assert_eq!(got, expected);

    drop(actor);
    sys.shutdown().await.unwrap();
}

// ── 3. Core runtime: AsyncClient SingleConsumerWaker high-concurrency RPC ────

#[derive(Clone, Debug)]
struct AddOne(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.full_audit.async_client_rpc")]
enum AddOneProto {
    #[request(reply = u64)]
    Add(AddOne),
}

struct AddOneActor;

impl Actor for AddOneActor {
    type Protocol = AddOneProto;
}

impl AddOneProtoHandler for AddOneActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddOne) -> u64 {
        msg.0 + 1
    }
}

#[tokio::test]
async fn async_client_single_consumer_waker_handles_concurrent_request_burst() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let actor = sys.spawn_ready(AddOneActor).await.unwrap();
    let client = Arc::new(sys.async_client());

    let mut handles = Vec::new();
    for t in 0..8u64 {
        let c = Arc::clone(&client);
        let a = actor.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..64u64 {
                let x = t * 1000 + i;
                let ans = c
                    .mail(AddOne(x))
                    .request(&a, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert_eq!(ans, x + 1);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    drop(actor);
    drop(client);
    sys.shutdown().await.unwrap();
}

// ── 4. Remote stack, Codec, Macro & Config Regressions ───────────────────────

#[cfg(feature = "remote")]
mod remote_regressions {
    use std::collections::{BTreeMap, HashMap};
    use std::time::Instant;

    use bytes::BytesMut;
    use raf::ErrorCode;
    use raf::codec::{DecodeCtx, EncodeCtx, SerdeWincodeCodec, WireDecode, WireEncode};
    use raf::config::{ConnectConfig, FactoryOptions, ListenConfig};
    use raf::id::DeterministicIdentityGenerator;
    use raf::protocol::stable_protocol_id;
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Clone, Debug, WireCodec)]
    struct TagReq;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.full_audit.tagged", codec = "raf_binary", remote)]
    enum TaggedProto {
        #[request(reply = u64)]
        GetTag(TagReq),
    }

    struct TaggedActor(u64);

    impl Actor for TaggedActor {
        type Protocol = TaggedProto;
    }

    impl TaggedProtoHandler for TaggedActor {
        fn handle_get_tag(&mut self, _ctx: &mut Context<Self>, _msg: TagReq) -> u64 {
            self.0
        }
    }

    /// H2: Stopping/unpublishing an old actor that previously held named export
    /// `"svc"` MUST NOT delete a concurrently published replacement actor `"svc"`
    /// from either `ExportTable` or `NameTable`.
    #[tokio::test]
    async fn h2_old_actor_termination_does_not_clobber_republished_named_binding() {
        let srv = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(301, 3010))),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let cli = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(302, 3020))),
            ..ActorSystemConfig::default()
        })
        .unwrap();

        let ep = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let a1 = srv.spawn_ready(TaggedActor(111)).await.unwrap();
        let a2 = srv.spawn_ready(TaggedActor(222)).await.unwrap();

        srv.publish_named("shared_svc", a1.clone(), ep)
            .await
            .unwrap();
        // Unpublish a1 and immediately publish a2 under the exact same name!
        srv.unpublish_at(&a1, ep).unwrap();
        srv.publish_named("shared_svc", a2.clone(), ep)
            .await
            .unwrap();

        // Now terminate a1 so `ExportTable::on_actor_terminated(a1)` fires.
        a1.kill();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while srv.find::<TaggedProto>(a1.addr()).is_some() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Local NameTable MUST still resolve `"shared_svc"` to `a2`!
        let local_found = srv
            .lookup::<TaggedProto>("shared_svc")
            .unwrap()
            .expect("H2: local NameTable binding for a2 must survive a1 termination");
        assert_eq!(local_found.addr(), a2.addr());

        // Remote RegistryServ MUST still resolve `"shared_svc"` to `a2`!
        let remote_found = cli
            .remote_lookup::<TaggedProto>(ConnectConfig::tcp(ep.addr), "shared_svc")
            .await
            .expect("H2: remote named binding for a2 must survive a1 termination");
        let tag = cli
            .async_client()
            .mail(TagReq)
            .request(&remote_found, Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(tag, 222);

        drop(remote_found);
        drop(a1);
        drop(a2);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct WorkerInitArgs(u64);

    impl SpawnArgs for WorkerInitArgs {
        const ARGS_PROTOCOL_ID: ProtocolId = stable_protocol_id("raf.full_audit.worker_args");
    }

    /// H3: `SpawnServ` MUST accept `remote_spawn` targeting concrete IP
    /// `127.0.0.1:<port>` when the server opened a wildcard `0.0.0.0:<port>`
    /// listener (both cross-node and self-node short-circuit).
    #[tokio::test]
    async fn h3_spawn_serv_accepts_concrete_ip_against_wildcard_listener() {
        let srv = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(311, 3110))),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let cli = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(312, 3120))),
            ..ActorSystemConfig::default()
        })
        .unwrap();

        let ep = srv
            .open(ListenConfig::tcp("0.0.0.0:0".parse().unwrap()))
            .await
            .unwrap();
        let concrete_addr: std::net::SocketAddr =
            format!("127.0.0.1:{}", ep.addr.port()).parse().unwrap();

        srv.register_factory(
            "wildcard_worker",
            |args: WorkerInitArgs| Ok(TaggedActor(args.0)),
            FactoryOptions::default(),
        )
        .unwrap();

        // Cross-node remote_spawn targeting concrete `127.0.0.1:<port>`
        let spawned_remote = cli
            .remote_spawn::<WorkerInitArgs, TaggedProto>(
                ConnectConfig::tcp(concrete_addr),
                "wildcard_worker",
                WorkerInitArgs(777),
                Duration::from_secs(5),
            )
            .await
            .expect("H3: cross-node remote_spawn against 0.0.0.0 listener must succeed");
        let got = cli
            .async_client()
            .mail(TagReq)
            .request(&spawned_remote, Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(got, 777);

        // Self-node short-circuit remote_spawn targeting concrete `127.0.0.1:<port>`
        let spawned_self = srv
            .remote_spawn::<WorkerInitArgs, TaggedProto>(
                ConnectConfig::tcp(concrete_addr),
                "wildcard_worker",
                WorkerInitArgs(888),
                Duration::from_secs(5),
            )
            .await
            .expect("H3: self-node remote_spawn against 0.0.0.0 listener must succeed");
        let got_self = srv
            .async_client()
            .mail(TagReq)
            .request(&spawned_self, Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(got_self, 888);

        drop(spawned_remote);
        drop(spawned_self);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    /// H6 + ProtocolMismatch: `SerdeWincodeCodec::decode` MUST reject zero-sized
    /// struct/array CPU DoS vectors (`Vec<EmptyBraced>`, `Vec<EmptyUnit>`,
    /// nested `Vec<[EmptyBraced; 1024]>`) with `ErrorCode::CollectionTooLarge`
    /// in milliseconds AND preserve `ErrorCode::ProtocolMismatch` when decoding
    /// an `ActorRef<P>` of the wrong protocol.
    #[tokio::test]
    async fn h6_wincode_serde_rejects_zst_dos_payloads_and_preserves_protocol_mismatch() {
        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct EmptyBraced {}

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct EmptyUnit;

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct MsgA(u32);
        #[derive(Protocol, Clone, Debug, Serialize, Deserialize)]
        #[protocol(name = "raf.full_audit.wincode_serde_proto_a", remote)]
        enum ProtoA {
            Ping(MsgA),
        }
        struct ActorA;
        impl Actor for ActorA {
            type Protocol = ProtoA;
        }
        impl ProtoAHandler for ActorA {
            fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: MsgA) {}
        }

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct MsgB(u32);
        #[derive(Protocol, Clone, Debug, Serialize, Deserialize)]
        #[protocol(name = "raf.full_audit.wincode_serde_proto_b", remote)]
        enum ProtoB {
            Ping(MsgB),
        }

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. Forged 8-byte wincode_serde payload declaring Vec length = 1_000_000 of ZSTs!
        let forged_vec_len = 1_000_000u64.to_le_bytes();
        let t0 = Instant::now();
        {
            let mut dec = DecodeCtx::new(&sys);
            let mut slice = &forged_vec_len[..];
            let err = SerdeWincodeCodec::decode::<Vec<EmptyBraced>>(&mut slice, &mut dec)
                .expect_err("H6: Vec<EmptyBraced> ZST DoS must fail");
            assert_eq!(err.code, ErrorCode::CollectionTooLarge);
        }
        {
            let mut dec = DecodeCtx::new(&sys);
            let mut slice = &forged_vec_len[..];
            let err = SerdeWincodeCodec::decode::<Vec<EmptyUnit>>(&mut slice, &mut dec)
                .expect_err("H6: Vec<EmptyUnit> ZST DoS must fail");
            assert_eq!(err.code, ErrorCode::CollectionTooLarge);
        }
        {
            // Nested ZST array amplification: 16 * 32 * 32 = 16,384 ZST elements > 4,096 cap
            let forged_nested = 16u64.to_le_bytes();
            let mut dec = DecodeCtx::new(&sys);
            let mut slice = &forged_nested[..];
            let err =
                SerdeWincodeCodec::decode::<Vec<[[EmptyBraced; 32]; 32]>>(&mut slice, &mut dec)
                    .expect_err("H6: Vec<[[EmptyBraced; 32]; 32]> ZST DoS must fail");
            assert_eq!(err.code, ErrorCode::CollectionTooLarge);
        }
        assert!(
            t0.elapsed() < Duration::from_millis(100),
            "ZST DoS rejections must be immediate"
        );

        // 2. Mismatched ActorRef<ProtoA> decoded as ActorRef<ProtoB> must preserve
        //    `ErrorCode::ProtocolMismatch` (not downgrade to `SerializationFailed`).
        let ep = sys
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let actor_a = sys.spawn_ready(ActorA).await.unwrap();
        sys.publish(actor_a.clone(), ep).await.unwrap();

        let mut buf = BytesMut::new();
        {
            let mut enc = EncodeCtx::new(&sys);
            SerdeWincodeCodec::encode(&actor_a, &mut buf, &mut enc).unwrap();
        }
        {
            let mut dec = DecodeCtx::new(&sys);
            let mut slice = &buf[..];
            let err = SerdeWincodeCodec::decode::<ActorRef<ProtoB>>(&mut slice, &mut dec)
                .expect_err("decoding ActorRef<ProtoA> as ActorRef<ProtoB> must fail");
            assert_eq!(
                err.code,
                ErrorCode::ProtocolMismatch,
                "SerdeWincodeCodec must preserve ErrorCode::ProtocolMismatch; got {err:?}"
            );
        }

        drop(actor_a);
        sys.shutdown().await.unwrap();
    }

    /// `HashMap` / `BTreeMap` `WireEncode` enforces `max_frame_size` per entry
    /// so oversized maps abort early with `ErrorCode::FrameTooLarge`.
    #[tokio::test]
    async fn codec_wire_encode_maps_enforce_frame_budget_early() {
        let cfg = ActorSystemConfig {
            max_frame_size: 1024,
            ..ActorSystemConfig::default()
        };
        let sys = ActorSystem::new(cfg).unwrap();

        let mut hm = HashMap::new();
        let mut bm = BTreeMap::new();
        for i in 0..64u64 {
            hm.insert(i, vec![0x5Au8; 64]);
            bm.insert(i, vec![0x5Au8; 64]);
        }

        let mut dst = BytesMut::new();
        let mut enc = EncodeCtx::new(&sys);
        let err_hm = hm.wire_encode(&mut dst, &mut enc).unwrap_err();
        assert_eq!(err_hm.code, ErrorCode::FrameTooLarge);

        dst.clear();
        let err_bm = bm.wire_encode(&mut dst, &mut enc).unwrap_err();
        assert_eq!(err_bm.code, ErrorCode::FrameTooLarge);

        sys.shutdown().await.unwrap();
    }

    /// Exercises `#[derive(WireCodec)]` enum per-variant fixed-size batching,
    /// `#[derive(Protocol)]` jump-table dispatch, and multi-field fixed `OneWay`
    /// protocol variants end-to-end over TCP.
    #[tokio::test]
    async fn codec_fixed_enum_and_protocol_jump_table_roundtrip() {
        #[derive(Clone, Debug, PartialEq, WireCodec)]
        enum MixedWireEnum {
            Empty,
            FixedTuple(u32, i64, bool),
            FixedNamed { a: u16, b: u64 },
            Dynamic { tag: String, payload: Vec<u8> },
        }

        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.full_audit.jump_proto", codec = "raf_binary", remote)]
        enum JumpProto {
            FixedMulti(u32, u64, bool),
            FixedStruct {
                id: u64,
                flags: u16,
            },
            #[request(reply = MixedWireEnum)]
            EchoEnum(MixedWireEnum),
        }

        struct JumpActor {
            multi_sum: Arc<AtomicUsize>,
            done: Arc<Notify>,
        }
        impl Actor for JumpActor {
            type Protocol = JumpProto;
        }
        impl JumpProtoHandler for JumpActor {
            fn handle_fixed_multi(&mut self, _ctx: &mut Context<Self>, a: u32, b: u64, c: bool) {
                let inc = a as usize + b as usize + usize::from(c);
                if self.multi_sum.fetch_add(inc, Ordering::AcqRel) + inc >= 100 {
                    self.done.notify_waiters();
                }
            }
            fn handle_fixed_struct(&mut self, _ctx: &mut Context<Self>, id: u64, flags: u16) {
                let inc = id as usize + flags as usize;
                if self.multi_sum.fetch_add(inc, Ordering::AcqRel) + inc >= 100 {
                    self.done.notify_waiters();
                }
            }
            fn handle_echo_enum(
                &mut self,
                _ctx: &mut Context<Self>,
                msg: MixedWireEnum,
            ) -> MixedWireEnum {
                msg
            }
        }

        let srv = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(321, 3210))),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let cli = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(322, 3220))),
            ..ActorSystemConfig::default()
        })
        .unwrap();

        let ep = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let multi_sum = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(Notify::new());
        let actor = srv
            .spawn_ready(JumpActor {
                multi_sum: Arc::clone(&multi_sum),
                done: Arc::clone(&done),
            })
            .await
            .unwrap();
        srv.publish(actor.clone(), ep).await.unwrap();

        let proxy = cli
            .remote_actor::<JumpProto>(ConnectConfig::tcp(ep.addr))
            .await
            .unwrap();
        let client = cli.async_client();

        // Exercise fixed-size OneWay multi-tuple and named-struct variants!
        client
            .mail(JumpProto::FixedMulti(30, 20, true))
            .send(&proxy)
            .unwrap();
        client
            .mail(JumpProto::FixedStruct { id: 40, flags: 9 })
            .send(&proxy)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), done.notified())
            .await
            .expect("both fixed-size OneWay variants must arrive");
        assert_eq!(multi_sum.load(Ordering::Acquire), 100);

        // Exercise all enum variants (unit, fixed tuple, fixed named, dynamic)
        for sample in [
            MixedWireEnum::Empty,
            MixedWireEnum::FixedTuple(42, -999, true),
            MixedWireEnum::FixedNamed {
                a: 0xBEEF,
                b: 0x0102_0304_0506_0708,
            },
            MixedWireEnum::Dynamic {
                tag: "hello".into(),
                payload: vec![1, 2, 3, 4, 5],
            },
        ] {
            let reply = client
                .mail(sample.clone())
                .request(&proxy, Duration::from_secs(3))
                .await
                .unwrap();
            assert_eq!(reply, sample);
        }

        // Also test `[u64; 16]` array decode via `wire_buf::try_build_array`
        let arr: [u64; 16] = std::array::from_fn(|i| (i as u64 + 1) * 111);
        let mut raw = BytesMut::new();
        {
            let mut enc = EncodeCtx::new(&srv);
            arr.wire_encode(&mut raw, &mut enc).unwrap();
        }
        {
            let mut rd: &[u8] = &raw;
            let mut dec = DecodeCtx::new(&srv);
            let decoded = <[u64; 16]>::wire_decode(&mut rd, &mut dec).unwrap();
            assert_eq!(decoded, arr);
            assert!(rd.is_empty());
        }

        drop(proxy);
        drop(actor);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    /// `ConnectConfig::tcp("127.0.0.1:0")` must be rejected by `validate()`.
    #[test]
    fn config_connect_rejects_zero_port() {
        let cfg = ConnectConfig::tcp("127.0.0.1:0".parse().unwrap());
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
    }

    /// H4: Control/response retries across `retire_writes` during connection
    /// supersession complete cleanly without dropping replies.
    #[tokio::test]
    async fn h4_control_and_response_survive_connection_supersession() {
        let sys_a = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(331, 3310))),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let sys_b = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(Arc::new(DeterministicIdentityGenerator::new(332, 3320))),
            ..ActorSystemConfig::default()
        })
        .unwrap();

        let ep_a = sys_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = sys_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let actor_b = sys_b.spawn_ready(TaggedActor(444)).await.unwrap();
        sys_b.publish(actor_b.clone(), ep_b).await.unwrap();

        let proxy_b = sys_a
            .remote_actor::<TaggedProto>(ConnectConfig::tcp(ep_b.addr))
            .await
            .unwrap();
        let client = sys_a.async_client();

        // Trigger concurrent reverse connect from B -> A while firing RPCs from A -> B.
        let reconnect_task = {
            let b = sys_b.clone();
            let a_addr = ep_a.addr;
            tokio::spawn(async move {
                let _ = b.connect(ConnectConfig::tcp(a_addr)).await;
            })
        };

        for _ in 0..32 {
            let ans = client
                .mail(TagReq)
                .request(&proxy_b, Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(ans, 444);
        }
        reconnect_task.await.unwrap();

        drop(proxy_b);
        drop(actor_b);
        sys_a.shutdown().await.unwrap();
        sys_b.shutdown().await.unwrap();
    }
}

// ── 5. `raf::io` TCP/UDP Bug & Perf Regressions ──────────────────────────────

#[cfg(feature = "io")]
mod io_regressions {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use bytes::{BufMut, Bytes, BytesMut};
    use raf::io::{
        LengthEndian, ReadPolicy, TcpClient, TcpConnConfig, TcpConnEvent, TcpServer,
        TcpServerConfig, UdpConfig, UdpEndpoint, UdpEvent,
    };

    use super::*;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.full_audit.udp_sink")]
    enum UdpSinkProto {
        Ev(UdpEvent),
    }

    struct UdpSinkActor {
        got: Arc<std::sync::Mutex<Vec<Bytes>>>,
        notify: Arc<Notify>,
    }

    impl Actor for UdpSinkActor {
        type Protocol = UdpSinkProto;
    }

    impl UdpSinkProtoHandler for UdpSinkActor {
        fn handle_ev(&mut self, _ctx: &mut Context<Self>, ev: UdpEvent) {
            if let UdpEvent::Datagram { data, .. } = ev {
                self.got.lock().unwrap().push(data);
                self.notify.notify_waiters();
            }
        }
    }

    /// `UdpHandle::close()` MUST drop the OS socket FD promptly even while
    /// cloned `UdpHandle` instances remain alive, allowing immediate rebind of
    /// the exact same port without `EADDRINUSE`.
    #[tokio::test]
    async fn io_udp_close_releases_fd_while_cloned_handle_alive() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let sink = sys
            .spawn_ready(UdpSinkActor {
                got: Arc::new(std::sync::Mutex::new(Vec::new())),
                notify: Arc::new(Notify::new()),
            })
            .await
            .unwrap();

        let cfg = UdpConfig {
            reuse_address: false,
            reuse_port: false,
            ..UdpConfig::default()
        };
        let handle = UdpEndpoint::bind(
            &sys,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            cfg,
            sink.clone(),
            UdpSinkProto::Ev,
        )
        .await
        .unwrap();
        let bound_addr = handle.local_addr();
        let kept_clone = handle.clone();

        handle.close();
        drop(handle);

        // Even with `kept_clone` still alive, the OS FD must be released swiftly
        // so binding the exact same address without SO_REUSEADDR succeeds.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            match std::net::UdpSocket::bind(bound_addr) {
                Ok(rebound) => {
                    assert_eq!(rebound.local_addr().unwrap(), bound_addr);
                    break;
                }
                Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(err) => {
                    panic!("UDP socket FD still held after close() while clone alive: {err}");
                }
            }
        }

        assert!(kept_clone.is_closed());
        drop(kept_clone);
        drop(sink);
        sys.shutdown().await.unwrap();
    }

    /// `UdpEndpoint::connect` refreshes `local_addr()` from `0.0.0.0:port` to
    /// the kernel-selected concrete interface IP and roundtrips datagrams.
    #[tokio::test]
    async fn io_udp_connect_refreshes_local_addr_and_roundtrips() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let srv_got = Arc::new(std::sync::Mutex::new(Vec::new()));
        let srv_notify = Arc::new(Notify::new());
        let srv_sink = sys
            .spawn_ready(UdpSinkActor {
                got: Arc::clone(&srv_got),
                notify: Arc::clone(&srv_notify),
            })
            .await
            .unwrap();
        let cli_sink = sys
            .spawn_ready(UdpSinkActor {
                got: Arc::new(std::sync::Mutex::new(Vec::new())),
                notify: Arc::new(Notify::new()),
            })
            .await
            .unwrap();

        let srv_udp = UdpEndpoint::bind(
            &sys,
            "127.0.0.1:0".parse().unwrap(),
            UdpConfig::default(),
            srv_sink.clone(),
            UdpSinkProto::Ev,
        )
        .await
        .unwrap();
        let cli_udp = UdpEndpoint::connect(
            &sys,
            "0.0.0.0:0".parse().unwrap(),
            srv_udp.local_addr(),
            UdpConfig::default(),
            cli_sink.clone(),
            UdpSinkProto::Ev,
        )
        .await
        .unwrap();

        assert_eq!(
            cli_udp.local_addr().ip(),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            "UdpEndpoint::connect must refresh unspecified 0.0.0.0 to concrete local IP"
        );

        cli_udp.try_send(Bytes::from_static(b"udp-hello")).unwrap();
        tokio::time::timeout(Duration::from_secs(3), srv_notify.notified())
            .await
            .expect("connected UDP datagram must arrive");
        assert_eq!(
            srv_got.lock().unwrap().as_slice(),
            &[Bytes::from_static(b"udp-hello")]
        );

        cli_udp.close();
        srv_udp.close();
        drop(cli_sink);
        drop(srv_sink);
        sys.shutdown().await.unwrap();
    }

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.full_audit.tcp_sink")]
    enum TcpSinkProto {
        Ev(TcpConnEvent),
    }

    struct TcpCollector {
        frames: Arc<std::sync::Mutex<Vec<Bytes>>>,
        expected: usize,
        done: Arc<Notify>,
    }

    impl Actor for TcpCollector {
        type Protocol = TcpSinkProto;
    }

    impl TcpSinkProtoHandler for TcpCollector {
        fn handle_ev(&mut self, _ctx: &mut Context<Self>, ev: TcpConnEvent) {
            if let TcpConnEvent::Data { data, .. } = ev {
                let mut g = self.frames.lock().unwrap();
                g.push(data);
                if g.len() == self.expected {
                    self.done.notify_waiters();
                }
            }
        }
    }

    /// Mixed small + large (>64 KiB) bursts through `TcpWriterHandle` MUST
    /// coalesce without truncating or corrupting frame order.
    #[tokio::test]
    async fn io_tcp_writer_coalesces_bursts_above_64kib_without_corruption() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let payloads: Vec<Vec<u8>> = vec![
            vec![0x11u8; 128],
            vec![0x22u8; 96 * 1024], // > 64 KiB
            vec![0x33u8; 256],
            vec![0x44u8; 160 * 1024], // > 64 KiB
            vec![0x55u8; 512],
            vec![0x66u8; 70 * 1024], // > 64 KiB
        ];
        let expected_count = payloads.len();

        let frames = Arc::new(std::sync::Mutex::new(Vec::new()));
        let done = Arc::new(Notify::new());
        let frames_cl = Arc::clone(&frames);
        let done_cl = Arc::clone(&done);

        let srv_cfg = TcpServerConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            conn: TcpConnConfig {
                read_policy: ReadPolicy::LengthPrefixed {
                    header_bytes: 4,
                    max_frame_len: 1024 * 1024,
                    endian: LengthEndian::Big,
                    include_header: false,
                },
                ..TcpConnConfig::default()
            },
            ..TcpServerConfig::default()
        };

        let sys_accept = sys.clone();
        let srv_handle = TcpServer::bind_per_connection(
            &sys,
            srv_cfg,
            move |_conn_id, _peer, _writer, _ctrl| {
                let a = sys_accept
                    .spawn(TcpCollector {
                        frames: Arc::clone(&frames_cl),
                        expected: expected_count,
                        done: Arc::clone(&done_cl),
                    })
                    .unwrap();
                Ok((a, TcpSinkProto::Ev))
            },
        )
        .await
        .unwrap();

        let cli_sink = sys
            .spawn_ready(TcpCollector {
                frames: Arc::new(std::sync::Mutex::new(Vec::new())),
                expected: usize::MAX,
                done: Arc::new(Notify::new()),
            })
            .await
            .unwrap();
        let conn = TcpClient::connect(
            &sys,
            srv_handle.local_addr(),
            TcpConnConfig::default(),
            cli_sink.clone(),
            TcpSinkProto::Ev,
        )
        .await
        .unwrap();

        for p in &payloads {
            let mut framed = BytesMut::with_capacity(4 + p.len());
            framed.put_u32(p.len() as u32);
            framed.put_slice(p);
            conn.writer().write_async(framed.freeze()).await.unwrap();
        }

        tokio::time::timeout(Duration::from_secs(5), done.notified())
            .await
            .expect("all 6 mixed small+large TCP frames must arrive intact");

        {
            let got = frames.lock().unwrap();
            assert_eq!(got.len(), payloads.len());
            for (idx, (actual, expected)) in got.iter().zip(payloads.iter()).enumerate() {
                assert_eq!(
                    actual.as_ref(),
                    expected.as_slice(),
                    "frame {idx} corrupted across >64 KiB coalesced write burst"
                );
            }
        }

        conn.close();
        srv_handle.close();
        drop(cli_sink);
        sys.shutdown().await.unwrap();
    }
}
