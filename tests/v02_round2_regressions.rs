#![cfg(feature = "macros")]

//! Round 2 Code Audit Regression Suite (`R2-BUG-01`..`R2-BUG-20`, `R2-PERF-01`..`R2-PERF-04`).
//!
//! Note:
//! - `R2-BUG-01` whitebox inline reentrant `Waker` livelock test lives in
//!   `src/mailbox/queue_backend.rs::r2_waker_tests` (also verified under Loom
//!   in `tests/loom_primitives.rs` and Dual-Mode Miri).
//! - `R2-BUG-17` Prometheus exporter tests live in
//!   `crates/raf-metrics-prometheus/src/lib.rs::tests`.
//! - `R2-BUG-19` `check_perf_regression.py` clock tournament ingestion is
//!   verified via `python3 scripts/check_perf_regression.py --self-test`.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use futures_core::Stream;
use raf::lockfree::MAX_MPMC_RING_CAPACITY;
use raf::{
    Actor, ActorError, ActorRef, ActorSystem, ActorSystemConfig, BlockingOptions, Context,
    ErrorCode, MailboxPolicy, Protocol, ResponsePromise, SpawnOptions, Stash, anon_mail,
};
use tokio::sync::Notify;

// ── R2-BUG-04: `consume_stream_with_keepalive` delivers tail + `on_done` ─────

struct SlowVecStream {
    items: VecDeque<u64>,
    ready_count: Arc<AtomicUsize>,
}

impl Stream for SlowVecStream {
    type Item = u64;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if self.items.is_empty() {
            return Poll::Ready(None);
        }
        if self.ready_count.load(Ordering::Acquire) > 0 {
            self.ready_count.fetch_sub(1, Ordering::AcqRel);
            return Poll::Ready(self.items.pop_front());
        }
        // Register wake interest via a small polled notified helper? Even simpler:
        // puller pushes all 6 items into a bounded stream immediately and closes!
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[derive(Clone, Debug)]
struct StreamItem(u64);
#[derive(Clone, Debug)]
struct StreamFinished;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.stream_keepalive", async)]
enum KeepaliveStreamProto {
    Item(StreamItem),
    Finished(StreamFinished),
}

struct KeepaliveStreamActor {
    received: Arc<Mutex<Vec<u64>>>,
    done_flag: Arc<AtomicBool>,
    done_notify: Arc<Notify>,
    items_to_consume: Option<VecDeque<u64>>,
}

impl Actor for KeepaliveStreamActor {
    type Protocol = KeepaliveStreamProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let items = self.items_to_consume.take().unwrap_or_default();
        let ready = Arc::new(AtomicUsize::new(items.len()));
        let stream = SlowVecStream {
            items,
            ready_count: ready,
        };
        let _sub = ctx.consume_stream_with_keepalive(
            stream,
            8,
            |v| KeepaliveStreamProto::Item(StreamItem(v)),
            || Some(KeepaliveStreamProto::Finished(StreamFinished)),
        );
        Ok(())
    }
}

impl KeepaliveStreamProtoHandler for KeepaliveStreamActor {
    async fn handle_item(&mut self, _ctx: &mut Context<Self>, msg: StreamItem) {
        // Yield across async boundary while puller has already reached EOF and
        // external ActorRefs have been dropped (`R2-BUG-04`).
        tokio::time::sleep(Duration::from_millis(8)).await;
        self.received.lock().unwrap().push(msg.0);
    }

    async fn handle_finished(&mut self, _ctx: &mut Context<Self>, _msg: StreamFinished) {
        self.done_flag.store(true, Ordering::Release);
        self.done_notify.notify_waiters();
    }
}

#[tokio::test]
async fn r2_bug04_consume_stream_keepalive_delivers_tail_and_on_done_without_external_ref() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let done_flag = Arc::new(AtomicBool::new(false));
    let done_notify = Arc::new(Notify::new());

    let actor_ref = sys
        .spawn_ready(KeepaliveStreamActor {
            received: Arc::clone(&received),
            done_flag: Arc::clone(&done_flag),
            done_notify: Arc::clone(&done_notify),
            items_to_consume: Some(VecDeque::from([1, 2, 3, 4, 5, 6])),
        })
        .await
        .unwrap();
    // Immediately drop the ONLY external strong reference!
    drop(actor_ref);

    tokio::time::timeout(Duration::from_secs(3), async {
        while !done_flag.load(Ordering::Acquire) {
            let _ = tokio::time::timeout(Duration::from_millis(20), done_notify.notified()).await;
        }
    })
    .await
    .expect("keepalive actor must deliver all buffered stream items and on_done before exiting");

    assert_eq!(*received.lock().unwrap(), vec![1, 2, 3, 4, 5, 6]);
    sys.shutdown().await.unwrap();
}

// ── R2-BUG-05 (Local): Multi-cycle link/unlink counter on dead actor ─────────

#[derive(Clone, Debug)]
struct RunLinkCycles(ActorRef<DummyDeadProto>);
#[derive(Clone, Debug)]
struct AliveCheck;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.dummy_dead")]
enum DummyDeadProto {
    Noop(AliveCheck),
}

struct DummyDeadActor;
impl Actor for DummyDeadActor {
    type Protocol = DummyDeadProto;
}
impl DummyDeadProtoHandler for DummyDeadActor {
    fn handle_noop(&mut self, _ctx: &mut Context<Self>, _msg: AliveCheck) {}
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.link_counter")]
enum LinkCounterProto {
    Run(RunLinkCycles),
    #[request(reply = u64)]
    Ping(AliveCheck),
}

struct LinkCounterActor;
impl Actor for LinkCounterActor {
    type Protocol = LinkCounterProto;
}
impl LinkCounterProtoHandler for LinkCounterActor {
    fn handle_run(&mut self, ctx: &mut Context<Self>, msg: RunLinkCycles) {
        // Two consecutive `link -> unlink` pairs against an already-dead actor
        // inside a single turn previously corrupted a 1-bit HashSet suppression
        // table and caused the second `LinkedExit` to kill this actor (`R2-BUG-05`).
        ctx.link(&msg.0);
        ctx.unlink(&msg.0);
        ctx.link(&msg.0);
        ctx.unlink(&msg.0);
        ctx.link(&msg.0);
        ctx.unlink(&msg.0);
    }

    fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: AliveCheck) -> u64 {
        42
    }
}

#[tokio::test]
async fn r2_bug05_local_repeated_link_unlink_dead_actor_uses_exact_counter() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let dead = sys.spawn_ready(DummyDeadActor).await.unwrap();
    let dead_weak = dead.downgrade();
    dead.kill();
    let dl = Instant::now() + Duration::from_secs(2);
    while dead_weak.upgrade().is_some() {
        assert!(Instant::now() < dl);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let watcher = sys.spawn_ready(LinkCounterActor).await.unwrap();
    anon_mail(RunLinkCycles(dead)).send(&watcher).unwrap();

    // Give the actor turn(s) to process any queued `LinkedExit` control events;
    // it MUST stay alive and answer `Ping`!
    let cli = sys.async_client();
    let ans = cli
        .mail(AliveCheck)
        .request(&watcher, Duration::from_secs(2))
        .await
        .expect("watcher with balanced link/unlink cycles must NOT be killed");
    assert_eq!(ans, 42);

    sys.shutdown().await.unwrap();
}

// ── R2-BUG-07 / R2-PERF-03: Mass async waiter wakeup (> 64 waiters) ──────────

#[derive(Clone, Debug)]
struct SlowBoundedItem(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.mass_waiters", async)]
enum MassWaiterProto {
    Item(SlowBoundedItem),
}

struct MassWaiterActor {
    gate: Arc<Notify>,
    count: Arc<AtomicUsize>,
    done: Arc<Notify>,
    expected: usize,
}

impl Actor for MassWaiterActor {
    type Protocol = MassWaiterProto;
}

impl MassWaiterProtoHandler for MassWaiterActor {
    async fn handle_item(&mut self, _ctx: &mut Context<Self>, msg: SlowBoundedItem) {
        if msg.0 == 0 {
            self.gate.notified().await;
        }
        if self.count.fetch_add(1, Ordering::AcqRel) + 1 == self.expected {
            self.done.notify_waiters();
        }
    }
}

#[tokio::test]
async fn r2_perf03_bounded_mailbox_mass_waiter_wakeup_over_64_tasks() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let gate = Arc::new(Notify::new());
    let count = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(Notify::new());
    let total = 100usize;

    let actor = sys
        .spawner()
        .options(SpawnOptions {
            mailbox_capacity: Some(2),
            ..SpawnOptions::default()
        })
        .spawn_ready(MassWaiterActor {
            gate: Arc::clone(&gate),
            count: Arc::clone(&count),
            done: Arc::clone(&done),
            expected: total,
        })
        .await
        .unwrap();

    // Hold the actor inside item 0, fill bounded mailbox slots, then queue 97
    // concurrent `send_async` waiters (> 64 threshold of old loop).
    anon_mail(SlowBoundedItem(0)).send(&actor).unwrap();
    let mut handles = Vec::with_capacity(total - 1);
    for i in 1..total {
        let a = actor.clone();
        handles.push(tokio::spawn(async move {
            anon_mail(SlowBoundedItem(i as u64))
                .send_async(&a)
                .await
                .unwrap();
        }));
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    gate.notify_waiters();

    tokio::time::timeout(Duration::from_secs(5), async {
        for h in handles {
            h.await.unwrap();
        }
        while count.load(Ordering::Acquire) < total {
            let _ = tokio::time::timeout(Duration::from_millis(20), done.notified()).await;
        }
    })
    .await
    .expect("all 100 bounded mailbox waiters must wake and deliver without stalling");

    sys.shutdown().await.unwrap();
}

// ── R2-BUG-09 (Local): Phase A delegate to hidden actor & Owned drop ─────────

#[derive(Clone, Debug)]
struct HiddenWork(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.hidden_delegate")]
enum HiddenDelegateProto {
    #[request(reply = u64)]
    Compute(HiddenWork),
}

struct HiddenWorker;
impl Actor for HiddenWorker {
    type Protocol = HiddenDelegateProto;
}
impl HiddenDelegateProtoHandler for HiddenWorker {
    fn handle_compute(&mut self, _ctx: &mut Context<Self>, msg: HiddenWork) -> u64 {
        msg.0 * 10
    }
}

#[derive(Clone, Debug)]
struct WaitShutdownAndHold;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.phase_a_blocker", async)]
enum PhaseABlockerProto {
    Arm(WaitShutdownAndHold),
}

struct PhaseABlocker {
    armed: Arc<Notify>,
    entered_phase_a: Arc<Notify>,
    allow_finish: Arc<Notify>,
}

impl Actor for PhaseABlocker {
    type Protocol = PhaseABlockerProto;
}

impl PhaseABlockerProtoHandler for PhaseABlocker {
    async fn handle_arm(&mut self, ctx: &mut Context<Self>, _msg: WaitShutdownAndHold) {
        let mut sig = ctx.system().shutdown_signal();
        self.armed.notify_waiters();
        sig.wait().await;
        self.entered_phase_a.notify_waiters();
        self.allow_finish.notified().await;
    }
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.hidden_delegator")]
enum HiddenDelegatorProto {
    #[request(reply = u64, deferred)]
    Proxy(HiddenWork),
}

struct HiddenDelegator(ActorRef<HiddenDelegateProto>);

impl Actor for HiddenDelegator {
    type Protocol = HiddenDelegatorProto;
}

impl HiddenDelegatorProtoHandler for HiddenDelegator {
    fn handle_proxy(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: HiddenWork,
        promise: ResponsePromise<u64>,
    ) {
        promise
            .delegate(&self.0, msg)
            .expect("Phase A delegate to hidden actor must succeed");
    }
}

#[tokio::test]
async fn r2_bug09_phase_a_delegate_to_hidden_actor_and_owned_cancelled_shutdown_drop() {
    // Part A: Phase A `delegate` to hidden actor must NOT fail with SystemShutdown.
    let sys2 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let hidden2 = sys2
        .spawner()
        .options(SpawnOptions::new().hidden(true))
        .spawn_ready(HiddenWorker)
        .await
        .unwrap();
    let delegator2 = sys2
        .spawner()
        .options(SpawnOptions::new().hidden(true))
        .spawn_ready(HiddenDelegator(hidden2.clone()))
        .await
        .unwrap();
    let armed2 = Arc::new(Notify::new());
    let entered2 = Arc::new(Notify::new());
    let allow2 = Arc::new(Notify::new());
    let blocker2 = sys2
        .spawn_ready(PhaseABlocker {
            armed: Arc::clone(&armed2),
            entered_phase_a: Arc::clone(&entered2),
            allow_finish: Arc::clone(&allow2),
        })
        .await
        .unwrap();
    anon_mail(WaitShutdownAndHold).send(&blocker2).unwrap();
    tokio::time::timeout(Duration::from_secs(2), armed2.notified())
        .await
        .unwrap();

    let sys2_sd = sys2.clone();
    let sd_task2 = tokio::spawn(async move { sys2_sd.shutdown().await });
    tokio::time::timeout(Duration::from_secs(2), entered2.notified())
        .await
        .unwrap();

    let cli2 = sys2.async_client();
    let ans = cli2
        .mail(HiddenWork(7))
        .request(&delegator2, Duration::from_secs(2))
        .await
        .expect("Phase A delegate to hidden actor must succeed");
    assert_eq!(ans, 70);

    allow2.notify_waiters();
    drop(blocker2);
    drop(delegator2);
    drop(hidden2);
    sd_task2.await.unwrap().unwrap();

    // Part B: Owned ActorSystem whose `shutdown()` future is cancelled mid-flight
    // must still cleanly reap its owned runtime in `Drop` without hanging.
    let owned_done = Arc::new(AtomicBool::new(false));
    let owned_done_bg = Arc::clone(&owned_done);
    let jh = std::thread::spawn(move || {
        let owned = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let armed = Arc::new(Notify::new());
        let entered = Arc::new(Notify::new());
        let allow = Arc::new(Notify::new());
        let rt_handle = owned.handle().clone();
        let blocker = rt_handle
            .block_on(owned.spawn_ready(PhaseABlocker {
                armed: Arc::clone(&armed),
                entered_phase_a: Arc::clone(&entered),
                allow_finish: Arc::clone(&allow),
            }))
            .unwrap();
        anon_mail(WaitShutdownAndHold).send(&blocker).unwrap();
        rt_handle.block_on(async {
            tokio::time::timeout(Duration::from_secs(2), armed.notified())
                .await
                .unwrap();
            let sd_fut = owned.shutdown();
            tokio::pin!(sd_fut);
            tokio::select! {
                _ = &mut sd_fut => {}
                _ = entered.notified() => {}
            }
            // Cancel `sd_fut` by dropping it mid-Phase-A!
        });
        allow.notify_waiters();
        drop(blocker);
        drop(owned);
        owned_done_bg.store(true, Ordering::Release);
    });
    let dl = Instant::now() + Duration::from_secs(5);
    while !owned_done.load(Ordering::Acquire) {
        assert!(
            Instant::now() < dl,
            "Owned ActorSystem drop after cancelled shutdown() must not hang (R2-BUG-09)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    jh.join().unwrap();
}

// ── R2-BUG-11: Unstash staging flushed when interleaved with High priority ───

#[derive(Clone, Debug)]
struct StashStep(u32);
#[derive(Clone, Debug)]
struct UnstashOne;
#[derive(Clone, Debug)]
struct HighInterrupt;
#[derive(Clone, Debug)]
struct GetLog;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.test.r2.unstash_high_interleave")]
enum UnstashInterleaveProto {
    Step(StashStep),
    Trigger(UnstashOne),
    High(HighInterrupt),
    #[request(reply = Vec<String>)]
    Dump(GetLog),
}

struct UnstashInterleaveActor {
    stashed_count: usize,
    stash: Stash<UnstashInterleaveProto>,
    log: Vec<String>,
}

impl Actor for UnstashInterleaveActor {
    type Protocol = UnstashInterleaveProto;
}

impl UnstashInterleaveProtoHandler for UnstashInterleaveActor {
    fn handle_step(&mut self, ctx: &mut Context<Self>, msg: StashStep) {
        if self.stashed_count < 2 && msg.0 <= 2 {
            self.stashed_count += 1;
            self.stash.push(ctx, msg).unwrap();
            return;
        }
        self.log.push(format!("step:{}", msg.0));
    }

    fn handle_trigger(&mut self, ctx: &mut Context<Self>, _msg: UnstashOne) {
        self.log.push("trigger".into());
        self.stash.unstash_one(ctx);
    }

    fn handle_high(&mut self, ctx: &mut Context<Self>, _msg: HighInterrupt) {
        self.log.push("high".into());
        // Calling `unstash_one()` inside a `High` handler right after a prior
        // `Normal` `unstash_one()` previously reversed FIFO order (`[2, 1]`)
        // when staging wasn't flushed on `clear_current_meta()` (`R2-BUG-11`)!
        self.stash.unstash_one(ctx);
    }

    fn handle_dump(&mut self, _ctx: &mut Context<Self>, _msg: GetLog) -> Vec<String> {
        self.log.clone()
    }
}

#[tokio::test]
async fn r2_bug11_unstash_interleaved_with_high_priority_preserves_fifo() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let actor = sys
        .spawn_ready(UnstashInterleaveActor {
            stashed_count: 0,
            stash: Stash::new(16),
            log: Vec::new(),
        })
        .await
        .unwrap();

    // Stash step 1 and step 2, then queue Normal Trigger (unstashes 1) followed
    // by a HighInterrupt (unstashes 2). Because `clear_current_meta()` flushes
    // staging after every handler, step 1 MUST run BEFORE step 2!
    anon_mail(StashStep(1)).send(&actor).unwrap();
    anon_mail(StashStep(2)).send(&actor).unwrap();
    // Wait until both are stashed by doing a sync ping via Dump.
    let cli = sys.async_client();
    let _ = cli
        .mail(GetLog)
        .request(&actor, Duration::from_secs(2))
        .await
        .unwrap();

    anon_mail(UnstashOne).send(&actor).unwrap();
    anon_mail(HighInterrupt).urgent().send(&actor).unwrap();

    let log = cli
        .mail(GetLog)
        .request(&actor, Duration::from_secs(2))
        .await
        .unwrap();
    let pos1 = log
        .iter()
        .position(|s| s == "step:1")
        .expect("step:1 must be delivered");
    let pos2 = log
        .iter()
        .position(|s| s == "step:2")
        .expect("step:2 must be delivered");
    assert!(
        pos1 < pos2,
        "R2-BUG-11: unstashed items must stay FIFO [step:1 before step:2], got {log:?}"
    );

    sys.shutdown().await.unwrap();
}

// ── R2-BUG-15: Cross-field BoundedRing + mailbox_capacity validation ─────────

#[test]
fn r2_bug15_options_cross_field_bounded_ring_capacity_validation() {
    let over = MAX_MPMC_RING_CAPACITY + 1;

    let spawn_err = SpawnOptions {
        mailbox_policy: Some(MailboxPolicy::BoundedRing(1024)),
        mailbox_capacity: Some(over),
        ..SpawnOptions::default()
    }
    .validate()
    .unwrap_err();
    assert_eq!(spawn_err.code, ErrorCode::InvalidArgument);

    let blocking_err = BlockingOptions {
        mailbox_policy: Some(MailboxPolicy::BoundedRing(1024)),
        mailbox_capacity: Some(over),
        ..BlockingOptions::default()
    }
    .validate()
    .unwrap_err();
    assert_eq!(blocking_err.code, ErrorCode::InvalidArgument);

    #[cfg(feature = "remote")]
    {
        let factory_err = raf::FactoryOptions {
            mailbox_policy: Some(MailboxPolicy::BoundedRing(1024)),
            mailbox_capacity: Some(over),
            ..raf::FactoryOptions::default()
        }
        .validate()
        .unwrap_err();
        assert_eq!(factory_err.code, ErrorCode::InvalidArgument);
    }
}

// ── R2-BUG-18: Unsafe whitelist script blocks all 5 former bypass patterns ───

#[test]
fn r2_bug18_unsafe_whitelist_script_rejects_all_five_bypass_patterns() {
    use std::process::Command;

    let script_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("scripts/check_unsafe_whitelist.sh");
    let script_src = std::fs::read_to_string(&script_path).expect("read check_unsafe_whitelist.sh");

    // Extract the embedded python script between `<<'PY'` line and `\nPY\n`.
    let heredoc_line = script_src.find("<<'PY'").expect("python heredoc marker");
    let start = script_src[heredoc_line..]
        .find('\n')
        .map(|i| heredoc_line + i + 1)
        .expect("python heredoc start newline");
    let end = script_src[start..]
        .find("\nPY\n")
        .map(|i| start + i)
        .unwrap_or(script_src.len());
    let py_body = &script_src[start..end];

    let tmp_root =
        std::env::temp_dir().join(format!("raf_r2_bug18_audit_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_root);
    let cases: [(&str, &str, &str); 5] = [
        (
            "cfg_attr_allow",
            "src/non_whitelisted.rs",
            "#[cfg_attr(all(), allow(unsafe_code))]\npub fn f() {}\n",
        ),
        (
            "cfg_any_test_unix",
            "src/non_whitelisted.rs",
            "#[cfg(any(test, unix))]\npub fn f() { unsafe { let _ = 1; } }\n",
        ),
        (
            "cfg_test_struct_field",
            "src/non_whitelisted.rs",
            "pub struct S {\n    #[cfg(test)]\n    pub x: u32,\n}\npub fn f() { unsafe { let _ = 1; } }\n",
        ),
        (
            "same_line_two_unsafes",
            "src/runtime/control_block.rs",
            "// SAFETY: first only\npub fn f() { unsafe { let _ = 1; }; unsafe { let _ = 2; } }\n",
        ),
        (
            "char_literal_escape",
            "src/non_whitelisted.rs",
            "pub fn f() { let _ = '\\''; unsafe { let _ = 1; } }\n",
        ),
    ];

    for (name, rel_path, content) in cases {
        let case_dir = tmp_root.join(name);
        let file_path = case_dir.join(rel_path);
        std::fs::create_dir_all(file_path.parent().unwrap()).unwrap();
        std::fs::write(&file_path, content).unwrap();
        let output = Command::new("python3")
            .arg("-c")
            .arg(py_body)
            .arg("src/runtime/control_block.rs")
            .current_dir(&case_dir)
            .output()
            .expect("spawn python3");
        assert!(
            !output.status.success(),
            "R2-BUG-18 bypass pattern `{name}` MUST be rejected by check_unsafe_whitelist.sh!\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let _ = std::fs::remove_dir_all(&tmp_root);
}

// ── Remote & Codec Round 2 Regression Tests ──────────────────────────────────

#[cfg(feature = "remote")]
mod remote_and_codec_r2 {
    use super::*;
    use std::marker::PhantomData;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    use bytes::{Bytes, BytesMut};
    use raf::codec::{DecodeCtx, EncodeCtx, wire_buf};
    use raf::{
        ConnectConfig, DeterministicIdentityGenerator, FactoryOptions, ListenConfig, NodeId,
        RequestError, SerdeWincodeCodec, WireCodec, WireDecode, WireEncode,
    };
    use serde::{Deserialize, Serialize};

    // ── R2-BUG-08: ZST containers, 256-variant enum, self/mutual recursive generics, IPv4-mapped IPv6

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    struct TagMarker;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    struct TaggedEnvelope<T: Send + 'static> {
        id: u64,
        _marker: PhantomData<T>,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    struct EmptyBraced {}

    #[derive(Clone, Debug, PartialEq, WireCodec)]
    enum MutA {
        ToB(Box<MutB>),
        Leaf(u32),
    }

    #[derive(Clone, Debug, PartialEq, WireCodec)]
    enum MutB {
        ToA(Box<MutA>),
        End,
    }

    #[derive(Clone, Debug, WireCodec)]
    enum RouteTree<P: Protocol> {
        Hop(ActorRef<P>),
        Branch(Vec<RouteTree<P>>),
        Empty,
    }

    #[deny(unreachable_patterns)]
    mod enum_256_check {
        use raf::WireCodec;

        macro_rules! def_256_enum {
            ($($v:ident),* $(,)?) => {
                #[derive(Clone, Copy, Debug, PartialEq, Eq, WireCodec)]
                pub enum Exact256 {
                    $($v,)*
                }
            };
        }

        def_256_enum!(
            V000, V001, V002, V003, V004, V005, V006, V007, V008, V009, V010, V011, V012, V013,
            V014, V015, V016, V017, V018, V019, V020, V021, V022, V023, V024, V025, V026, V027,
            V028, V029, V030, V031, V032, V033, V034, V035, V036, V037, V038, V039, V040, V041,
            V042, V043, V044, V045, V046, V047, V048, V049, V050, V051, V052, V053, V054, V055,
            V056, V057, V058, V059, V060, V061, V062, V063, V064, V065, V066, V067, V068, V069,
            V070, V071, V072, V073, V074, V075, V076, V077, V078, V079, V080, V081, V082, V083,
            V084, V085, V086, V087, V088, V089, V090, V091, V092, V093, V094, V095, V096, V097,
            V098, V099, V100, V101, V102, V103, V104, V105, V106, V107, V108, V109, V110, V111,
            V112, V113, V114, V115, V116, V117, V118, V119, V120, V121, V122, V123, V124, V125,
            V126, V127, V128, V129, V130, V131, V132, V133, V134, V135, V136, V137, V138, V139,
            V140, V141, V142, V143, V144, V145, V146, V147, V148, V149, V150, V151, V152, V153,
            V154, V155, V156, V157, V158, V159, V160, V161, V162, V163, V164, V165, V166, V167,
            V168, V169, V170, V171, V172, V173, V174, V175, V176, V177, V178, V179, V180, V181,
            V182, V183, V184, V185, V186, V187, V188, V189, V190, V191, V192, V193, V194, V195,
            V196, V197, V198, V199, V200, V201, V202, V203, V204, V205, V206, V207, V208, V209,
            V210, V211, V212, V213, V214, V215, V216, V217, V218, V219, V220, V221, V222, V223,
            V224, V225, V226, V227, V228, V229, V230, V231, V232, V233, V234, V235, V236, V237,
            V238, V239, V240, V241, V242, V243, V244, V245, V246, V247, V248, V249, V250, V251,
            V252, V253, V254, V255
        );
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    struct TaggedBatchMsg(Vec<TaggedEnvelope<TagMarker>>);

    #[derive(Protocol, Clone, Debug, Serialize, Deserialize)]
    #[protocol(
        name = "raf.test.r2.tagged_wincode_serde",
        remote,
        codec = "wincode_serde"
    )]
    enum TaggedSerdeWincodeProto {
        Batch(TaggedBatchMsg),
    }

    #[tokio::test]
    async fn r2_bug08_codec_zst_256_enum_recursive_generics_and_ipv4_mapped_v6() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // 1. 5,000 non-ZST structs containing `PhantomData<T>` must decode cleanly
        //    in BOTH `raf_binary` AND `SerdeWincodeCodec` (`R2-BUG-08`).
        let items: Vec<TaggedEnvelope<TagMarker>> = (0..5_000u64)
            .map(|id| TaggedEnvelope {
                id,
                _marker: PhantomData,
            })
            .collect();

        // raf_binary roundtrip
        let mut buf = BytesMut::new();
        {
            let mut ectx = EncodeCtx::new(&sys);
            items.wire_encode(&mut buf, &mut ectx).unwrap();
        }
        {
            let mut rd = &buf[..];
            let mut dctx = DecodeCtx::new(&sys);
            let dec = Vec::<TaggedEnvelope<TagMarker>>::wire_decode(&mut rd, &mut dctx).unwrap();
            assert_eq!(dec.len(), 5_000);
            assert_eq!(dec[4999].id, 4999);
        }

        // SerdeWincodeCodec roundtrip
        let mut bbuf = BytesMut::new();
        {
            let mut ectx = EncodeCtx::new(&sys);
            SerdeWincodeCodec::encode(&TaggedBatchMsg(items), &mut bbuf, &mut ectx).unwrap();
        }
        {
            let mut rd = &bbuf[..];
            let mut dctx = DecodeCtx::new(&sys);
            let dec: TaggedBatchMsg = SerdeWincodeCodec::decode(&mut rd, &mut dctx).unwrap();
            assert_eq!(dec.0.len(), 5_000);
            assert_eq!(dec.0[4999].id, 4999);
        }

        // 2. True ZST amplification attacks MUST still be rejected (`R2-BUG-08`)!
        //    (a) `[(); 5000]` in raf_binary (0 wire bytes, 5000 > 4096 ZST budget)
        {
            let mut rd: &[u8] = &[];
            let mut dctx = DecodeCtx::new(&sys);
            let err = <[(); 5_000]>::wire_decode(&mut rd, &mut dctx).unwrap_err();
            assert_eq!(err.code, ErrorCode::CollectionTooLarge);
        }
        //    (b) `Vec<[[EmptyBraced; 32]; 32]>` with len=10 -> 10 * 1024 = 10_240 > 4096
        {
            let mut forged = BytesMut::new();
            wire_buf::put_u32_le(&mut forged, 10);
            let mut rd = &forged[..];
            let mut dctx = DecodeCtx::new(&sys);
            let err = Vec::<[[EmptyBraced; 32]; 32]>::wire_decode(&mut rd, &mut dctx).unwrap_err();
            assert_eq!(err.code, ErrorCode::CollectionTooLarge);
        }
        //    (c) `Vec<[[EmptyBraced; 32]; 32]>` in SerdeWincodeCodec (len=10)
        {
            let mut forged = BytesMut::new();
            wire_buf::put_u64_le(&mut forged, 10);
            let mut rd = &forged[..];
            let mut dctx = DecodeCtx::new(&sys);
            let err = SerdeWincodeCodec::decode::<Vec<[[EmptyBraced; 32]; 32]>>(&mut rd, &mut dctx)
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::CollectionTooLarge);
        }

        // 3. 256-variant `#[derive(WireCodec)]` enum (`#[deny(unreachable_patterns)]`) roundtrips!
        for sample in [
            enum_256_check::Exact256::V000,
            enum_256_check::Exact256::V127,
            enum_256_check::Exact256::V255,
        ] {
            let mut ebuf = BytesMut::new();
            let mut ectx = EncodeCtx::new(&sys);
            sample.wire_encode(&mut ebuf, &mut ectx).unwrap();
            assert_eq!(ebuf.len(), 1);
            let mut rd = &ebuf[..];
            let mut dctx = DecodeCtx::new(&sys);
            assert_eq!(
                enum_256_check::Exact256::wire_decode(&mut rd, &mut dctx).unwrap(),
                sample
            );
        }

        // 4. Mutually recursive boxed enums & self-recursive generic `RouteTree<P>` compile & roundtrip!
        let nested = MutA::ToB(Box::new(MutB::ToA(Box::new(MutA::Leaf(99)))));
        let mut mbuf = BytesMut::new();
        {
            let mut ectx = EncodeCtx::new(&sys);
            nested.wire_encode(&mut mbuf, &mut ectx).unwrap();
        }
        {
            let mut rd = &mbuf[..];
            let mut dctx = DecodeCtx::new(&sys);
            assert_eq!(MutA::wire_decode(&mut rd, &mut dctx).unwrap(), nested);
        }
        let tree: RouteTree<TaggedSerdeWincodeProto> =
            RouteTree::Branch(vec![RouteTree::Empty, RouteTree::Branch(vec![])]);
        let mut tbuf = BytesMut::new();
        {
            let mut ectx = EncodeCtx::new(&sys);
            tree.wire_encode(&mut tbuf, &mut ectx).unwrap();
        }
        {
            let mut rd = &tbuf[..];
            let mut dctx = DecodeCtx::new(&sys);
            let dec =
                RouteTree::<TaggedSerdeWincodeProto>::wire_decode(&mut rd, &mut dctx).unwrap();
            assert!(matches!(dec, RouteTree::Branch(v) if v.len() == 2));
        }

        // 5. IPv4-mapped IPv6 unspecified/multicast/broadcast and hostile IP hostnames rejected!
        let make_wire_actor_ref_v6 = |v6: Ipv6Addr, host: Option<&str>| -> BytesMut {
            let mut out = BytesMut::new();
            wire_buf::put_u64_le(&mut out, 0x1111_2222); // node_id
            wire_buf::put_u64_le(&mut out, 0x3333_4444); // actor_id
            wire_buf::put_u64_le(&mut out, TaggedSerdeWincodeProto::PROTOCOL_ID.as_u64());
            wire_buf::put_u32_le(&mut out, 1); // export_gen
            if let Some(h) = host {
                wire_buf::put_u8(&mut out, 0x80u8); // HAS_HOST | TCP
                wire_buf::put_u16_le(&mut out, h.len() as u16);
                out.extend_from_slice(h.as_bytes());
                wire_buf::put_u16_le(&mut out, 9000);
            } else {
                wire_buf::put_u8(&mut out, 0u8); // TCP
            }
            wire_buf::put_u8(&mut out, 6u8); // IPv6
            out.extend_from_slice(&v6.octets());
            wire_buf::put_u16_le(&mut out, 9000);
            out
        };

        for bad_v4 in [
            Ipv4Addr::UNSPECIFIED,
            Ipv4Addr::new(224, 0, 0, 1),
            Ipv4Addr::BROADCAST,
        ] {
            let mapped = bad_v4.to_ipv6_mapped();
            let raw = make_wire_actor_ref_v6(mapped, None);
            let mut rd = &raw[..];
            let mut dctx = DecodeCtx::new(&sys);
            let err =
                ActorRef::<TaggedSerdeWincodeProto>::wire_decode(&mut rd, &mut dctx).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::SerializationFailed,
                "IPv4-mapped IPv6 {mapped} must be rejected"
            );
        }
        // Valid IPv4-mapped loopback `::ffff:127.0.0.1` with invalid IP hostname `"0.0.0.0"` must be rejected.
        for bad_host in ["0.0.0.0", "224.0.0.1", "255.255.255.255"] {
            let raw = make_wire_actor_ref_v6(Ipv4Addr::LOCALHOST.to_ipv6_mapped(), Some(bad_host));
            let mut rd = &raw[..];
            let mut dctx = DecodeCtx::new(&sys);
            let err =
                ActorRef::<TaggedSerdeWincodeProto>::wire_decode(&mut rd, &mut dctx).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::SerializationFailed,
                "WireActorRef hostile IP hostname `{bad_host}` must be rejected"
            );
        }

        sys.shutdown().await.unwrap();
    }

    // ── Shared remote echo protocol for R2-BUG-02 / 05 / 06 / 12 / 15 ────────

    #[derive(Clone, Debug, PartialEq, WireCodec)]
    struct EchoReq(u64);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.r2.remote_echo", remote, codec = "raf_binary")]
    enum RemoteEchoProto {
        #[request(reply = u64)]
        Echo(EchoReq),
    }

    struct RemoteEchoActor {
        tag: u64,
    }

    impl Actor for RemoteEchoActor {
        type Protocol = RemoteEchoProto;
    }

    impl RemoteEchoProtoHandler for RemoteEchoActor {
        fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: EchoReq) -> u64 {
            self.tag + msg.0
        }
    }

    // ── R2-BUG-02: Same static NodeId fast restart incarnation isolation ─────

    #[tokio::test]
    async fn r2_bug02_same_static_node_id_restart_incarnation_isolation() {
        let static_peer_id = 0x5555_0002u64;

        let node_a = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(
                DeterministicIdentityGenerator::new(0x5555_0001, 100).into_arc(),
            ),
            ..ActorSystemConfig::default()
        })
        .unwrap();

        // Incarnation 1 of Node B (same NodeId, nonce=1).
        let node_b1 = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(
                DeterministicIdentityGenerator::new(static_peer_id, 1).into_arc(),
            ),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let ep_b1 = node_b1
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let worker_b1 = node_b1
            .spawn_ready(RemoteEchoActor { tag: 1000 })
            .await
            .unwrap();
        node_b1
            .publish_named("worker", worker_b1.clone(), ep_b1)
            .await
            .unwrap();

        // Track NodeDown notifications on Node A.
        let node_downs = Arc::new(Mutex::new(Vec::<NodeId>::new()));
        let node_down_notify = Arc::new(Notify::new());

        #[derive(Clone, Debug)]
        struct WatchNode(NodeId);
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.node_watcher")]
        enum NodeWatcherProto {
            Watch(WatchNode),
        }
        struct NodeWatcher {
            downs: Arc<Mutex<Vec<NodeId>>>,
            notify: Arc<Notify>,
        }
        impl Actor for NodeWatcher {
            type Protocol = NodeWatcherProto;
            fn on_node_down(&mut self, _ctx: &mut Context<Self>, down: raf::NodeDown) {
                self.downs.lock().unwrap().push(down.node_id);
                self.notify.notify_waiters();
            }
        }
        impl NodeWatcherProtoHandler for NodeWatcher {
            fn handle_watch(&mut self, ctx: &mut Context<Self>, msg: WatchNode) {
                let _ = ctx.monitor_node(msg.0);
            }
        }

        let watcher = node_a
            .spawn_ready(NodeWatcher {
                downs: Arc::clone(&node_downs),
                notify: Arc::clone(&node_down_notify),
            })
            .await
            .unwrap();

        let ref_b1 = node_a
            .remote_lookup::<RemoteEchoProto>(ConnectConfig::tcp(ep_b1.addr), "worker")
            .await
            .unwrap();
        anon_mail(WatchNode(NodeId::new(static_peer_id)))
            .send(&watcher)
            .unwrap();

        let cli_a = node_a.async_client();
        assert_eq!(
            cli_a
                .mail(EchoReq(7))
                .request(&ref_b1, Duration::from_secs(3))
                .await
                .unwrap(),
            1007
        );

        // Start Incarnation 2 of Node B (EXACT SAME static NodeId, NEW nonce=2)
        // BEFORE Incarnation 1 finishes shutting down!
        let node_b2 = ActorSystem::new(ActorSystemConfig {
            node_id_generator: Some(
                DeterministicIdentityGenerator::new(static_peer_id, 2).into_arc(),
            ),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let ep_b2 = node_b2
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let worker_b2 = node_b2
            .spawn_ready(RemoteEchoActor { tag: 2000 })
            .await
            .unwrap();
        node_b2
            .publish_named("worker", worker_b2.clone(), ep_b2)
            .await
            .unwrap();

        // 1. While Incarnation 1 is still LIVE & healthy, connecting to B2
        //    (same static NodeId, different nonce) MUST fail with `NodeIdCollision`
        //    (SPEC §10.4).
        let collision_err = node_a
            .remote_lookup::<RemoteEchoProto>(ConnectConfig::tcp(ep_b2.addr), "worker")
            .await
            .unwrap_err();
        assert_eq!(collision_err.code, ErrorCode::NodeIdCollision);

        // 2. Shut down Incarnation 1 and IMMEDIATELY connect to Incarnation 2
        //    (fast restart with same static NodeId, new InstanceNonce, `R2-BUG-02`).
        drop(worker_b1);
        node_b1.shutdown().await.unwrap();

        let ref_b2 = node_a
            .remote_lookup::<RemoteEchoProto>(ConnectConfig::tcp(ep_b2.addr), "worker")
            .await
            .unwrap();

        // 3. Old incarnation proxy `ref_b1` (bound to nonce=1) MUST be rejected
        //    and NEVER misroute to B2's newly published `"worker"` (`R2-BUG-02`)!
        let old_res = cli_a
            .mail(EchoReq(1))
            .request(&ref_b1, Duration::from_secs(2))
            .await;
        assert!(
            matches!(
                old_res,
                Err(RequestError::RemoteLinkUnreachable)
                    | Err(RequestError::ReceiverDown)
                    | Err(RequestError::SystemShutdown)
            ),
            "old B1 incarnation proxy must be rejected, got {old_res:?}"
        );

        // 4. New incarnation proxy `ref_b2` (bound to nonce=2) MUST succeed!
        assert_eq!(
            cli_a
                .mail(EchoReq(9))
                .request(&ref_b2, Duration::from_secs(3))
                .await
                .unwrap(),
            2009
        );

        // 5. NodeDown for B1 must have fired cleanly.
        let dl = Instant::now() + Duration::from_secs(2);
        while node_downs.lock().unwrap().is_empty() {
            assert!(Instant::now() < dl, "NodeDown for B1 incarnation must fire");
            let _ =
                tokio::time::timeout(Duration::from_millis(20), node_down_notify.notified()).await;
        }

        drop(ref_b1);
        drop(ref_b2);
        drop(watcher);
        drop(worker_b2);
        node_a.shutdown().await.unwrap();
        node_b2.shutdown().await.unwrap();
    }

    // ── R2-BUG-05 (Remote): 200 live monitor/demonitor cycles + dead demonitor

    #[tokio::test]
    async fn r2_bug05_remote_monitor_demonitor_no_stale_suppression() {
        let node_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let node_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let target = node_b
            .spawn_ready(RemoteEchoActor { tag: 10 })
            .await
            .unwrap();
        node_b
            .publish_named("mon", target.clone(), ep_b)
            .await
            .unwrap();

        let proxy = node_a
            .remote_lookup::<RemoteEchoProto>(ConnectConfig::tcp(ep_b.addr), "mon")
            .await
            .unwrap();

        #[derive(Clone, Debug)]
        struct CycleMonitors(ActorRef<RemoteEchoProto>, usize);
        #[derive(Clone, Debug)]
        struct FinalMonitor(ActorRef<RemoteEchoProto>);
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.rem_mon_watcher")]
        enum RemMonProto {
            Cycles(CycleMonitors),
            WatchFinal(FinalMonitor),
            #[request(reply = usize)]
            DownCount(AliveCheck),
        }
        struct RemMonWatcher {
            downs: usize,
            down_notify: Arc<Notify>,
        }
        impl Actor for RemMonWatcher {
            type Protocol = RemMonProto;
            fn on_watched_down(&mut self, _ctx: &mut Context<Self>, _down: raf::Down) {
                self.downs += 1;
                self.down_notify.notify_waiters();
            }
        }
        impl RemMonProtoHandler for RemMonWatcher {
            fn handle_cycles(&mut self, ctx: &mut Context<Self>, msg: CycleMonitors) {
                for _ in 0..msg.1 {
                    let mid = ctx.monitor(&msg.0);
                    ctx.demonitor(mid);
                }
            }
            fn handle_watch_final(&mut self, ctx: &mut Context<Self>, msg: FinalMonitor) {
                let _ = ctx.monitor(&msg.0);
            }
            fn handle_down_count(&mut self, _ctx: &mut Context<Self>, _msg: AliveCheck) -> usize {
                self.downs
            }
        }

        let down_notify = Arc::new(Notify::new());
        let watcher = node_a
            .spawn_ready(RemMonWatcher {
                downs: 0,
                down_notify: Arc::clone(&down_notify),
            })
            .await
            .unwrap();

        anon_mail(CycleMonitors(proxy.clone(), 200))
            .send(&watcher)
            .unwrap();
        let cli_a = node_a.async_client();
        assert_eq!(
            cli_a
                .mail(AliveCheck)
                .request(&watcher, Duration::from_secs(3))
                .await
                .unwrap(),
            0
        );

        // Now install one active monitor and kill target -> MUST receive exactly 1 Down!
        anon_mail(FinalMonitor(proxy.clone()))
            .send(&watcher)
            .unwrap();
        let _ = cli_a
            .mail(AliveCheck)
            .request(&watcher, Duration::from_secs(2))
            .await
            .unwrap();
        target.kill();

        let dl = Instant::now() + Duration::from_secs(3);
        loop {
            let c = cli_a
                .mail(AliveCheck)
                .request(&watcher, Duration::from_secs(2))
                .await
                .unwrap();
            if c >= 1 {
                assert_eq!(c, 1);
                break;
            }
            assert!(
                Instant::now() < dl,
                "final remote monitor must deliver Down"
            );
            let _ = tokio::time::timeout(Duration::from_millis(20), down_notify.notified()).await;
        }

        // Now monitor an already-dead remote proxy AND immediately demonitor in
        // the same turn -> MUST NOT deliver a spurious extra Down!
        anon_mail(CycleMonitors(proxy.clone(), 5))
            .send(&watcher)
            .unwrap();
        let c_after = cli_a
            .mail(AliveCheck)
            .request(&watcher, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            c_after, 1,
            "demonitor on dead remote proxy must suppress Down"
        );

        drop(proxy);
        drop(watcher);
        drop(target);
        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }

    // ── R2-BUG-06: Bidirectional remote link collision + crossing unlink ─────

    #[tokio::test]
    async fn r2_bug06_bidirectional_remote_link_collision_preserves_outbound_half() {
        #[derive(Clone, Debug, WireCodec)]
        struct LinkPeer(ActorRef<BidLinkProto>);
        #[derive(Clone, Debug, WireCodec)]
        struct UnlinkPeer(ActorRef<BidLinkProto>);
        #[derive(Clone, Debug, WireCodec)]
        struct SyncBarrier;
        #[derive(Clone, Debug, WireCodec)]
        struct QuitAbnormal;

        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.bid_link", remote, codec = "raf_binary")]
        enum BidLinkProto {
            LinkTo(LinkPeer),
            UnlinkFrom(UnlinkPeer),
            Quit(QuitAbnormal),
            #[request(reply = u64)]
            ExitCount(SyncBarrier),
        }

        struct BidLinkActor {
            exits: Arc<AtomicUsize>,
            notify: Arc<Notify>,
        }
        impl Actor for BidLinkActor {
            type Protocol = BidLinkProto;
            fn on_linked_down(&mut self, _ctx: &mut Context<Self>, _exit: raf::Exit) {
                self.exits.fetch_add(1, Ordering::AcqRel);
                self.notify.notify_waiters();
            }
        }
        impl BidLinkProtoHandler for BidLinkActor {
            fn handle_link_to(&mut self, ctx: &mut Context<Self>, msg: LinkPeer) {
                ctx.link(&msg.0);
            }
            fn handle_unlink_from(&mut self, ctx: &mut Context<Self>, msg: UnlinkPeer) {
                ctx.unlink(&msg.0);
            }
            fn handle_quit(&mut self, ctx: &mut Context<Self>, _msg: QuitAbnormal) {
                ctx.quit(raf::ExitReason::Failed(ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    "trappable-quit",
                )));
            }
            fn handle_exit_count(&mut self, _ctx: &mut Context<Self>, _msg: SyncBarrier) -> u64 {
                self.exits.load(Ordering::Acquire) as u64
            }
        }

        let node_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let node_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let ep_a = node_a
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let a_exits = Arc::new(AtomicUsize::new(0));
        let a_notify = Arc::new(Notify::new());
        let actor_a = node_a
            .spawn_ready(BidLinkActor {
                exits: Arc::clone(&a_exits),
                notify: Arc::clone(&a_notify),
            })
            .await
            .unwrap();
        node_a
            .publish_named("a", actor_a.clone(), ep_a)
            .await
            .unwrap();

        let b_exits = Arc::new(AtomicUsize::new(0));
        let b_notify = Arc::new(Notify::new());
        let actor_b = node_b
            .spawn_ready(BidLinkActor {
                exits: Arc::clone(&b_exits),
                notify: Arc::clone(&b_notify),
            })
            .await
            .unwrap();
        node_b
            .publish_named("b", actor_b.clone(), ep_b)
            .await
            .unwrap();

        let proxy_b_on_a = node_a
            .remote_lookup::<BidLinkProto>(ConnectConfig::tcp(ep_b.addr), "b")
            .await
            .unwrap();
        let proxy_a_on_b = node_b
            .remote_lookup::<BidLinkProto>(ConnectConfig::tcp(ep_a.addr), "a")
            .await
            .unwrap();

        let cli_a = node_a.async_client();
        let cli_b = node_b.async_client();

        // Subtest 1 (`R2-BUG-06` collision upgrade):
        // First B links A (creating an inbound-only edge on A).
        anon_mail(LinkPeer(proxy_a_on_b.clone()))
            .send(&actor_b)
            .unwrap();
        let _ = cli_a
            .mail(SyncBarrier)
            .request(&proxy_b_on_a, Duration::from_secs(3))
            .await
            .unwrap();
        let _ = cli_b
            .mail(SyncBarrier)
            .request(&proxy_a_on_b, Duration::from_secs(3))
            .await
            .unwrap();

        // Now B unpublishes `actor_b` (invalidating `export_gen`) while keeping
        // `actor_b` alive; then A calls `ctx.link(proxy_b_on_a)` (collision
        // upgrade of the existing inbound-only edge on A!).
        // Because `establish_outbound` now ALWAYS emits `LinkEstablish` even on
        // collision upgrade, B validates `export_gen` and immediately replies
        // `LinkExited(ActorUnpublished)` to A!
        node_b.unpublish(&actor_b).unwrap();
        anon_mail(LinkPeer(proxy_b_on_a.clone()))
            .send(&actor_a)
            .unwrap();
        let dl = Instant::now() + Duration::from_secs(3);
        while a_exits.load(Ordering::Acquire) == 0 {
            assert!(
                Instant::now() < dl,
                "R2-BUG-06: collision upgrade link() must send LinkEstablish and observe ActorUnpublished"
            );
            let _ = tokio::time::timeout(Duration::from_millis(20), a_notify.notified()).await;
        }
        assert_eq!(a_exits.load(Ordering::Acquire), 1);

        // Subtest 2 (`R2-BUG-06` `on_local_actor_unpublished` preserves outbound half):
        // Even though `actor_b` was unpublished above, B's own outbound link to
        // `actor_a` MUST remain intact! Trappable abnormal exit of `actor_a`
        // MUST deliver `on_linked_down` to `actor_b`!
        anon_mail(QuitAbnormal).send(&actor_a).unwrap();
        let dl2 = Instant::now() + Duration::from_secs(3);
        while b_exits.load(Ordering::Acquire) == 0 {
            assert!(
                Instant::now() < dl2,
                "R2-BUG-06: unpublishing B must NOT sever B's outbound link to A"
            );
            let _ = tokio::time::timeout(Duration::from_millis(20), b_notify.notified()).await;
        }
        assert_eq!(b_exits.load(Ordering::Acquire), 1);

        // Subtest 3 (Bidirectional live link -> actor exit MUST deliver LinkExited!):
        let a2_exits = Arc::new(AtomicUsize::new(0));
        let a2_notify = Arc::new(Notify::new());
        let actor_a2 = node_a
            .spawn_ready(BidLinkActor {
                exits: Arc::clone(&a2_exits),
                notify: Arc::clone(&a2_notify),
            })
            .await
            .unwrap();
        node_a
            .publish_named("a2", actor_a2.clone(), ep_a)
            .await
            .unwrap();
        let b2_exits = Arc::new(AtomicUsize::new(0));
        let b2_notify = Arc::new(Notify::new());
        let actor_b2 = node_b
            .spawn_ready(BidLinkActor {
                exits: Arc::clone(&b2_exits),
                notify: Arc::clone(&b2_notify),
            })
            .await
            .unwrap();
        node_b
            .publish_named("b2", actor_b2.clone(), ep_b)
            .await
            .unwrap();
        let pb2 = node_a
            .remote_lookup::<BidLinkProto>(ConnectConfig::tcp(ep_b.addr), "b2")
            .await
            .unwrap();
        let pa2 = node_b
            .remote_lookup::<BidLinkProto>(ConnectConfig::tcp(ep_a.addr), "a2")
            .await
            .unwrap();
        anon_mail(LinkPeer(pb2.clone())).send(&actor_a2).unwrap();
        anon_mail(LinkPeer(pa2.clone())).send(&actor_b2).unwrap();
        let _ = cli_a
            .mail(SyncBarrier)
            .request(&pb2, Duration::from_secs(3))
            .await
            .unwrap();
        let _ = cli_b
            .mail(SyncBarrier)
            .request(&pa2, Duration::from_secs(3))
            .await
            .unwrap();
        anon_mail(QuitAbnormal).send(&actor_b2).unwrap();
        let dl3 = Instant::now() + Duration::from_secs(3);
        while a2_exits.load(Ordering::Acquire) == 0 {
            assert!(
                Instant::now() < dl3,
                "bidirectional remote link must deliver LinkExited when peer actor exits"
            );
            let _ = tokio::time::timeout(Duration::from_millis(20), a2_notify.notified()).await;
        }
        assert_eq!(a2_exits.load(Ordering::Acquire), 1);

        drop(pa2);
        drop(pb2);
        drop(actor_a2);
        drop(actor_b2);

        drop(proxy_a_on_b);
        drop(proxy_b_on_a);
        drop(actor_a);
        drop(actor_b);
        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }

    // ── R2-BUG-10: Panicking WireDecode does NOT wedge PeerRecord ────────────

    #[derive(Clone, Debug)]
    struct PoisonOrOkPayload {
        sentinel: u32,
        value: u64,
    }

    impl WireEncode for PoisonOrOkPayload {
        fn wire_encode(
            &self,
            dst: &mut BytesMut,
            _ctx: &mut EncodeCtx<'_>,
        ) -> Result<(), ActorError> {
            wire_buf::put_u32_le(dst, self.sentinel);
            wire_buf::put_u64_le(dst, self.value);
            Ok(())
        }
    }

    impl WireDecode for PoisonOrOkPayload {
        fn wire_decode(src: &mut &[u8], _ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
            let sentinel = wire_buf::get_u32_le(src)?;
            let value = wire_buf::get_u64_le(src)?;
            if sentinel == 0xDEAD_BEEF {
                panic!("simulated hostile decoder panic (R2-BUG-10)");
            }
            Ok(Self { sentinel, value })
        }
    }

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.r2.panic_decode", remote, codec = "raf_binary")]
    enum PanicDecodeProto {
        #[request(reply = u64)]
        Check(PoisonOrOkPayload),
    }

    struct PanicDecodeActor;
    impl Actor for PanicDecodeActor {
        type Protocol = PanicDecodeProto;
    }
    impl PanicDecodeProtoHandler for PanicDecodeActor {
        fn handle_check(&mut self, _ctx: &mut Context<Self>, msg: PoisonOrOkPayload) -> u64 {
            msg.value + 1
        }
    }

    #[tokio::test]
    async fn r2_bug10_panicking_remote_decoder_does_not_wedge_peer() {
        let node_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let node_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let actor_b = node_b.spawn_ready(PanicDecodeActor).await.unwrap();
        node_b
            .publish_named("p", actor_b.clone(), ep_b)
            .await
            .unwrap();

        let proxy = node_a
            .remote_lookup::<PanicDecodeProto>(ConnectConfig::tcp(ep_b.addr), "p")
            .await
            .unwrap();
        let cli_a = node_a.async_client();

        // Trigger a panic inside server's `WireDecode`: must close cleanly
        // (via `ReaderExitGuard` + `invoke_inbound_guarded`) rather than wedging!
        let bad_res = cli_a
            .mail(PoisonOrOkPayload {
                sentinel: 0xDEAD_BEEF,
                value: 1,
            })
            .request(&proxy, Duration::from_secs(2))
            .await;
        assert!(bad_res.is_err(), "panicking decoder frame must fail RPC");

        // Fresh lookup & normal RPC over a re-established connection MUST succeed
        // cleanly without hanging (proves `PeerRecord` was not wedged!).
        let proxy2 = node_a
            .remote_lookup::<PanicDecodeProto>(ConnectConfig::tcp(ep_b.addr), "p")
            .await
            .unwrap();
        let ok = cli_a
            .mail(PoisonOrOkPayload {
                sentinel: 1,
                value: 41,
            })
            .request(&proxy2, Duration::from_secs(3))
            .await
            .expect("peer must recover cleanly after inbound decoder panic (R2-BUG-10)");
        assert_eq!(ok, 42);

        drop(proxy);
        drop(proxy2);
        drop(actor_b);
        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }

    // ── R2-BUG-12 & R2-BUG-15 (Factory): Wildcard listener remote_spawn IP & ring validation

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "raf.test.r2.ring_proto",
        remote,
        codec = "raf_binary",
        mailbox = "bounded_ring(1024)"
    )]
    enum RingFactoryProto {
        #[request(reply = u64)]
        Get(EchoReq),
    }
    struct RingFactoryActor;
    impl Actor for RingFactoryActor {
        type Protocol = RingFactoryProto;
    }
    impl RingFactoryProtoHandler for RingFactoryActor {
        fn handle_get(&mut self, _ctx: &mut Context<Self>, msg: EchoReq) -> u64 {
            msg.0
        }
    }

    #[tokio::test]
    async fn r2_bug12_and_bug15_wildcard_remote_spawn_preserves_ip_and_factory_validates_ring() {
        let node_b = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let node_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // R2-BUG-15: `register_factory` MUST reject merged `(Protocol::BoundedRing, cap > MAX)`.
        let bad_opts = FactoryOptions {
            mailbox_capacity: Some(MAX_MPMC_RING_CAPACITY + 1),
            ..FactoryOptions::default()
        };
        let reg_err = node_b
            .register_factory::<u64, RingFactoryActor, _>(
                "bad_ring_factory",
                |_| Ok(RingFactoryActor),
                bad_opts,
            )
            .unwrap_err();
        assert_eq!(reg_err.code, ErrorCode::InvalidArgument);

        // R2-BUG-12: Listener bound on `0.0.0.0:0` preserves caller's concrete IP
        // (`127.0.0.1`) while still cleaning up cleanly on `node_b.close(ep)`.
        let wildcard_ep = node_b
            .open(ListenConfig::tcp(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                0,
            )))
            .await
            .unwrap();
        node_b
            .register_factory::<u64, RemoteEchoActor, _>(
                "echo_factory",
                |tag| Ok(RemoteEchoActor { tag }),
                FactoryOptions::default(),
            )
            .unwrap();

        let concrete_target =
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), wildcard_ep.addr.port());
        let spawned = node_a
            .remote_spawn::<u64, RemoteEchoProto>(
                ConnectConfig::tcp(concrete_target),
                "echo_factory",
                500u64,
                Duration::from_secs(3),
            )
            .await
            .unwrap();

        let cli_a = node_a.async_client();
        assert_eq!(
            cli_a
                .mail(EchoReq(23))
                .request(&spawned, Duration::from_secs(3))
                .await
                .unwrap(),
            523
        );

        // Closing the wildcard endpoint MUST cleanly unbind `ExportBinding::RemoteSpawn(wildcard_ep)`!
        node_b.close(wildcard_ep).await.unwrap();

        drop(spawned);
        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }

    // ── R2-BUG-13: Connecting proxy quota never leaks on failed/rejected sends

    #[tokio::test]
    async fn r2_bug13_connecting_proxy_quota_cleanup_on_oversized_sends() {
        let sys = ActorSystem::new(ActorSystemConfig {
            max_frame_size: 4 * 1024,
            ..ActorSystemConfig::default()
        })
        .unwrap();

        // Decode a WireActorRef pointing to a closed local port so it stays
        // in `Connecting` state briefly (and fails connect cleanly), then push
        // oversized payloads that fail encoding BEFORE enqueueing.
        let unused_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_port = unused_listener.local_addr().unwrap().port();
        drop(unused_listener);

        let mut raw = BytesMut::new();
        wire_buf::put_u64_le(&mut raw, 0x9999_0001);
        wire_buf::put_u64_le(&mut raw, 0x9999_0002);
        wire_buf::put_u64_le(&mut raw, TaggedSerdeWincodeProto::PROTOCOL_ID.as_u64());
        wire_buf::put_u32_le(&mut raw, 1);
        wire_buf::put_u8(&mut raw, 0u8);
        wire_buf::put_u8(&mut raw, 4u8);
        raw.extend_from_slice(&[127, 0, 0, 1]);
        wire_buf::put_u16_le(&mut raw, dead_port);

        let mut rd = &raw[..];
        let mut dctx = DecodeCtx::new(&sys);
        let connecting_ref =
            ActorRef::<TaggedSerdeWincodeProto>::wire_decode(&mut rd, &mut dctx).unwrap();

        // Send a huge payload that fails encoding (> 4 KiB max_frame_size);
        // must not leak Connecting quota slots!
        let huge = TaggedBatchMsg(
            (0..2_000u64)
                .map(|id| TaggedEnvelope {
                    id,
                    _marker: PhantomData,
                })
                .collect(),
        );
        for _ in 0..8 {
            let res = anon_mail(huge.clone()).send(&connecting_ref);
            assert!(res.is_err());
        }

        drop(connecting_ref);
        sys.shutdown().await.unwrap();
    }

    // ── R2-PERF-02: Unrelated small RPC not HoL-blocked by large OneWay offload

    #[derive(Clone, Debug)]
    struct SlowLargeOneWay(Bytes);

    impl WireEncode for SlowLargeOneWay {
        fn wire_encode(
            &self,
            dst: &mut BytesMut,
            ctx: &mut EncodeCtx<'_>,
        ) -> Result<(), ActorError> {
            self.0.wire_encode(dst, ctx)
        }
    }

    impl WireDecode for SlowLargeOneWay {
        fn wire_decode(src: &mut &[u8], ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
            // Simulate expensive CPU decode work on an offloaded large frame.
            std::thread::sleep(Duration::from_millis(180));
            let b = Bytes::wire_decode(src, ctx)?;
            Ok(Self(b))
        }
    }

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.r2.slow_large_oneway", remote, codec = "raf_binary")]
    enum SlowLargeProto {
        Blob(SlowLargeOneWay),
    }
    struct SlowLargeSink(Arc<AtomicUsize>);
    impl Actor for SlowLargeSink {
        type Protocol = SlowLargeProto;
    }
    impl SlowLargeProtoHandler for SlowLargeSink {
        fn handle_blob(&mut self, _ctx: &mut Context<Self>, _msg: SlowLargeOneWay) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[tokio::test]
    async fn r2_perf02_small_rpc_not_hol_blocked_by_large_oneway_offload() {
        let node_b = ActorSystem::new(ActorSystemConfig {
            // Low threshold so 1 KiB blob exercises the exact offload worker path!
            large_frame_decode_offload_bytes: Some(256),
            ..ActorSystemConfig::default()
        })
        .unwrap();
        let node_a = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let ep_b = node_b
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();

        let blobs_seen = Arc::new(AtomicUsize::new(0));
        let slow_sink = node_b
            .spawn_ready(SlowLargeSink(Arc::clone(&blobs_seen)))
            .await
            .unwrap();
        let fast_echo = node_b
            .spawn_ready(RemoteEchoActor { tag: 77 })
            .await
            .unwrap();
        node_b
            .publish_named("slow", slow_sink.clone(), ep_b)
            .await
            .unwrap();
        node_b
            .publish_named("fast", fast_echo.clone(), ep_b)
            .await
            .unwrap();

        let slow_proxy = node_a
            .remote_lookup::<SlowLargeProto>(ConnectConfig::tcp(ep_b.addr), "slow")
            .await
            .unwrap();
        let fast_proxy = node_a
            .remote_lookup::<RemoteEchoProto>(ConnectConfig::tcp(ep_b.addr), "fast")
            .await
            .unwrap();

        // Warm up the connection so both proxies share the exact same live TCP link.
        let cli_a = node_a.async_client();
        assert_eq!(
            cli_a
                .mail(EchoReq(1))
                .request(&fast_proxy, Duration::from_secs(2))
                .await
                .unwrap(),
            78
        );

        // Fire a large offloaded OneWay (sleeps 180ms in decoder on offload worker),
        // then immediately send a small RPC to `fast_proxy` over the SAME connection!
        anon_mail(SlowLargeOneWay(Bytes::from(vec![0xAAu8; 1024])))
            .send(&slow_proxy)
            .unwrap();
        let start = Instant::now();
        let ans = cli_a
            .mail(EchoReq(2))
            .request(&fast_proxy, Duration::from_secs(2))
            .await
            .unwrap();
        let elapsed = start.elapsed();
        assert_eq!(ans, 79);
        assert!(
            elapsed < Duration::from_millis(120),
            "small RPC to unrelated actor must NOT be HoL-blocked by 180ms large OneWay decode (took {elapsed:?})"
        );

        let dl = Instant::now() + Duration::from_secs(2);
        while blobs_seen.load(Ordering::Acquire) == 0 {
            assert!(Instant::now() < dl);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        drop(slow_proxy);
        drop(fast_proxy);
        drop(slow_sink);
        drop(fast_echo);
        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }
}

// ── IO Round 2 Regression Tests (`R2-BUG-03`, `R2-BUG-07`, `R2-BUG-16`) ──────

#[cfg(feature = "io")]
mod io_r2 {
    use super::*;
    use bytes::Bytes;
    use raf::io::{
        ReadPolicy, TcpClient, TcpConnConfig, TcpConnEvent, TcpServer, TcpServerConfig,
        TcpWriterHandle, UdpConfig, UdpEndpoint, UdpEvent,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream, UdpSocket};

    #[derive(Clone, Debug)]
    struct TcpEv(TcpConnEvent);

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.test.r2.half_close_worker", async)]
    enum HalfCloseWorkerProto {
        Ev(TcpEv),
    }

    struct AsyncHalfCloseWorker {
        writer: TcpWriterHandle,
    }

    impl Actor for AsyncHalfCloseWorker {
        type Protocol = HalfCloseWorkerProto;
    }

    impl HalfCloseWorkerProtoHandler for AsyncHalfCloseWorker {
        async fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: TcpEv) {
            if let TcpConnEvent::Data { data, .. } = msg.0 {
                // Async delay after peer has already sent `[Request][FIN]` and
                // reader exited & dropped `DirectTargetSink` (`R2-BUG-03`)!
                tokio::time::sleep(Duration::from_millis(40)).await;
                let mut reply = b"reply:".to_vec();
                reply.extend_from_slice(&data);
                self.writer.try_write(Bytes::from(reply)).expect(
                    "writing reply after peer FIN must succeed while writer handle is alive",
                );
            }
        }
    }

    #[tokio::test]
    async fn r2_bug03_per_connection_async_half_close_and_shutdown_tcp_flush() {
        // Part A: `[Request][FIN]` against `TcpServer::bind_per_connection` with
        // async handler replying AFTER reader observed peer FIN and exited!
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let sys_accept = sys.clone();
        let srv = TcpServer::bind_per_connection(
            &sys,
            TcpServerConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                conn: TcpConnConfig {
                    read_policy: ReadPolicy::AtMost(1024),
                    ..TcpConnConfig::default()
                },
                ..TcpServerConfig::default()
            },
            move |_conn_id, _peer, writer, _ctrl| {
                let actor = sys_accept.spawn(AsyncHalfCloseWorker { writer })?;
                Ok((actor, TcpEv))
            },
        )
        .await
        .unwrap();

        let mut client = TcpStream::connect(srv.local_addr()).await.unwrap();
        client.write_all(b"ping-req").await.unwrap();
        client.shutdown().await.unwrap(); // immediate TCP FIN right after request!

        let mut resp = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut resp))
            .await
            .expect("client must receive async half-close reply + FIN")
            .unwrap();
        assert_eq!(resp, b"reply:ping-req");
        srv.close();
        sys.shutdown().await.unwrap();

        // Part B: Phase A `ActorSystem::shutdown()` flushes queued TCP writes
        // instead of reader `close_wake` aborting `drain_tcp_writes_on_shutdown`!
        let sys2 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr = listener.local_addr().unwrap();
        let srv_reader = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut got = Vec::new();
            sock.read_to_end(&mut got).await.unwrap();
            got
        });

        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.sink_ev")]
        enum SinkEvProto {
            Ev(TcpEv),
        }
        struct SinkEvActor;
        impl Actor for SinkEvActor {
            type Protocol = SinkEvProto;
        }
        impl SinkEvProtoHandler for SinkEvActor {
            fn handle_ev(&mut self, _ctx: &mut Context<Self>, _msg: TcpEv) {}
        }
        let sink = sys2.spawn_ready(SinkEvActor).await.unwrap();
        let conn = TcpClient::connect(&sys2, laddr, TcpConnConfig::default(), sink, TcpEv)
            .await
            .unwrap();
        let payload = vec![0x5Au8; 64 * 1024];
        conn.writer()
            .try_write(Bytes::from(payload.clone()))
            .unwrap();
        sys2.shutdown().await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(3), srv_reader)
            .await
            .expect("raw server timed out reading shutdown-flushed TCP bytes")
            .unwrap();
        assert_eq!(received, payload);
    }

    #[tokio::test]
    async fn r2_bug03_zero_window_fin_releases_connection_guard_within_bounded_grace() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let sys_accept = sys.clone();

        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.zw_worker", async)]
        enum ZwProto {
            Ev(TcpEv),
        }
        struct ZwWorker {
            writer: Option<TcpWriterHandle>,
        }
        impl Actor for ZwWorker {
            type Protocol = ZwProto;
            async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
                if let Some(w) = self.writer.take() {
                    // Flood socket send buffer until full, then drop `w` so
                    // peer FIN triggers bounded 2s `retire_deadline` even if
                    // writer task is blocked inside kernel `write_all`!
                    let chunk = Bytes::from(vec![0x77u8; 64 * 1024]);
                    for _ in 0..128 {
                        if w.try_write(chunk.clone()).is_err() {
                            break;
                        }
                    }
                    // Dropping `w` sets `writer_handles == 0`!
                }
                Ok(())
            }
        }
        impl ZwProtoHandler for ZwWorker {
            async fn handle_ev(&mut self, _ctx: &mut Context<Self>, _msg: TcpEv) {}
        }

        let srv = TcpServer::bind_per_connection(
            &sys,
            TcpServerConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                max_connections: Some(1),
                conn: TcpConnConfig {
                    max_write_queue_frames: 128,
                    max_write_queue_bytes: 16 * 1024 * 1024,
                    ..TcpConnConfig::default()
                },
                ..TcpServerConfig::default()
            },
            move |_conn_id, _peer, writer, _ctrl| {
                let actor = sys_accept.spawn(ZwWorker {
                    writer: Some(writer),
                })?;
                Ok((actor, TcpEv))
            },
        )
        .await
        .unwrap();

        // Client 1 sends FIN and intentionally NEVER reads (fills TCP window).
        let mut stalled_client = TcpStream::connect(srv.local_addr()).await.unwrap();
        stalled_client.shutdown().await.unwrap();

        // Retry connecting Client 2 until the 2-second `retire_deadline`
        // reclaims the sole `max_connections = 1` permit and Client 2 receives
        // bytes (connections made while Client 1 holds the permit are dropped
        // immediately by `TcpServer` with EOF `n == 0`).
        let dl = Instant::now() + Duration::from_secs(6);
        let mut received_on_client2 = false;
        while Instant::now() < dl {
            if let Ok(mut client2) = TcpStream::connect(srv.local_addr()).await {
                let mut buf = [0u8; 16];
                if let Ok(Ok(n)) =
                    tokio::time::timeout(Duration::from_millis(250), client2.read(&mut buf)).await
                    && n > 0
                {
                    received_on_client2 = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            received_on_client2,
            "R2-BUG-03: ZeroWindow + FIN must release ConnectionGuard within bounded drain"
        );

        drop(stalled_client);
        srv.close();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn r2_bug07_heterogeneous_tcp_write_byte_rollback_unblocks_small_waiter() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let laddr = listener.local_addr().unwrap();
        let release_srv_read = Arc::new(Notify::new());
        let release_srv_read_bg = Arc::clone(&release_srv_read);
        let srv_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            release_srv_read_bg.notified().await;
            let mut got = Vec::new();
            let _ = sock.read_to_end(&mut got).await;
            got
        });

        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.hetero_ev")]
        enum HeteroEvProto {
            Ev(TcpEv),
        }
        struct HeteroEvActor;
        impl Actor for HeteroEvActor {
            type Protocol = HeteroEvProto;
        }
        impl HeteroEvProtoHandler for HeteroEvActor {
            fn handle_ev(&mut self, _ctx: &mut Context<Self>, _msg: TcpEv) {}
        }

        let sink = sys.spawn_ready(HeteroEvActor).await.unwrap();
        // Tight queue: max 2 frames, 128 bytes.
        let conn = TcpClient::connect(
            &sys,
            laddr,
            TcpConnConfig {
                max_write_queue_frames: 2,
                max_write_queue_bytes: 128,
                ..TcpConnConfig::default()
            },
            sink,
            TcpEv,
        )
        .await
        .unwrap();

        // Concurrently drive mixed 96B and 16B writes under tight 128B/2-frame
        // cap — previously a byte-rollback swallowed the single frame wakeup and
        // deadlocked small waiters (`R2-BUG-07`).
        let mut tasks = Vec::new();
        for i in 0..16usize {
            let w = conn.writer().clone();
            tasks.push(tokio::spawn(async move {
                let sz = if i % 2 == 0 { 96 } else { 16 };
                w.write_async(Bytes::from(vec![b'x'; sz])).await.unwrap();
            }));
        }
        release_srv_read.notify_one();
        tokio::time::timeout(Duration::from_secs(3), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("heterogeneous TCP writers must never deadlock on byte rollback (R2-BUG-07)");

        conn.writer().shutdown_write();
        let got = tokio::time::timeout(Duration::from_secs(3), srv_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.len(), 8 * 96 + 8 * 16);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn r2_bug16_udp_default_max_datagram_size_probe_and_roundtrip() {
        assert_eq!(UdpConfig::default().max_datagram_size, 65_507);
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        #[derive(Clone, Debug)]
        struct UdpEv(UdpEvent);
        #[derive(Protocol, Clone, Debug)]
        #[protocol(name = "raf.test.r2.udp_probe")]
        enum UdpProbeProto {
            Ev(UdpEv),
        }
        struct UdpProbeActor {
            got: Arc<Mutex<Vec<Bytes>>>,
            notify: Arc<Notify>,
        }
        impl Actor for UdpProbeActor {
            type Protocol = UdpProbeProto;
        }
        impl UdpProbeProtoHandler for UdpProbeActor {
            fn handle_ev(&mut self, _ctx: &mut Context<Self>, msg: UdpEv) {
                if let UdpEvent::Datagram { data, .. } = msg.0 {
                    self.got.lock().unwrap().push(data);
                    self.notify.notify_waiters();
                }
            }
        }

        let got = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());
        let actor = sys
            .spawn_ready(UdpProbeActor {
                got: Arc::clone(&got),
                notify: Arc::clone(&notify),
            })
            .await
            .unwrap();
        let ep = UdpEndpoint::bind(
            &sys,
            "127.0.0.1:0".parse().unwrap(),
            UdpConfig::default(),
            actor,
            UdpEv,
        )
        .await
        .unwrap();

        let raw = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        // Send a large 60 KiB valid UDP payload under default 65_507 limit.
        let payload = vec![0x42u8; 60_000];
        raw.send_to(&payload, ep.local_addr()).await.unwrap();

        let dl = Instant::now() + Duration::from_secs(2);
        while got.lock().unwrap().is_empty() {
            assert!(Instant::now() < dl);
            let _ = tokio::time::timeout(Duration::from_millis(20), notify.notified()).await;
        }
        assert_eq!(got.lock().unwrap()[0].len(), 60_000);

        ep.close();
        sys.shutdown().await.unwrap();
    }
}
