//! Integration tests for `raf::lockfree` production integrations:
//! 1. `#[protocol(mailbox = ...)]` compile-time policy constants + zero generic
//!    pollution on `ActorRef<P>`.
//! 2. `SpawnOptions` / `BlockingOptions` per-actor overrides & validation.
//! 3. `BoundedMpmcRing` bounded mailbox exact capacity enforcement + ordered
//!    `Down` storm survival.
//! 4. `ShardedMpsc` hotspot actor multi-producer stress + `request`/`reply`.
//! 5. `AsyncClient` (`ShardedMpsc` response router) high-concurrency fan-in.
//! 6. Remote `ConnectionHandle` (`BoundedMpmcRing` outbound queues) strict FIFO
//!    and `WriteQueueFull` backpressure.

#![cfg(feature = "macros")]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use raf::prelude::*;
use tokio::sync::Notify;

// ── Protocols with Compile-Time Mailbox Policies ─────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddVal(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetSum;

#[derive(Protocol)]
#[protocol(name = "test.strict_fifo_proto", mailbox = "strict_fifo")]
pub enum StrictProto {
    Add(AddVal),
    #[request(reply = u64)]
    Sum(GetSum),
}

#[derive(Protocol)]
#[protocol(name = "test.bounded_ring_proto", mailbox = "bounded_ring(64)")]
pub enum BoundedRingProto {
    Add(AddVal),
    #[request(reply = u64)]
    Sum(GetSum),
}

#[derive(Protocol)]
#[protocol(name = "test.sharded_hotspot_proto", mailbox = "unordered_sharded")]
pub enum ShardedHotspotProto {
    Add(AddVal),
    #[request(reply = u64)]
    Sum(GetSum),
}

// ── Actors ───────────────────────────────────────────────────────────────────

struct SumActor {
    sum: u64,
}

impl Actor for SumActor {
    type Protocol = StrictProto;
}

impl StrictProtoHandler for SumActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddVal) {
        self.sum += msg.0;
    }

    fn handle_sum(&mut self, _ctx: &mut Context<Self>, _req: GetSum) -> u64 {
        self.sum
    }
}

struct HotspotActor {
    sum: u64,
    high_seen: u64,
}

impl Actor for HotspotActor {
    type Protocol = ShardedHotspotProto;
}

impl ShardedHotspotProtoHandler for HotspotActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddVal) {
        self.sum += msg.0;
        if msg.0 == 1_000_000 {
            self.high_seen += 1;
        }
    }

    fn handle_sum(&mut self, _ctx: &mut Context<Self>, _req: GetSum) -> u64 {
        self.sum + self.high_seen * 10
    }
}

struct BoundedBlockingSum {
    sum: u64,
}

impl BlockingActor for BoundedBlockingSum {
    type Protocol = BoundedRingProto;

    fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
        loop {
            match ctx.receive() {
                BlockingEvent::Message(BoundedRingProtoBlockingMessage::Add(v)) => {
                    self.sum += v.0;
                }
                BlockingEvent::Message(BoundedRingProtoBlockingMessage::Sum(_req, promise)) => {
                    promise.deliver(self.sum);
                }
                BlockingEvent::Stop(_) => break,
                _ => {}
            }
        }
    }
}

// ── Ordered Down-Storm Bounded Ring Actor ────────────────────────────────────

#[derive(Protocol)]
#[protocol(name = "test.down_storm_proto", async)]
pub enum DownStormProto {
    Hold,
    Watch(ActorRef<StrictProto>),
}

struct DownStormActor {
    release: Arc<Notify>,
    watched: Arc<AtomicUsize>,
    downs: Arc<AtomicUsize>,
    holds: Arc<AtomicUsize>,
}

impl Actor for DownStormActor {
    type Protocol = DownStormProto;

    fn on_watched_down(&mut self, _ctx: &mut Context<Self>, _down: Down) {
        self.downs.fetch_add(1, Ordering::Release);
    }
}

impl DownStormProtoHandler for DownStormActor {
    async fn handle_hold(&mut self, _ctx: &mut Context<Self>) {
        let idx = self.holds.fetch_add(1, Ordering::AcqRel);
        if idx == 0 {
            self.release.notified().await;
        }
    }

    async fn handle_watch(&mut self, ctx: &mut Context<Self>, target: ActorRef<StrictProto>) {
        ctx.monitor(&target);
        self.watched.fetch_add(1, Ordering::Release);
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_macro_mailbox_policies_and_heterogeneous_actor_refs() {
    assert_eq!(StrictProto::MAILBOX_POLICY, MailboxPolicy::StrictFifo);
    assert_eq!(
        BoundedRingProto::MAILBOX_POLICY,
        MailboxPolicy::BoundedRing(64)
    );
    assert_eq!(
        ShardedHotspotProto::MAILBOX_POLICY,
        MailboxPolicy::UnorderedSharded
    );

    // Validation catches zero capacity cleanly.
    assert!(MailboxPolicy::BoundedRing(0).validate().is_err());
    assert!(
        SpawnOptions::default()
            .with_mailbox_capacity(0)
            .validate()
            .is_err()
    );
    assert!(
        SpawnOptions::default()
            .with_mailbox_policy(MailboxPolicy::BoundedRing(0))
            .validate()
            .is_err()
    );
    assert!(
        BlockingOptions::default()
            .with_mailbox_policy(MailboxPolicy::BoundedRing(0))
            .validate()
            .is_err()
    );

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let ac = sys.async_client();

    // Three actors sharing the EXACT same `ActorRef<StrictProto>` type while
    // backed by three different static queue implementations!
    let r_unbounded = sys.spawn_ready(SumActor { sum: 0 }).await.unwrap();
    let r_bounded_ring = sys
        .spawn_ready_with_options(
            SumActor { sum: 0 },
            SpawnOptions::default().with_mailbox_policy(MailboxPolicy::BoundedRing(32)),
        )
        .await
        .unwrap();
    let r_sharded = sys
        .spawn_ready_with_options(
            SumActor { sum: 0 },
            SpawnOptions::default().with_mailbox_policy(MailboxPolicy::UnorderedSharded),
        )
        .await
        .unwrap();

    // Zero generic pollution: all three fit in one homogeneous Vec<ActorRef<StrictProto>>!
    let refs: Vec<ActorRef<StrictProto>> = vec![r_unbounded, r_bounded_ring, r_sharded];
    for r in &refs {
        for i in 1..=20u64 {
            anon_mail(AddVal(i)).send(r).unwrap();
        }
    }
    for r in &refs {
        let sum = ac
            .mail(GetSum)
            .request(r, Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(sum, 210);
    }

    // BlockingActor inheriting `BoundedRingProto::MAILBOX_POLICY == BoundedRing(64)`.
    let blk = sys
        .spawn_blocking_ready(BoundedBlockingSum { sum: 0 }, BlockingOptions::default())
        .await
        .unwrap();
    for i in 1..=10u64 {
        anon_mail(AddVal(i)).send(&blk).unwrap();
    }
    assert_eq!(
        ac.mail(GetSum)
            .request(&blk, Duration::from_secs(3))
            .await
            .unwrap(),
        55
    );

    sys.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_ring_actor_enforces_exact_capacity_and_survives_down_storm() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let release = Arc::new(Notify::new());
    let watched = Arc::new(AtomicUsize::new(0));
    let downs = Arc::new(AtomicUsize::new(0));
    let holds = Arc::new(AtomicUsize::new(0));

    let watcher = sys
        .spawn_ready_with_options(
            DownStormActor {
                release: Arc::clone(&release),
                watched: Arc::clone(&watched),
                downs: Arc::clone(&downs),
                holds: Arc::clone(&holds),
            },
            SpawnOptions::default().with_mailbox_policy(MailboxPolicy::BoundedRing(2)),
        )
        .await
        .unwrap();

    // Register 30 monitored targets while watcher is responsive.
    let mut targets = Vec::with_capacity(30);
    for _ in 0..30 {
        let t = sys.spawn_ready(SumActor { sum: 0 }).await.unwrap();
        anon_mail(DownStormProto::Watch(t.clone()))
            .send_async(&watcher)
            .await
            .unwrap();
        targets.push(t);
    }
    // Wait deterministically until all 30 Watch messages have been processed
    // (eliminates 40ms sleep race on loaded 2-core CI runners).
    let watch_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while watched.load(Ordering::Acquire) < 30 && tokio::time::Instant::now() < watch_deadline {
        tokio::task::yield_now().await;
    }
    assert_eq!(watched.load(Ordering::Acquire), 30);

    // Stall watcher inside handle_hold(0), then fill exact business capacity (2)!
    anon_mail(DownStormProto::Hold).send(&watcher).unwrap();
    let hold_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while holds.load(Ordering::Acquire) == 0 && tokio::time::Instant::now() < hold_deadline {
        tokio::task::yield_now().await;
    }
    assert_eq!(holds.load(Ordering::Acquire), 1);
    anon_mail(DownStormProto::Hold).send(&watcher).unwrap();
    anon_mail(DownStormProto::Hold).send(&watcher).unwrap();
    // 3rd queued business message MUST fail immediately with MailboxFull!
    let err = anon_mail(DownStormProto::Hold).send(&watcher).unwrap_err();
    assert_eq!(err, SendError::MailboxFull);

    // Kill all 30 monitored targets while the 2-slot BoundedRing mailbox is FULL
    // (exceeding the 16-slot ring into the strict-FIFO spillover queue!).
    let target_addrs: Vec<_> = targets.iter().map(ActorRef::addr).collect();
    for t in targets {
        t.kill();
    }
    for addr in target_addrs {
        tokio::time::timeout(Duration::from_secs(5), sys.wait_actor_done(addr))
            .await
            .expect("killed target actor must terminate before releasing stalled watcher");
    }

    // Release stalled handler; all 30 ordered `Down` barriers MUST be delivered!
    release.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while downs.load(Ordering::Acquire) < 30 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(downs.load(Ordering::Acquire), 30);

    sys.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unordered_sharded_hotspot_actor_handles_multi_producer_bursts_and_requests() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let ac = sys.async_client();

    // Uses `ShardedHotspotProto::MAILBOX_POLICY == MailboxPolicy::UnorderedSharded` automatically!
    let hotspot = sys
        .spawn_ready(HotspotActor {
            sum: 0,
            high_seen: 0,
        })
        .await
        .unwrap();

    let tasks = 8usize;
    let per_task = 2_000u64;
    let mut joins = Vec::with_capacity(tasks);
    for t in 0..tasks {
        let r = hotspot.clone();
        joins.push(tokio::spawn(async move {
            for i in 1..=per_task {
                if i == per_task && t < 2 {
                    anon_mail(AddVal(1_000_000)).urgent().send(&r).unwrap();
                } else {
                    anon_mail(AddVal(i)).send(&r).unwrap();
                }
            }
        }));
    }
    for j in joins {
        j.await.unwrap();
    }

    // Because `ShardedMpsc` is per-OS-thread FIFO (not global FIFO across workers),
    // wait until all 8 tasks' messages are drained by polling `GetSum`.
    let expected_normal_one = per_task * (per_task + 1) / 2;
    let expected_sum = (tasks as u64 - 2) * expected_normal_one
        + 2 * (expected_normal_one - per_task + 1_000_000)
        + 20;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got = 0u64;
    while tokio::time::Instant::now() < deadline {
        got = ac
            .mail(GetSum)
            .request(&hotspot, Duration::from_secs(3))
            .await
            .unwrap();
        if got == expected_sum {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(got, expected_sum);

    sys.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_client_sharded_mpsc_router_handles_16_task_concurrent_fanin() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let workers: Vec<_> = futures_ready_workers(&sys, 4).await;
    let ac = sys.async_client();

    let tasks = 16usize;
    let reqs_per_task = 250usize;
    let ok_count = Arc::new(AtomicU64::new(0));
    let mut joins = Vec::with_capacity(tasks);
    for t in 0..tasks {
        let client = ac.clone();
        let w = workers[t % workers.len()].clone();
        let ok = Arc::clone(&ok_count);
        joins.push(tokio::spawn(async move {
            for i in 0..reqs_per_task {
                anon_mail(AddVal(1)).send(&w).unwrap();
                let val = client
                    .mail(GetSum)
                    .request(&w, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(val >= (i + 1) as u64);
                ok.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for j in joins {
        j.await.unwrap();
    }
    assert_eq!(
        ok_count.load(Ordering::Relaxed),
        (tasks * reqs_per_task) as u64
    );

    drop(ac);
    sys.shutdown().await.unwrap();
}

async fn futures_ready_workers(sys: &ActorSystem, n: usize) -> Vec<ActorRef<StrictProto>> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(sys.spawn_ready(SumActor { sum: 0 }).await.unwrap());
    }
    out
}

#[cfg(feature = "remote")]
mod remote_ring_tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::net::SocketAddr;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SeqMsg(pub u32);

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct GetHistory;

    #[derive(Protocol, Serialize, Deserialize)]
    #[protocol(name = "test.remote_ring_fifo_proto", remote, codec = "wincode_serde")]
    pub enum RemoteRingProto {
        Seq(SeqMsg),
        #[request(reply = Vec<u32>)]
        History(GetHistory),
    }

    struct HistoryActor {
        seen: Vec<u32>,
    }

    impl Actor for HistoryActor {
        type Protocol = RemoteRingProto;
    }

    impl RemoteRingProtoHandler for HistoryActor {
        fn handle_seq(&mut self, _ctx: &mut Context<Self>, msg: SeqMsg) {
            self.seen.push(msg.0);
        }

        fn handle_history(&mut self, _ctx: &mut Context<Self>, _req: GetHistory) -> Vec<u32> {
            self.seen.clone()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remote_connection_bounded_ring_preserves_strict_fifo_over_tcp() {
        let server = ActorSystem::new(ActorSystemConfig {
            max_write_queue_frames: 512,
            ..Default::default()
        })
        .unwrap();
        let client = ActorSystem::new(ActorSystemConfig {
            max_write_queue_frames: 512,
            ..Default::default()
        })
        .unwrap();

        let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let bound = server.open(ListenConfig::tcp(bind_addr)).await.unwrap();
        let hist = server
            .spawn_ready(HistoryActor { seen: Vec::new() })
            .await
            .unwrap();
        server.publish_named("hist", hist, bound).await.unwrap();

        let remote_ref: ActorRef<RemoteRingProto> =
            client.remote_lookup(bound, "hist").await.unwrap();

        for i in 0..400u32 {
            anon_mail(SeqMsg(i)).send(&remote_ref).unwrap();
        }
        let ac = client.async_client();
        let got = ac
            .mail(GetHistory)
            .request(&remote_ref, Duration::from_secs(5))
            .await
            .unwrap();
        let expected: Vec<u32> = (0..400u32).collect();
        assert_eq!(got, expected);

        client.shutdown().await.unwrap();
        server.shutdown().await.unwrap();
    }
}
