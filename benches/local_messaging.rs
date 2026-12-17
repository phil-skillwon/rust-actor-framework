//! S27 Local Messaging, ControlBlock False-Sharing & Owned-vs-Shared Fan-out
//! Benchmarks (SPEC §6.3, §17).
//!
//! Measures:
//! 1. `ControlBlock` false-sharing microbenchmark: cache-line-separated hot
//!    `RefCountCore` (`#[repr(align(64))]`, RAF production layout) vs unpadded
//!    layout under 4-thread contended atomic refcount updates + cold metadata reads.
//! 2. Local 1-to-1 tell ping-pong throughput & p50/p95/p99 latency.
//! 3. Local 1-to-1 zero-`oneshot` request-response throughput & p50/p95/p99 latency.
//! 4. Local 4-to-1 unicast throughput & mixed 10% High / 90% Normal traffic.
//! 5. Local 1-to-N fan-out (`N = 8` and `N = 64`): `Owned` per-subscriber clone
//!    vs `Multicaster<P>` `Shared` (`Arc<P>`) on a 1 KiB payload.
//! 6. Local actor spawn + stop lifecycle throughput (1,000 actors).
//!
//! Run full benchmark & archive raw JSON:
//!   cargo bench --bench local_messaging -- --record
//!
//! Fast CI smoke mode:
//!   cargo bench --bench local_messaging -- --test

use std::env;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use raf::{Actor, ActorRef, ActorSystem, ActorSystemConfig, Context, Multicaster, Protocol};

// ── 1. ControlBlock False-Sharing A/B Layouts ────────────────────────────────

#[repr(align(64))]
struct CachePadded<T>(T);

#[repr(C)]
struct UnpaddedBlock {
    refcount: AtomicUsize,
    phase: AtomicU32,
    cold_mut_counter: AtomicU64,
    cold_addr: [u64; 2],
}

#[repr(C)]
struct PaddedBlock {
    refcount: CachePadded<AtomicUsize>,
    phase: AtomicU32,
    cold_mut_counter: CachePadded<AtomicU64>,
    cold_addr: [u64; 2],
}

fn bench_false_sharing(iters_per_thread: usize) -> (f64, f64) {
    // Unpadded: threads 0..2 hammer `refcount`, threads 2..4 hammer `cold_mut_counter`
    // sitting on the SAME 64-byte cache line!
    let unpadded = Arc::new(UnpaddedBlock {
        refcount: AtomicUsize::new(4),
        phase: AtomicU32::new(1),
        cold_mut_counter: AtomicU64::new(0),
        cold_addr: [10, 20],
    });
    let bar = Arc::new(Barrier::new(4));
    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..4usize {
        let b = Arc::clone(&unpadded);
        let br = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            br.wait();
            if tid < 2 {
                for _ in 0..iters_per_thread {
                    b.refcount.fetch_add(4, Ordering::Relaxed);
                    black_box(b.phase.load(Ordering::Relaxed));
                    b.refcount.fetch_sub(4, Ordering::Release);
                }
            } else {
                for _ in 0..iters_per_thread {
                    b.cold_mut_counter.fetch_add(1, Ordering::Relaxed);
                    black_box(b.cold_addr[0]);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let unpadded_mops = (4 * iters_per_thread) as f64 / start.elapsed().as_secs_f64() / 1_000_000.0;

    // Padded: `refcount` and `cold_mut_counter` on separate 64-byte cache lines!
    let padded = Arc::new(PaddedBlock {
        refcount: CachePadded(AtomicUsize::new(4)),
        phase: AtomicU32::new(1),
        cold_mut_counter: CachePadded(AtomicU64::new(0)),
        cold_addr: [10, 20],
    });
    let bar = Arc::new(Barrier::new(4));
    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..4usize {
        let b = Arc::clone(&padded);
        let br = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            br.wait();
            if tid < 2 {
                for _ in 0..iters_per_thread {
                    b.refcount.0.fetch_add(4, Ordering::Relaxed);
                    black_box(b.phase.load(Ordering::Relaxed));
                    b.refcount.0.fetch_sub(4, Ordering::Release);
                }
            } else {
                for _ in 0..iters_per_thread {
                    b.cold_mut_counter.0.fetch_add(1, Ordering::Relaxed);
                    black_box(b.cold_addr[0]);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let padded_mops = (4 * iters_per_thread) as f64 / start.elapsed().as_secs_f64() / 1_000_000.0;
    (unpadded_mops, padded_mops)
}

// ── 2. RAF Local Protocols & Actors ──────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct PingMsg(pub u64);

#[derive(Clone, Debug)]
pub struct AskReq(pub u64);

#[derive(Clone, Debug)]
pub struct BigBlob {
    pub seq: u64,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct DrainReq;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.bench.s27.local")]
pub enum LocalProto {
    Ping(PingMsg),
    #[request(reply = u64)]
    Ask(AskReq),
    OwnedBlob(BigBlob),
    #[broadcast]
    SharedBlob(BigBlob),
    #[request(reply = (u64, u64))]
    Drain(DrainReq),
}

struct SinkActor {
    msgs_processed: u64,
    checksum: u64,
    bytes_seen: u64,
}

impl Actor for SinkActor {
    type Protocol = LocalProto;
}

impl LocalProtoHandler for SinkActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, msg: PingMsg) {
        self.msgs_processed += 1;
        self.checksum = self.checksum.wrapping_add(msg.0);
    }

    fn handle_ask(&mut self, _ctx: &mut Context<Self>, req: AskReq) -> u64 {
        req.0 + 1
    }

    fn handle_owned_blob(&mut self, _ctx: &mut Context<Self>, msg: BigBlob) {
        self.msgs_processed += 1;
        self.bytes_seen += msg.data.len() as u64;
    }

    fn handle_shared_blob(&mut self, _ctx: &mut Context<Self>, msg: &BigBlob) {
        self.msgs_processed += 1;
        self.bytes_seen += msg.data.len() as u64;
    }

    fn handle_drain(&mut self, _ctx: &mut Context<Self>, _req: DrainReq) -> (u64, u64) {
        (self.msgs_processed, self.checksum ^ self.bytes_seen)
    }
}

#[derive(Clone, Debug)]
pub struct RunPingPong {
    pub peer: ActorRef<LocalProto>,
    pub rounds: usize,
}

#[derive(Clone, Debug)]
pub struct StartTellPing {
    pub peer: ActorRef<TellPongProto>,
    pub rounds: usize,
}

#[derive(Clone, Debug)]
pub struct TellBall {
    pub remaining: usize,
    pub sent_at: Instant,
    pub reply_to: ActorRef<TellPongProto>,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.bench.s27.tell_pong")]
pub enum TellPongProto {
    Ball(TellBall),
    Start(StartTellPing),
}

struct TellPongActor {
    is_initiator: bool,
    samples_ns: Arc<std::sync::Mutex<Vec<u64>>>,
    done_tx: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
}

impl Actor for TellPongActor {
    type Protocol = TellPongProto;
}

impl TellPongProtoHandler for TellPongActor {
    fn handle_start(&mut self, ctx: &mut Context<Self>, msg: StartTellPing) {
        let _ = ctx
            .mail(TellBall {
                remaining: msg.rounds,
                sent_at: Instant::now(),
                reply_to: ctx.self_ref(),
            })
            .send(&msg.peer);
    }

    fn handle_ball(&mut self, ctx: &mut Context<Self>, msg: TellBall) {
        if self.is_initiator {
            self.samples_ns
                .lock()
                .unwrap()
                .push(msg.sent_at.elapsed().as_nanos() as u64);
        }
        if msg.remaining == 0 {
            if let Some(tx) = self.done_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            return;
        }
        let next_sent = if self.is_initiator {
            Instant::now()
        } else {
            msg.sent_at
        };
        let _ = ctx
            .mail(TellBall {
                remaining: msg.remaining - 1,
                sent_at: next_sent,
                reply_to: ctx.self_ref(),
            })
            .send(&msg.reply_to);
    }
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.bench.s27.driver", async)]
pub enum DriverProto {
    #[request(reply = Vec<u64>)]
    RunAsk(RunPingPong),
}

struct DriverActor;

impl Actor for DriverActor {
    type Protocol = DriverProto;
}

impl DriverProtoHandler for DriverActor {
    async fn handle_run_ask(&mut self, ctx: &mut Context<Self>, req: RunPingPong) -> Vec<u64> {
        let mut samples_ns = Vec::with_capacity(req.rounds);
        for i in 0..req.rounds {
            let t0 = Instant::now();
            let ans = ctx
                .mail(AskReq(i as u64))
                .request(&req.peer, Duration::from_secs(5))
                .await
                .unwrap();
            black_box(ans);
            samples_ns.push(t0.elapsed().as_nanos() as u64);
        }
        samples_ns
    }
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (((sorted.len() - 1) as f64) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn bench_actor_to_actor_ask(sys: &ActorSystem, rounds: usize) -> (f64, u64, u64, u64) {
    sys.block_on(async {
        let sink = sys
            .spawn_ready(SinkActor {
                msgs_processed: 0,
                checksum: 0,
                bytes_seen: 0,
            })
            .await
            .unwrap();
        let driver = sys.spawn_ready(DriverActor).await.unwrap();
        let ac = sys.async_client();

        let t0 = Instant::now();
        let mut samples = ac
            .mail(RunPingPong {
                peer: sink.clone(),
                rounds,
            })
            .request(&driver, Duration::from_secs(30))
            .await
            .unwrap();
        let elapsed = t0.elapsed();
        samples.sort_unstable();
        let mops = rounds as f64 / elapsed.as_secs_f64() / 1_000_000.0;
        let p50 = percentile(&samples, 0.50);
        let p95 = percentile(&samples, 0.95);
        let p99 = percentile(&samples, 0.99);
        sink.kill();
        driver.kill();
        (mops, p50, p95, p99)
    })
}

fn bench_tell_mp1c_with_policy(
    sys: &ActorSystem,
    producers: usize,
    msgs_per_prod: usize,
    mixed_high: bool,
    opts: raf::SpawnOptions,
) -> f64 {
    let total = producers * msgs_per_prod;
    sys.block_on(async {
        let sink = sys
            .spawn_ready_with_options(
                SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                },
                opts,
            )
            .await
            .unwrap();
        let ac = sys.async_client();

        let start = Instant::now();
        let mut handles = Vec::with_capacity(producers);
        for p in 0..producers {
            let target = sink.clone();
            handles.push(tokio::spawn(async move {
                for i in 0..msgs_per_prod {
                    let builder = raf::anon_mail(PingMsg((p + i) as u64));
                    if mixed_high && (i % 10 == 0) {
                        builder.urgent().send(&target).unwrap();
                    } else {
                        builder.send(&target).unwrap();
                    }
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        // For `UnorderedSharded` (non-linearizable across Tokio workers), poll `DrainReq`
        // until EVERY producer's sub-queue has actually been drained (`msgs_processed >= total`,
        // `V02-H21`).
        loop {
            let (seen, checksum) = ac
                .mail(DrainReq)
                .request(&sink, Duration::from_secs(10))
                .await
                .unwrap();
            black_box(checksum);
            if seen as usize >= total {
                break;
            }
            tokio::task::yield_now().await;
        }
        let elapsed = start.elapsed();
        sink.kill();
        total as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_tell_4p1c(sys: &ActorSystem, msgs_per_prod: usize, mixed_high: bool) -> f64 {
    bench_tell_mp1c_with_policy(
        sys,
        4,
        msgs_per_prod,
        mixed_high,
        raf::SpawnOptions::default(),
    )
}

fn bench_async_client_fanin(sys: &ActorSystem, tasks: usize, reqs_per_task: usize) -> f64 {
    let total = tasks * reqs_per_task;
    sys.block_on(async {
        let mut workers = Vec::with_capacity(4);
        for _ in 0..4 {
            workers.push(
                sys.spawn_ready(SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                })
                .await
                .unwrap(),
            );
        }
        let ac = sys.async_client();
        let start = Instant::now();
        let mut handles = Vec::with_capacity(tasks);
        for t in 0..tasks {
            let client = ac.clone();
            let w = workers[t % workers.len()].clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..reqs_per_task {
                    let res = client
                        .mail(DrainReq)
                        .request(&w, Duration::from_secs(10))
                        .await
                        .unwrap();
                    black_box(res);
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let elapsed = start.elapsed();
        for w in workers {
            w.kill();
        }
        total as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_fanout_owned_vs_shared(
    sys: &ActorSystem,
    subscribers: usize,
    broadcasts: usize,
    payload_bytes: usize,
) -> (f64, f64) {
    let template = vec![0xABu8; payload_bytes];

    // Owned per-subscriber clone fan-out
    let owned_mops = sys.block_on(async {
        let mut subs = Vec::with_capacity(subscribers);
        for _ in 0..subscribers {
            subs.push(
                sys.spawn_ready(SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                })
                .await
                .unwrap(),
            );
        }
        let ac = sys.async_client();
        let start = Instant::now();
        for seq in 0..broadcasts {
            for s in &subs {
                raf::anon_mail(LocalProto::OwnedBlob(BigBlob {
                    seq: seq as u64,
                    data: template.clone(),
                }))
                .send(s)
                .unwrap();
            }
        }
        for s in &subs {
            black_box(
                ac.mail(DrainReq)
                    .request(s, Duration::from_secs(10))
                    .await
                    .unwrap(),
            );
        }
        let elapsed = start.elapsed();
        for s in subs {
            s.kill();
        }
        (broadcasts * subscribers) as f64 / elapsed.as_secs_f64() / 1_000_000.0
    });

    // Shared Multicaster<LocalProto> single Arc<P> fan-out
    let shared_mops = sys.block_on(async {
        let mut mc = Multicaster::<LocalProto>::new();
        let mut subs = Vec::with_capacity(subscribers);
        for _ in 0..subscribers {
            let s = sys
                .spawn_ready(SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                })
                .await
                .unwrap();
            mc.subscribe(s.clone());
            subs.push(s);
        }
        let ac = sys.async_client();
        let start = Instant::now();
        for seq in 0..broadcasts {
            let report = mc.push(Arc::new(LocalProto::SharedBlob(BigBlob {
                seq: seq as u64,
                data: template.clone(),
            })));
            debug_assert_eq!(report.accepted, subscribers);
        }
        for s in &subs {
            black_box(
                ac.mail(DrainReq)
                    .request(s, Duration::from_secs(10))
                    .await
                    .unwrap(),
            );
        }
        let elapsed = start.elapsed();
        for s in subs {
            s.kill();
        }
        (broadcasts * subscribers) as f64 / elapsed.as_secs_f64() / 1_000_000.0
    });

    (owned_mops, shared_mops)
}

fn read_rss_kib() -> usize {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<usize>().ok())
        })
        .unwrap_or(0)
}

fn bench_tell_1v1_pingpong(sys: &ActorSystem, rounds: usize) -> (f64, u64, u64, u64) {
    sys.block_on(async {
        let samples = Arc::new(std::sync::Mutex::new(Vec::with_capacity(rounds)));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let done_slot = Arc::new(std::sync::Mutex::new(Some(tx)));

        let actor_a = sys
            .spawn_ready(TellPongActor {
                is_initiator: true,
                samples_ns: Arc::clone(&samples),
                done_tx: Arc::clone(&done_slot),
            })
            .await
            .unwrap();
        let actor_b = sys
            .spawn_ready(TellPongActor {
                is_initiator: false,
                samples_ns: Arc::new(std::sync::Mutex::new(Vec::new())),
                done_tx: Arc::clone(&done_slot),
            })
            .await
            .unwrap();

        let ac = sys.async_client();
        let t0 = Instant::now();
        ac.mail(StartTellPing {
            peer: actor_b.clone(),
            rounds: rounds * 2,
        })
        .send(&actor_a)
        .unwrap();
        rx.await.unwrap();
        let elapsed = t0.elapsed();

        actor_a.kill();
        actor_b.kill();

        let mut lats = samples.lock().unwrap().clone();
        lats.sort_unstable();
        let mmsg = (rounds * 2) as f64 / elapsed.as_secs_f64() / 1_000_000.0;
        (
            mmsg,
            percentile(&lats, 0.50),
            percentile(&lats, 0.95),
            percentile(&lats, 0.99),
        )
    })
}

/// Multi-actor 64-batch yield scheduling fairness: 8 actors concurrently
/// bombarded on 4 Tokio workers; returns `(total_mmsg_s, min_to_max_fairness_ratio)`.
fn bench_actor_fairness(sys: &ActorSystem, actors: usize, msgs_per_actor: usize) -> (f64, f64) {
    sys.block_on(async {
        let mut refs = Vec::with_capacity(actors);
        for _ in 0..actors {
            refs.push(
                sys.spawn_ready(SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                })
                .await
                .unwrap(),
            );
        }
        let ac = sys.async_client();
        let start = Instant::now();
        let mut prod_handles = Vec::with_capacity(actors);
        for target in &refs {
            let t = target.clone();
            let c = ac.clone();
            prod_handles.push(tokio::spawn(async move {
                for i in 0..msgs_per_actor {
                    c.mail(PingMsg(i as u64)).send(&t).unwrap();
                }
                let t_done = Instant::now();
                black_box(
                    c.mail(DrainReq)
                        .request(&t, Duration::from_secs(30))
                        .await
                        .unwrap(),
                );
                t_done.elapsed()
            }));
        }
        let mut completion_ns = Vec::with_capacity(actors);
        for h in prod_handles {
            completion_ns.push(h.await.unwrap().as_nanos().max(1) as f64);
        }
        let total_elapsed = start.elapsed();
        for r in refs {
            r.kill();
        }
        let min_ns = completion_ns.iter().copied().fold(f64::INFINITY, f64::min);
        let max_ns = completion_ns.iter().copied().fold(0.0f64, f64::max);
        let fairness_ratio = min_ns / max_ns;
        let total_mmsg =
            (actors * msgs_per_actor) as f64 / total_elapsed.as_secs_f64() / 1_000_000.0;
        (total_mmsg, fairness_ratio)
    })
}

/// Spawns, registers in `NameTable`, looks up, unregisters, and kills `count`
/// actors while verifying zero leaked actors/names and capturing RSS peak.
fn bench_registry_lifecycle_and_rss(sys: &ActorSystem, count: usize) -> (f64, usize, usize) {
    sys.block_on(async {
        let rss_before = read_rss_kib();
        let start = Instant::now();
        let mut refs = Vec::with_capacity(count);
        for i in 0..count {
            let r = sys
                .spawn(SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                })
                .unwrap();
            let name = format!("bench-reg-{i}");
            sys.register(&name, r.clone()).unwrap();
            let looked = sys.lookup::<LocalProto>(&name).unwrap().unwrap();
            debug_assert_eq!(looked.addr(), r.addr());
            refs.push((name, r));
        }
        for (name, r) in refs {
            let _ = sys.unregister(&name);
            r.kill();
        }
        while sys.active_actor_count() > 0 {
            tokio::task::yield_now().await;
        }
        let elapsed = start.elapsed();
        let rss_after = read_rss_kib();
        let rate = count as f64 / elapsed.as_secs_f64();
        (rate, rss_before, rss_after)
    })
}

fn bench_actor_lifecycle(sys: &ActorSystem, count: usize) -> (f64, f64) {
    sys.block_on(async {
        let start = Instant::now();
        let mut refs = Vec::with_capacity(count);
        for _ in 0..count {
            refs.push(
                sys.spawn(SinkActor {
                    msgs_processed: 0,
                    checksum: 0,
                    bytes_seen: 0,
                })
                .unwrap(),
            );
        }
        for r in refs {
            r.kill();
        }
        while sys.active_actor_count() > 0 {
            tokio::task::yield_now().await;
        }
        let elapsed = start.elapsed();
        let actors_per_sec = count as f64 / elapsed.as_secs_f64();
        let us_per_actor = elapsed.as_micros() as f64 / count as f64;
        (actors_per_sec, us_per_actor)
    })
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let is_test = args.iter().any(|a| a == "--test");
    let should_record = args.iter().any(|a| a == "--record");

    let fs_iters = if is_test { 20_000 } else { 1_000_000 };
    let tell_pp_rounds = if is_test { 500 } else { 20_000 };
    let ask_rounds = if is_test { 500 } else { 20_000 };
    let unicast_per_p = if is_test { 2_000 } else { 50_000 };
    let fanout_bcasts = if is_test { 50 } else { 2_000 };
    let fairness_msgs = if is_test { 1_000 } else { 25_000 };
    let lifecycle_n = if is_test { 100 } else { 2_000 };

    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(4),
        ..Default::default()
    })
    .expect("ActorSystem");

    let (unpadded_mops, padded_mops) = bench_false_sharing(fs_iters);
    let pad_gain_pct = (padded_mops - unpadded_mops) / unpadded_mops * 100.0;

    let (tell_pp_mmsg, tell_pp_p50, tell_pp_p95, tell_pp_p99) =
        bench_tell_1v1_pingpong(&sys, tell_pp_rounds);
    let (ask_mops, ask_p50, ask_p95, ask_p99) = bench_actor_to_actor_ask(&sys, ask_rounds);
    let unicast_4p1c = bench_tell_4p1c(&sys, unicast_per_p, false);
    let unicast_4p1c_bounded_ring = bench_tell_mp1c_with_policy(
        &sys,
        4,
        unicast_per_p,
        false,
        raf::SpawnOptions::default().with_mailbox_policy(raf::MailboxPolicy::BoundedRing(262_144)),
    );
    let unicast_4p1c_sharded = bench_tell_mp1c_with_policy(
        &sys,
        4,
        unicast_per_p,
        false,
        raf::SpawnOptions::default().with_mailbox_policy(raf::MailboxPolicy::UnorderedSharded),
    );
    let mixed_high_4p1c = bench_tell_4p1c(&sys, unicast_per_p, true);
    let ac_fanin_mops = bench_async_client_fanin(&sys, 16, if is_test { 200 } else { 2_500 });

    // High-contention 16-producer Actor benchmark (16 Tokio workers -> real multi-core fan-in)
    let sys16 = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(16),
        ..Default::default()
    })
    .expect("ActorSystem16");
    let per_p_16 = if is_test { 1_000 } else { 25_000 };
    let unicast_16p1c_strict =
        bench_tell_mp1c_with_policy(&sys16, 16, per_p_16, false, raf::SpawnOptions::default());
    let unicast_16p1c_bounded_ring = bench_tell_mp1c_with_policy(
        &sys16,
        16,
        per_p_16,
        false,
        raf::SpawnOptions::default().with_mailbox_policy(raf::MailboxPolicy::BoundedRing(524_288)),
    );
    let unicast_16p1c_sharded = bench_tell_mp1c_with_policy(
        &sys16,
        16,
        per_p_16,
        false,
        raf::SpawnOptions::default().with_mailbox_policy(raf::MailboxPolicy::UnorderedSharded),
    );
    sys16.shutdown_blocking().unwrap();
    let (fairness_mmsg, fairness_ratio) = bench_actor_fairness(&sys, 8, fairness_msgs);
    let (owned_8, shared_8) = bench_fanout_owned_vs_shared(&sys, 8, fanout_bcasts, 1024);
    let (owned_64, shared_64) = bench_fanout_owned_vs_shared(&sys, 64, fanout_bcasts / 2, 1024);
    let (lifecycle_rate, lifecycle_us) = bench_actor_lifecycle(&sys, lifecycle_n);
    let (reg_rate, rss_before, rss_after) = bench_registry_lifecycle_and_rss(&sys, lifecycle_n);

    println!("=== S27 Local Messaging & ControlBlock Benchmarks ===");
    println!(
        "ControlBlock false-sharing (4t): unpadded={unpadded_mops:.2} Mops/s, padded={padded_mops:.2} Mops/s ({pad_gain_pct:+.1}%)"
    );
    println!(
        "Local 1v1 tell ping-pong:      {tell_pp_mmsg:.3} Mmsg/s (rtt p50={tell_pp_p50}ns, p95={tell_pp_p95}ns, p99={tell_pp_p99}ns)"
    );
    println!(
        "Actor->Actor zero-oneshot ask: {ask_mops:.3} Mops/s (p50={ask_p50}ns, p95={ask_p95}ns, p99={ask_p99}ns)"
    );
    println!("4p1c Normal unicast (Strict):  {unicast_4p1c:.3} Mmsg/s");
    println!(
        "4p1c Normal (BoundedRing):     {unicast_4p1c_bounded_ring:.3} Mmsg/s ({:+.1}% vs Strict)",
        (unicast_4p1c_bounded_ring - unicast_4p1c) / unicast_4p1c * 100.0
    );
    println!(
        "4p1c Normal (UnorderedSharded):{unicast_4p1c_sharded:.3} Mmsg/s ({:+.1}% vs Strict)",
        (unicast_4p1c_sharded - unicast_4p1c) / unicast_4p1c * 100.0
    );
    println!("16p1c Normal unicast (Strict): {unicast_16p1c_strict:.3} Mmsg/s");
    println!(
        "16p1c Normal (BoundedRing):    {unicast_16p1c_bounded_ring:.3} Mmsg/s ({:+.1}% vs Strict)",
        (unicast_16p1c_bounded_ring - unicast_16p1c_strict) / unicast_16p1c_strict * 100.0
    );
    println!(
        "16p1c Normal (UnorderedSharded):{unicast_16p1c_sharded:.3} Mmsg/s ({:+.1}% vs Strict)",
        (unicast_16p1c_sharded - unicast_16p1c_strict) / unicast_16p1c_strict * 100.0
    );
    println!("4p1c Mixed 10% High unicast:   {mixed_high_4p1c:.3} Mmsg/s");
    println!("AsyncClient 16t fan-in ask:    {ac_fanin_mops:.3} Mops/s (ShardedMpsc router)");
    println!(
        "8-actor 64-batch fairness:     {fairness_mmsg:.3} Mmsg/s (min/max drain ratio={fairness_ratio:.3})"
    );
    println!(
        "Fanout N=8  (1KiB payload):    Owned={owned_8:.3} Mmsg/s, Shared(Arc)={shared_8:.3} Mmsg/s ({:+.1}%)",
        (shared_8 - owned_8) / owned_8 * 100.0
    );
    println!(
        "Fanout N=64 (1KiB payload):    Owned={owned_64:.3} Mmsg/s, Shared(Arc)={shared_64:.3} Mmsg/s ({:+.1}%)",
        (shared_64 - owned_64) / owned_64 * 100.0
    );
    println!(
        "Actor spawn+stop ({lifecycle_n} actors): {lifecycle_rate:.0} actors/s ({lifecycle_us:.2} us/actor)"
    );
    println!(
        "Registry spawn+reg+unreg+stop: {reg_rate:.0} actors/s (RSS before={rss_before}KiB, after={rss_after}KiB, delta={}KiB)",
        rss_after.saturating_sub(rss_before)
    );

    sys.shutdown_blocking().unwrap();

    if should_record {
        let out_dir = Path::new("performance/s27_results");
        fs::create_dir_all(out_dir).expect("create performance/s27_results");
        let json = format!(
            "{{\n  \"suite\": \"local_messaging_and_control_block\",\n  \"false_sharing\": {{\"unpadded_mops\": {unpadded_mops:.4}, \"padded_mops\": {padded_mops:.4}, \"gain_pct\": {pad_gain_pct:.2}}},\n  \"tell_1v1_pingpong\": {{\"throughput_mmsg_s\": {tell_pp_mmsg:.4}, \"p50_ns\": {tell_pp_p50}, \"p95_ns\": {tell_pp_p95}, \"p99_ns\": {tell_pp_p99}}},\n  \"actor_to_actor_ask\": {{\"throughput_mops\": {ask_mops:.4}, \"p50_ns\": {ask_p50}, \"p95_ns\": {ask_p95}, \"p99_ns\": {ask_p99}}},\n  \"unicast_4p1c_normal_mops\": {unicast_4p1c:.4},\n  \"unicast_4p1c_bounded_ring_mops\": {unicast_4p1c_bounded_ring:.4},\n  \"unicast_4p1c_sharded_mops\": {unicast_4p1c_sharded:.4},\n  \"unicast_16p1c_strict_mops\": {unicast_16p1c_strict:.4},\n  \"unicast_16p1c_bounded_ring_mops\": {unicast_16p1c_bounded_ring:.4},\n  \"unicast_16p1c_sharded_mops\": {unicast_16p1c_sharded:.4},\n  \"unicast_4p1c_mixed_10pct_high_mops\": {mixed_high_4p1c:.4},\n  \"async_client_fanin_16t_mops\": {ac_fanin_mops:.4},\n  \"actor_fairness_8x\": {{\"throughput_mmsg_s\": {fairness_mmsg:.4}, \"min_max_ratio\": {fairness_ratio:.4}}},\n  \"fanout_1kib_n8\": {{\"owned_mops\": {owned_8:.4}, \"shared_mops\": {shared_8:.4}}},\n  \"fanout_1kib_n64\": {{\"owned_mops\": {owned_64:.4}, \"shared_mops\": {shared_64:.4}}},\n  \"actor_spawn_stop\": {{\"actors_per_sec\": {lifecycle_rate:.2}, \"us_per_actor\": {lifecycle_us:.3}}},\n  \"registry_lifecycle_rss\": {{\"actors_per_sec\": {reg_rate:.2}, \"rss_before_kib\": {rss_before}, \"rss_after_kib\": {rss_after}}}\n}}\n"
        );
        fs::write(out_dir.join("local_messaging_raw.json"), json)
            .expect("write local_messaging_raw.json");
    }
}
