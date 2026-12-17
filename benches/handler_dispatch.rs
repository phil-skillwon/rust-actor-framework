//! S27 Static Protocol Enum vs Multi-Handler (`ActorRef<A> + Handler<M1> + Handler<M2>`)
//! 10% Architecture Validation Benchmark (SPEC §3.1).
//!
//! Compares BOTH models apples-to-apples over the **exact same** 64-batch Tokio
//! actor runtime & `concurrent-queue` mailbox (isolating pure dispatch + message
//! representation overhead), AND additionally reports full RAF production
//! `ActorSystem` (`#[derive(Protocol)]`) throughput on the same workload:
//!
//! 1. **Inline Static Protocol Enum (`enum_isolated`)**: inline enum stored
//!    directly in mailbox, zero per-message `Box` allocation, static `match`.
//! 2. **Multi-Handler Alternative (`multi_handler`)**: `ActorRef<A> + Handler<M>`
//!    storing `Box<dyn DynEnvelope<A>>` per message + indirect vtable dispatch.
//! 3. **RAF Production `ActorSystem` (`raf_production`)**: full 4-channel
//!    priority mailbox + `ControlBlock` + zero-`oneshot` `SlotGen64` ask!
//!
//! Decision rule (SPEC §3.1):
//! - Keep RAF's static protocol enum unless `MultiHandler` is stably > 10%
//!   faster end-to-end.
//!
//! Run full comparison & archive raw JSON:
//!   cargo bench --bench handler_dispatch -- --record
//!
//! Fast smoke / CI verification:
//!   cargo bench --bench handler_dispatch -- --test

use std::env;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use concurrent_queue::ConcurrentQueue;
use raf::{Actor, ActorSystem, ActorSystemConfig, Context, Protocol};
use tokio::sync::{Notify, oneshot};

// ── Shared 4-Variant Calculator Messages ─────────────────────────────────────

#[derive(Clone, Debug)]
pub struct AddMsg {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug)]
pub struct SubMsg {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug)]
pub struct MulMsg {
    pub a: i64,
    pub b: i64,
}

#[derive(Clone, Debug)]
pub struct GetAcc;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.bench.s27.calc")]
pub enum CalcProto {
    Add(AddMsg),
    Sub(SubMsg),
    Mul(MulMsg),
    Reset,
    #[request(reply = i64)]
    Get(GetAcc),
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.bench.s37.mixed_calc")]
pub enum MixedCalcProto {
    Add(AddMsg),
    Sub(SubMsg),
    Mul(MulMsg),
    Reset,
    #[request(reply = i64)]
    Get(GetAcc),
    #[variant(async)]
    ColdAsync,
}

struct RafMixedCalcActor {
    acc: i64,
}

impl Actor for RafMixedCalcActor {
    type Protocol = MixedCalcProto;
}

impl MixedCalcProtoHandler for RafMixedCalcActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddMsg) {
        self.acc = self.acc.wrapping_add(msg.a + msg.b);
    }

    fn handle_sub(&mut self, _ctx: &mut Context<Self>, msg: SubMsg) {
        self.acc = self.acc.wrapping_sub(msg.a - msg.b);
    }

    fn handle_mul(&mut self, _ctx: &mut Context<Self>, msg: MulMsg) {
        self.acc = self.acc.wrapping_add(msg.a.wrapping_mul(msg.b));
    }

    fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
        self.acc = 0;
    }

    fn handle_get(&mut self, _ctx: &mut Context<Self>, _req: GetAcc) -> i64 {
        self.acc
    }

    async fn handle_cold_async(&mut self, _ctx: &mut Context<Self>) {
        tokio::task::yield_now().await;
    }
}

// ── RAF Production Actor ─────────────────────────────────────────────────────

struct RafCalcActor {
    acc: i64,
}

impl Actor for RafCalcActor {
    type Protocol = CalcProto;
}

impl CalcProtoHandler for RafCalcActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddMsg) {
        self.acc = self.acc.wrapping_add(msg.a + msg.b);
    }

    fn handle_sub(&mut self, _ctx: &mut Context<Self>, msg: SubMsg) {
        self.acc = self.acc.wrapping_sub(msg.a - msg.b);
    }

    fn handle_mul(&mut self, _ctx: &mut Context<Self>, msg: MulMsg) {
        self.acc = self.acc.wrapping_add(msg.a.wrapping_mul(msg.b));
    }

    fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
        self.acc = 0;
    }

    fn handle_get(&mut self, _ctx: &mut Context<Self>, _req: GetAcc) -> i64 {
        self.acc
    }
}

// ── Apples-to-Apples Harness A: Static Protocol Enum ─────────────────────────

enum IsolatedEnumMsg {
    Add(AddMsg),
    Sub(SubMsg),
    Mul(MulMsg),
    Reset,
    Get(oneshot::Sender<i64>),
}

struct IsolatedEnumActorRef {
    queue: Arc<ConcurrentQueue<IsolatedEnumMsg>>,
    notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
}

impl Clone for IsolatedEnumActorRef {
    fn clone(&self) -> Self {
        Self {
            queue: Arc::clone(&self.queue),
            notify: Arc::clone(&self.notify),
            closed: Arc::clone(&self.closed),
        }
    }
}

impl IsolatedEnumActorRef {
    fn spawn(rt: &tokio::runtime::Handle) -> Self {
        let queue = Arc::new(ConcurrentQueue::<IsolatedEnumMsg>::unbounded());
        let notify = Arc::new(Notify::new());
        let closed = Arc::new(AtomicBool::new(false));
        let q = Arc::clone(&queue);
        let n = Arc::clone(&notify);
        let c = Arc::clone(&closed);

        rt.spawn(async move {
            let mut acc = 0i64;
            loop {
                let mut processed = 0usize;
                while processed < 64 {
                    match q.pop() {
                        Ok(msg) => {
                            match msg {
                                IsolatedEnumMsg::Add(m) => acc = acc.wrapping_add(m.a + m.b),
                                IsolatedEnumMsg::Sub(m) => acc = acc.wrapping_sub(m.a - m.b),
                                IsolatedEnumMsg::Mul(m) => {
                                    acc = acc.wrapping_add(m.a.wrapping_mul(m.b));
                                }
                                IsolatedEnumMsg::Reset => acc = 0,
                                IsolatedEnumMsg::Get(tx) => {
                                    let _ = tx.send(acc);
                                }
                            }
                            processed += 1;
                        }
                        Err(_) => break,
                    }
                }
                if processed == 64 {
                    tokio::task::yield_now().await;
                    continue;
                }
                if c.load(Ordering::Acquire) && q.is_empty() {
                    break;
                }
                let notified = n.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !q.is_empty() || c.load(Ordering::Acquire) {
                    continue;
                }
                notified.await;
            }
        });

        Self {
            queue,
            notify,
            closed,
        }
    }

    #[inline]
    fn send(&self, msg: IsolatedEnumMsg) {
        let _ = self.queue.push(msg);
        self.notify.notify_one();
    }

    #[inline]
    async fn ask_get(&self) -> i64 {
        let (tx, rx) = oneshot::channel();
        let _ = self.queue.push(IsolatedEnumMsg::Get(tx));
        self.notify.notify_one();
        rx.await.expect("enum reply")
    }

    fn stop(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}

// ── Apples-to-Apples Harness B: Multi-Handler (`ActorRef<A> + Handler<M>`) ───

trait MultiHandler<M>: Send + 'static {
    type Reply: Send + 'static;
    fn handle(&mut self, msg: M) -> Self::Reply;
}

trait DynEnvelope<A>: Send + 'static {
    fn dispatch(self: Box<Self>, actor: &mut A);
}

struct TellEnvelope<M>(M);

impl<A, M> DynEnvelope<A> for TellEnvelope<M>
where
    A: MultiHandler<M, Reply = ()>,
    M: Send + 'static,
{
    fn dispatch(self: Box<Self>, actor: &mut A) {
        actor.handle(self.0);
    }
}

struct AskEnvelope<M, R> {
    msg: M,
    tx: oneshot::Sender<R>,
}

impl<A, M, R> DynEnvelope<A> for AskEnvelope<M, R>
where
    A: MultiHandler<M, Reply = R>,
    M: Send + 'static,
    R: Send + 'static,
{
    fn dispatch(self: Box<Self>, actor: &mut A) {
        let r = actor.handle(self.msg);
        let _ = self.tx.send(r);
    }
}

struct MultiActorRef<A> {
    queue: Arc<ConcurrentQueue<Box<dyn DynEnvelope<A>>>>,
    notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
}

impl<A> Clone for MultiActorRef<A> {
    fn clone(&self) -> Self {
        Self {
            queue: Arc::clone(&self.queue),
            notify: Arc::clone(&self.notify),
            closed: Arc::clone(&self.closed),
        }
    }
}

impl<A: Send + 'static> MultiActorRef<A> {
    fn spawn(rt: &tokio::runtime::Handle, mut actor: A) -> Self {
        let queue = Arc::new(ConcurrentQueue::<Box<dyn DynEnvelope<A>>>::unbounded());
        let notify = Arc::new(Notify::new());
        let closed = Arc::new(AtomicBool::new(false));
        let q = Arc::clone(&queue);
        let n = Arc::clone(&notify);
        let c = Arc::clone(&closed);

        rt.spawn(async move {
            loop {
                let mut processed = 0usize;
                while processed < 64 {
                    match q.pop() {
                        Ok(env) => {
                            env.dispatch(&mut actor);
                            processed += 1;
                        }
                        Err(_) => break,
                    }
                }
                if processed == 64 {
                    tokio::task::yield_now().await;
                    continue;
                }
                if c.load(Ordering::Acquire) && q.is_empty() {
                    break;
                }
                let notified = n.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !q.is_empty() || c.load(Ordering::Acquire) {
                    continue;
                }
                notified.await;
            }
        });

        Self {
            queue,
            notify,
            closed,
        }
    }

    #[inline]
    fn send<M>(&self, msg: M)
    where
        A: MultiHandler<M, Reply = ()>,
        M: Send + 'static,
    {
        let _ = self.queue.push(Box::new(TellEnvelope(msg)));
        self.notify.notify_one();
    }

    #[inline]
    async fn ask<M, R>(&self, msg: M) -> R
    where
        A: MultiHandler<M, Reply = R>,
        M: Send + 'static,
        R: Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let _ = self.queue.push(Box::new(AskEnvelope { msg, tx }));
        self.notify.notify_one();
        rx.await.expect("multi-handler reply")
    }

    fn stop(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}

struct MultiCalcActor {
    acc: i64,
}

struct ResetMsg;

impl MultiHandler<AddMsg> for MultiCalcActor {
    type Reply = ();
    fn handle(&mut self, msg: AddMsg) {
        self.acc = self.acc.wrapping_add(msg.a + msg.b);
    }
}

impl MultiHandler<SubMsg> for MultiCalcActor {
    type Reply = ();
    fn handle(&mut self, msg: SubMsg) {
        self.acc = self.acc.wrapping_sub(msg.a - msg.b);
    }
}

impl MultiHandler<MulMsg> for MultiCalcActor {
    type Reply = ();
    fn handle(&mut self, msg: MulMsg) {
        self.acc = self.acc.wrapping_add(msg.a.wrapping_mul(msg.b));
    }
}

impl MultiHandler<ResetMsg> for MultiCalcActor {
    type Reply = ();
    fn handle(&mut self, _msg: ResetMsg) {
        self.acc = 0;
    }
}

impl MultiHandler<GetAcc> for MultiCalcActor {
    type Reply = i64;
    fn handle(&mut self, _msg: GetAcc) -> i64 {
        self.acc
    }
}

// ── Benchmark Runners ────────────────────────────────────────────────────────

fn median(mut vals: Vec<f64>) -> f64 {
    vals.sort_by(|a, b| a.total_cmp(b));
    vals[vals.len() / 2]
}

fn run_trials<F: Fn() -> f64>(trials: usize, f: F) -> f64 {
    let _ = f();
    let mut v = Vec::with_capacity(trials);
    for _ in 0..trials {
        v.push(f());
    }
    median(v)
}

fn bench_isolated_enum_tell(
    rt: &tokio::runtime::Runtime,
    producers: usize,
    msgs_per_prod: usize,
) -> f64 {
    let total = producers * msgs_per_prod;
    rt.block_on(async {
        let actor = IsolatedEnumActorRef::spawn(rt.handle());
        let start = Instant::now();
        if producers == 1 {
            for i in 0..msgs_per_prod {
                match i & 3 {
                    0 => actor.send(IsolatedEnumMsg::Add(AddMsg { a: i as i64, b: 1 })),
                    1 => actor.send(IsolatedEnumMsg::Sub(SubMsg { a: i as i64, b: 1 })),
                    2 => actor.send(IsolatedEnumMsg::Mul(MulMsg { a: 3, b: 7 })),
                    _ => actor.send(IsolatedEnumMsg::Reset),
                }
            }
        } else {
            let mut handles = Vec::with_capacity(producers);
            for _ in 0..producers {
                let target = actor.clone();
                handles.push(tokio::spawn(async move {
                    for i in 0..msgs_per_prod {
                        match i & 3 {
                            0 => target.send(IsolatedEnumMsg::Add(AddMsg { a: i as i64, b: 1 })),
                            1 => target.send(IsolatedEnumMsg::Sub(SubMsg { a: i as i64, b: 1 })),
                            2 => target.send(IsolatedEnumMsg::Mul(MulMsg { a: 3, b: 7 })),
                            _ => target.send(IsolatedEnumMsg::Reset),
                        }
                    }
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
        }
        black_box(actor.ask_get().await);
        let elapsed = start.elapsed();
        actor.stop();
        total as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_multi_tell(rt: &tokio::runtime::Runtime, producers: usize, msgs_per_prod: usize) -> f64 {
    let total = producers * msgs_per_prod;
    rt.block_on(async {
        let actor = MultiActorRef::spawn(rt.handle(), MultiCalcActor { acc: 0 });
        let start = Instant::now();
        if producers == 1 {
            for i in 0..msgs_per_prod {
                match i & 3 {
                    0 => actor.send(AddMsg { a: i as i64, b: 1 }),
                    1 => actor.send(SubMsg { a: i as i64, b: 1 }),
                    2 => actor.send(MulMsg { a: 3, b: 7 }),
                    _ => actor.send(ResetMsg),
                }
            }
        } else {
            let mut handles = Vec::with_capacity(producers);
            for _ in 0..producers {
                let target = actor.clone();
                handles.push(tokio::spawn(async move {
                    for i in 0..msgs_per_prod {
                        match i & 3 {
                            0 => target.send(AddMsg { a: i as i64, b: 1 }),
                            1 => target.send(SubMsg { a: i as i64, b: 1 }),
                            2 => target.send(MulMsg { a: 3, b: 7 }),
                            _ => target.send(ResetMsg),
                        }
                    }
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
        }
        black_box(actor.ask(GetAcc).await);
        let elapsed = start.elapsed();
        actor.stop();
        total as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_raf_prod_tell(sys: &ActorSystem, producers: usize, msgs_per_prod: usize) -> f64 {
    let total = producers * msgs_per_prod;
    sys.block_on(async {
        let actor = sys.spawn_ready(RafCalcActor { acc: 0 }).await.unwrap();
        let ac = sys.async_client();

        let start = Instant::now();
        if producers == 1 {
            for i in 0..msgs_per_prod {
                match i & 3 {
                    0 => raf::anon_mail(AddMsg { a: i as i64, b: 1 })
                        .send(&actor)
                        .unwrap(),
                    1 => raf::anon_mail(SubMsg { a: i as i64, b: 1 })
                        .send(&actor)
                        .unwrap(),
                    2 => raf::anon_mail(MulMsg { a: 3, b: 7 }).send(&actor).unwrap(),
                    _ => raf::anon_mail(CalcProto::Reset).send(&actor).unwrap(),
                }
            }
        } else {
            let mut handles = Vec::with_capacity(producers);
            for _ in 0..producers {
                let target = actor.clone();
                handles.push(tokio::spawn(async move {
                    for i in 0..msgs_per_prod {
                        match i & 3 {
                            0 => raf::anon_mail(AddMsg { a: i as i64, b: 1 })
                                .send(&target)
                                .unwrap(),
                            1 => raf::anon_mail(SubMsg { a: i as i64, b: 1 })
                                .send(&target)
                                .unwrap(),
                            2 => raf::anon_mail(MulMsg { a: 3, b: 7 }).send(&target).unwrap(),
                            _ => raf::anon_mail(CalcProto::Reset).send(&target).unwrap(),
                        }
                    }
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
        }
        let acc = ac
            .mail(GetAcc)
            .request(&actor, Duration::from_secs(10))
            .await
            .unwrap();
        black_box(acc);
        let elapsed = start.elapsed();
        actor.kill();
        total as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_isolated_enum_ask(rt: &tokio::runtime::Runtime, count: usize) -> f64 {
    rt.block_on(async {
        let actor = IsolatedEnumActorRef::spawn(rt.handle());
        let start = Instant::now();
        let mut sum = 0i64;
        for _ in 0..count {
            sum = sum.wrapping_add(actor.ask_get().await);
        }
        black_box(sum);
        let elapsed = start.elapsed();
        actor.stop();
        count as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_multi_ask(rt: &tokio::runtime::Runtime, count: usize) -> f64 {
    rt.block_on(async {
        let actor = MultiActorRef::spawn(rt.handle(), MultiCalcActor { acc: 42 });
        let start = Instant::now();
        let mut sum = 0i64;
        for _ in 0..count {
            sum = sum.wrapping_add(actor.ask(GetAcc).await);
        }
        black_box(sum);
        let elapsed = start.elapsed();
        actor.stop();
        count as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_raf_prod_ask(sys: &ActorSystem, count: usize) -> f64 {
    sys.block_on(async {
        let actor = sys.spawn_ready(RafCalcActor { acc: 42 }).await.unwrap();
        let ac = sys.async_client();
        let start = Instant::now();
        let mut sum = 0i64;
        for _ in 0..count {
            let v = ac
                .mail(GetAcc)
                .request(&actor, Duration::from_secs(5))
                .await
                .unwrap();
            sum = sum.wrapping_add(v);
        }
        black_box(sum);
        let elapsed = start.elapsed();
        actor.kill();
        count as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_raf_mixed_tell(sys: &ActorSystem, producers: usize, msgs_per_prod: usize) -> f64 {
    let total = producers * msgs_per_prod;
    sys.block_on(async {
        let actor = sys.spawn_ready(RafMixedCalcActor { acc: 0 }).await.unwrap();
        let ac = sys.async_client();
        let start = Instant::now();
        if producers == 1 {
            for i in 0..msgs_per_prod {
                match i & 3 {
                    0 => raf::anon_mail(AddMsg { a: i as i64, b: 1 })
                        .send(&actor)
                        .unwrap(),
                    1 => raf::anon_mail(SubMsg { a: i as i64, b: 1 })
                        .send(&actor)
                        .unwrap(),
                    2 => raf::anon_mail(MulMsg { a: 3, b: 7 }).send(&actor).unwrap(),
                    _ => raf::anon_mail(MixedCalcProto::Reset).send(&actor).unwrap(),
                }
            }
        } else {
            let mut handles = Vec::with_capacity(producers);
            for _ in 0..producers {
                let target = actor.clone();
                handles.push(tokio::spawn(async move {
                    for i in 0..msgs_per_prod {
                        match i & 3 {
                            0 => raf::anon_mail(AddMsg { a: i as i64, b: 1 })
                                .send(&target)
                                .unwrap(),
                            1 => raf::anon_mail(SubMsg { a: i as i64, b: 1 })
                                .send(&target)
                                .unwrap(),
                            2 => raf::anon_mail(MulMsg { a: 3, b: 7 }).send(&target).unwrap(),
                            _ => raf::anon_mail(MixedCalcProto::Reset).send(&target).unwrap(),
                        }
                    }
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
        }
        let acc = ac
            .mail(GetAcc)
            .request(&actor, Duration::from_secs(10))
            .await
            .unwrap();
        black_box(acc);
        let elapsed = start.elapsed();
        actor.kill();
        total as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn bench_raf_mixed_ask(sys: &ActorSystem, count: usize) -> f64 {
    sys.block_on(async {
        let actor = sys
            .spawn_ready(RafMixedCalcActor { acc: 42 })
            .await
            .unwrap();
        let ac = sys.async_client();
        let start = Instant::now();
        let mut sum = 0i64;
        for _ in 0..count {
            let v = ac
                .mail(GetAcc)
                .request(&actor, Duration::from_secs(5))
                .await
                .unwrap();
            sum = sum.wrapping_add(v);
        }
        black_box(sum);
        let elapsed = start.elapsed();
        actor.kill();
        count as f64 / elapsed.as_secs_f64() / 1_000_000.0
    })
}

fn geomean(vals: &[f64]) -> f64 {
    let s: f64 = vals.iter().map(|v| v.ln()).sum();
    (s / vals.len() as f64).exp()
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let is_test = args.iter().any(|a| a == "--test");
    let should_record = args.iter().any(|a| a == "--record");

    let trials = if is_test { 1 } else { 5 };
    let tell_1p = if is_test { 4_000 } else { 200_000 };
    let tell_4p = if is_test { 1_000 } else { 50_000 };
    let asks = if is_test { 500 } else { 20_000 };

    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(4),
        ..Default::default()
    })
    .expect("ActorSystem");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("Tokio runtime");

    let scenarios: Vec<(&'static str, f64, f64, f64, f64)> = vec![
        (
            "tell_1p1c_4variants",
            run_trials(trials, || bench_isolated_enum_tell(&rt, 1, tell_1p)),
            run_trials(trials, || bench_multi_tell(&rt, 1, tell_1p)),
            run_trials(trials, || bench_raf_prod_tell(&sys, 1, tell_1p)),
            run_trials(trials, || bench_raf_mixed_tell(&sys, 1, tell_1p)),
        ),
        (
            "tell_4p1c_4variants",
            run_trials(trials, || bench_isolated_enum_tell(&rt, 4, tell_4p)),
            run_trials(trials, || bench_multi_tell(&rt, 4, tell_4p)),
            run_trials(trials, || bench_raf_prod_tell(&sys, 4, tell_4p)),
            run_trials(trials, || bench_raf_mixed_tell(&sys, 4, tell_4p)),
        ),
        (
            "ask_1p1c_roundtrip",
            run_trials(trials, || bench_isolated_enum_ask(&rt, asks)),
            run_trials(trials, || bench_multi_ask(&rt, asks)),
            run_trials(trials, || bench_raf_prod_ask(&sys, asks)),
            run_trials(trials, || bench_raf_mixed_ask(&sys, asks)),
        ),
    ];

    println!("=== S27/S37 Protocol Enum vs Multi-Handler & Mixed Sync Path (trials={trials}) ===");
    println!(
        "{:<22} | {:>14} | {:>14} | {:>14} | {:>14} | {:>14}",
        "Scenario", "Enum (iso)", "MultiHandler", "Multi vs Enum", "RAF AllSync", "RAF Mixed(Sync)"
    );
    println!("{:-<108}", "");

    let mut enum_vals = Vec::new();
    let mut multi_vals = Vec::new();
    let mut raf_vals = Vec::new();
    let mut mixed_vals = Vec::new();
    for &(name, e_mops, m_mops, r_mops, x_mops) in &scenarios {
        let delta = (m_mops - e_mops) / e_mops * 100.0;
        println!(
            "{:<22} | {:>10.3} M/s | {:>10.3} M/s | {:>+12.1}% | {:>10.3} M/s | {:>10.3} M/s",
            name, e_mops, m_mops, delta, r_mops, x_mops
        );
        enum_vals.push(e_mops);
        multi_vals.push(m_mops);
        raf_vals.push(r_mops);
        mixed_vals.push(x_mops);
    }

    let gm_enum = geomean(&enum_vals);
    let gm_multi = geomean(&multi_vals);
    let gm_raf = geomean(&raf_vals);
    let gm_mixed = geomean(&mixed_vals);
    let delta_gm = (gm_multi - gm_enum) / gm_enum * 100.0;
    let mixed_vs_sync = (gm_mixed - gm_raf) / gm_raf * 100.0;
    println!("{:-<108}", "");
    println!(
        "Geomean: Enum(iso)={gm_enum:.3} M/s, Multi={gm_multi:.3} M/s ({delta_gm:+.1}%), RAF AllSync={gm_raf:.3} M/s, RAF Mixed(Sync)={gm_mixed:.3} M/s ({mixed_vs_sync:+.1}%)"
    );

    sys.shutdown_blocking().unwrap();

    if should_record {
        let out_dir = Path::new("performance/s27_results");
        fs::create_dir_all(out_dir).expect("create performance/s27_results");
        let mut json = format!(
            "{{\n  \"tournament\": \"protocol_enum_vs_multi_handler\",\n  \"trials\": {trials},\n  \"geomean_mops\": {{\"protocol_enum_isolated\": {gm_enum:.4}, \"multi_handler\": {gm_multi:.4}, \"raf_production\": {gm_raf:.4}, \"raf_mixed_sync\": {gm_mixed:.4}}},\n  \"multi_vs_enum_pct\": {delta_gm:.2},\n  \"mixed_vs_allsync_pct\": {mixed_vs_sync:.2},\n  \"results\": [\n"
        );
        for (idx, &(name, e_mops, m_mops, r_mops, x_mops)) in scenarios.iter().enumerate() {
            let comma = if idx + 1 < scenarios.len() { "," } else { "" };
            json.push_str(&format!(
                "    {{\"scenario\": \"{name}\", \"protocol_enum_isolated_mops\": {e_mops:.4}, \"multi_handler_mops\": {m_mops:.4}, \"raf_production_mops\": {r_mops:.4}, \"raf_mixed_sync_mops\": {x_mops:.4}}}{comma}\n"
            ));
        }
        json.push_str("  ]\n}\n");
        fs::write(out_dir.join("handler_dispatch_raw.json"), json)
            .expect("write handler_dispatch_raw.json");
    }
}
