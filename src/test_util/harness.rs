//! Zero-hot-path-intrusion deterministic single-actor step harness
//! ([`TestActorHarness<A>`], Stage 3 `S57`).
//!
//! Drives an event-based [`Actor`] directly on the calling test thread via a
//! [`TestSystem`] without spawning a background `tokio::spawn` task, allowing
//! deterministic single-message stepping ([`TestActorHarness::step_one`]),
//! direct state inspection between messages ([`TestActorHarness::actor`]),
//! and virtual-time timer advancement ([`TestActorHarness::advance_and_drain`]).

use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

use tokio::runtime::Handle;

use crate::actor::cell::{
    HarnessInitOutcome, harness_prepare_and_start, harness_run_exit, harness_step_one,
};
use crate::actor::{Actor, ActorRef, Context, HandlerDispatch};
use crate::config::SpawnOptions;
use crate::error::{ActorError, ErrorCode, ExitReason, SendError};
use crate::id::ActorAddr;
use crate::mailbox::ControlSignal;
use crate::protocol::OneWayMessage;
use crate::request::anon_mail;
use crate::runtime::ActorSystem;
use crate::runtime::control_block::HostAnchor;
use crate::test_util::{MockClock, TestSystem};

/// Single-actor deterministic stepping test harness (`feature = "test-util"`).
///
/// # Overview
///
/// While [`TestSystem`] + [`MockClock`] + [`crate::test_util::Probe`] test
/// multi-actor interactions asynchronously, `TestActorHarness<A>` owns `A`
/// directly on the test stack without spawning a background task:
/// - `on_start` executes synchronously during [`Self::start`];
/// - No message or timer callback ever mutates `A` until you explicitly call
///   [`Self::step_one`], [`Self::drain_idle`], or [`Self::advance_and_drain`];
/// - Between steps, [`Self::actor`] and [`Self::actor_mut`] give direct `&A` /
///   `&mut A` access to private state fields and [`crate::Stash`] contents.
///
/// # Example
///
/// ```rust
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use raf::prelude::*;
/// use raf::test_util::{TestActorHarness, TestSystem};
///
/// #[derive(Protocol, Clone, Debug)]
/// #[protocol(name = "doc.test_util.harness")]
/// enum CounterProto {
///     Add(i64),
/// }
///
/// struct Counter(i64);
/// impl Actor for Counter {
///     type Protocol = CounterProto;
/// }
/// impl CounterProtoHandler for Counter {
///     fn handle_add(&mut self, _ctx: &mut Context<Self>, v: i64) {
///         self.0 += v;
///     }
/// }
///
/// let ts = TestSystem::new();
/// let mut harness = TestActorHarness::start(&ts, Counter(0)).unwrap();
/// harness.push(CounterProto::Add(10)).unwrap();
/// harness.push(CounterProto::Add(32)).unwrap();
/// assert!(harness.step_one());
/// assert_eq!(harness.actor().0, 10);
/// assert!(harness.step_one());
/// assert_eq!(harness.actor().0, 42);
/// harness.stop(ExitReason::Normal);
/// ts.shutdown().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct TestActorHarness<A: Actor + HandlerDispatch> {
    rt_handle: Handle,
    clock: std::sync::Arc<MockClock>,
    system: ActorSystem,
    addr: ActorAddr,
    actor_ref: ActorRef<A::Protocol>,
    anchor: Option<HostAnchor<A::Protocol, A>>,
    ctx: Option<Context<A>>,
    deferred_controls: VecDeque<ControlSignal>,
    draining_shutdown: bool,
    unreachable_shutdown: bool,
    exit_reason: Option<ExitReason>,
}

impl<A: Actor + HandlerDispatch> TestActorHarness<A> {
    /// Initializes `actor` synchronously via [`Actor::on_start`] on `test_sys`
    /// with default [`SpawnOptions`], without spawning a background task.
    pub fn start(test_sys: &TestSystem, actor: A) -> Result<Self, ActorError> {
        Self::start_with_options(test_sys, actor, SpawnOptions::default())
    }

    /// Initializes `actor` synchronously via [`Actor::on_start`] on `test_sys`
    /// with explicit [`SpawnOptions`].
    pub fn start_with_options(
        test_sys: &TestSystem,
        actor: A,
        opts: SpawnOptions,
    ) -> Result<Self, ActorError> {
        let rt_handle = test_sys.runtime.handle().clone();
        let clock = std::sync::Arc::clone(test_sys.clock());
        let system = test_sys.system().internal_view();
        match test_sys.block_on(harness_prepare_and_start(test_sys.system(), actor, opts))? {
            HarnessInitOutcome::Started {
                addr,
                actor_ref,
                anchor,
                ctx,
                deferred_controls,
            } => Ok(Self {
                rt_handle,
                clock,
                system,
                addr,
                actor_ref,
                anchor: Some(anchor),
                ctx: Some(ctx),
                deferred_controls,
                draining_shutdown: false,
                unreachable_shutdown: false,
                exit_reason: None,
            }),
            HarnessInitOutcome::Failed(reason) => Err(match reason {
                ExitReason::Failed(err) => err,
                other => ActorError::with_message(
                    ErrorCode::InvalidArgument,
                    format!("actor exited during TestActorHarness::start: {other}"),
                ),
            }),
        }
    }

    /// Returns this harnessed actor's [`ActorAddr`].
    #[inline]
    pub fn addr(&self) -> ActorAddr {
        self.addr
    }

    /// Returns a live [`ActorRef<A::Protocol>`] so external code, other actors,
    /// or [`crate::test_util::Probe`]s can send messages or requests to it.
    #[inline]
    pub fn actor_ref(&self) -> &ActorRef<A::Protocol> {
        &self.actor_ref
    }

    /// Returns `true` if the actor has already terminated during stepping.
    #[inline]
    pub fn is_terminated(&self) -> bool {
        self.exit_reason.is_some()
    }

    /// Returns the terminal [`ExitReason`] if the actor has already exited.
    #[inline]
    pub fn exit_reason(&self) -> Option<&ExitReason> {
        self.exit_reason.as_ref()
    }

    /// Immutable inspection of actor state strictly between stepped messages.
    ///
    /// # Panics
    /// Panics if the actor has already terminated (check [`Self::is_terminated`]).
    #[inline]
    pub fn actor(&self) -> &A {
        self.anchor
            .as_ref()
            .expect("TestActorHarness::actor called after actor terminated")
            .actor()
    }

    /// Mutable inspection of actor state strictly between stepped messages.
    ///
    /// # Panics
    /// Panics if the actor has already terminated (check [`Self::is_terminated`]).
    #[inline]
    pub fn actor_mut(&mut self) -> &mut A {
        self.anchor
            .as_mut()
            .expect("TestActorHarness::actor_mut called after actor terminated")
            .actor_mut()
    }

    /// Injects a `Priority::Normal` one-way message directly into the actor's mailbox.
    #[inline]
    pub fn push<M: OneWayMessage<A::Protocol>>(&self, msg: M) -> Result<(), SendError> {
        anon_mail(msg).send(&self.actor_ref)
    }

    /// Injects a `Priority::High` urgent one-way message directly into the actor's mailbox.
    #[inline]
    pub fn push_urgent<M: OneWayMessage<A::Protocol>>(&self, msg: M) -> Result<(), SendError> {
        anon_mail(msg).urgent().send(&self.actor_ref)
    }

    /// Processes **at most one** pending Control, Response, or Business envelope
    /// deterministically on the test runtime.
    ///
    /// Returns `true` if an item was processed (including a control signal that
    /// triggered termination), or `false` if the mailbox is currently idle or
    /// the actor has already terminated.
    pub fn step_one(&mut self) -> bool {
        if self.exit_reason.is_some() {
            return false;
        }
        let Some(anchor) = self.anchor.as_mut() else {
            return false;
        };
        let Some(ctx) = self.ctx.as_mut() else {
            return false;
        };
        let (did_work, maybe_exit) = self.rt_handle.block_on(harness_step_one(
            anchor,
            ctx,
            &mut self.deferred_controls,
            self.addr,
            &mut self.draining_shutdown,
            &mut self.unreachable_shutdown,
        ));
        if let Some(reason) = maybe_exit {
            self.finalize_exit(reason);
        }
        did_work
    }

    /// Processes pending items until the mailbox is idle, the actor terminates,
    /// or `max_steps` items have been processed.
    ///
    /// Returns the number of steps executed.
    pub fn drain_idle(&mut self, max_steps: usize) -> usize {
        let mut steps = 0usize;
        while steps < max_steps && self.step_one() {
            steps += 1;
        }
        steps
    }

    /// Advances [`TestSystem::clock`] (and paused Tokio time) by `dur`, pumps
    /// cooperative tasks so due timers enqueue into this actor's mailbox, and
    /// drains up to `max_steps` resulting items.
    ///
    /// Runs `MockClock` advancement inside the test Tokio runtime so timer
    /// callbacks always observe an active Tokio context and large durations
    /// (such as `Duration::MAX`) cannot overflow Tokio's virtual clock.
    ///
    /// Returns the number of actor steps executed.
    pub fn advance_and_drain(&mut self, dur: Duration, max_steps: usize) -> usize {
        self.rt_handle
            .block_on(crate::test_util::advance_clocks_async(&self.clock, dur, 4));
        self.drain_idle(max_steps)
    }

    /// Triggers graceful exit (`on_exit`) with `reason` (unless the actor had
    /// already exited during an earlier step) and returns the final [`ExitReason`].
    ///
    /// Note: drop or call [`Self::stop`] before shutting down the owning
    /// [`TestSystem`] so the harnessed actor is unregistered cleanly before
    /// shutdown drains active user actors.
    pub fn stop(mut self, reason: ExitReason) -> ExitReason {
        if self.exit_reason.is_none() {
            self.finalize_exit(reason);
        }
        self.exit_reason.clone().unwrap_or(ExitReason::Normal)
    }

    fn finalize_exit(&mut self, reason: ExitReason) {
        if self.exit_reason.is_some() {
            return;
        }
        if let (Some(mut anchor), Some(mut ctx)) = (self.anchor.take(), self.ctx.take()) {
            let _rt_guard = self.rt_handle.enter();
            harness_run_exit(
                &mut anchor,
                &mut ctx,
                &self.system,
                self.addr,
                reason.clone(),
            );
            drop(ctx);
            drop(anchor);
        }
        self.exit_reason = Some(reason);
    }
}

impl<A: Actor + HandlerDispatch> Drop for TestActorHarness<A> {
    fn drop(&mut self) {
        if self.exit_reason.is_none() {
            self.finalize_exit(ExitReason::Normal);
        }
    }
}

impl<A: Actor + HandlerDispatch> fmt::Debug for TestActorHarness<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestActorHarness")
            .field("addr", &self.addr)
            .field("terminated", &self.is_terminated())
            .field("exit_reason", &self.exit_reason)
            .finish()
    }
}

#[cfg(all(test, feature = "macros"))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate as raf;
    use crate::actor::Stash;
    use crate::config::MailboxPolicy;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct AuthToken(u32);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct AddItem(i64);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct DelayedTick;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct AsyncCompute(i64);

    #[derive(raf::Protocol, Debug)]
    #[protocol(mailbox = "bounded_ring(64)")]
    enum HarnessProto {
        Auth(AuthToken),
        Add(AddItem),
        Tick(DelayedTick),
        #[request(reply = i64, async)]
        Compute(AsyncCompute),
    }

    struct StashGateActor {
        unlocked: bool,
        sum: i64,
        ticks: u32,
        exited: Option<ExitReason>,
        stash: Stash<HarnessProto>,
    }

    impl Actor for StashGateActor {
        type Protocol = HarnessProto;

        async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
            let _ = ctx
                .mail(DelayedTick)
                .delay(Duration::from_secs(10))
                .send(&ctx.self_ref());
            Ok(())
        }

        fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
            self.exited = Some(reason);
        }
    }

    impl HarnessProtoHandler for StashGateActor {
        fn handle_auth(&mut self, ctx: &mut Context<Self>, msg: AuthToken) {
            if msg.0 == 777 {
                self.unlocked = true;
                self.stash.unstash_all(ctx);
            }
        }

        fn handle_add(&mut self, ctx: &mut Context<Self>, msg: AddItem) {
            if !self.unlocked {
                let _ = self.stash.push(ctx, msg);
            } else {
                self.sum += msg.0;
            }
        }

        fn handle_tick(&mut self, _ctx: &mut Context<Self>, _msg: DelayedTick) {
            self.ticks += 1;
        }

        async fn handle_compute(&mut self, _ctx: &mut Context<Self>, req: AsyncCompute) -> i64 {
            tokio::task::yield_now().await;
            self.sum += req.0;
            self.sum
        }
    }

    #[test]
    fn s57_harness_steps_stash_timers_and_mixed_async_requests_deterministically() {
        let ts = TestSystem::new();
        let mut harness = TestActorHarness::start(
            &ts,
            StashGateActor {
                unlocked: false,
                sum: 0,
                ticks: 0,
                exited: None,
                stash: Stash::new(16),
            },
        )
        .unwrap();
        assert_eq!(StashGateActor::MODE, crate::actor::DispatchMode::Mixed);

        // Enqueue two items before unlocking -> nothing runs until `step_one`!
        harness.push(AddItem(10)).unwrap();
        harness.push(AddItem(32)).unwrap();
        assert_eq!(harness.actor().sum, 0);
        assert_eq!(harness.actor().stash.len(), 0);

        assert!(harness.step_one());
        assert_eq!(harness.actor().stash.len(), 1);
        assert!(harness.step_one());
        assert_eq!(harness.actor().stash.len(), 2);
        assert!(!harness.step_one());

        // Unlock -> unstash_all stages both items in FIFO order; step them one by one!
        harness.push(AuthToken(777)).unwrap();
        assert!(harness.step_one());
        assert!(harness.actor().unlocked);
        assert_eq!(harness.actor().sum, 0);

        assert!(harness.step_one());
        assert_eq!(harness.actor().sum, 10);
        assert!(harness.step_one());
        assert_eq!(harness.actor().sum, 42);
        assert!(!harness.step_one());

        // Advance virtual MockClock by 10s -> delayed tick from `on_start` fires!
        let timer_steps = harness.advance_and_drain(Duration::from_secs(10), 8);
        assert_eq!(timer_steps, 1);
        assert_eq!(harness.actor().ticks, 1);

        // Exercise `#[request(..., async)]` against the harnessed actor via AsyncClient!
        let client = ts.system().async_client();
        let target = harness.actor_ref().clone();
        let reply_fut = client
            .mail(AsyncCompute(8))
            .request(&target, Duration::from_secs(5));
        assert!(harness.step_one());
        let total = ts.block_on(reply_fut).unwrap();
        assert_eq!(total, 50);
        assert_eq!(harness.actor().sum, 50);

        let reason = harness.stop(ExitReason::UserShutdown);
        assert_eq!(reason, ExitReason::UserShutdown);
        ts.shutdown().unwrap();
    }

    #[test]
    fn s3p01_mixed_dispatch_stack_batch_preserves_strict_fifo_across_async_boundaries() {
        let ts = TestSystem::new();
        let actor_ref = ts.block_on(async {
            ts.system()
                .spawner()
                .options(SpawnOptions {
                    mailbox_policy: Some(MailboxPolicy::BoundedRing(128)),
                    ..Default::default()
                })
                .spawn_ready(StashGateActor {
                    unlocked: true,
                    sum: 0,
                    ticks: 0,
                    exited: None,
                    stash: Stash::new(16),
                })
                .await
                .unwrap()
        });

        let client = ts.system().async_client();
        let out = ts.block_on(async {
            // Enqueue 20 sync tells, 1 async request, and 20 more sync tells in a burst
            // (> 32 `SYNC_STACK_BATCH_CAP`) so `run_sync_batch` prefetches across the
            // async request boundary and spills remaining items to `prefetched_normal`!
            for _ in 0..20 {
                client.mail(AddItem(1)).send(&actor_ref).unwrap();
            }
            let mid_fut = client
                .mail(AsyncCompute(100))
                .request(&actor_ref, Duration::from_secs(5));
            for _ in 0..20 {
                client.mail(AddItem(2)).send(&actor_ref).unwrap();
            }
            let mid_val = mid_fut.await.unwrap();
            assert_eq!(
                mid_val, 120,
                "20 sync tells (+20) must run strictly before AsyncCompute(+100)"
            );
            client
                .mail(AsyncCompute(0))
                .request(&actor_ref, Duration::from_secs(5))
                .await
                .unwrap()
        });
        assert_eq!(
            out, 160,
            "20 trailing sync tells (+40) must all execute in order after AsyncCompute"
        );
        ts.shutdown().unwrap();
    }

    #[test]
    fn tu_b1_harness_advance_duration_max_and_tokio_context_callback() {
        use crate::runtime::clock::Clock;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let ts = TestSystem::new();
        let mut harness = TestActorHarness::start(
            &ts,
            StashGateActor {
                unlocked: true,
                sum: 0,
                ticks: 0,
                exited: None,
                stash: Stash::new(16),
            },
        )
        .unwrap();

        let in_rt = Arc::new(AtomicBool::new(false));
        let in_rt_cb = Arc::clone(&in_rt);
        let dl = ts.clock().now() + Duration::from_secs(7200);
        let _sched = ts.clock().schedule(
            dl,
            Box::new(move || {
                in_rt_cb.store(
                    tokio::runtime::Handle::try_current().is_ok(),
                    Ordering::Release,
                );
            }),
        );

        // Must never panic on `Duration::MAX`, must run callbacks inside Tokio runtime,
        // and must deliver `on_start`'s 10s DelayedTick into the harnessed actor.
        let steps = harness.advance_and_drain(Duration::MAX, 8);
        assert_eq!(steps, 1);
        assert_eq!(harness.actor().ticks, 1);
        assert!(
            in_rt.load(Ordering::Acquire),
            "MockClock callback inside advance_and_drain must observe Tokio runtime context"
        );
        // Repeated `Duration::MAX` advance must stay overflow-safe.
        assert_eq!(harness.advance_and_drain(Duration::MAX, 8), 0);

        harness.stop(ExitReason::Normal);
        ts.shutdown().unwrap();
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn tel_b1_harness_step_one_records_handler_panic_metric() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        #[derive(raf::Protocol, Clone, Debug)]
        #[protocol(name = "test.harness.panic_metric")]
        enum PanicProto {
            Boom,
        }

        struct PanicActor;
        impl Actor for PanicActor {
            type Protocol = PanicProto;
        }
        impl PanicProtoHandler for PanicActor {
            fn handle_boom(&mut self, _ctx: &mut Context<Self>) {
                panic!("harness handler boom");
            }
        }

        struct PanicCounterFn(Arc<AtomicU64>);
        impl metrics::CounterFn for PanicCounterFn {
            fn increment(&self, v: u64) {
                self.0.fetch_add(v, Ordering::Relaxed);
            }
            fn absolute(&self, v: u64) {
                self.0.store(v, Ordering::Relaxed);
            }
        }
        struct PanicRecorder(Arc<AtomicU64>);
        impl metrics::Recorder for PanicRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                if key.name() == crate::telemetry::names::ACTOR_PANICS_TOTAL
                    && key
                        .labels()
                        .any(|l| l.key() == "hook" && l.value() == "handler")
                {
                    metrics::Counter::from_arc(Arc::new(PanicCounterFn(Arc::clone(&self.0))))
                } else {
                    metrics::Counter::noop()
                }
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let hits = Arc::new(AtomicU64::new(0));
        let recorder = PanicRecorder(Arc::clone(&hits));
        let ts = TestSystem::new();
        let mut harness = TestActorHarness::start(&ts, PanicActor).unwrap();
        harness.push(PanicProto::Boom).unwrap();

        metrics::with_local_recorder(&recorder, || {
            assert!(harness.step_one());
        });
        assert!(harness.is_terminated());
        assert!(matches!(harness.exit_reason(), Some(ExitReason::Panic(_))));
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        ts.shutdown().unwrap();
    }
}
