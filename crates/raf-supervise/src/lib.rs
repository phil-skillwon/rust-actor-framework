#![forbid(unsafe_code)]
//! Erlang/OTP-style supervision trees, exponential backoff restart policies, and
//! heterogeneous actor drain barriers for `rust-actor-framework` (`raf`).
//!
//! Built directly on RAF's race-free [`Context::spawn_monitored`], [`Down`],
//! [`ExitReason`], and system [`Clock`] (supporting zero-sleep deterministic
//! testing with `TestSystem` + `MockClock`).

use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use raf::prelude::*;
use tokio::sync::Notify;

// ── Supervision Strategy, Restart Mode & Restart Policy ─────────────────────

/// OTP child restart topology strategy applied when a supervised child crashes.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub enum SupervisionStrategy {
    /// Restarts **only** the terminated child without disturbing siblings.
    #[default]
    OneForOne,
    /// Terminates all other active children and restarts all eligible children
    /// in declaration order.
    OneForAll,
    /// Leaves children declared *before* the terminated child untouched, while
    /// terminating and restarting the failed child and all children declared
    /// *after* it in declaration order.
    RestForOne,
}

/// Per-child OTP restart eligibility mode.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub enum RestartMode {
    /// Always restarted regardless of [`ExitReason`] (except during system or
    /// supervisor shutdown).
    #[default]
    Permanent,
    /// Restarted **only** on abnormal termination (`Panic`, `Failed`, `Kill`,
    /// etc.); clean [`ExitReason::Normal`] or [`ExitReason::UserShutdown`] exits
    /// are not restarted.
    Transient,
    /// Never restarted under any [`ExitReason`] and never counted toward
    /// [`RestartPolicy::max_restarts`].
    Temporary,
}

impl RestartMode {
    /// Returns `true` if a child with this mode should be restarted after
    /// terminating with `reason`.
    #[inline]
    pub const fn should_restart(self, reason: &ExitReason) -> bool {
        if matches!(reason, ExitReason::UserShutdown) {
            return false;
        }
        match self {
            Self::Permanent => true,
            Self::Transient => !matches!(reason, ExitReason::Normal | ExitReason::UserShutdown),
            Self::Temporary => false,
        }
    }
}

/// Restart intensity window and bounded exponential backoff policy.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RestartPolicy {
    /// Maximum number of restart incidents tolerated within [`Self::within`]
    /// before the supervisor stops all children and escalates failure.
    pub max_restarts: u32,
    /// Sliding health window used both for intensity enforcement and for
    /// resetting exponential backoff after sustained healthy operation.
    pub within: Duration,
    /// Backoff delay before the first restart attempt (`Duration::ZERO` for
    /// immediate restart).
    pub initial_backoff: Duration,
    /// Upper bound on exponential restart backoff delay.
    pub max_backoff: Duration,
}

impl Default for RestartPolicy {
    #[inline]
    fn default() -> Self {
        Self {
            max_restarts: 3,
            within: Duration::from_secs(5),
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_secs(1),
        }
    }
}

impl RestartPolicy {
    /// Constructs a `RestartPolicy` with explicit intensity and backoff bounds.
    #[inline]
    pub const fn new(
        max_restarts: u32,
        within: Duration,
        initial_backoff: Duration,
        max_backoff: Duration,
    ) -> Self {
        Self {
            max_restarts,
            within,
            initial_backoff,
            max_backoff,
        }
    }

    /// Computes the clamped exponential backoff `min(max_backoff, initial_backoff * 2^attempt)`
    /// for 0-indexed `attempt` without overflow.
    #[inline]
    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        if self.initial_backoff.is_zero() || self.max_backoff.is_zero() {
            return Duration::ZERO;
        }
        let shift = attempt.min(30);
        let factor = 1u32 << shift;
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

// ── ChildSpec<P> & Heterogeneous Erased Child Specs ─────────────────────────

trait ErasedChildHandle: Send + Sync {
    fn addr(&self) -> ActorAddr;
    fn kill(&self);
}

impl<P: Protocol> ErasedChildHandle for ActorRef<P> {
    #[inline]
    fn addr(&self) -> ActorAddr {
        ActorRef::addr(self)
    }

    #[inline]
    fn kill(&self) {
        ActorRef::kill(self);
    }
}

type ErasedSpawnResult = Result<(Box<dyn ErasedChildHandle>, MonitorId), ActorError>;
type ErasedChildFactory = Box<dyn FnMut(&Context<SupervisorActor>) -> ErasedSpawnResult + Send>;

/// Strongly-typed specification for a supervised child actor speaking protocol `P`.
///
/// Multiple `ChildSpec<P>` values with **different** protocols `P1`, `P2`, ...
/// (including nested [`SupervisorActor`] instances) can be registered into the
/// same [`SupervisorConfig`] or added dynamically via [`SupervisorHandle::add_child`].
pub struct ChildSpec<P: Protocol> {
    name: String,
    restart_mode: RestartMode,
    spawn_options: SpawnOptions,
    factory: ErasedChildFactory,
    _marker: PhantomData<fn() -> P>,
}

impl<P: Protocol> fmt::Debug for ChildSpec<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChildSpec")
            .field("name", &self.name)
            .field("restart_mode", &self.restart_mode)
            .field("protocol", &P::WIRE_NAME)
            .finish()
    }
}

impl<P: Protocol> ChildSpec<P> {
    /// Creates a new `ChildSpec<P>` from a repeatable actor factory closure
    /// (follow RAF's `|| MyActor::new(cfg.clone())` zero-overhead construction idiom).
    pub fn new<A, F>(name: impl Into<String>, restart_mode: RestartMode, mut factory: F) -> Self
    where
        A: Actor<Protocol = P> + HandlerDispatch,
        F: FnMut() -> A + Send + 'static,
    {
        let name = name.into();
        let default_opts = SpawnOptions::default();
        let spawner: ErasedChildFactory = Box::new(move |ctx: &Context<SupervisorActor>| {
            let actor = factory();
            let (child_ref, mon_id) = ctx.spawn_monitored(actor)?;
            Ok((Box::new(child_ref), mon_id))
        });
        Self {
            name,
            restart_mode,
            spawn_options: default_opts,
            factory: spawner,
            _marker: PhantomData,
        }
    }

    /// Creates a `ChildSpec<P>` with custom [`SpawnOptions`] (such as bounded
    /// `mailbox_capacity` or `MailboxPolicy`).
    pub fn with_options<A, F>(
        name: impl Into<String>,
        restart_mode: RestartMode,
        opts: SpawnOptions,
        mut factory: F,
    ) -> Self
    where
        A: Actor<Protocol = P> + HandlerDispatch,
        F: FnMut() -> A + Send + 'static,
    {
        let name = name.into();
        let spawner: ErasedChildFactory = Box::new(move |ctx: &Context<SupervisorActor>| {
            let actor = factory();
            let (child_ref, mon_id) = ctx.spawn_monitored_with_options(actor, opts)?;
            Ok((Box::new(child_ref), mon_id))
        });
        Self {
            name,
            restart_mode,
            spawn_options: opts,
            factory: spawner,
            _marker: PhantomData,
        }
    }

    /// Returns the child's logical name within its supervisor.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the child's [`RestartMode`].
    #[inline]
    pub const fn restart_mode(&self) -> RestartMode {
        self.restart_mode
    }

    /// Returns the child's configured [`SpawnOptions`].
    #[inline]
    pub const fn spawn_options(&self) -> SpawnOptions {
        self.spawn_options
    }

    fn into_erased(self) -> ErasedChildSpec {
        ErasedChildSpec {
            name: self.name,
            restart_mode: self.restart_mode,
            factory: self.factory,
        }
    }
}

struct ErasedChildSpec {
    name: String,
    restart_mode: RestartMode,
    factory: ErasedChildFactory,
}

// ── SupervisorConfig, Snapshots & Protocol ──────────────────────────────────

/// Point-in-time status of an individual child managed by [`SupervisorActor`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ChildStatus {
    /// Logical child name.
    pub name: String,
    /// Configured [`RestartMode`].
    pub restart_mode: RestartMode,
    /// Current live [`ActorAddr`], or `None` if stopped or awaiting backoff timer.
    pub current_addr: Option<ActorAddr>,
    /// True while a backoff timer is scheduled to respawn this child.
    pub restart_scheduled: bool,
    /// Total number of times this child slot has been restarted.
    pub restart_count: u64,
    /// Last observed [`ExitReason`] for this child, if it has exited at least once.
    pub last_exit: Option<ExitReason>,
}

/// Point-in-time diagnostic snapshot of a [`SupervisorActor`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SupervisorSnapshot {
    /// Configured [`SupervisionStrategy`].
    pub strategy: SupervisionStrategy,
    /// Per-child status entries in declaration order.
    pub children: Vec<ChildStatus>,
    /// Total restart incidents processed across the supervisor's lifetime.
    pub total_restart_incidents: u64,
    /// Current exponential backoff streak count.
    pub consecutive_restarts: u32,
}

/// Configuration for [`SupervisorActor`] (following RAF's `XxxConfig + XxxActor::new(cfg)`
/// zero-overhead construction convention).
pub struct SupervisorConfig {
    /// Child restart topology (`OneForOne`, `OneForAll`, `RestForOne`).
    pub strategy: SupervisionStrategy,
    /// Intensity window and exponential backoff policy.
    pub policy: RestartPolicy,
    children: Vec<ErasedChildSpec>,
}

impl Default for SupervisorConfig {
    #[inline]
    fn default() -> Self {
        Self::new(SupervisionStrategy::OneForOne, RestartPolicy::default())
    }
}

impl fmt::Debug for SupervisorConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupervisorConfig")
            .field("strategy", &self.strategy)
            .field("policy", &self.policy)
            .field("children", &self.children.len())
            .finish()
    }
}

impl SupervisorConfig {
    /// Creates an empty `SupervisorConfig` with `strategy` and `policy`.
    #[inline]
    pub const fn new(strategy: SupervisionStrategy, policy: RestartPolicy) -> Self {
        Self {
            strategy,
            policy,
            children: Vec::new(),
        }
    }

    /// Appends a typed [`ChildSpec<P>`] in declaration startup order.
    pub fn with_child<P: Protocol>(mut self, spec: ChildSpec<P>) -> Self {
        self.children.push(spec.into_erased());
        self
    }
}

struct SyncSpecSlot(Mutex<Option<ErasedChildSpec>>);

impl fmt::Debug for SyncSpecSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SyncSpecSlot(..)")
    }
}

#[doc(hidden)]
#[derive(Debug)]
pub struct AddChildReq {
    spec: SyncSpecSlot,
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct TerminateChildReq {
    name: String,
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct LookupChildReq {
    name: String,
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct SnapshotReq(());

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct StopAllReq(());

/// Control protocol spoken by [`SupervisorActor`].
#[derive(Protocol, Debug)]
#[protocol(name = "raf.supervise.supervisor")]
pub enum SupervisorProto {
    #[doc(hidden)]
    #[request(reply = Result<ActorAddr, ActorError>)]
    AddChild(AddChildReq),
    #[doc(hidden)]
    #[request(reply = bool)]
    TerminateChild(TerminateChildReq),
    #[doc(hidden)]
    #[request(reply = Option<ActorAddr>)]
    LookupChild(LookupChildReq),
    #[doc(hidden)]
    #[request(reply = SupervisorSnapshot)]
    Snapshot(SnapshotReq),
    #[doc(hidden)]
    #[request(reply = Vec<ActorAddr>)]
    StopAll(StopAllReq),
}

struct ManagedChildSlot {
    slot_id: u64,
    spec: ErasedChildSpec,
    active: Option<(Box<dyn ErasedChildHandle>, MonitorId)>,
    pending_timer: Option<Scheduled>,
    timer_generation: u64,
    permanently_completed: bool,
    restart_count: u64,
    last_exit: Option<ExitReason>,
}

impl ManagedChildSlot {
    fn new(slot_id: u64, spec: ErasedChildSpec) -> Self {
        Self {
            slot_id,
            spec,
            active: None,
            pending_timer: None,
            timer_generation: 0,
            permanently_completed: false,
            restart_count: 0,
            last_exit: None,
        }
    }

    fn cancel_timer(&mut self) {
        self.timer_generation = self.timer_generation.wrapping_add(1);
        if let Some(t) = self.pending_timer.take() {
            t.cancel();
        }
    }

    /// Detaches monitor BEFORE killing so supervisor-initiated kills never
    /// produce recursive crash `Down` events.
    fn stop_quietly(&mut self, ctx: &Context<SupervisorActor>) -> Option<ActorAddr> {
        self.cancel_timer();
        if let Some((handle, mon_id)) = self.active.take() {
            let addr = handle.addr();
            ctx.demonitor(mon_id);
            handle.kill();
            Some(addr)
        } else {
            None
        }
    }
}

/// OTP-style supervisor actor suitable both as a root [`SupervisorHandle`] and
/// as a nested child inside a multi-level supervision tree.
pub struct SupervisorActor {
    strategy: SupervisionStrategy,
    policy: RestartPolicy,
    next_slot_id: u64,
    slots: Vec<ManagedChildSlot>,
    restart_timestamps: VecDeque<Instant>,
    last_restart_at: Option<Instant>,
    consecutive_restarts: u32,
    total_restart_incidents: u64,
    shutting_down: bool,
}

impl SupervisorActor {
    /// Constructs a `SupervisorActor` from `cfg` (`#[inline]` zero-overhead constructor).
    #[inline]
    pub fn new(cfg: SupervisorConfig) -> Self {
        let mut next_slot_id = 1u64;
        let slots = cfg
            .children
            .into_iter()
            .map(|spec| {
                let id = next_slot_id;
                next_slot_id = next_slot_id.wrapping_add(1);
                ManagedChildSlot::new(id, spec)
            })
            .collect();
        Self {
            strategy: cfg.strategy,
            policy: cfg.policy,
            next_slot_id,
            slots,
            restart_timestamps: VecDeque::new(),
            last_restart_at: None,
            consecutive_restarts: 0,
            total_restart_incidents: 0,
            shutting_down: false,
        }
    }

    fn spawn_slot(&mut self, ctx: &Context<Self>, idx: usize) -> Result<ActorAddr, ActorError> {
        let slot = &mut self.slots[idx];
        if slot.active.is_some() {
            let _ = slot.stop_quietly(ctx);
        } else {
            slot.cancel_timer();
        }
        let (handle, mon_id) = (slot.spec.factory)(ctx)?;
        let addr = handle.addr();
        slot.permanently_completed = false;
        slot.active = Some((handle, mon_id));
        Ok(addr)
    }

    fn prune_window_and_record_incident(&mut self, now: Instant) -> Option<Duration> {
        let within = self.policy.within;
        if let Some(prev) = self.last_restart_at
            && now.saturating_duration_since(prev) > within
        {
            self.consecutive_restarts = 0;
        }
        while let Some(&front) = self.restart_timestamps.front() {
            if now.saturating_duration_since(front) > within {
                self.restart_timestamps.pop_front();
            } else {
                break;
            }
        }
        if self.restart_timestamps.len() as u32 >= self.policy.max_restarts {
            return None;
        }
        self.restart_timestamps.push_back(now);
        self.last_restart_at = Some(now);
        self.total_restart_incidents += 1;
        let delay = self.policy.backoff_for_attempt(self.consecutive_restarts);
        self.consecutive_restarts = self.consecutive_restarts.saturating_add(1);
        Some(delay)
    }

    fn stop_all_children_quietly(&mut self, ctx: &Context<Self>) -> Vec<ActorAddr> {
        let mut stopped = Vec::new();
        // OTP convention: tear down children in reverse declaration order.
        for slot in self.slots.iter_mut().rev() {
            if let Some(addr) = slot.stop_quietly(ctx) {
                stopped.push(addr);
            }
        }
        stopped
    }

    fn escalate_intensity_exceeded(&mut self, ctx: &Context<Self>, child_name: &str) {
        self.shutting_down = true;
        let _ = self.stop_all_children_quietly(ctx);
        ctx.quit(ExitReason::Failed(ActorError::with_message(
            ErrorCode::SpawnCapacityExceeded,
            format!(
                "supervisor exceeded max_restarts ({} within {:?}) after `{child_name}` crashed",
                self.policy.max_restarts, self.policy.within
            ),
        )));
    }

    fn schedule_slots_restart(&mut self, ctx: &Context<Self>, slot_ids: Vec<u64>, delay: Duration) {
        if delay.is_zero() {
            self.restart_slot_ids_now(ctx, &slot_ids);
            return;
        }
        // Schedule an independent timer per `slot_id` (preserving forward
        // declaration order) so dynamically terminating one sibling never shifts
        // positional indices or cancels unrelated siblings' pending restarts.
        for &slot_id in &slot_ids {
            let Some(slot) = self.slots.iter_mut().find(|s| s.slot_id == slot_id) else {
                continue;
            };
            slot.cancel_timer();
            slot.timer_generation = slot.timer_generation.wrapping_add(1);
            let generation = slot.timer_generation;
            let sched = ctx.run_delayed(delay, move |actor, ctx| {
                if actor.shutting_down {
                    return;
                }
                let Some(slot) = actor.slots.iter_mut().find(|s| s.slot_id == slot_id) else {
                    return;
                };
                if slot.timer_generation != generation {
                    return;
                }
                slot.pending_timer = None;
                actor.restart_slot_ids_now(ctx, &[slot_id]);
            });
            if let Some(slot) = self.slots.iter_mut().find(|s| s.slot_id == slot_id) {
                slot.pending_timer = Some(sched);
            }
        }
    }

    fn restart_slot_ids_now(&mut self, ctx: &Context<Self>, slot_ids: &[u64]) {
        for &slot_id in slot_ids {
            if self.shutting_down {
                return;
            }
            let Some(idx) = self.slots.iter().position(|s| s.slot_id == slot_id) else {
                continue;
            };
            self.slots[idx].restart_count += 1;
            if let Err(err) = self.spawn_slot(ctx, idx) {
                log::error!(
                    "supervisor failed to respawn child `{}`: {err}",
                    self.slots[idx].spec.name
                );
                self.shutting_down = true;
                let _ = self.stop_all_children_quietly(ctx);
                ctx.quit(ExitReason::Failed(err));
                return;
            }
            // Anchor healthy-run backoff reset to actual respawn completion time
            // so `max_backoff > within` cannot clear backoff before a child runs.
            self.last_restart_at = Some(ctx.system().clock().now());
        }
    }

    fn slot_ids_to_restart_for_strategy(
        &mut self,
        ctx: &Context<Self>,
        crashed_idx: usize,
    ) -> Vec<u64> {
        match self.strategy {
            SupervisionStrategy::OneForOne => vec![self.slots[crashed_idx].slot_id],
            SupervisionStrategy::OneForAll => {
                // Stop siblings in reverse declaration order (OTP shutdown order).
                for idx in (0..self.slots.len()).rev() {
                    if idx != crashed_idx {
                        let _ = self.slots[idx].stop_quietly(ctx);
                    }
                }
                // Respawn eligible children in forward declaration order.
                self.slots
                    .iter()
                    .filter(|slot| {
                        slot.spec.restart_mode != RestartMode::Temporary
                            && !slot.permanently_completed
                    })
                    .map(|slot| slot.slot_id)
                    .collect()
            }
            SupervisionStrategy::RestForOne => {
                // Stop dependent siblings in reverse declaration order.
                for idx in ((crashed_idx + 1)..self.slots.len()).rev() {
                    let _ = self.slots[idx].stop_quietly(ctx);
                }
                // Respawn crashed child and eligible dependents in forward order.
                self.slots[crashed_idx..]
                    .iter()
                    .filter(|slot| {
                        slot.spec.restart_mode != RestartMode::Temporary
                            && !slot.permanently_completed
                    })
                    .map(|slot| slot.slot_id)
                    .collect()
            }
        }
    }
}

impl Actor for SupervisorActor {
    type Protocol = SupervisorProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let mut seen_names = HashSet::with_capacity(self.slots.len());
        for slot in &self.slots {
            if !seen_names.insert(slot.spec.name.as_str()) {
                return Err(ActorError::with_message(
                    ErrorCode::AlreadyRegistered,
                    format!(
                        "duplicate child `{}` in supervisor configuration",
                        slot.spec.name
                    ),
                ));
            }
        }
        for idx in 0..self.slots.len() {
            if let Err(err) = self.spawn_slot(ctx, idx) {
                let _ = self.stop_all_children_quietly(ctx);
                return Err(err);
            }
        }
        Ok(())
    }

    fn on_watched_down(&mut self, ctx: &mut Context<Self>, down: Down) {
        if self.shutting_down {
            return;
        }
        let Some(crashed_idx) = self.slots.iter().position(|s| {
            s.active
                .as_ref()
                .is_some_and(|(_, mid)| *mid == down.monitor_id)
        }) else {
            return;
        };

        self.slots[crashed_idx].active = None;
        self.slots[crashed_idx].last_exit = Some(down.reason.clone());
        let mode = self.slots[crashed_idx].spec.restart_mode;

        if !mode.should_restart(&down.reason) {
            self.slots[crashed_idx].permanently_completed = true;
            return;
        }

        let now = ctx.system().clock().now();
        let child_name = self.slots[crashed_idx].spec.name.clone();
        let Some(delay) = self.prune_window_and_record_incident(now) else {
            self.escalate_intensity_exceeded(ctx, &child_name);
            return;
        };

        let slot_ids = self.slot_ids_to_restart_for_strategy(ctx, crashed_idx);
        self.schedule_slots_restart(ctx, slot_ids, delay);
    }

    fn on_exit(&mut self, ctx: &mut Context<Self>, _reason: ExitReason) {
        self.shutting_down = true;
        let _ = self.stop_all_children_quietly(ctx);
    }
}

impl SupervisorProtoHandler for SupervisorActor {
    fn handle_add_child(
        &mut self,
        ctx: &mut Context<Self>,
        msg: AddChildReq,
    ) -> Result<ActorAddr, ActorError> {
        if self.shutting_down {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        let Some(spec) = msg.spec.0.lock().unwrap_or_else(|p| p.into_inner()).take() else {
            return Err(ActorError::new(ErrorCode::InvalidArgument));
        };
        if self.slots.iter().any(|s| s.spec.name == spec.name) {
            return Err(ActorError::with_message(
                ErrorCode::AlreadyRegistered,
                format!("child `{}` is already registered in supervisor", spec.name),
            ));
        }
        let slot_id = self.next_slot_id;
        self.next_slot_id = self.next_slot_id.wrapping_add(1);
        let idx = self.slots.len();
        self.slots.push(ManagedChildSlot::new(slot_id, spec));
        match self.spawn_slot(ctx, idx) {
            Ok(addr) => Ok(addr),
            Err(err) => {
                self.slots.pop();
                Err(err)
            }
        }
    }

    fn handle_terminate_child(&mut self, ctx: &mut Context<Self>, msg: TerminateChildReq) -> bool {
        let Some(idx) = self.slots.iter().position(|s| s.spec.name == msg.name) else {
            return false;
        };
        let mut removed = self.slots.remove(idx);
        let _ = removed.stop_quietly(ctx);
        true
    }

    fn handle_lookup_child(
        &mut self,
        _ctx: &mut Context<Self>,
        msg: LookupChildReq,
    ) -> Option<ActorAddr> {
        self.slots
            .iter()
            .find(|s| s.spec.name == msg.name)
            .and_then(|s| s.active.as_ref().map(|(h, _)| h.addr()))
    }

    fn handle_snapshot(
        &mut self,
        _ctx: &mut Context<Self>,
        _msg: SnapshotReq,
    ) -> SupervisorSnapshot {
        let children = self
            .slots
            .iter()
            .map(|s| ChildStatus {
                name: s.spec.name.clone(),
                restart_mode: s.spec.restart_mode,
                current_addr: s.active.as_ref().map(|(h, _)| h.addr()),
                restart_scheduled: s.pending_timer.is_some(),
                restart_count: s.restart_count,
                last_exit: s.last_exit.clone(),
            })
            .collect();
        SupervisorSnapshot {
            strategy: self.strategy,
            children,
            total_restart_incidents: self.total_restart_incidents,
            consecutive_restarts: self.consecutive_restarts,
        }
    }

    fn handle_stop_all(&mut self, ctx: &mut Context<Self>, _msg: StopAllReq) -> Vec<ActorAddr> {
        self.shutting_down = true;
        let stopped = self.stop_all_children_quietly(ctx);
        ctx.quit(ExitReason::Normal);
        stopped
    }
}

// ── SupervisorHandle ────────────────────────────────────────────────────────

/// Ergonomic async control handle to a running [`SupervisorActor`].
#[derive(Clone)]
pub struct SupervisorHandle {
    supervisor: ActorRef<SupervisorProto>,
    system: ActorSystem,
    client: AsyncClient,
}

impl fmt::Debug for SupervisorHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupervisorHandle")
            .field("addr", &self.supervisor.addr())
            .finish()
    }
}

impl SupervisorHandle {
    /// Starts a [`SupervisorActor`] on `system` and awaits completion of the
    /// supervisor's own `on_start` hook, which spawns all configured children
    /// (individual children's `on_start` hooks may still be running asynchronously).
    pub async fn start(system: &ActorSystem, cfg: SupervisorConfig) -> Result<Self, SpawnFailed> {
        let supervisor = system.spawn_ready(SupervisorActor::new(cfg)).await?;
        Ok(Self {
            supervisor,
            system: system.clone(),
            client: system.async_client(),
        })
    }

    /// Returns the underlying `ActorRef<SupervisorProto>`.
    #[inline]
    pub fn actor_ref(&self) -> &ActorRef<SupervisorProto> {
        &self.supervisor
    }

    /// Returns the supervisor actor's [`ActorAddr`].
    #[inline]
    pub fn addr(&self) -> ActorAddr {
        self.supervisor.addr()
    }

    /// Dynamically spawns and supervises an additional [`ChildSpec<P>`].
    pub async fn add_child<P: Protocol>(
        &self,
        spec: ChildSpec<P>,
        timeout: Duration,
    ) -> Result<ActorAddr, ActorError> {
        self.client
            .mail(AddChildReq {
                spec: SyncSpecSlot(Mutex::new(Some(spec.into_erased()))),
            })
            .request(&self.supervisor, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))?
    }

    /// Stops and removes the child named `name` without triggering any restart.
    pub async fn terminate_child(&self, name: &str, timeout: Duration) -> Result<bool, ActorError> {
        self.client
            .mail(TerminateChildReq {
                name: name.to_owned(),
            })
            .request(&self.supervisor, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))
    }

    /// Queries the current live [`ActorAddr`] of child `name` (`None` if stopped
    /// or currently awaiting backoff restart).
    pub async fn child_addr(
        &self,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<ActorAddr>, ActorError> {
        self.client
            .mail(LookupChildReq {
                name: name.to_owned(),
            })
            .request(&self.supervisor, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))
    }

    /// Resolves the live strongly-typed [`ActorRef<P>`] of child `name` across restarts.
    pub async fn child_ref<P: Protocol>(
        &self,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<ActorRef<P>>, ActorError> {
        let Some(addr) = self.child_addr(name, timeout).await? else {
            return Ok(None);
        };
        Ok(self.system.find::<P>(addr))
    }

    /// Captures a point-in-time [`SupervisorSnapshot`] of all managed children.
    pub async fn snapshot(&self, timeout: Duration) -> Result<SupervisorSnapshot, ActorError> {
        self.client
            .mail(SnapshotReq(()))
            .request(&self.supervisor, timeout)
            .await
            .map_err(|e| ActorError::with_message(e.error_code(), e.to_string()))
    }

    /// Stops all supervised children and the supervisor itself, waiting up to
    /// `timeout` for every child and the supervisor to finish teardown.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), ActorError> {
        let start = self.system.clock().now();
        let mut addrs = match self
            .client
            .mail(StopAllReq(()))
            .request(&self.supervisor, timeout)
            .await
        {
            Ok(children) => children,
            Err(RequestError::ReceiverDown) => Vec::new(),
            Err(err) => return Err(ActorError::with_message(err.error_code(), err.to_string())),
        };
        addrs.push(self.supervisor.addr());
        let elapsed = self.system.clock().now().saturating_duration_since(start);
        let remaining = timeout.saturating_sub(elapsed);
        await_all_actors_done(&self.system, &addrs, remaining).await
    }
}

// ── Protocol-Erased Termination Barrier (`await_all_actors_done`) ───────────

/// Asynchronously waits until every actor in `addrs` has completely terminated
/// (`on_exit` + `Drop` + runtime unregistration), or returns
/// `Err(ActorError(ErrorCode::RequestTimeout))` if `timeout` elapses first.
///
/// Uses [`ActorSystem::is_actor_alive`], [`ActorSystem::wait_actor_done`], and
/// [`ActorSystem::clock`] — zero busy-polling, works across heterogeneous actor
/// protocols even when unrelated actors remain active on `system`, and supports
/// deterministic virtual-time `TestSystem` + `MockClock` tests.
pub async fn await_all_actors_done(
    system: &ActorSystem,
    addrs: &[ActorAddr],
    timeout: Duration,
) -> Result<(), ActorError> {
    if addrs.iter().all(|&addr| !system.is_actor_alive(addr)) {
        return Ok(());
    }
    if timeout.is_zero() {
        return Err(ActorError::with_message(
            ErrorCode::RequestTimeout,
            "await_all_actors_done timed out immediately (timeout == 0)",
        ));
    }

    struct TimerCancelGuard(Option<Scheduled>);
    impl Drop for TimerCancelGuard {
        fn drop(&mut self) {
            if let Some(s) = self.0.take() {
                s.cancel();
            }
        }
    }

    let timeout_notify = Arc::new(Notify::new());
    let timeout_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let clock = system.clock();
    let _timer_guard = if let Some(deadline) = clock.now().checked_add(timeout) {
        let notify_cb = Arc::clone(&timeout_notify);
        let fired_cb = Arc::clone(&timeout_fired);
        let sched = clock.schedule(
            deadline,
            Box::new(move || {
                fired_cb.store(true, std::sync::atomic::Ordering::Release);
                notify_cb.notify_waiters();
            }),
        );
        TimerCancelGuard(Some(sched))
    } else {
        TimerCancelGuard(None)
    };

    let wait_all = async {
        for &addr in addrs {
            if system.is_actor_alive(addr) {
                system.wait_actor_done(addr).await;
            }
        }
    };

    let wait_timeout = async {
        loop {
            let notified = timeout_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if timeout_fired.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    };

    tokio::select! {
        biased;
        () = wait_all => Ok(()),
        () = wait_timeout => {
            if addrs.iter().all(|&addr| !system.is_actor_alive(addr)) {
                Ok(())
            } else {
                let remaining = addrs
                    .iter()
                    .filter(|&&addr| system.is_actor_alive(addr))
                    .count();
                Err(ActorError::with_message(
                    ErrorCode::RequestTimeout,
                    format!("timed out after {timeout:?} waiting for {remaining} actor(s) to terminate"),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[derive(Clone, Debug)]
    struct Ping;

    #[derive(Clone, Debug)]
    struct Boom;

    #[derive(Clone, Debug)]
    struct QuitClean;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.supervise.test.child_a")]
    enum ChildAProto {
        #[request(reply = usize)]
        Ping(Ping),
        Boom(Boom),
        QuitClean(QuitClean),
    }

    struct ChildAConfig {
        spawns: Arc<AtomicUsize>,
    }

    struct ChildAActor {
        generation: usize,
    }

    impl ChildAActor {
        #[inline]
        fn new(cfg: ChildAConfig) -> Self {
            let generation = cfg.spawns.fetch_add(1, Ordering::SeqCst) + 1;
            Self { generation }
        }
    }

    impl Actor for ChildAActor {
        type Protocol = ChildAProto;
    }

    impl ChildAProtoHandler for ChildAActor {
        fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: Ping) -> usize {
            self.generation
        }

        fn handle_boom(&mut self, _ctx: &mut Context<Self>, _msg: Boom) {
            panic!("intentional child_a panic");
        }

        fn handle_quit_clean(&mut self, ctx: &mut Context<Self>, _msg: QuitClean) {
            ctx.quit(ExitReason::Normal);
        }
    }

    #[derive(Clone, Debug)]
    struct QueryStatus;

    #[derive(Protocol, Clone, Debug)]
    #[protocol(name = "raf.supervise.test.child_b")]
    enum ChildBProto {
        #[request(reply = &'static str)]
        Status(QueryStatus),
    }

    struct ChildBActor;
    impl Actor for ChildBActor {
        type Protocol = ChildBProto;
    }
    impl ChildBProtoHandler for ChildBActor {
        fn handle_status(&mut self, _ctx: &mut Context<Self>, _msg: QueryStatus) -> &'static str {
            "ok"
        }
    }

    #[test]
    fn s62_one_for_one_exponential_backoff_window_reset_and_transient_modes() {
        let test_sys = TestSystem::new();

        test_sys.block_on(async {
            let sys = test_sys.system();
            let perm_spawns = Arc::new(AtomicUsize::new(0));
            let trans_spawns = Arc::new(AtomicUsize::new(0));
            let temp_spawns = Arc::new(AtomicUsize::new(0));

            let p_spawns = Arc::clone(&perm_spawns);
            let tr_spawns = Arc::clone(&trans_spawns);
            let tm_spawns = Arc::clone(&temp_spawns);

            let policy = RestartPolicy::new(
                2,
                Duration::from_secs(10),
                Duration::from_millis(100),
                Duration::from_millis(400),
            );
            let cfg = SupervisorConfig::new(SupervisionStrategy::OneForOne, policy)
                .with_child(ChildSpec::new("perm", RestartMode::Permanent, move || {
                    ChildAActor::new(ChildAConfig {
                        spawns: Arc::clone(&p_spawns),
                    })
                }))
                .with_child(ChildSpec::new("trans", RestartMode::Transient, move || {
                    ChildAActor::new(ChildAConfig {
                        spawns: Arc::clone(&tr_spawns),
                    })
                }))
                .with_child(ChildSpec::new("temp", RestartMode::Temporary, move || {
                    ChildAActor::new(ChildAConfig {
                        spawns: Arc::clone(&tm_spawns),
                    })
                }))
                .with_child(ChildSpec::new("hetero", RestartMode::Permanent, || {
                    ChildBActor
                }));

            let sup = SupervisorHandle::start(sys, cfg).await.unwrap();
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 1);

            // 1. Transient child exiting with `Normal` must NOT restart.
            let trans_ref = sup
                .child_ref::<ChildAProto>("trans", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            anon_mail(QuitClean).send(&trans_ref).unwrap();
            test_sys.yield_rounds(16).await;
            assert_eq!(trans_spawns.load(Ordering::SeqCst), 1);
            assert!(
                sup.child_addr("trans", Duration::from_secs(1))
                    .await
                    .unwrap()
                    .is_none()
            );

            // 2. Temporary child panicking must NOT restart and must NOT consume budget.
            let temp_ref = sup
                .child_ref::<ChildAProto>("temp", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            anon_mail(Boom).send(&temp_ref).unwrap();
            test_sys.yield_rounds(16).await;
            assert_eq!(temp_spawns.load(Ordering::SeqCst), 1);

            // 3. Permanent child crash #1 -> scheduled with initial_backoff (100ms).
            let perm1 = sup
                .child_ref::<ChildAProto>("perm", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            anon_mail(Boom).send(&perm1).unwrap();
            test_sys.yield_rounds(16).await;
            assert!(
                sup.snapshot(Duration::from_secs(1)).await.unwrap().children[0].restart_scheduled
            );
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 1);

            test_sys.advance_async(Duration::from_millis(99)).await;
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 1);
            test_sys.advance_async(Duration::from_millis(1)).await;
            test_sys.yield_rounds(16).await;
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 2);

            // 4. Crash #2 within 10s window -> 2x exponential backoff (200ms).
            let perm2 = sup
                .child_ref::<ChildAProto>("perm", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            anon_mail(Boom).send(&perm2).unwrap();
            test_sys.yield_rounds(16).await;
            test_sys.advance_async(Duration::from_millis(150)).await;
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 2);
            test_sys.advance_async(Duration::from_millis(50)).await;
            test_sys.yield_rounds(16).await;
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 3);

            // 5. Advance virtual clock past `within` (11s): window & backoff reset back to 100ms!
            test_sys.advance_async(Duration::from_secs(11)).await;
            let perm3 = sup
                .child_ref::<ChildAProto>("perm", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            anon_mail(Boom).send(&perm3).unwrap();
            test_sys.yield_rounds(16).await;
            test_sys.advance_async(Duration::from_millis(100)).await;
            test_sys.yield_rounds(16).await;
            assert_eq!(perm_spawns.load(Ordering::SeqCst), 4);

            sup.shutdown(Duration::from_secs(2)).await.unwrap();
        });

        test_sys.shutdown().unwrap();
    }

    #[tokio::test]
    async fn s62_rest_for_one_and_one_for_all_strategies_and_parent_tree_escalation() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        // Part A: `RestForOne` keeps `c0` untouched while restarting `c1` and `c2`.
        let c0_spawns = Arc::new(AtomicUsize::new(0));
        let c1_spawns = Arc::new(AtomicUsize::new(0));
        let c2_spawns = Arc::new(AtomicUsize::new(0));
        let s0 = Arc::clone(&c0_spawns);
        let s1 = Arc::clone(&c1_spawns);
        let s2 = Arc::clone(&c2_spawns);

        let rest_sup = SupervisorHandle::start(
            &sys,
            SupervisorConfig::new(
                SupervisionStrategy::RestForOne,
                RestartPolicy::new(3, Duration::from_secs(5), Duration::ZERO, Duration::ZERO),
            )
            .with_child(ChildSpec::new("c0", RestartMode::Permanent, move || {
                ChildAActor::new(ChildAConfig {
                    spawns: Arc::clone(&s0),
                })
            }))
            .with_child(ChildSpec::new("c1", RestartMode::Permanent, move || {
                ChildAActor::new(ChildAConfig {
                    spawns: Arc::clone(&s1),
                })
            }))
            .with_child(ChildSpec::new("c2", RestartMode::Permanent, move || {
                ChildAActor::new(ChildAConfig {
                    spawns: Arc::clone(&s2),
                })
            })),
        )
        .await
        .unwrap();

        let c0_addr_before = rest_sup
            .child_addr("c0", Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let c1_ref = rest_sup
            .child_ref::<ChildAProto>("c1", Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        anon_mail(Boom).send(&c1_ref).unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while c2_spawns.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(c0_spawns.load(Ordering::SeqCst), 1);
        assert_eq!(c1_spawns.load(Ordering::SeqCst), 2);
        assert_eq!(c2_spawns.load(Ordering::SeqCst), 2);
        assert_eq!(
            rest_sup
                .child_addr("c0", Duration::from_secs(1))
                .await
                .unwrap(),
            Some(c0_addr_before)
        );
        rest_sup.shutdown(Duration::from_secs(2)).await.unwrap();

        // Part B: 2-tier OTP tree escalation (`max_restarts = 1` on child supervisor
        // -> 2nd crash escalates `Failed(SpawnCapacityExceeded)` to root supervisor,
        // which respawns the entire child supervisor sub-tree!).
        let sub_tree_spawns = Arc::new(AtomicUsize::new(0));
        let leaf_spawns = Arc::new(AtomicUsize::new(0));
        let sub_cnt = Arc::clone(&sub_tree_spawns);
        let leaf_cnt = Arc::clone(&leaf_spawns);

        let root_sup = SupervisorHandle::start(
            &sys,
            SupervisorConfig::new(
                SupervisionStrategy::OneForAll,
                RestartPolicy::new(2, Duration::from_secs(5), Duration::ZERO, Duration::ZERO),
            )
            .with_child(ChildSpec::new(
                "worker-subtree",
                RestartMode::Permanent,
                move || {
                    sub_cnt.fetch_add(1, Ordering::SeqCst);
                    let leaf_inner = Arc::clone(&leaf_cnt);
                    SupervisorActor::new(
                        SupervisorConfig::new(
                            SupervisionStrategy::OneForOne,
                            RestartPolicy::new(
                                1,
                                Duration::from_secs(5),
                                Duration::ZERO,
                                Duration::ZERO,
                            ),
                        )
                        .with_child(ChildSpec::new(
                            "flaky-leaf",
                            RestartMode::Permanent,
                            move || {
                                ChildAActor::new(ChildAConfig {
                                    spawns: Arc::clone(&leaf_inner),
                                })
                            },
                        )),
                    )
                },
            )),
        )
        .await
        .unwrap();

        assert_eq!(sub_tree_spawns.load(Ordering::SeqCst), 1);
        let client = sys.async_client();

        // Trigger 2 rapid crashes on `flaky-leaf` inside `worker-subtree`:
        // Crash 1 is handled locally by `worker-subtree`; Crash 2 overflows
        // `worker-subtree` (`max_restarts = 1`) and escalates to `root_sup`!
        for expected_leaf in [2usize, 3usize] {
            let sub_ref = root_sup
                .child_ref::<SupervisorProto>("worker-subtree", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            let leaf_addr = client
                .mail(LookupChildReq {
                    name: "flaky-leaf".to_owned(),
                })
                .request(&sub_ref, Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            let leaf_ref = sys.find::<ChildAProto>(leaf_addr).unwrap();
            anon_mail(Boom).send(&leaf_ref).unwrap();
            while leaf_spawns.load(Ordering::SeqCst) < expected_leaf
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        assert_eq!(
            sub_tree_spawns.load(Ordering::SeqCst),
            2,
            "root supervisor must respawn escalated child supervisor"
        );

        root_sup.shutdown(Duration::from_secs(2)).await.unwrap();
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s62_await_all_actors_done_tracks_specific_addrs_while_bystanders_run() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let bystander = sys.spawn_ready(ChildBActor).await.unwrap();
        let target_a = sys
            .spawn_ready(ChildAActor::new(ChildAConfig {
                spawns: Arc::new(AtomicUsize::new(0)),
            }))
            .await
            .unwrap();
        let target_b = sys.spawn_ready(ChildBActor).await.unwrap();

        let target_addrs = [target_a.addr(), target_b.addr()];

        // Timeout fires while targets are still alive.
        let timeout_err = await_all_actors_done(&sys, &target_addrs, Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(timeout_err.code, ErrorCode::RequestTimeout);

        // Kill targets while `bystander` stays alive: `await_all_actors_done`
        // resolves immediately once `target_a` and `target_b` exit!
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            anon_mail(QuitClean).send(&target_a).unwrap();
            target_b.kill();
        });

        await_all_actors_done(&sys, &target_addrs, Duration::from_secs(2))
            .await
            .expect("targets must complete while bystander stays alive");
        assert!(sys.is_actor_alive(bystander.addr()));

        bystander.kill();
        await_all_actors_done(&sys, &[bystander.addr()], Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(sys.snapshot().active_user_actors, 0);

        sys.shutdown().await.unwrap();
    }

    #[test]
    fn audit_supervisor_terminate_sibling_preserves_other_backoff_and_rejects_duplicates() {
        let ts = TestSystem::new();
        ts.block_on(async {
            let sys = ts.system().clone();
            let clock = ts.clock().clone();

            // 1. Duplicate child names in `SupervisorConfig` must be rejected during `start`.
            let dup_cfg = SupervisorConfig::default()
                .with_child(ChildSpec::new("dup", RestartMode::Permanent, || ChildBActor))
                .with_child(ChildSpec::new("dup", RestartMode::Permanent, || ChildBActor));
            let dup_err = SupervisorHandle::start(&sys, dup_cfg)
                .await
                .expect_err("duplicate child names must fail on_start");
            assert!(
                matches!(dup_err.reason, ExitReason::Failed(ref e) if e.code == ErrorCode::AlreadyRegistered),
                "expected AlreadyRegistered, got {dup_err:?}"
            );

            // 2. Terminating slot 0 (`alpha`) while slot 1 (`beta`) has a pending backoff
            //    timer must NOT shift indices or cancel `beta`'s restart!
            let beta_spawns = Arc::new(AtomicUsize::new(0));
            let beta_spawns_cl = Arc::clone(&beta_spawns);
            let sup = SupervisorHandle::start(
                &sys,
                SupervisorConfig::new(
                    SupervisionStrategy::OneForOne,
                    RestartPolicy::new(
                        5,
                        Duration::from_secs(10),
                        Duration::from_millis(100),
                        Duration::from_secs(1),
                    ),
                )
                .with_child(ChildSpec::new("alpha", RestartMode::Permanent, || {
                    ChildBActor
                }))
                .with_child(ChildSpec::new("beta", RestartMode::Permanent, move || {
                    ChildAActor::new(ChildAConfig {
                        spawns: Arc::clone(&beta_spawns_cl),
                    })
                })),
            )
            .await
            .unwrap();

            let beta_ref = sup
                .child_ref::<ChildAProto>("beta", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            anon_mail(Boom).send(&beta_ref).unwrap();

            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while !sup
                .snapshot(Duration::from_secs(1))
                .await
                .unwrap()
                .children
                .iter()
                .any(|c| c.name == "beta" && c.restart_scheduled)
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }

            // Remove `alpha` (slot index 0), shifting `beta` from index 1 -> 0!
            assert!(sup.terminate_child("alpha", Duration::from_secs(1)).await.unwrap());

            // Advance mock clock past backoff -> `beta` MUST respawn cleanly!
            clock.advance(Duration::from_millis(100));
            while beta_spawns.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert_eq!(beta_spawns.load(Ordering::SeqCst), 2);
            let snap = sup.snapshot(Duration::from_secs(1)).await.unwrap();
            assert_eq!(snap.children.len(), 1);
            assert_eq!(snap.children[0].name, "beta");
            assert!(snap.children[0].current_addr.is_some());
            assert_eq!(snap.children[0].restart_count, 1);

            // 3. Verify `StopAll` stops children in reverse declaration order!
            let sup_rev = SupervisorHandle::start(
                &sys,
                SupervisorConfig::default()
                    .with_child(ChildSpec::new("first", RestartMode::Permanent, || {
                        ChildBActor
                    }))
                    .with_child(ChildSpec::new("second", RestartMode::Permanent, || {
                        ChildBActor
                    }))
                    .with_child(ChildSpec::new("third", RestartMode::Permanent, || {
                        ChildBActor
                    })),
            )
            .await
            .unwrap();
            let a1 = sup_rev
                .child_addr("first", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            let a2 = sup_rev
                .child_addr("second", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            let a3 = sup_rev
                .child_addr("third", Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            let stopped_order = sys
                .async_client()
                .mail(StopAllReq(()))
                .request(sup_rev.actor_ref(), Duration::from_secs(1))
                .await
                .unwrap();
            assert_eq!(stopped_order, vec![a3, a2, a1]);

            sup.shutdown(Duration::from_secs(2)).await.unwrap();
        });
        ts.shutdown().unwrap();
    }

    #[tokio::test]
    async fn r4_bug08_child_spec_with_options_monitors_immediate_on_start_failure() {
        struct FastFailOnFirstBootActor {
            boots: Arc<AtomicUsize>,
        }
        impl Actor for FastFailOnFirstBootActor {
            type Protocol = ChildAProto;

            async fn on_start(&mut self, _ctx: &mut Context<Self>) -> Result<(), ActorError> {
                let n = self.boots.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    return Err(ActorError::with_message(
                        ErrorCode::InvalidArgument,
                        "simulated instant boot failure before post-spawn monitor",
                    ));
                }
                Ok(())
            }
        }
        impl ChildAProtoHandler for FastFailOnFirstBootActor {
            fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: Ping) -> usize {
                100
            }
            fn handle_boom(&mut self, _ctx: &mut Context<Self>, _msg: Boom) {}
            fn handle_quit_clean(&mut self, ctx: &mut Context<Self>, _msg: QuitClean) {
                ctx.quit(ExitReason::Normal);
            }
        }

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let boots = Arc::new(AtomicUsize::new(0));
        let boots_cl = Arc::clone(&boots);

        let sup = SupervisorHandle::start(
            &sys,
            SupervisorConfig::new(
                SupervisionStrategy::OneForOne,
                RestartPolicy::new(3, Duration::from_secs(5), Duration::ZERO, Duration::ZERO),
            )
            .with_child(ChildSpec::with_options(
                "fast-fail-opt",
                RestartMode::Permanent,
                SpawnOptions {
                    mailbox_policy: Some(MailboxPolicy::BoundedRing(16)),
                    ..Default::default()
                },
                move || FastFailOnFirstBootActor {
                    boots: Arc::clone(&boots_cl),
                },
            )),
        )
        .await
        .unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while boots.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(
            boots.load(Ordering::SeqCst),
            2,
            "ChildSpec::with_options must atomically monitor child prior to scheduling on_start"
        );

        let child = sup
            .child_ref::<ChildAProto>("fast-fail-opt", Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let reply = sys
            .async_client()
            .mail(Ping)
            .request(&child, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(reply, 100);

        sup.shutdown(Duration::from_secs(2)).await.unwrap();
        sys.shutdown().await.unwrap();
    }
}
