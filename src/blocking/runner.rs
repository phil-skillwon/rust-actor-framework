//! Dedicated OS-thread launcher and unified 6-step exit runner for
//! [`BlockingActor`].

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

use tokio::sync::oneshot;

use crate::actor::ActorRef;
use crate::blocking::{BlockingActor, BlockingCtx};
use crate::config::{BlockingOptions, MailboxPolicy};
use crate::error::{ActorError, ErrorCode, ExitReason, PanicError, SpawnFailed};
use crate::id::ActorAddr;
use crate::mailbox::WakeSlot;
use crate::protocol::Protocol;
use crate::runtime::ActorSystem;
use crate::runtime::control_block::HostAnchor;
use crate::runtime::system::{ActiveActorEntry, ActorKind};

/// Spawns a dedicated OS-thread [`BlockingActor`] via `std::thread::Builder`.
pub(crate) fn spawn_blocking_actor<A: BlockingActor>(
    system: &ActorSystem,
    actor: A,
    opts: BlockingOptions,
    ready_tx: Option<oneshot::Sender<Result<(), SpawnFailed>>>,
) -> Result<ActorRef<A::Protocol>, ActorError> {
    opts.validate()?;
    let effective_policy = opts.mailbox_policy.unwrap_or(A::Protocol::MAILBOX_POLICY);
    effective_policy.validate()?;
    if system.is_shutting_down() {
        return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
    }
    system.register_protocol::<A::Protocol>()?;

    let addr = system.allocate_actor_addr();
    let capacity = match effective_policy {
        MailboxPolicy::BoundedRing(ring_cap) => {
            let cap = opts.mailbox_capacity.unwrap_or(ring_cap);
            MailboxPolicy::BoundedRing(cap).validate()?;
            Some(cap)
        }
        MailboxPolicy::StrictFifo | MailboxPolicy::UnorderedSharded => opts
            .mailbox_capacity
            .or(system.config().default_mailbox_capacity),
    };
    let (local_strong, anchor) = HostAnchor::<A::Protocol, ()>::allocate_for_system_with_policy(
        addr,
        capacity,
        effective_policy,
        WakeSlot::new_blocking(),
        (),
        system,
    );
    let weak_header = local_strong.weak_header();
    let actor_ref = ActorRef::from_local(local_strong);

    system.register_active_actor(
        addr,
        ActiveActorEntry::local(actor_ref.local_weak_header(), ActorKind::Blocking, false),
    )?;

    let thread_name = opts
        .thread_name
        .unwrap_or_else(|| format!("raf-blocking-{}", addr.actor_id.as_u64()));
    let sys_view = system.internal_view();

    system
        .endpoint_dir()
        .register_actor(addr.actor_id, actor_ref.local_weak_header());

    struct SpawnRollbackGuard<'a> {
        system: &'a ActorSystem,
        addr: ActorAddr,
        armed: bool,
    }
    impl Drop for SpawnRollbackGuard<'_> {
        fn drop(&mut self) {
            if self.armed {
                self.system.unregister_active_actor(self.addr);
            }
        }
    }

    let mut rollback = SpawnRollbackGuard {
        system,
        addr,
        armed: true,
    };

    let spawn_res = thread::Builder::new()
        .name(thread_name)
        .stack_size(opts.stack_size)
        .spawn(move || {
            run_blocking_actor_thread(addr, sys_view, anchor, weak_header, actor, ready_tx);
        });

    let join_handle = match spawn_res {
        Ok(h) => h,
        Err(io_err) => {
            drop(rollback);
            return Err(ActorError::with_message(
                ErrorCode::InvalidArgument,
                format!("failed to spawn blocking actor OS thread: {io_err}"),
            ));
        }
    };
    rollback.armed = false;
    system.register_blocking_join(addr, join_handle);

    Ok(actor_ref)
}

fn run_blocking_actor_thread<A: BlockingActor>(
    addr: ActorAddr,
    system: ActorSystem,
    anchor: HostAnchor<A::Protocol, ()>,
    weak_header: crate::runtime::control_block::LocalWeakHeader,
    actor: A,
    mut ready_tx: Option<oneshot::Sender<Result<(), SpawnFailed>>>,
) {
    let mut ctx = BlockingCtx::<A>::new(addr, anchor, weak_header, system.internal_view());
    let mut actor_slot = Some(actor);

    // ── Phase 1: Synchronous `on_start` on dedicated OS thread ───────────────
    let init_exit_reason: Option<ExitReason> =
        if let Some(early) = ctx.check_early_control_before_start() {
            Some(early)
        } else {
            let start_res = catch_unwind(AssertUnwindSafe(|| {
                actor_slot
                    .as_mut()
                    .expect("actor present in on_start")
                    .on_start(&mut ctx)
            }));
            match start_res {
                Err(payload) => {
                    crate::telemetry::record_actor_panic(A::Protocol::WIRE_NAME, "on_start");
                    Some(ExitReason::Panic(PanicError::from_panic_payload(&*payload)))
                }
                Ok(Err(err)) => Some(ExitReason::Failed(err)),
                Ok(Ok(())) => {
                    let early = ctx.check_early_control_before_start();
                    if matches!(early, Some(ExitReason::Kill)) {
                        early
                    } else {
                        ctx.peek_stop_reason().or(early)
                    }
                }
            }
        };

    if let Some(reason) = init_exit_reason {
        run_blocking_unified_exit(&mut actor_slot, &mut ctx, addr, reason.clone());
        drop(ctx);
        system.mark_blocking_thread_exiting(addr);
        system.unregister_active_actor(addr);
        if let Some(tx) = ready_tx.take() {
            let _ = tx.send(Err(SpawnFailed::new(reason)));
        }
        return;
    }

    // Initialization succeeded -> mark Running and wake `spawn_blocking_ready`!
    ctx.mark_running();
    if let Some(tx) = ready_tx.take() {
        let _ = tx.send(Ok(()));
    }

    // ── Phase 2: Blocking `run` loop ─────────────────────────────────────────
    let run_res = catch_unwind(AssertUnwindSafe(|| {
        actor_slot
            .as_mut()
            .expect("actor present in run")
            .run(&mut ctx);
    }));

    let exit_reason = match run_res {
        Err(payload) => {
            crate::telemetry::record_actor_panic(A::Protocol::WIRE_NAME, "handler");
            ExitReason::Panic(PanicError::from_panic_payload(&*payload))
        }
        Ok(()) => ctx.peek_stop_reason().unwrap_or(ExitReason::Normal),
    };

    // ── Phase 3: Unified 6-Step Exit Sequence ────────────────────────────────
    run_blocking_unified_exit(&mut actor_slot, &mut ctx, addr, exit_reason);
    drop(ctx);
    system.mark_blocking_thread_exiting(addr);
    system.unregister_active_actor(addr);
}

fn run_blocking_unified_exit<A: BlockingActor>(
    actor_slot: &mut Option<A>,
    ctx: &mut BlockingCtx<A>,
    addr: ActorAddr,
    reason: ExitReason,
) {
    // Steps 1 & 2: Close inbox + bounce queued requests + cancel waiting pending requests.
    ctx.begin_unified_exit(&reason);

    // Step 3: Invoke synchronous `on_exit(reason)` exactly once inside `catch_unwind`.
    let on_exit_reason = reason.clone();
    if let Some(ref mut actor) = *actor_slot
        && let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            actor.on_exit(ctx, on_exit_reason);
        }))
    {
        crate::telemetry::record_actor_panic(A::Protocol::WIRE_NAME, "on_exit");
        let panic_err = PanicError::from_panic_payload(&*payload);
        log::error!("blocking actor {addr} panicked inside on_exit({reason}): {panic_err}");
    }

    // Steps 4 & 5: Clean up attachments and fan out Down/Exit/on_terminate notifications.
    ctx.finish_termination_fanout(&reason);

    // Step 6: Drop `A` on this dedicated OS thread inside `catch_unwind`.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
        let _ = actor_slot.take();
    })) {
        crate::telemetry::record_actor_panic(A::Protocol::WIRE_NAME, "drop");
        let panic_err = PanicError::from_panic_payload(&*payload);
        log::error!("blocking actor {addr} panicked inside Drop: {panic_err}");
    }
}
