#![forbid(unsafe_code)]

//! Actor lifecycle hooks, symmetric `Link`, unidirectional `Monitor`, local
//! `NameTable` (`register` / `lookup`), and narrowed `Recipient<M>`
//! (`examples/basics/08_lifecycle_link_monitor.rs`).
//!
//! Demonstrates:
//! - `on_start`, `on_watched_down`, `on_linked_down` (custom trap-exit override),
//!   and `on_exit`.
//! - `ctx.spawn_linked` + `ctx.spawn_monitored` + `SpawnOptions`.
//! - Registering a named service via `sys.register("supervisor", ...)` and
//!   resolving it with `sys.lookup::<SupervisorProto>("supervisor")`.
//! - Projecting a zero-allocation `Recipient<AuditEvent>` to decouple protocols.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_08_lifecycle_link_monitor
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct AuditEvent(String);

#[derive(Clone, Debug)]
struct GetAuditLog;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.lifecycle.audit")]
enum AuditProto {
    Record(AuditEvent),
    #[request(reply = Vec<String>)]
    Snapshot(GetAuditLog),
}

struct AuditActor {
    entries: Vec<String>,
}

impl AuditActor {
    #[inline]
    const fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl Actor for AuditActor {
    type Protocol = AuditProto;
}

impl AuditProtoHandler for AuditActor {
    fn handle_record(&mut self, _ctx: &mut Context<Self>, ev: AuditEvent) {
        self.entries.push(ev.0);
    }

    fn handle_snapshot(&mut self, _ctx: &mut Context<Self>, _req: GetAuditLog) -> Vec<String> {
        self.entries.clone()
    }
}

#[derive(Clone, Debug)]
struct TriggerFailure;

#[derive(Clone, Debug)]
struct FinishCleanly;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.lifecycle.worker")]
enum WorkerProto {
    Fail(TriggerFailure),
    Finish(FinishCleanly),
}

struct WorkerConfig {
    label: &'static str,
}

struct WorkerActor {
    label: &'static str,
}

impl WorkerActor {
    #[inline]
    const fn new(cfg: WorkerConfig) -> Self {
        Self { label: cfg.label }
    }
}

impl Actor for WorkerActor {
    type Protocol = WorkerProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!("[worker:{}] on_exit({reason:?})", self.label);
    }
}

impl WorkerProtoHandler for WorkerActor {
    fn handle_fail(&mut self, ctx: &mut Context<Self>, _msg: TriggerFailure) {
        ctx.quit(ExitReason::Failed(ActorError::with_message(
            ErrorCode::InvalidArgument,
            "simulated worker fault",
        )));
    }

    fn handle_finish(&mut self, ctx: &mut Context<Self>, _msg: FinishCleanly) {
        ctx.quit(ExitReason::Normal);
    }
}

#[derive(Clone, Debug)]
struct RunScenario;

#[derive(Clone, Debug)]
struct QueryEvents;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.lifecycle.supervisor")]
enum SupervisorProto {
    Run(RunScenario),
    #[request(reply = (usize, usize))]
    Stats(QueryEvents),
}

struct SupervisorConfig {
    audit_sink: Recipient<AuditEvent>,
}

struct SupervisorActor {
    audit_sink: Recipient<AuditEvent>,
    linked_exits: usize,
    watched_downs: usize,
}

impl SupervisorActor {
    #[inline]
    fn new(cfg: SupervisorConfig) -> Self {
        Self {
            audit_sink: cfg.audit_sink,
            linked_exits: 0,
            watched_downs: 0,
        }
    }
}

impl Actor for SupervisorActor {
    type Protocol = SupervisorProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        ctx.mail(AuditEvent("supervisor:started".to_owned()))
            .send(&self.audit_sink)
            .expect("emit audit");
        Ok(())
    }

    // Override `on_linked_down` to trap abnormal linked exits instead of cascading!
    fn on_linked_down(&mut self, ctx: &mut Context<Self>, exit: Exit) {
        self.linked_exits += 1;
        println!(
            "[supervisor] trapped linked exit from {}: {}",
            exit.source, exit.reason
        );
        let _ = ctx
            .mail(AuditEvent(format!(
                "linked_exit:{}",
                exit.reason.is_abnormal()
            )))
            .send(&self.audit_sink);
    }

    fn on_watched_down(&mut self, ctx: &mut Context<Self>, down: Down) {
        self.watched_downs += 1;
        println!(
            "[supervisor] observed monitored Down {:?} from {}: {}",
            down.monitor_id, down.source, down.reason
        );
        let _ = ctx
            .mail(AuditEvent(format!("watched_down:{}", down.reason)))
            .send(&self.audit_sink);
    }
}

impl SupervisorProtoHandler for SupervisorActor {
    fn handle_run(&mut self, ctx: &mut Context<Self>, _msg: RunScenario) {
        let linked = ctx
            .spawn_linked(WorkerActor::new(WorkerConfig { label: "linked-A" }))
            .expect("spawn_linked");
        let (monitored, _mon_id) = ctx
            .spawn_monitored(WorkerActor::new(WorkerConfig {
                label: "monitored-B",
            }))
            .expect("spawn_monitored");
        let killed = ctx
            .spawn_with_options(
                WorkerActor::new(WorkerConfig { label: "killed-C" }),
                SpawnOptions::new().capacity(16),
            )
            .expect("spawn_with_options");
        let _kill_mon = ctx.monitor(&killed);

        ctx.mail(TriggerFailure).send(&linked).unwrap();
        ctx.mail(FinishCleanly).send(&monitored).unwrap();
        killed.kill();
    }

    fn handle_stats(&mut self, _ctx: &mut Context<Self>, _req: QueryEvents) -> (usize, usize) {
        (self.linked_exits, self.watched_downs)
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let audit = sys
        .spawn_ready(AuditActor::new())
        .await
        .expect("spawn AuditActor");
    let sup = sys
        .spawn_ready(SupervisorActor::new(SupervisorConfig {
            audit_sink: audit.recipient::<AuditEvent>(),
        }))
        .await
        .expect("spawn SupervisorActor");

    // Register in local `NameTable` and look up by typed protocol!
    sys.register("main_supervisor", sup).expect("register name");
    let looked_up = sys
        .lookup::<SupervisorProto>("main_supervisor")
        .expect("type check ok")
        .expect("entry exists");

    let client = sys.async_client();
    client.mail(RunScenario).send(&looked_up).unwrap();

    // Poll briefly until all 3 child terminations arrive at supervisor.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let (linked_exits, watched_downs) = client
            .mail(QueryEvents)
            .request(&looked_up, Duration::from_secs(2))
            .await
            .unwrap();
        if linked_exits == 1 && watched_downs == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "child exits timed out"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let logs = client
        .mail(GetAuditLog)
        .request(&audit, Duration::from_secs(2))
        .await
        .unwrap();
    println!("[main] audit log ({} entries): {logs:?}", logs.len());
    assert_eq!(logs.len(), 4);

    sys.unregister("main_supervisor").unwrap();
    sys.shutdown().await.expect("graceful shutdown");
}
