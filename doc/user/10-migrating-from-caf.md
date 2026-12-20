# 10. Migrating from C++ CAF

[← Previous: 09. Performance profiling and tuning](09-performance-and-tuning.md) · [Documentation index](README.md) · [Next: FAQ →](FAQ.md)

`rust-actor-framework` (`raf`) draws on the actor model and lifecycle semantics of the [C++ Actor Framework (CAF)](https://github.com/actor-framework/actor-framework), while adapting them to Rust 2024 ownership, borrowing, and native asynchronous trait functions.

> **Compatibility**: RAF does not aim for binary wire compatibility or C++ FFI compatibility with CAF. This guide helps engineers familiar with CAF build a conceptual mapping to idiomatic Rust RAF.

## 1. Core Concepts and API Mapping

| C++ CAF concept / API | RAF (`v0.3.0`) equivalent | Important differences |
|---|---|---|
| `caf::actor_system_config` + `CAF_MAIN` | `ActorSystemConfig` + `ActorSystem::new(cfg)` / `with_handle` | No global macro takes over `main`; optional `serde-config` supports application-selected TOML/JSON loaders |
| `caf::typed_actor<result<R>(A, B), ...>` | `#[derive(Protocol)] enum MyProto` + `ActorRef<MyProto>` | Generates the protocol handler trait and message marker traits at compile time |
| Dynamically typed `caf::event_based_actor` | Static `Protocol` + `Recipient<M>` | Avoids runtime type matching; heterogeneous typed sending uses narrowed handles |
| `strong_actor_ptr` / weak actor pointers | `ActorRef<P>` / `actor_ref.downgrade() -> WeakActorRef<P>` | Merged control-block reference counting; losing the last strong reference can trigger `ExitReason::Unreachable` |
| `caf::stateful_actor<State>` | `struct MyActor { ... }` + `MyActor::new(cfg: MyActorConfig)` | The actor struct directly owns its state within its control-block storage |
| `become(...)` / `unbecome()` + `skip()` | Rust `enum` state field + `Stash<P>` | Explicit compile-time state transitions and ordered replay without dynamically allocated behavior closures |
| `self->mail(msg).send(dst)` / `.urgent()` | `ctx.mail(msg).send(&dst)` / `.urgent().send(&dst)` | Similar fluent API, plus bounded-mailbox `.send_async(&dst).await` |
| `self->mail(msg).delay(d).send(dst)` | `ctx.mail(msg).delay(d).send(&dst)` with optional `.weak_self()` | Uses `ShardedWheelClock` and returns a cancellable `Scheduled` handle |
| `self->set_idle_handler(...)` | `ctx.set_idle_timeout(d, IdleRefMode::Weak, IdleRepeat::Once, fn)` | Activity generations avoid resetting a timer for every incoming message |
| `.request(dst, t).then(...)` / `caf::infinite` | `.request(&dst, t).await`, with `Timeout::Infinite` or `TIMEOUT_INFINITE` | Native `.await` with `SlotGen64` correlation and no re-entry into `&mut self` |
| `make_response_promise<R>()` / `delegate` | `#[request(reply = R, deferred)]` injecting `ResponsePromise<R>` and `.delegate(&worker, msg2)` | Dropping an unanswered promise returns `BrokenPromise` |
| Fan-out request policies | `.fan_out_request(&xs, t).select_all().await` / `.select_any().await` | Supports asynchronous and blocking endpoints with coordinated cancellation |
| `caf::blocking_actor` receive loop | `BlockingActor` + `BlockingCtx::receive` / `receive_timeout` | Dedicated OS thread with 2 MiB default stack and generated `<Proto>BlockingMessage` values |
| `caf::scoped_actor` | `ScopedActor` (`sys.scoped()`) / `raf::sync_request(&who, msg, t)` | Synchronous external endpoint; `sys.async_client()` provides the asynchronous counterpart |
| `actor_companion` / GUI bridges | `ActorCompanion<P>` (`sys.spawn_companion::<P>(cap)`) | Drives external GUI loops or Tokio `LocalSet` hosts with `!Send` state |
| `monitor` / `link_to` | `ctx.monitor`, `ctx.link`, `spawn_monitored`, and `spawn_linked` | `raf-supervise` adds automatic restart policies and supervision trees |
| `system.registry().put(name, hdl)` | `sys.register(name, actor_ref)` / `sys.lookup::<P>(name)` | Strongly typed local names with protocol identity checks |
| CAF groups / broadcast publication | `#[broadcast]` + `Multicaster<P>` / `BroadcastActor<P>` | Borrowed local payloads and shared encoded remote payloads |
| `inspect(...)` serialization | `#[derive(WireCodec)]` (`raf_binary`), native wincode schemas, or Serde derives with `wincode_serde` | No global type-ID registration macro; typed actor references are serializable when exported |
| `middleman::publish` / `remote_actor` / `remote_spawn` | `publish`, `publish_named`, `remote_actor`, `remote_lookup`, and `remote_spawn` | Private-by-default exports, DNS, mTLS, opt-in multi-hop routing, and version negotiation |
| `caf::io::broker` | `raf::io::{TcpServer, TcpClient, UdpEndpoint}` | Safe Rust, declarative `ReadPolicy`, and `ReadControlHandle` backpressure |
| `caf::flow::observable` + buffers | `Context::consume_stream` + `raf-flow` | Wait-free SPSC buffering and demand-driven batch credits |
| CAF deterministic tests | `TestActorHarness<A>` + `TestSystem` / `MockClock` / `Probe<P>` | Single-step state inspection and multi-actor virtual-time testing |

## 2. Two Important Migration Patterns

### 2.1 Replace `become` / `skip` with `enum + Stash<P>`

A CAF session might stash commands until authentication completes and then call `become(authenticated_behavior)`. RAF makes the same state machine explicit with a Rust enum and bounded stash:

```rust
use raf::prelude::*;

#[derive(Clone, Debug)]
struct Auth { token: String }
#[derive(Clone, Debug)]
struct Command { payload: String }

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "mig.session")]
enum SessionProto {
    Auth(Auth),
    Exec(Command),
}

enum Phase {
    Unauthenticated,
    Active,
}

struct SessionActor {
    phase: Phase,
    stash: Stash<SessionProto>,
    executed: usize,
}

impl Actor for SessionActor { type Protocol = SessionProto; }

impl SessionProtoHandler for SessionActor {
    fn handle_auth(&mut self, ctx: &mut Context<Self>, msg: Auth) {
        if matches!(self.phase, Phase::Unauthenticated) && msg.token == "secret" {
            self.phase = Phase::Active;
            // Replay deferred commands in their original arrival order.
            self.stash.unstash_all(ctx);
        }
    }

    fn handle_exec(&mut self, ctx: &mut Context<Self>, msg: Command) {
        match self.phase {
            Phase::Unauthenticated => {
                // A full stash returns `StashFullError` for explicit handling.
                let _ = self.stash.push(ctx, msg);
            }
            Phase::Active => {
                let _ = &msg.payload;
                self.executed += 1;
            }
        }
    }
}
```

### 2.2 Replace `.request().then(...)` with `.await` or `pipe_to_self`

CAF request continuations can either suspend the current behavior or allow interleaved work. RAF makes the choice explicit:

1. **Serialize this actor behind the child request**:

   Use an asynchronous variant and await directly. Ordinary business messages do not re-enter the actor while it waits; responses and fatal control signals still receive their dedicated handling.

   ```rust,ignore
   let reply = ctx
       .mail(SubQuery)
       .request(&self.worker, Duration::from_secs(2))
       .await?;
   ```

2. **Run an independent operation while this actor continues processing messages**:

   Use `AsyncClient` and `pipe_to_self` to turn the background result into a normal protocol message:

   ```rust,ignore
   let client = ctx.system().async_client();
   let worker = self.worker.clone();
   ctx.pipe_to_self(
       async move {
           client.mail(SubQuery).request(&worker, Duration::from_secs(2)).await
       },
       |res| MyProto::OnWorkerResult(res),
   );
   ```

Do not capture a borrowed actor context in a `'static` detached task. Clone an owned `ActorRef`, move a deferred `ResponsePromise`, or use `pipe_to_self` so ownership and cancellation remain explicit.
