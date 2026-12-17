# Common Pitfalls and Anti-Patterns

[← Previous: FAQ](FAQ.md) · [Documentation index](README.md)

This guide covers eleven common production mistakes when building concurrent and distributed systems with `rust-actor-framework` (`raf`). Each section explains the cause and contrasts incorrect and correct patterns.

## Pitfall 1: Calling `sync_request`, `ScopedActor`, or `block_on` Inside an Event Actor

- **Consequence**: On a current-thread Tokio runtime, blocking the only worker can deadlock the system. On a multi-thread runtime it occupies a core worker; enough concurrent blocking handlers can exhaust the worker pool. RAF includes debug-context assertions for accidental synchronous requests from event actors.

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Clone, Debug)]
struct SubQuery;
#[derive(Protocol, Clone, Debug)]
#[protocol(name = "pitfall.sub")]
enum SubProto {
    #[request(reply = u64)]
    Ask(SubQuery),
}

// Wrong: blocking an event actor's synchronous handler.
fn wrong_blocking_inside_handler(sub: &ActorRef<SubProto>) {
    // Debug builds can diagnose this; release builds can stall a Tokio worker.
    let _ = sync_request(sub, SubQuery, Duration::from_secs(1));
}

// Right: use an asynchronous request variant and native `.await`.
#[derive(Clone, Debug)]
struct TopQuery;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "pitfall.top")]
enum TopProto {
    #[request(reply = u64, async)]
    Query(TopQuery),
}

struct TopActor {
    sub: ActorRef<SubProto>,
}
impl Actor for TopActor { type Protocol = TopProto; }
impl TopProtoHandler for TopActor {
    async fn handle_query(&mut self, ctx: &mut Context<Self>, _msg: TopQuery) -> u64 {
        ctx.mail(SubQuery)
            .request(&self.sub, Duration::from_secs(1))
            .await
            .unwrap_or(0)
    }
}
```

## Pitfall 2: Strong Self-Timers Prevent Automatic Actor Collection

- **Consequence**: Delayed mail and `ctx.run_interval` can hold a strong `ActorRef` to the target. Repeated strong self-scheduling can keep that reference alive even after all external handles have been dropped, preventing `ExitReason::Unreachable` collection.

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "pitfall.timer")]
enum TickProto {
    Tick,
}

struct LeakyOrCleanActor;
impl Actor for LeakyOrCleanActor { type Protocol = TickProto; }
impl TickProtoHandler for LeakyOrCleanActor {
    fn handle_tick(&mut self, _ctx: &mut Context<Self>) {}
}

// Wrong: a strong self-timer can keep an otherwise unused actor alive.
fn wrong_self_timer(ctx: &Context<LeakyOrCleanActor>) {
    let _ = ctx
        .mail(TickProto::Tick)
        .delay(Duration::from_secs(1))
        .send(&ctx.self_ref());
}

// Right A: explicitly use a weak self reference for delayed self-mail.
fn right_self_timer(ctx: &Context<LeakyOrCleanActor>) {
    let _ = ctx
        .mail(TickProto::Tick)
        .delay(Duration::from_secs(1))
        .weak_self()
        .send(&ctx.self_ref());

    // Right B: use the built-in weak periodic callback and retain the returned
    // `Scheduled` handle when explicit cancellation is needed.
    let _ = ctx.run_interval_weak(Duration::from_secs(1), |_actor, _ctx| {
        // Periodic self-check or statistics refresh.
    });
}
```

## Pitfall 3: Sharing Mutable Private State Through `Arc<Mutex<State>>`

- **Consequence**: Sharing mutable state directly between actors gives up the single-owner state model, reintroduces lock contention and deadlock risks, and can block a scheduler if a mutex guard is held across `.await`. It also does not transparently translate to distributed deployment.

```rust,ignore
// Wrong: distributing Arc<Mutex<HashMap<...>>> to many actors for direct writes.
// struct BadActor { shared_map: Arc<std::sync::Mutex<HashMap<u64, String>>> }

// Right: assign ownership to one actor with an ordinary HashMap, or shard by
// key with `raf-patterns::ConsistentHashPool`. Other actors communicate through
// typed messages. Use `#[broadcast]` and Arc/borrowed views for read-only snapshots.
```

## Pitfall 4: Marking Ordinary High-Volume Traffic as `.urgent()`

- **Consequence**: The mailbox gives `High` priority over `Normal`. Continuous urgent traffic can starve normal messages. `batch_size` yields the actor to other Tokio tasks, but does not alternate into the actor's normal lane while urgent work remains.

```rust,ignore
// Wrong: marking a routine high-volume stream as urgent.
// ctx.mail(DataChunk(bytes)).urgent().send(&processor)?;

// Right: reserve `.urgent()` for genuinely time-sensitive control operations
// such as circuit breaking, urgent cancellation, or a critical configuration change.
```

## Pitfall 5: Assuming `AsyncClient::clone()` Multiplies Request Quotas

- **Consequence**: Cloning an `AsyncClient` is an inexpensive shared-reference operation. All clones of that client group share its response router and endpoint quota. Cloning does not create independent capacity.

```rust
use raf::prelude::*;

// Wrong: assuming many clones of one client provide independent pending quotas.
fn wrong_client_quota(sys: &ActorSystem) -> AsyncClient {
    sys.async_client()
}

// Right: size the configured quotas for expected concurrency or create separate
// clients for independently bounded application domains.
fn right_gateway_config() -> ActorSystemConfig {
    let mut cfg = ActorSystemConfig::default();
    cfg.max_user_pending_requests_per_endpoint = 16_384;
    cfg.max_system_pending_requests = 131_072;
    cfg
}
```

Exceeding the applicable quota returns `RequestError::TooManyPendingRequests`; it does not create additional capacity.

## Pitfall 6: Forgetting That Registries and Subscriptions Keep Strong References

- **Consequence**: `sys.register("cache", actor.clone())`, `sys.publish(...)`, and `multicaster.subscribe(actor.clone())` retain strong actor references. Dropping a local variable does not terminate an actor that is still registered, exported, or subscribed.

```rust,ignore
// Wrong: expecting a registered session to disappear after dropping the local handle.
// sys.register("temp_session_1", session_ref.clone())?;
// drop(session_ref); // The NameTable still owns a strong reference.

// Right: explicitly call `sys.unregister("temp_session_1")`,
// `multicaster.unsubscribe(addr)`, or the appropriate unpublish operation.
// An actor can also finish its work or idle timeout and call
// `ctx.quit(ExitReason::Normal)`.
```

## Pitfall 7: Flooding an Unbounded Mailbox Without Backpressure

- **Consequence**: `ActorSystemConfig::default_mailbox_capacity` defaults to `None`, selecting an unbounded strict-FIFO policy. A fast producer combined with a slow consumer can accumulate messages until memory is exhausted.

```rust,ignore
// Wrong: an unbounded producer sending into a slow I/O consumer without a limit.
// while let Some(line) = fast_reader.next_line().await? {
//     client.mail(Ingest(line)).send(&slow_db_actor)?;
// }

// Right A: configure a bounded mailbox and propagate pressure with
// `.send_async(&slow_db_actor).await` or a bounded timeout.
// Right B: for a Stream source, use `ctx.consume_stream(stream, 64, ...)`
// so credits determine how far the producer can run ahead.
```

## Pitfall 8: Indefinitely Blocking I/O Prevents Timely `BlockingActor` Shutdown

- **Consequence**: RAF cannot preempt an OS-blocking system call. If a blocking actor is stuck in an external read without a timeout, `Kill` cannot interrupt that call, and shutdown can reach its configured deadline with `ShutdownError::Timeout { .. }`.

```rust,ignore
// Wrong: an indefinite external blocking read that never returns to the actor
// loop or checks the system shutdown state.

// Right: configure an appropriate external read timeout, periodically return to
// `ctx.receive_timeout(...)`, and check `ctx.system().is_shutting_down()` so the
// `run` loop can exit gracefully.
```

## Pitfall 9: Inlining a Large Cold Variant into a Hot Protocol Enum

- **Consequence**: A Rust enum is sized for its largest variant. A multi-KiB initialization variant can enlarge every tiny hot message, increasing copying and reducing cache locality.

```rust
use raf::prelude::*;

// Wrong: putting a large array directly into an enum variant. The default
// `max_inline_size` guard is intended to reject excessive inline growth.
// enum BadProto { FastTick(u64), LoadHugeTable([u8; 4096]) }

// Right: keep the compile-time guard enabled and put a large cold value behind
// `Box<T>`, `Arc<T>`, or `bytes::Bytes`.
#[derive(Protocol, Clone, Debug)]
#[protocol(name = "pitfall.slim_enum", max_inline_size = 64)]
enum GoodProto {
    FastTick(u64),
    LoadHugeTable(std::sync::Arc<[u8; 4096]>),
}
```

## Pitfall 10: Moving `&mut Context<Self>` into a Detached Task

- **Consequence**: The context is tied to the actor's current execution and does not satisfy a detached task's `'static` ownership requirements. The compiler rejects this escape.

```rust,ignore
// Wrong: attempting `ctx.spawn_detached(async move { ctx.mail(...) })` with a
// borrowed context does not compile.

// Right: use one of these ownership-safe paths:
// 1. Prefer `ctx.pipe_to_self(async move { ... }, |res| MyProto::TaskDone(res))`.
// 2. Clone an owned target reference and use `anon_mail(msg).send(&target_ref)`
//    for a one-way notification to another actor.
// 3. Move a deferred `ResponsePromise<R>` into the task and call
//    `promise.deliver(val)` after asynchronous completion.
```

## Pitfall 11: Treating `NodeDown` / `RemoteLinkUnreachable` as Proof of Non-Execution or Process Death

- **Consequence**: A network partition or heartbeat timeout can produce `NodeDown` and `RequestError::RemoteLinkUnreachable` while the remote process is still running. It may already have performed the requested mutation. Blindly retrying a non-idempotent operation can duplicate it. An old remote proxy is also sealed by incarnation metadata and does not automatically become valid when the network recovers.

```rust,ignore
// Wrong: retrying a non-idempotent payment without a request identity, or
// repeatedly sending through the old failed proxy.

// Right:
// 1. Give cross-node mutations a client-generated idempotency key.
// 2. After `Down` / `NodeDown`, discard the stale proxy, reconnect with
//    `sys.connect_with_retry(...)`, and obtain a fresh reference through
//    `sys.remote_lookup(...)` before an idempotent retry or state reconciliation.
// 3. Use leases and fencing tokens when external resource ownership is involved.
```
