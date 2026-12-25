# 04. Messaging and Requests

[← Previous: 03. Actors and lifecycle](03-actors-and-lifecycle.md) · [Documentation index](README.md) · [Next: 05. Serialization and codecs →](05-serialization-and-codecs.md)

RAF unifies one-way messaging, typed request-response, delayed delivery, cross-protocol delegation, multi-target fan-out, zero-copy broadcast, and backpressured stream consumption behind consistent builder APIs.

## 1. Five `MailBuilder` Entry Points, Priorities, and Timed Delivery

Sending syntax is consistent across execution contexts:

| Entry point | Builder | Sender identity | Operations |
|---|---|---|---|
| `ctx.mail(msg)` | `MailBuilder<'c, M>` | `Some(ctx.self_addr())` | `.urgent()`, `.delay(d)` / `.at(tp)`, `.send()`, `.send_async()`, `.send_timeout()`, `.request()`, `.fan_out_request()` |
| `client.mail(msg)` | `ClientMailBuilder<'a, M>` | `Some(client.addr())` | Equivalent operations with asynchronous `.request().await` and `.fan_out_request()` |
| `bctx.mail(msg)` | `BlockingMailBuilder<'c, M>` | `Some(bctx.self_addr())` | Equivalent operations with blocking `BlockingRequestHandle::receive()` and `BlockingFanOutRequest` |
| `scoped.mail(msg)` | `BlockingMailBuilder<'c, M>` | `Some(scoped.addr())` | Equivalent operations using the external caller's thread, without a background task |
| `anon_mail(msg)` | `AnonMailBuilder<M>` | `None` | One-way `.urgent()`, `.delay(&sys, d)` / `.at(&sys, tp)`, `.send()`, `.send_async()`, and `.send_timeout()`, including use from detached tasks without an actor context |

### Priority and Timer Keepalive Semantics

- **`.urgent()`**: Promotes a message to `Priority::High`, ahead of ordinary traffic. A request's response inherits the same priority.
- **`.delay(dur)` / `.at(instant)`**: Schedules delivery through `ShardedWheelClock` and returns a `Scheduled` handle that can be cancelled. By default, delayed delivery retains the necessary strong sender/receiver keepalive references. **For periodic messages to self, use `.weak_self()` or `ctx.run_interval_weak(period, |actor, ctx| ...)`** when the timer must not prevent `ExitReason::Unreachable` collection.

## 2. Non-Escaping `RequestFuture<'c, R>`, `ResponsePromise<R>`, and `delegate`

### 2.1 Why `RequestFuture<'c, R>` Borrows `&'c Context<Self>`

Inside an event actor, `ctx.mail(req).request(&target, timeout)` returns `RequestFuture<'c, R>`. Its context lifetime prevents it from escaping into `tokio::spawn` and outliving the actor's local pending table. `trybuild` compile-fail tests enforce this restriction.

This design allows the actor's local `PendingTable` to use a single-owner fast path without cross-thread mutexes. To run an independent background operation and return its result to the actor, use `ctx.pipe_to_self(fut, |res| MyProto::SubTaskDone(res))` instead of moving the request future into a detached task.

### 2.2 Deferred Replies and Cross-Protocol Delegation

When a target cannot reply before returning from its handler—for example, because it must forward work or wait for an external callback—mark the variant with `deferred`. The macro injects a `ResponsePromise<R>` as the handler's final argument:

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Clone, Debug)]
struct CalcJob(i64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "msg.worker")]
enum WorkerProto {
    #[request(reply = i64)]
    Exec(CalcJob),
}

#[derive(Clone, Debug)]
struct GatewayReq(i64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "msg.gateway")]
enum GatewayProto {
    /// `deferred` injects `ResponsePromise<i64>` for forwarding or delayed work.
    #[request(reply = i64, deferred)]
    Route(GatewayReq),
}

struct GatewayActor {
    worker: ActorRef<WorkerProto>,
}

impl Actor for GatewayActor { type Protocol = GatewayProto; }

impl GatewayProtoHandler for GatewayActor {
    fn handle_route(
        &mut self,
        _ctx: &mut Context<Self>,
        req: GatewayReq,
        promise: ResponsePromise<i64>,
    ) {
        // The worker's reply goes directly to the original requester.
        if let Err(_send_err) = promise.delegate(&self.worker, CalcJob(req.0 * 2)) {
            // A failed delegate has already bounced the appropriate request error.
        }
    }
}
```

> **Safety net**: `ResponsePromise<R>` has drop protection. If the handler returns without calling `promise.deliver(val)`, `promise.fail(err)`, or `promise.delegate(...)`, dropping the promise returns `RequestError::BrokenPromise` to the original requester.

### 2.3 Request Timeouts: `Duration`, `Timeout::Infinite`, and `TIMEOUT_INFINITE`

Request APIs such as `.request(&target, timeout)`, `sync_request(&target, req, timeout)`, and `.fan_out_request(&targets, timeout)` accept `impl Into<Timeout>`:

- **Finite timeout**: Pass a `Duration`, such as `Duration::from_secs(5)`, converted through `From<Duration>`.
- **Infinite timeout**: Use either `Timeout::Infinite` or the equivalent `TIMEOUT_INFINITE` constant exported by `raf::prelude::*`.

Infinite timeout does not bypass lifecycle failure handling. Target termination returns `RequestError::ReceiverDown`; a dropped deferred promise returns `RequestError::BrokenPromise`; cancelling the future releases its slot. Infinite-timeout requests still consume endpoint and system-wide pending-request quotas. See `examples/basics/11_infinite_timeout.rs`.

## 3. Multi-Target Fan-Out with `select_all` and `select_any`

`fan_out_request` concurrently queries homogeneous `ActorRef<P>` targets or heterogeneous narrowed `RequestRecipient<Req, Reply>` handles. It supports asynchronous and blocking endpoints through `AsyncFanOutRequest` and `BlockingFanOutRequest`.

- **`.select_all()`**: Returns responses in target order as `Result<Vec<R>, RequestError>`. The first error fails the operation and cancels the remaining slots and timers.
- **`.select_any()`**: Returns the first successful `Ok(R)` and cancels the remaining requests. If every target fails, it returns an error from the completed set.

```rust
use std::time::Duration;
use raf::prelude::*;

async fn query_replicas<P, M>(
    client: &AsyncClient,
    replicas: &[ActorRef<P>],
    query: M,
) -> Result<M::Reply, RequestError>
where
    P: Protocol,
    M: RequestMessage<P> + Clone,
{
    // The first successful reply wins; all other pending slots are cancelled.
    client
        .mail(query)
        .fan_out_request(replicas, Duration::from_millis(200))
        .select_any()
        .await
}
```

See `examples/concurrency/01_fan_out_select.rs`.

## 4. Narrowed Handles: `Recipient<M>` and `RequestRecipient<Req, Reply>`

When actors with different protocols accept the same message type, such as `MetricsTick` or `HealthCheck`, they do not need to share a large protocol enum or use dynamic message typing:

```rust
let r: Recipient<MetricsTick> = actor_a.recipient();
let rr: RequestRecipient<HealthCheck, bool> = actor_b.request_recipient();
```

Weak variants `WeakRecipient<M>` and `WeakRequestRecipient<Req, Reply>` are also available. Narrowing uses control-block pointers and compile-time static dispatch tables without allocating. These handles work with `.send(&r)`, `.request(&rr, timeout)`, and `.fan_out_request(&recipients, timeout)`.

## 5. Zero-`Clone` Broadcast with `Multicaster<P>` and `BroadcastActor<P>`

For market-data distribution or configuration push, deep-copying a `1 KiB` payload for every subscriber wastes memory bandwidth. RAF provides shared broadcast payloads:

1. Mark a variant with `#[broadcast]`, for example `#[broadcast] MarketSnapshot(OrderBook)`.
2. An event actor receives a read-only borrowed `&OrderBook` in `fn handle_market_snapshot(&mut self, ctx: &mut Context<Self>, msg: &OrderBook)`. A `BlockingActor` receives `Shared<OrderBook>`, which implements `Deref<Target = OrderBook>` without an additional boxed copy.
3. Choose a distribution topology:
   - **`Multicaster<P>`**: Embedded in a publisher actor, with subscription management, `push_msg_from(ctx, msg)`, and `BroadcastReport { accepted, mailbox_full, closed, encode_failed }`. Remote subscribers can share a single encoded payload through segmented, vectored writes.
   - **`BroadcastActor<P>`**: A standalone topic actor accepting `BroadcastMessage::Subscribe(member)`, `Unsubscribe(addr)`, and `BroadcastMessage::publish_msg(payload)`.

> **Lifecycle note**: Multicast subscriptions hold strong `ActorRef<P>` references. Terminated subscribers are removed through lifecycle hooks or later pushes, but an idle live subscriber remains referenced. Call `unsubscribe(addr)` or have the subscriber call `ctx.quit(ExitReason::Normal)` when it should terminate.

## 6. Explicit Backpressure and `Context::consume_stream`

- **Bounded mailbox backpressure**:
  - `.send(&target)` returns immediately, including `Err(SendError::MailboxFull)` when full.
  - `.send_async(&target).await` waits for capacity.
  - `.send_timeout(&target, dur).await` bounds that wait and preserves cancellation cleanup.
- **Demand-driven stream consumption**: Instead of pulling an external `futures_core::Stream` in an unbounded loop and flooding the mailbox, use:

  ```rust,ignore
  ctx.consume_stream(
      stream,
      batch_credits,
      |item| MyProto::Item(item),
      || Some(MyProto::Eof),
  );
  ```

  The actor requests more elements as earlier credits are consumed, keeping memory proportional to `O(batch_credits)` even with a slow consumer.

See `examples/concurrency/02_backpressure_send_async.rs` and `examples/concurrency/04_consume_stream.rs`.
