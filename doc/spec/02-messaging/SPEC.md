# Messaging and Request-Response Specification

[Specification index](../README.md)

## 1. Static Protocol Model

Each actor binds one static protocol type:

```rust,ignore
#[derive(Protocol)]
enum CalculatorProtocol {
    Add(Add),
    Get(Get),
    Reset,
}
```

- `ActorRef<P>` restricts messages at compile time.
- The mailbox stores the protocol value without a `Box<dyn Any>` per message.
- The macro generates per-variant `handle_*` methods and their dispatch implementation.
- Request replies are associated with each concrete request type through `RequestMessage<P>`; no universal dynamically typed reply enum is required.
- Heterogeneous actors that accept a common message can expose `Recipient<M>` or `RequestRecipient<Req, Reply>` narrowed handles.

### Variant Forms

- A request variant uses `#[request(reply = R)]` and wraps one concrete request struct: `Variant(RequestStruct)`.
- A fieldless request is represented by a unit struct such as `struct Get;`.
- Reusing one request struct for multiple request variants in the same protocol is rejected.
- A request message does not implement the one-way marker, so accidentally calling `.send()` on it fails at compile time.
- One-way variants can wrap a message struct or use a unit/inline protocol variant.
- `#[broadcast]` is restricted to one-way broadcast variants and is mutually exclusive with `#[request]`.

## 2. Owned and Shared Payloads

The logical payload representation supports:

```rust,ignore
pub enum Payload<M> {
    Owned(M),
    Shared(Arc<M>),
}
```

- Ordinary unicast uses `Owned(M)` and moves the value without requiring `Clone`.
- Broadcast creates a shared payload once and gives members read-only access.
- An event actor's broadcast handler receives `&Inner`.
- A blocking actor receives `Shared<Inner>` with `Deref<Target = Inner>`.
- Handlers that require exclusive ownership must explicitly copy or construct the fields they need.
- Remote broadcast can reuse one encoded payload across multiple outbound connections.

## 3. Envelope and Origin Metadata

An envelope logically tracks:

```text
sender: Option<ActorAddr>
reply_to: optional response route
message_id: optional request/response correlation identity
kind: one-way, request, response, action, or lifecycle event
priority: High | Normal
origin: direct or multicast broadcaster metadata
payload
```

Rules:

- Sender and response route are separate runtime-managed fields.
- `ctx.mail(msg)` uses the current actor as sender.
- `anon_mail(msg)` uses `None`.
- A response is matched to its request by `MessageId` and the expected remote peer/incarnation when applicable.
- Delegation preserves the original sender, response route, and correlation identity.
- A new unrelated message does not inherit the previously handled message's sender.
- `ctx.sender()` returns `Option<ActorAddr>`.
- `ctx.broadcaster()` distinguishes the fan-out publisher from the original sender.

## 4. Mail Builder API

The canonical send and request API is:

```rust,ignore
ctx.mail(msg).send(&target)?;
ctx.mail(msg).request(&target, timeout).await?;
anon_mail(msg).send(&target)?;
```

`ActorRef` deliberately has no competing `.tell()` or `.request()` method aliases. The builder carries the sender, response route, priority, timer, and pending-request context without task-local implicit clients.

### Entry Points

- `ctx.mail(msg)` in an event actor.
- `blocking_ctx.mail(msg)` in a blocking actor.
- `client.mail(msg)` through an asynchronous client.
- `scoped.mail(msg)` through a synchronous scoped endpoint.
- `anon_mail(msg)` for one-way traffic without a sender context, including detached tasks.

### Options and Result Forms

- `.urgent()` selects `High` priority.
- `.delay(duration)` / `.at(deadline)` selects timed delivery.
- `.weak_receiver()` / `.weak_self()` adjust timer keepalive on supported timed paths.
- `.send()` returns `Result<(), SendError>` for immediate delivery or a cancellable `Scheduled` result for delayed delivery.
- `.send_async()` waits for bounded capacity.
- `.send_timeout()` applies a deadline to that wait.
- Actor `.request()` returns `RequestFuture<'c, R>` and does not escape the actor context.
- `AsyncClient` returns an owned `ClientRequestFuture<R>`.
- Blocking endpoints return `BlockingRequestHandle<'c, R>`, whose `.receive()` waits for the typed result.
- `.fan_out_request()` creates asynchronous or blocking fan-out coordination.

`sync_request(&target, msg, timeout)` remains a low-frequency synchronous convenience function because it explicitly creates the necessary scoped endpoint.

### Error Types

`SendError` covers:

- `ActorStopped`
- `MailboxFull`
- `WriteQueueFull`
- `ProxyUnreachable`
- `ActorUnpublished`
- `NoRouteToReceivingNode`
- `SystemShutdown`

`RequestError` covers:

- `Timeout`
- `ReceiverDown`
- `BrokenPromise`
- `TooManyPendingRequests`
- `MailboxFull`
- `WriteQueueFull`
- `RemoteLinkUnreachable`
- `ActorUnpublished`
- `NoRouteToReceivingNode`
- `SystemShutdown`
- `Failed(ActorError)`

A domain error can be represented directly as `#[request(reply = Result<T, DomainError>)]`. `RequestError::Failed(ActorError)` is reserved for structured promise failure and framework-level request rejection.

Discarded one-way messages use trace-level dead-letter diagnostics; the core does not create a separate durable dead-letter queue.

## 5. Protocol Macros and Spawn Arguments

### Protocol Metadata

- `name` defaults from the crate/module/type path. Public remote protocols should use an explicit stable name because renaming any default component changes its identity.
- `version` defaults to `1`.
- `codec` defaults to `wincode_serde`. Select `raf_binary` for the handwritten codec or `wincode` for native schemas.
- `#[variant(id = N)]` pins a stable wire identity. It is unrelated to a request's `MessageId`.
- Variant IDs are generated deterministically and checked for intra-protocol collisions at compile time.
- `max_inline_size` adds an enum-size guard. Large cold variants should generally be boxed or shared.

### Spawn Arguments

- Support concrete structs, static tuples, and `()` through the appropriate codec/factory interfaces.
- `T` and `(T,)` are different argument types with different identities.
- Nested tuples are not flattened.
- Remote spawn arguments require stable type metadata and codec support.

## 6. Delayed Messages and Timers

- Timed delivery occurs through the actor system's clock and enters the mailbox only when due.
- Priority, sender, response route, and correlation identity are preserved.
- `run_delayed` and periodic callbacks execute as actor actions at a safe actor boundary.
- Delayed messages use the necessary strong keepalive by default; weak variants allow collection when no external strong reference remains.
- If a weak receiver has terminated, one-way traffic is discarded and a request receives `ReceiverDown`.
- Self-perpetuating timers should use `.weak_self()` or `run_interval_weak` when they must not prevent `Unreachable`.
- Completing or cancelling a request cancels its associated timeout entry.
- A late response never revives a cancelled or generation-mismatched pending slot.

## 7. Handler Shapes

The macro generates a handler trait and internal dispatch, rather than requiring the user to write a protocol-wide `match`.

```rust,ignore
impl CalculatorProtocolHandler for Calculator {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
        self.acc += msg.lhs + msg.rhs;
        self.acc
    }

    fn handle_get(&mut self, _ctx: &mut Context<Self>, _msg: Get) -> i64 {
        self.acc
    }

    fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
        self.acc = 0;
    }
}
```

- Lifecycle hooks use `on_*`; protocol handlers use `handle_*`.
- An immediate request handler returns `R`, so forgetting to reply is a type error.
- `#[request(reply = R, deferred)]` injects `ResponsePromise<R>` as the final argument.
- Broadcast handlers borrow `&Inner`; unit broadcasts have no message parameter.
- Async variants use native AFIT; synchronous variants remain ordinary functions.
- Missing a new variant's handler fails compilation instead of being swallowed by a wildcard branch.
- The generated `<Protocol>BlockingMessage` carries `(Req, ResponsePromise<R>)` for requests, owned values for ordinary messages, and `Shared<T>` for broadcasts.

## 8. Mailbox Capacity, Priority, and Backpressure

### Capacity

- The default mailbox is unbounded unless a capacity is configured.
- `StrictFifo`, `BoundedRing`, and `UnorderedSharded` are selected statically without changing `ActorRef<P>`'s generic parameters.
- A full bounded mailbox returns `SendError::MailboxFull` immediately for non-blocking send.
- `.send_async()` and `.send_timeout()` provide explicit waiting and cancellation.
- Control and response lanes are not constrained by ordinary business-mailbox capacity.
- Failed request enqueue reclaims its pending state.

### Priority

- `High` precedes `Normal`; equal-priority traffic preserves the queue backend's documented ordering.
- Continuous high-priority traffic can starve normal traffic.
- Responses inherit request priority where applicable.
- Fatal control events use their own control path.
- Batch yielding gives other Tokio tasks CPU time but does not weaken the actor's internal priority rule.
- `UnorderedSharded` preserves per-producer ordering, not a global cross-producer FIFO.

## 9. Pending Requests and `SlotGen64`

Every sending endpoint owns its pending-request state.

- A request carries a `MessageId` and a reply route.
- The response enters the requester's response lane, is validated against the pending slot, and wakes the appropriate future or handle.
- `SlotGen64` combines slot and generation information so a late response cannot complete a newer use of the same slot.
- Normal completion, error, timeout, cancellation, target termination, remote disconnect, and shutdown all release the slot and quota.
- Endpoint and system quotas are checked before allocation; `TooManyPendingRequests` leaves no pending residue.
- Internal runtime work has separate accounting so user traffic cannot consume every recovery/service slot.
- Infinite timeout requests consume the same quotas and retain the necessary requester keepalive until another terminal path resolves them.

## 10. Typed `ResponsePromise<R>`

A deferred request transfers its reply responsibility to `ResponsePromise<R>`.

- `deliver(value)`, `fail(ActorError)`, and delegation consume the promise and complete it at most once.
- `delegate`, `delegate_urgent`, and `delegate_delayed` can forward to another protocol when the target request has the same `Reply = R` type.
- An immediate delegation-send failure maps the `SendError` to the matching `RequestError` and returns it to the original requester without adding a second `BrokenPromise` response.
- A promise may be moved into an appropriate owned task; it does not require `Sync`.
- Dropping an incomplete promise returns `BrokenPromise`.
- A response arriving after timeout or cancellation is discarded without reviving old state.
- The pending request holds the necessary requester keepalive while active; the promise uses weak reply routing and does not extend that lifetime after cancellation.

## 11. Fan-Out Coordination

- `select_all` returns target-ordered results and cancels remaining work on failure.
- `select_any` returns the first successful result and cancels the other pending targets.
- Cancellation and completion release timers, pending slots, quotas, and retained requester references.
- Asynchronous and blocking endpoints share the same high-level coordination semantics.

See [Runtime and lifecycle](../01-runtime/SPEC.md), [Remote communication](../03-remoting/SPEC.md), and the [messaging guide](../../user/04-messaging-and-requests.md).
