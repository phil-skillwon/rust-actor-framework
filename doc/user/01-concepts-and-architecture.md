# 01. Concepts and Architecture

[Documentation index](README.md) · [Next: 02. Getting started and configuration →](02-getting-started.md)

`rust-actor-framework` (`raf`) follows two central principles: **performance first** and **compile-time static contracts**. It exposes a type-safe, ergonomic Rust API while removing unnecessary heap allocation, boxed `Future` state machines, and cache-line false sharing from microkernel hot paths that determine throughput and tail latency.

## 1. Static Protocol Enums vs Dynamic Message Boxing

Traditional dynamically typed actor frameworks often represent messages as `Box<dyn Any + Send>` or dispatch each message through a separately allocated `Handler<M>` implementation. This can introduce:

1. A global allocator `malloc/free` pair for every small message.
2. No compile-time check that the destination actor actually handles a message, and fewer opportunities to inline dispatch branches.
3. Fragile runtime type-reflection registries for distributed communication.

RAF instead uses **`#[derive(Protocol)]` static protocol enums**:

- Each actor binds one strongly typed `type Protocol = MyProto;`.
- One-way messages, request-response variants, and broadcast payloads for that protocol are represented by a compact Rust `enum`, stored inline in the mailbox's `Envelope<P>` slots. The send path does not allocate a `Box<dyn Any>` for the message.
- The macro generates a `<MyProto>Handler` trait and expands enum matching into statically monomorphized `self.handle_<variant>(ctx, msg)` calls that LLVM can inline across the message boundary.
- To send the same message type to heterogeneous actors, use `actor_ref.recipient::<Ping>()` or `actor_ref.request_recipient::<HealthCheck, Status>()`. These return narrowed `Recipient<M>` and `RequestRecipient<Req, Reply>` handles backed by compile-time static function tables without heap allocation.

## 2. Merged `ActorControlBlock<P, A>` Allocation and Cache-Line Separation

An event-based actor's control state, mailbox, and actor storage are grouped into a merged control-block allocation:

```mermaid
flowchart TB
    subgraph ACB["Merged ActorControlBlock&lt;P, A&gt;"]
        direction TB
        CL0["Cache Line 0 (align 64): RefCountCore\nstate_and_refs (strong refs + lifecycle bits + SYSTEM_SHUTDOWN_BIT)"]
        CL1["Cache Line 1 (align 64): Weak Count & Waker\nSingleConsumerWaker + packed auxiliary flags"]
        MB["4-Channel Priority Mailbox\nControl | Response | High | Normal\nStrictFifo / BoundedRing / UnorderedSharded"]
        CELL["UnsafeCell&lt;MaybeUninit&lt;A&gt;&gt; + PendingTable (SlotGen64)\nSingle-owner actor state and in-flight request slab"]
    end
    CL0 --- CL1 --- MB --- CELL
```

The main engineering benefits are:

1. **Reduced false sharing**: Frequently accessed atomic fields such as `state_and_refs` and the single-consumer waker are separated onto cache lines, reducing cross-core cache invalidation between producers and the actor consumer.
2. **Automatic `Unreachable` collection**: When the last external strong `ActorRef<P>` is dropped and the actor is not kept alive by a registry, export, pending request, or timer, the reference-count state machine can seal weak upgrades and schedule `ExitReason::Unreachable` without a global garbage-collection scan.
3. **Two-phase asynchronous initialization**: `spawn_with` and `spawn_ready_with` allocate storage containing `MaybeUninit<A>` first, making `ctx.self_ref()` available during initialization. Once the initializer returns `Ok(actor)`, the actor is written directly into that storage. Application state does not need an `Option<DbPool>` merely to wait for initialization.

## 3. Four-Lane Priority Mailbox and Three Dispatch Models

Each actor mailbox has four logical lanes with the priority order **`Control > Response > High > Normal`**:

- **`Control`**: Lifecycle and system signals such as `Kill`, `Quit`, `UserShutdown`, `Unreachable`, `LinkedExit`, and `NodeDown`.
- **`Response`**: Responses to requests issued by this actor. This separate lane prevents business-mailbox saturation from deadlocking request completion.
- **`High`**: High-priority business messages sent through `.urgent()`.
- **`Normal`**: Ordinary business traffic. The mailbox backend is selected statically through `StrictFifo`, `BoundedRing(cap)`, or `UnorderedSharded` without adding a queue generic to `ActorRef<P>`.

Ordered `Down` notifications use the mailbox's termination barrier rather than bypassing previously ordered business traffic. Urgent monitoring and fatal control signals have dedicated handling.

`#[derive(Protocol)]` selects a dispatch mode at compile time based on the protocol's handlers:

| Dispatch mode | Selection condition | Scheduling behavior |
|---|---|---|
| **`DispatchMode::AllSync`** | No variant is asynchronous | A non-async batch runner pops up to 32 envelopes into `StackBatch` and executes handlers without constructing per-message futures. After at most `batch_size` items (64 by default), the actor cooperatively calls `yield_now()`. |
| **`DispatchMode::Mixed`** | Only selected variants use `#[variant(async)]` or `#[request(..., async)]` | Consecutive synchronous variants use the same stack-based fast path. An asynchronous variant transfers execution to native `.await` polling without turning surrounding synchronous messages into boxed futures. |
| **`DispatchMode::AllAsync`** | The protocol is marked `#[protocol(..., async)]` or all variants are asynchronous | Uses native Rust 2024 `async fn` handlers without `Box<dyn Future>` allocation. While a handler awaits, the runtime advances the current future, drains responses to complete child requests, and listens for preemptive `Kill`. Non-preemptive `Down`/`NodeDown` hooks wait until the current handler returns, so `&mut self` is never re-entered. |

## 4. `SlotGen64` Request Correlation Without Per-Request `oneshot`

A typical async RPC implementation creates a `tokio::sync::oneshot::channel()` for every call, allocating shared channel state and performing additional synchronization. That overhead is significant in high-frequency actor request-response workloads.

RAF uses a different correlation mechanism:

1. **64-bit generational slot identifiers (`SlotGen64`)**: Each sending endpoint—`Context`, an `AsyncClient` shard, `BlockingCtx`, or `ScopedActor`—maintains a compact `SlotGenSlab`. A request takes a free slot in `O(1)` and combines its index with a generation to form a `MessageId`. Idle tail slots can be reclaimed without permitting stale responses to match a reused slot.
2. **Weak reply routing**: The request's `RawReplyRoute` refers to the requester without permanently keeping it alive. A response is pushed into the requester's dedicated response lane, verified against its slot, generation, and remote incarnation metadata, and used to wake the matching `RequestFuture<'c, R>`.
3. **Bounded quotas and cancellation cleanup**: Endpoint and system-wide quotas limit pending work. Dropping a future through `tokio::select!` cancellation, timing out, or shutting down releases its slot, cancels its timer, and returns its quota.

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Clone, Debug)]
struct Ping(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "arch.demo.ping")]
enum PingProto {
    #[request(reply = u64)]
    Ping(Ping),
}

struct PongActor;
impl Actor for PongActor { type Protocol = PingProto; }
impl PingProtoHandler for PongActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, msg: Ping) -> u64 {
        msg.0 + 1
    }
}
```

## 5. Controlled `unsafe` and Defense in Depth

RAF permits carefully reviewed low-level optimizations without allowing pointer operations to spread into application code:

- **Compile-time boundaries**: The main crate declares `#![deny(unsafe_code)]`; `raf-macros` and all five official companion crates declare `#![forbid(unsafe_code)]`.
- **Lexical allowlist enforcement**: `scripts/check_unsafe_whitelist.sh` scans the workspace and restricts production `unsafe` to the ten reviewed infrastructure files covering `control_block`, `queue_backend`, `context`, `recipient`, `wire_buf`, and `lockfree`.
- **Proof and validation**: Every unsafe operation requires an adjacent `// SAFETY:` invariant. Relevant paths are covered by Loom concurrency models, Miri under Stacked and Tree Borrows, fuzzing, and regression tests.
- **Untrusted-input limits**: Frame sizes, collection work, nesting depth, embedded actor references, and allocation budgets are checked before untrusted network data can cause excessive work or allocation.

The goal is to isolate the small amount of low-level code that benefits from it while keeping the public actor API type-safe and the companion ecosystem entirely safe Rust.
