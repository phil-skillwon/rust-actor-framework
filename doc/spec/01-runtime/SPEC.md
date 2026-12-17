# Runtime and Lifecycle Specification

[Specification index](../README.md)

## 1. Runtime Ownership and Tokio Integration

RAF uses Tokio for asynchronous scheduling without requiring ownership of the application's runtime.

### Context-Aware Construction

- `ActorSystem::new(config)` called inside an active Tokio runtime attaches to `Handle::current()`.
- Called from a synchronous context without an active runtime, it creates an owned multi-thread runtime.
- `ActorSystem::with_handle(handle, config)` explicitly attaches to a selected runtime, including a dedicated runtime used to isolate actor load from other application work.
- `system.handle()` exposes the selected handle for host integration.

### Shutdown Ownership

- Attached mode shuts down RAF-owned actors, connections, timers, and tasks without shutting down the host Tokio runtime.
- Owned mode transfers runtime destruction to an appropriate non-runtime path so dropping a runtime never violates Tokio's runtime-context restrictions.
- The last external actor-system handle triggers non-blocking shutdown when no explicit shutdown was requested.
- Production applications should explicitly call `shutdown().await` or `shutdown_blocking()` and inspect the result.

## 2. Single-Actor Serial Semantics

An actor's state is accessed by its owning execution path, not concurrently by arbitrary producer threads.

- Ordinary handlers execute serially.
- A handler retains exclusive access to its actor state until it returns.
- When an asynchronous handler awaits, ordinary business messages remain queued instead of re-entering `&mut self`.
- `Response` messages can complete pending child requests while the handler is suspended.
- `Kill` can cancel a suspended handler at its await boundary.
- Lifecycle hooks that require `&mut self` are deferred to a safe message boundary rather than invoked reentrantly.

Actor state must be `Send` for the core event-actor model but does not need to be `Sync`. `ActorCompanion` provides the external-loop boundary for `!Send` host state without splitting the core `Actor` trait.

## 3. Synchronous, Mixed, and Asynchronous Handlers

The protocol macro selects a compile-time dispatch mode:

- **`AllSync`**: All handlers are ordinary functions. A non-async batch loop processes bounded groups without constructing per-message futures.
- **`Mixed`**: Only selected variants are asynchronous. Consecutive synchronous messages use the same stack-based batch path; an asynchronous variant enters native `.await` polling.
- **`AllAsync`**: The protocol or all handlers are asynchronous, using native AFIT without `async-trait`.

No mode creates a Tokio task per message. The actor yields through `yield_now()` after its configured batch budget to avoid monopolizing a Tokio worker. This yield does not weaken the internal `High`-before-`Normal` rule.

## 4. Spawning and Initialization

### Ordinary Construction

- `spawn(actor)` schedules an already constructed actor and returns its typed reference.
- `spawn_ready(actor).await` waits for `on_start` to succeed.
- `SpawnOptions` and `Spawner` select mailbox policy, capacity, and hidden status.
- Messages can be queued during initialization but ordinary handlers wait until startup succeeds.

### Two-Phase Construction

`spawn_with` and `spawn_ready_with` support resources that require asynchronous construction:

- The control block contains `MaybeUninit<A>` storage before the actor exists.
- The initializer receives a context that can access its own address and actor reference.
- On success, the actor is initialized in place.
- On failure or cancellation, uninitialized storage and all already-created runtime state are cleaned up without invoking methods on a nonexistent actor.

Once an actor exists, initialization failure, explicit quit, and panic use the same final cleanup discipline, including at-most-once `on_exit` execution.

## 5. Exit Reasons and Finalization

Principal `ExitReason` variants are:

- `Normal`: Voluntary normal termination and the only variant for which `is_normal()` returns `true`.
- `UserShutdown`: Graceful actor-system shutdown.
- `Unreachable`: Collection after the actor loses all strong keepalive references and pending work.
- `Kill`: Forced control-channel termination.
- `Panic(PanicError)`: Captured panic information.
- `Failed(ActorError)`: Structured actor failure.
- `RemoteLinkUnreachable`: Remote route or connection failure.
- `Unknown`: An explicitly unknown outcome where required by recovery or stopped-handle behavior.

The unified finalization path:

1. Seals weak-reference upgrades and stops accepting new work.
2. Closes and drains the mailbox, failing queued requests with `ReceiverDown` and recording discarded one-way messages at trace level.
3. Cancels pending waits and applicable timers.
4. Executes the synchronous `on_exit` hook once.
5. Cleans registry, export, proxy, monitor, link, and termination-hook state.
6. Emits the applicable `Down`, `Exit`, or `NodeDown` notifications and releases actor storage.

A panic in `on_exit` is contained so later cleanup can continue. `finalize` is never executed twice for one actor.

`Kill` cannot preempt arbitrary blocking C code or an OS-blocking syscall. Synchronous CPU-bound code is handled at its next safe scheduling boundary.

## 6. Strong and Weak Actor References

- `ActorRef<P>` is a cloneable typed strong reference.
- `WeakActorRef<P>` does not keep an actor alive.
- Equality and hashing use `ActorAddr`, not the address of a mutable actor field.
- The last strong keepalive release is coordinated with mailbox state so no message accepted before the final reference drop is silently lost before its processing boundary.
- Once unreachable finalization begins, weak upgrades remain sealed; an actor cannot be resurrected through `WeakActorRef::upgrade()`.

Names, exports, pending requests, timers, and multicast subscriptions can intentionally provide additional strong keepalive ownership. Applications must release those references explicitly when the actor should terminate.

## 7. Monitoring and Linking

### Monitoring

- `monitor` creates an independent `MonitorId`; `demonitor` cancels that subscription.
- Ordered `Down` delivery follows the target's prior messages through a termination barrier.
- `monitor_urgent` selects the explicit urgent path when observation must bypass ordinary backlog.
- Registering a monitor on an already terminated target produces an immediate notification rather than a permanently silent subscription.
- External endpoints expose typed `wait_down` and node-monitor wait operations.

### Linking

- Links are symmetric and idempotent.
- An abnormal peer exit propagates according to the default `on_linked_down` behavior or a user override.
- `Kill` cannot be intercepted as an ordinary recoverable link event.
- `BlockingActor` can use `set_trap_exit(true)` to receive linked failures in its pull loop.
- Links do not automatically restart actors; `raf-supervise` provides restart policies.

### Node Monitoring

- `monitor_node(NodeId)` creates an independent node subscription.
- An unknown or already disconnected remote node can trigger an immediate `NodeDown`, avoiding a missed-notification race.
- `NodeDown` means unreachable, not proof of process death.
- Node-level failure detection is distinct from an actor proxy's ordered death notification.

## 8. Clocks and Delayed Work

The abstract `Clock` supports scheduled callbacks and cancellable `Scheduled` handles.

- The default `ShardedWheelClock` provides sharded hierarchical scheduling.
- Delayed mail enters the target mailbox when its deadline fires, preserving sender, reply route, message ID, and priority.
- Request timeouts race with normal replies; a late result cannot complete a reused or cancelled slot.
- `run_delayed` and periodic variants schedule actor actions without creating a new actor.
- Strong keepalive is the default where delayed delivery requires it. `.weak_receiver()`, `.weak_self()`, and `run_interval_weak` provide explicit weak behavior.
- `TestSystem`, `MockClock`, `Probe<P>`, and `TestActorHarness` provide deterministic virtual-time testing without requiring real sleeps.

## 9. Actor-System Shutdown

Shutdown is a coordinated, bounded process:

1. Enter the draining state and reject inappropriate new work.
2. Close listeners and retire old connections while permitting supported queued work to drain.
3. Allow actors to process their accepted work according to their lifecycle and hidden/visible shutdown class.
4. After the configured total deadline, force remaining termination and fail unresolved pending work.
5. Reclaim detached tasks, network tasks, blocking threads, registries, proxies, and actor storage.

The default overall shutdown timeout is 30 seconds. It includes actor and network draining rather than restarting the full timeout for every stage.

A blocking actor or external operation that cannot return may produce `ShutdownError::Timeout` with the remaining actors. Such a result is a failure to finish within the bound, not a false success report.

## 10. Detached Work and `pipe_to_self`

A detached Tokio task is not an actor and has no actor mailbox or `Context` ownership.

- `spawn_detached` returns an abortable handle and registers the task with the actor system.
- `pipe_to_self` converts a background result into a normal protocol message for the actor.
- Detached code can clone owned actor references, use `anon_mail` for one-way messages, or complete an owned `ResponsePromise`.
- A borrowed `RequestFuture<'c, R>` or actor context cannot escape into a `'static` detached task.
- A detached task's failure does not implicitly become an actor failure unless `pipe_to_self` explicitly maps that result into the protocol.

## 11. Validation Requirements

Runtime changes require coverage for:

- Attached and owned runtime creation and shutdown.
- Construction failure, `on_start` failure, panic, and cancellation.
- Strong/weak reference races and sealed upgrades.
- Ordered and urgent monitoring.
- Link/unlink and concurrent exit.
- Delayed mail, weak timers, and virtual-time advancement.
- Request cancellation, timeout, target death, and late responses.
- Actor-system shutdown with hidden actors and stuck blocking work.
- Loom and Miri where the affected primitives use custom atomic or unsafe logic.

See [Messaging and requests](../02-messaging/SPEC.md), [Engineering and validation](../06-engineering/SPEC.md), and the [user lifecycle guide](../../user/03-actors-and-lifecycle.md).
