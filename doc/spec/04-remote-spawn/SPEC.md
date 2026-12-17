# Remote Spawn Specification

[Specification index](../README.md)

## 1. Factory Registry

Each actor system owns a factory registry separate from its actor-name registry and remote export table.

- `register_factory` and `replace_factory` register typed actor constructors.
- A factory name is bound to an argument protocol and the spawned actor's protocol.
- Duplicate registration fails with `AlreadyRegistered`; replacement requires the explicit replacement API.
- `FactoryOptions` selects event-based or blocking execution and applicable spawn options such as stack size.
- Only explicitly registered factories can be invoked remotely. RAF never transfers closures, executable code, or arbitrary Rust runtime type information.
- `open(endpoint)` establishes the network boundary. A node without an open listener cannot accept inbound remote-spawn requests.

A conceptual invocation is:

```rust,ignore
sys.register_factory(
    "calculator",
    |args: CalculatorArgs| Ok(Calculator::new(args)),
    FactoryOptions::event(),
)?;

let actor: ActorRef<CalculatorProtocol> = sys
    .remote_spawn(node_or_endpoint, "calculator", args, timeout)
    .await?;
```

`RemoteTarget` accepts a connected `NodeId` or a connectable advertised endpoint, subject to route availability.

## 2. Static Argument and Return Types

Arguments may be concrete structs, static tuples, or `()` where supported by the codec and factory API.

- `T` and `(T,)` are different argument types and have different argument protocol identities.
- Nested tuples are not flattened.
- The request carries the factory name, argument protocol metadata, expected actor protocol metadata, and encoded arguments.
- The server validates the factory and argument types before invoking the constructor.
- Before returning success, it verifies that the actual actor protocol matches the requested protocol.
- Unknown factories, argument mismatches, protocol mismatches, constructor failures, and initialization failures return structured errors.

Type erasure is limited to the factory lookup boundary. Ordinary actor mailboxes continue to use static protocol types.

## 3. Creation and Export

A successfully initialized remote actor is exported through the endpoint or route used for the request.

- The new actor does not replace the endpoint's default published actor.
- Its typed `ActorRef` can be propagated according to the normal export, proxy, and third-party connection rules.
- Export cleanup is tied to the resulting actor's lifecycle and to cancellation before successful delivery.
- No remote factory call can directly address an unrelated private actor.

## 4. Initialization and Readiness

Remote spawning follows this sequence:

```text
Decode and validate the request
  → invoke the registered synchronous factory
  → create the actor control block and mailbox
  → run the actor's initialization hook
  → publish the actor after successful initialization
  → return its typed actor reference
```

The factory constructs the actor synchronously. An event actor can perform asynchronous work in `on_start`; a blocking actor uses its synchronous initialization hook on its dedicated thread.

- Messages may be queued during initialization, but ordinary handlers do not run before startup succeeds.
- The remote-spawn request remains pending until initialization succeeds or fails.
- `on_start` failure, explicit quit, and panic enter the unified exit path, including at-most-once `on_exit` cleanup.
- The caller receives a ready actor only after initialization has succeeded.
- The spawn service coordinates initialization without serializing unrelated spawn requests behind one child's `.await`.

## 5. Timeouts, Cancellation, and Idempotency

The request's `MessageId` also identifies the spawn operation.

The server maintains states such as:

- `Initializing`
- `ResponsePending`
- `Completed`
- `Cancelled`
- `Failed`

The following rules apply:

- Repeating the same spawn ID must not invoke the factory again while its valid state or tombstone remains available.
- A caller timeout triggers a best-effort `CancelSpawn`.
- Cancellation is idempotent and is scoped to the expected peer incarnation and spawn key.
- Initialization is bounded by the caller's request deadline and the server's configured initialization limit.
- Initialization failure, cancellation, response-write timeout, and write failure clean up undelivered actor state, exports, and pending records.
- While initialization or response delivery is pending, the server uses requester/node monitoring to collect an actor whose requester has disappeared.
- Successful completion and timeout cancellation are coordinated so that a successfully returned actor is not cancelled by an expiring old timer.

Completed, cancelled, and failed tombstones are bounded and expire. Capacity eviction prioritizes terminal records and does not evict active initialization or response-pending state merely to admit new work. If active state fills the available capacity, the server returns `SpawnCapacityExceeded`.

Once a tombstone expires or is evicted, idempotency for that old spawn ID is no longer guaranteed.

## 6. Residual Orphan and Failure Boundaries

Writing a response into the transport does not prove that the caller read or processed it.

Consequently:

- A response can be lost after the remote actor has started.
- A timeout means that the local wait ended; it does not prove that remote creation failed.
- A network partition can prevent cancellation from arriving.
- A new spawn ID can create a distinct actor even if an earlier attempt eventually succeeded.
- Node monitoring cannot distinguish every orphaned actor from an intentionally independent actor.
- Actor recycling cannot automatically roll back external side effects performed by a factory or `on_start`.

Applications should use idempotent factories, idempotency keys, leases, fencing tokens, and explicit reconciliation where remote spawning has external effects. The v0.3.0 protocol does not provide exactly-once remote spawning, claim-based ownership transfer, or automatic orphan reconciliation.

## 7. Required Validation

Remote-spawn coverage includes:

- Event and blocking actors.
- Successful initialization and initialization failure.
- Duplicate spawn IDs and terminal tombstones.
- Caller cancellation and Future cancellation races.
- Requester process termination and peer disconnection.
- Initialization timeout and response-write stalls.
- TCP and TLS/mTLS connections.
- Multi-hop routes and peer-incarnation changes.
- Capacity limits and terminal-state cleanup.
- No residual pending requests, exports, actors, or registry entries after the applicable cleanup path.
