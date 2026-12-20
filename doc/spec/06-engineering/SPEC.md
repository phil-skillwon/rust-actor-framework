# Engineering and Validation Specification

[Specification index](../README.md)

## 1. Configuration and Logging

### Configuration

RAF uses explicit typed configuration rather than implicit global configuration:

- Common defaults are defined in `src/constants.rs` and configuration types.
- `ActorSystemConfig`, `SpawnOptions`, and `BlockingOptions` control local runtime behavior.
- `ListenConfig`, `ConnectConfig`, `RetryPolicy`, and factory options control remote behavior.
- TLS identities and trust roots use dedicated types.
- Validation rejects zero/overflowing capacities, invalid addresses, incompatible frame/write-queue limits, and invalid time relationships before use.
- RAF does not embed a command-line parser, HOCON/INI parser, environment-variable overlay, or global configuration singleton.
- Optional `serde-config` derives Serde support so an application can select its own configuration loader.

### Logging

- Use the Rust `log` facade: `trace!`, `debug!`, `info!`, `warn!`, and `error!`.
- Applications configure their own logging backend.
- Hot-path logging should be compiled out where appropriate or guarded by level checks.
- No global logger is initialized by the library.

## 2. Toolchain and Platform Policy

- Rust Edition 2024.
- MSRV `1.100`, declared through `rust-version`.
- Production code uses stable syntax and no nightly feature gates.
- Miri and cargo-fuzz may use their own nightly toolchains.
- Linux x86_64 is the primary supported target; Linux aarch64 is a secondary target and requires appropriate validation before claiming equivalent confidence.
- `no_std` is not supported.
- Dependency updates must not silently raise MSRV. Any required MSRV change must be documented and validated.

## 3. Cargo Features and Dependency Boundaries

The root package is `rust-actor-framework`; its library name is `raf`.

| Feature | Default | Responsibility |
|---|---|---|
| `macros` | Yes | Re-export `raf-macros`; combine with `remote` for `WireCodec` |
| `io` | No | TCP/UDP I/O brokers, framing, and bounded write queues |
| `remote` | No | Distributed communication, codecs, DNS, proxies, exports, routing, and remote spawn |
| `tls` | No | Implies `remote`; adds TLS/mTLS |
| `tls-native-roots` | No | Implies `tls`; adds operating-system trust roots |
| `metrics` | No | Optional metrics-facade instrumentation |
| `serde-config` | No | Serde support for selected configuration structures |
| `test-util` | No | Deterministic test systems, mock clocks, probes, and single-actor harness |

Optional dependencies must not leak into minimal default builds. Heavy or application-specific functionality belongs behind a feature or in a companion crate.

The workspace contains the root crate, `raf-macros`, and five official companion crates:

- `raf-metrics-prometheus`
- `raf-patterns`
- `raf-supervise`
- `raf-flow`
- `raf-console`

Companion crates use safe Rust and `#![forbid(unsafe_code)]`. Examples belonging to a companion crate live in that crate's `examples/` directory to avoid workspace dependency cycles.

## 4. Test Utilities

`test-util` provides:

- **`TestSystem`**: A test actor system with a current-thread runtime and controllable virtual time.
- **`MockClock`**: Deterministic time advancement and timer triggering.
- **`Probe<P>`**: Typed observation of ordered messages, quiescence, sender metadata, and lifecycle events.
- **`TestActorHarness<A>`**: Single-actor step execution, direct state inspection between messages, virtual-time advancement, and explicit termination.

Determinism comes from single-owner actor state, known queue ordering, controlled task driving, and virtual time. Tests must not assume a global ordering of unrelated Tokio task wakeups that the runtime does not guarantee.

Failure injection uses actual actor, connection, process, and clock APIs rather than a parallel mock implementation of the framework.

## 5. Performance Validation

Performance changes require reproducible evidence rather than complexity arguments.

### Benchmarks

The benchmark suite covers, as applicable:

- Local one-to-one and many-to-one messaging.
- Fan-out and broadcast.
- Mailbox policies and producer concurrency.
- Handler dispatch and mixed synchronous/asynchronous protocols.
- Pending-request allocation, completion, churn, and timeouts.
- Clock scheduling, cancellation, firing, and contention.
- Codec microbenchmarks and real TCP/TLS request-response paths.
- Actor construction, termination, registry cleanup, and memory.
- Large frames, vectored writes, and remote payload sharing.

### Measurement Discipline

Record:

- Source revision and dependency versions.
- Compiler and build profile.
- Hardware, operating system, and CPU affinity/NUMA configuration.
- Tokio worker count and enabled features.
- Message sizes, queue capacities, producer/consumer counts, and batch sizes.
- Warmup, sample count, distribution, and run-to-run variance.

Shared runners are unsuitable for authoritative regression measurements. Performance CI uses controlled dedicated hardware. Short checks run for applicable changes; full benchmarks and long-running tests run on their scheduled/release paths.

### Regression Policy

The current CI policy uses `performance/baseline.json` and documented thresholds:

- More than 5% throughput loss triggers a regression review.
- More than 10% p99 latency increase triggers a regression review.
- More than 10% memory growth triggers a review.

A baseline update requires an explanation and comparative data. Repeated reruns or changing the baseline must not be used to hide a genuine regression.

External framework comparisons require actual executable drivers at fixed dependency versions. A local lookalike queue is not evidence of the external framework's performance.

## 6. Controlled Unsafe Policy

The root crate declares `#![deny(unsafe_code)]` and grants narrow exceptions only to reviewed infrastructure:

- `src/runtime/control_block.rs`
- `src/mailbox/queue_backend.rs`
- `src/actor/context.rs`
- `src/actor/recipient.rs`
- `src/codec/wire_buf.rs`
- `src/lockfree/{free_list,spsc_ring,mpmc_ring,sharded_mpsc,sharded_mpmc}.rs`

Each unsafe block requires an adjacent `// SAFETY:` explanation. Public unsafe contracts require appropriate safety documentation. `scripts/check_unsafe_whitelist.sh` enforces the allowlist.

New low-level optimizations need measured justification and relevant Miri/Loom coverage. A small or unmeasured benefit does not justify weakening the safe abstraction boundary.

No custom `unsafe` is introduced merely to bypass actor ownership, request lifetime, privacy, or codec validation rules.

## 7. Logical Module Boundaries

| Module | Responsibility |
|---|---|
| `actor` | Actor traits, contexts, references, lifecycle, spawning, stash, companion, recipients, and streams |
| `blocking` | Dedicated-thread actors and blocking receive |
| `external` | Async clients, scoped endpoints, and synchronous request helpers |
| `mailbox` | Internal priority lanes, wakeups, closure, capacity, and queue dispatch |
| `request` | Message IDs, pending tables, futures, promises, delegation, and fan-out |
| `runtime` | Actor systems, control blocks, clocks, detached tasks, shutdown, and introspection |
| `registry` | Local names, weak endpoint routing, and export/proxy support |
| `multicast` | Multicast, broadcast actors, subscriptions, and delivery reports |
| `remote` | Frames, transport, handshakes, proxies, DNS, routing, and remote spawn |
| `codec` | Wire traits, contexts, binary encoding, native and Serde wincode integration, and input budgets |
| `lockfree` | Reviewed queue and synchronization primitives |
| `config` / `error` / `id` | Public configuration, structured errors, and identities |
| `telemetry` | Conditional instrumentation and metric emission |

These logical boundaries do not require every module to become an independently published crate.

## 8. Core Data-Path Invariants

### Local Message

```text
Construct typed message
  → create an envelope with sender/priority/origin metadata
  → enqueue into the target's selected lane
  → wake the actor if necessary
  → execute serially without ordinary-handler re-entry
  → update lifecycle and pending state
```

Do not create a task, oneshot, or dynamically typed message per ordinary message. Do not execute user code while holding internal mailbox locks.

### Request-Response

```text
Reserve quota and allocate a MessageId
  → send the request with its reply route
  → return directly or transfer responsibility to ResponsePromise
  → route the response to the original requester
  → verify slot, generation, peer, and incarnation
  → store the outcome and wake the waiter
```

Every terminal path—success, error, timeout, cancellation, receiver termination, full mailbox, disconnection, broken promise, and shutdown—must clean up exactly once.

### Remote Input

```text
Validate and read a bounded frame
  → validate frame kind and metadata
  → OneWay/Request: consult only ExportTable and generation/protocol checks
  → Response: consult weak EndpointDirectory and pending-request peer checks
  → decode with structural/resource budgets
  → enqueue or deliver without leaking private actors
```

### Remote Spawn

```text
Validate factory and typed arguments
  → construct and initialize the actor
  → publish after successful initialization
  → write the typed response
  → transfer to independent lifecycle
  → clean cancellation, timeout, disconnect, and failure paths
```

Tests and documentation must retain the known orphan and ambiguous-outcome boundaries.

## 9. Test Matrix

### Unit and API Tests

- Identity generation, wrapping, generation changes, and collisions.
- Message sender, reply route, delegate, anonymous, and broadcaster metadata.
- Mailbox order, close, capacity, wake, and batch boundaries.
- Pending-request allocation, completion, cancellation, slot reuse, and late responses.
- Promise delivery, failure, delegation, and drop behavior.
- Error equality, mapping, display, and codec behavior.
- Public macro compile-pass and `trybuild` compile-fail cases.
- Public API coverage and documentation examples.

### Concurrency and Lifecycle Tests

- Spawn/start/exit versus final-reference drop.
- Monitor/demonitor and link/unlink versus target termination.
- Kill, panic, unreachable collection, and `on_exit` panic.
- Mailbox empty/active/sleep/wake/close transitions.
- Pending-request timeout versus response and caller cancellation.
- Appropriate Loom models for custom synchronization and Miri for unsafe aliasing/reclamation.

### Real Network Tests

- Two-node TCP and TLS/mTLS publication, lookup, and request-response.
- Three-node actor-reference propagation and lazy direct connection.
- Self-connection, simultaneous connections, duplicate handshakes, and node collisions.
- Protocol/application/version/codec mismatch.
- Invalid CA, missing client certificate, wrong SAN, and expired certificates.
- Fragmented, coalesced, truncated, oversized, and malformed frames.
- Slow consumers, queue saturation, half-close, and connection failure.
- Multi-hop routing, RPF, TTL, and relay loss.

### Failure Injection and Soak

- Process termination, reset, unreachable network, and heartbeat timeout.
- Initialization failure, panic, cancellation, and indefinite wait.
- Spawn timeout, lost cancellation, lost response, duplicate IDs, and new-ID retry.
- Old frames and close events arriving after a replacement connection.
- Actor exit racing broadcast, registry cleanup, and lifecycle notification.
- Long-running checks for memory, FDs, threads, connections, pending tables, registries, and tombstones.

## 10. Release Gates

Before publishing:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo test --workspace --no-default-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
cargo test --doc --workspace --all-features
cargo package --workspace --list
cargo package --workspace
```

Also run the applicable examples, Loom/Miri, fuzzing, benchmark, and soak checks. Review actual `.crate` contents, dependency and license metadata, public links, and Git-tracked files.

There must be no known unresolved data race, repeatable deadlock, duplicate finalization, serious resource leak, or private-actor protocol bypass in the release path. Accepted residual behavior must be documented in [Risks and limitations](../07-risks/SPEC.md).
