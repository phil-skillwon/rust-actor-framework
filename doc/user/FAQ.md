# Frequently Asked Questions

[← Previous: 10. Migrating from C++ CAF](10-migrating-from-caf.md) · [Documentation index](README.md) · [Next: Common pitfalls →](CommonPitfalls.md)

## 1. Why Does RAF Use MSRV `1.100` and Rust Edition 2024?

RAF intentionally targets a modern Rust baseline without legacy compatibility constraints:

1. **Native asynchronous trait functions (AFIT)**: Async `handle_*` and `on_start` methods compile to native state machines without `#[async_trait]` or a `Box::pin` allocation for every asynchronous message.
2. **Edition 2024 capture and unsafe syntax rules**: Updated lifetime-capture behavior and explicit `#[unsafe(...)]` attributes simplify generated code and lexical safety review.
3. **Stable production toolchain**: The library does not require nightly `#![feature(...)]` gates. Tools such as Miri and cargo-fuzz use their own nightly toolchains where required.

## 2. Why Is `panic = "unwind"` Required?

Fine-grained actor failure isolation relies on unwinding. If a business actor panics:

- With `panic = "unwind"`, RAF catches the unwind, constructs `ExitReason::Panic(PanicError)`, performs the `on_exit` cleanup, resolves affected pending requests with an error such as `RequestError::ReceiverDown`, and notifies monitors and links so a supervisor can recover the component.
- With `panic = "abort"`, the process terminates immediately, so actor-level cleanup and supervision cannot run.

For this reason, `panic = "abort"` is unsupported.

## 3. Why Not Create a `tokio::sync::oneshot` for Every Request?

A oneshot channel is a useful general-purpose primitive, but allocating and destroying shared channel state for every high-frequency actor request adds allocator and atomic-reference-count overhead.

RAF's **`SlotGen64` / `PendingTable`** engine reuses generational slots owned by each sending endpoint and delivers responses through the requester's existing response lane. Reply routing does not require a new channel per call. The design also provides bounded endpoint and system-wide pending-request quotas, timer cancellation, and cleanup when a future is dropped.

The current benchmark sources and performance baseline contain the measured comparison data; actual application performance depends on the request and reply types.

## 4. Why Recommend `XxxConfig + XxxActor::new(cfg)` Instead of a Mandatory `type Args`?

A mandatory `type Args; fn create(args: Self::Args) -> Self` forces even a stateless actor to declare `type Args = ();`. It also makes direct construction, builder-based spawning, and asynchronous initialization less flexible.

The idiomatic Rust **`struct XxxActorConfig` + `#[inline]/const fn XxxActor::new(cfg)`** pattern:

- Gives the compiler a simple constructor that can be inlined during optimized builds;
- Leaves a stateless actor such as `struct PingActor;` free of boilerplate;
- Supports direct local construction and two-phase `spawn_ready_with` initialization;
- Works naturally with typed remote factories when `XxxActorConfig` also derives `WireCodec`.

## 5. When Should I Use `BlockingActor` vs `spawn_detached` + `pipe_to_self`?

- **Use `BlockingActor`** when a component owns long-lived private blocking state: for example, a synchronous SQLite connection, a hardware handle, or a stateful C FFI consumer that needs a stable `ActorRef<P>` and serial `ctx.receive()` processing. Each instance has its own OS thread and should not be created in very large numbers.
- **Use `pipe_to_self`** when an event actor occasionally launches a slow asynchronous request or a bounded blocking operation and should continue processing its mailbox. Complete the work in the background and send the result back as a protocol message. Use an appropriate bounded blocking pool for blocking work rather than blocking a Tokio core worker.

## 6. How Do I Perform a Rolling Upgrade Across Nodes?

Use **`#[protocol(..., version = N, min_compatible_version = M, remote)]`**:

1. Preserve old variant IDs and compatible request/response field layouts. Add new functionality as new variants, increment `version`, and keep the appropriate `min_compatible_version`. If an existing payload layout must change, override `RemoteProtocol::decode_variant_for_version` and branch on the incoming version.
2. Upgrade server nodes first so they accept the full supported version interval, including lookup and spawn requests. Then upgrade clients. After old versions have disappeared, raise the minimum compatible version in a later release.

See [06. Distributed clusters, I/O brokers, and TLS security](06-distributed-and-tls.md) and `examples/remoting/06_rolling_upgrade_versions.rs`.

Version negotiation does not make arbitrary field changes compatible. The schema evolution rules still need review and cross-version tests.

## 7. How Can Nodes Communicate Across NAT, Firewalls, or a Partially Connected Topology?

RAF supports two complementary approaches:

1. **Direct connectivity through external address mapping**: If a node is reachable through a load balancer or host port mapping, advertise the external endpoint with `ListenConfig::tls(bind_addr, tls).with_advertised_host("gateway.prod.example.com", 9443)` or `.with_advertised_addr(public_ip_port)`. Serialized actor references then contain an externally reachable address.
2. **Controlled multi-hop relaying**: If A and C cannot connect directly but both trust relay B, enable `allow_indirect_routing` on B and configure explicit routes through `sys.add_route(peer_node_id, relay_b_node_id)`. All relays must belong to the intended mTLS trust domain. See `examples/remoting/05_multi_hop_routed.rs`.

## 8. Why Does the Core Repository Not Include `raf-http` or `raf-websocket`?

Rust web frameworks and protocol implementations evolve on independent release schedules. Binding the actor core to a particular Axum, Hyper, Tonic, Actix Web, or Tokio Tungstenite version would constrain application dependency upgrades and add compile-time cost for users who do not need those protocols.

RAF instead provides framework-neutral primitives:

- `AsyncClient` for thread-safe asynchronous requests;
- `ActorCompanion<P>` for external event loops;
- `Context::consume_stream` for demand-driven `futures-core::Stream` integration.

See [07. Official companion crates](07-ecosystem-crates.md) for HTTP, gRPC, SSE, and WebSocket integration patterns.

## 9. Why Is QUIC Not Included in v0.3.0?

RAF must preserve causal lifecycle ordering: on an ordered path, notifications such as `ProxyDown`, `ActorUnpublished`, and `LinkExited` must not overtake earlier business messages unless the caller explicitly selected urgent monitoring.

A single TCP/TLS byte stream naturally supplies this order. Splitting traffic across independent QUIC streams without an additional protocol would break cross-stream causality. The planned Stage 4 work therefore includes a reviewed causal-barrier protocol, stream sharding, failure handling, and interoperability tests before enabling a QUIC backend.

See the root [ROADMAP.md](../../ROADMAP.md) for the current status of that work.
