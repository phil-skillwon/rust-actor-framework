# Public API Map

[Specification index](../README.md) · [docs.rs API reference](https://docs.rs/rust-actor-framework)

This document provides navigation to RAF's principal public types. It is not a substitute for rustdoc signatures, feature gates, or compile-time trait checks.

Unless stated otherwise, items belong to the root `rust-actor-framework` package, whose library name is `raf`.

## 1. Actor System and Runtime

| API | Purpose |
|---|---|
| `ActorSystem::new(config)` | Create an actor system, attaching to an active Tokio runtime or owning one in a synchronous context |
| `ActorSystem::with_handle(handle, config)` | Explicitly attach to a caller-selected Tokio runtime |
| `ActorSystem::block_on(future)` | Drive a future through the actor system's owned-runtime convenience interface |
| `ActorSystem::spawn(actor)` | Construct and schedule an event actor |
| `ActorSystem::spawn_ready(actor).await` | Wait for event-actor initialization to succeed |
| `ActorSystem::spawn_with` / `spawn_ready_with` | Perform two-phase asynchronous actor construction |
| `ActorSystem::spawn_blocking` / `spawn_blocking_ready` | Start a dedicated-thread blocking actor |
| `ActorSystem::spawner()` | Configure mailbox and spawn options through a builder |
| `ActorSystem::async_client()` | Create an asynchronous external endpoint |
| `ActorSystem::scoped()` | Create a synchronous scoped endpoint |
| `ActorSystem::spawn_companion(capacity)` | Create an actor reference plus an externally driven companion |
| `ActorSystem::snapshot()` | Obtain a point-in-time `SystemSnapshot` |
| `ActorSystem::shutdown()` / `shutdown_blocking()` | Perform coordinated actor-system shutdown |
| `ActorSystem::wait_shutdown()` | Wait for shutdown initiation |
| `ActorSystem::handle()` | Access the selected Tokio runtime handle |
| `ActorSystem::node_id()` / `node_name()` | Inspect node identity |
| `ActorSystem::find::<P>(addr)` | Find a live typed local or currently active remote actor reference |

## 2. Actor Traits and Contexts

| API | Purpose |
|---|---|
| `Actor` | Event-based actor with typed protocol and lifecycle hooks |
| `Actor::on_start` | Native async initialization hook |
| `Actor::on_watched_down` | Ordered monitor notification hook |
| `Actor::on_linked_down` | Linked-exit hook with default abnormal-exit propagation |
| `Actor::on_node_down` | Peer-unreachability notification hook |
| `Actor::on_exit` | Synchronous final cleanup hook |
| `BlockingActor` | Dedicated-thread, pull-based actor |
| `BlockingCtx::receive` / `receive_timeout` | Receive blocking events with optional deadline |
| `Context::mail` / `BlockingCtx::mail` | Start a message or request builder with the current sender identity |
| `Context::self_addr` / `self_ref` / `self_weak` | Obtain the current actor identity or handle |
| `Context::sender` / `broadcaster` | Inspect message origin metadata |
| `Context::monitor` / `demonitor` | Manage actor monitoring |
| `Context::link` / `unlink` | Manage symmetric lifecycle links |
| `Context::monitor_node` / `demonitor_node` | Manage node monitoring |
| `Context::quit` / `kill` | Initiate local or target termination through the appropriate control path |
| `Context::spawn_detached` | Run a detached task with a `DetachedHandle` |
| `Context::pipe_to_self` | Convert an asynchronous result into a later actor message |
| `Context::run_delayed` / `run_interval*` | Schedule actor callbacks with explicit keepalive choices |
| `Context::set_idle_timeout` | Configure generation-based idle handling |
| `Context::consume_stream` | Consume a stream with bounded credits |

## 3. Messages and Requests

| API | Purpose |
|---|---|
| `Protocol` | Static protocol metadata and message conversion contract |
| `OneWayMessage<P>` | Associate a one-way message type with a protocol |
| `RequestMessage<P>` | Associate a request type and its reply type with a protocol |
| `Recipient<M>` / `WeakRecipient<M>` | Narrow a target to one one-way message type |
| `RequestRecipient<Req, Reply>` / weak variant | Narrow a target to one typed request |
| `Payload<M>` | Owned or shared message representation |
| `MailBuilder` / `ClientMailBuilder` / `BlockingMailBuilder` / `AnonMailBuilder` | Configure priority, delay, timeout, delivery, requests, and fan-out |
| `RequestFuture<'c, R>` | Actor-bound request future that cannot escape the owning context |
| `ClientRequestFuture<R>` | Owned asynchronous-client request future |
| `BlockingRequestHandle<'c, R>` | Blocking request result handle |
| `ResponsePromise<R>` | Deferred typed response with `deliver`, `fail`, and delegation |
| `fan_out_request` | Coordinate multiple targets with `select_all` or `select_any` |
| `sync_request` | Low-frequency synchronous request convenience function |
| `Timeout::Infinite` / `TIMEOUT_INFINITE` | Explicit infinite timeout selection, still subject to quotas and lifecycle cleanup |
| `Scheduled` / `DetachedHandle` | Cancellation/abort handles for scheduled and detached work |

## 4. Registry, Export, and Remote Access

| API | Purpose |
|---|---|
| `ActorSystem::register` / `unregister` | Manage local typed names |
| `ActorSystem::lookup::<P>(name)` | Resolve a typed local name |
| `ActorSystem::open` / `close` | Manage remote listener lifecycle |
| `ActorSystem::publish` | Publish the default actor for an endpoint |
| `ActorSystem::publish_named` | Publish a named actor export |
| `ActorSystem::unpublish` / `unpublish_at` / `unpublish_named` | Remove all, endpoint-specific, or named export bindings |
| `ActorSystem::remote_actor` | Resolve an endpoint's default actor |
| `ActorSystem::remote_lookup` | Resolve a named exported actor through `RemoteTarget` |
| `ActorSystem::connect` / `connect_with_retry` | Establish and optionally retry a remote connection |
| `ActorSystem::register_factory` / `replace_factory` | Manage typed remote-spawn factories |
| `ActorSystem::remote_spawn` | Construct a typed actor on a remote node |
| `ActorSystem::add_route` / `remove_route` | Manage explicit multi-hop static routes |

Remote operations require the relevant features, a reachable route, compatible application and protocol metadata, and explicit actor export.

## 5. Codec and I/O APIs

| API | Feature | Purpose |
|---|---|---|
| `WireEncode` / `WireDecode` | `remote` | Handwritten binary value encoding and decoding |
| `EncodeCtx` / `DecodeCtx` | `remote` | Frame, depth, collection, actor-reference, and allocation budgets |
| `WincodeCodec` / `WincodePayload` | `remote` | Checked native wincode schemas |
| `SerdeWincodeCodec` | `remote` | Serde traversal using wincode primitives |
| `RemoteProtocol` / `RemoteRequestMessage` | `remote` | Protocol variant and typed reply codec integration |
| `TcpClient` / `TcpServer` | `io` | TCP/TLS client and server brokers |
| `TcpWriterHandle` / `ReadControlHandle` | `io` | Bounded writes, half-close, and read credit control |
| `UdpEndpoint` / `UdpHandle` | `io` | Connected and connectionless UDP messaging |
| `ReadPolicy` | `io` | At-most, exact, at-least, and length-prefixed framing |
| `TlsIdentity` / `TlsCaBundle` | `tls` | Certificate, key, and trust configuration |
| `TlsClientConfig` / `TlsServerConfig` | `tls` | TLS/mTLS, SNI, ALPN, and custom Rustls configuration |

## 6. Core Identities and Errors

- `NodeId`, `InstanceNonce`, `ActorId`, `ActorAddr`
- `ApplicationId`, `ProtocolId`, `ProtocolVersion`, `VariantId`, `CodecId`
- `MessageId`, `MonitorId`, `NodeMonitorId`, `ExportGeneration`
- `ActorError`, `ErrorCode`, `ExitReason`, `PanicError`
- `SendError`, `RequestError`, `SpawnFailed`, `ShutdownError`
- `Down`, `Exit`, `NodeDown`
- `ListenConfig`, `ConnectConfig`, `RetryPolicy`, `FactoryOptions`
- `ActorSystemConfig`, `SpawnOptions`, `BlockingOptions`, `MailboxPolicy`

Consult rustdoc for exact enum variants and error mappings. In particular, use the actual `RequestError::ReceiverDown`, `TooManyPendingRequests`, and `ShutdownError::Timeout` forms rather than assuming similarly named alternatives.

## 7. Official Companion Crates

| Crate | Primary APIs |
|---|---|
| `raf-macros` | `#[derive(Protocol)]`, `#[derive(WireCodec)]` |
| `raf-metrics-prometheus` | `PrometheusConfig`, `PrometheusExporterHandle`, `install_recorder`, `render`, `spawn_http_exporter` |
| `raf-patterns` | `RoundRobinPool`, `RandomPool`, `ConsistentHashPool`, `ScatterGatherPool`, `WorkPullingCoordinator` |
| `raf-supervise` | `SupervisionStrategy`, `RestartPolicy`, `ChildSpec`, `SupervisorHandle`, `await_all_actors_done` |
| `raf-flow` | `Flow`, `FlowSpscProducer`, flow operators, and `consume_on` |
| `raf-console` | Snapshot table/JSON rendering, Prometheus scraping, and the `raf-console` CLI |

## 8. Important Usage Constraints

- Do not block an event actor with `sync_request`, `ScopedActor`, or `block_on`.
- Use weak self-timers when strong timer ownership would prevent `Unreachable` collection.
- Do not assume cloning `AsyncClient` multiplies its quota.
- Do not treat accepted outbound writes as remote processing acknowledgement.
- Do not treat `NodeDown` as proof that a remote process has died or that an operation was never executed.
- Use bounded mailboxes or credit-based streams for potentially unbounded producers.
- Keep protocol enums compact and stable protocol identities explicit.
- Read [Common pitfalls](../../user/CommonPitfalls.md) and [Risks and limitations](../07-risks/SPEC.md) before production deployment.
