# 07. Official Ecosystem Companion Crates

[← Previous: 06. Distributed clusters, I/O brokers, and TLS security](06-distributed-and-tls.md) · [Documentation index](README.md) · [Next: 08. Observability and deterministic testing →](08-observability-and-testing.md)

To keep the `rust-actor-framework` (`raf`) microkernel small and its dependency boundaries strict, RAF v0.3.0 provides higher-level routing, OTP-style supervision, bounded flow operators, Prometheus export, and terminal inspection as **five official companion crates using safe Rust and `#![forbid(unsafe_code)]`**.

## 1. Companion Crate Selection

| Crate | Use case | Main types / entry points | Runnable example |
|---|---|---|---|
| **`raf-patterns`** | Stateless and sharded worker routing, plus pull-based scheduling that protects slow workers | `RoundRobinPool<P>`, `RandomPool<P>`, `ConsistentHashPool<P>`, `ScatterGatherPool<P>`, `WorkPullingCoordinator<Job, Res>` | `cargo run -p raf-patterns --example work_pulling_and_router` |
| **`raf-supervise`** | Automatic failure recovery, exponential-backoff restarts, and coordinated lifecycle management | `SupervisionStrategy` (`OneForOne`/`OneForAll`/`RestForOne`), `RestartPolicy`, `ChildSpec<P>`, `SupervisorHandle`, `await_all_actors_done` | `cargo run -p raf-supervise --example otp_supervisor_tree` |
| **`raf-flow`** | Stream transformation, batching, throttling, merging, and bounded delivery to actors | `Flow<T>` with `from_stream`, `from_spsc`, `map`, `filter`, `batch`, `buffer_bounded`, `throttle`, `merge`, and `consume_on` | `cargo run -p raf-flow --example flow_pipeline` |
| **`raf-metrics-prometheus`** | Prometheus `/metrics` and `/healthz` endpoints plus Linux process telemetry | `PrometheusConfig`, `install_recorder`, `install_recorder_with_config`, `PrometheusExporterHandle` | `cargo run -p raf-metrics-prometheus --example prometheus_metrics` |
| **`raf-console`** | Text/JSON snapshots and live inspection for development and operations | `ConsoleConfig`, `render_snapshot_table`, `render_snapshot_json`, and the `raf-console` CLI (`--snapshot-once`, `--watch`, `--demo`) | `cargo run -p raf-console --example console_demo` |

## 2. `raf-patterns`: Routing Pools and Work Pulling

For scaling a set of compute or I/O workers, `raf-patterns` offers two complementary approaches:

1. **Push-based routing pools**:
   - `RoundRobinPool<P>` uses an atomic cursor for cyclic dispatch; `RandomPool<P>` provides seeded SplitMix64-based random routing.
   - `ConsistentHashPool<P>` uses a virtual-node hash ring to route a key such as `user_id` or `tenant_id` to a consistent stateful worker while limiting key movement after membership changes.
   - `ScatterGatherPool<P>` builds on `fan_out_request` for parallel replica queries and first-success coordination.
   - Worker lifecycle monitoring removes crashed or unreachable members and supports dynamic registration and removal.
2. **Pull-based backpressure with `WorkPullingCoordinator<Job, Res>`**:
   - Idle workers pull work instead of receiving an unbounded push stream.
   - When job durations vary significantly—for example, image processing or complex queries—the coordinator's bounded queues prevent slow workers from accumulating unbounded work and propagate pressure to submitters.

```rust
use raf::prelude::*;

// Typical construction after adding `raf_patterns = "0.3"`:
// let pool = RoundRobinPool::new(&sys, vec![worker_1, worker_2, worker_3]);
// let reply = client.mail(ComputeJob(42)).request(pool.next_target().unwrap(), timeout).await?;
```

## 3. `raf-supervise`: OTP-Style Supervision and Backoff

RAF's `ctx.link(&peer)` propagates failure; `raf-supervise` adds automatic recovery using `spawn_monitored`, lifecycle notifications, and the abstract clock.

- **Supervision strategies**:
  - `OneForOne`: Restart only the failed child.
  - `OneForAll`: Stop all active siblings cleanly and restart eligible children in declaration order.
  - `RestForOne`: Restart the failed child and eligible children declared after it, leaving earlier children untouched.
- **Restart modes**: `Permanent` restarts regardless of exit reason unless shutting down; `Transient` restarts after abnormal exits such as `Panic` or `Failed`; `Temporary` never restarts and does not consume restart intensity.
- **Restart storm protection**: `RestartPolicy` allows at most `max_restarts` within a sliding `within` interval, with exponential delays from `initial_backoff` to `max_backoff`. Exceeding that intensity stops the managed group and escalates a structured failure to the parent supervisor.
- **Termination barrier**: `await_all_actors_done(&sys, &addrs, timeout).await` waits asynchronously for a heterogeneous set of `ActorAddr` values to complete teardown.

## 4. `raf-flow`: Demand-Driven Bounded Flow Operators

`raf-flow` builds on `raf::lockfree::SpscRing` and `futures_core::Stream`, allowing applications to compose transformations before delivering data to an event actor:

- Operators include `Flow::from_stream(s)`, `Flow::from_spsc(consumer)`, `.filter(...)`, `.map(...)`, `.throttle(max_per_interval, interval)`, `.batch(max_items, max_wait)`, `.buffer_bounded(cap)`, and `.merge(other_flow)`.
- The terminal **`.consume_on(ctx, batch_credits, map_item, on_done)`** operator connects directly to `Context::consume_stream`, limiting outstanding work to `O(batch_credits)` even when a fast upstream feeds a slow actor.

## 5. `raf-metrics-prometheus` and `raf-console`

- **`raf-metrics-prometheus`**: Call `raf_metrics_prometheus::install_recorder(true)?` early during process startup, then use `prom.spawn_http_exporter(&sys, "127.0.0.1:9100".parse()?)?` to expose Prometheus `/metrics` and `/healthz` without Axum. See [08. Observability and deterministic testing](08-observability-and-testing.md) for the metric model.
- **`raf-console`**: Formats `sys.snapshot()` as a text table or JSON without a heavy Crossterm/Ratatui dependency. The CLI supports `--snapshot-once`, `--watch 1s`, and `--demo` for live inspection of active actors, pending requests, and per-peer outbound queue depth.

## 6. HTTP/SSE and WebSocket Integration Patterns

RAF deliberately does not bind the core crate to a particular Axum, Actix Web, or Tokio Tungstenite release. Applications can integrate the web layer through ordinary endpoints:

1. **HTTP REST / gRPC request → actor RPC**: Store `AsyncClient` (`Clone + Send + Sync`) in `axum::Router::with_state(sys.async_client())`. An HTTP handler can directly await `state.mail(CreateOrder { .. }).request(&order_actor, Duration::from_secs(2))`.
2. **Actor push stream → WebSocket / SSE client**:
   - **Option A**: For each WebSocket connection, call `let (ws_ref, mut companion) = sys.spawn_companion::<WsPushProto>(Some(128))?;`, subscribe `ws_ref` to a `Multicaster<WsPushProto>`, and forward events with `while let Some(evt) = companion.next().await { ws_tx.send(...).await?; }`.
   - **Option B**: Feed the inbound WebSocket `Stream` into the session actor through `ctx.consume_stream(...)` or `raf_flow::Flow::from_stream(ws_rx).consume_on(...)`, preserving demand-driven TCP backpressure.

These patterns keep HTTP and WebSocket protocol dependencies in the application, where their versions and security policies can be managed independently.
