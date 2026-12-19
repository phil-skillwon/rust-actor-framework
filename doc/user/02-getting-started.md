# 02. Getting Started and Configuration

[← Previous: 01. Concepts and architecture](01-concepts-and-architecture.md) · [Documentation index](README.md) · [Next: 03. Actors and lifecycle →](03-actors-and-lifecycle.md)

This chapter explains how to add `rust-actor-framework` (`raf`) to an application, select Cargo features, choose an actor-system runtime ownership mode, load external configuration, and use RAF's recommended **`XxxConfig + XxxActor::new(cfg)`** constructor pattern.

## 1. Requirements and Cargo Installation

### 1.1 Toolchain Requirements

- **Rust**: Edition `2024`, with **MSRV `1.100+`** using stable Rust.
- **Panic strategy**: Keep the default **`panic = "unwind"`**. Do not set `panic = "abort"` in `[profile.release]`; actor panic isolation, structured `ExitReason::Panic` reporting, and cleanup rely on unwinding.

### 1.2 Add the Dependency to `Cargo.toml`

Rename the package to the concise `raf` identifier, matching the library's `lib.name`:

```toml
[dependencies]
# The default enables only `macros`: the local actor microkernel without
# optional networking or TLS dependencies.
raf = { package = "rust-actor-framework", version = "0.3" }

# For distributed clusters, mTLS, TCP/UDP brokers, and Prometheus metrics:
# raf = { package = "rust-actor-framework", version = "0.3", features = ["io", "tls", "tls-native-roots", "metrics", "serde-config"] }

[dev-dependencies]
# Enable deterministic virtual time and the single-step actor harness.
raf = { package = "rust-actor-framework", version = "0.3", features = ["test-util"] }
```

### 1.3 Feature Selection Matrix

| Feature | Default | Capability |
|---|---|---|
| `macros` | **Yes** | `#[derive(Protocol)]`; combining it with `remote` also exports `#[derive(WireCodec)]`. |
| `io` | No | Safe, non-blocking TCP/UDP brokers through `raf::io::{TcpServer, TcpClient, UdpEndpoint}`. |
| `remote` | No | Distributed calls, `WireCodec`, `WincodeCodec` and `SerdeWincodeCodec`, asynchronous DNS, lazy third-party connections, remote spawning, multi-hop routing, and version negotiation. |
| `tls` | No | Implies `remote`; enables `tokio-rustls` TLS/mTLS, DNS SNI and IP SAN verification, and ALPN `"raf/1"`. |
| `tls-native-roots` | No | Implies `tls`; enables `TlsCaBundle::from_native_roots()` for operating-system root certificates. |
| `metrics` | No | Instrumentation through `metrics = "0.24"`; disabled instrumentation compiles away. |
| `serde-config` | No | Derives `serde::{Serialize, Deserialize}` for `ActorSystemConfig` and `BlockingOptions`. |
| `test-util` | No | Enables `TestSystem`, `MockClock`, `Probe<P>`, and `TestActorHarness<A>`. |

## 2. ActorSystem Runtime Ownership: Owned vs Attached

RAF uses Tokio for asynchronous scheduling and supports both self-owned and externally owned runtimes.

### 2.1 Owned Mode (`ActorSystem::new` Outside a Tokio Runtime)

When called from a synchronous context without a current Tokio runtime, `ActorSystem::new` creates and owns a multi-thread Tokio runtime. `ActorSystemConfig::worker_threads` controls the worker count and defaults to `available_parallelism()`.

This mode suits standalone actor-based services that should manage their own runtime:

```rust
use raf::prelude::*;

fn main() -> Result<(), ActorError> {
    let cfg = ActorSystemConfig::production_defaults(ApplicationId::new(0x1001));
    let sys = ActorSystem::new(cfg)?;
    assert!(sys.is_owned_runtime());

    sys.block_on(async {
        // Spawn root actors or interact with them through sys.async_client().
    });

    // Wait for graceful Draining -> Kill -> Join processing and reclaim the
    // internally owned Tokio runtime.
    let _ = sys.shutdown_blocking();
    Ok(())
}
```

When `ActorSystem::new` is called while already inside a Tokio runtime, it attaches to that runtime instead of creating another one. Use an explicit `with_handle` call when runtime selection must be unambiguous.

### 2.2 Attached Mode (`ActorSystem::with_handle`)

To embed RAF into an existing `#[tokio::main]` application such as an Axum or Tonic service, pass its `tokio::runtime::Handle` to `ActorSystem::with_handle`.

Shutting down RAF drains and cleans up only the actors and connections managed by that actor system. It does not shut down the host's Tokio runtime:

```rust
use raf::prelude::*;

async fn run_inside_existing_tokio() -> Result<(), ActorError> {
    let handle = tokio::runtime::Handle::current();
    let sys = ActorSystem::with_handle(handle, ActorSystemConfig::default())?;
    assert!(!sys.is_owned_runtime());

    // Gracefully shut down this ActorSystem without shutting down the host.
    let _ = sys.shutdown().await;
    Ok(())
}
```

> **Cleanup safety net**: `ActorSystem` is a cloneable lightweight handle sharing a `SystemCoreRef`. Dropping the last handle triggers non-blocking background shutdown if the user did not explicitly shut down the system. Production code should still call `sys.shutdown().await` or `sys.shutdown_blocking()` and inspect the `Result<(), ShutdownError>`.

## 3. `ActorSystemConfig` and External Configuration with `serde-config`

RAF deliberately does not embed command-line parsing, environment-variable magic, or a TOML/YAML/HOCON parser in the microkernel. Runtime parameters are passed explicitly through the strongly typed `ActorSystemConfig` and checked with `config.validate()`.

- **Production preset**: `ActorSystemConfig::production_defaults(ApplicationId::new(0x2026))` enables `require_application_id_on_open = true`, rejecting listeners that use the default `ApplicationId(0)` and reducing accidental cross-cluster connections.
- **External configuration files**: With `serde-config`, `ActorSystemConfig` and `BlockingOptions` implement `Serialize` and `Deserialize`, including `#[serde(default)]` support. Applications can choose `toml`, `serde_json`, Figment, or another Serde-compatible loader before calling `ActorSystem::new(cfg)`.

```rust
use std::time::Duration;
use raf::prelude::*;

fn build_production_config() -> Result<ActorSystemConfig, ActorError> {
    let mut cfg = ActorSystemConfig::production_defaults(ApplicationId::new(0x4242));
    cfg.node_name = Some("order-engine-01".to_owned());
    cfg.worker_threads = Some(4);
    cfg.batch_size = 64;
    cfg.default_mailbox_capacity = Some(4_096);
    cfg.shutdown_timeout = Duration::from_secs(15);
    cfg.validate()?;
    Ok(cfg)
}
```

## 4. Recommended Construction Pattern: `XxxConfig + XxxActor::new(cfg)`

Actor structs directly own their business state within the actor control block; no separate boxed state object is required.

For actors with initial state, limits, or dependencies, use **`XxxConfig + #[inline]/const fn XxxActor::new(cfg)`**:

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Clone, Debug)]
pub struct RecordOrder {
    pub amount_cents: u64,
}

#[derive(Clone, Debug)]
pub struct GetStats;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "shop.order_ledger")]
pub enum LedgerProto {
    Record(RecordOrder),
    #[request(reply = (u64, u64))]
    GetStats(GetStats),
}

/// 1. Define a strongly typed configuration/initial-state object.
/// Add `#[derive(WireCodec)]` as well when using it for remote spawning.
#[derive(Clone, Debug)]
pub struct LedgerActorConfig {
    pub currency: String,
    pub initial_balance_cents: u64,
    pub max_order_cents: u64,
}

impl Default for LedgerActorConfig {
    fn default() -> Self {
        Self {
            currency: "USD".to_owned(),
            initial_balance_cents: 0,
            max_order_cents: 1_000_000,
        }
    }
}

/// 2. Store runtime state and immutable configuration directly in the actor.
pub struct LedgerActor {
    _currency: String,
    balance_cents: u64,
    order_count: u64,
    max_order_cents: u64,
}

impl LedgerActor {
    /// 3. Use `#[inline]` and, where possible, `const fn` to keep construction
    /// lightweight and optimizable.
    #[inline]
    pub fn new(cfg: LedgerActorConfig) -> Self {
        Self {
            _currency: cfg.currency,
            balance_cents: cfg.initial_balance_cents,
            order_count: 0,
            max_order_cents: cfg.max_order_cents,
        }
    }
}

impl Actor for LedgerActor {
    type Protocol = LedgerProto;
}

impl LedgerProtoHandler for LedgerActor {
    fn handle_record(&mut self, _ctx: &mut Context<Self>, msg: RecordOrder) {
        if msg.amount_cents <= self.max_order_cents {
            self.balance_cents += msg.amount_cents;
            self.order_count += 1;
        }
    }

    fn handle_get_stats(&mut self, _ctx: &mut Context<Self>, _msg: GetStats) -> (u64, u64) {
        (self.order_count, self.balance_cents)
    }
}

fn demo_spawn() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    sys.block_on(async {
        let cfg = LedgerActorConfig {
            initial_balance_cents: 500,
            ..Default::default()
        };
        let ledger = sys.spawn_ready(LedgerActor::new(cfg)).await.unwrap();
        let client = sys.async_client();
        client.mail(RecordOrder { amount_cents: 1_500 }).send(&ledger).unwrap();
        let (cnt, bal) = client
            .mail(GetStats)
            .request(&ledger, Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!((cnt, bal), (1, 2_000));
    });
    sys.shutdown_blocking().unwrap();
}
```

### Why Use This Pattern?

1. **Optimizable construction**: An inlined `new(cfg)` lets LLVM construct the actor directly in its destination storage without an additional abstraction layer.
2. **No runtime `Option<T>.unwrap()` for initialization**: Configuration construction is separate from runtime mutation. Two-phase initialization with `spawn_ready_with`, covered in the next chapter, avoids wrapping asynchronous dependencies in `Option<T>` merely to wait for startup.
3. **Consistent local and remote construction**: To spawn the same actor remotely, add `#[derive(WireCodec)]` to `LedgerActorConfig` and register a typed factory such as `sys.register_factory("ledger", |cfg: LedgerActorConfig| Ok(LedgerActor::new(cfg)), FactoryOptions::event())`.

Run the complete introductory examples with `cargo run --example basics_01_hello_world` and `cargo run --example basics_02_calculator_protocol`.
