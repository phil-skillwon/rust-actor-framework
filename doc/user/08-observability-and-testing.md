# 08. Observability and Deterministic Testing

[← Previous: 07. Official companion crates](07-ecosystem-crates.md) · [Documentation index](README.md) · [Next: 09. Performance profiling and tuning →](09-performance-and-tuning.md)

Reliable systems must be observable and testable as well as fast. This chapter introduces RAF's optional telemetry, point-in-time `SystemSnapshot`, deterministic testing with `TestActorHarness<A>` and `TestSystem`/`MockClock`/`Probe<P>`, and the concurrency and memory-safety verification toolchain.

## 1. Runtime Inspection with `ActorSystem::snapshot()`

`sys.snapshot()` is available whether or not `feature = "metrics"` is enabled. It returns a structured point-in-time `SystemSnapshot` containing:

- **Local runtime state**: `node_id`, `instance_nonce`, `application_id`, `uptime`, `is_shutting_down`, `active_user_actors`, `active_hidden_actors`, `active_blocking_actors`, `active_detached_tasks`, `in_flight_user_requests`, `in_flight_internal_requests`, `registered_names`, and `endpoint_directory_entries`.
- **Distributed topology (`feature = "remote"` )**: `open_listeners`, `exported_actors`, `active_remote_proxies`, and `connected_peers: Vec<PeerSnapshot>` with peer and outbound-queue information.

Integration and chaos tests can assert convergence invariants such as `snap.active_user_actors == 0 && snap.in_flight_user_requests == 0` after teardown, exposing retained handles or uncleared request slots.

A snapshot is a diagnostic view, not a transactionally consistent pause of the entire system. Use lifecycle barriers when a test requires a precise completion order.

## 2. Optional Core Metrics (`feature = "metrics"`)

With `metrics` disabled by default, the internal telemetry facade compiles to no-op inline functions and zero-sized placeholders. Enable `metrics` and install a recorder through `raf-metrics-prometheus` to collect the core metrics. Batch-level metrics are aggregated, and histogram sampling is controlled by `ActorSystemConfig::metrics_sample_rate_mask` (`0x3F` samples one batch in 64 by default; `0` samples every batch).

| Metric (`raf::telemetry::names`) | Type | Labels | Operational meaning |
|---|---|---|---|
| `raf.system.active_actors` | Gauge | `kind="event"\|"blocking"\|"companion"`, `hidden` | Live actors by execution kind and hidden status |
| `raf.system.detached_tasks` | Gauge | — | Active `spawn_detached` / `pipe_to_self` tasks |
| `raf.actor.processed_messages_total` | Counter | `protocol` | Processed business messages by protocol |
| `raf.actor.batch_duration_seconds` | Histogram | `protocol` | Actor batch execution-time distribution |
| `raf.actor.mailbox_full_rejections_total` | Counter | `protocol` | Bounded-mailbox `MailboxFull` rejections |
| `raf.actor.panics_total` | Counter | `protocol`, `hook="on_start"\|"handler"\|"on_exit"\|"drop"` | Actor panics captured by the microkernel |
| `raf.request.in_flight` | Gauge | `class="user"\|"internal"` | Current pending request slots by quota class |
| `raf.request.timeouts_total` | Counter | — | Requests that timed out |
| `raf.clock.scheduled_entries` | Gauge | — | Active entries held by the timing-wheel clock |
| `raf.remote.active_connections` | Gauge | `transport="tcp"\|"tls"` | Active negotiated remote connections |
| `raf.remote.frames_total` | Counter | `direction="tx"\|"rx"`, `lane="control"\|"high"\|"normal"` | Remote frame traffic by direction and lane |
| `raf.remote.bytes_total` | Counter | `direction="tx"\|"rx"` | Remote wire traffic in bytes |

On Linux, `raf-metrics-prometheus` additionally collects process memory, open-file-descriptor, and CPU metrics on demand with a bounded refresh rate.

## 3. Two Levels of Deterministic Testing (`feature = "test-util"`)

Using `tokio::time::sleep(Duration::from_millis(500))` to wait for concurrent behavior slows CI and creates timing-sensitive flaky tests. RAF provides two complementary deterministic test levels without adding production hot-path instrumentation.

### Level 1: `TestActorHarness<A>` for Single-Actor Steps and State Inspection

For a complex state machine, stash replay, or idle-timeout behavior, `TestActorHarness<A>` drives an actor on the current test thread instead of scheduling it onto a shared worker pool. Tests can inspect private actor fields between messages through `harness.actor()`:

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Clone, Debug)]
struct AddScore(u32);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.score_actor")]
enum ScoreProto {
    Add(AddScore),
    Expire,
}

struct ScoreActor {
    score: u32,
    expired: bool,
}

impl Actor for ScoreActor {
    type Protocol = ScoreProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let _ = ctx
            .mail(ScoreProto::Expire)
            .delay(Duration::from_secs(3600))
            .weak_self()
            .send(&ctx.self_ref());
        Ok(())
    }
}

impl ScoreProtoHandler for ScoreActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: AddScore) {
        self.score += msg.0;
    }

    fn handle_expire(&mut self, _ctx: &mut Context<Self>) {
        self.expired = true;
    }
}

// Use this test with `features = ["test-util"]`.
fn test_single_step_and_virtual_hour() {
    let test_sys = TestSystem::new();
    let mut harness = raf::test_util::TestActorHarness::start(
        &test_sys,
        ScoreActor { score: 0, expired: false },
    )
    .unwrap();

    // Execute exactly one message at a time and inspect state after each step.
    harness.push(AddScore(10)).unwrap();
    harness.push(AddScore(32)).unwrap();

    assert!(harness.step_one());
    assert_eq!(harness.actor().score, 10);

    assert!(harness.step_one());
    assert_eq!(harness.actor().score, 42);
    assert!(!harness.step_one());

    // Advance virtual time by one hour and drain due timers without waiting
    // for a real hour.
    let fired_steps = harness.advance_and_drain(Duration::from_secs(3600), 16);
    assert!(fired_steps >= 1);
    assert!(harness.actor().expired);

    let exit = harness.stop(ExitReason::Normal);
    assert_eq!(exit, ExitReason::Normal);
    test_sys.shutdown().unwrap();
}
```

Run `cargo run --features test-util --example testing_02_single_actor_harness` for the complete example.

### Level 2: `TestSystem` + `MockClock` + `Probe<P>` for Multi-Actor Coordination

Use this level to verify timeout/retry behavior, heartbeat interactions, and `Down` notifications across multiple event and blocking actors:

```rust
use std::time::Duration;
use raf::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Heartbeat(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "test.probe_demo")]
enum WatchProto {
    Beat(Heartbeat),
}

fn test_multi_actor_with_probe() {
    let ts = TestSystem::new();
    ts.block_on(async {
        let probe: Probe<WatchProto> = ts.spawn_probe().unwrap();

        // Schedule a message that reaches the probe after 30 virtual seconds.
        let _ = anon_mail(Heartbeat(7))
            .delay(ts.system(), Duration::from_secs(30))
            .send(probe.actor_ref())
            .unwrap();

        // At 29 seconds, the probe has not received the message.
        ts.advance_async(Duration::from_secs(29)).await;
        probe.assert_quiescent(3).await;

        // Advancing one more second crosses the deadline.
        ts.advance_async(Duration::from_secs(1)).await;
        let obs = probe
            .assert_next(Duration::from_secs(1), |m| matches!(m, WatchProto::Beat(Heartbeat(7))))
            .await;
        assert!(obs.sender.is_none());
    });
    ts.shutdown().unwrap();
}
```

Run `cargo run --features test-util --example testing_01_deterministic_mock_clock` for the complete example.

## 4. Concurrency and Memory-Safety Verification

RAF contributors can reproduce the core validation suite with the following tools:

1. **Loom concurrency models**: Exercise `RefCountCore`, `SingleConsumerWaker`, `SpscRing`, `BoundedMpmcRing`, sharded queues, and weak-memory-order interleavings:

   ```bash
   RUSTFLAGS="--cfg loom" cargo test --release --test loom_primitives
   ```

2. **Miri in Stacked Borrows and Tree Borrows modes**: Check pointer lifetimes, alignment, aliasing, and unsafe hot-path invariants:

   ```bash
   cargo +nightly miri test --features remote --lib -- lockfree:: codec:: runtime::control_block:: actor::context:: actor::recipient:: mailbox:: request::pending:: remote::frame::
   MIRIFLAGS="-Zmiri-tree-borrows" cargo +nightly miri test --features remote --lib -- lockfree:: codec:: runtime::control_block:: actor::context:: actor::recipient:: mailbox:: request::pending:: remote::frame::
   ```

3. **Fuzzing (`fuzz/`)**: Exercise `fuzz_frame_header`, `fuzz_remote_codec` (including malformed and nested `ReservedRouted` input), and `fuzz_io_read_policy`:

   ```bash
   cd fuzz && cargo +nightly fuzz run fuzz_remote_codec -- -max_total_time=60
   ```

4. **Multi-process chaos and soak tests**: Check that RSS, file descriptors, actor counts, pending requests, and registry entries converge after reconnects, process restarts, and backpressure bursts:

   ```bash
   cargo test --release --all-features --test soak_runner
   ```

Long-running fuzzing and ignored release-soak scenarios should also be run according to the release checklist before a production release.
