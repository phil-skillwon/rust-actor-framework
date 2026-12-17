#!/usr/bin/env bash
# Automated compile & bounded-timeout runtime smoke gate for all RAF workspace examples (`S69`).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "==> [1/2] Compiling all workspace examples & CLI binary under --all-features..."
cargo build --workspace --examples --bins --all-features

echo "==> [2/2] Running layered core & companion examples with 15s per-example timeout..."
ROOT_EXAMPLES=(
  "ping_pong"
  "blocking_worker"
  "multicast_group"
  "distributed_cluster"
  "basics_01_hello_world"
  "basics_02_calculator_protocol"
  "basics_03_request_and_errors"
  "basics_04_delegating"
  "basics_05_promises_deferred"
  "basics_06_state_machine_stash"
  "basics_07_timers_and_idle_timeout"
  "basics_08_lifecycle_link_monitor"
  "basics_09_blocking_and_scoped"
  "basics_10_async_client_and_companion"
  "basics_11_infinite_timeout"
  "concurrency_01_fan_out_select"
  "concurrency_02_backpressure_send_async"
  "concurrency_03_multicast_broadcast"
  "concurrency_04_consume_stream"
  "concurrency_05_dedicated_thread_worker"
  "concurrency_06_actor_pipeline"
  "concurrency_07_dining_philosophers"
  "io_01_tcp_echo_server_and_client"
  "io_02_tcp_broker_length_prefixed"
  "io_03_udp_datagram_broker"
  "remoting_01_distributed_calculator"
  "remoting_02_remote_spawn_stateful"
  "remoting_03_three_node_lazy_mesh"
  "remoting_04_dns_and_mtls"
  "remoting_05_multi_hop_routed"
  "remoting_06_rolling_upgrade_versions"
  "testing_01_deterministic_mock_clock"
  "testing_02_single_actor_harness"
)

for ex in "${ROOT_EXAMPLES[@]}"; do
  echo "  -> running root example: $ex"
  timeout 15s cargo run --quiet --all-features --example "$ex" >/dev/null
done

COMPANION_EXAMPLES=(
  "raf-metrics-prometheus:prometheus_metrics"
  "raf-patterns:work_pulling_and_router"
  "raf-supervise:otp_supervisor_tree"
  "raf-flow:flow_pipeline"
  "raf-console:console_demo"
)

for pair in "${COMPANION_EXAMPLES[@]}"; do
  pkg="${pair%%:*}"
  ex="${pair##*:}"
  echo "  -> running companion example: $pkg :: $ex"
  cargo build --quiet -p "$pkg" --all-features --example "$ex"
  timeout 15s cargo run --quiet -p "$pkg" --all-features --example "$ex" >/dev/null
done

echo "  -> running raf-console CLI smoke (--demo --snapshot-once --json)"
cargo build --quiet -p raf-console --all-features --bin raf-console
timeout 15s cargo run --quiet -p raf-console --all-features --bin raf-console -- --demo --snapshot-once --json >/dev/null

echo "PASS: all ${#ROOT_EXAMPLES[@]} root examples, ${#COMPANION_EXAMPLES[@]} companion examples, and raf-console CLI exited 0 within budget."
