# `raf-metrics-prometheus`

[![Crates.io](https://img.shields.io/crates/v/raf-metrics-prometheus.svg)](https://crates.io/crates/raf-metrics-prometheus)
[![docs.rs](https://docs.rs/raf-metrics-prometheus/badge.svg)](https://docs.rs/raf-metrics-prometheus)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-green.svg)](../../README.md#safety-toolchain--license)

`raf-metrics-prometheus` is a lightweight Prometheus exporter companion to [`rust-actor-framework` (`raf`)](../../README.md). It uses safe Rust throughout and declares `#![forbid(unsafe_code)]`.

## Highlights

- **No heavy web framework dependencies**: No Axum, Hyper, or Tower dependency, keeping compile times and the attack surface small.
- **Ready-to-use latency histograms**: Provides default buckets from `10µs` to `1.0s` for `raf.actor.batch_duration_seconds`. `PrometheusConfig` supports custom buckets with strict monotonicity validation.
- **On-demand Linux `/proc/self` telemetry**: Scraping refreshes process metrics at up to 1 Hz by default, including `raf_process_resident_memory_bytes` using the kernel's actual page size, `raf_process_open_fds`, and subsecond monotonic `raf_process_cpu_seconds_total`. No background polling thread is required.
- **Embedded and standalone export modes**:
  1. **Embedded rendering**: Call `PrometheusExporterHandle::render_async().await`, or use synchronous `render()` with periodic `run_upkeep()`, and embed the standard `text/plain; version=0.0.4` response in your own HTTP service.
  2. **Standalone HTTP exporter**: Call `spawn_http_exporter` or `spawn_http_exporter_bound` to start `GET /metrics` and `GET /healthz` endpoints tied to `ActorSystem::wait_shutdown`. Includes an `8 KiB` request-header limit, a `2s` header-read timeout, and a separate `/metrics` concurrency limiter so slow scrapes do not starve health probes.

## Getting Started

Enable the main crate's `metrics` feature and add this package in `Cargo.toml`:

```toml
[dependencies]
raf = { package = "rust-actor-framework", version = "0.3", features = ["metrics"] }
raf-metrics-prometheus = "0.3"
```

```rust,no_run
use std::net::SocketAddr;
use raf::prelude::*;
use raf_metrics_prometheus::install_recorder;

fn main() -> Result<(), ActorError> {
    // Install the global Prometheus recorder and enable Linux process metrics.
    let prom = install_recorder(true)?;

    // Start the actor system and bind the exporter to a loopback address.
    let sys = ActorSystem::new(ActorSystemConfig::default())?;
    let bind_addr: SocketAddr = "127.0.0.1:9100".parse().unwrap();
    let (bound_addr, _exporter) = prom.spawn_http_exporter_bound(&sys, bind_addr)?;
    println!("Prometheus exporter listening on http://{bound_addr}/metrics");

    // Metrics can also be rendered directly from asynchronous code.
    sys.block_on(async {
        let text = prom.render_async().await;
        assert!(text.is_empty() || text.contains("raf"));
    });

    let _ = sys.shutdown_blocking();
    Ok(())
}
```

> **Security note**: The standalone HTTP exporter provides unauthenticated plaintext `GET /metrics` and `GET /healthz` endpoints. In production, bind only to a loopback or isolated management interface, or place the exporter behind a reverse proxy that provides TLS and authentication.

Run the complete example:

```bash
cargo run -p raf-metrics-prometheus --example prometheus_metrics
```

## License

Dual-licensed under [MIT](../../LICENSE-MIT) or [Apache-2.0](../../LICENSE-APACHE), at your option.
