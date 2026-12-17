# `raf-console`

Lightweight, zero-TUI runtime observability library and CLI for [`rust-actor-framework`](../../README.md) (`raf`).

## Highlights

- **100% Safe Rust** (`#![forbid(unsafe_code)]`) with **zero** external CLI, JSON, HTTP, or TUI crates (`clap`, `ratatui`, `reqwest`, and `serde_json` free).
- **Direct Runtime Introspection**: Renders `ActorSystem::snapshot()` (`SystemSnapshot`) into clean aligned plain-text tables or RFC 8259 JSON.
- **Native `tokio::net::TcpStream` Prometheus `/metrics` Scraper**: Pulls and parses standard Prometheus exposition metrics (`GET /metrics`, supporting both `Content-Length` and `Transfer-Encoding: chunked`) with strict `4 MiB` response bounds.
- **CLI Modes**:
  - `raf-console --demo --snapshot-once` (or `--json`)
  - `raf-console --demo --watch 500ms --iterations 3`
  - `raf-console --metrics-url http://127.0.0.1:9100/metrics --snapshot-once`

## Quick Example

```bash
cargo run -p raf-console --example console_demo
cargo run -p raf-console -- --demo --snapshot-once
```

## License

Dual-licensed under `MIT OR Apache-2.0`.
