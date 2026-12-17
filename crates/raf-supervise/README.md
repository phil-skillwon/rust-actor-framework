# `raf-supervise`

Erlang/OTP-style supervision trees, exponential backoff restart policies, and heterogeneous actor termination barriers for [`rust-actor-framework`](../../README.md) (`raf`).

## Highlights

- **100% Safe Rust** (`#![forbid(unsafe_code)]`) built directly on RAF's `Context::spawn_monitored`, `Down`, `ExitReason`, and abstract `Clock` (100% compatible with `TestSystem` + `MockClock` deterministic virtual-time testing).
- **Three OTP Supervision Strategies (`SupervisionStrategy`)**:
  - `OneForOne` — restarts only the failed child.
  - `OneForAll` — stops all active siblings cleanly (detaching old monitors first to avoid cascade storms) and restarts eligible children in declaration order.
  - `RestForOne` — leaves earlier children untouched and restarts the failed child plus all children declared after it in order.
- **Per-Child Lifecycle Modes (`RestartMode`)**:
  - `Permanent` — always restarted (unless shutting down).
  - `Transient` — restarted only on abnormal crashes (`Panic`, `Failed`, `Kill`, etc.), never on `Normal` or `UserShutdown`.
  - `Temporary` — never restarted and never counts against restart intensity.
- **Exponential Backoff & Sliding Window Intensity (`RestartPolicy`)**:
  - Bounded exponential backoff (`initial_backoff ..= max_backoff`) that automatically resets once the system stays healthy for `within`.
  - Exceeding `max_restarts` within `within` stops all managed children and escalates `ExitReason::Failed(ErrorCode::SpawnCapacityExceeded)` to any parent supervisor.
- **Protocol-Erased Drain Barrier (`await_all_actors_done`)**:
  - Event-driven wait for any heterogeneous `&[ActorAddr]` slice to finish teardown within `timeout`.

## Quick Example

```bash
cargo run -p raf-supervise --example otp_supervisor_tree
```

## License

Dual-licensed under `MIT OR Apache-2.0`.
