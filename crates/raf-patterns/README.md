# `raf-patterns`

Zero-invasive worker pool routers and demand-driven `WorkPulling` patterns for [`rust-actor-framework`](../../README.md) (`raf`).

## Highlights

- **100% Safe Rust** (`#![forbid(unsafe_code)]`) with zero external heavy dependencies.
- **Stateless & Stateful Router Pools**:
  - `RoundRobinPool<P>` — lock-free atomic cursor cyclic dispatch across `ActorRef<P>` members.
  - `RandomPool<P>` — lock-free SplitMix64 PRNG routing (supports deterministic seeding for tests).
  - `ConsistentHashPool<P>` — deterministic virtual-node consistent hash ring minimizing key movement when workers join or leave.
  - `ScatterGatherPool<P>` — ergonomic wrapper over RAF's zero-`oneshot` `fan_out_request` (`select_all` and `select_any`).
- **Pull-Based Backpressure (`WorkPullingCoordinator<Job, Res>`)**:
  - Idle workers pull jobs from the coordinator on demand so slow workers are never overloaded.
  - Bounded pending job queue naturally exerts backpressure (`ErrorCode::MailboxFull`) on bursty producers.
  - Monitors registered workers via RAF `Context::monitor` (`Down`), automatically evicting crashed workers, failing orphaned in-flight leases immediately (`ErrorCode::RequestReceiverDown`), and supporting dynamic worker registration and removal.

## Quick Example

Run the bundled end-to-end example:

```bash
cargo run -p raf-patterns --example work_pulling_and_router
```

## License

Dual-licensed under `MIT OR Apache-2.0`.
