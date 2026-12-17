# `raf-flow`

Demand-driven reactive stream combinators built on `raf::lockfree::SpscRing`, `futures_core::Stream`, and `Context::consume_stream` for [`rust-actor-framework`](../../README.md) (`raf`).

## Highlights

- **100% Safe Rust** (`#![forbid(unsafe_code)]`) with zero busy-wait polling.
- **Strict Demand-Driven Pull Backpressure**:
  - `Flow<T>` implements `futures_core::Stream<Item = T>` directly.
  - Even 1,000,000+ elements pushed toward a slow async actor with `mailbox_capacity = 2` maintain strictly bounded `O(batch_credits)` memory and zero dropped messages.
- **Composable Operators**:
  - Sources: `Flow::from_stream`, `Flow::from_spsc`, `Flow::spsc_channel`, `Flow::from_iter`
  - Transforms: `map`, `filter`, `batch(max_items, max_wait)`, `buffer_bounded(capacity)`, `throttle(max_per_interval, interval)`, `merge(other)`
  - Actor Sink: `consume_on(ctx, batch_credits, map_item, on_done)` (and `consume_on_with_keepalive`)

## Quick Example

```bash
cargo run -p raf-flow --example flow_pipeline
```

## License

Dual-licensed under `MIT OR Apache-2.0`.
