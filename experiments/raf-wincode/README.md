# RAF wincode experiment

This standalone workspace compares [wincode 0.6.3](https://docs.rs/wincode/0.6.3/wincode/) with the built-in `raf_binary` codec on the same Rust payload types. The candidate uses RAF's existing manual remote protocol API. The package is unpublished, outside the release workspace and excluded from the main crate archive. Neither the default features nor the wire formats of published crates change.

## Run from this directory

```bash
cargo test --locked
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo deny --locked --all-features check
cargo bench --locked --bench compare -- --test
```

For measurements, choose five available physical cores on one NUMA node, leave other workloads idle and save stdout outside the checkout. For example, on a Linux host with physical cores 0 through 4 available together, run

```bash
output="$(mktemp -d)"
taskset -c 0-4 cargo bench --locked --bench compare > "$output/run-1.csv"
taskset -c 0-4 cargo bench --locked --bench compare > "$output/run-2.csv"
taskset -c 0-4 cargo bench --locked --bench compare --features alloc-stats > "$output/allocations.csv"
python3 summarize.py "$output/run-1.csv" "$output/run-2.csv" "$output/allocations.csv"
```

## What is measured

Both protocols have the same variant IDs, handler bodies and typed replies. The local experimental codec ID is `0x5743`. Each payload gets its own preflight checks and a round-trip equality check before measurement.

| Case | Contents |
|---|---|
| `tick` | 32 bytes of fixed-width numeric fields |
| `book` | Nested order book with a data-carrying enum, optional string and 16 price levels |
| `numbers` | Tag and 1,024 `u32` values |
| `words` | Tag and 131,072 `u64` values (1 MiB of data) |
| `blob` | Tag and a 1,000,000-element `Vec<u8>` |
| `shared` | Tag and 1,000,000 bytes using each codec's built-in `Bytes` decoder |
| `borrowed` | Same bytes, with a wincode borrowed view and RAF's frame sharing policy |

- The encode loop reuses a preallocated `BytesMut`. The decode loop supplies a reference-counted frame and drops each decoded result. Both construct a new RAF context per operation. Body sizes exclude RAF headers.
- The network runs use two actor systems with two Tokio workers each in one process, connected over real loopback TCP or mutually authenticated TLS. Both protocols use the same connection. Setup, certificate generation, handshake and warmup occur outside timed loops. One request is outstanding at a time. Each reply becomes the next request, avoiding an extra client-side copy.
- Six trials alternate which codec runs first. Network p50 and p99 are nearest-rank quantiles for each trial. The summary uses medians of trial results. These are sequential round trips, so throughput here does not measure saturation under concurrent load.
- `alloc-stats` enables separate process-wide allocation plus reallocation counting for two trials. Network counts include runtime activity and may vary. Keep the instrumented run separate from latency measurements.
- `--test` is a smoke check with three iterations per trial. Its timings are unsuitable for comparison.

## Boundaries

[The adapter](src/lib.rs) writes directly into RAF frames and consumes one complete request or reply body. [The protocol definitions](support/mod.rs) show how to supply a finite schema, static depth bound and validation of dynamic lengths against the remaining input and RAF's cumulative element quota. The `borrowed` case maps an inbound `(u64, &[u8])` view to owned `Bytes` via `DecodeCtx::slice_or_copy`, preserving the small-field retention limit.

Adding a schema requires reviewing its size, depth, tags, allocation bounds and borrowed layout. A derive alone cannot enforce RAF's structural limits. This experiment does not handle recursive schemas, collections of zero-width elements, embedded actor references, or arbitrary Serde representations. The two protocols have distinct identities and never negotiate a silent format change.

The experiment has an independent dependency audit. Only wincode may pull in `thiserror` here. The release workspace retains its own dependency policy.
