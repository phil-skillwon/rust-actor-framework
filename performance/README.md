# RAF Performance Baselines

This directory contains the public benchmark methodology and the frozen CI
performance baseline used by `scripts/check_perf_regression.py`.

The full engineering and validation policy is documented in
[`doc/spec/06-engineering/SPEC.md`](../doc/spec/06-engineering/SPEC.md).

## Reference Hardware

- **CPU**: 2 × Intel Xeon E5-2680 v4 @ 2.40GHz, with two NUMA nodes.
- **Operating system**: Linux x86_64.
- **Reference toolchain**: `rustc 1.100.1`, Rust Edition 2024, release/bench
  profile.

These details describe the recorded baseline host. They are not minimum hardware
requirements for using RAF.

## Regression Policy

- Throughput decrease beyond 5% relative to `baseline.json` requires review.
- p99 latency increase beyond 10% requires review.
- Memory usage increase beyond 10% requires review.

See the benchmark sources in `benches/` and
[`doc/user/09-performance-and-tuning.md`](../doc/user/09-performance-and-tuning.md)
for workload and tuning guidance.

## Files

- `baseline.json`: Current CI performance baseline.
- `baseline_v0.1.0.json`: Historical internal-milestone baseline retained for
  comparison.

Raw tournament archives and machine-specific working files are maintained in
the separate internal archive. Public benchmark changes should include a
reproducible workload, documented test conditions, and a reviewed summary of
the results.

## Experimental codecs

The repository includes a [standalone wincode comparison](https://github.com/rust-actor-framework/rust-actor-framework/tree/main/experiments/raf-wincode)
with paired encode, decode, TCP and mutual TLS measurements. It runs separately
from the release workspace and does not update the CI baseline.
