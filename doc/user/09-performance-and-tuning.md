# 09. Performance Profiling and Tuning

[← Previous: 08. Observability and deterministic testing](08-observability-and-testing.md) · [Documentation index](README.md) · [Next: 10. Migrating from C++ CAF →](10-migrating-from-caf.md)

RAF's default configuration is designed for high-throughput actor workloads, but optimal settings depend on message sizes, handler costs, connection topology, hardware, and latency requirements. This chapter provides five practical tuning dimensions. Validate changes with the repository benchmarks and representative application traffic.

## 1. Keep Protocol Enums Compact

RAF stores the static protocol enum `P` inline in the mailbox's `Envelope<P>`, avoiding a `Box` allocation for every message. **An enum's in-memory size is determined by its largest variant**, so one large cold variant can enlarge every small hot message.

- **Guideline**: Keep frequently used protocol enums compact. Measure `size_of::<P>()` and the complete envelope rather than relying only on a field-count heuristic.
- **Compile-time guard**: Add `#[protocol(name = "...", max_inline_size = 64)]` or another explicit limit appropriate for the protocol. The default limit is 256 bytes. If a future change introduces an unexpectedly large variant, `raf-macros` rejects it at compile time.
- **Shrink cold large variants**: Put initialization snapshots or large configurations behind `Box<LargeConfig>`, `Arc<LargePayload>`, or `bytes::Bytes` so the enum carries a pointer rather than the entire value:

```rust
use std::sync::Arc;
use raf::prelude::*;

#[derive(Clone, Debug)]
pub struct Tick {
    pub price_ticks: i64,
    pub qty: u32,
}

#[derive(Clone, Debug)]
pub struct FullOrderBookSnapshot {
    pub bids: [i64; 128],
    pub asks: [i64; 128],
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "trading.md", max_inline_size = 64)]
pub enum MarketDataProto {
    /// Frequent small variant with no heap allocation.
    OnTick(Tick),
    /// Infrequent large snapshot shared through an `Arc` pointer.
    OnSnapshot(Arc<FullOrderBookSnapshot>),
}
```

## 2. Select the Mailbox Policy by Workload

`ActorRef<P>` deliberately has no queue-type generic. Select a policy at the protocol level with `#[protocol(..., mailbox = "...")]` or per actor through `SpawnOptions::mailbox_policy(...)`.

| `MailboxPolicy` | Ordering semantics | Memory behavior | Best suited for |
|---|---|---|---|
| **`StrictFifo`** *(default)* | Strict global linearizable FIFO | No mandatory large preallocation; with a bounded capacity `cap <= 4_096` and estimated preallocation `<= 512 KiB`, it automatically selects `BoundedMpmcRing` | General stateful actors and ordinary business workflows |
| **`BoundedRing(cap)`** | Strict global linearizable FIFO | Preallocates `cap` ring slots; the high-priority lane is lazily allocated | Latency-sensitive actors that need explicit overload protection and bounded memory |
| **`UnorderedSharded`** | FIFO per producer OS thread; no global ordering across producer threads | Dynamically allocates per-producer shards and reclaims them when threads exit | Many-to-one aggregation, metrics, audit collection, stateless routing, and commutative/idempotent work where cross-producer ordering is unnecessary |

### Why the Automatic Ring Threshold Uses Capacity and Byte Limits

A system with 100,000 mostly idle session actors must not eagerly allocate a huge ring for each one. The `4_096`-slot and `512 KiB` automatic-selection limits balance fast bounded mailboxes against the memory footprint of many idle actors.

A deliberately large singleton hotspot can opt into `MailboxPolicy::BoundedRing(65_536)` explicitly after measuring its memory requirements.

See the current [performance baseline](../../performance/baseline.json) and benchmark sources for representative measurements. Throughput rankings are workload- and hardware-specific.

## 3. Mixed Protocols and the Batch-Yield Budget

- **Prefer synchronous or per-variant `#[variant(async)]` handlers when appropriate**: Do not mark an entire protocol `#[protocol(..., async)]` if none of its handlers needs `.await`. Synchronous variants can use the stack-based batch fast path in `AllSync` and `Mixed` modes.
- **Tune `ActorSystemConfig::batch_size` (default `64`)**:
  - Larger values such as `128` or `256` can reduce scheduler transitions for throughput-oriented batch processing.
  - Smaller values such as `16` or `32` reduce the time one actor can occupy a worker before yielding, which can improve queuing latency for other actors.

Measure both throughput and tail latency. Increasing the batch budget is not a free improvement when handlers perform substantial work.

## 4. Distributed Networking and Large Frames

1. **Evaluate `codec = "raf_binary"` + `#[derive(WireCodec)]` + `bytes::Bytes`**:
   - The handwritten codec avoids Serde visitor overhead and supports direct buffer encoding.
   - For image, audio, columnar, and other binary payloads, `Bytes` allows zero-copy slicing of an inbound frame when the backing-buffer retention policy permits it.
2. **Use `#[broadcast]` + `Multicaster<P>` for remote fan-out**:
   - For large payloads (`>= 1 KiB`), the multicaster can encode once and share the payload through segmented frames and vectored writes instead of serializing or deep-copying it independently for every subscriber.
3. **Offload large complex frame decoding selectively (`large_frame_decode_offload_bytes`)**:
   - The default `None` decodes inline on the connection reader, avoiding a cross-thread hop.
   - If occasional multi-MiB frames contain expensive nested structures, a threshold such as `Some(256 * 1024)` can move decoding to blocking workers while preserving FIFO order for the same `(source, destination)` pair.
   - A connection runs a bounded number of decode lanes and applies a shared 32 MiB queue/execution budget. An empty queue can accept one otherwise-valid frame larger than that budget. Memory allocated internally by a user decoder is outside the frame queue budget.
   - Reader shutdown attempts a bounded drain, limited by `connection_timeout` to between 250 ms and 5 seconds. Remaining queued frames are cleaned up and late business delivery is discarded after decode returns. User code running on a blocking thread still runs until it returns, so decoders must not wait indefinitely or perform unsafe external side effects.

## 5. NUMA and Benchmark Methodology

On dual-socket Xeon/EPYC servers, cross-NUMA memory access and cache-line contention can dominate microbenchmarks and low-latency networking:

1. **CPU frequency and sleep states**: Linux dynamic frequency scaling and deep C-state entry can introduce substantial variance into short bursty benchmarks. Use a documented performance governor configuration for controlled performance hosts.
2. **NUMA affinity**: If a process needs only `4–8` Tokio workers, use `numactl --cpunodebind=0 --membind=0` or `taskset` to pin it to isolated physical cores on one NUMA node. Compare this against the unbound configuration using representative traffic.
3. **Measure before adding prefetch intrinsics**: Modern x86_64 and ARM64 hardware prefetchers often handle sequential queue traversal well. Explicit software prefetch can increase cross-core cache-line contention. RAF evaluates such experiments through A/B benchmarks and retains them only when the measured benefit justifies their complexity.
4. **Report complete conditions**: Record the commit, compiler, features, hardware, CPU affinity, warmup, sample count, message sizes, and run-to-run variance. A single best run is not a reliable performance baseline.
