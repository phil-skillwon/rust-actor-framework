# Risks and Limitations

[Specification index](../README.md)

This document records important residual limits that remain after normal validation. It is not a substitute for the user manual or the security policy.

## 1. Identity and Protocol Risks

| Risk | Impact | Mitigation and residual limitation |
|---|---|---|
| Random `NodeId(u64)` collision | Routing or proxy identity confusion | `InstanceNonce` detects a conflicting directly connected incarnation; probabilistic uniqueness is not a global uniqueness proof |
| `ProtocolId(u64)` collision | Incorrect protocol selection | Local registration checks identity and wire name; deployment review is still required for types not registered together |
| `VariantId(u32)` collision | Incorrect variant selection | Compile-time collision checks within a protocol and explicit stable IDs for compatibility |
| Schema evolution | Old peers may fail to decode or may interpret data differently | Protocol versions, compatible ranges, version-aware decoding, golden vectors, and cross-version integration tests |
| Untrusted binary input | Memory, CPU, or stack exhaustion | Frame limits, structural depth limits, collection and ZST budgets, actor-reference quotas, bounded allocation, and fuzzing |
| Network write backlog | Memory growth and send latency | Bounded frame/byte queues, separate control/response lanes, explicit backpressure, and timeout handling |
| Large frames | Head-of-line blocking and allocation peaks | Frame limits, buffer reclamation, selective decode offload, and application-level chunking where necessary |

A hash or random identifier is not an authentication credential. Untrusted networks require TLS/mTLS and application authorization.

## 2. Local Runtime Risks

| Risk | Impact | Required handling |
|---|---|---|
| Continuous `High` traffic | `Normal` starvation | Limit urgent traffic and measure queue latency |
| Unbounded default mailbox | Memory growth and queuing delay | Select bounded capacity and use asynchronous or credit-based backpressure |
| Slow asynchronous handler | Ordinary messages wait behind the current handler | Move independent work to `pipe_to_self` or another appropriate worker without re-entering actor state |
| Strong registry/export/subscription references | Actor remains alive unexpectedly | Explicitly unregister, unpublish, unsubscribe, or stop the actor |
| Deferred response never delivered | Request waits until another terminal path | Use `ResponsePromise` drop protection and request deadlines |
| Infinite request timeout | Pending capacity remains occupied | Retain quotas and rely on cancellation, target termination, and disconnect handling |
| Blocking actor proliferation | OS-thread and memory exhaustion | Limit dedicated-thread actors and configure stack sizes appropriately |
| Blocking external I/O | Shutdown cannot preempt the syscall | Use external timeouts and return periodically to the actor loop |
| `on_exit` panic | Cleanup failure risk | Runtime guards preserve subsequent cleanup and finalize at most once |
| `panic = "abort"` | No actor-level panic recovery | Use the required `panic = "unwind"` configuration |
| Oversized protocol enum | Larger mailbox slots and poorer cache locality | Measure sizes, enable `max_inline_size`, and box large cold variants |
| Heavy generic/macro expansion | Compile-time and binary-size growth | Measure release builds and control protocol complexity |

## 3. Distributed Lifecycle and Failure Risks

| Risk | Impact | Required handling |
|---|---|---|
| Network partition mistaken for process death | Incorrect cleanup or failover | `NodeDown` means unreachable, not proven dead; use leases/fencing where necessary |
| `NodeDown` precedes ordered actor traffic | Notification ordering surprise | Distinguish node-level failure detection from the proxy's ordered `Down` barrier |
| Ordered proxy `Down` waits behind backlog | Delayed actor-death observation | Use urgent monitoring when the explicit semantics call for it |
| Lost messages after disconnection | Missing side effects | Delivery is at-most-once; requests fail explicitly and applications reconcile state |
| Timeout or disconnect with unknown outcome | Retry can duplicate a side effect | Use idempotency keys, deduplication, and reconciliation before retrying |
| Stale proxy after reconnection | Sending through an invalid old route | Obtain a fresh proxy through connect and remote lookup; old generations do not resurrect |
| Unpublish propagation delay | A peer may briefly still hold the old proxy | Use export generations and ordered revocation; publication APIs do not wait for global acknowledgement |
| Partial broadcast failure | Some members do not receive a message | Inspect delivery reports; use a separate reliable protocol if required |
| Third-party lazy-connect failure | A propagated actor reference is unusable | Handle `NoRouteToReceivingNode` and provide an accessible advertised endpoint |
| Untrusted multi-hop relay | Traffic or control metadata may be exposed to a relay | Enable indirect routing only in the intended trusted mTLS/ApplicationId domain |

## 4. Remote Spawn Risks

| Risk | Impact | Required handling |
|---|---|---|
| Response written but not received | Orphaned remote actor | Use application reconciliation and idle/lease cleanup |
| Cancellation lost | Orphaned remote actor | Requester monitoring covers only supported pending paths, not every network failure |
| Retry with a new spawn ID | Duplicate actor | Reuse a valid spawn ID where supported and make factory effects idempotent |
| Tombstone expiry or eviction | Historical spawn outcome becomes unknown | Do not claim that an actor was never created after its record expires |
| External side effects during initialization | Actor cleanup cannot roll them back | Use compensating actions and idempotent initialization |
| Indefinite initialization or response stall | Pending capacity remains occupied | Configure and enforce initialization/write timeouts |
| Success/timeout race | Newly delivered actor might be cancelled incorrectly | Preserve the coordinated completion and cancellation protocol |

## 5. TLS and Configuration Risks

- Certificate verification remains enabled; there is no supported insecure-disable switch.
- DNS names require appropriate DNS SAN coverage; IP endpoints require appropriate IP SAN coverage.
- `ApplicationId` is an application isolation boundary, not proof of identity.
- Incorrect CA, identity, SNI, SAN, or ALPN configuration should fail during setup or handshake.
- v0.3.0 does not claim online certificate-revocation management or zero-downtime certificate rotation. Those capabilities require separately reviewed work.
- Private keys must not appear in logs, debug output, public test fixtures, or committed certificates.

## 6. Engineering and Performance Risks

- Lock-free and unsafe changes can introduce subtle aliasing, reclamation, and memory-order defects. Require invariants, targeted tests, and appropriate Loom/Miri validation.
- Microbenchmark improvements may not improve end-to-end application performance. Measure real actor and network paths before retaining added complexity.
- A test change can inadvertently weaken the contract it was intended to verify. Review implementation and assertion changes together.
- Timed tests can be flaky under load. Prefer deterministic clocks, explicit barriers, and controlled interleavings.
- Performance results depend on hardware, NUMA placement, compiler, features, and workload. Record all of them with benchmark results.

## 7. Reporting

- Use ordinary public issues for non-sensitive bugs and documentation problems.
- Use the private process in [SECURITY.md](../../../SECURITY.md) for unpatched vulnerabilities, credentials, sensitive crash artifacts, or exploit details.
- A useful report includes the RAF version, enabled features, platform, minimal reproduction, expected behavior, actual behavior, and relevant logs without secrets.
