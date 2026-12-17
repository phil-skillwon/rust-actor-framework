# References

[Specification index](../README.md)

RAF is inspired by the C++ Actor Framework and by patterns in the Rust asynchronous ecosystem. The references below provide background; RAF does not claim CAF API or wire compatibility.

## 1. Primary Public References

- [C++ Actor Framework](https://github.com/actor-framework/actor-framework)
- [CAF documentation](https://actor-framework.readthedocs.io/)
- [Tokio](https://tokio.rs/)
- [Rustls](https://github.com/rustls/rustls)
- [Serde](https://serde.rs/)
- [Bincode 1.x](https://github.com/bincode-org/bincode)
- [Bytes](https://docs.rs/bytes/)
- [Metrics](https://docs.rs/metrics/)
- [Loom](https://github.com/tokio-rs/loom)
- [Miri](https://github.com/rust-lang/miri)
- [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz)

## 2. CAF Implementation Areas Used for Comparison

The following CAF source areas are useful when comparing behavior:

| Area | CAF source location |
|---|---|
| Actor control blocks and references | `libcaf_core/caf/actor_control_block.*`, `actor_control_block.cpp` |
| Mailbox implementation | `libcaf_core/caf/detail/default_mailbox.*`, `default_mailbox.cpp` |
| Actor scheduling and requests | `libcaf_core/caf/scheduled_actor.*`, `scheduled_actor.cpp` |
| Actor clocks and delayed mail | `libcaf_core/caf/actor_clock.*`, `actor_clock.cpp`, `mailer.hpp` |
| Monitoring and attachable cleanup | `libcaf_core/caf/attachable.cpp`, `abstract_actor.cpp` |
| Error and exit representations | `libcaf_core/caf/error.hpp`, `exit_reason.hpp`, `sec.hpp` |
| Actor factories and remote spawning | `libcaf_core/caf/actor_factory.hpp`, `libcaf_io/caf/io/middleman.cpp` |
| BASP connection and lifecycle ordering | `libcaf_io/caf/io/basp/instance.cpp`, `message_queue.cpp`, `basp_broker.cpp` |
| Flow multicast | `libcaf_core/caf/flow/multicaster.hpp` |

Source paths describe the CAF repository layout. Use a specific CAF tag when performing a reproducible comparison.

## 3. Rust Actor Ecosystem Comparisons

Potential comparison projects include:

- [Tellus](https://crates.io/crates/tellus)
- [Kameo](https://crates.io/crates/kameo)
- [Ractor](https://crates.io/crates/ractor)

Comparisons should identify exact dependency versions, compiler, hardware, message shapes, batch behavior, and concurrency levels. A local reimplementation inspired by another framework is not equivalent to benchmarking that framework itself.

## 4. Related RAF Documentation

- [User manual](../../user/README.md)
- [Runtime specification](../01-runtime/SPEC.md)
- [Messaging specification](../02-messaging/SPEC.md)
- [Remoting specification](../03-remoting/SPEC.md)
- [Remote spawn specification](../04-remote-spawn/SPEC.md)
- [Engineering and validation](../06-engineering/SPEC.md)
- [Risk register](../07-risks/SPEC.md)
- [API map](../09-api/SPEC.md)

Historical RAF interviews, internal design deliberations, and old snapshots are intentionally kept in the separate internal archive rather than linked from this public reference document.

## 5. Licensing and Attribution

RAF's public license is stated in the root [README.md](../../../README.md) and the supplied license files. References do not grant permission to copy third-party source code or documents beyond their respective licenses. Any directly incorporated third-party material requires an appropriate license review and retained attribution.
