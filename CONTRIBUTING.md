# Contributing to `rust-actor-framework` (`raf`)

Thank you for contributing to RAF. Please review these engineering requirements before opening a pull request. They are intended to preserve actor semantics, memory safety, performance, and cross-platform stability.

## 1. Development Environment and Toolchain

- **Rust**: Rust Edition `2024`; the minimum supported version is **MSRV `1.100`**. The main crate and companion crates must compile without warnings on stable Rust `1.100+`. Nightly-only language features are restricted to tools such as fuzzing and are not allowed in the production library.
- **Panic strategy**: Keep **`panic = "unwind"`**, which is the default. RAF uses unwinding to isolate actor failures, create `ExitReason::Panic`, run `on_exit`, deliver `Down`/link notifications, and resolve pending requests. `panic = "abort"` is unsupported.
- **Optional verification tools**:
  - `rustup toolchain install nightly --component miri` for Miri checks using Stacked Borrows and Tree Borrows.
  - `cargo install cargo-fuzz` for the frame, I/O policy, and codec fuzz targets.

## 2. Architecture and Coding Requirements

### 2.1 Controlled `unsafe` Allowlist

- The root crate declares `#![deny(unsafe_code)]`. `raf-macros`, all `crates/*` companion packages, and all `examples/` use **`#![forbid(unsafe_code)]`**.
- Production `unsafe` is restricted to the core hot paths and lock-free primitives explicitly approved by `scripts/check_unsafe_whitelist.sh`:
  - `src/runtime/control_block.rs`
  - `src/mailbox/queue_backend.rs`
  - `src/actor/context.rs`
  - `src/actor/recipient.rs`
  - `src/codec/wire_buf.rs`
  - `src/lockfree/{free_list,spsc_ring,mpmc_ring,sharded_mpsc,sharded_mpmc}.rs`
- Admission requirements:
  1. Every `unsafe` block, `unsafe fn`, `unsafe impl`, or `#[unsafe(...)]` attribute must have an adjacent **`// SAFETY:`** explanation, or a `/// # Safety` section for a public unsafe function or trait, documenting the required invariants.
  2. Changes to concurrent atomics or memory layout must include appropriate `tests/loom_primitives.rs` models and Miri coverage.
  3. Performance-motivated `unsafe` changes require controlled benchmarks, preferably with CPU affinity through `taskset`, demonstrating a meaningful improvement such as at least 5% throughput or a material reduction in memory or tail latency. Without measured evidence, retain the safe implementation.

### 2.2 Actor and Example Coding Conventions

- **Stateful/configurable actor construction**: Use **`XxxConfig + #[inline]/const fn XxxActor::new(cfg)`** for actors that require initial parameters or configuration. Use `sys.spawn_ready_with(|ctx| async move { ... })` when resources require asynchronous initialization. Avoid adding unnecessary `Option<T>` fields to hot-path state.
- **No dependency cycles**: Examples in the root `examples/` directory depend only on `rust-actor-framework`. Examples that use a companion package belong in that package's `crates/<pkg>/examples/` directory.
- **Naming**: Lifecycle and system-event hooks use `on_*`; ordinary protocol handlers use `handle_*`. Use the `mail(msg)` builders instead of introducing alternative sending aliases.
- **Performance-sensitive changes**: Include benchmarks or allocation measurements when changing hot paths, and preserve bounded-resource and backpressure semantics.

## 3. Pre-PR Verification Checklist

Run the following checks locally before opening a pull request:

```bash
# 1. Formatting and the lexical unsafe allowlist audit
cargo fmt --all -- --check
bash scripts/check_unsafe_whitelist.sh

# 2. Clippy with minimal and complete feature sets
cargo clippy --workspace --all-targets --no-default-features -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings

# 3. Unit tests, integration tests, and all examples
cargo test --workspace --no-default-features
cargo test --workspace --all-features
cargo check --workspace --examples --all-features

# 4. Documentation and doctests
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
cargo test --doc --workspace --all-features
```

If the change touches `src/lockfree/`, `src/runtime/control_block.rs`, `src/mailbox/`, `src/request/pending.rs`, or `src/codec/`, also run the relevant concurrency and memory-safety checks:

```bash
# Exhaustive Loom concurrency models
RUSTFLAGS="--cfg loom" cargo test --release --test loom_primitives

# Miri with Stacked Borrows
cargo +nightly miri test --features remote --lib -- \
  lockfree:: codec:: runtime::control_block:: actor::context:: actor::recipient:: mailbox:: request::pending:: remote::frame::

# Miri with Tree Borrows
MIRIFLAGS="-Zmiri-tree-borrows" cargo +nightly miri test --features remote --lib -- \
  lockfree:: codec:: runtime::control_block:: actor::context:: actor::recipient:: mailbox:: request::pending:: remote::frame::
```

Use the repository's existing test commands for feature-specific, networking, fuzzing, or long-running coverage that applies to your change.

## 4. Commits and Licensing

- Use clear Conventional Commits-style messages, such as `feat(remote): ...`, `fix(mailbox): ...`, `perf(clock): ...`, or `docs: ...`. Keep each commit focused and independently verifiable.
- By contributing code or documentation, you agree that your contributions are provided under the project's **MIT OR Apache-2.0** dual license. No additional CLA is required.
- Do not include internal design records, private paths, credentials, unreviewed crash artifacts, or other non-public material in commits.

## 5. Documentation and Bug Reports

- Update relevant rustdoc, user documentation, examples, and `CHANGELOG.md` when changing public behavior.
- Keep [ROADMAP.md](ROADMAP.md) focused on user-visible milestones rather than internal task tracking.
- Report security-sensitive issues through the private process described in [SECURITY.md](SECURITY.md), rather than opening a public issue with an unpatched vulnerability.
