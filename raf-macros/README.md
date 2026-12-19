# `raf-macros`

[![Crates.io](https://img.shields.io/crates/v/raf-macros.svg)](https://crates.io/crates/raf-macros)
[![docs.rs](https://docs.rs/raf-macros/badge.svg)](https://docs.rs/raf-macros)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-green.svg)](../README.md#safety-toolchain--license)

`raf-macros` is the official compile-time procedural macro crate for [`rust-actor-framework` (`raf`)](../README.md). It uses `#![forbid(unsafe_code)]` and is re-exported by the main crate's default `macros` feature, normally through `use raf::prelude::*;`.

## Core Derive Macros

### `#[derive(Protocol)]`

Generates statically dispatched implementations for a protocol enum without per-message type erasure:

- Generates `raf::Protocol`, the `<Protocol>Handler` trait, the `<Protocol>BlockingMessage` companion enum, and the `OneWayMessage`, `RequestMessage`, and `BroadcastPayload` marker traits.
- Supports protocol-level `#[protocol(...)]` attributes:
  - `name = "app.service"`: stable protocol name used as the source for `stable_protocol_id` hashing.
  - `version = 2, min_compatible_version = 1`: protocol version and minimum compatible version for rolling upgrades, with compile-time validation that `min_compatible_version <= version`.
  - `async`: makes every handler an `async fn` and selects `DispatchMode::AllAsync`.
  - `mailbox = "strict_fifo" | "bounded_ring(4_096)" | "unordered_sharded"`: selects the protocol's default mailbox policy.
  - `max_inline_size = 256`: adds a compile-time protocol enum size guard.
  - `remote` + `codec = "raf_binary" | "wincode" | "wincode_serde"`: generates `RemoteProtocol` and `RemoteRequestMessage` integration for distributed messaging. `wincode_serde` is the default. Native `wincode` variants are unit variants or wrap one `WincodePayload`. See the [codec guide](../doc/user/05-serialization-and-codecs.md).
- Supports variant-level attributes:
  - `#[request(reply = R)]`, `#[request(reply = R, deferred)]`, and `#[request(reply = R, async)]`: declare typed request-response variants with immediate replies or an injected `ResponsePromise<R>` for deferred completion.
  - `#[variant(id = N, async)]`: fixes a stable `VariantId` or selects asynchronous dispatch for one variant in `DispatchMode::Mixed`.
  - `#[broadcast]`: enables zero-`Clone` borrowed broadcast dispatch. Event actors receive `&Inner`; blocking actors receive `Shared<Inner>`.

### `#[derive(WireCodec)]`

Available with the main crate's `remote` and `macros` features:

- Generates `raf::WireEncode` and `raf::WireDecode` implementations for application structs and enums without Serde visitor overhead.
- Supports single-reservation, in-place encoding into `&mut BytesMut` for fixed-layout values and zero-copy `Bytes` slicing.
- Applies `EncodeCtx` / `DecodeCtx` limits for nesting depth, collections, zero-sized work, actor references, and frame budgets.

## Example

```rust,no_run
use raf::prelude::*;

#[derive(Clone, Debug)]
pub struct Query { pub key: String }

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "demo.kv", version = 1)]
pub enum KvProto {
    #[request(reply = Option<String>, async)]
    Get(Query),
    Clear,
}
```

See the main repository's [messaging and requests guide](../doc/user/04-messaging-and-requests.md) and [serialization and codecs guide](../doc/user/05-serialization-and-codecs.md) for complete usage.

## License

Dual-licensed under [MIT](../LICENSE-MIT) or [Apache-2.0](../LICENSE-APACHE), at your option.
