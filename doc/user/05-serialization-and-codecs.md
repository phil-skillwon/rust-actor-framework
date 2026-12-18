# 05. Serialization and Codecs

[← Previous: 04. Messaging and requests](04-messaging-and-requests.md) · [Documentation index](README.md) · [Next: 06. Distributed clusters, I/O brokers, and TLS security →](06-distributed-and-tls.md)

With `feature = "remote"`, RAF provides two statically integrated codec paths: the handwritten **`raf_binary`** format through `#[derive(WireCodec)]`, and **`BincodeCodec`** for compatibility with the Serde ecosystem. Both share untrusted-input validation and cross-node `ActorRef<P>` resolution.

## 1. Choosing `raf_binary` or `BincodeCodec`

A protocol marked `remote` selects its wire format through `codec = "..."`. The resulting `CodecId` is carried in the frame metadata and checked by the receiver, preventing accidental codec mismatches.

| Dimension | `codec = "raf_binary"` | `codec = "bincode"` |
|---|---|---|
| **Message derives** | `#[derive(WireCodec)]` for named, tuple, and unit structs and supported enums | `#[derive(serde::Serialize, serde::Deserialize)]` |
| **Encoding pipeline** | Direct encoding into the connection's `&mut BytesMut`, with fixed-layout fast paths and zero-copy `Bytes` slicing | Serde/Bincode integration with RAF's context and resource limits |
| **`ActorRef<P>` propagation** | Native `&mut EncodeCtx` / `&mut DecodeCtx` propagation without thread-local lookup | Safe RAII thread-local scope bridging to the same export and proxy resolution rules |
| **Best suited for** | Latency-sensitive RPC, high-frequency messages, and large binary `Bytes` payloads | Existing Serde DTOs and fast application integration |

Enabling `remote` pulls in Bincode 1.x for the Serde bridge, even if your protocols use `raf_binary`. [RustSec RUSTSEC-2025-0141](https://rustsec.org/advisories/RUSTSEC-2025-0141.html) reports that Bincode is unmaintained. RAF retains its little-endian, fixed-width integer encoding for existing peers. Prefer `raf_binary` for new protocols and coordinate codec changes across peers.

The repository's benchmark drivers include small messages, nested values, large collections, and real TCP/TLS paths. Performance depends on the message layout and workload; use the current benchmark results rather than assuming a fixed speedup for every type.

### `raf_binary` with Zero-Copy `Bytes`

```rust
use bytes::Bytes;
use raf::prelude::*;

/// Fixed-size fields can use direct fixed-layout encoding, while `Bytes`
/// can be decoded as a slice of the backing frame when retention rules allow it.
#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
pub struct BlobUpload {
    pub object_id: u64,
    pub checksum: u32,
    pub payload: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq, WireCodec)]
pub struct UploadAck {
    pub accepted: bool,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "storage.blob_ingest",
    version = 1,
    codec = "raf_binary",
    remote
)]
pub enum IngestProto {
    #[request(reply = UploadAck)]
    Upload(BlobUpload),
}
```

## 2. Handwritten `WireEncode` / `WireDecode` and Untrusted-Input Defense

Hostile network frames may declare enormous collection lengths or excessive recursion to trigger memory exhaustion or stack exhaustion. `WireCodec` and its explicit contexts enforce complementary limits:

1. **Frame byte budget**: The default `max_frame_size` is 16 MiB, with a 64 MiB hard ceiling and a separate 64 KiB handshake limit. Encoding checks reject oversized output, and frame decoding validates lengths before buffering an entire declared body.
2. **Bounded collection allocation**: `DecodeCtx::check_collection_len` enforces `MAX_COLLECTION_LEN = 1_000_000`, checks whether remaining bytes can satisfy `len * T::MIN_WIRE_BYTES`, and bounds speculative allocation before valid elements have been decoded.
3. **Zero-byte work budget**: Zero-wire-byte values such as `Vec<()>` consume a separate ZST budget, preventing tiny inputs from forcing very large decode loops.
4. **Nesting limit**: `DecodeCtx::enter_nested` and static fixed-layout depth checks enforce `MAX_NESTING_DEPTH = 32`.
5. **Embedded actor-reference quota**: A frame may contain only a bounded number of actor handles, limiting lazy-connection and proxy-allocation amplification.

For custom compact formats, implement `WireEncode` and `WireDecode` directly in safe Rust:

```rust
use bytes::BytesMut;
use raf::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactPoint {
    pub x: i32,
    pub y: i32,
}

impl WireEncode for CompactPoint {
    fn wire_size_hint(&self) -> usize {
        8
    }

    fn wire_encode(&self, dst: &mut BytesMut, ctx: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
        ctx.check_additional_budget(dst, 8)?;
        self.x.wire_encode(dst, ctx)?;
        self.y.wire_encode(dst, ctx)?;
        Ok(())
    }
}

impl WireDecode for CompactPoint {
    fn wire_decode(src: &mut &[u8], ctx: &mut DecodeCtx<'_>) -> Result<Self, ActorError> {
        ctx.enter_nested(|ctx| {
            let x = i32::wire_decode(src, ctx)?;
            let y = i32::wire_decode(src, ctx)?;
            Ok(Self { x, y })
        })
    }
}
```

## 3. Custom Application Codecs

To integrate Protobuf (`prost`), MessagePack, JSON, or another application format:

- Keep the protocol on `codec = "raf_binary"` and carry the externally encoded payload in a `bytes::Bytes` field, or implement a custom remote codec integration.
- The `Bytes` approach retains RAF's frame validation, connection reuse, request correlation, timeout handling, and TLS/mTLS channel without introducing global type reflection.
- Protobuf and other schema libraries remain application-selected dependencies rather than mandatory RAF dependencies.

## 4. Cross-Node `ActorRef<P>` Serialization

With remote codec support, `ActorRef<P>` can be carried in request parameters, one-way messages, and replies just like other supported values.

Encoding a local actor reference enforces these rules:

1. **Explicit export**: A newly spawned local actor is private by default. It must be exported through `sys.publish(...)` or `sys.publish_named(...)`, with a valid advertised listener, before its reference can be serialized for remote use. Otherwise encoding fails instead of fabricating an unreachable address.
2. **Identity and generation checks**: `WireActorRef` carries the actor address, protocol identity, export generation, advertised endpoint, and optional hostname. The connection handshake separately verifies the peer's `InstanceNonce`, preventing frames from an older process incarnation from being accepted as the current peer.
3. **Proxy resolution**: `DecodeCtx::decode_actor_ref` finds or creates the corresponding remote proxy. If the referenced third-party node is not connected yet, RAF initiates a coalesced background connection without blocking the current reader loop.

## 5. `ProtocolId`, `VariantId`, and Collision Detection

- **`ProtocolId` (`u64`)**: Generated deterministically from `#[protocol(name = "namespace.service")]` using `stable_protocol_id`. Each actor system maintains a protocol registry. Registering different protocol types with the same name or colliding identity produces a conflict error instead of silently combining them.
- **`VariantId` (`u32`)**: Generated from the variant identifier through `stable_variant_id`. `#[derive(Protocol)]` checks for collisions within the enum at compile time. To rename a variant while preserving its wire identity, pin the previous ID explicitly:

  ```rust,ignore
  #[variant(id = 0x1234_5678)]
  RenamedVariant(Payload)
  ```

Stable protocol names and explicit version boundaries are part of the distributed compatibility contract. Changing a name, variant ID, or field layout without considering existing peers can make old and new nodes incompatible.
