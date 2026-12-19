# Registry and Remote Communication Specification

[Specification index](../README.md)

## 1. Local Registry and Endpoint Directory

RAF separates strong actor ownership from weak response routing:

- **NameTable / ExportTable**: Names and exports hold strong actor references and are cleaned when the actor terminates.
- **EndpointDirectory**: Live local actors, blocking actors, asynchronous clients, and scoped endpoints are weakly indexed by `ActorId`. It permits response delivery without preventing `Unreachable` collection.
- `system.find::<P>(addr)` checks the protocol identity when resolving a local endpoint or an active remote proxy.
- `register(name, actor)` creates a local name; remote visibility requires explicit publication.
- Duplicate names fail with `AlreadyRegistered` rather than silently replacing another actor.
- Aliases for the same actor are supported and cleaned on termination.
- `unregister(name)` is restricted to non-exported local entries; exported names use `unpublish_named`.

RAF does not replicate remote registries or implement gossip, consensus, or a strongly consistent global namespace.

## 2. Proxy Registry

A remote proxy is identified by `ActorAddr` and checked against the expected `ProtocolId`.

- Repeated lookup of the same exported actor reuses the same active proxy identity where the export generation and peer incarnation match.
- Proxy creation sends a shared `ProxyWatch`; multiple local watchers do not each create an independent remote watch.
- When strong references, monitors, and links to a proxy are all gone, proxy garbage collection sends `ProxyUnwatch` and removes the active entry.
- Deferred control dispatch preserves `ProxyUnwatch` → later `ProxyWatch` ordering for a newly created proxy of the same target/generation.
- `ProxyDown` and `ActorUnpublished` terminate the old proxy and notify local watchers without permitting an old generation to resurrect.
- Peer disconnection terminates affected proxies and resolves pending operations.
- Only explicitly exported actor references can be serialized for remote use.

## 3. TCP, TLS, and mTLS

The `remote` feature provides TCP remoting. `tls` implies `remote` and adds TLS through `tokio-rustls`.

- Plain and TLS connections share frame formats, actor publication, proxy lifecycle, monitoring, linking, and remote spawn.
- Static stream variants avoid unnecessary per-read/write trait-object dispatch.
- TLS completes before the RAF node handshake.
- `ListenConfig` and `ConnectConfig` select transport and endpoints.
- Certificate chains, IP SAN or DNS SAN verification, and ALPN `"raf/1"` are enforced as configured; no supported API disables certificate verification.
- A server requires an identity. Setting `client_ca` enables mandatory client-certificate authentication.
- A client configures trust roots and may provide a client identity.
- DNS SNI is supported for hostname connections; IP endpoints require suitable IP SAN entries.
- Native roots are optional through `tls-native-roots`; advanced users can inject a reviewed Rustls configuration through `from_rustls`.
- `TlsIdentity` supports in-memory and file-based PEM configuration. Private keys do not expose plaintext through `Debug` or a public `Clone` implementation.
- Test certificates are generated with `rcgen`; real private keys are never committed.

v0.3.0 does not provide certificate hot reload or online revocation management. Planned operational extensions are tracked in the roadmap.

## 4. Connections and Frame Validation

A node pair reuses one negotiated actor connection for its many actors.

- Independent reader and writer loops share bounded transport state.
- Frame writes are serialized in queue order.
- Heartbeats, connection timeouts, half-close, duplicate connections, and reconnection are handled by the connection manager.
- Untrusted frames are checked for size, structural depth, collection work, embedded actor handles, and unknown variants before they can cause unbounded work.

### Frame Kinds

Active frame kinds include:

- `ServerHandshake`, `ClientHandshake`
- `OneWay`, `Request`, `ResponseOk`, `ResponseErr`
- `Ping`, `Pong`
- `ProxyWatch`, `ProxyUnwatch`, `ProxyDown`, `ActorUnpublished`
- `LinkEstablish`, `LinkRemove`, `LinkExited`
- `KillActor`, `CancelSpawn`

`ReservedRouted = 0xFF` carries the opt-in multi-hop envelope. Handshake, ping/pong, and recursively nested routed frames cannot be embedded as an inner routed business frame.

Control and response traffic uses a separate writer lane so ordinary business backlog cannot prevent connection and request cleanup.

### Size and Structural Limits

- Default total frame limit: 16 MiB.
- Hard configurable ceiling: 64 MiB.
- Handshake frame limit: 64 KiB.
- Collection work limit: 1,000,000 elements.
- Structural nesting depth: 32.
- Additional limits cover zero-byte work and embedded actor references.

The decoder validates the header before reading the complete body and grows its buffer progressively with actual input rather than preallocating an attacker-declared size. Oversized retained buffers are reclaimed according to the buffer policy.

Malformed or over-limit frames produce an appropriate error and close or reject the offending connection according to the protocol path. Application-level chunking is required when a logical payload exceeds the frame limit.

### Write Queues

- High- and normal-priority business traffic shares bounded frame and byte budgets.
- A full non-blocking queue returns `WriteQueueFull`; waiting APIs explicitly wait with cancellation or timeout support.
- A failed request enqueue releases its pending slot and request quota.
- Control and response traffic has a separate lane.
- `max_write_queue_bytes >= max_frame_size` is required.
- `WriteQueueFull` does not imply that the remote actor has exited.
- Socket buffers, codec scratch buffers, receiver buffers, and application allocations are outside the outbound queue's byte count and need separate capacity planning.

### Timeouts and Retry

Default configuration includes:

- TCP connect timeout: 5 seconds.
- TLS handshake timeout: 10 seconds.
- RAF handshake timeout: 5 seconds.
- Remote actor/lookup overall timeout: 30 seconds.
- Remote-spawn response write timeout: 10 seconds.
- Five retry attempts with exponential 100 ms–2 s backoff and ±20% jitter for explicit `connect_with_retry`.

Configuration types can override these defaults. Overall operation deadlines and per-stage limits must be composed without extending the overall deadline unintentionally.

Automatic replay of application messages is not performed. Explicit retry APIs do not make a non-idempotent remote operation exactly-once.

## 5. Handshake, Peer Identity, and Duplicate Connections

Handshake metadata includes:

- `NodeId`
- `InstanceNonce`
- Connection attempt identity
- RAF wire protocol version
- `ApplicationId`

Rules:

- Node ID and instance nonce remain fixed for the lifetime of one actor-system incarnation.
- The same node ID and nonce represent duplicate connections to the same running instance.
- The same node ID with a different nonce represents an identity collision and is rejected.
- A self-connection resolves locally instead of creating an unnecessary network proxy.
- Deterministic arbitration resolves simultaneous connection establishment.
- Attempt IDs and installation ordering prevent a stale closing connection from deleting its newer replacement.
- Pending operations move only to a compatible retained connection.

The instance nonce belongs to handshake and connection-incarnation validation; it is not duplicated into every `ActorAddr` or ordinary business frame.

## 6. Disconnects and Proxy Generations

On disconnect:

- Pending requests fail with `RemoteLinkUnreachable` or a more specific lifecycle error where available.
- One-way messages and requests are not replayed automatically.
- Associated proxies become unsendable and are cleaned up.
- Old proxy generations do not resurrect when a new connection appears.
- Late frames and close events from old connections are filtered using attempt, nonce, and proxy-generation metadata.
- A later lookup creates a fresh proxy for the currently valid export state.

`connect_with_retry` may establish a new transport, but it does not make an old actor reference valid again.

## 7. Heartbeats and `NodeDown`

- The default heartbeat interval is 5 seconds and the no-valid-frame timeout is 15 seconds.
- Any valid inbound frame refreshes liveness, not only `Pong`.
- Missed timer ticks are skipped rather than emitted in a concentrated burst after a stall.
- `Ping` and `Pong` are connection control frames and do not enter application actor mailboxes.
- `NodeDown` carries a node identity and structured error through the node-monitoring path.
- Complete frames received before the failure are processed according to their causal and proxy-ordering rules; an incomplete trailing frame is discarded.
- Node-level `NodeDown` can precede older actor messages; use the actor proxy's ordered `Down` when actor-message/termination ordering is required.

`NodeDown` does not prove that the remote process has died or that a requested side effect never occurred.

## 8. Codec Architecture

RAF uses explicit codec contexts and direct buffer encoding:

- `EncodeCtx` writes into the connection's `BytesMut`, preserving frame-header reservation and in-place length backpatching.
- `DecodeCtx` reads from a bounded frame slice and enforces byte, depth, collection, zero-sized-work, and actor-reference limits.
- `WireEncode` / `WireDecode` support handwritten `raf_binary` codecs without a Serde visitor layer.
- `#[derive(WireCodec)]` generates typed codec implementations for application structs and enums.
- `WincodeCodec` (ID 4) encodes the selected variant body using a checked native schema. `WincodePayload` implementations supply a depth bound and validate dynamic fields before allocation.
- `SerdeWincodeCodec` (ID 5) is the default for Serde protocols and spawn arguments. It replaces the retired ID 1. `raf_binary` retains ID 2. Changing codec IDs requires a coordinated upgrade.
- `SerdeWincodeCodec` integrates Serde through an RAII scope so embedded actor references reuse the same export and proxy resolution.
- Bare serialization outside a valid RAF codec context and serialization of an unexported local actor fail explicitly.
- Decoding a local actor that has already terminated or been unpublished produces a stopped/invalid handle where specified, rather than discarding an otherwise valid outer business message.
- Shared broadcast serializes the logical payload, not `Arc` internals.

## 9. Protocol Identity and Version Negotiation

Identity types include:

- `ApplicationId(u64)` for the application trust/isolation domain.
- `ProtocolId(u64)` for a stable application protocol name.
- `ProtocolVersion(u32)` for the application protocol.
- `CodecId(u16)` for its codec.
- RAF wire protocol version for the transport envelope and handshake.

Public protocol names should be explicit. Renaming a default crate/module/type path changes a derived identity. A local registry detects incompatible types claiming the same identity; it cannot detect every unregistered type across a network.

v0.3.0 supports application protocol compatible ranges through `version` and `min_compatible_version`. A peer outside the accepted interval fails with `ProtocolMismatch`. `RemoteProtocol::decode_variant_for_version` allows explicit version-aware decoding.

This mechanism does not automatically make arbitrary field changes compatible. Stable variant IDs, schema discipline, golden vectors, and cross-version tests remain necessary.

`production_defaults` can require a non-default `ApplicationId` when opening remote listeners.

## 10. Direct and Lazy Third-Party Connections

When an actor reference for a third-party node is decoded:

- If a compatible ready connection exists, RAF reuses it.
- Otherwise it synchronously creates a `Connecting` proxy and starts a coalesced background connection task.
- The current connection's reader loop never blocks while waiting for that third-party TCP/TLS handshake.
- Sends during connection use the target node's bounded pre-connect quota.
- A successful handshake verifies that the actual peer `NodeId` matches the actor address's expected node.
- On success, the proxy becomes ready and flushes queued business and control work in order.
- On timeout, identity mismatch, or other connection failure, the proxy terminates with `NoRouteToReceivingNode`, fails queued requests, discards one-way messages through the dead-letter path, and notifies watchers.

An exported actor must have an accessible advertised endpoint. A node with only outbound connectivity cannot freely advertise its own actors to third parties. An unreachable NAT address does not become reachable through automatic lazy connection.

## 11. Advertised Endpoints, DNS, and Hostnames

`AdvertisedEndpoint` retains its fixed-size socket address and transport fields. Hostname metadata is carried through the backward-compatible wire extension where configured.

- `ConnectConfig::{tcp_host, tls_host}` and the I/O equivalents support asynchronous DNS resolution.
- RFC 8305 Happy Eyeballs provides staggered IPv6/IPv4 connection attempts.
- `ListenConfig::with_advertised_addr` supplies an explicit public socket address; its port must be nonzero.
- `with_advertised_host` supplies an externally resolvable hostname and an effective nonzero port after listener binding.
- Wire actor references reject invalid, multicast/broadcast, unspecified-without-hostname, and port-zero endpoint forms as applicable.
- TLS uses the configured DNS SNI or IP SAN identity rather than treating a routing ID as authentication.

## 12. Opt-In Multi-Hop Routing

`ReservedRouted (0xFF)` enables explicit static multi-hop routing when direct connectivity is unavailable.

- `allow_indirect_routing` defaults to `false`.
- `add_route(destination, next_hop)` and `remove_route` manage explicit routes.
- Routed frames carry origin, final destination, inner kind/flags/length, and a bounded hop TTL.
- TTL decreases on every relay; loops, nested routing, invalid inner kinds, and stale peer incarnations are rejected.
- Reverse-path checks protect route-sensitive control traffic.
- The final destination still enforces export, generation, protocol, and private-response isolation.
- `OneWay`, request/response, proxy lifecycle, actor unpublication, and link frames have specified forwarding and failure behavior.
- Relay loss without another route produces `NodeDown` and resolves affected requests.
- Direct connectivity can supersede a relayed path without resurrecting an old proxy.

TLS protects each hop, not the application payload end-to-end. Every enabled relay must be inside the intended trusted `ApplicationId` and mTLS administrative boundary.

## 13. Export and Unpublish Semantics

A listener can host a default actor and multiple named exports.

- `open(endpoint)` starts listening without implicitly choosing a default actor.
- `publish(actor, endpoint)` exports the default slot without consuming a local name.
- `publish_named(name, actor, endpoint)` adds a named export without changing the default slot.
- `remote_actor` resolves the default slot; `remote_lookup` resolves a named export through an endpoint or node target.
- Republishing an occupied default slot returns `AlreadyPublished`.
- No default actor produces `NoActorPublishedAtEndpoint`, while connect and named lookup remain usable.

Unpublish operations do not stop the local actor or implicitly close unrelated listeners:

- `unpublish(&actor)` removes every export binding for that actor.
- `unpublish_at(&actor, endpoint)` removes its bindings on that endpoint.
- `unpublish_named(name)` removes only that exported alias.

Removing one alias does not invalidate a proxy while other exports remain. When the final active export binding disappears, the export generation changes and ordered `ActorUnpublished` notifications terminate old proxies.

When several endpoints export the same actor, its primary advertised endpoint follows the active binding order and advances if that endpoint is removed. Publication completion updates local state and queues necessary control frames; it does not wait for global acknowledgement.

## 14. Inbound Privacy and Response Routing

- Inbound `OneWay` and `Request` frames consult only the remote export table and validate actor identity, generation, and protocol metadata.
- Inbound responses consult the weak `EndpointDirectory` and validate `(MessageId, PeerNodeId)` plus the expected peer incarnation where applicable.
- Private local actors, `AsyncClient`, and `ScopedActor` can receive a response to their own outbound request without becoming remotely callable actors.
- Unknown, mismatched, timed-out, cancelled, or stale-generation responses are discarded without reviving pending state.

This separation is a core security and automatic-collection invariant.

## 15. Required Validation

Remote changes require real two- and three-node tests covering TCP and TLS/mTLS, plus:

- Simultaneous connections and identity collisions.
- Export, alias, unpublish, and generation changes.
- Proxy watch/unwatch churn and recreation races.
- Actor-reference propagation and lazy-connect failure.
- Protocol/version/codec mismatch.
- Ordered lifecycle delivery and late-frame rejection.
- Frame fragmentation, coalescing, truncation, oversized lengths, and nested routing attacks.
- Slow peers, half-close, bounded write queues, and reconnections.
- Multi-hop control forwarding, RPF, TTL, and relay failure.
- Cleanup of pending requests, proxies, registries, and connections.

See [Remote spawn](../04-remote-spawn/SPEC.md), [Risks and limitations](../07-risks/SPEC.md), and the [distributed systems guide](../../user/06-distributed-and-tls.md).
