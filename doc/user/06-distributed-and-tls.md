# 06. Distributed Clusters, I/O Brokers, and TLS Security

[← Previous: 05. Serialization and codecs](05-serialization-and-codecs.md) · [Documentation index](README.md) · [Next: 07. Official companion crates →](07-ecosystem-crates.md)

This chapter covers RAF's two network facilities: **`raf::io` for external TCP/UDP byte protocols (`feature = "io"`)**, and the **BASP-inspired distributed actor stack for transparent cluster messaging (`remote` / `tls`)**. It also describes multi-hop trust boundaries, rolling protocol upgrades, and the semantic differences between local and distributed calls.

## 1. Safe TCP/UDP I/O Brokers (`feature = "io"`)

Use `raf::io` when actors must directly handle custom third-party TCP/UDP streams or datagrams, such as market-data gateways, game protocols, or IoT binary frames. The module provides safe-Rust I/O task management, framing, backpressure, and bounded writes.

### Framing and Read Control

- `ReadPolicy::AtMost(max_bytes)`: Deliver available data up to `max_bytes`.
- `ReadPolicy::Exactly(n)` / `ReadPolicy::AtLeast(min)`: Deliver exactly `n` bytes or once at least `min` bytes are buffered.
- `ReadPolicy::LengthPrefixed { header_bytes, max_frame_len, endian, include_header }`: Decode length-prefixed frames with configured size and byte-order rules.
- `ReadControlHandle`: `halt()` pauses socket reads; `trigger()` resumes continuous reads; `trigger_n(k)` grants a finite number of events before passivation; `configure_read(new_policy)` changes framing dynamically.

### TCP and UDP

- **TCP writes**: Bounded outbound queues aggregate `Bytes` values. Plain TCP uses vectored writes through `IoSlice` to reduce copying and system calls.
- **TCP servers**: `TcpServer::bind_broker` centralizes multiple connections into one broker actor. `TcpServer::bind_per_connection` creates an independent actor per connection, with an RAII-enforced `max_connections` limit and parallel TLS handshakes.
- **UDP**: `UdpEndpoint` supports connected and connectionless modes, reusable read buffers, IPv4/IPv6 multicast, and Unix `SO_REUSEPORT` distribution.

```rust
use bytes::Bytes;
use raf::io::{LengthEndian, ReadPolicy, TcpConnConfig, TcpServer, TcpServerConfig, TcpServerEvent};
use raf::prelude::*;

#[derive(Clone, Debug)]
struct BrokerEv(TcpServerEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "io.demo.broker")]
enum BrokerProto {
    ServerEvt(BrokerEv),
}

struct FrameBroker;
impl Actor for FrameBroker { type Protocol = BrokerProto; }
impl BrokerProtoHandler for FrameBroker {
    fn handle_server_evt(&mut self, _ctx: &mut Context<Self>, evt: BrokerEv) {
        if let TcpServerEvent::Data { conn_id: _, data } = evt.0 {
            let _: Bytes = data; // A complete payload extracted from its length prefix.
        }
    }
}

async fn start_length_prefixed_server(
    sys: &ActorSystem,
    broker: ActorRef<BrokerProto>,
) -> Result<(), ActorError> {
    let srv_cfg = TcpServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_connections: Some(4_096),
        conn: TcpConnConfig {
            read_policy: ReadPolicy::LengthPrefixed {
                header_bytes: 4,
                max_frame_len: 1024 * 1024,
                endian: LengthEndian::Big,
                include_header: false,
            },
            ..TcpConnConfig::default()
        },
        ..TcpServerConfig::default()
    };
    let _handle = TcpServer::bind_broker(sys, srv_cfg, broker, BrokerEv).await?;
    Ok(())
}
```

See `examples/io/01_tcp_echo_server_and_client.rs` through `examples/io/03_udp_datagram_broker.rs`.

When a centralized broker exits with `Normal`, `Unreachable`, or `UserShutdown`, its listener stops accepting and existing connections can continue draining queued writes. Write-stall handling distinguishes forward progress from an unresponsive peer. `TcpServerHandle::close()` is available for immediate server shutdown, while actor-system shutdown has a separate bounded drain process. In per-connection mode, an individual connection actor's shutdown closes that connection.

## 2. Distributed Architecture: Private Exports and Lazy Third-Party Connections

### 2.1 Private by Default (`ExportTable` and `ExportGeneration`)

RAF does not expose every local actor ID to the network:

- An unexported local actor cannot be addressed by an external frame that merely guesses its `ActorId`.
- `sys.publish(actor, listen).await` publishes the default service for `sys.remote_actor::<P>(addr).await`.
- `sys.publish_named("order_svc", actor, listen).await` publishes a named service for `sys.remote_lookup::<P>(target, "order_svc").await`.
- Removing the last export binding increments the bounded `ExportGeneration` and sends ordered `ActorUnpublished` notifications to known peers, isolating old proxy references.

`remote_lookup`, `remote_actor`, and `remote_spawn` share internal pending-service infrastructure. A request occupies capacity until its response is consumed or the request is cancelled, subject to `max_system_pending_requests`. Applications should await or deliberately cancel outstanding futures so their resources are released promptly.

A multi-hop one-way message also needs **23 bytes** of routing metadata beyond the inner frame body. If the resulting frame exceeds `max_frame_size` or the next hop's write-queue byte limit, waiting send APIs return `SendError::WriteQueueFull`. The same error may indicate temporary congestion, so check message size and bound application retries. Permanently oversized payloads must be reduced or split.

### 2.2 Non-Blocking Lazy Third-Party Connections

If node A obtains an `ActorRef<WorkerProto>` residing on node C through node B:

1. Node A's decoder does **not** block the current frame reader while connecting to C. It immediately returns a `Connecting` proxy.
2. Application code can send through that proxy immediately. Messages enter a bounded pre-connect queue while the remote manager performs the handshake in the background.
3. Successful identity verification promotes the proxy and flushes the queue. Failure terminates the proxy and resolves pending operations with an appropriate routing error.

## 3. Stateful Remote Spawning

A target node explicitly registers an allowed typed factory:

```rust,ignore
sys.register_factory(
    "worker",
    |cfg: WorkerConfig| Ok(WorkerActor::new(cfg)),
    FactoryOptions::event(),
)?;
```

Blocking factories use the corresponding blocking registration API. Arbitrary remote code or reflection execution is not exposed.

```rust,ignore
let remote_ref: ActorRef<WorkerProto> = sys
    .remote_spawn(target, "worker", cfg, Duration::from_secs(5))
    .await?;
```

- **Readiness**: The remote node waits for `on_start` to succeed before returning the exported `WireActorRef`.
- **Idempotency**: `SpawnServ` maintains bounded, TTL-expiring spawn tombstones so a repeated spawn ID does not accidentally create another instance.
- **Failure ambiguity**: If the remote actor starts but the response is lost due to a physical disconnect, the caller observes a network failure while the remote instance may have started. External side effects in factories and `on_start` should be idempotent or protected by a lease, fencing token, or application-level idle cleanup.

## 4. Asynchronous DNS, Dual-Stack TLS/mTLS, and Certificates

- **DNS and Happy Eyeballs**: `ConnectConfig::tcp_host("worker.headless.svc.cluster.local", 9000)` and `ConnectConfig::tls_host(host, port, tls_cfg)` support asynchronous IPv6/IPv4 resolution and staggered connection attempts.
- **Advertised hostnames**: Nodes behind Kubernetes or container gateways can use `ListenConfig::tls(bind_addr, srv_tls).with_advertised_host("node-1.prod.internal", 9000)` to advertise a resolvable hostname.
- **Strict certificate verification**: RAF negotiates ALPN `"raf/1"` by default and supports DNS SNI and IP SAN verification. It deliberately does not expose a switch that disables certificate verification.
- **Mutual TLS**: Configure the server with `.with_client_ca(ca_bundle)` and the client with `.with_identity(client_id)`.
- **Custom Rustls integration**: `TlsServerConfig::from_rustls(arc_cfg)` and `TlsClientConfig::from_rustls(arc_cfg)` support advanced certificate resolvers, HSM integration, and other explicit customization.

```rust
use raf::prelude::*;

fn build_mtls_configs(
    ca_pem: &[u8],
    srv_cert: &[u8],
    srv_key: &[u8],
    cli_cert: &[u8],
    cli_key: &[u8],
) -> Result<(TlsServerConfig, TlsClientConfig), TlsConfigError> {
    let ca = TlsCaBundle::from_pem(ca_pem)?;
    let srv_id = TlsIdentity::from_pem(srv_cert, srv_key)?;
    let cli_id = TlsIdentity::from_pem(cli_cert, cli_key)?;

    let server_tls = TlsServerConfig::new(srv_id).with_client_ca(ca.clone());
    let client_tls = TlsClientConfig::new(ca)
        .with_identity(cli_id)
        .with_server_name("raf-cluster.internal");
    Ok((server_tls, client_tls))
}
```

## 5. Opt-In Multi-Hop Routing with `ReservedRouted (0xFF)`

For isolated subnets, NAT gateways, or star topologies such as `A <-> relay B <-> C`, where A cannot directly connect to C, v0.3.0 supports controlled multi-hop relaying through `FrameKind::ReservedRouted = 0xFF`:

```rust
use raf::prelude::*;

fn configure_star_routing(
    node_a: &ActorSystem,
    relay_b_id: NodeId,
    node_c_id: NodeId,
) -> Result<(), ActorError> {
    // Relay B must explicitly enable indirect routing in ActorSystemConfig:
    // allow_indirect_routing = true, with an appropriate max_route_hops value.
    // Edge node A then registers B as its next hop toward C.
    node_a.add_route(node_c_id, relay_b_id)?;
    Ok(())
}
```

### Security and Trust Boundaries

1. **Disabled by default**: `ActorSystemConfig::allow_indirect_routing` defaults to `false`. Nodes must not become open relays by accident.
2. **Loop prevention**: Routed envelopes carry a bounded `hop_ttl`, decremented on every relay. Nested `0xFF` envelopes are forbidden, and malformed or exhausted routes are rejected.
3. **Destination isolation**: The destination still enforces `ExportTable`, `ExportGeneration`, protocol metadata, and response-routing checks. Relaying cannot grant access to an unexported private actor.
4. **Trusted relays**: TLS protects each transport hop; it is not an end-to-end application payload signature. Every enabled relay must belong to the same explicitly trusted `ApplicationId` and mTLS administrative domain.
5. **Lifecycle forwarding**: `OneWay`, `Request`/`Response`, `ProxyWatch`/`ProxyDown`, `ActorUnpublished`, and `Link*` are supported. A relay failure without another route produces `NodeDown` and fails affected pending requests.

## 6. Rolling Upgrades with `min_compatible_version`

Strict version equality would reject every old client when a server adds a compatible variant. RAF instead declares a compatible range: **`[MIN_COMPATIBLE_VERSION, PROTOCOL_VERSION]`**.

```rust
use raf::prelude::*;

#[derive(Clone, Debug, WireCodec)]
pub struct QueryV1 { pub id: u64 }

#[derive(Clone, Debug, WireCodec)]
pub struct BatchQueryV2 { pub ids: Vec<u64> }

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "catalog.product_service",
    version = 2,
    min_compatible_version = 1,
    codec = "raf_binary",
    remote
)]
pub enum ProductProto {
    /// Existing v1 variant. Keep its name or pin its old VariantId when renaming.
    #[request(reply = String)]
    GetOne(QueryV1),

    /// Added in v2; old clients do not send this variant.
    #[request(reply = Vec<String>)]
    GetBatch(BatchQueryV2),
}
```

A typical rolling upgrade is:

1. Increase `version` to `2` and set `min_compatible_version = 1`. If an existing variant's field layout changed, override `RemoteProtocol::decode_variant_for_version` and decode according to `incoming_version`.
2. Upgrade server nodes first so they accept both v1 and v2 inbound messages and service requests. Traffic below the compatible range or above the current version is rejected with `ErrorCode::ProtocolMismatch`.
3. Upgrade client nodes. After no v1 nodes remain, a later release can raise the minimum compatible version to `2`.

Run `cargo run --features remote --example remoting_06_rolling_upgrade_versions` for a complete example.

## 7. Local Calls vs Distributed Calls

Local and remote `ActorRef<P>` handles share types and sending syntax, but a network does not provide local shared-memory semantics.

| Dimension | Local `ActorRef<P>` | Remote proxy `ActorRef<P>` | Architectural guidance |
|---|---|---|---|
| **Delivery** | Direct in-process delivery while the target and mailbox accept it | **At-most-once** across the network; disconnected frames are not automatically replayed | Use idempotency keys for cross-network mutations |
| **Ordering** | `StrictFifo` / `BoundedRing` provide strict FIFO for their supported lanes | FIFO applies within the same connection and priority lane; `High` can pass queued `Normal` traffic | Do not infer order across different routes or priority lanes |
| **Failure ambiguity** | `RequestError::ReceiverDown` identifies local receiver termination | `RemoteLinkUnreachable` or `RequestError::Timeout` can leave execution outcome unknown | Reconcile state before retrying non-idempotent operations |
| **Backpressure** | `.send()` can immediately observe local `MailboxFull` | `.send()` observes the local outbound queue; a remote mailbox may reject later | Use request acknowledgement or application-level credits for critical flows |
| **Failure detection** | Local `Down` reports target termination | Heartbeat timeout or transport failure produces `NodeDown` / `RemoteLinkUnreachable`; the remote process may still be running | Use leases and fencing tokens for external resource ownership |
| **Proxy renewal** | A terminated local actor does not resurrect | Old proxies are not resurrected in place; `InstanceNonce` and `ExportGeneration` isolate stale frames | Reconnect and perform a fresh `remote_lookup` after a failure |
