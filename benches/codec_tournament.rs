//! S28 Handwritten Binary `WireCodec` (`raf_binary`) vs `SerdeWincodeCodec` (`wincode_serde`)
//! 10% End-to-End Performance Tournament (SPEC §12.3).
//!
//! Benchmarks 3 canonical payload classes:
//! 1. **Small message (32 B)**: fixed-width struct (`SmallTick`).
//! 2. **Nested struct**: hierarchical `OrderBookUpdate` (nested structs, enum,
//!    `Option<String>`, `Vec<PriceLevel>`).
//! 3. **Large collection (~1 MiB)**: `BulkU64` (`131,072 × u64`) & `BulkBytes` (`1 MiB Vec<u8>`).
//!
//! Measures BOTH:
//! - Pure codec encode + decode throughput, ns/op, wire size, and exact heap
//!   allocation counts (via a lightweight counting `#[global_allocator]`).
//! - End-to-end TCP and mTLS RAF `ActorSystem` request-response throughput &
//!   p50/p95/p99 latency over real loopback sockets.
//!
//! Run full tournament & archive JSON:
//!   cargo bench --all-features --bench codec_tournament -- --record
//!
//! Fast CI smoke mode:
//!   cargo bench --all-features --bench codec_tournament -- --test

#[cfg(not(all(feature = "remote", feature = "macros")))]
fn main() {
    println!("codec_tournament requires `--features remote,macros` (or `--all-features`)");
}

#[cfg(all(feature = "remote", feature = "macros"))]
mod bench_impl {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::env;
    use std::fs;
    use std::hint::black_box;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use raf::codec::{DecodeCtx, EncodeCtx, RemoteProtocol};
    use raf::{
        Actor, ActorSystem, ActorSystemConfig, ConnectConfig, Context,
        DeterministicIdentityGenerator, ListenConfig, Protocol, WireCodec,
    };
    use serde::{Deserialize, Serialize};

    // ── Exact Heap Allocation Counter ────────────────────────────────────────

    struct CountingAlloc;

    static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
    static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

    #[allow(unsafe_code)]
    unsafe impl GlobalAlloc for CountingAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(new_size, Ordering::Relaxed);
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }

    #[global_allocator]
    static GLOBAL: CountingAlloc = CountingAlloc;

    #[inline]
    fn alloc_snapshot() -> (usize, usize) {
        (
            ALLOC_COUNT.load(Ordering::Relaxed),
            ALLOC_BYTES.load(Ordering::Relaxed),
        )
    }

    // ── Shared Payloads (Deriving BOTH Serde and WireCodec!) ─────────────────

    /// 32-byte fixed-width small business message.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub struct SmallTick {
        pub id: u64,
        pub ts_ns: u64,
        pub price: f64,
        pub qty: u32,
        pub flags: u32,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub enum BookSide {
        Bid,
        Ask,
        Cross { imbalance: i64 },
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub struct PriceLevel {
        pub price: f64,
        pub qty: u64,
        pub orders: u32,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub struct BookHeader {
        pub venue_id: u32,
        pub symbol_id: u64,
        pub seq: u64,
        pub side: BookSide,
    }

    /// Multi-level nested struct with enum, optional string, and nested Vec.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub struct OrderBookUpdate {
        pub header: BookHeader,
        pub venue_tag: Option<String>,
        pub levels: Vec<PriceLevel>,
    }

    /// 1 MiB bulk `Vec<u64>` collection (`131,072 × u64`).
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub struct BulkU64 {
        pub tag: u64,
        pub values: Vec<u64>,
    }

    /// 1 MiB bulk `Vec<u8>` blob.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, WireCodec)]
    pub struct BulkBytes {
        pub tag: u64,
        pub payload: Vec<u8>,
    }

    /// 1 MiB zero-copy `bytes::Bytes` blob (sliced directly from inbound frame).
    #[derive(Clone, Debug, PartialEq, WireCodec)]
    pub struct BulkZeroCopyBytes {
        pub tag: u64,
        pub payload: Bytes,
    }

    // ── Identical Protocols: SerdeWincode vs RafBinary ────────────────────────────

    #[derive(Protocol, Clone, Debug, Serialize, Deserialize)]
    #[protocol(
        name = "raf.bench.s28.wincode_serde",
        version = 1,
        codec = "wincode_serde",
        remote
    )]
    pub enum SerdeWincodeProto {
        #[request(reply = SmallTick)]
        EchoSmall(SmallTick),
        #[request(reply = OrderBookUpdate)]
        EchoNested(OrderBookUpdate),
        #[request(reply = BulkU64)]
        EchoBulkU64(BulkU64),
        #[request(reply = BulkBytes)]
        EchoBulkBytes(BulkBytes),
    }

    #[derive(Protocol, Clone, Debug)]
    #[protocol(
        name = "raf.bench.s28.raf_binary",
        version = 1,
        codec = "raf_binary",
        remote
    )]
    pub enum BinaryProto {
        #[request(reply = SmallTick)]
        EchoSmall(SmallTick),
        #[request(reply = OrderBookUpdate)]
        EchoNested(OrderBookUpdate),
        #[request(reply = BulkU64)]
        EchoBulkU64(BulkU64),
        #[request(reply = BulkBytes)]
        EchoBulkBytes(BulkBytes),
        #[request(reply = BulkZeroCopyBytes)]
        EchoBulkZeroCopy(BulkZeroCopyBytes),
    }

    struct SerdeWincodeEchoActor;
    impl Actor for SerdeWincodeEchoActor {
        type Protocol = SerdeWincodeProto;
    }
    impl SerdeWincodeProtoHandler for SerdeWincodeEchoActor {
        fn handle_echo_small(&mut self, _ctx: &mut Context<Self>, req: SmallTick) -> SmallTick {
            req
        }
        fn handle_echo_nested(
            &mut self,
            _ctx: &mut Context<Self>,
            req: OrderBookUpdate,
        ) -> OrderBookUpdate {
            req
        }
        fn handle_echo_bulk_u64(&mut self, _ctx: &mut Context<Self>, req: BulkU64) -> BulkU64 {
            req
        }
        fn handle_echo_bulk_bytes(
            &mut self,
            _ctx: &mut Context<Self>,
            req: BulkBytes,
        ) -> BulkBytes {
            req
        }
    }

    struct BinaryEchoActor;
    impl Actor for BinaryEchoActor {
        type Protocol = BinaryProto;
    }
    impl BinaryProtoHandler for BinaryEchoActor {
        fn handle_echo_small(&mut self, _ctx: &mut Context<Self>, req: SmallTick) -> SmallTick {
            req
        }
        fn handle_echo_nested(
            &mut self,
            _ctx: &mut Context<Self>,
            req: OrderBookUpdate,
        ) -> OrderBookUpdate {
            req
        }
        fn handle_echo_bulk_u64(&mut self, _ctx: &mut Context<Self>, req: BulkU64) -> BulkU64 {
            req
        }
        fn handle_echo_bulk_bytes(
            &mut self,
            _ctx: &mut Context<Self>,
            req: BulkBytes,
        ) -> BulkBytes {
            req
        }
        fn handle_echo_bulk_zero_copy(
            &mut self,
            _ctx: &mut Context<Self>,
            req: BulkZeroCopyBytes,
        ) -> BulkZeroCopyBytes {
            req
        }
    }

    // ── Sample Constructors ──────────────────────────────────────────────────

    fn sample_small() -> SmallTick {
        SmallTick {
            id: 42,
            ts_ns: 1_700_000_000_123_456,
            price: 192.75,
            qty: 500,
            flags: 0x05,
        }
    }

    fn sample_nested() -> OrderBookUpdate {
        OrderBookUpdate {
            header: BookHeader {
                venue_id: 7,
                symbol_id: 9001,
                seq: 123_456,
                side: BookSide::Cross { imbalance: -1250 },
            },
            venue_tag: Some("NASDAQ-ITCH-01".to_owned()),
            levels: (0..16)
                .map(|i| PriceLevel {
                    price: 100.0 + f64::from(i) * 0.05,
                    qty: 1000 + u64::from(i) * 50,
                    orders: 3 + i,
                })
                .collect(),
        }
    }

    fn sample_bulk_u64() -> BulkU64 {
        BulkU64 {
            tag: 0xDEAD_BEEF,
            values: (0..131_072u64)
                .map(|i| i.wrapping_mul(2654435761))
                .collect(),
        }
    }

    /// 1 MB bulk `Vec<u8>` blob (exact `MAX_COLLECTION_LEN = 1_000_000` ceiling).
    fn sample_bulk_bytes() -> BulkBytes {
        BulkBytes {
            tag: 0xCAFE_BABE,
            payload: (0..1_000_000usize).map(|i| (i & 0xFF) as u8).collect(),
        }
    }

    fn sample_bulk_zero_copy() -> BulkZeroCopyBytes {
        BulkZeroCopyBytes {
            tag: 0xCAFE_BABE,
            payload: Bytes::from(
                (0..1_000_000usize)
                    .map(|i| (i & 0xFF) as u8)
                    .collect::<Vec<u8>>(),
            ),
        }
    }

    fn bench_zero_copy_decode_micro(
        sys: &ActorSystem,
        msg: &BinaryProto,
        iters: usize,
        trials: usize,
        with_backing: bool,
    ) -> MicroMetrics {
        let mut buf = BytesMut::with_capacity(1_000_064);
        let mut enc = EncodeCtx::new(sys);
        let vid = BinaryProto::encode_variant(msg, &mut buf, &mut enc).unwrap();
        let frame = buf.freeze();
        let wire_bytes = frame.len();

        let mut ns_trials = Vec::with_capacity(trials);
        let mut alloc_trials = Vec::with_capacity(trials);

        for _ in 0..trials {
            let (a0, _) = alloc_snapshot();
            let start = Instant::now();
            for _ in 0..iters {
                let mut rd: &[u8] = &frame;
                let mut dec = if with_backing {
                    DecodeCtx::new(sys).with_backing_bytes(frame.clone())
                } else {
                    DecodeCtx::new(sys)
                };
                let got = BinaryProto::decode_variant(vid, &mut rd, &mut dec).unwrap();
                black_box(got);
            }
            let elapsed = start.elapsed();
            let (a1, _) = alloc_snapshot();
            ns_trials.push(elapsed.as_nanos() as f64 / iters as f64);
            alloc_trials.push(a1.saturating_sub(a0) as f64 / iters as f64);
        }
        ns_trials.sort_by(|a, b| a.total_cmp(b));
        alloc_trials.sort_by(|a, b| a.total_cmp(b));
        let ns_per_op = ns_trials[ns_trials.len() / 2];
        let allocs_per_op = alloc_trials[alloc_trials.len() / 2];
        MicroMetrics {
            mops: 1_000.0 / ns_per_op,
            ns_per_op,
            wire_bytes,
            allocs_per_op,
        }
    }

    // ── Codec Microbenchmark Helper ──────────────────────────────────────────

    #[derive(Clone, Debug)]
    struct MicroMetrics {
        mops: f64,
        ns_per_op: f64,
        wire_bytes: usize,
        allocs_per_op: f64,
    }

    fn bench_codec_micro<P: RemoteProtocol>(
        sys: &ActorSystem,
        msg: &P,
        iters: usize,
        trials: usize,
    ) -> MicroMetrics {
        let mut buf = BytesMut::with_capacity(64);
        // Warmup + measure wire size
        {
            let mut enc = EncodeCtx::new(sys);
            let mut dec = DecodeCtx::new(sys);
            let vid = P::encode_variant(msg, &mut buf, &mut enc).unwrap();
            let mut rd: &[u8] = &buf;
            let got = P::decode_variant(vid, &mut rd, &mut dec).unwrap();
            black_box(got);
            assert!(rd.is_empty());
        }
        let wire_bytes = buf.len();

        let mut ns_trials = Vec::with_capacity(trials);
        let mut alloc_trials = Vec::with_capacity(trials);

        for _ in 0..trials {
            let (a0, _) = alloc_snapshot();
            let start = Instant::now();
            for _ in 0..iters {
                buf.clear();
                let mut enc = EncodeCtx::new(sys);
                let vid = P::encode_variant(msg, &mut buf, &mut enc).unwrap();
                let mut rd: &[u8] = &buf;
                let mut dec = DecodeCtx::new(sys);
                let got = P::decode_variant(vid, &mut rd, &mut dec).unwrap();
                black_box(got);
            }
            let elapsed = start.elapsed();
            let (a1, _) = alloc_snapshot();
            ns_trials.push(elapsed.as_nanos() as f64 / iters as f64);
            alloc_trials.push(a1.saturating_sub(a0) as f64 / iters as f64);
        }
        ns_trials.sort_by(|a, b| a.total_cmp(b));
        alloc_trials.sort_by(|a, b| a.total_cmp(b));
        let ns_per_op = ns_trials[ns_trials.len() / 2];
        let allocs_per_op = alloc_trials[alloc_trials.len() / 2];
        let mops = 1_000.0 / ns_per_op;
        MicroMetrics {
            mops,
            ns_per_op,
            wire_bytes,
            allocs_per_op,
        }
    }

    // ── End-to-End TCP & TLS Loopback Benchmark Helper ───────────────────────

    #[derive(Clone, Copy, Debug)]
    struct E2eMetrics {
        ops_per_sec: f64,
        p50_us: f64,
        p99_us: f64,
        allocs_per_op: f64,
    }

    fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
        if sorted_ns.is_empty() {
            return 0.0;
        }
        let idx = (((sorted_ns.len() - 1) as f64) * pct).round() as usize;
        sorted_ns[idx.min(sorted_ns.len() - 1)] as f64 / 1_000.0
    }

    #[allow(unused_variables)]
    fn bench_e2e_pair(use_tls: bool, is_test: bool) -> Vec<(&'static str, E2eMetrics, E2eMetrics)> {
        let small_iters = if is_test { 25 } else { 2_000 };
        let nested_iters = if is_test { 25 } else { 1_000 };
        let bulk_iters = if is_test { 4 } else { 80 };

        let srv_cfg = ActorSystemConfig {
            application_id: raf::ApplicationId::new(0x5280),
            node_id_generator: Some(DeterministicIdentityGenerator::new(2801, 1).into_arc()),
            worker_threads: Some(2),
            ..Default::default()
        };
        let cli_cfg = ActorSystemConfig {
            application_id: raf::ApplicationId::new(0x5280),
            node_id_generator: Some(DeterministicIdentityGenerator::new(2802, 2).into_arc()),
            worker_threads: Some(2),
            ..Default::default()
        };

        let srv = ActorSystem::new(srv_cfg).unwrap();
        let cli = ActorSystem::new(cli_cfg).unwrap();

        #[cfg(feature = "tls")]
        let tls_pair = if use_tls {
            use rcgen::{
                BasicConstraints, CertificateParams, DistinguishedName, IsCa, KeyPair, SanType,
            };
            let mut ca_p = CertificateParams::default();
            ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            let mut ca_dn = DistinguishedName::new();
            ca_dn.push(rcgen::DnType::CommonName, "RAF S28 Bench CA");
            ca_p.distinguished_name = ca_dn;
            let ca_k = KeyPair::generate().unwrap();
            let ca_c = ca_p.self_signed(&ca_k).unwrap();
            let ca_pem = ca_c.pem();

            let mut leaf_p = CertificateParams::default();
            let mut ldn = DistinguishedName::new();
            ldn.push(rcgen::DnType::CommonName, "s28-node");
            leaf_p.distinguished_name = ldn;
            leaf_p.subject_alt_names = vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))];
            let lk = KeyPair::generate().unwrap();
            let lc = leaf_p.signed_by(&lk, &ca_c, &ca_k).unwrap();
            let cert_pem = lc.pem();
            let key_pem = lk.serialize_pem();
            Some((ca_pem, cert_pem, key_pem))
        } else {
            None
        };

        let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let listen_cfg = match () {
            #[cfg(feature = "tls")]
            () if use_tls => {
                let (ca, cert, key) = tls_pair.as_ref().unwrap();
                ListenConfig::tls(
                    bind_addr,
                    raf::TlsServerConfig::new(
                        raf::TlsIdentity::from_pem(cert.as_bytes(), key.as_bytes()).unwrap(),
                    )
                    .with_client_ca(raf::TlsCaBundle::from_pem(ca.as_bytes()).unwrap()),
                )
            }
            _ => ListenConfig::tcp(bind_addr),
        };

        let ep = srv.block_on(async {
            let ep = srv.open(listen_cfg).await.unwrap();
            let bc = srv.spawn_ready(SerdeWincodeEchoActor).await.unwrap();
            let bn = srv.spawn_ready(BinaryEchoActor).await.unwrap();
            srv.publish_named("wincode_serde", bc, ep).await.unwrap();
            srv.publish_named("binary", bn, ep).await.unwrap();
            ep
        });

        let connect_cfg = match () {
            #[cfg(feature = "tls")]
            () if use_tls => {
                let (ca, cert, key) = tls_pair.as_ref().unwrap();
                ConnectConfig::tls(
                    ep.addr,
                    raf::TlsClientConfig::new(raf::TlsCaBundle::from_pem(ca.as_bytes()).unwrap())
                        .with_identity(
                            raf::TlsIdentity::from_pem(cert.as_bytes(), key.as_bytes()).unwrap(),
                        ),
                )
            }
            _ => ConnectConfig::tcp(ep.addr),
        };

        let results = cli.block_on(async {
            let peer_nid = cli.connect(connect_cfg).await.unwrap();
            let bc_ref = cli
                .remote_lookup::<SerdeWincodeProto>(peer_nid, "wincode_serde")
                .await
                .unwrap();
            let bn_ref = cli
                .remote_lookup::<BinaryProto>(peer_nid, "binary")
                .await
                .unwrap();
            let ac = cli.async_client();

            let mut out = Vec::new();

            // 1. Small 32B
            let small = sample_small();
            let run_small = || async {
                let mut lats = Vec::with_capacity(small_iters);
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..small_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(small.clone())
                            .request(&bc_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bc_m = E2eMetrics {
                    ops_per_sec: small_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / small_iters as f64,
                };

                lats.clear();
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..small_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(small.clone())
                            .request(&bn_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bn_m = E2eMetrics {
                    ops_per_sec: small_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / small_iters as f64,
                };
                (bc_m, bn_m)
            };
            let (bc_s, bn_s) = run_small().await;
            out.push(("small_32b", bc_s, bn_s));

            // 2. Nested struct
            let nested = sample_nested();
            {
                let mut lats = Vec::with_capacity(nested_iters);
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..nested_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(nested.clone())
                            .request(&bc_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bc_m = E2eMetrics {
                    ops_per_sec: nested_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / nested_iters as f64,
                };

                lats.clear();
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..nested_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(nested.clone())
                            .request(&bn_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bn_m = E2eMetrics {
                    ops_per_sec: nested_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / nested_iters as f64,
                };
                out.push(("nested_book", bc_m, bn_m));
            }

            // 3. Large 1 MiB Vec<u64>
            let bulk_u64 = sample_bulk_u64();
            {
                let mut lats = Vec::with_capacity(bulk_iters);
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..bulk_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(bulk_u64.clone())
                            .request(&bc_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bc_m = E2eMetrics {
                    ops_per_sec: bulk_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / bulk_iters as f64,
                };

                lats.clear();
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..bulk_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(bulk_u64.clone())
                            .request(&bn_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bn_m = E2eMetrics {
                    ops_per_sec: bulk_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / bulk_iters as f64,
                };
                out.push(("bulk_1mb_u64", bc_m, bn_m));
            }

            // 4. Large 1 MiB Vec<u8>
            let bulk_bytes = sample_bulk_bytes();
            {
                let mut lats = Vec::with_capacity(bulk_iters);
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..bulk_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(bulk_bytes.clone())
                            .request(&bc_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bc_m = E2eMetrics {
                    ops_per_sec: bulk_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / bulk_iters as f64,
                };

                lats.clear();
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..bulk_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(bulk_bytes.clone())
                            .request(&bn_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let bn_m = E2eMetrics {
                    ops_per_sec: bulk_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / bulk_iters as f64,
                };
                out.push(("bulk_1mb_bytes", bc_m, bn_m));

                // 5. 1 MiB zero-copy `bytes::Bytes` vs `Vec<u8>` over RafBinary
                let bulk_zc = sample_bulk_zero_copy();
                lats.clear();
                let (a0, _) = alloc_snapshot();
                let t_all = Instant::now();
                for _ in 0..bulk_iters {
                    let t0 = Instant::now();
                    black_box(
                        ac.mail(bulk_zc.clone())
                            .request(&bn_ref, Duration::from_secs(10))
                            .await
                            .unwrap(),
                    );
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                let el = t_all.elapsed();
                let (a1, _) = alloc_snapshot();
                lats.sort_unstable();
                let zc_m = E2eMetrics {
                    ops_per_sec: bulk_iters as f64 / el.as_secs_f64(),
                    p50_us: percentile_us(&lats, 0.50),
                    p99_us: percentile_us(&lats, 0.99),
                    allocs_per_op: a1.saturating_sub(a0) as f64 / bulk_iters as f64,
                };
                out.push(("bulk_1mb_zc", bn_m, zc_m));
            }

            out
        });

        cli.shutdown_blocking().unwrap();
        srv.shutdown_blocking().unwrap();
        results
    }

    pub fn run() {
        let args: Vec<String> = env::args().collect();
        let is_test = args.iter().any(|a| a == "--test");
        let should_record = args.iter().any(|a| a == "--record");

        let trials = if is_test { 1 } else { 5 };
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let small = sample_small();
        let nested = sample_nested();
        let bulk_u64 = sample_bulk_u64();
        let bulk_bytes = sample_bulk_bytes();
        let bulk_zc = sample_bulk_zero_copy();
        let zc_copy = bench_zero_copy_decode_micro(
            &sys,
            &BinaryProto::EchoBulkZeroCopy(bulk_zc.clone()),
            if is_test { 4 } else { 200 },
            trials,
            false,
        );
        let zc_slice = bench_zero_copy_decode_micro(
            &sys,
            &BinaryProto::EchoBulkZeroCopy(bulk_zc),
            if is_test { 4 } else { 20_000 },
            trials,
            true,
        );

        let micro_cases: Vec<(&'static str, MicroMetrics, MicroMetrics)> = vec![
            (
                "small_32b",
                bench_codec_micro(
                    &sys,
                    &SerdeWincodeProto::EchoSmall(small.clone()),
                    if is_test { 500 } else { 100_000 },
                    trials,
                ),
                bench_codec_micro(
                    &sys,
                    &BinaryProto::EchoSmall(small),
                    if is_test { 500 } else { 100_000 },
                    trials,
                ),
            ),
            (
                "nested_book",
                bench_codec_micro(
                    &sys,
                    &SerdeWincodeProto::EchoNested(nested.clone()),
                    if is_test { 200 } else { 40_000 },
                    trials,
                ),
                bench_codec_micro(
                    &sys,
                    &BinaryProto::EchoNested(nested),
                    if is_test { 200 } else { 40_000 },
                    trials,
                ),
            ),
            (
                "bulk_1mb_u64",
                bench_codec_micro(
                    &sys,
                    &SerdeWincodeProto::EchoBulkU64(bulk_u64.clone()),
                    if is_test { 4 } else { 200 },
                    trials,
                ),
                bench_codec_micro(
                    &sys,
                    &BinaryProto::EchoBulkU64(bulk_u64),
                    if is_test { 4 } else { 200 },
                    trials,
                ),
            ),
            (
                "bulk_1mb_bytes",
                bench_codec_micro(
                    &sys,
                    &SerdeWincodeProto::EchoBulkBytes(bulk_bytes.clone()),
                    if is_test { 4 } else { 200 },
                    trials,
                ),
                bench_codec_micro(
                    &sys,
                    &BinaryProto::EchoBulkBytes(bulk_bytes),
                    if is_test { 4 } else { 200 },
                    trials,
                ),
            ),
        ];

        sys.shutdown_blocking().unwrap();

        println!("=== S28 Codec Microbenchmark: SerdeWincode vs RafBinary (WireCodec) ===");
        println!(
            "{:<16} | {:>16} | {:>16} | {:>10} | {:>12} | {:>14}",
            "Payload",
            "SerdeWincode (ns)",
            "RafBinary (ns)",
            "Speedup",
            "Wire (B/R)",
            "Allocs (B/R)"
        );
        println!("{:-<98}", "");
        for (name, bc, bn) in &micro_cases {
            let gain = (bn.mops - bc.mops) / bc.mops * 100.0;
            println!(
                "{:<16} | {:>13.1} ns | {:>13.1} ns | {:>+9.1}% | {:>5}/{:<6} | {:>5.1}/{:<5.1}",
                name,
                bc.ns_per_op,
                bn.ns_per_op,
                gain,
                bc.wire_bytes,
                bn.wire_bytes,
                bc.allocs_per_op,
                bn.allocs_per_op
            );
        }
        let zc_gain = (zc_slice.mops - zc_copy.mops) / zc_copy.mops * 100.0;
        println!(
            "{:<16} | {:>13.1} ns | {:>13.1} ns | {:>+9.1}% | {:>5}/{:<6} | {:>5.1}/{:<5.1}  (Bytes copy vs zero-copy decode)",
            "zc_1mb_decode",
            zc_copy.ns_per_op,
            zc_slice.ns_per_op,
            zc_gain,
            zc_copy.wire_bytes,
            zc_slice.wire_bytes,
            zc_copy.allocs_per_op,
            zc_slice.allocs_per_op
        );

        let tcp_e2e = bench_e2e_pair(false, is_test);
        println!("\n=== S28 End-to-End TCP Request-Response: SerdeWincode vs RafBinary ===");
        for (name, bc, bn) in &tcp_e2e {
            let gain = (bn.ops_per_sec - bc.ops_per_sec) / bc.ops_per_sec * 100.0;
            let (lhs, rhs) = if *name == "bulk_1mb_zc" {
                ("Vec<u8>", "Bytes(ZC)")
            } else {
                ("SerdeWincode", "RafBinary")
            };
            println!(
                "{:<16} | {:<7}: {:>8.0} op/s (p99 {:>7.1}us, {:>5.1} alloc/op) | {:<9}: {:>8.0} op/s (p99 {:>7.1}us, {:>5.1} alloc/op) | {:>+6.1}%",
                name,
                lhs,
                bc.ops_per_sec,
                bc.p99_us,
                bc.allocs_per_op,
                rhs,
                bn.ops_per_sec,
                bn.p99_us,
                bn.allocs_per_op,
                gain
            );
        }

        #[cfg(feature = "tls")]
        let tls_e2e = {
            let res = bench_e2e_pair(true, is_test);
            println!("\n=== S28 End-to-End mTLS Request-Response: SerdeWincode vs RafBinary ===");
            for (name, bc, bn) in &res {
                let gain = (bn.ops_per_sec - bc.ops_per_sec) / bc.ops_per_sec * 100.0;
                let (lhs, rhs) = if *name == "bulk_1mb_zc" {
                    ("Vec<u8>", "Bytes(ZC)")
                } else {
                    ("SerdeWincode", "RafBinary")
                };
                println!(
                    "{:<16} | {:<7}: {:>8.0} op/s (p99 {:>7.1}us, {:>5.1} alloc/op) | {:<9}: {:>8.0} op/s (p99 {:>7.1}us, {:>5.1} alloc/op) | {:>+6.1}%",
                    name,
                    lhs,
                    bc.ops_per_sec,
                    bc.p99_us,
                    bc.allocs_per_op,
                    rhs,
                    bn.ops_per_sec,
                    bn.p99_us,
                    bn.allocs_per_op,
                    gain
                );
            }
            res
        };
        #[cfg(not(feature = "tls"))]
        let tls_e2e: Vec<(&'static str, E2eMetrics, E2eMetrics)> = Vec::new();

        if should_record {
            let out_dir = Path::new("performance/s28_results");
            fs::create_dir_all(out_dir).expect("create performance/s28_results");
            let mut json = String::from(
                "{\n  \"tournament\": \"raf_binary_vs_wincode_serde\",\n  \"micro\": [\n",
            );
            for (idx, (name, bc, bn)) in micro_cases.iter().enumerate() {
                let comma = if idx + 1 < micro_cases.len() { "," } else { "" };
                let gain = (bn.mops - bc.mops) / bc.mops * 100.0;
                json.push_str(&format!(
                    "    {{\"payload\": \"{name}\", \"wincode_serde_ns\": {:.2}, \"raf_binary_ns\": {:.2}, \"speedup_pct\": {:.2}, \"wincode_serde_wire_bytes\": {}, \"raf_binary_wire_bytes\": {}, \"wincode_serde_allocs\": {:.2}, \"raf_binary_allocs\": {:.2}}}{comma}\n",
                    bc.ns_per_op, bn.ns_per_op, gain, bc.wire_bytes, bn.wire_bytes, bc.allocs_per_op, bn.allocs_per_op
                ));
            }
            json.push_str("  ],\n  \"e2e_tcp\": [\n");
            for (idx, (name, bc, bn)) in tcp_e2e.iter().enumerate() {
                let comma = if idx + 1 < tcp_e2e.len() { "," } else { "" };
                let gain = (bn.ops_per_sec - bc.ops_per_sec) / bc.ops_per_sec * 100.0;
                json.push_str(&format!(
                    "    {{\"payload\": \"{name}\", \"wincode_serde_ops\": {:.2}, \"wincode_serde_p50_us\": {:.2}, \"wincode_serde_p99_us\": {:.2}, \"wincode_serde_allocs\": {:.2}, \"raf_binary_ops\": {:.2}, \"raf_binary_p50_us\": {:.2}, \"raf_binary_p99_us\": {:.2}, \"raf_binary_allocs\": {:.2}, \"gain_pct\": {:.2}}}{comma}\n",
                    bc.ops_per_sec, bc.p50_us, bc.p99_us, bc.allocs_per_op, bn.ops_per_sec, bn.p50_us, bn.p99_us, bn.allocs_per_op, gain
                ));
            }
            json.push_str("  ],\n  \"e2e_tls\": [\n");
            for (idx, (name, bc, bn)) in tls_e2e.iter().enumerate() {
                let comma = if idx + 1 < tls_e2e.len() { "," } else { "" };
                let gain = (bn.ops_per_sec - bc.ops_per_sec) / bc.ops_per_sec * 100.0;
                json.push_str(&format!(
                    "    {{\"payload\": \"{name}\", \"wincode_serde_ops\": {:.2}, \"wincode_serde_p50_us\": {:.2}, \"wincode_serde_p99_us\": {:.2}, \"wincode_serde_allocs\": {:.2}, \"raf_binary_ops\": {:.2}, \"raf_binary_p50_us\": {:.2}, \"raf_binary_p99_us\": {:.2}, \"raf_binary_allocs\": {:.2}, \"gain_pct\": {:.2}}}{comma}\n",
                    bc.ops_per_sec, bc.p50_us, bc.p99_us, bc.allocs_per_op, bn.ops_per_sec, bn.p50_us, bn.p99_us, bn.allocs_per_op, gain
                ));
            }
            json.push_str("  ]\n}\n");
            fs::write(out_dir.join("codec_tournament_raw.json"), json)
                .expect("write codec_tournament_raw.json");
        }
    }
}

#[cfg(all(feature = "remote", feature = "macros"))]
fn main() {
    bench_impl::run();
}
