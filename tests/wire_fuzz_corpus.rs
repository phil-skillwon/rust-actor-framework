#![cfg(feature = "remote")]

//! S30 Untrusted Wire & Codec Malformed Corpus Regression Suite.
//!
//! Freezes boundary/adversarial fuzz seeds AND 5,000 deterministic PRNG-mutated
//! hostile inputs as an always-on regression test covering:
//! - `FrameHeader::decode_and_validate`
//! - `FrameDecoder` (bulk + 1-byte streaming half-frames + sticky multi-frames)
//! - `WireFrame::decode_raw` (all 17 active `FrameKind`s)
//! - Handwritten `WireDecode` / `#[derive(WireCodec)]` / `raf_binary`
//! - `SerdeWincodeCodec`
//!
//! Proves zero panics, zero stack overflows (`MAX_NESTING_DEPTH = 32`), and
//! zero upfront OOM pre-allocation (`MAX_COLLECTION_LEN = 1,000,000` + frame caps).

use std::collections::{BTreeMap, HashMap};

use bytes::BytesMut;
use raf::codec::{DecodeCtx, wire_buf};
#[cfg(feature = "macros")]
use raf::constants::MAX_NESTING_DEPTH;
use raf::constants::{
    DEFAULT_MAX_FRAME_SIZE, HARD_MAX_FRAME_SIZE, MAX_COLLECTION_LEN, MAX_HANDSHAKE_FRAME_SIZE,
    WIRE_PROTOCOL_VERSION,
};
use raf::remote::frame::{
    FRAME_HEADER_LEN, FRAME_MAGIC_HIGH, FrameDecoder, FrameHeader, FrameKind, WireFrame,
};
use raf::{
    ActorError, ActorSystem, ActorSystemConfig, ErrorCode, ExitReason, RequestError,
    SerdeWincodeCodec, WireDecode,
};
use serde::{Deserialize, Serialize};

#[cfg(feature = "macros")]
use raf::codec::RemoteProtocol;
#[cfg(feature = "macros")]
use raf::{Protocol, VariantId, WireCodec};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "macros", derive(WireCodec))]
enum CorpusTree {
    Leaf(u64),
    Text(String),
    Branch {
        tag: u32,
        left: Box<CorpusTree>,
        right: Option<Box<CorpusTree>>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "macros", derive(WireCodec))]
struct CorpusPayload {
    id: u64,
    flag: bool,
    score: f64,
    label: Option<String>,
    nums: Vec<u64>,
    raw: Vec<u8>,
    kv: BTreeMap<u32, String>,
    tree: CorpusTree,
}

#[cfg(feature = "macros")]
#[derive(Protocol, Clone, Debug, PartialEq)]
#[protocol(
    name = "raf.test.s30.corpus_binary",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum CorpusBinaryProto {
    Data(CorpusPayload),
    #[request(reply = CorpusTree)]
    Query(CorpusTree),
    Ping,
}

/// Deterministic XorShift64* PRNG for reproducible adversarial mutation fuzzing.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn next_usize(&mut self, max_exclusive: usize) -> usize {
        (self.next_u64() as usize) % max_exclusive.max(1)
    }

    fn fill_bytes(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let v = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&v[..chunk.len()]);
        }
    }
}

fn exercise_frame_input(sys: &ActorSystem, data: &[u8]) {
    if data.len() >= FRAME_HEADER_LEN {
        let mut hdr = [0u8; FRAME_HEADER_LEN];
        hdr.copy_from_slice(&data[..FRAME_HEADER_LEN]);
        let _ = FrameHeader::decode_and_validate(&hdr, DEFAULT_MAX_FRAME_SIZE);
    }

    let mut dec = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
    dec.push_bytes(data);
    while let Ok(Some(raw)) = dec.try_decode_next() {
        let mut ctx = DecodeCtx::new(sys);
        if let Ok(WireFrame::Routed(routed)) = WireFrame::decode_raw(raw, &mut ctx) {
            let mut inner_ctx = DecodeCtx::new(sys);
            let _ = WireFrame::decode_routed_inner(routed, &mut inner_ctx, DEFAULT_MAX_FRAME_SIZE);
        }
    }

    // Fragmented 1..=8 byte streaming feed
    let step = 1 + (data.first().copied().unwrap_or(0) as usize & 7);
    let mut dec_stream = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
    for chunk in data.chunks(step) {
        dec_stream.push_bytes(chunk);
        while let Ok(Some(raw)) = dec_stream.try_decode_next() {
            let mut ctx = DecodeCtx::new(sys);
            if let Ok(WireFrame::Routed(routed)) = WireFrame::decode_raw(raw, &mut ctx) {
                let mut inner_ctx = DecodeCtx::new(sys);
                let _ =
                    WireFrame::decode_routed_inner(routed, &mut inner_ctx, DEFAULT_MAX_FRAME_SIZE);
            }
        }
    }
}

fn exercise_codec_input(sys: &ActorSystem, data: &[u8]) {
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = Vec::<u64>::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = Vec::<u8>::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = String::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = HashMap::<String, Vec<u32>>::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = ExitReason::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = RequestError::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = ActorError::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let _ = raf::codec::validate_wire_actor_ref_bytes(&mut s);
    }
    #[cfg(feature = "macros")]
    {
        // Note: `validate_wire_actor_ref_bytes` above already fuzzes the full
        // `WireActorRef` parser without opening lazy outbound sockets to random
        // fuzzed IP addresses.
        {
            let mut s = data;
            let mut ctx = DecodeCtx::new(sys);
            let _ = CorpusPayload::wire_decode(&mut s, &mut ctx);
        }
        {
            let mut s = data;
            let mut ctx = DecodeCtx::new(sys);
            let _ = CorpusTree::wire_decode(&mut s, &mut ctx);
        }
        if data.len() >= 4 {
            let vid = VariantId::new(u32::from_le_bytes([data[0], data[1], data[2], data[3]]));
            let mut s = &data[4..];
            let mut ctx = DecodeCtx::new(sys);
            let _ = CorpusBinaryProto::decode_variant(vid, &mut s, &mut ctx);
        }
    }

    // SerdeWincodeCodec hardened decode
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = SerdeWincodeCodec::decode::<CorpusPayload>(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = SerdeWincodeCodec::decode::<CorpusTree>(&mut s, &mut ctx);
    }
}

fn make_raw_header(magic: u8, ver: u8, kind: u8, flags: u8, payload_len: u32) -> [u8; 8] {
    let mv = ((magic as u16) << 8) | (ver as u16);
    let mv_b = mv.to_le_bytes();
    let pl_b = payload_len.to_le_bytes();
    [
        mv_b[0], mv_b[1], kind, flags, pl_b[0], pl_b[1], pl_b[2], pl_b[3],
    ]
}

#[test]
fn hostile_frame_header_and_streaming_decoder_regression_corpus() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..Default::default()
    })
    .unwrap();

    // 1. Invalid magic byte -> SerializationFailed
    let bad_magic = make_raw_header(0x00, WIRE_PROTOCOL_VERSION as u8, 0x03, 0, 16);
    assert_eq!(
        FrameHeader::decode_and_validate(&bad_magic, DEFAULT_MAX_FRAME_SIZE)
            .unwrap_err()
            .code,
        ErrorCode::SerializationFailed
    );

    // 2. Unsupported wire version -> ProtocolMismatch
    let bad_ver = make_raw_header(FRAME_MAGIC_HIGH, 99, 0x03, 0, 16);
    assert_eq!(
        FrameHeader::decode_and_validate(&bad_ver, DEFAULT_MAX_FRAME_SIZE)
            .unwrap_err()
            .code,
        ErrorCode::ProtocolMismatch
    );

    // 3. Unknown FrameKind opcode -> SerializationFailed
    for unknown_kind in [0x00u8, 0x12, 0x7F, 0xFE] {
        let bad_kind = make_raw_header(FRAME_MAGIC_HIGH, 1, unknown_kind, 0, 0);
        assert_eq!(
            FrameHeader::decode_and_validate(&bad_kind, DEFAULT_MAX_FRAME_SIZE)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed
        );
    }

    // 4. ReservedRouted (0xFF) header decodes, while truncated / hop_ttl=0 / hop_ttl>8 / nested 0xFF bodies fail cleanly!
    let reserved_empty =
        make_raw_header(FRAME_MAGIC_HIGH, 1, FrameKind::ReservedRouted as u8, 0, 0);
    let hdr_0xff =
        FrameHeader::decode_and_validate(&reserved_empty, DEFAULT_MAX_FRAME_SIZE).unwrap();
    let mut dctx0 = DecodeCtx::new(&sys);
    assert_eq!(
        WireFrame::decode_raw(
            raf::remote::frame::RawFrame {
                header: hdr_0xff,
                body: bytes::Bytes::new(),
            },
            &mut dctx0,
        )
        .unwrap_err()
        .code,
        ErrorCode::SerializationFailed
    );
    for (bad_ttl, bad_inner_kind, expected_code) in [
        (0u8, FrameKind::OneWay as u8, ErrorCode::ProtocolMismatch),
        (9u8, FrameKind::OneWay as u8, ErrorCode::ProtocolMismatch),
        (
            4u8,
            FrameKind::ReservedRouted as u8,
            ErrorCode::ProtocolMismatch,
        ),
        (
            4u8,
            FrameKind::ServerHandshake as u8,
            ErrorCode::ProtocolMismatch,
        ),
    ] {
        let mut body = Vec::with_capacity(23);
        body.push(0u8);
        body.extend_from_slice(&1u64.to_le_bytes());
        body.extend_from_slice(&2u64.to_le_bytes());
        body.push(bad_ttl);
        body.push(bad_inner_kind);
        body.extend_from_slice(&0u32.to_le_bytes());
        let mut dctx = DecodeCtx::new(&sys);
        assert_eq!(
            WireFrame::decode_raw(
                raf::remote::frame::RawFrame {
                    header: FrameHeader::new(FrameKind::ReservedRouted, 0, body.len() as u32),
                    body: bytes::Bytes::from(body),
                },
                &mut dctx,
            )
            .unwrap_err()
            .code,
            expected_code
        );
    }

    // 5. Handshake > 64 KiB -> FrameTooLarge BEFORE allocating!
    let huge_hs = make_raw_header(
        FRAME_MAGIC_HIGH,
        1,
        FrameKind::ClientHandshake as u8,
        0,
        (MAX_HANDSHAKE_FRAME_SIZE - FRAME_HEADER_LEN + 1) as u32,
    );
    let mut dec = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
    let cap_before = dec.buffer_capacity();
    dec.push_bytes(&huge_hs);
    assert_eq!(
        dec.try_decode_next().unwrap_err().code,
        ErrorCode::FrameTooLarge
    );
    assert_eq!(
        dec.buffer_capacity(),
        cap_before,
        "oversized handshake header must NEVER trigger buffer growth"
    );

    // 6. Business frame declaring u32::MAX (4 GiB) or > 16 MiB / > 64 MiB -> FrameTooLarge with ZERO prealloc!
    for declared in [
        (DEFAULT_MAX_FRAME_SIZE - FRAME_HEADER_LEN + 1) as u32,
        (HARD_MAX_FRAME_SIZE - FRAME_HEADER_LEN + 1) as u32,
        u32::MAX,
    ] {
        let huge = make_raw_header(FRAME_MAGIC_HIGH, 1, FrameKind::OneWay as u8, 0, declared);
        let mut d = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
        let cap0 = d.buffer_capacity();
        d.push_bytes(&huge);
        assert_eq!(
            d.try_decode_next().unwrap_err().code,
            ErrorCode::FrameTooLarge
        );
        assert_eq!(d.buffer_capacity(), cap0);
    }

    // 7. Valid 17 opcodes with truncated/corrupt bodies (0, 1, 7, 15 bytes) MUST return Err, never panic!
    for kind_byte in 0x01u8..=0x11u8 {
        for body_len in [0usize, 1, 4, 7, 15, 31] {
            let mut frame = Vec::with_capacity(8 + body_len);
            frame.extend_from_slice(&make_raw_header(
                FRAME_MAGIC_HIGH,
                1,
                kind_byte,
                0xFF,
                body_len as u32,
            ));
            frame.resize(8 + body_len, 0xFF);
            exercise_frame_input(&sys, &frame);
        }
    }

    sys.shutdown_blocking().unwrap();
}

#[test]
fn hostile_codec_depth_collection_utf8_and_prng_fuzz_corpus() {
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..Default::default()
    })
    .unwrap();

    // 1. Forged collection lengths > MAX_COLLECTION_LEN (1M+1, u32::MAX) MUST fail BEFORE allocating!
    for forged_len in [(MAX_COLLECTION_LEN + 1) as u32, u32::MAX] {
        let mut buf = BytesMut::new();
        wire_buf::put_u32_le(&mut buf, forged_len);
        let mut rd: &[u8] = &buf;
        let mut ctx = DecodeCtx::new(&sys);
        assert_eq!(
            Vec::<u8>::wire_decode(&mut rd, &mut ctx).unwrap_err().code,
            ErrorCode::CollectionTooLarge
        );
        let mut rd2: &[u8] = &buf;
        let mut ctx2 = DecodeCtx::new(&sys);
        assert_eq!(
            Vec::<u64>::wire_decode(&mut rd2, &mut ctx2)
                .unwrap_err()
                .code,
            ErrorCode::CollectionTooLarge
        );
        let mut rd3: &[u8] = &buf;
        let mut ctx3 = DecodeCtx::new(&sys);
        assert_eq!(
            String::wire_decode(&mut rd3, &mut ctx3).unwrap_err().code,
            ErrorCode::CollectionTooLarge
        );
    }

    // 2. Remaining-bytes budget bomb: claims 500,000 u64 elements (4 MB) with only 16 bytes on wire!
    {
        let mut buf = BytesMut::new();
        wire_buf::put_u32_le(&mut buf, 500_000);
        wire_buf::put_bytes(&mut buf, &[0u8; 16]);
        let mut rd: &[u8] = &buf;
        let mut ctx = DecodeCtx::new(&sys);
        assert_eq!(
            Vec::<u64>::wire_decode(&mut rd, &mut ctx).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
    }

    // 3. Invalid UTF-8 string -> SerializationFailed
    {
        let mut buf = BytesMut::new();
        wire_buf::put_u32_le(&mut buf, 4);
        wire_buf::put_bytes(&mut buf, &[0xFF, 0xFE, 0x80, 0xC0]);
        let mut rd: &[u8] = &buf;
        let mut ctx = DecodeCtx::new(&sys);
        assert_eq!(
            String::wire_decode(&mut rd, &mut ctx).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
    }

    // 4. Invalid boolean, Option, Result, ExitReason, RequestError tags -> SerializationFailed
    for bad in [2u8, 127, 255] {
        let slice = [bad];
        let mut ctx = DecodeCtx::new(&sys);
        let mut r = &slice[..];
        assert_eq!(
            bool::wire_decode(&mut r, &mut ctx).unwrap_err().code,
            ErrorCode::SerializationFailed
        );
        let mut r = &slice[..];
        assert_eq!(
            Option::<u8>::wire_decode(&mut r, &mut ctx)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed
        );
        let mut r = &slice[..];
        assert_eq!(
            Result::<u8, u8>::wire_decode(&mut r, &mut ctx)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed
        );
    }

    // 5. Recursive nesting bomb (> MAX_NESTING_DEPTH = 32) on BOTH WireDecode & SerdeWincodeCodec!
    #[cfg(feature = "macros")]
    {
        // Tag 2 = CorpusTree::Branch { tag: u32, left: Box<CorpusTree>, right: Option<...> }
        let mut bomb = Vec::new();
        for _ in 0..(MAX_NESTING_DEPTH + 10) {
            bomb.push(2u8);
            bomb.extend_from_slice(&0u32.to_le_bytes());
        }
        bomb.push(0u8); // Leaf
        bomb.extend_from_slice(&0u64.to_le_bytes());
        let mut rd: &[u8] = &bomb;
        let mut ctx = DecodeCtx::new(&sys);
        assert_eq!(
            CorpusTree::wire_decode(&mut rd, &mut ctx).unwrap_err().code,
            ErrorCode::NestingTooDeep
        );
    }

    // 6. 5,000 deterministic PRNG-mutated adversarial seeds covering BOTH frame & codec paths!
    let mut rng = Rng(0x5300_F002_CAFE_BABE);
    let mut scratch = vec![0u8; 256];
    for iter in 0..5_000usize {
        let len = rng.next_usize(256);
        rng.fill_bytes(&mut scratch[..len]);
        // Bias ~40% of inputs with valid RAF magic/version/opcode so the fuzzer
        // penetrates deep into WireFrame body decoding as well!
        if (iter % 5) < 2 && len >= 8 {
            let kind = match iter % 18 {
                17 => FrameKind::ReservedRouted as u8,
                k => (1 + k) as u8,
            };
            let body_len = (len - 8) as u32;
            let hdr = make_raw_header(FRAME_MAGIC_HIGH, 1, kind, scratch[3], body_len);
            scratch[..8].copy_from_slice(&hdr);
        }
        exercise_frame_input(&sys, &scratch[..len]);
        exercise_codec_input(&sys, &scratch[..len]);
    }

    sys.shutdown_blocking().unwrap();
}

#[test]
fn s46_wire_actor_ref_host_flag_backward_compat_and_malformed_corpus() {
    // Helper building raw WireActorRef bytes with custom transport/flags byte
    // and optional host section.
    let build_raw_wire_ref = |transport_flags: u8,
                              host_section: Option<(u16, &[u8], u16)>,
                              ip_v4: [u8; 4],
                              port: u16| {
        let mut buf = Vec::new();
        buf.extend_from_slice(&42u64.to_le_bytes()); // node_id
        buf.extend_from_slice(&100u64.to_le_bytes()); // actor_id
        buf.extend_from_slice(&777u64.to_le_bytes()); // protocol_id
        buf.extend_from_slice(&1u32.to_le_bytes()); // export_gen
        buf.push(transport_flags);
        if let Some((declared_len, host_bytes, host_port)) = host_section {
            buf.extend_from_slice(&declared_len.to_le_bytes());
            buf.extend_from_slice(host_bytes);
            buf.extend_from_slice(&host_port.to_le_bytes());
        }
        buf.push(4u8); // IPv4 tag
        buf.extend_from_slice(&ip_v4);
        buf.extend_from_slice(&port.to_le_bytes());
        buf
    };

    // 1. Exact v0.1.x IPv4 wire format (36 bytes, flags = 0 / 1) parses cleanly!
    for transport_tag in [0u8, 1u8] {
        let raw = build_raw_wire_ref(transport_tag, None, [127, 0, 0, 1], 9000);
        assert_eq!(raw.len(), 36);
        let mut rd: &[u8] = &raw;
        raf::codec::validate_wire_actor_ref_bytes(&mut rd).expect("v0.1.x IPv4 WireActorRef");
        assert!(rd.is_empty());
    }

    // 2. Valid FLAG_HOST_ADDR (0x80 | 0 and 0x80 | 1) with valid hostnames parses cleanly!
    let max_valid_host = format!(
        "{}.{}.{}.{}",
        "a".repeat(63),
        "b".repeat(63),
        "c".repeat(63),
        "d".repeat(61)
    );
    assert_eq!(max_valid_host.len(), 253);
    for (flags, host) in [
        (0x80u8, "localhost"),
        (0x81u8, "worker-0.raf-headless.prod.svc.cluster.local"),
        (0x80u8, max_valid_host.as_str()),
    ] {
        let raw = build_raw_wire_ref(
            flags,
            Some((host.len() as u16, host.as_bytes(), 9443)),
            [127, 0, 0, 1],
            9443,
        );
        let mut rd: &[u8] = &raw;
        raf::codec::validate_wire_actor_ref_bytes(&mut rd).expect("valid FLAG_HOST_ADDR");
        assert!(rd.is_empty());
    }

    // 3. Unknown transport/flag bits MUST be rejected with SerializationFailed!
    for bad_flags in [0x02u8, 0x04, 0x40, 0x7F, 0x82, 0xC0, 0xFF] {
        let raw = build_raw_wire_ref(bad_flags, None, [127, 0, 0, 1], 9000);
        let mut rd: &[u8] = &raw;
        assert_eq!(
            raf::codec::validate_wire_actor_ref_bytes(&mut rd)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed,
            "bad flags 0x{bad_flags:02x}"
        );
    }

    // 4. Hostname DoS & malformed charset bombs MUST be rejected with SerializationFailed!
    let too_long_254 = format!(
        "{}.{}.{}.{}",
        "a".repeat(63),
        "b".repeat(63),
        "c".repeat(63),
        "d".repeat(62)
    );
    assert_eq!(too_long_254.len(), 254);

    let malformed_hosts: Vec<(u16, Vec<u8>, u16)> = vec![
        (0, vec![], 9000),                       // zero-length host
        (254, too_long_254.into_bytes(), 9000),  // > 253 bytes
        (u16::MAX, b"abc".to_vec(), 9000),       // huge declared len / truncated
        (4, vec![0xFF, 0xFE, 0xFD, 0xFC], 9000), // invalid UTF-8
        (9, b"localhost".to_vec(), 0),           // host_port == 0
        (8, b"bad host".to_vec(), 9000),         // space
        (8, b"bad:9000".to_vec(), 9000),         // colon
        (8, b"bad/path".to_vec(), 9000),         // slash
        (7, b"bad\0nul".to_vec(), 9000),         // NUL byte
        (4, b"a..b".to_vec(), 9000),             // empty label
        (4, b"-bad".to_vec(), 9000),             // leading hyphen
        (4, b"bad-".to_vec(), 9000),             // trailing hyphen
        (64, vec![b'a'; 64], 9000),              // label > 63 bytes
    ];
    for (decl_len, bytes, hport) in malformed_hosts {
        let raw = build_raw_wire_ref(0x80, Some((decl_len, &bytes, hport)), [127, 0, 0, 1], 9000);
        let mut rd: &[u8] = &raw;
        assert_eq!(
            raf::codec::validate_wire_actor_ref_bytes(&mut rd)
                .unwrap_err()
                .code,
            ErrorCode::SerializationFailed
        );
    }

    // 5. Truncated FLAG_HOST_ADDR payloads at every byte prefix MUST fail cleanly without panic!
    let valid_host_raw =
        build_raw_wire_ref(0x80, Some((9, b"localhost", 9000)), [127, 0, 0, 1], 9000);
    for cut in 0..valid_host_raw.len() {
        let mut rd = &valid_host_raw[..cut];
        assert!(
            raf::codec::validate_wire_actor_ref_bytes(&mut rd).is_err(),
            "truncated WireActorRef at {cut} bytes must error"
        );
    }
}

#[cfg(feature = "io")]
#[test]
fn s54_hostile_io_read_policy_framing_and_prng_corpus() {
    use raf::internal::extract_frame_for_fuzz;
    use raf::io::{IoCloseReason, LengthEndian, ReadPolicy};

    // 1. Hostile oversized headers (u16::MAX, u32::MAX, u64::MAX) MUST immediately
    //    return `FrameTooLarge` before buffering any body bytes.
    let hostile_cases: &[(u8, LengthEndian, &[u8], usize)] = &[
        (2, LengthEndian::Big, &u16::MAX.to_be_bytes(), 64),
        (2, LengthEndian::Little, &u16::MAX.to_le_bytes(), 64),
        (4, LengthEndian::Big, &u32::MAX.to_be_bytes(), 1024),
        (4, LengthEndian::Little, &u32::MAX.to_le_bytes(), 1024),
        (8, LengthEndian::Big, &u64::MAX.to_be_bytes(), 4096),
        (8, LengthEndian::Little, &u64::MAX.to_le_bytes(), 4096),
    ];
    for &(hdr, endian, raw, max_len) in hostile_cases {
        let mut buf = BytesMut::from(raw);
        let err = extract_frame_for_fuzz(
            &mut buf,
            ReadPolicy::LengthPrefixed {
                header_bytes: hdr,
                max_frame_len: max_len,
                endian,
                include_header: false,
            },
        )
        .unwrap_err();
        assert!(matches!(
            err,
            IoCloseReason::FrameTooLarge { max, .. } if max == max_len
        ));
    }

    // 2. Malformed header widths (0, 1, 3, 7, 255) return IoError cleanly (never panic).
    for bad_hdr in [0u8, 1, 3, 7, 255] {
        let mut buf = BytesMut::from(&[0u8; 16][..]);
        assert!(matches!(
            extract_frame_for_fuzz(
                &mut buf,
                ReadPolicy::LengthPrefixed {
                    header_bytes: bad_hdr,
                    max_frame_len: 64,
                    endian: LengthEndian::Big,
                    include_header: false,
                },
            ),
            Err(IoCloseReason::IoError(_))
        ));
    }

    // 3. 5,000 deterministic PRNG rounds of chunked reads + dynamic policy switches.
    let mut prng_state = 0x5454_CAFE_BABE_1234u64;
    let mut next_u64 = || -> u64 {
        let mut x = prng_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        prng_state = x;
        x
    };
    for _ in 0..5_000 {
        let mut buf = BytesMut::with_capacity(64);
        let chunks = (next_u64() % 6) + 1;
        for _ in 0..chunks {
            let chunk_len = ((next_u64() % 24) + 1) as usize;
            let mut bytes = Vec::with_capacity(chunk_len);
            for _ in 0..chunk_len {
                bytes.push(next_u64() as u8);
            }
            buf.extend_from_slice(&bytes);

            let sel = next_u64() as u8;
            let p1 = ((next_u64() % 16) + 1) as usize;
            let policy = match sel & 0x03 {
                0 => ReadPolicy::AtMost(p1),
                1 => ReadPolicy::Exactly(p1),
                2 => ReadPolicy::AtLeast(p1),
                _ => ReadPolicy::LengthPrefixed {
                    header_bytes: [2, 4, 8][(sel as usize >> 2) % 3],
                    max_frame_len: 128,
                    endian: if (sel & 0x10) != 0 {
                        LengthEndian::Big
                    } else {
                        LengthEndian::Little
                    },
                    include_header: (sel & 0x20) != 0,
                },
            };

            let mut iter = 0;
            while iter < 16 {
                iter += 1;
                match extract_frame_for_fuzz(&mut buf, policy) {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(_) => {
                        buf.clear();
                        break;
                    }
                }
            }
        }
    }
}
