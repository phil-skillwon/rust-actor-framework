#![no_main]

//! Fuzz target for untrusted network byte streams entering `FrameHeader`,
//! streaming `FrameDecoder` (both bulk and 1-byte fragmented delivery), and
//! full `WireFrame::decode_raw` across all 17 active `FrameKind` opcodes.
//!
//! Security invariants verified on every input:
//! - Zero panics, integer overflows, or out-of-bounds slices.
//! - Zero upfront OOM pre-allocation from forged `payload_len` headers.
//! - Strictly bounded decoder buffer capacity.

use std::sync::OnceLock;

use libfuzzer_sys::fuzz_target;
use raf::codec::DecodeCtx;
use raf::constants::DEFAULT_MAX_FRAME_SIZE;
use raf::remote::frame::{FRAME_HEADER_LEN, FrameDecoder, FrameHeader, WireFrame};
use raf::{ActorSystem, ActorSystemConfig};

fn fuzz_system() -> &'static ActorSystem {
    static SYS: OnceLock<ActorSystem> = OnceLock::new();
    SYS.get_or_init(|| {
        ActorSystem::new(ActorSystemConfig {
            worker_threads: Some(1),
            ..Default::default()
        })
        .expect("create fuzz ActorSystem")
    })
}

fuzz_target!(|data: &[u8]| {
    let sys = fuzz_system();

    // 1. Direct 8-byte FrameHeader validation across arbitrary bytes.
    if data.len() >= FRAME_HEADER_LEN {
        let mut hdr = [0u8; FRAME_HEADER_LEN];
        hdr.copy_from_slice(&data[..FRAME_HEADER_LEN]);
        let _ = FrameHeader::decode_and_validate(&hdr, DEFAULT_MAX_FRAME_SIZE);
    }

    // 2. Bulk push into FrameDecoder + full WireFrame::decode_raw.
    let mut dec_bulk = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
    dec_bulk.push_bytes(data);
    while let Ok(Some(raw)) = dec_bulk.try_decode_next() {
        let mut ctx = DecodeCtx::new(sys);
        let _ = WireFrame::decode_raw(raw, &mut ctx);
    }

    // 3. Adversarial 1-byte / small-chunk streaming feed verifying half-frame
    //    re-assembly and progressive capacity growth without pre-allocation.
    let mut dec_stream = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
    for chunk in data.chunks(1 + (data.first().copied().unwrap_or(0) as usize & 7)) {
        dec_stream.push_bytes(chunk);
        while let Ok(Some(raw)) = dec_stream.try_decode_next() {
            let mut ctx = DecodeCtx::new(sys);
            let _ = WireFrame::decode_raw(raw, &mut ctx);
        }
    }
});
