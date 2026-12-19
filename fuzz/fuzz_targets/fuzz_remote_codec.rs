#![no_main]

//! Fuzz target exercising BOTH `SerdeWincodeCodec` and handwritten binary
//! `WireDecode` / `#[derive(WireCodec)]` / `#[protocol(codec = "raf_binary", remote)]`
//! against arbitrary untrusted wire payloads.
//!
//! Security invariants verified on every input:
//! - Zero panics or UB across unaligned primitive slices, strings, collections,
//!   nested structs, recursive enums, and `WireActorRef` headers.
//! - Hard enforcement of `MAX_NESTING_DEPTH` (32) and `MAX_COLLECTION_LEN`
//!   (1,000,000) + remaining-byte budget before heap allocation.

use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;

use libfuzzer_sys::fuzz_target;
use raf::codec::{DecodeCtx, RemoteProtocol};
use raf::{
    ActorAddr, ActorError, ActorSystem, ActorSystemConfig, AdvertisedEndpoint, ExitReason,
    Protocol, RequestError, SerdeWincodeCodec, VariantId, WireCodec, WireDecode,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, WireCodec)]
enum FuzzTree {
    Leaf(u64),
    Text(String),
    Branch {
        tag: u32,
        left: Box<FuzzTree>,
        right: Option<Box<FuzzTree>>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, WireCodec)]
struct FuzzPayload {
    id: u64,
    flag: bool,
    score: f64,
    label: Option<String>,
    nums: Vec<u64>,
    raw: Vec<u8>,
    kv: BTreeMap<u32, String>,
    tree: FuzzTree,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.fuzz.binary", version = 1, codec = "raf_binary", remote)]
enum FuzzBinaryProto {
    Data(FuzzPayload),
    #[request(reply = FuzzTree)]
    Query(FuzzTree),
    Ping,
}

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

    // 1. Handwritten WireDecode on core RAF & std types
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = FuzzPayload::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = FuzzTree::wire_decode(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = Vec::<u64>::wire_decode(&mut s, &mut ctx);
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
        // Decode untrusted actor-ref wire components (`ActorAddr`, `AdvertisedEndpoint`,
        // ZST `Vec<()>`) directly without triggering live outbound TCP dials to
        // arbitrary fuzzed IPv4/IPv6 addresses.
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = ActorAddr::wire_decode(&mut s, &mut ctx);
        let _ = AdvertisedEndpoint::wire_decode(&mut s, &mut ctx);
        let mut s_wire = data;
        let _ = raf::codec::validate_wire_actor_ref_bytes(&mut s_wire);
        let mut s_zst = data;
        let mut ctx_zst = DecodeCtx::new(sys);
        let _ = Vec::<()>::wire_decode(&mut s_zst, &mut ctx_zst);
        let mut s_bc_zst = data;
        let mut ctx_bc_zst = DecodeCtx::new(sys);
        let _ = SerdeWincodeCodec::decode::<Vec<()>>(&mut s_bc_zst, &mut ctx_bc_zst);
    }

    // 2. Derived `raf_binary` RemoteProtocol variant decoding
    if data.len() >= 4 {
        let vid = VariantId::new(u32::from_le_bytes([data[0], data[1], data[2], data[3]]));
        let mut s = &data[4..];
        let mut ctx = DecodeCtx::new(sys);
        let _ = FuzzBinaryProto::decode_variant(vid, &mut s, &mut ctx);
    }

    // 2b. Streaming FrameDecoder + WireFrame::decode_raw (including S59 0xFF RoutedFrame & inner decode)
    {
        let mut fdec = raf::remote::frame::FrameDecoder::new(64 * 1024);
        fdec.push_bytes(data);
        while let Ok(Some(raw)) = fdec.try_decode_next() {
            let mut ctx = DecodeCtx::new(sys);
            if let Ok(raf::remote::frame::WireFrame::Routed(routed)) =
                raf::remote::frame::WireFrame::decode_raw(raw, &mut ctx)
            {
                let mut inner_ctx = DecodeCtx::new(sys);
                let _ = routed.decode_inner(&mut inner_ctx);
            }
        }
    }

    // Native schemas validate lengths against both the input and the cumulative quota.
    {
        let _ = raf::WincodeCodec::decode::<Vec<u32>>(&mut &data[..], &mut DecodeCtx::new(sys));
        let _ = raf::WincodeCodec::decode::<bytes::Bytes>(&mut &data[..], &mut DecodeCtx::new(sys));
    }

    // 3. SerdeWincodeCodec decoding with identical untrusted payload
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = SerdeWincodeCodec::decode::<FuzzPayload>(&mut s, &mut ctx);
    }
    {
        let mut s = data;
        let mut ctx = DecodeCtx::new(sys);
        let _ = SerdeWincodeCodec::decode::<FuzzTree>(&mut s, &mut ctx);
    }
});
