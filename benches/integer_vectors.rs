//! Focused integer-vector encoding sweep through the public protocol API.
#![forbid(unsafe_code)]

use std::hint::black_box;
use std::time::Instant;

use bytes::BytesMut;
use raf::prelude::*;

macro_rules! vector_protocol {
    ($name:ident, $protocol:ident, $elem:ty, $wire:literal) => {
        #[derive(Debug, PartialEq, WireCodec)]
        struct $name {
            tag: u64,
            values: Vec<$elem>,
        }

        #[derive(Debug, PartialEq, Protocol)]
        #[protocol(name = $wire, codec = "raf_binary", remote)]
        enum $protocol {
            #[request(reply = $name)]
            Echo($name),
        }
    };
}

vector_protocol!(Shorts, U16s, u16, "bench.integer.u16");
vector_protocol!(Ints, U32s, u32, "bench.integer.u32");
vector_protocol!(Longs, U64s, u64, "bench.integer.u64");

fn measure<P: RemoteProtocol + PartialEq + std::fmt::Debug>(
    sys: &ActorSystem,
    msg: P,
    size: usize,
    smoke: bool,
) {
    let mut dst = BytesMut::with_capacity(size + 12);
    let id = P::encode_variant(&msg, &mut dst, &mut EncodeCtx::new(sys)).unwrap();
    assert_eq!(dst.len(), size + 12);
    let mut src = &dst[..];
    assert_eq!(
        P::decode_variant(id, &mut src, &mut DecodeCtx::new(sys)).unwrap(),
        msg
    );
    assert!(src.is_empty());

    let mut encode = || {
        dst.clear();
        let id = P::encode_variant(black_box(&msg), &mut dst, &mut EncodeCtx::new(sys)).unwrap();
        black_box((id, &dst[..]));
    };
    let n = if smoke {
        4
    } else {
        (128 * 1024 * 1024 / size).min(200_000)
    };
    for _ in 0..(n / 10).max(1) {
        encode();
    }
    for trial in 1..=if smoke { 1 } else { 9 } {
        let start = Instant::now();
        for _ in 0..n {
            encode();
        }
        let ns = start.elapsed().as_nanos() as f64 / n as f64;
        println!("{},{size},{trial},{n},{ns:.2}", P::WIRE_NAME);
    }
}

fn main() {
    let smoke = std::env::args().any(|arg| arg == "--test");
    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(1),
        ..Default::default()
    })
    .unwrap();
    println!("protocol,data_bytes,trial,iterations,ns_per_encode");
    for size in [
        256, 1024, 2048, 4080, 4096, 4112, 8192, 16384, 65536, 1_048_576,
    ] {
        measure(
            &sys,
            U16s::Echo(Shorts {
                tag: 42,
                values: vec![12; size / 2],
            }),
            size,
            smoke,
        );
        measure(
            &sys,
            U32s::Echo(Ints {
                tag: 42,
                values: vec![34; size / 4],
            }),
            size,
            smoke,
        );
        measure(
            &sys,
            U64s::Echo(Longs {
                tag: 42,
                values: vec![56; size / 8],
            }),
            size,
            smoke,
        );
    }
    sys.shutdown_blocking().unwrap();
}
