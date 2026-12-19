#![cfg(feature = "remote")]

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::BytesMut;
use raf::codec::{DecodeCtx, EncodeCtx, SerdeWincodeCodec, WireDecode, WireEncode};
use raf::constants::MAX_NESTING_DEPTH;
use raf::{ActorError, ActorSystem, ActorSystemConfig, ErrorCode};

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
enum Chain {
    End,
    Next(Box<Chain>),
    Maybe(Option<u8>),
}

#[tokio::test]
async fn wincode_serde_leaf_depth_matches_the_decoder() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    for (mut value, leaf_depth) in [(Chain::End, 1), (Chain::Maybe(None), 2)] {
        for _ in leaf_depth..MAX_NESTING_DEPTH {
            value = Chain::Next(Box::new(value));
        }
        let mut buf = BytesMut::new();
        let mut enc = EncodeCtx::new(&sys);
        SerdeWincodeCodec::encode(&value, &mut buf, &mut enc).unwrap();
        let decoded: Chain =
            SerdeWincodeCodec::decode(&mut &buf[..], &mut DecodeCtx::new(&sys)).unwrap();
        assert_eq!(decoded, value);
        let prefix = buf.clone();
        let too_deep = Chain::Next(Box::new(value));
        // Append one recursive wrapper to the independently checked boundary value.
        let mut raw = 1u32.to_le_bytes().to_vec();
        raw.extend_from_slice(&prefix);
        assert_eq!(
            SerdeWincodeCodec::decode::<Chain>(&mut &raw[..], &mut DecodeCtx::new(&sys))
                .unwrap_err()
                .code,
            ErrorCode::NestingTooDeep
        );
        assert_eq!(
            SerdeWincodeCodec::encode(&too_deep, &mut buf, &mut enc)
                .unwrap_err()
                .code,
            ErrorCode::NestingTooDeep
        );
        assert_eq!(buf, prefix);
        SerdeWincodeCodec::encode(&Chain::End, &mut buf, &mut enc).unwrap();
    }
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn wincode_serde_checks_frame_space_before_growing_the_output() {
    let sys = ActorSystem::new(ActorSystemConfig {
        max_frame_size: 64,
        ..Default::default()
    })
    .unwrap();
    let mut buf = BytesMut::with_capacity(64);
    buf.extend_from_slice(b"prefix");
    let original = buf.capacity();
    let mut enc = EncodeCtx::new(&sys);
    assert_eq!(
        SerdeWincodeCodec::encode(&"x".repeat(256 * 1024), &mut buf, &mut enc)
            .unwrap_err()
            .code,
        ErrorCode::FrameTooLarge
    );
    assert_eq!(&buf[..], b"prefix");
    assert_eq!(buf.capacity(), original);
    SerdeWincodeCodec::encode(&"x".repeat(50), &mut buf, &mut enc).unwrap();
    assert_eq!(buf.len(), 64);
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_arrays_charge_the_same_zst_work_on_both_sides() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let mut enc = EncodeCtx::new(&sys);
    let mut dec = DecodeCtx::new(&sys);
    let mut buf = BytesMut::new();
    let value: [u8; 0] = [];
    for _ in 0..4096 {
        value.wire_encode(&mut buf, &mut enc).unwrap();
        <[u8; 0]>::wire_decode(&mut &[][..], &mut dec).unwrap();
    }
    assert_eq!(
        value.wire_encode(&mut buf, &mut enc).unwrap_err().code,
        ErrorCode::CollectionTooLarge
    );
    assert_eq!(
        <[u8; 0]>::wire_decode(&mut &[][..], &mut dec)
            .unwrap_err()
            .code,
        ErrorCode::CollectionTooLarge
    );
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn variable_slice_encoding_samples_large_size_hints() {
    static HINTS: AtomicUsize = AtomicUsize::new(0);
    struct Item(u8);
    impl WireEncode for Item {
        fn wire_size_hint(&self) -> usize {
            HINTS.fetch_add(1, Ordering::Relaxed);
            1
        }
        fn wire_encode(&self, dst: &mut BytesMut, _: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
            dst.extend_from_slice(&[self.0]);
            Ok(())
        }
    }
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let items: Vec<_> = (0..65_536).map(|i| Item(i as u8)).collect();
    let mut buf = BytesMut::new();
    items
        .wire_encode(&mut buf, &mut EncodeCtx::new(&sys))
        .unwrap();
    assert_eq!(buf.len(), 4 + items.len());
    assert!(buf[4..].iter().zip(&items).all(|(a, b)| *a == b.0));
    let calls = HINTS.load(Ordering::Relaxed);
    assert!(calls <= 32, "large Vec used {calls} size hints");
    sys.shutdown().await.unwrap();
}

#[test]
fn option_propagates_saturated_size_hints() {
    struct HugeHint;
    impl WireEncode for HugeHint {
        fn wire_size_hint(&self) -> usize {
            usize::MAX
        }
        fn wire_encode(&self, dst: &mut BytesMut, _: &mut EncodeCtx<'_>) -> Result<(), ActorError> {
            dst.extend_from_slice(&[0]);
            Ok(())
        }
    }
    assert_eq!(Some(HugeHint).wire_size_hint(), usize::MAX);
}
