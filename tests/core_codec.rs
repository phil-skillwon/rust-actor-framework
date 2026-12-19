#![cfg(all(feature = "macros", feature = "remote"))]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use raf::codec::{DecodeCtx, EncodeCtx, WireDecode, WireEncode};
use raf::id::ExportGeneration;
use raf::prelude::*;

#[tokio::test]
async fn wincode_serde_preserves_fixed_width_wire_bytes_and_borrowed_str_visits() {
    // An owned result may still rely on borrowing input during deserialization.
    #[derive(Debug, PartialEq)]
    struct TextLen(usize);

    impl<'de> serde::Deserialize<'de> for TextLen {
        fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            <&str>::deserialize(de).map(|s| Self(s.len()))
        }
    }

    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let value: Result<(), (u16, &str)> = Err((0x1234, "RAF"));
    let mut dst = BytesMut::new();
    SerdeWincodeCodec::encode(&value, &mut dst, &mut EncodeCtx::new(&sys)).unwrap();
    // v0.3.0: u32 discriminant, u16 value, u64 string length, UTF-8 payload.
    let expected = b"\x01\0\0\0\x34\x12\x03\0\0\0\0\0\0\0RAF";
    assert_eq!(dst.as_ref(), expected);

    dst.extend_from_slice(b"tail");
    let mut src = dst.as_ref();
    let decoded: Result<(), (u16, TextLen)> =
        SerdeWincodeCodec::decode(&mut src, &mut DecodeCtx::new(&sys)).unwrap();
    assert_eq!(decoded, Err((0x1234, TextLen(3))));
    assert_eq!(src, b"tail");
    sys.shutdown().await.unwrap();
}

fn roundtrip<T>(sys: &ActorSystem, value: T)
where
    T: WireEncode + WireDecode + PartialEq + std::fmt::Debug,
{
    let mut dst = BytesMut::new();
    let mut enc = EncodeCtx::new(sys);
    value.wire_encode(&mut dst, &mut enc).unwrap();
    let bytes = dst.freeze();
    let mut src: &[u8] = bytes.as_ref();
    let mut dec = DecodeCtx::new(sys).with_backing_bytes(bytes.clone());
    let decoded = T::wire_decode(&mut src, &mut dec).unwrap();
    assert!(src.is_empty(), "decoded value left trailing bytes");
    assert_eq!(decoded, value);
}

#[allow(dead_code)]
#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.tests.core_codec.probe")]
enum CodecProbeProto {
    Ping,
}

struct CodecProbeActor;

impl Actor for CodecProbeActor {
    type Protocol = CodecProbeProto;
}

impl CodecProbeProtoHandler for CodecProbeActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>) {}
}

#[tokio::test]
async fn wire_codec_primitives_collections_tuples_and_raf_types() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    roundtrip(&sys, ());
    roundtrip(&sys, std::marker::PhantomData::<u64>);
    roundtrip(&sys, true);
    roundtrip(&sys, false);
    roundtrip(&sys, u8::MAX);
    roundtrip(&sys, u16::MAX);
    roundtrip(&sys, u32::MAX);
    roundtrip(&sys, u64::MAX);
    roundtrip(&sys, u128::MAX);
    roundtrip(&sys, i8::MIN);
    roundtrip(&sys, i16::MIN);
    roundtrip(&sys, i32::MIN);
    roundtrip(&sys, i64::MIN);
    roundtrip(&sys, i128::MIN);
    roundtrip(&sys, 1.5f32);
    roundtrip(&sys, -2.75f64);

    roundtrip(&sys, "hello RAF".to_owned());
    roundtrip(&sys, Arc::<str>::from("shared RAF"));
    roundtrip(&sys, Bytes::from_static(b"zero-copy-bytes"));
    roundtrip(&sys, vec![1u64, 2, 3, u64::MAX]);
    roundtrip(&sys, vec![vec![1u32, 2], vec![], vec![3, 4]]);
    roundtrip(&sys, vec!["a".to_owned(), "bb".to_owned()]);
    roundtrip(&sys, [1u32, 2, 3, 4]);
    roundtrip(&sys, ["x".to_owned(), "yz".to_owned()]);
    roundtrip(&sys, [(); 4]);
    roundtrip(&sys, vec![(); 4]);
    roundtrip(&sys, Some(42u64));
    roundtrip(&sys, Option::<u64>::None);
    roundtrip(&sys, Ok::<u32, String>(7));
    roundtrip(&sys, Err::<u32, String>("domain error".to_owned()));
    roundtrip(&sys, Box::new((9u64, "boxed".to_owned())));

    let mut btree = BTreeMap::new();
    btree.insert(1u32, "one".to_owned());
    btree.insert(2u32, "two".to_owned());
    roundtrip(&sys, btree);
    let mut hash = HashMap::new();
    hash.insert("alpha".to_owned(), vec![1u32, 2]);
    hash.insert("beta".to_owned(), vec![3]);
    roundtrip(&sys, hash);

    roundtrip(&sys, (1u8,));
    roundtrip(&sys, (1u8, 2u16));
    roundtrip(&sys, (1u8, 2u16, 3u32));
    roundtrip(&sys, (1u8, 2u16, 3u32, 4u64));
    roundtrip(&sys, (1u8, 2u16, 3u32, 4u64, 5i8));
    roundtrip(&sys, (1u8, 2u16, 3u32, 4u64, 5i8, 6i16));
    roundtrip(&sys, (1u8, 2u16, 3u32, 4u64, 5i8, 6i16, 7i32));
    roundtrip(&sys, (1u8, 2u16, 3u32, 4u64, 5i8, 6i16, 7i32, 8i64));
    roundtrip(&sys, (1u8, "nested".to_owned(), vec![2u32, 3]));

    roundtrip(&sys, NodeId::new(11));
    roundtrip(&sys, ActorId::new(22));
    roundtrip(&sys, ActorAddr::new(NodeId::new(33), ActorId::new(44)));
    roundtrip(&sys, ProtocolVersion::V1);
    roundtrip(&sys, VariantId::new(55));
    roundtrip(&sys, CodecId::RAF_BINARY);
    roundtrip(&sys, ExportGeneration::new(66));
    roundtrip(&sys, MessageId::NONE);
    roundtrip(&sys, TransportKind::Tcp);
    roundtrip(&sys, TransportKind::Tls);
    roundtrip(
        &sys,
        AdvertisedEndpoint::tcp("127.0.0.1:9000".parse().unwrap()),
    );
    roundtrip(&sys, AdvertisedEndpoint::tls("[::1]:9443".parse().unwrap()));

    roundtrip(&sys, ErrorCode::InvalidArgument);
    roundtrip(
        &sys,
        ErrorCode::Custom {
            domain: 9,
            code: 99,
        },
    );
    roundtrip(&sys, ActorError::custom_with_message(4, 77, "diagnostic"));
    roundtrip(&sys, PanicError::new("panic summary"));
    roundtrip(&sys, PanicError::unknown());
    roundtrip(&sys, ExitReason::Normal);
    roundtrip(
        &sys,
        ExitReason::Failed(ActorError::new(ErrorCode::ProtocolMismatch)),
    );
    roundtrip(&sys, ExitReason::Panic(PanicError::new("handler panic")));
    roundtrip(&sys, SendError::MailboxFull);
    roundtrip(&sys, SendError::NoRouteToReceivingNode);
    roundtrip(&sys, RequestError::Timeout);
    roundtrip(
        &sys,
        RequestError::Failed(ActorError::new(ErrorCode::BrokenPromise)),
    );
    roundtrip(
        &sys,
        NodeDown {
            node_id: NodeId::new(88),
            error: ActorError::new(ErrorCode::RemoteLinkUnreachable),
        },
    );

    let actor = sys.spawn_ready(CodecProbeActor).await.unwrap();
    let client = sys.async_client();
    let monitor_id = client.watch(&actor);
    roundtrip(
        &sys,
        Down {
            source: actor.addr(),
            reason: ExitReason::Kill,
            monitor_id,
        },
    );
    roundtrip(
        &sys,
        Exit {
            source: actor.addr(),
            reason: ExitReason::RemoteLinkUnreachable,
        },
    );
    client.demonitor(monitor_id);

    actor.kill();
    drop(client);
    sys.shutdown().await.unwrap();
}

#[test]
fn wire_codec_rejects_malformed_inputs_without_panicking() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

    let mut bool_src: &[u8] = &[2];
    let mut bool_ctx = DecodeCtx::new(&sys);
    assert_eq!(
        bool::wire_decode(&mut bool_src, &mut bool_ctx)
            .unwrap_err()
            .code,
        ErrorCode::SerializationFailed
    );

    let mut truncated_vec_src: &[u8] = &[2, 0, 0, 0, 1, 2, 3, 4];
    let mut vec_ctx = DecodeCtx::new(&sys);
    assert!(Vec::<u64>::wire_decode(&mut truncated_vec_src, &mut vec_ctx).is_err());

    let mut utf8_src: &[u8] = &[1, 0, 0, 0, 0xFF];
    let mut utf8_ctx = DecodeCtx::new(&sys);
    assert!(String::wire_decode(&mut utf8_src, &mut utf8_ctx).is_err());

    let mut empty_src: &[u8] = &[];
    let mut empty_ctx = DecodeCtx::new(&sys);
    assert!(u64::wire_decode(&mut empty_src, &mut empty_ctx).is_err());
}

#[derive(Debug, PartialEq, Protocol)]
#[protocol(name = "test.wincode.native", remote, codec = "wincode")]
enum Native {
    #[request(reply = u64)]
    Sum(Vec<u32>),
    #[broadcast]
    Data(Bytes),
    Note(String),
    Flush,
}

#[tokio::test]
async fn native_wincode_uses_header_tags_and_rejects_inconsistent_lengths() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    assert_eq!(Native::CODEC_ID, CodecId::WINCODE);
    assert_eq!(Native::CODEC_ID, CodecId::new(2));
    assert_ne!(Native::CODEC_ID, CodecId::RAF_BINARY);
    assert_ne!(Native::CODEC_ID, CodecId::WINCODE_SERDE);
    for message in [
        Native::Sum((0..1024).collect()),
        Native::Data(Bytes::from_static(b"blob")),
        Native::Note("hello".to_owned()),
        Native::Flush,
    ] {
        let mut body = BytesMut::new();
        let tag = Native::encode_variant(&message, &mut body, &mut EncodeCtx::new(&sys)).unwrap();
        assert_eq!(tag, message.variant_id());
        let expected = match &message {
            Native::Sum(v) => wincode::serialize(v).unwrap(),
            Native::Data(v) => wincode::serialize(v).unwrap(),
            Native::Note(v) => wincode::serialize(v).unwrap(),
            Native::Flush => Vec::new(),
        };
        assert_eq!(&body[..], expected);
        let mut src = &body[..];
        let decoded = Native::decode_variant(tag, &mut src, &mut DecodeCtx::new(&sys)).unwrap();
        assert_eq!(decoded, message);
        assert!(src.is_empty());
        body.extend_from_slice(&[0]);
        assert!(Native::decode_variant(tag, &mut &body[..], &mut DecodeCtx::new(&sys)).is_err());
    }
    let mut reply = BytesMut::new();
    Native::encode_reply_for_variant(
        Native::Sum(vec![]).variant_id(),
        &42u64,
        &mut reply,
        &mut EncodeCtx::new(&sys),
    )
    .unwrap();
    assert_eq!(reply.as_ref(), &42u64.to_le_bytes());
    let mut src = &reply[..];
    assert_eq!(
        <Vec<u32> as RemoteRequestMessage<Native>>::decode_reply(
            &mut src,
            &mut DecodeCtx::new(&sys)
        )
        .unwrap(),
        42
    );
    assert!(src.is_empty());
    sys.shutdown().await.unwrap();
}

#[tokio::test]
async fn serde_bridge_matches_wincode_schemas_in_both_directions() {
    #[derive(
        Debug,
        PartialEq,
        serde::Serialize,
        serde::Deserialize,
        wincode::SchemaWrite,
        wincode::SchemaRead,
    )]
    enum Message {
        Empty,
        Tuple(i128, u128, char),
        Named {
            values: Vec<u32>,
            labels: BTreeMap<String, Option<i64>>,
        },
    }
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    for value in [
        Message::Empty,
        Message::Tuple(i128::MIN, u128::MAX, 'Ω'),
        Message::Named {
            values: (0..1024).collect(),
            labels: BTreeMap::from([("one".into(), Some(-1)), ("two".into(), None)]),
        },
    ] {
        let raw = wincode::serialize(&value).unwrap();
        let mut encoded = BytesMut::new();
        SerdeWincodeCodec::encode(&value, &mut encoded, &mut EncodeCtx::new(&sys)).unwrap();
        assert_eq!(encoded.as_ref(), raw);
        assert_eq!(
            wincode::deserialize_exact::<Message>(&encoded).unwrap(),
            value
        );
        let mut input = &raw[..];
        assert_eq!(
            SerdeWincodeCodec::decode::<Message>(&mut input, &mut DecodeCtx::new(&sys)).unwrap(),
            value
        );
        assert!(input.is_empty());
    }
    sys.shutdown().await.unwrap();
}

#[test]
fn empty_variant_shapes_have_empty_raf_binary_plans_and_bodies() {
    #[derive(Protocol, Debug, PartialEq)]
    #[protocol(name = "raf.test.empty.shapes", remote, codec = "raf_binary")]
    enum Shapes {
        Unit,
        Tuple(),
        Named {},
    }
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    for message in [Shapes::Unit, Shapes::Tuple(), Shapes::Named {}] {
        let plan = Shapes::encode_plan(&message);
        assert_eq!(plan.contiguous_hint, Some(0));
        assert!(plan.align_target.is_none());
        let mut buf = BytesMut::new();
        let id = Shapes::encode_variant(&message, &mut buf, &mut EncodeCtx::new(&sys)).unwrap();
        assert!(buf.is_empty());
        assert_eq!(
            Shapes::decode_variant(id, &mut &buf[..], &mut DecodeCtx::new(&sys)).unwrap(),
            message
        );
    }
    sys.shutdown_blocking().unwrap();
}
