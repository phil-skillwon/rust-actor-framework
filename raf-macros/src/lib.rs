#![forbid(unsafe_code)]

//! Procedural macros for `rust-actor-framework` (`raf`).
//!
//! Provides `#[derive(Protocol)]` and its helper attributes:
//! - `#[protocol(name = "...", version = 1, codec = "wincode_serde", async, max_inline_size = 256)]`
//! - `#[request(reply = R, deferred, async)]`
//! - `#[broadcast]`
//! - `#[variant(id = N, async)]`

use proc_macro::TokenStream;
use quote::quote;
use syn::{DeriveInput, parse_macro_input};

mod codegen_blocking;
mod codegen_codec;
mod codegen_handler;
mod codegen_protocol;
mod hash;
mod parse;

/// Derives `raf::Protocol`, message marker traits (`OneWayMessage`,
/// `RequestMessage`, `BroadcastPayload`), companion `<Protocol>BlockingMessage`,
/// `<Protocol>Handler`, and `ProtocolDispatch` for a static actor protocol enum.
#[proc_macro_derive(Protocol, attributes(protocol, request, broadcast, variant))]
pub fn derive_protocol(input: TokenStream) -> TokenStream {
    let derive_input = parse_macro_input!(input as DeriveInput);
    match expand_protocol(&derive_input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Derives first-class handwritten binary `raf::WireEncode` and `raf::WireDecode`
/// for business structs and enums (zero Serde, zero thread-local overhead,
/// single upfront `BytesMut::reserve`, strict `DecodeCtx` depth/collection bounds).
#[proc_macro_derive(WireCodec, attributes(wire_codec))]
pub fn derive_wire_codec(input: TokenStream) -> TokenStream {
    let derive_input = parse_macro_input!(input as DeriveInput);
    match codegen_codec::expand_wire_codec(&derive_input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn expand_protocol(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let spec = parse::parse_protocol(input)?;
    let protocol_impls = codegen_protocol::generate_protocol_impls(&spec);
    let blocking_enum = codegen_blocking::generate_blocking_enum(&spec);
    let handler_trait = codegen_handler::generate_handler_trait(&spec)?;
    Ok(quote! {
        #protocol_impls
        #blocking_enum
        #handler_trait
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_input(tokens: proc_macro2::TokenStream) -> DeriveInput {
        syn::parse2(tokens).expect("valid DeriveInput")
    }

    #[test]
    fn expand_protocol_covers_sync_async_remote_wincode_serde_and_raf_binary() {
        let sync_remote = parse_input(quote! {
            #[protocol(name = "demo.sync.remote", version = 2, codec = "wincode_serde", remote, max_inline_size = 512)]
            pub enum SyncRemoteProto {
                Ping(PingMsg),
                #[variant(id = 7)]
                Flush,
                Pair(u32, String),
                Named { id: u64, ok: bool },
                #[broadcast]
                Tick(TickMsg),
                #[request(reply = u64)]
                Add(AddReq),
                #[request(reply = String, deferred)]
                Slow(SlowReq),
            }
        });
        let out = expand_protocol(&sync_remote)
            .expect("sync remote protocol expansion")
            .to_string();
        assert!(out.contains("SyncRemoteProtoHandler"));
        assert!(out.contains("SyncRemoteProtoBlockingMessage"));
        assert!(out.contains("RemoteProtocol"));
        assert!(out.contains("RemoteRequestMessage"));

        let async_binary = parse_input(quote! {
            #[protocol(name = "demo.async.binary", codec = "raf_binary", remote, async)]
            pub enum AsyncBinaryProto {
                #[request(reply = u32)]
                Compute(ComputeReq),
                Notify(NotifyMsg),
            }
        });
        let out_bin = expand_protocol(&async_binary)
            .expect("async raf_binary expansion")
            .to_string();
        assert!(out_bin.contains("fn handle_compute"));
        assert!(out_bin.contains("Future"));
        assert!(out_bin.contains("WireEncode"));
        assert!(out_bin.contains("WireDecode"));

        let empty_binary = parse_input(quote! {
            #[protocol(name = "demo.empty.binary", codec = "raf_binary", remote)]
            pub enum EmptyBinaryProto {}
        });
        assert!(expand_protocol(&empty_binary).is_ok());

        // Compile-time mailbox policies (`strict_fifo`, `bounded_ring(N)`, `unordered_sharded`)
        let ring_proto = parse_input(quote! {
            #[protocol(name = "demo.ring", mailbox = "bounded_ring(4_096)")]
            pub enum RingProto { Ping }
        });
        let ring_out = expand_protocol(&ring_proto).unwrap().to_string();
        assert!(ring_out.contains("MailboxPolicy :: BoundedRing (4096usize)"));

        let sharded_proto = parse_input(quote! {
            #[protocol(name = "demo.sharded", mailbox = "unordered_sharded")]
            pub enum ShardedProto { Ping }
        });
        let sharded_out = expand_protocol(&sharded_proto).unwrap().to_string();
        assert!(sharded_out.contains("MailboxPolicy :: UnorderedSharded"));

        let bad_ring = parse_input(quote! {
            #[protocol(name = "demo.bad_ring", mailbox = "bounded_ring(0)")]
            pub enum BadRingProto { Ping }
        });
        assert!(expand_protocol(&bad_ring).is_err());

        let bad_policy = parse_input(quote! {
            #[protocol(name = "demo.bad_policy", mailbox = "invalid_kind")]
            pub enum BadPolicyProto { Ping }
        });
        assert!(expand_protocol(&bad_policy).is_err());

        // Reject invalid numeric codec on remote protocol
        let bad_codec = parse_input(quote! {
            #[protocol(name = "demo.bad", codec = 42, remote)]
            pub enum BadCodecProto {
                Ping(PingMsg),
            }
        });
        assert!(expand_protocol(&bad_codec).is_err());

        // Reject struct instead of enum
        let not_enum = parse_input(quote! {
            pub struct NotAnEnum { a: u32 }
        });
        assert!(expand_protocol(&not_enum).is_err());

        // Reject duplicate variant id
        let dup_id = parse_input(quote! {
            #[protocol(name = "demo.dup")]
            pub enum DupIdProto {
                #[variant(id = 1)]
                A(AMsg),
                #[variant(id = 1)]
                B(BMsg),
            }
        });
        assert!(expand_protocol(&dup_id).is_err());

        // Mixed sync/async per-variant dispatch (S37)
        let mixed = parse_input(quote! {
            #[protocol(name = "demo.mixed")]
            pub enum MixedProto {
                FastSync(FastMsg),
                #[variant(async, id = 77)]
                SlowAsync(SlowMsg),
                #[request(reply = u64, async)]
                AsyncReq(AsyncReqMsg),
                #[request(reply = u64, deferred, async)]
                AsyncDef(AsyncDefMsg),
                #[broadcast]
                #[variant(async)]
                AsyncTick,
            }
        });
        let mixed_out = expand_protocol(&mixed)
            .expect("mixed protocol expansion")
            .to_string();
        assert!(mixed_out.contains("DispatchMode :: Mixed"));
        assert!(mixed_out.contains("__raf_on_receive_sync"));
        assert!(mixed_out.contains("__raf_on_receive_async"));
        assert!(mixed_out.contains("is_async_payload"));

        // Every variant explicitly async collapses to AllAsync
        let all_var_async = parse_input(quote! {
            #[protocol(name = "demo.all_var_async")]
            pub enum AllVarAsyncProto {
                #[variant(async)]
                A,
                #[request(reply = u32, async)]
                B(BMsg),
            }
        });
        let all_var_out = expand_protocol(&all_var_async)
            .expect("all-variant-async expansion")
            .to_string();
        assert!(all_var_out.contains("DispatchMode :: AllAsync"));

        // Duplicate `async` across #[variant(async)] and #[request(..., async)] is rejected
        let dup_async = parse_input(quote! {
            #[protocol(name = "demo.dup_async")]
            pub enum DupAsyncProto {
                #[variant(async)]
                #[request(reply = u32, async)]
                Bad(BadMsg),
            }
        });
        assert!(expand_protocol(&dup_async).is_err());

        // Empty #[variant()] is rejected
        let empty_var_attr = parse_input(quote! {
            #[protocol(name = "demo.empty_var")]
            pub enum EmptyVarProto {
                #[variant()]
                Bad,
            }
        });
        assert!(expand_protocol(&empty_var_attr).is_err());
    }

    #[test]
    fn expand_wire_codec_covers_named_tuple_unit_structs_and_enums() {
        for input in [
            quote! {
                pub struct NamedMsg { pub a: u64, pub b: String }
            },
            quote! {
                pub struct TupleMsg(pub u32, pub bool);
            },
            quote! {
                pub struct UnitMsg;
            },
            quote! {
                pub enum WireEnum {
                    Empty,
                    One(u64),
                    Pair(u32, String),
                    Named { x: i32, y: i32 },
                }
            },
        ] {
            let di = parse_input(input);
            let out = codegen_codec::expand_wire_codec(&di)
                .expect("WireCodec expansion")
                .to_string();
            assert!(out.contains("WireEncode"));
            assert!(out.contains("WireDecode"));
        }

        // Unions are rejected cleanly
        let bad_union = parse_input(quote! {
            pub union BadUnion { a: u32, b: f32 }
        });
        assert!(codegen_codec::expand_wire_codec(&bad_union).is_err());
    }
}
