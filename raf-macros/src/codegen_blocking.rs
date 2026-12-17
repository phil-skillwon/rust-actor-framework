//! Code generation for companion `<Protocol>BlockingMessage` enum and
//! `Protocol::into_blocking_message` implementation.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::parse::{OneWayFields, ProtocolSpec, VariantKind};

/// Returns the identifier of the generated companion blocking message enum.
pub(crate) fn blocking_enum_ident(spec: &ProtocolSpec) -> syn::Ident {
    format_ident!("{}BlockingMessage", spec.ident)
}

/// Generates the `<Protocol>BlockingMessage` enum definition.
pub(crate) fn generate_blocking_enum(spec: &ProtocolSpec) -> TokenStream {
    let raf = &spec.crate_path;
    let vis = &spec.vis;
    let blocking_ident = blocking_enum_ident(spec);
    let proto_ident = &spec.ident;

    let mut variants_ts = Vec::with_capacity(spec.variants.len());
    for variant in &spec.variants {
        let var_ident = &variant.ident;
        let ts = match &variant.kind {
            VariantKind::Request {
                req_ty, reply_ty, ..
            } => quote! {
                #var_ident(#req_ty, #raf::ResponsePromise<#reply_ty>)
            },
            VariantKind::Broadcast { inner_ty: Some(ty) } => quote! {
                #var_ident(#raf::Shared<#ty>)
            },
            VariantKind::Broadcast { inner_ty: None } => quote! {
                #var_ident
            },
            VariantKind::OneWay { fields } => match fields {
                OneWayFields::Unit => quote! { #var_ident },
                OneWayFields::SingleTuple(ty) => quote! { #var_ident(#ty) },
                OneWayFields::MultiTuple(tys) => quote! { #var_ident(#(#tys),*) },
                OneWayFields::Named(named) => {
                    let field_defs = named.iter().map(|(id, ty)| quote! { #id: #ty });
                    quote! { #var_ident { #(#field_defs),* } }
                }
            },
        };
        variants_ts.push(ts);
    }

    let doc = format!(
        "Companion pull-model message enum for [`{proto_ident}`], consumed by `BlockingActor`.\n\n\
         Request variants carry `(ReqStruct, ResponsePromise<R>)` and `#[broadcast]` variants carry zero-copy `Shared<Inner>`."
    );

    quote! {
        #[doc = #doc]
        #[allow(dead_code, clippy::enum_variant_names)]
        #vis enum #blocking_ident {
            #(#variants_ts,)*
        }
    }
}

/// Generates the body of `Protocol::into_blocking_message`.
pub(crate) fn generate_into_blocking_body(spec: &ProtocolSpec) -> TokenStream {
    let raf = &spec.crate_path;
    let proto_ident = &spec.ident;
    let blocking_ident = blocking_enum_ident(spec);

    if spec.variants.is_empty() {
        return quote! {
            match payload {
                #raf::Payload::Owned(msg) => match msg {},
                #raf::Payload::Shared(arc) => match *arc {},
            }
        };
    }

    let mut owned_arms = Vec::with_capacity(spec.variants.len());
    let mut shared_arms = Vec::with_capacity(spec.variants.len());

    for variant in &spec.variants {
        let var_ident = &variant.ident;
        match &variant.kind {
            VariantKind::Request { reply_ty, .. } => {
                owned_arms.push(quote! {
                    #proto_ident::#var_ident(req) => #blocking_ident::#var_ident(
                        req,
                        #raf::internal::promise_from_route::<#reply_ty>(reply_route),
                    )
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident(_) => {
                        ::core::unreachable!(
                            "#[request] variants cannot be delivered via Payload::Shared"
                        )
                    }
                });
            }
            VariantKind::Broadcast {
                inner_ty: Some(inner_ty),
            } => {
                owned_arms.push(quote! {
                    #proto_ident::#var_ident(inner) => #blocking_ident::#var_ident(
                        #raf::Shared::from_owned(inner)
                    )
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident(_) => {
                        struct __RafBroadcastProj;
                        impl #raf::internal::StaticArcProjector<#proto_ident, #inner_ty> for __RafBroadcastProj {
                            #[inline]
                            fn project(p: &#proto_ident) -> &#inner_ty {
                                match p {
                                    #proto_ident::#var_ident(inner) => inner,
                                    _ => ::core::unreachable!("variant already matched before projection"),
                                }
                            }
                        }
                        #blocking_ident::#var_ident(
                            #raf::Shared::project_arc_static::<#proto_ident, __RafBroadcastProj>(arc)
                        )
                    }
                });
            }
            VariantKind::Broadcast { inner_ty: None } => {
                owned_arms.push(quote! {
                    #proto_ident::#var_ident => #blocking_ident::#var_ident
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident => #blocking_ident::#var_ident
                });
            }
            VariantKind::OneWay { fields } => match fields {
                OneWayFields::Unit => {
                    owned_arms.push(quote! {
                        #proto_ident::#var_ident => #blocking_ident::#var_ident
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident => #blocking_ident::#var_ident
                    });
                }
                OneWayFields::SingleTuple(_) => {
                    owned_arms.push(quote! {
                        #proto_ident::#var_ident(msg) => #blocking_ident::#var_ident(msg)
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident(_) => {
                            ::core::unreachable!(
                                "non-#[broadcast] variant cannot be delivered via Payload::Shared"
                            )
                        }
                    });
                }
                OneWayFields::MultiTuple(tys) => {
                    let bindings: Vec<_> = (0..tys.len())
                        .map(|i| format_ident!("__raf_arg_{i}"))
                        .collect();
                    owned_arms.push(quote! {
                        #proto_ident::#var_ident(#(#bindings),*) => {
                            #blocking_ident::#var_ident(#(#bindings),*)
                        }
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident(..) => {
                            ::core::unreachable!(
                                "non-#[broadcast] variant cannot be delivered via Payload::Shared"
                            )
                        }
                    });
                }
                OneWayFields::Named(named) => {
                    let idents: Vec<_> = named.iter().map(|(id, _)| id).collect();
                    owned_arms.push(quote! {
                        #proto_ident::#var_ident { #(#idents),* } => {
                            #blocking_ident::#var_ident { #(#idents),* }
                        }
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident { .. } => {
                            ::core::unreachable!(
                                "non-#[broadcast] variant cannot be delivered via Payload::Shared"
                            )
                        }
                    });
                }
            },
        }
    }

    quote! {
        match payload {
            #raf::Payload::Owned(msg) => match msg {
                #(#owned_arms,)*
            },
            #raf::Payload::Shared(arc) => match arc.as_ref() {
                #(#shared_arms,)*
            },
        }
    }
}
