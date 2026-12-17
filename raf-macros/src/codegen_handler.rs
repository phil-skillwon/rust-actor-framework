//! Code generation for companion `<Protocol>Handler` trait (sync fn or native
//! AFIT async fn), internal `__raf_on_receive` dispatch, and `ProtocolDispatch<A>`.

use std::collections::HashMap;

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::{Error, Result};

use crate::parse::{DispatchModeSpec, OneWayFields, ProtocolSpec, VariantKind};

/// Converts a PascalCase / CamelCase enum variant name into `snake_case`.
pub(crate) fn to_snake_case(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let mut out = String::with_capacity(name.len() + 4);
    for (i, &c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                let prev = chars[i - 1];
                let next_is_lower = chars.get(i + 1).is_some_and(|n| n.is_ascii_lowercase());
                if prev.is_ascii_lowercase()
                    || prev.is_ascii_digit()
                    || (prev.is_ascii_uppercase() && next_is_lower)
                {
                    out.push('_');
                }
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Generates `<Protocol>Handler` and `impl<A: <Protocol>Handler> ProtocolDispatch<A> for <Protocol>`.
pub(crate) fn generate_handler_trait(spec: &ProtocolSpec) -> Result<TokenStream> {
    let raf = &spec.crate_path;
    let vis = &spec.vis;
    let proto_ident = &spec.ident;
    let handler_ident = format_ident!("{proto_ident}Handler");
    let dispatch_mode = spec.dispatch_mode;

    // Detect duplicate snake_case handler method names (e.g. `GetId` vs `GetID`).
    let mut seen_methods: HashMap<String, (String, Span)> = HashMap::new();
    let mut method_sigs = Vec::with_capacity(spec.variants.len());
    let mut sync_owned_arms = Vec::new();
    let mut sync_shared_arms = Vec::new();
    let mut async_owned_arms = Vec::new();
    let mut async_shared_arms = Vec::new();
    let mut async_match_pats = Vec::new();

    for variant in &spec.variants {
        let var_ident = &variant.ident;
        let raw_name = var_ident.to_string();
        let stripped_name = raw_name.strip_prefix("r#").unwrap_or(&raw_name);
        let method_name = format!("handle_{}", to_snake_case(stripped_name));
        if let Some((prev_var, _)) = seen_methods.get(&method_name) {
            return Err(Error::new(
                variant.span,
                format!(
                    "handler method name collision `{method_name}` between variants `{prev_var}` and `{var_ident}`"
                ),
            ));
        }
        seen_methods.insert(method_name.clone(), (var_ident.to_string(), variant.span));
        let method_ident = format_ident!("{method_name}");

        let is_async = variant.is_async;
        let await_tok = if is_async {
            quote! { .await }
        } else {
            quote! {}
        };
        let (owned_arms, shared_arms) = if is_async {
            (&mut async_owned_arms, &mut async_shared_arms)
        } else {
            (&mut sync_owned_arms, &mut sync_shared_arms)
        };

        if is_async {
            let pat = match &variant.kind {
                VariantKind::Request { .. }
                | VariantKind::Broadcast { inner_ty: Some(_) }
                | VariantKind::OneWay {
                    fields: OneWayFields::SingleTuple(_) | OneWayFields::MultiTuple(_),
                } => quote! { #proto_ident::#var_ident(..) },
                VariantKind::Broadcast { inner_ty: None }
                | VariantKind::OneWay {
                    fields: OneWayFields::Unit,
                } => quote! { #proto_ident::#var_ident },
                VariantKind::OneWay {
                    fields: OneWayFields::Named(_),
                } => quote! { #proto_ident::#var_ident { .. } },
            };
            async_match_pats.push(pat);
        }

        match &variant.kind {
            VariantKind::Request {
                req_ty,
                reply_ty,
                deferred: false,
            } => {
                let sig = if is_async {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                            msg: #req_ty,
                        ) -> impl ::core::future::Future<Output = #reply_ty> + ::core::marker::Send;
                    }
                } else {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                            msg: #req_ty,
                        ) -> #reply_ty;
                    }
                };
                method_sigs.push(sig);

                owned_arms.push(quote! {
                    #proto_ident::#var_ident(__raf_msg) => {
                        let __raf_reply: #reply_ty = self.#method_ident(__raf_ctx, __raf_msg)#await_tok;
                        if let ::core::option::Option::Some(__raf_route) = __raf_reply_route {
                            #raf::internal::deliver_reply::<#reply_ty>(__raf_route, __raf_reply);
                        }
                    }
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident(_) => {
                        if let ::core::option::Option::Some(__raf_route) = __raf_reply_route {
                            __raf_route.fail_request(#raf::RequestError::Failed(
                                #raf::ActorError::with_message(
                                    #raf::ErrorCode::InvalidArgument,
                                    "request variant cannot be dispatched via Payload::Shared",
                                ),
                            ));
                        }
                    }
                });
            }
            VariantKind::Request {
                req_ty,
                reply_ty,
                deferred: true,
            } => {
                let sig = if is_async {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                            msg: #req_ty,
                            promise: #raf::ResponsePromise<#reply_ty>,
                        ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                    }
                } else {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                            msg: #req_ty,
                            promise: #raf::ResponsePromise<#reply_ty>,
                        );
                    }
                };
                method_sigs.push(sig);

                owned_arms.push(quote! {
                    #proto_ident::#var_ident(__raf_msg) => {
                        let __raf_promise = #raf::internal::promise_from_route::<#reply_ty>(__raf_reply_route);
                        self.#method_ident(__raf_ctx, __raf_msg, __raf_promise)#await_tok;
                    }
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident(_) => {
                        if let ::core::option::Option::Some(__raf_route) = __raf_reply_route {
                            __raf_route.fail_request(#raf::RequestError::Failed(
                                #raf::ActorError::with_message(
                                    #raf::ErrorCode::InvalidArgument,
                                    "deferred request variant cannot be dispatched via Payload::Shared",
                                ),
                            ));
                        }
                    }
                });
            }
            VariantKind::Broadcast { inner_ty: Some(ty) } => {
                let sig = if is_async {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                            msg: &#ty,
                        ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                    }
                } else {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                            msg: &#ty,
                        );
                    }
                };
                method_sigs.push(sig);

                owned_arms.push(quote! {
                    #proto_ident::#var_ident(ref __raf_msg) => {
                        self.#method_ident(__raf_ctx, __raf_msg)#await_tok;
                    }
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident(__raf_msg) => {
                        self.#method_ident(__raf_ctx, __raf_msg)#await_tok;
                    }
                });
            }
            VariantKind::Broadcast { inner_ty: None } => {
                let sig = if is_async {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                        ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                    }
                } else {
                    quote! {
                        fn #method_ident(
                            &mut self,
                            ctx: &mut #raf::Context<Self>,
                        );
                    }
                };
                method_sigs.push(sig);

                owned_arms.push(quote! {
                    #proto_ident::#var_ident => {
                        self.#method_ident(__raf_ctx)#await_tok;
                    }
                });
                shared_arms.push(quote! {
                    #proto_ident::#var_ident => {
                        self.#method_ident(__raf_ctx)#await_tok;
                    }
                });
            }
            VariantKind::OneWay { fields } => match fields {
                OneWayFields::Unit => {
                    let sig = if is_async {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                ctx: &mut #raf::Context<Self>,
                            ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                        }
                    } else {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                ctx: &mut #raf::Context<Self>,
                            );
                        }
                    };
                    method_sigs.push(sig);

                    owned_arms.push(quote! {
                        #proto_ident::#var_ident => {
                            self.#method_ident(__raf_ctx)#await_tok;
                        }
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident => {
                            self.#method_ident(__raf_ctx)#await_tok;
                        }
                    });
                }
                OneWayFields::SingleTuple(ty) => {
                    let sig = if is_async {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                ctx: &mut #raf::Context<Self>,
                                msg: #ty,
                            ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                        }
                    } else {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                ctx: &mut #raf::Context<Self>,
                                msg: #ty,
                            );
                        }
                    };
                    method_sigs.push(sig);

                    owned_arms.push(quote! {
                        #proto_ident::#var_ident(__raf_msg) => {
                            self.#method_ident(__raf_ctx, __raf_msg)#await_tok;
                        }
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident(_) => {
                            ::core::unreachable!(
                                "non-#[broadcast] variant cannot be dispatched via Payload::Shared"
                            )
                        }
                    });
                }
                OneWayFields::MultiTuple(tys) => {
                    let arg_idents: Vec<_> =
                        (0..tys.len()).map(|i| format_ident!("arg{i}")).collect();
                    let params = arg_idents
                        .iter()
                        .zip(tys.iter())
                        .map(|(id, ty)| quote! { #id: #ty });
                    let sig = if is_async {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                ctx: &mut #raf::Context<Self>,
                                #(#params),*
                            ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                        }
                    } else {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                ctx: &mut #raf::Context<Self>,
                                #(#params),*
                            );
                        }
                    };
                    method_sigs.push(sig);

                    let arg_binds: Vec<_> = (0..tys.len())
                        .map(|i| format_ident!("__raf_arg_{i}"))
                        .collect();
                    owned_arms.push(quote! {
                        #proto_ident::#var_ident(#(#arg_binds),*) => {
                            self.#method_ident(__raf_ctx, #(#arg_binds),*)#await_tok;
                        }
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident(..) => {
                            ::core::unreachable!(
                                "non-#[broadcast] variant cannot be dispatched via Payload::Shared"
                            )
                        }
                    });
                }
                OneWayFields::Named(named) => {
                    let ctx_ident = if !named.iter().any(|(id, _)| id == "ctx") {
                        format_ident!("ctx")
                    } else if !named.iter().any(|(id, _)| id == "raf_ctx") {
                        format_ident!("raf_ctx")
                    } else {
                        format_ident!("__raf_ctx")
                    };
                    let field_idents: Vec<_> = named.iter().map(|(id, _)| id).collect();
                    let bind_idents: Vec<_> = (0..named.len())
                        .map(|i| format_ident!("__raf_f_{i}"))
                        .collect();
                    let params = named.iter().map(|(id, ty)| quote! { #id: #ty });
                    let sig = if is_async {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                #ctx_ident: &mut #raf::Context<Self>,
                                #(#params),*
                            ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send;
                        }
                    } else {
                        quote! {
                            fn #method_ident(
                                &mut self,
                                #ctx_ident: &mut #raf::Context<Self>,
                                #(#params),*
                            );
                        }
                    };
                    method_sigs.push(sig);

                    owned_arms.push(quote! {
                        #proto_ident::#var_ident { #(#field_idents: #bind_idents),* } => {
                            self.#method_ident(__raf_ctx, #(#bind_idents),*)#await_tok;
                        }
                    });
                    shared_arms.push(quote! {
                        #proto_ident::#var_ident { .. } => {
                            ::core::unreachable!(
                                "non-#[broadcast] variant cannot be dispatched via Payload::Shared"
                            )
                        }
                    });
                }
            },
        }
    }

    let (on_receive_methods, protocol_dispatch_impl) = match dispatch_mode {
        DispatchModeSpec::AllAsync => {
            let dispatch_body = if spec.variants.is_empty() {
                quote! {
                    let _ = (__raf_ctx, __raf_reply_route);
                    match __raf_payload {
                        #raf::Payload::Owned(msg) => match msg {},
                        #raf::Payload::Shared(arc) => match *arc {},
                    }
                }
            } else {
                quote! {
                    let _ = &__raf_reply_route;
                    match __raf_payload {
                        #raf::Payload::Owned(__raf_msg) => match __raf_msg {
                            #(#async_owned_arms,)*
                        },
                        #raf::Payload::Shared(__raf_arc) => match __raf_arc.as_ref() {
                            #(#async_shared_arms,)*
                        },
                    }
                }
            };
            let methods = quote! {
                #[doc(hidden)]
                fn __raf_on_receive(
                    &mut self,
                    __raf_ctx: &mut #raf::Context<Self>,
                    __raf_payload: #raf::Payload<#proto_ident>,
                    __raf_reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send {
                    async move {
                        #dispatch_body
                    }
                }
            };
            let dispatch_impl = quote! {
                impl<A: #handler_ident> #raf::ProtocolDispatch<A> for #proto_ident {
                    const IS_SYNC: bool = false;
                    const MODE: #raf::DispatchMode = #raf::DispatchMode::AllAsync;

                    #[inline(always)]
                    fn is_async_protocol(_msg: &Self) -> bool {
                        true
                    }

                    #[inline(always)]
                    fn is_async_payload(_payload: &#raf::Payload<Self>) -> bool {
                        true
                    }

                    fn dispatch_sync(
                        _actor: &mut A,
                        _ctx: &mut #raf::Context<A>,
                        _payload: #raf::Payload<Self>,
                        _reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                    ) {
                        ::core::unreachable!("async protocol must be dispatched via dispatch_async")
                    }

                    #[inline]
                    fn dispatch_async(
                        actor: &mut A,
                        ctx: &mut #raf::Context<A>,
                        payload: #raf::Payload<Self>,
                        reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                    ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send {
                        <A as #handler_ident>::__raf_on_receive(actor, ctx, payload, reply_route)
                    }
                }
            };
            (methods, dispatch_impl)
        }
        DispatchModeSpec::AllSync => {
            let dispatch_body = if spec.variants.is_empty() {
                quote! {
                    let _ = (__raf_ctx, __raf_reply_route);
                    match __raf_payload {
                        #raf::Payload::Owned(msg) => match msg {},
                        #raf::Payload::Shared(arc) => match *arc {},
                    }
                }
            } else {
                quote! {
                    let _ = &__raf_reply_route;
                    match __raf_payload {
                        #raf::Payload::Owned(__raf_msg) => match __raf_msg {
                            #(#sync_owned_arms,)*
                        },
                        #raf::Payload::Shared(__raf_arc) => match __raf_arc.as_ref() {
                            #(#sync_shared_arms,)*
                        },
                    }
                }
            };
            let methods = quote! {
                #[doc(hidden)]
                fn __raf_on_receive(
                    &mut self,
                    __raf_ctx: &mut #raf::Context<Self>,
                    __raf_payload: #raf::Payload<#proto_ident>,
                    __raf_reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                ) {
                    #dispatch_body
                }
            };
            let dispatch_impl = quote! {
                impl<A: #handler_ident> #raf::ProtocolDispatch<A> for #proto_ident {
                    const IS_SYNC: bool = true;
                    const MODE: #raf::DispatchMode = #raf::DispatchMode::AllSync;

                    #[inline(always)]
                    fn is_async_protocol(_msg: &Self) -> bool {
                        false
                    }

                    #[inline(always)]
                    fn is_async_payload(_payload: &#raf::Payload<Self>) -> bool {
                        false
                    }

                    #[inline]
                    fn dispatch_sync(
                        actor: &mut A,
                        ctx: &mut #raf::Context<A>,
                        payload: #raf::Payload<Self>,
                        reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                    ) {
                        <A as #handler_ident>::__raf_on_receive(actor, ctx, payload, reply_route);
                    }

                    #[inline]
                    fn dispatch_async(
                        actor: &mut A,
                        ctx: &mut #raf::Context<A>,
                        payload: #raf::Payload<Self>,
                        reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                    ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send {
                        <A as #handler_ident>::__raf_on_receive(actor, ctx, payload, reply_route);
                        async {}
                    }
                }
            };
            (methods, dispatch_impl)
        }
        DispatchModeSpec::Mixed => {
            let sync_body = quote! {
                let _ = &__raf_reply_route;
                match __raf_payload {
                    #raf::Payload::Owned(__raf_msg) => match __raf_msg {
                        #(#sync_owned_arms,)*
                        _ => ::core::unreachable!("async variant must be dispatched via dispatch_async"),
                    },
                    #raf::Payload::Shared(__raf_arc) => match __raf_arc.as_ref() {
                        #(#sync_shared_arms,)*
                        _ => ::core::unreachable!("async variant must be dispatched via dispatch_async"),
                    },
                }
            };
            let async_body = quote! {
                let _ = &__raf_reply_route;
                match __raf_payload {
                    #raf::Payload::Owned(__raf_msg) => match __raf_msg {
                        #(#async_owned_arms,)*
                        _ => ::core::unreachable!("sync variant must be dispatched via dispatch_sync"),
                    },
                    #raf::Payload::Shared(__raf_arc) => match __raf_arc.as_ref() {
                        #(#async_shared_arms,)*
                        _ => ::core::unreachable!("sync variant must be dispatched via dispatch_sync"),
                    },
                }
            };
            let methods = quote! {
                #[doc(hidden)]
                fn __raf_on_receive_sync(
                    &mut self,
                    __raf_ctx: &mut #raf::Context<Self>,
                    __raf_payload: #raf::Payload<#proto_ident>,
                    __raf_reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                ) {
                    #sync_body
                }

                #[doc(hidden)]
                fn __raf_on_receive_async(
                    &mut self,
                    __raf_ctx: &mut #raf::Context<Self>,
                    __raf_payload: #raf::Payload<#proto_ident>,
                    __raf_reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send {
                    async move {
                        #async_body
                    }
                }
            };
            let dispatch_impl = quote! {
                impl<A: #handler_ident> #raf::ProtocolDispatch<A> for #proto_ident {
                    const IS_SYNC: bool = false;
                    const MODE: #raf::DispatchMode = #raf::DispatchMode::Mixed;

                    #[inline(always)]
                    fn is_async_protocol(msg: &Self) -> bool {
                        ::core::matches!(
                            msg,
                            #(#async_match_pats)|*
                        )
                    }

                    #[inline(always)]
                    fn is_async_payload(payload: &#raf::Payload<Self>) -> bool {
                        <Self as #raf::ProtocolDispatch<A>>::is_async_protocol(payload.as_ref())
                    }

                    #[inline]
                    fn dispatch_sync(
                        actor: &mut A,
                        ctx: &mut #raf::Context<A>,
                        payload: #raf::Payload<Self>,
                        reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                    ) {
                        <A as #handler_ident>::__raf_on_receive_sync(actor, ctx, payload, reply_route);
                    }

                    #[inline]
                    fn dispatch_async(
                        actor: &mut A,
                        ctx: &mut #raf::Context<A>,
                        payload: #raf::Payload<Self>,
                        reply_route: ::core::option::Option<#raf::internal::RawReplyRoute>,
                    ) -> impl ::core::future::Future<Output = ()> + ::core::marker::Send {
                        <A as #handler_ident>::__raf_on_receive_async(actor, ctx, payload, reply_route)
                    }
                }
            };
            (methods, dispatch_impl)
        }
    };

    let doc = format!(
        "Generated exhaustive message handler trait for [`{proto_ident}`].\n\n\
         Implement every `handle_*` method for your `Actor<Protocol = {proto_ident}>`."
    );

    Ok(quote! {
        #[doc = #doc]
        #vis trait #handler_ident: #raf::Actor<Protocol = #proto_ident> {
            #(#method_sigs)*
            #on_receive_methods
        }

        #protocol_dispatch_impl
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snake_case_conversion_handles_camel_and_acronyms() {
        assert_eq!(to_snake_case("Add"), "add");
        assert_eq!(to_snake_case("DivideSlow"), "divide_slow");
        assert_eq!(to_snake_case("ConfigReload"), "config_reload");
        assert_eq!(to_snake_case("Reset"), "reset");
        assert_eq!(to_snake_case("HTTPRequest"), "http_request");
        assert_eq!(to_snake_case("GetID"), "get_id");
        assert_eq!(to_snake_case("V2Sync"), "v2_sync");
    }
}
