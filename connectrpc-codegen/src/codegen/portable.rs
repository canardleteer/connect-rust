use anyhow::Result;
use heck::ToSnakeCase;
use proc_macro2::TokenStream;
use quote::quote;

use super::{
    BatchState, FileDescriptorProto, MethodDescriptorProto, ServiceIdents, TypeResolver,
    check_module_collisions, idempotency_level_variant, make_field_ident, method_spec_const_ident,
    stream_type_variant,
};

pub(super) fn is_unary(method: &MethodDescriptorProto) -> bool {
    !method.client_streaming.unwrap_or(false) && !method.server_streaming.unwrap_or(false)
}

pub(super) fn is_streaming(method: &MethodDescriptorProto) -> bool {
    method.client_streaming.unwrap_or(false) != method.server_streaming.unwrap_or(false)
}

pub(super) fn is_bidirectional(method: &MethodDescriptorProto) -> bool {
    method.client_streaming.unwrap_or(false) && method.server_streaming.unwrap_or(false)
}

fn method_descriptor(
    gate: &TokenStream,
    declaration: TokenStream,
    runtime: &TokenStream,
    full_service_name: &str,
    method: &MethodDescriptorProto,
    json_feature: Option<&str>,
) -> TokenStream {
    let name = method.name.as_deref().unwrap_or("");
    let path = format!("/{full_service_name}/{name}");
    let full_name = format!("{full_service_name}.{name}");
    let stream_type = stream_type_variant(method);
    let idempotency_level = idempotency_level_variant(method);
    let constructor = quote! {
        #runtime::Method::new(#path)
            .with_descriptor(#full_name, ::connectrpc_portable::StreamType::#stream_type)
            .with_idempotency_level(::connectrpc_portable::IdempotencyLevel::#idempotency_level)
    };
    if let Some(feature) = json_feature {
        quote! {
            #gate
            #[cfg(feature = #feature)]
            #declaration = #constructor.with_json();
            #gate
            #[cfg(not(feature = #feature))]
            #declaration = #constructor;
        }
    } else {
        quote! { #gate #declaration = #constructor; }
    }
}

fn client_gate(batch: &BatchState) -> Option<TokenStream> {
    batch.gate_client_feature.then(|| {
        let feature = batch.client_feature_name();
        quote! { #[cfg(feature = #feature)] }
    })
}

pub(super) fn generate_file(
    file: &FileDescriptorProto,
    resolver: &TypeResolver<'_>,
    batch: &mut BatchState,
) -> Result<TokenStream> {
    let package = file.package.as_deref().unwrap_or("");
    let mut output = TokenStream::new();
    for service in &file.service {
        let name = service.name.as_deref().unwrap_or("");
        let full_name = if package.is_empty() {
            name.to_string()
        } else {
            format!("{package}.{name}")
        };
        let idents = ServiceIdents::new(name);
        check_module_collisions(file, &full_name, service, &idents, batch)?;
        let streaming = generate_streaming(service, package, &full_name, resolver, &idents, batch)?;
        let bidirectional =
            generate_bidirectional(service, package, &full_name, resolver, &idents, batch)?;
        let ServiceIdents {
            trait_name,
            client_name,
            server_name,
            service_name_const,
            service_routes_const,
            payload_trait_name,
            ..
        } = idents;
        let unary_gate = batch
            .portable_unary_feature
            .as_ref()
            .map(|feature| quote! { #[cfg(feature = #feature)] })
            .unwrap_or_default();
        let routes = service.method.iter().filter_map(|method| {
            let gate = if is_unary(method) {
                unary_gate.clone()
            } else {
                let feature = if is_streaming(method) {
                    batch.portable_streaming_feature.as_ref()?
                } else {
                    batch.portable_bidirectional_feature.as_ref()?
                };
                quote! { #[cfg(feature = #feature)] }
            };
            let name = method.name.as_deref().unwrap_or("");
            let path = format!("/{full_name}/{name}");
            Some(quote! { #gate #path, })
        });
        let mut descriptors = TokenStream::new();
        let mut handlers = TokenStream::new();
        let mut calls = TokenStream::new();
        let mut dispatch = TokenStream::new();
        let mut prepared_dispatch = TokenStream::new();
        let mut intercepted_dispatch = TokenStream::new();
        let mut payload_handlers = TokenStream::new();
        let mut payload_dispatch = TokenStream::new();
        for method in service.method.iter().filter(|method| is_unary(method)) {
            let name = method.name.as_deref().unwrap_or("");
            let method_ident = make_field_ident(&name.to_snake_case());
            let descriptor = method_spec_const_ident(service, name);
            let path = format!("/{full_name}/{name}");
            let input = resolver.rust_type(method.input_type.as_deref().unwrap_or(""), package)?;
            let response =
                resolver.rust_type(method.output_type.as_deref().unwrap_or(""), package)?;
            let declaration = quote! {
                /// Typed protobuf method descriptor.
                pub const #descriptor: ::connectrpc_portable::unary::Method<#input, #response>
            };
            descriptors.extend(method_descriptor(
                &unary_gate,
                declaration,
                &quote! { ::connectrpc_portable::unary },
                &full_name,
                method,
                batch.portable_json_feature.as_deref(),
            ));
            handlers.extend(quote! {
                /// Handle one decoded unary request.
                async fn #method_ident(
                    &self,
                    context: &::connectrpc_portable::unary::Request<'_>,
                    message: ::connectrpc_portable::unary::Decoded<'_, #input>,
                ) -> ::connectrpc_portable::unary::Response<#response>;
            });
            calls.extend(quote! {
                /// Call this procedure using the supplied storage and options.
                pub async fn #method_ident<'receive>(
                    &mut self,
                    message: &#input,
                    options: ::connectrpc_portable::unary::CallOptions<'_>,
                    buffers: ::connectrpc_portable::unary::ClientBuffers<'_, 'receive>,
                ) -> ::core::result::Result<
                    ::connectrpc_portable::unary::Reply<'receive, #response>,
                    ::connectrpc_portable::unary::CallError<T::Error>,
                > {
                    self.0.call(&#descriptor, message, options, buffers).await
                }
            });
            dispatch.extend(quote! {
                #path => request.handle(
                    &#descriptor, _body, output, _cache,
                    |message| #trait_name::#method_ident(&self.0, request, message),
                ).await,
            });
            prepared_dispatch.extend(quote! {
                #path => request.handle_prepared(
                    &#descriptor, _body, _output, _cache,
                    |message| #trait_name::#method_ident(&self.0, request, message),
                ).await,
            });
            intercepted_dispatch.extend(quote! {
                #path => request.handle_intercepted(
                    &#descriptor, _body, output, _cache, _interceptor,
                    async |request, message| #trait_name::#method_ident(&self.0, request, message).await,
                ).await,
            });
            if batch.portable_unary_payloads {
                payload_handlers.extend(quote! {
                    /// Handle one request with a reply that may borrow its message bytes.
                    async fn #method_ident<'message>(
                        &'message self,
                        context: &::connectrpc_portable::unary::Request<'_>,
                        message: ::connectrpc_portable::unary::Decoded<'message, #input>,
                    ) -> ::connectrpc_portable::unary::Response<
                        ::connectrpc_portable::unary::Payload<'message, #response>,
                    >;
                });
                payload_dispatch.extend(quote! {
                    #path => request.handle_payload(
                        &#descriptor, body, output, cache,
                        |message| #payload_trait_name::#method_ident(&self.0, request, message),
                    ).await,
                });
            }
        }
        if !payload_handlers.is_empty() {
            output.extend(quote! {
                #unary_gate
                /// Portable unary handlers supporting borrowed and pre-encoded replies.
                #[allow(async_fn_in_trait)]
                pub trait #payload_trait_name {
                    #payload_handlers
                }

                #unary_gate
                impl<S: #payload_trait_name> #server_name<S> {
                    /// Dispatch a validated request and encode its payload into caller storage.
                    ///
                    /// # Errors
                    ///
                    /// Returns a codec, encoding, or header error when the reply cannot be sent.
                    pub async fn dispatch_payload<'out>(
                        &self,
                        request: &::connectrpc_portable::unary::Request<'_>,
                        body: &[u8],
                        output: &'out mut [u8],
                        cache: &mut ::buffa::SizeCache,
                    ) -> ::core::result::Result<
                        ::connectrpc_portable::unary::WireResponse<'out>,
                        ::connectrpc_portable::unary::ResponseError,
                    > {
                        match request.path() {
                            #payload_dispatch
                            _ => ::connectrpc_portable::unary::RequestError::Procedure
                                .reply(request.limits(), output),
                        }
                    }
                }
            });
        }
        let client_gate = client_gate(batch);
        output.extend(quote! {
            /// Fully qualified protobuf service name.
            pub const #service_name_const: &str = #full_name;
            /// Case-sensitive procedure paths for the enabled bindings.
            pub const #service_routes_const: &[&str] = &[#(#routes)*];
            #descriptors

            #unary_gate
            /// Portable handlers for this service's unary procedures.
            #[allow(async_fn_in_trait)]
            pub trait #trait_name {
                #handlers
            }

            #unary_gate
            /// Statically dispatched unary service.
            pub struct #server_name<S>(pub S);

            #unary_gate
            impl<S: #trait_name> #server_name<S> {
                /// Dispatch a validated HTTP request to its typed handler.
                ///
                /// # Errors
                ///
                /// Returns an error if the reply exceeds the local encoding or header limits.
                pub async fn dispatch<'out>(
                    &self,
                    request: &::connectrpc_portable::unary::Request<'_>,
                    _body: &[u8],
                    output: &'out mut [u8],
                    _cache: &mut ::buffa::SizeCache,
                ) -> ::core::result::Result<
                    ::connectrpc_portable::unary::WireResponse<'out>,
                    ::connectrpc_portable::unary::ResponseError,
                > {
                    match request.path() {
                        #dispatch
                        _ => ::connectrpc_portable::unary::RequestError::Procedure
                            .reply(request.limits(), output),
                    }
                }

                /// Dispatch a framed unary request and prepare its message or status.
                ///
                /// # Errors
                /// Returns a local encoding failure.
                pub async fn dispatch_prepared<'out>(
                    &self,
                    request: &::connectrpc_portable::unary::Request<'_>,
                    _body: &[u8],
                    _output: &'out mut [u8],
                    _cache: &mut ::buffa::SizeCache,
                ) -> ::core::result::Result<
                    ::connectrpc_portable::unary::PreparedReply<'out>,
                    ::connectrpc_portable::unary::ResponseError,
                > {
                    match request.path() {
                        #prepared_dispatch
                        _ => ::core::result::Result::Ok(
                            ::connectrpc_portable::unary::PreparedReply::error(
                                ::connectrpc_portable::unary::RequestError::Procedure.status(),
                            )
                        ),
                    }
                }

                /// Dispatch a unary request through typed middleware.
                /// # Errors
                /// Returns a local failure encoding the wire reply or its headers.
                pub async fn dispatch_with_interceptor<'out>(
                    &self,
                    request: &::connectrpc_portable::unary::Request<'_>,
                    _body: &[u8],
                    output: &'out mut [u8],
                    _cache: &mut ::buffa::SizeCache,
                    _interceptor: &impl ::connectrpc_portable::unary::Interceptor,
                ) -> ::core::result::Result<
                    ::connectrpc_portable::unary::InterceptedResponse<'out>,
                    ::connectrpc_portable::unary::ResponseError,
                > {
                    match request.path() {
                        #intercepted_dispatch
                        _ => Ok(::connectrpc_portable::unary::InterceptedResponse {
                            reply: ::connectrpc_portable::unary::RequestError::Procedure
                                .reply(request.limits(), output)?,
                            failure: None,
                        }),
                    }
                }
            }

            #unary_gate
            #client_gate
            /// Typed portable unary client.
            pub struct #client_name<T>(pub ::connectrpc_portable::unary::Client<T>);

            #unary_gate
            #client_gate
            impl<T: ::connectrpc_portable::unary::ClientTransport> #client_name<T> {
                #calls
            }

            #streaming
            #bidirectional
        });
    }
    Ok(output)
}

fn generate_streaming(
    service: &super::ServiceDescriptorProto,
    package: &str,
    full_name: &str,
    resolver: &TypeResolver<'_>,
    idents: &ServiceIdents,
    batch: &BatchState,
) -> Result<TokenStream> {
    let Some(feature) = &batch.portable_streaming_feature else {
        return Ok(TokenStream::new());
    };
    let gate = quote! { #[cfg(feature = #feature)] };
    let stream = quote! { ::connectrpc_portable::streaming };
    let body_read = quote! { ::connectrpc_portable::transport::BodyRead };
    let trait_name = &idents.streaming_trait_name;
    let server_name = &idents.streaming_server_name;
    let client_name = &idents.streaming_client_name;
    let mut descriptors = TokenStream::new();
    let mut handlers = TokenStream::new();
    let mut calls = TokenStream::new();
    let mut uploads = TokenStream::new();
    let mut dispatch = TokenStream::new();
    let mut intercepted_dispatch = TokenStream::new();
    for method in service.method.iter().filter(|method| is_streaming(method)) {
        let name = method.name.as_deref().unwrap_or("");
        let method_ident = make_field_ident(&name.to_snake_case());
        let descriptor = method_spec_const_ident(service, name);
        let path = format!("/{full_name}/{name}");
        let input = resolver.rust_type(method.input_type.as_deref().unwrap_or(""), package)?;
        let output = resolver.rust_type(method.output_type.as_deref().unwrap_or(""), package)?;
        descriptors.extend(method_descriptor(
            &gate,
            quote! {
                /// Typed protobuf method descriptor.
                pub const #descriptor: #stream::Method<#input, #output>
            },
            &stream,
            full_name,
            method,
            batch.portable_json_feature.as_deref(),
        ));
        if method.client_streaming.unwrap_or(false) {
            handlers.extend(quote! {
                /// Read streamed requests and return one response.
                async fn #method_ident<__Transport: #stream::ServerTransport>(
                    &self,
                    context: &#stream::Request<'_>,
                    requests: &mut #stream::RequestStream<'_, #input, __Transport>,
                ) -> ::core::result::Result<
                    #stream::Response<#output>,
                    #stream::CallError<<__Transport as #body_read>::Error>,
                >;
            });
            uploads.extend(quote! {
                /// Stream requests and await the single response.
                pub async fn #method_ident<'receive>(
                    &mut self,
                    source: impl #stream::RequestSource<#input>,
                    options: #stream::CallOptions<'_>,
                    buffers: #stream::UploadBuffers<'_, 'receive>,
                ) -> ::core::result::Result<
                    #stream::UploadReply<'receive, #output>,
                    #stream::CallError<T::Error>,
                > {
                    self.0.client_stream(&#descriptor, source, options, buffers).await
                }
            });
            dispatch.extend(quote! {
                #path => request.handle_client_stream(
                    &#descriptor, transport, buffers,
                    async |requests| {
                        #trait_name::#method_ident(&self.0, request, requests).await
                    },
                ).await,
            });
            intercepted_dispatch.extend(quote! {
                #path => request.handle_client_stream(
                    &#descriptor, transport, buffers,
                    async |requests| {
                        interceptor.client_stream(request, requests, async |request, requests| {
                            #trait_name::#method_ident(&self.0, request, requests).await
                        }).await
                    },
                ).await,
            });
            continue;
        }
        handlers.extend(quote! {
            /// Serve the request and send responses as they become available.
            async fn #method_ident<__Transport: #stream::ServerTransport>(
                &self,
                context: &#stream::Request<'_>,
                message: #stream::Decoded<'_, #input>,
                response: &mut #stream::ResponseWriter<'_, #output, __Transport>,
            ) -> ::core::result::Result<
                #stream::EndStream,
                #stream::CallError<<__Transport as #body_read>::Error>,
            >;
        });
        calls.extend(quote! {
            /// Send one request and open a typed response stream.
            pub async fn #method_ident<'call>(
                &'call mut self,
                message: &#input,
                options: #stream::CallOptions<'_>,
                send: &mut [u8],
                cache: &mut ::buffa::SizeCache,
            ) -> ::core::result::Result<
                #stream::ServerStream<'call, #output, T::Body<'call>>,
                #stream::CallError<T::Error>,
            > {
                self.0.server_stream(&#descriptor, message, options, send, cache).await
            }
        });
        dispatch.extend(quote! {
            #path => request.handle(
                &#descriptor, transport, buffers,
                async |message, response| {
                    #trait_name::#method_ident(&self.0, request, message, response).await
                },
            ).await,
        });
        intercepted_dispatch.extend(quote! {
            #path => request.handle(
                &#descriptor, transport, buffers,
                async |message, response| {
                    interceptor.server_stream(request, message, response, async |request, message, response| {
                        #trait_name::#method_ident(&self.0, request, message, response).await
                    }).await
                },
            ).await,
        });
    }
    if descriptors.is_empty() {
        return Ok(TokenStream::new());
    }
    let client_gate = client_gate(batch);
    Ok(quote! {
        #descriptors

        #gate
        /// Portable handlers for this service's streaming procedures.
        #[allow(async_fn_in_trait)]
        pub trait #trait_name {
            #handlers
        }

        #gate
        /// Statically dispatched streaming service.
        pub struct #server_name<S>(pub S);

        #gate
        impl<S: #trait_name> #server_name<S> {
            /// Dispatch a validated streaming request to its typed handler.
            ///
            /// # Errors
            ///
            /// Returns a local codec, protocol, storage, or transport failure.
            pub async fn dispatch<__Transport: #stream::ServerTransport>(
                &self,
                request: &#stream::Request<'_>,
                transport: &mut __Transport,
                buffers: #stream::ServerBuffers<'_, '_>,
            ) -> ::core::result::Result<(), #stream::CallError<<__Transport as #body_read>::Error>> {
                match request.path() {
                    #dispatch
                    _ => #stream::RequestError::Procedure.respond(transport, request.limits()).await,
                }
            }

            /// Dispatch a streaming call through typed middleware.
            /// When middleware returns a local failure, its public status is sent first.
            /// # Errors
            /// Returns a local middleware, codec, protocol, storage, or transport failure.
            pub async fn dispatch_with_interceptor<__Transport: #stream::ServerTransport>(
                &self,
                request: &#stream::Request<'_>,
                transport: &mut __Transport,
                buffers: #stream::ServerBuffers<'_, '_>,
                interceptor: &impl #stream::Interceptor,
            ) -> ::core::result::Result<(), #stream::CallError<<__Transport as #body_read>::Error>> {
                match request.path() {
                    #intercepted_dispatch
                    _ => #stream::RequestError::Procedure.respond(transport, request.limits()).await,
                }
            }
        }

        #gate
        #client_gate
        /// Typed portable streaming client.
        pub struct #client_name<T>(pub #stream::Client<T>);

        #gate
        #client_gate
        impl<T: #stream::ClientTransport> #client_name<T> {
            #calls
        }

        #gate
        #client_gate
        impl<T: #stream::ClientStreamTransport> #client_name<T> {
            #uploads
        }
    })
}

fn generate_bidirectional(
    service: &super::ServiceDescriptorProto,
    package: &str,
    full_name: &str,
    resolver: &TypeResolver<'_>,
    idents: &ServiceIdents,
    batch: &BatchState,
) -> Result<TokenStream> {
    let Some(feature) = &batch.portable_bidirectional_feature else {
        return Ok(TokenStream::new());
    };
    let gate = quote! { #[cfg(feature = #feature)] };
    let stream = quote! { ::connectrpc_portable::streaming };
    let bidi = quote! { ::connectrpc_portable::streaming::bidirectional };
    let body_read = quote! { ::connectrpc_portable::transport::BodyRead };
    let trait_name = &idents.bidirectional_trait_name;
    let server_name = &idents.bidirectional_server_name;
    let client_name = &idents.bidirectional_client_name;
    let mut descriptors = TokenStream::new();
    let mut handlers = TokenStream::new();
    let mut calls = TokenStream::new();
    let mut dispatch = TokenStream::new();
    let mut intercepted_dispatch = TokenStream::new();
    for method in service
        .method
        .iter()
        .filter(|method| is_bidirectional(method))
    {
        let name = method.name.as_deref().unwrap_or("");
        let method_ident = make_field_ident(&name.to_snake_case());
        let descriptor = method_spec_const_ident(service, name);
        let path = format!("/{full_name}/{name}");
        let input = resolver.rust_type(method.input_type.as_deref().unwrap_or(""), package)?;
        let output = resolver.rust_type(method.output_type.as_deref().unwrap_or(""), package)?;
        descriptors.extend(method_descriptor(
            &gate,
            quote! {
                /// Typed protobuf method descriptor.
                pub const #descriptor: #stream::Method<#input, #output>
            },
            &stream,
            full_name,
            method,
            batch.portable_json_feature.as_deref(),
        ));
        handlers.extend(quote! {
            /// Independently read requests and write responses.
            async fn #method_ident<__Reader, __Writer>(
                &self,
                context: &#stream::Request<'_>,
                requests: &mut #stream::RequestStream<'_, #input, __Reader>,
                responses: &mut #stream::ResponseWriter<'_, #output, __Writer>,
            ) -> ::core::result::Result<#stream::EndStream, #stream::CallError<__Reader::Error>>
            where
                __Reader: #body_read,
                __Writer: #stream::ResponseTransport<Error = __Reader::Error>;
        });
        calls.extend(quote! {
            /// Open a call and return independently pollable send and receive halves.
            pub async fn #method_ident<'call>(
                &'call self,
                options: #stream::CallOptions<'_>,
            ) -> ::core::result::Result<
                #bidi::Halves<'call, #input, #output, T>,
                #stream::CallError<T::Error>,
            > {
                self.0.bidirectional(&#descriptor, options).await
            }
        });
        dispatch.extend(quote! {
            #path => request.handle_bidirectional(
                &#descriptor, bodies, buffers,
                async |requests, responses| {
                    #trait_name::#method_ident(&self.0, request, requests, responses).await
                },
            ).await,
        });
        intercepted_dispatch.extend(quote! {
            #path => request.handle_bidirectional(
                &#descriptor, bodies, buffers,
                async |requests, responses| {
                    interceptor.bidirectional(request, requests, responses, async |request, requests, responses| {
                        #trait_name::#method_ident(&self.0, request, requests, responses).await
                    }).await
                },
            ).await,
        });
    }
    if descriptors.is_empty() {
        return Ok(TokenStream::new());
    }
    let client_gate = client_gate(batch);
    Ok(quote! {
        #descriptors

        #gate
        /// Portable handlers for this service's bidirectional procedures.
        #[allow(async_fn_in_trait)]
        pub trait #trait_name {
            #handlers
        }

        #gate
        /// Statically dispatched bidirectional service.
        pub struct #server_name<S>(pub S);

        #gate
        impl<S: #trait_name> #server_name<S> {
            /// Dispatch a validated bidirectional request using separate body halves.
            ///
            /// # Errors
            ///
            /// Returns a local codec, protocol, storage, or transport failure.
            pub async fn dispatch<__Reader, __Writer>(
                &self,
                request: &#stream::Request<'_>,
                bodies: (&mut __Reader, &mut __Writer),
                buffers: #stream::ServerBuffers<'_, '_>,
            ) -> ::core::result::Result<(), #stream::CallError<__Reader::Error>>
            where
                __Reader: #body_read,
                __Writer: #stream::ResponseTransport<Error = __Reader::Error>,
            {
                match request.path() {
                    #dispatch
                    _ => #stream::RequestError::Procedure.respond(bodies.1, request.limits()).await,
                }
            }

            /// Dispatch a bidirectional call through typed middleware.
            /// When middleware returns a local failure, its public status is sent first.
            /// # Errors
            /// Returns a local middleware, codec, protocol, storage, or transport failure.
            pub async fn dispatch_with_interceptor<__Reader, __Writer>(
                &self,
                request: &#stream::Request<'_>,
                bodies: (&mut __Reader, &mut __Writer),
                buffers: #stream::ServerBuffers<'_, '_>,
                interceptor: &impl #stream::Interceptor,
            ) -> ::core::result::Result<(), #stream::CallError<__Reader::Error>>
            where
                __Reader: #body_read,
                __Writer: #stream::ResponseTransport<Error = __Reader::Error>,
            {
                match request.path() {
                    #intercepted_dispatch
                    _ => #stream::RequestError::Procedure.respond(bodies.1, request.limits()).await,
                }
            }
        }

        #gate
        #client_gate
        /// Typed portable bidirectional client.
        pub struct #client_name<T>(pub #stream::Client<T>);

        #gate
        #client_gate
        impl<T: #bidi::ClientTransport> #client_name<T> {
            #calls
        }
    })
}
