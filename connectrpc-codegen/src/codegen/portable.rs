use anyhow::Result;
use heck::ToSnakeCase;
use proc_macro2::TokenStream;
use quote::quote;

use super::{
    BatchState, FileDescriptorProto, MethodDescriptorProto, ServiceIdents, TypeResolver,
    check_module_collisions, make_field_ident, method_spec_const_ident,
};

pub(super) fn is_unary(method: &MethodDescriptorProto) -> bool {
    !method.client_streaming.unwrap_or(false) && !method.server_streaming.unwrap_or(false)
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
        let ServiceIdents {
            trait_name,
            client_name,
            server_name,
            service_name_const,
            ..
        } = idents;
        let mut descriptors = TokenStream::new();
        let mut handlers = TokenStream::new();
        let mut calls = TokenStream::new();
        let mut dispatch = TokenStream::new();
        for method in service.method.iter().filter(|method| is_unary(method)) {
            let name = method.name.as_deref().unwrap_or("");
            let method_ident = make_field_ident(&name.to_snake_case());
            let descriptor = method_spec_const_ident(service, name);
            let path = format!("/{full_name}/{name}");
            let input = resolver.rust_type(method.input_type.as_deref().unwrap_or(""), package)?;
            let response =
                resolver.rust_type(method.output_type.as_deref().unwrap_or(""), package)?;
            let declaration = quote! {
                /// Procedure path and message types.
                pub const #descriptor: ::connectrpc_portable::unary::Method<#input, #response>
            };
            let constructor = quote! { ::connectrpc_portable::unary::Method::new(#path) };
            if let Some(feature) = &batch.portable_json_feature {
                descriptors.extend(quote! {
                    #[cfg(feature = #feature)]
                    #declaration = #constructor.with_json();
                    #[cfg(not(feature = #feature))]
                    #declaration = #constructor;
                });
            } else {
                descriptors.extend(quote! { #declaration = #constructor; });
            }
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
        }
        let client_gate = batch.gate_client_feature.then(|| {
            let feature = batch.client_feature_name();
            quote! { #[cfg(feature = #feature)] }
        });
        output.extend(quote! {
            /// Fully qualified protobuf service name.
            pub const #service_name_const: &str = #full_name;
            #descriptors

            /// Portable handlers for this service's unary procedures.
            #[allow(async_fn_in_trait)]
            pub trait #trait_name {
                #handlers
            }

            /// Statically dispatched unary service.
            pub struct #server_name<S>(pub S);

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
            }

            #client_gate
            /// Typed portable unary client.
            pub struct #client_name<T>(pub ::connectrpc_portable::unary::Client<T>);

            #client_gate
            impl<T: ::connectrpc_portable::unary::ClientTransport> #client_name<T> {
                #calls
            }
        });
    }
    Ok(output)
}
