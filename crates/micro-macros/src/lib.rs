//! `#[micro::handler]` — turns an inherent impl block into a registry of
//! routable handlers.
//!
//! ```ignore
//! #[micro::handler]
//! impl Greeter {
//!     pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> { ... }
//! }
//! ```
//!
//! For every `pub` method the macro emits:
//!
//! * a zero-sized handler type implementing `micro_core::server::Handler`,
//!   with endpoint `Greeter.Hello`,
//! * JSON decode of the request body and encode of the response,
//! * `Greeter::handlers() -> Vec<Arc<dyn Handler>>`,
//! * `Greeter::register(&Server)`, which installs them all.
//!
//! The receiver type must implement `Default` (a unit struct does automatically).
//! Methods may take `(ctx: Context, req: T)`, `(req: T)`, or `(ctx: Context, req: T)`
//! with any `T: serde::de::DeserializeOwned`; the return type must be
//! `Result<R>` where `R: serde::Serialize`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::field_reassign_with_default
    )
)]

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{FnArg, ImplItem, ImplItemFn, ItemImpl, ReturnType, Type, parse_macro_input};

/// See the crate documentation.
#[proc_macro_attribute]
pub fn handler(_attributes: TokenStream, item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as ItemImpl);
    match expand(item) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn camel_case(method: &str) -> String {
    method
        .split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn type_name(ty: &Type) -> String {
    match ty {
        Type::Path(path) => path
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string())
            .unwrap_or_default(),
        _ => String::new(),
    }
}

fn is_context(ty: &Type) -> bool {
    type_name(ty) == "Context"
}

struct Method {
    function: ImplItemFn,
    endpoint: String,
    handler_type: syn::Ident,
    request: Type,
    takes_context: bool,
}

fn parse_method(config_type: &syn::Ident, item: &ImplItemFn) -> syn::Result<Option<Method>> {
    if !matches!(item.vis, syn::Visibility::Public(_)) {
        return Ok(None);
    }
    if item.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &item.sig,
            "#[handler] methods must be async",
        ));
    }

    let mut request: Option<Type> = None;
    let mut takes_context = false;
    for input in &item.sig.inputs {
        match input {
            FnArg::Receiver(_) => {}
            FnArg::Typed(typed) => {
                if is_context(&typed.ty) && request.is_none() {
                    takes_context = true;
                    continue;
                }
                match typed.ty.as_ref() {
                    Type::Reference(_) => {
                        return Err(syn::Error::new_spanned(
                            &typed.ty,
                            "#[handler] request arguments must be owned (no references)",
                        ));
                    }
                    ty => request = Some(ty.clone()),
                }
            }
        }
    }

    let request = request.ok_or_else(|| {
        syn::Error::new_spanned(&item.sig, "#[handler] methods need a request argument")
    })?;

    match &item.sig.output {
        ReturnType::Default => {
            return Err(syn::Error::new_spanned(
                &item.sig.output,
                "#[handler] methods must return `Result<T>`",
            ));
        }
        ReturnType::Type(_, _) => {}
    }

    let method_name = item.sig.ident.to_string();
    let endpoint = format!("{config_type}.{}", camel_case(&method_name));
    let handler_type = format_ident!("{}{}Handler", config_type, camel_case(&method_name));

    Ok(Some(Method {
        function: item.clone(),
        endpoint,
        handler_type,
        request,
        takes_context,
    }))
}

fn expand(item: ItemImpl) -> syn::Result<proc_macro2::TokenStream> {
    if item.trait_.is_some() {
        return Err(syn::Error::new_spanned(
            &item,
            "#[handler] applies to inherent impl blocks only",
        ));
    }

    let self_ty = &item.self_ty;
    let config_type = match self_ty.as_ref() {
        Type::Path(path) => path
            .path
            .segments
            .last()
            .map(|segment| segment.ident.clone())
            .ok_or_else(|| syn::Error::new_spanned(&item, "unsupported self type"))?,
        _ => {
            return Err(syn::Error::new_spanned(
                &item,
                "#[handler] requires a named struct as the self type",
            ));
        }
    };

    let mut methods = Vec::new();
    for entry in &item.items {
        let ImplItem::Fn(function) = entry else {
            continue;
        };
        if let Some(method) = parse_method(&config_type, function)? {
            methods.push(method);
        }
    }

    if methods.is_empty() {
        return Err(syn::Error::new_spanned(
            &item,
            "#[handler] found no public async methods",
        ));
    }

    let handler_types: Vec<_> = methods.iter().map(|method| &method.handler_type).collect();
    let endpoints: Vec<_> = methods.iter().map(|method| &method.endpoint).collect();

    let definitions = methods.iter().map(|method| {
        let handler_type = &method.handler_type;
        let endpoint = &method.endpoint;
        let request = &method.request;
        let function = &method.function.sig.ident;
        let _ = &method.function;
        let ctx_use = if method.takes_context {
            quote! { let _ = &ctx; }
        } else {
            quote! {}
        };
        let call = if method.takes_context {
            quote! { instance.#function(ctx, request).await? }
        } else {
            quote! { instance.#function(request).await? }
        };

        quote! {
            /// Generated handler; not part of the public API surface.
            #[doc(hidden)]
            #[derive(Debug, Default, Clone, Copy)]
            pub struct #handler_type;

            #[::rust_micro::async_trait::async_trait]
            impl ::rust_micro::server::Handler for #handler_type {
                fn endpoint(&self) -> &str {
                    #endpoint
                }

                async fn handle(
                    &self,
                    ctx: ::rust_micro::Context,
                    body: ::rust_micro::bytes::Bytes,
                ) -> ::rust_micro::Result<::rust_micro::bytes::Bytes> {
                    let request: #request = ::rust_micro::codec::json::decode(&body)?;
                    let instance: #self_ty = ::core::default::Default::default();
                    #ctx_use
                    let response = #call;
                    ::rust_micro::codec::json::encode(&response)
                }
            }
        }
    });

    Ok(quote! {
        #item

        #(#definitions)*

        impl #self_ty {
            /// Every handler declared on this type, as type-erased handlers.
            #[must_use]
            pub fn handlers() -> ::std::vec::Vec<::std::sync::Arc<dyn ::rust_micro::server::Handler>> {
                ::std::vec![
                    #(::std::sync::Arc::new(#handler_types) as ::std::sync::Arc<dyn ::rust_micro::server::Handler>),*
                ]
            }

            /// Endpoint names generated for this type.
            #[must_use]
            pub fn endpoints() -> ::std::vec::Vec<&'static str> {
                ::std::vec![#(#endpoints),*]
            }

            /// Installs every handler on `server`.
            ///
            /// # Errors
            /// Propagates duplicate-endpoint errors from the server.
            pub fn register(
                server: &::rust_micro::server::Server,
            ) -> ::rust_micro::Result<()> {
                for handler in Self::handlers() {
                    server.handle(handler)?;
                }
                Ok(())
            }
        }
    })
}
