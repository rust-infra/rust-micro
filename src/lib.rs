//! `rust-micro` — an idiomatic Rust port of `go-micro` v5.
//!
//! The `agent` module (LLM/MCP) is intentionally absent. Everything else mirrors
//! `go-micro.dev/v5` one module at a time, and the wire protocol is identical:
//! `mucp` headers over HTTP, `{id, code, detail, status}` errors, and the same
//! registry JSON — so Go and Rust services interoperate without a gateway.
//!
//! ```no_run
//! use rust_micro::prelude::*;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! pub struct HelloRequest {
//!     pub name: String,
//! }
//!
//! #[derive(Serialize, Deserialize)]
//! pub struct HelloResponse {
//!     pub greeting: String,
//! }
//!
//! #[derive(Default)]
//! pub struct Greeter;
//!
//! #[rust_micro::service(name = "greeter")]
//! impl Greeter {
//!     pub async fn hello(&self, req: HelloRequest) -> Result<HelloResponse> {
//!         Ok(HelloResponse {
//!             greeting: format!("hello {}", req.name),
//!         })
//!     }
//! }
//!
//! # async fn run() -> rust_micro::Result<()> {
//! let service = Greeter::service_builder().build()?;
//! service.run().await
//! # }
//! ```
//!
//! `#[rust_micro::service]` is the recommended path. The lower-level
//! `server::HandlerFunc` remains available for dynamic routing.
//!
//! See `docs/ARCHITECTURE.md` for the protocol contract and
//! `docs/CODE_STYLE.md` for the conventions this crate is held to.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate self as rust_micro;

/// The kernel, for code that wants to be explicit about the split.
pub use micro_core as core;
/// `#[async_trait]`; use as `#[rust_micro::async_trait]`.
pub use micro_core::async_trait::async_trait;
pub use micro_core::{
    Context, Error, Extensions, Result, api, async_trait, auth, broker, bytes, cache, cmd, codec,
    config, context, debug, debug_log, errors, events, logger, metadata, registry, selector,
    server, service, store, trace, transport, util, web,
};
/// Feature-gated infrastructure drivers when any plugin feature is enabled.
#[cfg(any(
    feature = "grpc",
    feature = "etcd",
    feature = "consul",
    feature = "nats",
    feature = "redis",
    feature = "rabbitmq",
    feature = "kafka",
    feature = "sql"
))]
pub use micro_plugins as plugins;

/// Registers the external plugin factories enabled by this crate's features.
///
/// Call this before building a `cmd::Config` that selects an external driver.
pub fn register_plugins() {
    #[cfg(any(
        feature = "grpc",
        feature = "etcd",
        feature = "consul",
        feature = "nats",
        feature = "redis",
        feature = "rabbitmq",
        feature = "kafka",
        feature = "sql"
    ))]
    micro_plugins::register_all();
}
/// `#[micro::handler]`; use as `#[rust_micro::handler]`.
#[cfg(feature = "macros")]
pub use micro_macros::handler;
/// `#[micro::service]`; generates handlers plus `service_builder()`.
#[cfg(feature = "macros")]
pub use micro_macros::service;

/// Everything a service needs in scope.
pub mod prelude {
    pub use std::sync::Arc;

    pub use crate::{
        Context, Error, Result,
        broker::{Broker, Message as BrokerMessage},
        client::Client,
        registry::{Registry, Service as ServiceRecord},
        server::{
            Handler, HandlerFunc, Router, RouterMessage, RouterRequest, Server,
            Stream as ServerStream, StreamHandler,
        },
        service::Service,
        transport::Transport,
    };
}

// `client` lives inside `server`'s sibling module in the kernel; re-export it at
// the facade so `rust_micro::client::Client` matches the Go import path.
pub use micro_core::client;

#[cfg(test)]
#[allow(missing_docs, dead_code, clippy::all)]
mod generated_proto {
    include!(concat!(env!("OUT_DIR"), "/rust_micro.rs"));
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod generated_proto_tests {
    use super::{
        Context, Result, async_trait,
        generated_proto::services::{GreeterService, register_greeter},
    };
    use std::sync::Arc;

    use crate::{
        bytes::Bytes,
        client::{Client, Options as ClientOptions},
        codec::{CONTENT_TYPE_JSON, CONTENT_TYPE_PROTO},
        registry::{Registry, memory::MemoryRegistry},
        selector::RandomSelector,
        server::{Options, Server},
        transport::{Transport, memory::MemoryTransport},
    };

    #[derive(Default)]
    struct TestGreeter;

    #[async_trait::async_trait]
    impl GreeterService for TestGreeter {
        async fn hello(
            &self,
            _ctx: Context,
            request: super::generated_proto::rust_micro::fixture::HelloRequest,
        ) -> Result<super::generated_proto::rust_micro::fixture::HelloResponse> {
            Ok(super::generated_proto::rust_micro::fixture::HelloResponse {
                greeting: format!("hello {}", request.name),
            })
        }

        async fn ping(
            &self,
            _ctx: Context,
            request: super::generated_proto::rust_micro::shared::SharedRequest,
        ) -> Result<super::generated_proto::rust_micro::shared::SharedResponse> {
            Ok(super::generated_proto::rust_micro::shared::SharedResponse {
                value: request.value,
            })
        }

        async fn watch(
            &self,
            _ctx: Context,
            request: super::generated_proto::rust_micro::fixture::HelloRequest,
            stream: &mut crate::server::Stream,
        ) -> Result<()> {
            stream
                .send_proto(
                    &super::generated_proto::rust_micro::fixture::HelloResponse {
                        greeting: format!("watch {}", request.name),
                    },
                )
                .await?;
            stream.close().await
        }

        async fn upload(
            &self,
            _ctx: Context,
            _stream: &mut crate::server::Stream,
        ) -> Result<super::generated_proto::rust_micro::fixture::HelloResponse> {
            Ok(super::generated_proto::rust_micro::fixture::HelloResponse {
                greeting: "upload".to_owned(),
            })
        }

        async fn chat(&self, _ctx: Context, stream: &mut crate::server::Stream) -> Result<()> {
            stream.close().await
        }
    }

    #[test]
    fn generated_handlers_register_on_a_server() {
        let server = Server::new(Options::new("generated"));
        register_greeter(&server, std::sync::Arc::new(TestGreeter)).expect("register");
        assert!(server.endpoints().contains(&"Greeter.Hello".to_owned()));
    }

    fn hello_request(name: &str) -> super::generated_proto::rust_micro::fixture::HelloRequest {
        super::generated_proto::rust_micro::fixture::HelloRequest {
            name: name.to_owned(),
            labels: Default::default(),
            mood: 0,
            nickname: None,
            source: None,
        }
    }

    async fn generated_server() -> (Server, Client) {
        let registry = Arc::new(MemoryRegistry::new());
        let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
        let server = Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport),
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..Options::new("greeter")
        });
        register_greeter(&server, Arc::new(TestGreeter)).expect("register");
        server.start().await.expect("start");
        server.register().await.expect("register");
        let client = Client::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport,
        );
        (server, client)
    }

    #[tokio::test]
    async fn generated_handler_decodes_json_and_encodes_json() {
        let (server, client) = generated_server().await;
        let ctx = Context::new("json");
        let body = br#"{"name":"rust","labels":{"lang":"rust"},"mood":"MOOD_HAPPY","nickname":"ferris","rust":"yes"}"#;
        let response = client
            .call_raw(
                &ctx,
                "greeter",
                "Greeter.Hello",
                Bytes::from_static(body),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect("JSON call");
        let response: serde_json::Value = serde_json::from_slice(&response).expect("JSON response");
        assert_eq!(response["greeting"], "hello rust");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn generated_handler_keeps_protobuf_support() {
        let (server, client) = generated_server().await;
        let ctx = Context::new("proto");
        let request = hello_request("rust");
        let body = crate::codec::proto::encode(&request).expect("encode request");
        let response = client
            .call_raw(&ctx, "greeter", "Greeter.Hello", body, CONTENT_TYPE_PROTO)
            .await
            .expect("protobuf call");
        let response: super::generated_proto::rust_micro::fixture::HelloResponse =
            crate::codec::proto::decode(&response).expect("decode response");
        assert_eq!(response.greeting, "hello rust");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn generated_client_uses_the_client_content_type() {
        let (server, client) = generated_server().await;
        let ctx = Context::new("client");

        let json_client =
            super::generated_proto::services::GreeterClient::new(client.clone(), "greeter");
        let response = json_client
            .hello(&ctx, &hello_request("json"))
            .await
            .expect("default JSON client");
        assert_eq!(response.greeting, "hello json");

        let proto_client = super::generated_proto::services::GreeterClient::new(
            client.with_options(ClientOptions {
                content_type: CONTENT_TYPE_PROTO.to_owned(),
                ..ClientOptions::default()
            }),
            "greeter",
        );
        let response = proto_client
            .hello(&ctx, &hello_request("proto"))
            .await
            .expect("protobuf client");
        assert_eq!(response.greeting, "hello proto");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn generated_streams_use_the_request_content_type() {
        let (server, client) = generated_server().await;
        let ctx = Context::new("stream");

        let mut stream = client
            .stream_raw(
                &ctx,
                "greeter",
                "Greeter.Watch",
                Bytes::from_static(br#"{"name":"json"}"#),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect("JSON stream");
        let body = stream.recv_raw().await.expect("recv").expect("event");
        let response: serde_json::Value = serde_json::from_slice(&body).expect("JSON event");
        assert_eq!(response["greeting"], "watch json");

        let json_client =
            super::generated_proto::services::GreeterClient::new(client.clone(), "greeter");
        let mut stream = json_client
            .watch_stream(&ctx, &hello_request("client"))
            .await
            .expect("client JSON stream");
        let response = stream
            .recv_proto::<super::generated_proto::rust_micro::fixture::HelloResponse>()
            .await
            .expect("recv")
            .expect("event");
        assert_eq!(response.greeting, "watch client");
        server.stop().await.expect("stop");
    }
}
