//! RPC client.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    codec::{self, CONTENT_TYPE_JSON, Codecs, Message},
    context::Context,
    errors::{Error, Result},
    registry::Registry,
    selector::Selector,
    transport::{Message as Frame, Transport},
};

/// Client configuration.
#[derive(Clone, Debug)]
pub struct Options {
    /// Content type used for requests.
    pub content_type: String,
    /// Per-call timeout.
    pub timeout: Duration,
    /// Retries after the first attempt.
    pub retries: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            content_type: CONTENT_TYPE_JSON.to_owned(),
            timeout: Duration::from_secs(30),
            retries: 1,
        }
    }
}

/// RPC client: resolves a service through the registry, picks a node with the
/// selector, and exchanges one frame over the transport.
#[derive(Clone)]
pub struct Client {
    registry: Arc<dyn Registry>,
    selector: Arc<dyn Selector>,
    transport: Arc<dyn Transport>,
    codecs: Codecs,
    options: Options,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("registry", &self.registry.string())
            .field("selector", &self.selector.string())
            .field("transport", &self.transport.string())
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Builds a client.
    #[must_use]
    pub fn new(
        registry: Arc<dyn Registry>,
        selector: Arc<dyn Selector>,
        transport: Arc<dyn Transport>,
    ) -> Self {
        Self {
            registry,
            selector,
            transport,
            codecs: Codecs::new(),
            options: Options::default(),
        }
    }

    /// Overrides the options.
    #[must_use]
    pub fn with_options(mut self, options: Options) -> Self {
        self.options = options;
        self
    }

    /// Codec registry, so plugins can add content types.
    #[must_use]
    pub fn codecs(&self) -> &Codecs {
        &self.codecs
    }

    /// Typed call using the JSON codec.
    ///
    /// # Errors
    /// Returns a structured [`Error`] when discovery, dialing, the remote
    /// handler, or decoding fails.
    pub async fn call<Req, Rsp>(&self, service: &str, endpoint: &str, request: &Req) -> Result<Rsp>
    where
        Req: Serialize + Sync,
        Rsp: DeserializeOwned,
    {
        self.call_with_context(
            &Context::new(crate::util::unique_id("")),
            service,
            endpoint,
            request,
        )
        .await
    }

    /// Typed call carrying an explicit context (metadata, deadline, id).
    ///
    /// # Errors
    /// See [`Client::call`].
    pub async fn call_with_context<Req, Rsp>(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        request: &Req,
    ) -> Result<Rsp>
    where
        Req: Serialize + Sync,
        Rsp: DeserializeOwned,
    {
        let body = codec::json::encode(request)?;
        let response = self
            .call_raw(ctx, service, endpoint, body, CONTENT_TYPE_JSON)
            .await?;
        codec::json::decode(&response)
    }

    /// Untyped call.
    ///
    /// # Errors
    /// Returns a structured [`Error`] when discovery, transport, the remote
    /// handler, or the correlation id check fails.
    #[tracing::instrument(
        name = "rpc.call",
        skip(self, body),
        fields(
            micro.service = %service,
            micro.endpoint = %endpoint,
            micro.id = %ctx.id(),
            micro.codec = %content_type,
            err
        )
    )]
    pub async fn call_raw(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let mut attempt = 0;
        loop {
            let result = self
                .attempt(ctx, service, endpoint, body.clone(), content_type)
                .await;
            match result {
                Ok(response) => return Ok(response),
                Err(err) if err.code >= 500 && attempt < self.options.retries => {
                    attempt += 1;
                    tracing::warn!(code = err.code, attempt, "retrying call");
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn attempt(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let record = self.registry.get_service(service).await?;
        let node = self.selector.select(&record).await?;

        let mut frame = Frame::default();
        frame.header_set("Micro-Service", service);
        frame.header_set("Micro-Endpoint", endpoint);
        frame.header_set("Micro-Method", endpoint);
        frame.header_set("Micro-Id", ctx.id());
        frame.header_set("Content-Type", content_type);
        for (key, value) in ctx.metadata().iter() {
            frame.header_set(key, value);
        }
        frame.body = body;

        let exchange = async {
            let mut socket = self.transport.dial(&node.address).await?;
            socket.send(frame).await?;
            socket.recv().await
        };

        let response = tokio::time::timeout(self.options.timeout, exchange)
            .await
            .map_err(|_| {
                Error::timeout(
                    "go.micro.client",
                    format!(
                        "call {service}.{endpoint} timed out after {:?}",
                        self.options.timeout
                    ),
                )
            })??;

        if let Some(raw) = response.header_get("Micro-Error")
            && !raw.is_empty()
        {
            self.selector.mark(&node, false).await;
            return Err(Error::parse(raw));
        }

        self.selector.mark(&node, true).await;
        Ok(response.body)
    }

    /// Metadata merged into a frame envelope; exposed for the API gateway and
    /// the `micro call` CLI so both share one header layout.
    #[must_use]
    pub fn envelope(&self, ctx: &Context, service: &str, endpoint: &str) -> Message {
        let mut message = self.codecs.message(service, endpoint);
        message.id = ctx.id().to_owned();
        message.set_metadata(ctx.metadata());
        message
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        registry::{Node, Service, memory::MemoryRegistry},
        selector::RandomSelector,
        server::{HandlerFunc, Options as ServerOptions, Server},
        transport::memory::MemoryTransport,
    };

    #[tokio::test]
    async fn calls_a_live_server() {
        let registry = MemoryRegistry::new();
        let transport = MemoryTransport::new();

        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::new(transport.clone()),
            registry: Arc::new(registry.clone()),
            ..ServerOptions::new("echo")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handle");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            Arc::new(registry),
            Arc::new(RandomSelector),
            Arc::new(transport),
        );

        let echoed: serde_json::Value = client
            .call("echo", "Echo.Call", &serde_json::json!({"name": "rust"}))
            .await
            .expect("call");
        assert_eq!(echoed["name"], "rust");

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn surfaces_remote_errors() {
        let registry = MemoryRegistry::new();
        let transport = MemoryTransport::new();

        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::new(transport.clone()),
            registry: Arc::new(registry.clone()),
            ..ServerOptions::new("boom")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Boom.Call",
                |_ctx, _body| async move { Err(Error::forbidden("boom", "not allowed")) },
            )))
            .expect("handle");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            Arc::new(registry),
            Arc::new(RandomSelector),
            Arc::new(transport),
        );

        let err = client
            .call_raw(
                &Context::new("1"),
                "boom",
                "Boom.Call",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect_err("error");
        assert_eq!(err.code, 403);
        assert_eq!(err.detail, "not allowed");

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn missing_service_is_not_found() {
        let registry = Arc::new(MemoryRegistry::new());
        let client = Client::new(
            registry,
            Arc::new(RandomSelector),
            Arc::new(MemoryTransport::new()),
        );
        let err = client
            .call_raw(
                &Context::new("1"),
                "ghost",
                "Ghost.Call",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect_err("missing");
        assert_eq!(err.code, 404);
    }

    #[test]
    fn service_and_node_are_serde_ready() {
        let service = Service {
            name: "echo".to_owned(),
            nodes: vec![Node {
                id: "1".to_owned(),
                address: "127.0.0.1:1".to_owned(),
                ..Node::default()
            }],
            ..Service::default()
        };
        assert_eq!(service.address(), Some("127.0.0.1:1"));
    }
}
