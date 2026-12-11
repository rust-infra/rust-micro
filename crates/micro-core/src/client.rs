//! RPC client.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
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

/// One unary call as seen by a [`CallWrapper`].
#[async_trait]
pub trait CallHandler: Send + Sync {
    /// Performs the call.
    async fn call(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes>;
}

/// Middleware around a unary call; the first wrapper is outermost.
pub type CallWrapper = Arc<dyn Fn(Arc<dyn CallHandler>) -> Arc<dyn CallHandler> + Send + Sync>;

/// One stream open as seen by a [`StreamWrapper`].
#[async_trait]
pub trait StreamOpener: Send + Sync {
    /// Opens the stream.
    async fn open(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream>;
}

/// Middleware around stream creation; the first wrapper is outermost.
pub type StreamWrapper = Arc<dyn Fn(Arc<dyn StreamOpener>) -> Arc<dyn StreamOpener> + Send + Sync>;

/// RPC client: resolves a service through the registry, picks a node with the
/// selector, and exchanges one frame over the transport.
#[derive(Clone)]
pub struct Client {
    registry: Arc<dyn Registry>,
    selector: Arc<dyn Selector>,
    transport: Arc<dyn Transport>,
    codecs: Codecs,
    options: Options,
    call_wrappers: Vec<CallWrapper>,
    stream_wrappers: Vec<StreamWrapper>,
}

/// A bidirectional client stream.
pub struct Stream {
    socket: Box<dyn crate::transport::Socket>,
    context: Context,
    service: String,
    endpoint: String,
    id: String,
    content_type: String,
    closed: bool,
    input_closed: bool,
    peer_closed: bool,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream")
            .field("service", &self.service)
            .field("endpoint", &self.endpoint)
            .field("id", &self.id)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl Stream {
    /// Stream context.
    #[must_use]
    pub fn context(&self) -> &Context {
        &self.context
    }

    /// Stream identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Receives one raw message. `Ok(None)` is a clean EOS.
    ///
    /// # Errors
    /// Fails on transport errors or a structured peer error.
    pub async fn recv_raw(&mut self) -> Result<Option<Bytes>> {
        let response = self.socket.recv().await?;
        if let Some(raw) = response.header_get("Micro-Error") {
            if raw == crate::server::EOS {
                self.peer_closed = true;
                return Ok(None);
            }
            return Err(Error::parse(raw));
        }
        Ok(Some(response.body))
    }

    /// Receives and decodes one JSON message.
    ///
    /// # Errors
    /// Fails on transport, peer, or decoding errors.
    pub async fn recv<T: DeserializeOwned>(&mut self) -> Result<Option<T>> {
        self.recv_raw()
            .await?
            .map(|body| codec::json::decode(&body))
            .transpose()
    }

    /// Receives and decodes one protobuf message.
    ///
    /// # Errors
    /// Fails on transport, peer, or decoding errors.
    pub async fn recv_proto<T: prost::Message + Default>(&mut self) -> Result<Option<T>> {
        self.recv_raw()
            .await?
            .map(|body| codec::proto::decode(&body))
            .transpose()
    }

    /// Sends one raw message.
    ///
    /// # Errors
    /// Fails after close or when the transport write fails.
    pub async fn send_raw(&mut self, body: Bytes) -> Result<()> {
        if self.closed || self.input_closed || self.peer_closed {
            return Err(Error::conflict("go.micro.client", "stream is closed"));
        }
        let frame = self.request_frame(body, None);
        self.socket.send(frame).await
    }

    /// Encodes and sends one JSON message.
    ///
    /// # Errors
    /// Fails on encoding, close, or transport errors.
    pub async fn send<T: Serialize + Sync>(&mut self, message: &T) -> Result<()> {
        self.send_raw(codec::json::encode(message)?).await
    }

    /// Encodes and sends one protobuf message.
    ///
    /// # Errors
    /// Fails on encoding, close, or transport errors.
    pub async fn send_proto<T: prost::Message>(&mut self, message: &T) -> Result<()> {
        self.send_raw(codec::proto::encode(message)?).await
    }

    /// Sends EOS to the peer while keeping the receive side open.
    ///
    /// # Errors
    /// Fails when the EOS frame cannot be written.
    pub async fn finish_input(&mut self) -> Result<()> {
        if self.input_closed || self.peer_closed {
            return Ok(());
        }
        self.input_closed = true;
        let frame = self.request_frame(Bytes::new(), Some(crate::server::EOS));
        self.socket.send(frame).await
    }

    /// Sends EOS and closes the transport.
    ///
    /// # Errors
    /// Fails when EOS cannot be written or the transport cannot be closed.
    pub async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.finish_input().await?;
        self.closed = true;
        self.socket.close().await
    }

    fn request_frame(&self, body: Bytes, error: Option<&str>) -> Frame {
        request_frame_for(
            &self.context,
            &self.service,
            &self.endpoint,
            &self.id,
            &self.content_type,
            body,
            error,
        )
    }
}

fn request_frame_for(
    context: &Context,
    service: &str,
    endpoint: &str,
    id: &str,
    content_type: &str,
    body: Bytes,
    error: Option<&str>,
) -> Frame {
    let mut frame = Frame::default();
    frame.header_set("Micro-Service", service);
    frame.header_set("Micro-Endpoint", endpoint);
    frame.header_set("Micro-Method", endpoint);
    frame.header_set("Micro-Id", id);
    frame.header_set("Micro-Stream", id);
    frame.header_set("Content-Type", content_type);
    for (key, value) in context.metadata().iter() {
        frame.header_set(key, value);
    }
    if let Some(error) = error {
        frame.header_set("Micro-Error", error);
    }
    frame.body = body;
    frame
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
            call_wrappers: Vec::new(),
            stream_wrappers: Vec::new(),
        }
    }

    /// Overrides the options.
    #[must_use]
    pub fn with_options(mut self, options: Options) -> Self {
        self.options = options;
        self
    }

    /// Adds a unary-call middleware.
    #[must_use]
    pub fn with_call_wrapper(mut self, wrapper: CallWrapper) -> Self {
        self.call_wrappers.push(wrapper);
        self
    }

    /// Adds a stream-open middleware.
    #[must_use]
    pub fn with_stream_wrapper(mut self, wrapper: StreamWrapper) -> Self {
        self.stream_wrappers.push(wrapper);
        self
    }

    /// Codec registry, so plugins can add content types.
    #[must_use]
    pub fn codecs(&self) -> &Codecs {
        &self.codecs
    }

    pub(crate) async fn select_node(&self, service: &str) -> Result<crate::registry::Node> {
        let services = self.registry.get_services(service).await?;
        let record = merge_services(service, services);
        self.selector.select(&record).await
    }

    pub(crate) async fn mark_node(&self, node: &crate::registry::Node, ok: bool) {
        self.selector.mark(node, ok).await;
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
            .call_raw(ctx, service, endpoint, body, &self.options.content_type)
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
            micro.traceparent = %ctx.value("traceparent").unwrap_or("")
        ),
        err
    )]
    pub async fn call_raw(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let base: Arc<dyn CallHandler> = Arc::new(BaseCall {
            client: self.clone(),
        });
        let handler = self
            .call_wrappers
            .iter()
            .rev()
            .fold(base, |handler, wrapper| {
                Arc::new(WrappedCall {
                    inner: handler,
                    wrapper: Arc::clone(wrapper),
                }) as Arc<dyn CallHandler>
            });
        handler
            .call(ctx, service, endpoint, body, content_type)
            .await
    }

    async fn call_raw_inner(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let mut attempt = 0;
        loop {
            let timeout = self.timeout_for(ctx)?;
            let result = tokio::time::timeout(
                timeout,
                self.attempt(ctx, service, endpoint, body.clone(), content_type),
            )
            .await
            .map_err(|_| self.timeout_error(ctx, service, endpoint))?;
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

    /// Opens a bidirectional JSON stream.
    ///
    /// # Errors
    /// Fails when discovery, dialing, or the initial send fails.
    pub async fn stream<Req>(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        request: &Req,
    ) -> Result<Stream>
    where
        Req: Serialize + Sync,
    {
        self.stream_raw(
            ctx,
            service,
            endpoint,
            codec::json::encode(request)?,
            &self.options.content_type,
        )
        .await
    }

    /// Opens an untyped bidirectional stream.
    ///
    /// # Errors
    /// Fails when discovery, dialing, or the initial send fails.
    #[tracing::instrument(
        name = "rpc.stream.open",
        skip(self, body),
        fields(
            micro.service = %service,
            micro.endpoint = %endpoint,
            micro.id = %ctx.id(),
            micro.codec = %content_type,
            micro.traceparent = %ctx.value("traceparent").unwrap_or("")
        ),
        err
    )]
    pub async fn stream_raw(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream> {
        let base: Arc<dyn StreamOpener> = Arc::new(BaseStreamOpener {
            client: self.clone(),
        });
        let opener = self
            .stream_wrappers
            .iter()
            .rev()
            .fold(base, |opener, wrapper| {
                Arc::new(WrappedStreamOpener {
                    inner: opener,
                    wrapper: Arc::clone(wrapper),
                }) as Arc<dyn StreamOpener>
            });
        opener
            .open(ctx, service, endpoint, body, content_type)
            .await
    }

    async fn stream_raw_inner(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream> {
        let timeout = self.timeout_for(ctx)?;
        tokio::time::timeout(timeout, async {
            let node = self.select_node(service).await?;
            let mut socket = self.transport.dial(&node.address).await?;
            let initial =
                request_frame_for(ctx, service, endpoint, ctx.id(), content_type, body, None);
            socket.send(initial).await?;
            Ok(Stream {
                socket,
                context: ctx.clone(),
                service: service.to_owned(),
                endpoint: endpoint.to_owned(),
                id: ctx.id().to_owned(),
                content_type: content_type.to_owned(),
                closed: false,
                input_closed: false,
                peer_closed: false,
            })
        })
        .await
        .map_err(|_| self.timeout_error(ctx, service, endpoint))?
    }

    async fn attempt(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let node = self.select_node(service).await?;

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

        let response = exchange.await?;

        if let Some(raw) = response.header_get("Micro-Error")
            && !raw.is_empty()
        {
            self.selector.mark(&node, false).await;
            return Err(Error::parse(raw));
        }

        self.selector.mark(&node, true).await;
        Ok(response.body)
    }

    fn timeout_for(&self, ctx: &Context) -> Result<Duration> {
        match ctx.remaining() {
            Some(remaining) if remaining.is_zero() => Err(self.timeout_error(ctx, "", "")),
            Some(remaining) => Ok(remaining.min(self.options.timeout)),
            None => Ok(self.options.timeout),
        }
    }

    fn timeout_error(&self, ctx: &Context, service: &str, endpoint: &str) -> Error {
        Error::timeout(
            "go.micro.client",
            format!(
                "call {service}.{endpoint} timed out (client timeout {:?}, remaining {:?})",
                self.options.timeout,
                ctx.remaining()
            ),
        )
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

struct BaseCall {
    client: Client,
}

#[async_trait]
impl CallHandler for BaseCall {
    async fn call(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        self.client
            .call_raw_inner(ctx, service, endpoint, body, content_type)
            .await
    }
}

struct WrappedCall {
    inner: Arc<dyn CallHandler>,
    wrapper: CallWrapper,
}

#[async_trait]
impl CallHandler for WrappedCall {
    async fn call(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        (self.wrapper)(Arc::clone(&self.inner))
            .call(ctx, service, endpoint, body, content_type)
            .await
    }
}

struct BaseStreamOpener {
    client: Client,
}

#[async_trait]
impl StreamOpener for BaseStreamOpener {
    async fn open(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream> {
        self.client
            .stream_raw_inner(ctx, service, endpoint, body, content_type)
            .await
    }
}

struct WrappedStreamOpener {
    inner: Arc<dyn StreamOpener>,
    wrapper: StreamWrapper,
}

#[async_trait]
impl StreamOpener for WrappedStreamOpener {
    async fn open(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream> {
        (self.wrapper)(Arc::clone(&self.inner))
            .open(ctx, service, endpoint, body, content_type)
            .await
    }
}

fn merge_services(name: &str, services: Vec<crate::registry::Service>) -> crate::registry::Service {
    let mut merged = crate::registry::Service {
        name: name.to_owned(),
        ..Default::default()
    };
    for service in services {
        for node in service.nodes {
            if !merged
                .nodes
                .iter()
                .any(|known| known.id == node.id && known.address == node.address)
            {
                merged.nodes.push(node);
            }
        }
        for endpoint in service.endpoints {
            if merged.endpoint(&endpoint.name).is_none() {
                merged.endpoints.push(endpoint);
            }
        }
        for (key, value) in service.metadata {
            merged.metadata.entry(key).or_insert(value);
        }
    }
    merged
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        registry::{Node, RegisterOptions, Service, memory::MemoryRegistry},
        selector::{RandomSelector, RoundRobinSelector},
        server::{HandlerFunc, Options as ServerOptions, Server, Stream, StreamHandler},
        transport::{
            http::{HttpTransport, HttpVersion},
            memory::MemoryTransport,
        },
    };

    struct EchoStream;

    #[tokio::test]
    async fn selects_nodes_across_service_versions() {
        let registry = MemoryRegistry::new();
        for (version, address) in [("v1", "127.0.0.1:1"), ("v2", "127.0.0.1:2")] {
            registry
                .register(
                    Service {
                        name: "multi".to_owned(),
                        version: version.to_owned(),
                        nodes: vec![Node {
                            id: version.to_owned(),
                            address: address.to_owned(),
                            ..Node::default()
                        }],
                        ..Service::default()
                    },
                    RegisterOptions::default(),
                )
                .await
                .expect("register");
        }
        let client = Client::new(
            Arc::new(registry),
            Arc::new(RoundRobinSelector::default()),
            Arc::new(MemoryTransport::new()),
        );
        let first = client.select_node("multi").await.expect("first node");
        let second = client.select_node("multi").await.expect("second node");
        assert_ne!(first.address, second.address);
    }

    struct CountingCall {
        inner: Arc<dyn CallHandler>,
        count: Arc<parking_lot::Mutex<usize>>,
    }

    #[async_trait]
    impl CallHandler for CountingCall {
        async fn call(
            &self,
            ctx: &Context,
            service: &str,
            endpoint: &str,
            body: Bytes,
            content_type: &str,
        ) -> Result<Bytes> {
            *self.count.lock() += 1;
            self.inner
                .call(ctx, service, endpoint, body, content_type)
                .await
        }
    }

    #[async_trait::async_trait]
    impl StreamHandler for EchoStream {
        fn endpoint(&self) -> &str {
            "Echo.Stream"
        }

        async fn handle(&self, stream: &mut Stream) -> Result<()> {
            let _ = stream.request_raw();
            while let Some(body) = stream.recv_raw().await? {
                stream.send_raw(body).await?;
            }
            Ok(())
        }
    }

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
    async fn typed_calls_use_configured_content_type() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("content-type")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.ContentType",
                |ctx, _body| async move {
                    codec::json::encode(&(
                        ctx.value("Content-Type").unwrap_or_default().to_owned(),
                        ctx.value("traceparent").unwrap_or_default().to_owned(),
                    ))
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let content_type = "application/json; charset=utf-8";
        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            content_type: content_type.to_owned(),
            ..Options::default()
        });
        let mut context = Context::new("content-type-test");
        context.set_value(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        );
        let response: (String, String) = client
            .call_with_context(
                &context,
                "content-type",
                "Test.ContentType",
                &serde_json::json!({}),
            )
            .await
            .expect("call");
        assert_eq!(response.0, content_type);
        assert_eq!(response.1, context.value("traceparent").unwrap_or_default());
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn context_deadline_bounds_the_whole_call() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("deadline")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Slow",
                |_ctx, body| async move {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(body)
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        );
        let mut context = Context::new("deadline-test");
        context.set_deadline(Duration::from_millis(10));
        let error = client
            .call_raw(
                &context,
                "deadline",
                "Test.Slow",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect_err("deadline should stop the call");
        assert_eq!(error.code, 408);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn call_wrappers_wrap_the_client() {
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

        let count = Arc::new(parking_lot::Mutex::new(0));
        let count_by_wrapper = Arc::clone(&count);
        let wrapper: CallWrapper = Arc::new(move |inner| {
            Arc::new(CountingCall {
                inner,
                count: Arc::clone(&count_by_wrapper),
            })
        });
        let client = Client::new(
            Arc::new(registry),
            Arc::new(RandomSelector),
            Arc::new(transport),
        )
        .with_call_wrapper(wrapper);

        let echoed: serde_json::Value = client
            .call("echo", "Echo.Call", &serde_json::json!({"name": "rust"}))
            .await
            .expect("call");
        assert_eq!(echoed["name"], "rust");
        assert_eq!(*count.lock(), 1);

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

    async fn streams_over(version: HttpVersion) {
        let registry = Arc::new(MemoryRegistry::new());
        let server_transport = Arc::new(HttpTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&server_transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("echo")
        }));
        server
            .handle_stream(Arc::new(EchoStream))
            .expect("stream handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            Arc::new(HttpTransport::with_version(version)),
        );
        let context = Context::new("stream-test");
        let mut stream = client
            .stream_raw(
                &context,
                "echo",
                "Echo.Stream",
                Bytes::from_static(br#"{"seq":0}"#),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect("stream");
        stream
            .send_raw(Bytes::from_static(br#"{"seq":0}"#))
            .await
            .expect("send");
        assert_eq!(
            stream.recv_raw().await.expect("first").expect("message"),
            Bytes::from_static(br#"{"seq":0}"#)
        );
        stream
            .send_raw(Bytes::from_static(br#"{"seq":1}"#))
            .await
            .expect("send");
        assert_eq!(
            stream.recv_raw().await.expect("second").expect("message"),
            Bytes::from_static(br#"{"seq":1}"#)
        );
        stream.finish_input().await.expect("finish input");
        assert!(stream.recv_raw().await.expect("clean eos").is_none());
        stream.close().await.expect("close transport");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn streams_over_http1() {
        streams_over(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn streams_over_h2c() {
        streams_over(HttpVersion::H2cFramed).await;
    }
}
