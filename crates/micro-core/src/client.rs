//! RPC client.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    codec::{self, CONTENT_TYPE_JSON, Codecs, Message},
    context::Context,
    errors::{Error, Result},
    registry::Registry,
    selector::Selector,
    trace::TraceStore,
    transport::{Message as Frame, Transport},
    util::go_backoff,
};

/// Client configuration.
#[derive(Clone, Debug)]
pub struct Options {
    /// Content type used for requests.
    pub content_type: String,
    /// Overall request timeout for one call, matching Go's `RequestTimeout`.
    pub timeout: Duration,
    /// Per-attempt connection timeout, matching Go's `ConnectionTimeout`.
    ///
    /// It is sent to the peer as the `Timeout` header in nanoseconds. A zero
    /// value uses Go's five-second default.
    pub connection_timeout: Duration,
    /// Per-stream timeout, sent as the `Timeout` header. Zero omits it.
    pub stream_timeout: Duration,
    /// Retries after the first attempt.
    pub retries: usize,
    /// Fixed peer addresses, matching Go's `WithAddress`.
    ///
    /// When non-empty, the client round-robins over these addresses and does
    /// not consult the registry.
    pub address: Vec<String>,
    /// Timeout for establishing a transport connection, matching Go's
    /// `DialTimeout`. A zero value uses Go's five-second default.
    pub dial_timeout: Duration,
    /// Sends `Connection: close` on unary requests, matching Go's
    /// `WithConnClose`.
    pub conn_close: bool,
    /// Maximum idle connections kept per address, matching Go's `PoolSize`.
    pub pool_size: usize,
    /// Maximum age of an idle connection, matching Go's `PoolTTL`.
    pub pool_ttl: Duration,
    /// Bound on closing an idle connection, matching Go's
    /// `PoolCloseTimeout`.
    pub pool_close_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            content_type: CONTENT_TYPE_JSON.to_owned(),
            timeout: Duration::from_secs(30),
            connection_timeout: Duration::from_secs(5),
            stream_timeout: Duration::ZERO,
            retries: 5,
            address: Vec::new(),
            dial_timeout: Duration::from_secs(5),
            conn_close: false,
            pool_size: 100,
            pool_ttl: Duration::from_secs(60),
            pool_close_timeout: Duration::from_secs(1),
        }
    }
}

/// Per-call overrides, matching Go's `CallOption` fields.
#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    /// Fixed peer addresses for this call.
    pub address: Option<Vec<String>>,
    /// Overall request timeout for this call.
    pub timeout: Option<Duration>,
    /// Per-attempt connection timeout for this call.
    pub connection_timeout: Option<Duration>,
    /// Transport dial timeout for this call.
    pub dial_timeout: Option<Duration>,
    /// Retries after the first attempt.
    pub retries: Option<usize>,
    /// Send `Connection: close` for this call.
    pub conn_close: Option<bool>,
}

/// Retry limits for one call path.
struct RetryPolicy {
    retries: usize,
    operation: &'static str,
}

/// Resolved transport settings for one call.
#[derive(Clone, Debug)]
struct CallSettings {
    /// `None` falls back to the client's fixed addresses.
    address: Option<Vec<String>>,
    timeout: Duration,
    connection_timeout: Duration,
    dial_timeout: Duration,
    retries: usize,
    conn_close: bool,
}

impl CallSettings {
    fn from_options(options: &Options) -> Self {
        Self {
            address: None,
            timeout: options.timeout,
            connection_timeout: options.connection_timeout,
            dial_timeout: options.dial_timeout,
            retries: options.retries,
            conn_close: options.conn_close,
        }
    }

    fn resolve(options: &Options, call: &CallOptions) -> Self {
        Self {
            address: call.address.clone(),
            timeout: call.timeout.unwrap_or(options.timeout),
            connection_timeout: call
                .connection_timeout
                .unwrap_or(options.connection_timeout),
            dial_timeout: call.dial_timeout.unwrap_or(options.dial_timeout),
            retries: call.retries.unwrap_or(options.retries),
            conn_close: call.conn_close.unwrap_or(options.conn_close),
        }
    }

    fn connection_timeout(&self) -> Duration {
        if self.connection_timeout.is_zero() {
            DEFAULT_CONNECTION_TIMEOUT
        } else {
            self.connection_timeout
        }
    }

    fn dial_timeout(&self) -> Duration {
        if self.dial_timeout.is_zero() {
            DEFAULT_DIAL_TIMEOUT
        } else {
            self.dial_timeout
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

/// Returns a call wrapper that records outbound spans in the process-wide
/// trace ring, mirroring Go's `wrapper.TraceCall`.
#[must_use]
pub fn trace_call() -> CallWrapper {
    trace_call_with(crate::trace::global_store())
}

fn trace_call_with(store: Arc<dyn TraceStore>) -> CallWrapper {
    Arc::new(move |inner| {
        Arc::new(TracedCall {
            inner,
            store: Arc::clone(&store),
        })
    })
}

struct TracedCall {
    inner: Arc<dyn CallHandler>,
    store: Arc<dyn TraceStore>,
}

#[async_trait]
impl CallHandler for TracedCall {
    async fn call(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let trace = crate::trace::TraceStart::outbound(ctx, service, endpoint);
        let mut context = ctx.clone();
        trace.apply(&mut context);
        let result = self
            .inner
            .call(&context, service, endpoint, body, content_type)
            .await;
        self.store.record(trace.finish(result.as_ref().err()));
        result
    }
}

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

/// One idle connection, with the time it was returned to the pool.
struct IdleSocket {
    socket: Box<dyn crate::transport::Socket>,
    created: Instant,
}

/// Idle connection pool, matching Go's `internal/util/pool`.
struct ConnectionPool {
    size: usize,
    ttl: Duration,
    close_timeout: Duration,
    idle: std::collections::HashMap<String, Vec<IdleSocket>>,
}

impl ConnectionPool {
    fn new(options: &Options) -> Self {
        Self {
            size: options.pool_size,
            ttl: options.pool_ttl,
            close_timeout: options.pool_close_timeout,
            idle: std::collections::HashMap::new(),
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
    pool: Arc<tokio::sync::Mutex<ConnectionPool>>,
    broker: Option<Arc<dyn crate::broker::Broker>>,
    next_address: Arc<AtomicUsize>,
    seq: Arc<AtomicU64>,
    trace: Arc<dyn TraceStore>,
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
    stream_timeout: Option<Duration>,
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
            self.stream_timeout,
        )
    }
}

const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(5);

fn apply_request_headers(
    frame: &mut Frame,
    context: &Context,
    content_type: &str,
    timeout: Option<Duration>,
    include_stream: bool,
) {
    for (key, value) in context.metadata().iter() {
        // Go drops the pub/sub topic for unary calls only; all other metadata,
        // including Micro-Stream, is copied. Stream opens copy everything.
        if !include_stream && key.eq_ignore_ascii_case("Micro-Topic") {
            continue;
        }
        frame.header_set(key, value);
    }
    #[cfg(feature = "otel")]
    if frame.header_get("traceparent").is_none()
        && let (Some(trace), Some(span)) = (
            context.value("Micro-Trace-Id"),
            context.value("Micro-Span-Id"),
        )
        && let Some(traceparent) = crate::otel::traceparent(trace, span, true)
    {
        frame.header_set("traceparent", traceparent);
    }
    frame.header_set("Content-Type", content_type);
    frame.header_set("Accept", content_type);
    if let Some(timeout) = timeout {
        frame.header_set(
            "Timeout",
            timeout.as_nanos().min(u128::from(u64::MAX)).to_string(),
        );
    }
}

fn unary_frame(
    context: &Context,
    service: &str,
    endpoint: &str,
    id: &str,
    content_type: &str,
    body: Bytes,
    timeout: Duration,
) -> Frame {
    let mut frame = Frame::default();
    apply_request_headers(&mut frame, context, content_type, Some(timeout), false);
    frame.header_set("Micro-Service", service);
    frame.header_set("Micro-Endpoint", endpoint);
    frame.header_set("Micro-Method", endpoint);
    frame.header_set("Micro-Id", id);
    frame.body = body;
    frame
}

#[allow(clippy::too_many_arguments)]
fn request_frame_for(
    context: &Context,
    service: &str,
    endpoint: &str,
    id: &str,
    content_type: &str,
    body: Bytes,
    error: Option<&str>,
    timeout: Option<Duration>,
) -> Frame {
    let mut frame = Frame::default();
    apply_request_headers(&mut frame, context, content_type, timeout, true);
    frame.header_set("Micro-Service", service);
    frame.header_set("Micro-Endpoint", endpoint);
    frame.header_set("Micro-Method", endpoint);
    frame.header_set("Micro-Id", id);
    frame.header_set("Micro-Stream", id);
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
            pool: Arc::new(tokio::sync::Mutex::new(ConnectionPool::new(
                &Options::default(),
            ))),
            broker: None,
            next_address: Arc::new(AtomicUsize::new(0)),
            seq: Arc::new(AtomicU64::new(0)),
            trace: crate::trace::global_store(),
            call_wrappers: Vec::new(),
            stream_wrappers: Vec::new(),
        }
    }

    /// Uses `store` for spans recorded by [`Client::with_tracing`].
    #[must_use]
    pub fn with_trace_store(mut self, store: Arc<dyn TraceStore>) -> Self {
        self.trace = store;
        self
    }

    /// Overrides the options.
    #[must_use]
    pub fn with_options(mut self, options: Options) -> Self {
        self.pool = Arc::new(tokio::sync::Mutex::new(ConnectionPool::new(&options)));
        self.options = options;
        self
    }

    /// Attaches a broker for [`Client::publish`].
    #[must_use]
    pub fn with_broker(mut self, broker: Arc<dyn crate::broker::Broker>) -> Self {
        self.broker = Some(broker);
        self
    }

    /// Adds a unary-call middleware.
    #[must_use]
    pub fn with_call_wrapper(mut self, wrapper: CallWrapper) -> Self {
        self.call_wrappers.push(wrapper);
        self
    }

    /// Records outbound spans for unary calls, like Go's `wrapper.TraceCall`.
    ///
    /// The wrapper is opt-in, matching go-micro v5, which does not install a
    /// tracing wrapper by default.
    #[must_use]
    pub fn with_tracing(mut self) -> Self {
        self.call_wrappers
            .push(trace_call_with(Arc::clone(&self.trace)));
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
        self.select_node_with(service, &CallSettings::from_options(&self.options))
            .await
    }

    async fn select_node_with(
        &self,
        service: &str,
        settings: &CallSettings,
    ) -> Result<crate::registry::Node> {
        let (service, address) = self.target(service, settings);
        if !address.is_empty() {
            let index = self.next_address.fetch_add(1, Ordering::Relaxed);
            let address = &address[index % address.len()];
            return Ok(crate::registry::Node {
                address: address.clone(),
                metadata: std::collections::BTreeMap::from([(
                    "protocol".to_owned(),
                    "mucp".to_owned(),
                )]),
                ..Default::default()
            });
        }
        let services = self.registry.get_services(&service).await?;
        let record = merge_services(&service, services);
        self.selector.select(&record).await
    }

    /// Applies Go's `net.Proxy` environment rules to this call.
    fn target(&self, service: &str, settings: &CallSettings) -> (String, Vec<String>) {
        resolve_target(
            service,
            settings
                .address
                .as_deref()
                .unwrap_or(self.options.address.as_slice()),
            std::env::var("MICRO_PROXY").ok().as_deref(),
            std::env::var("MICRO_NETWORK").ok().as_deref(),
            std::env::var("MICRO_NETWORK_ADDRESS").ok().as_deref(),
        )
    }

    pub(crate) async fn mark_node(&self, node: &crate::registry::Node, ok: bool) {
        self.selector.mark(node, ok).await;
    }

    /// Next request id, matching Go's per-client atomic sequence.
    fn next_id(&self) -> String {
        self.seq.fetch_add(1, Ordering::Relaxed).to_string()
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

    /// Typed call with per-call overrides.
    ///
    /// # Errors
    /// See [`Client::call_with_context`].
    pub async fn call_with_context_options<Req, Rsp>(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        request: &Req,
        options: CallOptions,
    ) -> Result<Rsp>
    where
        Req: Serialize + Sync,
        Rsp: DeserializeOwned,
    {
        let body = codec::json::encode(request)?;
        let response = self
            .call_raw_with_options(
                ctx,
                service,
                endpoint,
                body,
                &self.options.content_type,
                options,
            )
            .await?;
        codec::json::decode(&response)
    }

    /// Untyped call.
    ///
    /// # Errors
    /// Returns a structured [`Error`] when discovery, transport, the remote
    /// handler, or the correlation id check fails.
    pub async fn call_raw(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        self.call_raw_with_settings(
            ctx,
            service,
            endpoint,
            body,
            content_type,
            CallSettings::from_options(&self.options),
        )
        .await
    }

    /// Untyped call with per-call overrides.
    ///
    /// # Errors
    /// See [`Client::call_raw`].
    pub async fn call_raw_with_options(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        options: CallOptions,
    ) -> Result<Bytes> {
        self.call_raw_with_settings(
            ctx,
            service,
            endpoint,
            body,
            content_type,
            CallSettings::resolve(&self.options, &options),
        )
        .await
    }

    #[tracing::instrument(
        name = "rpc.call",
        skip(self, body, settings),
        fields(
            micro.service = %service,
            micro.endpoint = %endpoint,
            micro.id = %ctx.id(),
            micro.codec = %content_type,
            micro.traceparent = %ctx.value("traceparent").unwrap_or("")
        ),
        err
    )]
    async fn call_raw_with_settings(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: CallSettings,
    ) -> Result<Bytes> {
        let base: Arc<dyn CallHandler> = Arc::new(BaseCall {
            client: self.clone(),
            settings,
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

    /// Publishes a raw event through the client broker.
    ///
    /// Sets Go's `Content-Type`, `Micro-Topic`, and `Micro-Id` headers and
    /// copies the context metadata.
    ///
    /// # Errors
    /// Fails when no broker is configured or the broker rejects the publish.
    pub async fn publish_raw(
        &self,
        ctx: &Context,
        topic: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<()> {
        let broker = self.broker.as_ref().ok_or_else(|| {
            Error::bad_request("go.micro.client", "client has no broker; use with_broker")
        })?;
        let mut message = crate::broker::Message {
            body,
            ..crate::broker::Message::default()
        };
        for (key, value) in ctx.metadata().iter() {
            message.header_set(key, value);
        }
        message.header_set("Content-Type", content_type);
        message.header_set("Micro-Topic", topic);
        message.header_set("Micro-Id", crate::util::unique_id(""));
        broker.publish(topic, message).await
    }

    /// Publishes a JSON event through the client broker.
    ///
    /// # Errors
    /// Fails on encoding, a missing broker, or a broker publish error.
    pub async fn publish<T: Serialize + Sync>(
        &self,
        ctx: &Context,
        topic: &str,
        payload: &T,
    ) -> Result<()> {
        let body = codec::json::encode(payload)?;
        self.publish_raw(ctx, topic, body, CONTENT_TYPE_JSON).await
    }

    async fn call_raw_inner(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: &CallSettings,
    ) -> Result<Bytes> {
        self.with_retry(
            ctx,
            service,
            endpoint,
            settings,
            RetryPolicy {
                retries: settings.retries,
                operation: "call",
            },
            || async {
                self.attempt(ctx, service, endpoint, body.clone(), content_type, settings)
                    .await
            },
        )
        .await
    }

    /// Runs `operation` until it succeeds, a non-408 error occurs, or the
    /// overall deadline passes.
    async fn with_retry<T, F, Fut>(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        settings: &CallSettings,
        policy: RetryPolicy,
        mut run: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let deadline = self.deadline(ctx, service, endpoint, settings)?;
        let connection_timeout = settings.connection_timeout();
        let mut attempt = 0;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(self.timeout_error(ctx, service, endpoint, settings));
            }
            if attempt > 0 {
                tokio::time::sleep(go_backoff(attempt).min(remaining)).await;
                if Instant::now() >= deadline {
                    return Err(self.timeout_error(ctx, service, endpoint, settings));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let result = match tokio::time::timeout(remaining.min(connection_timeout), run()).await
            {
                Ok(result) => result,
                Err(_) => Err(self.timeout_error(ctx, service, endpoint, settings)),
            };
            match result {
                Ok(value) => return Ok(value),
                Err(err) if err.code == 408 && attempt < policy.retries => {
                    attempt += 1;
                    tracing::warn!(
                        code = err.code,
                        attempt,
                        operation = policy.operation,
                        "retrying request"
                    );
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn deadline(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        settings: &CallSettings,
    ) -> Result<Instant> {
        Instant::now()
            .checked_add(self.timeout_for(ctx, settings)?)
            .ok_or_else(|| self.timeout_error(ctx, service, endpoint, settings))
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

    /// Opens a JSON stream with per-call overrides.
    ///
    /// # Errors
    /// See [`Client::stream`].
    pub async fn stream_with_options<Req>(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        request: &Req,
        options: CallOptions,
    ) -> Result<Stream>
    where
        Req: Serialize + Sync,
    {
        self.stream_raw_with_options(
            ctx,
            service,
            endpoint,
            codec::json::encode(request)?,
            &self.options.content_type,
            options,
        )
        .await
    }

    /// Opens an untyped bidirectional stream.
    ///
    /// # Errors
    /// Fails when discovery, dialing, or the initial send fails.
    pub async fn stream_raw(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream> {
        self.stream_raw_with_settings(
            ctx,
            service,
            endpoint,
            body,
            content_type,
            CallSettings::from_options(&self.options),
        )
        .await
    }

    /// Opens an untyped stream with per-call overrides.
    ///
    /// # Errors
    /// See [`Client::stream_raw`].
    pub async fn stream_raw_with_options(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        options: CallOptions,
    ) -> Result<Stream> {
        self.stream_raw_with_settings(
            ctx,
            service,
            endpoint,
            body,
            content_type,
            CallSettings::resolve(&self.options, &options),
        )
        .await
    }

    #[tracing::instrument(
        name = "rpc.stream.open",
        skip(self, body, settings),
        fields(
            micro.service = %service,
            micro.endpoint = %endpoint,
            micro.id = %ctx.id(),
            micro.codec = %content_type,
            micro.traceparent = %ctx.value("traceparent").unwrap_or("")
        ),
        err
    )]
    async fn stream_raw_with_settings(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: CallSettings,
    ) -> Result<Stream> {
        let base: Arc<dyn StreamOpener> = Arc::new(BaseStreamOpener {
            client: self.clone(),
            settings,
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
        settings: &CallSettings,
    ) -> Result<Stream> {
        let stream_timeout =
            (!self.options.stream_timeout.is_zero()).then_some(self.options.stream_timeout);
        // Go disables stream retries only when the proxy environment is set,
        // not when the caller supplies fixed addresses.
        let retries = if env_proxy_configured(
            std::env::var("MICRO_PROXY").ok().as_deref(),
            std::env::var("MICRO_NETWORK").ok().as_deref(),
            std::env::var("MICRO_NETWORK_ADDRESS").ok().as_deref(),
        ) {
            0
        } else {
            settings.retries
        };
        self.with_retry(
            ctx,
            service,
            endpoint,
            settings,
            RetryPolicy {
                retries,
                operation: "stream open",
            },
            || async {
                let id = self.next_id();
                let node = self.select_node_with(service, settings).await?;
                let mut socket = self.dial_socket(&node.address, settings).await?;
                let initial = request_frame_for(
                    ctx,
                    service,
                    endpoint,
                    &id,
                    content_type,
                    body.clone(),
                    None,
                    stream_timeout,
                );
                socket.send(initial).await?;
                Ok(Stream {
                    socket,
                    context: ctx.clone(),
                    service: service.to_owned(),
                    endpoint: endpoint.to_owned(),
                    id,
                    content_type: content_type.to_owned(),
                    stream_timeout,
                    closed: false,
                    input_closed: false,
                    peer_closed: false,
                })
            },
        )
        .await
    }

    async fn attempt(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: &CallSettings,
    ) -> Result<Bytes> {
        let node = self.select_node_with(service, settings).await?;
        let id = self.next_id();
        let mut frame = unary_frame(
            ctx,
            service,
            endpoint,
            &id,
            content_type,
            body,
            settings.connection_timeout(),
        );
        if settings.conn_close {
            frame.header_set("Connection", "close");
        }

        let (mut socket, created) = self.acquire_socket(&node.address, settings).await?;
        let exchange = async {
            socket.send(frame).await?;
            socket.recv().await
        };

        let response = match exchange.await {
            Ok(response) => response,
            Err(err) => {
                self.release_socket(&node.address, socket, created, false, settings.conn_close)
                    .await;
                return Err(err);
            }
        };

        let result = if let Some(raw) = response.header_get("Micro-Error")
            && !raw.is_empty()
        {
            self.selector.mark(&node, false).await;
            Err(Error::parse(raw))
        } else {
            self.selector.mark(&node, true).await;
            Ok(response.body)
        };
        self.release_socket(
            &node.address,
            socket,
            created,
            result.is_ok(),
            settings.conn_close,
        )
        .await;
        result
    }

    /// Takes an idle connection or dials a new one.
    ///
    /// The creation timestamp travels with the socket, matching Go's pool TTL,
    /// which is measured from when the connection was opened.
    async fn acquire_socket(
        &self,
        address: &str,
        settings: &CallSettings,
    ) -> Result<(Box<dyn crate::transport::Socket>, Instant)> {
        loop {
            let expired = {
                let mut pool = self.pool.lock().await;
                let ttl = pool.ttl;
                match pool.idle.get_mut(address).and_then(Vec::pop) {
                    Some(idle) if idle.created.elapsed() <= ttl => {
                        return Ok((idle.socket, idle.created));
                    }
                    Some(idle) => Some(idle.socket),
                    None => None,
                }
            };
            match expired {
                Some(socket) => self.close_socket(socket).await,
                None => break,
            }
        }
        let socket = self.dial_socket(address, settings).await?;
        Ok((socket, Instant::now()))
    }

    /// Returns a connection to the pool, or closes it like Go's `Release`.
    async fn release_socket(
        &self,
        address: &str,
        socket: Box<dyn crate::transport::Socket>,
        created: Instant,
        ok: bool,
        conn_close: bool,
    ) {
        if !ok || conn_close || !socket.reusable() {
            self.close_socket(socket).await;
            return;
        }
        let mut pool = self.pool.lock().await;
        let full = pool
            .idle
            .get(address)
            .is_some_and(|list| list.len() >= pool.size);
        if full {
            drop(pool);
            self.close_socket(socket).await;
            return;
        }
        pool.idle
            .entry(address.to_owned())
            .or_default()
            .push(IdleSocket { socket, created });
    }

    async fn close_socket(&self, mut socket: Box<dyn crate::transport::Socket>) {
        let timeout = self.pool.lock().await.close_timeout;
        let timeout = if timeout.is_zero() {
            Duration::from_secs(1)
        } else {
            timeout
        };
        if tokio::time::timeout(timeout, socket.close()).await.is_err() {
            tracing::debug!("timed out closing a pooled connection");
        }
    }

    /// Dials `address` with Go's separate `DialTimeout`.
    async fn dial_socket(
        &self,
        address: &str,
        settings: &CallSettings,
    ) -> Result<Box<dyn crate::transport::Socket>> {
        let timeout = settings.dial_timeout();
        match tokio::time::timeout(timeout, self.transport.dial(address)).await {
            Ok(result) => result,
            Err(_) => Err(Error::timeout(
                "go.micro.client",
                format!("dial {address} timed out after {timeout:?}"),
            )),
        }
    }

    fn timeout_for(&self, ctx: &Context, settings: &CallSettings) -> Result<Duration> {
        match ctx.remaining() {
            Some(remaining) if remaining.is_zero() => {
                Err(self.timeout_error(ctx, "", "", settings))
            }
            Some(remaining) => Ok(remaining.min(settings.timeout)),
            None => Ok(settings.timeout),
        }
    }

    fn timeout_error(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        settings: &CallSettings,
    ) -> Error {
        Error::timeout(
            "go.micro.client",
            format!(
                "call {service}.{endpoint} timed out (client timeout {:?}, remaining {:?})",
                settings.timeout,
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
    settings: CallSettings,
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
            .call_raw_inner(ctx, service, endpoint, body, content_type, &self.settings)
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
    settings: CallSettings,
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
            .stream_raw_inner(ctx, service, endpoint, body, content_type, &self.settings)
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

/// Whether Go's proxy environment is configured for this call.
fn env_proxy_configured(
    proxy: Option<&str>,
    network: Option<&str>,
    network_address: Option<&str>,
) -> bool {
    [proxy, network, network_address]
        .into_iter()
        .flatten()
        .any(|value| !value.is_empty())
}

/// Go's `net.Proxy` service/address rewrite.
fn resolve_target(
    service: &str,
    address: &[String],
    proxy: Option<&str>,
    network: Option<&str>,
    network_address: Option<&str>,
) -> (String, Vec<String>) {
    let mut address = address.to_vec();
    if let Some(proxy) = proxy.filter(|value| !value.is_empty()) {
        if proxy == "service" {
            return ("go.micro.proxy".to_owned(), Vec::new());
        }
        if proxy.contains(':') {
            address = vec![proxy.to_owned()];
        }
        return (proxy.to_owned(), address);
    }

    let mut service = service.to_owned();
    if let Some(network) = network.filter(|value| !value.is_empty()) {
        service = if network == "service" {
            "go.micro.network".to_owned()
        } else {
            network.to_owned()
        };
    }
    if let Some(network_address) = network_address.filter(|value| !value.is_empty()) {
        address = vec![network_address.to_owned()];
    }
    (service, address)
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
    use std::sync::atomic::{AtomicUsize, Ordering};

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

    struct FlakyTransport {
        inner: Arc<MemoryTransport>,
        dials: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Transport for FlakyTransport {
        async fn init(&self) -> Result<()> {
            self.inner.init().await
        }

        async fn dial(&self, address: &str) -> Result<Box<dyn crate::transport::Socket>> {
            if self.dials.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(Error::timeout("test", "dial timeout"));
            }
            self.inner.dial(address).await
        }

        async fn listen(&self, address: &str) -> Result<Box<dyn crate::transport::Listener>> {
            self.inner.listen(address).await
        }

        fn string(&self) -> String {
            "flaky".to_owned()
        }
    }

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
    async fn request_ids_follow_the_client_sequence() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("sequence")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |ctx, _body| async move { codec::json::encode(&ctx.id().to_owned()) },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        );
        let context = Context::new("caller-context-id");
        for expected in ["0", "1"] {
            let id: String = client
                .call_with_context(&context, "sequence", "Echo.Call", &serde_json::json!({}))
                .await
                .expect("call");
            assert_eq!(id, expected);
        }

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn outbound_tracing_joins_the_server_span() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let trace_store = Arc::new(crate::trace::testing::MemoryTraceStore::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            trace: Arc::clone(&trace_store) as Arc<dyn TraceStore>,
            ..ServerOptions::new("outbound-trace")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |ctx, _body| async move {
                    codec::json::encode(&(
                        ctx.value("Micro-Trace-Id").unwrap_or_default().to_owned(),
                        ctx.value("Micro-Span-Id").unwrap_or_default().to_owned(),
                    ))
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_trace_store(Arc::clone(&trace_store) as Arc<dyn TraceStore>)
        .with_tracing();
        let mut context = Context::new("outbound-request");
        context.set_value("Micro-Trace-Id", "trace-out");
        context.set_value("Micro-Span-Id", "parent-out");
        let (trace, span): (String, String) = client
            .call_with_context(
                &context,
                "outbound-trace",
                "Echo.Call",
                &serde_json::json!({}),
            )
            .await
            .expect("call");
        assert_eq!(trace, "trace-out");
        assert!(!span.is_empty());

        let spans = trace_store.spans("trace-out");
        assert_eq!(spans.len(), 2);
        let outbound = spans
            .iter()
            .find(|span| span.span_type == 1)
            .expect("outbound span");
        let inbound = spans
            .iter()
            .find(|span| span.span_type == 0)
            .expect("inbound span");
        assert_eq!(outbound.name, "outbound-trace.Echo.Call");
        assert_eq!(outbound.parent, "parent-out");
        assert_eq!(inbound.name, "outbound-trace.Echo.Call");
        assert_eq!(inbound.parent, outbound.id);
        assert_eq!(inbound.id, span);

        server.stop().await.expect("stop");
    }

    #[cfg(feature = "otel")]
    #[tokio::test]
    async fn injects_traceparent_from_context() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("otel-client")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |ctx, _body| async move {
                    codec::json::encode(&ctx.value("traceparent").unwrap_or_default().to_owned())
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
        let mut context = Context::new("otel-client-request");
        context.set_value("Micro-Trace-Id", "22222222222222222222222222222222");
        context.set_value("Micro-Span-Id", "2222222222222222");
        let traceparent: String = client
            .call_with_context(&context, "otel-client", "Echo.Call", &serde_json::json!({}))
            .await
            .expect("call");
        assert_eq!(
            traceparent,
            "00-22222222222222222222222222222222-2222222222222222-01"
        );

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

    #[test]
    fn defaults_match_go_client() {
        let options = Options::default();
        assert_eq!(options.timeout, Duration::from_secs(30));
        assert_eq!(options.connection_timeout, Duration::from_secs(5));
        assert_eq!(options.dial_timeout, Duration::from_secs(5));
        assert_eq!(options.retries, 5);
        assert!(options.address.is_empty());
        assert!(!options.conn_close);
        assert_eq!(options.pool_size, 100);
        assert_eq!(options.pool_ttl, Duration::from_secs(60));
        assert_eq!(options.pool_close_timeout, Duration::from_secs(1));
        assert_eq!(go_backoff(1), Duration::from_millis(100));
        assert_eq!(go_backoff(2), Duration::from_millis(600));
        assert_eq!(go_backoff(14), Duration::from_secs(120));
    }

    #[test]
    fn proxy_environment_rewrites_like_go() {
        let empty: Vec<String> = Vec::new();
        assert_eq!(
            resolve_target("greeter", &empty, Some("service"), None, None),
            ("go.micro.proxy".to_owned(), Vec::new())
        );
        assert_eq!(
            resolve_target("greeter", &empty, Some("127.0.0.1:9000"), None, None),
            (
                "127.0.0.1:9000".to_owned(),
                vec!["127.0.0.1:9000".to_owned()]
            )
        );
        assert_eq!(
            resolve_target("greeter", &empty, None, Some("service"), None),
            ("go.micro.network".to_owned(), Vec::new())
        );
        assert_eq!(
            resolve_target("greeter", &empty, None, None, Some("10.0.0.1:8080")),
            ("greeter".to_owned(), vec!["10.0.0.1:8080".to_owned()])
        );
        assert_eq!(
            resolve_target("greeter", &["a".to_owned()], None, None, None),
            ("greeter".to_owned(), vec!["a".to_owned()])
        );
        assert_eq!(
            resolve_target("greeter", &["a".to_owned()], Some("service"), None, None),
            ("go.micro.proxy".to_owned(), Vec::new())
        );
    }

    #[test]
    fn stream_retries_are_disabled_only_by_proxy_environment() {
        assert!(!env_proxy_configured(None, None, None));
        assert!(!env_proxy_configured(Some(""), Some(""), Some("")));
        assert!(env_proxy_configured(Some("go.micro.proxy"), None, None));
        assert!(env_proxy_configured(None, Some("go.micro.network"), None));
        assert!(env_proxy_configured(None, None, Some("127.0.0.1:9000")));
    }

    #[test]
    fn request_frames_follow_go_header_rules() {
        let mut context = Context::new("42");
        context.set_value("Micro-Topic", "orders");
        context.set_value("Micro-Service", "spoofed");
        context.set_value("Micro-Stream", "stream-1");
        context.set_value("Content-Type", "text/plain");
        context.set_value("X-Custom", "yes");

        let unary = unary_frame(
            &context,
            "echo",
            "Echo.Call",
            "42",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            Duration::from_secs(5),
        );
        assert_eq!(unary.header_get("Micro-Service"), Some("echo"));
        assert_eq!(unary.header_get("Micro-Endpoint"), Some("Echo.Call"));
        assert_eq!(unary.header_get("Micro-Method"), Some("Echo.Call"));
        assert_eq!(unary.header_get("Micro-Id"), Some("42"));
        assert_eq!(unary.header_get("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(unary.header_get("Accept"), Some(CONTENT_TYPE_JSON));
        assert_eq!(unary.header_get("Timeout"), Some("5000000000"));
        assert_eq!(unary.header_get("Micro-Topic"), None);
        assert_eq!(unary.header_get("Micro-Stream"), Some("stream-1"));
        assert_eq!(unary.header_get("X-Custom"), Some("yes"));

        let stream = request_frame_for(
            &context,
            "echo",
            "Echo.Stream",
            "42",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            None,
            None,
        );
        assert_eq!(stream.header_get("Micro-Stream"), Some("42"));
        assert_eq!(stream.header_get("Micro-Topic"), Some("orders"));
        assert_eq!(stream.header_get("Accept"), Some(CONTENT_TYPE_JSON));
        assert_eq!(stream.header_get("Timeout"), None);

        let timed = request_frame_for(
            &context,
            "echo",
            "Echo.Stream",
            "42",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            None,
            Some(Duration::from_secs(5)),
        );
        assert_eq!(timed.header_get("Timeout"), Some("5000000000"));
    }

    #[tokio::test]
    async fn server_honors_timeout_header() {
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
                "Test.Deadline",
                |ctx, _body| async move {
                    let bounded = ctx
                        .remaining()
                        .is_some_and(|remaining| remaining <= Duration::from_millis(50));
                    codec::json::encode(&bounded)
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            connection_timeout: Duration::from_millis(50),
            timeout: Duration::from_secs(1),
            ..Options::default()
        });
        let bounded: bool = client
            .call("deadline", "Test.Deadline", &serde_json::json!({}))
            .await
            .expect("call");
        assert!(bounded);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn retries_timeout_errors_only() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("retry-timeout")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Retry",
                move |_ctx, _body| {
                    let calls = Arc::clone(&handler_calls);
                    async move {
                        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            Err(Error::timeout("test", "retry"))
                        } else {
                            Ok(Bytes::from_static(br#"{"ok":true}"#))
                        }
                    }
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            retries: 1,
            connection_timeout: Duration::from_millis(50),
            timeout: Duration::from_secs(1),
            ..Options::default()
        });
        let response: serde_json::Value = client
            .call("retry-timeout", "Test.Retry", &serde_json::json!({}))
            .await
            .expect("retry succeeds");
        assert_eq!(response["ok"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn does_not_retry_server_errors() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("retry-500")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Fail",
                move |_ctx, _body| {
                    let calls = Arc::clone(&handler_calls);
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Err(Error::internal_server_error("test", "boom"))
                    }
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            retries: 3,
            connection_timeout: Duration::from_millis(50),
            timeout: Duration::from_secs(1),
            ..Options::default()
        });
        let err = client
            .call_raw(
                &Context::new("1"),
                "retry-500",
                "Test.Fail",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect_err("500 is not retried");
        assert_eq!(err.code, 500);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn fixed_address_streams_retry_without_proxy_environment() {
        let registry = Arc::new(MemoryRegistry::new());
        let server_transport = Arc::new(MemoryTransport::new());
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
        let address = server.address().expect("bound");

        let dials = Arc::new(AtomicUsize::new(0));
        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            Arc::new(FlakyTransport {
                inner: server_transport,
                dials: Arc::clone(&dials),
            }) as Arc<dyn Transport>,
        )
        .with_options(Options {
            address: vec![address],
            retries: 1,
            connection_timeout: Duration::from_millis(50),
            timeout: Duration::from_secs(1),
            ..Options::default()
        });
        let mut stream = client
            .stream_raw(
                &Context::new("fixed-stream"),
                "echo",
                "Echo.Stream",
                Bytes::from_static(br#"{"seq":0}"#),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect("fixed-address stream retries");
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        stream.close().await.expect("close");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn retries_stream_opens_after_timeout() {
        let registry = Arc::new(MemoryRegistry::new());
        let server_transport = Arc::new(MemoryTransport::new());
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

        let dials = Arc::new(AtomicUsize::new(0));
        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            Arc::new(FlakyTransport {
                inner: server_transport,
                dials: Arc::clone(&dials),
            }) as Arc<dyn Transport>,
        )
        .with_options(Options {
            retries: 1,
            connection_timeout: Duration::from_millis(50),
            timeout: Duration::from_secs(1),
            ..Options::default()
        });
        let mut stream = client
            .stream_raw(
                &Context::new("stream-retry"),
                "echo",
                "Echo.Stream",
                Bytes::from_static(br#"{"seq":0}"#),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect("stream retry");
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        stream
            .send_raw(Bytes::from_static(br#"{"seq":1}"#))
            .await
            .expect("send");
        assert_eq!(
            stream.recv_raw().await.expect("recv").expect("message"),
            Bytes::from_static(br#"{"seq":1}"#)
        );
        stream.close().await.expect("close");
        server.stop().await.expect("stop");
    }

    struct SlowDialTransport {
        inner: Arc<MemoryTransport>,
        delay: Duration,
    }

    #[async_trait]
    impl Transport for SlowDialTransport {
        async fn init(&self) -> Result<()> {
            self.inner.init().await
        }

        async fn dial(&self, address: &str) -> Result<Box<dyn crate::transport::Socket>> {
            tokio::time::sleep(self.delay).await;
            self.inner.dial(address).await
        }

        async fn listen(&self, address: &str) -> Result<Box<dyn crate::transport::Listener>> {
            self.inner.listen(address).await
        }

        fn string(&self) -> String {
            "slow".to_owned()
        }
    }

    #[tokio::test]
    async fn fixed_addresses_bypass_service_discovery() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("fixed")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");
        let address = server.address().expect("bound address");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            address: vec![address],
            ..Options::default()
        });
        let response: serde_json::Value = client
            .call(
                "not-registered",
                "Echo.Call",
                &serde_json::json!({"fixed": true}),
            )
            .await
            .expect("call by fixed address");
        assert_eq!(response["fixed"], true);

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn per_call_options_override_the_client() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("per-call")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");
        let address = server.address().expect("bound");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        );
        let response: serde_json::Value = client
            .call_with_context_options(
                &Context::new("per-call"),
                "not-registered",
                "Echo.Call",
                &serde_json::json!({"per_call": true}),
                CallOptions {
                    address: Some(vec![address]),
                    retries: Some(0),
                    ..CallOptions::default()
                },
            )
            .await
            .expect("call with per-call address");
        assert_eq!(response["per_call"], true);

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn per_call_settings_control_deadline_and_conn_close() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("per-call-settings")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Inspect",
                |ctx, _body| async move {
                    let bounded = ctx
                        .remaining()
                        .is_some_and(|remaining| remaining <= Duration::from_millis(50));
                    let connection = ctx.value("Connection").unwrap_or_default().to_owned();
                    codec::json::encode(&(bounded, connection))
                },
            )))
            .expect("inspect handler");
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Slow",
                |_ctx, _body| async move {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    Ok(Bytes::from_static(br#"{"ok":true}"#))
                },
            )))
            .expect("slow handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        );
        let (bounded, connection): (bool, String) = client
            .call_with_context_options(
                &Context::new("inspect"),
                "per-call-settings",
                "Test.Inspect",
                &serde_json::json!({}),
                CallOptions {
                    connection_timeout: Some(Duration::from_millis(20)),
                    conn_close: Some(true),
                    retries: Some(0),
                    ..CallOptions::default()
                },
            )
            .await
            .expect("inspect call");
        assert!(bounded, "per-call connection timeout was not sent");
        assert_eq!(connection, "close");

        let error = client
            .call_with_context_options::<_, serde_json::Value>(
                &Context::new("slow"),
                "per-call-settings",
                "Test.Slow",
                &serde_json::json!({}),
                CallOptions {
                    timeout: Some(Duration::from_millis(10)),
                    retries: Some(0),
                    ..CallOptions::default()
                },
            )
            .await
            .expect_err("per-call timeout must bound the call");
        assert_eq!(error.code, 408);

        let response: serde_json::Value = client
            .call("per-call-settings", "Test.Slow", &serde_json::json!({}))
            .await
            .expect("client default timeout still applies");
        assert_eq!(response["ok"], true);

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn per_call_retries_override_the_client() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("per-call-retries")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Retry",
                move |_ctx, _body| {
                    let calls = Arc::clone(&handler_calls);
                    async move {
                        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            Err(Error::timeout("test", "retry"))
                        } else {
                            Ok(Bytes::from_static(br#"{"ok":true}"#))
                        }
                    }
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            retries: 0,
            ..Options::default()
        });
        let response: serde_json::Value = client
            .call_with_context_options(
                &Context::new("retry"),
                "per-call-retries",
                "Test.Retry",
                &serde_json::json!({}),
                CallOptions {
                    retries: Some(1),
                    ..CallOptions::default()
                },
            )
            .await
            .expect("per-call retry succeeds");
        assert_eq!(response["ok"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn publishes_with_go_event_headers() {
        let broker: Arc<dyn crate::broker::Broker> =
            Arc::new(crate::broker::memory::MemoryBroker::new());
        let client = Client::new(
            Arc::new(MemoryRegistry::new()),
            Arc::new(RandomSelector),
            Arc::new(MemoryTransport::new()),
        )
        .with_broker(Arc::clone(&broker));
        let captured = Arc::new(parking_lot::Mutex::new(None));
        let received = Arc::clone(&captured);
        let subscriber = broker
            .subscribe(
                "events",
                crate::broker::handler(move |event| {
                    let received = Arc::clone(&received);
                    async move {
                        *received.lock() = Some(event.message);
                    }
                }),
            )
            .await
            .expect("subscribe");

        let mut context = Context::new("publisher");
        context.set_value("X-Test", "yes");
        client
            .publish(&context, "events", &serde_json::json!({"ok": true}))
            .await
            .expect("publish");
        tokio::time::sleep(Duration::from_millis(10)).await;

        let message = captured.lock().clone().expect("message");
        assert_eq!(message.header_get("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(message.header_get("Micro-Topic"), Some("events"));
        assert!(
            message
                .header_get("Micro-Id")
                .is_some_and(|id| !id.is_empty())
        );
        assert_eq!(message.header_get("X-Test"), Some("yes"));
        let body: serde_json::Value = codec::json::decode(&message.body).expect("json");
        assert_eq!(body["ok"], true);

        subscriber.unsubscribe().await.expect("unsubscribe");
    }

    #[tokio::test]
    async fn dial_timeout_bounds_the_connection_attempt() {
        let transport = Arc::new(SlowDialTransport {
            inner: Arc::new(MemoryTransport::new()),
            delay: Duration::from_millis(100),
        });
        let client = Client::new(
            Arc::new(MemoryRegistry::new()),
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            address: vec!["127.0.0.1:1".to_owned()],
            dial_timeout: Duration::from_millis(10),
            retries: 0,
            ..Options::default()
        });
        let error = client
            .call_raw(
                &Context::new("dial-timeout"),
                "slow",
                "Slow.Call",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await
            .expect_err("dial timeout");
        assert_eq!(error.code, 408);
        assert!(error.detail.contains("dial"));
    }

    #[tokio::test]
    async fn conn_close_adds_the_go_connection_header() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("conn-close")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Test.Headers",
                |ctx, _body| async move {
                    codec::json::encode(&ctx.value("Connection").unwrap_or_default().to_owned())
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport as Arc<dyn Transport>,
        )
        .with_options(Options {
            conn_close: true,
            ..Options::default()
        });
        let header: String = client
            .call("conn-close", "Test.Headers", &serde_json::json!({}))
            .await
            .expect("call");
        assert_eq!(header, "close");

        server.stop().await.expect("stop");
    }

    struct CountingTransport {
        inner: Arc<MemoryTransport>,
        dials: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Transport for CountingTransport {
        async fn init(&self) -> Result<()> {
            self.inner.init().await
        }

        async fn dial(&self, address: &str) -> Result<Box<dyn crate::transport::Socket>> {
            self.dials.fetch_add(1, Ordering::SeqCst);
            self.inner.dial(address).await
        }

        async fn listen(&self, address: &str) -> Result<Box<dyn crate::transport::Listener>> {
            self.inner.listen(address).await
        }

        fn string(&self) -> String {
            "counting".to_owned()
        }
    }

    async fn pooled_client(
        options: Options,
    ) -> (Arc<Server>, Client, Arc<AtomicUsize>, Arc<MemoryTransport>) {
        let registry = Arc::new(MemoryRegistry::new());
        let server_transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&server_transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("pooled")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let dials = Arc::new(AtomicUsize::new(0));
        let client = Client::new(
            registry as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            Arc::new(CountingTransport {
                inner: Arc::clone(&server_transport),
                dials: Arc::clone(&dials),
            }) as Arc<dyn Transport>,
        )
        .with_options(options);
        (server, client, dials, server_transport)
    }

    #[tokio::test]
    async fn reuses_idle_unary_connections() {
        let (server, client, dials, _) = pooled_client(Options::default()).await;
        for _ in 0..3 {
            let echoed: serde_json::Value = client
                .call("pooled", "Echo.Call", &serde_json::json!({"ok": true}))
                .await
                .expect("call");
            assert_eq!(echoed["ok"], true);
        }
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn conn_close_prevents_connection_reuse() {
        let (server, client, dials, _) = pooled_client(Options {
            conn_close: true,
            ..Options::default()
        })
        .await;
        for _ in 0..2 {
            client
                .call::<_, serde_json::Value>("pooled", "Echo.Call", &serde_json::json!({}))
                .await
                .expect("call");
        }
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn expired_pool_entries_are_replaced() {
        let (server, client, dials, _) = pooled_client(Options {
            pool_ttl: Duration::from_millis(10),
            ..Options::default()
        })
        .await;
        client
            .call::<_, serde_json::Value>("pooled", "Echo.Call", &serde_json::json!({}))
            .await
            .expect("first call");
        tokio::time::sleep(Duration::from_millis(25)).await;
        client
            .call::<_, serde_json::Value>("pooled", "Echo.Call", &serde_json::json!({}))
            .await
            .expect("second call");
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        server.stop().await.expect("stop");
    }
}
