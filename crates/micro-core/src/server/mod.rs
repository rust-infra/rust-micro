//! RPC server.
//!
//! The server owns the routing table (`endpoint -> Handler`), speaks the
//! transport protocol, mirrors `Micro-*` headers into a [`Context`], and
//! registers itself with the [`crate::registry::Registry`].
//!
//! Handlers own their codec: they receive the raw request body and return the raw
//! response body. `#[micro::handler]` generates the `serde`/`prost` glue, which
//! keeps the kernel free of generics and the routing table object-safe.

use std::{
    collections::BTreeMap,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use serde::{Serialize, de::DeserializeOwned};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    broker::Broker,
    codec::{self, CONTENT_TYPE_PROTO},
    context::Context,
    debug_log::DebugLogStore,
    errors::{Error, Result},
    metadata::Metadata,
    registry::{self, Registry},
    trace::TraceStore,
    transport::{Listener, Message as Frame, Socket, Transport},
};

pub mod wrapper;

pub use wrapper::{HandlerWrapper, WrappedHandler};

/// Result of a handler invocation.
pub type HandlerFuture = Pin<Box<dyn Future<Output = Result<Bytes>> + Send>>;
/// End-of-stream marker used by go-micro streaming codecs.
pub const EOS: &str = "EOS";

/// A routable endpoint.
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Endpoint name, `Struct.Method`.
    fn endpoint(&self) -> &str;
    /// Invokes the handler with the already-routed request body.
    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes>;
    /// Registry endpoint advertised for this handler.
    ///
    /// Generated handlers override this with request/response schemas, matching
    /// Go's reflection-based registration. The default carries only the name.
    fn registry_endpoint(&self) -> crate::registry::Endpoint {
        crate::registry::Endpoint {
            name: self.endpoint().to_owned(),
            ..crate::registry::Endpoint::default()
        }
    }
}

/// A bidirectional server stream.
pub struct Stream {
    socket: Box<dyn Socket>,
    request: Option<Frame>,
    context: Context,
    service: String,
    endpoint: String,
    id: String,
    content_type: String,
    closed: bool,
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
    /// Request context, including metadata from the first frame.
    #[must_use]
    pub fn context(&self) -> &Context {
        &self.context
    }

    /// Endpoint being served.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Stream identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Receives the next raw message. `Ok(None)` is the peer's clean EOS.
    ///
    /// # Errors
    /// Fails on transport errors or a structured peer error.
    pub async fn recv_raw(&mut self) -> Result<Option<Bytes>> {
        let frame = self.socket.recv().await?;
        if let Some(raw) = frame.header_get("Micro-Error") {
            if raw == EOS {
                self.peer_closed = true;
                return Ok(None);
            }
            return Err(Error::parse(raw));
        }
        Ok(Some(frame.body))
    }

    /// Takes the initial stream request body sent when the stream opened.
    ///
    /// # Errors
    /// Fails when the request body cannot be decoded.
    pub fn request_raw(&mut self) -> Option<Bytes> {
        self.request.take().map(|frame| frame.body)
    }

    /// Takes and decodes the initial JSON stream request.
    ///
    /// # Errors
    /// Fails when the request body is not valid JSON for `T`.
    pub fn request<T: DeserializeOwned>(&mut self) -> Result<Option<T>> {
        self.request
            .take()
            .map(|frame| codec::json::decode(&frame.body))
            .transpose()
    }

    /// Takes and decodes the initial protobuf stream request.
    ///
    /// # Errors
    /// Fails when the request body is not valid protobuf for `T`.
    pub fn request_proto<T: prost::Message + Default>(&mut self) -> Result<Option<T>> {
        self.request
            .take()
            .map(|frame| codec::proto::decode(&frame.body))
            .transpose()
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
        if self.closed || self.peer_closed {
            return Err(Error::conflict("go.micro.server", "stream is closed"));
        }
        let frame = self.response_frame(body, None);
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

    /// Sends EOS and closes the transport socket.
    ///
    /// # Errors
    /// Fails when the terminal frame cannot be written.
    pub async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let frame = self.response_frame(Bytes::new(), Some(EOS));
        self.socket.send(frame).await?;
        self.socket.close().await
    }

    fn response_frame(&self, body: Bytes, error: Option<&str>) -> Frame {
        let mut frame = Frame::default();
        set_response_header(&mut frame, "Micro-Id", &self.id);
        set_response_header(&mut frame, "Micro-Service", &self.service);
        set_response_header(&mut frame, "Micro-Endpoint", &self.endpoint);
        set_response_header(&mut frame, "Micro-Method", &self.endpoint);
        set_response_header(&mut frame, "Micro-Stream", &self.id);
        if !body.is_empty() {
            frame.header_set("Content-Type", &self.content_type);
        }
        if let Some(error) = error {
            frame.header_set("Micro-Error", error);
        }
        frame.body = body;
        frame
    }

    async fn finish(&mut self, error: Option<Error>) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        match error {
            Some(error) => {
                let raw = error.to_json();
                let frame = self.response_frame(Bytes::new(), Some(&raw));
                self.socket.send(frame).await?;
            }
            None => {
                let frame = self.response_frame(Bytes::new(), Some(EOS));
                self.socket.send(frame).await?;
            }
        }
        self.socket.close().await
    }
}

/// Handler for one bidirectional endpoint.
#[async_trait]
pub trait StreamHandler: Send + Sync + 'static {
    /// Endpoint name, `Struct.Method`.
    fn endpoint(&self) -> &str;
    /// Serves the stream until either side closes or a business error occurs.
    async fn handle(&self, stream: &mut Stream) -> Result<()>;
}

/// Closure-backed handler, used by built-ins and tests.
pub struct HandlerFunc {
    endpoint: String,
    #[allow(clippy::type_complexity)]
    function: Arc<dyn Fn(Context, Bytes) -> HandlerFuture + Send + Sync>,
}

impl HandlerFunc {
    /// Builds a handler from an async closure.
    pub fn new<F, Fut>(endpoint: impl Into<String>, function: F) -> Self
    where
        F: Fn(Context, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Bytes>> + Send + 'static,
    {
        Self {
            endpoint: endpoint.into(),
            function: Arc::new(move |ctx, body| Box::pin(function(ctx, body))),
        }
    }
}

impl std::fmt::Debug for HandlerFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandlerFunc")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Handler for HandlerFunc {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
        (self.function)(ctx, request).await
    }
}

/// Health check run before each re-registration, matching Go's `RegisterCheck`.
pub type RegisterCheck =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + Sync>;

/// Server configuration.
#[derive(Clone)]
pub struct Options {
    /// Service name.
    pub name: String,
    /// Service version.
    pub version: String,
    /// Node id; generated when empty.
    pub id: String,
    /// Listen address (`:0` picks a free port).
    pub address: String,
    /// Address advertised in the registry; defaults to the bound address.
    pub advertise: String,
    /// Service metadata.
    pub metadata: BTreeMap<String, String>,
    /// Transport.
    pub transport: Arc<dyn Transport>,
    /// Registry.
    pub registry: Arc<dyn Registry>,
    /// Broker, needed for subscriber endpoints.
    pub broker: Option<Arc<dyn Broker>>,
    /// Handler wrappers, applied outermost first.
    pub wrappers: Vec<HandlerWrapper>,
    /// Registration TTL in seconds, matching Go's `RegisterTTL`.
    pub register_ttl: Duration,
    /// Re-registration interval, matching Go's `RegisterInterval`.
    pub register_interval: Duration,
    /// Optional health check run before re-registration.
    pub register_check: Option<RegisterCheck>,
    /// Trace store for inbound spans and `Debug.Trace`.
    pub trace: Arc<dyn TraceStore>,
    /// Debug log store for `Debug.Log`.
    pub debug_log: Arc<dyn DebugLogStore>,
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Options {
    /// Defaults: `http` transport, `memory` registry, random id.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            version: "latest".to_owned(),
            id: crate::util::unique_id(&name),
            name,
            address: ":0".to_owned(),
            advertise: String::new(),
            metadata: BTreeMap::new(),
            transport: crate::transport::http_or_memory(),
            registry: Arc::new(crate::registry::memory::MemoryRegistry::new()),
            broker: None,
            wrappers: Vec::new(),
            register_ttl: Duration::from_secs(90),
            register_interval: Duration::from_secs(30),
            register_check: None,
            trace: crate::trace::global_store(),
            debug_log: crate::debug_log::global_store(),
        }
    }
}

/// RPC server.
pub struct Server {
    options: Arc<Options>,
    handlers: Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    stream_handlers: Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    subscriber_endpoints: Arc<RwLock<BTreeMap<String, registry::Endpoint>>>,
    listener: Mutex<Option<Box<dyn Listener>>>,
    bound: Arc<RwLock<Option<SocketAddr>>>,
    running: AtomicBool,
    registered: Arc<AtomicBool>,
    cancel: Mutex<CancellationToken>,
    renewal: Mutex<Option<JoinHandle<()>>>,
    accept: Mutex<Option<JoinHandle<()>>>,
    trace: Arc<dyn TraceStore>,
    debug_log: Arc<dyn DebugLogStore>,
    started: SystemTime,
    uptime: Instant,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("name", &self.options.name)
            .field("id", &self.options.id)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Builds a server, registering `Debug.Health` and `Debug.Stats`.
    #[must_use]
    pub fn new(options: Options) -> Self {
        let trace = Arc::clone(&options.trace);
        let debug_log = Arc::clone(&options.debug_log);
        let server = Self {
            options: Arc::new(options),
            handlers: Arc::new(RwLock::new(BTreeMap::new())),
            stream_handlers: Arc::new(RwLock::new(BTreeMap::new())),
            subscriber_endpoints: Arc::new(RwLock::new(BTreeMap::new())),
            listener: Mutex::new(None),
            bound: Arc::new(RwLock::new(None)),
            running: AtomicBool::new(false),
            registered: Arc::new(AtomicBool::new(false)),
            cancel: Mutex::new(CancellationToken::new()),
            renewal: Mutex::new(None),
            accept: Mutex::new(None),
            trace,
            debug_log,
            started: SystemTime::now(),
            uptime: Instant::now(),
        };
        crate::debug::register(&server);
        server
    }

    /// Configuration.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.options
    }

    pub(crate) fn trace_store(&self) -> &Arc<dyn TraceStore> {
        &self.trace
    }

    pub(crate) fn debug_log_store(&self) -> &Arc<dyn DebugLogStore> {
        &self.debug_log
    }

    pub(crate) fn started_time(&self) -> SystemTime {
        self.started
    }

    pub(crate) fn uptime_start(&self) -> Instant {
        self.uptime
    }

    /// Service name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.options.name
    }

    /// Node id.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.options.id
    }

    /// Bound address, once started.
    #[must_use]
    pub fn address(&self) -> Option<String> {
        self.bound.read().as_ref().map(ToString::to_string)
    }

    /// Whether the accept loop is running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Whether this node is currently registered.
    #[must_use]
    pub fn is_registered(&self) -> bool {
        self.registered.load(Ordering::Relaxed)
    }

    /// Adds a handler.
    ///
    /// # Errors
    /// Fails when the endpoint name is empty or already registered.
    pub fn handle(&self, handler: Arc<dyn Handler>) -> Result<()> {
        let endpoint = handler.endpoint().to_owned();
        if endpoint.is_empty() {
            return Err(Error::bad_request(
                "go.micro.server",
                "handler endpoint is required",
            ));
        }
        let wrapped = wrapper::apply(handler, &self.options.wrappers);
        let mut handlers = self.handlers.write();
        if handlers.contains_key(&endpoint) {
            return Err(Error::conflict(
                "go.micro.server",
                format!("endpoint {endpoint} already registered"),
            ));
        }
        handlers.insert(endpoint.clone(), wrapped);
        tracing::debug!(micro.endpoint = %endpoint, "handler registered");
        Ok(())
    }

    /// Adds a bidirectional stream handler.
    ///
    /// # Errors
    /// Fails when the endpoint name is empty or already registered.
    pub fn handle_stream(&self, handler: Arc<dyn StreamHandler>) -> Result<()> {
        let endpoint = handler.endpoint().to_owned();
        if endpoint.is_empty() {
            return Err(Error::bad_request(
                "go.micro.server",
                "stream endpoint is required",
            ));
        }
        let mut handlers = self.stream_handlers.write();
        if handlers.contains_key(&endpoint) || self.handlers.read().contains_key(&endpoint) {
            return Err(Error::conflict(
                "go.micro.server",
                format!("endpoint {endpoint} already registered"),
            ));
        }
        handlers.insert(endpoint.clone(), handler);
        tracing::debug!(micro.endpoint = %endpoint, "stream handler registered");
        Ok(())
    }

    /// Advertises a broker subscriber endpoint in the registry record.
    pub fn advertise_subscriber(&self, topic: &str) {
        // Go names function subscribers `Func`; method subscribers use
        // `Type.Method`. Rust subscriptions are closures, so the function
        // shape is the matching one.
        let endpoint = registry::Endpoint {
            name: "Func".to_owned(),
            metadata: BTreeMap::from([
                ("topic".to_owned(), topic.to_owned()),
                ("subscriber".to_owned(), "true".to_owned()),
            ]),
            ..Default::default()
        };
        self.subscriber_endpoints
            .write()
            .insert(topic.to_owned(), endpoint);
    }

    /// Registered endpoints.
    #[must_use]
    pub fn endpoints(&self) -> Vec<String> {
        let mut endpoints = self.handlers.read().keys().cloned().collect::<Vec<_>>();
        endpoints.extend(self.stream_handlers.read().keys().cloned());
        endpoints.sort();
        endpoints
    }

    /// A live snapshot function for the endpoint list, used by `Debug.Stats` so
    /// it reflects handlers added after construction.
    #[must_use]
    pub fn endpoints_source(&self) -> Arc<dyn Fn() -> Vec<String> + Send + Sync> {
        let handlers = Arc::clone(&self.handlers);
        let stream_handlers = Arc::clone(&self.stream_handlers);
        Arc::new(move || {
            let mut endpoints = handlers.read().keys().cloned().collect::<Vec<_>>();
            endpoints.extend(stream_handlers.read().keys().cloned());
            endpoints.sort();
            endpoints
        })
    }

    /// Looks up a handler by endpoint, for in-process invocations (`Debug`).
    #[must_use]
    pub fn handler(&self, endpoint: &str) -> Option<Arc<dyn Handler>> {
        self.handlers.read().get(endpoint).cloned()
    }

    /// Looks up a stream handler by endpoint.
    #[must_use]
    pub fn stream_handler(&self, endpoint: &str) -> Option<Arc<dyn StreamHandler>> {
        self.stream_handlers.read().get(endpoint).cloned()
    }

    /// Binds the listener and starts accepting.
    ///
    /// # Errors
    /// Fails when the address cannot be bound.
    #[tracing::instrument(name = "server.start", skip(self), fields(micro.service = %self.options.name))]
    pub async fn start(&self) -> Result<()> {
        if self.running.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // A stopped server carries a cancelled token; replace it so a restarted
        // server's accept and renewal loops run again.
        {
            let mut cancel = self.cancel.lock();
            if cancel.is_cancelled() {
                *cancel = CancellationToken::new();
            }
        }
        let listener = match self.options.transport.listen(&self.options.address).await {
            Ok(listener) => listener,
            Err(err) => {
                self.running.store(false, Ordering::SeqCst);
                return Err(Error::service_unavailable(
                    "go.micro.server",
                    format!("listen {}: {err}", self.options.address),
                ));
            }
        };
        let addr = listener.addr();
        *self.bound.write() = Some(addr);
        *self.listener.lock() = Some(listener);

        tracing::info!(address = %addr, "server listening");

        let cancel = self.cancel.lock().clone();
        let handlers = Arc::clone(&self.handlers);
        let stream_handlers = Arc::clone(&self.stream_handlers);
        let name = self.options.name.clone();
        let options = Arc::clone(&self.options);
        let trace = Arc::clone(&self.trace);
        let mut listener = self.listener.lock().take();

        let accept = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let Some(listener) = listener.as_mut() else {
                    return;
                };
                let mut tasks = JoinSet::new();
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        accepted = listener.accept() => {
                            match accepted {
                                Ok(socket) => {
                                    let handlers = Arc::clone(&handlers);
                                    let stream_handlers = Arc::clone(&stream_handlers);
                                    let name = name.clone();
                                    let options = Arc::clone(&options);
                                    let token = cancel.clone();
                                    let trace = Arc::clone(&trace);
                                    tasks.spawn(async move {
                                        serve_socket(
                                            socket,
                                            handlers,
                                            stream_handlers,
                                            name,
                                            options,
                                            token,
                                            trace,
                                        )
                                        .await;
                                    });
                                }
                                Err(err) => {
                                    tracing::warn!(error = %err, "accept failed");
                                    break;
                                }
                            }
                        }
                    }
                }
                if listener.close().await.is_err() {
                    tracing::debug!("listener close failed");
                }
                tasks.shutdown().await;
                tracing::info!("server stopped");
            },
            tracing::Span::current(),
        ));
        *self.accept.lock() = Some(accept);

        Ok(())
    }

    /// Stops accepting and closes the listener.
    ///
    /// Waits for in-flight connection tasks to be cancelled and for the
    /// listener to close before returning.
    ///
    /// # Errors
    /// Propagates a listener close failure.
    pub async fn stop(&self) -> Result<()> {
        self.running.store(false, Ordering::SeqCst);
        self.cancel.lock().cancel();
        if let Some(handle) = self.renewal.lock().take() {
            handle.abort();
        }
        let accept = self.accept.lock().take();
        if let Some(handle) = accept
            && let Err(err) = handle.await
        {
            tracing::warn!(error = %err, "server accept task failed");
        }
        let listener = self.listener.lock().take();
        if let Some(mut listener) = listener {
            listener.close().await?;
        }
        Ok(())
    }

    /// Builds the registry record for this server.
    #[must_use]
    pub fn service_record(&self) -> registry::Service {
        build_service_record(
            &self.options,
            *self.bound.read(),
            &self.handlers,
            &self.stream_handlers,
            &self.subscriber_endpoints,
        )
    }

    /// Registers this server's node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn register(&self) -> Result<()> {
        let record = self.service_record();
        tracing::info!(
            micro.service = %record.name,
            micro.node = %record.nodes.first().map(|n| n.address.clone()).unwrap_or_default(),
            "registering service"
        );
        let mut last_error = None;
        for attempt in 0..3 {
            match self
                .options
                .registry
                .register(record.clone(), self.register_options())
                .await
            {
                Ok(()) => {
                    self.registered.store(true, Ordering::Relaxed);
                    self.start_renewal();
                    return Ok(());
                }
                Err(err) => {
                    last_error = Some(err);
                    if attempt + 1 < 3 {
                        tokio::time::sleep(crate::util::go_backoff(attempt + 1)).await;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| {
            Error::service_unavailable("go.micro.server", "registration failed")
        }))
    }

    /// Deregisters this server's node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn deregister(&self) -> Result<()> {
        if let Some(handle) = self.renewal.lock().take() {
            handle.abort();
        }
        let result = self
            .options
            .registry
            .deregister(self.service_record())
            .await;
        if result.is_ok() {
            self.registered.store(false, Ordering::Relaxed);
        }
        result
    }

    /// Runs the configured pre-registration health check.
    ///
    /// # Errors
    /// Propagates the check's error.
    pub(crate) async fn check_registration(&self) -> Result<()> {
        match &self.options.register_check {
            Some(check) => check().await,
            None => Ok(()),
        }
    }

    fn register_options(&self) -> registry::RegisterOptions {
        registry::RegisterOptions {
            ttl: self.options.register_ttl.as_secs(),
            ..Default::default()
        }
    }

    pub(crate) fn start_renewal(&self) {
        let interval = self.options.register_interval;
        if interval.is_zero() {
            return;
        }
        let token = self.cancel.lock().clone();
        let mut renewal = self.renewal.lock();
        if renewal.is_some() {
            return;
        }
        let options = Arc::clone(&self.options);
        let handlers = Arc::clone(&self.handlers);
        let stream_handlers = Arc::clone(&self.stream_handlers);
        let subscribers = Arc::clone(&self.subscriber_endpoints);
        let bound = Arc::clone(&self.bound);
        let registered = Arc::clone(&self.registered);
        *renewal = Some(tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        _ = ticker.tick() => {
                            if let Some(check) = &options.register_check
                                && let Err(err) = check().await
                            {
                                tracing::warn!(error = %err, "register check failed");
                                if !registered.load(Ordering::Relaxed) {
                                    continue;
                                }
                                let record = build_service_record(
                                    &options,
                                    *bound.read(),
                                    &handlers,
                                    &stream_handlers,
                                    &subscribers,
                                );
                                match options.registry.deregister(record).await {
                                    Ok(()) => registered.store(false, Ordering::Relaxed),
                                    Err(err) => tracing::warn!(error = %err, "deregister after failed register check failed"),
                                }
                                // Go's registrar falls through and registers
                                // again on the same tick after deregistering.
                            }
                            let record = build_service_record(
                                &options,
                                *bound.read(),
                                &handlers,
                                &stream_handlers,
                                &subscribers,
                            );
                            let renew = registry::RegisterOptions {
                                ttl: options.register_ttl.as_secs(),
                                ..Default::default()
                            };
                            match options.registry.register(record, renew).await {
                                Ok(()) => registered.store(true, Ordering::Relaxed),
                                Err(err) => tracing::warn!(error = %err, "registry renewal failed"),
                            }
                        }
                    }
                }
            },
            tracing::Span::current(),
        )));
    }
}

fn build_service_record(
    options: &Options,
    bound: Option<SocketAddr>,
    handlers: &RwLock<BTreeMap<String, Arc<dyn Handler>>>,
    stream_handlers: &RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>,
    subscribers: &RwLock<BTreeMap<String, registry::Endpoint>>,
) -> registry::Service {
    let address = if options.advertise.is_empty() {
        bound.map(|addr| addr.to_string()).unwrap_or_default()
    } else {
        options.advertise.clone()
    };

    let mut endpoints: Vec<registry::Endpoint> = handlers
        .read()
        .values()
        .map(|handler| handler.registry_endpoint())
        .collect();
    endpoints.extend(
        stream_handlers
            .read()
            .keys()
            .map(|endpoint| registry::Endpoint {
                name: endpoint.clone(),
                metadata: BTreeMap::from([("stream".to_owned(), "true".to_owned())]),
                ..registry::Endpoint::default()
            }),
    );
    endpoints.extend(subscribers.read().values().cloned());
    endpoints.sort_by(|a, b| a.name.cmp(&b.name));

    let mut node_metadata = options.metadata.clone();
    node_metadata.insert("transport".to_owned(), options.transport.string());
    node_metadata.insert("server".to_owned(), "mucp".to_owned());
    // Go always has a broker and records its driver name; the HTTP broker is
    // the default when this server was built without one.
    node_metadata.insert(
        "broker".to_owned(),
        options
            .broker
            .as_ref()
            .map_or_else(|| "http".to_owned(), |b| b.string()),
    );
    node_metadata.insert("registry".to_owned(), options.registry.string());
    node_metadata.insert("protocol".to_owned(), "mucp".to_owned());

    registry::Service {
        name: options.name.clone(),
        version: options.version.clone(),
        metadata: BTreeMap::new(),
        endpoints,
        nodes: vec![registry::Node {
            id: options.id.clone(),
            address,
            metadata: node_metadata,
        }],
    }
}

#[tracing::instrument(
    name = "rpc.server.socket",
    skip(socket, handlers, stream_handlers, options, trace),
    fields(micro.service = %options.name, micro.node = %options.id)
)]
async fn serve_socket(
    mut socket: Box<dyn Socket>,
    handlers: Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    stream_handlers: Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    service: String,
    options: Arc<Options>,
    cancel: CancellationToken,
    trace: Arc<dyn TraceStore>,
) {
    let local = socket.local();
    let remote = socket.remote();
    let mut first = None;
    loop {
        let frame = if let Some(frame) = first.take() {
            frame
        } else {
            tokio::select! {
                _ = cancel.cancelled() => break,
                frame = socket.recv() => frame,
            }
        };
        let frame = match frame {
            Ok(frame) => frame,
            Err(err) => {
                tracing::debug!(error = %err, "socket closed");
                break;
            }
        };

        if request_header(&frame, "Micro-Stream").is_some() {
            serve_stream(socket, stream_handlers, service, frame, local, remote).await;
            return;
        }

        let close_after = request_header(&frame, "Connection")
            .is_some_and(|value| value.eq_ignore_ascii_case("close"));
        let mut response = dispatch(
            &handlers,
            &service,
            &options,
            frame,
            local.as_deref(),
            remote.as_deref(),
            trace.as_ref(),
        )
        .await;
        if close_after {
            response.header_set("Connection", "close");
        }
        if let Err(err) = socket.send(response).await {
            tracing::debug!(error = %err, "failed to write response");
            break;
        }
        if close_after {
            break;
        }
    }
    let _ = socket.close().await;
}

async fn serve_stream(
    mut socket: Box<dyn Socket>,
    stream_handlers: Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    service: String,
    frame: Frame,
    local: Option<String>,
    remote: Option<String>,
) {
    let endpoint = request_header(&frame, "Micro-Endpoint")
        .or_else(|| request_header(&frame, "Micro-Method"))
        .unwrap_or_default()
        .to_owned();
    let request_id = request_header(&frame, "Micro-Id")
        .unwrap_or_default()
        .to_owned();
    let stream_id = request_header(&frame, "Micro-Stream")
        .unwrap_or(&request_id)
        .to_owned();
    let context = context_from_frame(&frame, &request_id, local.as_deref(), remote.as_deref());
    let content_type = frame
        .header_get("Content-Type")
        .unwrap_or(CONTENT_TYPE_PROTO)
        .to_owned();

    let handler = stream_handlers.read().get(&endpoint).cloned();
    let Some(handler) = handler else {
        let error = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        let mut response = error_frame(&request_id, &endpoint, error);
        set_response_header(&mut response, "Micro-Service", &service);
        set_response_header(&mut response, "Micro-Stream", &stream_id);
        let _ = socket.send(response).await;
        let _ = socket.close().await;
        return;
    };

    let mut stream = Stream {
        socket,
        request: Some(frame),
        context,
        service,
        endpoint,
        id: stream_id,
        content_type,
        closed: false,
        peer_closed: false,
    };
    let result = handler.handle(&mut stream).await;
    if let Err(err) = result {
        tracing::warn!(
            micro.service = %stream.service,
            micro.endpoint = %stream.endpoint,
            micro.id = %stream.id,
            code = err.code,
            detail = %err.detail,
            "stream handler failed"
        );
        if stream.finish(Some(err)).await.is_err() {
            tracing::debug!("failed to write terminal stream error");
        }
    } else if stream.finish(None).await.is_err() {
        tracing::debug!("failed to write stream EOS");
    }
}

fn request_header<'a>(frame: &'a Frame, name: &str) -> Option<&'a str> {
    frame
        .header_get(name)
        .or_else(|| frame.header_get(&format!("X-{name}")))
}

fn set_response_header(frame: &mut Frame, name: &str, value: &str) {
    if value.is_empty() {
        return;
    }
    frame.header_set(name, value);
    frame.header_set(format!("X-{name}"), value);
}

fn context_from_frame(
    frame: &Frame,
    request_id: &str,
    local: Option<&str>,
    remote: Option<&str>,
) -> Context {
    let mut metadata = Metadata::new();
    for (key, value) in &frame.header {
        if key.eq_ignore_ascii_case("host") {
            continue;
        }
        metadata.set(key, value);
    }
    metadata.set("Local", local.unwrap_or_default());
    metadata.set("Remote", remote.unwrap_or_default());
    #[cfg(feature = "otel")]
    if metadata.get("Micro-Trace-Id").is_none()
        && metadata.get("Micro-Span-Id").is_none()
        && let Some((trace, span, _)) = crate::otel::extract(&metadata)
    {
        metadata.set("Micro-Trace-Id", trace);
        metadata.set("Micro-Span-Id", span);
    }
    let mut context = Context::new(request_id.to_owned()).with_metadata(metadata);
    if let Some(raw) = frame.header_get("Timeout")
        && let Ok(nanos) = raw.trim().parse::<u64>()
        && nanos > 0
    {
        context.set_deadline(Duration::from_nanos(nanos));
    }
    context
}

#[tracing::instrument(
    name = "rpc.server.dispatch",
    skip(handlers, options, frame, local, remote, trace_store),
    fields(
        micro.service = %service,
        micro.endpoint = %request_header(&frame, "Micro-Endpoint")
            .or_else(|| request_header(&frame, "Micro-Method"))
            .unwrap_or_default(),
        micro.id = %request_header(&frame, "Micro-Id").unwrap_or_default(),
        micro.traceparent = %frame.header_get("traceparent").unwrap_or_default()
    )
)]
async fn dispatch(
    handlers: &RwLock<BTreeMap<String, Arc<dyn Handler>>>,
    service: &str,
    options: &Options,
    frame: Frame,
    local: Option<&str>,
    remote: Option<&str>,
    trace_store: &dyn TraceStore,
) -> Frame {
    let endpoint = request_header(&frame, "Micro-Endpoint")
        .or_else(|| request_header(&frame, "Micro-Method"))
        .unwrap_or_default()
        .to_owned();
    let request_id = request_header(&frame, "Micro-Id")
        .unwrap_or_default()
        .to_owned();

    let handler = handlers.read().get(&endpoint).cloned();
    let Some(handler) = handler else {
        let err = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        return error_frame(&request_id, &endpoint, err);
    };

    let mut ctx = context_from_frame(&frame, &request_id, local, remote);
    let trace = crate::trace::TraceStart::inbound(
        request_header(&frame, "Micro-Trace-Id").or_else(|| ctx.value("Micro-Trace-Id")),
        request_header(&frame, "Micro-Span-Id").or_else(|| ctx.value("Micro-Span-Id")),
        request_header(&frame, "Micro-Id"),
        service,
        &endpoint,
    );
    if let Some(trace) = &trace {
        trace.apply(&mut ctx);
    }

    let span = tracing::info_span!(
        "rpc.call",
        micro.service = %service,
        micro.endpoint = %endpoint,
        micro.id = %request_id,
        micro.codec = %frame.header_get("Content-Type").unwrap_or(CONTENT_TYPE_PROTO),
    );
    #[cfg(feature = "otel")]
    if let Some(parent) = crate::otel::extract_context(ctx.metadata()) {
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        let _ = span.set_parent(parent);
    }

    let result = {
        use tracing::Instrument as _;
        handler
            .handle(ctx, frame.body.clone())
            .instrument(span)
            .await
    };

    if let Some(trace) = trace {
        trace_store.record(trace.finish(result.as_ref().err()));
    }

    let mut response = Frame::default();
    set_response_header(&mut response, "Micro-Id", &request_id);
    set_response_header(&mut response, "Micro-Service", service);
    set_response_header(&mut response, "Micro-Endpoint", &endpoint);
    set_response_header(&mut response, "Micro-Method", &endpoint);

    match result {
        Ok(body) => {
            response.body = body;
            if !response.body.is_empty() {
                let content_type = frame
                    .header_get("Content-Type")
                    .unwrap_or(CONTENT_TYPE_PROTO);
                response.header_set("Content-Type", content_type);
            }
        }
        Err(err) => {
            tracing::warn!(
                micro.service = %service,
                micro.endpoint = %endpoint,
                micro.id = %request_id,
                code = err.code,
                detail = %err.detail,
                "handler failed"
            );
            set_response_header(&mut response, "Micro-Error", &err.to_json());
        }
    }

    let _ = options;
    response
}

fn error_frame(request_id: &str, endpoint: &str, err: Error) -> Frame {
    let mut frame = Frame::default();
    set_response_header(&mut frame, "Micro-Id", request_id);
    set_response_header(&mut frame, "Micro-Endpoint", endpoint);
    set_response_header(&mut frame, "Micro-Method", endpoint);
    set_response_header(&mut frame, "Micro-Error", &err.to_json());
    frame
}

/// Encodes a JSON body for built-in handlers.
///
/// # Errors
/// Propagates serialisation failures.
pub fn json_response<T: serde::Serialize>(value: &T) -> Result<Bytes> {
    codec::json::encode(value)
}

/// Unused transport import guard: keeps `transport::Message` reachable for
/// plugins that build frames directly.
#[must_use]
pub fn frame_for(endpoint: &str, body: Bytes) -> Frame {
    let mut frame = Frame::default();
    set_response_header(&mut frame, "Micro-Endpoint", endpoint);
    set_response_header(&mut frame, "Micro-Method", endpoint);
    frame.body = body;
    frame
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize};

    use super::*;
    use crate::{registry::memory::MemoryRegistry, transport::memory::MemoryTransport};

    async fn echo_server() -> (Arc<Server>, MemoryRegistry, MemoryTransport) {
        let registry = MemoryRegistry::new();
        let transport = MemoryTransport::new();
        let options = Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::new(transport.clone()),
            registry: Arc::new(registry.clone()),
            ..Options::new("echo")
        };
        let server = Arc::new(Server::new(options));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handle");
        server.start().await.expect("start");
        (server, registry, transport)
    }

    struct EmptyStream;

    #[async_trait]
    impl StreamHandler for EmptyStream {
        fn endpoint(&self) -> &str {
            "Empty.Stream"
        }

        async fn handle(&self, _stream: &mut Stream) -> Result<()> {
            Ok(())
        }
    }

    struct RecordingRegistry {
        inner: MemoryRegistry,
        registers: Arc<AtomicUsize>,
        deregisters: Arc<AtomicUsize>,
        ttl: Arc<AtomicU64>,
        failures: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl crate::registry::Registry for RecordingRegistry {
        async fn init(&self) -> Result<()> {
            self.inner.init().await
        }

        async fn register(
            &self,
            service: crate::registry::Service,
            opts: crate::registry::RegisterOptions,
        ) -> Result<()> {
            self.registers.fetch_add(1, Ordering::SeqCst);
            self.ttl.store(opts.ttl, Ordering::SeqCst);
            if self.failures.load(Ordering::SeqCst) > 0 {
                self.failures.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::service_unavailable("test", "registration failed"));
            }
            self.inner.register(service, opts).await
        }

        async fn deregister(&self, service: crate::registry::Service) -> Result<()> {
            self.deregisters.fetch_add(1, Ordering::SeqCst);
            self.inner.deregister(service).await
        }

        async fn get_service(&self, name: &str) -> Result<crate::registry::Service> {
            self.inner.get_service(name).await
        }

        async fn list_services(&self) -> Result<Vec<crate::registry::Service>> {
            self.inner.list_services().await
        }

        async fn watch(
            &self,
            opts: crate::registry::WatchOptions,
        ) -> Result<Box<dyn crate::registry::Watcher>> {
            self.inner.watch(opts).await
        }

        fn string(&self) -> String {
            "recording".to_owned()
        }
    }

    #[tokio::test]
    async fn routes_requests_to_handlers() {
        let (server, _, transport) = echo_server().await;
        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");

        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "1");
        frame.body = Bytes::from_static(b"hello");
        client.send(frame).await.expect("send");

        let response = client.recv().await.expect("recv");
        assert_eq!(response.body, Bytes::from_static(b"hello"));
        assert_eq!(response.header_get("Micro-Id"), Some("1"));
        assert_eq!(response.header_get("X-Micro-Id"), Some("1"));
        assert_eq!(response.header_get("Micro-Service"), Some("echo"));
        assert_eq!(response.header_get("X-Micro-Service"), Some("echo"));
        assert_eq!(response.header_get("Micro-Endpoint"), Some("Echo.Call"));
        assert_eq!(response.header_get("X-Micro-Endpoint"), Some("Echo.Call"));
        assert_eq!(response.header_get("Micro-Method"), Some("Echo.Call"));
        assert_eq!(response.header_get("X-Micro-Method"), Some("Echo.Call"));
        assert!(response.header_get("Micro-Error").is_none());

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn legacy_x_micro_headers_route_requests() {
        let (server, _, transport) = echo_server().await;
        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");

        let mut frame = Frame::default();
        frame.header_set("X-Micro-Endpoint", "Echo.Call");
        frame.header_set("X-Micro-Id", "legacy-1");
        frame.body = Bytes::from_static(b"hello");
        client.send(frame).await.expect("send");

        let response = client.recv().await.expect("recv");
        assert_eq!(response.body, Bytes::from_static(b"hello"));
        assert_eq!(response.header_get("Micro-Id"), Some("legacy-1"));
        assert_eq!(response.header_get("X-Micro-Id"), Some("legacy-1"));
        assert_eq!(response.header_get("Micro-Method"), Some("Echo.Call"));
        assert_eq!(response.header_get("X-Micro-Method"), Some("Echo.Call"));

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn connection_close_header_closes_the_socket() {
        let (server, _, transport) = echo_server().await;
        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");

        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "close-1");
        frame.header_set("Connection", "close");
        frame.body = Bytes::from_static(b"hello");
        client.send(frame).await.expect("send");

        let response = client.recv().await.expect("recv");
        assert_eq!(response.body, Bytes::from_static(b"hello"));
        assert_eq!(response.header_get("Connection"), Some("close"));
        assert!(client.recv().await.is_err());

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn unknown_endpoint_returns_structured_error() {
        let (server, _, transport) = echo_server().await;
        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");

        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Nope.Call");
        client.send(frame).await.expect("send");

        let response = client.recv().await.expect("recv");
        assert_eq!(response.header_get("Micro-Endpoint"), Some("Nope.Call"));
        assert_eq!(response.header_get("X-Micro-Endpoint"), Some("Nope.Call"));
        assert_eq!(response.header_get("Micro-Method"), Some("Nope.Call"));
        assert_eq!(response.header_get("X-Micro-Method"), Some("Nope.Call"));
        assert!(response.header_get("X-Micro-Error").is_some());
        let error = Error::parse(response.header_get("Micro-Error").expect("error header"));
        assert_eq!(error.code, 404);

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn context_includes_routing_headers_and_addresses() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..Options::new("context")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Context",
                |ctx, _body| async move {
                    codec::json::encode(&serde_json::json!({
                        "id": ctx.value("Micro-Id"),
                        "service": ctx.value("Micro-Service"),
                        "auth": ctx.value("Micro-Auth"),
                        "local": ctx.value("Local"),
                        "remote": ctx.value("Remote"),
                    }))
                },
            )))
            .expect("handler");
        server.start().await.expect("start");
        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");

        let mut frame = Frame::default();
        frame.header_set("Micro-Id", "ctx-1");
        frame.header_set("Micro-Service", "echo");
        frame.header_set("Micro-Auth", "secret");
        frame.header_set("Micro-Endpoint", "Echo.Context");
        client.send(frame).await.expect("send");

        let response = client.recv().await.expect("recv");
        let context: serde_json::Value = codec::json::decode(&response.body).expect("decode");
        assert_eq!(context["id"], "ctx-1");
        assert_eq!(context["service"], "echo");
        assert_eq!(context["auth"], "secret");
        assert!(
            context["local"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
        );
        assert!(
            context["remote"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
        );

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn registers_debug_endpoints() {
        let (server, registry, _) = echo_server().await;
        server
            .handle_stream(Arc::new(EmptyStream))
            .expect("stream handler");
        server.register().await.expect("register");
        let record = registry.get_service("echo").await.expect("service");
        let names: Vec<_> = record.endpoints.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"Debug.Health"));
        assert!(names.contains(&"Debug.Stats"));
        assert!(names.contains(&"Debug.Trace"));
        assert!(names.contains(&"Echo.Call"));
        assert!(names.contains(&"Empty.Stream"));
        let stream = record
            .endpoints
            .iter()
            .find(|endpoint| endpoint.name == "Empty.Stream")
            .expect("stream endpoint");
        assert_eq!(
            stream.metadata.get("stream").map(String::as_str),
            Some("true")
        );
        assert!(record.metadata.is_empty());
        assert_eq!(record.nodes[0].metadata["server"], "mucp");
        assert_eq!(record.nodes[0].metadata["broker"], "http");
        assert_eq!(record.nodes[0].metadata["registry"], "memory");
        assert_eq!(record.nodes[0].metadata["protocol"], "mucp");
        server.stop().await.expect("stop");
    }

    #[test]
    fn service_metadata_is_advertised_on_the_node() {
        let mut options = Options::new("meta");
        options
            .metadata
            .insert("region".to_owned(), "eu".to_owned());
        let server = Server::new(options);
        let record = server.service_record();
        assert!(record.metadata.is_empty());
        assert_eq!(record.nodes[0].metadata["region"], "eu");
        assert_eq!(record.nodes[0].metadata["protocol"], "mucp");
        assert_eq!(record.nodes[0].metadata["registry"], "memory");
    }

    #[tokio::test]
    async fn renews_registration_with_go_interval_and_ttl() {
        let registers = Arc::new(AtomicUsize::new(0));
        let ttl = Arc::new(AtomicU64::new(0));
        let registry = Arc::new(RecordingRegistry {
            inner: MemoryRegistry::new(),
            registers: Arc::clone(&registers),
            deregisters: Arc::new(AtomicUsize::new(0)),
            ttl: Arc::clone(&ttl),
            failures: Arc::new(AtomicUsize::new(0)),
        });
        let server = Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::new(MemoryTransport::new()),
            registry: registry as Arc<dyn Registry>,
            register_interval: Duration::from_millis(20),
            register_ttl: Duration::from_secs(90),
            ..Options::new("renew")
        });
        server.start().await.expect("start");
        server.register().await.expect("register");
        assert_eq!(ttl.load(Ordering::SeqCst), 90);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(registers.load(Ordering::SeqCst) >= 2);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn retries_registration_like_go() {
        let registers = Arc::new(AtomicUsize::new(0));
        let ttl = Arc::new(AtomicU64::new(0));
        let failures = Arc::new(AtomicUsize::new(1));
        let registry = Arc::new(RecordingRegistry {
            inner: MemoryRegistry::new(),
            registers: Arc::clone(&registers),
            deregisters: Arc::new(AtomicUsize::new(0)),
            ttl: Arc::clone(&ttl),
            failures: Arc::clone(&failures),
        });
        let server = Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::new(MemoryTransport::new()),
            registry: registry as Arc<dyn Registry>,
            register_interval: Duration::ZERO,
            register_ttl: Duration::from_secs(90),
            ..Options::new("retry-register")
        });
        server.start().await.expect("start");
        server.register().await.expect("registration retry");
        assert_eq!(registers.load(Ordering::SeqCst), 2);
        assert_eq!(failures.load(Ordering::SeqCst), 0);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn register_check_deregisters_when_unhealthy() {
        let registers = Arc::new(AtomicUsize::new(0));
        let deregisters = Arc::new(AtomicUsize::new(0));
        let ttl = Arc::new(AtomicU64::new(0));
        let registry = Arc::new(RecordingRegistry {
            inner: MemoryRegistry::new(),
            registers: Arc::clone(&registers),
            deregisters: Arc::clone(&deregisters),
            ttl: Arc::clone(&ttl),
            failures: Arc::new(AtomicUsize::new(0)),
        });
        let check: RegisterCheck = Arc::new(|| {
            Box::pin(async { Err::<(), _>(Error::service_unavailable("test", "unhealthy")) })
        });
        let server = Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::new(MemoryTransport::new()),
            registry: registry as Arc<dyn Registry>,
            register_interval: Duration::from_millis(20),
            register_ttl: Duration::from_secs(90),
            register_check: Some(check),
            ..Options::new("check")
        });
        server.start().await.expect("start");
        server.register().await.expect("register");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(deregisters.load(Ordering::SeqCst) >= 1);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn inbound_trace_matches_go_tracer() {
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::new(MemoryRegistry::new()),
            ..Options::new("traced")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |ctx, _body| async move {
                    crate::codec::json::encode(&(
                        ctx.value("Micro-Trace-Id").unwrap_or_default().to_owned(),
                        ctx.value("Micro-Span-Id").unwrap_or_default().to_owned(),
                    ))
                },
            )))
            .expect("handler");
        server.start().await.expect("start");

        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "req-1");
        frame.header_set("Micro-Trace-Id", "server-inbound-trace");
        frame.header_set("Micro-Span-Id", "span-1");
        client.send(frame).await.expect("send");
        let response = client.recv().await.expect("recv");
        let (trace, span): (String, String) =
            crate::codec::json::decode(&response.body).expect("decode");
        assert_eq!(trace, "server-inbound-trace");
        assert_ne!(span, "span-1");
        assert!(!span.is_empty());

        let spans = server.trace_store().spans("server-inbound-trace");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "traced.Echo.Call");
        assert_eq!(spans[0].parent, "span-1");
        assert_eq!(spans[0].id, span);
        assert!(spans[0].metadata.is_empty());

        server.stop().await.expect("stop");
    }

    #[cfg(feature = "otel")]
    #[tokio::test]
    async fn traceparent_seeds_the_inbound_trace() {
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::new(MemoryRegistry::new()),
            ..Options::new("otel-traced")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");

        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "otel-request");
        frame.header_set(
            "traceparent",
            "00-11111111111111111111111111111111-1111111111111111-01",
        );
        client.send(frame).await.expect("send");
        let _ = client.recv().await.expect("recv");

        let spans = server
            .trace_store()
            .spans("11111111111111111111111111111111");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].parent, "1111111111111111");
        assert_eq!(spans[0].name, "otel-traced.Echo.Call");

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn failed_handlers_record_the_error_on_the_span() {
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::new(MemoryRegistry::new()),
            ..Options::new("failing")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, _body| async move { Err(Error::forbidden("test", "denied")) },
            )))
            .expect("handler");
        server.start().await.expect("start");

        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "req-2");
        frame.header_set("Micro-Trace-Id", "failed-handler-trace");
        frame.header_set("Micro-Span-Id", "failed-parent");
        client.send(frame).await.expect("send");
        let _ = client.recv().await.expect("recv");

        let spans = server.trace_store().spans("failed-handler-trace");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].parent, "failed-parent");
        let expected = Error::forbidden("test", "denied").to_json();
        assert_eq!(
            spans[0].metadata.get("error").map(String::as_str),
            Some(expected.as_str())
        );

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn debug_endpoints_are_not_traced() {
        let (server, _, transport) = echo_server().await;
        let mut client = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Debug.Stats");
        frame.header_set("Content-Type", crate::codec::CONTENT_TYPE_PROTO);
        client.send(frame).await.expect("send");
        let _ = client.recv().await.expect("recv");
        assert!(
            server
                .trace_store()
                .spans("")
                .iter()
                .all(|span| !span.name.ends_with("Debug.Stats"))
        );
        server.stop().await.expect("stop");
    }
}
