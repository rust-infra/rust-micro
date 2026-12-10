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
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{
    broker::Broker,
    codec::{self, CONTENT_TYPE_JSON},
    context::Context,
    errors::{Error, Result},
    metadata::Metadata,
    registry::{self, Registry},
    transport::{Listener, Message as Frame, Socket, Transport},
};

pub mod wrapper;

pub use wrapper::{HandlerWrapper, WrappedHandler};

/// Result of a handler invocation.
pub type HandlerFuture = Pin<Box<dyn Future<Output = Result<Bytes>> + Send>>;

/// A routable endpoint.
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Endpoint name, `Struct.Method`.
    fn endpoint(&self) -> &str;
    /// Invokes the handler with the already-routed request body.
    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes>;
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
        }
    }
}

/// RPC server.
pub struct Server {
    options: Arc<Options>,
    handlers: Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    listener: Mutex<Option<Box<dyn Listener>>>,
    bound: RwLock<Option<SocketAddr>>,
    running: AtomicBool,
    cancel: Mutex<CancellationToken>,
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
        let server = Self {
            options: Arc::new(options),
            handlers: Arc::new(RwLock::new(BTreeMap::new())),
            listener: Mutex::new(None),
            bound: RwLock::new(None),
            running: AtomicBool::new(false),
            cancel: Mutex::new(CancellationToken::new()),
        };
        crate::debug::register(&server);
        server
    }

    /// Configuration.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.options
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

    /// Registered endpoints.
    #[must_use]
    pub fn endpoints(&self) -> Vec<String> {
        self.handlers.read().keys().cloned().collect()
    }

    /// A live snapshot function for the endpoint list, used by `Debug.Stats` so
    /// it reflects handlers added after construction.
    #[must_use]
    pub fn endpoints_source(&self) -> Arc<dyn Fn() -> Vec<String> + Send + Sync> {
        let handlers = Arc::clone(&self.handlers);
        Arc::new(move || handlers.read().keys().cloned().collect())
    }

    /// Looks up a handler by endpoint, for in-process invocations (`Debug`).
    #[must_use]
    pub fn handler(&self, endpoint: &str) -> Option<Arc<dyn Handler>> {
        self.handlers.read().get(endpoint).cloned()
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
        let listener = self
            .options
            .transport
            .listen(&self.options.address)
            .await
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.server",
                    format!("listen {}: {err}", self.options.address),
                )
            })?;
        let addr = listener.addr();
        *self.bound.write() = Some(addr);
        *self.listener.lock() = Some(listener);

        tracing::info!(address = %addr, "server listening");

        let cancel = self.cancel.lock().clone();
        let handlers = Arc::clone(&self.handlers);
        let name = self.options.name.clone();
        let options = Arc::clone(&self.options);
        let mut listener = self.listener.lock().take();

        tokio::spawn(async move {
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
                                let name = name.clone();
                                let options = Arc::clone(&options);
                                let token = cancel.clone();
                                tasks.spawn(async move {
                                    serve_socket(socket, handlers, name, options, token).await;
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
        });

        Ok(())
    }

    /// Stops accepting and closes the listener.
    ///
    /// # Errors
    /// Never fails today; kept fallible to match the Go signature.
    pub async fn stop(&self) -> Result<()> {
        self.running.store(false, Ordering::SeqCst);
        self.cancel.lock().cancel();
        let listener = self.listener.lock().take();
        if let Some(mut listener) = listener {
            listener.close().await?;
        }
        Ok(())
    }

    /// Builds the registry record for this server.
    #[must_use]
    pub fn service_record(&self) -> registry::Service {
        let address = self
            .options
            .advertise
            .is_empty()
            .then(|| self.address().unwrap_or_default())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| self.options.advertise.clone());

        let endpoints = self
            .handlers
            .read()
            .keys()
            .map(|endpoint| registry::Endpoint {
                name: endpoint.clone(),
                ..registry::Endpoint::default()
            })
            .collect();

        let mut metadata = self.options.metadata.clone();
        metadata.insert("transport".to_owned(), self.options.transport.string());
        metadata.insert("server".to_owned(), "rpc".to_owned());
        if let Some(broker) = &self.options.broker {
            metadata.insert("broker".to_owned(), broker.string());
        }

        registry::Service {
            name: self.options.name.clone(),
            version: self.options.version.clone(),
            metadata,
            endpoints,
            nodes: vec![registry::Node {
                id: self.options.id.clone(),
                address,
                metadata: BTreeMap::from([("protocol".to_owned(), "mucp".to_owned())]),
            }],
        }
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
        self.options
            .registry
            .register(record, registry::RegisterOptions::default())
            .await
    }

    /// Deregisters this server's node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn deregister(&self) -> Result<()> {
        self.options
            .registry
            .deregister(self.service_record())
            .await
    }
}

async fn serve_socket(
    mut socket: Box<dyn Socket>,
    handlers: Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    service: String,
    options: Arc<Options>,
    cancel: CancellationToken,
) {
    loop {
        let frame = tokio::select! {
            _ = cancel.cancelled() => break,
            frame = socket.recv() => frame,
        };
        let frame = match frame {
            Ok(frame) => frame,
            Err(err) => {
                tracing::debug!(error = %err, "socket closed");
                break;
            }
        };

        let response = dispatch(&handlers, &service, &options, frame).await;
        if let Err(err) = socket.send(response).await {
            tracing::debug!(error = %err, "failed to write response");
            break;
        }
    }
    let _ = socket.close().await;
}

async fn dispatch(
    handlers: &RwLock<BTreeMap<String, Arc<dyn Handler>>>,
    service: &str,
    options: &Options,
    frame: Frame,
) -> Frame {
    let endpoint = frame
        .header_get("Micro-Endpoint")
        .or_else(|| frame.header_get("Micro-Method"))
        .unwrap_or_default()
        .to_owned();
    let request_id = frame
        .header_get("Micro-Id")
        .map_or_else(|| crate::util::unique_id(""), ToOwned::to_owned);

    let handler = handlers.read().get(&endpoint).cloned();
    let Some(handler) = handler else {
        let err = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        return error_frame(&request_id, err);
    };

    let mut metadata = Metadata::new();
    for (key, value) in &frame.header {
        let lower = key.to_ascii_lowercase();
        if lower.starts_with("micro-") || lower == "content-type" || lower == "host" {
            continue;
        }
        metadata.set(key, value);
    }
    let ctx = Context::new(request_id.clone()).with_metadata(metadata);

    let span = tracing::info_span!(
        "rpc.call",
        micro.service = %service,
        micro.endpoint = %endpoint,
        micro.id = %request_id,
        micro.codec = %frame.header_get("Content-Type").unwrap_or(CONTENT_TYPE_JSON),
    );

    let result = {
        use tracing::Instrument as _;
        handler
            .handle(ctx, frame.body.clone())
            .instrument(span)
            .await
    };

    let mut response = Frame::default();
    response.header_set("Micro-Id", &request_id);
    response.header_set("Micro-Service", service);
    response.header_set("Micro-Endpoint", &endpoint);

    match result {
        Ok(body) => {
            response.body = body;
            if let Some(content_type) = frame.header_get("Content-Type") {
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
            response.header_set("Micro-Error", err.to_json());
            response.header_set("Content-Type", CONTENT_TYPE_JSON);
        }
    }

    let _ = options;
    response
}

fn error_frame(request_id: &str, err: Error) -> Frame {
    let mut frame = Frame::default();
    frame.header_set("Micro-Id", request_id);
    frame.header_set("Micro-Error", err.to_json());
    frame.header_set("Content-Type", CONTENT_TYPE_JSON);
    frame.body = Bytes::from(err.to_json());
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
    frame.header_set("Micro-Endpoint", endpoint);
    frame.body = body;
    frame
}

#[cfg(test)]
mod tests {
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
        assert!(response.header_get("Micro-Error").is_none());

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
        let error = Error::parse(response.header_get("Micro-Error").expect("error header"));
        assert_eq!(error.code, 404);

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn registers_health_and_stats() {
        let (server, registry, _) = echo_server().await;
        server.register().await.expect("register");
        let record = registry.get_service("echo").await.expect("service");
        let names: Vec<_> = record.endpoints.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"Debug.Health"));
        assert!(names.contains(&"Debug.Stats"));
        assert!(names.contains(&"Echo.Call"));
        server.stop().await.expect("stop");
    }
}
