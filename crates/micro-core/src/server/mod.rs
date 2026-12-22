//! RPC server.
//!
//! The server owns the routing table (`endpoint -> Handler`), speaks the
//! transport protocol, mirrors `Micro-*` headers into a [`crate::Context`], and
//! registers itself with the [`crate::registry::Registry`].
//!
//! Handlers own their codec: they receive the raw request body and return the raw
//! response body. `#[micro::handler]` generates the `serde`/`prost` glue, which
//! keeps the kernel free of generics and the routing table object-safe.

use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Instant, SystemTime},
};

use parking_lot::{Mutex, RwLock};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    debug_log::DebugLogStore,
    errors::{Error, Result},
    registry,
    registry::registrar::Registrar,
    trace::TraceStore,
    transport::Listener,
};

pub mod wrapper;

pub use wrapper::{HandlerWrapper, WrappedHandler};

mod handler;
mod options;
mod registration;
mod router;
mod serve;
mod stream;

pub use handler::{EOS, Handler, HandlerFunc, HandlerFuture};
pub use options::{Options, RegisterCheck};
pub use router::{Router, RouterMessage, RouterRequest};
pub use serve::{frame_for, json_response};

use serve::{Routes, serve_socket};
pub use stream::{Stream, StreamHandler};

/// RPC server.
pub struct Server {
    options: Arc<Options>,
    router: Option<Arc<dyn Router>>,
    handlers: Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    stream_handlers: Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    subscriber_endpoints: Arc<RwLock<BTreeMap<String, registry::Endpoint>>>,
    listener: Mutex<Option<Box<dyn Listener>>>,
    bound: Arc<RwLock<Option<String>>>,
    running: AtomicBool,
    cancel: Mutex<CancellationToken>,
    accept: Mutex<Option<JoinHandle<()>>>,
    registrar: Registrar,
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
    /// Builds a server without installing `Debug.*` endpoints.
    ///
    /// [`crate::debug::register`] installs them; [`crate::service::Service`]
    /// does so as part of composition.
    #[must_use]
    pub fn new(mut options: Options) -> Self {
        if options.id.is_empty() {
            options.id = crate::util::unique_id("");
        }
        let options = Arc::new(options);
        let handlers = Arc::new(RwLock::new(BTreeMap::new()));
        let stream_handlers = Arc::new(RwLock::new(BTreeMap::new()));
        let subscriber_endpoints = Arc::new(RwLock::new(BTreeMap::new()));
        let bound = Arc::new(RwLock::new(None));
        let registrar = registration::registrar(
            &options,
            &bound,
            &handlers,
            &stream_handlers,
            &subscriber_endpoints,
        );
        let trace = Arc::clone(&options.trace);
        let debug_log = Arc::clone(&options.debug_log);
        Self {
            options,
            router: None,
            handlers,
            stream_handlers,
            subscriber_endpoints,
            listener: Mutex::new(None),
            bound,
            running: AtomicBool::new(false),
            cancel: Mutex::new(CancellationToken::new()),
            accept: Mutex::new(None),
            registrar,
            trace,
            debug_log,
            started: SystemTime::now(),
            uptime: Instant::now(),
        }
    }

    /// Configuration.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.options
    }

    /// Replaces unary and subscriber dispatch with `router`.
    ///
    /// Configure the router before sharing or starting the server. Streaming
    /// requests continue to use [`Server::handle_stream`].
    #[must_use]
    pub fn with_router(mut self, router: Arc<dyn Router>) -> Self {
        self.router = Some(router);
        self
    }

    pub(crate) fn router(&self) -> Option<&Arc<dyn Router>> {
        self.router.as_ref()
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

    /// Server id, matching Go's `Options.Id`; the registry node id is
    /// `<name>-<id>`.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.options.id
    }

    /// Address advertised to peers once started.
    ///
    /// A wildcard socket bind is replaced with a local interface IP, matching
    /// Go's `addr.Extract`; opaque transports expose their own address.
    #[must_use]
    pub fn address(&self) -> Option<String> {
        self.bound.read().clone()
    }

    /// Whether the accept loop is running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Whether this node is currently registered.
    #[must_use]
    pub fn is_registered(&self) -> bool {
        self.registrar.is_registered()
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
        // server's accept loop runs again.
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
        let bound = listener.address();
        let addr = listener
            .socket_addr()
            .map(advertised_address)
            .map_or_else(|| bound.clone(), |address| address.to_string());
        *self.bound.write() = Some(addr.clone());
        *self.listener.lock() = Some(listener);

        tracing::info!(address = %addr, bound = %bound, "server listening");

        let cancel = self.cancel.lock().clone();
        let routes = Routes {
            handlers: Arc::clone(&self.handlers),
            stream_handlers: Arc::clone(&self.stream_handlers),
            router: self.router.clone(),
        };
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
                                    let routes = routes.clone();
                                    let name = name.clone();
                                    let options = Arc::clone(&options);
                                    let token = cancel.clone();
                                    let trace = Arc::clone(&trace);
                                    tasks.spawn(async move {
                                        serve_socket(
                                            socket,
                                            routes,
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
        self.registrar.stop().await;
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
}

/// Replaces a wildcard bind address with a local interface IP, matching Go's
/// `addr.Extract`, so registry peers receive a dialable node address.
fn advertised_address(bound: SocketAddr) -> SocketAddr {
    if !bound.ip().is_unspecified() {
        return bound;
    }
    let ip = crate::util::local_ip()
        .filter(IpAddr::is_ipv4)
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    SocketAddr::new(ip, bound.port())
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicU64, AtomicUsize},
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;

    use super::*;
    use crate::{
        codec,
        registry::{Registry, memory::MemoryRegistry},
        transport::{Listener, Message as Frame, Socket, Transport, memory::MemoryTransport},
    };

    struct OpaqueTransport;

    #[async_trait]
    impl Transport for OpaqueTransport {
        async fn init(&self) -> Result<()> {
            Ok(())
        }

        async fn dial(&self, _address: &str) -> Result<Box<dyn Socket>> {
            Err(Error::not_found("test.transport", "no client socket"))
        }

        async fn listen(&self, _address: &str) -> Result<Box<dyn Listener>> {
            Ok(Box::new(OpaqueListener))
        }

        fn string(&self) -> String {
            "opaque".to_owned()
        }
    }

    struct OpaqueListener;

    #[async_trait]
    impl Listener for OpaqueListener {
        async fn accept(&mut self) -> Result<Box<dyn Socket>> {
            Err(Error::service_unavailable(
                "test.transport",
                "test listener stopped",
            ))
        }

        fn addr(&self) -> SocketAddr {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        }

        fn address(&self) -> String {
            "greeter.subject".to_owned()
        }

        fn socket_addr(&self) -> Option<SocketAddr> {
            None
        }

        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn opaque_listener_addresses_are_advertised_without_socket_rewriting() {
        let options = Options {
            transport: Arc::new(OpaqueTransport),
            ..Options::new("opaque")
        };
        let server = Server::new(options);
        server.start().await.expect("start");
        assert_eq!(server.address().as_deref(), Some("greeter.subject"));
        assert_eq!(server.service_record().nodes[0].address, "greeter.subject");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn wildcard_bind_advertises_a_dialable_address() {
        let server = Server::new(Options::new("wildcard"));
        server.start().await.expect("start");
        let address: SocketAddr = server
            .address()
            .expect("bound")
            .parse()
            .expect("socket address");
        assert!(!address.ip().is_unspecified());
        server.stop().await.expect("stop");
    }

    #[test]
    fn new_generates_a_bare_id_when_empty() {
        let mut options = Options::new("empty-id");
        options.id.clear();
        let server = Server::new(options);
        assert!(!server.id().is_empty());
        assert!(!server.id().starts_with("empty-id-"));
        let record = server.service_record();
        assert_eq!(record.nodes[0].id, format!("empty-id-{}", server.id()));
    }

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
        crate::debug::register(&server);
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handle");
        server.start().await.expect("start");
        (server, registry, transport)
    }

    struct EchoRouter {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl Router for EchoRouter {
        async fn serve_request(&self, request: RouterRequest) -> Result<Bytes> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from(format!(
                "routed:{}:{}:{}",
                request.context.id(),
                request.endpoint,
                String::from_utf8_lossy(&request.body)
            )))
        }

        async fn process_message(&self, message: RouterMessage) -> Result<()> {
            message.dispatch().await;
            Ok(())
        }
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
    async fn custom_router_replaces_unary_dispatch_and_keeps_handler_wrappers() {
        let transport = Arc::new(MemoryTransport::new());
        let router = Arc::new(EchoRouter {
            calls: AtomicUsize::new(0),
        });
        let wrapper: HandlerWrapper = Arc::new(|handler| {
            let endpoint = handler.endpoint().to_owned();
            Arc::new(HandlerFunc::new(endpoint, move |context, body| {
                let handler = Arc::clone(&handler);
                async move {
                    let body = handler.handle(context, body).await?;
                    Ok(Bytes::from(format!(
                        "wrapped:{}",
                        String::from_utf8_lossy(&body)
                    )))
                }
            }))
        });
        let server = Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::new(MemoryRegistry::new()),
            wrappers: vec![wrapper],
            ..Options::new("custom-router")
        })
        .with_router(Arc::clone(&router) as Arc<dyn Router>);
        server
            .handle(Arc::new(HandlerFunc::new(
                "Router.Call",
                |_context, _body| async move { Ok(Bytes::from_static(b"default")) },
            )))
            .expect("register fallback handler");
        server.start().await.expect("start");

        let mut socket = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut request = Frame::default();
        request.header_set("Micro-Id", "router-request");
        request.header_set("Micro-Endpoint", "Router.Call");
        request.body = Bytes::from_static(b"hello");
        socket.send(request).await.expect("send");

        let response = socket.recv().await.expect("receive");
        assert_eq!(
            response.body,
            Bytes::from_static(b"wrapped:routed:router-request:Router.Call:hello")
        );
        assert_eq!(router.calls.load(Ordering::SeqCst), 1);
        assert_eq!(response.header_get("Micro-Method"), Some("Router.Call"));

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

    #[test]
    fn server_new_does_not_install_debug_endpoints() {
        let server = Server::new(Options::new("bare"));
        assert!(server.handler("Debug.Health").is_none());
        assert!(server.handler("Debug.Stats").is_none());

        crate::debug::register(&server);
        assert!(server.handler("Debug.Health").is_some());
        assert!(server.handler("Debug.Stats").is_some());
        assert!(server.handler("Debug.Trace").is_some());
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
        options.registry = Arc::new(MemoryRegistry::new());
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
