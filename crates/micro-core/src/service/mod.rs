//! The `Service` container and its builder.
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use micro_core::{server::HandlerFunc, service::Service};
//!
//! # async fn run() -> micro_core::Result<()> {
//! let service = Service::builder()
//!     .name("greeter")
//!     .handle(Arc::new(HandlerFunc::new(
//!         "Greeter.Hello",
//!         |_ctx, body| async move { Ok(body) },
//!     )))
//!     .build()?;
//!
//! service.run().await?;
//! # Ok(()) }
//! ```

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use serde::Serialize;

use crate::{
    broker::{Broker, SubscriberWrapper, WrappedBroker},
    client::{CallWrapper, Client, Options as ClientOptions, StreamWrapper},
    cmd::Config,
    debug_log::DebugLogStore,
    errors::{Error, Result},
    registry::Registry,
    selector::{RandomSelector, Selector},
    server::{
        Handler, HandlerWrapper, Options as ServerOptions, RegisterCheck, Router, RouterMessage,
        Server, StreamHandler,
    },
    trace::TraceStore,
    transport::Transport,
};

/// A service: one server, one client, one registry, one broker, one transport.
pub struct Service {
    id: String,
    name: String,
    version: String,
    metadata: BTreeMap<String, String>,
    server: Arc<Server>,
    client: Client,
    registry: Arc<dyn Registry>,
    broker: Option<Arc<dyn Broker>>,
    transport: Arc<dyn Transport>,
    started: AtomicBool,
    handle_signal: bool,
}

/// A modular-monolith group of services sharing one registry and broker.
pub struct Group {
    services: Vec<Service>,
    registry: Arc<dyn Registry>,
    broker: Option<Arc<dyn Broker>>,
}

impl std::fmt::Debug for Group {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Group")
            .field(
                "services",
                &self.services.iter().map(Service::name).collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl Group {
    /// Creates a group from pre-built services.
    ///
    /// # Errors
    /// Fails for an empty group, duplicate names, or services that do not share
    /// the same registry and broker.
    pub fn new(services: Vec<Service>) -> Result<Self> {
        let Some(first) = services.first() else {
            return Err(Error::bad_request(
                "go.micro.service",
                "group requires at least one service",
            ));
        };
        let registry = Arc::clone(&first.registry);
        let broker = first.broker.clone();
        let mut names = BTreeMap::new();
        for service in &services {
            if names.insert(service.name.clone(), ()).is_some() {
                return Err(Error::conflict(
                    "go.micro.service",
                    format!("duplicate service name {}", service.name),
                ));
            }
            if !Arc::ptr_eq(&registry, &service.registry) {
                return Err(Error::bad_request(
                    "go.micro.service",
                    format!("service {} uses a different registry", service.name),
                ));
            }
            let shares_broker = match (&broker, &service.broker) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            };
            if !shares_broker {
                return Err(Error::bad_request(
                    "go.micro.service",
                    format!("service {} uses a different broker", service.name),
                ));
            }
        }
        Ok(Self {
            services,
            registry,
            broker,
        })
    }

    /// Services in start/stop declaration order.
    #[must_use]
    pub fn services(&self) -> &[Service] {
        &self.services
    }

    /// Shared registry.
    #[must_use]
    pub fn registry(&self) -> &Arc<dyn Registry> {
        &self.registry
    }

    /// Shared broker.
    #[must_use]
    pub fn broker(&self) -> Option<&Arc<dyn Broker>> {
        self.broker.as_ref()
    }

    /// Starts every service or rolls back the ones already started.
    ///
    /// # Errors
    /// Returns the first startup failure after rolling back prior services.
    pub async fn start(&self) -> Result<()> {
        let mut started: Vec<&Service> = Vec::new();
        for service in &self.services {
            if let Err(err) = service.start().await {
                let _ = service.stop().await;
                for started_service in started.into_iter().rev() {
                    if let Err(rollback) = started_service.stop().await {
                        tracing::warn!(
                            micro.service = %started_service.name,
                            error = %rollback,
                            "group startup rollback failed"
                        );
                    }
                }
                return Err(err);
            }
            started.push(service);
        }
        Ok(())
    }

    /// Stops every service in reverse declaration order.
    ///
    /// # Errors
    /// Returns the first shutdown failure after attempting every service.
    pub async fn stop(&self) -> Result<()> {
        let mut first_error = None;
        for service in self.services.iter().rev() {
            if let Err(err) = service.stop().await
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Runs until shutdown, then stops every service in reverse order.
    ///
    /// # Errors
    /// Propagates startup or shutdown failures.
    pub async fn run(&self) -> Result<()> {
        self.run_until(std::future::pending()).await
    }

    /// Runs until `shutdown` resolves or a termination signal arrives, then
    /// stops every service in reverse order.
    ///
    /// This is the Rust equivalent of Go's service context shutdown.
    ///
    /// # Errors
    /// Propagates startup or shutdown failures.
    pub async fn run_until<F>(&self, shutdown: F) -> Result<()>
    where
        F: std::future::Future<Output = ()>,
    {
        self.start().await?;
        tokio::select! {
            _ = shutdown => {}
            _ = wait_for_shutdown() => {}
        }
        self.stop().await
    }
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Service")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Service {
    /// Starts a builder.
    #[must_use]
    pub fn builder() -> Builder {
        Builder::default()
    }

    /// Service name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Service version.
    #[must_use]
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Service id, matching Go's `Options.Id`.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Service metadata.
    #[must_use]
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    /// Server handle.
    #[must_use]
    pub fn server(&self) -> &Arc<Server> {
        &self.server
    }

    /// Client handle.
    #[must_use]
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Registry handle.
    #[must_use]
    pub fn registry(&self) -> &Arc<dyn Registry> {
        &self.registry
    }

    /// Broker handle, when configured.
    #[must_use]
    pub fn broker(&self) -> Option<&Arc<dyn Broker>> {
        self.broker.as_ref()
    }

    /// Transport handle.
    #[must_use]
    pub fn transport(&self) -> &Arc<dyn Transport> {
        &self.transport
    }

    /// Adds a handler after construction.
    ///
    /// # Errors
    /// Fails when the endpoint is empty or duplicated.
    pub fn handle(&self, handler: Arc<dyn Handler>) -> Result<()> {
        self.server.handle(handler)
    }

    /// Adds a bidirectional stream handler.
    ///
    /// # Errors
    /// Fails when the endpoint is empty or duplicated.
    pub fn handle_stream(&self, handler: Arc<dyn StreamHandler>) -> Result<()> {
        self.server.handle_stream(handler)
    }

    /// Subscribes to a broker topic and advertises the subscriber endpoint.
    ///
    /// # Errors
    /// Fails when no broker is configured or the broker rejects the subscription.
    pub async fn subscribe(
        &self,
        topic: &str,
        handler: crate::broker::Handler,
    ) -> Result<Box<dyn crate::broker::Subscriber>> {
        let broker = self
            .broker
            .as_ref()
            .ok_or_else(|| Error::bad_request("go.micro.service", "service has no broker"))?;
        let handler = if let Some(router) = self.server.router().cloned() {
            let fallback = handler;
            let subscriber = topic.to_owned();
            crate::broker::handler(move |event| {
                let router = Arc::clone(&router);
                let fallback = Arc::clone(&fallback);
                let subscriber = subscriber.clone();
                async move {
                    if let Err(error) = router
                        .process_message(RouterMessage::new(subscriber, event, fallback))
                        .await
                    {
                        tracing::warn!(error = %error, "router failed to process broker message");
                    }
                }
            })
        } else {
            handler
        };
        let subscriber = broker.subscribe(topic, handler).await?;
        self.server.advertise_subscriber(topic);
        Ok(subscriber)
    }

    /// Publishes a raw event through the service broker.
    ///
    /// Copies the context metadata and sets Go's `Content-Type`,
    /// `Micro-Topic`, and `Micro-Id` headers.
    ///
    /// # Errors
    /// Fails when no broker is configured or the broker rejects the publish.
    pub async fn publish_raw(
        &self,
        context: &crate::context::Context,
        topic: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<()> {
        self.client
            .publish_raw(context, topic, body, content_type)
            .await
    }

    /// Publishes a JSON event through the service broker.
    ///
    /// # Errors
    /// Fails on encoding, a missing broker, or a broker publish error.
    pub async fn publish<T: Serialize + Sync>(
        &self,
        context: &crate::context::Context,
        topic: &str,
        payload: &T,
    ) -> Result<()> {
        let body = crate::codec::json::encode(payload)?;
        self.publish_raw(context, topic, body, crate::codec::CONTENT_TYPE_JSON)
            .await
    }

    /// Starts the service using go-micro's lifecycle order.
    ///
    /// Listens on the transport, connects the broker, runs the registration
    /// check, then registers. A failed initial check or registration is logged
    /// and retried by the renewal loop, matching Go's `rpcServer.Start`. Bind
    /// or broker connection failures roll back the partial startup.
    ///
    /// # Errors
    /// Propagates bind or broker connection failures.
    pub async fn start(&self) -> Result<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        let mut broker_connected = false;
        let startup: Result<()> = async {
            self.server.start().await?;
            if let Some(broker) = &self.broker {
                broker.connect().await?;
                broker_connected = true;
            }
            Ok(())
        }
        .await;

        if let Err(err) = startup {
            self.started.store(false, Ordering::SeqCst);
            if let Err(rollback) = self.server.stop().await {
                tracing::warn!(error = %rollback, "server startup rollback failed");
            }
            if broker_connected
                && let Some(broker) = &self.broker
                && let Err(rollback) = broker.disconnect().await
            {
                tracing::warn!(error = %rollback, "broker startup rollback failed");
            }
            return Err(err);
        }

        match self.server.check_registration().await {
            Ok(()) => {
                if let Err(err) = self.server.register().await {
                    tracing::warn!(error = %err, "initial registration failed");
                }
            }
            Err(err) => tracing::warn!(error = %err, "initial register check failed"),
        }
        self.server.start_renewal();
        Ok(())
    }

    /// Deregisters, stops the server, then disconnects the broker.
    ///
    /// Safe to call more than once.
    ///
    /// # Errors
    /// Propagates a listener close failure.
    pub async fn stop(&self) -> Result<()> {
        if !self.started.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        if self.server.is_registered()
            && let Err(err) = self.server.deregister().await
        {
            tracing::warn!(error = %err, "deregister failed");
        }
        let stopped = self.server.stop().await;
        if let Some(broker) = &self.broker
            && let Err(err) = broker.disconnect().await
        {
            tracing::warn!(error = %err, "broker disconnect failed");
        }
        stopped
    }

    /// Runs until `SIGINT`/`SIGTERM`/`SIGQUIT`, then shuts down gracefully.
    ///
    /// # Errors
    /// Propagates startup failures.
    pub async fn run(&self) -> Result<()> {
        self.run_until(std::future::pending()).await
    }

    /// Runs until `shutdown` resolves or, when signal handling is enabled, a
    /// termination signal arrives.
    ///
    /// Set [`Builder::handle_signal`] to `false` to control shutdown entirely
    /// through `shutdown`, matching Go's `service.HandleSignal(false)` plus
    /// `context.Done()`.
    ///
    /// # Errors
    /// Propagates startup or shutdown failures.
    pub async fn run_until<F>(&self, shutdown: F) -> Result<()>
    where
        F: std::future::Future<Output = ()>,
    {
        self.start().await?;
        tracing::info!(
            micro.service = %self.name,
            micro.version = %self.version,
            micro.node = %self.server.address().unwrap_or_default(),
            "service started"
        );

        tokio::select! {
            _ = shutdown => {}
            _ = wait_for_shutdown(), if self.handle_signal => {}
        }
        tracing::info!(micro.service = %self.name, "shutting down");
        self.stop().await
    }
}

#[cfg(unix)]
async fn wait_for_shutdown() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = match signal(SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(err) => {
            tracing::warn!(error = %err, "cannot listen for SIGTERM, falling back to Ctrl-C");
            let _ = tokio::signal::ctrl_c().await;
            return;
        }
    };
    let mut quit = match signal(SignalKind::quit()) {
        Ok(signal) => Some(signal),
        Err(err) => {
            tracing::warn!(error = %err, "cannot listen for SIGQUIT");
            None
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
        _ = async {
            match quit.as_mut() {
                Some(signal) => {
                    signal.recv().await;
                }
                None => std::future::pending::<()>().await,
            }
        } => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

/// Fluent builder.
pub struct Builder {
    name: String,
    version: String,
    id: String,
    metadata: BTreeMap<String, String>,
    registry: Option<Arc<dyn Registry>>,
    broker: Option<Arc<dyn Broker>>,
    transport: Option<Arc<dyn Transport>>,
    selector: Option<Arc<dyn Selector>>,
    handlers: Vec<Arc<dyn Handler>>,
    stream_handlers: Vec<Arc<dyn StreamHandler>>,
    wrappers: Vec<HandlerWrapper>,
    config: Option<Config>,
    client_options: ClientOptions,
    client_options_explicit: bool,
    call_wrappers: Vec<CallWrapper>,
    stream_wrappers: Vec<StreamWrapper>,
    subscriber_wrappers: Vec<SubscriberWrapper>,
    router: Option<Arc<dyn Router>>,
    register_ttl: Option<Duration>,
    register_interval: Option<Duration>,
    register_check: Option<RegisterCheck>,
    trace: Option<Arc<dyn TraceStore>>,
    debug_log: Option<Arc<dyn DebugLogStore>>,
    handle_signal: bool,
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            name: String::new(),
            version: "latest".to_owned(),
            id: String::new(),
            metadata: BTreeMap::new(),
            registry: None,
            broker: None,
            transport: None,
            selector: None,
            handlers: Vec::new(),
            stream_handlers: Vec::new(),
            wrappers: Vec::new(),
            config: None,
            client_options: ClientOptions::default(),
            client_options_explicit: false,
            call_wrappers: Vec::new(),
            stream_wrappers: Vec::new(),
            subscriber_wrappers: Vec::new(),
            router: None,
            register_ttl: None,
            register_interval: None,
            register_check: None,
            trace: None,
            debug_log: None,
            handle_signal: true,
        }
    }
}

impl Builder {
    /// Service name (required).
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Service version.
    #[must_use]
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Node id.
    #[must_use]
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Adds service metadata.
    #[must_use]
    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// Overrides the registry.
    #[must_use]
    pub fn registry(mut self, registry: Arc<dyn Registry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Overrides the broker.
    #[must_use]
    pub fn broker(mut self, broker: Arc<dyn Broker>) -> Self {
        self.broker = Some(broker);
        self
    }

    /// Overrides the transport.
    #[must_use]
    pub fn transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Overrides the load balancer.
    #[must_use]
    pub fn selector(mut self, selector: Arc<dyn Selector>) -> Self {
        self.selector = Some(selector);
        self
    }

    /// Applies `MICRO_*` environment variables and CLI flags.
    #[must_use]
    pub fn from_config(mut self, config: Config) -> Self {
        if self.registry.is_none()
            && let Ok(registry) = config.build_registry()
        {
            self.registry = Some(registry);
        }
        if self.transport.is_none()
            && let Ok(transport) = config.build_transport()
        {
            self.transport = Some(transport);
        }
        self.metadata.extend(config.metadata.clone());
        self.register_ttl = Some(Duration::from_secs(config.register_ttl));
        self.register_interval = Some(Duration::from_secs(config.register_interval));
        self.config = Some(config);
        self
    }

    /// Adds a handler.
    #[must_use]
    pub fn handle(mut self, handler: Arc<dyn Handler>) -> Self {
        self.handlers.push(handler);
        self
    }

    /// Adds a bidirectional stream handler.
    #[must_use]
    pub fn handle_stream(mut self, handler: Arc<dyn StreamHandler>) -> Self {
        self.stream_handlers.push(handler);
        self
    }

    /// Adds a handler middleware.
    #[must_use]
    pub fn wrap_handler(mut self, wrapper: HandlerWrapper) -> Self {
        self.wrappers.push(wrapper);
        self
    }

    /// Registration TTL, matching Go's `RegisterTTL`.
    #[must_use]
    pub fn register_ttl(mut self, ttl: Duration) -> Self {
        self.register_ttl = Some(ttl);
        self
    }

    /// Re-registration interval, matching Go's `RegisterInterval`.
    #[must_use]
    pub fn register_interval(mut self, interval: Duration) -> Self {
        self.register_interval = Some(interval);
        self
    }

    /// Health check run before initial registration and on every renewal,
    /// matching Go's `RegisterCheck`.
    #[must_use]
    pub fn register_check(mut self, check: RegisterCheck) -> Self {
        self.register_check = Some(check);
        self
    }

    /// Overrides the trace store used by the server, client, and
    /// `Debug.Trace`.
    #[must_use]
    pub fn trace_store(mut self, trace: Arc<dyn TraceStore>) -> Self {
        self.trace = Some(trace);
        self
    }

    /// Overrides the debug log store read by `Debug.Log`.
    #[must_use]
    pub fn debug_log_store(mut self, log: Arc<dyn DebugLogStore>) -> Self {
        self.debug_log = Some(log);
        self
    }

    /// Enables or disables the built-in `SIGINT`/`SIGTERM`/`SIGQUIT` handler,
    /// matching Go's `service.HandleSignal`.
    ///
    /// When disabled, use [`Service::run_until`] or a shutdown future to stop
    /// the service.
    #[must_use]
    pub fn handle_signal(mut self, enabled: bool) -> Self {
        self.handle_signal = enabled;
        self
    }

    /// Client options.
    #[must_use]
    pub fn client_options(mut self, options: ClientOptions) -> Self {
        self.client_options = options;
        self.client_options_explicit = true;
        self
    }

    /// Adds a unary-call middleware.
    #[must_use]
    pub fn wrap_call(mut self, wrapper: CallWrapper) -> Self {
        self.call_wrappers.push(wrapper);
        self
    }

    /// Adds a stream-open middleware.
    #[must_use]
    pub fn wrap_stream(mut self, wrapper: StreamWrapper) -> Self {
        self.stream_wrappers.push(wrapper);
        self
    }

    /// Adds a subscriber middleware.
    #[must_use]
    pub fn wrap_subscriber(mut self, wrapper: SubscriberWrapper) -> Self {
        self.subscriber_wrappers.push(wrapper);
        self
    }

    /// Replaces the server's default unary and subscriber dispatch paths.
    #[must_use]
    pub fn router(mut self, router: Arc<dyn Router>) -> Self {
        self.router = Some(router);
        self
    }

    /// Builds the service.
    ///
    /// # Errors
    /// Fails when the name is missing, a handler is invalid, or a driver cannot
    /// be built.
    pub fn build(self) -> Result<Service> {
        let config = match self.config {
            Some(config) => config,
            None => Config::from_env_and_args()?,
        };
        let name = if config.server_name.is_empty() {
            self.name
        } else {
            config.server_name.clone()
        };
        if name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.service",
                "service name is required",
            ));
        }
        let version = if config.server_version.is_empty() {
            self.version
        } else {
            config.server_version.clone()
        };
        let register_ttl = self
            .register_ttl
            .unwrap_or_else(|| Duration::from_secs(config.register_ttl));
        let register_interval = self
            .register_interval
            .unwrap_or_else(|| Duration::from_secs(config.register_interval));
        let registry = match self.registry {
            Some(registry) => registry,
            None => config.build_registry()?,
        };
        let transport = match self.transport {
            Some(transport) => transport,
            None => config.build_transport()?,
        };
        let broker = match self.broker {
            Some(broker) => Some(broker),
            None => Some(config.build_broker_with_registry(Arc::clone(&registry))?),
        };
        let broker = if self.subscriber_wrappers.is_empty() {
            broker
        } else {
            broker.map(|broker| {
                Arc::new(WrappedBroker::new(broker, self.subscriber_wrappers)) as Arc<dyn Broker>
            })
        };

        let id = if !config.server_id.is_empty() {
            config.server_id.clone()
        } else if self.id.is_empty() {
            crate::util::unique_id("")
        } else {
            self.id
        };
        let client_options = if self.client_options_explicit {
            self.client_options
        } else {
            config.client_options()
        };
        let trace = self.trace.unwrap_or_else(crate::trace::global_store);
        let debug_log = self
            .debug_log
            .unwrap_or_else(crate::debug_log::global_store);

        let server = Server::new(ServerOptions {
            name: name.clone(),
            version: version.clone(),
            id: id.clone(),
            address: config.server_address.clone(),
            advertise: config.server_advertise.clone(),
            metadata: self.metadata.clone(),
            transport: Arc::clone(&transport),
            registry: Arc::clone(&registry),
            broker: broker
                .as_ref()
                .map_or_else(|| "http".to_owned(), |b| b.string()),
            wrappers: self.wrappers,
            register_ttl,
            register_interval,
            register_check: self.register_check,
            trace: Arc::clone(&trace),
            debug_log: Arc::clone(&debug_log),
        });
        let server = Arc::new(if let Some(router) = self.router {
            server.with_router(router)
        } else {
            server
        });
        crate::debug::register(&server);

        for handler in self.handlers {
            server.handle(handler)?;
        }
        for handler in self.stream_handlers {
            server.handle_stream(handler)?;
        }

        let selector: Arc<dyn Selector> = self.selector.unwrap_or_else(|| Arc::new(RandomSelector));
        let mut client = Client::new(Arc::clone(&registry), selector, Arc::clone(&transport))
            .with_options(client_options)
            .with_trace_store(trace);
        if let Some(broker) = &broker {
            client = client.with_broker(Arc::clone(broker));
        }
        for wrapper in self.call_wrappers {
            client = client.with_call_wrapper(wrapper);
        }
        for wrapper in self.stream_wrappers {
            client = client.with_stream_wrapper(wrapper);
        }

        Ok(Service {
            id,
            name,
            version,
            metadata: self.metadata,
            server,
            client,
            registry,
            broker,
            transport,
            started: AtomicBool::new(false),
            handle_signal: self.handle_signal,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use async_trait::async_trait;
    use parking_lot::Mutex;

    use super::*;
    use crate::{
        broker::{Message as BrokerMessage, Subscriber, memory::MemoryBroker},
        registry::memory::MemoryRegistry,
        server::HandlerFunc,
        transport::{Listener, Socket, memory::MemoryTransport},
    };

    #[derive(Clone, Default)]
    struct Events(Arc<parking_lot::Mutex<Vec<&'static str>>>);

    impl Events {
        fn push(&self, event: &'static str) {
            self.0.lock().push(event);
        }

        fn snapshot(&self) -> Vec<&'static str> {
            self.0.lock().clone()
        }
    }

    struct RecordingTransport {
        inner: MemoryTransport,
        events: Events,
    }

    #[async_trait]
    impl Transport for RecordingTransport {
        async fn init(&self) -> Result<()> {
            self.inner.init().await
        }

        async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
            self.inner.dial(address).await
        }

        async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
            self.events.push("listen");
            Ok(Box::new(RecordingListener {
                inner: self.inner.listen(address).await?,
                events: self.events.clone(),
            }))
        }

        fn string(&self) -> String {
            self.inner.string()
        }
    }

    struct RecordingListener {
        inner: Box<dyn Listener>,
        events: Events,
    }

    #[async_trait]
    impl Listener for RecordingListener {
        async fn accept(&mut self) -> Result<Box<dyn Socket>> {
            self.inner.accept().await
        }

        fn addr(&self) -> std::net::SocketAddr {
            self.inner.addr()
        }

        fn address(&self) -> String {
            self.inner.address()
        }

        fn socket_addr(&self) -> Option<std::net::SocketAddr> {
            self.inner.socket_addr()
        }

        async fn close(&mut self) -> Result<()> {
            self.events.push("close");
            self.inner.close().await
        }
    }

    struct RecordingRegistry {
        inner: MemoryRegistry,
        events: Events,
        failures: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl Registry for RecordingRegistry {
        async fn init(&self) -> Result<()> {
            self.inner.init().await
        }

        async fn register(
            &self,
            service: crate::registry::Service,
            opts: crate::registry::RegisterOptions,
        ) -> Result<()> {
            self.events.push("register");
            if self.failures.load(Ordering::SeqCst) > 0 {
                self.failures.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::service_unavailable("test", "register failed"));
            }
            self.inner.register(service, opts).await
        }

        async fn deregister(&self, service: crate::registry::Service) -> Result<()> {
            self.events.push("deregister");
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
            self.inner.string()
        }
    }

    struct RecordingBroker {
        inner: MemoryBroker,
        events: Events,
    }

    #[async_trait]
    impl Broker for RecordingBroker {
        async fn connect(&self) -> Result<()> {
            self.events.push("broker.connect");
            self.inner.connect().await
        }

        async fn disconnect(&self) -> Result<()> {
            self.events.push("broker.disconnect");
            self.inner.disconnect().await
        }

        async fn publish(&self, topic: &str, message: BrokerMessage) -> Result<()> {
            self.inner.publish(topic, message).await
        }

        async fn subscribe(
            &self,
            topic: &str,
            handler: crate::broker::Handler,
        ) -> Result<Box<dyn Subscriber>> {
            self.inner.subscribe(topic, handler).await
        }

        fn string(&self) -> String {
            self.inner.string()
        }
    }

    struct LifecycleFixture {
        service: Service,
        registry: Arc<RecordingRegistry>,
        events: Events,
    }

    fn lifecycle_fixture(
        name: &str,
        failures: usize,
        register_interval: Duration,
        check: Option<RegisterCheck>,
    ) -> LifecycleFixture {
        let events = Events::default();
        let registry = Arc::new(RecordingRegistry {
            inner: MemoryRegistry::new(),
            events: events.clone(),
            failures: Arc::new(std::sync::atomic::AtomicUsize::new(failures)),
        });
        let broker: Arc<dyn Broker> = Arc::new(RecordingBroker {
            inner: MemoryBroker::new(),
            events: events.clone(),
        });
        let transport: Arc<dyn Transport> = Arc::new(RecordingTransport {
            inner: MemoryTransport::new(),
            events: events.clone(),
        });

        let mut builder = Service::builder()
            .name(name)
            .registry(Arc::clone(&registry) as Arc<dyn Registry>)
            .transport(transport)
            .broker(broker)
            .register_interval(register_interval);
        if let Some(check) = check {
            builder = builder.register_check(check);
        }
        let service = builder.build().expect("service");
        LifecycleFixture {
            service,
            registry,
            events,
        }
    }

    #[tokio::test]
    async fn lifecycle_uses_go_start_and_stop_order() {
        let LifecycleFixture {
            service, events, ..
        } = lifecycle_fixture("lifecycle", 0, Duration::ZERO, None);

        service.start().await.expect("start");
        service.start().await.expect("idempotent start");
        assert!(service.server().is_registered());
        assert_eq!(events.snapshot(), ["listen", "broker.connect", "register"]);

        service.stop().await.expect("stop");
        service.stop().await.expect("idempotent stop");
        assert!(!service.server().is_registered());
        assert_eq!(
            events.snapshot(),
            [
                "listen",
                "broker.connect",
                "register",
                "deregister",
                "close",
                "broker.disconnect",
            ]
        );
    }

    #[tokio::test]
    async fn services_keep_injected_traces_separate() {
        let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
        let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
        let broker: Arc<dyn Broker> = Arc::new(MemoryBroker::new());
        let left_trace = Arc::new(crate::trace::testing::MemoryTraceStore::new());
        let right_trace = Arc::new(crate::trace::testing::MemoryTraceStore::new());

        let left = Service::builder()
            .name("left-trace")
            .registry(Arc::clone(&registry))
            .transport(Arc::clone(&transport))
            .broker(Arc::clone(&broker))
            .trace_store(Arc::clone(&left_trace) as Arc<dyn crate::trace::TraceStore>)
            .register_interval(Duration::ZERO)
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .build()
            .expect("left service");
        let right = Service::builder()
            .name("right-trace")
            .registry(Arc::clone(&registry))
            .transport(transport)
            .broker(broker)
            .trace_store(Arc::clone(&right_trace) as Arc<dyn crate::trace::TraceStore>)
            .register_interval(Duration::ZERO)
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .build()
            .expect("right service");

        left.start().await.expect("left start");
        right.start().await.expect("right start");
        left.client()
            .call_raw(
                &crate::Context::new("left-request"),
                "left-trace",
                "Echo.Call",
                bytes::Bytes::from_static(b"left"),
                crate::codec::CONTENT_TYPE_JSON,
            )
            .await
            .expect("left call");
        right
            .client()
            .call_raw(
                &crate::Context::new("right-request"),
                "right-trace",
                "Echo.Call",
                bytes::Bytes::from_static(b"right"),
                crate::codec::CONTENT_TYPE_JSON,
            )
            .await
            .expect("right call");

        let left_spans = left_trace.spans("");
        assert_eq!(left_spans.len(), 1);
        assert_eq!(left_spans[0].name, "left-trace.Echo.Call");
        let right_spans = right_trace.spans("");
        assert_eq!(right_spans.len(), 1);
        assert_eq!(right_spans[0].name, "right-trace.Echo.Call");

        left.stop().await.expect("left stop");
        right.stop().await.expect("right stop");
    }

    #[tokio::test]
    async fn initial_registration_failure_is_retried_by_renewal() {
        let LifecycleFixture {
            service, registry, ..
        } = lifecycle_fixture("registration-retry", 3, Duration::from_millis(50), None);

        service
            .start()
            .await
            .expect("start tolerates registration failure");
        assert!(!service.server().is_registered());

        tokio::time::timeout(Duration::from_secs(3), async {
            while !service.server().is_registered() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("renewal never registered the node");

        assert!(
            registry.get_service("registration-retry").await.is_ok(),
            "renewal did not reach the registry"
        );
        service.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn failed_register_check_skips_initial_registration() {
        let check: RegisterCheck =
            Arc::new(|| Box::pin(async { Err(Error::service_unavailable("test", "unhealthy")) }));
        let LifecycleFixture {
            service,
            registry,
            events,
        } = lifecycle_fixture("unhealthy", 0, Duration::from_millis(20), Some(check));

        service.start().await.expect("start");
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!service.server().is_registered());
        assert!(
            !events.snapshot().contains(&"register"),
            "an unhealthy node must not register"
        );
        assert!(registry.get_service("unhealthy").await.is_err());

        service.stop().await.expect("stop");
    }

    #[test]
    fn builder_sets_registration_options() {
        let service = Service::builder()
            .name("registration")
            .register_ttl(Duration::from_secs(10))
            .register_interval(Duration::from_secs(5))
            .build()
            .expect("build");
        assert_eq!(
            service.server().options().register_ttl,
            Duration::from_secs(10)
        );
        assert_eq!(
            service.server().options().register_interval,
            Duration::from_secs(5)
        );
    }

    #[test]
    fn config_sets_registration_options() {
        let config = crate::cmd::Config {
            register_ttl: 15,
            register_interval: 5,
            ..crate::cmd::Config::default()
        };
        let service = Service::builder()
            .name("registration-config")
            .from_config(config)
            .build()
            .expect("build");
        assert_eq!(
            service.server().options().register_ttl,
            Duration::from_secs(15)
        );
        assert_eq!(
            service.server().options().register_interval,
            Duration::from_secs(5)
        );
    }

    #[test]
    fn config_sets_server_identity_and_client_options() {
        let config = crate::cmd::Config {
            server_name: "greeter-from-env".to_owned(),
            server_version: "1.2.3".to_owned(),
            server_id: "node-a".to_owned(),
            client_request_timeout: Duration::from_millis(750),
            client_retries: 2,
            client_pool_size: 7,
            client_pool_ttl: Duration::from_secs(45),
            client_pool_close_timeout: Duration::from_millis(125),
            ..crate::cmd::Config::default()
        };
        let service = Service::builder()
            .name("builder-name")
            .registry(Arc::new(MemoryRegistry::new()) as Arc<dyn Registry>)
            .broker(Arc::new(MemoryBroker::new()) as Arc<dyn Broker>)
            .transport(Arc::new(MemoryTransport::new()) as Arc<dyn Transport>)
            .from_config(config)
            .build()
            .expect("build");

        assert_eq!(service.name(), "greeter-from-env");
        assert_eq!(service.version(), "1.2.3");
        assert_eq!(service.id(), "node-a");
        let options = service.client().options();
        assert_eq!(options.timeout, Duration::from_millis(750));
        assert_eq!(options.retries, 2);
        assert_eq!(options.pool_size, 7);
        assert_eq!(options.pool_ttl, Duration::from_secs(45));
        assert_eq!(options.pool_close_timeout, Duration::from_millis(125));
    }

    #[tokio::test]
    async fn builds_starts_and_stops() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());

        let service = Service::builder()
            .name("greeter")
            .registry(Arc::clone(&registry) as Arc<dyn Registry>)
            .transport(Arc::clone(&transport) as Arc<dyn Transport>)
            .handle(Arc::new(HandlerFunc::new(
                "Greeter.Hello",
                |_ctx, body| async move { Ok(body) },
            )))
            .build()
            .expect("build");

        service.start().await.expect("start");
        let record = registry.get_service("greeter").await.expect("registered");
        assert_eq!(record.nodes.len(), 1);
        assert!(record.endpoint("Greeter.Hello").is_some());

        let reply = service
            .client()
            .call_raw(
                &crate::Context::new("1"),
                "greeter",
                "Greeter.Hello",
                bytes::Bytes::from_static(b"hi"),
                crate::codec::CONTENT_TYPE_JSON,
            )
            .await
            .expect("call");
        assert_eq!(reply, bytes::Bytes::from_static(b"hi"));

        service.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn run_until_uses_the_shutdown_future_and_deregisters() {
        let registry = Arc::new(MemoryRegistry::new());
        let service = Service::builder()
            .name("shutdown-future")
            .registry(Arc::clone(&registry) as Arc<dyn Registry>)
            .broker(Arc::new(MemoryBroker::new()) as Arc<dyn Broker>)
            .transport(Arc::new(MemoryTransport::new()) as Arc<dyn Transport>)
            .handle_signal(false)
            .from_config(crate::cmd::Config::default())
            .build()
            .expect("build");

        service
            .run_until(async {
                tokio::task::yield_now().await;
            })
            .await
            .expect("run");
        assert!(!service.started.load(Ordering::SeqCst));
        assert!(registry.list_services().await.expect("list").is_empty());
    }

    #[test]
    fn build_installs_debug_endpoints_and_broker_metadata() {
        let broker: Arc<dyn Broker> = Arc::new(MemoryBroker::new());
        let service = Service::builder()
            .name("debug-composed")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::clone(&broker))
            .build()
            .expect("service");

        for endpoint in ["Debug.Health", "Debug.Stats", "Debug.Trace"] {
            assert!(
                service.server().handler(endpoint).is_some(),
                "missing {endpoint}"
            );
        }
        let record = service.server().service_record();
        assert_eq!(record.nodes[0].metadata["broker"], "memory");
    }

    #[test]
    fn node_id_combines_service_name_and_bare_server_id() {
        let service = Service::builder()
            .name("node-id")
            .id("server-1")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::new(MemoryBroker::new()))
            .build()
            .expect("service");
        assert_eq!(service.id(), "server-1");
        assert_eq!(service.server().id(), "server-1");
        let record = service.server().service_record();
        assert_eq!(record.nodes[0].id, "node-id-server-1");
    }

    #[test]
    fn generated_ids_are_bare_and_node_ids_are_prefixed() {
        let service = Service::builder()
            .name("generated-id")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::new(MemoryBroker::new()))
            .build()
            .expect("service");
        let id = service.id().to_owned();
        assert!(!id.is_empty());
        assert!(!id.starts_with("generated-id-"));
        let record = service.server().service_record();
        assert_eq!(record.nodes[0].id, format!("generated-id-{id}"));
    }

    #[test]
    fn requires_a_name() {
        let err = Service::builder().build().expect_err("name required");
        assert_eq!(err.code, 400);
    }

    #[test]
    fn rejects_unknown_broker() {
        let config = crate::cmd::Config {
            broker: "missing-broker".to_owned(),
            ..crate::cmd::Config::default()
        };
        let error = Service::builder()
            .name("broker-test")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .from_config(config)
            .build()
            .expect_err("unknown broker must not be ignored");
        assert_eq!(error.code, 400);
        assert!(error.detail.contains("unknown broker"));
    }

    #[tokio::test]
    async fn subscribe_advertises_the_subscriber_endpoint() {
        let service = Service::builder()
            .name("subscriber-endpoint")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::new(MemoryBroker::new()))
            .build()
            .expect("service");
        let subscriber = service
            .subscribe("events", crate::broker::handler(|_event| async move {}))
            .await
            .expect("subscribe");
        let record = service.server().service_record();
        let endpoint = record
            .endpoints
            .iter()
            .find(|endpoint| endpoint.metadata.get("topic").map(String::as_str) == Some("events"))
            .expect("subscriber endpoint");
        assert_eq!(endpoint.name, "Func");
        assert_eq!(
            endpoint.metadata.get("topic").map(String::as_str),
            Some("events")
        );
        assert_eq!(
            endpoint.metadata.get("subscriber").map(String::as_str),
            Some("true")
        );
        subscriber.unsubscribe().await.expect("unsubscribe");
    }

    #[tokio::test]
    async fn custom_router_receives_subscriber_messages_and_can_dispatch_them() {
        struct MessageRouter {
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl Router for MessageRouter {
            async fn serve_request(&self, _request: crate::server::RouterRequest) -> Result<Bytes> {
                Ok(Bytes::new())
            }

            async fn process_message(&self, message: RouterMessage) -> Result<()> {
                assert_eq!(message.subscriber(), "events");
                assert_eq!(message.event().topic, "events");
                self.calls.fetch_add(1, Ordering::SeqCst);
                message.dispatch().await;
                Ok(())
            }
        }

        let broker: Arc<dyn Broker> = Arc::new(MemoryBroker::new());
        let router = Arc::new(MessageRouter {
            calls: AtomicUsize::new(0),
        });
        let received = Arc::new(Mutex::new(None));
        let received_by_handler = Arc::clone(&received);
        let service = Service::builder()
            .name("router-subscriber")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::clone(&broker))
            .router(Arc::clone(&router) as Arc<dyn Router>)
            .build()
            .expect("service");
        let subscriber = service
            .subscribe(
                "events",
                crate::broker::handler(move |event| {
                    let received = Arc::clone(&received_by_handler);
                    async move {
                        *received.lock() = Some(event.message.body);
                    }
                }),
            )
            .await
            .expect("subscribe");
        broker
            .publish(
                "events",
                crate::broker::Message {
                    body: Bytes::from_static(b"routed"),
                    ..crate::broker::Message::default()
                },
            )
            .await
            .expect("publish");
        tokio::time::sleep(Duration::from_millis(10)).await;

        assert_eq!(router.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            received.lock().as_ref().map(Bytes::as_ref),
            Some(b"routed".as_slice())
        );
        subscriber.unsubscribe().await.expect("unsubscribe");
    }

    #[tokio::test]
    async fn publish_sets_go_event_headers() {
        let broker: Arc<dyn Broker> = Arc::new(crate::broker::memory::MemoryBroker::new());
        let service = Service::builder()
            .name("publisher")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::clone(&broker))
            .build()
            .expect("service");
        let captured = Arc::new(parking_lot::Mutex::new(None));
        let received = Arc::clone(&captured);
        let subscriber = service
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

        let mut context = crate::context::Context::new("publisher-context");
        context.set_value("X-Test", "yes");
        service
            .publish(&context, "events", &serde_json::json!({"ok": true}))
            .await
            .expect("publish");
        tokio::time::sleep(Duration::from_millis(10)).await;

        let message = captured.lock().clone().expect("published message");
        assert_eq!(message.header_get("Content-Type"), Some("application/json"));
        assert_eq!(message.header_get("Micro-Topic"), Some("events"));
        assert!(
            message
                .header_get("Micro-Id")
                .is_some_and(|id| !id.is_empty())
        );
        assert_eq!(message.header_get("X-Test"), Some("yes"));
        let body: serde_json::Value = crate::codec::json::decode(&message.body).expect("json");
        assert_eq!(body["ok"], true);

        subscriber.unsubscribe().await.expect("unsubscribe");
    }

    #[tokio::test]
    async fn subscriber_wrappers_are_applied_to_the_service_broker() {
        let called = Arc::new(parking_lot::Mutex::new(false));
        let called_by_wrapper = Arc::clone(&called);
        let wrapper: crate::broker::SubscriberWrapper = Arc::new(move |handler| {
            let called = Arc::clone(&called_by_wrapper);
            Arc::new(move |event| {
                *called.lock() = true;
                handler(event)
            })
        });
        let broker: Arc<dyn Broker> = Arc::new(crate::broker::memory::MemoryBroker::new());
        let service = Service::builder()
            .name("subscriber-wrapper")
            .registry(Arc::new(MemoryRegistry::new()))
            .transport(Arc::new(MemoryTransport::new()))
            .broker(Arc::clone(&broker))
            .wrap_subscriber(wrapper)
            .build()
            .expect("service");
        let subscriber = service
            .broker()
            .expect("broker")
            .subscribe("events", crate::broker::handler(|_event| async move {}))
            .await
            .expect("subscribe");
        service
            .broker()
            .expect("broker")
            .publish(
                "events",
                crate::broker::Message {
                    body: bytes::Bytes::from_static(b"x"),
                    ..crate::broker::Message::default()
                },
            )
            .await
            .expect("publish");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert!(*called.lock());
        subscriber.unsubscribe().await.expect("unsubscribe");
    }

    fn grouped_service(
        name: &str,
        registry: Arc<MemoryRegistry>,
        transport: Arc<dyn Transport>,
        address: &str,
        broker: Arc<dyn Broker>,
    ) -> Service {
        let config = crate::cmd::Config {
            server_address: address.to_owned(),
            ..crate::cmd::Config::default()
        };
        Service::builder()
            .name(name)
            .registry(registry)
            .transport(transport)
            .broker(broker)
            .from_config(config)
            .build()
            .expect("grouped service")
    }

    #[tokio::test]
    async fn group_starts_and_stops_shared_services() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
        let broker: Arc<dyn Broker> = Arc::new(crate::broker::memory::MemoryBroker::new());
        let left = grouped_service(
            "left",
            Arc::clone(&registry),
            Arc::clone(&transport),
            "127.0.0.1:0",
            Arc::clone(&broker),
        );
        let right = grouped_service(
            "right",
            Arc::clone(&registry),
            Arc::clone(&transport),
            "127.0.0.1:0",
            broker,
        );
        let group = Group::new(vec![left, right]).expect("group");
        group.start().await.expect("start");
        assert!(registry.get_service("left").await.is_ok());
        assert!(registry.get_service("right").await.is_ok());
        assert!(
            group
                .services()
                .iter()
                .all(|service| service.server.is_running())
        );
        group.stop().await.expect("stop");
        assert!(
            group
                .services()
                .iter()
                .all(|service| !service.server.is_running())
        );
    }

    #[test]
    fn group_rejects_different_registries() {
        let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
        let broker: Arc<dyn Broker> = Arc::new(crate::broker::memory::MemoryBroker::new());
        let left = grouped_service(
            "left",
            Arc::new(MemoryRegistry::new()),
            Arc::clone(&transport),
            "127.0.0.1:0",
            Arc::clone(&broker),
        );
        let right = grouped_service(
            "right",
            Arc::new(MemoryRegistry::new()),
            transport,
            "127.0.0.1:0",
            broker,
        );
        let err = Group::new(vec![left, right]).expect_err("different registries");
        assert_eq!(err.code, 400);
    }

    #[tokio::test]
    async fn group_rolls_back_after_start_failure() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport: Arc<dyn Transport> = Arc::new(crate::transport::http::HttpTransport::new());
        let broker: Arc<dyn Broker> = Arc::new(crate::broker::memory::MemoryBroker::new());
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("occupy");
        let occupied_address = occupied.local_addr().expect("address").to_string();
        let first = grouped_service(
            "first",
            Arc::clone(&registry),
            Arc::clone(&transport),
            "127.0.0.1:0",
            Arc::clone(&broker),
        );
        let second = grouped_service("second", registry, transport, &occupied_address, broker);
        let group = Group::new(vec![first, second]).expect("group");
        assert!(group.start().await.is_err());
        assert!(!group.services()[0].server.is_running());
        drop(occupied);
    }
}
