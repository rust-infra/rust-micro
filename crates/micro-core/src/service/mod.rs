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

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bytes::Bytes;
use serde::Serialize;

use crate::{
    broker::{Broker, SubscriberWrapper, WrappedBroker},
    client::{CallWrapper, Client, Options as ClientOptions, StreamWrapper},
    cmd::Config,
    errors::{Error, Result},
    registry::Registry,
    selector::{RandomSelector, Selector},
    server::{Handler, HandlerWrapper, Options as ServerOptions, Server, StreamHandler},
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
        self.start().await?;
        wait_for_shutdown().await;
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

    /// Node id.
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
        let broker = self
            .broker
            .as_ref()
            .ok_or_else(|| Error::bad_request("go.micro.service", "service has no broker"))?;
        let mut message = crate::broker::Message {
            body,
            ..crate::broker::Message::default()
        };
        for (key, value) in context.metadata().iter() {
            message.header_set(key, value);
        }
        message.header_set("Content-Type", content_type);
        message.header_set("Micro-Topic", topic);
        message.header_set("Micro-Id", crate::util::unique_id(""));
        broker.publish(topic, message).await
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

    /// Starts the server and registers with the registry.
    ///
    /// # Errors
    /// Propagates bind or registry failures.
    pub async fn start(&self) -> Result<()> {
        self.server.start().await?;
        self.server.register().await?;
        if let Some(broker) = &self.broker {
            broker.connect().await?;
        }
        Ok(())
    }

    /// Deregisters and stops the server.
    ///
    /// # Errors
    /// Propagates registry or transport failures.
    pub async fn stop(&self) -> Result<()> {
        if let Some(broker) = &self.broker {
            let _ = broker.disconnect().await;
        }
        let _ = self.server.deregister().await;
        self.server.stop().await
    }

    /// Runs until `SIGINT`/`SIGTERM`, then shuts down gracefully.
    ///
    /// # Errors
    /// Propagates startup failures.
    pub async fn run(&self) -> Result<()> {
        self.start().await?;
        tracing::info!(
            micro.service = %self.name,
            micro.version = %self.version,
            micro.node = %self.server.address().unwrap_or_default(),
            "service started"
        );

        wait_for_shutdown().await;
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
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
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
    call_wrappers: Vec<CallWrapper>,
    stream_wrappers: Vec<StreamWrapper>,
    subscriber_wrappers: Vec<SubscriberWrapper>,
    register_ttl: Option<Duration>,
    register_interval: Option<Duration>,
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
            call_wrappers: Vec::new(),
            stream_wrappers: Vec::new(),
            subscriber_wrappers: Vec::new(),
            register_ttl: None,
            register_interval: None,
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

    /// Client options.
    #[must_use]
    pub fn client_options(mut self, options: ClientOptions) -> Self {
        self.client_options = options;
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

    /// Builds the service.
    ///
    /// # Errors
    /// Fails when the name is missing, a handler is invalid, or a driver cannot
    /// be built.
    pub fn build(self) -> Result<Service> {
        if self.name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.service",
                "service name is required",
            ));
        }

        let config = match self.config {
            Some(config) => config,
            None => Config::from_env_and_args()?,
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

        let id = if self.id.is_empty() {
            crate::util::unique_id(&self.name)
        } else {
            self.id
        };

        let server = Arc::new(Server::new(ServerOptions {
            name: self.name.clone(),
            version: self.version.clone(),
            id: id.clone(),
            address: config.server_address.clone(),
            advertise: config.server_advertise.clone(),
            metadata: self.metadata.clone(),
            transport: Arc::clone(&transport),
            registry: Arc::clone(&registry),
            broker: broker.clone(),
            wrappers: self.wrappers,
            register_ttl,
            register_interval,
            register_check: None,
        }));

        for handler in self.handlers {
            server.handle(handler)?;
        }
        for handler in self.stream_handlers {
            server.handle_stream(handler)?;
        }

        let selector: Arc<dyn Selector> = self.selector.unwrap_or_else(|| Arc::new(RandomSelector));
        let mut client = Client::new(Arc::clone(&registry), selector, Arc::clone(&transport))
            .with_options(self.client_options);
        for wrapper in self.call_wrappers {
            client = client.with_call_wrapper(wrapper);
        }
        for wrapper in self.stream_wrappers {
            client = client.with_stream_wrapper(wrapper);
        }

        Ok(Service {
            id,
            name: self.name,
            version: self.version,
            metadata: self.metadata,
            server,
            client,
            registry,
            broker,
            transport,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        registry::memory::MemoryRegistry, server::HandlerFunc, transport::memory::MemoryTransport,
    };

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
