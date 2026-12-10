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

use std::{collections::BTreeMap, sync::Arc};

use crate::{
    broker::Broker,
    client::{Client, Options as ClientOptions},
    cmd::Config,
    errors::{Error, Result},
    registry::Registry,
    selector::{RandomSelector, Selector},
    server::{Handler, HandlerWrapper, Options as ServerOptions, Server},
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
    wrappers: Vec<HandlerWrapper>,
    config: Option<Config>,
    client_options: ClientOptions,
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
            wrappers: Vec::new(),
            config: None,
            client_options: ClientOptions::default(),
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
        if self.broker.is_none()
            && let Ok(broker) = config.build_broker()
        {
            self.broker = Some(broker);
        }
        if self.transport.is_none()
            && let Ok(transport) = config.build_transport()
        {
            self.transport = Some(transport);
        }
        self.metadata.extend(config.metadata.clone());
        self.config = Some(config);
        self
    }

    /// Adds a handler.
    #[must_use]
    pub fn handle(mut self, handler: Arc<dyn Handler>) -> Self {
        self.handlers.push(handler);
        self
    }

    /// Adds a handler middleware.
    #[must_use]
    pub fn wrap_handler(mut self, wrapper: HandlerWrapper) -> Self {
        self.wrappers.push(wrapper);
        self
    }

    /// Client options.
    #[must_use]
    pub fn client_options(mut self, options: ClientOptions) -> Self {
        self.client_options = options;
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

        let config = self.config.unwrap_or_else(Config::from_env_and_args);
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
            None => config.build_broker().ok(),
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
        }));

        for handler in self.handlers {
            server.handle(handler)?;
        }

        let selector: Arc<dyn Selector> = self.selector.unwrap_or_else(|| Arc::new(RandomSelector));
        let client = Client::new(Arc::clone(&registry), selector, Arc::clone(&transport))
            .with_options(self.client_options);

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
}
