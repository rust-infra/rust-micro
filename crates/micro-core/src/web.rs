//! HTTP/WebSocket service hosting.
//!
//! [`Service`] serves an [`axum::Router`] and keeps a registry record alive with
//! periodic re-registration. WebSocket routes are supported by axum's `ws`
//! feature; no extra wrapper is required.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::Router;
use parking_lot::{Mutex, RwLock};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::{
    errors::{Error, Result},
    registry::{self, Registry, registrar::Registrar},
};

/// An HTTP service backed by an axum router.
pub struct Service {
    router: Router,
    registry: Arc<dyn Registry>,
    name: String,
    version: String,
    id: String,
    address: String,
    advertise: String,
    metadata: BTreeMap<String, String>,
    shutdown_timeout: Duration,
    bound: Arc<RwLock<Option<SocketAddr>>>,
    running: AtomicBool,
    cancel: Mutex<CancellationToken>,
    serve: Mutex<Option<JoinHandle<()>>>,
    registrar: Mutex<Option<Registrar>>,
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("web::Service")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Service {
    /// Creates a service; the default registry is in-memory.
    #[must_use]
    pub fn new(name: impl Into<String>, router: Router) -> Self {
        let name = name.into();
        Self {
            router,
            registry: Arc::new(crate::registry::memory::MemoryRegistry::new()),
            id: crate::util::unique_id(&name),
            name,
            version: "latest".to_owned(),
            address: "127.0.0.1:0".to_owned(),
            advertise: String::new(),
            metadata: BTreeMap::new(),
            shutdown_timeout: Duration::from_secs(10),
            bound: Arc::new(RwLock::new(None)),
            running: AtomicBool::new(false),
            cancel: Mutex::new(CancellationToken::new()),
            serve: Mutex::new(None),
            registrar: Mutex::new(None),
        }
    }

    /// Overrides the registry.
    #[must_use]
    pub fn with_registry(mut self, registry: Arc<dyn Registry>) -> Self {
        self.registry = registry;
        self
    }

    /// Overrides the service version.
    #[must_use]
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Overrides the listen address.
    #[must_use]
    pub fn with_address(mut self, address: impl Into<String>) -> Self {
        self.address = address.into();
        self
    }

    /// Overrides the advertised address.
    #[must_use]
    pub fn with_advertise(mut self, advertise: impl Into<String>) -> Self {
        self.advertise = advertise.into();
        self
    }

    /// Adds service metadata.
    #[must_use]
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// Sets how long [`stop`](Self::stop) waits for in-flight requests.
    #[must_use]
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// The router being served.
    #[must_use]
    pub fn router(&self) -> &Router {
        &self.router
    }

    /// Service name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Bound address once started.
    #[must_use]
    pub fn address(&self) -> Option<String> {
        self.bound
            .read()
            .as_ref()
            .map(std::string::ToString::to_string)
    }

    /// Whether the service is running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Starts serving and registers with the registry.
    ///
    /// # Errors
    /// Fails when the listener cannot bind or registration fails.
    pub async fn start(&self) -> Result<()> {
        if self.running.load(Ordering::SeqCst) {
            return Ok(());
        }
        let listener = TcpListener::bind(&self.address).await.map_err(|err| {
            Error::internal_server_error("go.micro.web", format!("bind {}: {err}", self.address))
        })?;
        let address = listener.local_addr().map_err(|err| {
            Error::internal_server_error("go.micro.web", format!("local address: {err}"))
        })?;
        *self.bound.write() = Some(address);

        let cancel = CancellationToken::new();
        *self.cancel.lock() = cancel.clone();
        let registrar = self.registrar();
        registrar.register().await?;

        let serve_cancel = cancel.clone();
        let router = self.router.clone();
        let serve = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let result = axum::serve(
                    listener,
                    router.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(serve_cancel.cancelled_owned())
                .await;
                if let Err(err) = result {
                    tracing::error!(error = %err, "web server stopped with an error");
                }
            },
            tracing::Span::current(),
        ));

        *self.serve.lock() = Some(serve);
        *self.registrar.lock() = Some(registrar);
        self.running.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Stops serving and deregisters the node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn stop(&self) -> Result<()> {
        self.running.store(false, Ordering::SeqCst);
        self.cancel.lock().cancel();
        let registrar = self.registrar.lock().take();
        if let Some(registrar) = &registrar {
            registrar.stop().await;
        }
        let serve = self.serve.lock().take();
        if let Some(mut serve) = serve {
            match tokio::time::timeout(self.shutdown_timeout, &mut serve).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => tracing::warn!(error = %err, "web server task failed"),
                Err(_) => {
                    tracing::warn!(
                        timeout = ?self.shutdown_timeout,
                        "graceful shutdown timed out; closing remaining web connections"
                    );
                    serve.abort();
                    let _ = serve.await;
                }
            }
        }
        let result = match &registrar {
            Some(registrar) => registrar.deregister().await,
            None => self.registry.deregister(self.service_record()).await,
        };
        *self.bound.write() = None;
        result
    }

    /// Runs until a termination signal arrives.
    ///
    /// # Errors
    /// Propagates startup failures.
    pub async fn run(&self) -> Result<()> {
        self.start().await?;
        crate::shutdown::wait_for_shutdown().await;
        self.stop().await
    }

    /// Registry record for this service.
    #[must_use]
    pub fn service_record(&self) -> registry::Service {
        build_service_record(
            &self.name,
            &self.version,
            &self.id,
            &self.advertise,
            &self.metadata,
            self.bound.read().as_ref(),
        )
    }

    fn registrar(&self) -> Registrar {
        let name = self.name.clone();
        let version = self.version.clone();
        let id = self.id.clone();
        let advertise = self.advertise.clone();
        let metadata = self.metadata.clone();
        let bound = Arc::clone(&self.bound);
        Registrar::new(
            Arc::clone(&self.registry),
            Arc::new(move || {
                build_service_record(
                    &name,
                    &version,
                    &id,
                    &advertise,
                    &metadata,
                    bound.read().as_ref(),
                )
            }),
            Duration::from_secs(30),
            Duration::from_secs(10),
            None,
        )
    }
}

fn build_service_record(
    name: &str,
    version: &str,
    id: &str,
    advertise: &str,
    metadata: &BTreeMap<String, String>,
    bound: Option<&SocketAddr>,
) -> registry::Service {
    let address = if advertise.is_empty() {
        bound.map(ToString::to_string).unwrap_or_default()
    } else {
        advertise.to_owned()
    };
    let mut metadata = metadata.clone();
    metadata.insert("server".to_owned(), "web".to_owned());
    metadata.insert("transport".to_owned(), "http".to_owned());
    registry::Service {
        name: name.to_owned(),
        version: version.to_owned(),
        metadata,
        endpoints: vec![registry::Endpoint {
            name: "web".to_owned(),
            ..registry::Endpoint::default()
        }],
        nodes: vec![registry::Node {
            id: id.to_owned(),
            address,
            metadata: BTreeMap::from([("protocol".to_owned(), "http".to_owned())]),
        }],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::memory::MemoryRegistry;

    #[tokio::test]
    async fn serves_and_registers() {
        let registry = Arc::new(MemoryRegistry::new());
        let service = Service::new(
            "web-test",
            Router::new().route("/", axum::routing::get(|| async { "ok" })),
        )
        .with_registry(Arc::clone(&registry) as Arc<dyn Registry>)
        .with_address("127.0.0.1:0");
        service.start().await.expect("start");
        let record = registry.get_service("web-test").await.expect("record");
        assert_eq!(record.nodes.len(), 1);
        assert!(
            record
                .endpoints
                .iter()
                .any(|endpoint| endpoint.name == "web")
        );
        assert!(service.is_running());
        service.stop().await.expect("stop");
        assert!(!service.is_running());
        assert!(registry.get_service("web-test").await.is_err());
    }

    #[tokio::test]
    async fn exposes_connect_info_and_drains_in_flight_requests() {
        let entered = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Notify::new());
        let route_entered = Arc::clone(&entered);
        let route_release = Arc::clone(&release);
        let router =
            Router::new()
                .route(
                    "/connect",
                    axum::routing::get(
                        |axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<
                            SocketAddr,
                        >| async move { addr.to_string() },
                    ),
                )
                .route(
                    "/slow",
                    axum::routing::get(move || {
                        let entered = Arc::clone(&route_entered);
                        let release = Arc::clone(&route_release);
                        async move {
                            entered.wait().await;
                            release.notified().await;
                            "done"
                        }
                    }),
                );

        let registry = Arc::new(MemoryRegistry::new());
        let service = Service::new("web-shutdown", router)
            .with_registry(Arc::clone(&registry) as Arc<dyn Registry>)
            .with_address("127.0.0.1:0")
            .with_shutdown_timeout(Duration::from_secs(2));
        service.start().await.expect("start");
        let address = service.address().expect("address");
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client");

        let connected = client
            .get(format!("http://{address}/connect"))
            .send()
            .await
            .expect("connect")
            .text()
            .await
            .expect("body");
        assert!(connected.starts_with("127.0.0.1:"), "{connected}");

        let request = tokio::spawn(async move {
            client
                .get(format!("http://{address}/slow"))
                .header(reqwest::header::CONNECTION, "close")
                .send()
                .await
                .expect("slow")
                .text()
                .await
                .expect("body")
        });
        entered.wait().await;
        let release_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            release.notify_one();
        });

        service.stop().await.expect("stop");
        assert_eq!(request.await.expect("join"), "done");
        release_task.await.expect("release");
    }
}
