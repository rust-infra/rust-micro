//! etcd registry driver.
//!
//! Keys live under `/micro/registry/<service>/<node>` and values are the same
//! `registry.Service` JSON used by the Go plugin.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use etcd_client::{
    Client, ConnectOptions, EventType as EtcdEventType, GetOptions, PutOptions,
    WatchOptions as EtcdWatchOptions, WatchResponse, WatchStream,
};
use micro_core::{
    errors::{Error, Result},
    registry::{Event, EventType, RegisterOptions, Registry, Service, WatchOptions, Watcher},
};
use tokio::sync::Mutex;

const PREFIX: &str = "/micro/registry/";

/// etcd registry.
pub struct EtcdRegistry {
    endpoints: Vec<String>,
    tls: Option<Arc<micro_core::transport::TlsOptions>>,
    auth: Option<(String, String)>,
    client: Mutex<Option<Client>>,
    leases: Mutex<BTreeMap<String, i64>>,
    hashes: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl std::fmt::Debug for EtcdRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdRegistry")
            .field("endpoints", &self.endpoints)
            .finish()
    }
}

impl EtcdRegistry {
    /// Creates a registry from etcd endpoints (default `127.0.0.1:2379`).
    ///
    /// When both `ETCD_USERNAME` and `ETCD_PASSWORD` are set, they are used
    /// as default credentials; [`EtcdRegistry::with_auth`] overrides them.
    #[must_use]
    pub fn new(endpoints: &[String]) -> Self {
        Self {
            endpoints: if endpoints.is_empty() {
                vec!["127.0.0.1:2379".to_owned()]
            } else {
                endpoints
                    .iter()
                    .map(|endpoint| {
                        endpoint
                            .trim_start_matches("http://")
                            .trim_start_matches("https://")
                            .to_owned()
                    })
                    .collect()
            },
            tls: None,
            auth: credentials_from_env(
                std::env::var("ETCD_USERNAME").ok(),
                std::env::var("ETCD_PASSWORD").ok(),
            ),
            client: Mutex::new(None),
            leases: Mutex::new(BTreeMap::new()),
            hashes: Mutex::new(BTreeMap::new()),
        }
    }

    /// Connects with TLS, using the given certificate settings.
    ///
    /// etcd's client does not expose a verifier hook, so
    /// `insecure_skip_verify` is rejected instead of silently ignored.
    #[must_use]
    pub fn with_tls(mut self, tls: micro_core::transport::TlsOptions) -> Self {
        self.tls = Some(Arc::new(tls));
        self
    }

    /// Configures etcd username/password authentication.
    #[must_use]
    pub fn with_auth(mut self, username: impl Into<String>, secret: impl Into<String>) -> Self {
        self.auth = Some((username.into(), secret.into()));
        self
    }

    async fn client(&self) -> Result<Client> {
        let mut client = self.client.lock().await;
        if let Some(client) = client.as_ref() {
            return Ok(client.clone());
        }
        let mut options = match &self.tls {
            Some(tls) => {
                if tls.insecure_skip_verify {
                    return Err(Error::bad_request(
                        "go.micro.registry.etcd",
                        "etcd TLS cannot disable certificate verification",
                    ));
                }
                ensure_crypto_provider();
                let config = etcd_client::TlsOptions::new();
                let config = match &tls.trusted_ca_pem {
                    Some(pem) => config.ca_certificate(etcd_client::Certificate::from_pem(pem)),
                    None => config.with_webpki_roots(),
                };
                let config = match (&tls.client_certificate_pem, &tls.client_private_key_pem) {
                    (Some(certificate), Some(key)) => {
                        config.identity(etcd_client::Identity::from_pem(certificate, key))
                    }
                    (None, None) => config,
                    _ => {
                        return Err(Error::bad_request(
                            "go.micro.registry.etcd",
                            "TLS client certificate and private key must be provided together",
                        ));
                    }
                };
                Some(ConnectOptions::new().with_tls(config))
            }
            None => None,
        };
        if let Some((username, secret)) = &self.auth {
            options = Some(
                options
                    .unwrap_or_default()
                    .with_user(username.clone(), secret.clone()),
            );
        }
        let connected = Client::connect(self.endpoints.clone(), options)
            .await
            .map_err(|err| Error::service_unavailable("go.micro.registry.etcd", err.to_string()))?;
        *client = Some(connected.clone());
        Ok(connected)
    }
}

fn ensure_crypto_provider() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn node_path(service: &str, id: &str) -> String {
    format!(
        "{PREFIX}{}/{}",
        service.replace('/', "-"),
        id.replace('/', "-")
    )
}

fn service_path(service: &str) -> String {
    format!("{PREFIX}{}/", service.replace('/', "-"))
}

fn merge_service(target: &mut Service, mut incoming: Service) {
    target.metadata.append(&mut incoming.metadata);
    for endpoint in incoming.endpoints {
        if !target
            .endpoints
            .iter()
            .any(|known| known.name == endpoint.name)
        {
            target.endpoints.push(endpoint);
        }
    }
    for node in incoming.nodes {
        if !target.nodes.iter().any(|known| known.id == node.id) {
            target.nodes.push(node);
        }
    }
}

fn group_by_version(values: impl IntoIterator<Item = Service>) -> BTreeMap<String, Service> {
    let mut services: BTreeMap<String, Service> = BTreeMap::new();
    for service in values {
        let entry = services
            .entry(service.version.clone())
            .or_insert_with(|| Service {
                name: service.name.clone(),
                version: service.version.clone(),
                ..Service::default()
            });
        merge_service(entry, service);
    }
    services
}

fn node_key(service: &str, node: &str) -> String {
    format!("{service}/{node}")
}

fn node_record(service: &Service, node: &micro_core::registry::Node) -> Service {
    Service {
        name: service.name.clone(),
        version: service.version.clone(),
        metadata: service.metadata.clone(),
        endpoints: service.endpoints.clone(),
        nodes: vec![node.clone()],
    }
}

#[async_trait]
impl Registry for EtcdRegistry {
    #[tracing::instrument(name = "registry.init", skip(self), fields(micro.registry = "etcd"), err)]
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    #[tracing::instrument(
        name = "registry.register",
        skip(self, service, opts),
        fields(micro.registry = "etcd", micro.service = %service.name),
        err
    )]
    async fn register(&self, service: Service, opts: RegisterOptions) -> Result<()> {
        if service.nodes.is_empty() {
            return Err(Error::bad_request(
                "go.micro.registry.etcd",
                "Require at least one node",
            ));
        }
        let mut client = self.client().await?;
        for node in &service.nodes {
            let key = node_key(&service.name, &node.id);
            let record = node_record(&service, node);
            let encoded = serde_json::to_vec(&record).map_err(|err| {
                Error::internal_server_error("go.micro.registry.etcd", err.to_string())
            })?;
            let hash = serde_json::to_vec(node).map_err(|err| {
                Error::internal_server_error("go.micro.registry.etcd", err.to_string())
            })?;
            let mut lease_id = self.leases.lock().await.get(&key).copied();
            let mut lease_alive = false;
            if let Some(id) = lease_id {
                match client.lease_keep_alive(id).await {
                    Ok(_) => lease_alive = true,
                    Err(_) => {
                        self.leases.lock().await.remove(&key);
                        lease_id = None;
                    }
                }
            }
            let unchanged = self
                .hashes
                .lock()
                .await
                .get(&key)
                .is_some_and(|known| known == &hash);
            if unchanged && (opts.ttl == 0 || lease_alive) {
                continue;
            }
            let mut put = PutOptions::new();
            if opts.ttl > 0 {
                let lease_id = match lease_id {
                    Some(id) => id,
                    None => {
                        let lease = client
                            .lease_grant(i64::try_from(opts.ttl).unwrap_or(i64::MAX), None)
                            .await
                            .map_err(|err| {
                                Error::service_unavailable(
                                    "go.micro.registry.etcd",
                                    err.to_string(),
                                )
                            })?;
                        let id = lease.id();
                        self.leases.lock().await.insert(key.clone(), id);
                        id
                    }
                };
                put = put.with_lease(lease_id);
            }
            client
                .put(
                    node_path(&service.name, &node.id),
                    encoded.clone(),
                    Some(put),
                )
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.registry.etcd", err.to_string())
                })?;
            self.hashes.lock().await.insert(key, hash);
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "registry.deregister",
        skip(self, service),
        fields(micro.registry = "etcd", micro.service = %service.name),
        err
    )]
    async fn deregister(&self, service: Service) -> Result<()> {
        if service.nodes.is_empty() {
            return Err(Error::bad_request(
                "go.micro.registry.etcd",
                "Require at least one node",
            ));
        }
        let mut client = self.client().await?;
        for node in &service.nodes {
            let key = node_key(&service.name, &node.id);
            client
                .delete(node_path(&service.name, &node.id), None)
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.registry.etcd", err.to_string())
                })?;
            self.leases.lock().await.remove(&key);
            self.hashes.lock().await.remove(&key);
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "registry.get_service",
        skip(self),
        fields(micro.registry = "etcd", micro.service = %name),
        err
    )]
    async fn get_service(&self, name: &str) -> Result<Service> {
        let services = self.get_services(name).await?;
        services.into_iter().next().ok_or_else(|| {
            Error::not_found(
                "go.micro.registry.etcd",
                format!("service {name} not found"),
            )
        })
    }

    #[tracing::instrument(
        name = "registry.get_services",
        skip(self),
        fields(micro.registry = "etcd", micro.service = %name),
        err
    )]
    async fn get_services(&self, name: &str) -> Result<Vec<Service>> {
        let mut client = self.client().await?;
        let response = client
            .get(service_path(name), Some(GetOptions::new().with_prefix()))
            .await
            .map_err(|err| Error::service_unavailable("go.micro.registry.etcd", err.to_string()))?;
        let services = group_by_version(
            response
                .kvs()
                .iter()
                .filter_map(|value| serde_json::from_slice::<Service>(value.value()).ok()),
        );
        if services.is_empty() {
            return Err(Error::not_found(
                "go.micro.registry.etcd",
                format!("service {name} not found"),
            ));
        }
        Ok(services.into_values().collect())
    }

    #[tracing::instrument(name = "registry.list_services", skip(self), fields(micro.registry = "etcd"), err)]
    async fn list_services(&self) -> Result<Vec<Service>> {
        let mut client = self.client().await?;
        let response = client
            .get(PREFIX, Some(GetOptions::new().with_prefix()))
            .await
            .map_err(|err| Error::service_unavailable("go.micro.registry.etcd", err.to_string()))?;
        let mut services: BTreeMap<String, Service> = BTreeMap::new();
        for value in response.kvs() {
            if let Ok(service) = serde_json::from_slice::<Service>(value.value()) {
                let key = format!("{}@{}", service.name, service.version);
                let entry = services.entry(key).or_insert_with(|| Service {
                    name: service.name.clone(),
                    version: service.version.clone(),
                    ..Service::default()
                });
                merge_service(entry, service);
            }
        }
        Ok(services.into_values().collect())
    }

    #[tracing::instrument(
        name = "registry.watch",
        skip(self, opts),
        fields(micro.registry = "etcd", micro.service = %opts.service),
        err
    )]
    async fn watch(&self, opts: WatchOptions) -> Result<Box<dyn Watcher>> {
        let mut client = self.client().await?;
        let key = if opts.service.is_empty() {
            PREFIX.to_owned()
        } else {
            service_path(&opts.service)
        };
        let mut stream = client
            .watch(
                key,
                Some(EtcdWatchOptions::new().with_prefix().with_prev_key()),
            )
            .await
            .map_err(|err| Error::service_unavailable("go.micro.registry.etcd", err.to_string()))?;
        let mut pending = VecDeque::new();
        let watch_id = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Some(response) = stream.message().await.map_err(|err| {
                    Error::service_unavailable("go.micro.registry.etcd", err.to_string())
                })?
                else {
                    return Err(Error::service_unavailable(
                        "go.micro.registry.etcd",
                        "watch stream closed before creation",
                    ));
                };
                if response.canceled() {
                    return Err(Error::service_unavailable(
                        "go.micro.registry.etcd",
                        response.cancel_reason().to_owned(),
                    ));
                }
                push_events(&response, &mut pending);
                if response.created() {
                    return Ok(response.watch_id());
                }
            }
        })
        .await
        .map_err(|_| {
            Error::service_unavailable("go.micro.registry.etcd", "timed out creating etcd watch")
        })??;
        Ok(Box::new(EtcdWatcher {
            _client: client,
            stream: Mutex::new(stream),
            watch_id: Mutex::new(Some(watch_id)),
            pending: Mutex::new(pending),
        }))
    }

    fn string(&self) -> String {
        "etcd".to_owned()
    }
}

struct EtcdWatcher {
    _client: Client,
    stream: Mutex<WatchStream>,
    watch_id: Mutex<Option<i64>>,
    pending: Mutex<VecDeque<Event>>,
}

fn push_events(response: &WatchResponse, pending: &mut VecDeque<Event>) {
    for event in response.events() {
        let (kind, key_value) = match event.event_type() {
            EtcdEventType::Put => {
                let Some(key_value) = event.kv() else {
                    continue;
                };
                let kind = if key_value.version() == 1 {
                    EventType::Create
                } else {
                    EventType::Update
                };
                (kind, key_value)
            }
            EtcdEventType::Delete => {
                let Some(key_value) = event.prev_kv() else {
                    continue;
                };
                (EventType::Delete, key_value)
            }
        };
        let Ok(service) = serde_json::from_slice::<Service>(key_value.value()) else {
            continue;
        };
        pending.push_back(Event {
            id: micro_core::util::unique_id("etcd"),
            kind,
            timestamp: micro_core::util::unix_seconds(),
            service: Some(service),
        });
    }
}

#[async_trait]
impl Watcher for EtcdWatcher {
    async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            if let Some(event) = self.pending.lock().await.pop_front() {
                return Ok(Some(event));
            }
            let response = self.stream.lock().await.message().await.map_err(|err| {
                Error::service_unavailable("go.micro.registry.etcd", err.to_string())
            })?;
            let Some(response) = response else {
                return Ok(None);
            };
            if response.canceled() {
                return Err(Error::service_unavailable(
                    "go.micro.registry.etcd",
                    response.cancel_reason().to_owned(),
                ));
            }
            if response.created() {
                *self.watch_id.lock().await = Some(response.watch_id());
            }
            let mut pending = self.pending.lock().await;
            push_events(&response, &mut pending);
            if let Some(event) = pending.pop_front() {
                return Ok(Some(event));
            }
        }
    }

    async fn stop(&mut self) -> Result<()> {
        let watch_id = *self.watch_id.lock().await;
        if let Some(watch_id) = watch_id {
            self.stream
                .lock()
                .await
                .cancel(watch_id)
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.registry.etcd", err.to_string())
                })?;
            *self.watch_id.lock().await = None;
        }
        Ok(())
    }
}

fn credentials_from_env(
    username: Option<String>,
    secret: Option<String>,
) -> Option<(String, String)> {
    match (username, secret) {
        (Some(username), Some(secret)) if !username.is_empty() && !secret.is_empty() => {
            Some((username, secret))
        }
        _ => None,
    }
}

/// Registers the etcd driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_registry(
        "etcd",
        Arc::new(|config: &micro_core::cmd::Config| {
            Ok(Arc::new(EtcdRegistry::new(&config.registry_address)) as Arc<dyn Registry>)
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use micro_core::registry::Node;

    #[test]
    fn stores_auth_credentials() {
        let registry = EtcdRegistry::new(&[]).with_auth("user", "pass");
        assert_eq!(registry.auth, Some(("user".to_owned(), "pass".to_owned())));
    }

    #[test]
    fn credentials_require_both_non_empty_environment_values() {
        assert_eq!(
            credentials_from_env(Some("user".to_owned()), Some("pass".to_owned())),
            Some(("user".to_owned(), "pass".to_owned()))
        );
        assert_eq!(credentials_from_env(Some("user".to_owned()), None), None);
        assert_eq!(credentials_from_env(None, Some("pass".to_owned())), None);
        assert_eq!(
            credentials_from_env(Some(String::new()), Some("pass".to_owned())),
            None
        );
        assert_eq!(
            credentials_from_env(Some("user".to_owned()), Some(String::new())),
            None
        );
    }

    #[tokio::test]
    async fn empty_services_are_rejected_like_go() {
        let registry = EtcdRegistry::new(&["127.0.0.1:1".to_owned()]);
        let error = registry
            .register(Service::default(), RegisterOptions::default())
            .await
            .expect_err("empty register");
        assert_eq!(error.code, 400);
        assert_eq!(error.detail, "Require at least one node");
        let error = registry
            .deregister(Service::default())
            .await
            .expect_err("empty deregister");
        assert_eq!(error.code, 400);
    }

    #[test]
    fn merging_repeated_records_deduplicates_nodes_and_keeps_all_nodes() {
        let node = Node {
            id: "node-1".to_owned(),
            address: "127.0.0.1:1001".to_owned(),
            ..Node::default()
        };
        let mut service = Service {
            name: "greeter".to_owned(),
            version: "v1".to_owned(),
            nodes: vec![node.clone()],
            ..Service::default()
        };
        merge_service(
            &mut service,
            Service {
                name: "greeter".to_owned(),
                version: "v1".to_owned(),
                nodes: vec![
                    node,
                    Node {
                        id: "node-2".to_owned(),
                        address: "127.0.0.1:1002".to_owned(),
                        ..Node::default()
                    },
                ],
                ..Service::default()
            },
        );
        assert_eq!(service.nodes.len(), 2);
    }

    #[test]
    fn groups_multiple_versions_without_mixing_nodes() {
        let services = group_by_version([
            Service {
                name: "greeter".to_owned(),
                version: "v1".to_owned(),
                nodes: vec![Node {
                    id: "v1-node".to_owned(),
                    address: "127.0.0.1:1001".to_owned(),
                    ..Node::default()
                }],
                ..Service::default()
            },
            Service {
                name: "greeter".to_owned(),
                version: "v2".to_owned(),
                nodes: vec![Node {
                    id: "v2-node".to_owned(),
                    address: "127.0.0.1:1002".to_owned(),
                    ..Node::default()
                }],
                ..Service::default()
            },
        ]);
        assert_eq!(services.len(), 2);
        assert_eq!(services["v1"].nodes[0].address, "127.0.0.1:1001");
        assert_eq!(services["v2"].nodes[0].address, "127.0.0.1:1002");
    }

    #[test]
    fn node_records_contain_exactly_one_node() {
        let service = Service {
            name: "greeter".to_owned(),
            version: "v1".to_owned(),
            metadata: BTreeMap::from([("region".to_owned(), "eu".to_owned())]),
            nodes: vec![
                Node {
                    id: "node-1".to_owned(),
                    address: "127.0.0.1:1001".to_owned(),
                    ..Node::default()
                },
                Node {
                    id: "node-2".to_owned(),
                    address: "127.0.0.1:1002".to_owned(),
                    ..Node::default()
                },
            ],
            ..Service::default()
        };
        let record = node_record(&service, &service.nodes[0]);
        assert_eq!(record.nodes.len(), 1);
        assert_eq!(record.nodes[0].id, "node-1");
        assert_eq!(record.metadata["region"], "eu");
        assert_eq!(
            node_key(&service.name, &service.nodes[0].id),
            "greeter/node-1"
        );
    }

    #[test]
    fn paths_are_stable() {
        assert_eq!(
            node_path("greeter", "node-1"),
            "/micro/registry/greeter/node-1"
        );
        assert_eq!(service_path("greeter"), "/micro/registry/greeter/");
    }

    #[tokio::test]
    async fn insecure_tls_is_rejected_before_connecting() {
        let registry =
            EtcdRegistry::new(&[]).with_tls(micro_core::transport::TlsOptions::insecure());
        let Err(error) = registry.client().await else {
            panic!("insecure TLS should be rejected");
        };
        assert_eq!(error.code, 400);
    }
}
