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
use etcd_client::{Client, GetOptions, PutOptions};
use micro_core::{
    errors::{Error, Result},
    registry::{Event, RegisterOptions, Registry, Service, WatchOptions, Watcher},
};
use tokio::sync::Mutex;

const PREFIX: &str = "/micro/registry/";

/// etcd registry.
pub struct EtcdRegistry {
    endpoints: Vec<String>,
    client: Mutex<Option<Client>>,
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
            client: Mutex::new(None),
        }
    }

    async fn client(&self) -> Result<Client> {
        let mut client = self.client.lock().await;
        if let Some(client) = client.as_ref() {
            return Ok(client.clone());
        }
        let connected = Client::connect(self.endpoints.clone(), None)
            .await
            .map_err(|err| Error::service_unavailable("go.micro.registry.etcd", err.to_string()))?;
        *client = Some(connected.clone());
        Ok(connected)
    }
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
        let mut client = self.client().await?;
        let encoded = serde_json::to_vec(&service).map_err(|err| {
            Error::internal_server_error("go.micro.registry.etcd", err.to_string())
        })?;
        for node in &service.nodes {
            let mut put = PutOptions::new();
            if opts.ttl > 0 {
                let lease = client
                    .lease_grant(i64::try_from(opts.ttl).unwrap_or(i64::MAX), None)
                    .await
                    .map_err(|err| {
                        Error::service_unavailable("go.micro.registry.etcd", err.to_string())
                    })?;
                put = put.with_lease(lease.id());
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
        let mut client = self.client().await?;
        for node in &service.nodes {
            client
                .delete(node_path(&service.name, &node.id), None)
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.registry.etcd", err.to_string())
                })?;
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
        Ok(Box::new(EtcdWatcher {
            registry: Arc::new(Self::new(&self.endpoints)),
            service: opts.service,
            last: Mutex::new(BTreeMap::new()),
            pending: Mutex::new(VecDeque::new()),
        }))
    }

    fn string(&self) -> String {
        "etcd".to_owned()
    }
}

struct EtcdWatcher {
    registry: Arc<EtcdRegistry>,
    service: String,
    last: Mutex<BTreeMap<String, Service>>,
    pending: Mutex<VecDeque<Event>>,
}

#[async_trait]
impl Watcher for EtcdWatcher {
    async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            if let Some(event) = self.pending.lock().await.pop_front() {
                return Ok(Some(event));
            }
            let current = if self.service.is_empty() {
                self.registry.list_services().await?
            } else {
                match self.registry.get_services(&self.service).await {
                    Ok(services) => services,
                    Err(err) if err.code == 404 => Vec::new(),
                    Err(err) => return Err(err),
                }
            };
            let events = {
                let mut last = self.last.lock().await;
                let (events, snapshot) =
                    crate::registry_watch::diff_services("etcd", &last, current);
                *last = snapshot;
                events
            };
            let mut pending = self.pending.lock().await;
            pending.extend(events);
            if let Some(event) = pending.pop_front() {
                return Ok(Some(event));
            }
            drop(pending);
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    async fn stop(&mut self) -> Result<()> {
        Ok(())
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
    fn paths_are_stable() {
        assert_eq!(
            node_path("greeter", "node-1"),
            "/micro/registry/greeter/node-1"
        );
        assert_eq!(service_path("greeter"), "/micro/registry/greeter/");
    }
}
