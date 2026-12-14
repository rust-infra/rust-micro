//! In-memory registry, used by tests and `MICRO_REGISTRY=memory`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{Event, EventType, RegisterOptions, Registry, Service, WatchOptions, Watcher};
use crate::errors::{Error, Result};

type WatchSender = mpsc::UnboundedSender<Event>;

const TTL_PRUNE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Debug)]
struct NodeState {
    last_seen: tokio::time::Instant,
    ttl: Duration,
}

#[derive(Clone, Debug)]
struct MemoryRecord {
    service: Service,
    nodes: BTreeMap<String, NodeState>,
}

/// In-process registry.
#[derive(Clone, Debug, Default)]
pub struct MemoryRegistry {
    services: Arc<Mutex<BTreeMap<String, MemoryRecord>>>,
    watchers: Arc<Mutex<Vec<WatchSender>>>,
    pruner_started: Arc<AtomicBool>,
}

impl MemoryRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn broadcast(&self, kind: EventType, service: &Service) {
        let event = Event {
            id: crate::util::unique_id(""),
            kind,
            timestamp: crate::util::unix_seconds(),
            service: Some(service.clone()),
        };
        self.watchers
            .lock()
            .retain(|sender| sender.send(event.clone()).is_ok());
    }

    fn ensure_pruner(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.pruner_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let services = Arc::downgrade(&self.services);
        handle.spawn(async move {
            let mut interval = tokio::time::interval(TTL_PRUNE_INTERVAL);
            loop {
                interval.tick().await;
                let Some(services) = services.upgrade() else {
                    break;
                };
                prune_expired(&services);
            }
        });
    }

    /// Number of registered services; useful in tests.
    #[must_use]
    pub fn len(&self) -> usize {
        self.services.lock().len()
    }

    /// Whether nothing is registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.services.lock().is_empty()
    }
}

#[async_trait]
impl Registry for MemoryRegistry {
    async fn init(&self) -> Result<()> {
        self.ensure_pruner();
        Ok(())
    }

    async fn register(&self, service: Service, opts: RegisterOptions) -> Result<()> {
        if service.name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.registry.memory",
                "service name is required",
            ));
        }
        self.ensure_pruner();
        let key = format!("{}/{}", service.name, service.version);
        let ttl = Duration::from_secs(opts.ttl);
        let now = tokio::time::Instant::now();
        let mut services = self.services.lock();
        let event = match services.get_mut(&key) {
            None => {
                let mut record = MemoryRecord {
                    service: service.clone(),
                    nodes: BTreeMap::new(),
                };
                for node in &service.nodes {
                    record.nodes.insert(
                        node.id.clone(),
                        NodeState {
                            last_seen: now,
                            ttl,
                        },
                    );
                }
                services.insert(key, record);
                Some(service)
            }
            Some(record) => {
                let mut added = false;
                for node in &service.nodes {
                    if let Some(state) = record.nodes.get_mut(&node.id) {
                        state.last_seen = now;
                        state.ttl = ttl;
                        continue;
                    }
                    record.nodes.insert(
                        node.id.clone(),
                        NodeState {
                            last_seen: now,
                            ttl,
                        },
                    );
                    record.service.nodes.push(node.clone());
                    added = true;
                }
                added.then_some(service)
            }
        };
        drop(services);
        if let Some(service) = event {
            self.broadcast(EventType::Update, &service);
        }
        Ok(())
    }

    async fn deregister(&self, service: Service) -> Result<()> {
        let key = format!("{}/{}", service.name, service.version);
        let mut services = self.services.lock();
        let name_exists = services.keys().any(|key| service_name(key) == service.name);
        if let Some(record) = services.get_mut(&key) {
            let removed: BTreeSet<&str> =
                service.nodes.iter().map(|node| node.id.as_str()).collect();
            if !removed.is_empty() {
                record
                    .service
                    .nodes
                    .retain(|node| !removed.contains(node.id.as_str()));
                record.nodes.retain(|id, _| !removed.contains(id.as_str()));
            }
            if record.service.nodes.is_empty() {
                services.remove(&key);
            }
        }
        drop(services);
        if name_exists {
            self.broadcast(EventType::Delete, &service);
        }
        Ok(())
    }

    async fn get_service(&self, name: &str) -> Result<Service> {
        let services = self.get_services(name).await?;
        services.into_iter().next().ok_or_else(|| {
            Error::not_found(
                "go.micro.registry.memory",
                format!("service {name} not found"),
            )
        })
    }

    async fn get_services(&self, name: &str) -> Result<Vec<Service>> {
        let services = self.services.lock();
        let matches: Vec<Service> = services
            .iter()
            .filter(|(key, _)| service_name(key) == name)
            .map(|(_, record)| record.service.clone())
            .collect();
        if matches.is_empty() {
            return Err(Error::not_found(
                "go.micro.registry.memory",
                format!("service {name} not found"),
            ));
        }
        Ok(matches)
    }

    async fn list_services(&self) -> Result<Vec<Service>> {
        Ok(self
            .services
            .lock()
            .values()
            .map(|record| record.service.clone())
            .collect())
    }

    async fn watch(&self, opts: WatchOptions) -> Result<Box<dyn Watcher>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.watchers.lock().push(tx);
        Ok(Box::new(MemoryWatcher {
            rx,
            filter: (!opts.service.is_empty()).then_some(opts.service),
        }))
    }

    fn string(&self) -> String {
        "memory".to_owned()
    }
}

struct MemoryWatcher {
    rx: mpsc::UnboundedReceiver<Event>,
    filter: Option<String>,
}

fn service_name(key: &str) -> &str {
    key.rsplit_once('/').map_or(key, |(name, _)| name)
}

fn prune_expired(services: &Mutex<BTreeMap<String, MemoryRecord>>) {
    let mut services = services.lock();
    for record in services.values_mut() {
        let expired: Vec<String> = record
            .nodes
            .iter()
            .filter(|(_, state)| !state.ttl.is_zero() && state.last_seen.elapsed() > state.ttl)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            record.nodes.remove(&id);
            record.service.nodes.retain(|node| node.id != id);
        }
    }
}

#[async_trait]
impl Watcher for MemoryWatcher {
    async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            match self.rx.recv().await {
                None => return Ok(None),
                Some(event) => {
                    let matches = self.filter.as_ref().is_none_or(|name| {
                        event
                            .service
                            .as_ref()
                            .is_some_and(|service| &service.name == name)
                    });
                    if matches {
                        return Ok(Some(event));
                    }
                }
            }
        }
    }

    async fn stop(&mut self) -> Result<()> {
        self.rx.close();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::Node;

    fn service(name: &str, address: &str) -> Service {
        Service {
            name: name.to_owned(),
            version: "latest".to_owned(),
            nodes: vec![Node {
                id: format!("{name}-1"),
                address: address.to_owned(),
                ..Node::default()
            }],
            ..Service::default()
        }
    }

    #[tokio::test]
    async fn registers_and_finds_services() {
        let registry = MemoryRegistry::new();
        registry
            .register(
                service("greeter", "127.0.0.1:8080"),
                RegisterOptions::default(),
            )
            .await
            .expect("register");

        let found = registry.get_service("greeter").await.expect("get");
        assert_eq!(found.address(), Some("127.0.0.1:8080"));
        assert_eq!(registry.list_services().await.expect("list").len(), 1);
    }

    #[tokio::test]
    async fn get_service_does_not_mix_versions() {
        let registry = MemoryRegistry::new();
        for (version, address) in [("v1", "127.0.0.1:1001"), ("v2", "127.0.0.1:1002")] {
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
        assert_eq!(registry.get_services("multi").await.expect("all").len(), 2);
        let found = registry.get_service("multi").await.expect("one");
        assert_eq!(found.version, "v1");
        assert_eq!(found.nodes.len(), 1);
        assert_eq!(found.address(), Some("127.0.0.1:1001"));
    }

    #[tokio::test]
    async fn deregisters_only_the_given_node() {
        let registry = MemoryRegistry::new();
        registry
            .register(
                service("greeter", "127.0.0.1:8080"),
                RegisterOptions::default(),
            )
            .await
            .expect("register");

        let mut second = service("greeter", "127.0.0.1:8081");
        second.nodes[0].id = "greeter-2".to_owned();
        registry
            .register(second, RegisterOptions::default())
            .await
            .expect("register");

        let mut remove = service("greeter", "127.0.0.1:8080");
        remove.nodes.truncate(1);
        registry.deregister(remove).await.expect("deregister");

        let found = registry.get_service("greeter").await.expect("get");
        assert_eq!(found.nodes.len(), 1);
        assert_eq!(found.address(), Some("127.0.0.1:8081"));
    }

    #[tokio::test]
    async fn watchers_receive_events() {
        let registry = MemoryRegistry::new();
        let mut watcher = registry
            .watch(WatchOptions::default())
            .await
            .expect("watch");

        registry
            .register(
                service("greeter", "127.0.0.1:8080"),
                RegisterOptions::default(),
            )
            .await
            .expect("register");

        let event = watcher.next().await.expect("next").expect("event");
        assert_eq!(event.kind, EventType::Update);
        assert_eq!(event.service.expect("service").name, "greeter");
    }

    #[tokio::test]
    async fn existing_nodes_only_refresh_and_keep_their_address() {
        let registry = MemoryRegistry::new();
        registry
            .register(
                service("greeter", "127.0.0.1:8080"),
                RegisterOptions {
                    ttl: 60,
                    ..RegisterOptions::default()
                },
            )
            .await
            .expect("register");
        let mut watcher = registry
            .watch(WatchOptions::default())
            .await
            .expect("watch");

        let mut changed = service("greeter", "127.0.0.1:9999");
        changed.nodes[0]
            .metadata
            .insert("role".to_owned(), "new".to_owned());
        registry
            .register(
                changed,
                RegisterOptions {
                    ttl: 60,
                    ..RegisterOptions::default()
                },
            )
            .await
            .expect("refresh");

        let found = registry.get_service("greeter").await.expect("get");
        assert_eq!(found.address(), Some("127.0.0.1:8080"));
        assert!(found.nodes[0].metadata.is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), watcher.next())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn deregister_removes_nodes_by_id_and_emits_delete() {
        let registry = MemoryRegistry::new();
        let mut registered = service("greeter", "127.0.0.1:8080");
        registered.nodes.push(crate::registry::Node {
            id: "greeter-2".to_owned(),
            address: "127.0.0.1:8081".to_owned(),
            ..crate::registry::Node::default()
        });
        let mut watcher = registry
            .watch(WatchOptions::default())
            .await
            .expect("watch");
        registry
            .register(registered, RegisterOptions::default())
            .await
            .expect("register");
        let created = watcher.next().await.expect("next").expect("event");
        assert_eq!(created.kind, EventType::Update);

        let remove = service("greeter", "10.0.0.1");
        registry.deregister(remove).await.expect("deregister");

        let found = registry.get_service("greeter").await.expect("get");
        assert_eq!(found.nodes.len(), 1);
        assert_eq!(found.address(), Some("127.0.0.1:8081"));
        let deleted = watcher.next().await.expect("next").expect("event");
        assert_eq!(deleted.kind, EventType::Delete);
        assert_eq!(deleted.service.expect("service").name, "greeter");
    }

    #[tokio::test]
    async fn deregister_of_an_unknown_service_emits_no_event() {
        let registry = MemoryRegistry::new();
        let mut watcher = registry
            .watch(WatchOptions::default())
            .await
            .expect("watch");
        registry
            .deregister(service("missing", "127.0.0.1:1"))
            .await
            .expect("deregister");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), watcher.next())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn expired_nodes_are_pruned_like_go() {
        let registry = MemoryRegistry::new();
        registry
            .register(
                service("greeter", "127.0.0.1:8080"),
                RegisterOptions {
                    ttl: 1,
                    ..RegisterOptions::default()
                },
            )
            .await
            .expect("register");
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let found = registry
            .get_service("greeter")
            .await
            .expect("record remains");
        assert!(found.nodes.is_empty());
    }

    #[tokio::test]
    async fn missing_service_is_not_found() {
        let registry = MemoryRegistry::new();
        let err = registry.get_service("nope").await.expect_err("missing");
        assert_eq!(err.code, 404);
    }
}
