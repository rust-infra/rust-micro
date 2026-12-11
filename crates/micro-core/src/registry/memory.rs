//! In-memory registry, used by tests and `MICRO_REGISTRY=memory`.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{Event, EventType, RegisterOptions, Registry, Service, WatchOptions, Watcher};
use crate::errors::{Error, Result};

type WatchSender = mpsc::UnboundedSender<Event>;

/// In-process registry.
#[derive(Clone, Debug, Default)]
pub struct MemoryRegistry {
    services: Arc<Mutex<BTreeMap<String, Service>>>,
    watchers: Arc<Mutex<Vec<WatchSender>>>,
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
        Ok(())
    }

    async fn register(&self, service: Service, _opts: RegisterOptions) -> Result<()> {
        if service.name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.registry.memory",
                "service name is required",
            ));
        }
        let key = format!("{}/{}", service.name, service.version);
        let mut services = self.services.lock();
        let merged = match services.get(&key) {
            Some(existing) => {
                let mut merged = existing.clone();
                for node in &service.nodes {
                    if let Some(slot) = merged.nodes.iter_mut().find(|n| n.id == node.id) {
                        *slot = node.clone();
                    } else {
                        merged.nodes.push(node.clone());
                    }
                }
                if !service.endpoints.is_empty() {
                    merged.endpoints = service.endpoints.clone();
                }
                for (k, v) in &service.metadata {
                    merged.metadata.insert(k.clone(), v.clone());
                }
                merged
            }
            None => service.clone(),
        };
        services.insert(key, merged.clone());
        drop(services);
        self.broadcast(EventType::Create, &merged);
        Ok(())
    }

    async fn deregister(&self, service: Service) -> Result<()> {
        let key = format!("{}/{}", service.name, service.version);
        let mut services = self.services.lock();
        let mut removed = None;
        if let Some(existing) = services.get_mut(&key) {
            existing.nodes.retain(|node| {
                !service
                    .nodes
                    .iter()
                    .any(|candidate| candidate.id == node.id && candidate.address == node.address)
            });
            if existing.nodes.is_empty() {
                removed = services.remove(&key);
            } else {
                removed = Some(existing.clone());
            }
        }
        drop(services);
        if let Some(service) = removed {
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
            .filter(|(key, _)| {
                key.rsplit_once('/')
                    .is_some_and(|(service_name, _)| service_name == name)
            })
            .map(|(_, service)| service.clone())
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
        Ok(self.services.lock().values().cloned().collect())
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
        assert_eq!(event.kind, EventType::Create);
        assert_eq!(event.service.expect("service").name, "greeter");
    }

    #[tokio::test]
    async fn missing_service_is_not_found() {
        let registry = MemoryRegistry::new();
        let err = registry.get_service("nope").await.expect_err("missing");
        assert_eq!(err.code, 404);
    }
}
