//! NATS registry driver.
//!
//! The protocol matches `go-micro.dev/v5/registry/nats` using broadcast
//! request/reply queries and watch events over NATS subjects.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use async_nats::{Client, Subscriber};
use async_trait::async_trait;
use futures_util::StreamExt as _;
use micro_core::{
    errors::{Error, Result},
    registry::{
        Endpoint, Event, EventType, Node, RegisterOptions, Registry, Service, WatchOptions, Watcher,
    },
    util::{unique_id, unix_seconds},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Mutex, task::AbortHandle};

const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_QUERY_TOPIC: &str = "micro.registry.nats.query";
const DEFAULT_WATCH_TOPIC: &str = "micro.registry.nats.watch";
const DEFAULT_REGISTER_ACTION: &str = "create";
const DEFAULT_TIMEOUT: Duration = Duration::from_millis(100);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct RegistryResult {
    #[serde(rename = "Service", default)]
    service: Option<Service>,
    #[serde(rename = "Action", default)]
    action: String,
}

#[derive(Default)]
struct RegistryState {
    services: BTreeMap<String, BTreeMap<String, Service>>,
}

/// NATS registry using go-micro's broadcast query protocol.
pub struct NatsRegistry {
    addresses: Vec<String>,
    tls: Option<Arc<micro_core::transport::TlsOptions>>,
    query_topic: String,
    watch_topic: String,
    register_action: String,
    timeout: Duration,
    client: Mutex<Option<Client>>,
    state: Arc<Mutex<RegistryState>>,
    responders: StdMutex<BTreeMap<String, AbortHandle>>,
}

impl std::fmt::Debug for NatsRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsRegistry")
            .field("addresses", &self.addresses)
            .field("query_topic", &self.query_topic)
            .field("watch_topic", &self.watch_topic)
            .finish()
    }
}

impl NatsRegistry {
    /// Creates a registry from one or more NATS server URLs.
    ///
    /// Missing schemes default to `nats://`; an empty list uses
    /// `nats://127.0.0.1:4222`.
    #[must_use]
    pub fn new(addresses: &[String]) -> Self {
        Self {
            addresses: normalize_addresses(addresses),
            tls: None,
            query_topic: DEFAULT_QUERY_TOPIC.to_owned(),
            watch_topic: DEFAULT_WATCH_TOPIC.to_owned(),
            register_action: DEFAULT_REGISTER_ACTION.to_owned(),
            timeout: DEFAULT_TIMEOUT,
            client: Mutex::new(None),
            state: Arc::new(Mutex::new(RegistryState::default())),
            responders: StdMutex::new(BTreeMap::new()),
        }
    }

    /// Requires TLS, using the given certificate settings.
    #[must_use]
    pub fn with_tls(mut self, tls: micro_core::transport::TlsOptions) -> Self {
        self.tls = Some(Arc::new(tls));
        self
    }

    /// Overrides the go-micro query and watch subjects.
    #[must_use]
    pub fn with_topics(
        mut self,
        query_topic: impl Into<String>,
        watch_topic: impl Into<String>,
    ) -> Self {
        self.query_topic = query_topic.into();
        self.watch_topic = watch_topic.into();
        self
    }

    /// Sets how long broadcast queries wait for responses.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the action published on registration (`create`, `update`, or `put`).
    #[must_use]
    pub fn with_register_action(mut self, action: impl Into<String>) -> Self {
        self.register_action = action.into();
        self
    }

    async fn client(&self) -> Result<Client> {
        let mut client = self.client.lock().await;
        if let Some(client) = client.as_ref() {
            return Ok(client.clone());
        }
        let mut options = async_nats::ConnectOptions::new().connection_timeout(CONNECT_TIMEOUT);
        if let Some(tls) = &self.tls {
            options = options
                .require_tls(true)
                .tls_client_config(micro_core::transport::tls::client_config(tls)?);
        }
        let connected = options
            .connect(&self.addresses)
            .await
            .map_err(|err| registry_error("connect", err))?;
        *client = Some(connected.clone());
        Ok(connected)
    }

    async fn ensure_responder(&self, name: &str) -> Result<()> {
        if self.responder_active(name) {
            return Ok(());
        }
        let client = self.client().await?;
        let mut subscriber = client
            .subscribe(self.query_topic.clone())
            .await
            .map_err(|err| registry_error("subscribe query", err))?;
        synchronize(&client).await?;
        let state = Arc::clone(&self.state);
        let service_name = name.to_owned();
        let watch_client = client.clone();
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                while let Some(message) = subscriber.next().await {
                    let Ok(request) = serde_json::from_slice::<RegistryResult>(&message.payload)
                    else {
                        continue;
                    };
                    let Some(reply) = message.reply else {
                        continue;
                    };
                    let requested_name = request
                        .service
                        .as_ref()
                        .map(|service| service.name.as_str());
                    let matches = match request.action.as_str() {
                        "get" => requested_name == Some(service_name.as_str()),
                        "list" => true,
                        _ => false,
                    };
                    if !matches {
                        continue;
                    }
                    let services = {
                        let state = state.lock().await;
                        state
                            .services
                            .get(&service_name)
                            .map(|versions| versions.values().cloned().collect::<Vec<_>>())
                            .unwrap_or_default()
                    };
                    for service in services {
                        let Ok(payload) = serde_json::to_vec(&service) else {
                            continue;
                        };
                        if watch_client
                            .publish(reply.clone(), bytes::Bytes::from(payload))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    let _ = watch_client.flush().await;
                }
            },
            tracing::Span::current(),
        ));
        let abort = task.abort_handle();
        let mut responders = self
            .responders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = responders.get(name)
            && !existing.is_finished()
        {
            abort.abort();
            return Ok(());
        }
        responders.insert(name.to_owned(), abort);
        Ok(())
    }

    fn responder_active(&self, name: &str) -> bool {
        self.responders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .is_some_and(|responder| !responder.is_finished())
    }

    fn stop_responder(&self, name: &str) {
        let responder = self
            .responders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(name);
        if let Some(responder) = responder {
            responder.abort();
        }
    }

    async fn query(&self, service: Option<&str>) -> Result<Vec<Service>> {
        let client = self.client().await?;
        let inbox = client.new_inbox();
        let mut subscriber = client
            .subscribe(inbox.clone())
            .await
            .map_err(|err| registry_error("subscribe inbox", err))?;
        synchronize(&client).await?;
        let request = RegistryResult {
            service: service.map(|name| Service {
                name: name.to_owned(),
                ..Service::default()
            }),
            action: if service.is_some() {
                "get".to_owned()
            } else {
                "list".to_owned()
            },
        };
        let payload = serde_json::to_vec(&request).map_err(|err| {
            Error::internal_server_error("go.micro.registry.nats", err.to_string())
        })?;
        client
            .publish_with_reply(self.query_topic.clone(), inbox, bytes::Bytes::from(payload))
            .await
            .map_err(|err| registry_error("publish query", err))?;
        client
            .flush()
            .await
            .map_err(|err| registry_error("flush query", err))?;

        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut services = BTreeMap::<(String, String), Service>::new();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let message = match tokio::time::timeout(remaining, subscriber.next()).await {
                Ok(Some(message)) => message,
                Ok(None) | Err(_) => break,
            };
            let Ok(service) = serde_json::from_slice::<Service>(&message.payload) else {
                continue;
            };
            let key = (service.name.clone(), service.version.clone());
            if let Some(existing) = services.get_mut(&key) {
                merge_query_service(existing, service);
            } else {
                services.insert(key, service);
            }
        }
        let _ = subscriber.unsubscribe().await;
        Ok(services.into_values().collect())
    }

    async fn publish_event(&self, action: &str, service: Service) -> Result<()> {
        let client = self.client().await?;
        let payload = serde_json::to_vec(&RegistryResult {
            service: Some(service),
            action: action.to_owned(),
        })
        .map_err(|err| Error::internal_server_error("go.micro.registry.nats", err.to_string()))?;
        client
            .publish(self.watch_topic.clone(), bytes::Bytes::from(payload))
            .await
            .map_err(|err| registry_error("publish watch event", err))?;
        synchronize(&client).await
    }
}

impl Drop for NatsRegistry {
    fn drop(&mut self) {
        let responders = self
            .responders
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for responder in responders.values() {
            responder.abort();
        }
    }
}

#[async_trait]
impl Registry for NatsRegistry {
    #[tracing::instrument(name = "registry.init", skip(self), fields(micro.registry = "nats"), err)]
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    #[tracing::instrument(
        name = "registry.register",
        skip(self, service, opts),
        fields(micro.registry = "nats", micro.service = %service.name),
        err
    )]
    async fn register(&self, service: Service, opts: RegisterOptions) -> Result<()> {
        let _ = opts;
        {
            let mut state = self.state.lock().await;
            let versions = state.services.entry(service.name.clone()).or_default();
            match versions.get_mut(&service.version) {
                Some(existing) => merge_registration(existing, service.clone()),
                None => {
                    versions.insert(service.version.clone(), service.clone());
                }
            }
        }
        self.ensure_responder(&service.name).await?;
        self.publish_event(&self.register_action, service).await
    }

    #[tracing::instrument(
        name = "registry.deregister",
        skip(self, service),
        fields(micro.registry = "nats", micro.service = %service.name),
        err
    )]
    async fn deregister(&self, service: Service) -> Result<()> {
        let empty = {
            let mut state = self.state.lock().await;
            let empty = if let Some(versions) = state.services.get_mut(&service.name) {
                if let Some(version) = versions.get_mut(&service.version) {
                    let removed: BTreeSet<_> =
                        service.nodes.iter().map(|node| node.id.as_str()).collect();
                    version
                        .nodes
                        .retain(|node| !removed.contains(node.id.as_str()));
                    if version.nodes.is_empty() {
                        versions.remove(&service.version);
                    }
                }
                versions.is_empty()
            } else {
                false
            };
            if empty {
                state.services.remove(&service.name);
            }
            empty
        };
        if empty {
            self.stop_responder(&service.name);
        }
        self.publish_event("delete", service).await
    }

    #[tracing::instrument(
        name = "registry.get_service",
        skip(self),
        fields(micro.registry = "nats", micro.service = %name),
        err
    )]
    async fn get_service(&self, name: &str) -> Result<Service> {
        let services = self.get_services(name).await?;
        services.into_iter().next().ok_or_else(|| {
            Error::not_found(
                "go.micro.registry.nats",
                format!("service {name} not found"),
            )
        })
    }

    #[tracing::instrument(
        name = "registry.get_services",
        skip(self),
        fields(micro.registry = "nats", micro.service = %name),
        err
    )]
    async fn get_services(&self, name: &str) -> Result<Vec<Service>> {
        let services = self.query(Some(name)).await?;
        if services.is_empty() {
            return Err(Error::not_found(
                "go.micro.registry.nats",
                format!("service {name} not found"),
            ));
        }
        Ok(services)
    }

    #[tracing::instrument(name = "registry.list_services", skip(self), fields(micro.registry = "nats"), err)]
    async fn list_services(&self) -> Result<Vec<Service>> {
        let services = self.query(None).await?;
        let mut names = BTreeMap::<String, Service>::new();
        for service in services {
            names.insert(
                service.name.clone(),
                Service {
                    name: service.name,
                    version: service.version,
                    ..Service::default()
                },
            );
        }
        Ok(names.into_values().collect())
    }

    #[tracing::instrument(
        name = "registry.watch",
        skip(self, opts),
        fields(micro.registry = "nats", micro.service = %opts.service),
        err
    )]
    async fn watch(&self, opts: WatchOptions) -> Result<Box<dyn Watcher>> {
        let client = self.client().await?;
        let subscriber = client
            .subscribe(self.watch_topic.clone())
            .await
            .map_err(|err| registry_error("subscribe watch", err))?;
        synchronize(&client).await?;
        Ok(Box::new(NatsWatcher {
            subscriber: Mutex::new(Some(subscriber)),
            service: opts.service,
            stopped: false,
        }))
    }

    fn string(&self) -> String {
        "nats".to_owned()
    }
}

struct NatsWatcher {
    subscriber: Mutex<Option<Subscriber>>,
    service: String,
    stopped: bool,
}

#[async_trait]
impl Watcher for NatsWatcher {
    async fn next(&mut self) -> Result<Option<Event>> {
        if self.stopped {
            return Ok(None);
        }
        loop {
            let message = {
                let mut subscriber = self.subscriber.lock().await;
                let Some(subscriber) = subscriber.as_mut() else {
                    return Ok(None);
                };
                match subscriber.next().await {
                    Some(message) => message,
                    None => return Ok(None),
                }
            };
            let result = serde_json::from_slice::<RegistryResult>(&message.payload)
                .map_err(|err| Error::bad_request("go.micro.registry.nats", err.to_string()))?;
            let Some(service) = result.service else {
                continue;
            };
            if !self.service.is_empty() && service.name != self.service {
                continue;
            }
            let Some(kind) = watch_event_type(&result.action) else {
                continue;
            };
            return Ok(Some(Event {
                id: unique_id("nats"),
                kind,
                timestamp: unix_seconds(),
                service: Some(service),
            }));
        }
    }

    async fn stop(&mut self) -> Result<()> {
        self.stopped = true;
        let subscriber = self.subscriber.lock().await.take();
        if let Some(mut subscriber) = subscriber {
            subscriber
                .unsubscribe()
                .await
                .map_err(|err| registry_error("unsubscribe watch", err))?;
        }
        Ok(())
    }
}

/// Maps a go-micro NATS watch action to a registry event kind.
///
/// `put` is an upsert, so it is surfaced as an update rather than discarded.
fn watch_event_type(action: &str) -> Option<EventType> {
    if action.eq_ignore_ascii_case("create") {
        Some(EventType::Create)
    } else if action.eq_ignore_ascii_case("update") || action.eq_ignore_ascii_case("put") {
        Some(EventType::Update)
    } else if action.eq_ignore_ascii_case("delete") {
        Some(EventType::Delete)
    } else {
        None
    }
}

fn normalize_addresses(addresses: &[String]) -> Vec<String> {
    let addresses: Vec<_> = addresses
        .iter()
        .flat_map(|address| address.split(','))
        .map(str::trim)
        .filter(|address| !address.is_empty())
        .map(|address| {
            if address.starts_with("nats://") || address.starts_with("tls://") {
                address.to_owned()
            } else {
                format!("nats://{address}")
            }
        })
        .collect();
    if addresses.is_empty() {
        vec![DEFAULT_NATS_URL.to_owned()]
    } else {
        addresses
    }
}

fn registry_error(action: &str, error: impl std::fmt::Display) -> Error {
    Error::service_unavailable("go.micro.registry.nats", format!("{action}: {error}"))
}

async fn synchronize(client: &Client) -> Result<()> {
    let inbox = client.new_inbox();
    let mut subscriber = client
        .subscribe(inbox.clone())
        .await
        .map_err(|err| registry_error("subscribe handshake", err))?;
    client
        .publish(inbox, bytes::Bytes::new())
        .await
        .map_err(|err| registry_error("publish handshake", err))?;
    client
        .flush()
        .await
        .map_err(|err| registry_error("flush handshake", err))?;
    match tokio::time::timeout(CONNECT_TIMEOUT, subscriber.next()).await {
        Ok(Some(_)) => {
            let _ = subscriber.unsubscribe().await;
            Ok(())
        }
        Ok(None) => Err(registry_error(
            "synchronize",
            "handshake subscription closed",
        )),
        Err(_) => Err(Error::timeout(
            "go.micro.registry.nats",
            "NATS server handshake timed out",
        )),
    }
}

fn merge_registration(existing: &mut Service, incoming: Service) {
    for (key, value) in incoming.metadata {
        existing.metadata.insert(key, value);
    }
    merge_endpoints(&mut existing.endpoints, incoming.endpoints);
    merge_nodes(&mut existing.nodes, incoming.nodes);
}

fn merge_query_service(existing: &mut Service, incoming: Service) {
    for (key, value) in incoming.metadata {
        existing.metadata.entry(key).or_insert(value);
    }
    merge_endpoints(&mut existing.endpoints, incoming.endpoints);
    merge_nodes(&mut existing.nodes, incoming.nodes);
}

fn merge_endpoints(existing: &mut Vec<Endpoint>, incoming: Vec<Endpoint>) {
    for endpoint in incoming {
        if let Some(current) = existing
            .iter_mut()
            .find(|current| current.name == endpoint.name)
        {
            *current = endpoint;
        } else {
            existing.push(endpoint);
        }
    }
}

fn merge_nodes(existing: &mut Vec<Node>, incoming: Vec<Node>) {
    for node in incoming {
        if let Some(current) = existing.iter_mut().find(|current| current.id == node.id) {
            *current = node;
        } else {
            existing.push(node);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_action_is_configurable() {
        let registry = NatsRegistry::new(&[]).with_register_action("put");
        assert_eq!(registry.register_action, "put");
    }

    #[test]
    fn put_action_maps_to_update() {
        assert_eq!(watch_event_type("create"), Some(EventType::Create));
        assert_eq!(watch_event_type("update"), Some(EventType::Update));
        assert_eq!(watch_event_type("put"), Some(EventType::Update));
        assert_eq!(watch_event_type("PUT"), Some(EventType::Update));
        assert_eq!(watch_event_type("delete"), Some(EventType::Delete));
        assert_eq!(watch_event_type("unknown"), None);
    }

    #[test]
    fn query_envelope_uses_go_field_names() {
        let json = serde_json::to_value(RegistryResult {
            action: "get".to_owned(),
            service: Some(Service {
                name: "greeter".to_owned(),
                ..Service::default()
            }),
        })
        .expect("serialize");
        assert_eq!(json["Action"], "get");
        assert_eq!(json["Service"]["name"], "greeter");
        assert!(json.get("action").is_none());
        assert!(json.get("service").is_none());
    }

    #[test]
    fn watch_result_maps_go_actions() {
        let result: RegistryResult = serde_json::from_str(
            r#"{"Service":{"name":"greeter","version":"v1"},"Action":"delete"}"#,
        )
        .expect("deserialize");
        assert_eq!(result.action, "delete");
        assert_eq!(result.service.expect("service").name, "greeter");
    }

    #[test]
    fn addresses_default_and_normalize() {
        assert_eq!(normalize_addresses(&[]), [DEFAULT_NATS_URL]);
        assert_eq!(
            normalize_addresses(&["127.0.0.1:4222, tls://nats:4222".to_owned()]),
            ["nats://127.0.0.1:4222", "tls://nats:4222"]
        );
    }
}
