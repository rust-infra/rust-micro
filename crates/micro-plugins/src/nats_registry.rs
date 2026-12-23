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
        Event, EventType, RegisterOptions, Registry, Service, WatchOptions, Watcher,
        merge::{self, MergePolicy, MetadataConflict},
    },
    util::{unique_id, unix_seconds},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Mutex, task::AbortHandle};

use crate::nats_connection::{CONNECT_TIMEOUT, ClientReuse, NatsConnection, NatsDriver};

const DEFAULT_QUERY_TOPIC: &str = "micro.registry.nats.query";
const DEFAULT_WATCH_TOPIC: &str = "micro.registry.nats.watch";
const DEFAULT_REGISTER_ACTION: &str = "create";
const DEFAULT_TIMEOUT: Duration = Duration::from_millis(100);
const RECONNECT_DELAY: Duration = Duration::from_millis(200);
const QUERY_POLICY: MergePolicy = MergePolicy {
    metadata: MetadataConflict::Keep,
    ..MergePolicy::REPLACE_EXISTING
};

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
    connection: NatsConnection,
    query_topic: String,
    watch_topic: String,
    register_action: String,
    timeout: Duration,
    state: Arc<Mutex<RegistryState>>,
    responders: StdMutex<BTreeMap<String, AbortHandle>>,
}

impl std::fmt::Debug for NatsRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsRegistry")
            .field("addresses", &self.connection.addresses())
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
            connection: NatsConnection::new(NatsDriver::Registry, ClientReuse::Cached, addresses),
            query_topic: DEFAULT_QUERY_TOPIC.to_owned(),
            watch_topic: DEFAULT_WATCH_TOPIC.to_owned(),
            register_action: DEFAULT_REGISTER_ACTION.to_owned(),
            timeout: DEFAULT_TIMEOUT,
            state: Arc::new(Mutex::new(RegistryState::default())),
            responders: StdMutex::new(BTreeMap::new()),
        }
    }

    /// Requires TLS, using the given certificate settings.
    #[must_use]
    pub fn with_tls(mut self, tls: micro_core::transport::TlsOptions) -> Self {
        self.connection.set_tls(tls);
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

    async fn ensure_responder(&self, name: &str) -> Result<()> {
        if self.responder_active(name) {
            return Ok(());
        }
        let (mut watch_client, mut subscriber, mut generation) =
            open_subscription(&self.connection, &self.query_topic).await?;
        let connection = self.connection.clone();
        let query_topic = self.query_topic.clone();
        let state = Arc::clone(&self.state);
        let service_name = name.to_owned();
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                loop {
                    while let Some(message) = subscriber.next().await {
                        let Ok(request) =
                            serde_json::from_slice::<RegistryResult>(&message.payload)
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
                            if let Err(err) = watch_client
                                .publish(reply.clone(), bytes::Bytes::from(payload))
                                .await
                            {
                                tracing::warn!(
                                    micro.registry = "nats",
                                    error = %err,
                                    "nats registry responder publish failed"
                                );
                                break;
                            }
                        }
                        let _ = watch_client.flush().await;
                    }

                    tracing::warn!(
                        micro.registry = "nats",
                        micro.topic = %query_topic,
                        "nats registry responder stream ended; resubscribing"
                    );
                    connection.invalidate(generation).await;
                    let mut delay = RECONNECT_DELAY;
                    loop {
                        match open_subscription(&connection, &query_topic).await {
                            Ok((client, reconnected, new_generation)) => {
                                watch_client = client;
                                subscriber = reconnected;
                                generation = new_generation;
                                tracing::info!(
                                    micro.registry = "nats",
                                    micro.topic = %query_topic,
                                    "nats registry responder resubscribed"
                                );
                                break;
                            }
                            Err(err) => {
                                tracing::warn!(
                                    micro.registry = "nats",
                                    micro.topic = %query_topic,
                                    error = %err.detail,
                                    "nats registry responder resubscribe failed; retrying"
                                );
                                tokio::time::sleep(delay).await;
                                delay = (delay * 2).min(Duration::from_secs(30));
                            }
                        }
                    }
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
        let (client, generation) = self.connection.client_with_generation().await?;
        let inbox = client.new_inbox();
        let mut subscriber = match client.subscribe(inbox.clone()).await {
            Ok(subscriber) => subscriber,
            Err(err) => {
                self.connection.invalidate(generation).await;
                return Err(registry_error("subscribe inbox", err));
            }
        };
        if let Err(err) = synchronize(&client).await {
            self.connection.invalidate(generation).await;
            return Err(err);
        }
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
        let publish = async {
            client
                .publish_with_reply(self.query_topic.clone(), inbox, bytes::Bytes::from(payload))
                .await
                .map_err(|err| registry_error("publish query", err))?;
            client
                .flush()
                .await
                .map_err(|err| registry_error("flush query", err))
        };
        match tokio::time::timeout(CONNECT_TIMEOUT, publish).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                self.connection.invalidate(generation).await;
                return Err(err);
            }
            Err(_) => {
                self.connection.invalidate(generation).await;
                return Err(Error::timeout(
                    "go.micro.registry.nats",
                    "query publish timed out",
                ));
            }
        }

        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut services = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let message = match tokio::time::timeout(remaining, subscriber.next()).await {
                Ok(Some(message)) => message,
                Ok(None) => {
                    self.connection.invalidate(generation).await;
                    return Err(registry_error("query", "subscription closed"));
                }
                Err(_) => break,
            };
            let Ok(service) = serde_json::from_slice::<Service>(&message.payload) else {
                continue;
            };
            services.push(service);
        }
        let _ = subscriber.unsubscribe().await;
        Ok(merge::group_records(
            services,
            |service| (service.name.clone(), service.version.clone()),
            QUERY_POLICY,
        )
        .into_values()
        .collect())
    }

    async fn publish_event(&self, action: &str, service: Service) -> Result<()> {
        let (client, generation) = self.connection.client_with_generation().await?;
        let payload = serde_json::to_vec(&RegistryResult {
            service: Some(service),
            action: action.to_owned(),
        })
        .map_err(|err| Error::internal_server_error("go.micro.registry.nats", err.to_string()))?;
        let result: Result<()> = async {
            client
                .publish(self.watch_topic.clone(), bytes::Bytes::from(payload))
                .await
                .map_err(|err| registry_error("publish watch event", err))?;
            synchronize(&client).await
        }
        .await;
        match result {
            Ok(()) => Ok(()),
            Err(err) => {
                self.connection.invalidate(generation).await;
                Err(err)
            }
        }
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
        let name = service.name.clone();
        let version = service.version.clone();
        let previous = {
            let mut state = self.state.lock().await;
            let previous = state
                .services
                .get(&name)
                .and_then(|versions| versions.get(&version))
                .cloned();
            let versions = state.services.entry(name.clone()).or_default();
            match versions.get_mut(&version) {
                Some(existing) => {
                    existing.merge_from(service.clone(), MergePolicy::REPLACE_EXISTING)
                }
                None => {
                    versions.insert(version.clone(), service.clone());
                }
            }
            previous
        };
        if let Err(err) = self.ensure_responder(&name).await {
            let mut state = self.state.lock().await;
            match previous {
                Some(previous) => {
                    state
                        .services
                        .entry(name)
                        .or_default()
                        .insert(version, previous);
                }
                None => {
                    let empty = if let Some(versions) = state.services.get_mut(&name) {
                        versions.remove(&version);
                        versions.is_empty()
                    } else {
                        false
                    };
                    if empty {
                        state.services.remove(&name);
                    }
                }
            }
            return Err(err);
        }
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
        let (_, subscriber, generation) =
            open_subscription(&self.connection, &self.watch_topic).await?;
        Ok(Box::new(NatsWatcher {
            connection: self.connection.clone(),
            watch_topic: self.watch_topic.clone(),
            subscriber: Mutex::new(Some(subscriber)),
            generation,
            service: opts.service,
            stopped: false,
        }))
    }

    fn string(&self) -> String {
        "nats".to_owned()
    }
}

struct NatsWatcher {
    connection: NatsConnection,
    watch_topic: String,
    subscriber: Mutex<Option<Subscriber>>,
    generation: u64,
    service: String,
    stopped: bool,
}

impl NatsWatcher {
    async fn resubscribe(&mut self) -> Result<()> {
        self.connection.invalidate(self.generation).await;
        let mut delay = RECONNECT_DELAY;
        loop {
            if self.stopped {
                return Ok(());
            }
            match open_subscription(&self.connection, &self.watch_topic).await {
                Ok((_, subscriber, generation)) => {
                    *self.subscriber.lock().await = Some(subscriber);
                    self.generation = generation;
                    tracing::info!(
                        micro.registry = "nats",
                        micro.topic = %self.watch_topic,
                        "nats watch resubscribed"
                    );
                    return Ok(());
                }
                Err(err) => {
                    tracing::warn!(
                        micro.registry = "nats",
                        micro.topic = %self.watch_topic,
                        error = %err.detail,
                        "nats watch resubscribe failed; retrying"
                    );
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        }
    }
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
                subscriber.next().await
            };
            let Some(message) = message else {
                if self.stopped {
                    return Ok(None);
                }
                tracing::warn!(
                    micro.registry = "nats",
                    micro.topic = %self.watch_topic,
                    "nats watch subscription stream ended; resubscribing"
                );
                self.resubscribe().await?;
                continue;
            };
            let result = match serde_json::from_slice::<RegistryResult>(&message.payload) {
                Ok(result) => result,
                Err(err) => {
                    tracing::warn!(
                        micro.registry = "nats",
                        error = %err,
                        "nats registry watch payload decode failed"
                    );
                    continue;
                }
            };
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

fn registry_error(action: &str, error: impl std::fmt::Display) -> Error {
    Error::service_unavailable("go.micro.registry.nats", format!("{action}: {error}"))
}

async fn open_subscription(
    connection: &NatsConnection,
    topic: &str,
) -> Result<(Client, Subscriber, u64)> {
    let (client, generation) = connection.client_with_generation().await?;
    let result: Result<Subscriber> = async {
        let subscriber = client
            .subscribe(topic.to_owned())
            .await
            .map_err(|err| registry_error("subscribe", err))?;
        synchronize(&client).await?;
        Ok(subscriber)
    }
    .await;
    match result {
        Ok(subscriber) => Ok((client, subscriber, generation)),
        Err(err) => {
            connection.invalidate(generation).await;
            Err(err)
        }
    }
}

async fn synchronize(client: &Client) -> Result<()> {
    let result = tokio::time::timeout(CONNECT_TIMEOUT, async {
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
        match subscriber.next().await {
            Some(_) => {
                let _ = subscriber.unsubscribe().await;
                Ok(())
            }
            None => Err(registry_error(
                "synchronize",
                "handshake subscription closed",
            )),
        }
    })
    .await;
    match result {
        Ok(inner) => inner,
        Err(_) => Err(Error::timeout(
            "go.micro.registry.nats",
            "NATS server handshake timed out",
        )),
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

    #[tokio::test]
    async fn register_rolls_back_state_when_responder_cannot_start() {
        let registry = NatsRegistry::new(&["nats://127.0.0.1:1".to_owned()]);
        let service = Service {
            name: "rollback".to_owned(),
            version: "v1".to_owned(),
            ..Service::default()
        };
        let result = registry.register(service, RegisterOptions::default()).await;
        assert!(result.is_err());
        assert!(registry.state.lock().await.services.is_empty());
    }

    fn test_nats_url() -> Option<String> {
        if std::env::var("MICRO_PLUGIN_INTEROP").is_err() {
            return None;
        }
        Some(std::env::var("MICRO_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned()))
    }

    #[tokio::test]
    async fn watch_resubscribes_after_stream_ends() {
        let Some(url) = test_nats_url() else {
            return;
        };
        let registry =
            NatsRegistry::new(std::slice::from_ref(&url)).with_timeout(Duration::from_secs(1));
        let name = micro_core::util::unique_id("unit-nats-watch");
        let mut watcher = registry
            .watch(WatchOptions {
                service: name.clone(),
                ..WatchOptions::default()
            })
            .await
            .expect("watch");
        let old = registry.connection.client().await.expect("client");
        old.drain().await.expect("drain");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let publisher = NatsRegistry::new(&[url]).with_timeout(Duration::from_secs(1));
        let service = Service {
            name: name.clone(),
            version: "v1".to_owned(),
            ..Service::default()
        };
        let publish = tokio::spawn(async move {
            for _ in 0..50 {
                let _ = publisher
                    .register(service.clone(), RegisterOptions::default())
                    .await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        let event = tokio::time::timeout(Duration::from_secs(15), watcher.next())
            .await
            .expect("watch resubscribe timeout")
            .expect("watch event")
            .expect("watch result");
        assert_eq!(
            event.service.as_ref().map(|service| service.name.as_str()),
            Some(name.as_str())
        );
        publish.abort();
        watcher.stop().await.expect("stop watcher");
    }

    #[tokio::test]
    async fn responder_resubscribes_after_stream_ends() {
        let Some(url) = test_nats_url() else {
            return;
        };
        let registry =
            NatsRegistry::new(std::slice::from_ref(&url)).with_timeout(Duration::from_secs(1));
        let direct = NatsRegistry::new(&[url]).with_timeout(Duration::from_millis(300));
        let name = micro_core::util::unique_id("unit-nats-responder");
        registry
            .register(
                Service {
                    name: name.clone(),
                    version: "v1".to_owned(),
                    ..Service::default()
                },
                RegisterOptions::default(),
            )
            .await
            .expect("register");
        direct.get_services(&name).await.expect("query before");
        let old = registry.connection.client().await.expect("client");
        old.drain().await.expect("drain");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if direct.get_services(&name).await.is_ok() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "nats responder did not resubscribe"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    #[tokio::test]
    async fn query_reports_closed_subscription_after_stream_ends() {
        use futures_util::StreamExt as _;

        let Some(url) = test_nats_url() else {
            return;
        };
        let registry = Arc::new(
            NatsRegistry::new(std::slice::from_ref(&url)).with_timeout(Duration::from_secs(10)),
        );
        let old = registry.connection.client().await.expect("client");
        let direct = async_nats::connect(url).await.expect("direct");
        let mut observer = direct
            .subscribe("micro.registry.nats.query")
            .await
            .expect("observe queries");
        direct.flush().await.expect("flush observer");
        let name = micro_core::util::unique_id("unit-nats-query");
        let task = {
            let registry = Arc::clone(&registry);
            tokio::spawn(async move { registry.get_services(&name).await })
        };
        let _ = tokio::time::timeout(Duration::from_secs(5), observer.next())
            .await
            .expect("query publish timeout")
            .expect("observer stream");
        tokio::time::sleep(Duration::from_millis(100)).await;
        old.drain().await.expect("drain");
        let result = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("query did not return")
            .expect("query task");
        let error = result.expect_err("query should fail");
        assert!(
            error.detail.contains("subscription closed"),
            "unexpected query detail: {}",
            error.detail
        );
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
}
