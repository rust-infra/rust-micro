//! Consul registry driver.
//!
//! Tags use the same `v-`, `e-`, and `t-` zlib/hex encoding as
//! `go-micro`'s Consul plugin, so Go and Rust nodes read each other's records.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::Write as _,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use flate2::{Compression, write::ZlibEncoder};
use micro_core::{
    errors::{Error, Result},
    registry::{
        Endpoint, Event, EventType, Node, RegisterOptions, Registry, Service, WatchOptions,
        Watcher,
        merge::{self, MergePolicy},
    },
    util::{unique_id, unix_seconds},
};
use serde::Deserialize;
use tokio::{
    sync::{Mutex, mpsc, watch},
    time::Instant,
};

const WATCH_RETRY_DELAY: Duration = Duration::from_secs(2);

fn null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Consul registry.
pub struct ConsulRegistry {
    base: String,
    client: reqwest::Client,
    hashes: Mutex<BTreeMap<String, (Vec<u8>, Instant)>>,
    stale: bool,
    datacenter: Option<String>,
}

impl std::fmt::Debug for ConsulRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsulRegistry")
            .field("base", &self.base)
            .field("stale", &self.stale)
            .field("datacenter", &self.datacenter)
            .finish()
    }
}

impl ConsulRegistry {
    /// Creates a registry from `addresses` (default `http://127.0.0.1:8500`).
    #[must_use]
    pub fn new(addresses: &[String]) -> Self {
        let base = addresses.first().map_or_else(
            || "http://127.0.0.1:8500".to_owned(),
            |address| {
                if address.starts_with("http://") || address.starts_with("https://") {
                    address.clone()
                } else {
                    format!("http://{address}")
                }
            },
        );
        Self {
            base: base.trim_end_matches('/').to_owned(),
            client: reqwest::Client::new(),
            hashes: Mutex::new(BTreeMap::new()),
            stale: true,
            datacenter: None,
        }
    }

    /// Enables or disables stale reads, matching Go's `consul_allow_stale`.
    #[must_use]
    pub fn with_stale(mut self, stale: bool) -> Self {
        self.stale = stale;
        self
    }

    /// Sets the Consul datacenter query parameter.
    #[must_use]
    pub fn with_datacenter(mut self, datacenter: impl Into<String>) -> Self {
        self.datacenter = Some(datacenter.into());
        self
    }

    fn query_params(&self, index: Option<u64>) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if self.stale {
            params.push(("stale", String::new()));
        }
        if let Some(datacenter) = &self.datacenter {
            params.push(("dc", datacenter.clone()));
        }
        if let Some(index) = index {
            params.push(("index", index.to_string()));
            params.push(("wait", "30s".to_owned()));
        }
        params
    }

    /// Base HTTP URL.
    #[must_use]
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Switches to HTTPS with the given certificate settings.
    ///
    /// # Errors
    /// Fails when the CA certificate or HTTP client cannot be built.
    pub fn with_tls(mut self, tls: micro_core::transport::TlsOptions) -> Result<Self> {
        let mut builder = reqwest::Client::builder();
        if tls.insecure_skip_verify {
            builder = builder.danger_accept_invalid_certs(true);
        }
        if let Some(pem) = &tls.trusted_ca_pem {
            let certificate = reqwest::Certificate::from_pem(pem).map_err(|err| {
                Error::bad_request(
                    "go.micro.registry.consul",
                    format!("TLS trust certificate: {err}"),
                )
            })?;
            builder = builder.add_root_certificate(certificate);
        }
        match (&tls.client_certificate_pem, &tls.client_private_key_pem) {
            (Some(certificate), Some(key)) => {
                let mut pem = certificate.clone();
                pem.extend_from_slice(key);
                builder = builder.identity(reqwest::Identity::from_pem(&pem).map_err(|err| {
                    Error::bad_request(
                        "go.micro.registry.consul",
                        format!("TLS client identity: {err}"),
                    )
                })?);
            }
            (None, None) => {}
            _ => {
                return Err(Error::bad_request(
                    "go.micro.registry.consul",
                    "TLS client certificate and private key must be provided together",
                ));
            }
        }
        self.client = builder.build().map_err(|err| {
            Error::internal_server_error(
                "go.micro.registry.consul",
                format!("TLS HTTP client: {err}"),
            )
        })?;
        if let Some(rest) = self.base.strip_prefix("http://") {
            self.base = format!("https://{rest}");
        } else if !self.base.starts_with("https://") {
            self.base = format!("https://{}", self.base);
        }
        Ok(self)
    }

    async fn get_health(&self, name: &str) -> Result<Vec<HealthEntry>> {
        self.get_health_with_index(name, None)
            .await
            .map(|(entries, _)| entries)
    }

    async fn get_health_with_index(
        &self,
        name: &str,
        index: Option<u64>,
    ) -> Result<(Vec<HealthEntry>, u64)> {
        let mut request = self
            .client
            .get(format!("{}/v1/health/service/{name}", self.base));
        let params = self.query_params(index);
        if !params.is_empty() {
            request = request.query(&params);
        }
        let response = request
            .timeout(Duration::from_secs(35))
            .send()
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.registry.consul", err.to_string())
            })?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::not_found(
                "go.micro.registry.consul",
                format!("service {name} not found"),
            ));
        }
        if !response.status().is_success() {
            return Err(Error::service_unavailable(
                "go.micro.registry.consul",
                format!("consul returned {}", response.status()),
            ));
        }
        let next_index = response
            .headers()
            .get("x-consul-index")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_default();
        let mut entries: Vec<HealthEntry> = response.json().await.map_err(|err| {
            Error::service_unavailable("go.micro.registry.consul", err.to_string())
        })?;
        for entry in &mut entries {
            entry.use_node_address();
        }
        entries.retain(|entry| !entry.is_critical());
        Ok((entries, next_index))
    }

    async fn pass_ttl(&self, id: &str) -> Result<()> {
        let response = self
            .client
            .put(format!("{}/v1/agent/check/pass/service:{id}", self.base))
            .send()
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.registry.consul", err.to_string())
            })?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(Error::service_unavailable(
                "go.micro.registry.consul",
                format!("check pass returned {}", response.status()),
            ))
        }
    }
}

#[derive(Debug, Deserialize)]
struct HealthEntry {
    #[serde(rename = "Node", default)]
    node: ConsulNode,
    #[serde(rename = "Service")]
    service: ConsulService,
    #[serde(rename = "Checks", default, deserialize_with = "null_default")]
    checks: Vec<HealthCheck>,
}

impl HealthEntry {
    fn use_node_address(&mut self) {
        if self.service.address.is_empty() {
            self.service.address.clone_from(&self.node.address);
        }
    }

    fn is_critical(&self) -> bool {
        self.checks.iter().any(|check| check.status == "critical")
    }
}

#[derive(Debug, Default, Deserialize)]
struct ConsulNode {
    #[serde(rename = "Address", default)]
    address: String,
}

#[derive(Debug, Deserialize)]
struct HealthCheck {
    #[serde(rename = "Status", default)]
    status: String,
}

#[derive(Debug, Deserialize)]
struct ConsulService {
    #[serde(rename = "ID", default)]
    id: String,
    #[serde(rename = "Service", default)]
    name: String,
    #[serde(rename = "Tags", default, deserialize_with = "null_default")]
    tags: Vec<String>,
    #[serde(rename = "Address", default)]
    address: String,
    #[serde(rename = "Port", default)]
    port: u16,
    #[serde(rename = "Meta", default, deserialize_with = "null_default")]
    meta: BTreeMap<String, String>,
}

#[async_trait]
impl Registry for ConsulRegistry {
    #[tracing::instrument(name = "registry.init", skip(self), fields(micro.registry = "consul"), err)]
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    #[tracing::instrument(
        name = "registry.register",
        skip(self, service, opts),
        fields(micro.registry = "consul", micro.service = %service.name),
        err
    )]
    async fn register(&self, service: Service, opts: RegisterOptions) -> Result<()> {
        let node = service.nodes.first().ok_or_else(|| {
            Error::bad_request("go.micro.registry.consul", "Require at least one node")
        })?;
        let service_name = service.name.clone();
        let node_id = node.id.clone();
        let hash = serde_json::to_vec(&service).map_err(|err| {
            Error::internal_server_error("go.micro.registry.consul", err.to_string())
        })?;
        let last_checked = self
            .hashes
            .lock()
            .await
            .get(&service_name)
            .filter(|(known, _)| known == &hash)
            .map(|(_, checked)| *checked);
        if let Some(last_checked) = last_checked {
            if opts.ttl == 0 {
                if last_checked.elapsed() <= Duration::from_secs(65) {
                    return Ok(());
                }
                if self
                    .get_health(&service_name)
                    .await
                    .is_ok_and(|entries| entries.iter().any(|entry| entry.service.id == node_id))
                {
                    self.hashes
                        .lock()
                        .await
                        .insert(service_name, (hash, Instant::now()));
                    return Ok(());
                }
            } else if self.pass_ttl(&node_id).await.is_ok() {
                self.hashes
                    .lock()
                    .await
                    .insert(service_name, (hash, Instant::now()));
                return Ok(());
            }
        }
        let (host, port) = split_host_port(&node.address);
        let mut tags = encode_metadata(&node.metadata);
        tags.extend(encode_endpoints(&service.endpoints));
        tags.extend(encode_version(&service.version));
        let check = (opts.ttl > 0).then(|| {
            serde_json::json!({
                "TTL": format!("{}s", opts.ttl),
                "DeregisterCriticalServiceAfter": format!("{}s", deregister_after(opts.ttl)),
            })
        });
        let body = serde_json::json!({
            "ID": node.id,
            "Name": service.name,
            "Tags": tags,
            "Address": host,
            "Port": port,
            "Meta": node.metadata,
            "Check": check,
        });
        let response = self
            .client
            .put(format!("{}/v1/agent/service/register", self.base))
            .json(&body)
            .send()
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.registry.consul", err.to_string())
            })?;
        if response.status().is_success() {
            if opts.ttl > 0 {
                self.pass_ttl(&node_id).await?;
            }
            self.hashes
                .lock()
                .await
                .insert(service_name, (hash, Instant::now()));
            Ok(())
        } else {
            Err(Error::service_unavailable(
                "go.micro.registry.consul",
                format!("register returned {}", response.status()),
            ))
        }
    }

    #[tracing::instrument(
        name = "registry.deregister",
        skip(self, service),
        fields(micro.registry = "consul", micro.service = %service.name),
        err
    )]
    async fn deregister(&self, service: Service) -> Result<()> {
        let Some(node) = service.nodes.first() else {
            return Err(Error::bad_request(
                "go.micro.registry.consul",
                "Require at least one node",
            ));
        };
        self.hashes.lock().await.remove(&service.name);
        let response = self
            .client
            .put(format!(
                "{}/v1/agent/service/deregister/{}",
                self.base, node.id
            ))
            .send()
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.registry.consul", err.to_string())
            })?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(Error::service_unavailable(
                "go.micro.registry.consul",
                format!("deregister returned {}", response.status()),
            ))
        }
    }

    #[tracing::instrument(
        name = "registry.get_service",
        skip(self),
        fields(micro.registry = "consul", micro.service = %name),
        err
    )]
    async fn get_service(&self, name: &str) -> Result<Service> {
        let services = self.get_services(name).await?;
        services.into_iter().next().ok_or_else(|| {
            Error::not_found(
                "go.micro.registry.consul",
                format!("service {name} not found"),
            )
        })
    }

    #[tracing::instrument(
        name = "registry.get_services",
        skip(self),
        fields(micro.registry = "consul", micro.service = %name),
        err
    )]
    async fn get_services(&self, name: &str) -> Result<Vec<Service>> {
        let entries = self.get_health(name).await?;
        let services = group_versions(name, entries.into_iter().map(|entry| entry.service));
        if services.is_empty() {
            return Err(Error::not_found(
                "go.micro.registry.consul",
                format!("service {name} not found"),
            ));
        }
        Ok(services.into_values().collect())
    }

    #[tracing::instrument(name = "registry.list_services", skip(self), fields(micro.registry = "consul"), err)]
    async fn list_services(&self) -> Result<Vec<Service>> {
        let names = self.catalog_services().await?;
        Ok(names
            .into_keys()
            .map(|name| Service {
                name,
                ..Service::default()
            })
            .collect())
    }

    #[tracing::instrument(
        name = "registry.watch",
        skip(self, opts),
        fields(micro.registry = "consul", micro.service = %opts.service),
        err
    )]
    async fn watch(&self, opts: WatchOptions) -> Result<Box<dyn Watcher>> {
        let registry = Arc::new(Self {
            base: self.base.clone(),
            client: self.client.clone(),
            hashes: Mutex::new(BTreeMap::new()),
            stale: self.stale,
            datacenter: self.datacenter.clone(),
        });
        let all_updates = if opts.service.is_empty() {
            let (sender, receiver) = mpsc::unbounded_channel();
            tokio::spawn(run_consul_watch_all(Arc::clone(&registry), sender));
            Some(receiver)
        } else {
            None
        };
        Ok(Box::new(ConsulWatcher {
            registry,
            service: opts.service,
            index: Mutex::new(None),
            last: Mutex::new(BTreeMap::new()),
            pending: Mutex::new(VecDeque::new()),
            all_updates,
            all_state: ConsulWatchAllState::default(),
            stopped: false,
        }))
    }

    fn string(&self) -> String {
        "consul".to_owned()
    }
}

impl ConsulRegistry {
    async fn catalog_services(&self) -> Result<BTreeMap<String, Vec<String>>> {
        self.catalog_services_with_index(None)
            .await
            .map(|(services, _)| services)
    }

    async fn catalog_services_with_index(
        &self,
        index: Option<u64>,
    ) -> Result<(BTreeMap<String, Vec<String>>, u64)> {
        let mut request = self
            .client
            .get(format!("{}/v1/catalog/services", self.base));
        let params = self.query_params(index);
        if !params.is_empty() {
            request = request.query(&params);
        }
        let response = request
            .timeout(Duration::from_secs(35))
            .send()
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.registry.consul", err.to_string())
            })?;
        if !response.status().is_success() {
            return Err(Error::service_unavailable(
                "go.micro.registry.consul",
                format!("list returned {}", response.status()),
            ));
        }
        let next_index = response
            .headers()
            .get("x-consul-index")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_else(|| index.unwrap_or_default());
        let services = response.json().await.map_err(|err| {
            Error::service_unavailable("go.micro.registry.consul", err.to_string())
        })?;
        Ok((services, next_index))
    }
}

struct ConsulWatcher {
    registry: Arc<ConsulRegistry>,
    service: String,
    index: Mutex<Option<u64>>,
    last: Mutex<BTreeMap<String, Service>>,
    pending: Mutex<VecDeque<Event>>,
    all_updates: Option<mpsc::UnboundedReceiver<WatchAllUpdate>>,
    all_state: ConsulWatchAllState,
    stopped: bool,
}

enum WatchAllUpdate {
    CatalogAdded {
        name: String,
        generation: u64,
    },
    CatalogRemoved {
        name: String,
        generation: u64,
    },
    Services {
        name: String,
        generation: u64,
        services: Vec<Service>,
    },
}

#[derive(Default)]
struct ConsulWatchAllState {
    active: BTreeMap<String, u64>,
    last: BTreeMap<String, BTreeMap<String, Service>>,
}

impl ConsulWatchAllState {
    fn apply(&mut self, update: WatchAllUpdate) -> Vec<Event> {
        match update {
            WatchAllUpdate::CatalogAdded { name, generation } => {
                self.active.insert(name.clone(), generation);
                vec![consul_event(
                    EventType::Create,
                    Service {
                        name,
                        ..Service::default()
                    },
                )]
            }
            WatchAllUpdate::CatalogRemoved { name, generation } => {
                if self.active.get(&name) != Some(&generation) {
                    return Vec::new();
                }
                self.active.remove(&name);
                let previous = self.last.remove(&name).unwrap_or_default();
                let (mut events, _) =
                    crate::registry_watch::diff_services("consul", &previous, Vec::new());
                events.push(consul_event(
                    EventType::Delete,
                    Service {
                        name,
                        ..Service::default()
                    },
                ));
                events
            }
            WatchAllUpdate::Services {
                name,
                generation,
                services,
            } => {
                if self.active.get(&name) != Some(&generation) {
                    return Vec::new();
                }
                let previous = self.last.remove(&name).unwrap_or_default();
                let (events, snapshot) =
                    crate::registry_watch::diff_services("consul", &previous, services);
                self.last.insert(name, snapshot);
                events
            }
        }
    }
}

fn consul_event(kind: EventType, service: Service) -> Event {
    Event {
        id: unique_id("consul"),
        kind,
        timestamp: unix_seconds(),
        service: Some(service),
    }
}

async fn run_consul_watch_all(
    registry: Arc<ConsulRegistry>,
    updates: mpsc::UnboundedSender<WatchAllUpdate>,
) {
    let mut catalog_index = None;
    let mut watchers = BTreeMap::<String, (u64, watch::Sender<bool>)>::new();
    let mut generation = 0_u64;

    'watch: loop {
        let query = registry.catalog_services_with_index(catalog_index);
        let result = tokio::select! {
            _ = updates.closed() => break,
            result = query => result,
        };
        match result {
            Ok((catalog, next_index)) => {
                catalog_index = Some(next_index);
                let current: BTreeSet<_> = catalog.into_keys().collect();
                let known: BTreeSet<_> = watchers.keys().cloned().collect();

                for name in current.difference(&known) {
                    generation = generation.wrapping_add(1);
                    let current_generation = generation;
                    if updates
                        .send(WatchAllUpdate::CatalogAdded {
                            name: name.clone(),
                            generation: current_generation,
                        })
                        .is_err()
                    {
                        break 'watch;
                    }
                    let (cancel, cancellation) = watch::channel(false);
                    tokio::spawn(run_consul_service_watch(
                        Arc::clone(&registry),
                        name.clone(),
                        current_generation,
                        cancellation,
                        updates.clone(),
                    ));
                    watchers.insert(name.clone(), (current_generation, cancel));
                }

                for name in known.difference(&current) {
                    if let Some((current_generation, cancel)) = watchers.remove(name) {
                        let _ = cancel.send(true);
                        if updates
                            .send(WatchAllUpdate::CatalogRemoved {
                                name: name.clone(),
                                generation: current_generation,
                            })
                            .is_err()
                        {
                            break 'watch;
                        }
                    }
                }
            }
            Err(error) => {
                tracing::warn!(error = %error, "consul catalog watch failed; retrying");
                if retry_or_closed(&updates).await {
                    break;
                }
            }
        }
    }

    for (_, cancel) in watchers.into_values() {
        let _ = cancel.send(true);
    }
}

async fn run_consul_service_watch(
    registry: Arc<ConsulRegistry>,
    name: String,
    generation: u64,
    mut cancellation: watch::Receiver<bool>,
    updates: mpsc::UnboundedSender<WatchAllUpdate>,
) {
    let mut index = None;
    loop {
        let query = registry.get_health_with_index(&name, index);
        let result = tokio::select! {
            _ = updates.closed() => break,
            _ = service_cancelled(&mut cancellation) => break,
            result = query => result,
        };
        let (services, next_index, retry) = match result {
            Ok((entries, next_index)) => (
                group_versions(&name, entries.into_iter().map(|entry| entry.service))
                    .into_values()
                    .collect(),
                next_index,
                false,
            ),
            Err(error) if error.code == 404 => (Vec::new(), index.unwrap_or_default(), true),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    micro.service = %name,
                    "consul service watch failed; retrying"
                );
                if retry_or_cancelled(&updates, &mut cancellation).await {
                    break;
                }
                continue;
            }
        };
        index = Some(next_index);
        if updates
            .send(WatchAllUpdate::Services {
                name: name.clone(),
                generation,
                services,
            })
            .is_err()
        {
            break;
        }
        if retry && retry_or_cancelled(&updates, &mut cancellation).await {
            break;
        }
    }
}

async fn service_cancelled(cancellation: &mut watch::Receiver<bool>) {
    loop {
        if *cancellation.borrow() {
            return;
        }
        if cancellation.changed().await.is_err() {
            return;
        }
    }
}

async fn retry_or_closed(updates: &mpsc::UnboundedSender<WatchAllUpdate>) -> bool {
    tokio::select! {
        _ = updates.closed() => true,
        _ = tokio::time::sleep(WATCH_RETRY_DELAY) => false,
    }
}

async fn retry_or_cancelled(
    updates: &mpsc::UnboundedSender<WatchAllUpdate>,
    cancellation: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        _ = updates.closed() => true,
        _ = service_cancelled(cancellation) => true,
        _ = tokio::time::sleep(WATCH_RETRY_DELAY) => false,
    }
}

#[async_trait]
impl Watcher for ConsulWatcher {
    async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            if self.stopped {
                return Ok(None);
            }
            if let Some(event) = self.pending.lock().await.pop_front() {
                return Ok(Some(event));
            }
            if self.service.is_empty() {
                let update = match self.all_updates.as_mut() {
                    Some(updates) => updates.recv().await,
                    None => return Ok(None),
                };
                match update {
                    Some(update) => {
                        self.pending
                            .lock()
                            .await
                            .extend(self.all_state.apply(update));
                    }
                    None => return Ok(None),
                }
                continue;
            }
            let index = *self.index.lock().await;
            let (entries, next_index, retry) = match self
                .registry
                .get_health_with_index(&self.service, index)
                .await
            {
                Ok((entries, next_index)) => (entries, next_index, false),
                Err(err) if err.code == 404 => (Vec::new(), index.unwrap_or_default(), true),
                Err(err) if err.code == 408 || err.code == 503 => {
                    tracing::warn!(
                        error = %err,
                        micro.service = %self.service,
                        "consul service watch failed; retrying"
                    );
                    tokio::time::sleep(WATCH_RETRY_DELAY).await;
                    continue;
                }
                Err(err) => return Err(err),
            };
            *self.index.lock().await = Some(next_index);
            let current = group_versions(
                &self.service,
                entries.into_iter().map(|entry| entry.service),
            )
            .into_values()
            .collect();
            let events = {
                let mut last = self.last.lock().await;
                let (events, snapshot) =
                    crate::registry_watch::diff_services("consul", &last, current);
                *last = snapshot;
                events
            };
            let mut pending = self.pending.lock().await;
            pending.extend(events);
            if let Some(event) = pending.pop_front() {
                return Ok(Some(event));
            }
            if retry {
                tokio::time::sleep(WATCH_RETRY_DELAY).await;
            }
        }
    }

    async fn stop(&mut self) -> Result<()> {
        self.stopped = true;
        if let Some(updates) = self.all_updates.as_mut() {
            updates.close();
        }
        Ok(())
    }
}

fn split_host_port(address: &str) -> (String, u16) {
    match address.rsplit_once(':') {
        Some((host, port)) => (host.to_owned(), port.parse().unwrap_or_default()),
        None => (address.to_owned(), 0),
    }
}

fn deregister_after(ttl: u64) -> u64 {
    if ttl < 60 { 65 } else { ttl.saturating_add(5) }
}

fn group_versions(
    requested_name: &str,
    entries: impl IntoIterator<Item = ConsulService>,
) -> BTreeMap<String, Service> {
    let records = entries.into_iter().map(|entry| {
        let (version, _) = decode_version(&entry.tags);
        let endpoints = decode_endpoints(&entry.tags);
        let metadata = decode_metadata(&entry.tags);
        let metadata = if metadata.is_empty() {
            entry.meta
        } else {
            metadata
        };
        let name = if entry.name.is_empty() {
            requested_name.to_owned()
        } else {
            entry.name
        };
        Service {
            name,
            version,
            endpoints,
            nodes: vec![Node {
                id: entry.id,
                address: format!("{}:{}", entry.address, entry.port),
                metadata,
            }],
            ..Service::default()
        }
    });
    merge::group_records(
        records,
        |service| service.version.clone(),
        MergePolicy::APPEND_NODES,
    )
}

fn encode(value: &[u8]) -> String {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    if encoder.write_all(value).is_err() {
        return String::new();
    }
    match encoder.finish() {
        Ok(bytes) => hex::encode(bytes),
        Err(_) => String::new(),
    }
}

fn decode(value: &str) -> Vec<u8> {
    let Ok(bytes) = hex::decode(value) else {
        return Vec::new();
    };
    let mut decoder = flate2::read::ZlibDecoder::new(bytes.as_slice());
    let mut out = Vec::new();
    if std::io::Read::read_to_end(&mut decoder, &mut out).is_err() {
        return Vec::new();
    }
    out
}

fn encode_version(version: &str) -> Vec<String> {
    vec![format!("v-{}", encode(version.as_bytes()))]
}

fn decode_version(tags: &[String]) -> (String, bool) {
    for tag in tags {
        if let Some(rest) = tag.strip_prefix("v-") {
            return (String::from_utf8_lossy(&decode(rest)).into_owned(), true);
        }
        if let Some(rest) = tag.strip_prefix("v=") {
            return (rest.to_owned(), true);
        }
    }
    (String::new(), false)
}

fn encode_metadata(metadata: &BTreeMap<String, String>) -> Vec<String> {
    metadata
        .iter()
        .filter_map(|(key, value)| {
            serde_json::to_vec(&BTreeMap::from([(key.clone(), value.clone())]))
                .ok()
                .map(|bytes| format!("t-{}", encode(&bytes)))
        })
        .collect()
}

fn decode_metadata(tags: &[String]) -> BTreeMap<String, String> {
    let mut metadata = BTreeMap::new();
    for tag in tags {
        if let Some(rest) = tag.strip_prefix("t-")
            && let Ok(values) = serde_json::from_slice::<BTreeMap<String, String>>(&decode(rest))
        {
            metadata.extend(values);
        }
    }
    metadata
}

fn encode_endpoints(endpoints: &[Endpoint]) -> Vec<String> {
    endpoints
        .iter()
        .filter_map(|endpoint| {
            serde_json::to_vec(endpoint)
                .ok()
                .map(|bytes| format!("e-{}", encode(&bytes)))
        })
        .collect()
}

fn decode_endpoints(tags: &[String]) -> Vec<Endpoint> {
    tags.iter()
        .filter_map(|tag| tag.strip_prefix("e-"))
        .filter_map(|rest| serde_json::from_slice(&decode(rest)).ok())
        .collect()
}

/// Registers the Consul driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_registry(
        "consul",
        Arc::new(|config: &micro_core::cmd::Config| {
            Ok(Arc::new(ConsulRegistry::new(&config.registry_address)) as Arc<dyn Registry>)
        }),
    );
}

#[cfg(test)]
mod tests {
    use micro_core::registry::Value;

    use super::*;

    #[test]
    fn stale_reads_match_go_default() {
        let registry = ConsulRegistry::new(&[]);
        assert_eq!(registry.query_params(None), vec![("stale", String::new())]);
        assert_eq!(
            registry.query_params(Some(7)),
            vec![
                ("stale", String::new()),
                ("index", "7".to_owned()),
                ("wait", "30s".to_owned())
            ]
        );
        let consistent = registry.with_stale(false);
        assert!(consistent.query_params(None).is_empty());
        assert_eq!(
            consistent.query_params(Some(7)),
            vec![("index", "7".to_owned()), ("wait", "30s".to_owned())]
        );
    }

    #[tokio::test]
    async fn empty_services_are_rejected_like_go() {
        let registry = ConsulRegistry::new(&["http://127.0.0.1:1".to_owned()]);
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
    fn tag_encoding_roundtrips() {
        let endpoints = vec![Endpoint {
            name: "Greeter.Hello".to_owned(),
            request: Some(Value::new("HelloRequest", "HelloRequest")),
            response: Some(Value::new("HelloResponse", "HelloResponse")),
            metadata: BTreeMap::new(),
        }];
        let mut metadata = BTreeMap::new();
        metadata.insert("region".to_owned(), "eu".to_owned());
        let tags = encode_metadata(&metadata)
            .into_iter()
            .chain(encode_endpoints(&endpoints))
            .chain(encode_version("v1"))
            .collect::<Vec<_>>();
        assert_eq!(decode_metadata(&tags), metadata);
        assert_eq!(decode_endpoints(&tags), endpoints);
        assert_eq!(decode_version(&tags), ("v1".to_owned(), true));
    }

    #[test]
    fn splits_host_port() {
        assert_eq!(
            split_host_port("127.0.0.1:8080"),
            ("127.0.0.1".to_owned(), 8080)
        );
    }

    #[test]
    fn groups_versions_without_mixing_nodes() {
        let entries = vec![
            ConsulService {
                id: "v1-node".to_owned(),
                name: "greeter".to_owned(),
                tags: encode_metadata(&BTreeMap::from([("region".to_owned(), "eu".to_owned())]))
                    .into_iter()
                    .chain(encode_version("v1"))
                    .collect(),
                address: "127.0.0.1".to_owned(),
                port: 1001,
                meta: BTreeMap::new(),
            },
            ConsulService {
                id: "v2-node".to_owned(),
                name: "greeter".to_owned(),
                tags: encode_version("v2"),
                address: "127.0.0.1".to_owned(),
                port: 1002,
                meta: BTreeMap::new(),
            },
        ];
        let services = group_versions("greeter", entries);
        assert_eq!(services.len(), 2);
        assert_eq!(services["v1"].nodes[0].address, "127.0.0.1:1001");
        assert_eq!(services["v2"].nodes[0].address, "127.0.0.1:1002");
        assert_eq!(services["v1"].nodes[0].metadata["region"], "eu");
        assert!(services["v2"].nodes[0].metadata.is_empty());
    }

    #[test]
    fn preserves_empty_version_like_go() {
        let services = group_versions(
            "greeter",
            [ConsulService {
                id: "node".to_owned(),
                name: "greeter".to_owned(),
                tags: Vec::new(),
                address: "127.0.0.1".to_owned(),
                port: 1001,
                meta: BTreeMap::new(),
            }],
        );
        assert_eq!(services.len(), 1);
        assert!(services[""].version.is_empty());
    }

    #[test]
    fn health_entries_keep_warning_and_drop_critical() {
        let mut entries: Vec<HealthEntry> = serde_json::from_str(
            r#"[
                {"Service":{"ID":"passing"},"Checks":[{"Status":"passing"}]},
                {"Service":{"ID":"warning"},"Checks":[{"Status":"warning"}]},
                {"Service":{"ID":"critical"},"Checks":[{"Status":"passing"},{"Status":"critical"}]}
            ]"#,
        )
        .expect("health entries");
        entries.retain(|entry| !entry.is_critical());
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.service.id.as_str())
                .collect::<Vec<_>>(),
            vec!["passing", "warning"]
        );
    }

    #[test]
    fn empty_service_address_falls_back_to_node_address() {
        let mut entry: HealthEntry = serde_json::from_str(
            r#"{"Node":{"Address":"10.0.0.7"},"Service":{"ID":"empty","Port":1234},"Checks":[]}"#,
        )
        .expect("health entry");
        entry.use_node_address();
        assert_eq!(entry.service.address, "10.0.0.7");

        let mut entry: HealthEntry = serde_json::from_str(
            r#"{"Node":{"Address":"10.0.0.7"},"Service":{"ID":"set","Address":"192.168.1.2"}}"#,
        )
        .expect("health entry");
        entry.use_node_address();
        assert_eq!(entry.service.address, "192.168.1.2");
    }

    #[test]
    fn deregister_after_matches_go_boundary() {
        assert_eq!(deregister_after(1), 65);
        assert_eq!(deregister_after(60), 65);
        assert_eq!(deregister_after(120), 125);
    }

    #[test]
    fn tls_switches_to_https() {
        let registry = ConsulRegistry::new(&["127.0.0.1:8500".to_owned()])
            .with_tls(micro_core::transport::TlsOptions::insecure())
            .expect("TLS client");
        assert_eq!(registry.base(), "https://127.0.0.1:8500");
    }

    #[test]
    fn watch_all_tracks_services_and_discards_stale_generations() {
        let service = |version: &str| Service {
            name: "greeter".to_owned(),
            version: version.to_owned(),
            ..Service::default()
        };
        let mut state = ConsulWatchAllState::default();
        let added = state.apply(WatchAllUpdate::CatalogAdded {
            name: "greeter".to_owned(),
            generation: 1,
        });
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].kind, EventType::Create);
        assert_eq!(
            added[0].service.as_ref().map(|value| value.name.as_str()),
            Some("greeter")
        );

        let created = state.apply(WatchAllUpdate::Services {
            name: "greeter".to_owned(),
            generation: 1,
            services: vec![service("v1"), service("v2")],
        });
        assert_eq!(created.len(), 2);
        assert!(created.iter().all(|event| event.kind == EventType::Create));

        let removed = state.apply(WatchAllUpdate::CatalogRemoved {
            name: "greeter".to_owned(),
            generation: 1,
        });
        assert_eq!(removed.len(), 3);
        assert!(
            removed[..2]
                .iter()
                .all(|event| event.kind == EventType::Delete)
        );
        assert_eq!(removed[2].kind, EventType::Delete);
        assert_eq!(
            removed[2].service.as_ref().map(|value| value.name.as_str()),
            Some("greeter")
        );

        let stale = state.apply(WatchAllUpdate::Services {
            name: "greeter".to_owned(),
            generation: 1,
            services: vec![service("stale")],
        });
        assert!(stale.is_empty());
    }
}
