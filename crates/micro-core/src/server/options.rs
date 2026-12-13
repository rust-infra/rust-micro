use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc, time::Duration};

use crate::debug_log::DebugLogStore;
use crate::errors::Result;
use crate::registry::Registry;
use crate::trace::TraceStore;
use crate::transport::Transport;

use super::HandlerWrapper;

/// Health check run before each re-registration, matching Go's `RegisterCheck`.
pub type RegisterCheck =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + Sync>;

/// Server configuration.
#[derive(Clone)]
pub struct Options {
    /// Service name.
    pub name: String,
    /// Service version.
    pub version: String,
    /// Node id; generated when empty.
    pub id: String,
    /// Listen address (`:0` binds every IPv4 interface and picks a free port).
    pub address: String,
    /// Address advertised in the registry; defaults to the bound address.
    pub advertise: String,
    /// Service metadata.
    pub metadata: BTreeMap<String, String>,
    /// Transport.
    pub transport: Arc<dyn Transport>,
    /// Registry.
    pub registry: Arc<dyn Registry>,
    /// Broker driver name advertised in the node metadata.
    pub broker: String,
    /// Handler wrappers, applied outermost first.
    pub wrappers: Vec<HandlerWrapper>,
    /// Registration TTL in seconds, matching Go's `RegisterTTL`.
    pub register_ttl: Duration,
    /// Re-registration interval, matching Go's `RegisterInterval`.
    pub register_interval: Duration,
    /// Optional health check run before re-registration.
    pub register_check: Option<RegisterCheck>,
    /// Trace store for inbound spans and `Debug.Trace`.
    pub trace: Arc<dyn TraceStore>,
    /// Debug log store for `Debug.Log`.
    pub debug_log: Arc<dyn DebugLogStore>,
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Options {
    /// Defaults: `http` transport, `memory` registry, random id.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            version: "latest".to_owned(),
            // Go keeps a bare id here and prefixes it with the service name
            // when building the registry node id.
            id: crate::util::unique_id(""),
            name,
            address: ":0".to_owned(),
            advertise: String::new(),
            metadata: BTreeMap::new(),
            transport: crate::transport::http_or_memory(),
            registry: Arc::new(crate::registry::memory::MemoryRegistry::new()),
            broker: "http".to_owned(),
            wrappers: Vec::new(),
            register_ttl: Duration::from_secs(90),
            register_interval: Duration::from_secs(30),
            register_check: None,
            trace: crate::trace::global_store(),
            debug_log: crate::debug_log::global_store(),
        }
    }
}
