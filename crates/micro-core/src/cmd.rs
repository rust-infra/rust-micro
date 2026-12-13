//! Command line and environment configuration.
//!
//! Every `go-micro` service accepts `--flag=value` and `MICRO_*` environment
//! variables. Precedence is: flag > environment > default.

use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    sync::{Arc, OnceLock},
};

use parking_lot::RwLock;

use crate::{
    broker::Broker,
    cache::{Cache, MemoryCache},
    errors::{Error, Result},
    registry::Registry,
    store::{MemoryStore, Store},
    transport::Transport,
};

/// Factory for a named registry driver.
pub type RegistryFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Registry>> + Send + Sync>;
/// Factory for a named broker driver.
pub type BrokerFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Broker>> + Send + Sync>;
/// Factory for a named transport driver.
pub type TransportFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Transport>> + Send + Sync>;
/// Factory for a named store driver.
pub type StoreFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Store>> + Send + Sync>;
/// Factory for a named cache driver.
pub type CacheFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Cache>> + Send + Sync>;

fn registry_factories() -> &'static RwLock<BTreeMap<String, RegistryFactory>> {
    static FACTORIES: OnceLock<RwLock<BTreeMap<String, RegistryFactory>>> = OnceLock::new();
    FACTORIES.get_or_init(RwLock::default)
}

fn broker_factories() -> &'static RwLock<BTreeMap<String, BrokerFactory>> {
    static FACTORIES: OnceLock<RwLock<BTreeMap<String, BrokerFactory>>> = OnceLock::new();
    FACTORIES.get_or_init(RwLock::default)
}

fn transport_factories() -> &'static RwLock<BTreeMap<String, TransportFactory>> {
    static FACTORIES: OnceLock<RwLock<BTreeMap<String, TransportFactory>>> = OnceLock::new();
    FACTORIES.get_or_init(RwLock::default)
}

fn store_factories() -> &'static RwLock<BTreeMap<String, StoreFactory>> {
    static FACTORIES: OnceLock<RwLock<BTreeMap<String, StoreFactory>>> = OnceLock::new();
    FACTORIES.get_or_init(RwLock::default)
}

fn cache_factories() -> &'static RwLock<BTreeMap<String, CacheFactory>> {
    static FACTORIES: OnceLock<RwLock<BTreeMap<String, CacheFactory>>> = OnceLock::new();
    FACTORIES.get_or_init(RwLock::default)
}

/// Registers an external registry driver, used by `micro-plugins`.
pub fn register_registry(name: &str, factory: RegistryFactory) {
    registry_factories()
        .write()
        .insert(name.to_owned(), factory);
}

/// Registers an external broker driver.
pub fn register_broker(name: &str, factory: BrokerFactory) {
    broker_factories().write().insert(name.to_owned(), factory);
}

/// Registers an external transport driver.
pub fn register_transport(name: &str, factory: TransportFactory) {
    transport_factories()
        .write()
        .insert(name.to_owned(), factory);
}

/// Registers an external store driver.
pub fn register_store(name: &str, factory: StoreFactory) {
    store_factories().write().insert(name.to_owned(), factory);
}

/// Registers an external cache driver.
pub fn register_cache(name: &str, factory: CacheFactory) {
    cache_factories().write().insert(name.to_owned(), factory);
}

/// Names of every registered driver, for `micro` CLI help output.
#[must_use]
pub fn registered_registries() -> Vec<String> {
    registry_factories().read().keys().cloned().collect()
}

/// Names of every registered store driver.
#[must_use]
pub fn registered_stores() -> Vec<String> {
    store_factories().read().keys().cloned().collect()
}

/// Names of every registered cache driver.
#[must_use]
pub fn registered_caches() -> Vec<String> {
    cache_factories().read().keys().cloned().collect()
}

/// Resolved configuration.
#[derive(Clone, Debug)]
pub struct Config {
    /// Registry driver name.
    pub registry: String,
    /// Registry addresses.
    pub registry_address: Vec<String>,
    /// Explicit local IPv4 used for mDNS multicast.
    pub registry_interface: Option<Ipv4Addr>,
    /// Broker driver name.
    pub broker: String,
    /// Broker addresses.
    pub broker_address: Vec<String>,
    /// Transport driver name.
    pub transport: String,
    /// Outbound HTTP version (`http1`, `h2c`, or `h2c-framed`).
    pub http_version: String,
    /// Server listen address.
    pub server_address: String,
    /// Address advertised to the registry.
    pub server_advertise: String,
    /// Registration TTL in seconds.
    pub register_ttl: u64,
    /// Re-registration interval in seconds.
    pub register_interval: u64,
    /// Log filter.
    pub log_level: String,
    /// Store driver name.
    pub store: String,
    /// Store addresses/paths.
    pub store_address: Vec<String>,
    /// Cache driver name.
    pub cache: String,
    /// Cache addresses/paths.
    pub cache_address: Vec<String>,
    /// Service metadata from `--metadata` / `MICRO_METADATA`.
    pub metadata: BTreeMap<String, String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            registry: default_registry(),
            registry_address: Vec::new(),
            registry_interface: None,
            // Go's `broker.DefaultBroker` is the HTTP broker.
            broker: "http".to_owned(),
            broker_address: Vec::new(),
            transport: default_transport(),
            http_version: "http1".to_owned(),
            server_address: ":0".to_owned(),
            server_advertise: String::new(),
            register_ttl: 60,
            register_interval: 30,
            log_level: "info".to_owned(),
            store: "memory".to_owned(),
            store_address: Vec::new(),
            cache: "memory".to_owned(),
            cache_address: Vec::new(),
            metadata: BTreeMap::new(),
        }
    }
}

fn default_registry() -> String {
    if cfg!(feature = "mdns") {
        "mdns".to_owned()
    } else {
        "memory".to_owned()
    }
}

fn default_transport() -> String {
    if cfg!(feature = "http-transport") {
        "http".to_owned()
    } else {
        "memory".to_owned()
    }
}

fn split_addresses(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

impl Config {
    /// Reads `MICRO_*` variables, then the process arguments.
    /// # Errors
    /// Fails when a known configuration value cannot be parsed.
    pub fn from_env_and_args() -> Result<Self> {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let env: Vec<(String, String)> = std::env::vars().collect();
        Self::from_parts(&args, &env)
    }

    /// Deterministic form of [`Config::from_env_and_args`], for tests.
    ///
    /// # Errors
    /// Fails when a known configuration value cannot be parsed.
    pub fn from_parts(args: &[String], env: &[(String, String)]) -> Result<Self> {
        let mut config = Self::default();

        for (key, value) in env {
            if let Some(name) = key.strip_prefix("MICRO_") {
                config.set(name, value)?;
            }
        }

        let mut index = 0;
        while index < args.len() {
            let arg = &args[index];
            if let Some(flag) = arg.strip_prefix("--") {
                match flag.split_once('=') {
                    Some((name, value)) => config.set(name, value)?,
                    None => {
                        if let Some(value) = args.get(index + 1)
                            && !value.starts_with("--")
                        {
                            config.set(flag, value)?;
                            index += 1;
                        }
                    }
                }
            }
            index += 1;
        }

        Ok(config)
    }

    fn set(&mut self, name: &str, value: &str) -> Result<()> {
        match name.to_ascii_lowercase().replace('-', "_").as_str() {
            "registry" => self.registry = value.to_owned(),
            "registry_address" => self.registry_address = split_addresses(value),
            "registry_interface" | "mdns_interface" => {
                self.registry_interface = Some(value.parse().map_err(|err| {
                    Error::bad_request(
                        "go.micro.cmd",
                        format!("invalid registry interface {value}: {err}"),
                    )
                })?);
            }
            "broker" => self.broker = value.to_owned(),
            "broker_address" => self.broker_address = split_addresses(value),
            "transport" => self.transport = value.to_owned(),
            "http_version" => self.http_version = value.to_owned(),
            "server_address" => self.server_address = value.to_owned(),
            "server_advertise" => self.server_advertise = value.to_owned(),
            "register_ttl" => {
                self.register_ttl = value.parse().map_err(|err| {
                    Error::bad_request(
                        "go.micro.cmd",
                        format!("invalid register_ttl {value}: {err}"),
                    )
                })?;
            }
            "register_interval" => {
                self.register_interval = value.parse().map_err(|err| {
                    Error::bad_request(
                        "go.micro.cmd",
                        format!("invalid register_interval {value}: {err}"),
                    )
                })?;
            }
            "log_level" => self.log_level = value.to_owned(),
            "store" => self.store = value.to_owned(),
            "store_address" => self.store_address = split_addresses(value),
            "cache" => self.cache = value.to_owned(),
            "cache_address" => self.cache_address = split_addresses(value),
            "metadata" | "server_metadata" => {
                for pair in value.split(',') {
                    if let Some((key, value)) = pair.split_once('=') {
                        self.metadata
                            .insert(key.trim().to_owned(), value.trim().to_owned());
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Builds the configured registry.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_registry(&self) -> Result<Arc<dyn Registry>> {
        if let Some(factory) = registry_factories().read().get(&self.registry).cloned() {
            return factory(self);
        }
        match self.registry.as_str() {
            "memory" => Ok(Arc::new(crate::registry::memory::MemoryRegistry::new())),
            #[cfg(feature = "mdns")]
            "mdns" | "local" => Ok(Arc::new(crate::registry::mdns::MdnsRegistry::with_options(
                crate::registry::mdns::MdnsOptions {
                    interface: self.registry_interface,
                    ..crate::registry::mdns::MdnsOptions::default()
                },
            ))),
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown registry {other}"),
            )),
        }
    }

    /// Builds the configured broker.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_broker(&self) -> Result<Arc<dyn Broker>> {
        self.build_broker_with_registry(Arc::new(crate::registry::memory::MemoryRegistry::new()))
    }

    /// Builds the configured broker using the service registry.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_broker_with_registry(
        &self,
        registry: Arc<dyn Registry>,
    ) -> Result<Arc<dyn Broker>> {
        if let Some(factory) = broker_factories().read().get(&self.broker).cloned() {
            return factory(self);
        }
        match self.broker.as_str() {
            "memory" => Ok(Arc::new(crate::broker::memory::MemoryBroker::new())),
            "http" => Ok(Arc::new(crate::broker::http::HttpBroker::new(
                registry,
                self.broker_address.first().cloned().unwrap_or_default(),
            ))),
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown broker {other}"),
            )),
        }
    }

    /// Builds the configured transport.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_transport(&self) -> Result<Arc<dyn Transport>> {
        if let Some(factory) = transport_factories().read().get(&self.transport).cloned() {
            return factory(self);
        }
        match self.transport.as_str() {
            "memory" => Ok(Arc::new(crate::transport::memory::MemoryTransport::new())),
            #[cfg(feature = "http-transport")]
            "http" => Ok(Arc::new(
                crate::transport::http::HttpTransport::with_version(self.http_version.parse()?),
            )),
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown transport {other}"),
            )),
        }
    }

    /// Builds the configured store.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_store(&self) -> Result<Arc<dyn Store>> {
        if let Some(factory) = store_factories().read().get(&self.store).cloned() {
            return factory(self);
        }
        match self.store.as_str() {
            "memory" => Ok(Arc::new(MemoryStore::new())),
            "file" => Ok(Arc::new(crate::store::FileStore::new(
                self.store_address
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "micro-store.json".to_owned()),
            ))),
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown store {other}"),
            )),
        }
    }

    /// Builds the configured cache.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_cache(&self) -> Result<Arc<dyn Cache>> {
        if let Some(factory) = cache_factories().read().get(&self.cache).cloned() {
            return factory(self);
        }
        match self.cache.as_str() {
            "memory" => Ok(Arc::new(MemoryCache::new())),
            "file" => Ok(Arc::new(crate::cache::FileCache::new(
                self.cache_address
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "micro-cache.json".to_owned()),
            ))),
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown cache {other}"),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn flags_override_environment() -> Result<()> {
        let env = vec![
            ("MICRO_REGISTRY".to_owned(), "memory".to_owned()),
            ("MICRO_SERVER_ADDRESS".to_owned(), ":9000".to_owned()),
        ];
        let config = Config::from_parts(
            &args(&["--registry=mdns", "--server-address", ":9100"]),
            &env,
        )?;
        assert_eq!(config.registry, "mdns");
        assert_eq!(config.server_address, ":9100");
        Ok(())
    }

    #[test]
    fn parses_address_lists_and_metadata() -> Result<()> {
        let config = Config::from_parts(
            &args(&[
                "--registry_address=127.0.0.1:2379,127.0.0.1:2380",
                "--metadata=env=prod,region=eu",
            ]),
            &[],
        )?;
        assert_eq!(config.registry_address.len(), 2);
        assert_eq!(config.metadata.get("env").map(String::as_str), Some("prod"));
        assert_eq!(
            config.metadata.get("region").map(String::as_str),
            Some("eu")
        );
        Ok(())
    }

    #[test]
    fn parses_registration_options() -> Result<()> {
        let config = Config::from_parts(
            &args(&["--register_ttl", "15"]),
            &[("MICRO_REGISTER_INTERVAL".to_owned(), "5".to_owned())],
        )?;
        assert_eq!(config.register_ttl, 15);
        assert_eq!(config.register_interval, 5);
        Ok(())
    }

    #[test]
    fn parses_explicit_mdns_interface() -> Result<()> {
        let config = Config::from_parts(&args(&["--registry-interface", "192.168.31.108"]), &[])?;
        assert_eq!(
            config.registry_interface,
            Some(Ipv4Addr::new(192, 168, 31, 108))
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_mdns_interface() {
        let error = Config::from_parts(&args(&["--registry-interface", "en0"]), &[])
            .expect_err("invalid interface");
        assert_eq!(error.code, 400);
    }

    #[test]
    fn parses_http_version() -> Result<()> {
        let config = Config::from_parts(&args(&["--http-version=h2c"]), &[])?;
        assert_eq!(config.http_version, "h2c");
        Ok(())
    }

    #[test]
    fn default_broker_matches_go_http_broker() {
        assert_eq!(Config::default().broker, "http");
    }

    #[test]
    fn parses_go_server_metadata_spelling() -> Result<()> {
        let config = Config::from_parts(
            &args(&["--server_metadata=env=prod"]),
            &[("MICRO_SERVER_METADATA".to_owned(), "region=eu".to_owned())],
        )?;
        assert_eq!(config.metadata.get("env").map(String::as_str), Some("prod"));
        assert_eq!(
            config.metadata.get("region").map(String::as_str),
            Some("eu")
        );
        Ok(())
    }

    #[test]
    fn builds_builtin_drivers() {
        let config = Config::default();
        assert!(config.build_registry().is_ok());
        assert!(config.build_broker().is_ok());
        assert!(config.build_transport().is_ok());
    }

    #[test]
    fn rejects_unknown_drivers() {
        let config = Config {
            registry: "nope".to_owned(),
            ..Config::default()
        };
        assert!(config.build_registry().is_err());
    }
}
