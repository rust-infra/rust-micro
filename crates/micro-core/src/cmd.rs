//! Command line and environment configuration.
//!
//! Every `go-micro` service accepts `--flag=value` and `MICRO_*` environment
//! variables. Precedence is: flag > environment > default.

use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    sync::{Arc, OnceLock},
    time::Duration,
};

use parking_lot::RwLock;

use crate::{
    broker::Broker,
    cache::{Cache, MemoryCache},
    errors::{Error, Result},
    registry::Registry,
    store::{MemoryStore, Store},
    transport::{TlsOptions, Transport},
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

/// Process-wide driver factories keyed by driver name.
struct FactoryRegistry<F> {
    factories: OnceLock<RwLock<BTreeMap<String, F>>>,
}

impl<F> FactoryRegistry<F> {
    const fn new() -> Self {
        Self {
            factories: OnceLock::new(),
        }
    }

    fn insert(&self, name: &str, factory: F) {
        self.factories
            .get_or_init(RwLock::default)
            .write()
            .insert(name.to_owned(), factory);
    }

    fn get(&self, name: &str) -> Option<F>
    where
        F: Clone,
    {
        self.factories
            .get_or_init(RwLock::default)
            .read()
            .get(name)
            .cloned()
    }

    fn names(&self) -> Vec<String> {
        self.factories
            .get_or_init(RwLock::default)
            .read()
            .keys()
            .cloned()
            .collect()
    }
}

static REGISTRY_FACTORIES: FactoryRegistry<RegistryFactory> = FactoryRegistry::new();
static BROKER_FACTORIES: FactoryRegistry<BrokerFactory> = FactoryRegistry::new();
static TRANSPORT_FACTORIES: FactoryRegistry<TransportFactory> = FactoryRegistry::new();
static STORE_FACTORIES: FactoryRegistry<StoreFactory> = FactoryRegistry::new();
static CACHE_FACTORIES: FactoryRegistry<CacheFactory> = FactoryRegistry::new();

/// Registers an external registry driver, used by `micro-plugins`.
pub fn register_registry(name: &str, factory: RegistryFactory) {
    REGISTRY_FACTORIES.insert(name, factory);
}

/// Registers an external broker driver.
pub fn register_broker(name: &str, factory: BrokerFactory) {
    BROKER_FACTORIES.insert(name, factory);
}

/// Registers an external transport driver.
pub fn register_transport(name: &str, factory: TransportFactory) {
    TRANSPORT_FACTORIES.insert(name, factory);
}

/// Registers an external store driver.
pub fn register_store(name: &str, factory: StoreFactory) {
    STORE_FACTORIES.insert(name, factory);
}

/// Registers an external cache driver.
pub fn register_cache(name: &str, factory: CacheFactory) {
    CACHE_FACTORIES.insert(name, factory);
}

/// Names of every registered driver, for `micro` CLI help output.
#[must_use]
pub fn registered_registries() -> Vec<String> {
    REGISTRY_FACTORIES.names()
}

/// Names of every registered store driver.
#[must_use]
pub fn registered_stores() -> Vec<String> {
    STORE_FACTORIES.names()
}

/// Names of every registered cache driver.
#[must_use]
pub fn registered_caches() -> Vec<String> {
    CACHE_FACTORIES.names()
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
    /// Overall request timeout for one client call.
    pub client_request_timeout: Duration,
    /// Retries after the first client attempt.
    pub client_retries: usize,
    /// Maximum idle connections kept per address.
    pub client_pool_size: usize,
    /// Maximum age of an idle client connection.
    pub client_pool_ttl: Duration,
    /// Bound on closing an idle client connection.
    pub client_pool_close_timeout: Duration,
    /// PEM CA bundle used to verify TLS servers (`--tls_ca` / `MICRO_TLS_CA`).
    pub tls_ca: String,
    /// PEM client certificate presented to mTLS servers (`--tls_cert` /
    /// `MICRO_TLS_CERT`).
    pub tls_cert: String,
    /// PEM client private key matching [`Self::tls_cert`] (`--tls_key` /
    /// `MICRO_TLS_KEY`).
    pub tls_key: String,
    /// TLS server name checked on outbound dials (`--tls_server_name` /
    /// `MICRO_TLS_SERVER_NAME`).
    pub tls_server_name: String,
    /// Server name from `--server_name` / `MICRO_SERVER_NAME`.
    pub server_name: String,
    /// Server version from `--server_version` / `MICRO_SERVER_VERSION`.
    pub server_version: String,
    /// Server id from `--server_id` / `MICRO_SERVER_ID`.
    pub server_id: String,
    /// Log filter.
    pub log_level: String,
    /// Store driver name.
    pub store: String,
    /// Store addresses/paths.
    pub store_address: Vec<String>,
    /// Store database/schema option.
    pub store_database: String,
    /// Store table option.
    pub store_table: String,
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
            client_request_timeout: Duration::from_secs(30),
            client_retries: 5,
            client_pool_size: 100,
            client_pool_ttl: Duration::from_secs(60),
            client_pool_close_timeout: Duration::from_secs(1),
            tls_ca: String::new(),
            tls_cert: String::new(),
            tls_key: String::new(),
            tls_server_name: String::new(),
            server_name: String::new(),
            server_version: String::new(),
            server_id: String::new(),
            log_level: "info".to_owned(),
            store: "memory".to_owned(),
            store_address: Vec::new(),
            store_database: "micro".to_owned(),
            store_table: "micro".to_owned(),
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

fn parse_duration(value: &str) -> Result<Duration> {
    if value == "0" {
        return Ok(Duration::ZERO);
    }

    let mut rest = value.strip_prefix('+').unwrap_or(value);
    if rest.is_empty() {
        return Err(Error::bad_request(
            "go.micro.cmd",
            format!("invalid duration {value}"),
        ));
    }

    let mut total = 0.0_f64;
    while !rest.is_empty() {
        let number_end = rest
            .find(|character: char| !(character.is_ascii_digit() || character == '.'))
            .unwrap_or(rest.len());
        if number_end == 0 {
            return Err(Error::bad_request(
                "go.micro.cmd",
                format!("invalid duration {value}"),
            ));
        }
        let number = rest[..number_end].parse::<f64>().map_err(|err| {
            Error::bad_request("go.micro.cmd", format!("invalid duration {value}: {err}"))
        })?;
        rest = &rest[number_end..];

        let unit_end = rest
            .find(|character: char| character.is_ascii_digit() || character == '.')
            .unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];

        let multiplier = match unit {
            "ns" => 1.0e-9,
            "us" | "µs" | "μs" => 1.0e-6,
            "ms" => 1.0e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => {
                return Err(Error::bad_request(
                    "go.micro.cmd",
                    format!("invalid duration unit in {value}"),
                ));
            }
        };
        total += number * multiplier;
    }

    Duration::try_from_secs_f64(total).map_err(|err| {
        Error::bad_request("go.micro.cmd", format!("invalid duration {value}: {err}"))
    })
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
            "client_request_timeout" => {
                self.client_request_timeout = parse_duration(value)?;
            }
            "client_retries" => {
                let retries = value.parse::<i64>().map_err(|err| {
                    Error::bad_request(
                        "go.micro.cmd",
                        format!("invalid client_retries {value}: {err}"),
                    )
                })?;
                if retries >= 0 {
                    self.client_retries = usize::try_from(retries).map_err(|err| {
                        Error::bad_request(
                            "go.micro.cmd",
                            format!("invalid client_retries {value}: {err}"),
                        )
                    })?;
                }
            }
            "client_pool_size" => {
                let size = value.parse::<i64>().map_err(|err| {
                    Error::bad_request(
                        "go.micro.cmd",
                        format!("invalid client_pool_size {value}: {err}"),
                    )
                })?;
                if size > 0 {
                    self.client_pool_size = usize::try_from(size).map_err(|err| {
                        Error::bad_request(
                            "go.micro.cmd",
                            format!("invalid client_pool_size {value}: {err}"),
                        )
                    })?;
                }
            }
            "client_pool_ttl" => {
                self.client_pool_ttl = parse_duration(value)?;
            }
            "client_pool_close_timeout" => {
                self.client_pool_close_timeout = parse_duration(value)?;
            }
            "tls_ca" => self.tls_ca = value.to_owned(),
            "tls_cert" => self.tls_cert = value.to_owned(),
            "tls_key" => self.tls_key = value.to_owned(),
            "tls_server_name" => self.tls_server_name = value.to_owned(),
            "server_name" => self.server_name = value.to_owned(),
            "server_version" => self.server_version = value.to_owned(),
            "server_id" => self.server_id = value.to_owned(),
            "log_level" => self.log_level = value.to_owned(),
            "store" => self.store = value.to_owned(),
            "store_address" => self.store_address = split_addresses(value),
            "store_database" => self.store_database = value.to_owned(),
            "store_table" => self.store_table = value.to_owned(),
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

    /// Builds client options from the Go-compatible duration and pool flags.
    #[must_use]
    pub fn client_options(&self) -> crate::client::Options {
        crate::client::Options {
            timeout: self.client_request_timeout,
            retries: self.client_retries,
            pool_size: self.client_pool_size,
            pool_ttl: self.client_pool_ttl,
            pool_close_timeout: self.client_pool_close_timeout,
            ..crate::client::Options::default()
        }
    }

    /// Builds the configured registry.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_registry(&self) -> Result<Arc<dyn Registry>> {
        if let Some(factory) = REGISTRY_FACTORIES.get(&self.registry) {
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
        if let Some(factory) = BROKER_FACTORIES.get(&self.broker) {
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
    /// Client TLS options apply to outbound RPC dials. They do not enable TLS
    /// on built-in HTTP or gRPC listeners; supply a transport constructed with
    /// TLS when the service itself must serve TLS.
    ///
    /// # Errors
    /// Fails for an unknown driver name or invalid TLS configuration.
    pub fn build_transport(&self) -> Result<Arc<dyn Transport>> {
        if let Some(factory) = TRANSPORT_FACTORIES.get(&self.transport) {
            return factory(self);
        }
        match self.transport.as_str() {
            "memory" => Ok(Arc::new(crate::transport::memory::MemoryTransport::new())),
            #[cfg(feature = "http-transport")]
            "http" => {
                let version = self.http_version.parse()?;
                let transport = match self.tls_options()? {
                    Some(tls) => {
                        crate::transport::http::HttpTransport::with_version_and_outbound_tls(
                            version, tls,
                        )
                    }
                    None => crate::transport::http::HttpTransport::with_version(version),
                };
                Ok(Arc::new(transport))
            }
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown transport {other}"),
            )),
        }
    }

    /// Loads outbound TLS settings from the configured PEM file paths.
    ///
    /// Returns `None` when neither a CA bundle nor a client identity is
    /// configured. Server certificate verification is always enabled.
    ///
    /// # Errors
    /// Fails when only one of the client certificate and private key is set,
    /// or when a configured PEM file cannot be read.
    pub fn tls_options(&self) -> Result<Option<TlsOptions>> {
        let has_certificate = !self.tls_cert.is_empty();
        let has_key = !self.tls_key.is_empty();
        if has_certificate != has_key {
            return Err(Error::bad_request(
                "go.micro.cmd",
                "TLS client certificate and private key must be provided together",
            ));
        }
        if self.tls_ca.is_empty() && !has_certificate {
            return Ok(None);
        }
        let read = |label: &str, path: &str| -> Result<Vec<u8>> {
            std::fs::read(path).map_err(|err| {
                Error::bad_request("go.micro.cmd", format!("read TLS {label} {path}: {err}"))
            })
        };
        let trusted_ca_pem = if self.tls_ca.is_empty() {
            None
        } else {
            Some(read("CA", &self.tls_ca)?)
        };
        let client_certificate_pem = if has_certificate {
            Some(read("client certificate", &self.tls_cert)?)
        } else {
            None
        };
        let client_private_key_pem = if has_key {
            Some(read("client key", &self.tls_key)?)
        } else {
            None
        };
        Ok(Some(TlsOptions {
            trusted_ca_pem,
            client_certificate_pem,
            client_private_key_pem,
            server_name: (!self.tls_server_name.is_empty()).then(|| self.tls_server_name.clone()),
            ..TlsOptions::default()
        }))
    }

    /// Builds the configured store.
    ///
    /// # Errors
    /// Fails for an unknown driver name.
    pub fn build_store(&self) -> Result<Arc<dyn Store>> {
        if let Some(factory) = STORE_FACTORIES.get(&self.store) {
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
        if let Some(factory) = CACHE_FACTORIES.get(&self.cache) {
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
    fn factory_registry_keeps_sorted_names_and_replaces_entries() {
        let factories = FactoryRegistry::<u32>::new();
        assert!(factories.get("missing").is_none());
        factories.insert("z", 1);
        factories.insert("a", 2);
        factories.insert("z", 3);
        assert_eq!(factories.get("z"), Some(3));
        assert_eq!(factories.names(), ["a", "z"]);
    }

    #[test]
    fn registration_defaults_match_go() {
        let config = Config::default();
        assert_eq!(config.register_ttl, 60);
        assert_eq!(config.register_interval, 30);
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
    fn parses_client_durations_and_pool_options() -> Result<()> {
        let config = Config::from_parts(
            &args(&[
                "--client_request_timeout=500ms",
                "--client_retries=2",
                "--client_pool_size=7",
                "--client_pool_ttl=1m30s",
                "--client_pool_close_timeout=250ms",
            ]),
            &[],
        )?;
        assert_eq!(config.client_request_timeout, Duration::from_millis(500));
        assert_eq!(config.client_retries, 2);
        assert_eq!(config.client_pool_size, 7);
        assert_eq!(config.client_pool_ttl, Duration::from_secs(90));
        assert_eq!(config.client_pool_close_timeout, Duration::from_millis(250));

        let options = config.client_options();
        assert_eq!(options.timeout, Duration::from_millis(500));
        assert_eq!(options.retries, 2);
        assert_eq!(options.pool_size, 7);
        assert_eq!(options.pool_ttl, Duration::from_secs(90));
        assert_eq!(options.pool_close_timeout, Duration::from_millis(250));
        Ok(())
    }

    #[test]
    fn parses_server_identity_and_store_options() -> Result<()> {
        let config = Config::from_parts(
            &args(&["--server_name=greeter", "--store_table=records"]),
            &[
                ("MICRO_SERVER_VERSION".to_owned(), "1.2.3".to_owned()),
                ("MICRO_SERVER_ID".to_owned(), "node-a".to_owned()),
                ("MICRO_STORE_DATABASE".to_owned(), "services".to_owned()),
            ],
        )?;
        assert_eq!(config.server_name, "greeter");
        assert_eq!(config.server_version, "1.2.3");
        assert_eq!(config.server_id, "node-a");
        assert_eq!(config.store_database, "services");
        assert_eq!(config.store_table, "records");
        Ok(())
    }

    #[test]
    fn parses_tls_client_options() -> Result<()> {
        let config = Config::from_parts(
            &args(&[
                "--tls-ca=/ca.pem",
                "--tls_cert",
                "/cert.pem",
                "--tls-key=/key.pem",
            ]),
            &[("MICRO_TLS_SERVER_NAME".to_owned(), "wallet".to_owned())],
        )?;
        assert_eq!(config.tls_ca, "/ca.pem");
        assert_eq!(config.tls_cert, "/cert.pem");
        assert_eq!(config.tls_key, "/key.pem");
        assert_eq!(config.tls_server_name, "wallet");
        Ok(())
    }

    #[test]
    fn tls_options_require_enabled_material_and_identity_pairs() -> Result<()> {
        assert!(Config::default().tls_options()?.is_none());

        let server_name_only = Config {
            tls_server_name: "wallet".to_owned(),
            ..Config::default()
        };
        assert!(server_name_only.tls_options()?.is_none());

        let missing_key = Config {
            tls_cert: "/cert.pem".to_owned(),
            ..Config::default()
        };
        assert!(missing_key.tls_options().is_err());
        Ok(())
    }

    #[cfg(feature = "http-transport")]
    #[tokio::test]
    async fn http_tls_config_applies_to_dials_not_listeners() -> Result<()> {
        use crate::transport::{Message, TlsOptions, Transport, http::HttpTransport};

        let generated = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
        ])
        .expect("generate certificate");
        let certificate = generated.cert.pem();
        let key = generated.signing_key.serialize_pem();
        let dir =
            std::env::temp_dir().join(format!("rust-micro-cmd-tls-{}", crate::util::unique_id("")));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let ca = dir.join("ca.pem");
        std::fs::write(&ca, certificate.as_bytes()).expect("write ca");

        let config = Config {
            transport: "http".to_owned(),
            tls_ca: ca.to_string_lossy().into_owned(),
            ..Config::default()
        };
        let transport = config.build_transport().expect("transport");

        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let server = tokio::spawn(async move {
            let mut socket = listener.accept().await.expect("accept");
            let frame = socket.recv().await.expect("server recv");
            assert_eq!(frame.body, bytes::Bytes::from_static(b"plain"));
            let mut reply = Message::default();
            reply.body = bytes::Bytes::from_static(b"ok");
            socket.send(reply).await.expect("server send");
        });
        let mut plain = HttpTransport::new()
            .without_proxy()
            .dial(&address)
            .await
            .expect("plaintext dial");
        let mut frame = Message::default();
        frame.body = bytes::Bytes::from_static(b"plain");
        tokio::time::timeout(Duration::from_secs(2), async {
            plain.send(frame).await.expect("send");
            assert_eq!(
                plain.recv().await.expect("recv").body,
                bytes::Bytes::from_static(b"ok")
            );
        })
        .await
        .expect("listener must stay plaintext");
        server.await.expect("server task");

        let server_transport = HttpTransport::with_tls(TlsOptions {
            certificate_pem: Some(certificate.into_bytes()),
            private_key_pem: Some(key.into_bytes()),
            ..TlsOptions::default()
        })
        .without_proxy();
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("tls listen");
        let address = listener.addr().to_string();
        let server = tokio::spawn(async move {
            let mut socket = listener.accept().await.expect("accept");
            let frame = socket.recv().await.expect("server recv");
            assert_eq!(frame.body, bytes::Bytes::from_static(b"tls"));
            let mut reply = Message::default();
            reply.body = bytes::Bytes::from_static(b"ok");
            socket.send(reply).await.expect("server send");
        });
        let mut tls = transport.dial(&address).await.expect("outbound tls dial");
        let mut frame = Message::default();
        frame.body = bytes::Bytes::from_static(b"tls");
        tokio::time::timeout(Duration::from_secs(2), async {
            tls.send(frame).await.expect("send");
            assert_eq!(
                tls.recv().await.expect("recv").body,
                bytes::Bytes::from_static(b"ok")
            );
        })
        .await
        .expect("outbound dial must use tls");
        server.await.expect("server task");

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn rejects_invalid_client_duration() {
        let error = Config::from_parts(&args(&["--client_request_timeout=soon"]), &[])
            .expect_err("invalid duration");
        assert_eq!(error.code, 400);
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
