//! Command line and environment configuration.
//!
//! Every `go-micro` service accepts `--flag=value` and `MICRO_*` environment
//! variables. Precedence is: flag > environment > default.

use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

use parking_lot::RwLock;

use crate::{
    broker::Broker,
    errors::{Error, Result},
    registry::Registry,
    transport::Transport,
};

/// Factory for a named registry driver.
pub type RegistryFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Registry>> + Send + Sync>;
/// Factory for a named broker driver.
pub type BrokerFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Broker>> + Send + Sync>;
/// Factory for a named transport driver.
pub type TransportFactory = Arc<dyn Fn(&Config) -> Result<Arc<dyn Transport>> + Send + Sync>;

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

/// Names of every registered driver, for `micro` CLI help output.
#[must_use]
pub fn registered_registries() -> Vec<String> {
    registry_factories().read().keys().cloned().collect()
}

/// Resolved configuration.
#[derive(Clone, Debug)]
pub struct Config {
    /// Registry driver name.
    pub registry: String,
    /// Registry addresses.
    pub registry_address: Vec<String>,
    /// Broker driver name.
    pub broker: String,
    /// Broker addresses.
    pub broker_address: Vec<String>,
    /// Transport driver name.
    pub transport: String,
    /// Server listen address.
    pub server_address: String,
    /// Address advertised to the registry.
    pub server_advertise: String,
    /// Log filter.
    pub log_level: String,
    /// Service metadata from `--metadata` / `MICRO_METADATA`.
    pub metadata: BTreeMap<String, String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            registry: default_registry(),
            registry_address: Vec::new(),
            broker: "memory".to_owned(),
            broker_address: Vec::new(),
            transport: default_transport(),
            server_address: ":0".to_owned(),
            server_advertise: String::new(),
            log_level: "info".to_owned(),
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
    #[must_use]
    pub fn from_env_and_args() -> Self {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let env: Vec<(String, String)> = std::env::vars().collect();
        Self::from_parts(&args, &env)
    }

    /// Deterministic form of [`Config::from_env_and_args`], for tests.
    #[must_use]
    pub fn from_parts(args: &[String], env: &[(String, String)]) -> Self {
        let mut config = Self::default();

        for (key, value) in env {
            if let Some(name) = key.strip_prefix("MICRO_") {
                config.set(name, value);
            }
        }

        let mut index = 0;
        while index < args.len() {
            let arg = &args[index];
            if let Some(flag) = arg.strip_prefix("--") {
                match flag.split_once('=') {
                    Some((name, value)) => config.set(name, value),
                    None => {
                        if let Some(value) = args.get(index + 1)
                            && !value.starts_with("--")
                        {
                            config.set(flag, value);
                            index += 1;
                        }
                    }
                }
            }
            index += 1;
        }

        config
    }

    fn set(&mut self, name: &str, value: &str) {
        match name.to_ascii_lowercase().replace('-', "_").as_str() {
            "registry" => self.registry = value.to_owned(),
            "registry_address" => self.registry_address = split_addresses(value),
            "broker" => self.broker = value.to_owned(),
            "broker_address" => self.broker_address = split_addresses(value),
            "transport" => self.transport = value.to_owned(),
            "server_address" => self.server_address = value.to_owned(),
            "server_advertise" => self.server_advertise = value.to_owned(),
            "log_level" => self.log_level = value.to_owned(),
            "metadata" => {
                for pair in value.split(',') {
                    if let Some((key, value)) = pair.split_once('=') {
                        self.metadata
                            .insert(key.trim().to_owned(), value.trim().to_owned());
                    }
                }
            }
            _ => {}
        }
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
            "mdns" | "local" => Ok(Arc::new(
                crate::registry::mdns::MdnsRegistry::with_addresses(&self.registry_address),
            )),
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
        if let Some(factory) = broker_factories().read().get(&self.broker).cloned() {
            return factory(self);
        }
        match self.broker.as_str() {
            "memory" => Ok(Arc::new(crate::broker::memory::MemoryBroker::new())),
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
            "http" => Ok(Arc::new(crate::transport::http::HttpTransport::new())),
            other => Err(Error::bad_request(
                "go.micro.cmd",
                format!("unknown transport {other}"),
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
    fn flags_override_environment() {
        let env = vec![
            ("MICRO_REGISTRY".to_owned(), "memory".to_owned()),
            ("MICRO_SERVER_ADDRESS".to_owned(), ":9000".to_owned()),
        ];
        let config = Config::from_parts(
            &args(&["--registry=mdns", "--server-address", ":9100"]),
            &env,
        );
        assert_eq!(config.registry, "mdns");
        assert_eq!(config.server_address, ":9100");
    }

    #[test]
    fn parses_address_lists_and_metadata() {
        let config = Config::from_parts(
            &args(&[
                "--registry_address=127.0.0.1:2379,127.0.0.1:2380",
                "--metadata=env=prod,region=eu",
            ]),
            &[],
        );
        assert_eq!(config.registry_address.len(), 2);
        assert_eq!(config.metadata.get("env").map(String::as_str), Some("prod"));
        assert_eq!(
            config.metadata.get("region").map(String::as_str),
            Some("eu")
        );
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
