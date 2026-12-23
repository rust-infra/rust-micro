//! Shared NATS connection setup for the broker, registry, and transport drivers.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_nats::{Client, ConnectOptions};
use micro_core::{
    errors::{Error, Result},
    transport::TlsOptions,
};
use tokio::sync::Mutex;

pub(crate) const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// NATS driver that owns a connection, used for error ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NatsDriver {
    Broker,
    Registry,
    Transport,
}

impl NatsDriver {
    fn id(self) -> &'static str {
        match self {
            Self::Broker => "go.micro.broker.nats",
            Self::Registry => "go.micro.registry.nats",
            Self::Transport => "go.micro.transport.nats",
        }
    }

    fn connect_error(self, error: impl fmt::Display) -> Error {
        let detail = match self {
            Self::Broker => error.to_string(),
            Self::Registry | Self::Transport => format!("connect: {error}"),
        };
        Error::service_unavailable(self.id(), detail)
    }
}

/// How long a connection handle keeps its `async-nats` client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClientReuse {
    /// Reuse one client until [`NatsConnection::disconnect`] clears it.
    Cached,
    /// Create a fresh client for every operation.
    PerOperation,
}

/// Normalized NATS endpoints, TLS settings, and client lifetime policy.
#[derive(Clone)]
pub(crate) struct NatsConnection {
    addresses: Vec<String>,
    tls: Option<Arc<TlsOptions>>,
    driver: NatsDriver,
    reuse: ClientReuse,
    client: Arc<Mutex<Option<(u64, Client)>>>,
    generation: Arc<AtomicU64>,
}

impl fmt::Debug for NatsConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsConnection")
            .field("addresses", &self.addresses)
            .field("reuse", &self.reuse)
            .field("tls", &self.tls.is_some())
            .finish()
    }
}

impl NatsConnection {
    /// Builds a normalized connection configuration for one NATS driver.
    pub(crate) fn new<I, S>(driver: NatsDriver, reuse: ClientReuse, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            addresses: normalize_addresses(addresses),
            tls: None,
            driver,
            reuse,
            client: Arc::new(Mutex::new(None)),
            generation: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Requires TLS using the supplied certificate and trust settings.
    pub(crate) fn set_tls(&mut self, tls: TlsOptions) {
        self.tls = Some(Arc::new(tls));
    }

    /// Normalized server addresses used by this connection.
    pub(crate) fn addresses(&self) -> &[String] {
        &self.addresses
    }

    /// TLS settings, when enabled.
    pub(crate) fn tls(&self) -> Option<&TlsOptions> {
        self.tls.as_deref()
    }

    /// Returns a client according to the configured reuse policy.
    pub(crate) async fn client(&self) -> Result<Client> {
        Ok(self.client_with_generation().await?.0)
    }

    /// Returns a client and its cache generation.
    ///
    /// Per-operation connections always report generation `0`; a cached
    /// connection receives a fresh non-zero generation whenever it is created.
    pub(crate) async fn client_with_generation(&self) -> Result<(Client, u64)> {
        if self.reuse == ClientReuse::PerOperation {
            return Ok((self.connect().await?, 0));
        }
        let mut client = self.client.lock().await;
        if let Some((generation, client)) = client.as_ref() {
            return Ok((client.clone(), *generation));
        }
        let connected = self.connect().await?;
        let generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1;
        *client = Some((generation, connected.clone()));
        Ok((connected, generation))
    }

    /// Builds an independent cached connection with the same configuration.
    ///
    /// Transport sockets and listeners use separate sessions so one stream can
    /// reconnect without disturbing the others.
    pub(crate) fn session(&self) -> Self {
        Self {
            addresses: self.addresses.clone(),
            tls: self.tls.clone(),
            driver: self.driver,
            reuse: ClientReuse::Cached,
            client: Arc::new(Mutex::new(None)),
            generation: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Returns the generation of the currently cached client, if any.
    pub(crate) async fn cached_generation(&self) -> Option<u64> {
        if self.reuse == ClientReuse::PerOperation {
            return None;
        }
        self.client
            .lock()
            .await
            .as_ref()
            .map(|(generation, _)| *generation)
    }

    /// Clears the cached client when it is still the given generation.
    pub(crate) async fn invalidate(&self, generation: u64) {
        if self.reuse == ClientReuse::PerOperation {
            return;
        }
        let mut client = self.client.lock().await;
        if client
            .as_ref()
            .is_some_and(|(current, _)| *current == generation)
        {
            *client = None;
        }
    }

    /// Clears the cached client, if this connection reuses one.
    pub(crate) async fn disconnect(&self) {
        *self.client.lock().await = None;
    }

    async fn connect(&self) -> Result<Client> {
        let mut options = ConnectOptions::new().connection_timeout(CONNECT_TIMEOUT);
        if let Some(tls) = &self.tls {
            options = options
                .require_tls(true)
                .tls_client_config(micro_core::transport::tls::client_config(tls)?);
        }
        options
            .connect(&self.addresses)
            .await
            .map_err(|err| self.driver.connect_error(err))
    }
}

fn normalize_addresses<I, S>(addresses: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut normalized = Vec::new();
    for address in addresses {
        for entry in address.as_ref().split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let address = if entry.starts_with("nats://") || entry.starts_with("tls://") {
                entry.to_owned()
            } else {
                format!("nats://{entry}")
            };
            normalized.push(address);
        }
    }
    if normalized.is_empty() {
        normalized.push(DEFAULT_NATS_URL.to_owned());
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_default_and_normalize() {
        assert_eq!(
            normalize_addresses(std::iter::empty::<&str>()),
            [DEFAULT_NATS_URL]
        );
        assert_eq!(
            normalize_addresses(["127.0.0.1:4222, tls://nats:4222".to_owned()]),
            ["nats://127.0.0.1:4222", "tls://nats:4222"]
        );
        assert_eq!(
            normalize_addresses([" nats://one:4222 ", " , two:4222 "]),
            ["nats://one:4222", "nats://two:4222"]
        );
    }

    #[test]
    fn empty_single_address_uses_default() {
        let connection = NatsConnection::new(NatsDriver::Broker, ClientReuse::Cached, [""]);
        assert_eq!(
            connection.addresses(),
            [DEFAULT_NATS_URL.to_owned()].as_slice()
        );
    }

    #[test]
    fn session_shares_configuration_without_sharing_cache() {
        let transport = NatsConnection::new(
            NatsDriver::Transport,
            ClientReuse::PerOperation,
            ["nats://127.0.0.1:4222"],
        );
        let session = transport.session();
        assert_eq!(session.addresses(), transport.addresses());
        assert_eq!(session.driver, NatsDriver::Transport);
        assert_eq!(session.reuse, ClientReuse::Cached);
        assert!(!Arc::ptr_eq(&session.client, &transport.client));
        assert!(!Arc::ptr_eq(&session.generation, &transport.generation));
    }

    #[test]
    fn connection_error_ids_and_details_are_preserved() {
        let broker = NatsDriver::Broker.connect_error("boom");
        assert_eq!(broker.id, "go.micro.broker.nats");
        assert_eq!(broker.detail, "boom");

        let registry = NatsDriver::Registry.connect_error("boom");
        assert_eq!(registry.id, "go.micro.registry.nats");
        assert_eq!(registry.detail, "connect: boom");

        let transport = NatsDriver::Transport.connect_error("boom");
        assert_eq!(transport.id, "go.micro.transport.nats");
        assert_eq!(transport.detail, "connect: boom");
    }
}
