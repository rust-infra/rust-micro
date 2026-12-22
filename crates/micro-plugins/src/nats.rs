//! NATS registry, broker, and transport drivers.
//!
//! Messages use go-micro's JSON codec shape (`header` plus base64 `body`), so a
//! Go service using the NATS broker can exchange events with this driver.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::StreamExt as _;
use micro_core::{
    broker::{Broker, Event, Handler, Message, SubscribeOptions, Subscriber},
    errors::{Error, Result},
};
use tokio::task::JoinHandle;

use crate::nats_connection::{ClientReuse, NatsConnection, NatsDriver};

pub use crate::nats_registry::NatsRegistry;
pub use crate::nats_transport::NatsTransport;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// NATS broker.
pub struct NatsBroker {
    connection: NatsConnection,
}

impl std::fmt::Debug for NatsBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsBroker")
            .field("url", &self.connection.addresses().join(","))
            .finish()
    }
}

impl NatsBroker {
    /// Creates a broker for `url` (default `nats://127.0.0.1:4222`).
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            connection: NatsConnection::new(NatsDriver::Broker, ClientReuse::Cached, [url]),
        }
    }

    /// Requires TLS, using the given certificate settings.
    #[must_use]
    pub fn with_tls(mut self, tls: micro_core::transport::TlsOptions) -> Self {
        self.connection.set_tls(tls);
        self
    }
}

fn message_event(message: &async_nats::Message) -> std::result::Result<Event, String> {
    Ok(Event {
        id: micro_core::util::unique_id("nats"),
        topic: message.subject.to_string(),
        message: micro_core::broker::wire::decode(&message.payload).map_err(|err| err.detail)?,
        timestamp: micro_core::util::unix_seconds(),
    })
}

async fn synchronize(client: &async_nats::Client) -> Result<()> {
    let inbox = client.new_inbox();
    let mut subscriber = client
        .subscribe(inbox.clone())
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
    client
        .publish(inbox, bytes::Bytes::new())
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
    client
        .flush()
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, subscriber.next()).await {
        Ok(Some(_)) => {
            let _ = subscriber.unsubscribe().await;
            Ok(())
        }
        Ok(None) => Err(Error::service_unavailable(
            "go.micro.broker.nats",
            "handshake subscription closed",
        )),
        Err(_) => Err(Error::timeout(
            "go.micro.broker.nats",
            "NATS handshake timed out",
        )),
    }
}

struct NatsSubscriber {
    topic: String,
    task: JoinHandle<()>,
}

#[async_trait]
impl Subscriber for NatsSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        self.task.abort();
        Ok(())
    }
}

#[async_trait]
impl Broker for NatsBroker {
    #[tracing::instrument(name = "broker.connect", skip(self), fields(micro.broker = "nats"), err)]
    async fn connect(&self) -> Result<()> {
        let _ = self.connection.client().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "nats"), err)]
    async fn disconnect(&self) -> Result<()> {
        self.connection.disconnect().await;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "nats", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        let payload = micro_core::broker::wire::encode(&message)?;
        let client = self.connection.client().await?;
        client
            .publish(topic.to_owned(), bytes::Bytes::from(payload))
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
        client
            .flush()
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))
    }

    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        self.subscribe_with(topic, handler, SubscribeOptions::default())
            .await
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler, options),
        fields(micro.broker = "nats", micro.topic = %topic, micro.queue = options.queue.as_deref().unwrap_or("")),
        err
    )]
    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        let client = self.connection.client().await?;
        let mut subscriber = match options.queue.filter(|queue| !queue.is_empty()) {
            Some(queue) => client.queue_subscribe(topic.to_owned(), queue).await,
            None => client.subscribe(topic.to_owned()).await,
        }
        .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
        synchronize(&client).await?;
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                while let Some(message) = subscriber.next().await {
                    match message_event(&message) {
                        Ok(event) => handler(event).await,
                        Err(err) => {
                            tracing::warn!(error = %err, "nats broker envelope decode failed");
                        }
                    }
                }
            },
            tracing::Span::current(),
        ));
        Ok(Box::new(NatsSubscriber {
            topic: topic.to_owned(),
            task,
        }))
    }

    fn string(&self) -> String {
        "nats".to_owned()
    }
}

/// Registers the NATS driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_registry(
        "nats",
        Arc::new(|config: &micro_core::cmd::Config| {
            Ok(Arc::new(NatsRegistry::new(&config.registry_address))
                as Arc<dyn micro_core::registry::Registry>)
        }),
    );
    micro_core::cmd::register_broker(
        "nats",
        Arc::new(|config: &micro_core::cmd::Config| {
            let address = config
                .broker_address
                .first()
                .cloned()
                .unwrap_or_else(|| "nats://127.0.0.1:4222".to_owned());
            Ok(Arc::new(NatsBroker::new(address)) as Arc<dyn Broker>)
        }),
    );
    micro_core::cmd::register_transport(
        "nats",
        Arc::new(|config: &micro_core::cmd::Config| {
            let address = std::env::var("MICRO_TRANSPORT_ADDRESS")
                .ok()
                .filter(|address| !address.trim().is_empty())
                .or_else(|| {
                    (config.broker == "nats")
                        .then(|| config.broker_address.first().cloned())
                        .flatten()
                })
                .unwrap_or_default();
            let transport = transport_from_config(config, address)?;
            Ok(Arc::new(transport) as Arc<dyn micro_core::transport::Transport>)
        }),
    );
}

fn transport_from_config(
    config: &micro_core::cmd::Config,
    address: impl Into<String>,
) -> Result<NatsTransport> {
    let transport = NatsTransport::new(address);
    Ok(match config.tls_options()? {
        Some(tls) => transport.with_tls(tls),
        None => transport,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nats_message(subject: &'static str, payload: bytes::Bytes) -> async_nats::Message {
        async_nats::Message {
            subject: subject.into(),
            reply: None,
            payload,
            headers: None,
            status: None,
            description: None,
            length: 0,
        }
    }

    #[test]
    fn event_uses_published_subject_instead_of_wildcard_filter() {
        let mut payload_message = Message {
            body: bytes::Bytes::from_static(b"created"),
            ..Message::default()
        };
        payload_message.header_set("X-Test", "yes");
        let event = message_event(&nats_message(
            "orders.created",
            bytes::Bytes::from(micro_core::broker::wire::encode(&payload_message).expect("encode")),
        ))
        .expect("event");
        assert_eq!(event.topic, "orders.created");
        assert_eq!(event.message, payload_message);
    }

    #[test]
    fn malformed_payload_is_not_delivered() {
        assert!(
            message_event(&nats_message(
                "orders.created",
                bytes::Bytes::from_static(b"not-json"),
            ))
            .is_err()
        );
    }

    #[test]
    fn tls_client_configs_build() {
        micro_core::transport::tls::client_config(&micro_core::transport::TlsOptions::default())
            .expect("default roots");
        micro_core::transport::tls::client_config(&micro_core::transport::TlsOptions::insecure())
            .expect("insecure");
    }

    #[test]
    fn transport_factory_applies_tls_from_config() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "rust-micro-nats-tls-{}",
            micro_core::util::unique_id("")
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let ca = dir.join("ca.pem");
        std::fs::write(&ca, b"ca").expect("write ca");

        let config = micro_core::cmd::Config {
            tls_ca: ca.to_string_lossy().into_owned(),
            ..micro_core::cmd::Config::default()
        };
        let transport = transport_from_config(&config, "127.0.0.1:4222")?;
        assert!(transport.tls().is_some());

        let plain = transport_from_config(&micro_core::cmd::Config::default(), "127.0.0.1:4222")?;
        assert!(plain.tls().is_none());

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
