//! NATS broker driver.
//!
//! Messages use go-micro's JSON codec shape (`header` plus base64 `body`), so a
//! Go service using the NATS broker can exchange events with this driver.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use base64::Engine as _;
use futures_util::StreamExt as _;
use micro_core::{
    broker::{Broker, Event, Handler, Message, SubscribeOptions, Subscriber},
    errors::{Error, Result},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Mutex, task::JoinHandle};

fn null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// NATS broker.
pub struct NatsBroker {
    url: String,
    client: Mutex<Option<async_nats::Client>>,
}

impl std::fmt::Debug for NatsBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsBroker")
            .field("url", &self.url)
            .finish()
    }
}

impl NatsBroker {
    /// Creates a broker for `url` (default `nats://127.0.0.1:4222`).
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            url: if url.is_empty() {
                "nats://127.0.0.1:4222".to_owned()
            } else {
                url
            },
            client: Mutex::new(None),
        }
    }

    async fn client(&self) -> Result<async_nats::Client> {
        let mut client = self.client.lock().await;
        if let Some(client) = client.as_ref() {
            return Ok(client.clone());
        }
        let connected = async_nats::connect(&self.url)
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
        *client = Some(connected.clone());
        Ok(connected)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WireMessage {
    #[serde(default, deserialize_with = "null_default")]
    header: BTreeMap<String, String>,
    body: String,
}

fn encode_message(message: &Message) -> Result<Vec<u8>> {
    serde_json::to_vec(&WireMessage {
        header: message.header.clone(),
        body: base64::engine::general_purpose::STANDARD.encode(&message.body),
    })
    .map_err(|err| Error::internal_server_error("go.micro.broker.nats", err.to_string()))
}

fn decode_message(raw: &[u8]) -> Message {
    match serde_json::from_slice::<WireMessage>(raw) {
        Ok(wire) => Message {
            header: wire.header,
            body: base64::engine::general_purpose::STANDARD
                .decode(wire.body)
                .map(bytes::Bytes::from)
                .unwrap_or_else(|_| bytes::Bytes::copy_from_slice(raw)),
        },
        Err(_) => Message {
            header: BTreeMap::new(),
            body: bytes::Bytes::copy_from_slice(raw),
        },
    }
}

fn message_event(message: &async_nats::Message) -> Event {
    Event {
        id: micro_core::util::unique_id("nats"),
        topic: message.subject.to_string(),
        message: decode_message(&message.payload),
        timestamp: micro_core::util::unix_seconds(),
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
        let _ = self.client().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "nats"), err)]
    async fn disconnect(&self) -> Result<()> {
        *self.client.lock().await = None;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "nats", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        let payload = encode_message(&message)?;
        let client = self.client().await?;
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
        let client = self.client().await?;
        let mut subscriber = match options.queue.filter(|queue| !queue.is_empty()) {
            Some(queue) => client.queue_subscribe(topic.to_owned(), queue).await,
            None => client.subscribe(topic.to_owned()).await,
        }
        .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
        client
            .flush()
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                while let Some(message) = subscriber.next().await {
                    handler(message_event(&message)).await;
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_roundtrip_keeps_headers_and_body() {
        let mut message = Message {
            body: bytes::Bytes::from_static(b"hello"),
            ..Message::default()
        };
        message.header_set("Micro-Topic", "orders");
        let encoded = encode_message(&message).expect("encode");
        let text = String::from_utf8_lossy(&encoded);
        assert!(text.contains("\"Header\""));
        assert!(text.contains("\"Body\""));
        assert_eq!(decode_message(&encoded), message);
    }

    #[test]
    fn event_uses_published_subject_instead_of_wildcard_filter() {
        let mut payload_message = Message {
            body: bytes::Bytes::from_static(b"created"),
            ..Message::default()
        };
        payload_message.header_set("X-Test", "yes");
        let nats_message = async_nats::Message {
            subject: "orders.created".into(),
            reply: None,
            payload: bytes::Bytes::from(encode_message(&payload_message).expect("encode")),
            headers: None,
            status: None,
            description: None,
            length: 0,
        };
        let event = message_event(&nats_message);
        assert_eq!(event.topic, "orders.created");
        assert_eq!(event.message, payload_message);
    }
}
