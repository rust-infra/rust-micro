//! Kafka broker driver.
//!
//! Messages are JSON broker envelopes in the record value. Publishing is
//! partition-aware, and subscriptions start at the latest offset on every
//! partition. Consumed record headers are merged into the message headers, and
//! `Micro-Topic` / `Content-Type` defaults match go-micro's Kafka consumer.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use chrono::Utc;
use futures_util::StreamExt as _;
use micro_core::{
    broker::{Broker, Event, Handler, Message, Subscriber},
    errors::{Error, Result},
};
use rskafka::{
    client::{
        Client, ClientBuilder,
        consumer::{StartOffset, StreamConsumerBuilder},
        partition::{Compression, UnknownTopicHandling},
    },
    record::Record,
};
use tokio::{sync::Mutex, task::JoinHandle};

/// Kafka broker.
pub struct KafkaBroker {
    brokers: Vec<String>,
    client: Mutex<Option<Arc<Client>>>,
    partitions: Mutex<BTreeMap<String, Vec<i32>>>,
    cursor: AtomicUsize,
}

impl std::fmt::Debug for KafkaBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaBroker")
            .field("brokers", &self.brokers)
            .finish()
    }
}

impl KafkaBroker {
    /// Creates a broker from bootstrap brokers.
    #[must_use]
    pub fn new(brokers: &[String]) -> Self {
        Self {
            brokers: if brokers.is_empty() {
                vec!["127.0.0.1:9092".to_owned()]
            } else {
                brokers.to_vec()
            },
            client: Mutex::new(None),
            partitions: Mutex::new(BTreeMap::new()),
            cursor: AtomicUsize::new(0),
        }
    }

    async fn client(&self) -> Result<Arc<Client>> {
        let mut client = self.client.lock().await;
        if let Some(client) = client.as_ref() {
            return Ok(Arc::clone(client));
        }
        let connected = ClientBuilder::new(self.brokers.clone())
            .build()
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.kafka", err.to_string()))?;
        let connected = Arc::new(connected);
        *client = Some(Arc::clone(&connected));
        Ok(connected)
    }

    async fn ensure_topic(&self, topic: &str) -> Result<()> {
        let client = self.client().await?;
        let controller = client
            .controller_client()
            .map_err(|err| Error::service_unavailable("go.micro.broker.kafka", err.to_string()))?;
        let _ = controller.create_topic(topic.to_owned(), 1, 1, 5000).await;
        Ok(())
    }

    async fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        {
            let cached = self.partitions.lock().await;
            if let Some(partitions) = cached.get(topic)
                && !partitions.is_empty()
            {
                return Ok(partitions.clone());
            }
        }
        let client = self.client().await?;
        let topics = client
            .list_topics()
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.kafka", err.to_string()))?;
        let mut partitions = topics
            .into_iter()
            .find(|entry| entry.name == topic)
            .map(|entry| entry.partitions.into_iter().collect::<Vec<_>>())
            .unwrap_or_default();
        if partitions.is_empty() {
            partitions.push(0);
        }
        self.partitions
            .lock()
            .await
            .insert(topic.to_owned(), partitions.clone());
        Ok(partitions)
    }
}

struct KafkaSubscriber {
    topic: String,
    tasks: Vec<JoinHandle<()>>,
}

fn record_message(topic: &str, record: &Record) -> Option<Message> {
    let value = record.value.as_deref()?;
    let mut message = crate::wire::decode(value);
    for (key, value) in &record.headers {
        message.header_set(key, String::from_utf8_lossy(value));
    }
    message.header_set("Micro-Topic", topic);
    if message.header_get("Content-Type").is_none() {
        message.header_set("Content-Type", "application/json");
    }
    Some(message)
}

#[async_trait]
impl Subscriber for KafkaSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        for task in &self.tasks {
            task.abort();
        }
        Ok(())
    }
}

#[async_trait]
impl Broker for KafkaBroker {
    #[tracing::instrument(name = "broker.connect", skip(self), fields(micro.broker = "kafka"), err)]
    async fn connect(&self) -> Result<()> {
        let _ = self.client().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "kafka"), err)]
    async fn disconnect(&self) -> Result<()> {
        *self.client.lock().await = None;
        self.partitions.lock().await.clear();
        self.cursor.store(0, Ordering::Relaxed);
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "kafka", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        self.ensure_topic(topic).await?;
        let client = self.client().await?;
        let partitions = self.partitions(topic).await?;
        let index = self.cursor.fetch_add(1, Ordering::Relaxed) % partitions.len();
        let partition_id = partitions[index];
        let partition = client
            .partition_client(topic.to_owned(), partition_id, UnknownTopicHandling::Retry)
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.kafka", err.to_string()))?;
        partition
            .produce(
                vec![Record {
                    key: None,
                    value: Some(crate::wire::encode(&message)?),
                    headers: BTreeMap::new(),
                    timestamp: Utc::now(),
                }],
                Compression::NoCompression,
            )
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.kafka", err.to_string()))?;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler),
        fields(micro.broker = "kafka", micro.topic = %topic),
        err
    )]
    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        self.ensure_topic(topic).await?;
        let client = self.client().await?;
        let mut tasks = Vec::new();
        for partition_id in self.partitions(topic).await? {
            let partition = Arc::new(
                client
                    .partition_client(topic.to_owned(), partition_id, UnknownTopicHandling::Retry)
                    .await
                    .map_err(|err| {
                        Error::service_unavailable("go.micro.broker.kafka", err.to_string())
                    })?,
            );
            let mut consumer = StreamConsumerBuilder::new(partition, StartOffset::Latest)
                .with_max_wait_ms(500)
                .build();
            let topic_owned = topic.to_owned();
            let handler = handler.clone();
            tasks.push(tokio::spawn(tracing::Instrument::instrument(
                async move {
                    while let Some(item) = consumer.next().await {
                        let Ok((record, _)) = item else {
                            break;
                        };
                        let Some(message) = record_message(&topic_owned, &record.record) else {
                            continue;
                        };
                        let event = Event {
                            id: micro_core::util::unique_id("kafka"),
                            topic: topic_owned.clone(),
                            message,
                            timestamp: micro_core::util::unix_seconds(),
                        };
                        handler(event).await;
                    }
                },
                tracing::Span::current(),
            )));
        }
        Ok(Box::new(KafkaSubscriber {
            topic: topic.to_owned(),
            tasks,
        }))
    }

    fn string(&self) -> String {
        "kafka".to_owned()
    }
}

/// Registers the Kafka driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_broker(
        "kafka",
        Arc::new(|config: &micro_core::cmd::Config| {
            let addresses = if config.broker_address.is_empty() {
                vec!["127.0.0.1:9092".to_owned()]
            } else {
                config.broker_address.clone()
            };
            Ok(Arc::new(KafkaBroker::new(&addresses)) as Arc<dyn Broker>)
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use rskafka::record::Record;

    fn record(value: Option<Vec<u8>>, headers: &[(&str, &[u8])]) -> Record {
        Record {
            key: None,
            value,
            headers: headers
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.to_vec()))
                .collect(),
            timestamp: Utc::now(),
        }
    }

    #[test]
    fn record_headers_merge_and_fill_defaults() {
        let envelope =
            br#"{"Header":{"X-Envelope":"yes","X-Override":"envelope"},"Body":"aGVsbG8="}"#;
        let message = record_message(
            "orders",
            &record(
                Some(envelope.to_vec()),
                &[("X-Record", b"record"), ("X-Override", b"record")],
            ),
        )
        .expect("message");

        assert_eq!(message.body, "hello");
        assert_eq!(message.header_get("X-Envelope"), Some("yes"));
        assert_eq!(message.header_get("X-Override"), Some("record"));
        assert_eq!(message.header_get("X-Record"), Some("record"));
        assert_eq!(message.header_get("Micro-Topic"), Some("orders"));
        assert_eq!(message.header_get("Content-Type"), Some("application/json"));
    }

    #[test]
    fn record_headers_keep_explicit_content_type() {
        let message = record_message(
            "orders",
            &record(
                Some(br#"{"Header":{},"Body":"aGVsbG8="}"#.to_vec()),
                &[("Content-Type", b"application/custom")],
            ),
        )
        .expect("message");

        assert_eq!(
            message.header_get("Content-Type"),
            Some("application/custom")
        );
        assert_eq!(message.header_get("Micro-Topic"), Some("orders"));
    }

    #[test]
    fn record_without_value_is_skipped() {
        assert!(record_message("orders", &record(None, &[])).is_none());
    }
}
