//! Kafka broker driver.
//!
//! Messages are JSON broker envelopes in the record value. Subscriptions start
//! at the latest offset and poll the partition.

use std::{collections::BTreeMap, sync::Arc};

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
}

struct KafkaSubscriber {
    topic: String,
    task: JoinHandle<()>,
}

#[async_trait]
impl Subscriber for KafkaSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        self.task.abort();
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
        let partition = client
            .partition_client(topic.to_owned(), 0, UnknownTopicHandling::Retry)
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
        let partition = Arc::new(
            client
                .partition_client(topic.to_owned(), 0, UnknownTopicHandling::Retry)
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.broker.kafka", err.to_string())
                })?,
        );
        let mut consumer = StreamConsumerBuilder::new(partition, StartOffset::Latest)
            .with_max_wait_ms(500)
            .build();
        let topic_owned = topic.to_owned();
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                while let Some(item) = consumer.next().await {
                    let Ok((record, _)) = item else {
                        break;
                    };
                    let Some(value) = record.record.value else {
                        continue;
                    };
                    let event = Event {
                        id: micro_core::util::unique_id("kafka"),
                        topic: topic_owned.clone(),
                        message: crate::wire::decode(&value),
                        timestamp: micro_core::util::unix_seconds(),
                    };
                    handler(event).await;
                }
            },
            tracing::Span::current(),
        ));
        Ok(Box::new(KafkaSubscriber {
            topic: topic.to_owned(),
            task,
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
