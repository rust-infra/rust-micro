//! Kafka broker driver.
//!
//! Messages are JSON broker envelopes in the record value. Publishing uses the
//! `krafka` producer. Subscriptions join a consumer group: the `queue` option
//! names the group, and a unique group is generated when it is absent.
//! Consumed record headers are merged into the message headers, and
//! `Micro-Topic` / `Content-Type` defaults match go-micro's Kafka consumer.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use async_trait::async_trait;
use krafka::{
    Kafka, Record,
    admin::{CreateTopicsOptions, DescribeTopicsOptions, NewTopic},
    consumer::{AutoOffsetReset, Consumer, ConsumerRecord},
    producer::Producer,
};
use micro_core::{
    broker::{Broker, Event, Handler, Message, SubscribeOptions, Subscriber},
    errors::{Error, Result},
};
use tokio::{sync::Mutex, task::JoinHandle};

fn kafka_error(err: impl std::fmt::Display) -> Error {
    Error::service_unavailable("go.micro.broker.kafka", err.to_string())
}

fn is_unknown_topic_error(err: &krafka::KrafkaError) -> bool {
    match err {
        krafka::KrafkaError::UnknownTopic { .. } => true,
        krafka::KrafkaError::Broker { code, .. } => {
            matches!(code, krafka::error::ErrorCode::UnknownTopicOrPartition)
        }
        krafka::KrafkaError::DeliveryTimeout { message, .. } => {
            message.contains("UnknownTopicOrPartition") || message.contains("unknown topic")
        }
        _ => false,
    }
}

/// Kafka broker.
pub struct KafkaBroker {
    brokers: Vec<String>,
    kafka: Mutex<Option<Kafka>>,
    producer: Mutex<Option<Arc<Producer>>>,
    topics: Mutex<BTreeSet<String>>,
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
            kafka: Mutex::new(None),
            producer: Mutex::new(None),
            topics: Mutex::new(BTreeSet::new()),
        }
    }

    async fn kafka(&self) -> Result<Kafka> {
        let mut kafka = self.kafka.lock().await;
        if let Some(kafka) = kafka.as_ref() {
            return Ok(kafka.clone());
        }
        let connected = Kafka::builder(self.brokers.join(","))
            .client_id("rust-micro")
            .allow_auto_create_topics(true)
            .connect()
            .await
            .map_err(kafka_error)?;
        *kafka = Some(connected.clone());
        Ok(connected)
    }

    async fn producer(&self) -> Result<Arc<Producer>> {
        let mut producer = self.producer.lock().await;
        if let Some(producer) = producer.as_ref() {
            return Ok(Arc::clone(producer));
        }
        let connected = Arc::new(
            self.kafka()
                .await?
                .producer()
                .build()
                .await
                .map_err(kafka_error)?,
        );
        *producer = Some(Arc::clone(&connected));
        Ok(connected)
    }

    async fn ensure_topic(&self, topic: &str) -> Result<()> {
        if self.topics.lock().await.contains(topic) {
            return Ok(());
        }
        let kafka = self.kafka().await?;
        let new_topic = NewTopic::new(topic.to_owned(), 1, 1).map_err(kafka_error)?;
        let _ = kafka
            .admin()
            .create_topics([new_topic], CreateTopicsOptions::default())
            .await;
        for _ in 0..100 {
            if let Ok(described) = kafka
                .admin()
                .describe_topics([topic], DescribeTopicsOptions::default())
                .await
                && let Some(Ok(description)) = described.get(topic)
                && !description.partitions.is_empty()
                && description
                    .partitions
                    .iter()
                    .all(|partition| partition.leader.is_some())
            {
                self.topics.lock().await.insert(topic.to_owned());
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(Error::timeout(
            "go.micro.broker.kafka",
            format!("topic {topic} is not ready"),
        ))
    }

    async fn invalidate_client(&self) {
        let producer = {
            let mut producer = self.producer.lock().await;
            let taken = producer.take();
            self.kafka.lock().await.take();
            self.topics.lock().await.clear();
            taken
        };
        if let Some(producer) = producer
            && let Err(err) = producer
                .close_with(krafka::CloseOptions::new().timeout(Duration::from_secs(1)))
                .await
        {
            tracing::warn!(error = %err, "kafka producer close failed");
        }
    }
}

struct KafkaSubscriber {
    topic: String,
    task: JoinHandle<()>,
    consumer: Arc<Consumer>,
}

fn record_message(record: &ConsumerRecord) -> std::result::Result<Option<Message>, String> {
    let Some(value) = record.value.as_deref() else {
        return Ok(None);
    };
    let mut message = micro_core::broker::wire::decode(value).map_err(|err| err.detail)?;
    for (key, value) in &record.headers {
        let value = value
            .as_deref()
            .map(|value| String::from_utf8_lossy(value).into_owned())
            .unwrap_or_default();
        message.header_set(key, value);
    }
    message.header_set("Micro-Topic", record.topic.to_string());
    if message.header_get("Content-Type").is_none() {
        message.header_set("Content-Type", "application/json");
    }
    Ok(Some(message))
}

#[async_trait]
impl Subscriber for KafkaSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        let closed = self.consumer.close().await.map_err(kafka_error);
        self.task.abort();
        closed
    }
}

#[async_trait]
impl Broker for KafkaBroker {
    #[tracing::instrument(name = "broker.connect", skip(self), fields(micro.broker = "kafka"), err)]
    async fn connect(&self) -> Result<()> {
        let _ = self.kafka().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "kafka"), err)]
    async fn disconnect(&self) -> Result<()> {
        if let Some(producer) = self.producer.lock().await.take()
            && let Err(err) = producer.close().await
        {
            tracing::warn!(error = %err, "kafka producer close failed");
        }
        self.kafka.lock().await.take();
        self.topics.lock().await.clear();
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "kafka", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        let payload = micro_core::broker::wire::encode(&message)?;
        let mut retried = false;
        loop {
            self.ensure_topic(topic).await?;
            let producer = self.producer().await?;
            match producer
                .send(Record::new(topic, bytes::Bytes::from(payload.clone())))
                .await
            {
                Ok(_) => return Ok(()),
                Err(err) => {
                    if err.is_fatal() {
                        tracing::warn!(
                            error = %err,
                            micro.topic = %topic,
                            "kafka producer hit a fatal error; rebuilding"
                        );
                        self.invalidate_client().await;
                        return Err(kafka_error(err));
                    }
                    if is_unknown_topic_error(&err) && !retried {
                        tracing::warn!(
                            error = %err,
                            micro.topic = %topic,
                            "kafka topic cache stale; recreating topic"
                        );
                        self.invalidate_client().await;
                        retried = true;
                        continue;
                    }
                    self.topics.lock().await.remove(topic);
                    return Err(kafka_error(err));
                }
            }
        }
    }

    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        self.subscribe_with(topic, handler, SubscribeOptions::default())
            .await
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler, options),
        fields(micro.broker = "kafka", micro.topic = %topic, micro.group = options.queue.as_deref().unwrap_or("")),
        err
    )]
    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        self.ensure_topic(topic).await?;
        let kafka = self.kafka().await?;
        let group = options
            .queue
            .filter(|group| !group.is_empty())
            .unwrap_or_else(|| micro_core::util::unique_id("rust-micro-kafka"));
        let consumer = Arc::new(
            kafka
                .consumer(group)
                .auto_offset_reset(AutoOffsetReset::Latest)
                .enable_auto_commit(false)
                .build()
                .await
                .map_err(kafka_error)?,
        );
        consumer
            .fetch_metadata(Some(topic))
            .await
            .map_err(kafka_error)?;
        consumer.subscribe([topic]).await.map_err(kafka_error)?;
        // Polling joins the group and resolves the initial offsets. Do it here
        // so `subscribe_with` returns a subscription that is ready to receive
        // records, instead of racing a publish that arrives before the group
        // position is established.
        let mut primed = Vec::new();
        let mut joined = false;
        for _ in 0..100 {
            primed.extend(
                consumer
                    .poll(Duration::from_millis(100))
                    .await
                    .map_err(kafka_error)?,
            );
            if consumer.group_metadata().await.is_some() {
                joined = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if !joined {
            return Err(Error::timeout(
                "go.micro.broker.kafka",
                "consumer group join timed out",
            ));
        }
        // Let the assignment for the joined generation land before resolving
        // positions. A member with fewer partitions than group members
        // legitimately has an empty assignment, so wait a bounded time.
        let mut assignment = consumer.assignment().await;
        for _ in 0..20 {
            if !assignment.is_empty() {
                break;
            }
            primed.extend(
                consumer
                    .poll(Duration::from_millis(100))
                    .await
                    .map_err(kafka_error)?,
            );
            assignment = consumer.assignment().await;
            if assignment.is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        for (assigned_topic, partitions) in &assignment {
            for partition in partitions {
                for _ in 0..50 {
                    if consumer
                        .position(assigned_topic, *partition)
                        .await
                        .is_some()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let topic_owned = topic.to_owned();
        let task_consumer = Arc::clone(&consumer);
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut pending = primed;
                loop {
                    let records = if pending.is_empty() {
                        match task_consumer.poll(Duration::from_secs(1)).await {
                            Ok(records) => records,
                            Err(err) => {
                                if task_consumer.is_closed() {
                                    break;
                                }
                                tracing::warn!(error = %err, "kafka consumer poll failed; retrying");
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                continue;
                            }
                        }
                    } else {
                        std::mem::take(&mut pending)
                    };
                    if records.is_empty() {
                        continue;
                    }
                    for record in records {
                        match record_message(&record) {
                            Ok(Some(message)) => {
                                handler(Event {
                                    id: micro_core::util::unique_id("kafka"),
                                    topic: record.topic.to_string(),
                                    message,
                                    timestamp: micro_core::util::unix_seconds(),
                                })
                                .await;
                            }
                            Ok(None) => {}
                            Err(err) => {
                                tracing::warn!(error = %err, "kafka broker envelope decode failed");
                            }
                        }
                    }
                    if let Err(err) = task_consumer.commit().await {
                        tracing::warn!(error = %err, "kafka offset commit failed");
                    }
                }
            },
            tracing::Span::current(),
        ));
        Ok(Box::new(KafkaSubscriber {
            topic: topic_owned,
            task,
            consumer,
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
    use krafka::consumer::ConsumerRecord;

    use super::*;

    fn record(value: Option<&[u8]>, headers: &[(&str, Option<&[u8]>)]) -> ConsumerRecord {
        let mut record = ConsumerRecord::new(
            "orders",
            0,
            0,
            None,
            value.map(bytes::Bytes::copy_from_slice),
        );
        record.headers = headers
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.map(bytes::Bytes::copy_from_slice)))
            .collect();
        record
    }

    #[test]
    fn record_headers_merge_and_fill_defaults() {
        let envelope =
            br#"{"Header":{"X-Envelope":"yes","X-Override":"envelope","Micro-Topic":"envelope"},"Body":"aGVsbG8="}"#;
        let message = record_message(&record(
            Some(envelope),
            &[
                ("X-Record", Some(b"record".as_slice())),
                ("X-Override", Some(b"record".as_slice())),
            ],
        ))
        .expect("decode")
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
        let message = record_message(&record(
            Some(br#"{"Header":{},"Body":"aGVsbG8="}"#),
            &[("Content-Type", Some(b"application/custom".as_slice()))],
        ))
        .expect("decode")
        .expect("message");

        assert_eq!(
            message.header_get("Content-Type"),
            Some("application/custom")
        );
        assert_eq!(message.header_get("Micro-Topic"), Some("orders"));
    }

    #[test]
    fn record_without_value_is_skipped() {
        assert!(
            record_message(&record(None, &[]))
                .expect("decode")
                .is_none()
        );
    }

    #[test]
    fn malformed_record_is_not_delivered() {
        assert!(record_message(&record(Some(b"not-json"), &[])).is_err());
    }

    #[test]
    fn unknown_topic_errors_are_recognized() {
        use krafka::error::ErrorCode;

        assert!(is_unknown_topic_error(&krafka::KrafkaError::unknown_topic(
            "orders"
        )));
        assert!(is_unknown_topic_error(&krafka::KrafkaError::broker(
            ErrorCode::UnknownTopicOrPartition,
            "missing"
        )));
        assert!(is_unknown_topic_error(
            &krafka::KrafkaError::delivery_timeout(
                false,
                "last error: broker error: UnknownTopicOrPartition - missing"
            )
        ));
        assert!(!is_unknown_topic_error(&krafka::KrafkaError::broker(
            ErrorCode::NotLeaderForPartition,
            "leader changed"
        )));
        assert!(!is_unknown_topic_error(
            &krafka::KrafkaError::delivery_timeout(true, "timed out")
        ));
    }
}
