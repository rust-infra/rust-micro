//! RabbitMQ broker driver.
//!
//! Uses the same `micro` topic exchange and raw body/header layout as the Go
//! RabbitMQ plugin.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures_util::StreamExt as _;
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ExchangeKind,
    message::Delivery, options::*, types::FieldTable,
};
use micro_core::{
    broker::{Broker, Event, Handler, Message, Subscriber},
    errors::{Error, Result},
};
use tokio::{sync::Mutex, task::JoinHandle};

const EXCHANGE: &str = "micro";

/// RabbitMQ broker.
pub struct RabbitBroker {
    url: String,
    connection: Mutex<Option<Connection>>,
    channel: Mutex<Option<Channel>>,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for RabbitBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitBroker")
            .field("url", &self.url)
            .finish()
    }
}

impl RabbitBroker {
    /// Creates a broker for an AMQP URL.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            url: if url.is_empty() {
                "amqp://guest:guest@127.0.0.1:5672".to_owned()
            } else {
                url
            },
            connection: Mutex::new(None),
            channel: Mutex::new(None),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    async fn channel(&self) -> Result<Channel> {
        let mut channel = self.channel.lock().await;
        if let Some(channel) = channel.as_ref() {
            return Ok(channel.clone());
        }
        let connection = Connection::connect(&self.url, ConnectionProperties::default())
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string())
            })?;
        let connected = connection.create_channel().await.map_err(|err| {
            Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string())
        })?;
        connected
            .exchange_declare(
                EXCHANGE.into(),
                ExchangeKind::Topic,
                ExchangeDeclareOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string())
            })?;
        *self.connection.lock().await = Some(connection);
        *channel = Some(connected.clone());
        Ok(connected)
    }

    async fn reset(&self) {
        *self.channel.lock().await = None;
        *self.connection.lock().await = None;
    }
}

struct RabbitSubscriber {
    topic: String,
    task: JoinHandle<()>,
}

#[async_trait]
impl Subscriber for RabbitSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        self.task.abort();
        Ok(())
    }
}

fn headers_from_message(message: &Message) -> FieldTable {
    let mut table = FieldTable::default();
    for (key, value) in &message.header {
        table.insert(
            key.as_str().into(),
            lapin::types::AMQPValue::LongString(value.as_str().into()),
        );
    }
    table
}

fn headers_from_delivery(delivery: &Delivery) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    if let Some(table) = delivery.properties.headers() {
        for (key, value) in table {
            headers.insert(
                key.as_str().to_owned(),
                match value {
                    lapin::types::AMQPValue::LongString(value) => {
                        String::from_utf8_lossy(value.as_bytes()).into_owned()
                    }
                    lapin::types::AMQPValue::ShortString(value) => value.to_string(),
                    other => format!("{other:?}"),
                },
            );
        }
    }
    headers
}

#[async_trait]
impl Broker for RabbitBroker {
    #[tracing::instrument(name = "broker.connect", skip(self), fields(micro.broker = "rabbitmq"), err)]
    async fn connect(&self) -> Result<()> {
        self.closed.store(false, Ordering::Relaxed);
        let _ = self.channel().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "rabbitmq"), err)]
    async fn disconnect(&self) -> Result<()> {
        self.closed.store(true, Ordering::Relaxed);
        self.reset().await;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "rabbitmq", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        let channel = self.channel().await?;
        channel
            .basic_publish(
                EXCHANGE.into(),
                topic.into(),
                BasicPublishOptions::default(),
                &message.body,
                BasicProperties::default().with_headers(headers_from_message(&message)),
            )
            .await
            .map_err(|err| {
                Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string())
            })?;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler),
        fields(micro.broker = "rabbitmq", micro.topic = %topic),
        err
    )]
    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        let closed = Arc::clone(&self.closed);
        let broker = RabbitBroker {
            url: self.url.clone(),
            connection: Mutex::new(None),
            channel: Mutex::new(None),
            closed: Arc::clone(&closed),
        };
        let (channel, consumer) = open_consumer(&broker, topic).await?;
        let topic_owned = topic.to_owned();
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut current = Some((channel, consumer));
                loop {
                    if closed.load(Ordering::Relaxed) {
                        break;
                    }
                    let (channel, mut consumer) = match current.take() {
                        Some(pair) => pair,
                        None => match open_consumer(&broker, &topic_owned).await {
                            Ok(pair) => pair,
                            Err(err) => {
                                tracing::warn!(
                                    error = %err.detail,
                                    "rabbitmq subscription failed; reconnecting"
                                );
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                continue;
                            }
                        },
                    };
                    run_consumer(&mut consumer, &topic_owned, handler.clone()).await;
                    drop(consumer);
                    drop(channel);
                    broker.reset().await;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            },
            tracing::Span::current(),
        ));
        Ok(Box::new(RabbitSubscriber {
            topic: topic.to_owned(),
            task,
        }))
    }

    fn string(&self) -> String {
        "rabbitmq".to_owned()
    }
}

async fn open_consumer(broker: &RabbitBroker, topic: &str) -> Result<(Channel, Consumer)> {
    let channel = broker.channel().await?;
    let queue = channel
        .queue_declare(
            "".into(),
            QueueDeclareOptions {
                exclusive: false,
                auto_delete: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string()))?;
    channel
        .queue_bind(
            queue.name().as_str().into(),
            EXCHANGE.into(),
            topic.into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string()))?;
    let consumer = channel
        .basic_consume(
            queue.name().as_str().into(),
            "".into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string()))?;
    Ok((channel, consumer))
}

async fn run_consumer(consumer: &mut Consumer, topic: &str, handler: Handler) {
    while let Some(delivery) = consumer.next().await {
        let Ok(delivery) = delivery else {
            break;
        };
        let mut message = Message {
            header: headers_from_delivery(&delivery),
            body: bytes::Bytes::from(delivery.data.clone()),
        };
        if message.header_get("Micro-Topic").is_none() {
            message.header_set("Micro-Topic", topic.to_owned());
        }
        let event = Event {
            id: micro_core::util::unique_id("rabbitmq"),
            topic: topic.to_owned(),
            message,
            timestamp: micro_core::util::unix_seconds(),
        };
        handler(event).await;
        let _ = delivery.acker.ack(BasicAckOptions::default()).await;
    }
}

/// Registers the RabbitMQ driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_broker(
        "rabbitmq",
        Arc::new(|config: &micro_core::cmd::Config| {
            let address = config
                .broker_address
                .first()
                .cloned()
                .unwrap_or_else(|| "amqp://guest:guest@127.0.0.1:5672".to_owned());
            Ok(Arc::new(RabbitBroker::new(address)) as Arc<dyn Broker>)
        }),
    );
}
