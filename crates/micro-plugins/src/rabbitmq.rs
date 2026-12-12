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

fn amqp_header_value(value: &lapin::types::AMQPValue) -> String {
    use lapin::types::AMQPValue;
    match value {
        AMQPValue::LongString(value) => String::from_utf8_lossy(value.as_bytes()).into_owned(),
        AMQPValue::ShortString(value) => value.to_string(),
        AMQPValue::Boolean(value) => value.to_string(),
        AMQPValue::ShortShortInt(value) => value.to_string(),
        AMQPValue::ShortShortUInt(value) => value.to_string(),
        AMQPValue::ShortInt(value) => value.to_string(),
        AMQPValue::ShortUInt(value) => value.to_string(),
        AMQPValue::LongInt(value) => value.to_string(),
        AMQPValue::LongUInt(value) => value.to_string(),
        AMQPValue::LongLongInt(value) => value.to_string(),
        AMQPValue::Float(value) => value.to_string(),
        AMQPValue::Double(value) => value.to_string(),
        AMQPValue::Timestamp(value) => value.to_string(),
        AMQPValue::ByteArray(value) => String::from_utf8_lossy(value.as_slice()).into_owned(),
        AMQPValue::Void => String::new(),
        other => format!("{other:?}"),
    }
}

fn headers_from_delivery(delivery: &Delivery) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    if let Some(table) = delivery.properties.headers() {
        for (key, value) in table {
            headers.insert(key.as_str().to_owned(), amqp_header_value(value));
        }
    }
    headers
}

fn delivery_event(delivery: &Delivery) -> Event {
    let routing_key = delivery.routing_key.as_str();
    let mut message = Message {
        header: headers_from_delivery(delivery),
        body: bytes::Bytes::from(delivery.data.clone()),
    };
    let explicit_topic = message
        .header
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("Micro-Topic"))
        .map(|(_, value)| value.clone())
        .filter(|value| !value.is_empty());
    message
        .header
        .retain(|key, _| !key.eq_ignore_ascii_case("Micro-Topic"));
    message.header_set(
        "Micro-Topic",
        explicit_topic.unwrap_or_else(|| routing_key.to_owned()),
    );
    Event {
        id: micro_core::util::unique_id("rabbitmq"),
        topic: routing_key.to_owned(),
        message,
        timestamp: micro_core::util::unix_seconds(),
    }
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
                    run_consumer(&mut consumer, handler.clone()).await;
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

async fn run_consumer(consumer: &mut Consumer, handler: Handler) {
    while let Some(delivery) = consumer.next().await {
        let Ok(delivery) = delivery else {
            break;
        };
        handler(delivery_event(&delivery)).await;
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

#[cfg(test)]
mod tests {
    use lapin::types::{AMQPValue, ByteArray};

    use super::*;

    fn mock_delivery(routing_key: &str, headers: FieldTable, body: &[u8]) -> Delivery {
        let mut delivery =
            Delivery::mock(1, EXCHANGE.into(), routing_key.into(), false, body.to_vec());
        delivery.properties = BasicProperties::default().with_headers(headers);
        delivery
    }

    #[test]
    fn delivery_uses_routing_key_for_topic_and_missing_or_empty_micro_topic() {
        let missing = delivery_event(&mock_delivery(
            "orders.created",
            FieldTable::default(),
            b"1",
        ));
        assert_eq!(missing.topic, "orders.created");
        assert_eq!(
            missing.message.header_get("Micro-Topic"),
            Some("orders.created")
        );

        let mut empty_headers = FieldTable::default();
        empty_headers.insert("Micro-Topic".into(), AMQPValue::LongString("".into()));
        let empty = delivery_event(&mock_delivery("orders.created", empty_headers, b"1"));
        assert_eq!(empty.topic, "orders.created");
        assert_eq!(
            empty.message.header_get("Micro-Topic"),
            Some("orders.created")
        );
    }

    #[test]
    fn delivery_preserves_explicit_micro_topic_header() {
        let mut headers = FieldTable::default();
        headers.insert(
            "Micro-Topic".into(),
            AMQPValue::LongString("orders.override".into()),
        );
        let event = delivery_event(&mock_delivery("orders.created", headers, b"payload"));
        assert_eq!(event.topic, "orders.created");
        assert_eq!(
            event.message.header_get("Micro-Topic"),
            Some("orders.override")
        );
    }

    #[test]
    fn delivery_formats_scalar_amqp_headers_like_go() {
        let mut headers = FieldTable::default();
        headers.insert("X-Attempt".into(), AMQPValue::LongInt(3));
        headers.insert("X-Retry".into(), AMQPValue::Boolean(true));
        headers.insert(
            "X-Bytes".into(),
            AMQPValue::ByteArray(ByteArray::from(&b"raw"[..])),
        );
        headers.insert("X-Empty".into(), AMQPValue::Void);

        let event = delivery_event(&mock_delivery("orders.created", headers, b"ok"));
        assert_eq!(event.message.header_get("X-Attempt"), Some("3"));
        assert_eq!(event.message.header_get("X-Retry"), Some("true"));
        assert_eq!(event.message.header_get("X-Bytes"), Some("raw"));
        assert_eq!(event.message.header_get("X-Empty"), Some(""));
    }
}
