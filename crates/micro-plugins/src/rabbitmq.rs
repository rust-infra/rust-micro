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
    broker::{Broker, Event, Handler, Message, SubscribeOptions, Subscriber},
    errors::{Error, Result},
};
use tokio::{sync::Mutex, task::JoinHandle};

const EXCHANGE: &str = "micro";

/// RabbitMQ broker.
pub struct RabbitBroker {
    url: String,
    tls: Option<Arc<micro_core::transport::TlsOptions>>,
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
            tls: None,
            connection: Mutex::new(None),
            channel: Mutex::new(None),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Connects with TLS (`amqps://`), trusting the configured CA.
    ///
    /// lapin does not expose a verifier hook, so `insecure_skip_verify` is
    /// rejected instead of silently ignored.
    #[must_use]
    pub fn with_tls(mut self, tls: micro_core::transport::TlsOptions) -> Self {
        self.tls = Some(Arc::new(tls));
        self
    }

    async fn channel(&self) -> Result<Channel> {
        let mut channel = self.channel.lock().await;
        if let Some(cached) = channel.as_ref()
            && cached.status().connected()
        {
            return Ok(cached.clone());
        }
        if channel.is_some() {
            tracing::warn!("rabbitmq channel closed; reconnecting");
            self.reset_locked(&mut channel).await;
        }
        let connection = if let Some(tls) = &self.tls {
            if tls.insecure_skip_verify {
                return Err(Error::bad_request(
                    "go.micro.broker.rabbitmq",
                    "RabbitMQ TLS cannot disable certificate verification",
                ));
            }
            let cert_chain = tls
                .trusted_ca_pem
                .as_ref()
                .map(|pem| String::from_utf8_lossy(pem).into_owned());
            let identity = match (&tls.client_certificate_pem, &tls.client_private_key_pem) {
                (Some(certificate), Some(key)) => Some(lapin::tcp::OwnedIdentity::PKCS8 {
                    pem: certificate.clone(),
                    key: key.clone(),
                }),
                (None, None) => None,
                _ => {
                    return Err(Error::bad_request(
                        "go.micro.broker.rabbitmq",
                        "TLS client certificate and private key must be provided together",
                    ));
                }
            };
            let url = if let Some(rest) = self.url.strip_prefix("amqp://") {
                format!("amqps://{rest}")
            } else if self.url.starts_with("amqps://") {
                self.url.clone()
            } else {
                format!("amqps://{}", self.url)
            };
            lapin::DefaultConnectionBuilder::new()
                .map_err(|err| {
                    Error::internal_server_error("go.micro.broker.rabbitmq", err.to_string())
                })?
                .with_uri_str(url)
                .with_tls_config(lapin::tcp::OwnedTLSConfig {
                    identity,
                    cert_chain,
                })
                .connect()
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string())
                })?
        } else {
            Connection::connect(&self.url, ConnectionProperties::default())
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.broker.rabbitmq", err.to_string())
                })?
        };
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

    async fn reset_locked(&self, channel: &mut Option<Channel>) {
        *channel = None;
        *self.connection.lock().await = None;
    }

    async fn reset(&self) {
        let mut channel = self.channel.lock().await;
        self.reset_locked(&mut channel).await;
    }

    async fn reset_if_disconnected(&self) {
        let mut channel = self.channel.lock().await;
        if channel
            .as_ref()
            .is_some_and(|cached| !cached.status().connected())
        {
            self.reset_locked(&mut channel).await;
        }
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
        AMQPValue::Float(value) => go_float(f64::from(*value), true),
        AMQPValue::Double(value) => go_float(*value, false),
        AMQPValue::DecimalValue(value) => format!("{{{} {}}}", value.scale, value.value),
        AMQPValue::Timestamp(value) => go_timestamp(*value),
        AMQPValue::ByteArray(value) => go_bytes(value.as_slice()),
        AMQPValue::Void => "<nil>".to_owned(),
        AMQPValue::FieldArray(value) => format!(
            "[{}]",
            value
                .as_slice()
                .iter()
                .map(amqp_header_value)
                .collect::<Vec<_>>()
                .join(" ")
        ),
        AMQPValue::FieldTable(value) => format!(
            "map[{}]",
            value
                .inner()
                .iter()
                .map(|(key, value)| format!("{}:{}", key.as_str(), amqp_header_value(value)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

/// Formats a float the way Go's `fmt.Sprintf("%v", value)` does: shortest
/// round-trip digits, with Go's `%g` exponent thresholds.
fn go_float(value: f64, single: bool) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value.is_infinite() {
        return if value.is_sign_positive() {
            "+Inf".to_owned()
        } else {
            "-Inf".to_owned()
        };
    }
    let rendered = if single {
        format!("{:e}", value as f32)
    } else {
        format!("{value:e}")
    };
    let Some((mantissa, exponent)) = rendered.split_once('e') else {
        return rendered;
    };
    let Ok(exponent) = exponent.parse::<i32>() else {
        return rendered;
    };
    let negative = mantissa.starts_with('-');
    let digits: String = mantissa.chars().filter(|ch| ch.is_ascii_digit()).collect();
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if !(-4..6).contains(&exponent) {
        if let Some(first) = digits.chars().next() {
            out.push(first);
        }
        let rest = digits.get(1..).unwrap_or_default();
        if !rest.is_empty() {
            out.push('.');
            out.push_str(rest);
        }
        out.push('e');
        out.push(if exponent < 0 { '-' } else { '+' });
        let magnitude = exponent.unsigned_abs();
        if magnitude < 10 {
            out.push('0');
        }
        out.push_str(&magnitude.to_string());
    } else if exponent >= 0 {
        let point = exponent as usize + 1;
        if digits.len() > point {
            out.push_str(digits.get(..point).unwrap_or_default());
            out.push('.');
            out.push_str(digits.get(point..).unwrap_or_default());
        } else {
            out.push_str(&digits);
            for _ in digits.len()..point {
                out.push('0');
            }
        }
    } else {
        out.push_str("0.");
        for _ in 0..(-exponent - 1) {
            out.push('0');
        }
        out.push_str(&digits);
    }
    out
}

/// Formats Go's `fmt` output for a `[]byte`: decimal bytes in brackets.
fn go_bytes(bytes: &[u8]) -> String {
    let rendered = bytes
        .iter()
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(" ");
    format!("[{rendered}]")
}

/// Formats a timestamp the way Go prints a local `time.Time`. Chrono does not
/// expose the local zone abbreviation, so zones without one keep the numeric
/// offset.
fn go_timestamp(seconds: u64) -> String {
    use chrono::{Local, TimeZone};

    let Ok(seconds) = i64::try_from(seconds) else {
        return seconds.to_string();
    };
    match Local.timestamp_opt(seconds, 0).single() {
        Some(time) => {
            let zone = time.format("%Z").to_string();
            if zone.chars().any(char::is_alphabetic) {
                time.format("%Y-%m-%d %H:%M:%S %z %Z").to_string()
            } else {
                time.format("%Y-%m-%d %H:%M:%S %z").to_string()
            }
        }
        None => seconds.to_string(),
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
        let result = channel
            .basic_publish(
                EXCHANGE.into(),
                topic.into(),
                BasicPublishOptions::default(),
                &message.body,
                BasicProperties::default().with_headers(headers_from_message(&message)),
            )
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(err) => {
                self.reset_if_disconnected().await;
                Err(Error::service_unavailable(
                    "go.micro.broker.rabbitmq",
                    err.to_string(),
                ))
            }
        }
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler),
        fields(micro.broker = "rabbitmq", micro.topic = %topic),
        err
    )]
    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        self.subscribe_with(topic, handler, SubscribeOptions::default())
            .await
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler, options),
        fields(micro.broker = "rabbitmq", micro.topic = %topic, micro.queue = options.queue.as_deref().unwrap_or(""), micro.durable = options.durable),
        err
    )]
    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        let closed = Arc::clone(&self.closed);
        let broker = RabbitBroker {
            url: self.url.clone(),
            tls: self.tls.clone(),
            connection: Mutex::new(None),
            channel: Mutex::new(None),
            closed: Arc::clone(&closed),
        };
        let (channel, consumer) = open_consumer(&broker, topic, &options).await?;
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
                        None => match open_consumer(&broker, &topic_owned, &options).await {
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

fn queue_declare_options(options: &SubscribeOptions) -> QueueDeclareOptions {
    QueueDeclareOptions {
        durable: options.durable,
        exclusive: false,
        auto_delete: !options.durable,
        ..QueueDeclareOptions::default()
    }
}

async fn open_consumer(
    broker: &RabbitBroker,
    topic: &str,
    options: &SubscribeOptions,
) -> Result<(Channel, Consumer)> {
    let channel = broker.channel().await?;
    let queue = channel
        .queue_declare(
            options.queue.clone().unwrap_or_default().into(),
            queue_declare_options(options),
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
    use lapin::types::{AMQPValue, ByteArray, DecimalValue, FieldArray};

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
        headers.insert("X-Big".into(), AMQPValue::Double(1e7));
        headers.insert("X-Small".into(), AMQPValue::Double(0.00001));
        headers.insert("X-Exact".into(), AMQPValue::Double(0.1));
        headers.insert("X-Million".into(), AMQPValue::Double(1e6));
        headers.insert("X-Mixed".into(), AMQPValue::Double(1_234_567.0));
        headers.insert("X-Below".into(), AMQPValue::Double(999_999.0));
        headers.insert("X-Six".into(), AMQPValue::Double(123_456.7));
        headers.insert("X-Tiny".into(), AMQPValue::Double(1.5e-7));
        headers.insert("X-Negzero".into(), AMQPValue::Double(-0.0));
        headers.insert("X-Inf".into(), AMQPValue::Double(f64::INFINITY));
        headers.insert("X-Ratio".into(), AMQPValue::Float(1.5));
        headers.insert("X-F32big".into(), AMQPValue::Float(1.234_567_8e7));
        headers.insert(
            "X-Price".into(),
            AMQPValue::DecimalValue(DecimalValue {
                scale: 2,
                value: 314,
            }),
        );

        let event = delivery_event(&mock_delivery("orders.created", headers, b"ok"));
        assert_eq!(event.message.header_get("X-Attempt"), Some("3"));
        assert_eq!(event.message.header_get("X-Retry"), Some("true"));
        assert_eq!(event.message.header_get("X-Bytes"), Some("[114 97 119]"));
        assert_eq!(event.message.header_get("X-Empty"), Some("<nil>"));
        assert_eq!(event.message.header_get("X-Big"), Some("1e+07"));
        assert_eq!(event.message.header_get("X-Small"), Some("1e-05"));
        assert_eq!(event.message.header_get("X-Exact"), Some("0.1"));
        assert_eq!(event.message.header_get("X-Million"), Some("1e+06"));
        assert_eq!(event.message.header_get("X-Mixed"), Some("1.234567e+06"));
        assert_eq!(event.message.header_get("X-Below"), Some("999999"));
        assert_eq!(event.message.header_get("X-Six"), Some("123456.7"));
        assert_eq!(event.message.header_get("X-Tiny"), Some("1.5e-07"));
        assert_eq!(event.message.header_get("X-Negzero"), Some("-0"));
        assert_eq!(event.message.header_get("X-Inf"), Some("+Inf"));
        assert_eq!(event.message.header_get("X-Ratio"), Some("1.5"));
        assert_eq!(event.message.header_get("X-F32big"), Some("1.2345678e+07"));
        assert_eq!(event.message.header_get("X-Price"), Some("{2 314}"));
    }

    #[test]
    fn delivery_formats_amqp_containers_like_go() {
        let mut array = FieldArray::default();
        array.push(AMQPValue::LongString("a".into()));
        array.push(AMQPValue::LongInt(1));

        let mut table = FieldTable::default();
        table.insert("k".into(), AMQPValue::LongString("v".into()));

        let mut headers = FieldTable::default();
        headers.insert("X-Array".into(), AMQPValue::FieldArray(array));
        headers.insert("X-Table".into(), AMQPValue::FieldTable(table));

        let event = delivery_event(&mock_delivery("orders.created", headers, b"ok"));
        assert_eq!(event.message.header_get("X-Array"), Some("[a 1]"));
        assert_eq!(event.message.header_get("X-Table"), Some("map[k:v]"));
    }

    #[test]
    fn durable_option_maps_to_queue_declare_flags() {
        let durable = queue_declare_options(&SubscribeOptions {
            queue: Some("workers".to_owned()),
            durable: true,
        });
        assert!(durable.durable);
        assert!(!durable.auto_delete);
        assert!(!durable.exclusive);

        let transient = queue_declare_options(&SubscribeOptions::default());
        assert!(!transient.durable);
        assert!(transient.auto_delete);
        assert!(!transient.exclusive);
    }

    #[tokio::test]
    async fn insecure_tls_is_rejected_before_connecting() {
        let broker = RabbitBroker::new("amqp://127.0.0.1:5672")
            .with_tls(micro_core::transport::TlsOptions::insecure());
        let error = broker.connect().await.expect_err("insecure TLS");
        assert_eq!(error.code, 400);
    }
}
