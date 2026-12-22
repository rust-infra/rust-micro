//! Redis pub/sub broker driver.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::StreamExt as _;
use micro_core::{
    broker::{Broker, Event, Handler, Message, Subscriber},
    errors::{Error, Result},
};
use redis::{AsyncCommands as _, aio::ConnectionManager};
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
};

const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Redis broker.
pub struct RedisBroker {
    url: String,
    connection: Mutex<Option<ConnectionManager>>,
    closed: watch::Sender<bool>,
}

impl std::fmt::Debug for RedisBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisBroker")
            .field("url", &self.url)
            .finish()
    }
}

impl RedisBroker {
    /// Creates a broker for a Redis URL (default `redis://127.0.0.1:6379`).
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        let (closed, _) = watch::channel(false);
        Self {
            url: if url.is_empty() {
                "redis://127.0.0.1:6379".to_owned()
            } else {
                url
            },
            connection: Mutex::new(None),
            closed,
        }
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        let mut connection = self.connection.lock().await;
        if let Some(connection) = connection.as_ref() {
            return Ok(connection.clone());
        }
        let client = redis::Client::open(self.url.as_str())
            .map_err(|err| Error::service_unavailable("go.micro.broker.redis", err.to_string()))?;
        let connected = client
            .get_connection_manager()
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.redis", err.to_string()))?;
        *connection = Some(connected.clone());
        Ok(connected)
    }
}

async fn open_subscription(
    client: &redis::Client,
    topic: &str,
) -> Result<redis::aio::PubSubStream> {
    let mut pubsub = client
        .get_async_pubsub()
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.redis", err.to_string()))?;
    pubsub
        .subscribe(topic)
        .await
        .map_err(|err| Error::service_unavailable("go.micro.broker.redis", err.to_string()))?;
    Ok(pubsub.into_on_message())
}

async fn run_subscription(
    mut stream: redis::aio::PubSubStream,
    client: redis::Client,
    topic: String,
    handler: Handler,
    mut closed: watch::Receiver<bool>,
) {
    loop {
        if *closed.borrow() {
            return;
        }
        loop {
            tokio::select! {
                changed = closed.changed() => {
                    if changed.is_err() || *closed.borrow() {
                        return;
                    }
                }
                message = stream.next() => {
                    let Some(message) = message else {
                        break;
                    };
                    match message_event(&message) {
                        Ok(event) => handler(event).await,
                        Err(err) => {
                            tracing::warn!(error = %err, "redis broker envelope decode failed");
                        }
                    }
                }
            }
        }

        if *closed.borrow() {
            return;
        }
        tracing::warn!(micro.topic = %topic, "redis subscription closed; reconnecting");
        loop {
            tokio::select! {
                changed = closed.changed() => {
                    if changed.is_err() || *closed.borrow() {
                        return;
                    }
                }
                () = tokio::time::sleep(RECONNECT_DELAY) => {}
            }
            if *closed.borrow() {
                return;
            }
            match open_subscription(&client, &topic).await {
                Ok(reconnected) => {
                    if *closed.borrow() {
                        return;
                    }
                    tracing::info!(micro.topic = %topic, "redis subscription reconnected");
                    stream = reconnected;
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        micro.topic = %topic,
                        error = %err.detail,
                        "redis subscription reconnect failed; retrying"
                    );
                }
            }
        }
    }
}

fn message_event(message: &redis::Msg) -> std::result::Result<Event, String> {
    Ok(Event {
        id: micro_core::util::unique_id("redis"),
        topic: message.get_channel_name().to_owned(),
        message: micro_core::broker::wire::decode(message.get_payload_bytes())
            .map_err(|err| err.detail)?,
        timestamp: micro_core::util::unix_seconds(),
    })
}

struct RedisSubscriber {
    topic: String,
    task: JoinHandle<()>,
}

#[async_trait]
impl Subscriber for RedisSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        self.task.abort();
        Ok(())
    }
}

#[async_trait]
impl Broker for RedisBroker {
    #[tracing::instrument(name = "broker.connect", skip(self), fields(micro.broker = "redis"), err)]
    async fn connect(&self) -> Result<()> {
        let _ = self.closed.send_replace(false);
        let _ = self.connection().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "redis"), err)]
    async fn disconnect(&self) -> Result<()> {
        let _ = self.closed.send_replace(true);
        *self.connection.lock().await = None;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "redis", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        let payload = micro_core::broker::wire::encode(&message)?;
        let mut connection = self.connection().await?;
        let _: i64 = connection
            .publish(topic, payload)
            .await
            .map_err(|err| Error::service_unavailable("go.micro.broker.redis", err.to_string()))?;
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler),
        fields(micro.broker = "redis", micro.topic = %topic),
        err
    )]
    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        let client = redis::Client::open(self.url.as_str())
            .map_err(|err| Error::service_unavailable("go.micro.broker.redis", err.to_string()))?;
        let stream = open_subscription(&client, topic).await?;
        let topic_owned = topic.to_owned();
        let closed = self.closed.subscribe();
        let task = tokio::spawn(tracing::Instrument::instrument(
            run_subscription(stream, client, topic_owned, handler, closed),
            tracing::Span::current(),
        ));
        Ok(Box::new(RedisSubscriber {
            topic: topic.to_owned(),
            task,
        }))
    }

    fn string(&self) -> String {
        "redis".to_owned()
    }
}

/// Registers the Redis driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_broker(
        "redis",
        Arc::new(|config: &micro_core::cmd::Config| {
            let address = config
                .broker_address
                .first()
                .cloned()
                .unwrap_or_else(|| "redis://127.0.0.1:6379".to_owned());
            Ok(Arc::new(RedisBroker::new(address)) as Arc<dyn Broker>)
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn redis_msg(channel: &[u8], payload: Vec<u8>) -> redis::Msg {
        let raw = redis::Value::Array(vec![
            redis::Value::BulkString(b"pmessage".to_vec()),
            redis::Value::BulkString(b"orders.*".to_vec()),
            redis::Value::BulkString(channel.to_vec()),
            redis::Value::BulkString(payload),
        ]);
        redis::Msg::from_value(&raw).expect("redis message")
    }

    #[test]
    fn event_uses_delivered_channel_name() {
        let mut message = Message {
            body: bytes::Bytes::from_static(b"redis"),
            ..Message::default()
        };
        message.header_set("X-Test", "1");
        let payload = micro_core::broker::wire::encode(&message).expect("encode");
        let event = message_event(&redis_msg(b"orders.created", payload)).expect("event");
        assert_eq!(event.topic, "orders.created");
        assert_eq!(event.message, message);
    }

    #[test]
    fn malformed_payload_is_not_delivered() {
        assert!(message_event(&redis_msg(b"orders.created", b"not-json".to_vec())).is_err());
    }
}
