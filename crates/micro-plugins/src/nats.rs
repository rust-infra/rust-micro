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
use tokio::{sync::watch, task::JoinHandle};

use crate::nats_connection::{ClientReuse, NatsConnection, NatsDriver};

pub use crate::nats_registry::NatsRegistry;
pub use crate::nats_transport::NatsTransport;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(5);
const RECONNECT_DELAY: Duration = Duration::from_millis(200);

/// NATS broker.
pub struct NatsBroker {
    connection: NatsConnection,
    closed: watch::Sender<bool>,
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
        let (closed, _) = watch::channel(false);
        Self {
            connection: NatsConnection::new(NatsDriver::Broker, ClientReuse::Cached, [url]),
            closed,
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
    let result = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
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
        match subscriber.next().await {
            Some(_) => {
                let _ = subscriber.unsubscribe().await;
                Ok(())
            }
            None => Err(Error::service_unavailable(
                "go.micro.broker.nats",
                "handshake subscription closed",
            )),
        }
    })
    .await;
    match result {
        Ok(inner) => inner,
        Err(_) => Err(Error::timeout(
            "go.micro.broker.nats",
            "NATS handshake timed out",
        )),
    }
}

async fn open_subscription(
    connection: &NatsConnection,
    topic: &str,
    options: &SubscribeOptions,
) -> Result<(async_nats::Subscriber, u64)> {
    let (client, generation) = connection.client_with_generation().await?;
    let result: Result<async_nats::Subscriber> = async {
        let subscriber = match options.queue.as_ref().filter(|queue| !queue.is_empty()) {
            Some(queue) => {
                client
                    .queue_subscribe(topic.to_owned(), queue.clone())
                    .await
            }
            None => client.subscribe(topic.to_owned()).await,
        }
        .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))?;
        synchronize(&client).await?;
        Ok(subscriber)
    }
    .await;
    match result {
        Ok(subscriber) => Ok((subscriber, generation)),
        Err(err) => {
            connection.invalidate(generation).await;
            Err(err)
        }
    }
}

async fn run_subscription(
    connection: NatsConnection,
    topic: String,
    options: SubscribeOptions,
    mut subscriber: async_nats::Subscriber,
    mut generation: u64,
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
                message = subscriber.next() => {
                    let Some(message) = message else {
                        break;
                    };
                    match message_event(&message) {
                        Ok(event) => handler(event).await,
                        Err(err) => {
                            tracing::warn!(error = %err, "nats broker envelope decode failed");
                        }
                    }
                }
            }
        }

        if *closed.borrow() {
            return;
        }
        tracing::warn!(micro.topic = %topic, "nats subscription stream ended; resubscribing");
        connection.invalidate(generation).await;
        let mut delay = RECONNECT_DELAY;
        loop {
            tokio::select! {
                changed = closed.changed() => {
                    if changed.is_err() || *closed.borrow() {
                        return;
                    }
                }
                () = tokio::time::sleep(delay) => {}
            }
            if *closed.borrow() {
                return;
            }
            match open_subscription(&connection, &topic, &options).await {
                Ok((reconnected, new_generation)) => {
                    if *closed.borrow() {
                        connection.invalidate(new_generation).await;
                        return;
                    }
                    generation = new_generation;
                    tracing::info!(micro.topic = %topic, "nats subscription resubscribed");
                    subscriber = reconnected;
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        micro.topic = %topic,
                        error = %err.detail,
                        "nats subscription resubscribe failed; retrying"
                    );
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        }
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
        let _ = self.closed.send_replace(false);
        let _ = self.connection.client().await?;
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "nats"), err)]
    async fn disconnect(&self) -> Result<()> {
        let _ = self.closed.send_replace(true);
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
        let (client, generation) = self.connection.client_with_generation().await?;
        let publish = async {
            client
                .publish(topic.to_owned(), bytes::Bytes::from(payload))
                .await
                .map_err(|err| {
                    Error::service_unavailable("go.micro.broker.nats", err.to_string())
                })?;
            client
                .flush()
                .await
                .map_err(|err| Error::service_unavailable("go.micro.broker.nats", err.to_string()))
        };
        match tokio::time::timeout(PUBLISH_TIMEOUT, publish).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                self.connection.invalidate(generation).await;
                Err(err)
            }
            Err(_) => {
                self.connection.invalidate(generation).await;
                Err(Error::timeout("go.micro.broker.nats", "publish timed out"))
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
        fields(micro.broker = "nats", micro.topic = %topic, micro.queue = options.queue.as_deref().unwrap_or("")),
        err
    )]
    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        if *self.closed.borrow() {
            return Err(Error::service_unavailable(
                "go.micro.broker.nats",
                "broker is disconnected",
            ));
        }
        let (subscriber, generation) = open_subscription(&self.connection, topic, &options).await?;
        if *self.closed.borrow() {
            self.connection.invalidate(generation).await;
            return Err(Error::service_unavailable(
                "go.micro.broker.nats",
                "broker is disconnected",
            ));
        }
        let connection = self.connection.clone();
        let topic_owned = topic.to_owned();
        let closed = self.closed.subscribe();
        let task = tokio::spawn(tracing::Instrument::instrument(
            run_subscription(
                connection,
                topic_owned,
                options,
                subscriber,
                generation,
                handler,
                closed,
            ),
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

    fn test_nats_url() -> Option<String> {
        if std::env::var("MICRO_PLUGIN_INTEROP").is_err() {
            return None;
        }
        Some(std::env::var("MICRO_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned()))
    }

    #[tokio::test]
    async fn subscription_resubscribes_after_stream_ends() {
        let Some(url) = test_nats_url() else {
            return;
        };
        let broker = NatsBroker::new(url);
        broker.connect().await.expect("connect");
        let topic = micro_core::util::unique_id("unit-nats-sub");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let subscription = broker
            .subscribe(
                &topic,
                micro_core::broker::handler(move |event| {
                    let tx = tx.clone();
                    async move {
                        let _ = tx.send(event.message);
                    }
                }),
            )
            .await
            .expect("subscribe");
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from_static(b"before"),
                    ..Message::default()
                },
            )
            .await
            .expect("publish before");
        let before = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("before timeout")
            .expect("subscription closed");
        assert_eq!(before.body, "before");

        let old = broker.connection.client().await.expect("client");
        old.drain().await.expect("drain");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let _ = broker
                .publish(
                    &topic,
                    Message {
                        body: bytes::Bytes::from_static(b"after"),
                        ..Message::default()
                    },
                )
                .await;
            if let Ok(Some(message)) =
                tokio::time::timeout(Duration::from_millis(300), rx.recv()).await
            {
                assert_eq!(message.body, "after");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "nats subscription did not resubscribe"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        subscription.unsubscribe().await.expect("unsubscribe");
        broker.disconnect().await.expect("disconnect");
    }

    #[tokio::test]
    async fn publish_recovers_after_cached_client_is_drained() {
        use futures_util::StreamExt as _;

        let Some(url) = test_nats_url() else {
            return;
        };
        let broker = NatsBroker::new(url.clone());
        broker.connect().await.expect("connect");
        let old = broker.connection.client().await.expect("client");
        old.drain().await.expect("drain");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let direct = async_nats::connect(url).await.expect("direct");
        let topic = micro_core::util::unique_id("unit-nats-publish");
        let mut listener = direct.subscribe(topic.clone()).await.expect("subscribe");
        direct.flush().await.expect("flush");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if broker
                .publish(
                    &topic,
                    Message {
                        body: bytes::Bytes::from_static(b"after"),
                        ..Message::default()
                    },
                )
                .await
                .is_ok()
                && let Ok(Some(message)) =
                    tokio::time::timeout(Duration::from_millis(300), listener.next()).await
                && micro_core::broker::wire::decode(&message.payload)
                    .expect("decode")
                    .body
                    == "after"
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "nats publish did not recover"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        broker.disconnect().await.expect("disconnect");
    }
}
