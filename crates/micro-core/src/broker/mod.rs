//! Publish/subscribe.
//!
//! [`Broker`] mirrors `go-micro.dev/v5/broker`: a topic addressed by string, a
//! header map plus body per message, and an asynchronous handler per
//! subscription.

use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;

use crate::errors::Result;

pub mod http;
pub mod memory;
pub mod wire;

/// One published message.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// Message headers.
    pub header: BTreeMap<String, String>,
    /// Body.
    pub body: Bytes,
}

impl Message {
    /// Reads a header value.
    #[must_use]
    pub fn header_get(&self, key: &str) -> Option<&str> {
        let canonical = crate::metadata::canonical_key(key);
        self.header.get(&canonical).map(String::as_str)
    }

    /// Inserts a header value.
    pub fn header_set(&mut self, key: impl AsRef<str>, value: impl Into<String>) {
        let canonical = crate::metadata::canonical_key(key.as_ref());
        self.header.insert(canonical, value.into());
    }
}

/// A delivered event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Event {
    /// Unique event id.
    pub id: String,
    /// Topic the event was published on.
    pub topic: String,
    /// Payload.
    pub message: Message,
    /// Unix seconds.
    pub timestamp: i64,
}

/// Subscription callback result.
pub type HandlerFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Subscription callback.
pub type Handler = Arc<dyn Fn(Event) -> HandlerFuture + Send + Sync>;

/// Wraps an async closure into a [`Handler`].
pub fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(Event) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Arc::new(move |event| Box::pin(f(event)))
}

/// Middleware around a subscription handler; the first wrapper is outermost.
pub type SubscriberWrapper = Arc<dyn Fn(Handler) -> Handler + Send + Sync>;

/// Applies subscriber wrappers so that the first entry is the outermost layer.
#[must_use]
pub fn apply_subscriber_wrappers(handler: Handler, wrappers: &[SubscriberWrapper]) -> Handler {
    wrappers
        .iter()
        .rev()
        .fold(handler, |handler, wrapper| wrapper(handler))
}

/// Per-subscription options.
///
/// Drivers ignore fields they do not support, matching the go-micro broker
/// drivers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscribeOptions {
    /// Shared queue or group name.
    ///
    /// When set, messages are load balanced across subscriptions that use the
    /// same name instead of delivered to every subscriber.
    pub queue: Option<String>,
    /// Declare a durable queue so messages survive a consumer disconnect.
    ///
    /// RabbitMQ only. Pair this with a stable [`queue`](Self::queue) name to
    /// reuse the same queue across subscriptions.
    pub durable: bool,
}

/// A live subscription.
#[async_trait]
pub trait Subscriber: Send + Sync {
    /// Subscribed topic.
    fn topic(&self) -> &str;
    /// Cancels the subscription.
    async fn unsubscribe(&self) -> Result<()>;
}

/// Message broker.
#[async_trait]
pub trait Broker: Send + Sync + 'static {
    /// Connects to the backend.
    async fn connect(&self) -> Result<()>;
    /// Disconnects from the backend.
    async fn disconnect(&self) -> Result<()>;
    /// Publishes a message to `topic`.
    async fn publish(&self, topic: &str, message: Message) -> Result<()>;
    /// Subscribes to `topic`.
    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>>;
    /// Subscribes to `topic` with per-subscription `options`.
    ///
    /// The default implementation ignores `options` and delegates to
    /// [`Broker::subscribe`]. Drivers that support a field override it;
    /// unsupported fields are ignored, matching go-micro.
    ///
    /// # Errors
    ///
    /// Returns a driver error when the backend rejects the subscription.
    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        let _ = options;
        self.subscribe(topic, handler).await
    }
    /// Driver name.
    fn string(&self) -> String;
}

/// A broker decorator that applies [`SubscriberWrapper`]s to every subscription.
pub struct WrappedBroker {
    inner: Arc<dyn Broker>,
    wrappers: Vec<SubscriberWrapper>,
}

impl std::fmt::Debug for WrappedBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrappedBroker")
            .field("inner", &self.inner.string())
            .field("wrappers", &self.wrappers.len())
            .finish()
    }
}

impl WrappedBroker {
    /// Wraps `inner`; the first wrapper is outermost.
    #[must_use]
    pub fn new(inner: Arc<dyn Broker>, wrappers: Vec<SubscriberWrapper>) -> Self {
        Self { inner, wrappers }
    }

    /// The decorated broker.
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn Broker> {
        &self.inner
    }
}

#[async_trait]
impl Broker for WrappedBroker {
    async fn connect(&self) -> Result<()> {
        self.inner.connect().await
    }

    async fn disconnect(&self) -> Result<()> {
        self.inner.disconnect().await
    }

    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        self.inner.publish(topic, message).await
    }

    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        let handler = apply_subscriber_wrappers(handler, &self.wrappers);
        self.inner.subscribe(topic, handler).await
    }

    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        let handler = apply_subscriber_wrappers(handler, &self.wrappers);
        self.inner.subscribe_with(topic, handler, options).await
    }

    fn string(&self) -> String {
        self.inner.string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_are_canonicalised() {
        let mut message = Message::default();
        message.header_set("micro-topic", "events");
        assert_eq!(message.header_get("Micro-Topic"), Some("events"));
    }

    #[tokio::test]
    async fn subscriber_wrappers_run_outermost_first() {
        let order = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let make = |label: &'static str| -> SubscriberWrapper {
            let order = Arc::clone(&order);
            Arc::new(move |inner| {
                let order = Arc::clone(&order);
                Arc::new(move |event| {
                    order.lock().push(label);
                    inner(event)
                })
            })
        };
        let base = handler(|_event| async move {});
        let wrapped = apply_subscriber_wrappers(base, &[make("outer"), make("inner")]);
        wrapped(Event::default()).await;
        assert_eq!(*order.lock(), vec!["outer", "inner"]);
    }

    #[tokio::test]
    async fn subscribe_with_defaults_to_subscribe() {
        let broker = memory::MemoryBroker::new();
        let subscriber = broker
            .subscribe_with(
                "events",
                handler(|_event| async move {}),
                SubscribeOptions {
                    queue: Some("workers".to_owned()),
                    durable: true,
                },
            )
            .await
            .expect("subscribe with options");
        assert_eq!(subscriber.topic(), "events");
        subscriber.unsubscribe().await.expect("unsubscribe");
    }

    #[tokio::test]
    async fn wrapped_broker_forwards_options_and_wraps_once() {
        let calls = Arc::new(parking_lot::Mutex::new(0));
        let wrapper_calls = Arc::clone(&calls);
        let wrapper: SubscriberWrapper = Arc::new(move |inner| {
            let calls = Arc::clone(&wrapper_calls);
            Arc::new(move |event| {
                *calls.lock() += 1;
                inner(event)
            })
        });
        let inner = Arc::new(RecordingBroker::default());
        let broker = WrappedBroker::new(inner.clone(), vec![wrapper]);
        let options = SubscribeOptions {
            queue: Some("workers".to_owned()),
            durable: true,
        };
        broker
            .subscribe_with("events", handler(|_event| async move {}), options.clone())
            .await
            .expect("subscribe with options");
        assert_eq!(inner.options.lock().clone(), Some(options));
        assert_eq!(*calls.lock(), 1);
    }

    #[derive(Default)]
    struct RecordingBroker {
        options: parking_lot::Mutex<Option<SubscribeOptions>>,
    }

    #[async_trait]
    impl Broker for RecordingBroker {
        async fn connect(&self) -> Result<()> {
            Ok(())
        }

        async fn disconnect(&self) -> Result<()> {
            Ok(())
        }

        async fn publish(&self, _topic: &str, _message: Message) -> Result<()> {
            Ok(())
        }

        async fn subscribe(&self, _topic: &str, _handler: Handler) -> Result<Box<dyn Subscriber>> {
            Err(crate::errors::Error::internal_server_error(
                "test",
                "subscribe called without options",
            ))
        }

        async fn subscribe_with(
            &self,
            _topic: &str,
            handler: Handler,
            options: SubscribeOptions,
        ) -> Result<Box<dyn Subscriber>> {
            *self.options.lock() = Some(options);
            handler(Event::default()).await;
            Ok(Box::new(RecordingSubscriber))
        }

        fn string(&self) -> String {
            "recording".to_owned()
        }
    }

    struct RecordingSubscriber;

    #[async_trait]
    impl Subscriber for RecordingSubscriber {
        fn topic(&self) -> &str {
            "events"
        }

        async fn unsubscribe(&self) -> Result<()> {
            Ok(())
        }
    }
}
