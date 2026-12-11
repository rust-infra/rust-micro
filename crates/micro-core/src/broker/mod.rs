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
}
