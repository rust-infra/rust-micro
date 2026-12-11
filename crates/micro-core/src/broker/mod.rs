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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_are_canonicalised() {
        let mut message = Message::default();
        message.header_set("micro-topic", "events");
        assert_eq!(message.header_get("Micro-Topic"), Some("events"));
    }
}
