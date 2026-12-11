//! Event streaming.
//!
//! A durable, append-only log per topic, separate from [`crate::broker`]: the
//! broker is fire-and-forget, the event store lets a consumer replay from an
//! offset. `go-micro.dev/v5/events` has the same split.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::errors::Result;

/// A stored event.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Event id.
    pub id: String,
    /// Topic.
    pub topic: String,
    /// Unix seconds.
    pub timestamp: i64,
    /// Headers.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    /// Payload, base64 in JSON.
    #[serde(with = "serde_bytes")]
    pub payload: Vec<u8>,
}

/// A subscription to a topic.
pub struct Stream {
    link: broadcast::Receiver<Event>,
}

impl Stream {
    /// Receives the next event.
    ///
    /// # Errors
    /// Fails when the stream has been closed.
    pub async fn next(&mut self) -> Result<Event> {
        self.link.recv().await.map_err(|err| {
            crate::errors::Error::service_unavailable(
                "go.micro.events",
                format!("stream closed: {err}"),
            )
        })
    }
}

/// Event store.
#[async_trait]
pub trait EventStore: Send + Sync + 'static {
    /// Appends an event.
    async fn publish(
        &self,
        topic: &str,
        payload: Bytes,
        metadata: BTreeMap<String, String>,
    ) -> Result<Event>;
    /// Reads events after `offset`.
    async fn read(&self, topic: &str, offset: usize, limit: usize) -> Result<Vec<Event>>;
    /// Live subscription.
    async fn subscribe(&self, topic: &str) -> Result<Stream>;
    /// Driver name.
    fn string(&self) -> String;
}

#[derive(Default)]
struct Inner {
    topics: BTreeMap<String, Vec<Event>>,
    links: BTreeMap<String, broadcast::Sender<Event>>,
}

/// In-memory event store.
#[derive(Clone, Default)]
pub struct MemoryEventStore {
    inner: Arc<Mutex<Inner>>,
}

impl std::fmt::Debug for MemoryEventStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryEventStore").finish_non_exhaustive()
    }
}

impl MemoryEventStore {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl EventStore for MemoryEventStore {
    async fn publish(
        &self,
        topic: &str,
        payload: Bytes,
        metadata: BTreeMap<String, String>,
    ) -> Result<Event> {
        let event = Event {
            id: crate::util::unique_id(""),
            topic: topic.to_owned(),
            timestamp: crate::util::unix_seconds(),
            metadata,
            payload: payload.to_vec(),
        };

        let mut inner = self.inner.lock();
        inner
            .topics
            .entry(topic.to_owned())
            .or_default()
            .push(event.clone());
        if let Some(link) = inner.links.get(topic) {
            let _ = link.send(event.clone());
        }
        Ok(event)
    }

    async fn read(&self, topic: &str, offset: usize, limit: usize) -> Result<Vec<Event>> {
        let inner = self.inner.lock();
        let events = inner.topics.get(topic).cloned().unwrap_or_default();
        let take = if limit == 0 { usize::MAX } else { limit };
        Ok(events.into_iter().skip(offset).take(take).collect())
    }

    async fn subscribe(&self, topic: &str) -> Result<Stream> {
        let mut inner = self.inner.lock();
        let link = inner
            .links
            .entry(topic.to_owned())
            .or_insert_with(|| broadcast::channel(256).0)
            .subscribe();
        Ok(Stream { link })
    }

    fn string(&self) -> String {
        "memory".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn appends_and_reads() {
        let store = MemoryEventStore::new();
        store
            .publish("orders", bytes::Bytes::from_static(b"one"), BTreeMap::new())
            .await
            .expect("publish");
        store
            .publish("orders", bytes::Bytes::from_static(b"two"), BTreeMap::new())
            .await
            .expect("publish");

        let events = store.read("orders", 1, 10).await.expect("read");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload, bytes::Bytes::from_static(b"two"));
    }

    #[tokio::test]
    async fn live_subscribers_receive_events() {
        let store = MemoryEventStore::new();
        let mut stream = store.subscribe("orders").await.expect("subscribe");
        store
            .publish(
                "orders",
                bytes::Bytes::from_static(b"live"),
                BTreeMap::new(),
            )
            .await
            .expect("publish");

        let event = tokio::time::timeout(std::time::Duration::from_secs(1), stream.next())
            .await
            .expect("timeout")
            .expect("event");
        assert_eq!(event.payload, bytes::Bytes::from_static(b"live"));
    }
}
