//! Event streaming.
//!
//! A durable, append-only log per topic, separate from [`crate::broker`]: the
//! broker is fire-and-forget, the event store lets a consumer replay from an
//! offset. `go-micro.dev/v5/events` has the same split.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncWriteExt,
    sync::{Mutex as AsyncMutex, broadcast},
};

use crate::errors::{Error, Result};

/// A stored event.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Event id.
    #[serde(rename = "ID", alias = "id")]
    pub id: String,
    /// Topic.
    #[serde(rename = "Topic", alias = "topic")]
    pub topic: String,
    /// Unix seconds.
    #[serde(
        rename = "Timestamp",
        alias = "timestamp",
        with = "crate::util::timestamp"
    )]
    pub timestamp: i64,
    /// Headers.
    #[serde(rename = "Metadata", alias = "metadata", default)]
    pub metadata: BTreeMap<String, String>,
    /// Payload, base64 in Go's JSON encoding.
    #[serde(
        rename = "Payload",
        alias = "payload",
        with = "crate::util::base64_bytes"
    )]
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

fn validate_topic(topic: &str) -> Result<()> {
    if topic.is_empty() {
        return Err(Error::bad_request("go.micro.events", "missing topic"));
    }
    Ok(())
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
        validate_topic(topic)?;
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
        validate_topic(topic)?;
        let inner = self.inner.lock();
        let events = inner.topics.get(topic).cloned().unwrap_or_default();
        let take = if limit == 0 { usize::MAX } else { limit };
        Ok(events.into_iter().skip(offset).take(take).collect())
    }

    async fn subscribe(&self, topic: &str) -> Result<Stream> {
        validate_topic(topic)?;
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

/// File-backed append-only event store.
///
/// Events are stored as one Go-shaped JSON object per line. Calls through a
/// cloned store instance are serialized so reads never observe a partial
/// append. Live subscribers receive events published through that instance.
#[derive(Clone, Debug)]
pub struct FileEventStore {
    path: PathBuf,
    write_lock: Arc<AsyncMutex<()>>,
    links: Arc<Mutex<BTreeMap<String, broadcast::Sender<Event>>>>,
}

impl FileEventStore {
    /// Opens a file-backed event log at `path`.
    ///
    /// The file and its parent directory are created lazily on the first
    /// publish.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            write_lock: Arc::new(AsyncMutex::new(())),
            links: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Backing JSON Lines file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    async fn append(&self, event: &Event) -> Result<()> {
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|err| file_event_error("create directory", parent, err))?;
        }

        let mut encoded = serde_json::to_vec(event).map_err(|err| {
            crate::errors::Error::internal_server_error(
                "go.micro.events.file",
                format!("encode {}: {err}", self.path.display()),
            )
        })?;
        encoded.push(b'\n');

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await
            .map_err(|err| file_event_error("open", &self.path, err))?;
        file.write_all(&encoded)
            .await
            .map_err(|err| file_event_error("append", &self.path, err))?;
        file.flush()
            .await
            .map_err(|err| file_event_error("flush", &self.path, err))?;
        file.sync_data()
            .await
            .map_err(|err| file_event_error("sync", &self.path, err))?;
        Ok(())
    }
}

fn file_event_error(action: &str, path: &Path, error: std::io::Error) -> crate::errors::Error {
    crate::errors::Error::internal_server_error(
        "go.micro.events.file",
        format!("{action} {}: {error}", path.display()),
    )
}

#[async_trait]
impl EventStore for FileEventStore {
    async fn publish(
        &self,
        topic: &str,
        payload: Bytes,
        metadata: BTreeMap<String, String>,
    ) -> Result<Event> {
        validate_topic(topic)?;
        let _guard = self.write_lock.lock().await;
        let event = Event {
            id: crate::util::unique_id(""),
            topic: topic.to_owned(),
            timestamp: crate::util::unix_seconds(),
            metadata,
            payload: payload.to_vec(),
        };
        self.append(&event).await?;
        if let Some(link) = self.links.lock().get(topic) {
            let _ = link.send(event.clone());
        }
        Ok(event)
    }

    async fn read(&self, topic: &str, offset: usize, limit: usize) -> Result<Vec<Event>> {
        validate_topic(topic)?;
        let _guard = self.write_lock.lock().await;
        let raw = match tokio::fs::read(&self.path).await {
            Ok(raw) => raw,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(file_event_error("read", &self.path, err)),
        };

        let mut events = Vec::new();
        let mut matching_offset = 0;
        for line in raw
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
        {
            let event: Event = serde_json::from_slice(line).map_err(|err| {
                crate::errors::Error::bad_request(
                    "go.micro.events.file",
                    format!("decode {}: {err}", self.path.display()),
                )
            })?;
            if event.topic != topic {
                continue;
            }
            if matching_offset < offset {
                matching_offset += 1;
                continue;
            }
            if limit != 0 && events.len() >= limit {
                break;
            }
            events.push(event);
        }
        Ok(events)
    }

    async fn subscribe(&self, topic: &str) -> Result<Stream> {
        validate_topic(topic)?;
        let mut links = self.links.lock();
        let link = links
            .entry(topic.to_owned())
            .or_insert_with(|| broadcast::channel(256).0)
            .subscribe();
        Ok(Stream { link })
    }

    fn string(&self) -> String {
        "file".to_owned()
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

    #[tokio::test]
    async fn file_event_store_persists_topic_offsets_across_instances() {
        let path = std::env::temp_dir().join(format!(
            "rust-micro-events-{}.jsonl",
            crate::util::unique_id("file-store")
        ));
        let store = FileEventStore::new(&path);
        store
            .publish("orders", Bytes::from_static(b"one"), BTreeMap::new())
            .await
            .expect("publish first");
        store
            .publish("audit", Bytes::from_static(b"ignored"), BTreeMap::new())
            .await
            .expect("publish other topic");
        store
            .publish("orders", Bytes::from_static(b"two"), BTreeMap::new())
            .await
            .expect("publish second");

        let reopened = FileEventStore::new(&path);
        let events = reopened.read("orders", 1, 10).await.expect("read");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload, b"two");
        assert_eq!(reopened.string(), "file");

        let raw = tokio::fs::read_to_string(&path).await.expect("read file");
        let records = raw
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("decode line"))
            .collect::<Vec<_>>();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0]["Topic"], "orders");
        assert_eq!(records[0]["Payload"], "b25l");

        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn file_event_store_sends_live_events_after_persisting() {
        let path = std::env::temp_dir().join(format!(
            "rust-micro-events-{}.jsonl",
            crate::util::unique_id("file-live")
        ));
        let store = FileEventStore::new(&path);
        let mut stream = store.subscribe("orders").await.expect("subscribe");
        store
            .publish("orders", Bytes::from_static(b"live"), BTreeMap::new())
            .await
            .expect("publish");

        let event = tokio::time::timeout(std::time::Duration::from_secs(1), stream.next())
            .await
            .expect("timeout")
            .expect("event");
        assert_eq!(event.payload, b"live");
        assert_eq!(store.read("orders", 0, 1).await.expect("read").len(), 1);

        let _ = tokio::fs::remove_file(path).await;
    }

    #[test]
    fn event_json_matches_go_field_names_and_encodings() {
        let event = Event {
            id: "event-1".to_owned(),
            topic: "orders".to_owned(),
            timestamp: 1_700_000_000,
            metadata: BTreeMap::from([("tenant".to_owned(), "acme".to_owned())]),
            payload: b"hello".to_vec(),
        };
        let json = serde_json::to_value(&event).expect("encode");
        assert_eq!(json["ID"], "event-1");
        assert_eq!(json["Topic"], "orders");
        assert_eq!(json["Timestamp"], "2023-11-14T22:13:20Z");
        assert_eq!(json["Metadata"]["tenant"], "acme");
        assert_eq!(json["Payload"], "aGVsbG8=");
        assert!(json.get("id").is_none());
        assert!(json.get("payload").is_none());

        let decoded: Event = serde_json::from_value(json).expect("decode");
        assert_eq!(decoded, event);
    }

    #[test]
    fn event_json_accepts_legacy_lowercase_and_offsets() {
        let decoded: Event = serde_json::from_value(serde_json::json!({
            "id": "event-2",
            "topic": "orders",
            "timestamp": "2023-11-15T06:13:20+08:00",
            "metadata": {},
            "payload": [104, 105]
        }))
        .expect("decode legacy");
        assert_eq!(decoded.timestamp, 1_700_000_000);
        assert_eq!(decoded.payload, b"hi");
    }

    #[tokio::test]
    async fn empty_topics_are_rejected_like_go() {
        let memory = MemoryEventStore::new();
        assert!(
            memory
                .publish("", Bytes::new(), BTreeMap::new())
                .await
                .is_err()
        );
        assert!(memory.read("", 0, 0).await.is_err());
        assert!(memory.subscribe("").await.is_err());

        let path = std::env::temp_dir().join(format!(
            "{}.jsonl",
            crate::util::unique_id("rust-micro-events-empty")
        ));
        let file = FileEventStore::new(&path);
        assert!(
            file.publish("", Bytes::new(), BTreeMap::new())
                .await
                .is_err()
        );
        assert!(file.read("", 0, 0).await.is_err());
        assert!(file.subscribe("").await.is_err());
        assert!(!path.exists());
    }
}
