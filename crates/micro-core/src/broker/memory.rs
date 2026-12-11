//! In-process broker.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::{Broker, Event, Handler, Message, Subscriber};
use crate::errors::Result;

#[derive(Default)]
struct Inner {
    topics: BTreeMap<String, Vec<(String, Handler)>>,
}

/// In-process, fan-out broker.
#[derive(Clone, Default)]
pub struct MemoryBroker {
    inner: Arc<Mutex<Inner>>,
}

impl std::fmt::Debug for MemoryBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryBroker").finish_non_exhaustive()
    }
}

impl MemoryBroker {
    /// Creates a broker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Broker for MemoryBroker {
    #[tracing::instrument(name = "broker.connect", skip(self), fields(micro.broker = "memory"), err)]
    async fn connect(&self) -> Result<()> {
        Ok(())
    }

    #[tracing::instrument(name = "broker.disconnect", skip(self), fields(micro.broker = "memory"), err)]
    async fn disconnect(&self) -> Result<()> {
        self.inner.lock().topics.clear();
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.publish",
        skip(self, message),
        fields(micro.broker = "memory", micro.topic = %topic, payload.bytes = message.body.len()),
        err
    )]
    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        let handlers: Vec<Handler> = self
            .inner
            .lock()
            .topics
            .get(topic)
            .map(|subs| subs.iter().map(|(_, handler)| handler.clone()).collect())
            .unwrap_or_default();

        let event = Event {
            id: crate::util::unique_id(""),
            topic: topic.to_owned(),
            message,
            timestamp: crate::util::unix_seconds(),
        };

        tracing::debug!(
            micro.topic = %topic,
            subscribers = handlers.len(),
            "broker publish"
        );

        for handler in handlers {
            let event = event.clone();
            tokio::spawn(tracing::Instrument::instrument(
                async move {
                    handler(event).await;
                },
                tracing::Span::current(),
            ));
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "broker.subscribe",
        skip(self, handler),
        fields(micro.broker = "memory", micro.topic = %topic),
        err
    )]
    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        let id = crate::util::unique_id("");
        self.inner
            .lock()
            .topics
            .entry(topic.to_owned())
            .or_default()
            .push((id.clone(), handler));

        let (tx, rx) = watch::channel(false);
        Ok(Box::new(MemorySubscriber {
            topic: topic.to_owned(),
            id,
            inner: Arc::clone(&self.inner),
            closed: tx,
            closed_rx: rx,
        }))
    }

    fn string(&self) -> String {
        "memory".to_owned()
    }
}

struct MemorySubscriber {
    topic: String,
    id: String,
    inner: Arc<Mutex<Inner>>,
    closed: watch::Sender<bool>,
    closed_rx: watch::Receiver<bool>,
}

#[async_trait]
impl Subscriber for MemorySubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        if let Some(subs) = self.inner.lock().topics.get_mut(&self.topic) {
            subs.retain(|(id, _)| id != &self.id);
        }
        let _ = self.closed.send(true);
        let _ = &self.closed_rx;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::*;

    #[tokio::test]
    async fn publishes_to_subscribers() {
        let broker = MemoryBroker::new();
        let (tx, mut rx) = mpsc::unbounded_channel();

        let _subscription = broker
            .subscribe(
                "events",
                super::super::handler(move |event| {
                    let tx = tx.clone();
                    async move {
                        let _ = tx.send(event.message.body);
                    }
                }),
            )
            .await
            .expect("subscribe");

        let mut message = Message::default();
        message.body = bytes::Bytes::from_static(b"hello");
        broker.publish("events", message).await.expect("publish");

        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("timeout")
            .expect("event");
        assert_eq!(body, bytes::Bytes::from_static(b"hello"));
    }

    #[tokio::test]
    async fn unsubscribe_stops_delivery() {
        let broker = MemoryBroker::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let subscription = broker
            .subscribe(
                "events",
                super::super::handler(move |event| {
                    let tx = tx.clone();
                    async move {
                        let _ = tx.send(event.id);
                    }
                }),
            )
            .await
            .expect("subscribe");
        subscription.unsubscribe().await.expect("unsubscribe");

        broker
            .publish("events", Message::default())
            .await
            .expect("publish");

        match tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await {
            Err(_) => {}
            Ok(None) => {}
            Ok(Some(event)) => panic!("event delivered after unsubscribe: {event}"),
        }
    }
}
