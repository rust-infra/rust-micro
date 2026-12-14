//! HTTP broker compatible with `go-micro.dev/v5/broker/http`.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    extract::{Query, State as AxumState},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::any,
};
use base64::Engine as _;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::{net::TcpListener, time::MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use super::{Broker, Event, Handler, Message, SubscribeOptions, Subscriber};
use crate::{
    errors::{Error, Result},
    registry::{Node, RegisterOptions, Registry, Service},
};

const SERVICE_NAME: &str = "micro.http.broker";
const BROADCAST_VERSION: &str = "ff.http.broadcast";
const REGISTER_TTL: u64 = 60;
const HEARTBEAT: Duration = Duration::from_secs(30);
const MAX_BODY: usize = 64 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(10);

fn null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WireMessage {
    #[serde(default, rename = "Header", deserialize_with = "null_default")]
    header: BTreeMap<String, String>,
    #[serde(default, rename = "Body", deserialize_with = "null_default")]
    body: String,
}

#[derive(Clone)]
struct Subscription {
    id: String,
    topic: String,
    version: String,
    handler: Handler,
}

struct State {
    address: String,
    running: bool,
}

struct Inner {
    registry: Arc<dyn Registry>,
    requested_address: String,
    state: Mutex<State>,
    subscriptions: RwLock<BTreeMap<String, Vec<Subscription>>>,
    cancel: Mutex<CancellationToken>,
    inflight: AtomicUsize,
    idle: tokio::sync::Notify,
    http: reqwest::Client,
}

/// HTTP point-to-point broker using registry discovery.
#[derive(Clone)]
pub struct HttpBroker {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for HttpBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpBroker")
            .field("address", &self.inner.state.lock().address)
            .finish_non_exhaustive()
    }
}

impl HttpBroker {
    /// Creates a broker sharing `registry` with the service.
    #[must_use]
    pub fn new(registry: Arc<dyn Registry>, address: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(Inner {
                registry,
                requested_address: address.into(),
                state: Mutex::new(State {
                    address: String::new(),
                    running: false,
                }),
                subscriptions: RwLock::new(BTreeMap::new()),
                cancel: Mutex::new(CancellationToken::new()),
                inflight: AtomicUsize::new(0),
                idle: tokio::sync::Notify::new(),
                http: reqwest::Client::new(),
            }),
        }
    }

    /// Bound address once connected.
    #[must_use]
    pub fn address(&self) -> String {
        self.inner.state.lock().address.clone()
    }

    fn service_record(&self, subscription: &Subscription, address: &str) -> Service {
        Service {
            name: SERVICE_NAME.to_owned(),
            version: subscription.version.clone(),
            nodes: vec![Node {
                id: subscription.id.clone(),
                address: address.to_owned(),
                metadata: BTreeMap::from([
                    ("broker".to_owned(), "http".to_owned()),
                    ("topic".to_owned(), subscription.topic.clone()),
                    ("secure".to_owned(), "false".to_owned()),
                ]),
            }],
            ..Service::default()
        }
    }

    async fn remove_subscription(&self, topic: &str, id: &str) -> Result<()> {
        let (current_address, removed) = {
            let mut subscriptions = self.inner.subscriptions.write();
            let mut removed = None;
            if let Some(entries) = subscriptions.get_mut(topic) {
                if let Some(index) = entries.iter().position(|entry| entry.id == id) {
                    removed = Some(entries.remove(index));
                }
                if entries.is_empty() {
                    subscriptions.remove(topic);
                }
            }
            (self.address(), removed)
        };
        if let Some(subscription) = removed {
            self.inner
                .registry
                .deregister(self.service_record(&subscription, &current_address))
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Broker for HttpBroker {
    async fn connect(&self) -> Result<()> {
        {
            let state = self.inner.state.lock();
            if state.running {
                return Ok(());
            }
        }

        let requested = if self.inner.requested_address.is_empty() {
            "127.0.0.1:0"
        } else {
            &self.inner.requested_address
        };
        let listener = TcpListener::bind(requested).await.map_err(|err| {
            Error::service_unavailable("go.micro.broker.http", format!("listen {requested}: {err}"))
        })?;
        let address = listener.local_addr()?.to_string();
        let cancel = CancellationToken::new();
        *self.inner.cancel.lock() = cancel.clone();
        {
            let mut state = self.inner.state.lock();
            state.address = address.clone();
            state.running = true;
        }

        let router = Router::new()
            .route("/", any(handle_publish))
            .with_state(Arc::clone(&self.inner));
        let server_cancel = cancel.clone();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let server = axum::serve(listener, router).with_graceful_shutdown(async move {
                    server_cancel.cancelled().await;
                });
                if let Err(err) = server.await {
                    tracing::warn!(error = %err, "HTTP broker server stopped");
                }
            },
            tracing::Span::current(),
        ));

        let heartbeat_inner = Arc::clone(&self.inner);
        let heartbeat_cancel = cancel.clone();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut heartbeat = tokio::time::interval(HEARTBEAT);
                heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = heartbeat_cancel.cancelled() => break,
                        _ = heartbeat.tick() => renew_subscriptions(&heartbeat_inner).await,
                    }
                }
            },
            tracing::Span::current(),
        ));
        Ok(())
    }

    async fn disconnect(&self) -> Result<()> {
        while self.inner.inflight.load(Ordering::SeqCst) != 0 {
            self.inner.idle.notified().await;
        }
        self.inner.cancel.lock().cancel();
        let subscriptions = std::mem::take(&mut *self.inner.subscriptions.write());
        let address = self.address();
        for entries in subscriptions.into_values() {
            for subscription in entries {
                let _ = self
                    .inner
                    .registry
                    .deregister(self.service_record(&subscription, &address))
                    .await;
            }
        }
        let mut state = self.inner.state.lock();
        state.running = false;
        state.address.clear();
        Ok(())
    }

    async fn publish(&self, topic: &str, message: Message) -> Result<()> {
        if topic.is_empty() {
            return Err(Error::bad_request(
                "go.micro.broker.http",
                "topic is required",
            ));
        }
        let mut header = message.header;
        header.insert("Micro-Topic".to_owned(), topic.to_owned());
        let wire = WireMessage {
            header,
            body: encode_base64(&message.body),
        };
        let body = serde_json::to_vec(&wire)
            .map_err(|err| Error::internal_server_error("go.micro.broker.http", err.to_string()))?;
        let services = match self.inner.registry.get_services(SERVICE_NAME).await {
            Ok(services) => services,
            Err(err) if err.code == 404 => return Ok(()),
            Err(err) => return Err(err),
        };
        let topic = topic.to_owned();
        self.inner.inflight.fetch_add(1, Ordering::SeqCst);
        let inner = Arc::clone(&self.inner);
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                for service in services {
                    let nodes: Vec<Node> = service
                        .nodes
                        .into_iter()
                        .filter(|node| {
                            node.metadata.get("broker").map(String::as_str) == Some("http")
                                && node.metadata.get("topic").map(String::as_str) == Some(&topic)
                        })
                        .collect();
                    if nodes.is_empty() {
                        continue;
                    }
                    if service.version == BROADCAST_VERSION {
                        for node in nodes {
                            publish_node(&inner, &node, &topic, &body).await;
                        }
                    } else {
                        let chosen = {
                            use rand::seq::IndexedRandom;
                            nodes.choose(&mut rand::rng()).cloned()
                        };
                        if let Some(node) = chosen {
                            publish_node(&inner, &node, &topic, &body).await;
                        }
                    }
                }
                inner.inflight.fetch_sub(1, Ordering::SeqCst);
                inner.idle.notify_one();
            },
            tracing::Span::current(),
        ));
        Ok(())
    }

    async fn subscribe(&self, topic: &str, handler: Handler) -> Result<Box<dyn Subscriber>> {
        self.subscribe_inner(topic, handler, BROADCAST_VERSION.to_owned())
            .await
    }

    async fn subscribe_with(
        &self,
        topic: &str,
        handler: Handler,
        options: SubscribeOptions,
    ) -> Result<Box<dyn Subscriber>> {
        let version = options
            .queue
            .filter(|queue| !queue.is_empty())
            .unwrap_or_else(|| BROADCAST_VERSION.to_owned());
        self.subscribe_inner(topic, handler, version).await
    }

    fn string(&self) -> String {
        "http".to_owned()
    }
}

impl HttpBroker {
    async fn subscribe_inner(
        &self,
        topic: &str,
        handler: Handler,
        version: String,
    ) -> Result<Box<dyn Subscriber>> {
        if topic.is_empty() {
            return Err(Error::bad_request(
                "go.micro.broker.http",
                "topic is required",
            ));
        }
        let address = self.address();
        if address.is_empty() {
            return Err(Error::service_unavailable(
                "go.micro.broker.http",
                "broker is not connected",
            ));
        }
        let id = format!("{topic}-{}", crate::util::unique_id(""));
        let subscription = Subscription {
            id: id.clone(),
            topic: topic.to_owned(),
            version,
            handler,
        };
        self.inner
            .registry
            .register(
                self.service_record(&subscription, &address),
                RegisterOptions {
                    ttl: REGISTER_TTL,
                    ..RegisterOptions::default()
                },
            )
            .await?;
        self.inner
            .subscriptions
            .write()
            .entry(topic.to_owned())
            .or_default()
            .push(subscription);

        let (tx, rx) = tokio::sync::watch::channel(false);
        Ok(Box::new(HttpSubscriber {
            broker: self.clone(),
            topic: topic.to_owned(),
            id,
            closed: tx,
            closed_rx: rx,
        }))
    }
}

async fn publish_node(inner: &Inner, node: &Node, topic: &str, body: &[u8]) {
    let path = format!("/?id={}", node.id);
    tracing::debug!(
        micro.topic = %topic,
        micro.node = %node.id,
        address = %node.address,
        "HTTP broker publishing"
    );
    if let Err(err) = post_json(&inner.http, &node.address, &path, body).await {
        tracing::warn!(
            address = %node.address,
            error = %err.detail,
            "HTTP broker delivery failed"
        );
    }
}

async fn renew_subscriptions(inner: &Inner) {
    let address = inner.state.lock().address.clone();
    if address.is_empty() {
        return;
    }
    let subscriptions = inner
        .subscriptions
        .read()
        .values()
        .flatten()
        .cloned()
        .collect::<Vec<_>>();
    for subscription in subscriptions {
        let service = Service {
            name: SERVICE_NAME.to_owned(),
            version: subscription.version.clone(),
            nodes: vec![Node {
                id: subscription.id,
                address: address.clone(),
                metadata: BTreeMap::from([
                    ("broker".to_owned(), "http".to_owned()),
                    ("topic".to_owned(), subscription.topic),
                    ("secure".to_owned(), "false".to_owned()),
                ]),
            }],
            ..Service::default()
        };
        let _ = inner
            .registry
            .register(
                service,
                RegisterOptions {
                    ttl: REGISTER_TTL,
                    ..RegisterOptions::default()
                },
            )
            .await;
    }
}

async fn handle_publish(
    method: Method,
    AxumState(inner): AxumState<Arc<Inner>>,
    Query(params): Query<BTreeMap<String, String>>,
    body: Body,
) -> Response {
    if method != Method::POST {
        return broker_error(
            StatusCode::METHOD_NOT_ALLOWED,
            Error::bad_request("go.micro.broker", "Method not allowed"),
        );
    }
    let body = match tokio::time::timeout(READ_TIMEOUT, axum::body::to_bytes(body, MAX_BODY)).await
    {
        Ok(Ok(body)) => body,
        Ok(Err(err)) => {
            tracing::debug!(error = %err, "HTTP broker body rejected");
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
    };
    let wire: WireMessage = match serde_json::from_slice(&body) {
        Ok(wire) => wire,
        Err(err) => {
            tracing::debug!(error = %err, "HTTP broker message rejected");
            return broker_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                Error::internal_server_error(
                    "go.micro.broker",
                    format!("Error parsing request body: {err}"),
                ),
            );
        }
    };
    let Some(topic) = wire
        .header
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("Micro-Topic"))
        .map(|(_, value)| value.clone())
    else {
        return broker_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            Error::internal_server_error("go.micro.broker", "Topic not found"),
        );
    };
    let id = params.get("id").cloned();
    let handlers = inner
        .subscriptions
        .read()
        .get(&topic)
        .map(|entries| {
            entries
                .iter()
                .filter(|entry| id.as_ref().is_none_or(|id| id == &entry.id))
                .map(|entry| entry.handler.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let message = match decode_base64(&wire.body) {
        Ok(body) => Message {
            header: wire.header,
            body,
        },
        Err(err) => {
            tracing::debug!(error = %err, "HTTP broker body rejected");
            return broker_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                Error::internal_server_error(
                    "go.micro.broker",
                    format!("Error parsing request body: {err}"),
                ),
            );
        }
    };
    let event = Event {
        id: id.unwrap_or_else(|| crate::util::unique_id("")),
        topic,
        message,
        timestamp: crate::util::unix_seconds(),
    };
    for handler in handlers {
        handler(event.clone()).await;
    }
    StatusCode::OK.into_response()
}

fn broker_error(status: StatusCode, error: Error) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        error.to_json(),
    )
        .into_response()
}

async fn post_json(client: &reqwest::Client, address: &str, path: &str, body: &[u8]) -> Result<()> {
    let address = crate::transport::normalize_address(
        address
            .strip_prefix("http://")
            .or_else(|| address.strip_prefix("https://"))
            .unwrap_or(address),
        8080,
    );
    let url = format!("http://{address}{path}");
    let response = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_vec())
        .send()
        .await
        .map_err(|err| {
            Error::service_unavailable("go.micro.broker.http", format!("publish {address}: {err}"))
        })?;
    let status = response.status();
    if status != reqwest::StatusCode::OK {
        let detail = response.text().await.unwrap_or_default();
        return Err(Error::service_unavailable(
            "go.micro.broker.http",
            format!("HTTP response status {status}: {detail}"),
        ));
    }
    Ok(())
}

fn encode_base64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn decode_base64(value: &str) -> Result<bytes::Bytes> {
    base64::engine::general_purpose::STANDARD
        .decode(value)
        .map(bytes::Bytes::from)
        .map_err(|err| Error::bad_request("go.micro.broker.http", format!("invalid base64: {err}")))
}

struct HttpSubscriber {
    broker: HttpBroker,
    topic: String,
    id: String,
    closed: tokio::sync::watch::Sender<bool>,
    closed_rx: tokio::sync::watch::Receiver<bool>,
}

#[async_trait]
impl Subscriber for HttpSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    async fn unsubscribe(&self) -> Result<()> {
        self.broker
            .remove_subscription(&self.topic, &self.id)
            .await?;
        let _ = self.closed.send(true);
        let _ = &self.closed_rx;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use axum::http::Request;
    use tokio::sync::mpsc;
    use tower::ServiceExt as _;

    use super::*;
    use crate::registry::memory::MemoryRegistry;

    #[test]
    fn base64_roundtrip() {
        for value in [b"hello".as_slice(), b"a".as_slice(), br#""json"#.as_slice()] {
            assert_eq!(
                decode_base64(&encode_base64(value)).expect("decode"),
                bytes::Bytes::copy_from_slice(value)
            );
        }
    }

    #[test]
    fn wire_message_accepts_missing_or_null_fields() {
        for raw in [r#"{}"#, r#"{"Header":null,"Body":null}"#] {
            let wire: WireMessage = serde_json::from_str(raw).expect("wire message");
            assert!(wire.header.is_empty());
            assert!(wire.body.is_empty());
        }
    }

    #[tokio::test]
    async fn malformed_messages_return_500_like_go() {
        let broker = HttpBroker::new(Arc::new(MemoryRegistry::new()), "127.0.0.1:0");
        let router = Router::new()
            .route("/", any(handle_publish))
            .with_state(Arc::clone(&broker.inner));
        for body in [
            "not-json",
            r#"{"Header":{},"Body":""}"#,
            r#"{"Header":{"Micro-Topic":"events"},"Body":"!!!"}"#,
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/")
                        .body(Body::from(body))
                        .expect("request"),
                )
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let value: serde_json::Value = serde_json::from_slice(&bytes).expect("error envelope");
            assert_eq!(value["id"], "go.micro.broker");
            assert_eq!(value["code"], 500);
        }

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("error envelope");
        assert_eq!(value["id"], "go.micro.broker");
        assert_eq!(value["code"], 400);
    }

    #[tokio::test]
    async fn publishes_to_registered_subscriber() {
        let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
        let broker = HttpBroker::new(Arc::clone(&registry), "127.0.0.1:0");
        broker.connect().await.expect("connect");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _subscriber = broker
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
        let body = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("timeout")
            .expect("event");
        assert_eq!(body, bytes::Bytes::from_static(b"hello"));
        broker.disconnect().await.expect("disconnect");
    }

    #[tokio::test]
    async fn queue_group_delivers_to_one_subscriber() {
        let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
        let broker = HttpBroker::new(Arc::clone(&registry), "127.0.0.1:0");
        broker.connect().await.expect("connect");
        let (first_tx, mut first_rx) = mpsc::unbounded_channel();
        let (second_tx, mut second_rx) = mpsc::unbounded_channel();
        let options = SubscribeOptions {
            queue: Some("workers".to_owned()),
            ..SubscribeOptions::default()
        };
        let _first = broker
            .subscribe_with(
                "events",
                super::super::handler(move |event| {
                    let first_tx = first_tx.clone();
                    async move {
                        let _ = first_tx.send(event.message.body);
                    }
                }),
                options.clone(),
            )
            .await
            .expect("first subscriber");
        let _second = broker
            .subscribe_with(
                "events",
                super::super::handler(move |event| {
                    let second_tx = second_tx.clone();
                    async move {
                        let _ = second_tx.send(event.message.body);
                    }
                }),
                options,
            )
            .await
            .expect("second subscriber");

        let mut message = Message::default();
        message.body = bytes::Bytes::from_static(b"hello");
        broker.publish("events", message).await.expect("publish");
        tokio::time::sleep(Duration::from_millis(500)).await;

        let first = first_rx.try_recv().is_ok();
        let second = second_rx.try_recv().is_ok();
        assert!(first ^ second, "first={first} second={second}");
        broker.disconnect().await.expect("disconnect");
    }

    #[tokio::test]
    async fn publish_without_subscribers_is_accepted() {
        let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
        let broker = HttpBroker::new(registry, "127.0.0.1:0");
        broker.connect().await.expect("connect");
        broker
            .publish("missing", Message::default())
            .await
            .expect("publish");
        broker.disconnect().await.expect("disconnect");
    }
}
