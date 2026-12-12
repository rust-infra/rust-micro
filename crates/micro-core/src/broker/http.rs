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
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::MissedTickBehavior,
};
use tokio_util::sync::CancellationToken;

use super::{Broker, Event, Handler, Message, Subscriber};
use crate::{
    errors::{Error, Result},
    registry::{Node, RegisterOptions, Registry, Service},
};

const SERVICE_NAME: &str = "micro.http.broker";
const BROADCAST_VERSION: &str = "ff.http.broadcast";
const REGISTER_TTL: u64 = 60;
const HEARTBEAT: Duration = Duration::from_secs(30);
const MAX_HEADER_LINE: usize = 64 * 1024;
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
            version: BROADCAST_VERSION.to_owned(),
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

        let inner = Arc::clone(&self.inner);
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                accept_loop(listener, inner, cancel).await;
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
                    for node in service.nodes {
                        if node.metadata.get("broker").map(String::as_str) != Some("http")
                            || node.metadata.get("topic").map(String::as_str) != Some(&topic)
                        {
                            continue;
                        }
                        let path = format!("/?id={}", node.id);
                        tracing::debug!(
                            micro.topic = %topic,
                            micro.node = %node.id,
                            address = %node.address,
                            "HTTP broker publishing"
                        );
                        if let Err(err) = post_json(&node.address, &path, &body).await {
                            tracing::warn!(
                                address = %node.address,
                                error = %err.detail,
                                "HTTP broker delivery failed"
                            );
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

    fn string(&self) -> String {
        "http".to_owned()
    }
}

async fn accept_loop(listener: TcpListener, inner: Arc<Inner>, cancel: CancellationToken) {
    let mut heartbeat = tokio::time::interval(HEARTBEAT);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(error = %err, "HTTP broker accept failed");
                        continue;
                    }
                };
                let inner = Arc::clone(&inner);
                tokio::spawn(tracing::Instrument::instrument(async move {
                    if let Err(err) = serve_connection(stream, inner).await {
                        tracing::debug!(error = %err, "HTTP broker request failed");
                    }
                }, tracing::Span::current()));
            }
            _ = heartbeat.tick() => {
                renew_subscriptions(&inner).await;
            }
        }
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
            version: BROADCAST_VERSION.to_owned(),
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

async fn serve_connection(stream: TcpStream, inner: Arc<Inner>) -> Result<()> {
    let result = tokio::time::timeout(READ_TIMEOUT, serve_request(stream, inner)).await;
    match result {
        Ok(result) => result,
        Err(_) => Err(Error::timeout(
            "go.micro.broker.http",
            "timed out reading broker request",
        )),
    }
}

async fn serve_request(stream: TcpStream, inner: Arc<Inner>) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let request_line = read_line(&mut reader).await?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or("/");
    if method != "POST" {
        write_status(&mut write, "405 Method Not Allowed").await?;
        return Ok(());
    }
    let headers = read_headers(&mut reader).await?;
    let length = headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.parse::<usize>().ok())
        .ok_or_else(|| Error::bad_request("go.micro.broker.http", "missing Content-Length"))?;
    if length > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.broker.http",
            format!("broker body exceeds {MAX_BODY} bytes"),
        ));
    }
    let mut body = vec![0_u8; length];
    reader.read_exact(&mut body).await?;
    let wire: WireMessage = serde_json::from_slice(&body).map_err(|err| {
        Error::bad_request("go.micro.broker.http", format!("decode message: {err}"))
    })?;
    let topic = wire
        .header
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("Micro-Topic"))
        .map(|(_, value)| value.clone())
        .ok_or_else(|| Error::bad_request("go.micro.broker.http", "topic is missing"))?;
    let id = query_parameter(path, "id");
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
    let message = Message {
        header: wire.header,
        body: decode_base64(&wire.body)?,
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
    write_status(&mut write, "200 OK").await
}

async fn read_line<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<String> {
    let mut line = Vec::new();
    let read = reader.read_until(b'\n', &mut line).await?;
    if read == 0 {
        return Err(Error::service_unavailable(
            "go.micro.broker.http",
            "connection closed",
        ));
    }
    if line.len() > MAX_HEADER_LINE {
        return Err(Error::bad_request(
            "go.micro.broker.http",
            "HTTP line too long",
        ));
    }
    while matches!(line.last(), Some(b'\r' | b'\n')) {
        line.pop();
    }
    String::from_utf8(line)
        .map_err(|err| Error::bad_request("go.micro.broker.http", format!("invalid UTF-8: {err}")))
}

async fn read_headers<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<BTreeMap<String, String>> {
    let mut headers = BTreeMap::new();
    loop {
        let line = read_line(reader).await?;
        if line.is_empty() {
            return Ok(headers);
        }
        let (key, value) = line.split_once(':').ok_or_else(|| {
            Error::bad_request("go.micro.broker.http", format!("malformed header {line}"))
        })?;
        headers.insert(key.trim().to_owned(), value.trim().to_owned());
    }
}

async fn write_status<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    status: &str,
) -> Result<()> {
    let response = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
    writer.write_all(response.as_bytes()).await?;
    writer.flush().await?;
    Ok(())
}

async fn post_json(address: &str, path: &str, body: &[u8]) -> Result<()> {
    let address = crate::transport::normalize_address(
        address
            .strip_prefix("http://")
            .or_else(|| address.strip_prefix("https://"))
            .unwrap_or(address),
        8080,
    );
    let stream = TcpStream::connect(&address).await?;
    let (read, mut write) = stream.into_split();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    write.write_all(request.as_bytes()).await?;
    write.write_all(body).await?;
    write.flush().await?;
    let mut reader = BufReader::new(read);
    crate::transport::http::read_http1_response(&mut reader).await?;
    Ok(())
}

fn query_parameter(path: &str, name: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then(|| value.to_owned())
    })
}

fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        output.push(TABLE[(first >> 2) as usize] as char);
        output.push(TABLE[(((first & 0x03) << 4) | (second >> 4)) as usize] as char);
        output.push(if chunk.len() > 1 {
            TABLE[(((second & 0x0f) << 2) | (third >> 6)) as usize] as char
        } else {
            '='
        });
        output.push(if chunk.len() > 2 {
            TABLE[(third & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    output
}

fn decode_base64(value: &str) -> Result<bytes::Bytes> {
    let mut output = Vec::with_capacity(value.len().saturating_mul(3) / 4);
    for chunk in value.as_bytes().chunks(4) {
        if chunk.len() != 4 {
            return Err(Error::bad_request(
                "go.micro.broker.http",
                "invalid base64 length",
            ));
        }
        let mut values = [0_u8; 4];
        for (index, byte) in chunk.iter().copied().enumerate() {
            values[index] = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'a'..=b'z' => byte - b'a' + 26,
                b'0'..=b'9' => byte - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                b'=' => 0,
                _ => {
                    return Err(Error::bad_request(
                        "go.micro.broker.http",
                        "invalid base64 character",
                    ));
                }
            };
        }
        output.push((values[0] << 2) | (values[1] >> 4));
        if chunk[2] != b'=' {
            output.push((values[1] << 4) | (values[2] >> 2));
        }
        if chunk[3] != b'=' {
            output.push((values[2] << 6) | values[3]);
        }
    }
    Ok(bytes::Bytes::from(output))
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
    use tokio::sync::mpsc;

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
