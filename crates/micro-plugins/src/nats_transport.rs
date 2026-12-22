//! NATS subject-based transport compatible with `go-micro.dev/v5/transport/nats`.

use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use async_nats::{Client, Message as NatsMessage, Subscriber};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt as _;
use micro_core::{
    broker::Message as BrokerMessage,
    errors::{Error, Result},
    transport::{Listener, Message, Socket, TlsOptions, Transport},
};
use tokio::sync::{Mutex, mpsc};

const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// NATS transport using request/reply subjects and per-client inboxes.
#[derive(Clone, Debug)]
pub struct NatsTransport {
    addresses: Vec<String>,
    tls: Option<Arc<TlsOptions>>,
    timeout: Duration,
}

impl NatsTransport {
    /// Creates a transport for one or more comma-separated NATS server URLs.
    ///
    /// Missing schemes default to `nats://`; an empty address uses
    /// `nats://127.0.0.1:4222`.
    #[must_use]
    pub fn new(addresses: impl Into<String>) -> Self {
        Self {
            addresses: normalize_addresses(&addresses.into()),
            tls: None,
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Requires TLS using the supplied certificate and trust settings.
    #[must_use]
    pub fn with_tls(mut self, tls: TlsOptions) -> Self {
        self.tls = Some(Arc::new(tls));
        self
    }

    /// Sets the send and receive timeout. A zero duration disables it.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    async fn connect(&self) -> Result<Client> {
        let mut options = async_nats::ConnectOptions::new().connection_timeout(CONNECT_TIMEOUT);
        if let Some(tls) = &self.tls {
            options = options
                .require_tls(true)
                .tls_client_config(micro_core::transport::tls::client_config(tls)?);
        }
        options
            .connect(&self.addresses)
            .await
            .map_err(|err| transport_error("connect", err))
    }
}

fn normalize_addresses(addresses: &str) -> Vec<String> {
    let addresses: Vec<_> = addresses
        .split(',')
        .map(str::trim)
        .filter(|address| !address.is_empty())
        .map(|address| {
            if address.starts_with("nats://") || address.starts_with("tls://") {
                address.to_owned()
            } else {
                format!("nats://{address}")
            }
        })
        .collect();
    if addresses.is_empty() {
        vec![DEFAULT_NATS_URL.to_owned()]
    } else {
        addresses
    }
}

fn transport_error(action: &str, error: impl std::fmt::Display) -> Error {
    Error::service_unavailable("go.micro.transport.nats", format!("{action}: {error}"))
}

fn timeout_error() -> Error {
    Error::timeout("go.micro.transport.nats", "deadline exceeded")
}

fn encode(message: Message) -> Result<Bytes> {
    let envelope = BrokerMessage {
        header: message.header,
        body: message.body,
    };
    micro_core::broker::wire::encode(&envelope).map(Bytes::from)
}

fn decode(payload: &[u8]) -> Result<Message> {
    let message = micro_core::broker::wire::decode(payload)
        .map_err(|err| Error::bad_request("go.micro.transport.nats", err.detail))?;
    Ok(Message {
        header: message.header,
        body: message.body,
    })
}

fn resolve_listen_subject(client: &Client, address: &str) -> Result<String> {
    if address == ":0" {
        return Ok(client.new_inbox());
    }
    if address.is_empty() || address.chars().any(char::is_whitespace) {
        return Err(Error::bad_request(
            "go.micro.transport.nats",
            "NATS listen subject must not be empty or contain whitespace",
        ));
    }
    Ok(address.to_owned())
}

fn validate_subject(action: &str, subject: &str) -> Result<()> {
    if subject.is_empty() || subject.chars().any(char::is_whitespace) {
        return Err(Error::bad_request(
            "go.micro.transport.nats",
            format!("{action} subject must not be empty or contain whitespace"),
        ));
    }
    Ok(())
}

#[async_trait]
impl Transport for NatsTransport {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    #[tracing::instrument(
        name = "transport.nats.dial",
        skip(self),
        fields(remote.address = %address),
        err
    )]
    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
        validate_subject("dial", address)?;
        let client = self.connect().await?;
        let inbox = client.new_inbox();
        let subscriber = client
            .subscribe(inbox.clone())
            .await
            .map_err(|err| transport_error("subscribe inbox", err))?;
        client
            .flush()
            .await
            .map_err(|err| transport_error("flush inbox subscription", err))?;
        Ok(Box::new(NatsClientSocket {
            client,
            subject: address.to_owned(),
            inbox: inbox.clone(),
            subscriber: Mutex::new(Some(subscriber)),
            timeout: self.timeout,
            closed: false,
        }))
    }

    #[tracing::instrument(
        name = "transport.nats.listen",
        skip(self),
        fields(local.address = %address),
        err
    )]
    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let client = self.connect().await?;
        let subject = resolve_listen_subject(&client, address)?;
        let subscriber = client
            .subscribe(subject.clone())
            .await
            .map_err(|err| Error::bad_request("go.micro.transport.nats", err.to_string()))?;
        client
            .flush()
            .await
            .map_err(|err| transport_error("flush listener subscription", err))?;
        Ok(Box::new(NatsListener {
            client,
            subject,
            subscriber: Mutex::new(Some(subscriber)),
            sockets: Arc::new(Mutex::new(HashMap::new())),
            timeout: self.timeout,
        }))
    }

    fn string(&self) -> String {
        "nats".to_owned()
    }
}

type SocketSenders = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<NatsMessage>>>>;

struct NatsListener {
    client: Client,
    subject: String,
    subscriber: Mutex<Option<Subscriber>>,
    sockets: SocketSenders,
    timeout: Duration,
}

#[async_trait]
impl Listener for NatsListener {
    async fn accept(&mut self) -> Result<Box<dyn Socket>> {
        loop {
            let message = {
                let mut subscriber = self.subscriber.lock().await;
                let Some(subscriber) = subscriber.as_mut() else {
                    return Err(transport_error("accept", "listener closed"));
                };
                subscriber
                    .next()
                    .await
                    .ok_or_else(|| transport_error("accept", "subscription closed"))?
            };

            let Some(reply) = message.reply.as_ref() else {
                tracing::warn!(subject = %message.subject, "nats transport request has no reply inbox");
                continue;
            };
            let remote = reply.to_string();
            let mut sockets = self.sockets.lock().await;
            let message = if let Some(sender) = sockets.get(&remote).cloned() {
                match sender.send(message) {
                    Ok(()) => continue,
                    Err(error) => {
                        sockets.remove(&remote);
                        error.0
                    }
                }
            } else {
                message
            };

            let (sender, receiver) = mpsc::unbounded_channel();
            let _ = sender.send(message);
            sockets.insert(remote.clone(), sender);
            drop(sockets);
            return Ok(Box::new(NatsServerSocket {
                client: self.client.clone(),
                subject: self.subject.clone(),
                remote,
                incoming: Mutex::new(receiver),
                sockets: Arc::clone(&self.sockets),
                timeout: self.timeout,
                closed: false,
            }));
        }
    }

    fn addr(&self) -> SocketAddr {
        SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0)
    }

    fn address(&self) -> String {
        self.subject.clone()
    }

    fn socket_addr(&self) -> Option<SocketAddr> {
        None
    }

    async fn close(&mut self) -> Result<()> {
        self.subscriber.lock().await.take();
        self.sockets.lock().await.clear();
        Ok(())
    }
}

struct NatsClientSocket {
    client: Client,
    subject: String,
    inbox: String,
    subscriber: Mutex<Option<Subscriber>>,
    timeout: Duration,
    closed: bool,
}

#[async_trait]
impl Socket for NatsClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if self.closed {
            return Err(transport_error("send", "socket closed"));
        }
        let payload = encode(message)?;
        let client = self.client.clone();
        let subject = self.subject.clone();
        let inbox = self.inbox.clone();
        let publish = async move {
            client
                .publish_with_reply(subject, inbox, payload)
                .await
                .map_err(|err| transport_error("publish", err))?;
            client
                .flush()
                .await
                .map_err(|err| transport_error("flush publish", err))
        };
        if self.timeout.is_zero() {
            publish.await
        } else {
            tokio::time::timeout(self.timeout, publish)
                .await
                .map_err(|_| timeout_error())?
        }
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.closed {
            return Err(transport_error("receive", "socket closed"));
        }
        let mut subscriber = self.subscriber.lock().await;
        let subscriber = subscriber
            .as_mut()
            .ok_or_else(|| transport_error("receive", "socket closed"))?;
        let message = if self.timeout.is_zero() {
            subscriber.next().await
        } else {
            tokio::time::timeout(self.timeout, subscriber.next())
                .await
                .map_err(|_| timeout_error())?
        }
        .ok_or_else(|| transport_error("receive", "subscription closed"))?;
        decode(&message.payload)
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        self.subscriber.lock().await.take();
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.inbox.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.subject.clone())
    }
}

struct NatsServerSocket {
    client: Client,
    subject: String,
    remote: String,
    incoming: Mutex<mpsc::UnboundedReceiver<NatsMessage>>,
    sockets: SocketSenders,
    timeout: Duration,
    closed: bool,
}

#[async_trait]
impl Socket for NatsServerSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if self.closed {
            return Err(transport_error("send", "socket closed"));
        }
        let payload = encode(message)?;
        let client = self.client.clone();
        let remote = self.remote.clone();
        let publish = async move {
            client
                .publish(remote, payload)
                .await
                .map_err(|err| transport_error("publish", err))?;
            client
                .flush()
                .await
                .map_err(|err| transport_error("flush publish", err))
        };
        if self.timeout.is_zero() {
            publish.await
        } else {
            tokio::time::timeout(self.timeout, publish)
                .await
                .map_err(|_| timeout_error())?
        }
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.closed {
            return Err(transport_error("receive", "socket closed"));
        }
        let mut incoming = self.incoming.lock().await;
        let message = if self.timeout.is_zero() {
            incoming.recv().await
        } else {
            tokio::time::timeout(self.timeout, incoming.recv())
                .await
                .map_err(|_| timeout_error())?
        }
        .ok_or_else(|| transport_error("receive", "inbox closed"))?;
        decode(&message.payload)
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        self.incoming.lock().await.close();
        self.sockets.lock().await.remove(&self.remote);
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.subject.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_server_addresses_like_go() {
        assert_eq!(normalize_addresses(""), [DEFAULT_NATS_URL]);
        assert_eq!(
            normalize_addresses("127.0.0.1:4222, nats://nats:4222"),
            ["nats://127.0.0.1:4222", "nats://nats:4222"]
        );
    }

    #[test]
    fn transport_frames_use_the_go_json_envelope() {
        let mut message = Message {
            body: Bytes::from_static(b"hello"),
            ..Message::default()
        };
        message.header_set("X-Test", "value");

        let encoded = encode(message.clone()).expect("encode");
        let decoded = decode(&encoded).expect("decode");
        assert_eq!(decoded, message);
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json");
        assert_eq!(json["Header"]["X-Test"], "value");
        assert_eq!(json["Body"], "aGVsbG8=");
    }
}
