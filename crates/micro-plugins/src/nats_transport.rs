//! NATS subject-based transport compatible with `go-micro.dev/v5/transport/nats`.

use std::{
    collections::HashMap,
    future::Future,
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

use crate::{
    backoff::Backoff,
    nats_connection::{CONNECT_TIMEOUT, ClientReuse, NatsConnection, NatsDriver},
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// NATS transport using request/reply subjects and per-client inboxes.
#[derive(Clone, Debug)]
pub struct NatsTransport {
    connection: NatsConnection,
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
            connection: NatsConnection::new(
                NatsDriver::Transport,
                ClientReuse::PerOperation,
                [addresses.into()],
            ),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Requires TLS using the supplied certificate and trust settings.
    #[must_use]
    pub fn with_tls(mut self, tls: TlsOptions) -> Self {
        self.connection.set_tls(tls);
        self
    }

    /// TLS settings, when enabled.
    #[must_use]
    pub fn tls(&self) -> Option<&TlsOptions> {
        self.connection.tls()
    }

    /// Sets the send and receive timeout. A zero duration disables it.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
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

async fn subscribe_on(client: &Client, subject: &str) -> Result<Subscriber> {
    let subscribe = async {
        let subscriber = client
            .subscribe(subject.to_owned())
            .await
            .map_err(|err| transport_error("subscribe", err))?;
        client
            .flush()
            .await
            .map_err(|err| transport_error("flush subscription", err))?;
        Ok(subscriber)
    };
    match tokio::time::timeout(CONNECT_TIMEOUT, subscribe).await {
        Ok(result) => result,
        Err(_) => Err(timeout_error()),
    }
}

async fn subscribe_with_flush(
    connection: &NatsConnection,
    subject: &str,
) -> Result<(Subscriber, u64)> {
    let (client, generation) = connection.client_with_generation().await?;
    match subscribe_on(&client, subject).await {
        Ok(subscriber) => Ok((subscriber, generation)),
        Err(err) => {
            connection.invalidate(generation).await;
            Err(err)
        }
    }
}

async fn open_connection_subscription(
    connection: NatsConnection,
    subject: impl FnOnce(&Client) -> Result<String>,
) -> Result<SubscriptionSession> {
    let (client, generation) = connection.client_with_generation().await?;
    let subject = subject(&client)?;
    match subscribe_on(&client, &subject).await {
        Ok(subscriber) => Ok(SubscriptionSession::new(
            connection, subject, subscriber, generation,
        )),
        Err(err) => {
            connection.invalidate(generation).await;
            Err(err)
        }
    }
}

async fn with_timeout<F, T>(timeout: Duration, future: F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    if timeout.is_zero() {
        future.await
    } else {
        tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| timeout_error())?
    }
}

async fn publish_and_flush(
    client: &Client,
    timeout: Duration,
    publish: impl Future<Output = Result<()>>,
) -> Result<()> {
    let exchange = async {
        publish.await?;
        client
            .flush()
            .await
            .map_err(|err| transport_error("flush publish", err))
    };
    with_timeout(timeout, exchange).await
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
        let session =
            open_connection_subscription(
                self.connection.session(),
                |client| Ok(client.new_inbox()),
            )
            .await?;
        Ok(Box::new(NatsClientSocket {
            session,
            subject: address.to_owned(),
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
        let session = open_connection_subscription(self.connection.session(), |client| {
            resolve_listen_subject(client, address)
        })
        .await?;
        Ok(Box::new(NatsListener {
            session,
            sockets: Arc::new(Mutex::new(HashMap::new())),
            timeout: self.timeout,
        }))
    }

    fn string(&self) -> String {
        "nats".to_owned()
    }
}

type SocketSenders = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<NatsMessage>>>>;

struct SubscriptionSession {
    connection: NatsConnection,
    subject: String,
    subscriber: Mutex<Option<Subscriber>>,
    generation: u64,
}

impl SubscriptionSession {
    fn new(
        connection: NatsConnection,
        subject: String,
        subscriber: Subscriber,
        generation: u64,
    ) -> Self {
        Self {
            connection,
            subject,
            subscriber: Mutex::new(Some(subscriber)),
            generation,
        }
    }

    async fn resubscribe(&mut self) -> Result<()> {
        self.connection.invalidate(self.generation).await;
        let mut backoff = Backoff::new();
        loop {
            match subscribe_with_flush(&self.connection, &self.subject).await {
                Ok((subscriber, generation)) => {
                    *self.subscriber.lock().await = Some(subscriber);
                    self.generation = generation;
                    tracing::info!(
                        subject = %self.subject,
                        "nats transport subscription resubscribed"
                    );
                    return Ok(());
                }
                Err(err) => {
                    tracing::warn!(
                        subject = %self.subject,
                        error = %err.detail,
                        "nats transport subscription resubscribe failed; retrying"
                    );
                    tokio::time::sleep(backoff.next_delay()).await;
                }
            }
        }
    }

    async fn next(&mut self, action: &str, closed_detail: &str) -> Result<NatsMessage> {
        loop {
            enum Step {
                Message(NatsMessage),
                StreamEnded,
                Stale,
                Closed,
            }
            let step = {
                let mut subscriber = self.subscriber.lock().await;
                match subscriber.as_mut() {
                    None => Step::Closed,
                    Some(_) if self.connection.cached_generation() != Some(self.generation) => {
                        Step::Stale
                    }
                    Some(subscriber) => match subscriber.next().await {
                        Some(message) => Step::Message(message),
                        None => Step::StreamEnded,
                    },
                }
            };
            match step {
                Step::Closed => return Err(transport_error(action, closed_detail)),
                Step::Stale => {
                    tracing::warn!(
                        subject = %self.subject,
                        "nats transport subscription client changed; resubscribing"
                    );
                    self.resubscribe().await?;
                }
                Step::StreamEnded => {
                    tracing::warn!(
                        subject = %self.subject,
                        "nats transport subscription stream ended; resubscribing"
                    );
                    self.resubscribe().await?;
                }
                Step::Message(message) => return Ok(message),
            }
        }
    }

    async fn close(&mut self) {
        self.subscriber.lock().await.take();
        self.connection.disconnect().await;
    }
}

struct NatsListener {
    session: SubscriptionSession,
    sockets: SocketSenders,
    timeout: Duration,
}

#[async_trait]
impl Listener for NatsListener {
    async fn accept(&mut self) -> Result<Box<dyn Socket>> {
        loop {
            let message = self.session.next("accept", "listener closed").await?;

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
                connection: self.session.connection.clone(),
                subject: self.session.subject.clone(),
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
        self.session.subject.clone()
    }

    fn socket_addr(&self) -> Option<SocketAddr> {
        None
    }

    async fn close(&mut self) -> Result<()> {
        self.sockets.lock().await.clear();
        self.session.close().await;
        Ok(())
    }
}

struct NatsClientSocket {
    session: SubscriptionSession,
    subject: String,
    timeout: Duration,
    closed: bool,
}

impl NatsClientSocket {
    async fn recv_inner(&mut self) -> Result<Message> {
        let message = self.session.next("receive", "socket closed").await?;
        decode(&message.payload)
    }
}

#[async_trait]
impl Socket for NatsClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if self.closed {
            return Err(transport_error("send", "socket closed"));
        }
        let payload = encode(message)?;
        let (client, generation) = self.session.connection.client_with_generation().await?;
        let subject = self.subject.clone();
        let inbox = self.session.subject.clone();
        let result = publish_and_flush(&client, self.timeout, async {
            client
                .publish_with_reply(subject, inbox, payload)
                .await
                .map_err(|err| transport_error("publish", err))
        })
        .await;
        match result {
            Ok(()) => Ok(()),
            Err(err) => {
                self.session.connection.invalidate(generation).await;
                Err(err)
            }
        }
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.closed {
            return Err(transport_error("receive", "socket closed"));
        }
        let timeout = self.timeout;
        with_timeout(timeout, self.recv_inner()).await
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        self.session.close().await;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.session.subject.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.subject.clone())
    }
}

struct NatsServerSocket {
    connection: NatsConnection,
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
        let (client, generation) = self.connection.client_with_generation().await?;
        let remote = self.remote.clone();
        let result = publish_and_flush(&client, self.timeout, async {
            client
                .publish(remote, payload)
                .await
                .map_err(|err| transport_error("publish", err))
        })
        .await;
        match result {
            Ok(()) => Ok(()),
            Err(err) => {
                self.connection.invalidate(generation).await;
                Err(err)
            }
        }
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.closed {
            return Err(transport_error("receive", "socket closed"));
        }
        let timeout = self.timeout;
        let mut incoming = self.incoming.lock().await;
        let message = with_timeout(timeout, async {
            incoming
                .recv()
                .await
                .ok_or_else(|| transport_error("receive", "inbox closed"))
        })
        .await?;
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

    fn test_nats_url() -> Option<String> {
        crate::nats_connection::test_nats_url()
    }

    #[tokio::test]
    async fn listener_resubscribes_after_stream_ends() {
        let Some(url) = test_nats_url() else {
            return;
        };
        let base = NatsConnection::new(
            NatsDriver::Transport,
            ClientReuse::PerOperation,
            [url.clone()],
        );
        let server_connection = base.session();
        let subject = micro_core::util::unique_id("unit-nats-listener");
        let client = server_connection.client().await.expect("client");
        let (subscriber, generation) = subscribe_with_flush(&server_connection, &subject)
            .await
            .expect("subscribe");
        let mut listener = NatsListener {
            session: SubscriptionSession::new(
                server_connection.clone(),
                subject.clone(),
                subscriber,
                generation,
            ),
            sockets: Arc::new(Mutex::new(HashMap::new())),
            timeout: Duration::from_secs(5),
        };
        let client_transport = NatsTransport::new(url);
        let mut socket = client_transport.dial(&subject).await.expect("dial");
        socket
            .send(Message {
                body: Bytes::from_static(b"before"),
                ..Message::default()
            })
            .await
            .expect("send before");
        let mut server = listener.accept().await.expect("accept before");
        let received = server.recv().await.expect("recv before");
        assert_eq!(received.body, "before");
        server.close().await.expect("close server");

        client.drain().await.expect("drain");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let sender = tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let _ = socket
                    .send(Message {
                        body: Bytes::from_static(b"after"),
                        ..Message::default()
                    })
                    .await;
                if tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        let mut recovered = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("listener did not resubscribe")
            .expect("accept after");
        let received = recovered.recv().await.expect("recv after");
        assert_eq!(received.body, "after");
        sender.abort();
    }

    #[tokio::test]
    async fn socket_resubscribes_after_stream_ends() {
        let Some(url) = test_nats_url() else {
            return;
        };
        let base = NatsConnection::new(
            NatsDriver::Transport,
            ClientReuse::PerOperation,
            [url.clone()],
        );
        let client_connection = base.session();
        let subject = micro_core::util::unique_id("unit-nats-socket");
        let server_transport = NatsTransport::new(url);
        let mut listener = server_transport.listen(&subject).await.expect("listen");
        let server_task = tokio::spawn(async move {
            loop {
                let Ok(mut server) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    if let Ok(message) = server.recv().await {
                        let _ = server.send(message).await;
                    }
                });
            }
        });
        let client = client_connection.client().await.expect("client");
        let inbox = client.new_inbox();
        let (subscriber, generation) = subscribe_with_flush(&client_connection, &inbox)
            .await
            .expect("subscribe");
        let mut socket = NatsClientSocket {
            session: SubscriptionSession::new(
                client_connection.clone(),
                inbox.clone(),
                subscriber,
                generation,
            ),
            subject,
            timeout: Duration::from_secs(1),
            closed: false,
        };
        socket
            .send(Message {
                body: Bytes::from_static(b"before"),
                ..Message::default()
            })
            .await
            .expect("send before");
        let before = tokio::time::timeout(Duration::from_secs(5), socket.recv())
            .await
            .expect("recv before timeout")
            .expect("recv before");
        assert_eq!(before.body, "before");

        client.drain().await.expect("drain");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut recovered = false;
        while tokio::time::Instant::now() < deadline {
            let _ = socket
                .send(Message {
                    body: Bytes::from_static(b"after"),
                    ..Message::default()
                })
                .await;
            if let Ok(message) = socket.recv().await
                && message.body == "after"
            {
                recovered = true;
                break;
            }
        }
        assert!(recovered, "nats transport socket did not recover");
        server_task.abort();
    }
}
