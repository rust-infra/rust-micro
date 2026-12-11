//! In-process transport.
//!
//! Two tasks in the same process (or the same test) talk through an in-memory
//! listener registry. This is the default for unit tests and `memory` plugin
//! selection via `MICRO_TRANSPORT=memory`.

use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::{net::TcpListener, sync::mpsc};

use super::{Listener, Message, Socket, Transport};
use crate::errors::{Error, Result};

type Inbox = mpsc::Sender<Box<dyn Socket>>;

/// In-process transport.
#[derive(Clone, Debug, Default)]
pub struct MemoryTransport {
    listeners: Arc<Mutex<HashMap<String, Inbox>>>,
}

impl MemoryTransport {
    /// Creates an empty transport.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// Asks the kernel for a free port, then releases it.
async fn ephemeral_addr() -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    drop(listener);
    Ok(addr)
}

#[async_trait]
impl Transport for MemoryTransport {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
        let key = super::normalize_address(address, 8080);
        let inbox = {
            let listeners = self.listeners.lock();
            listeners.get(&key).cloned()
        };
        let inbox = inbox.ok_or_else(|| {
            Error::not_found("go.micro.transport.memory", format!("no listener on {key}"))
        })?;

        let (client_tx, server_rx) = mpsc::channel::<Message>(32);
        let (server_tx, client_rx) = mpsc::channel::<Message>(32);

        let server_socket = MemorySocket {
            tx: server_tx,
            rx: tokio::sync::Mutex::new(server_rx),
            local: key.clone(),
            remote: "memory".to_owned(),
        };

        inbox.send(Box::new(server_socket)).await.map_err(|_| {
            Error::service_unavailable("go.micro.transport.memory", "listener closed")
        })?;

        Ok(Box::new(MemorySocket {
            tx: client_tx,
            rx: tokio::sync::Mutex::new(client_rx),
            local: "memory".to_owned(),
            remote: key,
        }))
    }

    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let key = super::normalize_address(address, 8080);
        let addr: SocketAddr = if key.ends_with(":0") {
            ephemeral_addr().await?
        } else {
            key.parse::<SocketAddr>().map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.memory",
                    format!("bad address {key}: {err}"),
                )
            })?
        };
        let key = addr.to_string();

        let (tx, rx) = mpsc::channel::<Box<dyn Socket>>(64);
        self.listeners.lock().insert(key.clone(), tx);

        Ok(Box::new(MemoryListener {
            rx,
            addr,
            key,
            listeners: Arc::clone(&self.listeners),
        }))
    }

    fn string(&self) -> String {
        "memory".to_owned()
    }
}

struct MemorySocket {
    tx: mpsc::Sender<Message>,
    rx: tokio::sync::Mutex<mpsc::Receiver<Message>>,
    local: String,
    remote: String,
}

#[async_trait]
impl Socket for MemorySocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        self.tx
            .send(message)
            .await
            .map_err(|_| Error::service_unavailable("go.micro.transport.memory", "socket closed"))
    }

    async fn recv(&mut self) -> Result<Message> {
        let mut rx = self.rx.lock().await;
        rx.recv()
            .await
            .ok_or_else(|| Error::service_unavailable("go.micro.transport.memory", "socket closed"))
    }

    async fn close(&mut self) -> Result<()> {
        // Dropping the sender is the close signal; keep a replacement sender so
        // that `close` is idempotent and never leaves a dangling closed channel.
        let (tx, _rx) = mpsc::channel(1);
        self.tx = tx;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct MemoryListener {
    rx: mpsc::Receiver<Box<dyn Socket>>,
    addr: SocketAddr,
    key: String,
    listeners: Arc<Mutex<HashMap<String, Inbox>>>,
}

#[async_trait]
impl Listener for MemoryListener {
    async fn accept(&mut self) -> Result<Box<dyn Socket>> {
        self.rx.recv().await.ok_or_else(|| {
            Error::service_unavailable("go.micro.transport.memory", "listener closed")
        })
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    async fn close(&mut self) -> Result<()> {
        self.listeners.lock().remove(&self.key);
        Ok(())
    }
}

/// Frames are opaque to the transport layer.
#[must_use]
pub fn empty_frame() -> Message {
    Message {
        header: std::collections::BTreeMap::new(),
        body: Bytes::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dial_and_accept_roundtrip() {
        let transport = MemoryTransport::new();
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let addr = listener.addr().to_string();

        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = transport.dial(&addr).await.expect("dial");
                let mut frame = Message::default();
                frame.header_set("Micro-Id", "1");
                frame.body = Bytes::from_static(b"ping");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"ping"));
        assert_eq!(frame.header_get("Micro-Id"), Some("1"));

        let mut reply = Message::default();
        reply.body = Bytes::from_static(b"pong");
        server_socket.send(reply).await.expect("server send");

        let response = client.await.expect("join");
        assert_eq!(response.body, Bytes::from_static(b"pong"));
    }
}
