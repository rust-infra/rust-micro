//! HTTP transport, wire-compatible with `go-micro.dev/v5/transport/http`.
//!
//! Each frame is one HTTP/1.1 request/response pair: the frame header map is
//! copied verbatim into HTTP headers (so `Micro-Id`, `Micro-Endpoint`,
//! `Micro-Error` and user metadata survive), and the frame body is the HTTP body.
//! A connection is reused across frames, which is what `go-micro` expects from a
//! persistent `transport.Socket`.

use std::{net::SocketAddr, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, body::Incoming, client::conn::http1::SendRequest, service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

use super::{Listener, Message, Socket, Transport};
use crate::errors::{Error, Result};

/// HTTP transport.
#[derive(Clone, Debug, Default)]
pub struct HttpTransport;

impl HttpTransport {
    /// Creates the transport.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

fn strip_scheme(address: &str) -> &str {
    address
        .strip_prefix("http://")
        .or_else(|| address.strip_prefix("https://"))
        .unwrap_or(address)
}

#[async_trait]
impl Transport for HttpTransport {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
        let address = super::normalize_address(strip_scheme(address), 8080);
        let origin = format!("http://{address}");

        let stream = TcpStream::connect(&address).await.map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("dial {address}: {err}"))
        })?;
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("handshake {address}: {err}"),
                )
            })?;

        tokio::spawn(async move {
            if let Err(err) = connection.await {
                tracing::debug!(error = %err, "http transport connection closed");
            }
        });

        Ok(Box::new(HttpClientSocket {
            sender,
            origin,
            local: address.clone(),
            remote: address,
            pending: None,
        }))
    }

    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let address = super::normalize_address(strip_scheme(address), 8080);
        let listener = TcpListener::bind(&address).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("listen {address}: {err}"),
            )
        })?;
        let addr = listener.local_addr()?;
        let cancel = CancellationToken::new();
        let (tx, rx) = mpsc::channel::<Box<dyn Socket>>(64);
        let token = cancel.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    accepted = listener.accept() => {
                        let (stream, peer) = match accepted {
                            Ok(pair) => pair,
                            Err(err) => {
                                tracing::warn!(error = %err, "http transport accept failed");
                                continue;
                            }
                        };
                        let (requests_tx, requests_rx) = mpsc::channel::<Pending>(32);
                        let socket = HttpServerSocket {
                            rx: requests_rx,
                            pending: None,
                            local: addr.to_string(),
                            remote: peer.to_string(),
                        };
                        if tx.send(Box::new(socket)).await.is_err() {
                            break;
                        }
                        tokio::spawn(serve_connection(stream, requests_tx));
                    }
                }
            }
        });

        Ok(Box::new(HttpListener { rx, addr, cancel }))
    }

    fn string(&self) -> String {
        "http".to_owned()
    }
}

type Pending = (Message, oneshot::Sender<Message>);

async fn serve_connection(stream: TcpStream, requests: mpsc::Sender<Pending>) {
    let service = service_fn(move |request: Request<Incoming>| {
        let requests = requests.clone();
        async move { handle_request(request, requests).await }
    });

    let io = TokioIo::new(stream);
    if let Err(err) = hyper::server::conn::http1::Builder::new()
        .serve_connection(io, service)
        .await
    {
        tracing::debug!(error = %err, "http transport server connection closed");
    }
}

async fn handle_request(
    request: Request<Incoming>,
    requests: mpsc::Sender<Pending>,
) -> std::result::Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let (parts, body) = request.into_parts();
    let bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            tracing::warn!(error = %err, "http transport failed to read request body");
            Bytes::new()
        }
    };

    let mut message = Message::default();
    for (key, value) in &parts.headers {
        if let Ok(value) = value.to_str() {
            message.header_set(key.as_str(), value);
        }
    }
    message.body = bytes;

    let (reply_tx, reply_rx) = oneshot::channel();
    if requests.send((message, reply_tx)).await.is_err() {
        return Ok(internal_error("transport closed"));
    }

    let reply = reply_rx.await.unwrap_or_default();
    Ok(build_response(reply))
}

fn build_response(reply: Message) -> Response<Full<Bytes>> {
    let mut builder = Response::builder().status(200);
    for (key, value) in &reply.header {
        // Hop-by-hop headers are managed by hyper.
        if key.eq_ignore_ascii_case("content-length")
            || key.eq_ignore_ascii_case("transfer-encoding")
            || key.eq_ignore_ascii_case("connection")
        {
            continue;
        }
        builder = builder.header(key.as_str(), value.as_str());
    }
    builder
        .body(Full::new(reply.body))
        .unwrap_or_else(|_| internal_error("invalid response"))
}

fn internal_error(detail: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(500)
        .body(Full::new(Bytes::from(detail.to_owned())))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

struct HttpClientSocket {
    sender: SendRequest<Full<Bytes>>,
    origin: String,
    local: String,
    remote: String,
    pending: Option<(Message, Incoming)>,
}

impl HttpClientSocket {
    fn build_request(&self, message: &Message) -> Result<Request<Full<Bytes>>> {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/")
            .header("Host", strip_scheme(&self.origin));

        for (key, value) in &message.header {
            if key.eq_ignore_ascii_case("content-length")
                || key.eq_ignore_ascii_case("host")
                || key.eq_ignore_ascii_case("connection")
            {
                continue;
            }
            builder = builder.header(key.as_str(), value.as_str());
        }

        builder
            .body(Full::new(message.body.clone()))
            .map_err(|err| {
                Error::bad_request("go.micro.transport.http", format!("build request: {err}"))
            })
    }
}

#[async_trait]
impl Socket for HttpClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        let request = self.build_request(&message)?;
        let response = self.sender.send_request(request).await.map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("send: {err}"))
        })?;
        let (parts, body) = response.into_parts();
        let mut envelope = Message::default();
        for (key, value) in &parts.headers {
            if let Ok(value) = value.to_str() {
                envelope.header_set(key.as_str(), value);
            }
        }
        self.pending = Some((envelope, body));
        Ok(())
    }

    async fn recv(&mut self) -> Result<Message> {
        let (mut message, body) = self.pending.take().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "recv without send")
        })?;
        let collected = body.collect().await.map_err(|err| {
            Error::internal_server_error("go.micro.transport.http", format!("recv body: {err}"))
        })?;
        message.body = collected.to_bytes();
        Ok(message)
    }

    async fn close(&mut self) -> Result<()> {
        self.pending = None;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct HttpServerSocket {
    rx: mpsc::Receiver<Pending>,
    pending: Option<oneshot::Sender<Message>>,
    local: String,
    remote: String,
}

#[async_trait]
impl Socket for HttpServerSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        let responder = self.pending.take().ok_or_else(|| {
            Error::internal_server_error(
                "go.micro.transport.http",
                "send without a pending request",
            )
        })?;
        responder
            .send(message)
            .map_err(|_| Error::service_unavailable("go.micro.transport.http", "peer went away"))
    }

    async fn recv(&mut self) -> Result<Message> {
        let (message, responder) = self.rx.recv().await.ok_or_else(|| {
            Error::service_unavailable("go.micro.transport.http", "connection closed")
        })?;
        self.pending = Some(responder);
        Ok(message)
    }

    async fn close(&mut self) -> Result<()> {
        self.pending = None;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct HttpListener {
    rx: mpsc::Receiver<Box<dyn Socket>>,
    addr: SocketAddr,
    cancel: CancellationToken,
}

#[async_trait]
impl Listener for HttpListener {
    async fn accept(&mut self) -> Result<Box<dyn Socket>> {
        self.rx
            .recv()
            .await
            .ok_or_else(|| Error::service_unavailable("go.micro.transport.http", "listener closed"))
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    async fn close(&mut self) -> Result<()> {
        self.cancel.cancel();
        Ok(())
    }
}

/// Shared transport handle.
pub type SharedHttpTransport = Arc<HttpTransport>;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires loopback TCP, which the agent sandbox blocks; run with `cargo test -- --ignored`"]
    async fn frames_roundtrip_over_http() {
        let transport = HttpTransport::new();
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let addr = listener.addr().to_string();

        let client = tokio::spawn(async move {
            let mut socket = transport.dial(&addr).await.expect("dial");
            let mut frame = Message::default();
            frame.header_set("Micro-Endpoint", "Greeter.Hello");
            frame.body = Bytes::from_static(b"ping");
            socket.send(frame).await.expect("send");
            socket.recv().await.expect("recv")
        });

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"ping"));
        assert_eq!(frame.header_get("Micro-Endpoint"), Some("Greeter.Hello"));

        let mut reply = Message::default();
        reply.header_set("Micro-Id", "9");
        reply.body = Bytes::from_static(b"pong");
        server_socket.send(reply).await.expect("server send");

        let response = client.await.expect("join");
        assert_eq!(response.body, Bytes::from_static(b"pong"));
    }
}
