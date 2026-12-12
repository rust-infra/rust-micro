//! HTTP transport compatible with `go-micro.dev/v5/transport/http`.
//!
//! The listener accepts HTTP/1.1 and cleartext HTTP/2. Each transport frame maps
//! to one HTTP/1.1 request/response pair. H2C defaults to go-micro's raw DATA
//! chunk convention; `HttpVersion::H2cFramed` adds length-prefixed frames for
//! Rust peers and the test adapter, including empty messages and structured EOS.

use std::{collections::BTreeMap, net::SocketAddr, str::FromStr, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use h2::{
    RecvStream, SendStream,
    client::{self, SendRequest},
    server::{self, SendResponse},
};
use http::{HeaderMap, Request, Response, StatusCode};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

use super::{Listener, Message, Socket, Transport};
use crate::errors::{Error, Result};

const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const MAX_HEADER_LINE: usize = 64 * 1024;
const MAX_HEADERS: usize = 256;
const MAX_BODY: usize = 64 * 1024 * 1024;

/// Outbound HTTP protocol selected by the transport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HttpVersion {
    /// Persistent HTTP/1.1 request/response frames.
    #[default]
    Http1,
    /// Cleartext HTTP/2 with prior knowledge.
    H2c,
    /// Cleartext HTTP/2 with length-prefixed message frames.
    H2cFramed,
}

impl FromStr for HttpVersion {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_ascii_lowercase().as_str() {
            "http1" | "http/1.1" | "h1" => Ok(Self::Http1),
            "h2" | "h2c" | "http2" | "http/2" => Ok(Self::H2c),
            "h2c-framed" | "h2-framed" => Ok(Self::H2cFramed),
            _ => Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unknown HTTP version {value}"),
            )),
        }
    }
}

/// HTTP transport. The listener accepts both versions; `version` controls dials.
#[derive(Clone, Debug, Default)]
pub struct HttpTransport {
    version: HttpVersion,
}

impl HttpTransport {
    /// Creates an HTTP/1.1 transport.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a transport with an explicit outbound version.
    #[must_use]
    pub fn with_version(version: HttpVersion) -> Self {
        Self { version }
    }

    /// Outbound protocol.
    #[must_use]
    pub fn version(&self) -> HttpVersion {
        self.version
    }
}

fn strip_scheme(address: &str) -> &str {
    address
        .strip_prefix("http://")
        .or_else(|| address.strip_prefix("https://"))
        .or_else(|| address.strip_prefix("h2c://"))
        .unwrap_or(address)
}

#[async_trait]
impl Transport for HttpTransport {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
        let address = super::normalize_address(strip_scheme(address), 8080);
        let stream = TcpStream::connect(&address).await.map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("dial {address}: {err}"))
        })?;
        match self.version {
            HttpVersion::Http1 => Ok(Box::new(Http1ClientSocket::new(stream).await?)),
            HttpVersion::H2c => Ok(Box::new(
                Http2ClientSocket::new(stream, address, false).await?,
            )),
            HttpVersion::H2cFramed => Ok(Box::new(
                Http2ClientSocket::new(stream, address, true).await?,
            )),
        }
    }

    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let address = super::normalize_address(strip_scheme(address), 8080);
        let listener = TcpListener::bind(&address).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("listen {address}: {err}"),
            )
        })?;
        let bound = listener.local_addr()?;
        let cancel = CancellationToken::new();
        let (tx, rx) = mpsc::channel::<Box<dyn Socket>>(64);
        let token = cancel.clone();

        tokio::spawn(tracing::Instrument::instrument(
            async move {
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
                            let tx = tx.clone();
                            let local = bound.to_string();
                            tokio::spawn(tracing::Instrument::instrument(async move {
                                let protocol = detect_protocol(&stream).await;
                                match protocol {
                                    Ok(HttpVersion::Http1) => {
                                        if let Err(err) =
                                            send_http1_socket(stream, local, peer.to_string(), tx).await
                                        {
                                            tracing::debug!(error = %err, "http/1.1 handshake failed");
                                        }
                                    }
                                    Ok(HttpVersion::H2c | HttpVersion::H2cFramed) => {
                                        if let Err(err) =
                                            accept_h2c(stream, local, peer.to_string(), tx).await
                                        {
                                            tracing::debug!(error = %err, "h2c handshake failed");
                                        }
                                    }
                                    Err(err) => {
                                        tracing::debug!(error = %err, "HTTP protocol detection failed");
                                    }
                                }
                            }, tracing::Span::current()));
                        }
                    }
                }
            },
            tracing::Span::current(),
        ));

        Ok(Box::new(HttpListener {
            rx,
            addr: bound,
            cancel,
        }))
    }

    fn string(&self) -> String {
        "http".to_owned()
    }
}

async fn detect_protocol(stream: &TcpStream) -> Result<HttpVersion> {
    let mut probe = [0_u8; 24];
    let mut buffered = 0_usize;
    loop {
        let read = stream.peek(&mut probe).await?;
        if read == 0 {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "connection closed before HTTP preface",
            ));
        }
        if !H2_PREFACE.starts_with(&probe[..read]) {
            return Ok(HttpVersion::Http1);
        }
        if read == H2_PREFACE.len() {
            return Ok(HttpVersion::H2c);
        }
        if read == buffered {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        buffered = read;
    }
}

async fn send_http1_socket(
    stream: TcpStream,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> Result<()> {
    tx.send(Box::new(Http1ServerSocket::new(stream, local, remote)))
        .await
        .map_err(|_| {
            Error::service_unavailable("go.micro.transport.http", "listener receiver closed")
        })
}

async fn accept_h2c(
    stream: TcpStream,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> Result<()> {
    let mut connection = server::handshake(stream).await.map_err(|err| {
        Error::service_unavailable("go.micro.transport.http", format!("h2 handshake: {err}"))
    })?;

    while let Some(accepted) = connection.accept().await {
        let (request, respond) = accepted.map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("h2 accept: {err}"))
        })?;
        let (parts, recv) = request.into_parts();
        let socket = Http2ServerSocket::new(
            header_map_to_message(&parts.headers),
            recv,
            respond,
            local.clone(),
            remote.clone(),
        );
        if tx.send(Box::new(socket)).await.is_err() {
            break;
        }
    }
    Ok(())
}

fn header_map_to_message(headers: &HeaderMap) -> Message {
    let mut message = Message::default();
    for (key, value) in headers {
        if let Ok(value) = value.to_str() {
            message.header_set(key.as_str(), value);
        }
    }
    message
}

fn build_h2_request(address: &str, message: &Message, framed: bool) -> Result<Request<()>> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{address}/"));
    if framed {
        builder = builder.header("Micro-H2-Framing", "length");
    }
    for (key, value) in &message.header {
        if is_transport_managed_header(key) {
            continue;
        }
        builder = builder.header(key.as_str(), value.as_str());
    }
    builder.body(()).map_err(|err| {
        Error::bad_request(
            "go.micro.transport.http",
            format!("build h2 request: {err}"),
        )
    })
}

fn build_h2_response(message: &Message, framed: bool) -> Result<Response<()>> {
    let mut builder = Response::builder().status(StatusCode::OK);
    if framed {
        builder = builder.header("Micro-H2-Framing", "length");
    }
    for (key, value) in &message.header {
        if is_transport_managed_header(key) {
            continue;
        }
        builder = builder.header(key.as_str(), value.as_str());
    }
    builder.body(()).map_err(|err| {
        Error::internal_server_error(
            "go.micro.transport.http",
            format!("build h2 response: {err}"),
        )
    })
}

fn is_transport_managed_header(key: &str) -> bool {
    key.eq_ignore_ascii_case("content-length")
        || key.eq_ignore_ascii_case("host")
        || key.eq_ignore_ascii_case("connection")
        || key.eq_ignore_ascii_case("transfer-encoding")
}

struct Http1ClientSocket {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    local: String,
    remote: String,
}

impl Http1ClientSocket {
    async fn new(stream: TcpStream) -> Result<Self> {
        let local = stream.local_addr()?.to_string();
        let remote = stream.peer_addr()?.to_string();
        let (read, write) = stream.into_split();
        Ok(Self {
            reader: BufReader::new(read),
            writer: write,
            local,
            remote,
        })
    }
}

#[async_trait]
impl Socket for Http1ClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        write_http1_request(&mut self.writer, &self.remote, &message).await
    }

    async fn recv(&mut self) -> Result<Message> {
        read_http1_response(&mut self.reader).await
    }

    async fn close(&mut self) -> Result<()> {
        let _ = self.writer.shutdown().await;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct Http1ServerSocket {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    local: String,
    remote: String,
}

impl Http1ServerSocket {
    fn new(stream: TcpStream, local: String, remote: String) -> Self {
        let (read, write) = stream.into_split();
        Self {
            reader: BufReader::new(read),
            writer: write,
            local,
            remote,
        }
    }
}

#[async_trait]
impl Socket for Http1ServerSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        write_http1_response(&mut self.writer, &message).await
    }

    async fn recv(&mut self) -> Result<Message> {
        read_http1_request(&mut self.reader).await
    }

    async fn close(&mut self) -> Result<()> {
        let _ = self.writer.shutdown().await;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct Http2ClientSocket {
    sender: Option<SendRequest<Bytes>>,
    send_stream: Option<SendStream<Bytes>>,
    response_rx: Option<oneshot::Receiver<Http2ClientResponse>>,
    recv_stream: Option<RecvStream>,
    recv_buffer: Vec<u8>,
    response_headers: BTreeMap<String, String>,
    framed: bool,
    authority: String,
    local: String,
    remote: String,
    closed: bool,
}

type Http2ClientResponse = std::result::Result<(StatusCode, HeaderMap, RecvStream), String>;

impl Http2ClientSocket {
    async fn new(stream: TcpStream, address: String, framed: bool) -> Result<Self> {
        let local = stream.local_addr()?.to_string();
        let remote = stream.peer_addr()?.to_string();
        let (sender, connection) = client::handshake(stream).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("h2 client handshake: {err}"),
            )
        })?;
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                if let Err(err) = connection.await {
                    tracing::debug!(error = %err, "HTTP/2 client connection closed");
                }
            },
            tracing::Span::current(),
        ));
        Ok(Self {
            sender: Some(sender),
            send_stream: None,
            response_rx: None,
            recv_stream: None,
            recv_buffer: Vec::new(),
            response_headers: BTreeMap::new(),
            framed,
            authority: address,
            local,
            remote,
            closed: false,
        })
    }

    async fn start_request(&mut self, message: &Message) -> Result<()> {
        let request = build_h2_request(&self.authority, message, self.framed)?;
        let mut sender = self.sender.take().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "h2 sender already used")
        })?;
        let (response, send_stream) = sender.send_request(request, false).map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("h2 send headers: {err}"))
        })?;
        let (tx, rx) = oneshot::channel();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let result = response
                    .await
                    .map(|response| {
                        let (parts, body) = response.into_parts();
                        (parts.status, parts.headers, body)
                    })
                    .map_err(|err| err.to_string());
                let _ = tx.send(result);
            },
            tracing::Span::current(),
        ));
        self.send_stream = Some(send_stream);
        self.response_rx = Some(rx);
        Ok(())
    }
}

#[async_trait]
impl Socket for Http2ClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if self.closed {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 socket is closed",
            ));
        }
        if self.send_stream.is_none() && self.sender.is_some() {
            self.start_request(&message).await?;
        } else if self.send_stream.is_none() {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 request was already completed",
            ));
        }
        self.send_stream
            .as_mut()
            .ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "h2 send stream missing")
            })?
            .send_data(
                if self.framed {
                    encode_h2_frame(&message)?
                } else {
                    message.body.clone()
                },
                false,
            )
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("h2 send data: {err}"),
                )
            })
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.recv_stream.is_none() {
            let response = self
                .response_rx
                .take()
                .ok_or_else(|| {
                    Error::internal_server_error(
                        "go.micro.transport.http",
                        "h2 response future missing",
                    )
                })?
                .await
                .map_err(|err| {
                    Error::service_unavailable(
                        "go.micro.transport.http",
                        format!("h2 response task: {err}"),
                    )
                })?
                .map_err(|detail| Error::service_unavailable("go.micro.transport.http", detail))?;
            let (status, headers, recv) = response;
            if status != StatusCode::OK {
                return Err(Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("h2 response status {status}"),
                ));
            }
            self.response_headers = header_map_to_message(&headers).header;
            self.recv_stream = Some(recv);
        }

        let stream = self.recv_stream.as_mut().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "h2 recv stream missing")
        })?;
        if self.framed {
            decode_h2_frame(stream, &mut self.recv_buffer, self.response_headers.clone()).await
        } else {
            recv_raw_h2_frame(stream, self.response_headers.clone()).await
        }
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        if let Some(stream) = self.send_stream.as_mut() {
            let _ = stream.send_data(Bytes::new(), true);
        }
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }

    fn reusable(&self) -> bool {
        // One HTTP/2 stream carries exactly one request in this transport.
        false
    }
}

struct Http2ServerSocket {
    request_headers: BTreeMap<String, String>,
    recv_stream: RecvStream,
    recv_buffer: Vec<u8>,
    framed: bool,
    responder: Option<SendResponse<Bytes>>,
    send_stream: Option<SendStream<Bytes>>,
    local: String,
    remote: String,
    ended: bool,
}

impl Http2ServerSocket {
    fn new(
        request: Message,
        recv_stream: RecvStream,
        responder: SendResponse<Bytes>,
        local: String,
        remote: String,
    ) -> Self {
        let framed = request.header_get("Micro-H2-Framing").is_some();
        Self {
            request_headers: request.header,
            recv_stream,
            recv_buffer: Vec::new(),
            framed,
            responder: Some(responder),
            send_stream: None,
            local,
            remote,
            ended: false,
        }
    }

    fn ensure_response(&mut self, message: &Message) -> Result<()> {
        if self.send_stream.is_some() {
            return Ok(());
        }
        let response = build_h2_response(message, self.framed)?;
        let mut responder = self.responder.take().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "h2 responder missing")
        })?;
        self.send_stream = Some(responder.send_response(response, false).map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("h2 send response headers: {err}"),
            )
        })?);
        Ok(())
    }
}

#[async_trait]
impl Socket for Http2ServerSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        self.ensure_response(&message)?;
        self.send_stream
            .as_mut()
            .ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "h2 response missing")
            })?
            .send_data(
                if self.framed {
                    encode_h2_frame(&message)?
                } else {
                    message.body.clone()
                },
                false,
            )
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("h2 send response data: {err}"),
                )
            })
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.ended {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 request ended",
            ));
        }
        let message = if self.framed {
            decode_h2_frame(
                &mut self.recv_stream,
                &mut self.recv_buffer,
                self.request_headers.clone(),
            )
            .await
        } else {
            recv_raw_h2_frame(&mut self.recv_stream, self.request_headers.clone()).await
        };
        if message.is_err() {
            self.ended = true;
        }
        message
    }

    async fn close(&mut self) -> Result<()> {
        self.ended = true;
        if self.send_stream.is_none() {
            self.ensure_response(&Message::default())?;
        }
        if let Some(stream) = self.send_stream.as_mut() {
            let _ = stream.send_data(Bytes::new(), true);
        }
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

async fn write_http1_request<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    authority: &str,
    message: &Message,
) -> Result<()> {
    let mut encoded = Vec::with_capacity(256 + message.body.len());
    encoded.extend_from_slice(b"POST / HTTP/1.1\r\n");
    encoded.extend_from_slice(format!("Host: {authority}\r\n").as_bytes());
    for (key, value) in &message.header {
        if is_transport_managed_header(key) {
            continue;
        }
        encoded.extend_from_slice(key.as_bytes());
        encoded.extend_from_slice(b": ");
        encoded.extend_from_slice(value.as_bytes());
        encoded.extend_from_slice(b"\r\n");
    }
    encoded.extend_from_slice(format!("Content-Length: {}\r\n\r\n", message.body.len()).as_bytes());
    encoded.extend_from_slice(&message.body);
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

const H2_FRAME_KIND_DATA: u8 = 0;
const H2_FRAME_KIND_ERROR: u8 = 1;
const H2_FRAME_KIND_EOS: u8 = 2;

fn encode_h2_frame(message: &Message) -> Result<Bytes> {
    let (kind, payload) = if let Some(raw) = message.header_get("Micro-Error") {
        if raw == crate::server::EOS {
            (H2_FRAME_KIND_EOS, Bytes::new())
        } else {
            (H2_FRAME_KIND_ERROR, Bytes::copy_from_slice(raw.as_bytes()))
        }
    } else {
        (H2_FRAME_KIND_DATA, message.body.clone())
    };
    let length = u32::try_from(payload.len()).map_err(|_| {
        Error::bad_request(
            "go.micro.transport.http",
            format!("h2 frame exceeds {} bytes", u32::MAX),
        )
    })?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.push(kind);
    frame.extend_from_slice(&payload);
    Ok(Bytes::from(frame))
}

async fn read_h2_chunk(stream: &mut RecvStream) -> Result<Option<Bytes>> {
    let Some(chunk) = stream.data().await else {
        return Ok(None);
    };
    let chunk = chunk.map_err(|err| {
        Error::service_unavailable("go.micro.transport.http", format!("h2 receive: {err}"))
    })?;
    stream
        .flow_control()
        .release_capacity(chunk.len())
        .map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("h2 release capacity: {err}"),
            )
        })?;
    Ok(Some(chunk))
}

async fn read_h2_until(
    stream: &mut RecvStream,
    buffer: &mut Vec<u8>,
    length: usize,
) -> Result<bool> {
    while buffer.len() < length {
        let Some(chunk) = read_h2_chunk(stream).await? else {
            return Ok(false);
        };
        buffer.extend_from_slice(&chunk);
    }
    Ok(true)
}

async fn recv_raw_h2_frame(
    stream: &mut RecvStream,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    loop {
        let Some(chunk) = read_h2_chunk(stream).await? else {
            return Ok(eos_message(headers));
        };
        if chunk.is_empty() {
            continue;
        }
        return Ok(Message {
            header: headers,
            body: chunk,
        });
    }
}

async fn decode_h2_frame(
    stream: &mut RecvStream,
    buffer: &mut Vec<u8>,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    if !read_h2_until(stream, buffer, 5).await? {
        if buffer.is_empty() {
            return Ok(eos_message(headers));
        }
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            "h2 stream ended before frame header completed",
        ));
    }
    let length = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
    let kind = buffer[4];
    if length > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("h2 frame exceeds {MAX_BODY} bytes"),
        ));
    }
    if !read_h2_until(stream, buffer, 5 + length).await? {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            "h2 stream ended before frame payload completed",
        ));
    }
    let payload = Bytes::copy_from_slice(&buffer[5..5 + length]);
    buffer.drain(..5 + length);
    let mut message = Message {
        header: headers,
        ..Message::default()
    };
    match kind {
        H2_FRAME_KIND_DATA => message.body = payload,
        H2_FRAME_KIND_ERROR => {
            let raw = String::from_utf8(payload.to_vec()).map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.http",
                    format!("invalid h2 error frame: {err}"),
                )
            })?;
            message.header_set("Micro-Error", &raw);
        }
        H2_FRAME_KIND_EOS => {
            message.header_set("Micro-Error", crate::server::EOS);
        }
        _ => {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unknown h2 frame kind {kind}"),
            ));
        }
    }
    Ok(message)
}

fn eos_message(headers: BTreeMap<String, String>) -> Message {
    let mut message = Message {
        header: headers,
        ..Message::default()
    };
    message.header_set("Micro-Error", crate::server::EOS);
    message
}

async fn write_http1_response<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
) -> Result<()> {
    let mut encoded = Vec::with_capacity(256 + message.body.len());
    encoded.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
    for (key, value) in &message.header {
        if is_transport_managed_header(key) {
            continue;
        }
        encoded.extend_from_slice(key.as_bytes());
        encoded.extend_from_slice(b": ");
        encoded.extend_from_slice(value.as_bytes());
        encoded.extend_from_slice(b"\r\n");
    }
    encoded.extend_from_slice(format!("Content-Length: {}\r\n\r\n", message.body.len()).as_bytes());
    encoded.extend_from_slice(&message.body);
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_http1_request<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Message> {
    let request_line = read_http_line(reader).await?;
    let mut parts = request_line.split_whitespace();
    let _method = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP request method missing")
    })?;
    let _path = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP request path missing")
    })?;
    let version = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP request version missing")
    })?;
    if !version.starts_with("HTTP/1.") {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("unexpected request version {version}"),
        ));
    }
    read_http_message(reader).await
}

pub(crate) async fn read_http1_response<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<Message> {
    let status_line = read_http_line(reader).await?;
    let mut parts = status_line.split_whitespace();
    let version = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP status version missing")
    })?;
    let status = parts
        .next()
        .ok_or_else(|| Error::bad_request("go.micro.transport.http", "HTTP status code missing"))?;
    if !version.starts_with("HTTP/1.") {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("unexpected response version {version}"),
        ));
    }
    if status != "200" {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            format!("HTTP response status {status}"),
        ));
    }
    read_http_message(reader).await
}

async fn read_http_message<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Message> {
    let mut message = Message::default();
    let mut content_length = None;
    let mut transfer_encoding = None;

    for _ in 0..MAX_HEADERS {
        let line = read_http_line(reader).await?;
        if line.is_empty() {
            break;
        }
        let (key, value) = line.split_once(':').ok_or_else(|| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("malformed HTTP header {line}"),
            )
        })?;
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("content-length") {
            content_length = Some(value.parse::<usize>().map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.http",
                    format!("invalid Content-Length: {err}"),
                )
            })?);
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            transfer_encoding = Some(value.to_ascii_lowercase());
        } else {
            message.header_set(key, value);
        }
    }

    if content_length.is_some() && transfer_encoding.is_some() {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            "HTTP frame has both Content-Length and Transfer-Encoding",
        ));
    }
    if let Some(encoding) = transfer_encoding {
        let last_encoding = encoding
            .rsplit(',')
            .next()
            .map(str::trim)
            .unwrap_or_default();
        if !last_encoding.eq_ignore_ascii_case("chunked") || encoding.contains(',') {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unsupported Transfer-Encoding: {encoding}"),
            ));
        }
        message.body = read_chunked_body(reader).await?;
        return Ok(message);
    }

    let content_length = content_length.unwrap_or(0);
    if content_length > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("HTTP body exceeds {MAX_BODY} bytes"),
        ));
    }
    let mut body = vec![0_u8; content_length];
    reader.read_exact(&mut body).await?;
    message.body = Bytes::from(body);
    Ok(message)
}

async fn read_chunked_body<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Bytes> {
    let mut body = Vec::new();
    loop {
        let line = read_http_line(reader).await?;
        let size = line.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size, 16).map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("invalid chunk size: {err}"),
            )
        })?;
        if size == 0 {
            loop {
                if read_http_line(reader).await?.is_empty() {
                    return Ok(Bytes::from(body));
                }
            }
        }
        let total = body.len().checked_add(size).ok_or_else(|| {
            Error::bad_request("go.micro.transport.http", "chunked HTTP body size overflow")
        })?;
        if total > MAX_BODY {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("HTTP body exceeds {MAX_BODY} bytes"),
            ));
        }
        let start = body.len();
        body.resize(total, 0);
        reader.read_exact(&mut body[start..]).await?;
        let mut terminator = [0_u8; 2];
        reader.read_exact(&mut terminator).await?;
        if terminator != *b"\r\n" {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                "chunked HTTP body is missing a chunk terminator",
            ));
        }
    }
}

async fn read_http_line<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<String> {
    let mut line = Vec::new();
    let read = reader.read_until(b'\n', &mut line).await?;
    if read == 0 {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            "connection closed",
        ));
    }
    if line.len() > MAX_HEADER_LINE {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            "HTTP header line too long",
        ));
    }
    while matches!(line.last(), Some(b'\r' | b'\n')) {
        line.pop();
    }
    String::from_utf8(line).map_err(|err| {
        Error::bad_request("go.micro.transport.http", format!("invalid UTF-8: {err}"))
    })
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
    async fn accepts_empty_chunked_http_frames() {
        let input = b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
        let mut reader = BufReader::new(std::io::Cursor::new(input));
        let message = read_http_message(&mut reader).await.expect("chunked frame");
        assert!(message.body.is_empty());
        assert!(message.header_get("Transfer-Encoding").is_none());
    }

    #[tokio::test]
    async fn decodes_chunked_http_bodies() {
        let input = b"Transfer-Encoding: chunked\r\n\r\n4\r\ntest\r\n0\r\n\r\n";
        let mut reader = BufReader::new(std::io::Cursor::new(input));
        let message = read_http_message(&mut reader).await.expect("chunked frame");
        assert_eq!(message.body, Bytes::from_static(b"test"));
    }

    async fn roundtrip(version: HttpVersion) {
        let server_transport = HttpTransport::with_version(version);
        let client_transport = HttpTransport::with_version(version);
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();

        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.header_set("Micro-Endpoint", "Greeter.Hello");
                frame.body = Bytes::from_static(b"ping");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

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

    #[tokio::test]
    async fn http1_frames_roundtrip() {
        roundtrip(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn h2c_frames_roundtrip() {
        roundtrip(HttpVersion::H2c).await;
    }

    async fn large_frame_roundtrip(version: HttpVersion, body: Bytes) {
        let server_transport = HttpTransport::with_version(version);
        let client_transport = HttpTransport::with_version(version);
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();
        let expected = body.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.body = body;
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));
        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, expected);
        let mut reply = Message::default();
        reply.body = expected.clone();
        server_socket.send(reply).await.expect("server send");
        let response = client.await.expect("join");
        assert_eq!(response.body, expected);
    }

    #[tokio::test]
    async fn h2c_large_and_empty_frames_roundtrip() {
        large_frame_roundtrip(HttpVersion::H2cFramed, Bytes::from(vec![7_u8; 100_000])).await;
        large_frame_roundtrip(HttpVersion::H2cFramed, Bytes::new()).await;
    }

    #[tokio::test]
    async fn h2c_stream_end_and_error_frames() {
        let transport = HttpTransport::with_version(HttpVersion::H2cFramed);
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_transport = transport.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.body = Bytes::from_static(b"open");
                socket.send(frame).await.expect("send");

                let error = socket.recv().await.expect("error frame");
                assert_eq!(
                    error.header_get("Micro-Error"),
                    Some(r#"{"id":"interop","code":409,"detail":"conflict","status":"Conflict"}"#)
                );
                let eos = socket.recv().await.expect("eos frame");
                assert_eq!(eos.header_get("Micro-Error"), Some(crate::server::EOS));
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let _ = server_socket.recv().await.expect("server recv");
        let mut error = Message::default();
        error.header_set(
            "Micro-Error",
            r#"{"id":"interop","code":409,"detail":"conflict","status":"Conflict"}"#,
        );
        server_socket.send(error).await.expect("server error");
        let mut eos = Message::default();
        eos.header_set("Micro-Error", crate::server::EOS);
        server_socket.send(eos).await.expect("server eos");
        client.await.expect("join");
    }

    async fn streaming_frames_roundtrip(version: HttpVersion) {
        let transport = HttpTransport::with_version(version);
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_transport = transport.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                for value in 0..3 {
                    let mut frame = Message::default();
                    frame.header_set("Micro-Stream", "stream-1");
                    frame.body = Bytes::from(value.to_string());
                    socket.send(frame).await.expect("send");
                    let response = socket.recv().await.expect("recv");
                    assert_eq!(response.body, Bytes::from((value + 10).to_string()));
                }
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        for value in 0..3 {
            let frame = server_socket.recv().await.expect("recv");
            assert_eq!(frame.header_get("Micro-Stream"), Some("stream-1"));
            let mut response = Message::default();
            response.header_set("Micro-Stream", "stream-1");
            response.body = Bytes::from((value + 10).to_string());
            server_socket.send(response).await.expect("send");
        }
        client.await.expect("join");
    }

    #[tokio::test]
    async fn streaming_frames_roundtrip_http1() {
        streaming_frames_roundtrip(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn streaming_frames_roundtrip_h2c() {
        streaming_frames_roundtrip(HttpVersion::H2cFramed).await;
    }
}
