use std::{collections::BTreeMap, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use h2::{
    RecvStream, SendStream,
    client::{self, SendRequest},
    server::{self, SendResponse},
};
use http::{HeaderMap, Request, Response, StatusCode};

use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

use crate::{
    errors::{Error, Result},
    transport::{Message, Socket},
};

use super::frame::{encode_frame, eos_message, try_decode_frame};
use super::stream::Stream;
use super::version::HttpVersion;
use super::{H2_PREFACE, MAX_BODY};

/// Bound on waiting for the 24-byte HTTP/2 client preface.
const PROTOCOL_DETECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Whether this message opens a bidirectional stream (as opposed to unary).
fn is_stream_message(message: &Message) -> bool {
    message
        .header
        .keys()
        .any(|key| key.eq_ignore_ascii_case("Micro-Stream"))
}

pub(super) async fn detect_protocol(stream: &TcpStream) -> Result<HttpVersion> {
    let mut probe = [0_u8; 24];
    let mut buffered = 0_usize;
    let deadline = tokio::time::Instant::now() + PROTOCOL_DETECT_TIMEOUT;
    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::timeout(
                "go.micro.transport.http",
                "timed out waiting for HTTP preface",
            ));
        }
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

pub(super) async fn accept_h2c(
    stream: Stream,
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

/// HTTP/1.1 keeps an explicit `Connection: close`, unlike HTTP/2 which forbids
/// connection-specific headers.
pub(super) struct Http2ClientSocket {
    sender: Option<SendRequest<Bytes>>,
    send_stream: Option<SendStream<Bytes>>,
    response_rx: Option<oneshot::Receiver<Http2ClientResponse>>,
    recv_stream: Option<RecvStream>,
    recv_buffer: Vec<u8>,
    response_headers: BTreeMap<String, String>,
    framed: bool,
    stream_mode: bool,
    authority: String,
    local: String,
    remote: String,
    closed: bool,
}

type Http2ClientResponse = std::result::Result<(StatusCode, HeaderMap, RecvStream), String>;

impl Http2ClientSocket {
    pub(super) async fn new(
        stream: Stream,
        address: String,
        framed: bool,
        local: String,
        remote: String,
    ) -> Result<Self> {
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
            stream_mode: false,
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
            self.stream_mode = is_stream_message(&message);
            self.start_request(&message).await?;
        } else if self.send_stream.is_none() {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 request was already completed",
            ));
        }
        // Raw unary ends the request body after one write so the peer can
        // reassemble split DATA frames until EOS. Framed and stream modes keep
        // the send side open for subsequent frames.
        let end_stream = !self.framed && !self.stream_mode;
        self.send_stream
            .as_mut()
            .ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "h2 send stream missing")
            })?
            .send_data(
                if self.framed {
                    encode_frame(&message)?
                } else {
                    message.body.clone()
                },
                end_stream,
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
            decode_framed_h2(stream, &mut self.recv_buffer, self.response_headers.clone()).await
        } else if self.stream_mode {
            recv_raw_h2_chunk(stream, self.response_headers.clone()).await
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
    stream_mode: bool,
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
        let stream_mode = request
            .header
            .keys()
            .any(|key| key.eq_ignore_ascii_case("Micro-Stream"));
        Self {
            request_headers: request.header,
            recv_stream,
            recv_buffer: Vec::new(),
            framed,
            stream_mode,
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
        let end_stream = !self.framed && !self.stream_mode;
        self.send_stream
            .as_mut()
            .ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "h2 response missing")
            })?
            .send_data(
                if self.framed {
                    encode_frame(&message)?
                } else {
                    message.body.clone()
                },
                end_stream,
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
            decode_framed_h2(
                &mut self.recv_stream,
                &mut self.recv_buffer,
                self.request_headers.clone(),
            )
            .await
        } else if self.stream_mode {
            recv_raw_h2_chunk(&mut self.recv_stream, self.request_headers.clone()).await
        } else {
            // Raw mode consumes the whole request body until EOS.
            let message =
                recv_raw_h2_frame(&mut self.recv_stream, self.request_headers.clone()).await;
            self.ended = true;
            message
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
    // Raw H2C follows go-micro's DATA-chunk body stream: reassemble every DATA
    // frame until the peer half-closes. Unary callers end the send side after
    // one write; bidirectional streams should use `h2c-framed` instead.
    let mut body = Vec::new();
    loop {
        let Some(chunk) = read_h2_chunk(stream).await? else {
            break;
        };
        if chunk.is_empty() {
            continue;
        }
        let total = body.len().checked_add(chunk.len()).ok_or_else(|| {
            Error::bad_request("go.micro.transport.http", "h2 body buffer overflow")
        })?;
        if total > MAX_BODY {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("h2 body exceeds {MAX_BODY} bytes"),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Message {
        header: headers,
        body: Bytes::from(body),
    })
}

async fn recv_raw_h2_chunk(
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

async fn decode_framed_h2(
    stream: &mut RecvStream,
    buffer: &mut Vec<u8>,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    loop {
        if let Some(message) = try_decode_frame(buffer, headers.clone())? {
            return Ok(message);
        }
        let need = if buffer.len() < 5 {
            5
        } else {
            let length = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
            if length > MAX_BODY {
                return Err(Error::bad_request(
                    "go.micro.transport.http",
                    format!("h2 frame exceeds {MAX_BODY} bytes"),
                ));
            }
            5 + length
        };
        if !read_h2_until(stream, buffer, need).await? {
            if buffer.is_empty() {
                return Ok(eos_message(headers));
            }
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 stream ended before frame completed",
            ));
        }
    }
}
