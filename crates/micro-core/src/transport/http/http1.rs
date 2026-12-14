use std::{collections::BTreeMap, convert::Infallible};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{
    BodyExt, Full, Limited,
    channel::{Channel, Sender as BodySender},
    combinators::BoxBody,
};
use hyper::{
    Request, Response, StatusCode,
    body::Incoming,
    client::conn::http1::{SendRequest, handshake as client_handshake},
    header::{CONTENT_TYPE, HeaderName, HeaderValue},
    server::conn::http1 as server_http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::{
    errors::{Error, Result},
    transport::{Message, Socket},
};

use super::MAX_BODY;
use super::frame::{encode_frame, eos_message, try_decode_frame};
use super::stream::Stream;

type MicroBody = BoxBody<Bytes, Infallible>;

fn is_http1_managed_header(key: &str) -> bool {
    key.eq_ignore_ascii_case("content-length")
        || key.eq_ignore_ascii_case("host")
        || key.eq_ignore_ascii_case("transfer-encoding")
}

fn full_body(bytes: Bytes) -> MicroBody {
    Full::new(bytes).boxed()
}

fn header_map_to_btree(headers: &hyper::HeaderMap) -> BTreeMap<String, String> {
    let mut message = BTreeMap::new();
    for (key, value) in headers {
        if is_http1_managed_header(key.as_str()) {
            continue;
        }
        if let Ok(value) = value.to_str() {
            message.insert(
                crate::metadata::canonical_key(key.as_str()),
                value.to_owned(),
            );
        }
    }
    message
}

fn apply_message_headers(
    builder: http::request::Builder,
    message: &Message,
) -> Result<http::request::Builder> {
    let mut builder = builder;
    for (key, value) in &message.header {
        if is_http1_managed_header(key) {
            continue;
        }
        let name = HeaderName::from_bytes(key.as_bytes()).map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("invalid header name {key}: {err}"),
            )
        })?;
        let value = HeaderValue::from_str(value).map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("invalid header value for {key}: {err}"),
            )
        })?;
        builder = builder.header(name, value);
    }
    Ok(builder)
}

fn apply_response_headers(
    builder: http::response::Builder,
    message: &Message,
) -> Result<http::response::Builder> {
    let mut builder = builder;
    for (key, value) in &message.header {
        if is_http1_managed_header(key) {
            continue;
        }
        let name = HeaderName::from_bytes(key.as_bytes()).map_err(|err| {
            Error::internal_server_error(
                "go.micro.transport.http",
                format!("invalid header name {key}: {err}"),
            )
        })?;
        let value = HeaderValue::from_str(value).map_err(|err| {
            Error::internal_server_error(
                "go.micro.transport.http",
                format!("invalid header value for {key}: {err}"),
            )
        })?;
        builder = builder.header(name, value);
    }
    Ok(builder)
}

fn message_from_parts(headers: BTreeMap<String, String>, body: Bytes) -> Result<Message> {
    if body.len() > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("HTTP body exceeds {MAX_BODY} bytes"),
        ));
    }
    Ok(Message {
        header: headers,
        body,
    })
}

async fn collect_body(body: Incoming) -> Result<Bytes> {
    let limited = Limited::new(body, MAX_BODY);
    let collected = limited.collect().await.map_err(|err| {
        if err
            .downcast_ref::<http_body_util::LengthLimitError>()
            .is_some()
        {
            Error::bad_request(
                "go.micro.transport.http",
                format!("HTTP body exceeds {MAX_BODY} bytes"),
            )
        } else {
            Error::service_unavailable("go.micro.transport.http", format!("read body: {err}"))
        }
    })?;
    Ok(collected.to_bytes())
}

async fn read_next_frame(
    body: &Mutex<Incoming>,
    buffer: &mut Vec<u8>,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    loop {
        if let Some(message) = try_decode_frame(buffer, headers.clone())? {
            return Ok(message);
        }
        let frame = {
            let mut body = body.lock().await;
            body.frame().await
        };
        let Some(frame) = frame else {
            if buffer.is_empty() {
                return Ok(eos_message(headers));
            }
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "stream ended before frame completed",
            ));
        };
        let frame = frame.map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("read frame: {err}"))
        })?;
        if let Ok(data) = frame.into_data() {
            let total = buffer.len().checked_add(data.len()).ok_or_else(|| {
                Error::bad_request("go.micro.transport.http", "frame buffer overflow")
            })?;
            if total > MAX_BODY + 5 {
                return Err(Error::bad_request(
                    "go.micro.transport.http",
                    format!("HTTP body exceeds {MAX_BODY} bytes"),
                ));
            }
            buffer.extend_from_slice(&data);
        }
    }
}

/// Serves HTTP/1.1 on `stream`, forwarding each request as a [`Socket`] on `tx`.
pub(super) async fn serve_http1(
    stream: Stream,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> Result<()> {
    let io = TokioIo::new(stream);
    let service = service_fn(move |request| {
        let tx = tx.clone();
        let local = local.clone();
        let remote = remote.clone();
        async move { handle_http1_request(request, local, remote, tx).await }
    });
    server_http1::Builder::new()
        .serve_connection(io, service)
        .await
        .map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("http/1.1 serve: {err}"))
        })
}

async fn handle_http1_request(
    request: Request<Incoming>,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> std::result::Result<Response<MicroBody>, Infallible> {
    match dispatch_http1_request(request, local, remote, tx).await {
        Ok(response) => Ok(response),
        Err(err) => {
            tracing::debug!(error = %err, "http/1.1 request failed");
            let body = Bytes::from(err.to_string());
            Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(full_body(body))
                .unwrap_or_else(|_| Response::new(full_body(Bytes::new()))))
        }
    }
}

async fn dispatch_http1_request(
    request: Request<Incoming>,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> Result<Response<MicroBody>> {
    let (parts, body) = request.into_parts();
    let headers = header_map_to_btree(&parts.headers);
    let streaming = headers
        .keys()
        .any(|key| key.eq_ignore_ascii_case("Micro-Stream"));

    if streaming {
        let (body_tx, response_body) = Channel::<Bytes, Infallible>::new(32);
        let stream_id = headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("Micro-Stream"))
            .map(|(_, value)| value.clone())
            .unwrap_or_default();
        let content_type = headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("Content-Type"))
            .map(|(_, value)| value.clone());

        let socket = Http1ServerStreamSocket {
            request_headers: headers,
            body: Mutex::new(body),
            buffer: Vec::new(),
            body_tx: Some(body_tx),
            local,
            remote,
            closed: false,
        };
        tx.send(Box::new(socket)).await.map_err(|_| {
            Error::service_unavailable("go.micro.transport.http", "listener receiver closed")
        })?;

        let mut builder = Response::builder().status(StatusCode::OK);
        if !stream_id.is_empty() {
            builder = builder.header("Micro-Stream", stream_id);
        }
        if let Some(content_type) = content_type {
            builder = builder.header(CONTENT_TYPE, content_type);
        }
        return builder.body(response_body.boxed()).map_err(|err| {
            Error::internal_server_error(
                "go.micro.transport.http",
                format!("build stream response: {err}"),
            )
        });
    }

    let body_bytes = collect_body(body).await?;
    let message = message_from_parts(headers, body_bytes)?;
    let (response_tx, response_rx) = oneshot::channel();
    let socket = Http1ServerUnarySocket {
        request: Some(message),
        response_tx: Some(response_tx),
        local,
        remote,
    };
    tx.send(Box::new(socket)).await.map_err(|_| {
        Error::service_unavailable("go.micro.transport.http", "listener receiver closed")
    })?;
    let response = response_rx.await.map_err(|_| {
        Error::service_unavailable("go.micro.transport.http", "unary response canceled")
    })?;
    let builder = apply_response_headers(Response::builder().status(StatusCode::OK), &response)?;
    builder.body(full_body(response.body)).map_err(|err| {
        Error::internal_server_error(
            "go.micro.transport.http",
            format!("build unary response: {err}"),
        )
    })
}

struct Http1ServerUnarySocket {
    request: Option<Message>,
    response_tx: Option<oneshot::Sender<Message>>,
    local: String,
    remote: String,
}

#[async_trait]
impl Socket for Http1ServerUnarySocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        let tx = self.response_tx.take().ok_or_else(|| {
            Error::service_unavailable("go.micro.transport.http", "unary response already sent")
        })?;
        tx.send(message).map_err(|_| {
            Error::service_unavailable("go.micro.transport.http", "unary response receiver closed")
        })
    }

    async fn recv(&mut self) -> Result<Message> {
        self.request.take().ok_or_else(|| {
            Error::service_unavailable("go.micro.transport.http", "unary request already consumed")
        })
    }

    async fn close(&mut self) -> Result<()> {
        self.request = None;
        self.response_tx = None;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }

    fn reusable(&self) -> bool {
        false
    }
}

struct Http1ServerStreamSocket {
    request_headers: BTreeMap<String, String>,
    body: Mutex<Incoming>,
    buffer: Vec<u8>,
    body_tx: Option<BodySender<Bytes, Infallible>>,
    local: String,
    remote: String,
    closed: bool,
}

#[async_trait]
impl Socket for Http1ServerStreamSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if self.closed {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "http/1.1 stream is closed",
            ));
        }
        let frame = encode_frame(&message)?;
        let tx = self.body_tx.as_mut().ok_or_else(|| {
            Error::service_unavailable("go.micro.transport.http", "stream response body closed")
        })?;
        tx.send_data(frame).await.map_err(|_| {
            Error::service_unavailable("go.micro.transport.http", "stream response body closed")
        })
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.closed {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "http/1.1 stream is closed",
            ));
        }
        read_next_frame(&self.body, &mut self.buffer, self.request_headers.clone()).await
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        self.body_tx = None;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }

    fn reusable(&self) -> bool {
        false
    }
}

type PendingResponse = oneshot::Receiver<std::result::Result<Response<Incoming>, String>>;

pub(super) struct Http1ClientSocket {
    sender: SendRequest<MicroBody>,
    authority: String,
    local: String,
    remote: String,
    pending_unary: Option<PendingResponse>,
    stream: Option<ClientStreamState>,
}

struct ClientStreamState {
    body_tx: BodySender<Bytes, Infallible>,
    response_rx: Option<PendingResponse>,
    body: Option<Mutex<Incoming>>,
    buffer: Vec<u8>,
    response_headers: BTreeMap<String, String>,
}

impl Http1ClientSocket {
    pub(super) async fn new(
        stream: Stream,
        authority: String,
        local: String,
        remote: String,
    ) -> Result<Self> {
        let io = TokioIo::new(stream);
        let (sender, connection) = client_handshake(io).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("http/1.1 client handshake: {err}"),
            )
        })?;
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                if let Err(err) = connection.await {
                    tracing::debug!(error = %err, "HTTP/1.1 client connection closed");
                }
            },
            tracing::Span::current(),
        ));
        Ok(Self {
            sender,
            authority,
            local,
            remote,
            pending_unary: None,
            stream: None,
        })
    }

    async fn start_unary(&mut self, message: &Message) -> Result<()> {
        if self.pending_unary.is_some() || self.stream.is_some() {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "http/1.1 socket is busy",
            ));
        }
        if message.body.len() > MAX_BODY {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("HTTP body exceeds {MAX_BODY} bytes"),
            ));
        }
        let builder = Request::builder()
            .method("POST")
            .uri("/")
            .header(http::header::HOST, self.authority.as_str());
        let builder = apply_message_headers(builder, message)?;
        let request = builder
            .body(full_body(message.body.clone()))
            .map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.http",
                    format!("build http/1.1 request: {err}"),
                )
            })?;
        self.sender.ready().await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("http/1.1 sender ready: {err}"),
            )
        })?;
        let response = self.sender.send_request(request);
        let (tx, rx) = oneshot::channel();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let result = response.await.map_err(|err| err.to_string());
                let _ = tx.send(result);
            },
            tracing::Span::current(),
        ));
        self.pending_unary = Some(rx);
        Ok(())
    }

    async fn start_stream(&mut self, message: &Message) -> Result<()> {
        if self.pending_unary.is_some() || self.stream.is_some() {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "http/1.1 socket is busy",
            ));
        }
        let (mut body_tx, request_body) = Channel::<Bytes, Infallible>::new(32);
        let frame = encode_frame(message)?;
        body_tx.send_data(frame).await.map_err(|_| {
            Error::service_unavailable("go.micro.transport.http", "stream request body closed")
        })?;

        let builder = Request::builder()
            .method("POST")
            .uri("/")
            .header(http::header::HOST, self.authority.as_str());
        let builder = apply_message_headers(builder, message)?;
        let request = builder.body(request_body.boxed()).map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("build http/1.1 stream request: {err}"),
            )
        })?;
        self.sender.ready().await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("http/1.1 sender ready: {err}"),
            )
        })?;
        let response = self.sender.send_request(request);
        let (tx, rx) = oneshot::channel();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let result = response.await.map_err(|err| err.to_string());
                let _ = tx.send(result);
            },
            tracing::Span::current(),
        ));
        self.stream = Some(ClientStreamState {
            body_tx,
            response_rx: Some(rx),
            body: None,
            buffer: Vec::new(),
            response_headers: BTreeMap::new(),
        });
        Ok(())
    }

    async fn ensure_stream_response(&mut self) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "stream state missing")
        })?;
        if stream.body.is_some() {
            return Ok(());
        }
        let response = stream
            .response_rx
            .take()
            .ok_or_else(|| {
                Error::internal_server_error(
                    "go.micro.transport.http",
                    "stream response future missing",
                )
            })?
            .await
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("stream response task: {err}"),
                )
            })?
            .map_err(|detail| Error::service_unavailable("go.micro.transport.http", detail))?;
        if response.status() != StatusCode::OK {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                format!("HTTP response status {}", response.status()),
            ));
        }
        let (parts, body) = response.into_parts();
        stream.response_headers = header_map_to_btree(&parts.headers);
        stream.body = Some(Mutex::new(body));
        Ok(())
    }
}

#[async_trait]
impl Socket for Http1ClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if let Some(stream) = self.stream.as_mut() {
            let frame = encode_frame(&message)?;
            return stream.body_tx.send_data(frame).await.map_err(|_| {
                Error::service_unavailable("go.micro.transport.http", "stream request body closed")
            });
        }
        if message.header_get("Micro-Stream").is_some() {
            self.start_stream(&message).await
        } else {
            self.start_unary(&message).await
        }
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.stream.is_some() {
            self.ensure_stream_response().await?;
            let stream = self.stream.as_mut().ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "stream state missing")
            })?;
            let body = stream.body.as_ref().ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "stream body missing")
            })?;
            return read_next_frame(body, &mut stream.buffer, stream.response_headers.clone())
                .await;
        }

        let response = self
            .pending_unary
            .take()
            .ok_or_else(|| {
                Error::internal_server_error(
                    "go.micro.transport.http",
                    "http/1.1 response future missing",
                )
            })?
            .await
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("http/1.1 response task: {err}"),
                )
            })?
            .map_err(|detail| Error::service_unavailable("go.micro.transport.http", detail))?;
        if response.status() != StatusCode::OK {
            let status = response.status();
            let body = collect_body(response.into_body()).await.unwrap_or_default();
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                format!(
                    "HTTP response status {status}: {}",
                    String::from_utf8_lossy(&body)
                ),
            ));
        }
        let (parts, body) = response.into_parts();
        let headers = header_map_to_btree(&parts.headers);
        let body = collect_body(body).await?;
        message_from_parts(headers, body)
    }

    async fn close(&mut self) -> Result<()> {
        self.pending_unary = None;
        if let Some(mut stream) = self.stream.take() {
            // Dropping the body sender ends the request body.
            drop(stream.body_tx);
            stream.body = None;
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
        self.pending_unary.is_none() && self.stream.is_none()
    }
}
