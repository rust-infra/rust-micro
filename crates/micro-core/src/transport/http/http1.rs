use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::{
    errors::{Error, Result},
    transport::{Message, Socket},
};

use super::stream::Stream;
use super::{MAX_BODY, MAX_HEADER_LINE, MAX_HEADERS};

pub(super) async fn send_http1_socket(
    stream: Stream,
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

fn is_http1_managed_header(key: &str) -> bool {
    key.eq_ignore_ascii_case("content-length")
        || key.eq_ignore_ascii_case("host")
        || key.eq_ignore_ascii_case("transfer-encoding")
}

type StreamRead = tokio::io::ReadHalf<Stream>;
type StreamWrite = tokio::io::WriteHalf<Stream>;

pub(super) struct Http1ClientSocket {
    reader: BufReader<StreamRead>,
    writer: StreamWrite,
    local: String,
    remote: String,
}

impl Http1ClientSocket {
    pub(super) fn new(stream: Stream, local: String, remote: String) -> Self {
        let (read, write) = tokio::io::split(stream);
        Self {
            reader: BufReader::new(read),
            writer: write,
            local,
            remote,
        }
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
    reader: BufReader<StreamRead>,
    writer: StreamWrite,
    local: String,
    remote: String,
}

impl Http1ServerSocket {
    fn new(stream: Stream, local: String, remote: String) -> Self {
        let (read, write) = tokio::io::split(stream);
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
pub(super) async fn write_http1_request<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    authority: &str,
    message: &Message,
) -> Result<()> {
    let mut encoded = Vec::with_capacity(256 + message.body.len());
    encoded.extend_from_slice(b"POST / HTTP/1.1\r\n");
    encoded.extend_from_slice(format!("Host: {authority}\r\n").as_bytes());
    for (key, value) in &message.header {
        if is_http1_managed_header(key) {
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
async fn write_http1_response<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
) -> Result<()> {
    let mut encoded = Vec::with_capacity(256 + message.body.len());
    encoded.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
    for (key, value) in &message.header {
        if is_http1_managed_header(key) {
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
    let message = read_http_message(reader).await?;
    if status != "200" {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            format!(
                "HTTP response status {status}: {}",
                String::from_utf8_lossy(&message.body)
            ),
        ));
    }
    Ok(message)
}

pub(super) async fn read_http_message<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<Message> {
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
