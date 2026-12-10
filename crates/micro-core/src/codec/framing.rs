//! `net/rpc`-style length-delimited framing used by `jsonrpc` and `protorpc`.
//!
//! The wire shape is Go's `net/rpc` codec:
//!
//! ```text
//! {"id":"1","endpoint":"Greeter.Hello","Content-Length":17}\n
//! {"name":"rust"}          <- exactly Content-Length bytes
//! ```
//!
//! The header is a single-line JSON object terminated by `\n`; the body length is
//! carried in `Content-Length`, so the body may itself contain newlines or binary
//! data.

use bytes::Bytes;
use serde_json::{Map, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{
    codec::Message,
    errors::{Error, Result},
};

/// Writes one framed message.
///
/// # Errors
/// Fails when the header cannot be serialised or the writer errors.
pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, message: &Message) -> Result<()> {
    let mut header = Map::new();
    header.insert("id".to_owned(), Value::String(message.id.clone()));
    header.insert("service".to_owned(), Value::String(message.target.clone()));
    header.insert("method".to_owned(), Value::String(message.method.clone()));
    header.insert(
        "endpoint".to_owned(),
        Value::String(message.endpoint.clone()),
    );
    header.insert(
        "Content-Length".to_owned(),
        Value::from(u64::try_from(message.body.len()).unwrap_or(u64::MAX)),
    );
    if let Some(error) = &message.error {
        header.insert("error".to_owned(), Value::String(error.clone()));
    }
    for (key, value) in message.headers() {
        header.insert(key.to_owned(), Value::String(value.to_owned()));
    }

    let mut encoded = serde_json::to_vec(&Value::Object(header))
        .map_err(|err| Error::bad_request("go.micro.codec.rpc", err.to_string()))?;
    encoded.push(b'\n');

    writer.write_all(&encoded).await?;
    writer.write_all(&message.body).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads one framed message.
///
/// Returns `Ok(None)` on a clean end of stream.
///
/// # Errors
/// Fails on malformed headers, a negative or truncated body, or transport errors.
pub async fn read_frame<R: AsyncBufRead + Unpin>(reader: &mut R) -> Result<Option<Message>> {
    let mut line = Vec::with_capacity(128);
    let read = reader.read_until(b'\n', &mut line).await?;
    if read == 0 {
        return Ok(None);
    }
    if line.last() == Some(&b'\n') {
        line.pop();
    }

    let value: Value = serde_json::from_slice(&line)
        .map_err(|err| Error::bad_request("go.micro.codec.rpc", err.to_string()))?;
    let object = value
        .as_object()
        .ok_or_else(|| Error::bad_request("go.micro.codec.rpc", "header is not a JSON object"))?;

    let mut message = Message::default();
    let mut length: usize = 0;
    for (key, value) in object {
        let text = value.as_str().map(ToOwned::to_owned);
        match key.as_str() {
            "id" => message.id = text.unwrap_or_default(),
            "service" => message.target = text.unwrap_or_default(),
            "method" => message.method = text.unwrap_or_default(),
            "endpoint" => message.endpoint = text.unwrap_or_default(),
            "error" => message.error = text,
            "Content-Length" | "content-length" => {
                length = value
                    .as_u64()
                    .ok_or_else(|| {
                        Error::bad_request("go.micro.codec.rpc", "invalid Content-Length")
                    })
                    .and_then(|n| {
                        usize::try_from(n).map_err(|_| {
                            Error::bad_request("go.micro.codec.rpc", "Content-Length out of range")
                        })
                    })?;
            }
            _ => {
                if let Some(text) = text {
                    message.header_set(key, text);
                }
            }
        }
    }

    if length > 0 {
        let mut body = vec![0_u8; length];
        reader.read_exact(&mut body).await.map_err(|err| {
            Error::internal_server_error("go.micro.codec.rpc", format!("truncated body: {err}"))
        })?;
        message.body = Bytes::from(body);
    }

    Ok(Some(message))
}

#[cfg(test)]
mod tests {
    use tokio::io::BufReader;

    use super::*;

    #[tokio::test]
    async fn roundtrips_headers_and_binary_body() {
        let mut message = Message::new("greeter", "Greeter.Hello");
        message.id = "7".to_owned();
        message.body = Bytes::from_static(b"{\"a\":1}\n\x00\xff");
        message.header_set("Micro-Id", "7");

        let mut buffer = Vec::new();
        write_frame(&mut buffer, &message).await.expect("write");

        let mut reader = BufReader::new(buffer.as_slice());
        let decoded = read_frame(&mut reader).await.expect("read").expect("frame");

        assert_eq!(decoded.id, "7");
        assert_eq!(decoded.endpoint, "Greeter.Hello");
        assert_eq!(decoded.body, message.body);
        assert_eq!(decoded.header_get("Micro-Id"), Some("7"));
    }

    #[tokio::test]
    async fn eof_yields_none() {
        let mut reader = BufReader::new([].as_slice());
        assert!(read_frame(&mut reader).await.expect("read").is_none());
    }
}
