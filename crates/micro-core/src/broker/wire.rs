//! Go-compatible broker wire envelope: `{Header, Body(base64)}`.
//!
//! Decoding mirrors Go's `encoding/json` unmarshal into `broker.Message`:
//! field names are case-insensitive, missing or null fields are empty, and a
//! malformed envelope is an error instead of a raw-body event.

use std::collections::BTreeMap;

use base64::Engine as _;
use serde::Serialize;

use crate::{
    broker::Message,
    errors::{Error, Result},
};

const ERROR_ID: &str = "go.micro.broker";

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct WireMessage<'a> {
    header: &'a BTreeMap<String, String>,
    body: String,
}

/// Encodes a broker message as the Go JSON envelope.
///
/// # Errors
///
/// Fails only if the envelope cannot be serialized.
pub fn encode(message: &Message) -> Result<Vec<u8>> {
    serde_json::to_vec(&WireMessage {
        header: &message.header,
        body: base64::engine::general_purpose::STANDARD.encode(&message.body),
    })
    .map_err(|err| Error::internal_server_error(ERROR_ID, err.to_string()))
}

/// Decodes a Go broker JSON envelope into a [`Message`].
///
/// Field names are matched case-insensitively, missing or null fields decode
/// as empty values, and a null document decodes as an empty message.
///
/// # Errors
///
/// Fails when the payload is not a JSON object, a header value is not a string
/// or null, or the body is not valid base64.
pub fn decode(raw: &[u8]) -> Result<Message> {
    let value: serde_json::Value =
        serde_json::from_slice(raw).map_err(|err| Error::bad_request(ERROR_ID, err.to_string()))?;
    if value.is_null() {
        return Ok(Message::default());
    }
    let object = value
        .as_object()
        .ok_or_else(|| Error::bad_request(ERROR_ID, "broker envelope must be a JSON object"))?;
    let field = |name: &str| {
        object
            .iter()
            .rev()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    };

    let mut header = BTreeMap::new();
    match field("Header") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::Object(entries)) => {
            for (key, value) in entries {
                match value {
                    serde_json::Value::String(text) => {
                        header.insert(key.clone(), text.clone());
                    }
                    serde_json::Value::Null => {
                        header.insert(key.clone(), String::new());
                    }
                    _ => {
                        return Err(Error::bad_request(
                            ERROR_ID,
                            format!("header {key} must be a string"),
                        ));
                    }
                }
            }
        }
        Some(_) => return Err(Error::bad_request(ERROR_ID, "header must be an object")),
    }

    let body = match field("Body") {
        None | Some(serde_json::Value::Null) => bytes::Bytes::new(),
        Some(serde_json::Value::String(text)) => bytes::Bytes::from(
            base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(|err| Error::bad_request(ERROR_ID, err.to_string()))?,
        ),
        Some(_) => return Err(Error::bad_request(ERROR_ID, "body must be a base64 string")),
    };

    Ok(Message { header, body })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips() {
        let mut message = Message {
            body: bytes::Bytes::from_static(b"hello"),
            ..Message::default()
        };
        message.header_set("Micro-Topic", "orders");
        let encoded = encode(&message).expect("encode");
        let text = String::from_utf8_lossy(&encoded);
        assert!(text.contains("\"Header\""));
        assert!(text.contains("\"Body\""));
        assert_eq!(decode(&encoded).expect("decode"), message);
    }

    #[test]
    fn decodes_lenient_go_envelopes() {
        let empty = decode(br#"{}"#).expect("empty envelope");
        assert!(empty.header.is_empty());
        assert!(empty.body.is_empty());

        let null = decode(br#"{"Header":null,"Body":null}"#).expect("null fields");
        assert!(null.header.is_empty());
        assert!(null.body.is_empty());

        let document = decode(b"null").expect("null document");
        assert!(document.header.is_empty());
        assert!(document.body.is_empty());

        let lowercase =
            decode(br#"{"header":{"X-Test":"1"},"body":"aGVsbG8="}"#).expect("lowercase fields");
        assert_eq!(lowercase.header.get("X-Test"), Some(&"1".to_owned()));
        assert_eq!(lowercase.body, "hello");

        let uppercase =
            decode(br#"{"HEADER":{"X-Test":"1"},"BODY":"aGVsbG8="}"#).expect("uppercase fields");
        assert_eq!(uppercase.body, "hello");

        let null_header =
            decode(br#"{"Header":{"X-Test":null},"Body":""}"#).expect("null header value");
        assert_eq!(null_header.header.get("X-Test"), Some(&String::new()));
    }

    #[test]
    fn rejects_malformed_go_envelopes() {
        for raw in [
            &b"not-json"[..],
            &b"[]"[..],
            &br#""text""#[..],
            &br#"{"Body":"!!!"}"#[..],
            &br#"{"Header":{"X-Test":1},"Body":""}"#[..],
            &br#"{"Header":[],"Body":""}"#[..],
        ] {
            let error = decode(raw).expect_err("malformed envelope");
            assert_eq!(error.id, ERROR_ID);
            assert_eq!(error.code, 400);
        }
    }
}
