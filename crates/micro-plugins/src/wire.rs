//! Shared broker wire envelope: `{header, body(base64)}`.

use std::collections::BTreeMap;

use base64::Engine as _;
use micro_core::{
    broker::Message,
    errors::{Error, Result},
};
use serde::{Deserialize, Serialize};

fn null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WireMessage {
    #[serde(default, deserialize_with = "null_default")]
    header: BTreeMap<String, String>,
    body: String,
}

pub(crate) fn encode(message: &Message) -> Result<Vec<u8>> {
    serde_json::to_vec(&WireMessage {
        header: message.header.clone(),
        body: base64::engine::general_purpose::STANDARD.encode(&message.body),
    })
    .map_err(|err| Error::internal_server_error("go.micro.broker", err.to_string()))
}

pub(crate) fn decode(raw: &[u8]) -> Message {
    match serde_json::from_slice::<WireMessage>(raw) {
        Ok(wire) => Message {
            header: wire.header,
            body: base64::engine::general_purpose::STANDARD
                .decode(wire.body)
                .map(bytes::Bytes::from)
                .unwrap_or_else(|_| bytes::Bytes::copy_from_slice(raw)),
        },
        Err(_) => Message {
            header: BTreeMap::new(),
            body: bytes::Bytes::copy_from_slice(raw),
        },
    }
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
        assert_eq!(decode(&encoded), message);
    }
}
