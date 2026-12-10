//! JSON payload helpers.

use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::errors::{Error, Result};

/// Serialises a value to JSON bytes.
///
/// # Errors
/// Fails when the value cannot be serialised.
pub fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|err| Error::bad_request("go.micro.codec.json", err.to_string()))
}

/// Deserialises JSON bytes into a value.
///
/// # Errors
/// Fails when the body is not valid JSON for `T`.
pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body)
        .map_err(|err| Error::bad_request("go.micro.codec.json", err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Payload {
        name: String,
    }

    #[test]
    fn roundtrips() {
        let value = Payload {
            name: "rust".to_owned(),
        };
        let bytes = encode(&value).expect("encode");
        assert_eq!(decode::<Payload>(&bytes).expect("decode"), value);
    }
}
