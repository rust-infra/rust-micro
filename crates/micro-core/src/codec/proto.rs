//! Protobuf payload helpers.
//!
//! Encoding is delegated to [`prost`]; decoded values must implement
//! `prost::Message`. This matches the `application/protobuf` codec Go Micro uses
//! for `protoc-gen-micro` generated clients.

use bytes::{Bytes, BytesMut};

use crate::errors::{Error, Result};

/// Serialises a prost message.
///
/// # Errors
/// Fails when the message exceeds the protobuf size limit or an encoding error
/// occurs.
pub fn encode<M: prost::Message>(value: &M) -> Result<Bytes> {
    let mut buffer = BytesMut::with_capacity(prost::Message::encoded_len(value));
    value
        .encode(&mut buffer)
        .map_err(|err| Error::bad_request("go.micro.codec.proto", err.to_string()))?;
    Ok(buffer.freeze())
}

/// Deserialises a prost message.
///
/// # Errors
/// Fails when the body is not a valid encoding of `M`.
pub fn decode<M: prost::Message + Default>(body: &[u8]) -> Result<M> {
    M::decode(body).map_err(|err| Error::bad_request("go.micro.codec.proto", err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Payload {
        #[prost(string, tag = "1")]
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
