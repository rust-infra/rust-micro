//! Proto3 JSON codec for `prost` messages.
//!
//! Mirrors go-micro's JSON codec, which delegates to `protojson` for protobuf
//! messages. Encoding and decoding follow the canonical proto3 JSON mapping
//! driven by the service's compiled `FileDescriptorSet` (`micro-build` emits
//! `rust_micro_descriptor.bin`). The request `Content-Type` selects JSON
//! (`application/json`, `application/grpc+json`, or any `+json` type); every
//! other content type keeps the protobuf codec.

use bytes::Bytes;
use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, MethodDescriptor};

use super::{CONTENT_TYPE_JSON, CONTENT_TYPE_PROTO};
use crate::{
    context::Context,
    errors::{Error, Result},
};

/// Service id used in JSON codec error envelopes.
const SERVICE_ID: &str = "go.micro.codec.json";

/// Compiled protobuf descriptors used for canonical proto3 JSON encoding.
pub struct ProtoJson {
    pool: DescriptorPool,
}

impl std::fmt::Debug for ProtoJson {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ProtoJson").finish_non_exhaustive()
    }
}

/// Whether `content_type` selects the JSON codec.
#[must_use]
pub fn is_json_content_type(content_type: &str) -> bool {
    let base = content_type
        .split(';')
        .next()
        .unwrap_or(content_type)
        .trim()
        .to_ascii_lowercase();
    base == CONTENT_TYPE_JSON || base.ends_with("+json")
}

/// Request content type from context metadata, defaulting to protobuf.
#[must_use]
pub fn request_content_type(ctx: &Context) -> &str {
    ctx.value("Content-Type")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(CONTENT_TYPE_PROTO)
}

#[derive(Clone, Copy)]
enum Direction {
    Request,
    Response,
}

impl ProtoJson {
    /// Compiles a serialized `FileDescriptorSet`.
    ///
    /// # Errors
    /// Fails when the descriptor bytes cannot be decoded.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        DescriptorPool::decode(bytes)
            .map(|pool| Self { pool })
            .map_err(|err| {
                Error::internal_server_error(
                    SERVICE_ID,
                    format!("failed to decode protobuf descriptors: {err}"),
                )
            })
    }

    /// Looks up a method by `Service.Method`, `package.Service.Method`, or
    /// `package.Service/Method`.
    ///
    /// # Errors
    /// Fails when the endpoint is not present in the descriptor set.
    pub fn method(&self, endpoint: &str) -> Result<MethodDescriptor> {
        let (service_name, method_name) = endpoint.rsplit_once(['.', '/']).ok_or_else(|| {
            Error::internal_server_error(SERVICE_ID, format!("invalid endpoint {endpoint}"))
        })?;
        let service = self
            .pool
            .services()
            .find(|service| service.name() == service_name || service.full_name() == service_name)
            .ok_or_else(|| {
                Error::internal_server_error(
                    SERVICE_ID,
                    format!("protobuf descriptor for {endpoint} is missing"),
                )
            })?;
        service
            .methods()
            .find(|method| method.name() == method_name)
            .ok_or_else(|| {
                Error::internal_server_error(
                    SERVICE_ID,
                    format!("protobuf descriptor for {endpoint} is missing"),
                )
            })
    }

    /// Decodes a request body for `endpoint` according to `content_type`.
    ///
    /// # Errors
    /// Fails when the body is not valid for the method's request message.
    pub fn decode_request<T: prost::Message + Default>(
        &self,
        content_type: &str,
        body: &[u8],
        endpoint: &str,
    ) -> Result<T> {
        self.decode_message(content_type, body, endpoint, Direction::Request)
    }

    /// Decodes a response body for `endpoint` according to `content_type`.
    ///
    /// # Errors
    /// Fails when the body is not valid for the method's response message.
    pub fn decode_response<T: prost::Message + Default>(
        &self,
        content_type: &str,
        body: &[u8],
        endpoint: &str,
    ) -> Result<T> {
        self.decode_message(content_type, body, endpoint, Direction::Response)
    }

    /// Encodes a request message for `endpoint` according to `content_type`.
    ///
    /// # Errors
    /// Fails when the message cannot be encoded.
    pub fn encode_request<T: prost::Message>(
        &self,
        content_type: &str,
        message: &T,
        endpoint: &str,
    ) -> Result<Bytes> {
        self.encode_message(content_type, message, endpoint, Direction::Request)
    }

    /// Encodes a response message for `endpoint` according to `content_type`.
    ///
    /// # Errors
    /// Fails when the message cannot be encoded.
    pub fn encode_response<T: prost::Message>(
        &self,
        content_type: &str,
        message: &T,
        endpoint: &str,
    ) -> Result<Bytes> {
        self.encode_message(content_type, message, endpoint, Direction::Response)
    }

    fn decode_message<T: prost::Message + Default>(
        &self,
        content_type: &str,
        body: &[u8],
        endpoint: &str,
        direction: Direction,
    ) -> Result<T> {
        if !is_json_content_type(content_type) {
            return super::proto::decode(body);
        }
        let method = self.method(endpoint)?;
        let descriptor = message_descriptor(&method, direction);
        let body = if body.iter().all(u8::is_ascii_whitespace) {
            b"{}".as_slice()
        } else {
            body
        };
        let mut deserializer = serde_json::Deserializer::from_slice(body);
        let message =
            DynamicMessage::deserialize(descriptor, &mut deserializer).map_err(|err| {
                Error::bad_request(SERVICE_ID, format!("invalid JSON for {endpoint}: {err}"))
            })?;
        deserializer.end().map_err(|err| {
            Error::bad_request(SERVICE_ID, format!("invalid JSON for {endpoint}: {err}"))
        })?;
        T::decode(message.encode_to_vec().as_slice()).map_err(|err| {
            Error::bad_request(SERVICE_ID, format!("invalid message for {endpoint}: {err}"))
        })
    }

    fn encode_message<T: prost::Message>(
        &self,
        content_type: &str,
        message: &T,
        endpoint: &str,
        direction: Direction,
    ) -> Result<Bytes> {
        if !is_json_content_type(content_type) {
            return super::proto::encode(message);
        }
        let method = self.method(endpoint)?;
        let descriptor = message_descriptor(&method, direction);
        let dynamic = DynamicMessage::decode(descriptor, message.encode_to_vec().as_slice())
            .map_err(|err| {
                Error::internal_server_error(
                    SERVICE_ID,
                    format!("invalid protobuf for {endpoint}: {err}"),
                )
            })?;
        serde_json::to_vec(&dynamic)
            .map(Bytes::from)
            .map_err(|err| {
                Error::internal_server_error(
                    SERVICE_ID,
                    format!("failed to encode JSON for {endpoint}: {err}"),
                )
            })
    }
}

fn message_descriptor(method: &MethodDescriptor, direction: Direction) -> MessageDescriptor {
    match direction {
        Direction::Request => method.input(),
        Direction::Response => method.output(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_content_types_include_json_and_grpc_json_suffixes() {
        assert!(is_json_content_type("application/json"));
        assert!(is_json_content_type("application/json; charset=utf-8"));
        assert!(is_json_content_type("application/grpc+json"));
        assert!(!is_json_content_type("application/protobuf"));
        assert!(!is_json_content_type("application/grpc+proto"));
        assert!(!is_json_content_type("application/octet-stream"));
    }

    #[test]
    fn request_content_type_defaults_to_protobuf() {
        let ctx = Context::new("test");
        assert_eq!(request_content_type(&ctx), CONTENT_TYPE_PROTO);

        let mut ctx = Context::new("test");
        ctx.set_value("Content-Type", CONTENT_TYPE_JSON);
        assert_eq!(request_content_type(&ctx), CONTENT_TYPE_JSON);
    }
}
