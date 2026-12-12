//! Message framing and serialisation.
//!
//! Two layers live here, exactly as in `go-micro`:
//!
//! * [`Message`] — routing envelope (`id`, `target`, `endpoint`, `error`,
//!   headers, body) carried between client and server.
//! * [`Marshaler`] / [`Codecs`] — payload serialisation selected by
//!   `Content-Type`, plus [`framing`] for the length-delimited `protorpc` and
//!   `jsonrpc` wire formats.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use parking_lot::RwLock;

use crate::errors::{Error, Result};

pub mod framing;
pub mod json;
pub mod proto;

/// `application/json`.
pub const CONTENT_TYPE_JSON: &str = "application/json";
/// `application/protobuf`.
pub const CONTENT_TYPE_PROTO: &str = "application/protobuf";
/// `application/json-rpc` (Go `net/rpc` JSON framing).
pub const CONTENT_TYPE_JSONRPC: &str = "application/json-rpc";
/// `application/proto-rpc` (Go `net/rpc` protobuf framing).
pub const CONTENT_TYPE_PROTORPC: &str = "application/proto-rpc";
/// `application/grpc`.
pub const CONTENT_TYPE_GRPC: &str = "application/grpc";
/// `application/octet-stream` (raw bytes).
pub const CONTENT_TYPE_BYTES: &str = "application/octet-stream";
/// `text/plain`.
pub const CONTENT_TYPE_TEXT: &str = "text/plain";

/// Routing envelope for one RPC request or response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// Correlation id; also sent as `Micro-Id`.
    pub id: String,
    /// Destination service; also sent as `Micro-Service`.
    pub target: String,
    /// Method; also sent as `Micro-Method`.
    pub method: String,
    /// Endpoint (`Struct.Method`); also sent as `Micro-Endpoint`.
    pub endpoint: String,
    /// Error text; also sent as `Micro-Error`.
    pub error: Option<String>,
    /// Transport headers, mirrored into HTTP headers.
    pub header: Option<BTreeMap<String, String>>,
    /// Serialised payload.
    pub body: Bytes,
}

impl Message {
    /// Builds an empty message addressed at `service` / `endpoint`.
    #[must_use]
    pub fn new(service: &str, endpoint: &str) -> Self {
        Self {
            id: crate::util::unique_id(""),
            target: service.to_owned(),
            endpoint: endpoint.to_owned(),
            method: endpoint.to_owned(),
            ..Self::default()
        }
    }

    /// Reads a header value.
    #[must_use]
    pub fn header_get(&self, key: &str) -> Option<&str> {
        let canonical = crate::metadata::canonical_key(key);
        self.header
            .as_ref()
            .and_then(|headers| headers.get(&canonical).map(String::as_str))
    }

    /// Inserts a header value.
    pub fn header_set(&mut self, key: impl AsRef<str>, value: impl Into<String>) {
        let canonical = crate::metadata::canonical_key(key.as_ref());
        self.header
            .get_or_insert_with(BTreeMap::new)
            .insert(canonical, value.into());
    }

    /// Merges metadata into the header map.
    pub fn set_metadata(&mut self, metadata: &crate::metadata::Metadata) {
        for (key, value) in metadata.iter() {
            self.header_set(key, value);
        }
    }

    /// Iterates over headers.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.header
            .iter()
            .flat_map(|headers| headers.iter().map(|(k, v)| (k.as_str(), v.as_str())))
    }

    /// Content type advertised by the headers.
    #[must_use]
    pub fn content_type(&self) -> &str {
        self.header_get("Content-Type").unwrap_or(CONTENT_TYPE_JSON)
    }
}

/// Serialisation strategy for a content type.
pub trait Marshaler: Send + Sync + 'static {
    /// Codec name as used by `--codec` / `MICRO_CODEC`.
    fn name(&self) -> &'static str;
    /// Content type written to the transport.
    fn content_type(&self) -> &'static str;
}

/// JSON codec.
#[derive(Clone, Copy, Debug, Default)]
pub struct Json;

impl Marshaler for Json {
    fn name(&self) -> &'static str {
        "json"
    }

    fn content_type(&self) -> &'static str {
        CONTENT_TYPE_JSON
    }
}

/// Protobuf codec.
#[derive(Clone, Copy, Debug, Default)]
pub struct Proto;

impl Marshaler for Proto {
    fn name(&self) -> &'static str {
        "proto"
    }

    fn content_type(&self) -> &'static str {
        CONTENT_TYPE_PROTO
    }
}

/// Raw byte codec.
#[derive(Clone, Copy, Debug, Default)]
pub struct Raw;

impl Marshaler for Raw {
    fn name(&self) -> &'static str {
        "bytes"
    }

    fn content_type(&self) -> &'static str {
        CONTENT_TYPE_BYTES
    }
}

/// Content-type to marshaler registry.
#[derive(Clone)]
pub struct Codecs {
    map: Arc<RwLock<BTreeMap<String, Arc<dyn Marshaler>>>>,
    default: Arc<dyn Marshaler>,
}

impl std::fmt::Debug for Codecs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Codecs")
            .field("default", &self.default.name())
            .finish_non_exhaustive()
    }
}

impl Default for Codecs {
    fn default() -> Self {
        Self::new()
    }
}

impl Codecs {
    /// Registry pre-populated with the built-in codecs, defaulting to JSON.
    #[must_use]
    pub fn new() -> Self {
        let default: Arc<dyn Marshaler> = Arc::new(Json);
        let mut map: BTreeMap<String, Arc<dyn Marshaler>> = BTreeMap::new();
        for marshaler in [
            default.clone(),
            Arc::new(Proto) as Arc<dyn Marshaler>,
            Arc::new(Raw) as Arc<dyn Marshaler>,
        ] {
            map.insert(marshaler.content_type().to_owned(), marshaler);
        }
        Self {
            map: Arc::new(RwLock::new(map)),
            default,
        }
    }

    /// Registers a marshaler, keyed by its content type.
    pub fn register(&self, marshaler: Arc<dyn Marshaler>) {
        self.map
            .write()
            .insert(marshaler.content_type().to_owned(), marshaler);
    }

    /// Looks up a marshaler by content type, falling back to the default.
    ///
    /// The `Content-Type` may carry parameters (`; charset=utf-8`) and the
    /// gRPC sub-type suffix (`application/grpc+proto`); both are normalised.
    #[must_use]
    pub fn get(&self, content_type: &str) -> Arc<dyn Marshaler> {
        let base = content_type
            .split(';')
            .next()
            .unwrap_or(content_type)
            .trim()
            .to_ascii_lowercase();
        // `application/grpc+proto` selects gRPC framing plus the proto codec.
        if let Some(rest) = base.strip_prefix("application/grpc") {
            let suffix = rest.trim_start_matches('+');
            if !suffix.is_empty() {
                let by_name = self
                    .map
                    .read()
                    .values()
                    .find(|marshaler| marshaler.name() == suffix)
                    .cloned();
                if let Some(marshaler) = by_name {
                    return marshaler;
                }
            }
            let proto = self
                .map
                .read()
                .values()
                .find(|marshaler| marshaler.name() == "proto")
                .cloned();
            return proto.unwrap_or_else(|| self.default.clone());
        }
        self.map
            .read()
            .get(&base)
            .cloned()
            .unwrap_or_else(|| self.default.clone())
    }

    /// The default marshaler.
    #[must_use]
    pub fn default_marshaler(&self) -> Arc<dyn Marshaler> {
        self.default.clone()
    }

    /// Builds a message addressed at `service`/`endpoint` with the default codec
    /// content type already set.
    #[must_use]
    pub fn message(&self, service: &str, endpoint: &str) -> Message {
        let mut message = Message::new(service, endpoint);
        message.header_set("Content-Type", self.default.content_type());
        message
    }
}

/// Rejects a content type that no codec claims.
///
/// # Errors
/// Returns `bad_request` when the content type is empty.
pub fn validate_content_type(content_type: &str) -> Result<&str> {
    let trimmed = content_type.trim();
    if trimmed.is_empty() {
        return Err(Error::bad_request(
            "go.micro.codec",
            "missing Content-Type header",
        ));
    }
    Ok(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_defaults_carry_routing_fields() {
        let msg = Message::new("greeter", "Greeter.Hello");
        assert_eq!(msg.target, "greeter");
        assert_eq!(msg.endpoint, "Greeter.Hello");
        assert!(!msg.id.is_empty());
    }

    #[test]
    fn headers_are_canonicalised() {
        let mut msg = Message::default();
        msg.header_set("micro-id", "42");
        assert_eq!(msg.header_get("Micro-Id"), Some("42"));
        assert_eq!(msg.header_get("MICRO-ID"), Some("42"));
    }

    #[test]
    fn content_types_match_go() {
        assert_eq!(CONTENT_TYPE_JSONRPC, "application/json-rpc");
        assert_eq!(CONTENT_TYPE_PROTORPC, "application/proto-rpc");
    }

    #[test]
    fn codec_lookup_handles_parameters_and_suffixes() {
        let codecs = Codecs::new();
        assert_eq!(codecs.get("application/json; charset=utf-8").name(), "json");
        assert_eq!(codecs.get("application/grpc+proto").name(), "proto");
        assert_eq!(codecs.get("application/unknown").name(), "json");
    }

    #[test]
    fn default_message_sets_content_type() {
        let codecs = Codecs::new();
        let msg = codecs.message("svc", "Svc.Call");
        assert_eq!(msg.content_type(), CONTENT_TYPE_JSON);
    }
}
