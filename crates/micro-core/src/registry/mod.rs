//! Service discovery.
//!
//! Wire types (`Service`, `Node`, `Endpoint`, `Value`) are serialised with the
//! exact JSON field names `go-micro.dev/v5/registry` uses, so a Rust service and
//! a Go service see each other in `mdns`, `etcd` and `consul`.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::errors::Result;

pub(crate) fn deserialize_null_default<'de, D, T>(
    deserializer: D,
) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

pub mod memory;
pub mod merge;
pub(crate) mod registrar;
mod schema;

#[cfg(feature = "mdns")]
pub mod dns;

#[cfg(feature = "mdns")]
pub mod mdns;

pub use schema::value_of as schema_value_of;

/// A described value (endpoint argument/return schema).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Value {
    /// Type name.
    #[serde(default)]
    pub name: String,
    /// Go type name.
    #[serde(rename = "type", default)]
    pub kind: String,
    /// Nested values for structs/slices.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub values: Vec<Value>,
}

impl Value {
    /// Builds a leaf value.
    #[must_use]
    pub fn new(name: &str, kind: &str) -> Self {
        Self {
            name: name.to_owned(),
            kind: kind.to_owned(),
            values: Vec::new(),
        }
    }
}

/// A callable endpoint exposed by a service.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Endpoint {
    /// `Struct.Method`.
    #[serde(default)]
    pub name: String,
    /// Request schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<Value>,
    /// Response schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<Value>,
    /// Endpoint metadata.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub metadata: BTreeMap<String, String>,
}

/// One running instance of a service.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    /// Unique node id.
    #[serde(default)]
    pub id: String,
    /// `host:port` the server listens on.
    #[serde(default)]
    pub address: String,
    /// Node metadata (`transport`, `broker`, `server`, `protocol`, ...).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub metadata: BTreeMap<String, String>,
}

/// A registered service.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Service {
    /// Service name, e.g. `greeter`.
    #[serde(default)]
    pub name: String,
    /// Version, e.g. `latest`.
    #[serde(default)]
    pub version: String,
    /// Service metadata.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub metadata: BTreeMap<String, String>,
    /// Endpoints.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub endpoints: Vec<Endpoint>,
    /// Nodes.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub nodes: Vec<Node>,
}

impl Service {
    /// Looks up an endpoint by name.
    #[must_use]
    pub fn endpoint(&self, name: &str) -> Option<&Endpoint> {
        self.endpoints.iter().find(|endpoint| endpoint.name == name)
    }

    /// First node address, if any.
    #[must_use]
    pub fn address(&self) -> Option<&str> {
        self.nodes.first().map(|node| node.address.as_str())
    }
}

/// Registry event kind; numeric values match Go's `registry.EventType`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "i32", into = "i32")]
pub enum EventType {
    /// Service created.
    #[default]
    Create = 0,
    /// Service updated.
    Update = 1,
    /// Service deleted.
    Delete = 2,
}

impl From<i32> for EventType {
    fn from(value: i32) -> Self {
        match value {
            1 => Self::Update,
            2 => Self::Delete,
            _ => Self::Create,
        }
    }
}

impl From<EventType> for i32 {
    fn from(value: EventType) -> Self {
        value as Self
    }
}

/// A change notification.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Event id.
    #[serde(default)]
    pub id: String,
    /// Change kind.
    #[serde(rename = "type", default)]
    pub kind: EventType,
    /// Unix seconds.
    #[serde(default)]
    pub timestamp: i64,
    /// Affected service.
    #[serde(default)]
    pub service: Option<Service>,
}

/// Registration options.
#[derive(Clone, Debug, Default)]
pub struct RegisterOptions {
    /// Time to live in seconds; `0` means the registry default.
    pub ttl: u64,
    /// Domain used by `mdns`.
    pub domain: String,
}

/// Lookup options.
#[derive(Clone, Debug, Default)]
pub struct GetOptions;

/// Listing options.
#[derive(Clone, Debug, Default)]
pub struct ListOptions;

/// Deregistration options.
#[derive(Clone, Debug, Default)]
pub struct DeregisterOptions;

/// Watch options.
#[derive(Clone, Debug, Default)]
pub struct WatchOptions {
    /// Restrict events to one service.
    pub service: String,
    /// Domain used by `mdns`.
    pub domain: String,
}

/// A watch stream.
#[async_trait]
pub trait Watcher: Send + Sync {
    /// Next event; `None` when the watch was stopped.
    async fn next(&mut self) -> Result<Option<Event>>;
    /// Stops the watch.
    async fn stop(&mut self) -> Result<()>;
}

/// Service discovery provider.
#[async_trait]
pub trait Registry: Send + Sync + 'static {
    /// Prepares the registry.
    async fn init(&self) -> Result<()>;
    /// Registers a service instance.
    async fn register(&self, service: Service, opts: RegisterOptions) -> Result<()>;
    /// Removes a service instance.
    async fn deregister(&self, service: Service) -> Result<()>;
    /// Returns a service with all known nodes.
    async fn get_service(&self, name: &str) -> Result<Service>;
    /// Returns every registered version with its nodes.
    async fn get_services(&self, name: &str) -> Result<Vec<Service>> {
        Ok(vec![self.get_service(name).await?])
    }
    /// Lists every registered service name.
    async fn list_services(&self) -> Result<Vec<Service>>;
    /// Watches registry changes.
    async fn watch(&self, opts: WatchOptions) -> Result<Box<dyn Watcher>>;
    /// Driver name.
    fn string(&self) -> String;
}

/// Default registry: `mdns` when the feature is on, otherwise `memory`.
#[must_use]
pub fn default_registry() -> std::sync::Arc<dyn Registry> {
    #[cfg(feature = "mdns")]
    {
        std::sync::Arc::new(mdns::MdnsRegistry::new())
    }
    #[cfg(not(feature = "mdns"))]
    {
        std::sync::Arc::new(memory::MemoryRegistry::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_json_matches_go_field_names() {
        let service = Service {
            name: "greeter".to_owned(),
            version: "1.0.0".to_owned(),
            endpoints: vec![Endpoint {
                name: "Greeter.Hello".to_owned(),
                request: Some(Value::new("HelloRequest", "HelloRequest")),
                ..Endpoint::default()
            }],
            nodes: vec![Node {
                id: "greeter-1".to_owned(),
                address: "127.0.0.1:8080".to_owned(),
                ..Node::default()
            }],
            ..Service::default()
        };

        let json = serde_json::to_string(&service).expect("serialize");
        assert!(json.contains("\"name\":\"greeter\""));
        assert!(json.contains(
            "\"request\":{\"name\":\"HelloRequest\",\"type\":\"HelloRequest\",\"values\":[]}"
        ));

        let decoded: Service = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(decoded, service);
    }

    #[test]
    fn service_json_accepts_go_null_collections() {
        let service: Service = serde_json::from_str(
            r#"{"name":"go-etcd","version":"v1","metadata":null,"endpoints":null,
                "nodes":[{"id":"go-1","address":"127.0.0.1:1","metadata":null}]}"#,
        )
        .expect("go null collections");
        assert_eq!(service.name, "go-etcd");
        assert_eq!(service.nodes[0].address, "127.0.0.1:1");
        assert!(service.metadata.is_empty());
        assert!(service.endpoints.is_empty());
    }

    #[test]
    fn event_type_is_numeric_on_the_wire() {
        let event = Event {
            id: "1".to_owned(),
            kind: EventType::Delete,
            timestamp: 1,
            service: None,
        };
        let json = serde_json::to_string(&event).expect("serialize");
        assert!(json.contains("\"type\":2"));
    }
}
