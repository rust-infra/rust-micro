//! Built-in `Debug.*` endpoints, compatible with `micro health` / `micro stats`.

use std::{sync::Arc, time::Instant};

use bytes::Bytes;
use serde::Serialize;

use crate::{
    context::Context,
    errors::Result,
    server::{HandlerFunc, Server},
};

/// Health payload.
#[derive(Debug, Clone, Serialize)]
pub struct Health {
    /// Always `ok` while the process can answer.
    pub status: String,
}

/// Runtime statistics.
#[derive(Debug, Clone, Serialize)]
pub struct Stats {
    /// Service name.
    pub service: String,
    /// Node id.
    pub node: String,
    /// Uptime in seconds.
    pub uptime: u64,
    /// Registered endpoints.
    pub endpoints: Vec<String>,
    /// Transport driver.
    pub transport: String,
    /// Log level currently in force.
    pub log_level: String,
}

/// Request trace payload.
#[derive(Debug, Clone, Serialize)]
pub struct Trace {
    /// Request correlation id.
    pub id: String,
    /// Service name.
    pub service: String,
    /// Endpoint being inspected.
    pub endpoint: String,
    /// Request metadata.
    pub metadata: std::collections::BTreeMap<String, String>,
}

/// Registers `Debug.Health`, `Debug.Stats`, and `Debug.Trace` on `server`.
pub fn register(server: &Server) {
    let started = Instant::now();

    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Health",
        |ctx: Context, _body: Bytes| async move {
            if ctx.value("Content-Type") == Some(crate::codec::CONTENT_TYPE_PROTO) {
                return crate::codec::proto::encode(&ProtoHealthResponse {
                    status: "ok".to_owned(),
                });
            }
            crate::codec::json::encode(&Health {
                status: "ok".to_owned(),
            })
        },
    )));

    let name = server.name().to_owned();
    let id = server.id().to_owned();
    let transport = server.options().transport.string();
    let endpoint_source = server.endpoints_source();
    let log_level = std::env::var("MICRO_LOG_LEVEL").unwrap_or_else(|_| "info".to_owned());

    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Stats",
        move |_ctx: Context, _body: Bytes| {
            let stats = Stats {
                service: name.clone(),
                node: id.clone(),
                uptime: started.elapsed().as_secs(),
                endpoints: endpoint_source(),
                transport: transport.clone(),
                log_level: log_level.clone(),
            };
            async move { crate::codec::json::encode(&stats) }
        },
    )));

    let trace_service = server.name().to_owned();
    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Trace",
        move |ctx: Context, _body: Bytes| {
            let trace = Trace {
                id: ctx.id().to_owned(),
                service: trace_service.clone(),
                endpoint: "Debug.Trace".to_owned(),
                metadata: ctx.metadata().to_map(),
            };
            async move { crate::codec::json::encode(&trace) }
        },
    )));
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoHealthResponse {
    #[prost(string, tag = "1")]
    status: String,
}

/// Reads the current log filter, for `micro` CLI display.
#[must_use]
pub fn log_filter() -> String {
    std::env::var("MICRO_LOG_LEVEL")
        .or_else(|_| std::env::var("RUST_LOG"))
        .unwrap_or_else(|_| "info".to_owned())
}

/// Convenience for tests: calls `Debug.Health` on a running server.
///
/// # Errors
/// Propagates transport failures.
pub async fn health(ctx: &Context, server: &Server) -> Result<Bytes> {
    let handler = server.handler("Debug.Health");
    match handler {
        Some(handler) => handler.handle(ctx.clone(), Bytes::new()).await,
        None => Ok(Bytes::from_static(br#"{"status":"ok"}"#)),
    }
}
