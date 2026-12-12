//! Built-in `Debug.*` endpoints, compatible with `micro health` / `micro stats`.

use std::{
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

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
    let state = server.state();

    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Health",
        |ctx: Context, _body: Bytes| async move {
            if is_proto(&ctx) {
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
    let stats_state = Arc::clone(&state);

    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Stats",
        move |ctx: Context, _body: Bytes| {
            let state = Arc::clone(&stats_state);
            let service = name.clone();
            let node = id.clone();
            let transport = transport.clone();
            let endpoints = Arc::clone(&endpoint_source);
            let log_level = log_level.clone();
            async move {
                if is_proto(&ctx) {
                    let (requests, errors) = state.counts();
                    let stats = ProtoStatsResponse {
                        timestamp: unix_secs(SystemTime::now()),
                        started: state.started_unix_secs(),
                        uptime: state.uptime_secs(),
                        memory: 0,
                        threads: 0,
                        gc: 0,
                        requests,
                        errors,
                    };
                    return crate::codec::proto::encode(&stats);
                }
                let stats = Stats {
                    service,
                    node,
                    uptime: started.elapsed().as_secs(),
                    endpoints: endpoints(),
                    transport,
                    log_level,
                };
                crate::codec::json::encode(&stats)
            }
        },
    )));

    let trace_service = server.name().to_owned();
    let trace_state = Arc::clone(&state);
    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Trace",
        move |ctx: Context, body: Bytes| {
            let state = Arc::clone(&trace_state);
            let service = trace_service.clone();
            async move {
                if is_proto(&ctx) {
                    let request = crate::codec::proto::decode::<ProtoTraceRequest>(&body)
                        .unwrap_or_else(|_| ProtoTraceRequest { id: String::new() });
                    let spans = state
                        .spans(&request.id)
                        .into_iter()
                        .map(|span| ProtoSpan {
                            trace: span.trace,
                            id: span.id,
                            parent: span.parent,
                            name: span.name,
                            started: span.started,
                            duration: span.duration,
                            metadata: span.metadata,
                            span_type: span.span_type,
                        })
                        .collect();
                    return crate::codec::proto::encode(&ProtoTraceResponse { spans });
                }
                let trace = Trace {
                    id: ctx.id().to_owned(),
                    service,
                    endpoint: "Debug.Trace".to_owned(),
                    metadata: ctx.metadata().to_map(),
                };
                crate::codec::json::encode(&trace)
            }
        },
    )));
}

fn is_proto(ctx: &Context) -> bool {
    ctx.value("Content-Type").is_some_and(|content_type| {
        content_type == crate::codec::CONTENT_TYPE_PROTO
            || content_type == "application/proto"
            || content_type.starts_with("application/grpc+proto")
    })
}

fn unix_secs(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoHealthResponse {
    #[prost(string, tag = "1")]
    status: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoStatsResponse {
    #[prost(uint64, tag = "1")]
    timestamp: u64,
    #[prost(uint64, tag = "2")]
    started: u64,
    #[prost(uint64, tag = "3")]
    uptime: u64,
    #[prost(uint64, tag = "4")]
    memory: u64,
    #[prost(uint64, tag = "5")]
    threads: u64,
    #[prost(uint64, tag = "6")]
    gc: u64,
    #[prost(uint64, tag = "7")]
    requests: u64,
    #[prost(uint64, tag = "8")]
    errors: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoTraceRequest {
    #[prost(string, tag = "1")]
    id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoTraceResponse {
    #[prost(message, repeated, tag = "1")]
    spans: Vec<ProtoSpan>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoSpan {
    #[prost(string, tag = "1")]
    trace: String,
    #[prost(string, tag = "2")]
    id: String,
    #[prost(string, tag = "3")]
    parent: String,
    #[prost(string, tag = "4")]
    name: String,
    #[prost(uint64, tag = "5")]
    started: u64,
    #[prost(uint64, tag = "6")]
    duration: u64,
    #[prost(btree_map = "string, string", tag = "7")]
    metadata: std::collections::BTreeMap<String, String>,
    #[prost(int32, tag = "8")]
    span_type: i32,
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::*;
    use crate::{
        codec,
        registry::{Registry, memory::MemoryRegistry},
        server::{HandlerFunc, Options, Server},
        transport::{Message, Transport, memory::MemoryTransport},
    };

    #[tokio::test]
    async fn proto_stats_and_trace_match_go_shapes() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..Options::new("debug")
        }));
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");

        let mut socket = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Message::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "trace-1");
        frame.body = Bytes::from_static(b"hi");
        socket.send(frame).await.expect("send");
        let _ = socket.recv().await.expect("recv");

        let mut context = Context::new("debug");
        context.set_value("Content-Type", codec::CONTENT_TYPE_PROTO);
        let stats = server
            .handler("Debug.Stats")
            .expect("stats")
            .handle(context.clone(), Bytes::new())
            .await
            .expect("stats response");
        let stats = codec::proto::decode::<ProtoStatsResponse>(&stats).expect("decode stats");
        assert!(stats.started > 0);
        assert!(stats.requests >= 1);

        let body = codec::proto::encode(&ProtoTraceRequest {
            id: "trace-1".to_owned(),
        })
        .expect("encode trace request");
        let trace = server
            .handler("Debug.Trace")
            .expect("trace")
            .handle(context, body)
            .await
            .expect("trace response");
        let trace = codec::proto::decode::<ProtoTraceResponse>(&trace).expect("decode trace");
        assert_eq!(trace.spans.len(), 1);
        assert_eq!(trace.spans[0].name, "Echo.Call");
        assert_eq!(trace.spans[0].trace, "trace-1");

        server.stop().await.expect("stop");
    }
}
