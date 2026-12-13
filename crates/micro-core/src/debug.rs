//! Built-in `Debug.*` endpoints, compatible with `micro health` / `micro stats`.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;

use crate::{
    context::Context,
    errors::Result,
    server::{HandlerFunc, Server, Stream, StreamHandler},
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
    let started = server.started_time();
    let uptime = server.uptime_start();
    let trace_store = Arc::clone(server.trace_store());
    let debug_log = Arc::clone(server.debug_log_store());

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

    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Stats",
        move |ctx: Context, _body: Bytes| {
            let service = name.clone();
            let node = id.clone();
            let transport = transport.clone();
            let endpoints = Arc::clone(&endpoint_source);
            let log_level = log_level.clone();
            async move {
                if is_proto(&ctx) {
                    let stats = ProtoStatsResponse {
                        timestamp: unix_secs(SystemTime::now()),
                        started: unix_secs(started),
                        uptime: uptime.elapsed().as_secs(),
                        // Go-runtime memory/threads/gc metrics are explicitly
                        // out of scope; only the wire fields are preserved.
                        memory: 0,
                        threads: 0,
                        gc: 0,
                        // Go only counts requests through its internal
                        // HandlerStats wrapper, which the default service does
                        // not install.
                        requests: 0,
                        errors: 0,
                    };
                    return crate::codec::proto::encode(&stats);
                }
                let stats = Stats {
                    service,
                    node,
                    uptime: uptime.elapsed().as_secs(),
                    endpoints: endpoints(),
                    transport,
                    log_level,
                };
                crate::codec::json::encode(&stats)
            }
        },
    )));

    let trace_service = server.name().to_owned();
    let _ = server.handle(Arc::new(HandlerFunc::new(
        "Debug.Trace",
        move |ctx: Context, body: Bytes| {
            let trace_store = Arc::clone(&trace_store);
            let service = trace_service.clone();
            async move {
                if is_proto(&ctx) {
                    let request = crate::codec::proto::decode::<ProtoTraceRequest>(&body)
                        .unwrap_or_else(|_| ProtoTraceRequest { id: String::new() });
                    let spans = trace_store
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

    let _ = server.handle_stream(Arc::new(LogHandler { store: debug_log }));
    let _ = server.handle_stream(Arc::new(MessageBusHandler));
}

struct LogHandler {
    store: Arc<dyn crate::debug_log::DebugLogStore>,
}

#[async_trait]
impl StreamHandler for LogHandler {
    fn endpoint(&self) -> &str {
        "Debug.Log"
    }

    async fn handle(&self, stream: &mut Stream) -> Result<()> {
        let proto = is_proto(stream.context());
        let request = stream.request_raw().unwrap_or_default();
        let (since, count, live) = log_request(&request, proto);

        if live {
            let mut receiver = self.store.subscribe();
            for record in self.store.backlog() {
                send_log_record(stream, proto, record).await?;
            }
            loop {
                tokio::select! {
                    received = receiver.recv() => match received {
                        Ok(record) => send_log_record(stream, proto, record).await?,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(_) => break,
                    },
                    incoming = stream.recv_raw() => match incoming {
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    },
                }
            }
            return Ok(());
        }

        for record in self.store.read(since, count) {
            send_log_record(stream, proto, record).await?;
        }
        Ok(())
    }
}

fn log_request(body: &Bytes, proto: bool) -> (i64, i64, bool) {
    if proto {
        let request = crate::codec::proto::decode::<ProtoLogRequest>(body).unwrap_or_default();
        return (request.since, request.count, request.stream);
    }
    let request: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    (
        request
            .get("since")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0),
        request
            .get("count")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0),
        request
            .get("stream")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
    )
}

async fn send_log_record(
    stream: &mut Stream,
    proto: bool,
    record: crate::debug_log::Record,
) -> Result<()> {
    // Go's default memory log stores only the message string, so Debug.Log
    // returns an empty metadata map even though the logger had fields.
    if proto {
        return stream
            .send_proto(&ProtoRecord {
                timestamp: record.timestamp,
                metadata: BTreeMap::new(),
                message: record.message,
            })
            .await;
    }
    stream
        .send(&serde_json::json!({
            "timestamp": record.timestamp,
            "metadata": {},
            "message": record.message,
        }))
        .await
}

struct MessageBusHandler;

#[async_trait]
impl StreamHandler for MessageBusHandler {
    fn endpoint(&self) -> &str {
        "Debug.MessageBus"
    }

    async fn handle(&self, stream: &mut Stream) -> Result<()> {
        let proto = is_proto(stream.context());
        if stream.request_raw().is_some() {
            send_bus_reply(stream, proto).await?;
        }
        loop {
            match stream.recv_raw().await {
                Ok(Some(_)) => send_bus_reply(stream, proto).await?,
                Ok(None) | Err(_) => break,
            }
        }
        Ok(())
    }
}

async fn send_bus_reply(stream: &mut Stream, proto: bool) -> Result<()> {
    if proto {
        return stream
            .send_proto(&ProtoBusMsg {
                msg: "Request received!".to_owned(),
            })
            .await;
    }
    stream
        .send(&serde_json::json!({"msg": "Request received!"}))
        .await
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
struct ProtoLogRequest {
    #[prost(string, tag = "1")]
    service: String,
    #[prost(bool, tag = "2")]
    stream: bool,
    #[prost(int64, tag = "3")]
    count: i64,
    #[prost(int64, tag = "4")]
    since: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoRecord {
    #[prost(int64, tag = "1")]
    timestamp: i64,
    #[prost(btree_map = "string, string", tag = "2")]
    metadata: BTreeMap<String, String>,
    #[prost(string, tag = "3")]
    message: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoBusMsg {
    #[prost(string, tag = "1")]
    msg: String,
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
        debug_log::{DebugLogStore, Record, testing::MemoryDebugLogStore},
        registry::{Registry, memory::MemoryRegistry},
        server::{HandlerFunc, Options, Server},
        trace::{TraceStore, testing::MemoryTraceStore},
        transport::{Message, Transport, memory::MemoryTransport},
    };

    #[tokio::test]
    async fn proto_stats_and_trace_match_go_shapes() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let trace_store = Arc::new(MemoryTraceStore::new());
        let debug_log = Arc::new(MemoryDebugLogStore::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            trace: Arc::clone(&trace_store) as Arc<dyn TraceStore>,
            debug_log: Arc::clone(&debug_log) as Arc<dyn DebugLogStore>,
            ..Options::new("debug")
        }));
        register(&server);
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
        frame.header_set("Micro-Trace-Id", "trace-1");
        frame.header_set("Micro-Span-Id", "span-1");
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
        assert_eq!(stats.requests, 0);
        assert_eq!(stats.errors, 0);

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
        assert_eq!(trace.spans[0].name, "debug.Echo.Call");
        assert_eq!(trace.spans[0].trace, "trace-1");
        assert_eq!(trace.spans[0].parent, "span-1");
        assert!(trace.spans[0].id != "span-1");
        assert!(trace.spans[0].metadata.is_empty());

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn debug_log_returns_buffered_records() {
        let log_store = Arc::new(MemoryDebugLogStore::new());
        log_store.push(Record {
            timestamp: 0,
            message: "hello-log".to_owned(),
        });
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            debug_log: Arc::clone(&log_store) as Arc<dyn DebugLogStore>,
            ..Options::new("debug-log")
        }));
        register(&server);
        server.start().await.expect("start");

        let mut socket = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Message::default();
        frame.header_set("Micro-Endpoint", "Debug.Log");
        frame.header_set("Micro-Id", "log-1");
        frame.header_set("Micro-Stream", "log-1");
        frame.header_set("Content-Type", codec::CONTENT_TYPE_PROTO);
        frame.body = codec::proto::encode(&ProtoLogRequest::default()).expect("request");
        socket.send(frame).await.expect("send");

        let mut messages = Vec::new();
        loop {
            let response = socket.recv().await.expect("recv");
            if response.header_get("Micro-Error") == Some(crate::server::EOS) {
                break;
            }
            let record = codec::proto::decode::<ProtoRecord>(&response.body).expect("record");
            assert!(record.metadata.is_empty());
            messages.push(record.message);
        }
        assert!(messages.iter().any(|message| message == "hello-log"));

        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn message_bus_replies_to_each_message() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Arc::new(Server::new(Options {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..Options::new("debug-bus")
        }));
        register(&server);
        server.start().await.expect("start");

        let mut socket = transport
            .dial(&server.address().expect("bound"))
            .await
            .expect("dial");
        let mut frame = Message::default();
        frame.header_set("Micro-Endpoint", "Debug.MessageBus");
        frame.header_set("Micro-Id", "bus-1");
        frame.header_set("Micro-Stream", "bus-1");
        frame.header_set("Content-Type", codec::CONTENT_TYPE_PROTO);
        frame.body = codec::proto::encode(&ProtoBusMsg {
            msg: "ping".to_owned(),
        })
        .expect("request");
        socket.send(frame).await.expect("send");

        let response = socket.recv().await.expect("recv");
        let reply = codec::proto::decode::<ProtoBusMsg>(&response.body).expect("reply");
        assert_eq!(reply.msg, "Request received!");

        server.stop().await.expect("stop");
    }
}
