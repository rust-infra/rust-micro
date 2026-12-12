//! Cross-language test utility. The Go interoperability suite starts this
//! binary as a real Rust peer; it is not part of the public API.

#![allow(clippy::print_stdout)]

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use rust_micro::{
    Context, Result, broker,
    bytes::Bytes,
    client::Client,
    cmd::Config,
    codec::{self, CONTENT_TYPE_JSON, CONTENT_TYPE_PROTO},
    registry::Registry,
    selector::RandomSelector,
    server::{HandlerFunc, Stream, StreamHandler},
    service::Service,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
struct HelloRequest {
    name: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct HelloResponse {
    greeting: String,
    trace_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoHelloRequest {
    #[prost(string, tag = "1")]
    name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoHelloResponse {
    #[prost(string, tag = "1")]
    greeting: String,
    #[prost(string, tag = "2")]
    trace_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StreamMessage {
    sequence: i32,
    source: String,
}

struct EchoStream;
struct ErrorStream;

#[async_trait]
impl StreamHandler for EchoStream {
    fn endpoint(&self) -> &str {
        "Greeter.Stream"
    }

    async fn handle(&self, stream: &mut Stream) -> Result<()> {
        let _ = stream.request::<StreamMessage>()?;
        while let Some(message) = stream.recv::<StreamMessage>().await? {
            stream
                .send(&StreamMessage {
                    sequence: message.sequence,
                    source: format!("rust:{}", message.source),
                })
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl StreamHandler for ErrorStream {
    fn endpoint(&self) -> &str {
        "Greeter.StreamError"
    }

    async fn handle(&self, stream: &mut Stream) -> Result<()> {
        let _ = stream.request::<StreamMessage>()?;
        let message = stream.recv::<StreamMessage>().await?.ok_or_else(|| {
            rust_micro::Error::internal_server_error("interop.rust", "expected message")
        })?;
        stream
            .send(&StreamMessage {
                sequence: message.sequence,
                source: "rust:before-error".to_owned(),
            })
            .await?;
        Err(rust_micro::Error::conflict(
            "interop.rust",
            "rust stream conflict",
        ))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::register_plugins();
    rust_micro::logger::init_from_env()?;
    let command = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "server".to_owned());
    match command.as_str() {
        "server" => run_server().await,
        "call-json" => call_json().await,
        "call-headers" => call_headers().await,
        "call-proto" => call_proto().await,
        "health" => call_health().await,
        "stream" => run_stream_client().await,
        "stream-error" => check_stream_error().await,
        "error" => check_errors().await,
        "broker-subscribe" => broker_subscribe().await,
        "broker-publish" => broker_publish().await,
        other => Err(rust_micro::Error::bad_request(
            "interop.rust",
            format!("unknown command {other}"),
        )),
    }
}

async fn call_health() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let response = client
        .call_raw(
            &Context::new("rust-health"),
            &service_name(),
            "Debug.Health",
            Bytes::new(),
            CONTENT_TYPE_PROTO,
        )
        .await?;
    if response.as_ref() != b"\x0a\x02ok" {
        return Err(rust_micro::Error::internal_server_error(
            "interop.rust",
            format!("unexpected Debug.Health protobuf payload: {response:?}"),
        ));
    }
    println!("{{\"status\":\"ok\"}}");
    Ok(())
}

fn config() -> Result<Config> {
    Config::from_env_and_args()
}

fn service_name() -> String {
    std::env::var("INTEROP_SERVICE").unwrap_or_else(|_| "interop-rust".to_owned())
}

fn client_for(config: &Config) -> Result<Client> {
    let registry: Arc<dyn Registry> = config.build_registry()?;
    Ok(Client::new(
        registry,
        Arc::new(RandomSelector),
        config.build_transport()?,
    ))
}

async fn run_server() -> Result<()> {
    let config = config()?;
    let mut builder = Service::builder().name(service_name()).from_config(config);
    builder = builder
        .handle(Arc::new(HandlerFunc::new(
            "Greeter.Hello",
            |ctx, body| async move {
                let request: HelloRequest = codec::json::decode(&body)?;
                codec::json::encode(&HelloResponse {
                    greeting: format!("hello {} from rust", request.name),
                    trace_id: ctx.value("Micro-Auth").unwrap_or(ctx.id()).to_owned(),
                })
            },
        )))
        .handle(Arc::new(HandlerFunc::new(
            "Greeter.ProtoHello",
            |ctx, body| async move {
                let request = codec::proto::decode::<ProtoHelloRequest>(&body)?;
                codec::proto::encode(&ProtoHelloResponse {
                    greeting: format!("hello {} from rust", request.name),
                    trace_id: ctx.value("Micro-Auth").unwrap_or(ctx.id()).to_owned(),
                })
            },
        )))
        .handle(Arc::new(HandlerFunc::new(
            "Error.Forbidden",
            |_ctx, _body| async move {
                Err(rust_micro::Error::forbidden(
                    "interop.rust",
                    "rust forbidden",
                ))
            },
        )))
        .handle_stream(Arc::new(EchoStream));
    builder = builder.handle_stream(Arc::new(ErrorStream));
    let service = builder.build()?;
    service.start().await?;
    let address = service.server().address().unwrap_or_default();
    println!(
        "{}",
        serde_json::json!({"event": "ready", "address": address})
    );
    tokio::signal::ctrl_c().await?;
    service.stop().await
}

async fn call_json() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let context = Context::new(std::env::var("INTEROP_ID").unwrap_or_else(|_| "rust-json".into()));
    let body = codec::json::encode(&HelloRequest {
        name: "go".to_owned(),
    })?;
    let response = client
        .call_raw(
            &context,
            &service_name(),
            "Greeter.Hello",
            body,
            CONTENT_TYPE_JSON,
        )
        .await?;
    let response: HelloResponse = codec::json::decode(&response)?;
    println!("{}", serde_json::to_string(&response).map_err(internal)?);
    Ok(())
}

async fn call_headers() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let context = Context::new("rust-headers");
    let body = codec::json::encode(&HelloRequest {
        name: "go".to_owned(),
    })?;
    let response = client
        .call_raw(
            &context,
            &service_name(),
            "Greeter.Headers",
            body,
            CONTENT_TYPE_JSON,
        )
        .await?;
    let response: serde_json::Value = codec::json::decode(&response)?;
    println!("{}", serde_json::to_string(&response).map_err(internal)?);
    Ok(())
}

async fn call_proto() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let context = Context::new(std::env::var("INTEROP_ID").unwrap_or_else(|_| "rust-proto".into()));
    let body = codec::proto::encode(&ProtoHelloRequest {
        name: "go".to_owned(),
    })?;
    let response = client
        .call_raw(
            &context,
            &service_name(),
            "Greeter.ProtoHello",
            body,
            CONTENT_TYPE_PROTO,
        )
        .await?;
    let response = codec::proto::decode::<ProtoHelloResponse>(&response)?;
    println!(
        "{}",
        serde_json::to_string(&serde_json::json!({
            "greeting": response.greeting,
            "trace_id": response.trace_id,
        }))
        .map_err(internal)?
    );
    Ok(())
}

async fn run_stream_client() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let context =
        Context::new(std::env::var("INTEROP_ID").unwrap_or_else(|_| "rust-stream".into()));
    let initial = StreamMessage {
        sequence: 0,
        source: "handshake".to_owned(),
    };
    let endpoint =
        std::env::var("INTEROP_ENDPOINT").unwrap_or_else(|_| "Greeter.Stream".to_owned());
    let mut stream = client
        .stream_raw(
            &context,
            &service_name(),
            &endpoint,
            codec::json::encode(&initial)?,
            CONTENT_TYPE_JSON,
        )
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let first_request = StreamMessage {
        sequence: 1,
        source: "rust".to_owned(),
    };
    stream.send(&first_request).await?;
    let first = stream.recv::<StreamMessage>().await?.ok_or_else(eof)?;
    let second_request = StreamMessage {
        sequence: 2,
        source: "rust".to_owned(),
    };
    stream.send(&second_request).await?;
    let second = stream.recv::<StreamMessage>().await?.ok_or_else(eof)?;
    stream.close().await?;
    println!(
        "{}",
        serde_json::to_string(&serde_json::json!([first, second])).map_err(internal)?
    );
    Ok(())
}

async fn check_stream_error() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let context = Context::new("rust-stream-error");
    let initial = StreamMessage {
        sequence: 0,
        source: "handshake".to_owned(),
    };
    let endpoint =
        std::env::var("INTEROP_ENDPOINT").unwrap_or_else(|_| "Greeter.StreamError".to_owned());
    let mut stream = client
        .stream_raw(
            &context,
            &service_name(),
            &endpoint,
            codec::json::encode(&initial)?,
            CONTENT_TYPE_JSON,
        )
        .await?;
    stream
        .send(&StreamMessage {
            sequence: 1,
            source: "rust".to_owned(),
        })
        .await?;
    let first = stream.recv::<StreamMessage>().await?.ok_or_else(eof)?;
    let error = expected_error(stream.recv_raw().await, "stream conflict")?;
    if error.code != 409 {
        return Err(rust_micro::Error::internal_server_error(
            "interop.rust",
            format!("unexpected stream error code {}", error.code),
        ));
    }
    stream.close().await?;
    println!(
        "{}",
        serde_json::to_string(&serde_json::json!({
            "first": first,
            "error": error,
        }))
        .map_err(internal)?
    );
    Ok(())
}

async fn check_errors() -> Result<()> {
    let config = config()?;
    let client = client_for(&config)?;
    let context = Context::new("rust-errors");
    let forbidden = expected_error(
        client
            .call_raw(
                &context,
                &service_name(),
                "Greeter.Forbidden",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await,
        "forbidden",
    )?;
    let missing = expected_error(
        client
            .call_raw(
                &context,
                &service_name(),
                "Greeter.NotFound",
                Bytes::new(),
                CONTENT_TYPE_JSON,
            )
            .await,
        "missing",
    )?;
    if forbidden.code != 403 || missing.code != 404 {
        return Err(rust_micro::Error::internal_server_error(
            "interop.rust",
            format!(
                "unexpected error codes: {} and {}",
                forbidden.code, missing.code
            ),
        ));
    }
    println!(
        "{}",
        serde_json::to_string(&serde_json::json!({
            "forbidden": forbidden,
            "missing": missing,
        }))
        .map_err(internal)?
    );
    Ok(())
}

fn eof() -> rust_micro::Error {
    rust_micro::Error::internal_server_error("interop.rust", "unexpected end of stream")
}

fn internal(error: serde_json::Error) -> rust_micro::Error {
    rust_micro::Error::internal_server_error("interop.rust", error.to_string())
}

fn expected_error<T>(result: Result<T>, label: &str) -> Result<rust_micro::Error> {
    match result {
        Ok(_) => Err(rust_micro::Error::internal_server_error(
            "interop.rust",
            format!("expected {label} error"),
        )),
        Err(error) => Ok(error),
    }
}

async fn broker_subscribe() -> Result<()> {
    let config = config()?;
    let registry: Arc<dyn Registry> = config.build_registry()?;
    let broker = config.build_broker_with_registry(Arc::clone(&registry))?;
    let broker_string = broker.string();
    broker.connect().await?;
    let topic = std::env::var("INTEROP_TOPIC").unwrap_or_else(|_| "interop.events".into());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe(
            &topic,
            broker::handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await?;
    println!(
        "{}",
        serde_json::json!({
            "event": "ready",
            "broker": broker_string,
            "topic": topic,
        })
    );
    let message = tokio::time::timeout(Duration::from_secs(20), rx.recv())
        .await
        .map_err(|_| {
            rust_micro::Error::timeout("interop.rust", "timed out waiting for broker event")
        })?
        .ok_or_else(|| {
            rust_micro::Error::internal_server_error("interop.rust", "broker channel closed")
        })?;
    println!(
        "{}",
        serde_json::to_string(&serde_json::json!({
            "body": String::from_utf8_lossy(&message.body),
            "header": message.header,
        }))
        .map_err(internal)?
    );
    broker.disconnect().await?;
    Ok(())
}

async fn broker_publish() -> Result<()> {
    let config = config()?;
    let registry = config.build_registry()?;
    let broker = config.build_broker_with_registry(Arc::clone(&registry))?;
    broker.connect().await?;
    let topic = std::env::var("INTEROP_TOPIC").unwrap_or_else(|_| "interop.events".into());
    let body = std::env::var("INTEROP_BODY").unwrap_or_else(|_| "from-rust".into());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match broker
            .publish(
                &topic,
                broker::Message {
                    header: std::collections::BTreeMap::from([(
                        "X-Interop".to_owned(),
                        "rust".to_owned(),
                    )]),
                    body: Bytes::from(body.clone()),
                },
            )
            .await
        {
            Ok(()) => break,
            Err(err) if Instant::now() < deadline => {
                tracing::debug!(error = %err, "waiting for broker subscriber");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => return Err(err),
        }
    }
    println!(
        "{}",
        serde_json::json!({"event": "published", "topic": topic})
    );
    broker.disconnect().await?;
    Ok(())
}
