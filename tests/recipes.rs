#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::field_reassign_with_default,
    dead_code
)]
//! Compile and behavior checks for the task recipes in `docs/recipes`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use rust_micro::{
    auth::{NoopAuth, Resource, handler_wrapper},
    broker::{self, memory::MemoryBroker},
    bytes::Bytes,
    cmd::Config,
    prelude::*,
    registry::memory::MemoryRegistry,
    server::{HandlerWrapper, Stream},
    transport::memory::MemoryTransport,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct HelloRequest {
    name: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct HelloResponse {
    greeting: String,
    request_id: String,
}

#[derive(Default)]
struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {}", req.name),
            request_id: ctx.id().to_owned(),
        })
    }
}

fn memory_config() -> Config {
    Config {
        server_address: "127.0.0.1:0".to_owned(),
        ..Config::default()
    }
}

fn memory_service() -> Result<Service> {
    Greeter::service_builder()
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(memory_config())
        .build()
}

#[tokio::test]
async fn unary_round_trip_with_memory_drivers() -> Result<()> {
    let service = memory_service()?;
    service.start().await?;
    let result: Result<HelloResponse> = service
        .client()
        .call(
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "rust".to_owned(),
            },
        )
        .await;
    service.stop().await?;

    let response = result?;
    assert_eq!(response.greeting, "hello rust");
    assert!(!response.request_id.is_empty());
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct ChatMessage {
    text: String,
}

struct ChatStream;

#[rust_micro::async_trait]
impl rust_micro::server::StreamHandler for ChatStream {
    fn endpoint(&self) -> &str {
        "Chat.Stream"
    }

    async fn handle(&self, stream: &mut Stream) -> Result<()> {
        let _ = stream.request::<ChatMessage>()?;
        while let Some(message) = stream.recv::<ChatMessage>().await? {
            stream
                .send(&ChatMessage {
                    text: format!("echo: {}", message.text),
                })
                .await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn stream_round_trip_with_memory_drivers() -> Result<()> {
    let service = Service::builder()
        .name("chat")
        .handle_stream(Arc::new(ChatStream))
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(memory_config())
        .build()?;
    service.start().await?;

    let ctx = Context::new(rust_micro::util::unique_id(""));
    let result = async {
        let mut stream = service
            .client()
            .stream(
                &ctx,
                "chat",
                "Chat.Stream",
                &ChatMessage {
                    text: "open".to_owned(),
                },
            )
            .await?;
        stream
            .send(&ChatMessage {
                text: "one".to_owned(),
            })
            .await?;
        let reply = stream.recv::<ChatMessage>().await?.ok_or_else(|| {
            Error::internal_server_error("recipe", "stream ended without a reply")
        })?;
        stream.close().await?;
        Ok::<_, Error>(reply.text)
    }
    .await;
    service.stop().await?;

    assert_eq!(result?, "echo: one");
    Ok(())
}

#[derive(Serialize)]
struct UserCreated {
    id: String,
}

#[tokio::test]
async fn pubsub_delivers_the_event_json() -> Result<()> {
    let service = Service::builder()
        .name("events")
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(memory_config())
        .build()?;
    service.start().await?;

    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = service
        .subscribe(
            "user.created",
            broker::handler(move |event| {
                let sender = sender.clone();
                async move {
                    let _ = sender.send(event);
                }
            }),
        )
        .await?;

    let ctx = Context::new(rust_micro::util::unique_id(""));
    let result = async {
        service
            .publish(
                &ctx,
                "user.created",
                &UserCreated {
                    id: "42".to_owned(),
                },
            )
            .await?;
        let event = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
            .await
            .map_err(|err| Error::timeout("recipe", err.to_string()))?
            .ok_or_else(|| Error::internal_server_error("recipe", "event was not delivered"))?;
        Ok::<_, Error>(event)
    }
    .await;
    subscriber.unsubscribe().await?;
    service.stop().await?;

    let event = result?;
    assert_eq!(event.topic, "user.created");
    let payload: serde_json::Value = serde_json::from_slice(&event.message.body)
        .map_err(|err| Error::internal_server_error("recipe", err.to_string()))?;
    assert_eq!(payload["id"], "42");
    Ok(())
}

struct CountingHandler {
    inner: Arc<dyn Handler>,
    count: Arc<AtomicUsize>,
}

#[rust_micro::async_trait]
impl Handler for CountingHandler {
    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    async fn handle(&self, ctx: Context, body: Bytes) -> Result<Bytes> {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.inner.handle(ctx, body).await
    }
}

fn counting(count: Arc<AtomicUsize>) -> HandlerWrapper {
    Arc::new(move |inner: Arc<dyn Handler>| {
        Arc::new(CountingHandler {
            inner,
            count: Arc::clone(&count),
        }) as Arc<dyn Handler>
    })
}

#[tokio::test]
async fn handler_wrapper_sees_each_call() -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let service = Greeter::service_builder()
        .wrap_handler(counting(Arc::clone(&count)))
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(memory_config())
        .build()?;
    service.start().await?;

    let result: Result<HelloResponse> = service
        .client()
        .call(
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "middleware".to_owned(),
            },
        )
        .await;
    service.stop().await?;

    assert_eq!(result?.greeting, "hello middleware");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn auth_wrapper_requires_a_token() -> Result<()> {
    let resource = Resource {
        name: "greeter".to_owned(),
        kind: "service".to_owned(),
        endpoint: String::new(),
    };
    let service = Greeter::service_builder()
        .wrap_handler(handler_wrapper(Arc::new(NoopAuth), resource, "read"))
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(memory_config())
        .build()?;
    service.start().await?;

    let unauthenticated: Result<HelloResponse> = service
        .client()
        .call(
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "anonymous".to_owned(),
            },
        )
        .await;
    let mut ctx = Context::new(rust_micro::util::unique_id(""));
    ctx.set_value("Authorization", "Bearer alice");
    let authenticated: Result<HelloResponse> = service
        .client()
        .call_with_context(
            &ctx,
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "alice".to_owned(),
            },
        )
        .await;
    service.stop().await?;

    assert_eq!(unauthenticated.unwrap_err().code, 401);
    assert_eq!(authenticated?.greeting, "hello alice");
    Ok(())
}

struct StatefulHandler {
    prefix: Arc<String>,
}

#[rust_micro::async_trait]
impl Handler for StatefulHandler {
    fn endpoint(&self) -> &str {
        "Stateful.Hello"
    }

    fn registry_endpoint(&self) -> rust_micro::registry::Endpoint {
        rust_micro::registry::Endpoint {
            name: self.endpoint().to_owned(),
            request: Some(rust_micro::registry::schema_value_of::<HelloRequest>()),
            response: Some(rust_micro::registry::schema_value_of::<HelloResponse>()),
            metadata: std::collections::BTreeMap::new(),
        }
    }

    async fn handle(&self, _ctx: Context, body: Bytes) -> Result<Bytes> {
        let request: HelloRequest = rust_micro::codec::json::decode(&body)?;
        rust_micro::codec::json::encode(&HelloResponse {
            greeting: format!("{} {}", self.prefix, request.name),
            request_id: String::new(),
        })
    }
}

#[tokio::test]
async fn stateful_handler_shares_arc_state() -> Result<()> {
    let service = Service::builder()
        .name("stateful")
        .handle(Arc::new(StatefulHandler {
            prefix: Arc::new("shared".to_owned()),
        }))
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(memory_config())
        .build()?;
    service.start().await?;

    let first: HelloResponse = service
        .client()
        .call(
            "stateful",
            "Stateful.Hello",
            &HelloRequest {
                name: "one".to_owned(),
            },
        )
        .await?;
    let second: HelloResponse = service
        .client()
        .call(
            "stateful",
            "Stateful.Hello",
            &HelloRequest {
                name: "two".to_owned(),
            },
        )
        .await?;
    service.stop().await?;

    assert_eq!(first.greeting, "shared one");
    assert_eq!(second.greeting, "shared two");
    Ok(())
}
