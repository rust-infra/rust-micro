#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::field_reassign_with_default,
    dead_code
)]
//! Verifies `#[rust_micro::handler]` end to end: macro expansion, routing,
//! JSON codec, context propagation, and error envelopes.

use std::sync::Arc;

use rust_micro::{
    prelude::*, registry::memory::MemoryRegistry, selector::RandomSelector,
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
    trace_id: String,
}

#[derive(Default)]
struct Greeter;

#[rust_micro::handler]
impl Greeter {
    /// Takes the context explicitly.
    pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {}", req.name),
            trace_id: ctx.id().to_owned(),
        })
    }

    /// Omits the context.
    pub async fn echo(&self, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: req.name,
            trace_id: String::new(),
        })
    }

    /// Returns a structured error, which must survive the wire.
    pub async fn fail(&self, _req: HelloRequest) -> Result<HelloResponse> {
        Err(Error::forbidden("greeter", "no access"))
    }

    /// Not public: must not become an endpoint.
    async fn helper(&self) -> Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct ServiceGreeter;

#[rust_micro::service(name = "service-greeter")]
impl ServiceGreeter {
    pub async fn hello(&self, _ctx: Context, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("service {}", req.name),
            trace_id: String::new(),
        })
    }
}

#[derive(Default)]
struct DefaultNamedService;

#[rust_micro::service]
impl DefaultNamedService {
    pub async fn ping(&self, _request: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: "pong".to_owned(),
            trace_id: String::new(),
        })
    }
}

fn wire() -> (Arc<MemoryRegistry>, Arc<MemoryTransport>) {
    (
        Arc::new(MemoryRegistry::new()),
        Arc::new(MemoryTransport::new()),
    )
}

async fn started(registry: Arc<MemoryRegistry>, transport: Arc<MemoryTransport>) -> Service {
    let service = Service::builder()
        .name("greeter")
        .version("1.0.0")
        .registry(registry as Arc<dyn Registry>)
        .transport(transport as Arc<dyn Transport>)
        .build()
        .expect("build");

    service
        .handle(Arc::new(HandlerFunc::new(
            "Manual.Call",
            |_ctx, body| async move { Ok(body) },
        )))
        .expect("manual handler");

    for handler in Greeter::handlers() {
        service.handle(handler).expect("handler");
    }

    service.start().await.expect("start");
    service
}

#[tokio::test]
async fn macro_generates_one_endpoint_per_public_method() {
    for endpoint in [
        "Manual.Call",
        "Greeter.Hello",
        "Greeter.Echo",
        "Greeter.Fail",
    ] {
        assert!(
            Greeter::endpoints().contains(&endpoint) || endpoint == "Manual.Call",
            "missing endpoint {endpoint}"
        );
    }

    let names = Greeter::endpoints();
    assert_eq!(names.len(), 3);
    assert!(!names.iter().any(|name| name.contains("Helper")));
}

#[tokio::test]
async fn calls_through_the_generated_stubs() {
    let (registry, transport) = wire();
    let service = started(Arc::clone(&registry), Arc::clone(&transport)).await;

    let client = rust_micro::client::Client::new(
        registry as Arc<dyn Registry>,
        Arc::new(RandomSelector),
        transport as Arc<dyn Transport>,
    );

    let response: HelloResponse = client
        .call(
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "rust".to_owned(),
            },
        )
        .await
        .expect("call");
    assert_eq!(response.greeting, "hello rust");
    assert!(!response.trace_id.is_empty());

    let echoed: HelloResponse = client
        .call(
            "greeter",
            "Greeter.Echo",
            &HelloRequest {
                name: "echo".to_owned(),
            },
        )
        .await
        .expect("call");
    assert_eq!(echoed.greeting, "echo");

    service.stop().await.expect("stop");
}

#[tokio::test]
async fn propagates_metadata_into_the_context() {
    let (registry, transport) = wire();
    let service = started(Arc::clone(&registry), Arc::clone(&transport)).await;

    let client = rust_micro::client::Client::new(
        registry as Arc<dyn Registry>,
        Arc::new(RandomSelector),
        transport as Arc<dyn Transport>,
    );

    let mut ctx = Context::new("request-42");
    ctx.set_value("X-Test", "value");

    let response: HelloResponse = client
        .call_with_context(
            &ctx,
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "ctx".to_owned(),
            },
        )
        .await
        .expect("call");
    assert_eq!(response.trace_id, "request-42");

    service.stop().await.expect("stop");
}

#[tokio::test]
async fn remote_errors_keep_their_code_and_detail() {
    let (registry, transport) = wire();
    let service = started(Arc::clone(&registry), Arc::clone(&transport)).await;

    let client = rust_micro::client::Client::new(
        registry as Arc<dyn Registry>,
        Arc::new(RandomSelector),
        transport as Arc<dyn Transport>,
    );

    let error = client
        .call::<_, HelloResponse>(
            "greeter",
            "Greeter.Fail",
            &HelloRequest {
                name: "nope".to_owned(),
            },
        )
        .await
        .expect_err("error");

    assert_eq!(error.code, 403);
    assert_eq!(error.detail, "no access");
    assert_eq!(error.id, "greeter");

    service.stop().await.expect("stop");
}

#[tokio::test]
async fn unknown_endpoint_is_a_404() {
    let (registry, transport) = wire();
    let service = started(Arc::clone(&registry), Arc::clone(&transport)).await;

    let client = rust_micro::client::Client::new(
        registry as Arc<dyn Registry>,
        Arc::new(RandomSelector),
        transport as Arc<dyn Transport>,
    );

    let error = client
        .call_raw(
            &Context::new("1"),
            "greeter",
            "Greeter.Missing",
            rust_micro::bytes::Bytes::new(),
            rust_micro::codec::CONTENT_TYPE_JSON,
        )
        .await
        .expect_err("missing");
    assert_eq!(error.code, 404);

    service.stop().await.expect("stop");
}

#[test]
fn macro_exposes_endpoint_schemas() {
    let schemas = Greeter::endpoint_schemas();
    assert_eq!(schemas.len(), 3);
    let hello = schemas
        .iter()
        .find(|endpoint| endpoint.name == "Greeter.Hello")
        .expect("hello schema");
    let request = hello.request.as_ref().expect("request schema");
    assert_eq!(request.name, "HelloRequest");
    assert_eq!(request.kind, "HelloRequest");
    assert!(
        request
            .values
            .iter()
            .any(|value| value.name == "name" && value.kind == "string")
    );
    let response = hello.response.as_ref().expect("response schema");
    assert_eq!(response.name, "HelloResponse");
    assert_eq!(response.kind, "HelloResponse");
    for field in ["greeting", "trace_id"] {
        assert!(
            response
                .values
                .iter()
                .any(|value| value.name == field && value.kind == "string"),
            "missing response field {field}"
        );
    }

    let handler = Greeter::handlers()
        .into_iter()
        .find(|handler| handler.endpoint() == "Greeter.Hello")
        .expect("hello handler");
    let advertised = handler.registry_endpoint();
    assert_eq!(
        advertised.request.as_ref().map(|value| value.name.as_str()),
        Some("HelloRequest")
    );
    assert_eq!(
        advertised
            .response
            .as_ref()
            .map(|value| value.name.as_str()),
        Some("HelloResponse")
    );
}

#[test]
fn service_macro_builds_a_service() {
    let service = ServiceGreeter::service_builder()
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .build()
        .expect("service");
    assert_eq!(service.name(), "service-greeter");
    assert!(
        service
            .server()
            .endpoints()
            .contains(&"ServiceGreeter.Hello".to_owned())
    );
}

#[test]
fn service_macro_without_arguments_generates_builder() {
    let service = DefaultNamedService::service_builder()
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .build()
        .expect("service");
    assert_eq!(service.name(), "DefaultNamedService");
}
