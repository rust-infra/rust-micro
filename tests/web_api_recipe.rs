#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::field_reassign_with_default,
    dead_code
)]
//! Compile and behavior checks for `docs/recipes/web-api.md`.

use std::sync::Arc;

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Query, State},
    http::{Request, StatusCode, Uri},
    routing::get,
};
use rust_micro::{
    api, broker::memory::MemoryBroker, cmd::Config, prelude::*, registry::memory::MemoryRegistry,
    selector::RandomSelector, transport::memory::MemoryTransport, web,
};
use serde::{Deserialize, Serialize};
use tower::ServiceExt as _;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct HelloRequest {
    name: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct HelloResponse {
    greeting: String,
}

#[derive(Default)]
struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {}", req.name),
        })
    }
}

struct Backend {
    registry: Arc<dyn Registry>,
    transport: Arc<dyn Transport>,
    broker: Arc<dyn Broker>,
    service: Service,
}

async fn start_backend() -> Result<Backend> {
    let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
    let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
    let broker: Arc<dyn Broker> = Arc::new(MemoryBroker::new());
    let service = Greeter::service_builder()
        .registry(Arc::clone(&registry))
        .transport(Arc::clone(&transport))
        .broker(Arc::clone(&broker))
        .from_config(Config {
            server_address: "127.0.0.1:0".to_owned(),
            ..Config::default()
        })
        .build()?;
    service.start().await?;
    Ok(Backend {
        registry,
        transport,
        broker,
        service,
    })
}

#[derive(Deserialize)]
struct GreetQuery {
    name: String,
}

async fn greet(
    State(client): State<Arc<Client>>,
    Query(query): Query<GreetQuery>,
) -> std::result::Result<Json<HelloResponse>, (StatusCode, Json<serde_json::Value>)> {
    match client
        .call(
            "greeter",
            "Greeter.Hello",
            &HelloRequest { name: query.name },
        )
        .await
    {
        Ok(response) => Ok(Json(response)),
        Err(err) => Err((
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.detail })),
        )),
    }
}

#[tokio::test]
async fn web_service_calls_the_backend() -> Result<()> {
    let backend = start_backend().await?;
    let client = Client::new(
        Arc::clone(&backend.registry),
        Arc::new(RandomSelector),
        Arc::clone(&backend.transport),
    );
    let router = Router::new()
        .route("/greet", get(greet))
        .with_state(Arc::new(client));
    let service = web::Service::new("web-greeter", router)
        .with_registry(Arc::clone(&backend.registry))
        .with_address("127.0.0.1:0");
    service.start().await?;

    let address = service.address().expect("web address");
    let response: HelloResponse = reqwest::get(format!("http://{address}/greet?name=rust"))
        .await
        .expect("request")
        .error_for_status()
        .expect("status")
        .json()
        .await
        .expect("json");
    assert_eq!(response.greeting, "hello rust");

    let record = backend.registry.get_service("web-greeter").await?;
    assert_eq!(record.nodes.len(), 1);
    assert_eq!(
        record.nodes[0].metadata.get("protocol").map(String::as_str),
        Some("http")
    );

    service.stop().await?;
    backend.service.stop().await?;
    Ok(())
}

async fn response_body(response: axum::response::Response) -> Vec<u8> {
    to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body")
        .to_vec()
}

#[tokio::test]
async fn gateway_supports_all_four_modes() -> Result<()> {
    let backend = start_backend().await?;
    let target = web::Service::new(
        "web-target",
        Router::new().route("/hello", get(|uri: Uri| async move { uri.to_string() })),
    )
    .with_registry(Arc::clone(&backend.registry))
    .with_address("127.0.0.1:0");
    target.start().await?;

    let client = Client::new(
        Arc::clone(&backend.registry),
        Arc::new(RandomSelector),
        Arc::clone(&backend.transport),
    );
    let gateway = api::Gateway::new(
        "api",
        Arc::clone(&backend.registry),
        client,
        Arc::clone(&backend.broker),
    );
    let app = gateway.router();

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/rpc/greeter/Greeter.Hello")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"rust"}"#))
                .expect("request"),
        )
        .await
        .expect("rpc response");
    assert_eq!(response.status(), StatusCode::OK);
    let rpc: HelloResponse =
        serde_json::from_slice(&response_body(response).await).expect("rpc json");
    assert_eq!(rpc.greeting, "hello rust");

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api")
                .header("micro-service", "greeter")
                .header("micro-endpoint", "Greeter.Hello")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"rust"}"#))
                .expect("request"),
        )
        .await
        .expect("api response");
    assert_eq!(response.status(), StatusCode::OK);
    let api: serde_json::Value =
        serde_json::from_slice(&response_body(response).await).expect("api json");
    assert_eq!(api["service"], "greeter");
    assert_eq!(api["endpoint"], "Greeter.Hello");
    assert_eq!(api["body"]["greeting"], "hello rust");

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/event/user.created")
                .body(Body::from("hello"))
                .expect("request"),
        )
        .await
        .expect("event response");
    assert_eq!(response.status(), StatusCode::ACCEPTED);

    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/proxy/web-target/hello?name=rust")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("proxy response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = response_body(response).await;
    assert_eq!(String::from_utf8_lossy(&body), "/hello?name=rust");

    target.stop().await?;
    backend.service.stop().await?;
    Ok(())
}
