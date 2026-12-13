# Host a Web Service or API Gateway

Use `web::Service` when you already have an `axum::Router` and want rust-micro
to register the HTTP node and renew its TTL. Use `api::Gateway` when clients
should reach RPC services through `/rpc`, `/api`, `/event`, or `/proxy` path
families.

## Cargo.toml

```toml
[dependencies]
axum = "0.8"
rust-micro = "0.1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["full"] }
```

## Web Service

`web::Service` serves a standard `axum::Router` and registers an HTTP node. It
does not impose a handler signature, so normal axum extractors and responses
work.

```rust
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use rust_micro::{
    client::Client,
    prelude::*,
    registry::memory::MemoryRegistry,
    selector::RandomSelector,
    transport::memory::MemoryTransport,
    web,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct GreetQuery {
    name: String,
}

async fn greet(
    State(client): State<Arc<Client>>,
    Query(query): Query<GreetQuery>,
) -> std::result::Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    match client
        .call::<_, serde_json::Value>(
            "greeter",
            "Greeter.Hello",
            &serde_json::json!({ "name": query.name }),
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

#[tokio::main]
async fn main() -> Result<()> {
    let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
    let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
    let client = Client::new(
        Arc::clone(&registry),
        Arc::new(RandomSelector),
        Arc::clone(&transport),
    );

    let router = Router::new()
        .route("/greet", get(greet))
        .with_state(Arc::new(client));
    let service = web::Service::new("web-greeter", router)
        .with_registry(registry)
        .with_address("127.0.0.1:8080");

    service.run().await
}
```

The registry record uses endpoint `web`, node metadata
`protocol=http`, and service metadata `server=web`.

This snippet assumes a `greeter` RPC service is registered in the same registry.
Use the [unary recipe](unary.md) to build it; for an in-process test, share the
same `MemoryRegistry` and `MemoryTransport` instances.

## API Gateway

The gateway needs the same registry, client transport, and broker as the
services it fronts. Wrap its router in `web::Service` to serve and register it.

```rust
use std::sync::Arc;

use rust_micro::{
    api,
    broker::{Broker, memory::MemoryBroker},
    client::Client,
    cmd::Config,
    prelude::*,
    registry::{Registry, memory::MemoryRegistry},
    selector::RandomSelector,
    transport::{Transport, memory::MemoryTransport},
    web,
};

#[tokio::main]
async fn main() -> Result<()> {
    let registry: Arc<dyn Registry> = Arc::new(MemoryRegistry::new());
    let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
    let broker: Arc<dyn Broker> = Arc::new(MemoryBroker::new());

    let backend = Greeter::service_builder()
        .registry(Arc::clone(&registry))
        .transport(Arc::clone(&transport))
        .broker(Arc::clone(&broker))
        .from_config(Config {
            server_address: "127.0.0.1:0".to_owned(),
            ..Config::default()
        })
        .build()?;
    backend.start().await?;

    let client = Client::new(
        Arc::clone(&registry),
        Arc::new(RandomSelector),
        Arc::clone(&transport),
    );
    let gateway = api::Gateway::new("api", Arc::clone(&registry), client, broker);
    let gateway_service = web::Service::new("api", gateway.router())
        .with_registry(registry)
        .with_address("127.0.0.1:8080");

    let gateway_result = gateway_service.run().await;
    let backend_result = backend.stop().await;
    gateway_result?;
    backend_result
}
```

This assumes the `Greeter` service from the [unary recipe](unary.md). The
backend and gateway can also be separate binaries; in that case, use the same
external registry and broker, not independent memory instances.

## Route Contract

| Path family | Method | Behavior |
| --- | --- | --- |
| `/rpc/{service}/{endpoint}` | `POST` | Forward the raw body and `Content-Type`; return the raw RPC response. |
| `/api/{service}/{endpoint}` | `POST` | Validate JSON input; return `{service, endpoint, body}` or `{service, endpoint, error}`. |
| `/event/{topic}` | `POST` | Publish the body through the gateway broker; return `202 Accepted`. |
| `/proxy/{service}/{*path}` | any | Proxy to the selected HTTP node's real address. |

```bash
curl -sS -X POST http://127.0.0.1:8080/rpc/greeter/Greeter.Hello \
  -H 'Content-Type: application/json' \
  -d '{"name":"rust"}'

curl -sS -X POST http://127.0.0.1:8080/api/greeter/Greeter.Hello \
  -H 'Content-Type: application/json' \
  -d '{"name":"rust"}'

curl -sS -X POST http://127.0.0.1:8080/event/user.created \
  -H 'Content-Type: application/json' \
  -d '{"id":"42"}'
```

`/rpc` and `/api` are not aliases. `/rpc` is a transparent RPC forwarder;
`/api` returns the gateway envelope and rejects non-JSON input.

## Proxy Target

`/proxy` expects a registered HTTP service, not a raw RPC endpoint. A
`web::Service` is the normal target:

```rust
use axum::{routing::get, Router};
use rust_micro::web;

let target = web::Service::new(
    "web-target",
    Router::new().route("/hello", get(|| async { "hello" })),
)
.with_registry(registry)
.with_address("127.0.0.1:0");
target.start().await?;
```

Then `GET /proxy/web-target/hello` reaches the target's `/hello` route. The
gateway selects a node from the registry and uses `reqwest` over real HTTP, so
the node address must be dialable from the gateway process.

## Testing the Router Directly

The gateway returns an `axum::Router`, so tests can use `tower::ServiceExt`
without binding a port:

```rust
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use tower::ServiceExt as _;

let response = gateway
    .router()
    .oneshot(
        Request::builder()
            .method("POST")
            .uri("/api/greeter/Greeter.Hello")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"rust"}"#))?,
    )
    .await?;

assert_eq!(response.status(), StatusCode::OK);
let body = to_bytes(response.into_body(), usize::MAX).await?;
```

The full runnable checks are in
[`tests/web_api_recipe.rs`](../../tests/web_api_recipe.rs).

## Agent Checklist

- Keep the gateway, backend, and web target on the same registry; otherwise
  discovery and `/proxy` cannot find them.
- Use `web::Service` for HTTP/WebSocket routes and `Service`/`#[service]` for
  RPC endpoints.
- Do not expect `/rpc` to wrap responses; use `/api` when you need the envelope.
- `/event` needs a working broker, not just a client transport.
- `/proxy` targets must advertise a dialable HTTP address; a memory transport
  node is not reachable by `reqwest`.
- Add CORS, compression, and auth as axum/tower layers; the gateway does not
  install them implicitly.
- Stop the gateway before the backend, and stop web targets before their
  registry is discarded.
