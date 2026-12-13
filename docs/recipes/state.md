# Share Application State

`#[rust_micro::service]` constructs a fresh `Default` receiver for every
request. That is safe for stateless handlers, but it is the wrong place for a
database pool, cache client, or mutable counter.

Use a custom `Handler` with an `Arc` when the handler needs shared state.

## Stateful Handler

```rust
use std::{collections::BTreeMap, sync::Arc};

use rust_micro::{
    bytes::Bytes,
    codec,
    prelude::*,
    registry::{Endpoint, schema_value_of},
    server::Handler,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct HelloRequest {
    pub name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HelloResponse {
    pub greeting: String,
}

struct AppState {
    prefix: String,
}

struct HelloHandler {
    state: Arc<AppState>,
}

#[rust_micro::async_trait]
impl Handler for HelloHandler {
    fn endpoint(&self) -> &str {
        "Greeter.Hello"
    }

    fn registry_endpoint(&self) -> Endpoint {
        Endpoint {
            name: self.endpoint().to_owned(),
            request: Some(schema_value_of::<HelloRequest>()),
            response: Some(schema_value_of::<HelloResponse>()),
            metadata: BTreeMap::new(),
        }
    }

    async fn handle(&self, _ctx: Context, body: Bytes) -> Result<Bytes> {
        let request: HelloRequest = codec::json::decode(&body)?;
        let response = HelloResponse {
            greeting: format!("{} {}", self.state.prefix, request.name),
        };
        codec::json::encode(&response)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let state = Arc::new(AppState {
        prefix: "hello".to_owned(),
    });
    let service = Service::builder()
        .name("greeter")
        .handle(Arc::new(HelloHandler {
            state: Arc::clone(&state),
        }))
        .build()?;
    service.run().await
}
```

## When To Use This

- A `sqlx` pool, Redis client, HTTP client, or configuration object must be
  shared across requests.
- The handler needs a mutable counter, cache, or other process-local state.
- The handler must be generic over a state type that `Default` cannot create.

For stateless business logic, keep using `#[service]`; it is less code and
generates endpoint schemas automatically.

## Agent Checklist

- Never put a `PgPool`, `Mutex`, or other runtime object in a `#[service]`
  receiver and assume it survives between calls.
- Implement `Handler::registry_endpoint` if clients or tooling need request and
  response schemas.
- Use `tokio::sync` types when state crosses `.await`; do not hold a `std` or
  `parking_lot` guard across an await.
- Register the handler with `Service::builder().handle(...)`.
- Add a test that calls the endpoint twice and verifies the state is shared.
