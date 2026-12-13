# Require JWT Authentication

Use the `jwt` feature and `auth::handler_wrapper` when endpoints must require a
bearer token and an authorization rule.

## Cargo.toml

```toml
[dependencies]
rust-micro = { version = "0.1", features = ["jwt"] }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
```

## Complete Example

```rust
use std::sync::Arc;

use rust_micro::{
    auth::{Account, Auth, JwtAuth, Resource, Rule, handler_wrapper},
    broker::memory::MemoryBroker,
    cmd::Config,
    prelude::*,
    registry::memory::MemoryRegistry,
    transport::memory::MemoryTransport,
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

#[derive(Default)]
pub struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {}", req.name),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let resource = Resource {
        name: "greeter".to_owned(),
        kind: "service".to_owned(),
        endpoint: String::new(),
    };
    let auth = Arc::new(
        JwtAuth::new(b"dev-secret".to_vec(), "example.issuer").with_rules(vec![Rule {
            id: "alice-read".to_owned(),
            scope: "alice".to_owned(),
            resource: resource.clone(),
            access: "read".to_owned(),
            priority: 0,
        }]),
    );

    let service = Greeter::service_builder()
        .wrap_handler(handler_wrapper(Arc::clone(&auth), resource, "read"))
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(Config {
            server_address: "127.0.0.1:0".to_owned(),
            ..Config::default()
        })
        .build()?;

    service.start().await?;

    let token = auth
        .generate(&Account {
            id: "alice".to_owned(),
            ..Account::default()
        })
        .await?;
    let mut ctx = Context::new(rust_micro::util::unique_id(""));
    ctx.set_value("Authorization", format!("Bearer {}", token.access_token));

    let response: HelloResponse = service
        .client()
        .call_with_context(
            &ctx,
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "rust".to_owned(),
            },
        )
        .await?;
    tracing::info!(greeting = %response.greeting, "authenticated call");

    service.stop().await
}
```

## Rules

- A request with no token gets `401 Unauthorized`.
- A valid token without a matching rule gets `403 Forbidden`.
- A rule matches when its scope is `*`, the account id, or one of the account
  scopes.
- An empty `resource.endpoint` matches every endpoint on the service.
- Empty `resource.kind` matches every resource kind.

For per-endpoint policies, write a wrapper that builds the `Resource` from
`inner.endpoint()` before delegating to `handler_wrapper`, or install separate
wrappers per endpoint.

## Production Notes

- Read the signing secret from a secret manager or environment variable; never
  commit it.
- Use `JwtAuth::rs256` for Go Micro's RS256 plugin shape.
- Keep token TTL short and use `with_ttl` when the default 900 seconds is not
  appropriate.
- Add tests for missing, expired, tampered, and unauthorized tokens.

## Agent Checklist

- The `Auth` trait must be in scope to call `generate` or `verify`.
- Set the token in `Context` metadata as `Authorization: Bearer <token>`.
- Do not log the raw token.
- Wrap the service once with a service-wide resource, or explicitly per
  endpoint; do not assume the wrapper infers the endpoint from the request.
