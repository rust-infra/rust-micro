# Add a Unary Endpoint

Use `#[rust_micro::service]` when one request produces one response. The macro
generates routing, JSON decode/encode, endpoint schemas, and
`Greeter::service_builder()`.

## Cargo.toml

```toml
[package]
name = "greeter"
version = "0.1.0"
edition = "2024"

[dependencies]
rust-micro = "0.1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

## src/main.rs

```rust
use rust_micro::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct HelloRequest {
    pub name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HelloResponse {
    pub greeting: String,
    pub request_id: String,
}

#[derive(Default)]
pub struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {}", req.name),
            request_id: ctx.id().to_owned(),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    let service = Greeter::service_builder().build()?;
    service.run().await
}
```

## Verify

```bash
cargo run
```

In another terminal:

```bash
micro call greeter Greeter.Hello '{"name":"rust"}'
```

When working inside this repository, use:

```bash
cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'
```

## Macro Rules

- The receiver type must implement `Default`.
- Only `pub async fn` methods become endpoints.
- The request argument is owned, for example `HelloRequest`, not
  `&HelloRequest`.
- The return type must be `Result<T>`.
- `T` must implement `Serialize` and `Deserialize`; the extra `Deserialize`
  bound is used to infer response schemas.
- Method `hello_world` becomes endpoint `Greeter.HelloWorld`.

## Shared State

`#[service]` constructs `Greeter::default()` for every request. Do not put a
database pool, mutable counter, or other shared state in the receiver; it will
be recreated. Use a custom `Handler` with an `Arc` for state, as shown in
[state.md](state.md).

## Agent Checklist

- Add a method to the existing `#[service]` impl block instead of writing a
  manual router.
- Keep payloads owned and derive both `Serialize` and `Deserialize`.
- Use `ctx.id()` for the request id instead of generating a new one.
- Return `rust_micro::errors::Error` values for failures; do not panic.
- If the service grows state, switch to the stateful handler pattern.
