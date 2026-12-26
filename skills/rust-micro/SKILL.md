---
name: rust-micro
description: Build, test, and operate rust-micro services (an idiomatic Rust port of go-micro v5). Use when creating a rust-micro project, adding unary, stream, pub/sub, middleware, auth, or state endpoints, generating code from .proto files, hosting web or API gateways, enabling plugin drivers, or calling and inspecting services with the micro CLI.
---

# rust-micro

`rust-micro` is an idiomatic Rust port of [`go-micro`](https://github.com/micro/go-micro) v5. It preserves Go-compatible `Micro-*` headers, the JSON error envelope, registry records, and driver protocols for the paths covered by its interoperability suite. API docs: <https://docs.rs/rust-micro>.

## Quick start

`Cargo.toml`:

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

`src/main.rs`:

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
    rust_micro::logger::init_from_env()?;
    let service = Greeter::service_builder().build()?;
    service.run().await
}
```

`micro new greeter` scaffolds this layout, an `AGENTS.md`, and this Agent Skill. `cargo run` registers the service over mDNS and serves HTTP on an ephemeral port.

## Generate a service from `.proto`

Use `micro-build` when the contract is protobuf-first or must match an existing Go `protoc-gen-micro` service. The generator emits prost message types, a server trait, typed client stubs, and an optional JSON descriptor that lists services, endpoints, types, and streaming flags. Generated handlers and clients accept both protobuf and JSON: `Content-Type` selects the codec, JSON uses the canonical proto3 mapping from the embedded descriptors, and generated clients use the client's configured content type (JSON by default).

`proto/greeter.proto`:

```proto
syntax = "proto3";

package greeter;

option go_package = "example.com/greeter;greeter";

message HelloRequest { string name = 1; }
message HelloResponse { string greeting = 1; }

service Greeter {
  rpc Hello(HelloRequest) returns (HelloResponse);
}
```

Generate at build time with `build.rs`:

```toml
[dependencies]
prost = "0.14"
rust-micro = "0.1"
tokio = { version = "1", features = ["full"] }

[build-dependencies]
micro-build = "0.1"
```

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    micro_build::Builder::new()
        .include("proto")
        .compile_proto("proto/greeter.proto")
        .emit_json(true)
        .compile()?;
    Ok(())
}
```

Implement the generated trait and register it:

```rust
mod generated {
    include!(concat!(env!("OUT_DIR"), "/rust_micro.rs"));
}

use std::sync::Arc;

use generated::greeter::{HelloRequest, HelloResponse};
use generated::services::{GreeterService, register_greeter};
use rust_micro::prelude::*;

#[derive(Default)]
struct Greeter;

#[rust_micro::async_trait]
impl GreeterService for Greeter {
    async fn hello(&self, _ctx: Context, request: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse { greeting: format!("hello {}", request.name) })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let service = Service::builder().name("greeter").build()?;
    register_greeter(service.server(), Arc::new(Greeter))?;
    service.run().await
}
```

To regenerate without `build.rs`, run:

```bash
micro generate proto/greeter.proto --out-dir src/generated --service-dir src/services --json
```

`micro generate` writes bindings to `src/generated` plus editable service skeletons in `src/services`; existing service files are never overwritten. Wire the modules, then call the one-argument `services::register_<service>(server)` that the CLI scaffold re-exports. The `build.rs` layout above uses the generated two-argument `register_<service>(server, Arc::new(Service))`. Generated client stubs are `GreeterClient::new(client, "greeter")`, and streaming signatures follow the proto. Do not edit generated `OUT_DIR` files, keep `package`/`go_package` stable, and rerun the proto interop gate for contract changes.

## Golden rules

- `#[rust_micro::service(name = "...")]` generates routing, JSON codecs, endpoint schemas, and `Type::service_builder()`. Every public `async fn` becomes `<Type>.<Method>`.
- Handlers take `(req)` or `(ctx, req)` and return `rust_micro::Result<Response>`.
- The receiver must implement `Default`, and a fresh receiver is created per request. Put shared state (pools, caches, counters) in a custom `server::Handler` holding an `Arc`, not in the macro receiver.
- Request and response types derive both `serde::Serialize` and `serde::Deserialize`; the macro infers endpoint schemas from both directions.
- `#[service]` does not generate stream endpoints. Implement `server::StreamHandler` and register it with `Service::builder().handle_stream(Arc::new(...))`.
- Return structured `rust_micro::Error` values; never panic in a handler. Use `tracing`, never `println!`, in service code.
- Do not hold `std` or `parking_lot` locks across `.await`.
- Middleware: `.wrap_handler(wrapper)` on the builder; the first wrapper added is the outermost.
- Auth: enable the `jwt` feature and wrap with `auth::handler_wrapper(auth, resource, access)`.
- External drivers: enable the matching crate feature and call `rust_micro::register_plugins()` before building `cmd::Config`.

## Task recipes

| Task | Recipe |
| --- | --- |
| Add a unary endpoint | [unary.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/unary.md) |
| Add a bidirectional stream | [stream.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/stream.md) |
| Publish and subscribe | [pubsub.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/pubsub.md) |
| Add handler middleware | [middleware.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/middleware.md) |
| Require JWT authentication | [auth.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/auth.md) |
| Share application state | [state.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/state.md) |
| Write deterministic tests | [testing.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/testing.md) |
| Generate a service from `.proto` | [proto.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/proto.md) |
| Build a custom tool with the library | [library.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/library.md) |
| Enable etcd, NATS, and other drivers | [plugins.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/plugins.md) |
| Host a web service or gateway | [web-api.md](https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/web-api.md) |

## micro CLI

```bash
micro new <name> [--dir <dir>]                         # scaffold a service + AGENTS.md + skill
micro generate <proto>... [--out-dir <dir>] [--service-dir <dir>] [--json]
micro skill install [--dir <dir>] [--force]            # install this skill into a project
micro call <service> <endpoint> [json]
micro stream <service> <endpoint> [json]
micro describe <service> [--version <version> | --latest] [--json]
micro services
micro health <service>
micro plugins
```

- `micro skill install --dir ~` installs into `~/.claude/skills` so the skill applies to every project.
- `micro describe --json` reports registered versions, endpoints, schemas, and nodes.
- Global flags: `--registry`, `--registry_address`, `--transport`, `--broker`, `--broker_address`, `--server_address`, `--tls_ca`, `--tls_cert`, `--tls_key`, `--tls_server_name`. Every flag has a `MICRO_*` environment variable; flags win.
- For TLS/mTLS transports, pass `--tls_ca`, `--tls_cert`, and `--tls_key` as PEM file paths. `call`, `stream`, and `health` default `--tls_server_name` to the target service; server verification stays enabled.

## Common mistakes

- Registering stream endpoints with `#[rust_micro::service]`; the macro only generates unary handlers.
- Keeping shared state in the macro receiver; it is recreated per request and the state is lost.
- Deriving only `Serialize` on a response type; endpoint schema generation needs `Deserialize` too.
- Using mDNS or a fixed port in tests; use the `memory` registry, transport, and broker with `127.0.0.1:0`.
- Building `api::Gateway` without sharing the backend registry and broker.
- Calling `register_plugins()` after resolving `cmd::Config` drivers.
- Forgetting `Default` on the receiver type.

## Verify

```bash
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test
```

Tests should pass an explicit `Config` via `.from_config(...)`, use the `memory` drivers, and bind `127.0.0.1:0`. Do not depend on multicast, external services, or `tokio::time::sleep` for synchronization.

## References

- API docs: <https://docs.rs/rust-micro>
- Architecture and protocol rules: <https://github.com/rust-infra/rust-micro/blob/main/docs/ARCHITECTURE.md>
- Task recipes: <https://github.com/rust-infra/rust-micro/tree/main/docs/recipes>
- Runnable examples: <https://github.com/rust-infra/rust-micro/tree/main/examples>
