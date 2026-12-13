# Generate a Service From `.proto`

Use `micro-build` when the service contract is protobuf-first or must match an
existing Go `protoc-gen-micro` service. The generator emits prost message types,
a server trait, typed client stubs, and an optional JSON descriptor.

## Layout

```text
greeter/
├── build.rs
├── Cargo.toml
├── proto/
│   └── greeter.proto
└── src/
    └── main.rs
```

## proto/greeter.proto

```proto
syntax = "proto3";

package greeter;

option go_package = "example.com/greeter;greeter";

message HelloRequest {
  string name = 1;
}

message HelloResponse {
  string greeting = 1;
}

service Greeter {
  rpc Hello(HelloRequest) returns (HelloResponse);
}
```

## Cargo.toml

```toml
[package]
name = "greeter"
version = "0.1.0"
edition = "2024"

[dependencies]
prost = "0.14"
rust-micro = "0.1"
tokio = { version = "1", features = ["full"] }

[build-dependencies]
micro-build = "0.1"
```

## build.rs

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

`emit_json(true)` writes `rust_micro.json` into `OUT_DIR`. It lists service
names, endpoint names, protobuf input/output types, and streaming flags, which
is useful for agent tooling and contract checks.

## src/main.rs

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
        Ok(HelloResponse {
            greeting: format!("hello {}", request.name),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let service = Service::builder().name("greeter").build()?;
    register_greeter(service.server(), Arc::new(Greeter))?;
    service.run().await
}
```

Wrapping the generated file in `mod generated` avoids colliding with the
`rust_micro` crate name when a proto package is also named `rust_micro`.

## Streaming Signatures

The generated trait shape follows the proto:

- unary: `async fn m(&self, ctx, request) -> Result<Response>`
- server stream: `async fn m(&self, ctx, request, stream: &mut Stream) -> Result<()>`
- client stream: `async fn m(&self, ctx, stream: &mut Stream) -> Result<Response>`
- bidirectional: `async fn m(&self, ctx, stream: &mut Stream) -> Result<()>`

Generated client stubs are available as `GreeterClient::new(client, "greeter")`.

## Verify

```bash
cargo build
cargo test
```

The repository's own fixture is
[`proto/greeter.proto`](../../proto/greeter.proto); it covers unary,
client-streaming, server-streaming, and bidirectional RPCs.

## Agent Checklist

- Do not edit `OUT_DIR` files; regenerate them from the `.proto`.
- Add `prost` as a normal dependency; generated message code references it.
- Include every imported proto directory with `.include(...)`.
- Keep `package` and `go_package` stable; they are part of the wire contract.
- If a field, endpoint, or streaming shape changes, rerun the proto interop
  gate in this repository.
