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

## Generate Without `build.rs`

The `micro` CLI wraps the same generator for checked-in or explicitly
regenerated output:

```bash
micro generate proto/greeter.proto \
  --out-dir src/generated \
  --service-dir src/services \
  --json
```

`--include <dir>` is repeatable. If no include path is given, the parent
directories of the input protos are used. The default output directory is
`src/generated`; service scaffolds default to `src/services`. CLI output uses
paths relative to the generated files, so it does not require `OUT_DIR`:

```text
src/
├── generated/
│   ├── _prost.rs
│   ├── demo.v1.rs
│   ├── rust_micro.rs
│   └── rust_micro.json   # with --json
└── services/
    ├── greeter_service.rs
    └── mod.rs
```

`greeter_service.rs` is an editable implementation skeleton for the proto
service. Existing service files and `services/mod.rs` are never overwritten, so
implementations survive regeneration. Each generated method returns a
structured 500 error until you replace the stub. When a generator upgrade adds
new scaffold fields, regenerate into a clean directory or add those fields to
existing service files manually.

Wire the generated modules from `src/main.rs` or `src/lib.rs`:

```rust
mod generated {
    include!("generated/rust_micro.rs");
}
mod services;
```

Register the generated scaffold without putting the implementation in
`main.rs`:

```rust
use rust_micro::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let service = Service::builder().name(services::Greeter::NAME).build()?;
    services::register_greeter(service.server())?;
    service.run().await
}
```

Each generated service scaffold exposes the default registry name as
`Greeter::NAME`. Edit the constant in the scaffold if the deployed service name
differs from the proto service name.

Keep using `micro_build::Builder` in `build.rs` when generation should happen
automatically during Cargo builds.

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

## JSON and Protobuf

Generated handlers and clients support both protobuf and JSON, matching
`go-micro`:

- The request `Content-Type` selects the codec: `application/json` (or any
  `+json` type such as `application/grpc+json`) uses the canonical proto3 JSON
  mapping; any other content type keeps protobuf, which is also the handler
  default when the header is missing.
- `micro-build` embeds `rust_micro_descriptor.bin` next to the generated
  bindings and exposes `proto_json_schema()`. JSON requests are converted to
  the generated prost messages through the method's request/response
  descriptors (lowerCamelCase or proto field names accepted; unknown fields
  rejected; default response fields omitted).
- Generated clients use `Client::options().content_type` (JSON by default,
  matching go-micro). Set `Options { content_type: CONTENT_TYPE_PROTO.into(),
  .. }` on the client to call with protobuf.
- Streaming handlers attach the schema to the stream, so `request_proto`,
  `recv_proto`, and `send_proto` follow the stream's content type.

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
- Keep `rust_micro_descriptor.bin` next to the generated bindings; the JSON
  codec reads it through `include_bytes!`.
- Include every imported proto directory with `.include(...)`.
- Keep `package` and `go_package` stable; they are part of the wire contract.
- If a field, endpoint, or streaming shape changes, rerun the proto interop
  gate in this repository.
