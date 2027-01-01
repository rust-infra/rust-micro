# `rust-micro`

**Website:** <https://rust-micro.0x81.uk/>

An idiomatic Rust port of [`go-micro`](https://github.com/micro/go-micro) v5,
excluding the `agent` (LLM/MCP) module.

It implements Go-compatible `mucp` headers, codecs, error envelopes, registry
records, and external driver protocols for the paths covered by its
interoperability suite. See the suite docs for test adapters and coverage limits.

**v0.1 Alpha** focuses on correctness and reproducible evidence for implemented
features. It does not claim complete go-micro module parity or production
hardening; unimplemented drivers and hardening work are listed in
[`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md) §5.

```rust
use rust_micro::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct HelloRequest { pub name: String }

#[derive(Serialize, Deserialize)]
pub struct HelloResponse { pub greeting: String }

#[derive(Default)]
pub struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse { greeting: format!("hello {}", req.name) })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    let service = Greeter::service_builder().build()?;
    service.run().await
}
```

## Quick start

```bash
# terminal 1
cargo run --example greeter                       # mDNS + HTTP on an ephemeral port
```

```bash
# terminal 2 (with greeter running)
cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'
cargo run -p micro-cli -- services                 # registry listing
cargo run -p micro-cli -- describe greeter --latest --json
cargo run -p micro-cli -- describe greeter --version 1.0.0 --json
cargo run -p micro-cli -- generate proto/greeter.proto --out-dir generated --service-dir services --json
cargo run -p micro-cli -- plugins                  # driver availability
cargo run -p micro-cli --features plugins -- plugins # compile external drivers into the CLI
```

Every runnable example, including the HTTP gateway, protobuf backend,
OpenTelemetry collection, metrics/Prometheus, etcd, and Consul startup
commands, is documented in
[`examples/README.md`](examples/README.md).

For an HTTP gateway, run `cargo run --example http_gateway` alongside the
greeter. It listens on `127.0.0.1:8080` and forwards
`POST /api` calls through the registry, using the `Micro-Service` and
`Micro-Endpoint` headers to select the target:

```bash
curl -sS -X POST http://127.0.0.1:8080/api \
  -H 'Micro-Service: greeter' \
  -H 'Micro-Endpoint: Greeter.Hello' \
  -H 'Content-Type: application/json' \
  -d '{"name":"rust"}'
```

JSON requests return the gateway envelope; non-JSON requests (including
`application/protobuf`) are forwarded raw with their content type preserved.
Run `cargo run --example proto_greeter` instead of `greeter` when exercising the
protobuf path; it uses the generated `.proto` bindings and supports both codecs.

External registry examples are also available. Start etcd or Consul first, then
run the matching feature-gated example:

```bash
docker compose up -d etcd consul

# run in separate terminals
cargo run --features etcd --example etcd_registry
cargo run --features consul --example consul_registry
```

The gateway and caller must use the same registry and address, for example
`MICRO_REGISTRY=etcd MICRO_REGISTRY_ADDRESS=127.0.0.1:2379 cargo run --features etcd --example http_gateway`.

`micro stream` targets services that register a stream handler; the greeter
example exposes unary endpoints only. See
[`docs/recipes/stream.md`](docs/recipes/stream.md).

Configuration follows `go-micro`: `--registry`, `--transport`, `--broker`,
`--server_address`, or `MICRO_REGISTRY`, `MICRO_TRANSPORT`, ... (flags win over
environment). For TLS transports, `--tls_ca`, `--tls_cert`, and `--tls_key`
load PEM files for server verification and client certificates; the CLI
defaults `--tls_server_name` to the called service for `call`, `stream`, and
`health`.

## Library API

`micro-cli` is also a library; the `micro` binary is a thin wrapper. Reuse its
generation, scaffolding, describe, and client helpers from your own tooling:

```rust
use micro_cli::{generate, scaffold};

fn main() -> micro_cli::Result<()> {
    let output = generate::run(&generate::Options {
        protos: vec!["proto/greeter.proto".into()],
        ..generate::Options::default()
    })?;
    println!("wrote {}", output.bindings.display());

    struct BusinessTemplate;
    impl scaffold::Template for BusinessTemplate {
        fn files(&self, options: &scaffold::Options) -> micro_cli::Result<Vec<scaffold::File>> {
            Ok(vec![scaffold::File {
                path: "src/business.rs".into(),
                contents: format!("// {}\n", options.name),
            }])
        }
    }
    scaffold::run(&scaffold::Options::new("orders"), &BusinessTemplate)?;
    Ok(())
}
```

If you are using Codex, Claude Code, or another coding agent, start with the
Agent Skill at [`skills/rust-micro/SKILL.md`](skills/rust-micro/SKILL.md) or the
task recipes at [`docs/recipes/README.md`](docs/recipes/README.md). New
projects scaffolded with `micro new` also include the skill at
`.claude/skills/rust-micro/SKILL.md`. Install it in an existing project with:

```bash
micro skill install            # current project
micro skill install --dir ~    # all projects (~/.claude/skills)
micro skill install --force    # replace an existing, modified copy
```

Without `--force`, an existing skill with different contents is reported as a
conflict and left untouched.

The facade exposes feature flags for `jwt`, `otel`, `grpc`, `etcd`, `consul`,
`nats`, `redis`, `rabbitmq`, `kafka`, and `sql`. Applications using a feature-gated
driver call `rust_micro::register_plugins()` before building the runtime config.
The CLI registers enabled plugins on startup; `micro-cli` has matching driver
features and an aggregate `plugins` feature.

The `etcd` feature (and aggregate plugin features) builds etcd's protobuf
bindings and therefore needs `protoc`. If it is not installed, use the vendored
binary:

```bash
export PROTOC="$(cargo run --quiet --manifest-path tests/proto-interop/dumper/Cargo.toml -- --print-protoc)"
cargo clippy -p rust-micro --all-features
```

## Workspace

| crate | role |
| :--- | :--- |
| [`rust-micro`](src/lib.rs) | facade, 1:1 module paths (`rust_micro::registry`, ...) |
| [`micro-core`](crates/micro-core) | the kernel: core modules and built-in drivers |
| [`micro-macros`](crates/micro-macros) | `#[handler]` / `#[service]` |
| [`micro-build`](crates/micro-build) | `.proto` codegen for `build.rs` and `micro generate` (prost + vendored protoc) |
| [`micro-plugins`](crates/micro-plugins) | gRPC, etcd, Consul, NATS, Redis, RabbitMQ, Kafka, sqlx |
| [`micro-cli`](crates/micro-cli) | the `micro` binary |
| [`tests/go-interop`](tests/go-interop) | Go <-> Rust conformance harness |
| [`tests/plugin-interop`](tests/plugin-interop) | M5 infrastructure and Go <-> Rust plugin matrix |
| [`tests/proto-interop`](tests/proto-interop) | `micro-build` vs `protoc-gen-micro` comparison |

Built-in drivers need no external process: `mdns` / `memory` registry,
`http` (HTTP/1.1 + H2C, with optional length-framed H2C) / `memory` transport,
`http` / `memory` broker,
`file` / `memory` store and cache, JSON config with file watching, `noop` /
HS256 and Go-compatible RS256 JWT auth. The client and server expose
bidirectional streams, `service::Group`
manages services that share a registry and broker, `web::Service` hosts an axum
router (including WebSocket routes), and `api::Gateway` provides `rpc`, `api`,
`event`, and `proxy` modes. The `api` mode routes `POST /api` from the
`Micro-Service` and `Micro-Endpoint` headers, returns a JSON envelope with
`service`, `endpoint`, and `body`/`error` for JSON requests, and forwards
non-JSON requests (including protobuf) as raw bytes, while `rpc` keeps the raw
payload for every content type.
Generated `.proto` handlers and clients support both protobuf and JSON, with
`Content-Type` selecting the codec (canonical proto3 JSON via the embedded
descriptor, matching go-micro).

Raw H2C follows go-micro's DATA-chunk convention. Use
`MICRO_HTTP_VERSION=h2c-framed` between Rust peers (or the interop adapter) for
length-prefixed messages, empty bodies, structured stream errors, and EOS.
Raw H2C unary calls half-close after one message and reassemble split DATA
frames until EOS.

## Building offline

This checkout was built on a machine without network access, so it carries a
local, **git-ignored** `.cargo/config.toml` that replaces crates.io with `.vendor`
and sets `offline = true`.

* On a networked machine nothing extra is needed: `.cargo/config.toml` is not
  committed, so cargo resolves from crates.io normally.
* To reproduce the offline setup elsewhere: `scripts/vendor.sh`, then
  `cp .cargo/config.toml.example .cargo/config.toml`.

## Documentation

* [`skills/rust-micro/SKILL.md`](skills/rust-micro/SKILL.md) — the Agent Skill
  for Claude Code and other agent CLIs.
* [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md) — the plan of
  record: design decisions, wire protocol contract, code style, and milestones.
* [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — condensed architecture,
  protocol contract, and style rules.
* [`docs/ARCHITECTURE.html`](docs/ARCHITECTURE.html) — the architecture diagram
  as a standalone HTML page.
* [`docs/ARCHITECTURE.png`](docs/ARCHITECTURE.png) — a rendered PNG of the
  architecture diagram.
* [`docs/CODE_STYLE.md`](docs/CODE_STYLE.md) — Rust style, lints, and the
  `tracing` observability standard.
* [`docs/STATUS.md`](docs/STATUS.md) — what is implemented, what is blocked, and
  why.
* [`docs/recipes/README.md`](docs/recipes/README.md) — task-oriented recipes for
  unary endpoints, streams, pub/sub, middleware, auth, state, testing, proto
  generation, and external drivers.

## Checks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./tests/go-interop/run.sh
./tests/proto-interop/run.sh
./tests/plugin-interop/run.sh   # Docker-backed M5 matrix
cargo test -p micro-cli --test cli_describe -- --ignored # multicast-capable interface
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```
