# `rust-micro` Architecture & `go-micro` v5 Protocol Specification

> **Core Principle**: Full Rust port of `github.com/micro/go-micro` (v5) excluding `agent` (LLM/MCP), maintaining **100% wire-protocol and registry metadata compatibility** so Go and Rust services interoperate seamlessly and can be continuously cross-verified against official `go-micro/v5`.

## 1. Design Decisions

- **D1 — Wire Compatibility**: 100% compatible with `go-micro` v5 HTTP (`mucp`) headers, codecs, structured JSON errors, and registry schemas (mDNS / Etcd / Consul).
- **D2 — Full Module Parity (No Agent)**: All 19 core modules: `api`, `auth`, `broker`, `cache`, `client`, `cmd`, `codec`, `config`, `debug`, `errors`, `events`, `logger`, `metadata`, `registry`, `selector`, `server`, `service`, `store`, `transport`, `web`.
- **D3 — Runtime `cmd` + Standalone CLI**: Runtime CLI flag & `MICRO_*` env var auto-wiring plus standalone `micro` / `cargo-micro` CLI (`services`, `call`, `stream`, `health`, `new`).
- **D4 — Dual Service Definition**: `micro-build` (`.proto` codegen) + `#[micro::handler]` proc-macro (zero-proto Rust structs with `serde` and automatic Endpoint Schema generation).
- **D5 — Built-in Defaults + Plugin Suite**: All zero-dependency built-in drivers (`mdns`/`memory`, `http`/`memory`, `file`/`memory`, `noop`/`jwt`) plus feature-gated plugins (`grpc`, `etcd`, `consul`, `nats`, `redis`, `rabbitmq`, `kafka`, `postgres`/`mysql`/`sqlite`).
- **D6 — Layered Workspace**: `rust-micro` (facade) + `micro-core` + `micro-macros` + `micro-build` + `micro-plugins` + `micro-cli`.
- **D7 — Context & Wrappers**: Explicit `Context` (`Metadata`/`Deadline`/`Account`, optional in `#[handler]` macro) + native 4 wrapper types + `tower::Layer` bridge.
- **D8 — Web & API Gateway**: `web::Service` mounts `axum::Router` / `tower` HTTP services; `api` implements `rpc`, `proxy`, `event`, and `api` gateway handlers.
- **D9 — Verification Harness**: `tests/go-interop` (real Go `go-micro/v5` bidirectional tests) + `docker-compose.yml` for external middleware integration tests.
- **D10 — Toolchain & Dependencies**: Rust Edition 2024 (Nightly features permitted); pure-Rust async libraries (`rustls`, `sqlx`, `rskafka`, etc.) preferred to avoid native C dependency issues.
- **D11 — Rust Code Style & `tokio` `tracing`**: Idiomatic Rust API guidelines, strict `rustfmt.toml` + `[workspace.lints]` (`clippy -D warnings`, `forbid(unsafe_code)`, zero `unwrap()` in library code), and unified `tokio` `tracing` structured logging & span propagation.

## 2. Wire Protocol Compatibility

### 2.1 RPC Transport Headers (`mucp` over HTTP)
- `Micro-Service`: Target service name (`codec::Message.target`)
- `Micro-Method` / `Micro-Endpoint`: Handler endpoint (`StructName.MethodName`, e.g. `Greeter.Hello`)
- `Micro-Id`: Request correlation ID
- `Micro-Error`: Server-side error string (JSON-encoded `errors::Error`)
- `Micro-Stream` / `Micro-Topic`: Stream / event metadata
- All user `Context` `Metadata` entries propagate transparently as transport headers.

### 2.2 Content-Type Codec Mapping
- `application/protobuf`, `application/octet-stream` -> `proto` / `protorpc`
- `application/json` -> `json`
- `application/json-rpc` -> `jsonrpc`
- `application/grpc`, `application/grpc+proto`, `application/grpc+json` -> `grpc`
- `application/raw` -> `bytes`

### 2.3 Structured Error JSON (`errors::Error`)
```json
{
  "id": "go.micro.server",
  "code": 500,
  "detail": "error message",
  "status": "Internal Server Error"
}
```

### 2.4 mDNS Registry Wire Encoding
`go-micro` encodes `mdnsTxt { service, version, endpoints, metadata }` as:
1. JSON serialization
2. `zlib` compression
3. Lowercase hexadecimal encoding
4. Chunking into <= 255-byte DNS TXT strings

## 3. Code Style & `tracing` Standards

Full specification: [`docs/CODE_STYLE.md`](./CODE_STYLE.md). Summary of the enforced rules:

- **Formatting**: `cargo +nightly fmt --all -- --check` using [`rustfmt.toml`](../rustfmt.toml).
- **Linting**: `cargo clippy --workspace --all-targets --all-features -- -D warnings` with `[workspace.lints]` (`unsafe_code = "forbid"`, `clippy::all` deny, `unwrap_used` / `expect_used` / `panic` / `todo` / `dbg_macro` / `print_stdout` deny).
- **Idiomatic API**: no `get_` prefixes, `as_`/`to_`/`into_`/`try_` conversion semantics, typed builder instead of variadic options, borrowed parameters and `bytes::Bytes` on the hot path.
- **Zero Panics in Libraries**: no `unwrap()`, `panic!()`, `dbg!()`, or `println!()` in library crates; errors use `thiserror` and convert into `errors::Error` via `From`.
- **Observability**: `tracing` is the only logging primitive (no `log`, no `println!`). `micro_core::logger` installs `tracing-subscriber` with `EnvFilter` (`MICRO_LOG_LEVEL` / `RUST_LOG`), `pretty` / `compact` / `json` formats, a reload handle, and user-attachable layers (`tracing-opentelemetry`, `console-subscriber`).
- **Span Rules**: `#[tracing::instrument(name = "rpc.call", skip(self, req), fields(micro.service, micro.endpoint, micro.id), err)]` on every async entry point; `micro.*` structured fields with static messages; `tokio::spawn` must `.instrument(Span::current())` or be owned by a `JoinSet`.
- **Async Safety**: Never hold `std::sync::Mutex` across `.await`; use `tokio_util::sync::CancellationToken` for graceful shutdown and `spawn_blocking` for blocking work.

## 4. Implementation Milestones

Live status, including what is blocked and why: [`docs/STATUS.md`](./STATUS.md).
Full plan of record, with the same design decisions and the code-style standard:
[`docs/IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md).

1. **M1**: Workspace scaffold, `rustfmt.toml`, `[workspace.lints]`, core protocol & runtime (`metadata`, `errors`, `logger`, `codec`, `transport`, `registry`, `selector`, `broker`, `server`, `client`, `debug`, `cmd`, `service`) + Go `go-micro/v5` bidirectional interop tests.
2. **M2**: `micro-macros` (`#[micro::handler]` / `#[micro::service]`), `micro-build` (prost + vendored protoc), and `tower::Layer` bridge.
3. **M3**: State & governance suite (`config`, `store`, `cache`, `auth`, `events`).
4. **M4**: `web` (Axum Router/WebSocket integration), `api` gateway, and `micro-cli`.
5. **M5**: `micro-plugins` (`grpc`, `etcd`, `consul`, `nats`, `redis`, `rabbitmq`, `kafka`, `sqlx`) + `docker-compose.yml` integration suite.

M1–M4 are complete. M5 drivers and the compose matrix are implemented.
Consul, NATS, Redis, RabbitMQ, Kafka, SQLite, and the in-process gRPC transport
have been exercised; etcd/PostgreSQL/MySQL await an environment with the
required images and credentials.
