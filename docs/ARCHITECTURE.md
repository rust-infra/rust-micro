# `rust-micro` Architecture & `go-micro` v5 Protocol Specification

> **v0.1 Alpha scope**: Preserve the Go wire formats for implemented features and test every claimed interoperability path. This release does not provide full module or driver parity and makes no blanket 100% compatibility claim. Missing drivers and production hardening are tracked for v0.2 in [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md) §5.

## 1. Design Decisions

- **D1 — Wire Compatibility**: Match Go's `mucp` headers, codecs, structured JSON errors, and registry fields for implemented paths. The interoperability docs state which peers and adapters each test uses.
- **D2 — Alpha Module Set (No Agent)**: Deliver the currently implemented modules and label incomplete modules explicitly; full parity is not an alpha acceptance claim.
- **D3 — Runtime `cmd` + Standalone CLI**: Runtime flag and `MICRO_*` environment wiring for drivers, server identity, store database/table, and client request/pool durations, plus one `micro` binary (`services`, `describe`, `generate`, `call`, `stream`, `health`, `plugins`, `new`, `skill install`, `help`).
- **D4 — Dual Service Definition**: `micro-build` (`.proto` codegen) + `#[rust_micro::handler]` proc-macro (zero-proto Rust structs with `serde` and automatic Endpoint Schema generation).
- **D5 — Implemented Drivers**: Built-ins include `mdns`/`memory`, `http`/`memory`, memory/file store and cache, and `noop`/`jwt`; feature-gated drivers include `grpc`, `etcd`, `consul`, NATS registry/broker/transport, `redis`, `rabbitmq`, `kafka`, and SQL for Postgres/MySQL/SQLite. See §5 for unimplemented drivers.
- **D6 — Layered Workspace**: `rust-micro` (facade) + `micro-core` + `micro-macros` + `micro-build` + `micro-plugins` + `micro-cli` (library plus thin `micro` binary).
- **D7 — Context, Routing & Wrappers**: Explicit `Context` (`Metadata`/`Deadline`/`Account` plus process-local typed `Extensions`, optional in `#[handler]` macro), optional `server::Router` for unary and subscriber dispatch, native 4 wrapper types, and a `tower::Layer` bridge.
- **D8 — Web & API Gateway**: `web::Service` mounts `axum::Router` / `tower` HTTP services; `api` implements `rpc`, `proxy`, `event`, and `api` gateway handlers.
- **D9 — Verification Harness**: `tests/go-interop` covers its documented Go/Rust paths; `docker-compose.yml` runs the external plugin matrix. Harness adapters and boundaries are documented.
- **D10 — Toolchain & Dependencies**: Stable Rust, Edition 2024, and pure-Rust async libraries where practical.
- **D11 — Rust Code Style & `tokio` `tracing`**: Idiomatic APIs, stable rustfmt, workspace lints (`forbid(unsafe_code)`, denied `clippy::all` and selected panic-prone lints), structured logs, and span inheritance for spawned tasks.

## 2. Wire Protocol Compatibility

### 2.1 RPC Transport Headers (`mucp` over HTTP)
- `Micro-Service`: Target service name (`codec::Message.target`)
- `Micro-Method` / `Micro-Endpoint`: Handler endpoint (`StructName.MethodName`, e.g. `Greeter.Hello`)
- `Micro-Id`: Request correlation ID
- `Micro-Error`: Server-side error string (JSON-encoded `errors::Error`)
- `Micro-Stream` / `Micro-Topic`: Stream / event metadata
- All user `Context` `Metadata` entries propagate transparently as transport headers.
- `Context` `Extensions` are typed process-local values; they are never serialized or forwarded to peers.
- HTTP/1.1 unary calls are standard `POST /` exchanges with `Content-Length` bodies.
  HTTP/1.1 streams are Rust-to-Rust only: one request/response whose bodies carry
  length-prefixed frames (`u32` length + kind + payload; DATA/ERROR/EOS), shared
  with `h2c-framed`. Official Go HTTP/1.1 stream interop is out of scope.
- Raw H2C unary calls half-close the stream after one message and reassemble
  split DATA frames until EOS; raw streams surface DATA chunks. `h2c-framed`
  carries explicit length-prefixed frames for Rust peers, empty messages, and
  structured stream errors.

### 2.2 Content-Type Codec Mapping
- `application/protobuf` -> `proto`
- `application/json` -> `json`
- `application/octet-stream` -> `bytes`
- `application/grpc`, `application/grpc+proto`, `application/grpc+json` -> gRPC transport
- Generated `.proto` handlers and clients select between protobuf and the
  canonical proto3 JSON mapping (go-micro's `protojson` path) from the request
  `Content-Type`; `micro-build` embeds `rust_micro_descriptor.bin` for the
  conversion. Missing `Content-Type` on a handler defaults to protobuf.
- Go `net/rpc` `application/json-rpc` / `application/proto-rpc` codecs are intentionally out of
  scope.

### 2.3 Structured Error JSON (`errors::Error`)
```json
{
  "id": "go.micro.server",
  "code": 500,
  "detail": "error message",
  "status": "Internal Server Error"
}
```

### 2.4 Server Router Extension

`server::Server::with_router` and `Service::builder().router(...)` can replace
the default unary handler lookup and subscriber callback dispatch. Unary routes
receive a `RouterRequest` containing the request `Context`, endpoint, and raw
body, and return raw response bytes or a structured error. Subscriber routes
receive a `RouterMessage`; calling `dispatch()` invokes the handler registered
through `Service::subscribe`, while omitting it lets a custom router consume or
replace the message. Bidirectional streams keep their separate
`StreamHandler` dispatch path.

### 2.5 mDNS Registry Wire Encoding
`go-micro` encodes `mdnsTxt { service, version, endpoints, metadata }` as:
1. JSON serialization
2. `zlib` compression
3. Lowercase hexadecimal encoding
4. Chunking into <= 255-byte DNS TXT strings

PTR names use go-micro's `<service>.<domain>` shape, not the DNS-SD
`_<service>._tcp.<domain>` convention.
`ListServices` returns unique service names, matching go-micro's mDNS registry.
The responder returns the full record set for PTR queries and also answers
direct instance `SRV`/`TXT`/`ANY` and host `A` queries, matching go-micro's
mDNS zone.
It answers DNS-SD enumeration (`_services._dns-sd._udp.<domain>`) with the
`_services.<domain>` wildcard and enumerates each service as
`<service>._services.<domain>`, matching go-micro's wildcard registry entry.
Multi-node services publish one PTR/SRV/TXT instance per node and one host `A`
record, matching go-micro's per-node mDNS servers. Re-registration adds only
unseen node ids, deregistration removes only the passed nodes, and each TXT
uses that node's metadata.
Remote entries keep the announced TTL and are pruned after expiry; local
entries do not expire. `get_services` re-queries the network instead of serving
an unbounded stale cache.
Queries use go-micro's 100ms mDNS registry window.
Remote re-announcements update cached node addresses/metadata and emit
`update` events; TTL-0 goodbyes remove the node and emit `delete`.

### 2.6 JWT Auth

`JwtAuth::rs256` matches Go Micro's JWT plugin: RS256 signatures over
base64-encoded PEM keys, with claims `type`, `scopes`, `metadata`, `sub`, `iss`,
and `exp`. Signing uses the account issuer when set and otherwise the configured
issuer; issuer values are returned to the caller but not enforced during
verification, matching `jwt.Library`'s default validation. HS256 remains
available through `JwtAuth::new` for Rust-only deployments.
Rule matching applies Go's public (`""`) and account (`*`) scopes,
case-insensitive resource/scope comparison, and `/path/*` endpoint wildcards;
the `exp` claim remains valid through its expiry second, and `iat`/`nbf` are
validated when present, as in jwt-go.
`auth::call_wrapper` attaches `Authorization: Bearer <token>` to outbound
calls, caching until expiry, preserving an existing header, and filling
`Micro-Namespace` from the provider when absent.
`auth::optional_handler_wrapper` attaches an account when a token verifies and
otherwise allows the request to continue anonymously.
`Auth::token` exchanges a refresh token for a fresh access token and a refresh
token expiring one hour later.

### 2.7 Events JSON

An events `Event` serializes with Go's field names:
`ID`, `Topic`, `Timestamp`, `Metadata`, and `Payload`. `Payload` is base64 in
JSON, and `Timestamp` is RFC3339. Deserialization also accepts the previous
lowercase Rust field names and integer timestamps.

### 2.8 File Store JSON

Each file-store record uses Go's record shape: `Key`, `Value` (base64),
`Metadata`, and `ExpiresAt` (RFC3339; Go's zero time means no expiry). The
legacy lowercase map remains readable so existing development stores can be
opened after upgrade.

## 3. Code Style & `tracing` Standards

Full specification: [`docs/CODE_STYLE.md`](./CODE_STYLE.md). Summary of the enforced rules:

- **Formatting**: `cargo fmt --all -- --check` on stable Rust using [`rustfmt.toml`](../rustfmt.toml).
- **Linting**: `cargo clippy --workspace --all-targets -- -D warnings`, plus `--all-features` on the feature-gated crates, with `[workspace.lints]` (`unsafe_code = "forbid"`, `clippy::all` deny, `unwrap_used` / `expect_used` / `panic` / `todo` / `dbg_macro` / `print_stdout` deny).
- **Idiomatic API**: no `get_` prefixes, `as_`/`to_`/`into_`/`try_` conversion semantics, typed builder instead of variadic options, borrowed parameters and `bytes::Bytes` on the hot path.
- **Zero Panics in Libraries**: no `unwrap()`, `panic!()`, `dbg!()`, or `println!()` in library crates. Fallible public behavior uses the shared `errors::Error` model; v0.1 does not require a separate `thiserror` type for every module.
- **Observability**: `tracing` is the library logging primitive. `micro_core::logger` installs `tracing-subscriber`; applications call `logger::init` or `logger::init_from_env` at startup, and libraries never install a subscriber.
- **Span Rules**: Instrumented RPC boundaries carry service, endpoint, request ID, codec, and supplied `traceparent` fields. Spawned tasks inherit the current tracing span. With the `otel` feature the server joins an incoming W3C `traceparent` and the logger exports spans to OTLP; `Debug.Trace` reads a `TraceStore`, which defaults to a process-wide 256-entry ring and can be injected through `ServerOptions` or `Service::builder().trace_store(...)`. `Debug.Log` likewise reads an injectable `DebugLogStore`; the `tracing` layer writes to the global store installed by `logger::init`.
- **Async Safety**: Never hold `std::sync::Mutex` across `.await`; use `tokio_util::sync::CancellationToken` for graceful shutdown and `spawn_blocking` for blocking work.

## 4. Implementation Milestones

Live status, including what is blocked and why: [`docs/STATUS.md`](./STATUS.md).
Full plan of record, with the same design decisions and the code-style standard:
[`docs/IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md).

1. **M1**: Workspace scaffold, `rustfmt.toml`, `[workspace.lints]`, core protocol & runtime (`metadata`, `errors`, `logger`, `codec`, `transport`, `registry`, `selector`, `broker`, `server`, `client`, `debug`, `cmd`, `service`) + Go `go-micro/v5` bidirectional interop tests.
2. **M2**: `micro-macros` (`#[rust_micro::handler]` / `#[rust_micro::service]`), `micro-build` (prost + vendored protoc), and `tower::Layer` bridge.
3. **M3**: State & governance suite (`config`, `store`, `cache`, `auth`, `events`).
4. **M4**: `web` (Axum Router/WebSocket integration), `api` gateway, and `micro-cli`.
5. **M5**: `micro-plugins` (`grpc`, `etcd`, `consul`, `nats`, `redis`, `rabbitmq`, `kafka`, `sqlx`) + `docker-compose.yml` integration suite.

The v0.1 Alpha implementation state and exact verification results are tracked in
[`STATUS.md`](./STATUS.md). That status file distinguishes Rust integration tests,
Go interoperability tests, and behaviors that are only planned.
