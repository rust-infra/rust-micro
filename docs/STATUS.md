# Implementation status

Milestone definitions live in [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md);
this file tracks what of them is actually built.

Verified on this machine on 2026-12-13 (macOS, rustc 1.100.1 stable):

```text
cargo fmt --all -- --check                         clean
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p micro-plugins --all-features --all-targets -- -D warnings
cargo clippy -p rust-micro --all-features --all-targets -- -D warnings
cargo clippy -p micro-cli --all-features --all-targets -- -D warnings
cargo test --workspace                             pass (1 multicast test ignored)
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
./tests/go-interop/run.sh                          pass, 24 leaf cases, 0 skipped
```

The tree currently marks two multicast tests `#[ignore]` (`registry/mdns.rs` and
`cli_describe.rs`); the recorded output above lists one.

The `cargo test -p micro-plugins --all-features`, `tests/proto-interop`, and
`tests/plugin-interop` results were last verified on 2026-12-12; this run did
not repeat them.

The all-features driver checks set `PROTOC` from
`tests/proto-interop/dumper`, so they do not depend on a system protobuf
installation.

## Compatibility baselines

"Go compatible" in this repository means the finite paths and baselines below,
not blanket go-micro parity:

- Core wire matrix: `go-micro.dev/v5` v5.30.1.
- External plugin matrix: `go-micro.dev/v5` v5.2.0 with the pinned go-micro
  plugin modules (`v1.0.2`). This is a separate baseline from the core matrix.
- The mDNS test uses a test-local Go registry adapter with go-micro's
  `<service>.<domain>` PTR naming, not the official Go mDNS plugin (which has no
  interface-selection option). Go→Rust H2C uses a test-only Go transport
  adapter; Rust→Go H2C uses the raw go-micro DATA-chunk convention.
- SQL, the HTTP gateway, the CLI, and several Rust-native modules have Rust
  tests but no Go cross-language counterpart.
- `cmd` defaults the store to `memory`. Go's `store.DefaultStore` is the bbolt
  file store; Rust's `FileStore` uses a separate JSON on-disk format, so the
  file drivers are API-compatible but not file-format-compatible.
- `Debug.Stats` uses Go's protobuf shape. `memory`, `threads`, and `gc` are
  Go-runtime-specific metrics and are intentionally not adapted; `requests` and
  `errors` also stay 0 because Go only counts them through its internal
  `HandlerStats` wrapper, which the default service does not install.
- Go `net/rpc` codecs (`application/json-rpc`/`application/proto-rpc`) are out
  of scope; modern go-micro nodes negotiate `protocol=mucp`.
- `Debug.Log` mirrors Go's default memory log: records carry the message and
  timestamp only, and structured metadata is dropped from responses.
- Runtime discovery uses `Registry::get_services` and aggregates nodes from all
  registered versions. The compatibility `Registry::get_service` still returns
  one version; drivers must not mix nodes across versions.
- etcd watchers use native etcd watch; Consul watch-all uses a catalog blocking
  query to maintain per-service health blocking queries, all indexed by
  `X-Consul-Index`.

The Go interoperability gate uses `go-micro.dev/v5` v5.30.1, auto-selects an
active multicast IPv4 interface, and writes
`tests/go-interop/interop-report.json`. A failed, timed-out, or skipped test
fails the gate. Its mDNS and Go→Rust length-framed H2C cases use documented test
adapters; the scripts and tests do not benchmark every official transport
combination. The 2026-12-13 local run passed the committed gate on en0 with no
loopback opt-in; an earlier 2026-12-12 run needed a temporary loopback opt-in
while the Tailscale network extension blocked multicast. The committed gate
still rejects loopback; CI selects a real multicast interface.

## M1 — kernel and protocol foundation

**Done.**

| module | what exists |
| :--- | :--- |
| `errors` | `{id, code, detail, status}` envelope, `parse`, HTTP-style constructors |
| `metadata` | Go-compatible canonical keys (`micro-id` -> `Micro-Id`) |
| `context` | request id, metadata, typed process-local extensions, deadline, account |
| `logger` | `tracing-subscriber` bootstrap, `MICRO_LOG_LEVEL` / `RUST_LOG`, pretty/compact/json, runtime reload, and optional OTLP/gRPC span export (`otel` feature, `OTEL_EXPORTER_OTLP_ENDPOINT`) |
| `codec` | `Message`, content-type registry, JSON (serde) + protobuf helpers, `ProtoJson` canonical proto3 JSON codec (descriptor-driven via `prost-reflect`, matching go-micro's `protojson` path), and Rust length-delimited framing; Go `net/rpc` `jsonrpc`/`protorpc` codecs are intentionally out of scope |
| `transport` | frame traits, `memory`, and `http` with automatic HTTP/1.1 / H2C inbound detection, explicit outbound `HttpVersion` (raw go-micro H2C or length-framed H2C), hyper-backed HTTP/1.1 unary plus Rust-only HTTP/1.1 streams (one request/response with shared length-prefixed frames), TLS with provided PEM or a generated self-signed certificate (ALPN `h2`/`http/1.1`, system trust roots with a webpki fallback, client/server mTLS identities), HTTP CONNECT proxying from `HTTPS_PROXY`/`NO_PROXY` (host, port, and CIDR rules) or a fixed proxy URL, plus NATS request/reply transport using service subjects and per-client inboxes |
| `registry` | Go JSON schema types, `memory` with Go TTL pruning, refresh-only existing nodes, id-based deregistration, and update/delete watcher events, and `mdns` with DNS query/response, a 100ms query window, direct instance `SRV`/`TXT`/`ANY` and host `A` answers, one PTR/SRV/TXT instance per registered node, per-node TXT metadata, node-level registration/deregistration, host A deduplication, SRV-target address resolution, remote-entry TTL pruning with network re-query, TTL-0 goodbye delete events, explicit IPv4 interface selection, multi-node/multi-version aggregation, names-only `ListServices` with DNS-SD wildcard enumeration, watcher events, `mdnsTxt` -> zlib -> hex TXT chunks, and Go's fixed 120s DNS TTL |
| `selector` | random, round-robin with a randomized initial offset per service |
| `broker` | `Broker`/`Subscriber`, `memory`, and HTTP with multi-version registry discovery, broadcast and queue-group service versions, subscription TTL renewal, headers/body, and bidirectional delivery |
| `server` | routing table and optional `server::Router` for unary requests and subscriber messages, structured errors, Go-compatible context metadata (`Micro-*` plus `Local`/`Remote`), legacy `X-Micro-*` aliases, Go-shaped node metadata (`server`/`protocol` = `mucp`) and `<service>-<id>` node ids, endpoint request/response schemas, Go `Debug.Health`/`Stats`/`Trace`/`Log`/`MessageBus` endpoints with Go protobuf responses (installed by `Service` composition, not `Server::new`), a configurable `TraceStore` defaulting to a process-wide 256-entry span ring (`service.Endpoint` names) shared with opt-in client tracing, a configurable `DebugLogStore` defaulting to a 1024-entry buffer, `Connection: close` handling, registration retry, register check, and TTL renewal (60s TTL, 30s interval from `cmd::Config`; `ServerOptions` alone defaults to 90s), stream endpoints in the registry record, wildcard binds advertised as a local interface IP, graceful stop, and public bidirectional `server::Stream` |
| `client` | discovery -> select -> dial across all service versions, Go `WithAddress` fixed endpoints and `MICRO_PROXY`/`MICRO_NETWORK`/`MICRO_NETWORK_ADDRESS` rewrites, unary calls with the Go `Timeout`/`Accept` headers, per-client request-id sequence, and `ConnClose`, stream `Timeout` headers, separate `DialTimeout`, an idle connection pool (100 per address, 60s TTL, 1s close timeout) with `Client::close` draining idle sockets, per-call address/timeout/connection-timeout/dial-timeout/retry/`ConnClose` overrides resolved once (`CallOptions`), a shared unary/stream retry-on-timeout and recoverable-transport-503 backoff policy where `ConnectionTimeout` is the peer `Timeout` header rather than a local attempt cap, broker-backed `publish` with Go event headers, optional outbound trace spans (`with_tracing`) backed by an injectable `TraceStore`, public bidirectional `Client::Stream`, call/stream wrappers |
| `service` | builder with registration TTL/interval/check options, `MICRO_*`/flag wiring, config-driven server name/version/id, Go-order lifecycle (listen → broker connect → register check/register, reverse shutdown), idempotent start/stop with startup rollback, initial registration failures logged and retried by renewal, configurable `HandleSignal`/`run_until` context shutdown, SIGINT/SIGTERM/SIGQUIT shutdown, injectable trace/debug-log stores shared by the server and client, Debug endpoint installation, `subscribe` with subscriber endpoint advertising, `publish` with Go event headers, and `service::Group` with shared dependencies, rollback, and reverse shutdown |
| `cmd` | env+flag parsing with Go's `server_metadata` spelling, Go client request/pool duration, retry, and pool-size flags, server name/version/id, Go cmd's 60s/30s registration defaults, store database/table options, the Go default `http` broker, and registry/broker/transport/store/cache driver factories |
| `debug` | `Debug.Health`, `Debug.Stats`, `Debug.Trace`, `Debug.Log`, `Debug.MessageBus` |

Tests cover the kernel and both HTTP versions, streams, broker delivery, common
registry semantics, service groups, and the full Go/Rust matrix.

## M2 — code generation and middleware

**Done.**

* `#[rust_micro::handler]` generates one handler per public async method,
  `Greeter.Hello` endpoint names, JSON decode/encode, `handlers()`,
  `endpoints()`, `endpoint_schemas()`, and `register(&server)`.
* `#[rust_micro::service(name = "...")]` additionally generates
  `service_builder()`, including every handler.
* `micro-build` uses `prost-build` plus a vendored `protoc`, emits prost message
  types, a server trait, typed client stubs, streaming stubs, and an optional
  `rust_micro.json` service descriptor. CLI-generated service scaffolds include
  a default `NAME` constant derived from the proto service. Generated handlers
  accept protobuf and JSON (`Content-Type` selects the codec; JSON uses the
  canonical proto3 mapping from the embedded `rust_micro_descriptor.bin`), and
  generated clients use the client's configured content type (JSON by
  default). The facade includes a generated fixture
  in its test build, so the generator is compile-tested end to end.
  `tests/proto-interop` compares its descriptor against the real Go
  `protoc-gen-micro`.
* Native wrappers: handler, unary call, stream-open, and subscriber. `tower::Layer`
  bridges both directions (`wrapper::tower_layer` and `wrapper::HandlerLayer`).
  `Service::builder().wrap_subscriber(...)` wraps the broker used by the
  server, client, and lifecycle.

## M3 — state and governance

**Done.**

* `store`: `MemoryStore` and `FileStore`, TTL, prefix/suffix/limit/offset, and
  `read_with` prefix/suffix reads that paginate before filtering like Go's
  `Store.Read`; `Store::close` releases backend resources, and the SQL driver
  closes its pool and recreates the schema if a later operation reopens it.
  `FileStore` uses Go's record JSON names (`Key`, `Value`,
  `Metadata`, `ExpiresAt`) and still reads the legacy lowercase shape.
* `cache`: `MemoryCache` and `FileCache`; file TTLs round up to the store's
  second granularity instead of turning a sub-second TTL into no expiry.
* `config`: dotted-path merge, JSON file loading, `FileWatcher` hot reload via
  `notify`, Go-style `-`/`_` flag paths, and a unified
  `Source::{File, Env, Args, Memory}` interface merged in declaration order by
  `Config::from_sources`.
* `auth`: `NoopAuth`, HS256 and Go-compatible RS256 `JwtAuth` (base64 PEM
  keys, `type`/`scopes`/`metadata`/`sub`/`iss`/`exp` claims, 15-minute default),
  an `auth::handler_wrapper` that enforces `Rule` and attaches the account, and
  an `auth::optional_handler_wrapper` that attaches an account only when a
  valid token is present; an `auth::call_wrapper` that injects a cached Bearer
  token unless
  `Authorization` is already present and fills `Micro-Namespace` from the
  provider when absent; `Auth::token` exchanges a refresh token for an access
  token plus a refresh token with a one-hour-longer expiry; rule matching
  follows Go's public/account scopes,
  case-insensitive resource and scope comparison, endpoint path wildcards, the
  `exp` boundary, and jwt-go's `iat`/`nbf` validation.
* `events`: `MemoryEventStore` and append-only `FileEventStore` with per-topic
  replay and live streams; empty topics are rejected like Go's
  `ErrMissingTopic`; file events use Go-shaped JSON Lines, and event JSON uses
  Go's `ID`/`Topic`/`Timestamp`/`Metadata`/`Payload` names, base64 payloads, and
  RFC3339 timestamps.
* `Debug.Trace` exposes the Go tracer's span ring buffer (inbound spans plus opt-in outbound client spans, `service.Endpoint` names, duration, error metadata).
* The `otel` feature bridges W3C `traceparent` into/out of the Micro trace ids and exports spans to an OTLP/gRPC endpoint when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.

## M4 — HTTP, gateway, CLI

**Done.**

* `web::Service` serves an `axum::Router` (including WebSocket routes enabled by
  axum's `ws` feature), registers the node, renews its TTL, and deregisters on
  shutdown.
* `api::Gateway` supports `rpc`, `api`, `event`, and `proxy` path families,
  resolving service names through the registry. `/api` routes `POST /api` from
  the `Micro-Service` and `Micro-Endpoint` headers (with `Micro-Method` and
  `X-Micro-*` compatibility). JSON requests are validated and returned as a
  gateway envelope (`service`, `endpoint`, `body`/`error`), while non-JSON
  requests (including protobuf) are forwarded raw with `Content-Type`
  preserved; `/api` is not a renamed `/rpc` call, and
  `/api/{service}/{endpoint}` remains as a path-based compatibility form.
* `micro` CLI: `services`, `describe`, `generate`, `call`, `stream`, `health`,
  `plugins`, `new`, `skill install`, `help`.
  `micro-cli` is both a library and a binary; `generate`, `scaffold`, `skill`,
  `describe`, and `runtime` are reusable by custom business tooling.
  `micro generate` wraps `micro-build` for `.proto` files, defaults to
  `src/generated` plus `src/services` implementation scaffolds, and emits
  relative includes plus an optional JSON descriptor. Existing service files
  are never overwritten.
  `micro new` scaffolds a `#[service]` project using `service_builder()` and
  writes `.claude/skills/rust-micro/SKILL.md` and an `AGENTS.md` guide for
  coding agents. `micro skill install [--dir <dir>] [--force]` adds the same
  skill to existing projects; `--dir ~` installs it for all projects.
  Global flags accept both `--flag=value` and `--flag value`. Client TLS/mTLS
  options `--tls_ca`, `--tls_cert`, `--tls_key`, and `--tls_server_name` apply
  to outbound transport dials while keeping server certificate verification
  enabled.

## M5 — external drivers

**Implemented and verified against real services on this machine.**

| driver | implementation |
| :--- | :--- |
| `grpc` | tonic transport using the go-micro `Transport.Stream(stream Message)` protocol, with optional TLS (PEM or generated self-signed certificate, mTLS identities; `secure()` matches Go's insecure-by-default client unless `MICRO_TLS_SECURE=true`) |
| `etcd` | per-node `/micro/registry/<service>/<node>` JSON records, lease reuse/KeepAliveOnce, hash-skipped unchanged registrations, multi-node reads, native watch with reconnect/resume from the last revision, username/secret authentication (`with_auth` or `ETCD_USERNAME`/`ETCD_PASSWORD`), TLS with CA or webpki roots (the etcd client has no insecure-verification hook) |
| `consul` | agent registration with hash/PassTTL reuse, names-only `ListServices`, stale reads by default (with a consistent-read switch), catalog and per-service health blocking queries that keep warning nodes and drop critical ones, id-based node watch diffs so address changes emit update without a delete, watcher retry of transient errors without surfacing them, 404-to-delete handling, node-address fallback for empty service addresses, zlib/hex `v-`/`e-`/`t-` tags, HTTPS with CA or insecure verification |
| `nats` | broadcast registry using `micro.registry.nats.query` and `micro.registry.nats.watch`, multi-version aggregation, service/action watcher events, a configurable `create`/`update`/`put` registration action, watcher/responder resubscription after stream loss, malformed watch payload skipping, and query errors on closed subscriptions; JSON broker envelope publish/subscribe with published-subject event topics, shared queue groups, a server-roundtrip subscription handshake, subscription resubscription, publish timeouts, and stale cached connection cleanup; request/reply transport using service subjects and per-client inboxes with listener/socket resubscription; TLS with a configured CA or system/webpki roots, optional mTLS client identity, or verification disabled |
| `redis` | Redis pub/sub broker with delivered-channel event topics, reconnect/resubscribe after connection loss, and publish connection recovery |
| `rabbitmq` | `micro` topic exchange, raw body and Go-`%v` AMQP header text, routing-key event/`Micro-Topic` defaults, named and durable queues, ack, reconnect/resubscribe, publish channel recovery, `amqps` TLS with a trusted CA chain (lapin has no insecure-verification hook) |
| `kafka` | krafka idempotent producer and consumer groups with committed offsets (Kafka 3.9+); `queue` selects the group; consumed record headers merge into message headers with `Micro-Topic` / `Content-Type` defaults; producer/topic cache recovery after fatal errors or topic deletion |
| `sql` | sqlx `Any` store for Postgres, MySQL, and SQLite, defaulting to Go's `micro` database/schema and `micro` table, with `store_database`/`store_table` options and native binary values |

`docker-compose.yml` and `tests/plugin-interop/run.sh` define the infrastructure
matrix. The complete wrapper was run end to end with every Compose host port
overridden. The Rust suite passed against real gRPC, etcd, Consul, NATS, Redis,
RabbitMQ, Kafka, PostgreSQL, MySQL, and SQLite services. NATS queue groups split
messages across subscriptions, a RabbitMQ durable queue retained a message
published while no consumer was connected, and Kafka consumers joined a group
and resumed from committed offsets. Broker drivers decode the go-micro JSON
envelope with Go's `encoding/json` rules: field names are case-insensitive,
missing or null fields are empty, and malformed payloads are logged and dropped
instead of delivered raw. The HTTP broker likewise accepts a null `Header` or
`Body` from a Go publisher with an empty body. The Go module passed both broker
directions for NATS, Redis, RabbitMQ, and Kafka, asserting body and header
propagation, plus cross-language queue groups for NATS, RabbitMQ, and Kafka, and
both registry directions for Consul, etcd, and NATS with metadata and endpoint
assertions. The NATS registry keeps a live helper process for Rust
registrations, matching go-micro's broadcast model where each registry instance
answers queries for its own services. SQL and gRPC are covered by the Rust
plugin suite, not the Go plugin module.

## Go interop

Run `./tests/go-interop/run.sh`. The report contains 24 leaf cases:

* RS256 JWT issuance and verification in both directions with the Go JWT plugin;
* two-node mDNS discovery on the configured multicast interface;
* `Debug.Health` in both directions and Go→Rust `Debug.Stats`/`Debug.Trace` over HTTP/1.1 plus Go→Rust `Debug.Log`/`Debug.MessageBus` stream endpoints over H2C framed;
* JSON and protobuf calls in both directions;
* request-header metadata in both directions (`Timeout`, `Accept`, `Micro-Auth`);
* bidirectional streaming over H2C in both directions (HTTP/1.1 streams are Rust-only and outside this Go matrix);
* the `go-micro.dev/v5` gRPC transport in both directions;
* structured 403/404 unary errors;
* HTTP broker events in both directions.

The Go test is the orchestrator. It starts and tears down isolated Rust peers,
uses the official Go client/server APIs, and treats skips, timeouts, or missing
multicast support as failures. See
[`tests/go-interop/README.md`](../tests/go-interop/README.md) for exact adapter
boundaries.
