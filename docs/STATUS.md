# Implementation status

Milestone definitions live in [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md);
this file tracks what of them is actually built.

Verified on this machine (macOS, `rustc 1.102.0-nightly`, offline cargo vendor):

```text
cargo fmt --all -- --check                         clean
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                             pass (106 tests, 1 multicast test ignored)
cargo clippy -p micro-plugins --all-features --all-targets -- -D warnings
./tests/go-interop/run.sh                          pass, 0 skipped
```

The interoperability gate runs against Go 1.27.4 and `go-micro.dev/v5` v5.0.0
on `en0`, writes `tests/go-interop/interop-report.json`, and covers both call
directions. A failed, timed-out, or skipped test fails the gate.

## M1 — kernel and protocol foundation

**Done.**

| module | what exists |
| :--- | :--- |
| `errors` | `{id, code, detail, status}` envelope, `parse`, HTTP-style constructors |
| `metadata` | Go-compatible canonical keys (`micro-id` -> `Micro-Id`) |
| `context` | request id, metadata, deadline, account |
| `logger` | `tracing-subscriber` bootstrap, `MICRO_LOG_LEVEL` / `RUST_LOG`, pretty/compact/json, runtime reload |
| `codec` | `Message`, content-type registry, JSON + protobuf helpers, `net/rpc` framing (`jsonrpc`/`protorpc`) |
| `transport` | frame traits, `memory`, and `http` with automatic HTTP/1.1 / H2C inbound detection, explicit outbound `HttpVersion` (raw go-micro H2C or length-framed H2C), and persistent streaming frames |
| `registry` | Go JSON schema types, `memory`, and `mdns` with DNS query/response, explicit IPv4 interface selection, multi-node aggregation, and `mdnsTxt` -> zlib -> hex TXT chunks |
| `selector` | random, round-robin |
| `broker` | `Broker`/`Subscriber`, `memory`, and HTTP with registry discovery, subscription TTL renewal, headers/body, and bidirectional delivery |
| `server` | routing table, structured errors, `Debug.Health`/`Debug.Stats`/`Debug.Trace`, graceful stop, and public bidirectional `server::Stream` |
| `client` | discovery -> select -> dial, unary calls, retries/timeouts, public bidirectional `Client::Stream`, call/stream wrappers |
| `service` | builder, `MICRO_*`/flag wiring, lifecycle, and `service::Group` with shared dependencies, rollback, and reverse shutdown |
| `cmd` | env+flag parsing, registry/broker/transport/store/cache driver factories |
| `debug` | `Debug.Health`, `Debug.Stats`, `Debug.Trace` |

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
  `rust_micro.json` service descriptor. The facade includes a generated fixture
  in its test build, so the generator is compile-tested end to end.
* Native wrappers: handler, unary call, stream-open, and subscriber. `tower::Layer`
  bridges both directions (`wrapper::tower_layer` and `wrapper::HandlerLayer`).

## M3 — state and governance

**Done.**

* `store`: `MemoryStore` and `FileStore`, TTL, prefix/suffix/limit/offset.
* `cache`: `MemoryCache` and `FileCache`.
* `config`: dotted-path merge, JSON file loading, and `FileWatcher` hot reload
  via `notify`.
* `auth`: `NoopAuth`, HS256 `JwtAuth` (issue/verify/rules), and an
  `auth::handler_wrapper` that enforces `Rule` and attaches the account.
* `events`: memory event store with replay and live streams.
* `Debug.Trace` exposes request id, service, endpoint, and metadata.

## M4 — HTTP, gateway, CLI

**Done.**

* `web::Service` serves an `axum::Router` (including WebSocket routes enabled by
  axum's `ws` feature), registers the node, renews its TTL, and deregisters on
  shutdown.
* `api::Gateway` supports `rpc`, `api`, `event`, and `proxy` path families,
  resolving service names through the registry.
* `micro` CLI: `services`, `call`, `stream`, `health`, `plugins`, `new`, `help`.
  `micro new` scaffolds a `#[service]` project using `service_builder()`.

## M5 — external drivers

**Implemented; infrastructure matrix pending.**

| driver | implementation |
| :--- | :--- |
| `grpc` | tonic transport using the go-micro `Transport.Stream(stream Message)` protocol |
| `etcd` | `/micro/registry/<service>/<node>` JSON records, leases, multi-node reads |
| `consul` | agent registration, health queries, zlib/hex `v-`/`e-`/`t-` tags |
| `nats` | JSON broker envelope publish/subscribe |
| `redis` | Redis pub/sub broker |
| `rabbitmq` | `micro` topic exchange, raw body/headers, ack |
| `kafka` | rskafka record producer and latest-offset consumer |
| `sql` | sqlx `Any` store for Postgres, MySQL, and SQLite |

`docker-compose.yml` and `tests/plugin-interop/run.sh` define the infrastructure
matrix. On this machine the following were exercised against real services:
Consul, NATS, Redis, RabbitMQ, Kafka, SQLite, and the in-process gRPC transport.
etcd, PostgreSQL, and MySQL remain unverified here because the etcd image could
not be pulled and the local PostgreSQL credentials are unknown; the compose
matrix stays fail-closed when those services are required.

## Go interop

Run `./tests/go-interop/run.sh`. The strict matrix verifies:

* two-node mDNS discovery on the configured multicast interface;
* JSON and protobuf calls in both directions;
* bidirectional streaming over HTTP/1.1 and H2C in both directions;
* structured 403/404 errors and stream errors;
* HTTP broker events in both directions.

The Go test is the orchestrator. It starts and tears down isolated Rust peers,
uses the official Go client/server APIs, and treats skips, timeouts, or missing
multicast support as failures.
