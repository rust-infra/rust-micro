# Implementation status

Milestone definitions live in [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md);
this file tracks what of them is actually built.

Verified on this machine (macOS, `rustc 1.102.0-nightly`, offline cargo vendor):

```text
cargo fmt --all -- --check                         clean
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                             pass
cargo build --examples --bins                      ok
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
| `server` | routing table, structured errors, `Debug.Health`/`Debug.Stats`, graceful stop, and public bidirectional `server::Stream` |
| `client` | discovery -> select -> dial, unary calls, retries/timeouts, and public bidirectional `Client::Stream` |
| `service` | builder, `MICRO_*`/flag wiring, lifecycle, and `service::Group` with shared dependencies, rollback, and reverse shutdown |
| `cmd` | env+flag parsing, driver factories with a plugin registration hook |
| `debug` | `Debug.Health`, `Debug.Stats` |

Tests cover the kernel and both HTTP versions, streams, broker delivery, common
registry semantics, service groups, and the full Go/Rust matrix.

## M2 — code generation and middleware

**Partially done.**

* `#[rust_micro::handler]` works: one handler type per public async method,
  `Greeter.Hello` endpoint names, optional `Context`, JSON decode/encode,
  `Type::handlers()` / `Type::endpoints()` / `Type::register(&server)`.
  Covered by `tests/handler_macro.rs` (5 tests).
* `tower::Layer` bridge, call/stream/subscriber wrappers: **not implemented**.
  Handler wrappers exist (`server::wrapper`), with `trace()` as the first one.
* `micro-build` (.proto): **blocked**. `prost-build` and `protox` are not in this
  machine's offline crate cache, so `Builder::compile` returns a 503 with the
  exact remedy instead of emitting nothing. The `#[handler]` path covers the same
  use case without `.proto` files until the generator can run on a networked
  machine.

## M3 — state and governance

**Core memory implementations only.**

* `store`: `Store` trait, `MemoryStore` with TTL, prefix/suffix/limit/offset.
* `cache`: `Cache` trait, `MemoryCache` with expiry.
* `config`: flat dotted config, env prefix reader, JSON file flattening, merge.
* `events`: `EventStore` trait, `MemoryEventStore` with replay + live streams.
* `auth`: account/token/resource/rule types, `Auth` trait, `NoopAuth`.
* Missing: `file` config watching (`notify`), `file` store, `jwt` auth driver,
  `Debug.Trace`, per-module `thiserror` enums (the framework uses one structured
  `Error` for the wire, as Go does).

## M4 — HTTP, gateway, CLI

* `micro` CLI: `services`, `call`, `health`, `plugins`, `new`, `help` — working.
* `web` (axum hosting) and `api` (rpc/proxy/event gateway): **not implemented**.
  `axum` is in the offline cache but the modules are not written yet, and the
  crate list no longer carries an unused `axum` dependency.

## M5 — external drivers

**Not implemented.** `micro-plugins` reports driver availability honestly
(`driver_status()`), and `register_all()` registers only what exists (nothing
yet). Per driver:

| driver | blocker |
| :--- | :--- |
| gRPC | `tonic` cached; driver unwritten |
| etcd | `etcd-client` missing from cache |
| consul | `reqwest` cached; driver unwritten |
| NATS | `async-nats` cached; driver unwritten |
| Redis | `redis` cached; driver unwritten |
| RabbitMQ | `lapin` missing from cache |
| Kafka | `rskafka` missing from cache |
| SQL | `sqlx` cached; driver unwritten |

`docker-compose.yml` and the cross-middleware interop suite are not written, since
there is nothing to run them against yet.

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
