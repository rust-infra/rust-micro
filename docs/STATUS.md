# Implementation status

Milestone definitions live in [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md);
this file tracks what of them is actually built.

Verified on this machine (macOS, `rustc 1.102.0-nightly`, offline cargo vendor):

```text
cargo fmt --all -- --check                      clean
cargo clippy --workspace --all-targets          clean (no warnings)
cargo test --workspace                          72 pass, 4 ignored
cargo build --examples --bins                   ok
micro services / micro plugins (memory)         ok
```

`cargo test -p micro-core --lib transport::http -- --ignored` passes outside the
agent sandbox (hyper round-trip over loopback TCP), so the HTTP transport is
verified. The mDNS discovery test cannot pass on this machine: it has no active
multicast route (`No route to host`), independent of sandboxing.

## M1 — kernel and protocol foundation

**Done.**

| module | what exists |
| :--- | :--- |
| `errors` | `{id, code, detail, status}` envelope, `parse`, HTTP-style constructors |
| `metadata` | Go-compatible canonical keys (`micro-id` -> `Micro-Id`) |
| `context` | request id, metadata, deadline, account |
| `logger` | `tracing-subscriber` bootstrap, `MICRO_LOG_LEVEL` / `RUST_LOG`, pretty/compact/json, runtime reload |
| `codec` | `Message`, content-type registry, JSON + protobuf helpers, `net/rpc` framing (`jsonrpc`/`protorpc`) |
| `transport` | `Transport`/`Socket`/`Listener` traits, `memory`, `http` (hyper 1, persistent HTTP/1.1 frames carrying `Micro-*` headers) |
| `registry` | Go JSON schema types, `Registry`/`Watcher` traits, `memory`, `mdns` (DNS wire codec, `mdnsTxt` -> zlib -> hex -> <=255-byte TXT chunks) |
| `selector` | random, round-robin |
| `broker` | `Broker`/`Subscriber`, `memory` |
| `server` | routing table, `Micro-*` header <-> context mirroring, error frames, `Debug.Health`/`Debug.Stats`, graceful stop |
| `client` | discovery -> select -> dial -> frame, timeouts, one retry on 5xx, error parsing |
| `service` | builder, `MICRO_*`/flag wiring, start/stop/run with signal handling |
| `cmd` | env+flag parsing, driver factories with a plugin registration hook |
| `debug` | `Debug.Health`, `Debug.Stats` |

Tests cover: canonical keys, error envelope bytes, codec lookup, framing
round-trip, registry schema JSON, deregistration semantics, watcher events,
selector behaviour, server routing/404/envelope, client call/error/discovery,
service lifecycle, wrapper ordering, store/cache/events/config.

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

`tests/go-interop` contains a Go service and client plus a run script. They
cannot execute here: the Go module cache is empty and there is no network to fetch
`go-micro.dev/v5`. The Rust side asserts the same invariants offline (header
layout, error envelope, registry JSON, mDNS TXT bytes).
