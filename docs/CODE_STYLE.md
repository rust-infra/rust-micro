# `rust-micro` Code Style & Observability Specification

> Scope: every crate in the workspace (`rust-micro`, `micro-core`, `micro-macros`, `micro-build`,
> `micro-plugins`, `micro-cli`) plus `tests/`.
>
> The goal is that a Rust developer reading this codebase never thinks "this was translated line by
> line from Go". Public APIs must feel native to Rust, and every failure mode must be observable
> through `tracing` rather than `println!`.

---

## 1. Naming & API Shape (Rust API Guidelines)

### 1.1 Casing

| Item | Convention | Example |
| :--- | :--- | :--- |
| Modules, functions, variables, fields | `snake_case` | `registry::mdns`, `call_endpoint` |
| Types, traits, enum variants | `UpperCamelCase` | `HttpTransport`, `CallError::Timeout` |
| Constants, statics | `SCREAMING_SNAKE_CASE` | `DEFAULT_TIMEOUT`, `MUC_HEADER_ID` |
| Type parameters | short `UpperCamelCase` | `T`, `Req`, `Rsp` |
| Lifetimes | short lowercase | `'a`, `'ctx` |
| Feature flags | `kebab-case` | `registry-etcd`, `broker-nats` |

Acronyms are cased as words, not shouted: `HttpTransport`, not `HTTPTransport`; `JsonCodec`,
`Etcd`, `Nats`, `Mdns`. Exception: keep the wire-protocol casing when the name *is* the wire
token, e.g. the header constant `Micro-Id`.

### 1.2 Accessors: no `get_` prefix

Go's `GetMetadata()` / `GetName()` becomes a plain noun in Rust:

```rust
// Good
ctx.metadata()          // -> &Metadata
service.name()          // -> &str
node.address()          // -> &str

// Banned
ctx.get_metadata()
service.get_name()
```

Use `get` only when it is the domain word itself (a KV store's `get`, a `HashMap`-like API).

### 1.3 Conversion method semantics

| Prefix | Meaning | Signature |
| :--- | :--- | :--- |
| `as_` | free borrow, no allocation, no work | `fn as_str(&self) -> &str` |
| `to_` | allocates or is expensive | `fn to_string_lossy(&self) -> String` |
| `into_` | consumes `self` | `fn into_bytes(self) -> Bytes` |
| `try_` | fallible | `fn try_from_raw(raw: &[u8]) -> Result<Self>` |

Do not implement `From` for a conversion that can lose data unless the loss is documented; prefer
`TryFrom`.

### 1.4 Builder over variadic options

Go's `micro.NewService(micro.Name("x"), micro.Registry(r), ...)` maps to a typed builder, never to
a `Vec<Box<dyn Option>>`:

```rust
let svc = Service::builder()
    .name("greeter")
    .version("1.0.0")
    .registry(MdnsRegistry::new())
    .build()?;
```

Builders are `#[must_use]`, take `self` by value, and return `Result` from `build()` when a field
is genuinely required. Prefer `&mut self` chaining only for in-place configuration of a live
object (e.g. `Router::route`).

### 1.5 Accept borrowed input, hand out owned output

- Parameters: `&str`, `&[u8]`, `impl Into<String>`, `impl AsRef<Path>`.
- On the hot path (transport, codec, framing), use `bytes::Bytes` / `BytesMut` and never re-copy a
  frame buffer. Frame reads should be zero-copy slices where the protocol allows it.
- Return `&str` / `&[u8]` from accessors, not `String` / `Vec<u8>`.

### 1.6 Trait design for the pluggable kernel

The 19 modules are traits. Follow these rules so both static and dynamic dispatch work:

- Core traits are **object safe**; keep generic methods out of them, or provide a sealed extension
  trait with a `dyn`-compatible mirror.
- Async methods use native `async fn` in traits (Edition 2024 / Nightly is permitted per D10).
  Where a trait must be `dyn`-safe, use `fn f(&self) -> impl Future` + `dynosaur`-style erasure, or
  an explicit `BoxFuture` alias — pick one and apply it consistently across all modules.
- Every plugin exposes exactly two entry points: a concrete zero-arg (or `::new(opts)`) constructor
  and a registration function for the `cmd` plugin factory, e.g.
  `pub fn register(factory: &mut PluginFactory)`.
- Do not leak concrete driver types through the facade: `rust_micro::registry` re-exports trait +
  options only; concrete drivers live behind `registry::<driver>` paths gated by features.

### 1.7 No `agent` surface

Per D2 there is no `agent`, `model`, or MCP module. If an internal type name collides conceptually
with an "agent", rename it (`Worker`, `Handler`, `Runner`) rather than reintroducing the concept.

---

## 2. Errors, Panics, Async Safety

### 2.1 Error types

- Library crates define errors with `thiserror`; one error enum per module boundary
  (`TransportError`, `RegistryError`, `CodecError`, ...).
- Every module error implements `From<ModuleError> for micro_core::errors::Error` so it can cross
  the wire as the `{id, code, detail, status}` JSON envelope.
- Never `impl From<SomeError> for String`. Never return `Result<T, String>`.
- Preserve source chains (`#[source]`, `#[from]`) so `tracing` can render `?err` chains.

### 2.2 Zero panics in library code

`crates/**` (excluding `#[cfg(test)]`) must not contain `unwrap()` / `expect()` / `panic!()` /
`todo!()` / `unimplemented!()` / `dbg!()` / indexing that can panic / integer division that can
divide by zero. Use `let ... else`, `ok_or`, `checked_*`, `get()` over `[]`.

`main()` and `micro-cli` may `expect()` with a message that a user can act on, and only at process
bootstrap.

### 2.3 Async discipline

- No `std::sync::Mutex` / `RwLock` guard held across `.await`. Short, non-async critical sections
  may use `parking_lot`; anything crossing an `.await` uses `tokio::sync` or an actor/mpsc.
- Long-lived loops (mDNS watcher, TTL re-registration, broker consumer, API gateway accept loop)
  take a `tokio_util::sync::CancellationToken` and are owned by a `JoinSet`, so `Service::run()`
  can return only after all children stopped.
- `tokio::spawn` handles are always retained or aborted; no detached tasks that outlive `Service`.
- Blocking work (fs, `zlib` on large buffers where it matters, SQL drivers' sync paths) goes to
  `spawn_blocking`. `file` config watching uses `notify` + a channel, not a sleep loop.
- Never `std::thread::sleep` in async code; use `tokio::time`.

### 2.4 `unsafe`

`unsafe_code = "forbid"` at workspace level. The only escape hatch is an explicitly reviewed module
with `#[allow(unsafe_code)]` plus a `// SAFETY:` comment per block, and it must not appear in
`micro-core`'s public surface.

---

## 3. Formatting, Lints, Docs

### 3.1 `rustfmt.toml` (already in repo root)

```toml
edition = "2024"
max_width = 100
tab_spaces = 4
newline_style = "Unix"
use_small_heuristics = "Default"
imports_granularity = "Crate"
group_imports = "StdExternalCrate"
reorder_imports = true
reorder_modules = true
format_code_in_doc_comments = true
```

`cargo +nightly fmt --all -- --check` must pass in CI. Do not hand-format around the tool.

### 3.2 Workspace lints

Declared once in the root `Cargo.toml` and inherited by every member via `lints.workspace = true`:

```toml
[workspace.lints.rust]
unsafe_code = "forbid"
missing_docs = "warn"
unused_must_use = "deny"

[workspace.lints.clippy]
all = { level = "deny", priority = -1 }
pedantic = { level = "warn", priority = -1 }
module_name_repetitions = "allow"
must_use_candidate = "allow"
missing_errors_doc = "allow"
unwrap_used = "deny"
expect_used = "deny"
panic = "deny"
todo = "deny"
dbg_macro = "deny"
print_stdout = "deny"
print_stderr = "deny"
```

CI gate: `cargo clippy --workspace --all-targets --all-features -- -D warnings`.

Rules of engagement for lint noise: fix the code; if a lint is genuinely wrong for a call site,
use a **narrow** `#[allow(clippy::...)]` with a one-line reason, never a module-wide allow, and
never `#![allow(...)]` in a crate root without a comment explaining why.

### 3.3 Documentation

- Every public item has a `///` doc comment; every crate has a `//!` header stating its role and a
  usage example.
- Doc examples run as doctests and must compile against the facade (`rust_micro::...`).
- Reference wire-protocol constants in docs so reviewers can diff against `go-micro` source.
- `# Errors` and `# Panics` sections are required for public fallible APIs (clippy allows the
  missing-doc lints above, but reviewers enforce the `# Errors` section).

---

## 4. `tokio` `tracing` Observability Standard

`tracing` is the **only** logging/tracing primitive in the codebase. `log`, `println!`,
`eprintln!`, and `dbg!` are banned in library code (enforced by the lints in §3.2).

### 4.1 Subscriber wiring (`micro_core::logger`)

`micro_core::logger` wraps `tracing-subscriber` and is the single place a subscriber is installed:

- `EnvFilter` built from `MICRO_LOG_LEVEL`, falling back to `RUST_LOG`, falling back to `info`.
- Output format selected by `MICRO_LOG_FORMAT`:
  - `pretty` (default in debug builds) — human readable,
  - `compact` (default in release builds),
  - `json` (production; `tracing-subscriber`'s `json` feature, one object per line).
- ANSI colouring is disabled automatically when stdout is not a TTY or `NO_COLOR` is set.
- The installed registry exposes a `reload::Handle` so `micro` CLI / `Debug` endpoints can change
  the filter at runtime.
- Users can attach extra layers (`tracing-opentelemetry`, `console-subscriber`) through
  `logger::with_layer(layer)`; the framework must never call `tracing_subscriber::fmt::init()`
  itself or take over the global subscriber unconditionally.

Initialization happens once, in `Service::run()` / cli bootstrap; libraries never install a
subscriber.

### 4.2 Structured events, static messages

Values go in as fields; the message stays a constant, lowercase, no-trailing-period phrase:

```rust
tracing::info!(
    micro.service = %service_name,
    micro.endpoint = %endpoint,
    micro.id = %request_id,
    elapsed_ms = elapsed.as_millis() as u64,
    "rpc request handled"
);
```

- Use the `micro.*` field namespace for framework fields (`micro.service`, `micro.endpoint`,
  `micro.id`, `micro.node`, `micro.version`, `micro.codec`, `micro.registry`, `micro.broker`).
- Use `%value` for `Display`, `?value` for `Debug`, and the bare `value = ...` form for numbers and
  bools.
- Never build the log message by `format!`ing the fields — that defeats structured querying.
- Never log a whole request/response body or anything in `Metadata` that may hold credentials.

### 4.3 Level semantics

| Level | Use for |
| :--- | :--- |
| `error!` | Unrecoverable faults: listener died, registry connection permanently lost, protocol violation from a peer, invariant break |
| `warn!` | Recoverable trouble: retry awarded, node evicted, config fell back to defaults, malformed client request rejected |
| `info!` | Lifecycle: listening address, registered/deregistered service, plugin selected, shutdown, gateway route table loaded |
| `debug!` | Per-request decisions: endpoint selected, codec negotiated, broker message dispatched, load-balancer choice |
| `trace!` | Wire detail: raw frame headers, TXT record payloads, TTL renewal ticks, connection pool churn |

`error!` is not for expected RPC failures that are returned to the caller as an `Error` — those are
`warn!`/`debug!` on the server and surface to the caller in the JSON envelope.

### 4.4 Spans

- Every asynchronous entry point gets a span: `Client::call`, `Client::stream`, `Server::handle`,
  `Broker::publish`, `Broker::subscribe` handler, `Registry::register`/`deregister`,
  `Store::read`/`write`, `Config::load`, `Web::serve`.
- Prefer `#[tracing::instrument]` with explicit `skip`:

  ```rust
  #[tracing::instrument(
      name = "rpc.call",
      skip(self, req, opts),
      fields(micro.service = %target, micro.endpoint = %endpoint, micro.id = %id),
      err
  )]
  async fn call(&self, target: &str, endpoint: &str, req: &[u8], opts: CallOptions)
      -> Result<Response>;
  ```

  Always `skip(self, ...)` and always skip bodies/credentials. Use `err` so returned errors are
  recorded once, at the boundary that produced them.
- Build spans with `tracing::info_span!` only when `#[instrument]` cannot express it (e.g. a span
  that outlives one function). Span level is `info` for request paths, `debug` for internal
  fan-out.
- Any `tokio::spawn` inside a request path must carry the context:
  `.instrument(tracing::Span::current())`. Fan-out to several children uses
  `tracing::Span::current().clone()` per child, or `tokio::task::JoinSet` +
  `Instrument` on the joined future.
- Name spans with dotted names: `rpc.call`, `rpc.stream`, `broker.publish`, `registry.register`,
  `web.request`.

### 4.5 Cross-process propagation

- `Client` injects the current span's correlation data into outgoing `Metadata`:
  `Micro-Id` (generated if absent) and `traceparent` when a `tracing-opentelemetry` layer is
  installed.
- `Server` extracts `Micro-Id` / `traceparent` from incoming headers into the request `Context`
  and into the `rpc.call` span (as a parent where a propagator is configured), so a Go caller and a
  Rust callee share one trace id.
- The `Micro-Id` generated for a request is the same value written to the outgoing header, the
  span field, and any `errors::Error` detail logged for that request — one id, end to end.
- `Debug.Trace` (when enabled) is implemented as a `tracing` layer that records span close events
  into the ring buffer served by `Debug.Stats`; do not build a parallel tracing mechanism.

### 4.6 Required span fields by module

| Span | Required fields |
| :--- | :--- |
| `rpc.call` / `rpc.stream` | `micro.service`, `micro.endpoint`, `micro.id`, `micro.node`, `micro.codec` |
| `server.handle` | `micro.service`, `micro.endpoint`, `micro.id`, `remote.addr` |
| `broker.publish` | `micro.topic`, `micro.broker`, payload `bytes` |
| `broker.subscribe` | `micro.topic`, `micro.broker`, `subscriber.id` |
| `registry.register` | `micro.registry`, `micro.service`, `micro.version`, `micro.node` |
| `web.request` | `http.method`, `http.route`, `http.status`, `micro.id` |

---

## 5. Testing Conventions

- Unit tests live in `#[cfg(test)] mod tests` beside the code; integration tests in `tests/`.
- Tests may `unwrap()` freely; the ban in §2.2 is for library code.
- Any test that installs a `tracing` subscriber uses `tracing_subscriber::fmt().with_test_writer()`
  or a captured writer layer — never the global default, and never assert on stdout.
- Interop tests (`tests/go-interop`) assert on the wire: header names, content types, the
  `{id, code, detail, status}` envelope, TXT record bytes after `zlib` + hex decoding.
- A new plugin driver ships with: a conformance suite run against every implementation of its
  trait, and (for infrastructure drivers) a `docker-compose` service.

---

## 6. Review Checklist

Before a PR is reviewable:

- [ ] `cargo +nightly fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets --all-features -- -D warnings`
- [ ] `cargo test --workspace` (and `cargo test -p <crate> --features <plugin>` for touched plugins)
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
- [ ] No `unwrap`/`expect`/`panic!`/`println!`/`log::` added to library code
- [ ] New public API has rustdoc with an example, and an `# Errors` section if fallible
- [ ] New async entry point has a span with the fields from §4.6
- [ ] New `tokio::spawn` propagates the span or is owned by a `JoinSet`/`CancellationToken`
- [ ] Wire-affecting changes cross-checked against `go-micro` v5 source and covered by
      `tests/go-interop`
