# rust-micro Task Recipes

Short, copy-paste-oriented guides for users and coding agents. Each recipe
states when to use it, the smallest working code, the command to verify it, and
the mistakes agents make most often.

The same guidance ships as an Agent Skill: `micro new` writes it into new
projects, and `micro skill install` adds it to existing ones. The canonical
copy lives at [`skills/rust-micro/SKILL.md`](../../skills/rust-micro/SKILL.md).

| Task | Recipe |
| --- | --- |
| Add a unary endpoint | [unary.md](unary.md) |
| Add a bidirectional stream | [stream.md](stream.md) |
| Publish and subscribe | [pubsub.md](pubsub.md) |
| Add handler middleware | [middleware.md](middleware.md) |
| Require JWT authentication | [auth.md](auth.md) |
| Share application state | [state.md](state.md) |
| Write deterministic tests | [testing.md](testing.md) |
| Generate a service from `.proto` | [proto.md](proto.md) |
| Build a custom tool with the `micro-cli` library | [library.md](library.md) |
| Enable etcd, NATS, and other drivers | [plugins.md](plugins.md) |
| Host a web service or API gateway | [web-api.md](web-api.md) |

## Agent Checklist

- Prefer `#[rust_micro::service]` for unary endpoints; it generates routing,
  JSON codecs, endpoint schemas, and `service_builder()`.
- `#[service]` does not generate stream endpoints. Register streams with
  `Service::builder().handle_stream(...)`.
- Response types need both `Serialize` and `Deserialize`; the handler macro
  infers endpoint schemas from both directions.
- The macro creates a fresh `Default` receiver per request. Put shared state in
  a custom `Handler`, not in the macro receiver; see [state.md](state.md).
- Tests should use the `memory` registry, transport, and broker with
  `127.0.0.1:0`; do not depend on mDNS or external services.
- Use `web::Service` for axum/WebSocket routes and `api::Gateway` for
  `/rpc`, `/api`, `/event`, and `/proxy`; the gateway must share the backend
  registry and broker.
- Enable a plugin feature and call `rust_micro::register_plugins()` before
  building `cmd::Config`.
- Use `micro describe <service> [--version <version> | --latest] --json` to
  inspect registered versions, endpoints, schemas, and nodes at runtime.
- Run `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` before finishing.

The runnable versions of the core patterns live in
[`tests/recipes.rs`](../../tests/recipes.rs); the web/api patterns live in
[`tests/web_api_recipe.rs`](../../tests/web_api_recipe.rs).
