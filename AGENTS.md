# AGENTS.md

## Project

`rust-micro` is an idiomatic Rust port of `go-micro` v5. Wire compatibility with
the real Go implementation is the primary constraint. Treat interoperability
claims as scoped to the real Go/Rust cases listed in `tests/*-interop/README.md`;
some mDNS and H2C cases use test adapters and are not proof of the official Go
mDNS plugin or every transport combination. The v0.1 Alpha scope and v0.2
roadmap are recorded in `docs/IMPLEMENTATION_PLAN.md` §5.

The project intentionally has no `agent`, model, or MCP module. Do not add one.

## Sources Of Truth

- `docs/IMPLEMENTATION_PLAN.md` — design decisions, wire contract, milestones.
- `docs/ARCHITECTURE.md` — condensed architecture and protocol rules.
- `docs/CODE_STYLE.md` — Rust style, lints, async rules, observability.
- `docs/STATUS.md` — implemented, blocked, and verified state.
- `tests/go-interop/README.md` — how the cross-language gate is assembled.

When code and docs disagree, treat the implementation plan as authoritative and
update the affected docs in the same change.

## Workspace

| Path | Role |
| --- | --- |
| `src/` | `rust-micro` facade; keep module paths aligned with `go-micro` |
| `crates/micro-core/` | kernel: registry, transport, broker, client, server, service |
| `crates/micro-macros/` | `#[handler]` / `#[service]` macros |
| `crates/micro-build/` | `.proto` codegen |
| `crates/micro-plugins/` | external drivers |
| `crates/micro-cli/` | `micro` binary |
| `tests/go-interop/` | strict Go/Rust interoperability matrix |
| `tests/plugin-interop/` | Docker-backed M5 driver matrix |
| `tests/proto-interop/` | `micro-build` vs Go `protoc-gen-micro` comparison |

## Commands

Run from the repository root:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./tests/go-interop/run.sh
./tests/proto-interop/run.sh
./tests/plugin-interop/run.sh
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

The Go interop gate needs Go and an active multicast-capable IPv4 interface. It
auto-selects one when `INTEROP_MDNS_INTERFACE` is unset; set that variable to
pin an interface. The gate is fail-closed: skips, timeouts, and missing
multicast support are failures. It writes the git-ignored
`tests/go-interop/interop-report.json`.

The plugin matrix starts `docker-compose.yml` and runs the configured backends.
Host ports can be overridden with the `MICRO_*_PORT` variables documented in
`tests/plugin-interop/README.md`. Protobuf builds use `protoc-bin-vendored`; the
interop scripts do not depend on `.vendor/`.

This checkout may use a local, git-ignored `.cargo/config.toml` and `.vendor/`
for offline builds. Never commit those paths or edit `.vendor/`; reproduce the
setup with `scripts/vendor.sh` plus `.cargo/config.toml.example`.

## Wire Compatibility

- Preserve `Micro-*` headers, the JSON error envelope
  `{id,code,detail,status}`, registry JSON field names, and mDNS TXT encoding
  (`JSON -> zlib -> lowercase hex -> <=255-byte chunks`).
- Raw H2C (`h2c`) follows go-micro's DATA-chunk convention for official Go
  server compatibility. Length-prefixed `h2c-framed` is for Rust peers and the
  test adapter; it carries empty bodies, structured stream errors, and EOS.
- HTTP broker subscribers are registered as `micro.http.broker` nodes with
  `topic` metadata. Publishing is best-effort/async; no subscriber is not an
  error.
- Any wire-level change requires updating the Go/Rust matrix and running the
  full `./tests/go-interop/run.sh` gate.

## Coding Rules

- Follow `docs/CODE_STYLE.md`; keep APIs native to Rust rather than transliterating
  Go (`ctx.metadata()`, not `ctx.get_metadata()`).
- No `unwrap`, `expect`, `panic!`, `todo!`, `dbg!`, or `println!` in library
  code. Tests and process bootstrap may use them.
- Use `tracing` for all library logging. Never add `log` or `println!`.
- Do not hold `std` or `parking_lot` guards across `.await`; use `tokio::sync`
  for anything crossing an await.
- No `unsafe`. Use `Bytes`/`BytesMut` and borrowed inputs on hot paths.
- Every public item needs docs; fallible public APIs need `# Errors`.
- Keep changes focused. Do not fix unrelated bugs or reformat untouched files.

## Testing Expectations

Start with the narrowest test for the changed module, then run the workspace
gate. For transport, registry, broker, or protocol changes, the Go interop gate
is mandatory. For public API changes, also run `cargo doc` with warnings denied.

## Git

- Never commit `target/`, `.vendor/`, `.cargo/config.toml`, or
  `tests/go-interop/interop-report.json`.
- Use small, focused commits with conventional prefixes (`feat:`, `fix:`,
  `docs:`, `chore:`).
- Do not rewrite published history or force-push unless explicitly asked.
- `main` is the integration branch; `master` may contain earlier history.

## Auto Memory

Save checkpoints promptly; do not wait for the user to ask. When Auto Memory
tooling is available, use the `am-checkpoint` workflow and store session
checkpoints under `codex/rust-micro/`.

Checkpoint at least when:

- a milestone or review fix is complete, especially after
  `./tests/go-interop/run.sh` passes;
- before a risky refactor, handoff, long pause, commit, push, or when the
  conversation is getting long;
- after a decision changes public API or wire behavior, or is likely to be
  revisited;
- before switching tasks or ending a long session.

Each checkpoint should state what changed, affected files, branch/commit,
verification commands and results, open risks, and the exact resume command.
Record durable engineering decisions as decision notes (`am-decide`) and small
facts or preferences with `am-remember`. Keep required repo rules in this file
or checked-in docs, not only in memory. If Auto Memory is unavailable, say so in
the final response instead of inventing a checkpoint.
