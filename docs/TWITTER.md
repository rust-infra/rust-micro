# Twitter / X copy

Character counts treat each URL as 23 characters, per X's link handling.
Recheck counts after editing.

## Single post (274/280)

```text
go-micro v5, but idiomatic Rust — and the wire compatibility to prove it.

rust-micro keeps Micro-* headers, the JSON error envelope, registry records, and mDNS TXT on the paths it tests.

Native services, Go peers, feature-gated drivers. v0.1 alpha.
https://github.com/rust-infra/rust-micro
```

## Thread (7 posts)

```text
1/7
Matching go-micro's API is the easy part. Matching its wire format is what makes Go and Rust peers work.

rust-micro treats go-micro v5's wire contract as the constraint and tests it against real Go peers.

v0.1 alpha. What works, what's scoped, how to try it.

---

2/7
The wire details that matter:

- Micro-* headers
- {id, code, detail, status} error envelope
- registry JSON records
- mDNS TXT: JSON → zlib → hex → ≤255-byte chunks

The Rust API can feel native; the bytes still have to match.

---

3/7
Two ways to define a service:

- #[rust_micro::service] — zero-proto Rust structs with serde and automatic endpoint schemas
- micro-build — protobuf-first, typed client/server stubs, streaming signatures

Both feed the same server, registry, and client.

---

4/7
Drivers are feature-gated:

HTTP/1.1, raw H2C, gRPC, mDNS, etcd, Consul, NATS (registry/broker/transport), Redis, Rabbit MQ, Kafka, SQL.

Built-ins (mdns/memory, http/memory, file/memory) need no external process.

---

5/7
The micro CLI covers the loop:

micro new · generate · call · stream · describe · services · health · plugins

It also installs an Agent Skill for Claude Code / Codex:

micro skill install

---

6/7
Scope is explicit.

v0.1 alpha. Interop claims are limited to documented Go/Rust cases. The status file lists what is implemented, what is blocked, and why — no blanket "100% compatible" claim.

---

7/7
If you need new services in Rust that still talk to go-micro peers, start here:

https://github.com/rust-infra/rust-micro
https://docs.rs/rust-micro

Architecture diagram: docs/ARCHITECTURE.png

#RustLang #golang
```

## Chinese single post (192/280)

```text
go-micro v5 的 Rust 移植，不只 API 像，wire 层也按测试过的路径对齐。

Micro-* headers、JSON 错误信封、registry 记录、mDNS TXT 编码都保留；支持 #[rust_micro::service] 和 .proto 两种服务定义。

v0.1 alpha，互通范围写在文档里。
https://github.com/rust-infra/rust-micro
```

## Media and alt text

Attach `docs/ARCHITECTURE.png` to the first or second post.

```text
Layered rust-micro architecture diagram: applications and tooling, the rust-micro facade, the micro-core kernel, feature-gated micro-plugins drivers, and wire/infrastructure backends.
```
