# Go ↔ Rust interoperability

Run the strict Go/Rust wire suite from the repository root:

```bash
./tests/go-interop/run.sh
```

The Go test harness builds the isolated Rust peer in `peer/`, runs it as a
separate process, records Go's JSON test events in the ignored
`interop-report.json`, and fails on failed, skipped, or timed-out scenarios.
It requires Go, Cargo, and an active multicast-capable IPv4 interface. The
harness auto-selects an interface; set `INTEROP_MDNS_INTERFACE` to pin one.

## Exercised paths

The suite covers both call directions for JSON and protobuf over HTTP/1.1,
request-header metadata in both directions (`Timeout`, `Accept`, `Micro-Auth`),
RS256 JWT issuance/verification in both directions with Go's JWT plugin,
bidirectional streaming over H2C, structured unary errors, HTTP broker events,
`Debug.Health`, Go→Rust `Debug.Stats`/`Debug.Trace` over HTTP/1.1, Go→Rust
`Debug.Log`/`Debug.MessageBus` over the H2C framed adapter, and the
`go-micro.dev/v5` gRPC transport. Go HTTP/1.1 interop covers unary calls only;
HTTP/1.1 streams are Rust-to-Rust (one request/response with length-prefixed
frames) and are not exercised against official Go. The test binary uses the Go
transport package from `go-micro.dev/v5` v5.30.1 for gRPC.

The suite also checks mDNS records and Go/Rust discovery using a test-local Go
`interfaceRegistry` that emits and parses the Go TXT encoding. It does not
instantiate the official Go mDNS registry plugin. Go→Rust H2C uses a test-only
Go `transport.Transport` adapter with `Micro-H2-Framing: length`; Rust→Go H2C
uses go-micro's raw DATA-chunk convention. Those adapter cases prove the stated
frame exchange, not every official transport implementation combination.
The suite also queries a Rust mDNS instance directly for `SRV`, `TXT`, and host
`A` records after PTR discovery, so the direct-query responder path is covered.
It also walks the DNS-SD `_services` enumeration PTR chain to recover a Rust
service name without prior discovery.

The mDNS adapter uses go-micro's PTR naming shape, `<service>.<domain>`, rather
than the DNS-SD `_service._tcp.<domain>` convention. The official Go mDNS
registry has no interface-selection option, so the adapter remains the
deterministic test peer for the selected multicast interface.

This matrix uses `go-micro.dev/v5` v5.30.1. The Docker-backed plugin matrix uses
a separate Go baseline and is documented in `tests/plugin-interop/README.md`.

Each CI/review run should report the number of leaf tests from the JSON report;
parent `TestM1Interop` subtest groups are not counted as leaf cases. No blanket
"100% wire compatibility" claim follows from this finite matrix.
