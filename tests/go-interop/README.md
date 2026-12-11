# Go <-> Rust interop harness

Proves the contract in [`docs/ARCHITECTURE.md`](../../docs/ARCHITECTURE.md) §2:
a Rust `rust-micro` service and a Go `go-micro` v5 service must discover each
other over mDNS and call each other over the HTTP (`mucp`) transport without a
gateway or adapter.

## Scenarios

| # | Caller | Callee | Asserts |
| :-- | :--- | :--- | :--- |
| 1 | Go `micro.Client.Call` | Rust `Greeter.Hello` | JSON body, `Micro-Service`/`Micro-Endpoint` routing, `Micro-Id` propagation |
| 2 | Rust `Client::call` | Go `Greeter.Hello` | same, reversed |
| 3 | either | `Debug.Health` | `{"status":"ok"}` from both implementations |
| 4 | either | unknown endpoint | `Micro-Error` carries `{id,code,detail,status}` with `code=404` |
| 5 | both | mDNS registry | one `greeter` record with one node per implementation |

## Running

```bash
./tests/go-interop/run.sh
```

The runner builds the Rust peer, executes the Go test suite, writes
`tests/go-interop/interop-report.json`, and fails on any test failure, timeout,
or skipped scenario. Override the multicast interface with
`INTEROP_MDNS_INTERFACE` and the report path with `INTEROP_REPORT`.

The first run fetches the pinned Go modules. The matrix requires a multicast
IPv4 interface; on this Mac the default is `en0`.

## What "compatible" means here

* `Micro-Service`, `Micro-Endpoint`, `Micro-Method`, `Micro-Id`, `Micro-Error`
  headers survive the HTTP round trip verbatim.
* `Content-Type` selects the codec for JSON and protobuf calls.
* Errors are the JSON envelope `{"id","code","detail","status"}` in the
  `Micro-Error` header, never a bare string.
* mDNS: `mdnsTxt` JSON -> zlib -> lowercase hex -> <=255-byte TXT chunks, so
  both registries decode each other's records.
* Registry records keep Go's field names (`name`, `version`, `metadata`,
  `endpoints`, `nodes`, `address`).
* HTTP/1.1 and H2C both support bidirectional streams. The H2C path uses a
  test-only `transport.Transport` adapter around the official go-micro client;
  it negotiates length-prefixed H2C frames with `Micro-H2-Framing: length`.
  Rust-to-Go H2C keeps go-micro's raw DATA-chunk convention.
* HTTP broker events cross in both directions through `micro.http.broker`
  service discovery.
