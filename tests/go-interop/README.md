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
# terminal 1
cargo run --example greeter            # Rust service, mdns, http://:8080
# terminal 2
cd tests/go-interop && go run ./client greeter Greeter.Hello '{"name":"go"}'

# terminal 1 (stop the Rust one first: both bind :8080)
cd tests/go-interop && go run ./server
# terminal 2
cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'
```

The harness needs network access once, to fetch `go-micro.dev/v5` into the Go
module cache. It cannot run in this offline environment; the Rust half of every
scenario is covered by `crates/micro-core` integration tests instead (identical
header layout, error envelope, registry JSON, and mDNS TXT encoding).

## What "compatible" means here

* `Micro-Service`, `Micro-Endpoint`, `Micro-Method`, `Micro-Id`, `Micro-Error`
  headers survive the HTTP round trip verbatim.
* `Content-Type` selects the codec: `application/json` for the examples,
  `application/protobuf` once `micro-build` generates prost types.
* Errors are the JSON envelope `{"id","code","detail","status"}` in the
  `Micro-Error` header, never a bare string.
* mDNS: `mdnsTxt` JSON -> zlib -> lowercase hex -> <=255-byte TXT chunks, so
  both registries decode each other's records.
* Registry records keep Go's field names (`name`, `version`, `metadata`,
  `endpoints`, `nodes`, `address`).
