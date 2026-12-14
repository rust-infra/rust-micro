# Enable External Drivers

External drivers are feature-gated. Compile the feature, register the plugin
factories, then build `cmd::Config` from flags/environment.

## Feature Map

| Component | Drivers |
| --- | --- |
| Registry | `etcd`, `consul`, `nats`, `mdns` |
| Broker | `nats`, `redis`, `rabbitmq`, `kafka` |
| Transport | `grpc`, `nats`, `http-transport` |
| Store | `sql` (Postgres, MySQL, SQLite) |

The `plugins` feature enables every external driver at once.

## Application Wiring

The snippet assumes the `Greeter` service from the [unary recipe](unary.md).

```toml
[dependencies]
rust-micro = { version = "0.1", features = ["etcd", "nats"] }
```

```rust
use rust_micro::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::register_plugins();
    let config = rust_micro::cmd::Config::from_env_and_args()?;
    let service = Greeter::service_builder().from_config(config).build()?;
    service.run().await
}
```

`register_plugins()` must run before `Config::build_registry`, `build_broker`,
`build_transport`, or `build_store` resolves the driver name. It is idempotent.

## Configuration

```bash
MICRO_REGISTRY=etcd \
MICRO_REGISTRY_ADDRESS=127.0.0.1:2379 \
MICRO_BROKER=nats \
MICRO_BROKER_ADDRESS=127.0.0.1:4222 \
cargo run
```

Select NATS for RPC transport with `MICRO_TRANSPORT=nats`; the transport uses
`MICRO_TRANSPORT_ADDRESS` for its NATS server URLs and defaults to
`nats://127.0.0.1:4222`.

Select `MICRO_REGISTRY=nats` for go-micro's broadcast registry. Live registry
instances answer `micro.registry.nats.query` requests and publish registration
changes on `micro.registry.nats.watch`; there is no central service catalog.

The same values are accepted as flags:

```bash
cargo run -- \
  --registry etcd \
  --registry_address 127.0.0.1:2379 \
  --broker nats \
  --broker_address 127.0.0.1:4222
```

## Checking Availability

```bash
micro plugins
```

The CLI prints every known driver, its feature name, and whether it is compiled
in.

## Testing

Keep unit tests on `memory` drivers. The Docker-backed driver matrix lives in
[`tests/plugin-interop`](../../tests/plugin-interop/README.md); do not require
those services for ordinary `cargo test`.

## Agent Checklist

- Enable the matching Cargo feature before trying to select a driver.
- Call `register_plugins()` before building the config.
- Do not add driver-specific code to `micro-core`; use `micro-plugins`.
- Check `micro plugins` when a driver reports an unknown name.
- Prefer `memory` drivers in tests and examples that are expected to run
  offline.
