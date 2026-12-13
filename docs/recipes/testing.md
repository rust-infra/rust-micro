# Write Deterministic Integration Tests

Use the `memory` registry, transport, and broker for tests. They keep
discovery and RPC in-process, avoid multicast, and let the kernel choose an
ephemeral port.

## Test

```rust
use std::sync::Arc;

use rust_micro::{
    broker::memory::MemoryBroker,
    cmd::Config,
    prelude::*,
    registry::memory::MemoryRegistry,
    transport::memory::MemoryTransport,
};

#[tokio::test]
async fn greeter_round_trip() -> Result<()> {
    let service = Greeter::service_builder()
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(Config {
            server_address: "127.0.0.1:0".to_owned(),
            ..Config::default()
        })
        .build()?;

    service.start().await?;
    let result: Result<HelloResponse> = service
        .client()
        .call(
            "greeter",
            "Greeter.Hello",
            &HelloRequest {
                name: "rust".to_owned(),
            },
        )
        .await;
    service.stop().await?;

    let response = result?;
    assert_eq!(response.greeting, "hello rust");
    Ok(())
}
```

This assumes `Greeter`, `HelloRequest`, and `HelloResponse` from the
[unary recipe](unary.md).

## Rules

- Pass an explicit `Config` and call `.from_config(config)` so tests do not
  read the developer's `MICRO_*` environment or command-line flags.
- Use `127.0.0.1:0` for the server address.
- Use the same `MemoryRegistry` and `MemoryTransport` for the service and any
  separate `Client`.
- Call `start()` before calling or subscribing, and `stop()` during cleanup.
- If a call must be asserted and still clean up, store the result, stop the
  service, and then apply `?` or `assert_eq!`.

## Multi-Service Test

Use one `service::Group` when services share a registry and broker. It starts in
declaration order and stops in reverse order:

```rust
let group = rust_micro::service::Group::new(vec![first, second])?;
group.start().await?;
// assertions
group.stop().await?;
```

## Agent Checklist

- Do not use mDNS in unit tests; multicast is unavailable in many CI sandboxes.
- Do not bind a fixed port; port collisions make agent retries confusing.
- Do not use `tokio::time::sleep` for synchronization unless the protocol has
  no completion signal.
- For stream tests, close the stream and assert EOS.
- For broker tests, wait on a channel with a timeout instead of sleeping
  forever.
