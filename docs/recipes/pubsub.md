# Publish and Subscribe

Use the broker for events that are not request/response RPCs. The built-in
`memory` broker is local to one process; use NATS, Redis, RabbitMQ, or Kafka
when services are separate processes.

## Cargo.toml

```toml
[dependencies]
rust-micro = "0.1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
```

## In-Process Example

```rust
use std::{sync::Arc, time::Duration};

use rust_micro::{
    broker::{self, memory::MemoryBroker},
    cmd::Config,
    prelude::*,
    registry::memory::MemoryRegistry,
    transport::memory::MemoryTransport,
};
use serde::Serialize;

#[derive(Serialize)]
struct UserCreated {
    id: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;

    let service = Service::builder()
        .name("events")
        .registry(Arc::new(MemoryRegistry::new()))
        .transport(Arc::new(MemoryTransport::new()))
        .broker(Arc::new(MemoryBroker::new()))
        .from_config(Config {
            server_address: "127.0.0.1:0".to_owned(),
            ..Config::default()
        })
        .build()?;

    service.start().await?;
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = service
        .subscribe(
            "user.created",
            broker::handler(move |event| {
                let sender = sender.clone();
                async move {
                    let _ = sender.send(event);
                }
            }),
        )
        .await?;

    let ctx = Context::new(rust_micro::util::unique_id(""));
    service
        .publish(&ctx, "user.created", &UserCreated { id: "42".to_owned() })
        .await?;

    let event = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
        .await
        .map_err(|err| rust_micro::Error::timeout("events", err.to_string()))?
        .ok_or_else(|| {
            rust_micro::Error::internal_server_error("events", "event was not delivered")
        })?;
    let payload = String::from_utf8_lossy(&event.message.body);
    tracing::info!(topic = %event.topic, payload = %payload, "event received");

    subscriber.unsubscribe().await?;
    service.stop().await
}
```

## Lifecycle

1. Build and `start()` the service so the broker is connected.
2. Call `service.subscribe(...)`.
3. Call `service.publish(...)` with a `Context` and a serializable payload.
4. Unsubscribe and `stop()` during shutdown.

`Service::publish` sets the Go event headers, including `Micro-Topic` and
`Micro-Id`. Publishing with no subscribers is not an error.

## External Brokers

Enable a driver feature and register the plugin before building `cmd::Config`:

```toml
rust-micro = { version = "0.1", features = ["nats"] }
```

```rust
rust_micro::register_plugins();
let config = rust_micro::cmd::Config::from_env_and_args()?;
```

```bash
MICRO_BROKER=nats MICRO_BROKER_ADDRESS=127.0.0.1:4222 cargo run
```

See [plugins.md](plugins.md) for the complete driver matrix.

## Agent Checklist

- Do not subscribe before `start()` on a production manager; the broker may not
  be connected yet.
- The handler returns `()` and runs asynchronously; use a channel or shared
  state if the caller needs the result.
- Use the external drivers in [plugins.md](plugins.md) for cross-process
  delivery instead of the memory broker.
- Keep topics stable and documented; they are part of the service contract.
