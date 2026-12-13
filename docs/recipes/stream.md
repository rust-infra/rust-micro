# Add a Bidirectional Stream

Use a `StreamHandler` when both sides send multiple messages over one open
connection. `#[rust_micro::service]` only generates unary handlers, so stream
endpoints are registered explicitly.

## Server

```rust
use std::sync::Arc;

use rust_micro::{
    prelude::*,
    server::{Stream, StreamHandler},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct ChatMessage {
    pub text: String,
}

struct ChatStream;

#[rust_micro::async_trait]
impl StreamHandler for ChatStream {
    fn endpoint(&self) -> &str {
        "Chat.Stream"
    }

    async fn handle(&self, stream: &mut Stream) -> Result<()> {
        let _ = stream.request::<ChatMessage>()?;

        while let Some(message) = stream.recv::<ChatMessage>().await? {
            stream
                .send(&ChatMessage {
                    text: format!("echo: {}", message.text),
                })
                .await?;
        }

        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let service = Service::builder()
        .name("chat")
        .handle_stream(Arc::new(ChatStream))
        .build()?;
    service.run().await
}
```

## Client

```rust
use std::sync::Arc;

use rust_micro::{
    client::Client,
    cmd::Config,
    context::Context,
    errors::Result,
    selector::RandomSelector,
    util::unique_id,
};

async fn chat() -> Result<()> {
    let config = Config::from_env_and_args()?;
    let client = Client::new(
        config.build_registry()?,
        Arc::new(RandomSelector),
        config.build_transport()?,
    );
    let ctx = Context::new(unique_id(""));
    let mut stream = client
        .stream(
            &ctx,
            "chat",
            "Chat.Stream",
            &ChatMessage {
                text: "open".to_owned(),
            },
        )
        .await?;

    stream
        .send(&ChatMessage {
            text: "hello".to_owned(),
        })
        .await?;
    if let Some(reply) = stream.recv::<ChatMessage>().await? {
        println!("{}", reply.text);
    }
    stream.close().await?;
    Ok(())
}
```

The same `ChatMessage` type must be in scope for the client snippet. The CLI is
also useful for manual checks:

```bash
micro stream chat Chat.Stream '{"text":"open"}'
```

Then type one JSON message per line and press `Ctrl-D` to close stdin.

## Protocol Rules

- Call `stream.request()` once to consume the initial opening request.
- Use `recv()` and `send()` for the messages after the opening frame.
- Call `close()` when the client is done; it sends EOS.
- A handler that returns `Err` sends a structured stream error.
- Do not hold `std` or `parking_lot` guards across `.await`.

## Agent Checklist

- Do not add a stream method to `#[service]` and expect it to be routed; use
  `handle_stream`.
- Choose JSON (`recv`/`send`) or protobuf (`recv_proto`/`send_proto`)
  consistently on both sides.
- Keep the endpoint name identical on the server, client, and registry.
- Close the stream when finished so the peer does not wait forever.
