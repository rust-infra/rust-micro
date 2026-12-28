#![allow(clippy::print_stdout)]
//! `greeter` service, the reference example.
//!
//! ```bash
//! cargo run --example greeter
//! cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'
//! ```
//!
//! It uses the mDNS registry and HTTP transport by default, i.e. the same
//! defaults as `go-micro`, so a Go service and this binary see each other.

use rust_micro::prelude::*;
use serde::{Deserialize, Serialize};

/// Request payload.
#[derive(Debug, Serialize, Deserialize)]
pub struct HelloRequest {
    /// Who to greet.
    pub name: String,
}

/// Response payload.
#[derive(Debug, Serialize, Deserialize)]
pub struct HelloResponse {
    /// Greeting text.
    pub greeting: String,
    /// Correlation id of the request, echoed back for trace assertions.
    pub trace_id: String,
}

/// Handler type; `Default` is required by `#[handler]`.
#[derive(Default)]
pub struct Greeter;

#[rust_micro::handler]
impl Greeter {
    /// Says hello and echoes the request id.
    pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {} from rust", req.name),
            trace_id: ctx.id().to_owned(),
        })
    }

    /// Echoes the name unchanged, for byte-for-byte comparisons with Go.
    pub async fn echo(&self, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: req.name,
            trace_id: String::new(),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let config = rust_micro::cmd::Config::from_env_and_args()?;
    let service = Service::builder()
        .name("greeter")
        .version("1.0.0")
        .from_config(config)
        .build()?;

    for handler in Greeter::handlers() {
        service.handle(handler)?;
    }

    service.run().await
}
