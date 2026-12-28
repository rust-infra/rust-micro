//! OpenTelemetry OTLP/gRPC `greeter` example.
//!
//! Start the local collector, then run this example with the `otel` feature:
//!
//! ```bash
//! docker compose up -d otel-collector
//! OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
//!   cargo run --features otel --example otel_greeter
//! ```
//!
//! Call the service from another terminal and inspect the collector output:
//!
//! ```bash
//! OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
//!   cargo run --features otel --example call -- \
//!   greeter Greeter.Hello '{"name":"rust"}'
//! docker compose logs -f otel-collector
//! ```

use rust_micro::{cmd::Config, prelude::*};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct HelloRequest {
    name: String,
}

#[derive(Serialize, Deserialize)]
struct HelloResponse {
    greeting: String,
}

#[derive(Default)]
struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, request: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {} from rust otel", request.name),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;

    let config = Config::from_env_and_args()?;
    Greeter::service_builder()
        .from_config(config)
        .build()?
        .run()
        .await
}
