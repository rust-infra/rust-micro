//! Consul-backed `greeter` example.
//!
//! Start Consul, then run this example with the `consul` feature:
//!
//! ```bash
//! docker compose up -d consul
//! cargo run --features consul --example consul_registry
//! ```
//!
//! The example defaults to the Consul registry at `127.0.0.1:8500`. Override the
//! endpoint with `--registry_address` or `MICRO_REGISTRY_ADDRESS`.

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
            greeting: format!("hello {} from rust consul", request.name),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let mut config = Config::from_env_and_args()?;
    if config.registry == "mdns" {
        config.registry = "consul".to_owned();
    }

    Greeter::service_builder()
        .from_config(config)
        .build()?
        .run()
        .await
}
