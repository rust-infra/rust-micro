//! etcd-backed `greeter` example.
//!
//! Start etcd, then run this example with the `etcd` feature:
//!
//! ```bash
//! docker compose up -d etcd
//! cargo run --features etcd --example etcd_registry
//! ```
//!
//! The example defaults to the etcd registry at `127.0.0.1:2379`. Override the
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
            greeting: format!("hello {} from rust etcd", request.name),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let mut config = Config::from_env_and_args()?;
    if config.registry == "mdns" {
        config.registry = "etcd".to_owned();
    }

    Greeter::service_builder()
        .from_config(config)
        .build()?
        .run()
        .await
}
