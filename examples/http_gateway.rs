//! HTTP API gateway example.
//!
//! The gateway listens over HTTP and forwards
//! `POST /api` calls to services discovered through the configured registry.
//! The target service and endpoint are carried in the `Micro-Service` and
//! `Micro-Endpoint` HTTP headers. By default it uses the same mDNS registry and
//! HTTP transport as the other examples.
//!
//! JSON requests return the gateway's JSON envelope. Non-JSON requests
//! (including `Content-Type: application/protobuf`) are forwarded as raw bytes
//! when the target service supports that codec; use
//! `cargo run --example proto_greeter` for a protobuf-capable backend.
//!
//! ```bash
//! # terminal 1
//! cargo run --example greeter
//!
//! # terminal 2
//! cargo run --example http_gateway
//!
//! # terminal 3
//! curl -sS -X POST http://127.0.0.1:8080/api \
//!   -H 'Micro-Service: greeter' \
//!   -H 'Micro-Endpoint: Greeter.Hello' \
//!   -H 'Content-Type: application/json' \
//!   -d '{"name":"rust"}'
//! ```
//!
//! Override the listen address with `--server_address` or
//! `MICRO_SERVER_ADDRESS`, for example
//! `cargo run --example http_gateway -- --server_address 0.0.0.0:8080`.

use std::sync::Arc;

use rust_micro::{api, client::Client, cmd::Config, prelude::*, selector::RandomSelector, web};

const DEFAULT_ADDRESS: &str = "127.0.0.1:8080";

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let mut config = Config::from_env_and_args()?;
    if config.server_address == ":0" {
        config.server_address = DEFAULT_ADDRESS.to_owned();
    }

    let registry = config.build_registry()?;
    let transport = config.build_transport()?;
    let broker = config.build_broker_with_registry(Arc::clone(&registry))?;
    let client = Client::new(Arc::clone(&registry), Arc::new(RandomSelector), transport)
        .with_options(config.client_options());
    let gateway = api::Gateway::new("api-gateway", Arc::clone(&registry), client, broker);

    web::Service::new("api-gateway", gateway.router())
        .with_registry(registry)
        .with_address(config.server_address)
        .run()
        .await
}
