#![allow(clippy::print_stdout)]
//! Client example: calls any service endpoint and prints the JSON response.
//!
//! ```bash
//! cargo run --example call -- greeter Greeter.Hello '{"name":"rust"}'
//! ```

use std::sync::Arc;

use rust_micro::{
    client::{Client, Options},
    cmd::Config,
    codec::CONTENT_TYPE_JSON,
    context::Context,
    errors::{Error, Result},
    selector::RandomSelector,
    util::unique_id,
};

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let (Some(service), Some(endpoint)) = (arguments.first(), arguments.get(1)) else {
        return Err(Error::bad_request(
            "go.micro.example",
            "usage: call <service> <endpoint> [json]",
        ));
    };
    let payload = arguments
        .get(2)
        .map_or_else(|| "{}".to_owned(), |json| json.clone());

    let config = Config::from_env_and_args()?;
    let client = Client::new(
        config.build_registry()?,
        Arc::new(RandomSelector),
        config.build_transport()?,
    )
    .with_options(Options {
        timeout: std::time::Duration::from_secs(5),
        ..Options::default()
    });

    let ctx = Context::new(unique_id(""));
    let response = client
        .call_raw(
            &ctx,
            service,
            endpoint,
            payload.as_bytes().to_vec().into(),
            CONTENT_TYPE_JSON,
        )
        .await?;

    println!("{}", String::from_utf8_lossy(&response));
    Ok(())
}
