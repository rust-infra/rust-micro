//! `micro` — inspect services, call endpoints, scaffold projects.
//!
//! Mirrors the subset of `go-micro`'s `micro` CLI that this port can support
//! today: `services`, `call`, `stream`, `health`, `plugins`, `new`.

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::{process::ExitCode, sync::Arc};

use micro_core::{
    client::Client,
    cmd::Config,
    codec::CONTENT_TYPE_JSON,
    context::Context,
    errors::{Error, Result},
    registry::Registry,
    selector::RandomSelector,
};
use tokio::io::AsyncBufReadExt as _;

const USAGE: &str = "\
micro — rust-micro service tool

USAGE:
    micro <COMMAND> [OPTIONS]

COMMANDS:
    services                 List registered services (JSON)
    call <service> <endpoint> [json]
                             Call an endpoint and print the response
    stream <service> <endpoint> [json]
                             Open a bidirectional stream and print messages
    health <service>         Call Debug.Health on a service
    plugins                  Show external driver availability
    new <name> [--dir <dir>] Scaffold a new service
    help                     Show this message

OPTIONS (global, also via MICRO_* env vars):
    --registry <name>        mdns | memory
    --transport <name>       http | memory
    --registry_address <a,b> Registry addresses
";

fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("micro: cannot start async runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(&arguments)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("micro: {} ({})", err.detail, err.code);
            ExitCode::FAILURE
        }
    }
}

async fn run(arguments: &[String]) -> Result<()> {
    micro_plugins::register_all();
    let Some(command) = arguments.first() else {
        println!("{USAGE}");
        return Ok(());
    };

    match command.as_str() {
        "help" | "--help" | "-h" => {
            println!("{USAGE}");
            Ok(())
        }
        "plugins" => {
            for status in micro_plugins::driver_status() {
                println!(
                    "{:<10} {:<10} feature={:<10} {}",
                    status.name,
                    status.component,
                    status.feature,
                    if status.enabled {
                        "enabled"
                    } else {
                        "unavailable"
                    }
                );
            }
            Ok(())
        }
        "services" => services(arguments).await,
        "call" => call(arguments).await,
        "stream" => stream(arguments).await,
        "health" => health(arguments).await,
        "new" => new_service(arguments),
        other => Err(Error::bad_request(
            "go.micro.cli",
            format!("unknown command {other}; run `micro help`"),
        )),
    }
}

fn config_from(arguments: &[String]) -> Result<Config> {
    let env: Vec<(String, String)> = std::env::vars().collect();
    Config::from_parts(arguments, &env)
}

fn positional(arguments: &[String]) -> Vec<&String> {
    let mut result = Vec::new();
    let mut index = 1;
    while index < arguments.len() {
        let argument = &arguments[index];
        if argument.starts_with("--") {
            if !argument.contains('=')
                && arguments
                    .get(index + 1)
                    .is_some_and(|value| !value.starts_with("--"))
            {
                index += 1;
            }
        } else {
            result.push(argument);
        }
        index += 1;
    }
    result
}

fn client_for(config: &Config) -> Result<Client> {
    let registry: Arc<dyn Registry> = config.build_registry()?;
    let transport = config.build_transport()?;
    Ok(Client::new(registry, Arc::new(RandomSelector), transport)
        .with_options(config.client_options()))
}

async fn services(arguments: &[String]) -> Result<()> {
    let config = config_from(arguments)?;
    let registry = config.build_registry()?;
    let found = registry.list_services().await?;
    let json = serde_json::to_string_pretty(&found)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
    println!("{json}");
    Ok(())
}

async fn call(arguments: &[String]) -> Result<()> {
    let positional = positional(arguments);
    let (Some(service), Some(endpoint)) = (positional.first(), positional.get(1)) else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro call <service> <endpoint> [json]",
        ));
    };
    let body = positional
        .get(2)
        .map_or_else(|| "{}".to_owned(), |json| (*json).clone());

    // Validate locally so a typo is a CLI error, not a remote 400.
    serde_json::from_str::<serde_json::Value>(&body)
        .map_err(|err| Error::bad_request("go.micro.cli", format!("invalid JSON: {err}")))?;

    let config = config_from(arguments)?;
    let client = client_for(&config)?;
    let ctx = Context::new(micro_core::util::unique_id(""));
    let response = client
        .call_raw(
            &ctx,
            service,
            endpoint,
            bytes_from(body.as_bytes()),
            CONTENT_TYPE_JSON,
        )
        .await?;

    match serde_json::from_slice::<serde_json::Value>(&response) {
        Ok(value) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_owned())
            );
        }
        Err(_) => println!("{}", String::from_utf8_lossy(&response)),
    }
    Ok(())
}

async fn health(arguments: &[String]) -> Result<()> {
    let positional = positional(arguments);
    let Some(service) = positional.first() else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro health <service>",
        ));
    };

    let config = config_from(arguments)?;
    let client = client_for(&config)?;
    let ctx = Context::new(micro_core::util::unique_id(""));
    let response = client
        .call_raw(
            &ctx,
            service,
            "Debug.Health",
            bytes_from(b"{}"),
            CONTENT_TYPE_JSON,
        )
        .await?;
    println!("{}", String::from_utf8_lossy(&response));
    Ok(())
}

async fn stream(arguments: &[String]) -> Result<()> {
    let positional = positional(arguments);
    let (Some(service), Some(endpoint)) = (positional.first(), positional.get(1)) else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro stream <service> <endpoint> [json]",
        ));
    };
    let body = positional
        .get(2)
        .map_or_else(|| "{}".to_owned(), |json| (*json).clone());
    serde_json::from_str::<serde_json::Value>(&body)
        .map_err(|err| Error::bad_request("go.micro.cli", format!("invalid JSON: {err}")))?;

    let config = config_from(arguments)?;
    let client = client_for(&config)?;
    let ctx = Context::new(micro_core::util::unique_id(""));
    let mut stream = client
        .stream_raw(
            &ctx,
            service,
            endpoint,
            bytes_from(body.as_bytes()),
            CONTENT_TYPE_JSON,
        )
        .await?;

    let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    let mut stdin_open = true;
    loop {
        tokio::select! {
            line = lines.next_line(), if stdin_open => {
                match line {
                    Ok(Some(line)) if line.trim() == "exit" => {
                        stream.close().await?;
                        stdin_open = false;
                    }
                    Ok(Some(line)) if !line.trim().is_empty() => {
                        serde_json::from_str::<serde_json::Value>(&line)
                            .map_err(|err| Error::bad_request("go.micro.cli", format!("invalid JSON: {err}")))?;
                        stream.send_raw(bytes_from(line.as_bytes())).await?;
                    }
                    Ok(Some(_)) => {}
                    Ok(None) => {
                        stream.finish_input().await?;
                        stdin_open = false;
                    }
                    Err(err) => return Err(Error::bad_request("go.micro.cli", err.to_string())),
                }
            }
            message = stream.recv_raw() => {
                match message? {
                    Some(body) => println!("{}", String::from_utf8_lossy(&body[..])),
                    None => break,
                }
            }
        }
    }
    Ok(())
}

fn bytes_from(bytes: &[u8]) -> bytes::Bytes {
    bytes::Bytes::copy_from_slice(bytes)
}

fn new_service(arguments: &[String]) -> Result<()> {
    let positional = positional(arguments);
    let Some(name) = positional.first() else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro new <name> [--dir <dir>]",
        ));
    };

    let dir = arguments
        .iter()
        .position(|argument| argument == "--dir")
        .and_then(|index| arguments.get(index + 1))
        .map_or_else(|| (*name).clone(), |dir| dir.clone());

    let root = std::path::Path::new(&dir);
    std::fs::create_dir_all(root.join("src"))
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;

    let manifest = format!(
        "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n\
         [dependencies]\nrust-micro = \"0.1\"\ntokio = {{ version = \"1\", features = [\"full\"] }}\n\
         serde = {{ version = \"1\", features = [\"derive\"] }}\n"
    );
    std::fs::write(root.join("Cargo.toml"), manifest)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;

    let main = r#"//! Generated by `micro new`.
use rust_micro::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct HelloRequest {
    pub name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HelloResponse {
    pub greeting: String,
}

#[derive(Default)]
pub struct Greeter;

#[rust_micro::service(name = "__SERVICE_NAME__")]
impl Greeter {
    pub async fn hello(&self, req: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {}", req.name),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let service = Greeter::service_builder().build()?;
    service.run().await
}
"#;
    let main = main.replace("__SERVICE_NAME__", name);
    std::fs::write(root.join("src/main.rs"), main)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;

    println!("created {}", root.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_space_separated_flag_values() -> Result<()> {
        let arguments = vec![
            "services".to_owned(),
            "--registry".to_owned(),
            "mdns".to_owned(),
            "--server-address".to_owned(),
            ":9100".to_owned(),
        ];
        let config = config_from(&arguments)?;
        assert_eq!(config.registry, "mdns");
        assert_eq!(config.server_address, ":9100");
        Ok(())
    }

    #[test]
    fn option_values_do_not_leak_into_command_positionals() {
        let arguments = vec![
            "call".to_owned(),
            "greeter".to_owned(),
            "Greeter.Hello".to_owned(),
            "{}".to_owned(),
            "--registry".to_owned(),
            "etcd".to_owned(),
            "--registry-address".to_owned(),
            "127.0.0.1:2379".to_owned(),
        ];
        let values = positional(&arguments);
        assert_eq!(
            values
                .iter()
                .map(|value| value.as_str())
                .collect::<Vec<_>>(),
            ["greeter", "Greeter.Hello", "{}"]
        );
    }
}
