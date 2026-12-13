//! `micro` — inspect services, call endpoints, scaffold projects.
//!
//! Mirrors the subset of `go-micro`'s `micro` CLI that this port can support
//! today: `services`, `describe`, `call`, `stream`, `health`, `plugins`, `new`.

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::{cmp::Ordering, path::PathBuf, process::ExitCode, sync::Arc};

use micro_core::{
    client::Client,
    cmd::Config,
    codec::CONTENT_TYPE_JSON,
    context::Context,
    errors::{Error, Result},
    registry::{Registry, Service as RegistryService},
    selector::RandomSelector,
};
use tokio::io::AsyncBufReadExt as _;

const USAGE: &str = "\
micro — rust-micro service tool

USAGE:
    micro <COMMAND> [OPTIONS]

COMMANDS:
    services                 List registered services (JSON)
    describe <service> [--version <version> | --latest] [--json]
                             Show versions, endpoints, schemas, and nodes
    call <service> <endpoint> [json]
                             Call an endpoint and print the response
    stream <service> <endpoint> [json]
                             Open a bidirectional stream and print messages
    health <service>         Call Debug.Health on a service
    plugins                  Show external driver availability
    generate <proto>... [--include <dir>]... [--out-dir <dir>] [--service-dir <dir>] [--json]
                             Generate Rust bindings and editable service scaffolds from .proto files
    new <name> [--dir <dir>] Scaffold a new service
    help                     Show this message

OPTIONS (global, also via MICRO_* env vars):
    --registry <name>        mdns | memory
    --transport <name>       http | memory
    --registry_address <a,b> Registry addresses
";

const DESCRIBE_USAGE: &str =
    "usage: micro describe <service> [--version <version> | --latest] [--json]";
const GENERATE_USAGE: &str = "usage: micro generate <proto>... [--include <dir>]... [--out-dir <dir>] [--service-dir <dir>] [--json]";
const DEFAULT_GENERATE_OUT_DIR: &str = "src/generated";
const DEFAULT_GENERATE_SERVICE_DIR: &str = "src/services";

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
        "describe" => describe(arguments).await,
        "call" => call(arguments).await,
        "stream" => stream(arguments).await,
        "health" => health(arguments).await,
        "generate" => generate(arguments),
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

async fn describe(arguments: &[String]) -> Result<()> {
    let (options, config_arguments) = describe_options(arguments)?;
    let positional = positional(&config_arguments);
    let Some(service) = positional.first() else {
        return Err(Error::bad_request("go.micro.cli", DESCRIBE_USAGE));
    };

    let config = config_from(&config_arguments)?;
    let registry = config.build_registry()?;
    let services = registry.get_services(service).await?;
    let (services, selected_version) = if options.latest {
        let (services, version) = select_latest(service, services)?;
        (services, Some(version))
    } else if let Some(version) = options.version.as_deref() {
        (
            select_version(service, services, Some(version))?,
            Some(version.to_owned()),
        )
    } else {
        (select_version(service, services, None)?, None)
    };

    if options.as_json {
        println!(
            "{}",
            describe_json(service, selected_version.as_deref(), &services)?
        );
    } else {
        print_describe(service, selected_version.as_deref(), &services);
    }
    Ok(())
}

struct DescribeOptions {
    as_json: bool,
    latest: bool,
    version: Option<String>,
}

fn describe_options(arguments: &[String]) -> Result<(DescribeOptions, Vec<String>)> {
    let mut as_json = false;
    let mut latest = false;
    let mut version = None;
    let mut config_arguments = Vec::with_capacity(arguments.len());
    let mut index = 0;
    while index < arguments.len() {
        let argument = &arguments[index];
        if argument == "--json" {
            as_json = true;
            index += 1;
            continue;
        }
        if argument == "--latest" {
            latest = true;
            index += 1;
            continue;
        }
        if argument.starts_with("--latest=") {
            return Err(Error::bad_request("go.micro.cli", DESCRIBE_USAGE));
        }
        if let Some(value) = argument.strip_prefix("--version=") {
            if value.is_empty() || value.starts_with("--") {
                return Err(Error::bad_request("go.micro.cli", DESCRIBE_USAGE));
            }
            version = Some(value.to_owned());
            index += 1;
            continue;
        }
        if argument == "--version" {
            let Some(value) = arguments.get(index + 1) else {
                return Err(Error::bad_request("go.micro.cli", DESCRIBE_USAGE));
            };
            if value.is_empty() || value.starts_with("--") {
                return Err(Error::bad_request("go.micro.cli", DESCRIBE_USAGE));
            }
            version = Some(value.clone());
            index += 2;
            continue;
        }
        config_arguments.push(argument.clone());
        index += 1;
    }
    if latest && version.is_some() {
        return Err(Error::bad_request("go.micro.cli", DESCRIBE_USAGE));
    }
    Ok((
        DescribeOptions {
            as_json,
            latest,
            version,
        },
        config_arguments,
    ))
}

fn select_version(
    service: &str,
    services: Vec<RegistryService>,
    version: Option<&str>,
) -> Result<Vec<RegistryService>> {
    let Some(version) = version else {
        if services.is_empty() {
            return Err(Error::not_found(
                "go.micro.cli",
                format!("service {service} not found"),
            ));
        }
        return Ok(services);
    };

    let filtered: Vec<RegistryService> = services
        .into_iter()
        .filter(|record| record.version == version)
        .collect();
    if filtered.is_empty() {
        return Err(Error::not_found(
            "go.micro.cli",
            format!("service {service} version {version} not found"),
        ));
    }
    Ok(filtered)
}

fn select_latest(
    service: &str,
    services: Vec<RegistryService>,
) -> Result<(Vec<RegistryService>, String)> {
    let Some(selected) = services
        .iter()
        .max_by(|left, right| compare_versions(&left.version, &right.version))
    else {
        return Err(Error::not_found(
            "go.micro.cli",
            format!("service {service} not found"),
        ));
    };
    let version = selected.version.clone();
    let selected: Vec<RegistryService> = services
        .into_iter()
        .filter(|record| record.version == version)
        .collect();
    Ok((selected, version))
}

/// Orders numeric versions before non-numeric labels, and compares numeric
/// components numerically. Stable releases sort after pre-releases.
fn compare_versions(left: &str, right: &str) -> Ordering {
    version_key(left).cmp(&version_key(right))
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct VersionKey<'a> {
    numeric: Option<Vec<u64>>,
    release: bool,
    raw: &'a str,
}

fn version_key(version: &str) -> VersionKey<'_> {
    let without_v = version
        .strip_prefix('v')
        .or_else(|| version.strip_prefix('V'))
        .filter(|rest| rest.chars().next().is_some_and(|ch| ch.is_ascii_digit()))
        .unwrap_or(version);
    let without_build = without_v
        .split_once('+')
        .map_or(without_v, |(head, _)| head);
    let (core, prerelease) = without_build
        .split_once('-')
        .map_or((without_build, false), |(head, _)| (head, true));
    let components: Vec<&str> = core.split('.').collect();
    let numeric = if components.is_empty()
        || components
            .iter()
            .any(|part| part.is_empty() || !part.chars().all(|ch| ch.is_ascii_digit()))
    {
        None
    } else {
        components
            .iter()
            .map(|part| part.parse::<u64>().ok())
            .collect()
    };
    VersionKey {
        numeric,
        release: !prerelease,
        raw: version,
    }
}

fn describe_json(
    service: &str,
    version: Option<&str>,
    services: &[RegistryService],
) -> Result<String> {
    let output = serde_json::json!({
        "schema_version": 1,
        "name": service,
        "version": version,
        "services": services,
    });
    serde_json::to_string_pretty(&output)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))
}

fn print_describe(service: &str, version: Option<&str>, services: &[RegistryService]) {
    println!("service: {service}");
    if let Some(version) = version {
        println!("selected version: {version}");
    }
    println!("versions: {}", services.len());
    for record in services {
        println!();
        println!("version: {}", record.version);
        if !record.metadata.is_empty() {
            println!("metadata:");
            for (key, value) in &record.metadata {
                println!("  {key}={value}");
            }
        }

        println!("endpoints:");
        if record.endpoints.is_empty() {
            println!("  (none)");
        }
        for endpoint in &record.endpoints {
            println!("  {}", endpoint.name);
            if let Some(request) = &endpoint.request {
                println!("    request: {}", describe_value(request));
            }
            if let Some(response) = &endpoint.response {
                println!("    response: {}", describe_value(response));
            }
            for (key, value) in &endpoint.metadata {
                println!("    {key}={value}");
            }
        }

        println!("nodes:");
        if record.nodes.is_empty() {
            println!("  (none)");
        }
        for node in &record.nodes {
            println!("  {} @ {}", node.id, node.address);
            for (key, value) in &node.metadata {
                println!("    {key}={value}");
            }
        }
    }
}

fn describe_value(value: &micro_core::registry::Value) -> String {
    if value.values.is_empty() {
        format!("{} ({})", value.name, value.kind)
    } else {
        format!(
            "{} ({}, {} fields)",
            value.name,
            value.kind,
            value.values.len()
        )
    }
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

#[derive(Debug, Default, PartialEq, Eq)]
struct GenerateOptions {
    protos: Vec<PathBuf>,
    includes: Vec<PathBuf>,
    out_dir: PathBuf,
    service_dir: PathBuf,
    emit_json: bool,
}

fn generate(arguments: &[String]) -> Result<()> {
    if arguments
        .iter()
        .any(|argument| argument == "--help" || argument == "-h")
    {
        println!("{GENERATE_USAGE}");
        return Ok(());
    }

    let options = generate_options(arguments)?;
    let mut builder = micro_build::Builder::new()
        .out_dir(&options.out_dir)
        .relative_includes(true)
        .service_scaffolds(&options.service_dir)
        .emit_json(options.emit_json);
    for proto in &options.protos {
        builder = builder.compile_proto(proto.clone());
    }
    for include in &options.includes {
        builder = builder.include(include.clone());
    }
    builder.compile()?;

    println!(
        "generated {}",
        options.out_dir.join("rust_micro.rs").display()
    );
    if options.emit_json {
        println!(
            "generated {}",
            options.out_dir.join("rust_micro.json").display()
        );
    }
    if options.service_dir.is_dir() {
        println!("service scaffolds {}", options.service_dir.display());
    }
    Ok(())
}

fn generate_options(arguments: &[String]) -> Result<GenerateOptions> {
    let mut options = GenerateOptions {
        out_dir: PathBuf::from(DEFAULT_GENERATE_OUT_DIR),
        service_dir: PathBuf::from(DEFAULT_GENERATE_SERVICE_DIR),
        ..GenerateOptions::default()
    };
    let mut index = 1;
    while index < arguments.len() {
        let argument = &arguments[index];
        if let Some(value) = argument
            .strip_prefix("--out-dir=")
            .or_else(|| argument.strip_prefix("--out_dir="))
        {
            options.out_dir = PathBuf::from(value);
        } else if let Some(value) = argument
            .strip_prefix("--service-dir=")
            .or_else(|| argument.strip_prefix("--service_dir="))
        {
            options.service_dir = PathBuf::from(value);
        } else if let Some(value) = argument.strip_prefix("--include=") {
            options.includes.push(PathBuf::from(value));
        } else {
            match argument.as_str() {
                "--out-dir" | "--out_dir" => {
                    options.out_dir = PathBuf::from(next_flag_value(arguments, index, argument)?);
                    index += 1;
                }
                "--service-dir" | "--service_dir" => {
                    options.service_dir =
                        PathBuf::from(next_flag_value(arguments, index, argument)?);
                    index += 1;
                }
                "--include" => {
                    options
                        .includes
                        .push(PathBuf::from(next_flag_value(arguments, index, argument)?));
                    index += 1;
                }
                "--json" => options.emit_json = true,
                other if other.starts_with("--") => {
                    return Err(Error::bad_request(
                        "go.micro.cli",
                        format!("unknown generate flag {other}; {GENERATE_USAGE}"),
                    ));
                }
                proto => options.protos.push(PathBuf::from(proto)),
            }
        }
        index += 1;
    }
    if options.protos.is_empty() {
        return Err(Error::bad_request(
            "go.micro.cli",
            format!("missing .proto input; {GENERATE_USAGE}"),
        ));
    }
    Ok(options)
}

fn next_flag_value<'a>(arguments: &'a [String], index: usize, flag: &str) -> Result<&'a str> {
    arguments
        .get(index + 1)
        .filter(|value| !value.starts_with("--"))
        .map(String::as_str)
        .ok_or_else(|| {
            Error::bad_request(
                "go.micro.cli",
                format!("{flag} requires a value; {GENERATE_USAGE}"),
            )
        })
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

    let agents = AGENTS_TEMPLATE.replace("__SERVICE_NAME__", name);
    std::fs::write(root.join("AGENTS.md"), agents)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;

    println!("created {}", root.display());
    Ok(())
}

const AGENTS_TEMPLATE: &str = r#"# AGENTS.md

This project is a [`rust-micro`](https://docs.rs/rust-micro) service named
`__SERVICE_NAME__`.

## Commands

```bash
cargo check
cargo test
cargo run
```

If the `micro` CLI is installed, call the generated endpoint with:

```bash
micro call __SERVICE_NAME__ Greeter.Hello '{"name":"rust"}'
```

Inspect a running service's versions, endpoints, schemas, and nodes:

```bash
micro describe __SERVICE_NAME__ --json
micro describe __SERVICE_NAME__ --latest --json
micro describe __SERVICE_NAME__ --version <version> --json
```

## Golden path

- Keep request and response types `serde`-friendly:
  `#[derive(Debug, Serialize, Deserialize)]`.
- Add endpoints as public `async fn` methods inside the
  `#[rust_micro::service(name = "__SERVICE_NAME__")]` impl block.
- Each public method becomes `<Type>.<method>` (for example `Greeter.Hello`).
- Handlers may take `(req)` or `(ctx, req)` and return
  `rust_micro::Result<Response>`.
- The receiver type must implement `Default`.
- Response types must implement both `Serialize` and `Deserialize`; the handler
  macro infers endpoint schemas from both directions.
- Prefer `#[rust_micro::service]`; use `#[rust_micro::handler]` only when you
  need to register handlers manually.
- For external drivers, enable the matching `rust-micro` feature and call
  `rust_micro::register_plugins()` before building `cmd::Config`.

## Rules

- Return `rust_micro::errors::Error` values instead of panicking in handlers.
- Do not edit build output or generated files.
- Prefer the `memory` registry/transport and `127.0.0.1:0` in tests so they do
  not depend on mDNS or external services.
- Run `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` before finishing.

## References

- API docs: https://docs.rs/rust-micro
- Architecture: https://github.com/rust-infra/rust-micro/blob/main/docs/ARCHITECTURE.md
- Examples: https://github.com/rust-infra/rust-micro/tree/main/examples
"#;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use micro_core::registry::{Endpoint, Node, RegisterOptions, Value, memory::MemoryRegistry};

    use super::*;

    fn sample_service(version: &str) -> RegistryService {
        RegistryService {
            name: "greeter".to_owned(),
            version: version.to_owned(),
            metadata: BTreeMap::from([("team".to_owned(), "platform".to_owned())]),
            endpoints: vec![Endpoint {
                name: "Greeter.Hello".to_owned(),
                request: Some(Value::new("HelloRequest", "struct")),
                response: Some(Value::new("HelloResponse", "struct")),
                metadata: BTreeMap::new(),
            }],
            nodes: vec![Node {
                id: "greeter-1".to_owned(),
                address: "127.0.0.1:8080".to_owned(),
                metadata: BTreeMap::from([("protocol".to_owned(), "mucp".to_owned())]),
            }],
        }
    }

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

    #[test]
    fn generate_options_parse_inputs_includes_and_output() -> Result<()> {
        let options = generate_options(&[
            "generate".to_owned(),
            "proto/greeter.proto".to_owned(),
            "proto/common.proto".to_owned(),
            "--include".to_owned(),
            "proto".to_owned(),
            "--include=third_party".to_owned(),
            "--out-dir=generated".to_owned(),
            "--service-dir=services".to_owned(),
            "--json".to_owned(),
        ])?;
        assert_eq!(
            options.protos,
            vec![
                PathBuf::from("proto/greeter.proto"),
                PathBuf::from("proto/common.proto")
            ]
        );
        assert_eq!(
            options.includes,
            vec![PathBuf::from("proto"), PathBuf::from("third_party")]
        );
        assert_eq!(options.out_dir, PathBuf::from("generated"));
        assert_eq!(options.service_dir, PathBuf::from("services"));
        assert!(options.emit_json);
        Ok(())
    }

    #[test]
    fn generate_options_use_go_style_underscore_and_default_output() -> Result<()> {
        let options = generate_options(&[
            "generate".to_owned(),
            "proto/greeter.proto".to_owned(),
            "--out_dir".to_owned(),
            "generated".to_owned(),
        ])?;
        assert_eq!(options.out_dir, PathBuf::from("generated"));
        assert!(!options.emit_json);

        let options = generate_options(&["generate".to_owned(), "proto/greeter.proto".to_owned()])?;
        assert_eq!(options.out_dir, PathBuf::from(DEFAULT_GENERATE_OUT_DIR));
        assert_eq!(
            options.service_dir,
            PathBuf::from(DEFAULT_GENERATE_SERVICE_DIR)
        );
        Ok(())
    }

    #[test]
    fn generate_options_reject_missing_values_and_inputs() {
        assert!(generate_options(&["generate".to_owned(), "--out-dir".to_owned()]).is_err());
        assert!(generate_options(&["generate".to_owned(), "--include".to_owned()]).is_err());
        assert!(generate_options(&["generate".to_owned(), "--service-dir".to_owned()]).is_err());
        assert!(generate_options(&["generate".to_owned(), "--json".to_owned()]).is_err());
        assert!(
            generate_options(&[
                "generate".to_owned(),
                "proto/greeter.proto".to_owned(),
                "--unknown".to_owned()
            ])
            .is_err()
        );
    }

    #[test]
    fn new_service_writes_agents_md() -> Result<()> {
        let dir = std::env::temp_dir().join(micro_core::util::unique_id("rust-micro-new"));
        let arguments = vec![
            "new".to_owned(),
            "greeter".to_owned(),
            "--dir".to_owned(),
            dir.to_string_lossy().into_owned(),
        ];

        let result = new_service(&arguments);
        let agents = std::fs::read_to_string(dir.join("AGENTS.md"))
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()));
        let _ = std::fs::remove_dir_all(&dir);

        result?;
        let agents = agents?;
        assert!(agents.contains("`greeter`"));
        assert!(agents.contains("#[rust_micro::service(name = \"greeter\")]"));
        assert!(agents.contains("cargo test"));
        Ok(())
    }

    #[test]
    fn describe_json_has_a_stable_envelope() -> Result<()> {
        let services = vec![sample_service("v1")];
        let json = describe_json("greeter", None, &services)?;
        let value: serde_json::Value = serde_json::from_str(&json)
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;

        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["name"], "greeter");
        assert!(value["version"].is_null());
        assert_eq!(value["services"][0]["version"], "v1");
        assert_eq!(
            value["services"][0]["endpoints"][0]["name"],
            "Greeter.Hello"
        );
        assert_eq!(
            value["services"][0]["endpoints"][0]["request"]["name"],
            "HelloRequest"
        );
        assert_eq!(
            value["services"][0]["nodes"][0]["address"],
            "127.0.0.1:8080"
        );
        Ok(())
    }

    #[test]
    fn describe_json_records_the_version_filter() -> Result<()> {
        let services = vec![sample_service("v1")];
        let json = describe_json("greeter", Some("v1"), &services)?;
        let value: serde_json::Value = serde_json::from_str(&json)
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        assert_eq!(value["version"], "v1");
        Ok(())
    }

    #[test]
    fn describe_options_keep_the_service_and_registry_flags() -> Result<()> {
        let arguments = vec![
            "describe".to_owned(),
            "--version".to_owned(),
            "v1".to_owned(),
            "--json".to_owned(),
            "greeter".to_owned(),
            "--registry".to_owned(),
            "memory".to_owned(),
        ];
        let (options, filtered) = describe_options(&arguments)?;
        assert!(options.as_json);
        assert!(!options.latest);
        assert_eq!(options.version.as_deref(), Some("v1"));
        assert!(filtered.contains(&"--registry".to_owned()));
        let values = positional(&filtered);
        assert_eq!(
            values
                .iter()
                .map(|value| value.as_str())
                .collect::<Vec<_>>(),
            ["greeter"]
        );
        Ok(())
    }

    #[test]
    fn describe_options_accept_equals_version() -> Result<()> {
        let arguments = vec![
            "describe".to_owned(),
            "greeter".to_owned(),
            "--version=v2".to_owned(),
        ];
        let (options, filtered) = describe_options(&arguments)?;
        assert_eq!(options.version.as_deref(), Some("v2"));
        let values = positional(&filtered);
        assert_eq!(
            values
                .iter()
                .map(|value| value.as_str())
                .collect::<Vec<_>>(),
            ["greeter"]
        );
        Ok(())
    }

    #[test]
    fn describe_options_reject_empty_or_missing_version() {
        for arguments in [
            vec![
                "describe".to_owned(),
                "greeter".to_owned(),
                "--version".to_owned(),
            ],
            vec![
                "describe".to_owned(),
                "greeter".to_owned(),
                "--version=".to_owned(),
            ],
        ] {
            assert!(describe_options(&arguments).is_err());
        }
    }

    #[test]
    fn describe_options_accept_latest() -> Result<()> {
        let arguments = vec![
            "describe".to_owned(),
            "--latest".to_owned(),
            "greeter".to_owned(),
            "--json".to_owned(),
        ];
        let (options, filtered) = describe_options(&arguments)?;
        assert!(options.as_json);
        assert!(options.latest);
        assert!(options.version.is_none());
        let values = positional(&filtered);
        assert_eq!(
            values
                .iter()
                .map(|value| value.as_str())
                .collect::<Vec<_>>(),
            ["greeter"]
        );
        Ok(())
    }

    #[test]
    fn describe_options_reject_latest_with_version() {
        let arguments = vec![
            "describe".to_owned(),
            "greeter".to_owned(),
            "--latest".to_owned(),
            "--version".to_owned(),
            "v1".to_owned(),
        ];
        assert!(describe_options(&arguments).is_err());
    }

    #[test]
    fn select_version_filters_exactly() -> Result<()> {
        let services = vec![sample_service("v1"), sample_service("v2")];
        let filtered = select_version("greeter", services, Some("v2"))?;
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].version, "v2");
        assert!(select_version("greeter", vec![sample_service("v1")], Some("v9")).is_err());
        Ok(())
    }

    #[test]
    fn select_latest_prefers_numeric_versions() -> Result<()> {
        let services = vec![
            sample_service("latest"),
            sample_service("1.9.0"),
            sample_service("1.10.0"),
        ];
        let (filtered, version) = select_latest("greeter", services)?;
        assert_eq!(version, "1.10.0");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].version, "1.10.0");
        Ok(())
    }

    #[test]
    fn select_latest_handles_prerelease_and_named_versions() -> Result<()> {
        let prerelease = vec![sample_service("1.0.0-alpha"), sample_service("1.0.0")];
        let (_, version) = select_latest("greeter", prerelease)?;
        assert_eq!(version, "1.0.0");

        let named = vec![sample_service("beta"), sample_service("latest")];
        let (_, version) = select_latest("greeter", named)?;
        assert_eq!(version, "latest");
        Ok(())
    }

    #[tokio::test]
    async fn describe_json_lists_all_memory_versions() -> Result<()> {
        let registry = MemoryRegistry::new();
        for version in ["v1", "v2"] {
            registry
                .register(sample_service(version), RegisterOptions::default())
                .await?;
        }

        let services = registry.get_services("greeter").await?;
        let json = describe_json("greeter", None, &services)?;
        let value: serde_json::Value = serde_json::from_str(&json)
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        let versions: Vec<&str> = value["services"]
            .as_array()
            .map(|services| {
                services
                    .iter()
                    .filter_map(|service| service["version"].as_str())
                    .collect()
            })
            .unwrap_or_default();

        assert!(versions.contains(&"v1"));
        assert!(versions.contains(&"v2"));
        Ok(())
    }
}
