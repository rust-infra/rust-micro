//! `micro` — thin command-line wrapper around `micro_cli`.

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::process::ExitCode;

use micro_cli::{Error, Result, USAGE, describe, generate, runtime, scaffold, skill};
use tokio::io::AsyncBufReadExt as _;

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
    micro_cli::register_plugins();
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
            for status in micro_cli::plugins() {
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
        "describe" => describe_command(arguments).await,
        "call" => call_command(arguments).await,
        "stream" => stream_command(arguments).await,
        "health" => health_command(arguments).await,
        "generate" => generate_command(arguments),
        "new" => new_command(arguments),
        "skill" => skill_command(arguments),
        other => Err(Error::bad_request(
            "go.micro.cli",
            format!("unknown command {other}; run `micro help`"),
        )),
    }
}

fn wants_help(arguments: &[String]) -> bool {
    arguments
        .iter()
        .any(|argument| argument == "--help" || argument == "-h")
}

async fn services(arguments: &[String]) -> Result<()> {
    let config = runtime::config_from_args(arguments)?;
    let found = runtime::services(&config).await?;
    let json = serde_json::to_string_pretty(&found)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
    println!("{json}");
    Ok(())
}

async fn describe_command(arguments: &[String]) -> Result<()> {
    if wants_help(arguments) {
        println!("{}", describe::USAGE);
        return Ok(());
    }
    let (options, config_arguments) = describe::options_from_args(arguments)?;
    let positional = runtime::positional(&config_arguments);
    let Some(service) = positional.first() else {
        return Err(Error::bad_request("go.micro.cli", describe::USAGE));
    };
    let config = runtime::config_from_args(&config_arguments)?;
    let report = describe::describe(&config, service, &options).await?;
    if options.as_json {
        println!("{}", describe::to_json(&report)?);
    } else {
        print!("{}", describe::render_text(&report));
    }
    Ok(())
}

async fn call_command(arguments: &[String]) -> Result<()> {
    let positional = runtime::positional(arguments);
    let (Some(service), Some(endpoint)) = (positional.first(), positional.get(1)) else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro call <service> <endpoint> [json]",
        ));
    };
    let body = positional
        .get(2)
        .map_or_else(|| "{}".to_owned(), |json| (*json).clone());
    let config = runtime::config_from_args(arguments)?;
    let response = runtime::call(&config, service, endpoint, &body).await?;
    render_response(&response);
    Ok(())
}

async fn health_command(arguments: &[String]) -> Result<()> {
    let positional = runtime::positional(arguments);
    let Some(service) = positional.first() else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro health <service>",
        ));
    };
    let config = runtime::config_from_args(arguments)?;
    let response = runtime::health(&config, service).await?;
    println!("{}", String::from_utf8_lossy(&response));
    Ok(())
}

async fn stream_command(arguments: &[String]) -> Result<()> {
    let positional = runtime::positional(arguments);
    let (Some(service), Some(endpoint)) = (positional.first(), positional.get(1)) else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "usage: micro stream <service> <endpoint> [json]",
        ));
    };
    let body = positional
        .get(2)
        .map_or_else(|| "{}".to_owned(), |json| (*json).clone());
    let config = runtime::config_from_args(arguments)?;
    let mut stream = runtime::open_stream(&config, service, endpoint, &body).await?;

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

fn generate_command(arguments: &[String]) -> Result<()> {
    if wants_help(arguments) {
        println!("{}", generate::USAGE);
        return Ok(());
    }
    let options = generate::options_from_args(arguments)?;
    let output = generate::run(&options)?;
    println!("generated {}", output.bindings.display());
    if let Some(descriptor) = output.descriptor {
        println!("generated {}", descriptor.display());
    }
    if output.service_dir.is_dir() {
        println!("service scaffolds {}", output.service_dir.display());
    }
    Ok(())
}

fn new_command(arguments: &[String]) -> Result<()> {
    if wants_help(arguments) {
        println!("{}", scaffold::USAGE);
        return Ok(());
    }
    let options = scaffold::options_from_args(arguments)?;
    scaffold::run_default(&options)?;
    println!("created {}", options.dir.display());
    Ok(())
}

fn skill_command(arguments: &[String]) -> Result<()> {
    if arguments.len() == 1 || wants_help(arguments) {
        println!("{}", skill::USAGE);
        return Ok(());
    }
    if arguments
        .get(1)
        .is_none_or(|argument| argument.as_str() != "install")
    {
        return Err(Error::bad_request(
            "go.micro.cli",
            "unknown skill subcommand; run `micro skill --help`",
        ));
    }
    let options = skill::options_from_args(&arguments[1..])?;
    let installed = skill::install(&options)?;
    println!(
        "{} {}",
        if installed.written {
            "installed"
        } else {
            "up to date"
        },
        installed.path.display()
    );
    Ok(())
}

fn render_response(response: &[u8]) {
    match serde_json::from_slice::<serde_json::Value>(response) {
        Ok(value) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_owned())
            );
        }
        Err(_) => println!("{}", String::from_utf8_lossy(response)),
    }
}

fn bytes_from(bytes: &[u8]) -> bytes::Bytes {
    bytes::Bytes::copy_from_slice(bytes)
}
