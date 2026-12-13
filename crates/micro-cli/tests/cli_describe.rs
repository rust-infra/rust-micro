#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
//! Process-level CLI coverage for multi-version `micro describe`.

use std::{
    process::{Command, Output},
    sync::Arc,
    time::{Duration, Instant},
};

use micro_core::{
    broker::{Broker, memory::MemoryBroker},
    cmd::Config,
    errors::{Error, Result},
    registry::{
        Registry,
        mdns::{MdnsOptions, MdnsRegistry},
    },
    service::Service,
    transport::{Transport, memory::MemoryTransport},
    util::unique_id,
};
use serde_json::Value;
use tokio::time::sleep;

fn run_describe(service: &str, extra: &[&str]) -> Output {
    let mut arguments = vec!["describe".to_owned(), service.to_owned()];
    arguments.extend(extra.iter().map(|value| (*value).to_owned()));
    arguments.push("--json".to_owned());

    Command::new(env!("CARGO_BIN_EXE_micro"))
        .args(arguments)
        .env("MICRO_REGISTRY", "mdns")
        .output()
        .expect("run micro describe")
}

fn versions(value: &Value) -> Vec<&str> {
    value["services"]
        .as_array()
        .map(|services| {
            services
                .iter()
                .filter_map(|service| service["version"].as_str())
                .collect()
        })
        .unwrap_or_default()
}

async fn wait_for(
    service: &str,
    extra: &[&str],
    predicate: impl Fn(&Value) -> bool,
) -> std::result::Result<Value, String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut last_stdout = String::new();
    let mut last_stderr = String::new();

    while Instant::now() < deadline {
        let output = run_describe(service, extra);
        last_stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        last_stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        if output.status.success()
            && let Ok(value) = serde_json::from_str::<Value>(&last_stdout)
            && predicate(&value)
        {
            return Ok(value);
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!(
        "describe did not converge; stdout: {last_stdout}; stderr: {last_stderr}"
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a multicast-capable interface; run with `cargo test -p micro-cli --test cli_describe -- --ignored`"]
async fn cli_describe_reports_all_mdns_versions() -> Result<()> {
    let interface = std::env::var("MICRO_REGISTRY_INTERFACE")
        .ok()
        .and_then(|value| value.parse().ok());
    let registry: Arc<dyn Registry> = Arc::new(MdnsRegistry::with_options(MdnsOptions {
        interface,
        ..MdnsOptions::default()
    }));
    let transport: Arc<dyn Transport> = Arc::new(MemoryTransport::new());
    let broker: Arc<dyn Broker> = Arc::new(MemoryBroker::new());
    let service_name = unique_id("cli-multi");

    let mut services = Vec::new();
    for version in ["v1", "v2"] {
        let service = Service::builder()
            .name(service_name.clone())
            .version(version)
            .id(version)
            .registry(Arc::clone(&registry))
            .transport(Arc::clone(&transport))
            .broker(Arc::clone(&broker))
            .from_config(Config {
                server_address: "127.0.0.1:0".to_owned(),
                ..Config::default()
            })
            .build()?;
        service.start().await?;
        services.push(service);
    }

    let result = async {
        let all = wait_for(&service_name, &[], |value| {
            let versions = versions(value);
            versions.contains(&"v1") && versions.contains(&"v2")
        })
        .await
        .map_err(|err| Error::internal_server_error("cli.describe.test", err))?;

        let latest = wait_for(&service_name, &["--latest"], |value| {
            value["version"] == "v2"
                && value["services"]
                    .as_array()
                    .is_some_and(|services| services.len() == 1)
        })
        .await
        .map_err(|err| Error::internal_server_error("cli.describe.test", err))?;

        let exact = wait_for(&service_name, &["--version", "v1"], |value| {
            value["version"] == "v1"
                && value["services"]
                    .as_array()
                    .is_some_and(|services| services.len() == 1)
        })
        .await
        .map_err(|err| Error::internal_server_error("cli.describe.test", err))?;

        Ok::<_, Error>((all, latest, exact))
    }
    .await;

    for service in &services {
        let _ = service.stop().await;
    }

    let (all, latest, exact) = result?;
    let all_versions = versions(&all);
    assert!(all_versions.contains(&"v1"));
    assert!(all_versions.contains(&"v2"));
    assert_eq!(latest["version"], "v2");
    assert_eq!(latest["services"].as_array().map(Vec::len), Some(1));
    assert_eq!(exact["version"], "v1");
    assert_eq!(exact["services"].as_array().map(Vec::len), Some(1));
    Ok(())
}
