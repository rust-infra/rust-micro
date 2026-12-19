//! Runtime helpers for parsing configuration and calling services.

use std::sync::Arc;

use bytes::Bytes;
use micro_core::{
    client::Client,
    cmd::Config,
    codec::CONTENT_TYPE_JSON,
    context::Context,
    errors::{Error, Result},
    registry::Registry,
    selector::RandomSelector,
};

/// Parses flags and `MICRO_*` environment variables into a runtime config.
///
/// # Errors
/// Fails when a known flag or environment value is invalid.
pub fn config_from_args(arguments: &[String]) -> Result<Config> {
    let env: Vec<(String, String)> = std::env::vars().collect();
    Config::from_parts(arguments, &env)
}

/// Collects non-flag positional arguments from a command line.
///
/// The command name is expected at index 0. Values consumed by
/// `--flag value` pairs are excluded.
#[must_use]
pub fn positional(arguments: &[String]) -> Vec<&String> {
    positional_from(arguments, 1)
}

pub(crate) fn positional_from(arguments: &[String], start: usize) -> Vec<&String> {
    let mut result = Vec::new();
    let mut index = start;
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

/// Builds an RPC client from resolved runtime configuration.
///
/// # Errors
/// Fails when the configured registry or transport cannot be built.
pub fn client(config: &Config) -> Result<Client> {
    let registry: Arc<dyn Registry> = config.build_registry()?;
    let transport = config.build_transport()?;
    Ok(Client::new(registry, Arc::new(RandomSelector), transport)
        .with_options(config.client_options()))
}

/// Builds an RPC client for `service`, defaulting the TLS server name to the
/// service name when no explicit override is configured.
///
/// # Errors
/// Fails when the configured registry or transport cannot be built.
pub fn client_for_service(config: &Config, service: &str) -> Result<Client> {
    client(&config_for_service(config, service))
}

fn config_for_service(config: &Config, service: &str) -> Config {
    let mut config = config.clone();
    if config.tls_server_name.is_empty() {
        config.tls_server_name = service.to_owned();
    }
    config
}

/// Lists registered service records.
///
/// # Errors
/// Fails when the registry cannot be built or queried.
pub async fn services(config: &Config) -> Result<Vec<micro_core::registry::Service>> {
    config.build_registry()?.list_services().await
}

/// Calls an endpoint with a JSON request body and returns the raw response.
///
/// # Errors
/// Fails when `body` is not valid JSON, the client cannot be built, or the call
/// fails.
pub async fn call(config: &Config, service: &str, endpoint: &str, body: &str) -> Result<Bytes> {
    validate_json(body)?;
    let client = client_for_service(config, service)?;
    let ctx = Context::new(micro_core::util::unique_id(""));
    client
        .call_raw(
            &ctx,
            service,
            endpoint,
            Bytes::copy_from_slice(body.as_bytes()),
            CONTENT_TYPE_JSON,
        )
        .await
}

/// Calls `Debug.Health` and returns the raw response.
///
/// # Errors
/// Fails when the client cannot be built or the health call fails.
pub async fn health(config: &Config, service: &str) -> Result<Bytes> {
    let client = client_for_service(config, service)?;
    let ctx = Context::new(micro_core::util::unique_id(""));
    client
        .call_raw(
            &ctx,
            service,
            "Debug.Health",
            bytes_from(b"{}"),
            CONTENT_TYPE_JSON,
        )
        .await
}

/// Opens a bidirectional stream with a JSON request body.
///
/// # Errors
/// Fails when `body` is not valid JSON, the client cannot be built, or the
/// stream cannot be opened.
pub async fn open_stream(
    config: &Config,
    service: &str,
    endpoint: &str,
    body: &str,
) -> Result<micro_core::client::Stream> {
    validate_json(body)?;
    let client = client_for_service(config, service)?;
    let ctx = Context::new(micro_core::util::unique_id(""));
    client
        .stream_raw(
            &ctx,
            service,
            endpoint,
            Bytes::copy_from_slice(body.as_bytes()),
            CONTENT_TYPE_JSON,
        )
        .await
}

fn validate_json(body: &str) -> Result<()> {
    serde_json::from_str::<serde_json::Value>(body)
        .map(|_| ())
        .map_err(|err| Error::bad_request("go.micro.cli", format!("invalid JSON: {err}")))
}

fn bytes_from(bytes: &[u8]) -> Bytes {
    Bytes::copy_from_slice(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_flags_before_environment_values() -> Result<()> {
        let arguments = vec![
            "services".to_owned(),
            "--registry".to_owned(),
            "mdns".to_owned(),
            "--server-address".to_owned(),
            ":9100".to_owned(),
        ];
        let env = vec![("MICRO_REGISTRY".to_owned(), "memory".to_owned())];
        let config = Config::from_parts(&arguments, &env)?;
        assert_eq!(config.registry, "mdns");
        assert_eq!(config.server_address, ":9100");
        Ok(())
    }

    #[test]
    fn option_values_do_not_leak_into_positionals() {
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
    fn tls_server_name_defaults_to_the_called_service() {
        let defaulted = config_for_service(&Config::default(), "wallet");
        assert_eq!(defaulted.tls_server_name, "wallet");

        let explicit = Config {
            tls_server_name: "custom".to_owned(),
            ..Config::default()
        };
        assert_eq!(
            config_for_service(&explicit, "wallet").tls_server_name,
            "custom"
        );
    }
}
