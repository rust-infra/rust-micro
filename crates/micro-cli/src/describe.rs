//! Registry service inspection and version selection.

use std::{cmp::Ordering, fmt::Write as _};

use micro_core::{
    cmd::Config,
    errors::{Error, Result},
    registry::Service as RegistryService,
};
use semver::Version;
use serde::Serialize;

/// Command usage text.
pub const USAGE: &str = "usage: micro describe <service> [--version <version> | --latest] [--json]";

/// Describe command options.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// Emit JSON instead of human-readable text.
    pub as_json: bool,
    /// Select the highest semantic version.
    pub latest: bool,
    /// Select an exact version.
    pub version: Option<String>,
}

/// Structured service description.
#[derive(Clone, Debug, Serialize)]
pub struct Report {
    /// Report schema version.
    pub schema_version: u32,
    /// Requested service name.
    pub name: String,
    /// Selected version, or `None` when all versions are shown.
    pub version: Option<String>,
    /// Matching registry records.
    pub services: Vec<RegistryService>,
}

/// Parses `micro describe` arguments.
///
/// Returns the describe options plus the remaining config/positional arguments.
///
/// # Errors
/// Fails for missing/empty versions or conflicting `--latest`/`--version`.
pub fn options_from_args(arguments: &[String]) -> Result<(Options, Vec<String>)> {
    let mut options = Options::default();
    let mut config_arguments = Vec::with_capacity(arguments.len());
    let mut index = 0;
    while index < arguments.len() {
        let argument = &arguments[index];
        if argument == "--json" {
            options.as_json = true;
            index += 1;
            continue;
        }
        if argument == "--latest" {
            options.latest = true;
            index += 1;
            continue;
        }
        if argument.starts_with("--latest=") {
            return Err(Error::bad_request("go.micro.cli", USAGE));
        }
        if let Some(value) = argument.strip_prefix("--version=") {
            if value.is_empty() || value.starts_with("--") {
                return Err(Error::bad_request("go.micro.cli", USAGE));
            }
            options.version = Some(value.to_owned());
            index += 1;
            continue;
        }
        if argument == "--version" {
            let Some(value) = arguments.get(index + 1) else {
                return Err(Error::bad_request("go.micro.cli", USAGE));
            };
            if value.is_empty() || value.starts_with("--") {
                return Err(Error::bad_request("go.micro.cli", USAGE));
            }
            options.version = Some(value.clone());
            index += 2;
            continue;
        }
        config_arguments.push(argument.clone());
        index += 1;
    }
    if options.latest && options.version.is_some() {
        return Err(Error::bad_request("go.micro.cli", USAGE));
    }
    Ok((options, config_arguments))
}

/// Fetches and filters registry records for `service`.
///
/// # Errors
/// Fails when the registry cannot be built/queried or the requested version is
/// missing.
pub async fn describe(config: &Config, service: &str, options: &Options) -> Result<Report> {
    let registry = config.build_registry()?;
    let services = registry.get_services(service).await?;
    let (services, version) = if options.latest {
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
    Ok(Report {
        schema_version: 1,
        name: service.to_owned(),
        version,
        services,
    })
}

/// Renders a report as pretty JSON.
///
/// # Errors
/// Fails only if JSON serialization fails.
pub fn to_json(report: &Report) -> Result<String> {
    serde_json::to_string_pretty(report)
        .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))
}

/// Renders a report as human-readable text.
#[must_use]
pub fn render_text(report: &Report) -> String {
    let mut output = String::new();
    let _ = writeln!(output, "service: {}", report.name);
    if let Some(version) = &report.version {
        let _ = writeln!(output, "selected version: {version}");
    }
    let _ = writeln!(output, "versions: {}", report.services.len());
    for record in &report.services {
        output.push('\n');
        let _ = writeln!(output, "version: {}", record.version);
        if !record.metadata.is_empty() {
            output.push_str("metadata:\n");
            for (key, value) in &record.metadata {
                let _ = writeln!(output, "  {key}={value}");
            }
        }

        output.push_str("endpoints:\n");
        if record.endpoints.is_empty() {
            output.push_str("  (none)\n");
        }
        for endpoint in &record.endpoints {
            let _ = writeln!(output, "  {}", endpoint.name);
            if let Some(request) = &endpoint.request {
                let _ = writeln!(output, "    request: {}", describe_value(request));
            }
            if let Some(response) = &endpoint.response {
                let _ = writeln!(output, "    response: {}", describe_value(response));
            }
            for (key, value) in &endpoint.metadata {
                let _ = writeln!(output, "    {key}={value}");
            }
        }

        output.push_str("nodes:\n");
        if record.nodes.is_empty() {
            output.push_str("  (none)\n");
        }
        for node in &record.nodes {
            let _ = writeln!(output, "  {} @ {}", node.id, node.address);
            for (key, value) in &node.metadata {
                let _ = writeln!(output, "    {key}={value}");
            }
        }
    }
    output
}

/// Filters records to an exact version, or returns all records when `version`
/// is `None`.
///
/// # Errors
/// Returns not-found when the service has no records or the version is absent.
pub fn select_version(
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

/// Selects the highest version and returns its records plus the version string.
///
/// # Errors
/// Returns not-found when the service has no records.
pub fn select_latest(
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
    let selected = services
        .into_iter()
        .filter(|record| record.version == version)
        .collect();
    Ok((selected, version))
}

/// Orders semantic versions with `semver`, falling back to numeric/release/raw
/// ordering for labels such as `latest` or `v1`.
#[must_use]
pub fn compare_versions(left: &str, right: &str) -> Ordering {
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
    if let Ok(parsed) = Version::parse(without_v) {
        return VersionKey {
            numeric: Some(vec![parsed.major, parsed.minor, parsed.patch]),
            release: parsed.pre.is_empty(),
            raw: version,
        };
    }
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use micro_core::registry::{
        Endpoint, Node, RegisterOptions, Registry, Value, memory::MemoryRegistry,
    };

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
    fn options_keep_service_and_registry_flags() -> Result<()> {
        let arguments = vec![
            "describe".to_owned(),
            "--version".to_owned(),
            "v1".to_owned(),
            "--json".to_owned(),
            "greeter".to_owned(),
            "--registry".to_owned(),
            "memory".to_owned(),
        ];
        let (options, filtered) = options_from_args(&arguments)?;
        assert!(options.as_json);
        assert!(!options.latest);
        assert_eq!(options.version.as_deref(), Some("v1"));
        assert!(filtered.contains(&"--registry".to_owned()));
        Ok(())
    }

    #[test]
    fn options_accept_equals_version_and_latest() -> Result<()> {
        let (options, _) = options_from_args(&[
            "describe".to_owned(),
            "greeter".to_owned(),
            "--version=v2".to_owned(),
        ])?;
        assert_eq!(options.version.as_deref(), Some("v2"));

        let (options, _) = options_from_args(&[
            "describe".to_owned(),
            "--latest".to_owned(),
            "greeter".to_owned(),
        ])?;
        assert!(options.latest);
        assert!(options.version.is_none());
        Ok(())
    }

    #[test]
    fn options_reject_invalid_versions() {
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
            vec![
                "describe".to_owned(),
                "greeter".to_owned(),
                "--latest".to_owned(),
                "--version".to_owned(),
                "v1".to_owned(),
            ],
        ] {
            assert!(options_from_args(&arguments).is_err());
        }
    }

    #[test]
    fn selects_exact_and_latest_versions() -> Result<()> {
        let filtered = select_version(
            "greeter",
            vec![sample_service("v1"), sample_service("v2")],
            Some("v2"),
        )?;
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].version, "v2");
        assert!(select_version("greeter", vec![sample_service("v1")], Some("v9")).is_err());

        let (filtered, version) = select_latest(
            "greeter",
            vec![
                sample_service("latest"),
                sample_service("1.9.0"),
                sample_service("1.10.0"),
            ],
        )?;
        assert_eq!(version, "1.10.0");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].version, "1.10.0");
        Ok(())
    }

    #[test]
    fn latest_handles_prerelease_and_named_versions() -> Result<()> {
        let prerelease = vec![sample_service("1.0.0-alpha"), sample_service("1.0.0")];
        let (_, version) = select_latest("greeter", prerelease)?;
        assert_eq!(version, "1.0.0");

        let named = vec![sample_service("beta"), sample_service("latest")];
        let (_, version) = select_latest("greeter", named)?;
        assert_eq!(version, "latest");
        Ok(())
    }

    #[test]
    fn compares_semver_and_falls_back_for_named_versions() {
        assert_eq!(compare_versions("1.9.0", "1.10.0"), Ordering::Less);
        assert_eq!(compare_versions("1.0.0-alpha", "1.0.0"), Ordering::Less);
        assert_eq!(compare_versions("1.0", "1.0.0"), Ordering::Less);
        assert_eq!(compare_versions("1.0.0+a", "1.0.0+b"), Ordering::Less);
        assert_eq!(compare_versions("latest", "beta"), Ordering::Greater);
    }

    #[test]
    fn json_report_has_stable_envelope() -> Result<()> {
        let report = Report {
            schema_version: 1,
            name: "greeter".to_owned(),
            version: None,
            services: vec![sample_service("v1")],
        };
        let value: serde_json::Value = serde_json::from_str(&to_json(&report)?)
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
            value["services"][0]["nodes"][0]["address"],
            "127.0.0.1:8080"
        );
        Ok(())
    }

    #[tokio::test]
    async fn memory_registry_report_lists_all_versions() -> Result<()> {
        let registry = MemoryRegistry::new();
        for version in ["v1", "v2"] {
            registry
                .register(sample_service(version), RegisterOptions::default())
                .await?;
        }
        let services = registry.get_services("greeter").await?;
        let report = Report {
            schema_version: 1,
            name: "greeter".to_owned(),
            version: None,
            services,
        };
        let text = render_text(&report);
        assert!(text.contains("version: v1"));
        assert!(text.contains("version: v2"));
        Ok(())
    }
}
