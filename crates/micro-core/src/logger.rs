//! `tracing` bootstrap.
//!
//! This is the only place in the workspace that installs a subscriber, per
//! [`docs/CODE_STYLE.md`](../../../docs/CODE_STYLE.md) §4.1. Libraries emit
//! events and spans; they never take over the global dispatcher.

use std::sync::OnceLock;

use tracing_subscriber::{
    EnvFilter, Registry, layer::SubscriberExt, reload, util::SubscriberInitExt,
};

use crate::errors::{Error, Result};

/// Output format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Format {
    /// Multi-line, coloured, human oriented.
    #[default]
    Pretty,
    /// Single-line, human oriented.
    Compact,
    /// One JSON object per event, for log pipelines.
    Json,
}

impl Format {
    /// Parses `MICRO_LOG_FORMAT` / `--log_format`.
    #[must_use]
    pub fn parse(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "json" => Self::Json,
            "compact" => Self::Compact,
            _ => Self::Pretty,
        }
    }
}

/// Subscriber configuration.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// `EnvFilter` directive; falls back to `MICRO_LOG_LEVEL`, then `RUST_LOG`,
    /// then `info`.
    pub level: Option<String>,
    /// Output format.
    pub format: Format,
    /// Force ANSI on (`Some(true)`) or off (`Some(false)`).
    pub ansi: Option<bool>,
}

impl Options {
    /// Reads defaults from the environment.
    #[must_use]
    pub fn from_env() -> Self {
        let level = std::env::var("MICRO_LOG_LEVEL")
            .ok()
            .or_else(|| std::env::var("RUST_LOG").ok());
        let format =
            std::env::var("MICRO_LOG_FORMAT").map_or(Format::Pretty, |v| Format::parse(&v));
        let ansi = std::env::var("NO_COLOR").ok().map(|_| false);
        Self {
            level,
            format,
            ansi,
        }
    }
}

type Handle = reload::Handle<EnvFilter, Registry>;

static HANDLE: OnceLock<Handle> = OnceLock::new();

fn directive(level: Option<&str>) -> String {
    match level.map(str::trim) {
        Some(dir) if !dir.is_empty() => dir.to_owned(),
        _ => "info".to_owned(),
    }
}

fn build_filter(level: Option<&str>) -> Result<EnvFilter> {
    EnvFilter::try_new(directive(level))
        .map_err(|err| Error::bad_request("go.micro.logger", format!("invalid log filter: {err}")))
}

fn use_ansi(options: &Options) -> bool {
    options
        .ansi
        .unwrap_or_else(|| std::io::IsTerminal::is_terminal(&std::io::stdout()))
}

/// Installs the global subscriber.
///
/// Returns `Ok(false)` when a subscriber was already installed, so repeated
/// calls (tests, embedded binaries) are harmless.
///
/// # Errors
/// Fails when the filter directive is invalid.
pub fn init(options: Options) -> Result<bool> {
    #[cfg(feature = "otel")]
    crate::otel::install_from_env();
    let (filter, handle) = reload::Layer::new(build_filter(options.level.as_deref())?);
    let ansi = use_ansi(&options);
    macro_rules! install {
        ($filter:expr, $ansi:expr, $($otel:tt)*) => {
            match options.format {
                Format::Pretty => tracing_subscriber::registry()
                    .with($filter)
                    .with(tracing_subscriber::fmt::layer().pretty().with_ansi($ansi))
                    .with(crate::debug_log::layer())
                    $($otel)*
                    .try_init()
                    .is_ok(),
                Format::Compact => tracing_subscriber::registry()
                    .with($filter)
                    .with(tracing_subscriber::fmt::layer().compact().with_ansi($ansi))
                    .with(crate::debug_log::layer())
                    $($otel)*
                    .try_init()
                    .is_ok(),
                Format::Json => tracing_subscriber::registry()
                    .with($filter)
                    .with(tracing_subscriber::fmt::layer().json().with_ansi(false))
                    .with(crate::debug_log::layer())
                    $($otel)*
                    .try_init()
                    .is_ok(),
            }
        };
    }
    #[cfg(feature = "otel")]
    let installed = install!(filter, ansi, .with(crate::otel::layer()));
    #[cfg(not(feature = "otel"))]
    let installed = install!(filter, ansi,);
    if installed {
        let _ = HANDLE.set(handle);
    }
    Ok(installed)
}

/// Installs the subscriber using environment defaults.
///
/// # Errors
/// See [`init`].
pub fn init_from_env() -> Result<bool> {
    init(Options::from_env())
}

/// Replaces the filter at runtime, used by the `micro` CLI and `Debug` endpoints.
///
/// Returns `false` when no subscriber has been installed by this crate.
#[must_use]
pub fn reload(directive_text: &str) -> bool {
    let Some(handle) = HANDLE.get() else {
        return false;
    };
    build_filter(Some(directive_text))
        .ok()
        .and_then(|filter| handle.reload(filter).ok())
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_formats() {
        assert_eq!(Format::parse("json"), Format::Json);
        assert_eq!(Format::parse("COMPACT"), Format::Compact);
        assert_eq!(Format::parse("nonsense"), Format::Pretty);
    }

    #[test]
    fn invalid_filter_is_reported_not_panicked() {
        assert!(build_filter(Some("this is not a filter ===")).is_err());
    }
}
