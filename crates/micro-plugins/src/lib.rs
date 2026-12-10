//! External infrastructure drivers.
//!
//! # Status
//!
//! Each driver is a separate Cargo feature so a service only compiles the
//! backends it uses. The drivers themselves need crates that are **not** present
//! in this environment's offline crate cache:
//!
//! | feature | planned crates | status |
//! | :--- | :--- | :--- |
//! | `grpc` | `tonic`, `tonic-prost` | cached, driver not written yet |
//! | `etcd` | `etcd-client` (or tonic + gRPC gateway) | crate missing |
//! | `consul` | `reqwest` (HTTP API) | cached, driver not written yet |
//! | `nats` | `async-nats` | cached, driver not written yet |
//! | `redis` | `redis` | cached, driver not written yet |
//! | `rabbitmq` | `lapin` | crate missing |
//! | `kafka` | `rskafka` | crate missing |
//! | `sql` | `sqlx` (postgres/mysql/sqlite) | cached, driver not written yet |
//!
//! Rather than ship drivers that cannot be compiled or tested, this crate exposes
//! the registration contract ([`driver_status`]) so `cmd` can report exactly what
//! is available, and every driver lands as its own module once its dependency is
//! vendorable. Built-in backends (`mdns`, `memory`, `http`) live in `micro-core`
//! and need no plugin at all.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::field_reassign_with_default
    )
)]

use micro_core::cmd;

/// A driver and whether this build can use it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriverStatus {
    /// Driver name as passed to `--registry`, `--broker`, ...
    pub name: &'static str,
    /// Component it plugs into (`registry`, `broker`, `transport`, `store`).
    pub component: &'static str,
    /// Cargo feature that enables it.
    pub feature: &'static str,
    /// Whether the feature is enabled in this build.
    pub enabled: bool,
}

const PLANNED: &[(&str, &str, &str)] = &[
    ("grpc", "transport", "grpc"),
    ("etcd", "registry", "etcd"),
    ("consul", "registry", "consul"),
    ("nats", "broker", "nats"),
    ("redis", "broker", "redis"),
    ("rabbitmq", "broker", "rabbitmq"),
    ("kafka", "broker", "kafka"),
    ("postgres", "store", "sql"),
    ("mysql", "store", "sql"),
    ("sqlite", "store", "sql"),
];

fn feature_enabled(feature: &str) -> bool {
    match feature {
        "grpc" => cfg!(feature = "grpc"),
        "etcd" => cfg!(feature = "etcd"),
        "consul" => cfg!(feature = "consul"),
        "nats" => cfg!(feature = "nats"),
        "redis" => cfg!(feature = "redis"),
        "rabbitmq" => cfg!(feature = "rabbitmq"),
        "kafka" => cfg!(feature = "kafka"),
        "sql" => cfg!(feature = "sql"),
        _ => false,
    }
}

/// Every external driver and its status in this build.
#[must_use]
pub fn driver_status() -> Vec<DriverStatus> {
    PLANNED
        .iter()
        .map(|(name, component, feature)| DriverStatus {
            name,
            component,
            feature,
            enabled: feature_enabled(feature),
        })
        .collect()
}

/// Registers every enabled driver with `micro_core::cmd`.
///
/// Safe to call more than once. Today no driver has an implementation, so this
/// only documents intent; built-in drivers are always available without it.
pub fn register_all() {
    for status in driver_status().into_iter().filter(|status| status.enabled) {
        tracing::warn!(
            driver = status.name,
            component = status.component,
            "plugin feature enabled but driver not implemented in this build"
        );
    }
    let _ = cmd::registered_registries();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_every_planned_driver() {
        let statuses = driver_status();
        assert!(statuses.iter().any(|status| status.name == "grpc"));
        assert!(statuses.iter().any(|status| status.component == "store"));
        assert!(
            statuses
                .iter()
                .filter(|status| status.enabled)
                .all(|status| !status.feature.is_empty())
        );
    }

    #[test]
    fn register_all_is_idempotent() {
        register_all();
        register_all();
    }
}
