//! External infrastructure drivers.
//!
//! Each driver is a separate Cargo feature so a service only compiles the
//! backends it uses:
//!
//! | feature | implementation |
//! | :--- | :--- |
//! | `grpc` | tonic transport over the go-micro `Transport.Stream` protocol |
//! | `etcd` | etcd registry with leases |
//! | `consul` | Consul registry with Go-compatible tags |
//! | `nats` | NATS registry, broker, and subject transport |
//! | `redis` | Redis pub/sub broker |
//! | `rabbitmq` | RabbitMQ topic exchange broker |
//! | `kafka` | Kafka record broker |
//! | `sql` | sqlx store for Postgres/MySQL/SQLite |
//!
//! [`driver_status`] reports which features are enabled in the current build;
//! [`register_all`] installs their `cmd` factories. Built-in backends (`mdns`,
//! `memory`, `http`) live in `micro-core` and need no plugin.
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

#[cfg(feature = "consul")]
pub mod consul;
#[cfg(feature = "etcd")]
pub mod etcd;
#[cfg(feature = "grpc")]
pub mod grpc;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "nats")]
pub mod nats;
#[cfg(feature = "nats")]
pub mod nats_registry;
#[cfg(feature = "nats")]
pub mod nats_transport;
#[cfg(feature = "rabbitmq")]
pub mod rabbitmq;
#[cfg(feature = "redis")]
pub mod redis;
#[cfg(feature = "consul")]
mod registry_watch;
#[cfg(feature = "sql")]
pub mod sql;
#[cfg(feature = "nats")]
mod tls;
#[cfg(any(feature = "kafka", feature = "nats", feature = "redis"))]
mod wire;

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
    ("nats", "transport", "nats"),
    ("etcd", "registry", "etcd"),
    ("consul", "registry", "consul"),
    ("nats", "registry", "nats"),
    ("nats", "broker", "nats"),
    ("redis", "broker", "redis"),
    ("rabbitmq", "broker", "rabbitmq"),
    ("kafka", "broker", "kafka"),
    ("postgres", "store", "sql"),
    ("mysql", "store", "sql"),
    ("sqlite", "store", "sql"),
];

#[allow(clippy::match_like_matches_macro)]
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
/// Safe to call more than once. Built-in drivers are always available without it.
pub fn register_all() {
    #[cfg(feature = "consul")]
    consul::register();
    #[cfg(feature = "etcd")]
    etcd::register();
    #[cfg(feature = "grpc")]
    grpc::register();
    #[cfg(feature = "kafka")]
    kafka::register();
    #[cfg(feature = "nats")]
    nats::register();
    #[cfg(feature = "rabbitmq")]
    rabbitmq::register();
    #[cfg(feature = "redis")]
    redis::register();
    #[cfg(feature = "sql")]
    sql::register();
    let _ = cmd::registered_registries();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_every_planned_driver() {
        let statuses = driver_status();
        assert!(statuses.iter().any(|status| status.name == "grpc"));
        assert!(
            statuses
                .iter()
                .any(|status| status.name == "nats" && status.component == "transport")
        );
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

    #[cfg(feature = "nats")]
    #[test]
    fn registered_nats_transport_is_buildable() {
        nats::register();
        let config = cmd::Config {
            transport: "nats".to_owned(),
            ..cmd::Config::default()
        };
        assert_eq!(
            config
                .build_transport()
                .expect("build NATS transport")
                .string(),
            "nats"
        );
    }

    #[cfg(feature = "nats")]
    #[test]
    fn registered_nats_registry_is_buildable() {
        nats::register();
        let config = cmd::Config {
            registry: "nats".to_owned(),
            ..cmd::Config::default()
        };
        assert_eq!(
            config
                .build_registry()
                .expect("build NATS registry")
                .string(),
            "nats"
        );
    }
}
