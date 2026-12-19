//! Reusable implementation of the `micro` command-line tool.
//!
//! The `micro` binary is a thin wrapper around this library. Applications can
//! call [`generate`] to produce bindings and service scaffolds, [`scaffold`] to
//! apply the default or a custom project template, [`skill`] to install the
//! Agent Skill, [`describe`] to inspect registry records, and [`runtime`] to
//! call services through the normal rust-micro client.

pub use micro_build;
pub use micro_core;
pub use micro_core::cmd::Config;
pub use micro_core::errors::{Error, Result};
pub use micro_plugins;

pub mod describe;
pub mod generate;
pub mod runtime;
pub mod scaffold;
pub mod skill;

/// Default command-line usage text.
pub const USAGE: &str = "\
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
    skill install [--dir <dir>] [--force]
                             Install the rust-micro Agent Skill
    help                     Show this message

OPTIONS (global, also via MICRO_* env vars):
    --registry <name>        mdns | memory (plus compiled plugins: etcd, consul, nats)
    --registry_address <a,b> Registry addresses
    --transport <name>       http | memory (plus compiled plugins: grpc, nats)
    --broker <name>          http | memory (plus compiled plugins: nats, redis, rabbitmq, kafka)
    --broker_address <a,b>   Broker addresses
    --server_address <addr>  Server bind address
    --tls_ca <file>          PEM CA bundle for TLS server verification
    --tls_cert <file>        PEM client certificate for mTLS
    --tls_key <file>         PEM client private key for mTLS
    --tls_server_name <name> TLS server name (defaults to the called service)
";

/// Registers every enabled `micro-plugins` driver.
pub fn register_plugins() {
    micro_plugins::register_all();
}

/// Reports every enabled and unavailable `micro-plugins` driver.
#[must_use]
pub fn plugins() -> Vec<micro_plugins::DriverStatus> {
    micro_plugins::driver_status()
}
