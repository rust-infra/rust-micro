//! `micro-core` — the pluggable kernel of `rust-micro`.
//!
//! The module layout mirrors `go-micro` v5 one-to-one so that a Go developer can
//! navigate this crate without a map:
//!
//! | module | go-micro equivalent |
//! | :--- | :--- |
//! | [`api`] | `go-micro.dev/v5/api` |
//! | [`auth`] | `go-micro.dev/v5/auth` (M3) |
//! | [`broker`] | `go-micro.dev/v5/broker` |
//! | [`cache`] | `go-micro.dev/v5/cache` (M3) |
//! | [`client`] | `go-micro.dev/v5/client` |
//! | [`codec`] | `go-micro.dev/v5/codec` |
//! | [`config`] | `go-micro.dev/v5/config` (M3) |
//! | [`context`] | `context.Context` + `metadata` |
//! | [`debug`] | `go-micro.dev/v5/debug` |
//! | [`errors`] | `go-micro.dev/v5/errors` |
//! | [`events`] | `go-micro.dev/v5/events` (M3) |
//! | [`logger`] | `go-micro.dev/v5/logger` |
//! | [`metadata`] | `go-micro.dev/v5/metadata` |
//! | [`registry`] | `go-micro.dev/v5/registry` |
//! | [`selector`] | `go-micro.dev/v5/selector` |
//! | [`server`] | `go-micro.dev/v5/server` |
//! | [`service`] | `go-micro.dev/v5` (the `Service` type) |
//! | [`store`] | `go-micro.dev/v5/store` (M3) |
//! | [`transport`] | `go-micro.dev/v5/transport` |
//! | [`web`] | `go-micro.dev/v5/web` |
//!
//! There is deliberately no `agent` module (D2).
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::field_reassign_with_default
    )
)]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

// Lets macro-generated code refer to `::micro_core::...` from inside this crate.
extern crate self as micro_core;

// Re-exported so `#[micro::handler]` output compiles without extra user deps.
pub use async_trait;
pub use bytes;

pub mod api;
pub mod auth;
pub mod broker;
pub mod cache;
pub mod client;
pub mod cmd;
pub mod codec;
pub mod config;
pub mod context;
pub mod debug;
pub mod debug_log;
pub mod errors;
pub mod events;
pub mod logger;
pub mod metadata;
#[cfg(feature = "otel")]
pub mod otel;
pub mod registry;
pub mod selector;
pub mod server;
pub mod service;
pub(crate) mod shutdown;
pub mod store;
pub mod trace;
pub mod transport;
pub mod util;
pub mod web;
pub use context::{Context, Extensions};
pub use errors::{Error, Result};
