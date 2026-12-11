//! `rust-micro` — an idiomatic Rust port of `go-micro` v5.
//!
//! The `agent` module (LLM/MCP) is intentionally absent. Everything else mirrors
//! `go-micro.dev/v5` one module at a time, and the wire protocol is identical:
//! `mucp` headers over HTTP, `{id, code, detail, status}` errors, and the same
//! registry JSON — so Go and Rust services interoperate without a gateway.
//!
//! ```no_run
//! use rust_micro::prelude::*;
//!
//! # async fn run() -> rust_micro::Result<()> {
//! let service = Service::builder()
//!     .name("greeter")
//!     .handle(Arc::new(HandlerFunc::new(
//!         "Greeter.Hello",
//!         |_ctx, body| async move { Ok(body) },
//!     )))
//!     .build()?;
//!
//! service.run().await
//! # }
//! ```
//!
//! See `docs/ARCHITECTURE.md` for the protocol contract and
//! `docs/CODE_STYLE.md` for the conventions this crate is held to.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

/// The kernel, for code that wants to be explicit about the split.
pub use micro_core as core;
pub use micro_core::{
    Context, Error, Result, async_trait, auth, broker, bytes, cache, cmd, codec, config, context,
    debug, errors, events, logger, metadata, registry, selector, server, service, store, transport,
    util,
};
/// `#[micro::handler]`; use as `#[rust_micro::handler]`.
#[cfg(feature = "macros")]
pub use micro_macros::handler;

/// Everything a service needs in scope.
pub mod prelude {
    pub use std::sync::Arc;

    pub use crate::{
        Context, Error, Result,
        broker::{Broker, Message as BrokerMessage},
        client::Client,
        registry::{Registry, Service as ServiceRecord},
        server::{Handler, HandlerFunc, Server, Stream as ServerStream, StreamHandler},
        service::Service,
        transport::Transport,
    };
}

// `client` lives inside `server`'s sibling module in the kernel; re-export it at
// the facade so `rust_micro::client::Client` matches the Go import path.
pub use micro_core::client;
