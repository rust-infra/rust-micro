use std::time::Duration;

use crate::codec::CONTENT_TYPE_JSON;

/// Client configuration.
#[derive(Clone, Debug)]
pub struct Options {
    /// Content type used for requests.
    pub content_type: String,
    /// Overall request timeout for one call, matching Go's `RequestTimeout`.
    pub timeout: Duration,
    /// Per-attempt connection timeout, matching Go's `ConnectionTimeout`.
    ///
    /// It is sent to the peer as the `Timeout` header in nanoseconds. A zero
    /// value uses Go's five-second default. The overall call deadline is still
    /// governed by [`Options::timeout`] and the dial timeout by
    /// [`Options::dial_timeout`].
    pub connection_timeout: Duration,
    /// Per-stream timeout, sent as the `Timeout` header. Zero omits it.
    pub stream_timeout: Duration,
    /// Retries after the first attempt.
    pub retries: usize,
    /// Fixed peer addresses, matching Go's `WithAddress`.
    ///
    /// When non-empty, the client round-robins over these addresses and does
    /// not consult the registry.
    pub address: Vec<String>,
    /// Timeout for establishing a transport connection, matching Go's
    /// `DialTimeout`. A zero value uses Go's five-second default.
    pub dial_timeout: Duration,
    /// Sends `Connection: close` on unary requests, matching Go's
    /// `WithConnClose`.
    pub conn_close: bool,
    /// Maximum idle connections kept per address, matching Go's `PoolSize`.
    pub pool_size: usize,
    /// Maximum age of an idle connection, matching Go's `PoolTTL`.
    pub pool_ttl: Duration,
    /// Bound on closing an idle connection, matching Go's
    /// `PoolCloseTimeout`.
    pub pool_close_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            content_type: CONTENT_TYPE_JSON.to_owned(),
            timeout: Duration::from_secs(30),
            connection_timeout: Duration::from_secs(5),
            stream_timeout: Duration::ZERO,
            retries: 5,
            address: Vec::new(),
            dial_timeout: Duration::from_secs(5),
            conn_close: false,
            pool_size: 100,
            pool_ttl: Duration::from_secs(60),
            pool_close_timeout: Duration::from_secs(1),
        }
    }
}

/// Per-call overrides, matching Go's `CallOption` fields.
#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    /// Fixed peer addresses for this call.
    pub address: Option<Vec<String>>,
    /// Overall request timeout for this call.
    pub timeout: Option<Duration>,
    /// Per-attempt connection timeout for this call.
    pub connection_timeout: Option<Duration>,
    /// Transport dial timeout for this call.
    pub dial_timeout: Option<Duration>,
    /// Retries after the first attempt.
    pub retries: Option<usize>,
    /// Send `Connection: close` for this call.
    pub conn_close: Option<bool>,
}
/// Resolved transport settings for one call.
#[derive(Clone, Debug)]
pub(super) struct CallSettings {
    /// `None` falls back to the client's fixed addresses.
    pub(super) address: Option<Vec<String>>,
    pub(super) timeout: Duration,
    pub(super) connection_timeout: Duration,
    pub(super) dial_timeout: Duration,
    pub(super) retries: usize,
    pub(super) conn_close: bool,
}

impl CallSettings {
    pub(super) fn from_options(options: &Options) -> Self {
        Self {
            address: None,
            timeout: options.timeout,
            connection_timeout: options.connection_timeout,
            dial_timeout: options.dial_timeout,
            retries: options.retries,
            conn_close: options.conn_close,
        }
    }

    pub(super) fn resolve(options: &Options, call: &CallOptions) -> Self {
        Self {
            address: call.address.clone(),
            timeout: call.timeout.unwrap_or(options.timeout),
            connection_timeout: call
                .connection_timeout
                .unwrap_or(options.connection_timeout),
            dial_timeout: call.dial_timeout.unwrap_or(options.dial_timeout),
            retries: call.retries.unwrap_or(options.retries),
            conn_close: call.conn_close.unwrap_or(options.conn_close),
        }
    }

    pub(super) fn connection_timeout(&self) -> Duration {
        if self.connection_timeout.is_zero() {
            DEFAULT_CONNECTION_TIMEOUT
        } else {
            self.connection_timeout
        }
    }

    pub(super) fn dial_timeout(&self) -> Duration {
        if self.dial_timeout.is_zero() {
            DEFAULT_DIAL_TIMEOUT
        } else {
            self.dial_timeout
        }
    }
}
const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(5);
