//! Structured errors, wire-compatible with `go-micro.dev/v5/errors`.
//!
//! `go-micro` never sends a bare string across the wire: every failure is a JSON
//! object with `id`, `code`, `detail` and `status`. Both the `Micro-Error`
//! transport header and the RPC response error field carry exactly this shape,
//! so a Go client can `errors.Parse` anything this crate produces and vice versa.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Convenient alias for fallible framework operations.
pub type Result<T> = std::result::Result<T, Error>;

/// A structured micro-service error.
///
/// Field names are the wire names; do not rename them without a protocol change.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Error {
    /// Error source, e.g. `go.micro.client` or the service name.
    pub id: String,
    /// gRPC/HTTP-like status code (400, 404, 500, ...).
    pub code: i32,
    /// Human readable detail.
    pub detail: String,
    /// Canonical status text for `code`.
    pub status: String,
}

impl Error {
    /// Builds an error verbatim.
    pub fn new(
        id: impl Into<String>,
        code: i32,
        detail: impl Into<String>,
        status: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            code,
            detail: detail.into(),
            status: status.into(),
        }
    }

    /// Builds an error, deriving `status` from `code` via [`status_text`].
    pub fn with_code(id: impl Into<String>, code: i32, detail: impl Into<String>) -> Self {
        Self::new(id, code, detail, status_text(code))
    }

    /// `400 Bad Request`.
    pub fn bad_request(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 400, detail)
    }

    /// `401 Unauthorized`.
    pub fn unauthorized(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 401, detail)
    }

    /// `403 Forbidden`.
    pub fn forbidden(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 403, detail)
    }

    /// `404 Not Found`.
    pub fn not_found(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 404, detail)
    }

    /// `405 Method Not Allowed`.
    pub fn method_not_allowed(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 405, detail)
    }

    /// `408 Request Timeout`.
    pub fn timeout(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 408, detail)
    }

    /// `409 Conflict`.
    pub fn conflict(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 409, detail)
    }

    /// `500 Internal Server Error`.
    pub fn internal_server_error(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 500, detail)
    }

    /// `503 Service Unavailable`.
    pub fn service_unavailable(id: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::with_code(id, 503, detail)
    }

    /// Overrides the detail message.
    #[must_use]
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = detail.into();
        self
    }

    /// Serializes to the canonical JSON envelope.
    ///
    /// # Errors
    /// Only fails if `serde_json` cannot serialize (it cannot for this type).
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_owned())
    }

    /// Parses an error returned by a peer.
    ///
    /// Accepts the canonical JSON envelope; anything else becomes a `500` with
    /// the raw text as detail, mirroring `errors.Parse` in Go.
    pub fn parse(raw: &str) -> Self {
        serde_json::from_str::<Self>(raw)
            .unwrap_or_else(|_| Self::internal_server_error("go.micro.client", raw))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Go renders the JSON envelope via Error(); keep log output readable but
        // retain the code so it is actionable.
        write!(
            f,
            "{} (code={}, status={})",
            self.detail, self.code, self.status
        )
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Self::internal_server_error("go.micro.io", err.to_string())
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Self::bad_request("go.micro.codec", err.to_string())
    }
}

/// Canonical status text for a code, matching Go's `net/http.StatusText`
/// for the subset `go-micro` uses.
#[must_use]
pub fn status_text(code: i32) -> String {
    let text = match code {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Request Entity Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    };
    text.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_envelope_matches_go_field_names() {
        let err = Error::internal_server_error("go.micro.server", "boom");
        assert_eq!(
            err.to_json(),
            r#"{"id":"go.micro.server","code":500,"detail":"boom","status":"Internal Server Error"}"#
        );
    }

    #[test]
    fn parse_roundtrips() {
        let err = Error::not_found("go.micro.client", "service not found");
        assert_eq!(Error::parse(&err.to_json()), err);
    }

    #[test]
    fn parse_falls_back_to_internal_error() {
        let err = Error::parse("not json");
        assert_eq!(err.code, 500);
        assert_eq!(err.detail, "not json");
    }
}
