use std::str::FromStr;

use crate::errors::{Error, Result};

/// Outbound HTTP protocol selected by the transport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HttpVersion {
    /// Persistent HTTP/1.1 request/response frames.
    #[default]
    Http1,
    /// Cleartext HTTP/2 with prior knowledge.
    H2c,
    /// Cleartext HTTP/2 with length-prefixed message frames.
    H2cFramed,
}

impl FromStr for HttpVersion {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_ascii_lowercase().as_str() {
            "http1" | "http/1.1" | "h1" => Ok(Self::Http1),
            "h2" | "h2c" | "http2" | "http/2" => Ok(Self::H2c),
            "h2c-framed" | "h2-framed" => Ok(Self::H2cFramed),
            _ => Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unknown HTTP version {value}"),
            )),
        }
    }
}
