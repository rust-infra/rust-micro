//! Byte-stream transport.
//!
//! A [`Transport`] dials and listens; the resulting [`Socket`] moves
//! [`Message`] frames (headers + bytes). RPC routing lives in
//! [`crate::server`] and [`crate::client`], not here — exactly like
//! `go-micro.dev/v5/transport`.

use std::{collections::BTreeMap, net::SocketAddr};

use async_trait::async_trait;
use bytes::Bytes;

use crate::errors::Result;

pub mod memory;

pub(crate) mod headers;

#[cfg(feature = "tls")]
pub mod tls;

#[cfg(feature = "http-transport")]
pub mod http;

/// Default transport: `http` when the feature is on, otherwise `memory`.
#[must_use]
pub fn http_or_memory() -> std::sync::Arc<dyn Transport> {
    #[cfg(feature = "http-transport")]
    {
        std::sync::Arc::new(http::HttpTransport::new())
    }
    #[cfg(not(feature = "http-transport"))]
    {
        std::sync::Arc::new(memory::MemoryTransport::new())
    }
}

/// One transport frame: header map plus opaque body.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// Frame headers; mirrored to/from HTTP headers.
    pub header: BTreeMap<String, String>,
    /// Serialised payload.
    pub body: Bytes,
}

impl Message {
    /// Reads a header value.
    #[must_use]
    pub fn header_get(&self, key: &str) -> Option<&str> {
        let canonical = crate::metadata::canonical_key(key);
        self.header.get(&canonical).map(String::as_str)
    }

    /// Inserts a header value.
    pub fn header_set(&mut self, key: impl AsRef<str>, value: impl Into<String>) {
        let canonical = crate::metadata::canonical_key(key.as_ref());
        self.header.insert(canonical, value.into());
    }
}

impl From<crate::codec::Message> for Message {
    fn from(message: crate::codec::Message) -> Self {
        Self {
            header: message.header.unwrap_or_default(),
            body: message.body,
        }
    }
}

/// A bidirectional frame channel.
#[async_trait]
pub trait Socket: Send + Sync {
    /// Writes one frame.
    async fn send(&mut self, message: Message) -> Result<()>;
    /// Reads the next frame.
    async fn recv(&mut self) -> Result<Message>;
    /// Closes the socket.
    async fn close(&mut self) -> Result<()>;
    /// Local address, when known.
    fn local(&self) -> Option<String>;
    /// Peer address, when known.
    fn remote(&self) -> Option<String>;
    /// Whether the socket may carry another independent exchange after the
    /// current one.
    ///
    /// Single-request transports (for example one HTTP/2 stream) return
    /// `false` so the client does not pool them.
    fn reusable(&self) -> bool {
        true
    }
}

/// An accept loop.
#[async_trait]
pub trait Listener: Send + Sync {
    /// Accepts the next peer.
    async fn accept(&mut self) -> Result<Box<dyn Socket>>;
    /// Bound socket address for network transports.
    ///
    /// Non-network transports return an unspecified placeholder here; use
    /// [`Listener::address`] for opaque subjects and [`Listener::socket_addr`]
    /// to test whether a real socket address exists.
    fn addr(&self) -> SocketAddr;
    /// Bound transport address, which may be an opaque subject.
    fn address(&self) -> String {
        self.addr().to_string()
    }
    /// Bound socket address when this transport uses an IP socket.
    ///
    /// Override this to return `None` for opaque transport addresses; the
    /// server then advertises [`Listener::address`] without socket rewriting.
    fn socket_addr(&self) -> Option<SocketAddr> {
        Some(self.addr())
    }
    /// Stops accepting and closes.
    async fn close(&mut self) -> Result<()>;
}

/// Transport factory.
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    /// Prepares the transport (no-op for the built-ins).
    async fn init(&self) -> Result<()>;
    /// Opens a socket to `address` (`host:port`).
    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>>;
    /// Binds a listener on `address`; `:0` picks a free port.
    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>>;
    /// Driver name (`http`, `memory`, ...).
    fn string(&self) -> String;
}

/// TLS configuration shared by TLS-capable transports.
///
/// Mirrors Go's `transport.Secure` and `TLSConfig` options.
#[derive(Clone, Debug, Default)]
pub struct TlsOptions {
    /// PEM certificate chain served by a listener. When `None`, a
    /// self-signed certificate for the bound host is generated.
    pub certificate_pem: Option<Vec<u8>>,
    /// PEM private key matching [`Self::certificate_pem`].
    pub private_key_pem: Option<Vec<u8>>,
    /// PEM CA certificates trusted by outbound dials. When `None`, the
    /// driver's default roots are used.
    pub trusted_ca_pem: Option<Vec<u8>>,
    /// PEM client certificate chain presented to TLS servers (mTLS).
    pub client_certificate_pem: Option<Vec<u8>>,
    /// PEM private key matching [`Self::client_certificate_pem`].
    pub client_private_key_pem: Option<Vec<u8>>,
    /// PEM CA certificates trusted for client certificates by listeners
    /// (mTLS). Setting this requires clients to present a certificate.
    pub client_ca_pem: Option<Vec<u8>>,
    /// Server name checked on outbound TLS dials. When `None`, the dialed
    /// address's host is used, matching Go's `tls.Config.ServerName`.
    pub server_name: Option<String>,
    /// Skip server certificate verification, like Go's `InsecureSkipVerify`.
    pub insecure_skip_verify: bool,
}

impl TlsOptions {
    /// Client-side options that accept any server certificate.
    #[must_use]
    pub fn insecure() -> Self {
        Self {
            insecure_skip_verify: true,
            ..Self::default()
        }
    }
}

/// Normalises an address, accepting `:8080`, `127.0.0.1:8080` and
/// `127.0.0.1` (default port 8080).
#[must_use]
pub fn normalize_address(address: &str, default_port: u16) -> String {
    let trimmed = address.trim();
    if trimmed.is_empty() {
        return format!("127.0.0.1:{default_port}");
    }
    if let Some(port) = trimmed.strip_prefix(':') {
        return format!("127.0.0.1:{port}");
    }
    if trimmed.contains(':') {
        trimmed.to_owned()
    } else {
        format!("{trimmed}:{default_port}")
    }
}

/// Normalises a listen address.
///
/// A missing host and `:port` bind every IPv4 interface, matching Go's
/// `net.Listen("tcp", ":port")`; an explicit host is kept.
#[must_use]
pub fn normalize_listen_address(address: &str, default_port: u16) -> String {
    let trimmed = address.trim();
    if trimmed.is_empty() {
        return format!("0.0.0.0:{default_port}");
    }
    if let Some(port) = trimmed.strip_prefix(':') {
        return format!("0.0.0.0:{port}");
    }
    if trimmed.contains(':') {
        trimmed.to_owned()
    } else {
        format!("{trimmed}:{default_port}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_addresses() {
        assert_eq!(normalize_address(":8081", 8080), "127.0.0.1:8081");
        assert_eq!(normalize_address("127.0.0.1", 8080), "127.0.0.1:8080");
        assert_eq!(normalize_address("", 8080), "127.0.0.1:8080");
        assert_eq!(normalize_address("0.0.0.0:9000", 8080), "0.0.0.0:9000");
    }

    #[test]
    fn listen_addresses_default_to_every_interface() {
        assert_eq!(normalize_listen_address(":8081", 8080), "0.0.0.0:8081");
        assert_eq!(normalize_listen_address("", 8080), "0.0.0.0:8080");
        assert_eq!(
            normalize_listen_address("127.0.0.1", 8080),
            "127.0.0.1:8080"
        );
        assert_eq!(
            normalize_listen_address("0.0.0.0:9000", 8080),
            "0.0.0.0:9000"
        );
    }
}
