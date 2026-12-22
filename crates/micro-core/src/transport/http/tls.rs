//! HTTP transport TLS adapter.
//!
//! Shared PEM, root-store, identity, and verifier handling lives in
//! [`crate::transport::tls`]; this module only adds the ALPN list for the
//! selected [`HttpVersion`].

use rustls::{ClientConfig, ServerConfig};

use crate::{
    errors::Result,
    transport::{TlsOptions, tls},
};

use super::version::HttpVersion;

pub(super) use crate::transport::tls::host_part;

pub(super) fn client_tls_config(
    options: &TlsOptions,
    version: HttpVersion,
) -> Result<ClientConfig> {
    let mut config = tls::client_config(options)?;
    config.alpn_protocols = match version {
        HttpVersion::Http1 => vec![b"http/1.1".to_vec()],
        HttpVersion::H2c | HttpVersion::H2cFramed => vec![b"h2".to_vec()],
    };
    Ok(config)
}

pub(super) fn server_tls_config(options: &TlsOptions, address: &str) -> Result<ServerConfig> {
    let mut config = tls::server_config(options, address)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}
