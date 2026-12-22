//! Shared `rustls` configuration for transports and plugins.
//!
//! [`TlsOptions`] is the single user-facing TLS surface. This module turns it
//! into validated PEM/DER material, root stores, and `rustls` client/server
//! configs. Transport and plugin adapters keep only the glue for their own
//! library type (tokio-rustls, tonic, async-nats, etcd-client).

use std::{
    io,
    sync::{Arc, OnceLock},
};

use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
    server::WebPkiClientVerifier,
};

use crate::{
    errors::{Error, Result},
    transport::TlsOptions,
};

const ERROR_ID: &str = "go.micro.transport.tls";

fn bad_request(detail: impl Into<String>) -> Error {
    Error::bad_request(ERROR_ID, detail)
}

fn internal_server_error(detail: impl Into<String>) -> Error {
    Error::internal_server_error(ERROR_ID, detail)
}

/// Installs the ring crypto provider as the process default once.
///
/// Every builder in this module calls it automatically. Adapters that hand
/// [`TlsOptions`] to a third-party TLS layer (for example the etcd client)
/// call it before constructing that library's TLS configuration.
pub fn ensure_crypto_provider() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn ring_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

#[derive(Debug)]
struct NoCertificateVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

fn insecure_verifier_with(provider: Arc<CryptoProvider>) -> Arc<dyn ServerCertVerifier> {
    Arc::new(NoCertificateVerification(provider))
}

/// Builds the server-certificate verifier used by `insecure_skip_verify`.
///
/// The verifier accepts any certificate while still validating TLS 1.2/1.3
/// handshake signatures with the ring provider. Adapters that build their
/// own client configuration (tonic) pass this to their library's verifier
/// hook.
pub fn insecure_verifier() -> Arc<dyn ServerCertVerifier> {
    ensure_crypto_provider();
    insecure_verifier_with(ring_provider())
}

fn parse_certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let mut reader = io::BufReader::new(pem);
    rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| bad_request(format!("parse certificate PEM: {err}")))
}

fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
    let mut reader = io::BufReader::new(pem);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|err| bad_request(format!("parse private key PEM: {err}")))?
        .ok_or_else(|| bad_request("PEM contains no private key"))
}

struct ClientIdentity<'a> {
    certificate_pem: &'a [u8],
    private_key_pem: &'a [u8],
    certificates: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
}

fn client_identity(options: &TlsOptions) -> Result<Option<ClientIdentity<'_>>> {
    match (
        &options.client_certificate_pem,
        &options.client_private_key_pem,
    ) {
        (Some(certificate), Some(key)) => {
            let certificates = parse_certificates(certificate)?;
            if certificates.is_empty() {
                return Err(bad_request("TLS client certificate chain is empty"));
            }
            Ok(Some(ClientIdentity {
                certificate_pem: certificate.as_slice(),
                private_key_pem: key.as_slice(),
                certificates,
                private_key: parse_private_key(key)?,
            }))
        }
        (None, None) => Ok(None),
        _ => Err(bad_request(
            "TLS client certificate and private key must be provided together",
        )),
    }
}

/// Validates a configured client identity and returns its original PEM bytes.
///
/// Returns `Ok(None)` when no client identity is configured. Adapters that
/// pass PEM directly to another TLS library (tonic) use this to share the
/// pairing and PEM validation rules with [`client_config`].
///
/// # Errors
///
/// Fails when only one half of the identity pair is set or when the
/// configured PEM material cannot be parsed.
pub fn client_identity_pem(options: &TlsOptions) -> Result<Option<(&[u8], &[u8])>> {
    Ok(client_identity(options)?
        .map(|identity| (identity.certificate_pem, identity.private_key_pem)))
}

fn root_store(options: &TlsOptions) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    if let Some(pem) = &options.trusted_ca_pem {
        for certificate in parse_certificates(pem)? {
            roots
                .add(certificate)
                .map_err(|err| bad_request(format!("TLS trust certificate: {err}")))?;
        }
        return Ok(roots);
    }
    let native = rustls_native_certs::load_native_certs();
    for certificate in native.certs {
        let _ = roots.add(certificate);
    }
    if roots.is_empty() {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(roots)
}

/// Builds a `rustls` client config from [`TlsOptions`].
///
/// Trusted roots come from `trusted_ca_pem` when set; otherwise system roots
/// are loaded with a bundled webpki fallback. `insecure_skip_verify` installs
/// [`insecure_verifier`], and a configured client identity is presented for
/// mTLS.
///
/// # Errors
///
/// Fails on unpaired or unparsable client material, invalid trusted CA PEM,
/// or a provider configuration error.
pub fn client_config(options: &TlsOptions) -> Result<ClientConfig> {
    ensure_crypto_provider();
    let identity = client_identity(options)?;
    let provider = ring_provider();
    let versions = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|err| internal_server_error(format!("TLS provider: {err}")))?;
    let builder = if options.insecure_skip_verify {
        versions
            .dangerous()
            .with_custom_certificate_verifier(insecure_verifier_with(provider))
    } else {
        versions.with_root_certificates(root_store(options)?)
    };
    match identity {
        Some(identity) => builder
            .with_client_auth_cert(identity.certificates, identity.private_key)
            .map_err(|err| bad_request(format!("TLS client identity: {err}"))),
        None => Ok(builder.with_no_client_auth()),
    }
}

fn certificate_names(address: &str) -> Vec<String> {
    let host = host_part(address);
    let mut names = vec![
        "localhost".to_owned(),
        "127.0.0.1".to_owned(),
        "::1".to_owned(),
    ];
    if host.is_empty() || host == "0.0.0.0" || host == "::" {
        if let Some(ip) = crate::util::local_ip() {
            names.push(ip.to_string());
        }
    } else if !names.iter().any(|name| name == host) {
        names.push(host.to_owned());
    }
    names
}

struct ServerMaterial {
    certificates: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
    certificate_pem: Vec<u8>,
    private_key_pem: Vec<u8>,
}

fn server_material(options: &TlsOptions, address: &str) -> Result<ServerMaterial> {
    match (&options.certificate_pem, &options.private_key_pem) {
        (Some(certificate), Some(key)) => {
            let certificates = parse_certificates(certificate)?;
            if certificates.is_empty() {
                return Err(bad_request("TLS certificate chain is empty"));
            }
            Ok(ServerMaterial {
                certificates,
                private_key: parse_private_key(key)?,
                certificate_pem: certificate.clone(),
                private_key_pem: key.clone(),
            })
        }
        (None, None) => {
            let generated = rcgen::generate_simple_self_signed(certificate_names(address))
                .map_err(|err| {
                    internal_server_error(format!("generate self-signed TLS certificate: {err}"))
                })?;
            Ok(ServerMaterial {
                certificates: vec![generated.cert.der().clone()],
                private_key: PrivateKeyDer::Pkcs8(generated.signing_key.serialize_der().into()),
                certificate_pem: generated.cert.pem().into_bytes(),
                private_key_pem: generated.signing_key.serialize_pem().into_bytes(),
            })
        }
        _ => Err(bad_request(
            "TLS certificate and private key must be provided together",
        )),
    }
}

/// Builds a `rustls` server config from [`TlsOptions`].
///
/// Uses the configured certificate/key pair or generates a self-signed
/// certificate for `address`. Setting `client_ca_pem` enables client
/// certificate verification (mTLS). ALPN is left empty for the adapter to set.
///
/// # Errors
///
/// Fails on unpaired or unparsable certificate material, invalid client CA
/// PEM, or a provider configuration error.
pub fn server_config(options: &TlsOptions, address: &str) -> Result<ServerConfig> {
    ensure_crypto_provider();
    let material = server_material(options, address)?;
    let verifier = match &options.client_ca_pem {
        Some(pem) => {
            let mut roots = RootCertStore::empty();
            for certificate in parse_certificates(pem)? {
                roots
                    .add(certificate)
                    .map_err(|err| bad_request(format!("TLS client CA certificate: {err}")))?;
            }
            Some(
                WebPkiClientVerifier::builder(Arc::new(roots))
                    .build()
                    .map_err(|err| bad_request(format!("TLS client verifier: {err}")))?,
            )
        }
        None => None,
    };
    let versions = ServerConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()
        .map_err(|err| internal_server_error(format!("TLS provider: {err}")))?;
    let builder = match verifier {
        Some(verifier) => versions.with_client_cert_verifier(verifier),
        None => versions.with_no_client_auth(),
    };
    builder
        .with_single_cert(material.certificates, material.private_key)
        .map_err(|err| bad_request(format!("TLS server certificate: {err}")))
}

/// Validates or generates a server identity and returns its PEM pair.
///
/// Adapters that hand PEM directly to another TLS library (tonic) use this
/// instead of [`server_config`]. A missing pair generates a self-signed
/// certificate for `address`.
///
/// # Errors
///
/// Fails when only one half of the pair is configured or the PEM material is
/// invalid.
pub fn server_identity_pem(options: &TlsOptions, address: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    ensure_crypto_provider();
    let material = server_material(options, address)?;
    Ok((material.certificate_pem, material.private_key_pem))
}

/// Extracts the host portion of an `address` (`host:port` or `[ipv6]:port`).
pub fn host_part(address: &str) -> &str {
    if let Some(rest) = address.strip_prefix('[')
        && let Some((host, _)) = rest.split_once("]:")
    {
        return host;
    }
    address.rsplit_once(':').map_or(address, |(host, _)| host)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn self_signed_pem() -> (String, String) {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .expect("generate certificate");
        (generated.cert.pem(), generated.signing_key.serialize_pem())
    }

    #[test]
    fn builds_default_and_insecure_client_configs() {
        let default = client_config(&TlsOptions::default()).expect("default config");
        assert!(default.alpn_protocols.is_empty());
        client_config(&TlsOptions::insecure()).expect("insecure config");
    }

    #[test]
    fn rejects_unpaired_client_identity() {
        let options = TlsOptions {
            client_certificate_pem: Some(b"pem".to_vec()),
            ..TlsOptions::default()
        };
        let error = client_config(&options).expect_err("unpaired identity");
        assert_eq!(error.code, 400);
        assert!(error.detail.contains("must be provided together"));
        assert!(client_identity_pem(&options).is_err());
    }

    #[test]
    fn client_identity_pem_validates_material() {
        let (certificate, key) = self_signed_pem();
        let options = TlsOptions {
            client_certificate_pem: Some(certificate.as_bytes().to_vec()),
            client_private_key_pem: Some(key.as_bytes().to_vec()),
            ..TlsOptions::default()
        };
        let (cert, key_pem) = client_identity_pem(&options)
            .expect("valid identity")
            .expect("configured");
        assert_eq!(cert, certificate.as_bytes());
        assert_eq!(key_pem, key.as_bytes());
    }

    #[test]
    fn server_config_generates_a_self_signed_certificate() {
        let config = server_config(&TlsOptions::default(), "127.0.0.1:8080")
            .expect("generated server config");
        assert!(config.alpn_protocols.is_empty());
        let (certificate, key) = server_identity_pem(&TlsOptions::default(), "127.0.0.1:8080")
            .expect("generated identity");
        let certificate = String::from_utf8(certificate).expect("certificate UTF-8");
        let key = String::from_utf8(key).expect("key UTF-8");
        assert!(certificate.contains("BEGIN CERTIFICATE"));
        assert!(key.contains("PRIVATE KEY"));
    }

    #[test]
    fn server_config_accepts_provided_pems_and_client_ca() {
        let (certificate, key) = self_signed_pem();
        let options = TlsOptions {
            certificate_pem: Some(certificate.as_bytes().to_vec()),
            private_key_pem: Some(key.as_bytes().to_vec()),
            client_ca_pem: Some(certificate.as_bytes().to_vec()),
            ..TlsOptions::default()
        };
        server_config(&options, "127.0.0.1:8080").expect("mtls server config");
        let (cert_out, key_out) =
            server_identity_pem(&options, "127.0.0.1:8080").expect("identity");
        assert_eq!(cert_out, certificate.as_bytes());
        assert_eq!(key_out, key.as_bytes());
    }

    #[test]
    fn rejects_unpaired_server_certificate() {
        let options = TlsOptions {
            certificate_pem: Some(b"pem".to_vec()),
            ..TlsOptions::default()
        };
        assert!(server_config(&options, "127.0.0.1:8080").is_err());
        assert!(server_identity_pem(&options, "127.0.0.1:8080").is_err());
    }

    #[test]
    fn rejects_empty_certificate_chains() {
        let client = TlsOptions {
            client_certificate_pem: Some(Vec::new()),
            client_private_key_pem: Some(Vec::new()),
            ..TlsOptions::default()
        };
        assert!(client_config(&client).is_err());
        assert!(client_identity_pem(&client).is_err());

        let server = TlsOptions {
            certificate_pem: Some(Vec::new()),
            private_key_pem: Some(Vec::new()),
            ..TlsOptions::default()
        };
        assert!(server_config(&server, "127.0.0.1:8080").is_err());
        assert!(server_identity_pem(&server, "127.0.0.1:8080").is_err());
    }

    #[test]
    fn extracts_hosts() {
        assert_eq!(host_part("127.0.0.1:8080"), "127.0.0.1");
        assert_eq!(host_part("[::1]:8080"), "::1");
        assert_eq!(host_part("example.test"), "example.test");
    }
}
