//! Client TLS configuration shared by plugins that accept a `rustls` config.

use micro_core::{
    errors::{Error, Result},
    transport::TlsOptions,
};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    pki_types::{CertificateDer, ServerName, UnixTime},
};

#[derive(Debug)]
struct NoCertificateVerification(std::sync::Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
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
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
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

fn ensure_crypto_provider() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn parse_certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let mut reader = std::io::BufReader::new(pem);
    rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| {
            Error::bad_request(
                "go.micro.transport.tls",
                format!("parse certificate PEM: {err}"),
            )
        })
}

fn root_store(options: &TlsOptions) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    if let Some(pem) = &options.trusted_ca_pem {
        for certificate in parse_certificates(pem)? {
            roots.add(certificate).map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.tls",
                    format!("TLS trust certificate: {err}"),
                )
            })?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(roots)
}

fn client_identity(
    options: &TlsOptions,
) -> Result<
    Option<(
        Vec<CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    )>,
> {
    match (
        &options.client_certificate_pem,
        &options.client_private_key_pem,
    ) {
        (Some(certificate), Some(key)) => {
            let certificates = parse_certificates(certificate)?;
            let mut reader = std::io::BufReader::new(key.as_slice());
            let key = rustls_pemfile::private_key(&mut reader)
                .map_err(|err| {
                    Error::bad_request(
                        "go.micro.transport.tls",
                        format!("parse private key PEM: {err}"),
                    )
                })?
                .ok_or_else(|| {
                    Error::bad_request(
                        "go.micro.transport.tls",
                        "PEM contains no private key".to_owned(),
                    )
                })?;
            Ok(Some((certificates, key)))
        }
        (None, None) => Ok(None),
        _ => Err(Error::bad_request(
            "go.micro.transport.tls",
            "TLS client certificate and private key must be provided together",
        )),
    }
}

/// Builds a client TLS config from shared [`TlsOptions`].
pub(crate) fn client_config(options: &TlsOptions) -> Result<ClientConfig> {
    ensure_crypto_provider();
    let identity = client_identity(options)?;
    if options.insecure_skip_verify {
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        let verifier = std::sync::Arc::new(NoCertificateVerification(provider));
        let builder = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        return Ok(match identity {
            Some((certificates, key)) => {
                builder
                    .with_client_auth_cert(certificates, key)
                    .map_err(|err| {
                        Error::bad_request(
                            "go.micro.transport.tls",
                            format!("TLS client identity: {err}"),
                        )
                    })?
            }
            None => builder.with_no_client_auth(),
        });
    }
    let builder = ClientConfig::builder().with_root_certificates(root_store(options)?);
    Ok(match identity {
        Some((certificates, key)) => {
            builder
                .with_client_auth_cert(certificates, key)
                .map_err(|err| {
                    Error::bad_request(
                        "go.micro.transport.tls",
                        format!("TLS client identity: {err}"),
                    )
                })?
        }
        None => builder.with_no_client_auth(),
    })
}
