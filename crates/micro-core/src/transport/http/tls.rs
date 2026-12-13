use std::{io, sync::Arc};

use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
};

use crate::{
    errors::{Error, Result},
    transport::TlsOptions,
};

use super::version::HttpVersion;

pub(super) fn parse_certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let mut reader = io::BufReader::new(pem);
    rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("parse certificate PEM: {err}"),
            )
        })
}

pub(super) fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
    let mut reader = io::BufReader::new(pem);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("parse private key PEM: {err}"),
            )
        })?
        .ok_or_else(|| {
            Error::bad_request(
                "go.micro.transport.http",
                "PEM contains no private key".to_owned(),
            )
        })
}

#[derive(Debug)]
struct NoCertificateVerification(Arc<rustls::crypto::CryptoProvider>);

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

pub(super) fn ensure_crypto_provider() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

pub(super) fn client_identity(
    options: &TlsOptions,
) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>> {
    match (
        &options.client_certificate_pem,
        &options.client_private_key_pem,
    ) {
        (Some(certificate), Some(key)) => {
            let certificates = parse_certificates(certificate)?;
            if certificates.is_empty() {
                return Err(Error::bad_request(
                    "go.micro.transport.http",
                    "TLS client certificate chain is empty",
                ));
            }
            Ok(Some((certificates, parse_private_key(key)?)))
        }
        (None, None) => Ok(None),
        _ => Err(Error::bad_request(
            "go.micro.transport.http",
            "TLS client certificate and private key must be provided together",
        )),
    }
}

pub(super) fn client_tls_config(
    options: &TlsOptions,
    version: HttpVersion,
) -> Result<ClientConfig> {
    ensure_crypto_provider();
    let identity = client_identity(options)?;
    let mut config =
        if options.insecure_skip_verify {
            let provider = rustls::crypto::ring::default_provider();
            let verifier = Arc::new(NoCertificateVerification(Arc::new(provider.clone())));
            let builder = ClientConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .map_err(|err| {
                    Error::internal_server_error(
                        "go.micro.transport.http",
                        format!("TLS provider: {err}"),
                    )
                })?
                .dangerous()
                .with_custom_certificate_verifier(verifier);
            match identity {
                Some((certificates, key)) => builder
                    .with_client_auth_cert(certificates, key)
                    .map_err(|err| {
                        Error::bad_request(
                            "go.micro.transport.http",
                            format!("TLS client identity: {err}"),
                        )
                    })?,
                None => builder.with_no_client_auth(),
            }
        } else {
            let mut roots = RootCertStore::empty();
            if let Some(pem) = &options.trusted_ca_pem {
                for cert in parse_certificates(pem)? {
                    roots.add(cert).map_err(|err| {
                        Error::bad_request(
                            "go.micro.transport.http",
                            format!("TLS trust certificate: {err}"),
                        )
                    })?;
                }
            } else {
                let native = rustls_native_certs::load_native_certs();
                for certificate in native.certs {
                    let _ = roots.add(certificate);
                }
                if roots.is_empty() {
                    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                }
            }
            let builder = ClientConfig::builder().with_root_certificates(roots);
            match identity {
                Some((certificates, key)) => builder
                    .with_client_auth_cert(certificates, key)
                    .map_err(|err| {
                        Error::bad_request(
                            "go.micro.transport.http",
                            format!("TLS client identity: {err}"),
                        )
                    })?,
                None => builder.with_no_client_auth(),
            }
        };
    config.alpn_protocols = match version {
        HttpVersion::Http1 => vec![b"http/1.1".to_vec()],
        HttpVersion::H2c | HttpVersion::H2cFramed => vec![b"h2".to_vec()],
    };
    Ok(config)
}

pub(super) fn server_tls_config(options: &TlsOptions, address: &str) -> Result<ServerConfig> {
    ensure_crypto_provider();
    let (certificates, key) = match (&options.certificate_pem, &options.private_key_pem) {
        (Some(certificate), Some(key)) => {
            (parse_certificates(certificate)?, parse_private_key(key)?)
        }
        (None, None) => {
            let generated = rcgen::generate_simple_self_signed(certificate_names(address))
                .map_err(|err| {
                    Error::internal_server_error(
                        "go.micro.transport.http",
                        format!("generate self-signed TLS certificate: {err}"),
                    )
                })?;
            (
                vec![generated.cert.der().clone()],
                PrivateKeyDer::Pkcs8(generated.signing_key.serialize_der().into()),
            )
        }
        _ => {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                "TLS certificate and private key must be provided together",
            ));
        }
    };
    if certificates.is_empty() {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            "TLS certificate chain is empty",
        ));
    }
    let verifier = match &options.client_ca_pem {
        Some(pem) => {
            let mut roots = RootCertStore::empty();
            for certificate in parse_certificates(pem)? {
                roots.add(certificate).map_err(|err| {
                    Error::bad_request(
                        "go.micro.transport.http",
                        format!("TLS client CA certificate: {err}"),
                    )
                })?;
            }
            Some(
                rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                    .build()
                    .map_err(|err| {
                        Error::bad_request(
                            "go.micro.transport.http",
                            format!("TLS client verifier: {err}"),
                        )
                    })?,
            )
        }
        None => None,
    };
    let builder = match verifier {
        Some(verifier) => ServerConfig::builder().with_client_cert_verifier(verifier),
        None => ServerConfig::builder().with_no_client_auth(),
    };
    let mut config = builder.with_single_cert(certificates, key).map_err(|err| {
        Error::bad_request(
            "go.micro.transport.http",
            format!("TLS server certificate: {err}"),
        )
    })?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

pub(super) fn host_part(address: &str) -> &str {
    if let Some(rest) = address.strip_prefix('[')
        && let Some((host, _)) = rest.split_once("]:")
    {
        return host;
    }
    address.rsplit_once(':').map_or(address, |(host, _)| host)
}

pub(super) fn certificate_names(address: &str) -> Vec<String> {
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
