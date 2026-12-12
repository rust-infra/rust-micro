//! HTTP transport compatible with `go-micro.dev/v5/transport/http`.
//!
//! The listener accepts HTTP/1.1 and cleartext HTTP/2. Each transport frame maps
//! to one HTTP/1.1 request/response pair. H2C defaults to go-micro's raw DATA
//! chunk convention; `HttpVersion::H2cFramed` adds length-prefixed frames for
//! Rust peers and the test adapter, including empty messages and structured EOS.

use std::{
    collections::BTreeMap,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    str::FromStr,
    sync::Arc,
    task::{Context as TaskContext, Poll},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use h2::{
    RecvStream, SendStream,
    client::{self, SendRequest},
    server::{self, SendResponse},
};
use http::{HeaderMap, Request, Response, StatusCode};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

use super::{Listener, Message, Socket, Transport};
use crate::errors::{Error, Result};

const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const MAX_HEADER_LINE: usize = 64 * 1024;
const MAX_HEADERS: usize = 256;
const MAX_BODY: usize = 64 * 1024 * 1024;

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

pub use super::TlsOptions;

/// How outbound dials resolve an HTTP CONNECT proxy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum ProxyMode {
    /// Go's `http.ProxyFromEnvironment` rules (`HTTPS_PROXY`, `NO_PROXY`).
    #[default]
    Environment,
    /// A fixed proxy URL.
    Fixed(String),
    /// Never use a proxy.
    Disabled,
}

/// HTTP transport. The listener accepts both versions; `version` controls dials.
#[derive(Clone, Debug, Default)]
pub struct HttpTransport {
    version: HttpVersion,
    tls: Option<Arc<TlsOptions>>,
    proxy: ProxyMode,
}

impl HttpTransport {
    /// Creates an HTTP/1.1 transport.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a transport with an explicit outbound version.
    #[must_use]
    pub fn with_version(version: HttpVersion) -> Self {
        Self {
            version,
            tls: None,
            proxy: ProxyMode::Environment,
        }
    }

    /// Creates an HTTP/1.1 transport with TLS.
    #[must_use]
    pub fn with_tls(tls: TlsOptions) -> Self {
        Self {
            version: HttpVersion::Http1,
            tls: Some(Arc::new(tls)),
            proxy: ProxyMode::Environment,
        }
    }

    /// Creates a transport with an explicit outbound version and TLS.
    #[must_use]
    pub fn with_version_and_tls(version: HttpVersion, tls: TlsOptions) -> Self {
        Self {
            version,
            tls: Some(Arc::new(tls)),
            proxy: ProxyMode::Environment,
        }
    }

    /// Uses `proxy` (an `http://host:port` URL) for all outbound dials.
    #[must_use]
    pub fn with_proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = ProxyMode::Fixed(proxy.into());
        self
    }

    /// Disables environment proxy detection.
    #[must_use]
    pub fn without_proxy(mut self) -> Self {
        self.proxy = ProxyMode::Disabled;
        self
    }

    /// Outbound protocol.
    #[must_use]
    pub fn version(&self) -> HttpVersion {
        self.version
    }

    /// TLS options, when enabled.
    #[must_use]
    pub fn tls(&self) -> Option<&TlsOptions> {
        self.tls.as_deref()
    }

    fn proxy_target(&self, address: &str) -> Option<ProxyTarget> {
        match &self.proxy {
            ProxyMode::Disabled => None,
            ProxyMode::Fixed(proxy) => parse_proxy(proxy),
            ProxyMode::Environment => proxy_from_environment(address),
        }
    }
}

fn strip_scheme(address: &str) -> &str {
    address
        .strip_prefix("http://")
        .or_else(|| address.strip_prefix("https://"))
        .or_else(|| address.strip_prefix("h2c://"))
        .unwrap_or(address)
}

#[async_trait]
impl Transport for HttpTransport {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
        let address = super::normalize_address(strip_scheme(address), 8080);
        let proxy = self.proxy_target(&address);
        let connect_address = proxy
            .as_ref()
            .map_or(address.as_str(), |proxy| proxy.connect.as_str());
        let tcp = TcpStream::connect(connect_address).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("dial {connect_address}: {err}"),
            )
        })?;
        let local = tcp.local_addr()?.to_string();
        let remote = tcp.peer_addr()?.to_string();
        let stream = if let Some(options) = &self.tls {
            let config = client_tls_config(options, self.version)?;
            let connector = TlsConnector::from(Arc::new(config));
            let server_name =
                ServerName::try_from(host_part(connect_address).to_owned()).map_err(|_| {
                    Error::bad_request(
                        "go.micro.transport.http",
                        format!("invalid TLS server name for {connect_address}"),
                    )
                })?;
            let stream = connector.connect(server_name, tcp).await.map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("TLS handshake {connect_address}: {err}"),
                )
            })?;
            Stream::ClientTls(stream)
        } else {
            Stream::Plain(tcp)
        };
        let stream = match proxy {
            Some(proxy) => proxy_connect(stream, &address, &proxy).await?,
            None => stream,
        };
        match self.version {
            HttpVersion::Http1 => Ok(Box::new(Http1ClientSocket::new(stream, local, remote))),
            HttpVersion::H2c => Ok(Box::new(
                Http2ClientSocket::new(stream, address, false, local, remote).await?,
            )),
            HttpVersion::H2cFramed => Ok(Box::new(
                Http2ClientSocket::new(stream, address, true, local, remote).await?,
            )),
        }
    }

    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let address = super::normalize_address(strip_scheme(address), 8080);
        let listener = TcpListener::bind(&address).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("listen {address}: {err}"),
            )
        })?;
        let bound = listener.local_addr()?;
        let acceptor = match &self.tls {
            Some(options) => Some(TlsAcceptor::from(Arc::new(server_tls_config(
                options,
                &bound.to_string(),
            )?))),
            None => None,
        };
        let cancel = CancellationToken::new();
        let (tx, rx) = mpsc::channel::<Box<dyn Socket>>(64);
        let token = cancel.clone();

        tokio::spawn(tracing::Instrument::instrument(
            async move {
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        accepted = listener.accept() => {
                            let (stream, peer) = match accepted {
                                Ok(pair) => pair,
                                Err(err) => {
                                    tracing::warn!(error = %err, "http transport accept failed");
                                    continue;
                                }
                            };
                            let tx = tx.clone();
                            let local = bound.to_string();
                            let remote = peer.to_string();
                            let acceptor = acceptor.clone();
                            tokio::spawn(tracing::Instrument::instrument(async move {
                                if let Some(acceptor) = acceptor {
                                    let tls = match acceptor.accept(stream).await {
                                        Ok(stream) => stream,
                                        Err(err) => {
                                            tracing::debug!(error = %err, "TLS handshake failed");
                                            return;
                                        }
                                    };
                                    let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2");
                                    let stream = Stream::ServerTls(tls);
                                    if h2 {
                                        if let Err(err) =
                                            accept_h2c(stream, local, remote, tx).await
                                        {
                                            tracing::debug!(error = %err, "h2 TLS handshake failed");
                                        }
                                    } else if let Err(err) =
                                        send_http1_socket(stream, local, remote, tx).await
                                    {
                                        tracing::debug!(error = %err, "https handshake failed");
                                    }
                                    return;
                                }
                                match detect_protocol(&stream).await {
                                    Ok(HttpVersion::Http1) => {
                                        if let Err(err) = send_http1_socket(
                                            Stream::Plain(stream),
                                            local,
                                            remote,
                                            tx,
                                        )
                                        .await
                                        {
                                            tracing::debug!(error = %err, "http/1.1 handshake failed");
                                        }
                                    }
                                    Ok(HttpVersion::H2c | HttpVersion::H2cFramed) => {
                                        if let Err(err) = accept_h2c(
                                            Stream::Plain(stream),
                                            local,
                                            remote,
                                            tx,
                                        )
                                        .await
                                        {
                                            tracing::debug!(error = %err, "h2c handshake failed");
                                        }
                                    }
                                    Err(err) => {
                                        tracing::debug!(error = %err, "HTTP protocol detection failed");
                                    }
                                }
                            }, tracing::Span::current()));
                        }
                    }
                }
            },
            tracing::Span::current(),
        ));

        Ok(Box::new(HttpListener {
            rx,
            addr: bound,
            cancel,
        }))
    }

    fn string(&self) -> String {
        "http".to_owned()
    }
}

async fn detect_protocol(stream: &TcpStream) -> Result<HttpVersion> {
    let mut probe = [0_u8; 24];
    let mut buffered = 0_usize;
    loop {
        let read = stream.peek(&mut probe).await?;
        if read == 0 {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "connection closed before HTTP preface",
            ));
        }
        if !H2_PREFACE.starts_with(&probe[..read]) {
            return Ok(HttpVersion::Http1);
        }
        if read == H2_PREFACE.len() {
            return Ok(HttpVersion::H2c);
        }
        if read == buffered {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        buffered = read;
    }
}

async fn send_http1_socket(
    stream: Stream,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> Result<()> {
    tx.send(Box::new(Http1ServerSocket::new(stream, local, remote)))
        .await
        .map_err(|_| {
            Error::service_unavailable("go.micro.transport.http", "listener receiver closed")
        })
}

async fn accept_h2c(
    stream: Stream,
    local: String,
    remote: String,
    tx: mpsc::Sender<Box<dyn Socket>>,
) -> Result<()> {
    let mut connection = server::handshake(stream).await.map_err(|err| {
        Error::service_unavailable("go.micro.transport.http", format!("h2 handshake: {err}"))
    })?;

    while let Some(accepted) = connection.accept().await {
        let (request, respond) = accepted.map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("h2 accept: {err}"))
        })?;
        let (parts, recv) = request.into_parts();
        let socket = Http2ServerSocket::new(
            header_map_to_message(&parts.headers),
            recv,
            respond,
            local.clone(),
            remote.clone(),
        );
        if tx.send(Box::new(socket)).await.is_err() {
            break;
        }
    }
    Ok(())
}

fn header_map_to_message(headers: &HeaderMap) -> Message {
    let mut message = Message::default();
    for (key, value) in headers {
        if let Ok(value) = value.to_str() {
            message.header_set(key.as_str(), value);
        }
    }
    message
}

fn build_h2_request(address: &str, message: &Message, framed: bool) -> Result<Request<()>> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{address}/"));
    if framed {
        builder = builder.header("Micro-H2-Framing", "length");
    }
    for (key, value) in &message.header {
        if is_transport_managed_header(key) {
            continue;
        }
        builder = builder.header(key.as_str(), value.as_str());
    }
    builder.body(()).map_err(|err| {
        Error::bad_request(
            "go.micro.transport.http",
            format!("build h2 request: {err}"),
        )
    })
}

fn build_h2_response(message: &Message, framed: bool) -> Result<Response<()>> {
    let mut builder = Response::builder().status(StatusCode::OK);
    if framed {
        builder = builder.header("Micro-H2-Framing", "length");
    }
    for (key, value) in &message.header {
        if is_transport_managed_header(key) {
            continue;
        }
        builder = builder.header(key.as_str(), value.as_str());
    }
    builder.body(()).map_err(|err| {
        Error::internal_server_error(
            "go.micro.transport.http",
            format!("build h2 response: {err}"),
        )
    })
}

fn is_transport_managed_header(key: &str) -> bool {
    key.eq_ignore_ascii_case("content-length")
        || key.eq_ignore_ascii_case("host")
        || key.eq_ignore_ascii_case("connection")
        || key.eq_ignore_ascii_case("transfer-encoding")
}

/// HTTP/1.1 keeps an explicit `Connection: close`, unlike HTTP/2 which forbids
/// connection-specific headers.
fn is_http1_managed_header(key: &str) -> bool {
    key.eq_ignore_ascii_case("content-length")
        || key.eq_ignore_ascii_case("host")
        || key.eq_ignore_ascii_case("transfer-encoding")
}

/// A plain TCP stream or one side of a TLS handshake.
enum Stream {
    Plain(TcpStream),
    ClientTls(tokio_rustls::client::TlsStream<TcpStream>),
    ServerTls(tokio_rustls::server::TlsStream<TcpStream>),
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::ClientTls(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::ServerTls(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::ClientTls(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::ServerTls(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::ClientTls(stream) => Pin::new(stream).poll_flush(cx),
            Self::ServerTls(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::ClientTls(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::ServerTls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

fn parse_certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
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

fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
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

fn ensure_crypto_provider() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn client_identity(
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

fn client_tls_config(options: &TlsOptions, version: HttpVersion) -> Result<ClientConfig> {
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

fn server_tls_config(options: &TlsOptions, address: &str) -> Result<ServerConfig> {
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

fn host_part(address: &str) -> &str {
    if let Some(rest) = address.strip_prefix('[')
        && let Some((host, _)) = rest.split_once("]:")
    {
        return host;
    }
    address.rsplit_once(':').map_or(address, |(host, _)| host)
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

struct ProxyTarget {
    connect: String,
    authorization: Option<String>,
}

fn parse_proxy(raw: &str) -> Option<ProxyTarget> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let url = match url::Url::parse(raw) {
        Ok(url) if url.host_str().is_some() => url,
        _ => url::Url::parse(&format!("http://{raw}")).ok()?,
    };
    let host = url.host_str()?;
    let port = url.port_or_known_default().unwrap_or(80);
    let authorization = if url.username().is_empty() && url.password().is_none() {
        None
    } else {
        let mut credentials = url.username().to_owned();
        if let Some(password) = url.password() {
            credentials.push(':');
            credentials.push_str(password);
        }
        use base64::Engine as _;
        Some(format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(credentials)
        ))
    };
    Some(ProxyTarget {
        connect: format!("{host}:{port}"),
        authorization,
    })
}

fn proxy_from_environment(address: &str) -> Option<ProxyTarget> {
    let host = host_part(address);
    if is_loopback_host(host) {
        return None;
    }
    if let Some(no_proxy) = environment("NO_PROXY", "no_proxy")
        && no_proxy_matches(host, address, &no_proxy)
    {
        return None;
    }
    parse_proxy(&environment("HTTPS_PROXY", "https_proxy")?)
}

fn environment(upper: &str, lower: &str) -> Option<String> {
    std::env::var(upper)
        .ok()
        .or_else(|| std::env::var(lower).ok())
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn no_proxy_matches(host: &str, address: &str, list: &str) -> bool {
    let port = address
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok());
    list.split(',').map(str::trim).any(|entry| {
        if entry.is_empty() {
            return false;
        }
        if entry == "*" {
            return true;
        }
        if entry.contains('/') {
            return cidr_matches(host, entry);
        }
        let entry = entry.trim_start_matches('.');
        let (entry_host, entry_port) = match entry.rsplit_once(':') {
            Some((candidate, port_text)) if !candidate.contains(':') => {
                match port_text.parse::<u16>() {
                    Ok(entry_port) => (candidate, Some(entry_port)),
                    Err(_) => (entry, None),
                }
            }
            _ => (entry, None),
        };
        if let Some(entry_port) = entry_port
            && port != Some(entry_port)
        {
            return false;
        }
        host_matches(host, entry_host)
    })
}

fn host_matches(host: &str, entry: &str) -> bool {
    host.eq_ignore_ascii_case(entry)
        || host
            .to_ascii_lowercase()
            .ends_with(&format!(".{}", entry.to_ascii_lowercase()))
}

/// Matches `NO_PROXY` CIDR entries such as `10.0.0.0/8`.
fn cidr_matches(host: &str, entry: &str) -> bool {
    let Some((network, prefix)) = entry.split_once('/') else {
        return false;
    };
    let (Ok(network), Ok(prefix), Ok(host)) = (
        network.parse::<IpAddr>(),
        prefix.parse::<u8>(),
        host.parse::<IpAddr>(),
    ) else {
        return false;
    };
    match (host, network) {
        (IpAddr::V4(host), IpAddr::V4(network)) if prefix <= 32 => {
            let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
            (u32::from(host) & mask) == (u32::from(network) & mask)
        }
        (IpAddr::V6(host), IpAddr::V6(network)) if prefix <= 128 => {
            let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
            (u128::from(host) & mask) == (u128::from(network) & mask)
        }
        _ => false,
    }
}

async fn proxy_connect(mut stream: Stream, target: &str, proxy: &ProxyTarget) -> Result<Stream> {
    let mut request =
        format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nUser-Agent: micro/latest\r\n");
    if let Some(authorization) = &proxy.authorization {
        request.push_str(&format!("Proxy-Authorization: {authorization}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await?;

    let mut response = Vec::new();
    let mut byte = [0_u8; 1];
    while !response.ends_with(b"\r\n\r\n") {
        let read = stream.read(&mut byte).await?;
        if read == 0 {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                format!("proxy closed during CONNECT {target}"),
            ));
        }
        response.push(byte[0]);
        if response.len() > MAX_HEADER_LINE {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "proxy CONNECT response is too large",
            ));
        }
    }
    let response = String::from_utf8_lossy(&response);
    if !response.starts_with("HTTP/1.1 200") && !response.starts_with("HTTP/1.0 200") {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            format!(
                "proxy CONNECT {target} failed: {}",
                response.lines().next().unwrap_or_default()
            ),
        ));
    }
    Ok(stream)
}

type StreamRead = tokio::io::ReadHalf<Stream>;
type StreamWrite = tokio::io::WriteHalf<Stream>;

struct Http1ClientSocket {
    reader: BufReader<StreamRead>,
    writer: StreamWrite,
    local: String,
    remote: String,
}

impl Http1ClientSocket {
    fn new(stream: Stream, local: String, remote: String) -> Self {
        let (read, write) = tokio::io::split(stream);
        Self {
            reader: BufReader::new(read),
            writer: write,
            local,
            remote,
        }
    }
}

#[async_trait]
impl Socket for Http1ClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        write_http1_request(&mut self.writer, &self.remote, &message).await
    }

    async fn recv(&mut self) -> Result<Message> {
        read_http1_response(&mut self.reader).await
    }

    async fn close(&mut self) -> Result<()> {
        let _ = self.writer.shutdown().await;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct Http1ServerSocket {
    reader: BufReader<StreamRead>,
    writer: StreamWrite,
    local: String,
    remote: String,
}

impl Http1ServerSocket {
    fn new(stream: Stream, local: String, remote: String) -> Self {
        let (read, write) = tokio::io::split(stream);
        Self {
            reader: BufReader::new(read),
            writer: write,
            local,
            remote,
        }
    }
}

#[async_trait]
impl Socket for Http1ServerSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        write_http1_response(&mut self.writer, &message).await
    }

    async fn recv(&mut self) -> Result<Message> {
        read_http1_request(&mut self.reader).await
    }

    async fn close(&mut self) -> Result<()> {
        let _ = self.writer.shutdown().await;
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct Http2ClientSocket {
    sender: Option<SendRequest<Bytes>>,
    send_stream: Option<SendStream<Bytes>>,
    response_rx: Option<oneshot::Receiver<Http2ClientResponse>>,
    recv_stream: Option<RecvStream>,
    recv_buffer: Vec<u8>,
    response_headers: BTreeMap<String, String>,
    framed: bool,
    authority: String,
    local: String,
    remote: String,
    closed: bool,
}

type Http2ClientResponse = std::result::Result<(StatusCode, HeaderMap, RecvStream), String>;

impl Http2ClientSocket {
    async fn new(
        stream: Stream,
        address: String,
        framed: bool,
        local: String,
        remote: String,
    ) -> Result<Self> {
        let (sender, connection) = client::handshake(stream).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("h2 client handshake: {err}"),
            )
        })?;
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                if let Err(err) = connection.await {
                    tracing::debug!(error = %err, "HTTP/2 client connection closed");
                }
            },
            tracing::Span::current(),
        ));
        Ok(Self {
            sender: Some(sender),
            send_stream: None,
            response_rx: None,
            recv_stream: None,
            recv_buffer: Vec::new(),
            response_headers: BTreeMap::new(),
            framed,
            authority: address,
            local,
            remote,
            closed: false,
        })
    }

    async fn start_request(&mut self, message: &Message) -> Result<()> {
        let request = build_h2_request(&self.authority, message, self.framed)?;
        let mut sender = self.sender.take().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "h2 sender already used")
        })?;
        let (response, send_stream) = sender.send_request(request, false).map_err(|err| {
            Error::service_unavailable("go.micro.transport.http", format!("h2 send headers: {err}"))
        })?;
        let (tx, rx) = oneshot::channel();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let result = response
                    .await
                    .map(|response| {
                        let (parts, body) = response.into_parts();
                        (parts.status, parts.headers, body)
                    })
                    .map_err(|err| err.to_string());
                let _ = tx.send(result);
            },
            tracing::Span::current(),
        ));
        self.send_stream = Some(send_stream);
        self.response_rx = Some(rx);
        Ok(())
    }
}

#[async_trait]
impl Socket for Http2ClientSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        if self.closed {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 socket is closed",
            ));
        }
        if self.send_stream.is_none() && self.sender.is_some() {
            self.start_request(&message).await?;
        } else if self.send_stream.is_none() {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 request was already completed",
            ));
        }
        self.send_stream
            .as_mut()
            .ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "h2 send stream missing")
            })?
            .send_data(
                if self.framed {
                    encode_h2_frame(&message)?
                } else {
                    message.body.clone()
                },
                false,
            )
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("h2 send data: {err}"),
                )
            })
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.recv_stream.is_none() {
            let response = self
                .response_rx
                .take()
                .ok_or_else(|| {
                    Error::internal_server_error(
                        "go.micro.transport.http",
                        "h2 response future missing",
                    )
                })?
                .await
                .map_err(|err| {
                    Error::service_unavailable(
                        "go.micro.transport.http",
                        format!("h2 response task: {err}"),
                    )
                })?
                .map_err(|detail| Error::service_unavailable("go.micro.transport.http", detail))?;
            let (status, headers, recv) = response;
            if status != StatusCode::OK {
                return Err(Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("h2 response status {status}"),
                ));
            }
            self.response_headers = header_map_to_message(&headers).header;
            self.recv_stream = Some(recv);
        }

        let stream = self.recv_stream.as_mut().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "h2 recv stream missing")
        })?;
        if self.framed {
            decode_h2_frame(stream, &mut self.recv_buffer, self.response_headers.clone()).await
        } else {
            recv_raw_h2_frame(stream, self.response_headers.clone()).await
        }
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        if let Some(stream) = self.send_stream.as_mut() {
            let _ = stream.send_data(Bytes::new(), true);
        }
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }

    fn reusable(&self) -> bool {
        // One HTTP/2 stream carries exactly one request in this transport.
        false
    }
}

struct Http2ServerSocket {
    request_headers: BTreeMap<String, String>,
    recv_stream: RecvStream,
    recv_buffer: Vec<u8>,
    framed: bool,
    responder: Option<SendResponse<Bytes>>,
    send_stream: Option<SendStream<Bytes>>,
    local: String,
    remote: String,
    ended: bool,
}

impl Http2ServerSocket {
    fn new(
        request: Message,
        recv_stream: RecvStream,
        responder: SendResponse<Bytes>,
        local: String,
        remote: String,
    ) -> Self {
        let framed = request.header_get("Micro-H2-Framing").is_some();
        Self {
            request_headers: request.header,
            recv_stream,
            recv_buffer: Vec::new(),
            framed,
            responder: Some(responder),
            send_stream: None,
            local,
            remote,
            ended: false,
        }
    }

    fn ensure_response(&mut self, message: &Message) -> Result<()> {
        if self.send_stream.is_some() {
            return Ok(());
        }
        let response = build_h2_response(message, self.framed)?;
        let mut responder = self.responder.take().ok_or_else(|| {
            Error::internal_server_error("go.micro.transport.http", "h2 responder missing")
        })?;
        self.send_stream = Some(responder.send_response(response, false).map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("h2 send response headers: {err}"),
            )
        })?);
        Ok(())
    }
}

#[async_trait]
impl Socket for Http2ServerSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        self.ensure_response(&message)?;
        self.send_stream
            .as_mut()
            .ok_or_else(|| {
                Error::internal_server_error("go.micro.transport.http", "h2 response missing")
            })?
            .send_data(
                if self.framed {
                    encode_h2_frame(&message)?
                } else {
                    message.body.clone()
                },
                false,
            )
            .map_err(|err| {
                Error::service_unavailable(
                    "go.micro.transport.http",
                    format!("h2 send response data: {err}"),
                )
            })
    }

    async fn recv(&mut self) -> Result<Message> {
        if self.ended {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "h2 request ended",
            ));
        }
        let message = if self.framed {
            decode_h2_frame(
                &mut self.recv_stream,
                &mut self.recv_buffer,
                self.request_headers.clone(),
            )
            .await
        } else {
            recv_raw_h2_frame(&mut self.recv_stream, self.request_headers.clone()).await
        };
        if message.is_err() {
            self.ended = true;
        }
        message
    }

    async fn close(&mut self) -> Result<()> {
        self.ended = true;
        if self.send_stream.is_none() {
            self.ensure_response(&Message::default())?;
        }
        if let Some(stream) = self.send_stream.as_mut() {
            let _ = stream.send_data(Bytes::new(), true);
        }
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

async fn write_http1_request<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    authority: &str,
    message: &Message,
) -> Result<()> {
    let mut encoded = Vec::with_capacity(256 + message.body.len());
    encoded.extend_from_slice(b"POST / HTTP/1.1\r\n");
    encoded.extend_from_slice(format!("Host: {authority}\r\n").as_bytes());
    for (key, value) in &message.header {
        if is_http1_managed_header(key) {
            continue;
        }
        encoded.extend_from_slice(key.as_bytes());
        encoded.extend_from_slice(b": ");
        encoded.extend_from_slice(value.as_bytes());
        encoded.extend_from_slice(b"\r\n");
    }
    encoded.extend_from_slice(format!("Content-Length: {}\r\n\r\n", message.body.len()).as_bytes());
    encoded.extend_from_slice(&message.body);
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

const H2_FRAME_KIND_DATA: u8 = 0;
const H2_FRAME_KIND_ERROR: u8 = 1;
const H2_FRAME_KIND_EOS: u8 = 2;

fn encode_h2_frame(message: &Message) -> Result<Bytes> {
    let (kind, payload) = if let Some(raw) = message.header_get("Micro-Error") {
        if raw == crate::server::EOS {
            (H2_FRAME_KIND_EOS, Bytes::new())
        } else {
            (H2_FRAME_KIND_ERROR, Bytes::copy_from_slice(raw.as_bytes()))
        }
    } else {
        (H2_FRAME_KIND_DATA, message.body.clone())
    };
    let length = u32::try_from(payload.len()).map_err(|_| {
        Error::bad_request(
            "go.micro.transport.http",
            format!("h2 frame exceeds {} bytes", u32::MAX),
        )
    })?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.push(kind);
    frame.extend_from_slice(&payload);
    Ok(Bytes::from(frame))
}

async fn read_h2_chunk(stream: &mut RecvStream) -> Result<Option<Bytes>> {
    let Some(chunk) = stream.data().await else {
        return Ok(None);
    };
    let chunk = chunk.map_err(|err| {
        Error::service_unavailable("go.micro.transport.http", format!("h2 receive: {err}"))
    })?;
    stream
        .flow_control()
        .release_capacity(chunk.len())
        .map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("h2 release capacity: {err}"),
            )
        })?;
    Ok(Some(chunk))
}

async fn read_h2_until(
    stream: &mut RecvStream,
    buffer: &mut Vec<u8>,
    length: usize,
) -> Result<bool> {
    while buffer.len() < length {
        let Some(chunk) = read_h2_chunk(stream).await? else {
            return Ok(false);
        };
        buffer.extend_from_slice(&chunk);
    }
    Ok(true)
}

async fn recv_raw_h2_frame(
    stream: &mut RecvStream,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    loop {
        let Some(chunk) = read_h2_chunk(stream).await? else {
            return Ok(eos_message(headers));
        };
        if chunk.is_empty() {
            continue;
        }
        return Ok(Message {
            header: headers,
            body: chunk,
        });
    }
}

async fn decode_h2_frame(
    stream: &mut RecvStream,
    buffer: &mut Vec<u8>,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    if !read_h2_until(stream, buffer, 5).await? {
        if buffer.is_empty() {
            return Ok(eos_message(headers));
        }
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            "h2 stream ended before frame header completed",
        ));
    }
    let length = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
    let kind = buffer[4];
    if length > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("h2 frame exceeds {MAX_BODY} bytes"),
        ));
    }
    if !read_h2_until(stream, buffer, 5 + length).await? {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            "h2 stream ended before frame payload completed",
        ));
    }
    let payload = Bytes::copy_from_slice(&buffer[5..5 + length]);
    buffer.drain(..5 + length);
    let mut message = Message {
        header: headers,
        ..Message::default()
    };
    match kind {
        H2_FRAME_KIND_DATA => message.body = payload,
        H2_FRAME_KIND_ERROR => {
            let raw = String::from_utf8(payload.to_vec()).map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.http",
                    format!("invalid h2 error frame: {err}"),
                )
            })?;
            message.header_set("Micro-Error", &raw);
        }
        H2_FRAME_KIND_EOS => {
            message.header_set("Micro-Error", crate::server::EOS);
        }
        _ => {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unknown h2 frame kind {kind}"),
            ));
        }
    }
    Ok(message)
}

fn eos_message(headers: BTreeMap<String, String>) -> Message {
    let mut message = Message {
        header: headers,
        ..Message::default()
    };
    message.header_set("Micro-Error", crate::server::EOS);
    message
}

async fn write_http1_response<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
) -> Result<()> {
    let mut encoded = Vec::with_capacity(256 + message.body.len());
    encoded.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
    for (key, value) in &message.header {
        if is_http1_managed_header(key) {
            continue;
        }
        encoded.extend_from_slice(key.as_bytes());
        encoded.extend_from_slice(b": ");
        encoded.extend_from_slice(value.as_bytes());
        encoded.extend_from_slice(b"\r\n");
    }
    encoded.extend_from_slice(format!("Content-Length: {}\r\n\r\n", message.body.len()).as_bytes());
    encoded.extend_from_slice(&message.body);
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_http1_request<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Message> {
    let request_line = read_http_line(reader).await?;
    let mut parts = request_line.split_whitespace();
    let _method = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP request method missing")
    })?;
    let _path = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP request path missing")
    })?;
    let version = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP request version missing")
    })?;
    if !version.starts_with("HTTP/1.") {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("unexpected request version {version}"),
        ));
    }
    read_http_message(reader).await
}

pub(crate) async fn read_http1_response<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<Message> {
    let status_line = read_http_line(reader).await?;
    let mut parts = status_line.split_whitespace();
    let version = parts.next().ok_or_else(|| {
        Error::bad_request("go.micro.transport.http", "HTTP status version missing")
    })?;
    let status = parts
        .next()
        .ok_or_else(|| Error::bad_request("go.micro.transport.http", "HTTP status code missing"))?;
    if !version.starts_with("HTTP/1.") {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("unexpected response version {version}"),
        ));
    }
    let message = read_http_message(reader).await?;
    if status != "200" {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            format!(
                "HTTP response status {status}: {}",
                String::from_utf8_lossy(&message.body)
            ),
        ));
    }
    Ok(message)
}

async fn read_http_message<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Message> {
    let mut message = Message::default();
    let mut content_length = None;
    let mut transfer_encoding = None;

    for _ in 0..MAX_HEADERS {
        let line = read_http_line(reader).await?;
        if line.is_empty() {
            break;
        }
        let (key, value) = line.split_once(':').ok_or_else(|| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("malformed HTTP header {line}"),
            )
        })?;
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("content-length") {
            content_length = Some(value.parse::<usize>().map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.http",
                    format!("invalid Content-Length: {err}"),
                )
            })?);
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            transfer_encoding = Some(value.to_ascii_lowercase());
        } else {
            message.header_set(key, value);
        }
    }

    if content_length.is_some() && transfer_encoding.is_some() {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            "HTTP frame has both Content-Length and Transfer-Encoding",
        ));
    }
    if let Some(encoding) = transfer_encoding {
        let last_encoding = encoding
            .rsplit(',')
            .next()
            .map(str::trim)
            .unwrap_or_default();
        if !last_encoding.eq_ignore_ascii_case("chunked") || encoding.contains(',') {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unsupported Transfer-Encoding: {encoding}"),
            ));
        }
        message.body = read_chunked_body(reader).await?;
        return Ok(message);
    }

    let content_length = content_length.unwrap_or(0);
    if content_length > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("HTTP body exceeds {MAX_BODY} bytes"),
        ));
    }
    let mut body = vec![0_u8; content_length];
    reader.read_exact(&mut body).await?;
    message.body = Bytes::from(body);
    Ok(message)
}

async fn read_chunked_body<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Bytes> {
    let mut body = Vec::new();
    loop {
        let line = read_http_line(reader).await?;
        let size = line.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size, 16).map_err(|err| {
            Error::bad_request(
                "go.micro.transport.http",
                format!("invalid chunk size: {err}"),
            )
        })?;
        if size == 0 {
            loop {
                if read_http_line(reader).await?.is_empty() {
                    return Ok(Bytes::from(body));
                }
            }
        }
        let total = body.len().checked_add(size).ok_or_else(|| {
            Error::bad_request("go.micro.transport.http", "chunked HTTP body size overflow")
        })?;
        if total > MAX_BODY {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("HTTP body exceeds {MAX_BODY} bytes"),
            ));
        }
        let start = body.len();
        body.resize(total, 0);
        reader.read_exact(&mut body[start..]).await?;
        let mut terminator = [0_u8; 2];
        reader.read_exact(&mut terminator).await?;
        if terminator != *b"\r\n" {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                "chunked HTTP body is missing a chunk terminator",
            ));
        }
    }
}

async fn read_http_line<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<String> {
    let mut line = Vec::new();
    let read = reader.read_until(b'\n', &mut line).await?;
    if read == 0 {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            "connection closed",
        ));
    }
    if line.len() > MAX_HEADER_LINE {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            "HTTP header line too long",
        ));
    }
    while matches!(line.last(), Some(b'\r' | b'\n')) {
        line.pop();
    }
    String::from_utf8(line).map_err(|err| {
        Error::bad_request("go.micro.transport.http", format!("invalid UTF-8: {err}"))
    })
}

struct HttpListener {
    rx: mpsc::Receiver<Box<dyn Socket>>,
    addr: SocketAddr,
    cancel: CancellationToken,
}

#[async_trait]
impl Listener for HttpListener {
    async fn accept(&mut self) -> Result<Box<dyn Socket>> {
        self.rx
            .recv()
            .await
            .ok_or_else(|| Error::service_unavailable("go.micro.transport.http", "listener closed"))
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    async fn close(&mut self) -> Result<()> {
        self.cancel.cancel();
        Ok(())
    }
}

/// Shared transport handle.
pub type SharedHttpTransport = Arc<HttpTransport>;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn accepts_empty_chunked_http_frames() {
        let input = b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
        let mut reader = BufReader::new(std::io::Cursor::new(input));
        let message = read_http_message(&mut reader).await.expect("chunked frame");
        assert!(message.body.is_empty());
        assert!(message.header_get("Transfer-Encoding").is_none());
    }

    #[tokio::test]
    async fn decodes_chunked_http_bodies() {
        let input = b"Transfer-Encoding: chunked\r\n\r\n4\r\ntest\r\n0\r\n\r\n";
        let mut reader = BufReader::new(std::io::Cursor::new(input));
        let message = read_http_message(&mut reader).await.expect("chunked frame");
        assert_eq!(message.body, Bytes::from_static(b"test"));
    }

    #[tokio::test]
    async fn http1_writes_connection_close() {
        let mut output = Vec::new();
        let mut message = Message::default();
        message.header_set("Connection", "close");
        write_http1_request(&mut output, "127.0.0.1:8080", &message)
            .await
            .expect("write");
        let text = String::from_utf8_lossy(&output);
        assert!(text.contains("Connection: close\r\n"), "{text}");
    }

    async fn roundtrip(version: HttpVersion) {
        let server_transport = HttpTransport::with_version(version);
        let client_transport = HttpTransport::with_version(version);
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();

        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.header_set("Micro-Endpoint", "Greeter.Hello");
                frame.body = Bytes::from_static(b"ping");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"ping"));
        assert_eq!(frame.header_get("Micro-Endpoint"), Some("Greeter.Hello"));

        let mut reply = Message::default();
        reply.header_set("Micro-Id", "9");
        reply.body = Bytes::from_static(b"pong");
        server_socket.send(reply).await.expect("server send");

        let response = client.await.expect("join");
        assert_eq!(response.body, Bytes::from_static(b"pong"));
    }

    #[tokio::test]
    async fn http1_frames_roundtrip() {
        roundtrip(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn h2c_frames_roundtrip() {
        roundtrip(HttpVersion::H2c).await;
    }

    async fn large_frame_roundtrip(version: HttpVersion, body: Bytes) {
        let server_transport = HttpTransport::with_version(version);
        let client_transport = HttpTransport::with_version(version);
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();
        let expected = body.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.body = body;
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));
        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, expected);
        let mut reply = Message::default();
        reply.body = expected.clone();
        server_socket.send(reply).await.expect("server send");
        let response = client.await.expect("join");
        assert_eq!(response.body, expected);
    }

    #[tokio::test]
    async fn h2c_large_and_empty_frames_roundtrip() {
        large_frame_roundtrip(HttpVersion::H2cFramed, Bytes::from(vec![7_u8; 100_000])).await;
        large_frame_roundtrip(HttpVersion::H2cFramed, Bytes::new()).await;
    }

    fn self_signed_pem() -> (String, String) {
        let generated = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
        ])
        .expect("generate certificate");
        (generated.cert.pem(), generated.signing_key.serialize_pem())
    }

    struct MtlsPems {
        ca: String,
        server_certificate: String,
        server_key: String,
        client_certificate: String,
        client_key: String,
    }

    fn mtls_pems() -> MtlsPems {
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().expect("ca key");
        let ca_certificate = ca_params.self_signed(&ca_key).expect("ca certificate");
        let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);

        let server_key = rcgen::KeyPair::generate().expect("server key");
        let mut server_params =
            rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
                .expect("server params");
        server_params
            .extended_key_usages
            .push(rcgen::ExtendedKeyUsagePurpose::ServerAuth);
        let server_certificate = server_params
            .signed_by(&server_key, &issuer)
            .expect("server certificate");

        let client_key = rcgen::KeyPair::generate().expect("client key");
        let mut client_params =
            rcgen::CertificateParams::new(vec!["client".to_owned()]).expect("client params");
        client_params
            .extended_key_usages
            .push(rcgen::ExtendedKeyUsagePurpose::ClientAuth);
        let client_certificate = client_params
            .signed_by(&client_key, &issuer)
            .expect("client certificate");

        MtlsPems {
            ca: ca_certificate.pem(),
            server_certificate: server_certificate.pem(),
            server_key: server_key.serialize_pem(),
            client_certificate: client_certificate.pem(),
            client_key: client_key.serialize_pem(),
        }
    }

    async fn tls_roundtrip(version: HttpVersion) {
        let (certificate, key) = self_signed_pem();
        let server_transport = HttpTransport::with_version_and_tls(
            version,
            TlsOptions {
                certificate_pem: Some(certificate.clone().into_bytes()),
                private_key_pem: Some(key.into_bytes()),
                ..TlsOptions::default()
            },
        );
        let client_transport = HttpTransport::with_version_and_tls(
            version,
            TlsOptions {
                trusted_ca_pem: Some(certificate.into_bytes()),
                ..TlsOptions::default()
            },
        );
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();

        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.header_set("Micro-Endpoint", "Greeter.Hello");
                frame.body = Bytes::from_static(b"ping");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"ping"));
        assert_eq!(frame.header_get("Micro-Endpoint"), Some("Greeter.Hello"));

        let mut reply = Message::default();
        reply.body = Bytes::from_static(b"pong");
        server_socket.send(reply).await.expect("server send");

        let response = client.await.expect("join");
        assert_eq!(response.body, Bytes::from_static(b"pong"));
    }

    #[tokio::test]
    async fn tls_http1_roundtrip() {
        tls_roundtrip(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn tls_h2c_roundtrip() {
        tls_roundtrip(HttpVersion::H2c).await;
    }

    #[tokio::test]
    async fn tls_insecure_skip_verify_accepts_a_generated_certificate() {
        let transport =
            HttpTransport::with_version_and_tls(HttpVersion::Http1, TlsOptions::insecure());
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_transport = transport.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.body = Bytes::from_static(b"secure");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));
        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"secure"));
        let mut reply = Message::default();
        reply.body = Bytes::from_static(b"ok");
        server_socket.send(reply).await.expect("server send");
        assert_eq!(client.await.expect("join").body, Bytes::from_static(b"ok"));
    }

    #[tokio::test]
    async fn tls_rejects_an_untrusted_certificate() {
        let (certificate, key) = self_signed_pem();
        let server_transport = HttpTransport::with_tls(TlsOptions {
            certificate_pem: Some(certificate.into_bytes()),
            private_key_pem: Some(key.into_bytes()),
            ..TlsOptions::default()
        });
        let listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();
        let client = HttpTransport::with_tls(TlsOptions::default());
        assert!(client.dial(&address).await.is_err());
    }

    #[tokio::test]
    async fn mtls_requires_a_client_certificate() {
        let pems = mtls_pems();
        let server_transport = HttpTransport::with_tls(TlsOptions {
            certificate_pem: Some(pems.server_certificate.clone().into_bytes()),
            private_key_pem: Some(pems.server_key.into_bytes()),
            client_ca_pem: Some(pems.ca.clone().into_bytes()),
            ..TlsOptions::default()
        });
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let address = listener.addr().to_string();

        let without_identity = HttpTransport::with_tls(TlsOptions {
            trusted_ca_pem: Some(pems.ca.clone().into_bytes()),
            ..TlsOptions::default()
        });
        let mut socket = without_identity.dial(&address).await.expect("dial");
        let mut frame = Message::default();
        frame.body = Bytes::from_static(b"mtls");
        let result = async {
            socket.send(frame).await?;
            socket.recv().await
        }
        .await;
        assert!(
            result.is_err(),
            "server must reject a client without a certificate"
        );

        let with_identity = HttpTransport::with_tls(TlsOptions {
            trusted_ca_pem: Some(pems.ca.into_bytes()),
            client_certificate_pem: Some(pems.client_certificate.into_bytes()),
            client_private_key_pem: Some(pems.client_key.into_bytes()),
            ..TlsOptions::default()
        });
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = with_identity.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.body = Bytes::from_static(b"mtls");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"mtls"));
        let mut reply = Message::default();
        reply.body = Bytes::from_static(b"ok");
        server_socket.send(reply).await.expect("server send");
        assert_eq!(client.await.expect("join").body, Bytes::from_static(b"ok"));
    }

    #[test]
    fn proxy_urls_and_no_proxy_rules() {
        let proxy = parse_proxy("http://user:pass@proxy.local:3128").expect("proxy");
        assert_eq!(proxy.connect, "proxy.local:3128");
        assert_eq!(proxy.authorization.as_deref(), Some("Basic dXNlcjpwYXNz"));
        assert_eq!(
            parse_proxy("proxy.local:8080").expect("bare proxy").connect,
            "proxy.local:8080"
        );
        assert!(is_loopback_host("localhost"));
        assert!(is_loopback_host("127.0.0.1"));
        assert!(!is_loopback_host("example.com"));
        assert!(no_proxy_matches(
            "api.example.com",
            "api.example.com:8080",
            "example.com"
        ));
        assert!(no_proxy_matches(
            "api.example.com",
            "api.example.com:8080",
            ".example.com"
        ));
        assert!(no_proxy_matches(
            "api.example.com",
            "api.example.com:8080",
            "*"
        ));
        assert!(!no_proxy_matches(
            "api.example.com",
            "api.example.com:8080",
            "other.com"
        ));
        assert!(!no_proxy_matches(
            "api.example.com",
            "api.example.com:8080",
            "example.com:9090"
        ));
        assert!(no_proxy_matches("10.1.2.3", "10.1.2.3:80", "10.0.0.0/8"));
        assert!(!no_proxy_matches("11.1.2.3", "11.1.2.3:80", "10.0.0.0/8"));
        assert!(no_proxy_matches("::1", "[::1]:80", "::1/128"));
    }

    #[tokio::test]
    async fn http_connect_proxy_tunnels_frames() {
        let server_transport = HttpTransport::with_version(HttpVersion::Http1);
        let mut listener = server_transport
            .listen("127.0.0.1:0")
            .await
            .expect("listen");
        let target = listener.addr().to_string();

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
        let proxy_address = proxy_listener.local_addr().expect("proxy addr").to_string();
        let proxy_target = target.clone();
        let proxy = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let (mut client, _) = proxy_listener.accept().await.expect("proxy accept");
                let mut request = Vec::new();
                let mut byte = [0_u8; 1];
                while !request.ends_with(b"\r\n\r\n") {
                    let read = client.read(&mut byte).await.expect("proxy read");
                    assert_ne!(read, 0);
                    request.push(byte[0]);
                }
                let request = String::from_utf8_lossy(&request);
                assert!(
                    request.starts_with(&format!("CONNECT {proxy_target} HTTP/1.1\r\n")),
                    "{request}"
                );
                let mut upstream = TcpStream::connect(&proxy_target)
                    .await
                    .expect("proxy upstream");
                client
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .expect("proxy response");
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            },
            tracing::Span::current(),
        ));

        let client_transport =
            HttpTransport::with_version(HttpVersion::Http1).with_proxy(proxy_address);
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&target).await.expect("dial");
                let mut frame = Message::default();
                frame.body = Bytes::from_static(b"through-proxy");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"through-proxy"));
        let mut reply = Message::default();
        reply.body = Bytes::from_static(b"proxy-reply");
        server_socket.send(reply).await.expect("server send");
        assert_eq!(
            client.await.expect("join").body,
            Bytes::from_static(b"proxy-reply")
        );
        proxy.abort();
    }

    #[tokio::test]
    async fn h2c_stream_end_and_error_frames() {
        let transport = HttpTransport::with_version(HttpVersion::H2cFramed);
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_transport = transport.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.body = Bytes::from_static(b"open");
                socket.send(frame).await.expect("send");

                let error = socket.recv().await.expect("error frame");
                assert_eq!(
                    error.header_get("Micro-Error"),
                    Some(r#"{"id":"interop","code":409,"detail":"conflict","status":"Conflict"}"#)
                );
                let eos = socket.recv().await.expect("eos frame");
                assert_eq!(eos.header_get("Micro-Error"), Some(crate::server::EOS));
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let _ = server_socket.recv().await.expect("server recv");
        let mut error = Message::default();
        error.header_set(
            "Micro-Error",
            r#"{"id":"interop","code":409,"detail":"conflict","status":"Conflict"}"#,
        );
        server_socket.send(error).await.expect("server error");
        let mut eos = Message::default();
        eos.header_set("Micro-Error", crate::server::EOS);
        server_socket.send(eos).await.expect("server eos");
        client.await.expect("join");
    }

    async fn streaming_frames_roundtrip(version: HttpVersion) {
        let transport = HttpTransport::with_version(version);
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_transport = transport.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                for value in 0..3 {
                    let mut frame = Message::default();
                    frame.header_set("Micro-Stream", "stream-1");
                    frame.body = Bytes::from(value.to_string());
                    socket.send(frame).await.expect("send");
                    let response = socket.recv().await.expect("recv");
                    assert_eq!(response.body, Bytes::from((value + 10).to_string()));
                }
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        for value in 0..3 {
            let frame = server_socket.recv().await.expect("recv");
            assert_eq!(frame.header_get("Micro-Stream"), Some("stream-1"));
            let mut response = Message::default();
            response.header_set("Micro-Stream", "stream-1");
            response.body = Bytes::from((value + 10).to_string());
            server_socket.send(response).await.expect("send");
        }
        client.await.expect("join");
    }

    #[tokio::test]
    async fn streaming_frames_roundtrip_http1() {
        streaming_frames_roundtrip(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn streaming_frames_roundtrip_h2c() {
        streaming_frames_roundtrip(HttpVersion::H2cFramed).await;
    }
}
