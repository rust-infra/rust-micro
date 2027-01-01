//! HTTP transport compatible with `go-micro.dev/v5/transport/http`.
//!
//! The listener accepts HTTP/1.1 and cleartext HTTP/2. Unary HTTP/1.1 calls use
//! one standard request/response with a `Content-Length` body. HTTP/1.1 streams
//! use one request/response whose bodies carry length-prefixed frames (shared
//! with `h2c-framed`). H2C defaults to go-micro's raw DATA chunk convention;
//! unary raw H2C reassembles split DATA frames until the peer half-closes the
//! stream, while raw streams surface DATA chunks. `HttpVersion::H2cFramed` adds
//! length-prefixed frames for Rust peers and the test adapter, including empty
//! messages and structured EOS.

use std::{net::SocketAddr, sync::Arc};

use async_trait::async_trait;
use rustls::pki_types::ServerName;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

use super::{Listener, Socket, Transport};
use crate::errors::{Error, Result};

const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const MAX_HEADER_LINE: usize = 64 * 1024;
const MAX_BODY: usize = 64 * 1024 * 1024;

mod frame;
mod h2;
mod http1;
mod proxy;
mod stream;
mod tls;
mod version;

pub use super::TlsOptions;

pub use version::HttpVersion;

use h2::{Http2ClientSocket, accept_h2c, detect_protocol};
use http1::{Http1ClientSocket, serve_http1};
use proxy::{ProxyMode, ProxyTarget, parse_proxy, proxy_connect, proxy_from_environment};
use stream::Stream;
use tls::{client_tls_config, host_part, server_tls_config};

/// HTTP transport. The listener accepts both versions; `version` controls dials.
#[derive(Clone, Debug, Default)]
pub struct HttpTransport {
    version: HttpVersion,
    tls: Option<Arc<TlsOptions>>,
    listen_tls: bool,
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
            listen_tls: false,
            proxy: ProxyMode::Environment,
        }
    }

    /// Creates an HTTP/1.1 transport with TLS for dials and listeners.
    #[must_use]
    pub fn with_tls(tls: TlsOptions) -> Self {
        Self {
            version: HttpVersion::Http1,
            tls: Some(Arc::new(tls)),
            listen_tls: true,
            proxy: ProxyMode::Environment,
        }
    }

    /// Creates a transport with an explicit outbound version and TLS for dials
    /// and listeners.
    #[must_use]
    pub fn with_version_and_tls(version: HttpVersion, tls: TlsOptions) -> Self {
        Self {
            version,
            tls: Some(Arc::new(tls)),
            listen_tls: true,
            proxy: ProxyMode::Environment,
        }
    }

    /// Creates an HTTP/1.1 transport that uses TLS for outbound dials only.
    ///
    /// Listeners stay plaintext; use [`Self::with_tls`] to enable TLS for both
    /// dials and listeners.
    #[must_use]
    pub fn with_outbound_tls(tls: TlsOptions) -> Self {
        Self {
            version: HttpVersion::Http1,
            tls: Some(Arc::new(tls)),
            listen_tls: false,
            proxy: ProxyMode::Environment,
        }
    }

    /// Creates a transport with an explicit outbound version and TLS for
    /// outbound dials only.
    ///
    /// Listeners stay plaintext; use [`Self::with_version_and_tls`] to enable
    /// TLS for both dials and listeners.
    #[must_use]
    pub fn with_version_and_outbound_tls(version: HttpVersion, tls: TlsOptions) -> Self {
        Self {
            version,
            tls: Some(Arc::new(tls)),
            listen_tls: false,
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

    /// Outbound TLS options, when enabled.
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
            let server_name = ServerName::try_from(
                options
                    .server_name
                    .clone()
                    .unwrap_or_else(|| host_part(connect_address).to_owned()),
            )
            .map_err(|_| {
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
            HttpVersion::Http1 => Ok(Box::new(
                Http1ClientSocket::new(stream, address, local, remote).await?,
            )),
            HttpVersion::H2c => Ok(Box::new(
                Http2ClientSocket::new(stream, address, false, local, remote).await?,
            )),
            HttpVersion::H2cFramed => Ok(Box::new(
                Http2ClientSocket::new(stream, address, true, local, remote).await?,
            )),
        }
    }

    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let address = super::normalize_listen_address(strip_scheme(address), 8080);
        let listener = TcpListener::bind(&address).await.map_err(|err| {
            Error::service_unavailable(
                "go.micro.transport.http",
                format!("listen {address}: {err}"),
            )
        })?;
        let bound = listener.local_addr()?;
        let acceptor = match self.tls.as_deref().filter(|_| self.listen_tls) {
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
                                        serve_http1(stream, local, remote, tx).await
                                    {
                                        tracing::debug!(error = %err, "https handshake failed");
                                    }
                                    return;
                                }
                                match detect_protocol(&stream).await {
                                    Ok(HttpVersion::Http1) => {
                                        if let Err(err) = serve_http1(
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
    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::proxy::{is_loopback_host, no_proxy_matches};
    use super::*;
    use crate::transport::Message;

    #[tokio::test]
    async fn http1_honours_connection_close() {
        let transport = HttpTransport::with_version(HttpVersion::Http1);
        let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_transport = transport.clone();
        let client = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client_transport.dial(&address).await.expect("dial");
                let mut frame = Message::default();
                frame.header_set("Connection", "close");
                frame.body = Bytes::from_static(b"bye");
                socket.send(frame).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"bye"));
        assert_eq!(frame.header_get("Connection"), Some("close"));
        let mut reply = Message::default();
        reply.header_set("Connection", "close");
        reply.body = Bytes::from_static(b"closed");
        server_socket.send(reply).await.expect("server send");
        assert_eq!(
            client.await.expect("join").body,
            Bytes::from_static(b"closed")
        );
    }

    async fn roundtrip_transports(
        server_transport: HttpTransport,
        client_transport: HttpTransport,
    ) {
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

    async fn roundtrip(version: HttpVersion) {
        roundtrip_transports(
            HttpTransport::with_version(version),
            HttpTransport::with_version(version),
        )
        .await;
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

    #[tokio::test]
    async fn h2c_raw_large_and_empty_roundtrip() {
        large_frame_roundtrip(HttpVersion::H2c, Bytes::from(vec![9_u8; 100_000])).await;
        large_frame_roundtrip(HttpVersion::H2c, Bytes::new()).await;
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
        let client_transport = HttpTransport::with_version_and_outbound_tls(
            version,
            TlsOptions {
                trusted_ca_pem: Some(certificate.into_bytes()),
                ..TlsOptions::default()
            },
        );
        roundtrip_transports(server_transport, client_transport).await;
    }

    #[tokio::test]
    async fn outbound_tls_keeps_the_listener_plaintext() {
        let server_transport = HttpTransport::with_version_and_outbound_tls(
            HttpVersion::Http1,
            TlsOptions::insecure(),
        );
        let client_transport = HttpTransport::with_version(HttpVersion::Http1);
        roundtrip_transports(server_transport, client_transport).await;
    }

    #[tokio::test]
    async fn outbound_tls_still_secures_dials() {
        let (certificate, key) = self_signed_pem();
        let server_transport = HttpTransport::with_tls(TlsOptions {
            certificate_pem: Some(certificate.clone().into_bytes()),
            private_key_pem: Some(key.into_bytes()),
            ..TlsOptions::default()
        });
        let client_transport = HttpTransport::with_outbound_tls(TlsOptions {
            trusted_ca_pem: Some(certificate.into_bytes()),
            ..TlsOptions::default()
        });
        roundtrip_transports(server_transport, client_transport).await;
    }

    #[tokio::test]
    async fn tls_http1_roundtrip() {
        tls_roundtrip(HttpVersion::Http1).await;
    }

    #[tokio::test]
    async fn tls_h2c_roundtrip() {
        tls_roundtrip(HttpVersion::H2c).await;
    }

    #[test]
    fn tls_modes_set_listener_policy() {
        assert!(HttpTransport::with_tls(TlsOptions::default()).listen_tls);
        assert!(
            HttpTransport::with_version_and_tls(HttpVersion::H2c, TlsOptions::default()).listen_tls
        );
        assert!(!HttpTransport::with_outbound_tls(TlsOptions::default()).listen_tls);
        assert!(
            !HttpTransport::with_version_and_outbound_tls(HttpVersion::H2c, TlsOptions::default())
                .listen_tls
        );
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
                    assert_eq!(response.header_get("Micro-Stream"), Some("stream-1"));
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
