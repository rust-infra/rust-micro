//! gRPC transport driver compatible with the go-micro gRPC transport protocol.

use std::{collections::BTreeMap, net::SocketAddr, pin::Pin, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use micro_core::{
    errors::{Error, Result},
    transport::{Listener, Message, Socket, TlsOptions, Transport},
};
use rustls::{
    DigitallySignedStruct, SignatureScheme,
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status, Streaming,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig},
};
use x509_parser::extensions::GeneralName;

/// Generated go-micro transport protocol.
#[allow(missing_docs, clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/go.micro.transport.grpc.rs"));
}

use proto::{
    Message as WireMessage,
    transport_client::TransportClient,
    transport_server::{Transport as TransportService, TransportServer},
};

/// gRPC transport.
#[derive(Clone, Debug, Default)]
pub struct GrpcTransport {
    tls: Option<Arc<TlsOptions>>,
}

impl GrpcTransport {
    /// Creates a cleartext transport.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a transport with explicit TLS settings.
    #[must_use]
    pub fn with_tls(tls: TlsOptions) -> Self {
        Self {
            tls: Some(Arc::new(tls)),
        }
    }

    /// Creates a transport matching Go's `Secure(true)`.
    ///
    /// The listener generates a self-signed certificate when none is
    /// configured. Dials skip verification unless `MICRO_TLS_SECURE=true`,
    /// matching go-micro's default `mtls.Config()`.
    #[must_use]
    pub fn secure() -> Self {
        let insecure_skip_verify = std::env::var("MICRO_TLS_SECURE")
            .map(|value| value != "true")
            .unwrap_or(true);
        Self::with_tls(TlsOptions {
            insecure_skip_verify,
            ..TlsOptions::default()
        })
    }

    /// TLS settings, when enabled.
    #[must_use]
    pub fn tls(&self) -> Option<&TlsOptions> {
        self.tls.as_deref()
    }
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
        if let Some(ip) = micro_core::util::local_ip() {
            names.push(ip.to_string());
        }
    } else if !names.iter().any(|name| name == host) {
        names.push(host.to_owned());
    }
    names
}

fn ensure_crypto_provider() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn endpoint_tls(endpoint: Endpoint, options: &TlsOptions, address: &str) -> Result<Endpoint> {
    ensure_crypto_provider();
    let domain = options
        .server_name
        .clone()
        .unwrap_or_else(|| host_part(address).to_owned());
    let client_identity = match (
        &options.client_certificate_pem,
        &options.client_private_key_pem,
    ) {
        (Some(certificate), Some(key)) => Some(Identity::from_pem(certificate, key)),
        (None, None) => None,
        _ => {
            return Err(Error::bad_request(
                "go.micro.transport.grpc",
                "TLS client certificate and private key must be provided together",
            ));
        }
    };
    let config = ClientTlsConfig::new().domain_name(domain);
    let config = match client_identity {
        Some(identity) => config.identity(identity),
        None => config,
    };
    if options.insecure_skip_verify {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = Arc::new(NoCertificateVerification(provider));
        return endpoint
            .tls_config_with_verifier(config, verifier)
            .map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.grpc",
                    format!("TLS client config: {err}"),
                )
            });
    }
    let config = match &options.trusted_ca_pem {
        Some(pem) => config.ca_certificate(Certificate::from_pem(pem)),
        None => config.with_native_roots(),
    };
    endpoint.tls_config(config).map_err(|err| {
        Error::bad_request(
            "go.micro.transport.grpc",
            format!("TLS client config: {err}"),
        )
    })
}

fn server_tls(options: &TlsOptions, address: &str) -> Result<ServerTlsConfig> {
    ensure_crypto_provider();
    let identity = match (&options.certificate_pem, &options.private_key_pem) {
        (Some(certificate), Some(key)) => Identity::from_pem(certificate, key),
        (None, None) => {
            let generated = rcgen::generate_simple_self_signed(certificate_names(address))
                .map_err(|err| {
                    Error::internal_server_error(
                        "go.micro.transport.grpc",
                        format!("generate self-signed certificate: {err}"),
                    )
                })?;
            Identity::from_pem(generated.cert.pem(), generated.signing_key.serialize_pem())
        }
        _ => {
            return Err(Error::bad_request(
                "go.micro.transport.grpc",
                "TLS certificate and private key must be provided together",
            ));
        }
    };
    let config = ServerTlsConfig::new().identity(identity);
    Ok(match &options.client_ca_pem {
        Some(ca) => config.client_ca_root(Certificate::from_pem(ca)),
        None => config,
    })
}

fn wire(message: Message) -> WireMessage {
    WireMessage {
        header: message.header.into_iter().collect(),
        body: message.body.to_vec(),
    }
}

fn frame(message: WireMessage, peer: Option<&str>, sanitize_peer_headers: bool) -> Message {
    let mut header = BTreeMap::new();
    for (key, value) in message.header {
        if sanitize_peer_headers && is_peer_header(&key) {
            continue;
        }
        header.insert(key, value);
    }
    if let Some(peer) = peer {
        header.insert("Peer".to_owned(), peer.to_owned());
    }
    Message {
        header,
        body: Bytes::from(message.body),
    }
}

fn is_peer_header(key: &str) -> bool {
    match key.len() {
        4 => key.eq_ignore_ascii_case("peer"),
        10 => key.eq_ignore_ascii_case("micro-peer"),
        _ => false,
    }
}

struct GrpcSocket {
    incoming: mpsc::Receiver<WireMessage>,
    outgoing: mpsc::Sender<WireMessage>,
    local: String,
    remote: String,
    peer: Option<String>,
    sanitize_peer_headers: bool,
    _channel: Option<Channel>,
}

#[async_trait]
impl Socket for GrpcSocket {
    async fn send(&mut self, message: Message) -> Result<()> {
        self.outgoing
            .send(wire(message))
            .await
            .map_err(|err| Error::service_unavailable("go.micro.transport.grpc", err.to_string()))
    }

    async fn recv(&mut self) -> Result<Message> {
        let message = self.incoming.recv().await.ok_or_else(|| {
            Error::service_unavailable("go.micro.transport.grpc", "stream closed")
        })?;
        Ok(frame(
            message,
            self.peer.as_deref(),
            self.sanitize_peer_headers,
        ))
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn local(&self) -> Option<String> {
        Some(self.local.clone())
    }

    fn remote(&self) -> Option<String> {
        Some(self.remote.clone())
    }
}

struct GrpcListener {
    addr: SocketAddr,
    accept: mpsc::Receiver<Box<dyn Socket>>,
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
}

#[async_trait]
impl Listener for GrpcListener {
    async fn accept(&mut self) -> Result<Box<dyn Socket>> {
        self.accept
            .recv()
            .await
            .ok_or_else(|| Error::service_unavailable("go.micro.transport.grpc", "listener closed"))
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    async fn close(&mut self) -> Result<()> {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        Ok(())
    }
}

fn peer_name(request: &Request<Streaming<WireMessage>>) -> Option<String> {
    let certs = request.peer_certs()?;
    let cert = certs.first()?;
    let (_, parsed) = x509_parser::parse_x509_certificate(cert.as_ref()).ok()?;
    let san = parsed.subject_alternative_name().ok()??;
    let names: Vec<&str> = san
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::DNSName(dns) => Some(*dns),
            _ => None,
        })
        .collect();
    if names.len() == 1 {
        Some(names[0].to_owned())
    } else {
        None
    }
}

struct GrpcService {
    accept: mpsc::Sender<Box<dyn Socket>>,
}

#[tonic::async_trait]
impl TransportService for GrpcService {
    type StreamStream =
        Pin<Box<dyn Stream<Item = std::result::Result<WireMessage, Status>> + Send + 'static>>;

    #[tracing::instrument(name = "transport.grpc.stream", skip(self, request))]
    async fn stream(
        &self,
        request: Request<Streaming<WireMessage>>,
    ) -> std::result::Result<Response<Self::StreamStream>, Status> {
        let peer = peer_name(&request);
        let mut incoming = request.into_inner();
        let (in_tx, in_rx) = mpsc::channel(64);
        let (out_tx, out_rx) = mpsc::channel(64);
        self.accept
            .send(Box::new(GrpcSocket {
                incoming: in_rx,
                outgoing: out_tx,
                local: "grpc".to_owned(),
                remote: "grpc".to_owned(),
                peer,
                sanitize_peer_headers: true,
                _channel: None,
            }))
            .await
            .map_err(|_| Status::unavailable("transport listener closed"))?;
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                while let Some(message) = incoming.next().await {
                    let Ok(message) = message else {
                        break;
                    };
                    if in_tx.send(message).await.is_err() {
                        break;
                    }
                }
            },
            tracing::Span::current(),
        ));
        Ok(Response::new(Box::pin(ReceiverStream::new(out_rx).map(Ok))))
    }
}

#[async_trait]
impl Transport for GrpcTransport {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    #[tracing::instrument(name = "transport.grpc.dial", skip(self), fields(remote.address = %address), err)]
    async fn dial(&self, address: &str) -> Result<Box<dyn Socket>> {
        let address = micro_core::transport::normalize_address(address, 8080);
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        let endpoint = Channel::from_shared(format!("{scheme}://{address}"))
            .map_err(|err| Error::bad_request("go.micro.transport.grpc", err.to_string()))?;
        let endpoint = match &self.tls {
            Some(tls) => endpoint_tls(endpoint, tls, &address)?,
            None => endpoint,
        };
        let channel = endpoint.connect().await.map_err(|err| {
            Error::service_unavailable("go.micro.transport.grpc", err.to_string())
        })?;
        let (out_tx, out_rx) = mpsc::channel(64);
        let (in_tx, in_rx) = mpsc::channel(64);
        let mut client = TransportClient::new(channel.clone());
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                match client.stream(ReceiverStream::new(out_rx)).await {
                    Ok(response) => {
                        let mut incoming = response.into_inner();
                        while let Some(message) = incoming.next().await {
                            let Ok(message) = message else {
                                break;
                            };
                            if in_tx.send(message).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "gRPC transport stream failed to open")
                    }
                }
            },
            tracing::Span::current(),
        ));
        Ok(Box::new(GrpcSocket {
            incoming: in_rx,
            outgoing: out_tx,
            local: "grpc".to_owned(),
            remote: address,
            peer: None,
            sanitize_peer_headers: false,
            _channel: Some(channel),
        }))
    }

    #[tracing::instrument(name = "transport.grpc.listen", skip(self), fields(local.address = %address), err)]
    async fn listen(&self, address: &str) -> Result<Box<dyn Listener>> {
        let address = micro_core::transport::normalize_address(address, 8080);
        let listener = TcpListener::bind(&address).await.map_err(|err| {
            Error::internal_server_error("go.micro.transport.grpc", err.to_string())
        })?;
        let addr = listener.local_addr().map_err(|err| {
            Error::internal_server_error("go.micro.transport.grpc", err.to_string())
        })?;
        let (accept_tx, accept_rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let shutdown = cancel.clone();
        let service = GrpcService { accept: accept_tx };
        let mut builder = tonic::transport::Server::builder();
        if let Some(tls) = &self.tls {
            builder = builder
                .tls_config(server_tls(tls, &addr.to_string())?)
                .map_err(|err| {
                    Error::bad_request(
                        "go.micro.transport.grpc",
                        format!("TLS server config: {err}"),
                    )
                })?;
        }
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let _ = builder
                    .add_service(TransportServer::new(service))
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                        shutdown.cancelled().await;
                    })
                    .await;
            },
            tracing::Span::current(),
        ));
        Ok(Box::new(GrpcListener {
            addr,
            accept: accept_rx,
            cancel,
            task: Some(task),
        }))
    }

    fn string(&self) -> String {
        "grpc".to_owned()
    }
}

/// Registers the gRPC driver with `micro_core::cmd`.
pub fn register() {
    micro_core::cmd::register_transport(
        "grpc",
        Arc::new(|config: &micro_core::cmd::Config| {
            let transport = match config.tls_options()? {
                Some(tls) => GrpcTransport::with_tls(tls),
                None => GrpcTransport::new(),
            };
            Ok(Arc::new(transport) as Arc<dyn Transport>)
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn mtls_pems_with_server_names(names: &[&str]) -> MtlsPems {
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().expect("ca key");
        let ca_certificate = ca_params.self_signed(&ca_key).expect("ca certificate");
        let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);

        let server_key = rcgen::KeyPair::generate().expect("server key");
        let mut server_params = rcgen::CertificateParams::new(
            names
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>(),
        )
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

    fn mtls_pems() -> MtlsPems {
        mtls_pems_with_server_names(&["localhost", "127.0.0.1"])
    }

    async fn roundtrip(server: GrpcTransport, client: GrpcTransport) {
        let mut listener = server.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();
        let client_task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = client.dial(&address).await.expect("dial");
                let mut message = Message::default();
                message.body = Bytes::from_static(b"ping");
                socket.send(message).await.expect("send");
                socket.recv().await.expect("recv")
            },
            tracing::Span::current(),
        ));

        let mut server_socket = listener.accept().await.expect("accept");
        let frame = server_socket.recv().await.expect("server recv");
        assert_eq!(frame.body, Bytes::from_static(b"ping"));
        let mut reply = Message::default();
        reply.body = Bytes::from_static(b"pong");
        server_socket.send(reply).await.expect("server send");

        assert_eq!(
            client_task.await.expect("join").body,
            Bytes::from_static(b"pong")
        );
    }

    #[tokio::test]
    async fn tls_roundtrip() {
        let (certificate, key) = self_signed_pem();
        roundtrip(
            GrpcTransport::with_tls(TlsOptions {
                certificate_pem: Some(certificate.clone().into_bytes()),
                private_key_pem: Some(key.into_bytes()),
                ..TlsOptions::default()
            }),
            GrpcTransport::with_tls(TlsOptions {
                trusted_ca_pem: Some(certificate.into_bytes()),
                ..TlsOptions::default()
            }),
        )
        .await;
    }

    #[tokio::test]
    async fn insecure_tls_accepts_a_generated_certificate() {
        roundtrip(
            GrpcTransport::with_tls(TlsOptions::default()),
            GrpcTransport::with_tls(TlsOptions::insecure()),
        )
        .await;
    }

    #[tokio::test]
    async fn mtls_requires_a_client_certificate() {
        let pems = mtls_pems();
        let server = GrpcTransport::with_tls(TlsOptions {
            certificate_pem: Some(pems.server_certificate.clone().into_bytes()),
            private_key_pem: Some(pems.server_key.into_bytes()),
            client_ca_pem: Some(pems.ca.clone().into_bytes()),
            ..TlsOptions::default()
        });
        let mut listener = server.listen("127.0.0.1:0").await.expect("listen");
        let address = listener.addr().to_string();

        let with_identity = GrpcTransport::with_tls(TlsOptions {
            trusted_ca_pem: Some(pems.ca.into_bytes()),
            client_certificate_pem: Some(pems.client_certificate.into_bytes()),
            client_private_key_pem: Some(pems.client_key.into_bytes()),
            ..TlsOptions::default()
        });
        let client_task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut socket = with_identity.dial(&address).await.expect("dial");
                let mut message = Message::default();
                message.body = Bytes::from_static(b"mtls");
                socket.send(message).await.expect("send");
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
        assert_eq!(
            client_task.await.expect("join").body,
            Bytes::from_static(b"ok")
        );
    }

    #[tokio::test]
    async fn config_tls_options_drive_an_mtls_client() {
        let pems = mtls_pems_with_server_names(&["wallet"]);
        let dir = std::env::temp_dir().join(format!(
            "rust-micro-grpc-tls-{}",
            micro_core::util::unique_id("")
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let ca = dir.join("ca.pem");
        let cert = dir.join("cert.pem");
        let key = dir.join("key.pem");
        std::fs::write(&ca, pems.ca.as_bytes()).expect("write ca");
        std::fs::write(&cert, pems.client_certificate.as_bytes()).expect("write cert");
        std::fs::write(&key, pems.client_key.as_bytes()).expect("write key");

        let config = micro_core::cmd::Config {
            tls_ca: ca.to_string_lossy().into_owned(),
            tls_cert: cert.to_string_lossy().into_owned(),
            tls_key: key.to_string_lossy().into_owned(),
            tls_server_name: "wallet".to_owned(),
            ..micro_core::cmd::Config::default()
        };
        let tls = config
            .tls_options()
            .expect("tls config")
            .expect("tls enabled");
        let client = GrpcTransport::with_tls(tls);
        let server = GrpcTransport::with_tls(TlsOptions {
            certificate_pem: Some(pems.server_certificate.into_bytes()),
            private_key_pem: Some(pems.server_key.into_bytes()),
            client_ca_pem: Some(pems.ca.into_bytes()),
            ..TlsOptions::default()
        });

        roundtrip(server, client).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn verified_peer_replaces_spoofed_headers() {
        let mut original = Message::default();
        original.header_set("peer", "spoofed");
        original.header_set("micro-peer", "spoofed");
        original.header_set("traceparent", "trace-1");

        let framed = frame(wire(original), Some("gateway"), true);
        assert_eq!(framed.header.len(), 2);
        assert_eq!(
            framed.header_get("peer"),
            Some("gateway"),
            "verified peer must replace spoofed values"
        );
        assert!(framed.header_get("micro-peer").is_none());
        assert_eq!(framed.header_get("traceparent"), Some("trace-1"));
    }
}
