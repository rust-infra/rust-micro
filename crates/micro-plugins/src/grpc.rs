//! gRPC transport driver compatible with the go-micro gRPC transport protocol.

use std::{net::SocketAddr, pin::Pin, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use micro_core::{
    errors::{Error, Result},
    transport::{Listener, Message, Socket, Transport},
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, transport::Channel};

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
pub struct GrpcTransport;

impl GrpcTransport {
    /// Creates a transport.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

fn wire(message: Message) -> WireMessage {
    WireMessage {
        header: message.header.into_iter().collect(),
        body: message.body.to_vec(),
    }
}

fn frame(message: WireMessage) -> Message {
    Message {
        header: message.header.into_iter().collect(),
        body: Bytes::from(message.body),
    }
}

struct GrpcSocket {
    incoming: mpsc::Receiver<WireMessage>,
    outgoing: mpsc::Sender<WireMessage>,
    local: String,
    remote: String,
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
        self.incoming
            .recv()
            .await
            .map(frame)
            .ok_or_else(|| Error::service_unavailable("go.micro.transport.grpc", "stream closed"))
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
        let mut incoming = request.into_inner();
        let (in_tx, in_rx) = mpsc::channel(64);
        let (out_tx, out_rx) = mpsc::channel(64);
        self.accept
            .send(Box::new(GrpcSocket {
                incoming: in_rx,
                outgoing: out_tx,
                local: "grpc".to_owned(),
                remote: "grpc".to_owned(),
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
        let channel = Channel::from_shared(format!("http://{address}"))
            .map_err(|err| Error::bad_request("go.micro.transport.grpc", err.to_string()))?
            .connect()
            .await
            .map_err(|err| {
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
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let _ = tonic::transport::Server::builder()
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
        Arc::new(|_config: &micro_core::cmd::Config| {
            Ok(Arc::new(GrpcTransport::new()) as Arc<dyn Transport>)
        }),
    );
}
