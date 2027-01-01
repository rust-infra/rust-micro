use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    codec,
    context::Context,
    errors::{Error, Result},
    transport::{Message as Frame, headers},
};

use super::request::env_proxy_configured;
use super::retry::RetryPolicy;
use super::{CallSettings, Client};

impl Client {
    pub(super) async fn stream_raw_inner(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: &CallSettings,
    ) -> Result<Stream> {
        let stream_timeout =
            (!self.options.stream_timeout.is_zero()).then_some(self.options.stream_timeout);
        // Go disables stream retries only when the proxy environment is set,
        // not when the caller supplies fixed addresses.
        let retries = if env_proxy_configured(
            std::env::var("MICRO_PROXY").ok().as_deref(),
            std::env::var("MICRO_NETWORK").ok().as_deref(),
            std::env::var("MICRO_NETWORK_ADDRESS").ok().as_deref(),
        ) {
            0
        } else {
            settings.retries
        };
        self.with_retry(
            ctx,
            service,
            endpoint,
            settings,
            RetryPolicy {
                retries,
                operation: "stream open",
            },
            || async {
                let id = self.next_id();
                let node = self.select_node_with(service, settings).await?;
                let mut socket = self.dial_socket(&node.address, settings).await?;
                let initial = headers::stream_request(
                    ctx,
                    service,
                    endpoint,
                    &id,
                    content_type,
                    body.clone(),
                    None,
                    stream_timeout,
                );
                if let Err(err) = socket.send(initial).await {
                    let _ = socket.close().await;
                    return Err(err);
                }
                Ok(Stream {
                    socket,
                    context: ctx.clone(),
                    service: service.to_owned(),
                    endpoint: endpoint.to_owned(),
                    id,
                    content_type: content_type.to_owned(),
                    proto_json: None,
                    stream_timeout,
                    closed: false,
                    input_closed: false,
                    peer_closed: false,
                })
            },
        )
        .await
    }
}
/// A bidirectional client stream.
pub struct Stream {
    socket: Box<dyn crate::transport::Socket>,
    context: Context,
    service: String,
    endpoint: String,
    id: String,
    content_type: String,
    proto_json: Option<&'static codec::ProtoJson>,
    stream_timeout: Option<Duration>,
    closed: bool,
    input_closed: bool,
    peer_closed: bool,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream")
            .field("service", &self.service)
            .field("endpoint", &self.endpoint)
            .field("id", &self.id)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl Stream {
    /// Stream context.
    #[must_use]
    pub fn context(&self) -> &Context {
        &self.context
    }

    /// Stream identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Attaches the compiled proto descriptors used for proto3 JSON streams.
    pub fn set_proto_json_schema(&mut self, schema: &'static codec::ProtoJson) {
        self.proto_json = Some(schema);
    }

    /// Receives one raw message. `Ok(None)` is a clean EOS.
    ///
    /// # Errors
    /// Fails on transport errors or a structured peer error.
    pub async fn recv_raw(&mut self) -> Result<Option<Bytes>> {
        let response = self.socket.recv().await?;
        if let Some(raw) = response.header_get("Micro-Error") {
            if raw == crate::server::EOS {
                self.peer_closed = true;
                return Ok(None);
            }
            return Err(Error::parse(raw));
        }
        Ok(Some(response.body))
    }

    /// Receives and decodes one JSON message.
    ///
    /// # Errors
    /// Fails on transport, peer, or decoding errors.
    pub async fn recv<T: DeserializeOwned>(&mut self) -> Result<Option<T>> {
        self.recv_raw()
            .await?
            .map(|body| codec::json::decode(&body))
            .transpose()
    }

    /// Receives and decodes one protobuf message.
    ///
    /// # Errors
    /// Fails on transport, peer, or decoding errors.
    pub async fn recv_proto<T: prost::Message + Default>(&mut self) -> Result<Option<T>> {
        let Some(body) = self.recv_raw().await? else {
            return Ok(None);
        };
        let message = match self.proto_json {
            Some(schema) => schema.decode_response(&self.content_type, &body, &self.endpoint)?,
            None => codec::proto::decode(&body)?,
        };
        Ok(Some(message))
    }

    /// Sends one raw message.
    ///
    /// # Errors
    /// Fails after close or when the transport write fails.
    pub async fn send_raw(&mut self, body: Bytes) -> Result<()> {
        if self.closed || self.input_closed || self.peer_closed {
            return Err(Error::conflict("go.micro.client", "stream is closed"));
        }
        let frame = self.request_frame(body, None);
        self.socket.send(frame).await
    }

    /// Encodes and sends one JSON message.
    ///
    /// # Errors
    /// Fails on encoding, close, or transport errors.
    pub async fn send<T: Serialize + Sync>(&mut self, message: &T) -> Result<()> {
        self.send_raw(codec::json::encode(message)?).await
    }

    /// Encodes and sends one protobuf message.
    ///
    /// # Errors
    /// Fails on encoding, close, or transport errors.
    pub async fn send_proto<T: prost::Message>(&mut self, message: &T) -> Result<()> {
        let body = match self.proto_json {
            Some(schema) => schema.encode_request(&self.content_type, message, &self.endpoint)?,
            None => codec::proto::encode(message)?,
        };
        self.send_raw(body).await
    }

    /// Sends EOS to the peer while keeping the receive side open.
    ///
    /// # Errors
    /// Fails when the EOS frame cannot be written.
    pub async fn finish_input(&mut self) -> Result<()> {
        if self.input_closed || self.peer_closed {
            return Ok(());
        }
        self.input_closed = true;
        let frame = self.request_frame(Bytes::new(), Some(crate::server::EOS));
        self.socket.send(frame).await
    }

    /// Sends EOS and closes the transport.
    ///
    /// # Errors
    /// Fails when EOS cannot be written or the transport cannot be closed.
    pub async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.finish_input().await?;
        self.closed = true;
        self.socket.close().await
    }

    fn request_frame(&self, body: Bytes, error: Option<&str>) -> Frame {
        headers::stream_request(
            &self.context,
            &self.service,
            &self.endpoint,
            &self.id,
            &self.content_type,
            body,
            error,
            self.stream_timeout,
        )
    }
}
/// One stream open as seen by a [`StreamWrapper`].
#[async_trait]
pub trait StreamOpener: Send + Sync {
    /// Opens the stream.
    async fn open(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Stream>;
}

/// Middleware around stream creation; the first wrapper is outermost.
pub type StreamWrapper = Arc<dyn Fn(Arc<dyn StreamOpener>) -> Arc<dyn StreamOpener> + Send + Sync>;
