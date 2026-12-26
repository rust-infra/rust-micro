use async_trait::async_trait;
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    codec,
    context::Context,
    errors::{Error, Result},
    transport::{Message as Frame, Socket, headers},
};

use super::EOS;

/// A bidirectional server stream.
pub struct Stream {
    pub(super) socket: Box<dyn Socket>,
    pub(super) request: Option<Frame>,
    pub(super) context: Context,
    pub(super) service: String,
    pub(super) endpoint: String,
    pub(super) id: String,
    pub(super) content_type: String,
    pub(super) proto_json: Option<&'static codec::ProtoJson>,
    pub(super) closed: bool,
    pub(super) peer_closed: bool,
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
    /// Request context, including metadata from the first frame.
    #[must_use]
    pub fn context(&self) -> &Context {
        &self.context
    }

    /// Endpoint being served.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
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

    /// Receives the next raw message. `Ok(None)` is the peer's clean EOS.
    ///
    /// # Errors
    /// Fails on transport errors or a structured peer error.
    pub async fn recv_raw(&mut self) -> Result<Option<Bytes>> {
        let frame = self.socket.recv().await?;
        if let Some(raw) = frame.header_get("Micro-Error") {
            if raw == EOS {
                self.peer_closed = true;
                return Ok(None);
            }
            return Err(Error::parse(raw));
        }
        Ok(Some(frame.body))
    }

    /// Takes the initial stream request body sent when the stream opened.
    ///
    /// # Errors
    /// Fails when the request body cannot be decoded.
    pub fn request_raw(&mut self) -> Option<Bytes> {
        self.request.take().map(|frame| frame.body)
    }

    /// Takes and decodes the initial JSON stream request.
    ///
    /// # Errors
    /// Fails when the request body is not valid JSON for `T`.
    pub fn request<T: DeserializeOwned>(&mut self) -> Result<Option<T>> {
        self.request
            .take()
            .map(|frame| codec::json::decode(&frame.body))
            .transpose()
    }

    /// Takes and decodes the initial protobuf stream request.
    ///
    /// # Errors
    /// Fails when the request body is not valid protobuf for `T`.
    pub fn request_proto<T: prost::Message + Default>(&mut self) -> Result<Option<T>> {
        let Some(frame) = self.request.take() else {
            return Ok(None);
        };
        let request = match self.proto_json {
            Some(schema) => {
                schema.decode_request(&self.content_type, &frame.body, &self.endpoint)?
            }
            None => codec::proto::decode(&frame.body)?,
        };
        Ok(Some(request))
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
            Some(schema) => schema.decode_request(&self.content_type, &body, &self.endpoint)?,
            None => codec::proto::decode(&body)?,
        };
        Ok(Some(message))
    }

    /// Sends one raw message.
    ///
    /// # Errors
    /// Fails after close or when the transport write fails.
    pub async fn send_raw(&mut self, body: Bytes) -> Result<()> {
        if self.closed || self.peer_closed {
            return Err(Error::conflict("go.micro.server", "stream is closed"));
        }
        let frame = self.response_frame(body, None);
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
            Some(schema) => schema.encode_response(&self.content_type, message, &self.endpoint)?,
            None => codec::proto::encode(message)?,
        };
        self.send_raw(body).await
    }

    /// Sends EOS and closes the transport socket.
    ///
    /// # Errors
    /// Fails when the terminal frame cannot be written.
    pub async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let frame = self.response_frame(Bytes::new(), Some(EOS));
        self.socket.send(frame).await?;
        self.socket.close().await
    }

    fn response_frame(&self, body: Bytes, error: Option<&str>) -> Frame {
        headers::stream_response(
            &self.context.response_metadata(),
            &self.service,
            &self.endpoint,
            &self.id,
            &self.content_type,
            body,
            error,
        )
    }

    pub(super) async fn finish(&mut self, error: Option<Error>) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        match error {
            Some(error) => {
                let raw = error.to_json();
                let frame = self.response_frame(Bytes::new(), Some(&raw));
                self.socket.send(frame).await?;
            }
            None => {
                let frame = self.response_frame(Bytes::new(), Some(EOS));
                self.socket.send(frame).await?;
            }
        }
        self.socket.close().await
    }
}

/// Handler for one bidirectional endpoint.
#[async_trait]
pub trait StreamHandler: Send + Sync + 'static {
    /// Endpoint name, `Struct.Method`.
    fn endpoint(&self) -> &str;
    /// Serves the stream until either side closes or a business error occurs.
    async fn handle(&self, stream: &mut Stream) -> Result<()>;
}
