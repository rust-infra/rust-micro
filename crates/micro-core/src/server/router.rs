use async_trait::async_trait;
use bytes::Bytes;

use crate::{
    broker::{Event, Handler},
    context::Context,
    errors::Result,
};

/// A unary request handed to a custom [`Router`].
#[derive(Clone, Debug)]
pub struct RouterRequest {
    /// Request context, including the request id and metadata headers.
    pub context: Context,
    /// Routed endpoint name, such as `Greeter.Hello`.
    pub endpoint: String,
    /// Raw request body.
    pub body: Bytes,
}

/// A message handed to a custom [`Router`].
pub struct RouterMessage {
    subscriber: String,
    event: Event,
    handler: Handler,
}

impl RouterMessage {
    pub(crate) fn new(subscriber: String, event: Event, handler: Handler) -> Self {
        Self {
            subscriber,
            event,
            handler,
        }
    }

    /// Subscriber name supplied by the service, typically the topic.
    #[must_use]
    pub fn subscriber(&self) -> &str {
        &self.subscriber
    }

    /// The delivered event.
    #[must_use]
    pub fn event(&self) -> &Event {
        &self.event
    }

    /// Dispatches this event to the handler registered with `Service::subscribe`.
    pub async fn dispatch(self) {
        (self.handler)(self.event).await;
    }
}

/// Replaces the server's default unary and subscriber dispatch paths.
///
/// Configure a router with [`super::Server::with_router`] or
/// `Service::builder().router(...)`. When set, unary requests go to
/// [`Router::serve_request`] instead of the server's handler table, and
/// subscribed messages go to [`Router::process_message`]. A message router may
/// call [`RouterMessage::dispatch`] to invoke the callback passed to
/// `Service::subscribe`; omitting that call intentionally consumes the message.
/// Bidirectional streams remain routed through [`super::StreamHandler`].
#[async_trait]
pub trait Router: Send + Sync + 'static {
    /// Handles one unary request and returns its raw response body.
    ///
    /// The server adds the standard `Micro-*` response headers and encodes a
    /// returned error using the normal `Micro-Error` envelope.
    ///
    /// # Errors
    /// Returns an error to encode as the standard `Micro-Error` envelope.
    async fn serve_request(&self, request: RouterRequest) -> Result<Bytes>;

    /// Routes a delivered broker event.
    ///
    /// # Errors
    /// Returns an error when the message cannot be handled by the router. The
    /// service logs this error because broker callbacks do not carry a result.
    async fn process_message(&self, message: RouterMessage) -> Result<()>;
}
