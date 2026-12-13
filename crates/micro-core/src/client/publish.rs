use bytes::Bytes;
use serde::Serialize;

use crate::{
    codec::{self, CONTENT_TYPE_JSON},
    context::Context,
    errors::{Error, Result},
};

use super::Client;

impl Client {
    /// Publishes a raw event through the client broker.
    ///
    /// Sets Go's `Content-Type`, `Micro-Topic`, and `Micro-Id` headers and
    /// copies the context metadata.
    ///
    /// # Errors
    /// Fails when no broker is configured or the broker rejects the publish.
    pub async fn publish_raw(
        &self,
        ctx: &Context,
        topic: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<()> {
        let broker = self.broker.as_ref().ok_or_else(|| {
            Error::bad_request("go.micro.client", "client has no broker; use with_broker")
        })?;
        let mut message = crate::broker::Message {
            body,
            ..crate::broker::Message::default()
        };
        for (key, value) in ctx.metadata().iter() {
            message.header_set(key, value);
        }
        message.header_set("Content-Type", content_type);
        message.header_set("Micro-Topic", topic);
        message.header_set("Micro-Id", crate::util::unique_id(""));
        broker.publish(topic, message).await
    }

    /// Publishes a JSON event through the client broker.
    ///
    /// # Errors
    /// Fails on encoding, a missing broker, or a broker publish error.
    pub async fn publish<T: Serialize + Sync>(
        &self,
        ctx: &Context,
        topic: &str,
        payload: &T,
    ) -> Result<()> {
        let body = codec::json::encode(payload)?;
        self.publish_raw(ctx, topic, body, CONTENT_TYPE_JSON).await
    }
}
