use std::{future::Future, pin::Pin, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;

use crate::{context::Context, errors::Result};

/// Result of a handler invocation.
pub type HandlerFuture = Pin<Box<dyn Future<Output = Result<Bytes>> + Send>>;
/// End-of-stream marker used by go-micro streaming codecs.
pub const EOS: &str = "EOS";

/// A routable endpoint.
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Endpoint name, `Struct.Method`.
    fn endpoint(&self) -> &str;
    /// Invokes the handler with the already-routed request body.
    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes>;
    /// Registry endpoint advertised for this handler.
    ///
    /// Generated handlers override this with request/response schemas, matching
    /// Go's reflection-based registration. The default carries only the name.
    fn registry_endpoint(&self) -> crate::registry::Endpoint {
        crate::registry::Endpoint {
            name: self.endpoint().to_owned(),
            ..crate::registry::Endpoint::default()
        }
    }
}
/// Closure-backed handler, used by built-ins and tests.
pub struct HandlerFunc {
    endpoint: String,
    #[allow(clippy::type_complexity)]
    function: Arc<dyn Fn(Context, Bytes) -> HandlerFuture + Send + Sync>,
}

impl HandlerFunc {
    /// Builds a handler from an async closure.
    pub fn new<F, Fut>(endpoint: impl Into<String>, function: F) -> Self
    where
        F: Fn(Context, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Bytes>> + Send + 'static,
    {
        Self {
            endpoint: endpoint.into(),
            function: Arc::new(move |ctx, body| Box::pin(function(ctx, body))),
        }
    }
}

impl std::fmt::Debug for HandlerFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandlerFunc")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Handler for HandlerFunc {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
        (self.function)(ctx, request).await
    }
}
