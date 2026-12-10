//! Handler middleware.
//!
//! Four wrapper kinds exist in `go-micro`; the handler wrapper is the one that
//! needs to exist before a routing table can be built, so it lands in M1. Call,
//! stream and subscriber wrappers arrive with M2/M3.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;

use super::Handler;
use crate::{context::Context, errors::Result};

/// Wraps a handler, returning a handler with the same endpoint.
pub type HandlerWrapper = Arc<dyn Fn(Arc<dyn Handler>) -> Arc<dyn Handler> + Send + Sync>;

/// A handler with middleware applied.
pub struct WrappedHandler {
    inner: Arc<dyn Handler>,
    wrapper: HandlerWrapper,
}

impl std::fmt::Debug for WrappedHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrappedHandler")
            .field("endpoint", &self.inner.endpoint())
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Handler for WrappedHandler {
    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
        (self.wrapper)(Arc::clone(&self.inner))
            .handle(ctx, request)
            .await
    }
}

/// Applies `wrappers` so that the first entry is the outermost layer.
#[must_use]
pub fn apply(handler: Arc<dyn Handler>, wrappers: &[HandlerWrapper]) -> Arc<dyn Handler> {
    wrappers.iter().rev().fold(handler, |handler, wrapper| {
        Arc::new(WrappedHandler {
            inner: handler,
            wrapper: Arc::clone(wrapper),
        }) as Arc<dyn Handler>
    })
}

/// Logs and times every handler invocation.
#[must_use]
pub fn trace() -> HandlerWrapper {
    Arc::new(|handler: Arc<dyn Handler>| {
        Arc::new(TracedHandler { inner: handler }) as Arc<dyn Handler>
    })
}

struct TracedHandler {
    inner: Arc<dyn Handler>,
}

#[async_trait]
impl Handler for TracedHandler {
    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
        let started = std::time::Instant::now();
        let bytes = request.len();
        let result = self.inner.handle(ctx, request).await;
        tracing::debug!(
            micro.endpoint = %self.inner.endpoint(),
            bytes,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            ok = result.is_ok(),
            "handler completed"
        );
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::HandlerFunc;

    #[tokio::test]
    async fn applies_wrappers_in_order() {
        let order = Arc::new(parking_lot::Mutex::new(Vec::new()));

        let make = |label: &'static str| -> HandlerWrapper {
            let order = Arc::clone(&order);
            Arc::new(move |handler: Arc<dyn Handler>| {
                let order = Arc::clone(&order);
                let inner = Arc::new(RecordingHandler {
                    inner: handler,
                    label,
                    order,
                });
                inner as Arc<dyn Handler>
            })
        };

        let base = Arc::new(HandlerFunc::new("Test.Call", |_ctx, body| async move {
            Ok(body)
        })) as Arc<dyn Handler>;
        let wrapped = apply(base, &[make("outer"), make("inner")]);
        wrapped
            .handle(Context::new("1"), Bytes::from_static(b"x"))
            .await
            .expect("handle");

        assert_eq!(*order.lock(), vec!["outer", "inner"]);
    }

    struct RecordingHandler {
        inner: Arc<dyn Handler>,
        label: &'static str,
        order: Arc<parking_lot::Mutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl Handler for RecordingHandler {
        fn endpoint(&self) -> &str {
            self.inner.endpoint()
        }

        async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
            self.order.lock().push(self.label);
            self.inner.handle(ctx, request).await
        }
    }
}
