//! Handler middleware.
//!
//! Handler wrappers live here; call/stream wrappers live in
//! [`crate::client`] and subscriber wrappers in [`crate::broker`]. The
//! [`tower_layer`] and [`HandlerLayer`] adapters bridge both directions.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context as TaskContext, Poll},
};

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderName, HeaderValue, Request, Response};
use tower::{Layer, Service};

use super::Handler;
use crate::{
    context::Context,
    errors::{Error, Result},
};

/// Wraps a handler, returning a handler with the same endpoint.
pub type HandlerWrapper = Arc<dyn Fn(Arc<dyn Handler>) -> Arc<dyn Handler> + Send + Sync>;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// A `tower::Service` view over a [`Handler`].
///
/// This is the adapter used by [`tower_layer`]. A request body becomes the RPC
/// body and request headers become [`Context`] metadata.
#[derive(Clone)]
pub struct HandlerService {
    handler: Arc<dyn Handler>,
}

impl std::fmt::Debug for HandlerService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandlerService")
            .field("endpoint", &self.handler.endpoint())
            .finish()
    }
}

impl HandlerService {
    /// Wraps a handler as a tower service.
    #[must_use]
    pub fn new(handler: Arc<dyn Handler>) -> Self {
        Self { handler }
    }
}

impl Service<Request<Bytes>> for HandlerService {
    type Response = Response<Bytes>;
    type Error = Error;
    type Future = BoxFuture<Result<Response<Bytes>>>;

    fn poll_ready(
        &mut self,
        _cx: &mut TaskContext<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Bytes>) -> Self::Future {
        let handler = Arc::clone(&self.handler);
        Box::pin(async move {
            let ctx = context_from_headers(request.headers());
            let body = request.into_body();
            let response = handler.handle(ctx, body).await?;
            Ok(Response::new(response))
        })
    }
}

/// Applies a [`tower::Layer`] to every handler installed on a server.
///
/// The layer sees `http::Request<Bytes>` and `http::Response<Bytes>`; headers
/// are copied to and from the RPC context.
#[must_use]
pub fn tower_layer<L>(layer: L) -> HandlerWrapper
where
    L: Layer<HandlerService> + Clone + Send + Sync + 'static,
    L::Service: Service<Request<Bytes>, Response = Response<Bytes>, Error = Error>
        + Clone
        + Send
        + Sync
        + 'static,
    <L::Service as Service<Request<Bytes>>>::Future: Send + 'static,
{
    Arc::new(move |handler: Arc<dyn Handler>| {
        let endpoint = handler.endpoint().to_owned();
        let service = layer.clone().layer(HandlerService::new(handler));
        Arc::new(TowerHandler { service, endpoint }) as Arc<dyn Handler>
    })
}

struct TowerHandler<S> {
    service: S,
    endpoint: String,
}

#[async_trait]
impl<S> Handler for TowerHandler<S>
where
    S: Service<Request<Bytes>, Response = Response<Bytes>, Error = Error>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
        let mut service = self.service.clone();
        let response = service.call(request_from_context(&ctx, request)?).await?;
        Ok(response.into_body())
    }
}

/// A [`tower::Layer`] that applies a [`HandlerWrapper`] to a tower service.
#[derive(Clone)]
pub struct HandlerLayer {
    wrapper: HandlerWrapper,
}

impl std::fmt::Debug for HandlerLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandlerLayer").finish_non_exhaustive()
    }
}

impl HandlerLayer {
    /// Wraps `wrapper` as a tower layer.
    #[must_use]
    pub fn new(wrapper: HandlerWrapper) -> Self {
        Self { wrapper }
    }
}

impl<S> Layer<S> for HandlerLayer
where
    S: Service<Request<Bytes>, Response = Response<Bytes>, Error = Error>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    type Service = HandlerLayerService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        let handler: Arc<dyn Handler> = Arc::new(ServiceHandler { inner });
        HandlerLayerService {
            handler: apply(handler, std::slice::from_ref(&self.wrapper)),
            _marker: std::marker::PhantomData,
        }
    }
}

/// The service produced by [`HandlerLayer`].
pub struct HandlerLayerService<S> {
    handler: Arc<dyn Handler>,
    _marker: std::marker::PhantomData<fn() -> S>,
}

impl<S> Clone for HandlerLayerService<S> {
    fn clone(&self) -> Self {
        Self {
            handler: Arc::clone(&self.handler),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<S> std::fmt::Debug for HandlerLayerService<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandlerLayerService")
            .field("endpoint", &self.handler.endpoint())
            .finish()
    }
}

impl<S> Service<Request<Bytes>> for HandlerLayerService<S>
where
    S: Service<Request<Bytes>, Response = Response<Bytes>, Error = Error>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Bytes>;
    type Error = Error;
    type Future = BoxFuture<Result<Response<Bytes>>>;

    fn poll_ready(
        &mut self,
        _cx: &mut TaskContext<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Bytes>) -> Self::Future {
        let handler = Arc::clone(&self.handler);
        Box::pin(async move {
            let ctx = context_from_headers(request.headers());
            let body = request.into_body();
            let response = handler.handle(ctx, body).await?;
            Ok(Response::new(response))
        })
    }
}

struct ServiceHandler<S> {
    inner: S,
}

#[async_trait]
impl<S> Handler for ServiceHandler<S>
where
    S: Service<Request<Bytes>, Response = Response<Bytes>, Error = Error>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    fn endpoint(&self) -> &str {
        "tower.service"
    }

    async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
        let mut inner = self.inner.clone();
        let response = inner.call(request_from_context(&ctx, request)?).await?;
        Ok(response.into_body())
    }
}

fn context_from_headers(headers: &http::HeaderMap) -> Context {
    let id = headers
        .get("Micro-Id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map_or_else(|| crate::util::unique_id(""), ToOwned::to_owned);
    let mut ctx = Context::new(id);
    for (name, value) in headers {
        if let Ok(value) = value.to_str() {
            ctx.set_value(name.as_str(), value);
        }
    }
    ctx
}

fn request_from_context(ctx: &Context, body: Bytes) -> Result<Request<Bytes>> {
    let mut request = Request::builder()
        .method("POST")
        .uri("/")
        .body(body)
        .map_err(|err| Error::bad_request("go.micro.server", err.to_string()))?;
    if !ctx.id().is_empty() {
        request.headers_mut().insert(
            HeaderName::from_static("micro-id"),
            HeaderValue::from_str(ctx.id())
                .map_err(|err| Error::bad_request("go.micro.server", err.to_string()))?,
        );
    }
    for (key, value) in ctx.metadata().iter() {
        let name = HeaderName::from_bytes(key.as_bytes())
            .map_err(|err| Error::bad_request("go.micro.server", err.to_string()))?;
        let value = HeaderValue::from_str(value)
            .map_err(|err| Error::bad_request("go.micro.server", err.to_string()))?;
        request.headers_mut().insert(name, value);
    }
    Ok(request)
}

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

    #[tokio::test]
    async fn tower_layer_bridges_a_handler() {
        let base = Arc::new(HandlerFunc::new("Test.Call", |_ctx, body| async move {
            Ok(body)
        })) as Arc<dyn Handler>;
        let wrapper = tower_layer(tower::layer::util::Identity::new());
        let wrapped = wrapper(base);
        assert_eq!(
            wrapped
                .handle(Context::new("1"), Bytes::from_static(b"body"))
                .await
                .expect("handle"),
            Bytes::from_static(b"body")
        );
    }

    #[tokio::test]
    async fn handler_layer_bridges_to_tower() {
        let called = Arc::new(parking_lot::Mutex::new(false));
        let called_by_wrapper = Arc::clone(&called);
        let wrapper: HandlerWrapper = Arc::new(move |handler| {
            let called = Arc::clone(&called_by_wrapper);
            Arc::new(CalledHandler {
                inner: handler,
                called,
            })
        });
        let base = Arc::new(HandlerFunc::new("Test.Call", |_ctx, body| async move {
            Ok(body)
        })) as Arc<dyn Handler>;
        let service = HandlerService::new(base);
        let mut layered = HandlerLayer::new(wrapper).layer(service);
        let response = layered
            .call(
                Request::builder()
                    .method("POST")
                    .uri("/")
                    .body(Bytes::from_static(b"body"))
                    .expect("request"),
            )
            .await
            .expect("service");
        assert_eq!(response.into_body(), Bytes::from_static(b"body"));
        assert!(*called.lock());
    }

    struct CalledHandler {
        inner: Arc<dyn Handler>,
        called: Arc<parking_lot::Mutex<bool>>,
    }

    #[async_trait]
    impl Handler for CalledHandler {
        fn endpoint(&self) -> &str {
            self.inner.endpoint()
        }

        async fn handle(&self, ctx: Context, request: Bytes) -> Result<Bytes> {
            *self.called.lock() = true;
            self.inner.handle(ctx, request).await
        }
    }
}
