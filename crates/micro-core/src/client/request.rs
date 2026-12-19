use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;

use crate::{
    context::Context,
    errors::{Error, Result},
    metadata::Metadata,
    trace::TraceStore,
    transport::Message as Frame,
};

use super::retry::RetryPolicy;
use super::{CallSettings, Client};

impl Client {
    pub(super) async fn call_raw_inner(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: &CallSettings,
    ) -> Result<Bytes> {
        ctx.clear_response_metadata();
        self.with_retry(
            ctx,
            service,
            endpoint,
            settings,
            RetryPolicy {
                retries: settings.retries,
                operation: "call",
            },
            || async {
                self.attempt(ctx, service, endpoint, body.clone(), content_type, settings)
                    .await
            },
        )
        .await
    }
    async fn attempt(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
        settings: &CallSettings,
    ) -> Result<Bytes> {
        let node = self.select_node_with(service, settings).await?;
        let id = self.next_id();
        let mut frame = unary_frame(
            ctx,
            service,
            endpoint,
            &id,
            content_type,
            body,
            settings.connection_timeout(),
        );
        if settings.conn_close {
            frame.header_set("Connection", "close");
        }

        let (mut socket, created) = self.acquire_socket(&node.address, settings).await?;
        let exchange = async {
            socket.send(frame).await?;
            socket.recv().await
        };

        let response = match exchange.await {
            Ok(response) => response,
            Err(err) => {
                self.release_socket(&node.address, socket, created, false, settings.conn_close)
                    .await;
                return Err(err);
            }
        };

        ctx.set_response_metadata(Metadata::from_map(response.header.clone()));
        let result = if let Some(raw) = response.header_get("Micro-Error")
            && !raw.is_empty()
        {
            self.selector.mark(&node, false).await;
            Err(Error::parse(raw))
        } else {
            self.selector.mark(&node, true).await;
            Ok(response.body)
        };
        self.release_socket(
            &node.address,
            socket,
            created,
            result.is_ok(),
            settings.conn_close,
        )
        .await;
        result
    }
}
/// One unary call as seen by a [`CallWrapper`].
#[async_trait]
pub trait CallHandler: Send + Sync {
    /// Performs the call.
    async fn call(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes>;
}

/// Middleware around a unary call; the first wrapper is outermost.
pub type CallWrapper = Arc<dyn Fn(Arc<dyn CallHandler>) -> Arc<dyn CallHandler> + Send + Sync>;

/// Returns a call wrapper that records outbound spans in the process-wide
/// trace ring, mirroring Go's `wrapper.TraceCall`.
#[must_use]
pub fn trace_call() -> CallWrapper {
    trace_call_with(crate::trace::global_store())
}

pub(super) fn trace_call_with(store: Arc<dyn TraceStore>) -> CallWrapper {
    Arc::new(move |inner| {
        Arc::new(TracedCall {
            inner,
            store: Arc::clone(&store),
        })
    })
}

struct TracedCall {
    inner: Arc<dyn CallHandler>,
    store: Arc<dyn TraceStore>,
}

#[async_trait]
impl CallHandler for TracedCall {
    async fn call(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        body: Bytes,
        content_type: &str,
    ) -> Result<Bytes> {
        let trace = crate::trace::TraceStart::outbound(ctx, service, endpoint);
        let mut context = ctx.clone();
        trace.apply(&mut context);
        let result = self
            .inner
            .call(&context, service, endpoint, body, content_type)
            .await;
        self.store.record(trace.finish(result.as_ref().err()));
        result
    }
}
fn apply_request_headers(
    frame: &mut Frame,
    context: &Context,
    content_type: &str,
    timeout: Option<Duration>,
    include_stream: bool,
) {
    for (key, value) in context.metadata().iter() {
        // Go drops the pub/sub topic for unary calls only; all other metadata,
        // including Micro-Stream, is copied. Stream opens copy everything.
        if !include_stream && key.eq_ignore_ascii_case("Micro-Topic") {
            continue;
        }
        frame.header_set(key, value);
    }
    #[cfg(feature = "otel")]
    if frame.header_get("traceparent").is_none()
        && let (Some(trace), Some(span)) = (
            context.value("Micro-Trace-Id"),
            context.value("Micro-Span-Id"),
        )
        && let Some(traceparent) = crate::otel::traceparent(trace, span, true)
    {
        frame.header_set("traceparent", traceparent);
    }
    frame.header_set("Content-Type", content_type);
    frame.header_set("Accept", content_type);
    if let Some(timeout) = timeout {
        frame.header_set(
            "Timeout",
            timeout.as_nanos().min(u128::from(u64::MAX)).to_string(),
        );
    }
}

pub(super) fn unary_frame(
    context: &Context,
    service: &str,
    endpoint: &str,
    id: &str,
    content_type: &str,
    body: Bytes,
    timeout: Duration,
) -> Frame {
    let mut frame = Frame::default();
    apply_request_headers(&mut frame, context, content_type, Some(timeout), false);
    frame.header_set("Micro-Service", service);
    frame.header_set("Micro-Endpoint", endpoint);
    frame.header_set("Micro-Method", endpoint);
    frame.header_set("Micro-Id", id);
    frame.body = body;
    frame
}

#[allow(clippy::too_many_arguments)]
pub(super) fn request_frame_for(
    context: &Context,
    service: &str,
    endpoint: &str,
    id: &str,
    content_type: &str,
    body: Bytes,
    error: Option<&str>,
    timeout: Option<Duration>,
) -> Frame {
    let mut frame = Frame::default();
    apply_request_headers(&mut frame, context, content_type, timeout, true);
    frame.header_set("Micro-Service", service);
    frame.header_set("Micro-Endpoint", endpoint);
    frame.header_set("Micro-Method", endpoint);
    frame.header_set("Micro-Id", id);
    frame.header_set("Micro-Stream", id);
    if let Some(error) = error {
        frame.header_set("Micro-Error", error);
    }
    frame.body = body;
    frame
}
/// Whether Go's proxy environment is configured for this call.
pub(super) fn env_proxy_configured(
    proxy: Option<&str>,
    network: Option<&str>,
    network_address: Option<&str>,
) -> bool {
    [proxy, network, network_address]
        .into_iter()
        .flatten()
        .any(|value| !value.is_empty())
}

/// Go's `net.Proxy` service/address rewrite.
pub(super) fn resolve_target(
    service: &str,
    address: &[String],
    proxy: Option<&str>,
    network: Option<&str>,
    network_address: Option<&str>,
) -> (String, Vec<String>) {
    let mut address = address.to_vec();
    if let Some(proxy) = proxy.filter(|value| !value.is_empty()) {
        if proxy == "service" {
            return ("go.micro.proxy".to_owned(), Vec::new());
        }
        if proxy.contains(':') {
            address = vec![proxy.to_owned()];
        }
        return (proxy.to_owned(), address);
    }

    let mut service = service.to_owned();
    if let Some(network) = network.filter(|value| !value.is_empty()) {
        service = if network == "service" {
            "go.micro.network".to_owned()
        } else {
            network.to_owned()
        };
    }
    if let Some(network_address) = network_address.filter(|value| !value.is_empty()) {
        address = vec![network_address.to_owned()];
    }
    (service, address)
}

pub(super) fn merge_services(
    name: &str,
    services: Vec<crate::registry::Service>,
) -> crate::registry::Service {
    let mut merged = crate::registry::Service {
        name: name.to_owned(),
        ..Default::default()
    };
    for service in services {
        for node in service.nodes {
            if !merged
                .nodes
                .iter()
                .any(|known| known.id == node.id && known.address == node.address)
            {
                merged.nodes.push(node);
            }
        }
        for endpoint in service.endpoints {
            if merged.endpoint(&endpoint.name).is_none() {
                merged.endpoints.push(endpoint);
            }
        }
        for (key, value) in service.metadata {
            merged.metadata.entry(key).or_insert(value);
        }
    }
    merged
}
