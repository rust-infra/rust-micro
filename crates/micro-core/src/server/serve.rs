use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bytes::Bytes;
use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{
    codec::{self, CONTENT_TYPE_PROTO},
    context::Context,
    errors::{Error, Result},
    metadata::Metadata,
    trace::TraceStore,
    transport::{Message as Frame, Socket},
};

use super::{Handler, HandlerFunc, Options, Router, RouterRequest, Stream, StreamHandler, wrapper};

#[derive(Clone)]
pub(super) struct Routes {
    pub(super) handlers: Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    pub(super) stream_handlers: Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    pub(super) router: Option<Arc<dyn Router>>,
}

#[tracing::instrument(
    name = "rpc.server.socket",
    skip(socket, routes, options, trace),
    fields(micro.service = %options.name, micro.node = %options.id)
)]
pub(super) async fn serve_socket(
    mut socket: Box<dyn Socket>,
    routes: Routes,
    service: String,
    options: Arc<Options>,
    cancel: CancellationToken,
    trace: Arc<dyn TraceStore>,
) {
    let local = socket.local();
    let remote = socket.remote();
    let mut first = None;
    loop {
        let frame = if let Some(frame) = first.take() {
            frame
        } else {
            tokio::select! {
                _ = cancel.cancelled() => break,
                frame = socket.recv() => frame,
            }
        };
        let frame = match frame {
            Ok(frame) => frame,
            Err(err) => {
                tracing::debug!(error = %err, "socket closed");
                break;
            }
        };

        if request_header(&frame, "Micro-Stream").is_some() {
            serve_stream(
                socket,
                Arc::clone(&routes.stream_handlers),
                service,
                frame,
                local,
                remote,
            )
            .await;
            return;
        }

        let close_after = request_header(&frame, "Connection")
            .is_some_and(|value| value.eq_ignore_ascii_case("close"));
        let mut response = dispatch(
            &routes,
            &service,
            &options,
            frame,
            local.as_deref(),
            remote.as_deref(),
            trace.as_ref(),
        )
        .await;
        if close_after {
            response.header_set("Connection", "close");
        }
        if let Err(err) = socket.send(response).await {
            tracing::debug!(error = %err, "failed to write response");
            break;
        }
        if close_after {
            break;
        }
    }
    let _ = socket.close().await;
}

async fn serve_stream(
    mut socket: Box<dyn Socket>,
    stream_handlers: Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    service: String,
    frame: Frame,
    local: Option<String>,
    remote: Option<String>,
) {
    let endpoint = request_header(&frame, "Micro-Endpoint")
        .or_else(|| request_header(&frame, "Micro-Method"))
        .unwrap_or_default()
        .to_owned();
    let request_id = request_header(&frame, "Micro-Id")
        .unwrap_or_default()
        .to_owned();
    let stream_id = request_header(&frame, "Micro-Stream")
        .unwrap_or(&request_id)
        .to_owned();
    let context = context_from_frame(&frame, &request_id, local.as_deref(), remote.as_deref());
    let content_type = frame
        .header_get("Content-Type")
        .unwrap_or(CONTENT_TYPE_PROTO)
        .to_owned();

    let handler = stream_handlers.read().get(&endpoint).cloned();
    let Some(handler) = handler else {
        let error = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        let mut response = error_frame(&request_id, &endpoint, error);
        set_response_header(&mut response, "Micro-Service", &service);
        set_response_header(&mut response, "Micro-Stream", &stream_id);
        let _ = socket.send(response).await;
        let _ = socket.close().await;
        return;
    };

    let mut stream = Stream {
        socket,
        request: Some(frame),
        context,
        service,
        endpoint,
        id: stream_id,
        content_type,
        closed: false,
        peer_closed: false,
    };
    let result = handler.handle(&mut stream).await;
    if let Err(err) = result {
        tracing::warn!(
            micro.service = %stream.service,
            micro.endpoint = %stream.endpoint,
            micro.id = %stream.id,
            code = err.code,
            detail = %err.detail,
            "stream handler failed"
        );
        if stream.finish(Some(err)).await.is_err() {
            tracing::debug!("failed to write terminal stream error");
        }
    } else if stream.finish(None).await.is_err() {
        tracing::debug!("failed to write stream EOS");
    }
}

fn request_header<'a>(frame: &'a Frame, name: &str) -> Option<&'a str> {
    frame
        .header_get(name)
        .or_else(|| frame.header_get(&format!("X-{name}")))
}

pub(super) fn set_response_header(frame: &mut Frame, name: &str, value: &str) {
    if value.is_empty() {
        return;
    }
    frame.header_set(name, value);
    frame.header_set(format!("X-{name}"), value);
}

fn context_from_frame(
    frame: &Frame,
    request_id: &str,
    local: Option<&str>,
    remote: Option<&str>,
) -> Context {
    let mut metadata = Metadata::new();
    for (key, value) in &frame.header {
        if key.eq_ignore_ascii_case("host") {
            continue;
        }
        metadata.set(key, value);
    }
    metadata.set("Local", local.unwrap_or_default());
    metadata.set("Remote", remote.unwrap_or_default());
    #[cfg(feature = "otel")]
    if metadata.get("Micro-Trace-Id").is_none()
        && metadata.get("Micro-Span-Id").is_none()
        && let Some((trace, span, _)) = crate::otel::extract(&metadata)
    {
        metadata.set("Micro-Trace-Id", trace);
        metadata.set("Micro-Span-Id", span);
    }
    let mut context = Context::new(request_id.to_owned()).with_metadata(metadata);
    if let Some(raw) = frame.header_get("Timeout")
        && let Ok(nanos) = raw.trim().parse::<u64>()
        && nanos > 0
    {
        context.set_deadline(Duration::from_nanos(nanos));
    }
    context
}

#[tracing::instrument(
    name = "rpc.server.dispatch",
    skip(routes, options, frame, local, remote, trace_store),
    fields(
        micro.service = %service,
        micro.endpoint = %request_header(&frame, "Micro-Endpoint")
            .or_else(|| request_header(&frame, "Micro-Method"))
            .unwrap_or_default(),
        micro.id = %request_header(&frame, "Micro-Id").unwrap_or_default(),
        micro.traceparent = %frame.header_get("traceparent").unwrap_or_default()
    )
)]
async fn dispatch(
    routes: &Routes,
    service: &str,
    options: &Options,
    frame: Frame,
    local: Option<&str>,
    remote: Option<&str>,
    trace_store: &dyn TraceStore,
) -> Frame {
    let endpoint = request_header(&frame, "Micro-Endpoint")
        .or_else(|| request_header(&frame, "Micro-Method"))
        .unwrap_or_default()
        .to_owned();
    let request_id = request_header(&frame, "Micro-Id")
        .unwrap_or_default()
        .to_owned();

    let handler = routes.handlers.read().get(&endpoint).cloned();
    if routes.router.is_none() && handler.is_none() {
        let err = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        return error_frame(&request_id, &endpoint, err);
    }

    let mut ctx = context_from_frame(&frame, &request_id, local, remote);
    let trace = crate::trace::TraceStart::inbound(
        request_header(&frame, "Micro-Trace-Id").or_else(|| ctx.value("Micro-Trace-Id")),
        request_header(&frame, "Micro-Span-Id").or_else(|| ctx.value("Micro-Span-Id")),
        request_header(&frame, "Micro-Id"),
        service,
        &endpoint,
    );
    if let Some(trace) = &trace {
        trace.apply(&mut ctx);
    }

    let span = tracing::info_span!(
        "rpc.call",
        micro.service = %service,
        micro.endpoint = %endpoint,
        micro.id = %request_id,
        micro.codec = %frame.header_get("Content-Type").unwrap_or(CONTENT_TYPE_PROTO),
    );
    #[cfg(feature = "otel")]
    if let Some(parent) = crate::otel::extract_context(ctx.metadata()) {
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        let _ = span.set_parent(parent);
    }

    let handler = if let Some(router) = &routes.router {
        let endpoint_for_router = endpoint.clone();
        let router = Arc::clone(router);
        let handler: Arc<dyn Handler> =
            Arc::new(HandlerFunc::new(endpoint.clone(), move |context, body| {
                let router = Arc::clone(&router);
                let endpoint = endpoint_for_router.clone();
                async move {
                    router
                        .serve_request(RouterRequest {
                            context,
                            endpoint,
                            body,
                        })
                        .await
                }
            }));
        wrapper::apply(handler, &options.wrappers)
    } else if let Some(handler) = handler {
        handler
    } else {
        return error_frame(
            &request_id,
            &endpoint,
            Error::not_found("go.micro.server", format!("endpoint {endpoint} not found")),
        );
    };
    let response_metadata = ctx.response_metadata_handle();
    let result = {
        use tracing::Instrument as _;
        handler
            .handle(ctx, frame.body.clone())
            .instrument(span)
            .await
    };

    if let Some(trace) = trace {
        trace_store.record(trace.finish(result.as_ref().err()));
    }

    let mut response = Frame::default();
    let metadata = response_metadata
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    for (key, value) in metadata.iter() {
        let lower = key.to_ascii_lowercase();
        if lower == "content-type" || lower.starts_with("micro-") {
            continue;
        }
        response.header_set(key, value);
    }
    set_response_header(&mut response, "Micro-Id", &request_id);
    set_response_header(&mut response, "Micro-Service", service);
    set_response_header(&mut response, "Micro-Endpoint", &endpoint);
    set_response_header(&mut response, "Micro-Method", &endpoint);

    match result {
        Ok(body) => {
            response.body = body;
            if !response.body.is_empty() {
                let content_type = frame
                    .header_get("Content-Type")
                    .unwrap_or(CONTENT_TYPE_PROTO);
                response.header_set("Content-Type", content_type);
            }
        }
        Err(err) => {
            tracing::warn!(
                micro.service = %service,
                micro.endpoint = %endpoint,
                micro.id = %request_id,
                code = err.code,
                detail = %err.detail,
                "handler failed"
            );
            set_response_header(&mut response, "Micro-Error", &err.to_json());
        }
    }

    response
}

fn error_frame(request_id: &str, endpoint: &str, err: Error) -> Frame {
    let mut frame = Frame::default();
    set_response_header(&mut frame, "Micro-Id", request_id);
    set_response_header(&mut frame, "Micro-Endpoint", endpoint);
    set_response_header(&mut frame, "Micro-Method", endpoint);
    set_response_header(&mut frame, "Micro-Error", &err.to_json());
    frame
}

/// Encodes a JSON body for built-in handlers.
///
/// # Errors
/// Propagates serialisation failures.
pub fn json_response<T: serde::Serialize>(value: &T) -> Result<Bytes> {
    codec::json::encode(value)
}

/// Unused transport import guard: keeps `transport::Message` reachable for
/// plugins that build frames directly.
#[must_use]
pub fn frame_for(endpoint: &str, body: Bytes) -> Frame {
    let mut frame = Frame::default();
    set_response_header(&mut frame, "Micro-Endpoint", endpoint);
    set_response_header(&mut frame, "Micro-Method", endpoint);
    frame.body = body;
    frame
}
