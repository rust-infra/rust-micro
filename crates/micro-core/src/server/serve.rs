use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{
    codec::{self, CONTENT_TYPE_PROTO},
    errors::{Error, Result},
    trace::TraceStore,
    transport::{Message as Frame, Socket, headers},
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

        if headers::is_stream(&frame) {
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

        let close_after = headers::connection_close(&frame);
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
    let endpoint = headers::endpoint(&frame).to_owned();
    let request_id = headers::request_id(&frame).to_owned();
    let stream_id = headers::stream_id(&frame, &request_id).to_owned();
    let context =
        headers::context_from_frame(&frame, &request_id, local.as_deref(), remote.as_deref());
    let content_type = frame
        .header_get("Content-Type")
        .unwrap_or(CONTENT_TYPE_PROTO)
        .to_owned();

    let handler = stream_handlers.read().get(&endpoint).cloned();
    let Some(handler) = handler else {
        let error = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        let response = headers::error_response(
            &request_id,
            &endpoint,
            Some(&service),
            Some(&stream_id),
            &error,
        );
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
        proto_json: None,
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

#[tracing::instrument(
    name = "rpc.server.dispatch",
    skip(routes, options, frame, local, remote, trace_store),
    fields(
        micro.service = %service,
        micro.endpoint = %headers::endpoint(&frame),
        micro.id = %headers::request_id(&frame),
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
    let endpoint = headers::endpoint(&frame).to_owned();
    let request_id = headers::request_id(&frame).to_owned();

    let handler = routes.handlers.read().get(&endpoint).cloned();
    if routes.router.is_none() && handler.is_none() {
        let err = Error::not_found("go.micro.server", format!("endpoint {endpoint} not found"));
        return headers::error_response(&request_id, &endpoint, None, None, &err);
    }

    let mut ctx = headers::context_from_frame(&frame, &request_id, local, remote);
    let trace = crate::trace::TraceStart::inbound(
        headers::request_header(&frame, headers::TRACE_ID).or_else(|| ctx.value(headers::TRACE_ID)),
        headers::request_header(&frame, headers::SPAN_ID).or_else(|| ctx.value(headers::SPAN_ID)),
        headers::request_header(&frame, "Micro-Id"),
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
        return headers::error_response(
            &request_id,
            &endpoint,
            None,
            None,
            &Error::not_found("go.micro.server", format!("endpoint {endpoint} not found")),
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

    let metadata = response_metadata
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Err(err) = &result {
        tracing::warn!(
            micro.service = %service,
            micro.endpoint = %endpoint,
            micro.id = %request_id,
            code = err.code,
            detail = %err.detail,
            "handler failed"
        );
    }
    headers::unary_response(
        &metadata,
        service,
        &endpoint,
        &request_id,
        frame.header_get("Content-Type"),
        result,
    )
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
    headers::frame_for(endpoint, body)
}
