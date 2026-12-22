//! The go-micro `mucp` frame-header contract.
//!
//! Request and response frames carry routing, correlation, error, timeout, and
//! stream state in `Micro-*` transport headers. This module is the single place
//! that builds and reads them: metadata copy rules, legacy `X-Micro-*` aliases,
//! mirrored response headers, content-type defaults, and timeout encoding.

use std::time::Duration;

use bytes::Bytes;

use crate::{
    codec::CONTENT_TYPE_PROTO,
    context::Context,
    errors::{Error, Result},
    metadata::Metadata,
    transport::Message as Frame,
};

const SERVICE: &str = "Micro-Service";
const ENDPOINT: &str = "Micro-Endpoint";
const METHOD: &str = "Micro-Method";
const ID: &str = "Micro-Id";
const STREAM: &str = "Micro-Stream";
const ERROR: &str = "Micro-Error";
const TOPIC: &str = "Micro-Topic";
pub(crate) const TRACE_ID: &str = "Micro-Trace-Id";
pub(crate) const SPAN_ID: &str = "Micro-Span-Id";
const CONTENT_TYPE: &str = "Content-Type";
const ACCEPT: &str = "Accept";
const TIMEOUT: &str = "Timeout";
const CONNECTION: &str = "Connection";
const HOST: &str = "Host";
const LOCAL: &str = "Local";
const REMOTE: &str = "Remote";

/// Reads a request header by name, falling back to the legacy `X-Micro-*`
/// alias when the bare header is absent.
pub(crate) fn request_header<'a>(frame: &'a Frame, name: &str) -> Option<&'a str> {
    frame
        .header_get(name)
        .or_else(|| frame.header_get(&format!("X-{name}")))
}

/// Request endpoint, preferring `Micro-Endpoint` over `Micro-Method`.
pub(crate) fn endpoint(frame: &Frame) -> &str {
    request_header(frame, ENDPOINT)
        .or_else(|| request_header(frame, METHOD))
        .unwrap_or_default()
}

/// Request correlation id (`Micro-Id`).
pub(crate) fn request_id(frame: &Frame) -> &str {
    request_header(frame, ID).unwrap_or_default()
}

/// Stream id, defaulting to the request id when `Micro-Stream` is absent.
pub(crate) fn stream_id<'a>(frame: &'a Frame, request_id: &'a str) -> &'a str {
    request_header(frame, STREAM).unwrap_or(request_id)
}

/// Whether the frame opens a bidirectional stream.
pub(crate) fn is_stream(frame: &Frame) -> bool {
    request_header(frame, STREAM).is_some()
}

/// Whether the peer requested `Connection: close`.
pub(crate) fn connection_close(frame: &Frame) -> bool {
    request_header(frame, CONNECTION).is_some_and(|value| value.eq_ignore_ascii_case("close"))
}

/// Decodes a request frame into a [`Context`].
pub(crate) fn context_from_frame(
    frame: &Frame,
    request_id: &str,
    local: Option<&str>,
    remote: Option<&str>,
) -> Context {
    let mut metadata = Metadata::new();
    for (key, value) in &frame.header {
        if key.eq_ignore_ascii_case(HOST) {
            continue;
        }
        metadata.set(key, value);
    }
    metadata.set(LOCAL, local.unwrap_or_default());
    metadata.set(REMOTE, remote.unwrap_or_default());
    #[cfg(feature = "otel")]
    if metadata.get(TRACE_ID).is_none()
        && metadata.get(SPAN_ID).is_none()
        && let Some((trace, span, _)) = crate::otel::extract(&metadata)
    {
        metadata.set(TRACE_ID, trace);
        metadata.set(SPAN_ID, span);
    }
    let mut context = Context::new(request_id.to_owned()).with_metadata(metadata);
    if let Some(raw) = frame.header_get(TIMEOUT)
        && let Ok(nanos) = raw.trim().parse::<u64>()
        && nanos > 0
    {
        context.set_deadline(Duration::from_nanos(nanos));
    }
    context
}

fn apply_request_headers(
    frame: &mut Frame,
    context: &Context,
    content_type: &str,
    timeout: Option<Duration>,
    include_topic: bool,
) {
    for (key, value) in context.metadata().iter() {
        // Go drops the pub/sub topic for unary calls only; all other metadata,
        // including Micro-Stream, is copied. Stream opens copy everything.
        if !include_topic && key.eq_ignore_ascii_case(TOPIC) {
            continue;
        }
        frame.header_set(key, value);
    }
    #[cfg(feature = "otel")]
    if frame.header_get("traceparent").is_none()
        && let (Some(trace), Some(span)) = (context.value(TRACE_ID), context.value(SPAN_ID))
        && let Some(traceparent) = crate::otel::traceparent(trace, span, true)
    {
        frame.header_set("traceparent", traceparent);
    }
    frame.header_set(CONTENT_TYPE, content_type);
    frame.header_set(ACCEPT, content_type);
    if let Some(timeout) = timeout {
        frame.header_set(
            TIMEOUT,
            timeout.as_nanos().min(u128::from(u64::MAX)).to_string(),
        );
    }
}

fn set_request_route(frame: &mut Frame, service: &str, endpoint: &str, id: &str) {
    frame.header_set(SERVICE, service);
    frame.header_set(ENDPOINT, endpoint);
    frame.header_set(METHOD, endpoint);
    frame.header_set(ID, id);
}

/// Builds a unary request frame.
pub(crate) fn unary_request(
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
    set_request_route(&mut frame, service, endpoint, id);
    frame.body = body;
    frame
}

/// Builds a bidirectional stream frame.
#[allow(clippy::too_many_arguments)]
pub(crate) fn stream_request(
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
    set_request_route(&mut frame, service, endpoint, id);
    frame.header_set(STREAM, id);
    if let Some(error) = error {
        frame.header_set(ERROR, error);
    }
    frame.body = body;
    frame
}

fn copy_response_metadata(frame: &mut Frame, metadata: &Metadata) {
    for (key, value) in metadata.iter() {
        let lower = key.to_ascii_lowercase();
        if lower == "content-type" || lower.starts_with("micro-") {
            continue;
        }
        frame.header_set(key, value);
    }
}

fn set_response_header(frame: &mut Frame, name: &str, value: &str) {
    if value.is_empty() {
        return;
    }
    frame.header_set(name, value);
    frame.header_set(format!("X-{name}"), value);
}

/// Builds a unary response frame, including the `Micro-*`/`X-Micro-*` response
/// headers and the request content type echoed for non-empty success bodies.
pub(crate) fn unary_response(
    metadata: &Metadata,
    service: &str,
    endpoint: &str,
    request_id: &str,
    request_content_type: Option<&str>,
    outcome: Result<Bytes>,
) -> Frame {
    let mut response = Frame::default();
    copy_response_metadata(&mut response, metadata);
    set_response_header(&mut response, ID, request_id);
    set_response_header(&mut response, SERVICE, service);
    set_response_header(&mut response, ENDPOINT, endpoint);
    set_response_header(&mut response, METHOD, endpoint);
    match outcome {
        Ok(body) => {
            if !body.is_empty() {
                response.header_set(
                    CONTENT_TYPE,
                    request_content_type.unwrap_or(CONTENT_TYPE_PROTO),
                );
            }
            response.body = body;
        }
        Err(err) => {
            set_response_header(&mut response, ERROR, &err.to_json());
        }
    }
    response
}

/// Builds a bidirectional stream response frame.
///
/// Stream errors and EOS are written to the bare `Micro-Error` header only;
/// that asymmetry with unary responses is part of the existing wire contract.
pub(crate) fn stream_response(
    metadata: &Metadata,
    service: &str,
    endpoint: &str,
    stream_id: &str,
    content_type: &str,
    body: Bytes,
    error: Option<&str>,
) -> Frame {
    let mut frame = Frame::default();
    copy_response_metadata(&mut frame, metadata);
    set_response_header(&mut frame, ID, stream_id);
    set_response_header(&mut frame, SERVICE, service);
    set_response_header(&mut frame, ENDPOINT, endpoint);
    set_response_header(&mut frame, METHOD, endpoint);
    set_response_header(&mut frame, STREAM, stream_id);
    if !body.is_empty() {
        frame.header_set(CONTENT_TYPE, content_type);
    }
    if let Some(error) = error {
        frame.header_set(ERROR, error);
    }
    frame.body = body;
    frame
}

/// Builds an error-only response frame.
///
/// `service` and `stream_id` are omitted for unary missing-endpoint errors and
/// included for missing stream handlers, matching the existing Go-compatible
/// shapes.
pub(crate) fn error_response(
    request_id: &str,
    endpoint: &str,
    service: Option<&str>,
    stream_id: Option<&str>,
    error: &Error,
) -> Frame {
    let mut frame = Frame::default();
    set_response_header(&mut frame, ID, request_id);
    if let Some(service) = service {
        set_response_header(&mut frame, SERVICE, service);
    }
    set_response_header(&mut frame, ENDPOINT, endpoint);
    set_response_header(&mut frame, METHOD, endpoint);
    if let Some(stream_id) = stream_id {
        set_response_header(&mut frame, STREAM, stream_id);
    }
    set_response_header(&mut frame, ERROR, &error.to_json());
    frame
}

/// Builds a response frame carrying only the endpoint headers and body.
pub(crate) fn frame_for(endpoint: &str, body: Bytes) -> Frame {
    let mut frame = Frame::default();
    set_response_header(&mut frame, ENDPOINT, endpoint);
    set_response_header(&mut frame, METHOD, endpoint);
    frame.body = body;
    frame
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{codec::CONTENT_TYPE_JSON, context::Context};

    #[test]
    fn request_frames_follow_go_header_rules() {
        let mut context = Context::new("42");
        context.set_value("Micro-Topic", "orders");
        context.set_value("Micro-Service", "spoofed");
        context.set_value("Micro-Stream", "stream-1");
        context.set_value("Content-Type", "text/plain");
        context.set_value("X-Custom", "yes");

        let unary = unary_request(
            &context,
            "echo",
            "Echo.Call",
            "42",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            Duration::from_secs(5),
        );
        assert_eq!(unary.header_get("Micro-Service"), Some("echo"));
        assert_eq!(unary.header_get("Micro-Endpoint"), Some("Echo.Call"));
        assert_eq!(unary.header_get("Micro-Method"), Some("Echo.Call"));
        assert_eq!(unary.header_get("Micro-Id"), Some("42"));
        assert_eq!(unary.header_get("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(unary.header_get("Accept"), Some(CONTENT_TYPE_JSON));
        assert_eq!(unary.header_get("Timeout"), Some("5000000000"));
        assert_eq!(unary.header_get("Micro-Topic"), None);
        assert_eq!(unary.header_get("Micro-Stream"), Some("stream-1"));
        assert_eq!(unary.header_get("X-Custom"), Some("yes"));

        let stream = stream_request(
            &context,
            "echo",
            "Echo.Stream",
            "42",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            None,
            None,
        );
        assert_eq!(stream.header_get("Micro-Stream"), Some("42"));
        assert_eq!(stream.header_get("Micro-Topic"), Some("orders"));
        assert_eq!(stream.header_get("Accept"), Some(CONTENT_TYPE_JSON));
        assert_eq!(stream.header_get("Timeout"), None);

        let timed = stream_request(
            &context,
            "echo",
            "Echo.Stream",
            "42",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            Some("EOS"),
            Some(Duration::from_secs(5)),
        );
        assert_eq!(timed.header_get("Timeout"), Some("5000000000"));
        assert_eq!(timed.header_get("Micro-Error"), Some("EOS"));
    }

    #[test]
    fn unary_response_mirrors_routing_headers_and_filters_metadata() {
        let mut metadata = Metadata::new();
        metadata.set("X-Request-Id", "response-1");
        metadata.set("X-Custom", "yes");
        metadata.set("Content-Type", "text/plain");
        metadata.set("Micro-Service", "spoofed");
        metadata.set("Micro-Error", "spoofed");

        let frame = unary_response(
            &metadata,
            "echo",
            "Echo.Call",
            "7",
            Some(CONTENT_TYPE_JSON),
            Ok(Bytes::from_static(b"{}")),
        );
        assert_eq!(frame.header_get("X-Request-Id"), Some("response-1"));
        assert_eq!(frame.header_get("X-Custom"), Some("yes"));
        assert_eq!(frame.header_get("Micro-Id"), Some("7"));
        assert_eq!(frame.header_get("X-Micro-Id"), Some("7"));
        assert_eq!(frame.header_get("Micro-Service"), Some("echo"));
        assert_eq!(frame.header_get("X-Micro-Service"), Some("echo"));
        assert_eq!(frame.header_get("Micro-Endpoint"), Some("Echo.Call"));
        assert_eq!(frame.header_get("X-Micro-Endpoint"), Some("Echo.Call"));
        assert_eq!(frame.header_get("Micro-Method"), Some("Echo.Call"));
        assert_eq!(frame.header_get("X-Micro-Method"), Some("Echo.Call"));
        assert_eq!(frame.header_get("Micro-Error"), None);
        assert_eq!(frame.header_get("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(frame.body, Bytes::from_static(b"{}"));
    }

    #[test]
    fn unary_response_sets_content_type_only_for_non_empty_bodies() {
        let empty = unary_response(
            &Metadata::new(),
            "echo",
            "Echo.Call",
            "7",
            Some(CONTENT_TYPE_JSON),
            Ok(Bytes::new()),
        );
        assert_eq!(empty.header_get("Content-Type"), None);

        let defaulted = unary_response(
            &Metadata::new(),
            "echo",
            "Echo.Call",
            "7",
            None,
            Ok(Bytes::from_static(b"x")),
        );
        assert_eq!(
            defaulted.header_get("Content-Type"),
            Some(CONTENT_TYPE_PROTO)
        );

        let echoed = unary_response(
            &Metadata::new(),
            "echo",
            "Echo.Call",
            "7",
            Some("application/json"),
            Ok(Bytes::from_static(b"x")),
        );
        assert_eq!(echoed.header_get("Content-Type"), Some("application/json"));
    }

    #[test]
    fn unary_error_responses_mirror_the_error_header() {
        let error = Error::conflict("go.micro.server", "conflict");
        let raw = error.to_json();
        let frame = unary_response(
            &Metadata::new(),
            "echo",
            "Echo.Call",
            "7",
            Some(CONTENT_TYPE_JSON),
            Err(error),
        );
        assert_eq!(frame.header_get("Micro-Error"), Some(raw.as_str()));
        assert_eq!(frame.header_get("X-Micro-Error"), Some(raw.as_str()));
        assert_eq!(frame.header_get("Content-Type"), None);
        assert!(frame.body.is_empty());
    }

    #[test]
    fn error_responses_match_the_missing_endpoint_and_stream_shapes() {
        let error = Error::not_found("go.micro.server", "endpoint Nope.Call not found");
        let raw = error.to_json();

        let unary = error_response("7", "Nope.Call", None, None, &error);
        assert_eq!(unary.header_get("Micro-Id"), Some("7"));
        assert_eq!(unary.header_get("X-Micro-Id"), Some("7"));
        assert_eq!(unary.header_get("Micro-Endpoint"), Some("Nope.Call"));
        assert_eq!(unary.header_get("X-Micro-Endpoint"), Some("Nope.Call"));
        assert_eq!(unary.header_get("Micro-Method"), Some("Nope.Call"));
        assert_eq!(unary.header_get("X-Micro-Method"), Some("Nope.Call"));
        assert_eq!(unary.header_get("Micro-Error"), Some(raw.as_str()));
        assert_eq!(unary.header_get("X-Micro-Error"), Some(raw.as_str()));
        assert_eq!(unary.header_get("Micro-Service"), None);
        assert_eq!(unary.header_get("X-Micro-Service"), None);

        let stream = error_response("7", "Echo.Stream", Some("echo"), Some("stream-1"), &error);
        assert_eq!(stream.header_get("Micro-Service"), Some("echo"));
        assert_eq!(stream.header_get("X-Micro-Service"), Some("echo"));
        assert_eq!(stream.header_get("Micro-Stream"), Some("stream-1"));
        assert_eq!(stream.header_get("X-Micro-Stream"), Some("stream-1"));
        assert_eq!(stream.header_get("Micro-Error"), Some(raw.as_str()));
        assert_eq!(stream.header_get("X-Micro-Error"), Some(raw.as_str()));
    }

    #[test]
    fn stream_responses_mirror_routing_headers_but_not_the_error_alias() {
        let mut metadata = Metadata::new();
        metadata.set("X-Response", "yes");
        metadata.set("Micro-Service", "spoofed");

        let frame = stream_response(
            &metadata,
            "echo",
            "Echo.Stream",
            "stream-1",
            CONTENT_TYPE_JSON,
            Bytes::from_static(b"hello"),
            None,
        );
        assert_eq!(frame.header_get("X-Response"), Some("yes"));
        assert_eq!(frame.header_get("Micro-Id"), Some("stream-1"));
        assert_eq!(frame.header_get("Micro-Service"), Some("echo"));
        assert_eq!(frame.header_get("Micro-Endpoint"), Some("Echo.Stream"));
        assert_eq!(frame.header_get("Micro-Method"), Some("Echo.Stream"));
        assert_eq!(frame.header_get("Micro-Stream"), Some("stream-1"));
        assert_eq!(frame.header_get("X-Micro-Stream"), Some("stream-1"));
        assert_eq!(frame.header_get("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(frame.body, Bytes::from_static(b"hello"));

        let eos = stream_response(
            &Metadata::new(),
            "echo",
            "Echo.Stream",
            "stream-1",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            Some("EOS"),
        );
        assert_eq!(eos.header_get("Content-Type"), None);
        assert_eq!(eos.header_get("Micro-Error"), Some("EOS"));
        assert_eq!(eos.header_get("X-Micro-Error"), None);

        let error = Error::internal_server_error("go.micro.server", "boom");
        let raw = error.to_json();
        let failed = stream_response(
            &Metadata::new(),
            "echo",
            "Echo.Stream",
            "stream-1",
            CONTENT_TYPE_JSON,
            Bytes::new(),
            Some(&raw),
        );
        assert_eq!(failed.header_get("Micro-Error"), Some(raw.as_str()));
        assert_eq!(failed.header_get("X-Micro-Error"), None);
    }

    #[test]
    fn inbound_headers_accept_legacy_aliases_and_decode_context() {
        let mut frame = Frame::default();
        frame.header_set("Micro-Endpoint", "Echo.Call");
        frame.header_set("Micro-Id", "42");
        frame.header_set("X-Custom", "yes");
        frame.header_set("Host", "example.test");
        frame.header_set("Timeout", "5000000000");
        let context = context_from_frame(&frame, "42", Some("127.0.0.1:1"), Some("127.0.0.1:2"));
        assert_eq!(context.id(), "42");
        assert_eq!(context.value("X-Custom"), Some("yes"));
        assert_eq!(context.value("Host"), None);
        assert_eq!(context.value("Local"), Some("127.0.0.1:1"));
        assert_eq!(context.value("Remote"), Some("127.0.0.1:2"));
        assert_eq!(context.value("Micro-Endpoint"), Some("Echo.Call"));
        assert!(context.remaining().is_some());
        assert!(!context.is_expired());

        let mut legacy = Frame::default();
        legacy.header_set("X-Micro-Endpoint", "Echo.Legacy");
        legacy.header_set("X-Micro-Id", "legacy-1");
        legacy.header_set("X-Micro-Stream", "legacy-stream");
        legacy.header_set("Connection", "close");
        assert_eq!(endpoint(&legacy), "Echo.Legacy");
        assert_eq!(request_id(&legacy), "legacy-1");
        assert!(is_stream(&legacy));
        assert_eq!(stream_id(&legacy, "fallback"), "legacy-stream");
        assert!(connection_close(&legacy));

        let mut method_only = Frame::default();
        method_only.header_set("Micro-Method", "Echo.ByMethod");
        assert_eq!(endpoint(&method_only), "Echo.ByMethod");
        assert!(!is_stream(&method_only));
        assert!(!connection_close(&method_only));
    }
}
