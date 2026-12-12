//! OpenTelemetry trace propagation and OTLP export.
//!
//! `Debug.Trace` keeps using the process-wide trace ring; this module adds the
//! W3C `traceparent` bridge and an optional OTLP/gRPC exporter installed by
//! [`crate::logger::init`] when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.

use std::sync::OnceLock;

use opentelemetry::{
    Context, global,
    propagation::{Extractor, TextMapPropagator as _},
    trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState},
};
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_sdk::propagation::TraceContextPropagator;

use crate::metadata::Metadata;

/// Extracts a W3C trace context from request metadata.
///
/// Returns `(trace_id, span_id, trace_flags)` in hex.
pub fn extract(metadata: &Metadata) -> Option<(String, String, u8)> {
    let context = extract_context(metadata)?;
    let span = context.span();
    let span_context = span.span_context();
    Some((
        span_context.trace_id().to_string(),
        span_context.span_id().to_string(),
        span_context.trace_flags().to_u8(),
    ))
}

/// Extracts an OpenTelemetry [`Context`] from request metadata.
pub(crate) fn extract_context(metadata: &Metadata) -> Option<Context> {
    let context = TraceContextPropagator::new().extract(&MetadataExtractor(metadata));
    if context.span().span_context().is_valid() {
        Some(context)
    } else {
        None
    }
}

/// Injects a W3C `traceparent` for `trace_id`/`span_id` when both are valid.
///
/// Returns `true` when the header was written.
pub fn inject(metadata: &mut Metadata, trace_id: &str, span_id: &str, sampled: bool) -> bool {
    let Some(traceparent) = traceparent(trace_id, span_id, sampled) else {
        return false;
    };
    metadata.set("traceparent", traceparent);
    true
}

/// Formats a W3C `traceparent`, or `None` for invalid ids.
#[must_use]
pub fn traceparent(trace_id: &str, span_id: &str, sampled: bool) -> Option<String> {
    let trace = TraceId::from_hex(trace_id).ok()?;
    let span = SpanId::from_hex(span_id).ok()?;
    if trace == TraceId::INVALID || span == SpanId::INVALID {
        return None;
    }
    let flags = if sampled {
        TraceFlags::SAMPLED
    } else {
        TraceFlags::NOT_SAMPLED
    };
    let span_context = SpanContext::new(trace, span, flags, true, TraceState::default());
    if !span_context.is_valid() {
        return None;
    }
    Some(format!(
        "00-{trace}-{span}-{:02x}",
        if sampled { 1 } else { 0 }
    ))
}

/// Installs the OTLP/gRPC exporter when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
///
/// Must run inside a Tokio runtime. Failures are logged and leave the global
/// tracer as a no-op rather than failing logger setup.
pub(crate) fn install_from_env() {
    let endpoint = match std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT") {
        Ok(endpoint) if !endpoint.trim().is_empty() => endpoint,
        _ => return,
    };
    if tokio::runtime::Handle::try_current().is_err() {
        tracing::warn!("OTEL_EXPORTER_OTLP_ENDPOINT ignored outside a Tokio runtime");
        return;
    }

    let exporter = match opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
    {
        Ok(exporter) => exporter,
        Err(err) => {
            tracing::warn!(error = %err, "failed to build the OTLP span exporter");
            return;
        }
    };
    let resource = opentelemetry_sdk::Resource::builder()
        .with_service_name("rust-micro")
        .build();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();
    global::set_tracer_provider(provider.clone());
    static PROVIDER: OnceLock<opentelemetry_sdk::trace::SdkTracerProvider> = OnceLock::new();
    let _ = PROVIDER.set(provider);
}

/// The `tracing` layer that exports spans through the global tracer.
pub(crate) fn layer<S>() -> tracing_opentelemetry::OpenTelemetryLayer<S, global::BoxedTracer>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    tracing_opentelemetry::layer().with_tracer(global::tracer("rust-micro"))
}

struct MetadataExtractor<'a>(&'a Metadata);

impl Extractor for MetadataExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)
    }

    fn keys(&self) -> Vec<&str> {
        self.0.iter().map(|(key, _)| key).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn injects_and_extracts_trace_context() {
        let mut metadata = Metadata::new();
        assert!(inject(
            &mut metadata,
            "4bf92f3577b34da6a3ce929d0e0e4736",
            "00f067aa0ba902b7",
            true
        ));
        let (trace, span, flags) = extract(&metadata).expect("trace context");
        assert_eq!(trace, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(span, "00f067aa0ba902b7");
        assert_eq!(flags & 1, 1);
    }

    #[test]
    fn rejects_invalid_ids() {
        assert!(traceparent("not-hex", "00f067aa0ba902b7", true).is_none());
        assert!(
            traceparent("00000000000000000000000000000000", "00f067aa0ba902b7", true).is_none()
        );
        assert!(traceparent("4bf92f3577b34da6a3ce929d0e0e4736", "", true).is_none());
    }
}
