//! Process-wide trace ring, matching Go's `debug/trace.DefaultTracer`.
//!
//! The server records inbound spans and the optional client wrapper records
//! outbound spans into the same 256-entry buffer, so `Debug.Trace` can return
//! both.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::OnceLock,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use parking_lot::Mutex;

use crate::{context::Context, errors::Error};

/// Go's default tracer keeps the last 256 spans.
const TRACE_BUFFER: usize = 256;

/// One recorded span.
#[derive(Clone, Debug)]
pub(crate) struct TraceSpan {
    pub(crate) trace: String,
    pub(crate) id: String,
    pub(crate) parent: String,
    pub(crate) name: String,
    pub(crate) started: u64,
    pub(crate) duration: u64,
    pub(crate) span_type: i32,
    pub(crate) metadata: BTreeMap<String, String>,
}

fn store() -> &'static Mutex<VecDeque<TraceSpan>> {
    static STORE: OnceLock<Mutex<VecDeque<TraceSpan>>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(VecDeque::new()))
}

pub(crate) fn record(span: TraceSpan) {
    let mut spans = store().lock();
    push_span(&mut spans, span);
}

fn push_span(spans: &mut VecDeque<TraceSpan>, span: TraceSpan) {
    spans.push_back(span);
    while spans.len() > TRACE_BUFFER {
        spans.pop_front();
    }
}

pub(crate) fn spans(trace_id: &str) -> Vec<TraceSpan> {
    store()
        .lock()
        .iter()
        .filter(|span| trace_id.is_empty() || span.trace == trace_id)
        .cloned()
        .collect()
}

fn unix_nanos(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |duration| {
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
    })
}

/// A span that is still running.
pub(crate) struct TraceStart {
    trace: String,
    span: String,
    parent: String,
    name: String,
    started: u64,
    instant: Instant,
    metadata: BTreeMap<String, String>,
    span_type: i32,
}

impl TraceStart {
    /// Starts an inbound span using Go's `trace.FromContext` rules.
    ///
    /// Returns `None` for `Debug.*` endpoints, which Go does not trace.
    pub(crate) fn inbound(
        trace_header: Option<&str>,
        span_header: Option<&str>,
        micro_id: Option<&str>,
        service: &str,
        endpoint: &str,
    ) -> Option<Self> {
        if endpoint.starts_with("Debug.") {
            return None;
        }
        let (trace, span, parent) = new_ids(
            trace_header.filter(|value| !value.is_empty()),
            span_header.filter(|value| !value.is_empty()),
            micro_id.filter(|value| !value.is_empty()),
        );
        Some(Self::new(trace, span, parent, service, endpoint, 0))
    }

    /// Starts an outbound span from the call context, mirroring Go's
    /// `TraceCall` wrapper.
    pub(crate) fn outbound(context: &Context, service: &str, endpoint: &str) -> Self {
        let (trace, span, parent) = new_ids(
            context
                .value("Micro-Trace-Id")
                .filter(|value| !value.is_empty()),
            context
                .value("Micro-Span-Id")
                .filter(|value| !value.is_empty()),
            context.value("Micro-Id").filter(|value| !value.is_empty()),
        );
        Self::new(trace, span, parent, service, endpoint, 1)
    }

    fn new(
        trace: String,
        span: String,
        parent: String,
        service: &str,
        endpoint: &str,
        span_type: i32,
    ) -> Self {
        Self {
            trace,
            span,
            parent,
            name: format!("{service}.{endpoint}"),
            started: unix_nanos(SystemTime::now()),
            instant: Instant::now(),
            metadata: BTreeMap::new(),
            span_type,
        }
    }

    /// Writes this span's ids into a request context.
    pub(crate) fn apply(&self, context: &mut Context) {
        context.set_value("Micro-Trace-Id", &self.trace);
        context.set_value("Micro-Span-Id", &self.span);
    }

    /// Finishes the span and returns the record.
    pub(crate) fn finish(mut self, error: Option<&Error>) -> TraceSpan {
        if let Some(error) = error {
            self.metadata.insert("error".to_owned(), error.to_json());
        }
        TraceSpan {
            trace: self.trace,
            id: self.span,
            parent: self.parent,
            name: self.name,
            started: self.started,
            duration: self.instant.elapsed().as_nanos() as u64,
            span_type: self.span_type,
            metadata: self.metadata,
        }
    }
}

/// Go only joins an existing trace when the span id is present; the trace id
/// falls back to `Micro-Id`.
fn new_ids(
    trace_header: Option<&str>,
    span_header: Option<&str>,
    micro_id: Option<&str>,
) -> (String, String, String) {
    let (trace, parent) = match (span_header, trace_header, micro_id) {
        (Some(span), Some(trace), _) => (trace.to_owned(), span.to_owned()),
        (Some(span), None, Some(id)) => (id.to_owned(), span.to_owned()),
        _ => (crate::util::unique_id(""), String::new()),
    };
    (trace, crate::util::unique_id(""), parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_a_trace_only_with_a_span_id() {
        let (trace, span, parent) = new_ids(Some("trace"), Some("parent"), Some("micro"));
        assert_eq!(trace, "trace");
        assert_eq!(parent, "parent");
        assert_ne!(span, "parent");

        let (trace, _, parent) = new_ids(Some("trace"), None, Some("micro"));
        assert_ne!(trace, "trace");
        assert!(parent.is_empty());
    }

    #[test]
    fn debug_endpoints_are_not_traced() {
        assert!(TraceStart::inbound(None, None, None, "svc", "Debug.Health").is_none());
    }

    #[test]
    fn ring_keeps_the_newest_spans() {
        let mut spans = VecDeque::new();
        for index in 0..(TRACE_BUFFER + 2) {
            push_span(
                &mut spans,
                TraceSpan {
                    trace: format!("trace-{index}"),
                    id: String::new(),
                    parent: String::new(),
                    name: String::new(),
                    started: 0,
                    duration: 0,
                    span_type: 0,
                    metadata: BTreeMap::new(),
                },
            );
        }
        assert_eq!(spans.len(), TRACE_BUFFER);
        assert_eq!(spans[0].trace, "trace-2");
    }
}
