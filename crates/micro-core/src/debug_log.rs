//! In-memory log buffer behind `Debug.Log`.
//!
//! Go's logger writes every record into `debug/log`'s 1024-entry ring, and the
//! `Debug.Log` handler reads or streams it. This module mirrors that buffer for
//! `tracing` events.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};

use parking_lot::Mutex;
use tokio::sync::broadcast;
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context as LayerContext};

/// Go's `debug/log.DefaultSize`.
const BUFFER_SIZE: usize = 1024;
/// Go's memory log streams the last ten records first.
const STREAM_BACKLOG: usize = 10;
const STREAM_CHANNEL: usize = 128;

/// One buffered log record.
#[derive(Clone, Debug)]
pub(crate) struct Record {
    /// Unix timestamp in seconds, as the protobuf field carries.
    pub(crate) timestamp: i64,
    /// Rendered message.
    pub(crate) message: String,
    /// Structured fields, including `level`.
    pub(crate) metadata: BTreeMap<String, String>,
}

struct Store {
    records: Mutex<VecDeque<Record>>,
    live: broadcast::Sender<Record>,
}

fn store() -> &'static Store {
    static STORE: OnceLock<Store> = OnceLock::new();
    STORE.get_or_init(|| {
        let (live, _) = broadcast::channel(STREAM_CHANNEL);
        Store {
            records: Mutex::new(VecDeque::new()),
            live,
        }
    })
}

fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_secs()).unwrap_or(i64::MAX)
        })
}

/// Appends a record, dropping the oldest once the ring is full.
pub(crate) fn push(record: Record) {
    let store = store();
    {
        let mut records = store.records.lock();
        push_record(&mut records, record.clone());
    }
    let _ = store.live.send(record);
}

fn push_record(records: &mut VecDeque<Record>, record: Record) {
    records.push_back(record);
    while records.len() > BUFFER_SIZE {
        records.pop_front();
    }
}

/// Stores a message with no fields, for tests and manual instrumentation.
#[cfg(test)]
pub(crate) fn record_message(message: &str) {
    push(Record {
        timestamp: unix_seconds(),
        message: message.to_owned(),
        metadata: BTreeMap::new(),
    });
}

/// Reads buffered records, mirroring Go's `Log.Read(since, count)`.
pub(crate) fn read(since: i64, count: i64) -> Vec<Record> {
    let records = store().records.lock();
    let mut selected: Vec<Record> = records
        .iter()
        .filter(|record| since <= 0 || record.timestamp >= since)
        .cloned()
        .collect();
    if count > 0 {
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        if !selected.is_empty() {
            selected.truncate(count);
        } else {
            let start = records.len().saturating_sub(count);
            selected = records.iter().skip(start).cloned().collect();
        }
    }
    selected
}

/// Last entries sent before live records, matching Go's `Stream()`.
pub(crate) fn backlog() -> Vec<Record> {
    let records = store().records.lock();
    let start = records.len().saturating_sub(STREAM_BACKLOG);
    records.iter().skip(start).cloned().collect()
}

/// Subscribes to records appended after this call.
pub(crate) fn subscribe() -> broadcast::Receiver<Record> {
    store().live.subscribe()
}

/// A `tracing` layer that mirrors events into the debug log buffer.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DebugLogLayer;

/// Returns the layer installed by [`crate::logger::init`].
pub(crate) fn layer() -> DebugLogLayer {
    DebugLogLayer
}

impl<S: Subscriber> Layer<S> for DebugLogLayer {
    fn on_event(&self, event: &Event<'_>, _context: LayerContext<'_, S>) {
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        let mut metadata = visitor.fields;
        metadata.insert(
            "level".to_owned(),
            event.metadata().level().to_string().to_lowercase(),
        );
        push(Record {
            timestamp: unix_seconds(),
            message: visitor.message.unwrap_or_default(),
            metadata,
        });
    }
}

#[derive(Default)]
struct FieldVisitor {
    message: Option<String>,
    fields: BTreeMap<String, String>,
}

impl Visit for FieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        } else {
            self.fields
                .insert(field.name().to_owned(), value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let rendered = format!("{value:?}");
        if field.name() == "message" {
            self.message = Some(rendered);
        } else {
            self.fields.insert(field.name().to_owned(), rendered);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_keeps_the_newest_records() {
        let mut records = VecDeque::new();
        for index in 0..(BUFFER_SIZE + 2) {
            push_record(
                &mut records,
                Record {
                    timestamp: 0,
                    message: format!("message-{index}"),
                    metadata: BTreeMap::new(),
                },
            );
        }
        assert_eq!(records.len(), BUFFER_SIZE);
        assert_eq!(records[0].message, "message-2");
        assert_eq!(
            records[BUFFER_SIZE - 1].message,
            format!("message-{}", BUFFER_SIZE + 1)
        );
    }

    #[test]
    fn reads_by_since_and_count() {
        let now = unix_seconds();
        record_message("counted");
        let selected = read(now, 0);
        assert!(selected.iter().any(|record| record.message == "counted"));
        assert!(selected.iter().all(|record| record.timestamp >= now));
    }
}
