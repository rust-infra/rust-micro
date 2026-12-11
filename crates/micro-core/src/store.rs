//! Key-value state store.
//!
//! Mirrors `go-micro.dev/v5/store`: string keys, byte values, optional expiry,
//! prefix/suffix listing.

use std::{cmp::Ordering, collections::BTreeMap};

use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::errors::Result;

/// One stored record.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// Key.
    pub key: String,
    /// Value.
    #[serde(with = "serde_bytes")]
    pub value: Vec<u8>,
    /// Unix expiry in seconds; `0` means no expiry.
    #[serde(default)]
    pub expiry: i64,
}

/// Read options.
#[derive(Clone, Debug, Default)]
pub struct ReadOptions {
    /// Restrict to keys with this prefix.
    pub prefix: bool,
    /// Restrict to keys with this suffix.
    pub suffix: bool,
    /// Maximum records.
    pub limit: usize,
    /// Skip this many records.
    pub offset: usize,
}

/// Write options.
#[derive(Clone, Debug, Default)]
pub struct WriteOptions {
    /// Time to live; `0` means forever.
    pub ttl: u64,
}

/// List options.
#[derive(Clone, Debug, Default)]
pub struct ListOptions {
    /// Only keys with this prefix.
    pub prefix: String,
    /// Only keys with this suffix.
    pub suffix: String,
    /// Maximum keys.
    pub limit: usize,
    /// Skip this many keys.
    pub offset: usize,
}

/// Delete options.
#[derive(Clone, Debug, Default)]
pub struct DeleteOptions;

/// State store.
#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// Prepares the backend.
    async fn init(&self) -> Result<()>;
    /// Reads a key.
    async fn read(&self, key: &str) -> Result<Option<Record>>;
    /// Reads several keys.
    async fn read_many(&self, keys: &[String]) -> Result<Vec<Record>>;
    /// Writes a record.
    async fn write(&self, record: Record, opts: WriteOptions) -> Result<()>;
    /// Deletes a key.
    async fn delete(&self, key: &str) -> Result<()>;
    /// Lists keys.
    async fn list(&self, opts: ListOptions) -> Result<Vec<String>>;
    /// Driver name.
    fn string(&self) -> String;
}

/// In-memory store.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    records: std::sync::Arc<RwLock<BTreeMap<String, Record>>>,
}

impl MemoryStore {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

fn expired(record: &Record, now: i64) -> bool {
    record.expiry != 0 && record.expiry <= now
}

#[async_trait]
impl Store for MemoryStore {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    async fn read(&self, key: &str) -> Result<Option<Record>> {
        let now = crate::util::unix_seconds();
        let mut records = self.records.write();
        match records.get(key) {
            Some(record) if expired(record, now) => {
                records.remove(key);
                Ok(None)
            }
            Some(record) => Ok(Some(record.clone())),
            None => Ok(None),
        }
    }

    async fn read_many(&self, keys: &[String]) -> Result<Vec<Record>> {
        let mut records = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(record) = self.read(key).await? {
                records.push(record);
            }
        }
        Ok(records)
    }

    async fn write(&self, record: Record, opts: WriteOptions) -> Result<()> {
        let mut record = record;
        if opts.ttl > 0 {
            record.expiry = crate::util::unix_seconds() + i64::try_from(opts.ttl).unwrap_or(0);
        }
        self.records.write().insert(record.key.clone(), record);
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.records.write().remove(key);
        Ok(())
    }

    async fn list(&self, opts: ListOptions) -> Result<Vec<String>> {
        let now = crate::util::unix_seconds();
        let mut keys: Vec<String> = self
            .records
            .read()
            .values()
            .filter(|record| !expired(record, now))
            .map(|record| record.key.clone())
            .filter(|key| key.starts_with(&opts.prefix) && key.ends_with(&opts.suffix))
            .collect();
        keys.sort_by(|a, b| a.cmp(b).then(Ordering::Equal));
        let skip = opts.offset;
        let take = if opts.limit == 0 {
            usize::MAX
        } else {
            opts.limit
        };
        Ok(keys.into_iter().skip(skip).take(take).collect())
    }

    fn string(&self) -> String {
        "memory".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn writes_reads_and_lists() {
        let store = MemoryStore::new();
        for key in ["a/1", "a/2", "b/1"] {
            store
                .write(
                    Record {
                        key: key.to_owned(),
                        value: b"v".to_vec(),
                        expiry: 0,
                    },
                    WriteOptions::default(),
                )
                .await
                .expect("write");
        }

        assert!(store.read("a/1").await.expect("read").is_some());
        let keys = store
            .list(ListOptions {
                prefix: "a/".to_owned(),
                ..ListOptions::default()
            })
            .await
            .expect("list");
        assert_eq!(keys, vec!["a/1".to_owned(), "a/2".to_owned()]);
    }

    #[tokio::test]
    async fn honours_ttl() {
        let store = MemoryStore::new();
        store
            .write(
                Record {
                    key: "k".to_owned(),
                    value: Vec::new(),
                    expiry: 0,
                },
                WriteOptions { ttl: 1 },
            )
            .await
            .expect("write");
        let record = store.read("k").await.expect("read").expect("present");
        assert!(record.expiry > 0);
    }

    #[tokio::test]
    async fn deletes() {
        let store = MemoryStore::new();
        store
            .write(
                Record {
                    key: "k".to_owned(),
                    value: Vec::new(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write");
        store.delete("k").await.expect("delete");
        assert!(store.read("k").await.expect("read").is_none());
    }
}
