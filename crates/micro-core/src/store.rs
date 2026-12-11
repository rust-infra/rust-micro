//! Key-value state store.
//!
//! Mirrors `go-micro.dev/v5/store`: string keys, byte values, optional expiry,
//! prefix/suffix listing.

use std::{
    cmp::Ordering,
    collections::BTreeMap,
    path::{Path, PathBuf},
};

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

/// A JSON-file-backed store.
///
/// The file is rewritten atomically after every mutation. It is intended for
/// local development and small state; a database driver belongs in
/// `micro-plugins`.
#[derive(Clone, Debug)]
pub struct FileStore {
    path: PathBuf,
    records: std::sync::Arc<RwLock<BTreeMap<String, Record>>>,
}

impl FileStore {
    /// Opens (or creates) a store at `path`.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            records: std::sync::Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    /// Backing file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    async fn persist(&self) -> Result<()> {
        let snapshot = self.records.read().clone();
        let encoded = serde_json::to_vec_pretty(&snapshot).map_err(|err| {
            crate::errors::Error::internal_server_error(
                "go.micro.store.file",
                format!("encode {}: {err}", self.path.display()),
            )
        })?;
        if let Some(parent) = self.path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|err| {
                crate::errors::Error::internal_server_error(
                    "go.micro.store.file",
                    format!("create {}: {err}", parent.display()),
                )
            })?;
        }
        let temporary = self.path.with_extension("tmp");
        tokio::fs::write(&temporary, encoded)
            .await
            .map_err(|err| file_error("write", &temporary, err))?;
        tokio::fs::rename(&temporary, &self.path)
            .await
            .map_err(|err| file_error("replace", &self.path, err))?;
        Ok(())
    }
}

fn file_error(action: &str, path: &Path, error: std::io::Error) -> crate::errors::Error {
    crate::errors::Error::internal_server_error(
        "go.micro.store.file",
        format!("{action} {}: {error}", path.display()),
    )
}

#[async_trait]
impl Store for FileStore {
    async fn init(&self) -> Result<()> {
        let raw = match tokio::fs::read(&self.path).await {
            Ok(raw) => raw,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return self.persist().await;
            }
            Err(err) => return Err(file_error("read", &self.path, err)),
        };
        let records: BTreeMap<String, Record> = serde_json::from_slice(&raw).map_err(|err| {
            crate::errors::Error::bad_request(
                "go.micro.store.file",
                format!("decode {}: {err}", self.path.display()),
            )
        })?;
        *self.records.write() = records;
        Ok(())
    }

    async fn read(&self, key: &str) -> Result<Option<Record>> {
        let now = crate::util::unix_seconds();
        enum State {
            Found(Record),
            Expired,
            Missing,
        }
        let state = {
            let mut records = self.records.write();
            match records.get(key) {
                Some(record) if expired(record, now) => {
                    records.remove(key);
                    State::Expired
                }
                Some(record) => State::Found(record.clone()),
                None => State::Missing,
            }
        };
        match state {
            State::Found(record) => Ok(Some(record)),
            State::Expired => {
                self.persist().await?;
                Ok(None)
            }
            State::Missing => Ok(None),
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
        self.persist().await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.records.write().remove(key);
        self.persist().await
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
        "file".to_owned()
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

    #[tokio::test]
    async fn file_store_persists_across_instances() {
        let path =
            std::env::temp_dir().join(format!("rust-micro-store-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let store = FileStore::new(&path);
        store.init().await.expect("init");
        store
            .write(
                Record {
                    key: "a/1".to_owned(),
                    value: b"one".to_vec(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write");

        let reopened = FileStore::new(&path);
        reopened.init().await.expect("reopen");
        assert_eq!(
            reopened
                .read("a/1")
                .await
                .expect("read")
                .expect("record")
                .value,
            b"one"
        );
        reopened.delete("a/1").await.expect("delete");
        assert!(reopened.read("a/1").await.expect("read").is_none());
        let _ = std::fs::remove_file(&path);
    }
}
