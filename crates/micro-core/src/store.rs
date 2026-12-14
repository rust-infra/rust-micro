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

/// Options for [`Store::read_with`].
#[derive(Clone, Debug, Default)]
pub struct ReadOptions {
    /// Treat the key as a prefix and return every record below it.
    pub prefix: bool,
    /// Treat the key as a suffix and return every record ending with it.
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
    /// Releases backend resources.
    ///
    /// The default is a no-op for in-process stores. Implementations that own
    /// connection pools should close them here.
    ///
    /// # Errors
    /// Propagates backend close failures.
    async fn close(&self) -> Result<()> {
        Ok(())
    }
    /// Reads a key.
    async fn read(&self, key: &str) -> Result<Option<Record>>;
    /// Reads one record, or every matching record when `opts` selects a
    /// prefix or suffix.
    ///
    /// This mirrors Go's `Store.Read`: pagination (`limit`/`offset`) is applied
    /// to the full key list before prefix/suffix filtering. A `limit` of zero
    /// means no limit, and a missing exact key yields an empty vector.
    ///
    /// # Errors
    /// Propagates backend read and list failures.
    async fn read_with(&self, key: &str, opts: ReadOptions) -> Result<Vec<Record>> {
        if !opts.prefix && !opts.suffix {
            return Ok(self.read(key).await?.into_iter().collect());
        }
        let keys = self.list(ListOptions::default()).await?;
        let take = if opts.limit == 0 {
            usize::MAX
        } else {
            opts.limit
        };
        let matching: Vec<String> = keys
            .into_iter()
            .skip(opts.offset)
            .take(take)
            .filter(|candidate| {
                (!opts.prefix || candidate.starts_with(key))
                    && (!opts.suffix || candidate.ends_with(key))
            })
            .collect();
        self.read_many(&matching).await
    }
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

#[derive(Serialize, Deserialize)]
struct FileRecord {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Value", with = "crate::util::base64_bytes")]
    value: Vec<u8>,
    #[serde(rename = "Metadata", default)]
    _metadata: BTreeMap<String, serde_json::Value>,
    #[serde(rename = "ExpiresAt", with = "expires_at", default)]
    expires_at: Option<i64>,
}

impl FileRecord {
    fn from_record(record: &Record) -> Self {
        Self {
            key: record.key.clone(),
            value: record.value.clone(),
            _metadata: BTreeMap::new(),
            expires_at: (record.expiry != 0).then_some(record.expiry),
        }
    }

    fn into_record(self) -> Record {
        Record {
            key: self.key,
            value: self.value,
            expiry: self.expires_at.unwrap_or(0),
        }
    }
}

#[derive(Deserialize)]
struct LegacyFileRecord {
    #[serde(default)]
    key: String,
    #[serde(with = "crate::util::base64_bytes")]
    value: Vec<u8>,
    #[serde(default)]
    expiry: i64,
}

mod expires_at {
    use serde::{Deserialize, Deserializer, Serializer, de};

    const ZERO_TIME: &str = "0001-01-01T00:00:00Z";

    pub(super) fn serialize<S>(value: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let value = match value {
            Some(seconds) => crate::util::timestamp::format(*seconds),
            None => Ok(ZERO_TIME.to_owned()),
        };
        serializer.serialize_str(&value.map_err(serde::ser::Error::custom)?)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Text(String),
            Integer(i64),
            Null,
        }

        match Wire::deserialize(deserializer)? {
            Wire::Text(value) if value.starts_with("0001-01-01T00:00:00") => Ok(None),
            Wire::Text(value) => crate::util::timestamp::parse(&value)
                .map(Some)
                .map_err(de::Error::custom),
            Wire::Integer(value) => Ok((value != 0).then_some(value)),
            Wire::Null => Ok(None),
        }
    }
}

fn decode_records(raw: &[u8]) -> std::result::Result<BTreeMap<String, Record>, serde_json::Error> {
    if let Ok(records) = serde_json::from_slice::<Vec<FileRecord>>(raw) {
        return Ok(records
            .into_iter()
            .map(|record| (record.key.clone(), record.into_record()))
            .collect());
    }

    let legacy: BTreeMap<String, LegacyFileRecord> = serde_json::from_slice(raw)?;
    Ok(legacy
        .into_iter()
        .map(|(map_key, record)| {
            let key = if record.key.is_empty() {
                map_key
            } else {
                record.key
            };
            (
                key.clone(),
                Record {
                    key,
                    value: record.value,
                    expiry: record.expiry,
                },
            )
        })
        .collect())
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
        let snapshot: Vec<FileRecord> = self
            .records
            .read()
            .values()
            .map(FileRecord::from_record)
            .collect();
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
        let records = decode_records(&raw).map_err(|err| {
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
    async fn read_with_matches_go_prefix_and_suffix_reads() {
        let store = MemoryStore::new();
        for key in ["user/1", "user/2", "admin/1"] {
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

        let users = store
            .read_with(
                "user/",
                ReadOptions {
                    prefix: true,
                    ..ReadOptions::default()
                },
            )
            .await
            .expect("prefix read");
        assert_eq!(
            users
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            ["user/1", "user/2"]
        );

        let ones = store
            .read_with(
                "/1",
                ReadOptions {
                    suffix: true,
                    ..ReadOptions::default()
                },
            )
            .await
            .expect("suffix read");
        assert_eq!(
            ones.iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            ["admin/1", "user/1"]
        );

        let exact = store
            .read_with("user/1", ReadOptions::default())
            .await
            .expect("exact read");
        assert_eq!(exact.len(), 1);
        assert!(
            store
                .read_with("missing", ReadOptions::default())
                .await
                .expect("missing read")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn read_with_paginates_before_filtering_like_go() {
        let store = MemoryStore::new();
        for key in ["a", "b", "user/1"] {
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

        let records = store
            .read_with(
                "user/",
                ReadOptions {
                    prefix: true,
                    limit: 1,
                    offset: 2,
                    ..ReadOptions::default()
                },
            )
            .await
            .expect("paginated prefix read");
        assert_eq!(
            records
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            ["user/1"]
        );

        let skipped = store
            .read_with(
                "user/",
                ReadOptions {
                    prefix: true,
                    limit: 1,
                    offset: 1,
                    ..ReadOptions::default()
                },
            )
            .await
            .expect("filtered pagination");
        assert!(skipped.is_empty());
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

    #[tokio::test]
    async fn file_store_json_uses_go_record_names_and_encodings() {
        let path = std::env::temp_dir().join(format!(
            "{}.json",
            crate::util::unique_id("rust-micro-store-shape")
        ));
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

        let raw = tokio::fs::read_to_string(&path).await.expect("read file");
        let records: Vec<serde_json::Value> = serde_json::from_str(&raw).expect("decode");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["Key"], "a/1");
        assert_eq!(records[0]["Value"], "b25l");
        assert_eq!(records[0]["Metadata"], serde_json::json!({}));
        assert_eq!(records[0]["ExpiresAt"], "0001-01-01T00:00:00Z");
        assert!(records[0].get("key").is_none());
        assert!(records[0].get("value").is_none());

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn file_store_reads_legacy_lowercase_records() {
        let path = std::env::temp_dir().join(format!(
            "{}.json",
            crate::util::unique_id("rust-micro-store-legacy")
        ));
        tokio::fs::write(
            &path,
            r#"{"a/1":{"key":"a/1","value":[111,110,101],"expiry":0}}"#,
        )
        .await
        .expect("write legacy");

        let store = FileStore::new(&path);
        store.init().await.expect("init");
        assert_eq!(
            store
                .read("a/1")
                .await
                .expect("read")
                .expect("record")
                .value,
            b"one"
        );

        store
            .write(
                Record {
                    key: "a/2".to_owned(),
                    value: b"two".to_vec(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("rewrite");
        let raw = tokio::fs::read_to_string(&path).await.expect("read file");
        let records: Vec<serde_json::Value> = serde_json::from_str(&raw).expect("decode");
        assert_eq!(records[0]["Key"], "a/1");
        assert_eq!(records[1]["Key"], "a/2");

        let _ = tokio::fs::remove_file(&path).await;
    }
}
