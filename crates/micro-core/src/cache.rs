//! In-memory cache.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;

use crate::{
    errors::Result,
    store::{FileStore, Record, Store, WriteOptions},
};

/// Cache backend.
#[async_trait]
pub trait Cache: Send + Sync + 'static {
    /// Reads a value.
    async fn get(&self, key: &str) -> Result<Option<Bytes>>;
    /// Writes a value with a time to live; `Duration::ZERO` means no expiry.
    async fn set(&self, key: &str, value: Bytes, ttl: Duration) -> Result<()>;
    /// Deletes a key.
    async fn delete(&self, key: &str) -> Result<()>;
    /// Driver name.
    fn string(&self) -> String;
}

#[derive(Clone)]
struct Entry {
    value: Bytes,
    expires_at: Option<Instant>,
}

/// Process-local cache.
#[derive(Clone, Default)]
pub struct MemoryCache {
    entries: Arc<RwLock<BTreeMap<String, Entry>>>,
}

impl std::fmt::Debug for MemoryCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryCache").finish_non_exhaustive()
    }
}

impl MemoryCache {
    /// Creates a cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Cache for MemoryCache {
    async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        let mut entries = self.entries.write();
        match entries.get(key) {
            Some(entry) if entry.expires_at.is_some_and(|at| at <= Instant::now()) => {
                entries.remove(key);
                Ok(None)
            }
            Some(entry) => Ok(Some(entry.value.clone())),
            None => Ok(None),
        }
    }

    async fn set(&self, key: &str, value: Bytes, ttl: Duration) -> Result<()> {
        let expires_at = (!ttl.is_zero()).then(|| Instant::now() + ttl);
        self.entries
            .write()
            .insert(key.to_owned(), Entry { value, expires_at });
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.entries.write().remove(key);
        Ok(())
    }

    fn string(&self) -> String {
        "memory".to_owned()
    }
}

/// A file-backed cache using [`FileStore`].
#[derive(Clone, Debug)]
pub struct FileCache {
    store: FileStore,
}

impl FileCache {
    /// Opens (or creates) a cache at `path`.
    #[must_use]
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self {
            store: FileStore::new(path),
        }
    }

    /// Backing file.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        self.store.path()
    }

    /// Loads the backing file.
    ///
    /// # Errors
    /// Fails when the file cannot be read or decoded.
    pub async fn init(&self) -> Result<()> {
        self.store.init().await
    }
}

#[async_trait]
impl Cache for FileCache {
    async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        Ok(self
            .store
            .read(key)
            .await?
            .map(|record| Bytes::from(record.value)))
    }

    async fn set(&self, key: &str, value: Bytes, ttl: Duration) -> Result<()> {
        let ttl = ttl.as_secs() + u64::from(ttl.subsec_nanos() > 0);
        self.store
            .write(
                Record {
                    key: key.to_owned(),
                    value: value.to_vec(),
                    expiry: 0,
                },
                WriteOptions { ttl },
            )
            .await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.store.delete(key).await
    }

    fn string(&self) -> String {
        "file".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stores_and_expires() {
        let cache = MemoryCache::new();
        cache
            .set("k", Bytes::from_static(b"v"), Duration::from_millis(20))
            .await
            .expect("set");
        assert_eq!(
            cache.get("k").await.expect("get"),
            Some(Bytes::from_static(b"v"))
        );

        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(cache.get("k").await.expect("get"), None);
    }

    #[tokio::test]
    async fn file_cache_persists() {
        let path =
            std::env::temp_dir().join(format!("rust-micro-cache-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let cache = FileCache::new(&path);
        cache.init().await.expect("init");
        cache
            .set("k", Bytes::from_static(b"v"), Duration::from_secs(60))
            .await
            .expect("set");

        let reopened = FileCache::new(&path);
        reopened.init().await.expect("reopen");
        assert_eq!(
            reopened.get("k").await.expect("get"),
            Some(Bytes::from_static(b"v"))
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn file_cache_rounds_subsecond_ttls_up_instead_of_expiring_never() {
        let path = std::env::temp_dir().join(format!(
            "{}.json",
            crate::util::unique_id("rust-micro-cache-subsecond")
        ));
        let cache = FileCache::new(&path);
        cache.init().await.expect("init");
        cache
            .set("k", Bytes::from_static(b"v"), Duration::from_millis(500))
            .await
            .expect("set");

        let record = cache.store.read("k").await.expect("read").expect("record");
        assert!(record.expiry > crate::util::unix_seconds());
        let _ = std::fs::remove_file(&path);
    }
}
