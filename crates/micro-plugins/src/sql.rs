//! SQL store driver for Postgres, MySQL, and SQLite.
//!
//! Values are base64-encoded text so one table definition works across all three
//! backends.

use std::sync::{Arc, Once};

use async_trait::async_trait;
use base64::Engine as _;
use micro_core::{
    errors::{Error, Result},
    store::{ListOptions, Record, Store, WriteOptions},
};
use sqlx::{AnyPool, Row as _, any::AnyPoolOptions};
use tokio::sync::Mutex;

static INSTALL_DRIVERS: Once = Once::new();

/// SQL-backed store.
pub struct SqlStore {
    url: String,
    pool: Mutex<Option<AnyPool>>,
}

impl std::fmt::Debug for SqlStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlStore").field("url", &self.url).finish()
    }
}

impl SqlStore {
    /// Creates a store for a sqlx URL.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            pool: Mutex::new(None),
        }
    }

    async fn pool(&self) -> Result<AnyPool> {
        let mut pool = self.pool.lock().await;
        if let Some(pool) = pool.as_ref() {
            return Ok(pool.clone());
        }
        INSTALL_DRIVERS.call_once(sqlx::any::install_default_drivers);
        let max_connections = if self.url.starts_with("sqlite:") {
            1
        } else {
            5
        };
        let connected = AnyPoolOptions::new()
            .max_connections(max_connections)
            .connect(&self.url)
            .await
            .map_err(|err| Error::service_unavailable("go.micro.store.sql", err.to_string()))?;
        *pool = Some(connected.clone());
        Ok(connected)
    }

    fn mysql(&self) -> bool {
        self.url.starts_with("mysql:")
    }

    fn postgres(&self) -> bool {
        self.url.starts_with("postgres:") || self.url.starts_with("postgresql:")
    }
}

#[async_trait]
impl Store for SqlStore {
    async fn init(&self) -> Result<()> {
        let pool = self.pool().await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS micro_store (\
             store_key VARCHAR(255) PRIMARY KEY, \
             value TEXT NOT NULL, \
             expiry BIGINT NOT NULL DEFAULT 0)",
        )
        .execute(&pool)
        .await
        .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        Ok(())
    }

    async fn read(&self, key: &str) -> Result<Option<Record>> {
        let pool = self.pool().await?;
        let query = if self.postgres() {
            "SELECT value, expiry FROM micro_store WHERE store_key = $1"
        } else {
            "SELECT value, expiry FROM micro_store WHERE store_key = ?"
        };
        let row = sqlx::query(query)
            .bind(key)
            .fetch_optional(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        let Some(row) = row else {
            return Ok(None);
        };
        let value = if self.mysql() {
            let bytes: Vec<u8> = row.try_get("value").map_err(|err| {
                Error::internal_server_error("go.micro.store.sql", err.to_string())
            })?;
            String::from_utf8(bytes).map_err(|err| {
                Error::internal_server_error(
                    "go.micro.store.sql",
                    format!("invalid UTF-8 store value: {err}"),
                )
            })?
        } else {
            row.try_get("value").map_err(|err| {
                Error::internal_server_error("go.micro.store.sql", err.to_string())
            })?
        };
        let expiry: i64 = row
            .try_get("expiry")
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        if expiry != 0 && expiry <= micro_core::util::unix_seconds() {
            self.delete(key).await?;
            return Ok(None);
        }
        Ok(Some(Record {
            key: key.to_owned(),
            value: base64::engine::general_purpose::STANDARD
                .decode(value)
                .unwrap_or_default(),
            expiry,
        }))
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
        let pool = self.pool().await?;
        let expiry = if opts.ttl > 0 {
            micro_core::util::unix_seconds() + i64::try_from(opts.ttl).unwrap_or(0)
        } else {
            record.expiry
        };
        let value = base64::engine::general_purpose::STANDARD.encode(record.value);
        let query = if self.mysql() {
            "INSERT INTO micro_store (store_key, value, expiry) VALUES (?, ?, ?) \
             ON DUPLICATE KEY UPDATE value = VALUES(value), expiry = VALUES(expiry)"
        } else if self.postgres() {
            "INSERT INTO micro_store (store_key, value, expiry) VALUES ($1, $2, $3) \
             ON CONFLICT (store_key) DO UPDATE SET value = excluded.value, expiry = excluded.expiry"
        } else {
            "INSERT INTO micro_store (store_key, value, expiry) VALUES (?, ?, ?) \
             ON CONFLICT(store_key) DO UPDATE SET value = excluded.value, expiry = excluded.expiry"
        };
        sqlx::query(query)
            .bind(record.key)
            .bind(value)
            .bind(expiry)
            .execute(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let pool = self.pool().await?;
        let query = if self.postgres() {
            "DELETE FROM micro_store WHERE store_key = $1"
        } else {
            "DELETE FROM micro_store WHERE store_key = ?"
        };
        sqlx::query(query)
            .bind(key)
            .execute(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        Ok(())
    }

    async fn list(&self, opts: ListOptions) -> Result<Vec<String>> {
        let pool = self.pool().await?;
        let limit = if opts.limit == 0 {
            i64::MAX
        } else {
            i64::try_from(opts.limit).unwrap_or(i64::MAX)
        };
        let offset = i64::try_from(opts.offset).unwrap_or(0);
        let query = if self.postgres() {
            "SELECT store_key FROM micro_store WHERE store_key LIKE $1 AND store_key LIKE $2 \
             ORDER BY store_key LIMIT $3 OFFSET $4"
        } else {
            "SELECT store_key FROM micro_store WHERE store_key LIKE ? AND store_key LIKE ? \
             ORDER BY store_key LIMIT ? OFFSET ?"
        };
        let rows = sqlx::query(query)
            .bind(format!("{}%", opts.prefix))
            .bind(format!("%{}", opts.suffix))
            .bind(limit)
            .bind(offset)
            .fetch_all(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        let mut keys = Vec::with_capacity(rows.len());
        for row in rows {
            keys.push(row.try_get::<String, _>("store_key").map_err(|err| {
                Error::internal_server_error("go.micro.store.sql", err.to_string())
            })?);
        }
        Ok(keys)
    }

    fn string(&self) -> String {
        "sql".to_owned()
    }
}

/// Creates a SQL store from a URL.
#[must_use]
pub fn store(url: impl Into<String>) -> Arc<dyn Store> {
    Arc::new(SqlStore::new(url))
}

/// Registers the SQL store driver with `micro_core::cmd`.
pub fn register() {
    let factory: micro_core::cmd::StoreFactory = Arc::new(|config: &micro_core::cmd::Config| {
        let url = config
            .store_address
            .first()
            .cloned()
            .unwrap_or_else(|| "sqlite::memory:".to_owned());
        Ok(Arc::new(SqlStore::new(url)) as Arc<dyn Store>)
    });
    for name in ["sql", "postgres", "mysql", "sqlite"] {
        micro_core::cmd::register_store(name, Arc::clone(&factory));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_roundtrip() {
        let store = SqlStore::new("sqlite::memory:");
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
        assert_eq!(
            store
                .read("a/1")
                .await
                .expect("read")
                .expect("record")
                .value,
            b"one"
        );
        assert_eq!(
            store
                .list(ListOptions {
                    prefix: "a/".to_owned(),
                    ..ListOptions::default()
                })
                .await
                .expect("list"),
            vec!["a/1".to_owned()]
        );
    }

    #[test]
    fn registers_driver_aliases() {
        register();
        for name in ["sql", "postgres", "mysql", "sqlite"] {
            let config = micro_core::cmd::Config {
                store: name.to_owned(),
                store_address: vec!["sqlite::memory:".to_owned()],
                ..micro_core::cmd::Config::default()
            };
            assert!(config.build_store().is_ok(), "missing store alias {name}");
        }
    }
}
