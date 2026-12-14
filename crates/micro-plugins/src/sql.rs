//! SQL store driver for Postgres, MySQL, and SQLite.
//!
//! The default database/schema and table names are Go Micro's `micro`/`micro`.
//! Identifiers are restricted to ASCII letters, digits, and underscores so they
//! can be quoted safely; values are stored as native binary columns.

use std::sync::{
    Arc, Once,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use micro_core::{
    errors::{Error, Result},
    store::{ListOptions, Record, Store, WriteOptions},
};
use sqlx::{AnyPool, Row as _, any::AnyPoolOptions};
use tokio::sync::Mutex;

static INSTALL_DRIVERS: Once = Once::new();

const DEFAULT_DATABASE: &str = "micro";
const DEFAULT_TABLE: &str = "micro";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Postgres,
    MySql,
    Sqlite,
}

/// SQL-backed store.
pub struct SqlStore {
    url: String,
    database: String,
    table: String,
    pool: Mutex<Option<AnyPool>>,
    initialized: AtomicBool,
}

impl std::fmt::Debug for SqlStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlStore")
            .field("url", &self.url)
            .field("database", &self.database)
            .field("table", &self.table)
            .finish()
    }
}

impl SqlStore {
    /// Creates a store for a sqlx URL.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            database: DEFAULT_DATABASE.to_owned(),
            table: DEFAULT_TABLE.to_owned(),
            pool: Mutex::new(None),
            initialized: AtomicBool::new(false),
        }
    }

    /// Sets the database (Postgres schema) option.
    #[must_use]
    pub fn with_database(mut self, database: impl Into<String>) -> Self {
        self.database = database.into();
        self
    }

    /// Sets the table option.
    #[must_use]
    pub fn with_table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Configured database/schema name.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Configured table name.
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }

    fn backend(&self) -> Backend {
        if self.url.starts_with("mysql:") {
            Backend::MySql
        } else if self.url.starts_with("postgres:") || self.url.starts_with("postgresql:") {
            Backend::Postgres
        } else {
            Backend::Sqlite
        }
    }

    fn identifier(&self, name: &str, value: &str) -> Result<String> {
        if value.is_empty()
            || !value
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
        {
            return Err(Error::bad_request(
                "go.micro.store.sql",
                format!("invalid {name} {value:?}; use letters, digits, or underscores"),
            ));
        }
        Ok(value.to_owned())
    }

    fn quote(&self, identifier: &str) -> String {
        match self.backend() {
            Backend::MySql => format!("`{identifier}`"),
            Backend::Postgres | Backend::Sqlite => format!("\"{identifier}\""),
        }
    }

    fn qualified_table(&self) -> Result<String> {
        let database = self.identifier("store_database", &self.database)?;
        let table = self.identifier("store_table", &self.table)?;
        Ok(match self.backend() {
            Backend::Postgres => format!("\"{database}\".\"{table}\""),
            Backend::MySql => format!("`{database}`.`{table}`"),
            Backend::Sqlite => format!("\"{table}\""),
        })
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
        if self.initialized.load(Ordering::Acquire) {
            self.create_schema(&connected).await?;
        }
        *pool = Some(connected.clone());
        Ok(connected)
    }

    async fn execute(&self, pool: &AnyPool, query: &str) -> Result<()> {
        sqlx::query(query)
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))
    }

    async fn create_schema(&self, pool: &AnyPool) -> Result<()> {
        let database = self.identifier("store_database", &self.database)?;
        let table = self.identifier("store_table", &self.table)?;
        match self.backend() {
            Backend::Postgres => {
                self.execute(pool, &format!("CREATE SCHEMA IF NOT EXISTS \"{database}\""))
                    .await?;
                self.execute(
                    pool,
                    &format!(
                        "CREATE TABLE IF NOT EXISTS \"{database}\".\"{table}\" (\
                         \"key\" TEXT PRIMARY KEY, \
                         \"value\" BYTEA, \
                         \"expiry\" BIGINT NOT NULL DEFAULT 0)"
                    ),
                )
                .await?;
            }
            Backend::MySql => {
                self.execute(pool, &format!("CREATE DATABASE IF NOT EXISTS `{database}`"))
                    .await?;
                self.execute(
                    pool,
                    &format!(
                        "CREATE TABLE IF NOT EXISTS `{database}`.`{table}` (\
                         `key` VARCHAR(255) PRIMARY KEY, \
                         `value` BLOB, \
                         `expiry` BIGINT NOT NULL DEFAULT 0)"
                    ),
                )
                .await?;
            }
            Backend::Sqlite => {
                self.execute(
                    pool,
                    &format!(
                        "CREATE TABLE IF NOT EXISTS \"{table}\" (\
                         \"key\" VARCHAR(255) PRIMARY KEY, \
                         \"value\" BLOB, \
                         \"expiry\" BIGINT NOT NULL DEFAULT 0)"
                    ),
                )
                .await?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Store for SqlStore {
    #[tracing::instrument(name = "store.init", skip(self), fields(micro.store = "sql"), err)]
    async fn init(&self) -> Result<()> {
        let pool = self.pool().await?;
        self.create_schema(&pool).await?;
        self.initialized.store(true, Ordering::Release);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        if let Some(pool) = self.pool.lock().await.take() {
            pool.close().await;
        }
        Ok(())
    }

    #[tracing::instrument(name = "store.read", skip(self, key), fields(micro.store = "sql"), err)]
    async fn read(&self, key: &str) -> Result<Option<Record>> {
        let pool = self.pool().await?;
        let table = self.qualified_table()?;
        let key_column = self.quote("key");
        let value_column = self.quote("value");
        let expiry_column = self.quote("expiry");
        let placeholder = match self.backend() {
            Backend::Postgres => "$1",
            Backend::MySql | Backend::Sqlite => "?",
        };
        let query = format!(
            "SELECT {value_column}, {expiry_column} FROM {table} \
             WHERE {key_column} = {placeholder}"
        );
        let row = sqlx::query(&query)
            .bind(key)
            .fetch_optional(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        let Some(row) = row else {
            return Ok(None);
        };
        let value: Vec<u8> = row
            .try_get("value")
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        let expiry: i64 = row
            .try_get("expiry")
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        if expiry != 0 && expiry <= micro_core::util::unix_seconds() {
            self.delete(key).await?;
            return Ok(None);
        }
        Ok(Some(Record {
            key: key.to_owned(),
            value,
            expiry,
        }))
    }

    #[tracing::instrument(name = "store.read_many", skip(self, keys), fields(micro.store = "sql"), err)]
    async fn read_many(&self, keys: &[String]) -> Result<Vec<Record>> {
        let mut records = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(record) = self.read(key).await? {
                records.push(record);
            }
        }
        Ok(records)
    }

    #[tracing::instrument(name = "store.write", skip(self, record, opts), fields(micro.store = "sql"), err)]
    async fn write(&self, record: Record, opts: WriteOptions) -> Result<()> {
        let pool = self.pool().await?;
        let expiry = if opts.ttl > 0 {
            micro_core::util::unix_seconds() + i64::try_from(opts.ttl).unwrap_or(0)
        } else {
            record.expiry
        };
        let table = self.qualified_table()?;
        let key_column = self.quote("key");
        let value_column = self.quote("value");
        let expiry_column = self.quote("expiry");
        let query = match self.backend() {
            Backend::MySql => format!(
                "INSERT INTO {table} ({key_column}, {value_column}, {expiry_column}) \
                 VALUES (?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                 {value_column} = VALUES({value_column}), \
                 {expiry_column} = VALUES({expiry_column})"
            ),
            Backend::Postgres => format!(
                "INSERT INTO {table} ({key_column}, {value_column}, {expiry_column}) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT ({key_column}) DO UPDATE SET \
                 {value_column} = excluded.{value_column}, \
                 {expiry_column} = excluded.{expiry_column}"
            ),
            Backend::Sqlite => format!(
                "INSERT INTO {table} ({key_column}, {value_column}, {expiry_column}) \
                 VALUES (?, ?, ?) \
                 ON CONFLICT({key_column}) DO UPDATE SET \
                 {value_column} = excluded.{value_column}, \
                 {expiry_column} = excluded.{expiry_column}"
            ),
        };
        sqlx::query(&query)
            .bind(record.key)
            .bind(record.value)
            .bind(expiry)
            .execute(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        Ok(())
    }

    #[tracing::instrument(name = "store.delete", skip(self, key), fields(micro.store = "sql"), err)]
    async fn delete(&self, key: &str) -> Result<()> {
        let pool = self.pool().await?;
        let table = self.qualified_table()?;
        let key_column = self.quote("key");
        let placeholder = match self.backend() {
            Backend::Postgres => "$1",
            Backend::MySql | Backend::Sqlite => "?",
        };
        let query = format!("DELETE FROM {table} WHERE {key_column} = {placeholder}");
        sqlx::query(&query)
            .bind(key)
            .execute(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        Ok(())
    }

    #[tracing::instrument(name = "store.list", skip(self, opts), fields(micro.store = "sql"), err)]
    async fn list(&self, opts: ListOptions) -> Result<Vec<String>> {
        let pool = self.pool().await?;
        let now = micro_core::util::unix_seconds();
        let table = self.qualified_table()?;
        let key_column = self.quote("key");
        let expiry_column = self.quote("expiry");
        let placeholder = match self.backend() {
            Backend::Postgres => "$1",
            Backend::MySql | Backend::Sqlite => "?",
        };
        let query = format!(
            "SELECT {key_column}, {expiry_column} FROM {table} \
             WHERE {expiry_column} = 0 OR {expiry_column} > {placeholder} \
             ORDER BY {key_column}"
        );
        let rows = sqlx::query(&query)
            .bind(now)
            .fetch_all(&pool)
            .await
            .map_err(|err| Error::internal_server_error("go.micro.store.sql", err.to_string()))?;
        let mut keys = Vec::with_capacity(rows.len());
        for row in rows {
            let key = row.try_get::<String, _>("key").map_err(|err| {
                Error::internal_server_error("go.micro.store.sql", err.to_string())
            })?;
            let expiry: i64 = row.try_get("expiry").map_err(|err| {
                Error::internal_server_error("go.micro.store.sql", err.to_string())
            })?;
            if expiry != 0 && expiry <= now
                || !key.starts_with(&opts.prefix)
                || !key.ends_with(&opts.suffix)
            {
                continue;
            }
            keys.push(key);
        }
        let offset = opts.offset.min(keys.len());
        let limit = if opts.limit == 0 {
            keys.len()
        } else {
            offset.saturating_add(opts.limit).min(keys.len())
        };
        Ok(keys[offset..limit].to_vec())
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

/// Creates a SQL store with explicit database and table names.
#[must_use]
pub fn store_with_options(
    url: impl Into<String>,
    database: impl Into<String>,
    table: impl Into<String>,
) -> Arc<dyn Store> {
    Arc::new(SqlStore::new(url).with_database(database).with_table(table))
}

/// Registers the SQL store driver with `micro_core::cmd`.
pub fn register() {
    let factory: micro_core::cmd::StoreFactory = Arc::new(|config: &micro_core::cmd::Config| {
        let url = config
            .store_address
            .first()
            .cloned()
            .unwrap_or_else(|| "sqlite::memory:".to_owned());
        Ok(store_with_options(
            url,
            config.store_database.clone(),
            config.store_table.clone(),
        ))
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

    #[tokio::test]
    async fn close_is_idempotent_and_reopens_lazily() {
        let path = std::env::temp_dir().join(format!(
            "{}.sqlite",
            micro_core::util::unique_id("sql-store-close")
        ));
        let store = SqlStore::new(format!("sqlite://{}?mode=rwc", path.display()));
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
        store.close().await.expect("close");
        store.close().await.expect("close again");
        assert_eq!(
            store
                .read("a/1")
                .await
                .expect("read")
                .expect("record")
                .value,
            b"one"
        );
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn close_reopens_in_memory_store_with_schema() {
        let store = SqlStore::new("sqlite::memory:");
        store.init().await.expect("init");
        store
            .write(
                Record {
                    key: "a".to_owned(),
                    value: b"one".to_vec(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write");
        store.close().await.expect("close");
        assert!(store.read("a").await.expect("read").is_none());
        store
            .write(
                Record {
                    key: "b".to_owned(),
                    value: b"two".to_vec(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write after reopen");
        assert_eq!(
            store.read("b").await.expect("read").expect("record").value,
            b"two"
        );
    }

    #[tokio::test]
    async fn sqlite_list_uses_literal_prefix_suffix_and_omits_expired_records() {
        let store = SqlStore::new("sqlite::memory:");
        store.init().await.expect("init");
        for key in ["a%b-tail", "aXb-tail", "a%b-other"] {
            store
                .write(
                    Record {
                        key: key.to_owned(),
                        value: vec![1],
                        expiry: 0,
                    },
                    WriteOptions::default(),
                )
                .await
                .expect("write");
        }
        store
            .write(
                Record {
                    key: "a%b-expired".to_owned(),
                    value: vec![1],
                    expiry: micro_core::util::unix_seconds() - 1,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write expired");

        let keys = store
            .list(ListOptions {
                prefix: "a%".to_owned(),
                suffix: "-tail".to_owned(),
                ..ListOptions::default()
            })
            .await
            .expect("list");
        assert_eq!(keys, ["a%b-tail"]);
    }

    #[tokio::test]
    async fn sqlite_uses_configured_database_and_table_options() {
        let store = SqlStore::new("sqlite::memory:")
            .with_database("services")
            .with_table("records");
        assert_eq!(store.database(), "services");
        assert_eq!(store.table(), "records");
        assert_eq!(store.qualified_table().expect("table"), "\"records\"");
        store.init().await.expect("init");
        store
            .write(
                Record {
                    key: "plugin/custom".to_owned(),
                    value: b"value".to_vec(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write");
        assert_eq!(
            store
                .read("plugin/custom")
                .await
                .expect("read")
                .expect("record")
                .value,
            b"value"
        );
    }

    #[test]
    fn rejects_unsafe_store_identifiers() {
        let store = SqlStore::new("sqlite::memory:").with_table("records; DROP TABLE");
        let error = store.qualified_table().expect_err("invalid table");
        assert_eq!(error.code, 400);

        let store = SqlStore::new("sqlite::memory:").with_database("");
        let error = store.qualified_table().expect_err("empty database");
        assert_eq!(error.code, 400);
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
