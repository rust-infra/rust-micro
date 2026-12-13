//! Dynamic configuration.
//!
//! Sources are merged in order (later wins): file, environment, flags, memory.
//! Values are addressed with dotted paths (`server.address`), matching
//! `go-micro.dev/v5/config`.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use notify::Watcher as _;

use crate::errors::{Error, Result};

/// A flat configuration map.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    values: BTreeMap<String, String>,
}

/// One configuration source, applied in declaration order.
#[derive(Clone, Debug)]
pub enum Source {
    /// A JSON file loaded with [`Config::from_file`].
    File(PathBuf),
    /// Environment variables with a prefix, loaded with
    /// [`Config::from_env_with_prefix`].
    Env {
        /// Environment variable prefix, e.g. `MICRO_`.
        prefix: String,
    },
    /// `--flag=value` / `--flag value` arguments.
    Args(Vec<String>),
    /// An in-memory configuration layer.
    Memory(Config),
}

impl Config {
    /// Empty configuration.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Reads every variable with `prefix` (e.g. `MICRO_`), lower-casing the rest
    /// and replacing `_` with `.` so `MICRO_SERVER_ADDRESS` becomes
    /// `server.address`.
    #[must_use]
    pub fn from_env_with_prefix(prefix: &str) -> Self {
        let mut config = Self::new();
        for (key, value) in std::env::vars() {
            if let Some(rest) = key.strip_prefix(prefix) {
                let path = rest.to_ascii_lowercase().replace('_', ".");
                config.set(path, value);
            }
        }
        config
    }

    /// Parses `--flag=value` and `--flag value` arguments into dotted paths.
    ///
    /// # Errors
    /// Fails when a flag is missing its value.
    pub fn from_args(args: &[String]) -> Result<Self> {
        let mut config = Self::new();
        let mut index = 0;
        while index < args.len() {
            let argument = &args[index];
            let Some(flag) = argument.strip_prefix("--") else {
                index += 1;
                continue;
            };
            let (key, value) = if let Some((key, value)) = flag.split_once('=') {
                (key, value.to_owned())
            } else {
                let Some(value) = args.get(index + 1) else {
                    return Err(Error::bad_request(
                        "go.micro.config",
                        format!("flag {argument} has no value"),
                    ));
                };
                if value.starts_with("--") {
                    return Err(Error::bad_request(
                        "go.micro.config",
                        format!("flag {argument} has no value"),
                    ));
                }
                index += 1;
                (flag, value.clone())
            };
            if key.is_empty() {
                return Err(Error::bad_request(
                    "go.micro.config",
                    format!("invalid flag {argument}"),
                ));
            }
            config.set(key.to_ascii_lowercase().replace(['-', '_'], "."), value);
            index += 1;
        }
        Ok(config)
    }

    /// Builds an in-memory layer from key/value pairs.
    pub fn from_memory<I, K, V>(pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut config = Self::new();
        for (key, value) in pairs {
            config.set(key, value);
        }
        config
    }

    /// Loads and merges sources in order; later sources win.
    ///
    /// # Errors
    /// Propagates file, argument, and parsing failures.
    pub fn from_sources<I>(sources: I) -> Result<Self>
    where
        I: IntoIterator<Item = Source>,
    {
        let mut config = Self::new();
        for source in sources {
            let layer = match source {
                Source::File(path) => Self::from_file(path)?,
                Source::Env { prefix } => Self::from_env_with_prefix(&prefix),
                Source::Args(args) => Self::from_args(&args)?,
                Source::Memory(layer) => layer,
            };
            config.merge(&layer);
        }
        Ok(config)
    }

    /// Loads a JSON object, flattening nested objects into dotted paths.
    ///
    /// # Errors
    /// Fails when the file cannot be read or is not a JSON object.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path).map_err(|err| {
            Error::bad_request("go.micro.config", format!("read {}: {err}", path.display()))
        })?;
        let value: serde_json::Value = serde_json::from_str(&raw).map_err(|err| {
            Error::bad_request(
                "go.micro.config",
                format!("parse {}: {err}", path.display()),
            )
        })?;
        let mut config = Self::new();
        flatten(&mut config, "", &value);
        Ok(config)
    }

    /// Merges another configuration over this one.
    pub fn merge(&mut self, other: &Self) {
        for (key, value) in &other.values {
            self.values.insert(key.clone(), value.clone());
        }
    }

    /// Reads a value.
    #[must_use]
    pub fn get(&self, path: &str) -> Option<&str> {
        self.values.get(path).map(String::as_str)
    }

    /// Writes a value.
    pub fn set(&mut self, path: impl Into<String>, value: impl Into<String>) {
        self.values.insert(path.into(), value.into());
    }

    /// Removes a value.
    pub fn remove(&mut self, path: &str) -> Option<String> {
        self.values.remove(path)
    }

    /// All paths.
    #[must_use]
    pub fn keys(&self) -> Vec<&str> {
        self.values.keys().map(String::as_str).collect()
    }

    /// Number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the configuration is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// A live view of a JSON configuration file.
///
/// The initial value is loaded synchronously; later changes are delivered on
/// [`FileWatcher::receiver`]. The watcher owns its OS thread and must be stopped
/// (or dropped) to release the file watch.
pub struct FileWatcher {
    receiver: tokio::sync::watch::Receiver<Config>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl std::fmt::Debug for FileWatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileWatcher").finish_non_exhaustive()
    }
}

impl FileWatcher {
    /// Watches `path`, starting from its current contents.
    ///
    /// # Errors
    /// Fails when the initial file cannot be loaded or the platform watcher
    /// cannot be created.
    pub fn watch(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let initial = Config::from_file(&path)?;
        let (config_tx, config_rx) = tokio::sync::watch::channel(initial);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_by_thread = Arc::clone(&stop);
        let watch_path = path.clone();
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let mut watcher = notify::recommended_watcher(move |event| {
            let _ = event_tx.send(event);
        })
        .map_err(|err| {
            Error::internal_server_error(
                "go.micro.config",
                format!("create watcher for {}: {err}", path.display()),
            )
        })?;
        watcher
            .watch(&path, notify::RecursiveMode::NonRecursive)
            .map_err(|err| {
                Error::internal_server_error(
                    "go.micro.config",
                    format!("watch {}: {err}", path.display()),
                )
            })?;

        let thread = std::thread::spawn(move || {
            let _watcher = watcher;
            while !stop_by_thread.load(Ordering::Relaxed) {
                match event_rx.recv_timeout(Duration::from_millis(200)) {
                    Ok(Ok(event))
                        if event.kind.is_modify()
                            || event.kind.is_create()
                            || event.kind.is_remove() =>
                    {
                        match Config::from_file(&watch_path) {
                            Ok(config) => {
                                let _ = config_tx.send(config);
                            }
                            Err(err) => {
                                tracing::warn!(
                                    path = %watch_path.display(),
                                    error = %err,
                                    "config reload failed"
                                );
                            }
                        }
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => {
                        tracing::warn!(error = %err, "config watcher error");
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        });

        Ok(Self {
            receiver: config_rx,
            stop,
            thread: Some(thread),
        })
    }

    /// A receiver for the latest configuration.
    #[must_use]
    pub fn receiver(&self) -> tokio::sync::watch::Receiver<Config> {
        self.receiver.clone()
    }

    /// Current configuration.
    #[must_use]
    pub fn current(&self) -> Config {
        self.receiver.borrow().clone()
    }

    /// Stops the watcher and joins its thread.
    ///
    /// # Errors
    /// Fails when the watcher thread panicked.
    pub async fn stop(&mut self) -> Result<()> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            tokio::task::spawn_blocking(move || thread.join())
                .await
                .map_err(|err| {
                    Error::internal_server_error("go.micro.config", format!("join watcher: {err}"))
                })?
                .map_err(|_| {
                    Error::internal_server_error("go.micro.config", "config watcher panicked")
                })?;
        }
        Ok(())
    }
}

impl Drop for FileWatcher {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn flatten(config: &mut Config, prefix: &str, value: &serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten(config, &path, child);
            }
        }
        serde_json::Value::String(text) => config.set(prefix, text.clone()),
        other => config.set(prefix, other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flattens_nested_json() {
        let dir = std::env::temp_dir().join("rust-micro-config-test");
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("config.json");
        std::fs::write(&path, r#"{"server":{"address":":9000"},"name":"greeter"}"#).expect("write");

        let config = Config::from_file(&path).expect("load");
        assert_eq!(config.get("server.address"), Some(":9000"));
        assert_eq!(config.get("name"), Some("greeter"));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn merge_prefers_later_values() {
        let mut base = Config::new();
        base.set("a", "1");
        let mut overlay = Config::new();
        overlay.set("a", "2");
        base.merge(&overlay);
        assert_eq!(base.get("a"), Some("2"));
    }

    #[test]
    fn merges_memory_and_flag_sources() -> Result<()> {
        let memory = Config::from_memory([("server.address", ":9000"), ("name", "memory")]);
        let args = vec![
            "--server-address=:9100".to_owned(),
            "--mode".to_owned(),
            "prod".to_owned(),
        ];
        let config = Config::from_sources([Source::Memory(memory), Source::Args(args)])?;
        assert_eq!(config.get("server.address"), Some(":9100"));
        assert_eq!(config.get("name"), Some("memory"));
        assert_eq!(config.get("mode"), Some("prod"));
        Ok(())
    }

    #[test]
    fn flag_underscores_become_nested_paths() -> Result<()> {
        let config = Config::from_args(&["--server_address=:9200".to_owned()])?;
        assert_eq!(config.get("server.address"), Some(":9200"));
        Ok(())
    }

    #[tokio::test]
    async fn file_watcher_reloads_changes() {
        let dir = std::env::temp_dir().join(format!("rust-micro-watch-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("config.json");
        std::fs::write(&path, r#"{"name":"before"}"#).expect("write");

        let mut watcher = FileWatcher::watch(&path).expect("watch");
        let mut receiver = watcher.receiver();
        assert_eq!(watcher.current().get("name"), Some("before"));

        std::fs::write(&path, r#"{"name":"after"}"#).expect("write");
        let changed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                receiver.changed().await.expect("changed");
                if receiver.borrow().get("name") == Some("after") {
                    break;
                }
            }
        })
        .await;
        assert!(changed.is_ok());
        watcher.stop().await.expect("stop");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
