//! Dynamic configuration.
//!
//! Sources are merged in order (later wins): file, environment, flags. Values
//! are addressed with dotted paths (`server.address`), matching
//! `go-micro.dev/v5/config`.

use std::{collections::BTreeMap, path::Path};

use crate::errors::{Error, Result};

/// A flat configuration map.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    values: BTreeMap<String, String>,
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
}
