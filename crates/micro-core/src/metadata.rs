//! Request metadata: the `map[string]string` that travels with every request.
//!
//! Keys are canonicalised the same way Go's `http.CanonicalHeaderKey` does, so
//! `micro-id`, `Micro-Id` and `MICRO-ID` are the same key on both sides of the
//! wire.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Canonicalises a metadata key: `content-type` -> `Content-Type`.
///
/// Mirrors Go's `http.CanonicalHeaderKey`: upper-cases the first letter of each
/// dash-separated token, leaves the rest untouched.
#[must_use]
pub fn canonical_key(key: &str) -> String {
    if key.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(key.len());
    let mut upper_next = true;
    for ch in key.chars() {
        if ch == '-' || ch == '_' {
            out.push('-');
            upper_next = true;
            continue;
        }
        if upper_next {
            out.extend(ch.to_uppercase());
            upper_next = false;
        } else {
            out.extend(ch.to_lowercase());
        }
    }
    out
}

/// Reads a value from an optional canonicalised header map.
pub(crate) fn get_header<'a>(
    headers: Option<&'a BTreeMap<String, String>>,
    key: &str,
) -> Option<&'a str> {
    let canonical = canonical_key(key);
    headers.and_then(|headers| headers.get(&canonical).map(String::as_str))
}

/// Inserts a value into a canonicalised header map.
pub(crate) fn set_header(
    headers: &mut BTreeMap<String, String>,
    key: impl AsRef<str>,
    value: impl Into<String>,
) {
    headers.insert(canonical_key(key.as_ref()), value.into());
}

/// Case-canonical, ordered string map.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Metadata(BTreeMap<String, String>);

impl Metadata {
    /// Creates an empty map.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the map is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Reads a value, canonicalising the key.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(&canonical_key(key)).map(String::as_str)
    }

    /// Inserts or replaces a value, returning the previous one.
    pub fn set(&mut self, key: impl AsRef<str>, value: impl Into<String>) -> Option<String> {
        self.0.insert(canonical_key(key.as_ref()), value.into())
    }

    /// Removes a value.
    pub fn remove(&mut self, key: &str) -> Option<String> {
        self.0.remove(&canonical_key(key))
    }

    /// Iterates over canonical key/value pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Extends this map with another, replacing duplicates.
    pub fn merge(&mut self, other: &Self) {
        for (k, v) in &other.0 {
            self.0.insert(k.clone(), v.clone());
        }
    }

    /// Clones into a plain `BTreeMap` with canonical keys.
    #[must_use]
    pub fn to_map(&self) -> BTreeMap<String, String> {
        self.0.clone()
    }

    /// Builds from any iterator of key/value pairs.
    pub fn from_pairs<I, K, V>(pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let mut md = Self::new();
        for (k, v) in pairs {
            md.set(k, v);
        }
        md
    }

    /// Builds from a map that already uses canonical keys.
    #[must_use]
    pub fn from_map(map: BTreeMap<String, String>) -> Self {
        Self(
            map.into_iter()
                .map(|(k, v)| (canonical_key(&k), v))
                .collect(),
        )
    }
}

impl FromIterator<(String, String)> for Metadata {
    fn from_iter<T: IntoIterator<Item = (String, String)>>(iter: T) -> Self {
        Self(
            iter.into_iter()
                .map(|(k, v)| (canonical_key(&k), v))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalises_like_go() {
        assert_eq!(canonical_key("micro-id"), "Micro-Id");
        assert_eq!(canonical_key("Content-Type"), "Content-Type");
        assert_eq!(canonical_key("MICRO-ID"), "Micro-Id");
        assert_eq!(canonical_key("x_trace_id"), "X-Trace-Id");
    }

    #[test]
    fn set_get_are_case_insensitive() {
        let mut md = Metadata::new();
        md.set("micro-id", "abc");
        assert_eq!(md.get("Micro-Id"), Some("abc"));
        assert_eq!(md.get("MICRO-ID"), Some("abc"));
    }

    #[test]
    fn header_helpers_canonicalise_like_metadata() {
        let mut headers = BTreeMap::new();
        set_header(&mut headers, "micro-id", "abc");
        assert_eq!(get_header(Some(&headers), "MICRO-ID"), Some("abc"));
        assert_eq!(get_header(None, "Micro-Id"), None);

        set_header(&mut headers, "MICRO-ID", "def");
        assert_eq!(get_header(Some(&headers), "micro-id"), Some("def"));
    }

    #[test]
    fn json_is_flat_object() {
        let mut md = Metadata::new();
        md.set("Micro-Id", "1");
        assert_eq!(
            serde_json::to_string(&md).unwrap_or_default(),
            r#"{"Micro-Id":"1"}"#
        );
    }
}
