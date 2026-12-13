//! Small helpers shared across modules.

use std::{
    net::{IpAddr, UdpSocket},
    time::Duration,
};

use base64::Engine as _;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{
    Deserialize, Deserializer, Serializer,
    de::{self, SeqAccess, Visitor},
    ser::Error as _,
};

/// Go's default retry delay: `attempts^e * 100ms`, capped at two minutes.
pub(crate) fn go_backoff(attempts: usize) -> Duration {
    if attempts > 13 {
        return Duration::from_secs(120);
    }
    let nanos = (attempts as f64).powf(std::f64::consts::E) as u64;
    Duration::from_millis(nanos.saturating_mul(100))
}

/// Generates a unique id with the given prefix, matching the shape Go Micro uses
/// for node ids and request ids (`prefix-uuid`).
#[must_use]
pub fn unique_id(prefix: &str) -> String {
    let id = uuid::Uuid::new_v4();
    if prefix.is_empty() {
        id.to_string()
    } else {
        format!("{prefix}-{id}")
    }
}

/// Best-effort local IP discovery without external crates.
///
/// Binds an unbound UDP socket and asks the kernel which source address it would
/// use. No packet is transmitted, so this works offline.
#[must_use]
pub fn local_ip() -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    // A connection on UDP only assigns the route; nothing leaves the machine.
    socket.connect("8.8.8.8:80").ok()?;
    socket.local_addr().ok().map(|addr| addr.ip())
}

/// Current Unix time in seconds.
#[must_use]
pub fn unix_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// Joins `host:port`, tolerating an address that is already a full socket addr.
#[must_use]
pub fn socket_addr(address: &str, default_port: u16) -> String {
    if address.contains(':') {
        address.to_owned()
    } else {
        format!("{address}:{default_port}")
    }
}

pub(crate) mod base64_bytes {
    use super::*;

    pub(crate) fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct BytesVisitor;

        impl<'de> Visitor<'de> for BytesVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a base64 string or byte sequence")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                base64::engine::general_purpose::STANDARD
                    .decode(value)
                    .map_err(E::custom)
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                self.visit_str(&value)
            }

            fn visit_bytes<E>(self, value: &[u8]) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(value.to_vec())
            }

            fn visit_byte_buf<E>(self, value: Vec<u8>) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(value)
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut bytes = Vec::with_capacity(sequence.size_hint().unwrap_or(0));
                while let Some(byte) = sequence.next_element::<u8>()? {
                    bytes.push(byte);
                }
                Ok(bytes)
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(Vec::new())
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(Vec::new())
            }
        }

        deserializer.deserialize_any(BytesVisitor)
    }
}

pub(crate) mod timestamp {
    use super::*;

    pub(crate) fn format(seconds: i64) -> Result<String, String> {
        let datetime = DateTime::<Utc>::from_timestamp(seconds, 0)
            .ok_or_else(|| format!("timestamp {seconds} is out of range"))?;
        Ok(datetime.to_rfc3339_opts(SecondsFormat::AutoSi, true))
    }

    pub(crate) fn parse(value: &str) -> Result<i64, String> {
        DateTime::parse_from_rfc3339(value)
            .map(|datetime| datetime.timestamp())
            .map_err(|err| format!("invalid RFC3339 timestamp {value}: {err}"))
    }

    pub(crate) fn serialize<S>(seconds: &i64, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format(*seconds).map_err(S::Error::custom)?)
    }

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<i64, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Text(String),
            Integer(i64),
        }

        match Wire::deserialize(deserializer)? {
            Wire::Text(value) => parse(&value).map_err(de::Error::custom),
            Wire::Integer(value) => Ok(value),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_ids_are_distinct_and_prefixed() {
        let a = unique_id("node");
        let b = unique_id("node");
        assert!(a.starts_with("node-"));
        assert_ne!(a, b);
    }

    #[test]
    fn socket_addr_appends_default_port() {
        assert_eq!(socket_addr("127.0.0.1", 8080), "127.0.0.1:8080");
        assert_eq!(socket_addr("127.0.0.1:9000", 8080), "127.0.0.1:9000");
    }
}
