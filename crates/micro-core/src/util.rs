//! Small helpers shared across modules.

use std::{
    net::{IpAddr, UdpSocket},
    time::Duration,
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
