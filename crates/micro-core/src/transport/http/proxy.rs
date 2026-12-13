use std::net::IpAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::errors::{Error, Result};

use super::MAX_HEADER_LINE;
use super::stream::Stream;
use super::tls::host_part;

/// How outbound dials resolve an HTTP CONNECT proxy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) enum ProxyMode {
    /// Go's `http.ProxyFromEnvironment` rules (`HTTPS_PROXY`, `NO_PROXY`).
    #[default]
    Environment,
    /// A fixed proxy URL.
    Fixed(String),
    /// Never use a proxy.
    Disabled,
}

pub(super) struct ProxyTarget {
    pub(super) connect: String,
    pub(super) authorization: Option<String>,
}

pub(super) fn parse_proxy(raw: &str) -> Option<ProxyTarget> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let url = match url::Url::parse(raw) {
        Ok(url) if url.host_str().is_some() => url,
        _ => url::Url::parse(&format!("http://{raw}")).ok()?,
    };
    let host = url.host_str()?;
    let port = url.port_or_known_default().unwrap_or(80);
    let authorization = if url.username().is_empty() && url.password().is_none() {
        None
    } else {
        let mut credentials = url.username().to_owned();
        if let Some(password) = url.password() {
            credentials.push(':');
            credentials.push_str(password);
        }
        use base64::Engine as _;
        Some(format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(credentials)
        ))
    };
    Some(ProxyTarget {
        connect: format!("{host}:{port}"),
        authorization,
    })
}

pub(super) fn proxy_from_environment(address: &str) -> Option<ProxyTarget> {
    let host = host_part(address);
    if is_loopback_host(host) {
        return None;
    }
    if let Some(no_proxy) = environment("NO_PROXY", "no_proxy")
        && no_proxy_matches(host, address, &no_proxy)
    {
        return None;
    }
    parse_proxy(&environment("HTTPS_PROXY", "https_proxy")?)
}

fn environment(upper: &str, lower: &str) -> Option<String> {
    std::env::var(upper)
        .ok()
        .or_else(|| std::env::var(lower).ok())
}

pub(super) fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

pub(super) fn no_proxy_matches(host: &str, address: &str, list: &str) -> bool {
    let port = address
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok());
    list.split(',').map(str::trim).any(|entry| {
        if entry.is_empty() {
            return false;
        }
        if entry == "*" {
            return true;
        }
        if entry.contains('/') {
            return cidr_matches(host, entry);
        }
        let entry = entry.trim_start_matches('.');
        let (entry_host, entry_port) = match entry.rsplit_once(':') {
            Some((candidate, port_text)) if !candidate.contains(':') => {
                match port_text.parse::<u16>() {
                    Ok(entry_port) => (candidate, Some(entry_port)),
                    Err(_) => (entry, None),
                }
            }
            _ => (entry, None),
        };
        if let Some(entry_port) = entry_port
            && port != Some(entry_port)
        {
            return false;
        }
        host_matches(host, entry_host)
    })
}

fn host_matches(host: &str, entry: &str) -> bool {
    host.eq_ignore_ascii_case(entry)
        || host
            .to_ascii_lowercase()
            .ends_with(&format!(".{}", entry.to_ascii_lowercase()))
}

/// Matches `NO_PROXY` CIDR entries such as `10.0.0.0/8`.
fn cidr_matches(host: &str, entry: &str) -> bool {
    let Some((network, prefix)) = entry.split_once('/') else {
        return false;
    };
    let (Ok(network), Ok(prefix), Ok(host)) = (
        network.parse::<IpAddr>(),
        prefix.parse::<u8>(),
        host.parse::<IpAddr>(),
    ) else {
        return false;
    };
    match (host, network) {
        (IpAddr::V4(host), IpAddr::V4(network)) if prefix <= 32 => {
            let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
            (u32::from(host) & mask) == (u32::from(network) & mask)
        }
        (IpAddr::V6(host), IpAddr::V6(network)) if prefix <= 128 => {
            let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
            (u128::from(host) & mask) == (u128::from(network) & mask)
        }
        _ => false,
    }
}

pub(super) async fn proxy_connect(
    mut stream: Stream,
    target: &str,
    proxy: &ProxyTarget,
) -> Result<Stream> {
    let mut request =
        format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nUser-Agent: micro/latest\r\n");
    if let Some(authorization) = &proxy.authorization {
        request.push_str(&format!("Proxy-Authorization: {authorization}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await?;

    let mut response = Vec::new();
    let mut byte = [0_u8; 1];
    while !response.ends_with(b"\r\n\r\n") {
        let read = stream.read(&mut byte).await?;
        if read == 0 {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                format!("proxy closed during CONNECT {target}"),
            ));
        }
        response.push(byte[0]);
        if response.len() > MAX_HEADER_LINE {
            return Err(Error::service_unavailable(
                "go.micro.transport.http",
                "proxy CONNECT response is too large",
            ));
        }
    }
    let response = String::from_utf8_lossy(&response);
    if !response.starts_with("HTTP/1.1 200") && !response.starts_with("HTTP/1.0 200") {
        return Err(Error::service_unavailable(
            "go.micro.transport.http",
            format!(
                "proxy CONNECT {target} failed: {}",
                response.lines().next().unwrap_or_default()
            ),
        ));
    }
    Ok(stream)
}
