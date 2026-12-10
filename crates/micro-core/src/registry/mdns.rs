//! mDNS (multicast DNS-SD) registry.
//!
//! Wire compatible with `go-micro.dev/v5/registry/mdns`: the service record is
//! JSON (`mdnsTxt`), deflated with zlib, hex encoded, and chunked into DNS TXT
//! strings of at most 255 bytes. Without that exact encoding, a Go service will
//! never see a Rust service even though both are on the same LAN.
//!
//! ```text
//! mdnsTxt{service,version,endpoints,metadata}
//!   -> JSON -> zlib -> lowercase hex -> TXT chunks (<=255 bytes)
//! ```

use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, OnceLock},
    time::Duration,
};

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use tokio::{net::UdpSocket, sync::mpsc};

use super::{
    Endpoint, Event, EventType, Node, RegisterOptions, Registry, Service, WatchOptions, Watcher,
    dns::{self, RData, Record, TYPE_PTR, TYPE_SRV, TYPE_TXT},
};
use crate::errors::{Error, Result};

/// Multicast group for mDNS.
const MDNS_GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
/// mDNS port.
const MDNS_PORT: u16 = 5353;
/// Maximum TXT chunk, minus the length prefix.
const TXT_CHUNK: usize = 255;

/// The JSON payload Go Micro stores in TXT records.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct MdnsTxt {
    service: String,
    version: String,
    #[serde(default)]
    endpoints: Vec<Endpoint>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
}

/// Compresses `mdnsTxt` into hex TXT chunks.
///
/// # Errors
/// Fails when serialisation or compression fails.
fn txt_chunks(service: &Service) -> Result<Vec<Vec<u8>>> {
    let txt = MdnsTxt {
        service: service.name.clone(),
        version: service.version.clone(),
        endpoints: service.endpoints.clone(),
        metadata: service.metadata.clone(),
    };
    let json = serde_json::to_vec(&txt)
        .map_err(|err| Error::internal_server_error("go.micro.registry.mdns", err.to_string()))?;

    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(&json)
        .map_err(|err| Error::internal_server_error("go.micro.registry.mdns", err.to_string()))?;
    let compressed = encoder
        .finish()
        .map_err(|err| Error::internal_server_error("go.micro.registry.mdns", err.to_string()))?;

    let hexed = hex::encode(compressed).into_bytes();
    Ok(hexed
        .chunks(TXT_CHUNK)
        .map(<[u8]>::to_vec)
        .collect::<Vec<_>>())
}

/// Inverse of [`txt_chunks`].
///
/// # Errors
/// Fails on invalid hex, deflate, or JSON.
fn parse_txt(chunks: &[Vec<u8>]) -> Result<MdnsTxt> {
    let joined: Vec<u8> = chunks.iter().flatten().copied().collect();
    let compressed = hex::decode(&joined)
        .map_err(|err| Error::bad_request("go.micro.registry.mdns", format!("hex: {err}")))?;
    let mut decoder = flate2::read::ZlibDecoder::new(compressed.as_slice());
    let mut json = Vec::new();
    decoder
        .read_to_end(&mut json)
        .map_err(|err| Error::bad_request("go.micro.registry.mdns", format!("zlib: {err}")))?;
    serde_json::from_slice(&json)
        .map_err(|err| Error::bad_request("go.micro.registry.mdns", format!("json: {err}")))
}

fn sanitize(name: &str) -> String {
    name.replace('.', "-")
}

fn service_type(name: &str, domain: &str) -> String {
    format!("_{}._tcp.{domain}", sanitize(name))
}

/// mDNS registry.
pub struct MdnsRegistry {
    domain: String,
    ttl: u32,
    host: String,
    entries: Arc<RwLock<BTreeMap<String, Service>>>,
    watchers: Arc<Mutex<Vec<mpsc::UnboundedSender<Event>>>>,
    socket: Arc<OnceLock<Arc<UdpSocket>>>,
}

impl std::fmt::Debug for MdnsRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MdnsRegistry")
            .field("domain", &self.domain)
            .field("entries", &self.entries.read().len())
            .finish_non_exhaustive()
    }
}

impl Default for MdnsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MdnsRegistry {
    /// Registry on the `local.` domain.
    #[must_use]
    pub fn new() -> Self {
        Self {
            domain: "local.".to_owned(),
            ttl: 120,
            host: format!("rust-micro-{}.", crate::util::unique_id("")),
            entries: Arc::new(RwLock::new(BTreeMap::new())),
            watchers: Arc::new(Mutex::new(Vec::new())),
            socket: Arc::new(OnceLock::new()),
        }
    }

    /// Registry with explicit multicast addresses.
    ///
    /// `mdns` always uses the multicast group; the addresses are accepted for
    /// configuration parity with the Go driver.
    #[must_use]
    pub fn with_addresses(addresses: &[String]) -> Self {
        if addresses.is_empty() {
            return Self::new();
        }
        Self::new()
    }

    fn broadcast(&self, kind: EventType, service: &Service) {
        let event = Event {
            id: crate::util::unique_id(""),
            kind,
            timestamp: crate::util::unix_seconds(),
            service: Some(service.clone()),
        };
        self.watchers
            .lock()
            .retain(|sender| sender.send(event.clone()).is_ok());
    }

    async fn ensure_socket(&self) -> Result<Arc<UdpSocket>> {
        if let Some(socket) = self.socket.get() {
            return Ok(Arc::clone(socket));
        }

        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::DGRAM,
            Some(socket2::Protocol::UDP),
        )?;
        socket.set_reuse_address(true)?;
        #[cfg(unix)]
        socket.set_reuse_port(true)?;
        socket.set_nonblocking(true)?;
        let bind: SocketAddr = format!("0.0.0.0:{MDNS_PORT}")
            .parse()
            .map_err(|err| Error::bad_request("go.micro.registry.mdns", format!("{err}")))?;
        socket.bind(&bind.into())?;
        // Prefer the interface that owns the default route; without it the
        // multicast send fails with `No route to host` on multi-homed hosts.
        if let Some(IpAddr::V4(address)) = crate::util::local_ip()
            && !address.is_loopback()
        {
            let _ = socket.set_multicast_if_v4(&address);
        }
        socket.join_multicast_v4(&MDNS_GROUP, &Ipv4Addr::UNSPECIFIED)?;

        let udp = UdpSocket::from_std(socket.into())?;
        let udp = Arc::new(udp);
        let _ = self.socket.set(Arc::clone(&udp));

        let entries = Arc::clone(&self.entries);
        let watchers = Arc::clone(&self.watchers);
        let domain = self.domain.clone();
        let registry_ttl = self.ttl;
        let _ = registry_ttl;
        let worker = Arc::clone(&udp);

        tokio::spawn(async move {
            let mut buffer = vec![0_u8; 9000];
            loop {
                let (read, from) = match worker.recv_from(&mut buffer).await {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::debug!(error = %err, "mdns receive failed");
                        continue;
                    }
                };
                let packet = match dns::Message::decode(&buffer[..read]) {
                    Ok(packet) => packet,
                    Err(err) => {
                        tracing::trace!(error = %err, "ignoring malformed mdns packet");
                        continue;
                    }
                };
                if !packet.is_response() {
                    continue;
                }
                ingest(&packet, from, &entries, &watchers, &domain);
            }
        });

        Ok(udp)
    }

    fn records(&self, service: &Service, ttl: u32) -> Result<Vec<Record>> {
        let Some(node) = service.nodes.first() else {
            return Ok(Vec::new());
        };
        let port = node
            .address
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse::<u16>().ok())
            .unwrap_or(8080);

        let service_type = service_type(&service.name, &self.domain);
        let instance = format!("{}.{}", sanitize(&node.id), service_type);
        let host = self.host.clone();

        Ok(vec![
            Record::new(
                service_type.clone(),
                TYPE_PTR,
                ttl,
                RData::Ptr(instance.clone()),
            ),
            Record::new(
                instance.clone(),
                TYPE_SRV,
                ttl,
                RData::Srv {
                    priority: 0,
                    weight: 0,
                    port,
                    target: host.clone(),
                },
            ),
            Record::new(
                instance.clone(),
                TYPE_TXT,
                ttl,
                RData::Txt(txt_chunks(service)?),
            ),
            Record::new(
                host,
                dns::TYPE_A,
                ttl,
                RData::A(match crate::util::local_ip() {
                    Some(IpAddr::V4(address)) => address,
                    _ => Ipv4Addr::LOCALHOST,
                }),
            ),
        ])
    }

    async fn announce(&self, service: &Service, ttl: u32) -> Result<()> {
        if service.nodes.is_empty() {
            return Ok(());
        }
        let socket = self.ensure_socket().await?;
        let packet = dns::Message {
            flags: dns::FLAG_RESPONSE | dns::FLAG_AUTHORITATIVE,
            answers: self.records(service, ttl)?,
            ..dns::Message::default()
        };
        socket
            .send_to(&packet.encode(), (MDNS_GROUP, MDNS_PORT))
            .await?;
        Ok(())
    }

    async fn query(&self, name: &str, qtype: u16) -> Result<()> {
        let socket = self.ensure_socket().await?;
        let packet = dns::Message {
            questions: vec![dns::Question {
                name: name.to_owned(),
                qtype,
            }],
            ..dns::Message::default()
        };
        socket
            .send_to(&packet.encode(), (MDNS_GROUP, MDNS_PORT))
            .await?;
        Ok(())
    }
}

fn ingest(
    packet: &dns::Message,
    from: SocketAddr,
    entries: &RwLock<BTreeMap<String, Service>>,
    watchers: &Mutex<Vec<mpsc::UnboundedSender<Event>>>,
    domain: &str,
) {
    let mut addresses: BTreeMap<String, IpAddr> = BTreeMap::new();
    let mut ports: BTreeMap<String, u16> = BTreeMap::new();
    let mut texts: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();

    for record in packet.answers.iter().chain(packet.additionals.iter()) {
        match &record.data {
            RData::A(address) => {
                addresses.insert(record.name.clone(), IpAddr::V4(*address));
            }
            RData::Aaaa(address) => {
                addresses.insert(record.name.clone(), IpAddr::V6(*address));
            }
            RData::Srv { port, target, .. } => {
                ports.insert(record.name.clone(), *port);
                let _ = target;
            }
            RData::Txt(chunks) => {
                texts.insert(record.name.clone(), chunks.clone());
            }
            _ => {}
        }
    }

    let local_domain_ok = |instance: &str| instance.ends_with(domain) || domain.is_empty();

    for (instance, chunks) in &texts {
        if !local_domain_ok(instance) {
            continue;
        }
        let txt = match parse_txt(chunks) {
            Ok(txt) => txt,
            Err(err) => {
                tracing::trace!(error = %err, "ignoring undecodable mdns txt record");
                continue;
            }
        };

        let port = ports.get(instance).copied().unwrap_or(0);
        let ip = addresses
            .get(instance)
            .copied()
            .unwrap_or_else(|| from.ip());

        let node = Node {
            id: instance.clone(),
            address: format!("{ip}:{port}"),
            metadata: BTreeMap::from([("protocol".to_owned(), "mucp".to_owned())]),
        };

        let service = Service {
            name: txt.service.clone(),
            version: txt.version.clone(),
            metadata: txt.metadata.clone(),
            endpoints: txt.endpoints.clone(),
            nodes: vec![node],
        };

        let key = format!("{}/{}", service.name, service.version);
        let is_new = {
            let mut entries = entries.write();
            match entries.get_mut(&key) {
                Some(existing) => {
                    let known = existing
                        .nodes
                        .iter()
                        .any(|candidate| candidate.id == *instance);
                    if !known {
                        existing.nodes.push(service.nodes[0].clone());
                    }
                    !known
                }
                None => {
                    entries.insert(key, service.clone());
                    true
                }
            }
        };

        if is_new {
            let event = Event {
                id: crate::util::unique_id(""),
                kind: EventType::Create,
                timestamp: crate::util::unix_seconds(),
                service: Some(service),
            };
            watchers
                .lock()
                .retain(|sender| sender.send(event.clone()).is_ok());
        }
    }
}

#[async_trait]
impl Registry for MdnsRegistry {
    async fn init(&self) -> Result<()> {
        let _ = self.ensure_socket().await?;
        Ok(())
    }

    async fn register(&self, service: Service, opts: RegisterOptions) -> Result<()> {
        if service.name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.registry.mdns",
                "service name is required",
            ));
        }
        let ttl = if opts.ttl > 0 {
            u32::try_from(opts.ttl).unwrap_or(self.ttl)
        } else {
            self.ttl
        };
        let key = format!("{}/{}", service.name, service.version);
        self.entries.write().insert(key, service.clone());
        self.announce(&service, ttl).await?;
        self.broadcast(EventType::Create, &service);
        Ok(())
    }

    async fn deregister(&self, service: Service) -> Result<()> {
        let key = format!("{}/{}", service.name, service.version);
        self.entries.write().remove(&key);
        // TTL 0 is the DNS-SD goodbye.
        let _ = self.announce(&service, 0).await;
        self.broadcast(EventType::Delete, &service);
        Ok(())
    }

    async fn get_service(&self, name: &str) -> Result<Service> {
        let cached = self.collect(name);
        if let Some(service) = cached {
            return Ok(service);
        }

        self.query(&service_type(name, &self.domain), TYPE_PTR)
            .await?;
        tokio::time::sleep(Duration::from_millis(250)).await;

        self.collect(name).ok_or_else(|| {
            Error::not_found(
                "go.micro.registry.mdns",
                format!("service {name} not found"),
            )
        })
    }

    async fn list_services(&self) -> Result<Vec<Service>> {
        self.query("_services._dns-sd._udp.local.", TYPE_PTR)
            .await?;
        tokio::time::sleep(Duration::from_millis(250)).await;
        Ok(self.entries.read().values().cloned().collect())
    }

    async fn watch(&self, opts: WatchOptions) -> Result<Box<dyn Watcher>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.watchers.lock().push(tx);
        Ok(Box::new(MdnsWatcher {
            rx,
            filter: (!opts.service.is_empty()).then_some(opts.service),
        }))
    }

    fn string(&self) -> String {
        "mdns".to_owned()
    }
}

impl MdnsRegistry {
    fn collect(&self, name: &str) -> Option<Service> {
        let entries = self.entries.read();
        let mut merged: Option<Service> = None;
        for service in entries.values().filter(|service| service.name == name) {
            match merged.as_mut() {
                None => merged = Some(service.clone()),
                Some(target) => {
                    for node in &service.nodes {
                        if !target.nodes.iter().any(|known| known.id == node.id) {
                            target.nodes.push(node.clone());
                        }
                    }
                    for endpoint in &service.endpoints {
                        if target.endpoint(&endpoint.name).is_none() {
                            target.endpoints.push(endpoint.clone());
                        }
                    }
                }
            }
        }
        merged
    }
}

struct MdnsWatcher {
    rx: mpsc::UnboundedReceiver<Event>,
    filter: Option<String>,
}

#[async_trait]
impl Watcher for MdnsWatcher {
    async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            match self.rx.recv().await {
                None => return Ok(None),
                Some(event) => {
                    let matches = self.filter.as_ref().is_none_or(|name| {
                        event
                            .service
                            .as_ref()
                            .is_some_and(|service| &service.name == name)
                    });
                    if matches {
                        return Ok(Some(event));
                    }
                }
            }
        }
    }

    async fn stop(&mut self) -> Result<()> {
        self.rx.close();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service() -> Service {
        Service {
            name: "greeter".to_owned(),
            version: "1.0.0".to_owned(),
            endpoints: vec![Endpoint {
                name: "Greeter.Hello".to_owned(),
                ..Endpoint::default()
            }],
            nodes: vec![Node {
                id: "greeter-1".to_owned(),
                address: "127.0.0.1:9001".to_owned(),
                ..Node::default()
            }],
            ..Service::default()
        }
    }

    #[test]
    fn txt_payload_is_zlib_hex_chunked() {
        let chunks = txt_chunks(&service()).expect("chunks");
        assert!(!chunks.is_empty());
        assert!(chunks.iter().all(|chunk| chunk.len() <= TXT_CHUNK));

        // Everything must be lowercase hex, no separators.
        for chunk in &chunks {
            assert!(
                chunk
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
            );
        }

        let decoded = parse_txt(&chunks).expect("decode");
        assert_eq!(decoded.service, "greeter");
        assert_eq!(decoded.version, "1.0.0");
        assert_eq!(decoded.endpoints.len(), 1);
    }

    #[test]
    fn zlib_hex_roundtrip_matches_go_layout() {
        let chunks = txt_chunks(&service()).expect("chunks");
        let joined: Vec<u8> = chunks.iter().flatten().copied().collect();
        let compressed = hex::decode(&joined).expect("hex");
        // Must be a zlib stream: first byte 0x78 for default compression.
        assert_eq!(compressed.first().copied(), Some(0x78));
    }

    #[test]
    fn service_type_sanitises_dots() {
        assert_eq!(
            service_type("com.example.greeter", "local."),
            "_com-example-greeter._tcp.local."
        );
    }

    #[test]
    fn records_include_ptr_srv_txt_and_a() {
        let registry = MdnsRegistry::new();
        let records = registry.records(&service(), 120).expect("records");
        assert_eq!(records.len(), 4);
        assert!(records.watchers_contain(dns::TYPE_PTR));
    }

    trait Contains {
        fn watchers_contain(&self, rtype: u16) -> bool;
    }

    impl Contains for Vec<Record> {
        fn watchers_contain(&self, rtype: u16) -> bool {
            self.iter().any(|record| record.rtype == rtype)
        }
    }

    #[tokio::test]
    #[ignore = "requires a multicast-capable interface; run with `cargo test -- --ignored` on a networked host"]
    async fn two_registries_discover_each_other() {
        let publisher = MdnsRegistry::new();
        let subscriber = MdnsRegistry::new();
        publisher
            .register(service(), RegisterOptions::default())
            .await
            .expect("register");

        let found = tokio::time::timeout(Duration::from_secs(3), subscriber.get_service("greeter"))
            .await
            .expect("timeout")
            .expect("found");
        assert_eq!(found.name, "greeter");
    }
}
