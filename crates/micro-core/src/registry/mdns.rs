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
    collections::{BTreeMap, BTreeSet},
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
    deserialize_null_default,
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
    #[serde(default, deserialize_with = "deserialize_null_default")]
    endpoints: Vec<Endpoint>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    metadata: BTreeMap<String, String>,
}

/// Compresses `mdnsTxt` into hex TXT chunks.
///
/// # Errors
/// Fails when serialisation or compression fails.
fn txt_chunks(service: &Service) -> Result<Vec<Vec<u8>>> {
    let mut metadata = service.metadata.clone();
    if let Some(node) = service.nodes.first() {
        metadata.extend(node.metadata.clone());
    }
    let txt = MdnsTxt {
        service: service.name.clone(),
        version: service.version.clone(),
        endpoints: service.endpoints.clone(),
        metadata,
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
    serde_json::from_slice(&json).map_err(|err| {
        Error::bad_request(
            "go.micro.registry.mdns",
            format!("json: {err}; payload: {}", String::from_utf8_lossy(&json)),
        )
    })
}

fn service_type(name: &str, domain: &str) -> String {
    format!("{name}.{domain}")
}

fn list_names(entries: &BTreeMap<String, Service>) -> Vec<Service> {
    let names: BTreeSet<String> = entries
        .values()
        .map(|service| service.name.clone())
        .collect();
    names
        .into_iter()
        .map(|name| Service {
            name,
            ..Service::default()
        })
        .collect()
}

/// mDNS registry.
pub struct MdnsRegistry {
    domain: String,
    ttl: u32,
    interface: Option<Ipv4Addr>,
    host: String,
    entries: Arc<RwLock<BTreeMap<String, Service>>>,
    local_services: Arc<RwLock<BTreeSet<String>>>,
    watchers: Arc<Mutex<Vec<mpsc::UnboundedSender<Event>>>>,
    socket: Arc<OnceLock<Arc<UdpSocket>>>,
}

/// mDNS registry configuration.
#[derive(Clone, Debug)]
pub struct MdnsOptions {
    /// DNS-SD domain, including the trailing dot.
    pub domain: String,
    /// Record TTL in seconds.
    pub ttl: u32,
    /// Local IPv4 address of the interface used for multicast.
    pub interface: Option<Ipv4Addr>,
}

impl Default for MdnsOptions {
    fn default() -> Self {
        Self {
            domain: "micro.".to_owned(),
            ttl: 120,
            interface: None,
        }
    }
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
    /// Registry on the go-micro `micro.` domain.
    #[must_use]
    pub fn new() -> Self {
        Self::with_options(MdnsOptions::default())
    }

    /// Registry with explicit mDNS options.
    #[must_use]
    pub fn with_options(options: MdnsOptions) -> Self {
        Self {
            domain: options.domain,
            ttl: options.ttl,
            interface: options.interface,
            host: format!("rust-micro-{}.", crate::util::unique_id("")),
            entries: Arc::new(RwLock::new(BTreeMap::new())),
            local_services: Arc::new(RwLock::new(BTreeSet::new())),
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
        let interface = addresses.iter().find_map(|address| {
            address
                .trim()
                .trim_start_matches("http://")
                .trim_start_matches("https://")
                .split(':')
                .next()
                .and_then(|host| host.parse::<Ipv4Addr>().ok())
        });
        Self::with_options(MdnsOptions {
            interface,
            ..MdnsOptions::default()
        })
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
        let interface = if let Some(interface) = self.interface {
            interface
        } else {
            match crate::util::local_ip() {
                Some(IpAddr::V4(address)) if !address.is_loopback() => address,
                _ => Ipv4Addr::UNSPECIFIED,
            }
        };
        if !interface.is_unspecified() {
            socket.set_multicast_if_v4(&interface)?;
        }
        socket.set_multicast_loop_v4(true)?;
        socket.join_multicast_v4(&MDNS_GROUP, &interface)?;

        let udp = UdpSocket::from_std(socket.into())?;
        let udp = Arc::new(udp);
        let _ = self.socket.set(Arc::clone(&udp));

        let entries = Arc::clone(&self.entries);
        let local_services = Arc::clone(&self.local_services);
        let watchers = Arc::clone(&self.watchers);
        let domain = self.domain.clone();
        let host = self.host.clone();
        let interface = self.interface;
        let registry_ttl = self.ttl;
        let worker = Arc::clone(&udp);

        tokio::spawn(tracing::Instrument::instrument(
            async move {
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
                        tracing::debug!(
                            questions = ?packet
                                .questions
                                .iter()
                                .map(|question| (&question.name, question.qtype))
                                .collect::<Vec<_>>(),
                            "mdns query received"
                        );
                        if let Err(err) = answer_queries(QueryResponse {
                            packet: &packet,
                            socket: &worker,
                            entries: &entries,
                            local_services: &local_services,
                            domain: &domain,
                            host: &host,
                            interface,
                            ttl: registry_ttl,
                            requester: from,
                        })
                        .await
                        {
                            tracing::trace!(error = %err, "mdns query response failed");
                        }
                        continue;
                    }
                    ingest(&packet, from, &entries, &watchers, &domain);
                }
            },
            tracing::Span::current(),
        ));

        Ok(udp)
    }

    async fn announce(&self, service: &Service, ttl: u32) -> Result<()> {
        if service.nodes.is_empty() {
            return Ok(());
        }
        let socket = self.ensure_socket().await?;
        let packet = dns::Message {
            flags: dns::FLAG_RESPONSE | dns::FLAG_AUTHORITATIVE,
            answers: records_for(service, &self.domain, &self.host, self.interface, ttl)?,
            ..dns::Message::default()
        };
        socket
            .send_to(&packet.encode(), (MDNS_GROUP, MDNS_PORT))
            .await?;
        Ok(())
    }

    async fn query_once(&self, name: &str, qtype: u16) -> Result<()> {
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::DGRAM,
            Some(socket2::Protocol::UDP),
        )?;
        socket.set_reuse_address(true)?;
        #[cfg(unix)]
        socket.set_reuse_port(true)?;
        socket.set_nonblocking(true)?;
        let interface = self.interface.or_else(|| match crate::util::local_ip() {
            Some(IpAddr::V4(address)) => Some(address),
            _ => None,
        });
        let bind_ip = interface.unwrap_or(Ipv4Addr::UNSPECIFIED);
        socket.bind(&SocketAddr::from((bind_ip, 0)).into())?;
        if let Some(interface) = interface {
            socket.set_multicast_if_v4(&interface)?;
        }
        socket.set_multicast_loop_v4(true)?;
        let socket = UdpSocket::from_std(socket.into())?;
        let packet = dns::Message {
            questions: vec![dns::Question {
                name: name.to_owned(),
                qtype,
                unicast_response: true,
            }],
            ..dns::Message::default()
        };
        socket
            .send_to(&packet.encode(), (MDNS_GROUP, MDNS_PORT))
            .await?;

        let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
        let mut buffer = vec![0_u8; 9000];
        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, socket.recv_from(&mut buffer)).await {
                Ok(Ok((read, from))) => {
                    tracing::debug!(
                        from = %from,
                        bytes = read,
                        "mdns query response received"
                    );
                    if let Ok(packet) = dns::Message::decode(&buffer[..read])
                        && packet.is_response()
                    {
                        ingest(&packet, from, &self.entries, &self.watchers, &self.domain);
                    } else {
                        tracing::debug!("mdns query response was not decodable");
                    }
                }
                Ok(Err(err)) => return Err(err.into()),
                Err(_) => break,
            }
        }
        Ok(())
    }
}

fn records_for(
    service: &Service,
    domain: &str,
    host: &str,
    interface: Option<Ipv4Addr>,
    ttl: u32,
) -> Result<Vec<Record>> {
    let Some(node) = service.nodes.first() else {
        return Ok(Vec::new());
    };
    let port = node
        .address
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse::<u16>().ok())
        .unwrap_or(8080);
    let service_type = service_type(&service.name, domain);
    let instance = format!("{}.{}", node.id, service_type);
    Ok(vec![
        Record::new(service_type, TYPE_PTR, ttl, RData::Ptr(instance.clone())),
        Record::new(
            instance.clone(),
            TYPE_SRV,
            ttl,
            RData::Srv {
                priority: 0,
                weight: 0,
                port,
                target: host.to_owned(),
            },
        ),
        Record::new(instance, TYPE_TXT, ttl, RData::Txt(txt_chunks(service)?)),
        Record::new(
            host.to_owned(),
            dns::TYPE_A,
            ttl,
            RData::A(interface.unwrap_or_else(|| match crate::util::local_ip() {
                Some(IpAddr::V4(address)) => address,
                _ => Ipv4Addr::LOCALHOST,
            })),
        ),
    ])
}

struct QueryResponse<'a> {
    packet: &'a dns::Message,
    socket: &'a UdpSocket,
    entries: &'a RwLock<BTreeMap<String, Service>>,
    local_services: &'a RwLock<BTreeSet<String>>,
    domain: &'a str,
    host: &'a str,
    interface: Option<Ipv4Addr>,
    ttl: u32,
    requester: SocketAddr,
}

async fn answer_queries(query: QueryResponse<'_>) -> Result<()> {
    let QueryResponse {
        packet,
        socket,
        entries,
        local_services,
        domain,
        host,
        interface,
        ttl,
        requester,
    } = query;
    let matching = {
        let local = local_services.read();
        let entries = entries.read();
        local
            .iter()
            .filter_map(|key| entries.get(key).cloned())
            .filter(|service| {
                let name = service_type(&service.name, domain);
                let name = name.trim_end_matches('.');
                packet.questions.iter().any(|question| {
                    question.qtype == TYPE_PTR && question.name.trim_end_matches('.') == name
                })
            })
            .collect::<Vec<_>>()
    };
    let mut answers = Vec::new();
    for service in matching {
        answers.extend(records_for(&service, domain, host, interface, ttl)?);
    }
    tracing::debug!(answers = answers.len(), "mdns query response");
    if answers.is_empty() {
        return Ok(());
    }
    let response = dns::Message {
        flags: dns::FLAG_RESPONSE | dns::FLAG_AUTHORITATIVE,
        questions: packet.questions.clone(),
        answers,
        ..dns::Message::default()
    };
    socket.send_to(&response.encode(), requester).await?;
    socket
        .send_to(&response.encode(), (MDNS_GROUP, MDNS_PORT))
        .await?;
    Ok(())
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

    let domain = domain.trim_end_matches('.');
    let local_domain_ok =
        |instance: &str| instance.trim_end_matches('.').ends_with(domain) || domain.is_empty();

    for (instance, chunks) in &texts {
        if !local_domain_ok(instance) {
            tracing::debug!(instance = %instance, domain = %domain, "ignoring non-local mdns instance");
            continue;
        }
        let txt = match parse_txt(chunks) {
            Ok(txt) => txt,
            Err(err) => {
                tracing::debug!(error = %err, instance = %instance, "ignoring undecodable mdns txt record");
                continue;
            }
        };

        let port = ports.get(instance).copied().unwrap_or(0);
        let ip = addresses
            .get(instance)
            .copied()
            .unwrap_or_else(|| from.ip());

        let suffix = format!(
            ".{}",
            service_type(&txt.service, domain).trim_end_matches('.')
        );
        let node_id = instance
            .trim_end_matches('.')
            .strip_suffix(&suffix)
            .unwrap_or(instance)
            .to_owned();
        let mut node_metadata = txt.metadata.clone();
        node_metadata
            .entry("protocol".to_owned())
            .or_insert_with(|| "mucp".to_owned());
        let node = Node {
            id: node_id.clone(),
            address: format!("{ip}:{port}"),
            metadata: node_metadata,
        };

        let service = Service {
            name: txt.service.clone(),
            version: txt.version.clone(),
            endpoints: txt.endpoints.clone(),
            nodes: vec![node],
            ..Service::default()
        };

        let key = format!("{}/{}", service.name, service.version);
        let is_new = {
            let mut entries = entries.write();
            match entries.get_mut(&key) {
                Some(existing) => {
                    let known = existing
                        .nodes
                        .iter()
                        .any(|candidate| candidate.id == node_id);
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

    async fn register(&self, service: Service, _opts: RegisterOptions) -> Result<()> {
        if service.name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.registry.mdns",
                "service name is required",
            ));
        }
        // Go's mDNS registry always publishes DNS-SD's 120s default TTL and
        // ignores the registry RegisterTTL option.
        let ttl = self.ttl;
        let key = format!("{}/{}", service.name, service.version);
        self.entries.write().insert(key, service.clone());
        self.local_services
            .write()
            .insert(format!("{}/{}", service.name, service.version));
        self.announce(&service, ttl).await?;
        self.broadcast(EventType::Create, &service);
        Ok(())
    }

    async fn deregister(&self, service: Service) -> Result<()> {
        let key = format!("{}/{}", service.name, service.version);
        self.entries.write().remove(&key);
        self.local_services.write().remove(&key);
        // TTL 0 is the DNS-SD goodbye.
        let _ = self.announce(&service, 0).await;
        self.broadcast(EventType::Delete, &service);
        Ok(())
    }

    async fn get_service(&self, name: &str) -> Result<Service> {
        let services = self.get_services(name).await?;
        services.into_iter().next().ok_or_else(|| {
            Error::not_found(
                "go.micro.registry.mdns",
                format!("service {name} not found"),
            )
        })
    }

    async fn get_services(&self, name: &str) -> Result<Vec<Service>> {
        let cached = self.collect_services(name);
        if !cached.is_empty() {
            return Ok(cached);
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            self.query_once(&service_type(name, &self.domain), TYPE_PTR)
                .await?;
            let services = self.collect_services(name);
            if !services.is_empty() {
                return Ok(services);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::not_found(
                    "go.micro.registry.mdns",
                    format!("service {name} not found"),
                ));
            }
        }
    }

    async fn list_services(&self) -> Result<Vec<Service>> {
        self.query_once(&format!("_services._dns-sd._udp.{}", self.domain), TYPE_PTR)
            .await?;
        Ok(list_names(&self.entries.read()))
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
    fn collect_services(&self, name: &str) -> Vec<Service> {
        self.entries
            .read()
            .values()
            .filter(|service| service.name == name)
            .cloned()
            .collect()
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
    fn service_type_preserves_dots() {
        assert_eq!(
            service_type("com.example.greeter", "local."),
            "com.example.greeter.local."
        );
    }

    #[test]
    fn list_names_are_unique_and_empty() {
        let entries = BTreeMap::from([
            ("greeter/v1".to_owned(), service()),
            (
                "greeter/v2".to_owned(),
                Service {
                    version: "v2".to_owned(),
                    ..service()
                },
            ),
            (
                "other/v1".to_owned(),
                Service {
                    name: "other".to_owned(),
                    ..Service::default()
                },
            ),
        ]);
        let services = list_names(&entries);
        assert_eq!(services.len(), 2);
        assert_eq!(services[0].name, "greeter");
        assert_eq!(services[1].name, "other");
        assert!(services.iter().all(|service| {
            service.nodes.is_empty() && service.endpoints.is_empty() && service.version.is_empty()
        }));
    }

    #[test]
    fn records_include_ptr_srv_txt_and_a() {
        let registry = MdnsRegistry::new();
        let records = records_for(
            &service(),
            &registry.domain,
            &registry.host,
            registry.interface,
            120,
        )
        .expect("records");
        assert_eq!(records.len(), 4);
        assert!(records.watchers_contain(dns::TYPE_PTR));
    }

    #[test]
    fn repeated_ingest_does_not_duplicate_nodes() {
        let service = service();
        let instance = format!("greeter-1.{}", service_type(&service.name, "micro."));
        let packet = dns::Message {
            answers: vec![Record::new(
                instance,
                TYPE_TXT,
                120,
                RData::Txt(txt_chunks(&service).expect("txt")),
            )],
            ..dns::Message::default()
        };
        let entries = RwLock::new(BTreeMap::new());
        let watchers = Mutex::new(Vec::new());
        let from: SocketAddr = "127.0.0.1:9001".parse().expect("address");
        ingest(&packet, from, &entries, &watchers, "micro.");
        ingest(&packet, from, &entries, &watchers, "micro.");
        let entries = entries.read();
        let service = entries.get("greeter/1.0.0").expect("service");
        assert_eq!(service.nodes.len(), 1);
        assert_eq!(service.nodes[0].id, "greeter-1");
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
        let interface = std::env::var("MICRO_REGISTRY_INTERFACE")
            .ok()
            .and_then(|value| value.parse().ok());
        let options = MdnsOptions {
            interface,
            ..MdnsOptions::default()
        };
        let publisher = MdnsRegistry::with_options(options.clone());
        let subscriber = MdnsRegistry::with_options(options);
        subscriber.init().await.expect("subscriber init");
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
