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
    time::{Duration, Instant},
};

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use tokio::{net::UdpSocket, sync::mpsc};

use super::{
    Endpoint, Event, EventType, Node, RegisterOptions, Registry, Service, WatchOptions, Watcher,
    deserialize_null_default,
    dns::{self, RData, Record, TYPE_A, TYPE_AAAA, TYPE_ANY, TYPE_PTR, TYPE_SRV, TYPE_TXT},
};
use crate::errors::{Error, Result};

/// Multicast group for mDNS.
const MDNS_GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
/// mDNS port.
const MDNS_PORT: u16 = 5353;
/// Maximum TXT chunk, minus the length prefix.
const TXT_CHUNK: usize = 255;
/// Go's mDNS registry query window.
const QUERY_TIMEOUT: Duration = Duration::from_millis(100);

type RemoteSeen = BTreeMap<(String, String), (Instant, Duration)>;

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
fn txt_chunks(service: &Service, node: &Node) -> Result<Vec<Vec<u8>>> {
    let txt = MdnsTxt {
        service: service.name.clone(),
        version: service.version.clone(),
        endpoints: service.endpoints.clone(),
        metadata: node.metadata.clone(),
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

fn prune_services(
    entries: &mut BTreeMap<String, Service>,
    local_services: &BTreeSet<String>,
    remote_seen: &mut RemoteSeen,
    now: Instant,
) -> BTreeMap<String, Service> {
    let mut live = BTreeMap::new();
    entries.retain(|key, service| {
        if local_services.contains(key) {
            live.insert(key.clone(), service.clone());
            return true;
        }
        service.nodes.retain(|node| {
            let seen_key = (key.clone(), node.id.clone());
            let keep = remote_seen
                .get(&seen_key)
                .is_some_and(|(seen, ttl)| now.duration_since(*seen) <= *ttl);
            if !keep {
                remote_seen.remove(&seen_key);
            }
            keep
        });
        if service.nodes.is_empty() {
            false
        } else {
            live.insert(key.clone(), service.clone());
            true
        }
    });
    live
}

/// mDNS registry.
pub struct MdnsRegistry {
    domain: String,
    ttl: u32,
    interface: Option<Ipv4Addr>,
    host: String,
    entries: Arc<RwLock<BTreeMap<String, Service>>>,
    local_services: Arc<RwLock<BTreeSet<String>>>,
    remote_seen: Arc<RwLock<RemoteSeen>>,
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
            remote_seen: Arc::new(RwLock::new(BTreeMap::new())),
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
        let remote_seen = Arc::clone(&self.remote_seen);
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
                    ingest(&packet, from, &entries, &remote_seen, &watchers, &domain);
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
        let bytes = packet.encode()?;
        socket.send_to(&bytes, (MDNS_GROUP, MDNS_PORT)).await?;
        Ok(())
    }

    async fn query_once(&self, name: &str, qtype: u16) -> Result<()> {
        self.query_records(name, qtype).await.map(|_| ())
    }

    async fn query_records(&self, name: &str, qtype: u16) -> Result<Vec<Record>> {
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
        let bytes = packet.encode()?;
        socket.send_to(&bytes, (MDNS_GROUP, MDNS_PORT)).await?;

        let deadline = tokio::time::Instant::now() + QUERY_TIMEOUT;
        let mut buffer = vec![0_u8; 9000];
        let mut records = Vec::new();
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
                        ingest(
                            &packet,
                            from,
                            &self.entries,
                            &self.remote_seen,
                            &self.watchers,
                            &self.domain,
                        );
                        records.extend(
                            packet
                                .answers
                                .iter()
                                .chain(packet.additionals.iter())
                                .cloned(),
                        );
                    } else {
                        tracing::debug!("mdns query response was not decodable");
                    }
                }
                Ok(Err(err)) => return Err(err.into()),
                Err(_) => break,
            }
        }
        Ok(records)
    }
}

fn records_for(
    service: &Service,
    domain: &str,
    host: &str,
    interface: Option<Ipv4Addr>,
    ttl: u32,
) -> Result<Vec<Record>> {
    let service_type = service_type(&service.name, domain);
    let mut records = Vec::new();
    for node in &service.nodes {
        let port = node
            .address
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse::<u16>().ok())
            .unwrap_or(8080);
        let instance = format!("{}.{}", node.id, service_type);
        records.push(Record::new(
            service_type.clone(),
            TYPE_PTR,
            ttl,
            RData::Ptr(instance.clone()),
        ));
        records.push(Record::new(
            instance.clone(),
            TYPE_SRV,
            ttl,
            RData::Srv {
                priority: 0,
                weight: 0,
                port,
                target: host.to_owned(),
            },
        ));
        records.push(Record::new(
            instance,
            TYPE_TXT,
            ttl,
            RData::Txt(txt_chunks(service, node)?),
        ));
    }
    if !service.nodes.is_empty() {
        records.push(Record::new(
            host.to_owned(),
            dns::TYPE_A,
            ttl,
            RData::A(interface.unwrap_or_else(|| match crate::util::local_ip() {
                Some(IpAddr::V4(address)) => address,
                _ => Ipv4Addr::LOCALHOST,
            })),
        ));
    }
    Ok(records)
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
    let services = {
        let local = local_services.read();
        let entries = entries.read();
        local
            .iter()
            .filter_map(|key| entries.get(key).cloned())
            .collect::<Vec<_>>()
    };
    let answers = answers_for(packet, &services, domain, host, interface, ttl)?;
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
    let bytes = response.encode()?;
    socket.send_to(&bytes, requester).await?;
    socket.send_to(&bytes, (MDNS_GROUP, MDNS_PORT)).await?;
    Ok(())
}

fn add_missing_nodes(existing: &mut Vec<Node>, incoming: &[Node]) -> Vec<Node> {
    let mut added = Vec::new();
    for node in incoming {
        if existing.iter().any(|known| known.id == node.id) {
            continue;
        }
        existing.push(node.clone());
        added.push(node.clone());
    }
    added
}

fn take_matching_nodes(existing: &mut Vec<Node>, incoming: &[Node]) -> Vec<Node> {
    let ids: BTreeSet<&str> = incoming.iter().map(|node| node.id.as_str()).collect();
    let mut removed = Vec::new();
    existing.retain(|node| {
        if ids.contains(node.id.as_str()) {
            removed.push(node.clone());
            false
        } else {
            true
        }
    });
    removed
}

fn answers_for(
    query: &dns::Message,
    services: &[Service],
    domain: &str,
    host: &str,
    interface: Option<Ipv4Addr>,
    ttl: u32,
) -> Result<Vec<Record>> {
    let host_name = host.trim_end_matches('.');
    let enum_name = format!("_services._dns-sd._udp.{}", domain.trim_matches('.'));
    let wildcard_service = format!("_services.{}", domain.trim_matches('.'));
    let mut answers = Vec::new();
    for question in &query.questions {
        let name = question.name.trim_end_matches('.');
        if matches!(question.qtype, TYPE_PTR | TYPE_ANY) && name == enum_name {
            answers.push(Record::new(
                question.name.clone(),
                TYPE_PTR,
                ttl,
                RData::Ptr(format!("{wildcard_service}.")),
            ));
            continue;
        }
        if matches!(question.qtype, TYPE_PTR | TYPE_ANY) && name == wildcard_service {
            let mut seen = BTreeSet::new();
            for service in services {
                if !seen.insert(service.name.as_str()) {
                    continue;
                }
                answers.push(Record::new(
                    question.name.clone(),
                    TYPE_PTR,
                    ttl,
                    RData::Ptr(format!("{}.{wildcard_service}.", service.name)),
                ));
            }
            continue;
        }
        for service in services {
            let records = records_for(service, domain, host, interface, ttl)?;
            let service_name = service_type(&service.name, domain);
            let service_name = service_name.trim_end_matches('.');
            let instance = records.iter().any(|record| {
                record.name.trim_end_matches('.') == name
                    && matches!(record.rtype, TYPE_SRV | TYPE_TXT)
            });

            if question.qtype == TYPE_ANY {
                if name == service_name {
                    answers.extend(records);
                } else if instance {
                    answers.extend(records.into_iter().filter(|record| {
                        (record.name.trim_end_matches('.') == name
                            && matches!(record.rtype, TYPE_SRV | TYPE_TXT))
                            || matches!(record.rtype, TYPE_A | TYPE_AAAA)
                    }));
                } else if name == host_name {
                    answers.extend(
                        records
                            .into_iter()
                            .filter(|record| matches!(record.rtype, TYPE_A | TYPE_AAAA)),
                    );
                }
                continue;
            }

            match question.qtype {
                TYPE_PTR if name == service_name => answers.extend(records),
                TYPE_SRV if instance => answers.extend(records.into_iter().filter(|record| {
                    (record.name.trim_end_matches('.') == name && record.rtype == TYPE_SRV)
                        || matches!(record.rtype, TYPE_A | TYPE_AAAA)
                })),
                TYPE_TXT if instance => {
                    answers.extend(records.into_iter().filter(|record| {
                        record.name.trim_end_matches('.') == name && record.rtype == TYPE_TXT
                    }));
                }
                TYPE_A | TYPE_AAAA if name == host_name => answers.extend(
                    records
                        .into_iter()
                        .filter(|record| record.rtype == question.qtype),
                ),
                _ => {}
            }
        }
    }
    Ok(answers)
}

fn ingest(
    packet: &dns::Message,
    from: SocketAddr,
    entries: &RwLock<BTreeMap<String, Service>>,
    remote_seen: &RwLock<RemoteSeen>,
    watchers: &Mutex<Vec<mpsc::UnboundedSender<Event>>>,
    domain: &str,
) {
    let mut addresses: BTreeMap<String, IpAddr> = BTreeMap::new();
    let mut ports: BTreeMap<String, u16> = BTreeMap::new();
    let mut targets: BTreeMap<String, String> = BTreeMap::new();
    let mut texts: BTreeMap<String, (u32, Vec<Vec<u8>>)> = BTreeMap::new();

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
                targets.insert(record.name.clone(), target.clone());
            }
            RData::Txt(chunks) => {
                texts.insert(record.name.clone(), (record.ttl, chunks.clone()));
            }
            _ => {}
        }
    }

    let domain = domain.trim_end_matches('.');
    let local_domain_ok =
        |instance: &str| instance.trim_end_matches('.').ends_with(domain) || domain.is_empty();

    for (instance, (ttl, chunks)) in &texts {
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
        let ip = targets
            .get(instance)
            .and_then(|target| addresses.get(target))
            .or_else(|| addresses.get(instance))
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

        let event_service = Service {
            name: txt.service.clone(),
            version: txt.version.clone(),
            endpoints: txt.endpoints.clone(),
            nodes: vec![node.clone()],
            ..Service::default()
        };

        let key = format!("{}/{}", event_service.name, event_service.version);
        if *ttl == 0 {
            remote_seen.write().remove(&(key.clone(), node.id.clone()));
            let empty = {
                let mut entries = entries.write();
                match entries.get_mut(&key) {
                    Some(existing) => {
                        existing.nodes.retain(|candidate| candidate.id != node.id);
                        existing.nodes.is_empty()
                    }
                    None => false,
                }
            };
            if empty {
                entries.write().remove(&key);
            }
            broadcast_event(watchers, EventType::Delete, event_service);
            continue;
        }
        remote_seen.write().insert(
            (key.clone(), node_id.clone()),
            (Instant::now(), Duration::from_secs(u64::from(*ttl))),
        );

        let kind = {
            let mut entries = entries.write();
            match entries.get_mut(&key) {
                Some(existing) => {
                    match existing
                        .nodes
                        .iter_mut()
                        .find(|candidate| candidate.id == node_id)
                    {
                        Some(current)
                            if current.address == node.address
                                && current.metadata == node.metadata =>
                        {
                            None
                        }
                        Some(current) => {
                            *current = node;
                            if !txt.endpoints.is_empty() {
                                existing.endpoints = txt.endpoints.clone();
                            }
                            Some(EventType::Update)
                        }
                        None => {
                            existing.nodes.push(node);
                            Some(EventType::Create)
                        }
                    }
                }
                None => {
                    entries.insert(key, event_service.clone());
                    Some(EventType::Create)
                }
            }
        };

        if let Some(kind) = kind {
            broadcast_event(watchers, kind, event_service);
        }
    }
}

fn broadcast_event(
    watchers: &Mutex<Vec<mpsc::UnboundedSender<Event>>>,
    kind: EventType,
    service: Service,
) {
    let event = Event {
        id: crate::util::unique_id(""),
        kind,
        timestamp: crate::util::unix_seconds(),
        service: Some(service),
    };
    watchers
        .lock()
        .retain(|sender| sender.send(event.clone()).is_ok());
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
        let added = {
            let mut entries = self.entries.write();
            match entries.get_mut(&key) {
                Some(existing) => {
                    let added = add_missing_nodes(&mut existing.nodes, &service.nodes);
                    if !added.is_empty() && !service.endpoints.is_empty() {
                        existing.endpoints = service.endpoints.clone();
                    }
                    added
                }
                None => {
                    entries.insert(key.clone(), service.clone());
                    service.nodes.clone()
                }
            }
        };
        self.remote_seen
            .write()
            .retain(|(service_key, _), _| service_key != &key);
        self.local_services.write().insert(key);
        if added.is_empty() {
            return Ok(());
        }
        let announcement = Service {
            nodes: added,
            ..service
        };
        self.announce(&announcement, ttl).await?;
        self.broadcast(EventType::Create, &announcement);
        Ok(())
    }

    async fn deregister(&self, service: Service) -> Result<()> {
        let key = format!("{}/{}", service.name, service.version);
        let (removed_nodes, removed_service, empty) = {
            let mut entries = self.entries.write();
            let Some(existing) = entries.get_mut(&key) else {
                return Ok(());
            };
            let mut removed_service = existing.clone();
            let removed_nodes = take_matching_nodes(&mut existing.nodes, &service.nodes);
            removed_service.nodes = removed_nodes.clone();
            (removed_nodes, removed_service, existing.nodes.is_empty())
        };
        if empty {
            self.entries.write().remove(&key);
            self.remote_seen
                .write()
                .retain(|(service_key, _), _| service_key != &key);
            self.local_services.write().remove(&key);
        }
        for node in &removed_nodes {
            self.remote_seen
                .write()
                .remove(&(key.clone(), node.id.clone()));
        }
        if removed_nodes.is_empty() {
            return Ok(());
        }
        // TTL 0 is the DNS-SD goodbye.
        let _ = self.announce(&removed_service, 0).await;
        self.broadcast(EventType::Delete, &removed_service);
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
        let deadline = tokio::time::Instant::now() + QUERY_TIMEOUT;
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
        let enum_name = format!("_services._dns-sd._udp.{}", self.domain);
        let mut names: BTreeSet<String> = list_names(&self.live_services_map())
            .into_iter()
            .map(|service| service.name)
            .collect();
        let mut targets = BTreeSet::new();
        for record in self.query_records(&enum_name, TYPE_PTR).await? {
            if let RData::Ptr(target) = record.data {
                targets.insert(target);
            }
        }
        let suffix = format!("._services.{}", self.domain.trim_matches('.'));
        for target in targets {
            for record in self.query_records(&target, TYPE_PTR).await? {
                if let RData::Ptr(instance) = record.data
                    && let Some(name) = instance.trim_end_matches('.').strip_suffix(&suffix)
                {
                    names.insert(name.to_owned());
                }
            }
        }
        Ok(names
            .into_iter()
            .map(|name| Service {
                name,
                ..Service::default()
            })
            .collect())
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
    fn live_services_map(&self) -> BTreeMap<String, Service> {
        let local = self.local_services.read();
        let mut entries = self.entries.write();
        let mut remote_seen = self.remote_seen.write();
        prune_services(&mut entries, &local, &mut remote_seen, Instant::now())
    }

    fn collect_services(&self, name: &str) -> Vec<Service> {
        self.live_services_map()
            .into_values()
            .filter(|service| service.name == name)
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

    fn two_node_service() -> Service {
        let mut service = service();
        service.nodes.push(Node {
            id: "greeter-2".to_owned(),
            address: "127.0.0.1:9002".to_owned(),
            ..Node::default()
        });
        service
    }

    #[test]
    fn txt_payload_is_zlib_hex_chunked() {
        let service = service();
        let chunks = txt_chunks(&service, &service.nodes[0]).expect("chunks");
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
        let service = service();
        let chunks = txt_chunks(&service, &service.nodes[0]).expect("chunks");
        let joined: Vec<u8> = chunks.iter().flatten().copied().collect();
        let compressed = hex::decode(&joined).expect("hex");
        // Must be a zlib stream: first byte 0x78 for default compression.
        assert_eq!(compressed.first().copied(), Some(0x78));
    }

    #[test]
    fn txt_uses_node_metadata_only() {
        let mut service = service();
        service
            .metadata
            .insert("service".to_owned(), "ignored".to_owned());
        service.nodes[0]
            .metadata
            .insert("node".to_owned(), "one".to_owned());
        let chunks = txt_chunks(&service, &service.nodes[0]).expect("chunks");
        let decoded = parse_txt(&chunks).expect("decode");
        assert_eq!(decoded.metadata.get("node"), Some(&"one".to_owned()));
        assert!(!decoded.metadata.contains_key("service"));
    }

    #[test]
    fn node_helpers_keep_existing_and_remove_matching() {
        let mut nodes = vec![Node {
            id: "one".to_owned(),
            address: "127.0.0.1:1".to_owned(),
            ..Node::default()
        }];
        let added = add_missing_nodes(
            &mut nodes,
            &[
                Node {
                    id: "one".to_owned(),
                    address: "127.0.0.1:9".to_owned(),
                    ..Node::default()
                },
                Node {
                    id: "two".to_owned(),
                    address: "127.0.0.1:2".to_owned(),
                    ..Node::default()
                },
            ],
        );
        assert_eq!(
            added
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["two"]
        );
        assert_eq!(nodes[0].address, "127.0.0.1:1");

        let removed = take_matching_nodes(
            &mut nodes,
            &[Node {
                id: "one".to_owned(),
                ..Node::default()
            }],
        );
        assert_eq!(
            removed
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["one"]
        );
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].id, "two");
    }

    #[test]
    fn remote_nodes_expire_after_ttl_but_local_nodes_do_not() {
        let now = Instant::now();
        let stale = service();
        let mut entries = BTreeMap::from([
            ("greeter/1.0.0".to_owned(), stale),
            (
                "remote/1".to_owned(),
                Service {
                    name: "remote".to_owned(),
                    version: "1".to_owned(),
                    nodes: vec![Node {
                        id: "remote-1".to_owned(),
                        address: "127.0.0.1:1".to_owned(),
                        ..Node::default()
                    }],
                    ..Service::default()
                },
            ),
            (
                "local/1".to_owned(),
                Service {
                    name: "local".to_owned(),
                    version: "1".to_owned(),
                    nodes: vec![Node {
                        id: "local-1".to_owned(),
                        address: "127.0.0.1:2".to_owned(),
                        ..Node::default()
                    }],
                    ..Service::default()
                },
            ),
        ]);
        let local_services = BTreeSet::from(["local/1".to_owned()]);
        let mut remote_seen = BTreeMap::from([
            (
                ("greeter/1.0.0".to_owned(), "greeter-1".to_owned()),
                (
                    now.checked_sub(Duration::from_secs(2)).expect("instant"),
                    Duration::from_secs(1),
                ),
            ),
            (
                ("remote/1".to_owned(), "remote-1".to_owned()),
                (now, Duration::from_secs(1)),
            ),
            (
                ("local/1".to_owned(), "local-1".to_owned()),
                (
                    now.checked_sub(Duration::from_secs(5)).expect("instant"),
                    Duration::from_secs(1),
                ),
            ),
        ]);

        let live = prune_services(&mut entries, &local_services, &mut remote_seen, now);
        assert!(!live.contains_key("greeter/1.0.0"));
        assert!(live.contains_key("remote/1"));
        assert!(live.contains_key("local/1"));
        assert!(!remote_seen.contains_key(&("greeter/1.0.0".to_owned(), "greeter-1".to_owned())));
    }

    #[test]
    fn service_type_preserves_dots() {
        assert_eq!(
            service_type("com.example.greeter", "local."),
            "com.example.greeter.local."
        );
    }

    #[test]
    fn answers_direct_srv_txt_and_host_queries() {
        let service = service();
        let domain = "micro.";
        let host = "rust-micro-test.";
        let interface = Ipv4Addr::new(127, 0, 0, 1);
        let query = |name: &str, qtype: u16| dns::Message {
            questions: vec![dns::Question {
                name: name.to_owned(),
                qtype,
                unicast_response: true,
            }],
            ..dns::Message::default()
        };

        let ptr = answers_for(
            &query("greeter.micro.", TYPE_PTR),
            std::slice::from_ref(&service),
            domain,
            host,
            Some(interface),
            120,
        )
        .expect("ptr answers");
        assert_eq!(
            ptr.iter().filter(|record| record.rtype == TYPE_PTR).count(),
            1
        );
        assert!(ptr.iter().any(|record| record.rtype == TYPE_SRV));

        let srv = answers_for(
            &query("greeter-1.greeter.micro.", TYPE_SRV),
            std::slice::from_ref(&service),
            domain,
            host,
            Some(interface),
            120,
        )
        .expect("srv answers");
        assert!(srv.iter().any(|record| record.rtype == TYPE_SRV));
        assert!(srv.iter().any(|record| record.rtype == TYPE_A));

        let txt = answers_for(
            &query("greeter-1.greeter.micro.", TYPE_TXT),
            std::slice::from_ref(&service),
            domain,
            host,
            Some(interface),
            120,
        )
        .expect("txt answers");
        assert_eq!(
            txt.iter().filter(|record| record.rtype == TYPE_TXT).count(),
            1
        );
        assert_eq!(txt.len(), 1);

        let address = answers_for(
            &query(host, TYPE_A),
            std::slice::from_ref(&service),
            domain,
            host,
            Some(interface),
            120,
        )
        .expect("a answers");
        assert_eq!(address.len(), 1);
        assert_eq!(address[0].rtype, TYPE_A);

        assert!(
            answers_for(
                &query("other.micro.", TYPE_PTR),
                std::slice::from_ref(&service),
                domain,
                host,
                Some(interface),
                120,
            )
            .expect("unrelated query")
            .is_empty()
        );
    }

    #[test]
    fn answers_dns_sd_enumeration_queries() {
        let service = service();
        let domain = "micro.";
        let host = "rust-micro-test.";
        let query = |name: &str| dns::Message {
            questions: vec![dns::Question {
                name: name.to_owned(),
                qtype: TYPE_PTR,
                unicast_response: true,
            }],
            ..dns::Message::default()
        };

        let enumerated = answers_for(
            &query("_services._dns-sd._udp.micro."),
            std::slice::from_ref(&service),
            domain,
            host,
            Some(Ipv4Addr::LOCALHOST),
            120,
        )
        .expect("enumeration answers");
        let target = enumerated
            .iter()
            .find_map(|record| match &record.data {
                RData::Ptr(target) => Some(target.clone()),
                _ => None,
            })
            .expect("enumeration PTR");
        assert_eq!(target, "_services.micro.");

        let wildcard = answers_for(
            &query("_services.micro."),
            std::slice::from_ref(&service),
            domain,
            host,
            Some(Ipv4Addr::LOCALHOST),
            120,
        )
        .expect("wildcard answers");
        let instance = wildcard
            .iter()
            .find_map(|record| match &record.data {
                RData::Ptr(instance) => Some(instance.clone()),
                _ => None,
            })
            .expect("wildcard PTR");
        assert_eq!(instance, "greeter._services.micro.");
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
    fn records_cover_every_registered_node() {
        let service = two_node_service();
        let records = records_for(
            &service,
            "micro.",
            "rust-host.",
            Some(Ipv4Addr::LOCALHOST),
            120,
        )
        .expect("records");
        assert_eq!(records.len(), 7);
        assert_eq!(
            records
                .iter()
                .filter(|record| record.rtype == TYPE_PTR)
                .count(),
            2
        );
        assert_eq!(
            records
                .iter()
                .filter(|record| record.rtype == TYPE_SRV)
                .count(),
            2
        );
        assert_eq!(
            records
                .iter()
                .filter(|record| record.rtype == TYPE_TXT)
                .count(),
            2
        );
        assert_eq!(
            records
                .iter()
                .filter(|record| record.rtype == TYPE_A)
                .count(),
            1
        );

        let query = dns::Message {
            questions: vec![dns::Question {
                name: "greeter-2.greeter.micro.".to_owned(),
                qtype: TYPE_SRV,
                unicast_response: true,
            }],
            ..dns::Message::default()
        };
        let answers = answers_for(
            &query,
            std::slice::from_ref(&service),
            "micro.",
            "rust-host.",
            Some(Ipv4Addr::LOCALHOST),
            120,
        )
        .expect("answers");
        assert!(answers.iter().any(|record| {
            record.rtype == TYPE_SRV
                && record.name.trim_end_matches('.') == "greeter-2.greeter.micro"
        }));
        assert!(answers.iter().any(|record| record.rtype == TYPE_A));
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
                RData::Txt(txt_chunks(&service, &service.nodes[0]).expect("txt")),
            )],
            ..dns::Message::default()
        };
        let entries = RwLock::new(BTreeMap::new());
        let remote_seen = RwLock::new(BTreeMap::new());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let watchers = Mutex::new(vec![tx]);
        let from: SocketAddr = "127.0.0.1:9001".parse().expect("address");
        ingest(&packet, from, &entries, &remote_seen, &watchers, "micro.");
        ingest(&packet, from, &entries, &remote_seen, &watchers, "micro.");
        let entries = entries.read();
        let service = entries.get("greeter/1.0.0").expect("service");
        assert_eq!(service.nodes.len(), 1);
        assert_eq!(service.nodes[0].id, "greeter-1");
        drop(entries);

        let event = rx.try_recv().expect("create event");
        assert_eq!(event.kind, EventType::Create);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn ingest_resolves_srv_target_and_emits_update_and_delete() {
        let service = service();
        let instance = format!("greeter-1.{}", service_type(&service.name, "micro."));
        let host = "rust-host.local.";
        let packet = |ttl: u32, address: Ipv4Addr| dns::Message {
            answers: vec![
                Record::new(
                    instance.clone(),
                    TYPE_SRV,
                    ttl,
                    RData::Srv {
                        priority: 0,
                        weight: 0,
                        port: 9001,
                        target: host.to_owned(),
                    },
                ),
                Record::new(
                    instance.clone(),
                    TYPE_TXT,
                    ttl,
                    RData::Txt(txt_chunks(&service, &service.nodes[0]).expect("txt")),
                ),
                Record::new(host, TYPE_A, ttl, RData::A(address)),
            ],
            ..dns::Message::default()
        };
        let entries = RwLock::new(BTreeMap::new());
        let remote_seen = RwLock::new(BTreeMap::new());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let watchers = Mutex::new(vec![tx]);
        let from: SocketAddr = "127.0.0.1:5353".parse().expect("address");

        ingest(
            &packet(120, Ipv4Addr::new(192, 0, 2, 10)),
            from,
            &entries,
            &remote_seen,
            &watchers,
            "micro.",
        );
        let created = rx.try_recv().expect("create event");
        assert_eq!(created.kind, EventType::Create);
        assert_eq!(
            entries.read()["greeter/1.0.0"].nodes[0].address,
            "192.0.2.10:9001"
        );

        ingest(
            &packet(120, Ipv4Addr::new(192, 0, 2, 10)),
            from,
            &entries,
            &remote_seen,
            &watchers,
            "micro.",
        );
        assert!(rx.try_recv().is_err());

        ingest(
            &packet(120, Ipv4Addr::new(192, 0, 2, 11)),
            from,
            &entries,
            &remote_seen,
            &watchers,
            "micro.",
        );
        let updated = rx.try_recv().expect("update event");
        assert_eq!(updated.kind, EventType::Update);
        assert_eq!(
            entries.read()["greeter/1.0.0"].nodes[0].address,
            "192.0.2.11:9001"
        );

        ingest(
            &packet(0, Ipv4Addr::new(192, 0, 2, 11)),
            from,
            &entries,
            &remote_seen,
            &watchers,
            "micro.",
        );
        let deleted = rx.try_recv().expect("delete event");
        assert_eq!(deleted.kind, EventType::Delete);
        assert!(!entries.read().contains_key("greeter/1.0.0"));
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
        let subscriber = MdnsRegistry::with_options(options.clone());
        let lister = MdnsRegistry::with_options(options);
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

        let listed = tokio::time::timeout(Duration::from_secs(3), lister.list_services())
            .await
            .expect("list timeout")
            .expect("list");
        assert!(listed.iter().any(|service| service.name == "greeter"));
    }
}
