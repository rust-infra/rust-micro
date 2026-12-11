//! Minimal DNS wire codec for DNS-SD (RFC 1035 / RFC 6763).
//!
//! Only what mDNS registration and browsing needs: name encoding with pointer
//! decompression, and the record types `go-micro` uses — `A`, `AAAA`, `PTR`,
//! `SRV`, `TXT`.

use std::net::{Ipv4Addr, Ipv6Addr};

use crate::errors::{Error, Result};

/// `A` record.
pub const TYPE_A: u16 = 1;
/// `PTR` record.
pub const TYPE_PTR: u16 = 12;
/// `TXT` record.
pub const TYPE_TXT: u16 = 16;
/// `AAAA` record.
pub const TYPE_AAAA: u16 = 28;
/// `SRV` record.
pub const TYPE_SRV: u16 = 33;
/// `IN` class.
pub const CLASS_IN: u16 = 1;

/// DNS header flag: response.
pub const FLAG_RESPONSE: u16 = 0x8000;
/// DNS header flag: authoritative answer.
pub const FLAG_AUTHORITATIVE: u16 = 0x0400;

/// Record payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RData {
    /// IPv4 address.
    A(Ipv4Addr),
    /// IPv6 address.
    Aaaa(Ipv6Addr),
    /// Domain name pointer.
    Ptr(String),
    /// Service locator.
    Srv {
        /// Priority.
        priority: u16,
        /// Weight.
        weight: u16,
        /// Port.
        port: u16,
        /// Target host name.
        target: String,
    },
    /// Text strings, one per entry.
    Txt(Vec<Vec<u8>>),
    /// Anything else, kept opaque.
    Raw(Vec<u8>),
}

/// A resource record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// Owner name.
    pub name: String,
    /// Record type.
    pub rtype: u16,
    /// Time to live in seconds; `0` means goodbye.
    pub ttl: u32,
    /// Payload.
    pub data: RData,
}

impl Record {
    /// Builds a record.
    #[must_use]
    pub fn new(name: impl Into<String>, rtype: u16, ttl: u32, data: RData) -> Self {
        Self {
            name: name.into(),
            rtype,
            ttl,
            data,
        }
    }
}

/// A question.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Question {
    /// Name being queried.
    pub name: String,
    /// Record type.
    pub qtype: u16,
    /// Whether the querier prefers a unicast response (the QU bit).
    pub unicast_response: bool,
}

/// A DNS message.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// Message id; `0` for mDNS.
    pub id: u16,
    /// Header flags.
    pub flags: u16,
    /// Questions.
    pub questions: Vec<Question>,
    /// Answers.
    pub answers: Vec<Record>,
    /// Additional records.
    pub additionals: Vec<Record>,
}

fn write_name(out: &mut Vec<u8>, name: &str) {
    for label in name.split('.').filter(|label| !label.is_empty()) {
        let bytes = label.as_bytes();
        let len = bytes.len().min(63);
        out.push(u8::try_from(len).unwrap_or(63));
        out.extend_from_slice(&bytes[..len]);
    }
    out.push(0);
}

fn read_name(bytes: &[u8], cursor: &mut usize) -> Result<String> {
    let mut labels: Vec<String> = Vec::new();
    let mut position = *cursor;
    let mut jumped = false;
    let mut hops = 0_usize;

    loop {
        if position >= bytes.len() {
            return Err(Error::bad_request(
                "go.micro.registry.mdns",
                "truncated name",
            ));
        }
        if hops > 32 {
            return Err(Error::bad_request(
                "go.micro.registry.mdns",
                "DNS compression loop",
            ));
        }
        let len = bytes[position];
        if len == 0 {
            position += 1;
            if !jumped {
                *cursor = position;
            }
            break;
        }
        if len & 0xC0 == 0xC0 {
            if position + 1 >= bytes.len() {
                return Err(Error::bad_request(
                    "go.micro.registry.mdns",
                    "truncated pointer",
                ));
            }
            let pointer = (usize::from(len & 0x3F) << 8) | usize::from(bytes[position + 1]);
            if !jumped {
                *cursor = position + 2;
            }
            jumped = true;
            hops += 1;
            position = pointer;
            continue;
        }
        let len = usize::from(len);
        let start = position + 1;
        let end = start + len;
        if end > bytes.len() {
            return Err(Error::bad_request(
                "go.micro.registry.mdns",
                "truncated label",
            ));
        }
        labels.push(String::from_utf8_lossy(&bytes[start..end]).into_owned());
        position = end;
    }

    Ok(labels.join("."))
}

impl Message {
    /// Encodes the message.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(512);
        out.extend_from_slice(&self.id.to_be_bytes());
        out.extend_from_slice(&self.flags.to_be_bytes());
        let questions = u16::try_from(self.questions.len()).unwrap_or(u16::MAX);
        let answers = u16::try_from(self.answers.len()).unwrap_or(u16::MAX);
        let additionals = u16::try_from(self.additionals.len()).unwrap_or(u16::MAX);
        out.extend_from_slice(&questions.to_be_bytes());
        out.extend_from_slice(&answers.to_be_bytes());
        out.extend_from_slice(&0_u16.to_be_bytes());
        out.extend_from_slice(&additionals.to_be_bytes());

        for question in &self.questions {
            write_name(&mut out, &question.name);
            out.extend_from_slice(&question.qtype.to_be_bytes());
            let qclass = if question.unicast_response {
                CLASS_IN | 0x8000
            } else {
                CLASS_IN
            };
            out.extend_from_slice(&qclass.to_be_bytes());
        }

        for record in self.answers.iter().chain(self.additionals.iter()) {
            write_name(&mut out, &record.name);
            out.extend_from_slice(&record.rtype.to_be_bytes());
            out.extend_from_slice(&CLASS_IN.to_be_bytes());
            out.extend_from_slice(&record.ttl.to_be_bytes());

            let mut rdata = Vec::new();
            match &record.data {
                RData::A(address) => rdata.extend_from_slice(&address.octets()),
                RData::Aaaa(address) => rdata.extend_from_slice(&address.octets()),
                RData::Ptr(target) => write_name(&mut rdata, target),
                RData::Srv {
                    priority,
                    weight,
                    port,
                    target,
                } => {
                    rdata.extend_from_slice(&priority.to_be_bytes());
                    rdata.extend_from_slice(&weight.to_be_bytes());
                    rdata.extend_from_slice(&port.to_be_bytes());
                    write_name(&mut rdata, target);
                }
                RData::Txt(entries) => {
                    for entry in entries {
                        let len = entry.len().min(255);
                        rdata.push(u8::try_from(len).unwrap_or(255));
                        rdata.extend_from_slice(&entry[..len]);
                    }
                    if entries.is_empty() {
                        rdata.push(0);
                    }
                }
                RData::Raw(raw) => rdata.extend_from_slice(raw),
            }

            out.extend_from_slice(&u16::try_from(rdata.len()).unwrap_or(u16::MAX).to_be_bytes());
            out.extend_from_slice(&rdata);
        }

        out
    }

    /// Decodes a message.
    ///
    /// # Errors
    /// Fails on truncated or malformed packets.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 12 {
            return Err(Error::bad_request(
                "go.micro.registry.mdns",
                "packet too short",
            ));
        }
        let id = u16::from_be_bytes([bytes[0], bytes[1]]);
        let flags = u16::from_be_bytes([bytes[2], bytes[3]]);
        let qd = usize::from(u16::from_be_bytes([bytes[4], bytes[5]]));
        let an = usize::from(u16::from_be_bytes([bytes[6], bytes[7]]));
        let ns = usize::from(u16::from_be_bytes([bytes[8], bytes[9]]));
        let ar = usize::from(u16::from_be_bytes([bytes[10], bytes[11]]));

        let mut cursor = 12;
        let mut questions = Vec::with_capacity(qd);
        for _ in 0..qd {
            let name = read_name(bytes, &mut cursor)?;
            if cursor + 4 > bytes.len() {
                return Err(Error::bad_request(
                    "go.micro.registry.mdns",
                    "truncated question",
                ));
            }
            let qtype = u16::from_be_bytes([bytes[cursor], bytes[cursor + 1]]);
            let qclass = u16::from_be_bytes([bytes[cursor + 2], bytes[cursor + 3]]);
            cursor += 4;
            questions.push(Question {
                name,
                qtype,
                unicast_response: qclass & 0x8000 != 0,
            });
        }

        let total = an + ns + ar;
        let mut records: Vec<Record> = Vec::with_capacity(total);
        for _ in 0..total {
            let name = read_name(bytes, &mut cursor)?;
            if cursor + 10 > bytes.len() {
                return Err(Error::bad_request(
                    "go.micro.registry.mdns",
                    "truncated record",
                ));
            }
            let rtype = u16::from_be_bytes([bytes[cursor], bytes[cursor + 1]]);
            let ttl = u32::from_be_bytes([
                bytes[cursor + 4],
                bytes[cursor + 5],
                bytes[cursor + 6],
                bytes[cursor + 7],
            ]);
            let length = usize::from(u16::from_be_bytes([bytes[cursor + 8], bytes[cursor + 9]]));
            cursor += 10;
            let end = cursor + length;
            if end > bytes.len() {
                return Err(Error::bad_request(
                    "go.micro.registry.mdns",
                    "truncated rdata",
                ));
            }
            let data = decode_rdata(bytes, cursor, end, rtype)?;
            cursor = end;
            records.push(Record::new(name, rtype, ttl, data));
        }

        let answers = records.iter().take(an).cloned().collect();
        let additionals = records.iter().skip(an + ns).cloned().collect();

        Ok(Self {
            id,
            flags,
            questions,
            answers,
            additionals,
        })
    }

    /// Whether this packet is a response.
    #[must_use]
    pub fn is_response(&self) -> bool {
        self.flags & FLAG_RESPONSE != 0
    }
}

fn decode_rdata(bytes: &[u8], start: usize, end: usize, rtype: u16) -> Result<RData> {
    let raw = &bytes[start..end];
    match rtype {
        TYPE_A if raw.len() == 4 => Ok(RData::A(Ipv4Addr::new(raw[0], raw[1], raw[2], raw[3]))),
        TYPE_AAAA if raw.len() == 16 => {
            let mut octets = [0_u8; 16];
            octets.copy_from_slice(raw);
            Ok(RData::Aaaa(Ipv6Addr::from(octets)))
        }
        TYPE_PTR => {
            let mut cursor = start;
            let name = read_name(bytes, &mut cursor)?;
            Ok(RData::Ptr(name))
        }
        TYPE_SRV if raw.len() >= 7 => {
            let priority = u16::from_be_bytes([raw[0], raw[1]]);
            let weight = u16::from_be_bytes([raw[2], raw[3]]);
            let port = u16::from_be_bytes([raw[4], raw[5]]);
            let mut cursor = start + 6;
            let target = read_name(bytes, &mut cursor)?;
            Ok(RData::Srv {
                priority,
                weight,
                port,
                target,
            })
        }
        TYPE_TXT => {
            let mut entries = Vec::new();
            let mut index = 0;
            while index < raw.len() {
                let len = usize::from(raw[index]);
                let from = index + 1;
                let to = (from + len).min(raw.len());
                entries.push(raw[from..to].to_vec());
                index = to;
            }
            Ok(RData::Txt(entries))
        }
        _ => Ok(RData::Raw(raw.to_vec())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_decodes_a_query() {
        let message = Message {
            questions: vec![Question {
                name: "_services._dns-sd._udp.local".to_owned(),
                qtype: TYPE_PTR,
                unicast_response: false,
            }],
            ..Message::default()
        };
        let bytes = message.encode();
        let decoded = Message::decode(&bytes).expect("decode");
        assert_eq!(decoded.questions, message.questions);
    }

    #[test]
    fn encodes_and_decodes_records() {
        let message = Message {
            flags: FLAG_RESPONSE | FLAG_AUTHORITATIVE,
            answers: vec![
                Record::new(
                    "_greeter._tcp.local",
                    TYPE_PTR,
                    120,
                    RData::Ptr("greeter-1._greeter._tcp.local".to_owned()),
                ),
                Record::new(
                    "greeter-1._greeter._tcp.local",
                    TYPE_SRV,
                    120,
                    RData::Srv {
                        priority: 0,
                        weight: 0,
                        port: 9001,
                        target: "host.local".to_owned(),
                    },
                ),
                Record::new(
                    "host.local",
                    TYPE_A,
                    120,
                    RData::A(Ipv4Addr::new(127, 0, 0, 1)),
                ),
                Record::new(
                    "greeter-1._greeter._tcp.local",
                    TYPE_TXT,
                    120,
                    RData::Txt(vec![b"abc".to_vec(), b"def".to_vec()]),
                ),
            ],
            ..Message::default()
        };

        let bytes = message.encode();
        let decoded = Message::decode(&bytes).expect("decode");
        assert_eq!(decoded.answers, message.answers);
    }

    #[test]
    fn rejects_truncated_packets() {
        assert!(Message::decode(&[0, 1, 2]).is_err());
    }
}
