//! Minimal DNS wire codec for DNS-SD (RFC 1035 / RFC 6763).
//!
//! Only what mDNS registration and browsing needs: name encoding with pointer
//! decompression, and the record types `go-micro` uses — `A`, `AAAA`, `PTR`,
//! `SRV`, `TXT`. The wire format is handled by `hickory-proto`; this module maps
//! it onto the small model below.

use std::net::{Ipv4Addr, Ipv6Addr};

use hickory_proto::{
    op::{
        Message as HickoryMessage, MessageType, Metadata, OpCode, Query as HickoryQuery,
        ResponseCode,
    },
    rr::{
        DNSClass, Name, RData as HickoryRData, Record as HickoryRecord, RecordType,
        rdata::{A, AAAA, NULL, PTR, SRV, TXT},
    },
    serialize::binary::{BinEncodable, BinEncoder, NameEncoding},
};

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
/// Any record type.
pub const TYPE_ANY: u16 = 255;
/// `IN` class.
pub const CLASS_IN: u16 = 1;

/// DNS header flag: response.
pub const FLAG_RESPONSE: u16 = 0x8000;
/// DNS header flag: authoritative answer.
pub const FLAG_AUTHORITATIVE: u16 = 0x0400;

const MDNS: &str = "go.micro.registry.mdns";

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

fn wire_name(name: &str) -> Result<Name> {
    let labels = name
        .split('.')
        .filter(|label| !label.is_empty())
        .map(|label| &label.as_bytes()[..label.len().min(63)]);
    Name::from_labels(labels)
        .map_err(|error| Error::bad_request(MDNS, format!("invalid DNS name {name:?}: {error}")))
}

fn name_text(name: &Name) -> String {
    name.to_utf8().trim_end_matches('.').to_owned()
}

impl Message {
    /// Encodes the message.
    ///
    /// # Errors
    /// Fails when a name or record cannot be represented in a DNS packet.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut message = HickoryMessage::new(self.id, MessageType::Query, OpCode::Query);
        message.metadata = metadata_from_flags(self.id, self.flags);
        message.queries = self
            .questions
            .iter()
            .map(question_to_hickory)
            .collect::<Result<Vec<_>>>()?;
        message.answers = self
            .answers
            .iter()
            .map(record_to_hickory)
            .collect::<Result<Vec<_>>>()?;
        message.additionals = self
            .additionals
            .iter()
            .map(record_to_hickory)
            .collect::<Result<Vec<_>>>()?;

        let mut buffer = Vec::with_capacity(512);
        let mut encoder = BinEncoder::new(&mut buffer);
        encoder.set_name_encoding(NameEncoding::Uncompressed);
        message
            .emit(&mut encoder)
            .map_err(|error| Error::internal_server_error(MDNS, error.to_string()))?;
        Ok(buffer)
    }

    /// Decodes a message.
    ///
    /// # Errors
    /// Fails on truncated or malformed packets.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let message = HickoryMessage::from_vec(bytes)
            .map_err(|error| Error::bad_request(MDNS, error.to_string()))?;

        Ok(Self {
            id: message.metadata.id,
            flags: flags_from_metadata(&message.metadata),
            questions: message.queries.iter().map(question_from_hickory).collect(),
            answers: message
                .answers
                .iter()
                .map(record_from_hickory)
                .collect::<Result<Vec<_>>>()?,
            additionals: message
                .additionals
                .iter()
                .map(record_from_hickory)
                .collect::<Result<Vec<_>>>()?,
        })
    }

    /// Whether this packet is a response.
    #[must_use]
    pub fn is_response(&self) -> bool {
        self.flags & FLAG_RESPONSE != 0
    }
}

fn metadata_from_flags(id: u16, flags: u16) -> Metadata {
    let message_type = if flags & FLAG_RESPONSE != 0 {
        MessageType::Response
    } else {
        MessageType::Query
    };
    let mut metadata = Metadata::new(
        id,
        message_type,
        OpCode::from_u8(((flags >> 11) & 0x0F) as u8),
    );
    metadata.authoritative = flags & FLAG_AUTHORITATIVE != 0;
    metadata.truncation = flags & 0x0200 != 0;
    metadata.recursion_desired = flags & 0x0100 != 0;
    metadata.recursion_available = flags & 0x0080 != 0;
    metadata.authentic_data = flags & 0x0020 != 0;
    metadata.checking_disabled = flags & 0x0010 != 0;
    metadata.response_code = ResponseCode::from_low((flags & 0x000F) as u8);
    metadata
}

fn flags_from_metadata(metadata: &Metadata) -> u16 {
    let mut flags = u16::from(u8::from(metadata.op_code)) << 11;
    if metadata.message_type == MessageType::Response {
        flags |= FLAG_RESPONSE;
    }
    if metadata.authoritative {
        flags |= FLAG_AUTHORITATIVE;
    }
    if metadata.truncation {
        flags |= 0x0200;
    }
    if metadata.recursion_desired {
        flags |= 0x0100;
    }
    if metadata.recursion_available {
        flags |= 0x0080;
    }
    if metadata.authentic_data {
        flags |= 0x0020;
    }
    if metadata.checking_disabled {
        flags |= 0x0010;
    }
    flags | u16::from(metadata.response_code.low())
}

fn question_to_hickory(question: &Question) -> Result<HickoryQuery> {
    let mut query =
        HickoryQuery::query(wire_name(&question.name)?, RecordType::from(question.qtype));
    query.set_mdns_unicast_response(question.unicast_response);
    Ok(query)
}

fn question_from_hickory(question: &HickoryQuery) -> Question {
    Question {
        name: name_text(question.name()),
        qtype: u16::from(question.query_type()),
        unicast_response: question.mdns_unicast_response(),
    }
}

fn record_to_hickory(record: &Record) -> Result<HickoryRecord> {
    let mut target = HickoryRecord::from_rdata(
        wire_name(&record.name)?,
        record.ttl,
        rdata_to_hickory(record.rtype, &record.data)?,
    );
    target.dns_class = DNSClass::IN;
    Ok(target)
}

fn record_from_hickory(record: &HickoryRecord) -> Result<Record> {
    Ok(Record::new(
        name_text(&record.name),
        u16::from(record.record_type()),
        record.ttl,
        rdata_from_hickory(&record.data)?,
    ))
}

fn rdata_to_hickory(rtype: u16, data: &RData) -> Result<HickoryRData> {
    let natural_type = match data {
        RData::A(_) => TYPE_A,
        RData::Aaaa(_) => TYPE_AAAA,
        RData::Ptr(_) => TYPE_PTR,
        RData::Srv { .. } => TYPE_SRV,
        RData::Txt(_) => TYPE_TXT,
        RData::Raw(_) => rtype,
    };

    let encoded = match data {
        RData::A(address) => HickoryRData::A(A(*address)),
        RData::Aaaa(address) => HickoryRData::AAAA(AAAA(*address)),
        RData::Ptr(target) => HickoryRData::PTR(PTR(wire_name(target)?)),
        RData::Srv {
            priority,
            weight,
            port,
            target,
        } => HickoryRData::SRV(SRV::new(*priority, *weight, *port, wire_name(target)?)),
        RData::Txt(entries) => {
            let entries: Vec<Box<[u8]>> = if entries.is_empty() {
                vec![Vec::new().into_boxed_slice()]
            } else {
                entries
                    .iter()
                    .map(|entry| entry[..entry.len().min(255)].to_vec().into_boxed_slice())
                    .collect()
            };
            HickoryRData::TXT(
                TXT::try_new(entries.into_iter())
                    .map_err(|error| Error::bad_request(MDNS, error.to_string()))?,
            )
        }
        RData::Raw(raw) => HickoryRData::Unknown {
            code: RecordType::from(rtype),
            rdata: if raw.is_empty() {
                NULL::new()
            } else {
                NULL::with(raw.clone())
            },
        },
    };

    if natural_type == rtype {
        return Ok(encoded);
    }

    let mut buffer = Vec::new();
    let mut encoder = BinEncoder::new(&mut buffer);
    encoder.set_name_encoding(NameEncoding::Uncompressed);
    encoded
        .emit(&mut encoder)
        .map_err(|error| Error::internal_server_error(MDNS, error.to_string()))?;
    Ok(HickoryRData::Unknown {
        code: RecordType::from(rtype),
        rdata: if buffer.is_empty() {
            NULL::new()
        } else {
            NULL::with(buffer)
        },
    })
}

fn rdata_from_hickory(data: &HickoryRData) -> Result<RData> {
    Ok(match data {
        HickoryRData::A(address) => RData::A(address.0),
        HickoryRData::AAAA(address) => RData::Aaaa(address.0),
        HickoryRData::PTR(target) => RData::Ptr(name_text(&target.0)),
        HickoryRData::SRV(record) => RData::Srv {
            priority: record.priority,
            weight: record.weight,
            port: record.port,
            target: name_text(&record.target),
        },
        HickoryRData::TXT(record) => {
            RData::Txt(record.txt_data.iter().map(|entry| entry.to_vec()).collect())
        }
        HickoryRData::Unknown { rdata, .. } => RData::Raw(rdata.anything.clone()),
        other => RData::Raw(rdata_bytes(other)?),
    })
}

fn rdata_bytes(data: &HickoryRData) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    let mut encoder = BinEncoder::new(&mut buffer);
    encoder.set_name_encoding(NameEncoding::Uncompressed);
    data.emit(&mut encoder)
        .map_err(|error| Error::bad_request(MDNS, error.to_string()))?;
    Ok(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_bytes(hex: &str) -> Vec<u8> {
        assert_eq!(hex.len() % 2, 0, "hex fixture must contain whole bytes");
        (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("hex fixture"))
            .collect()
    }

    fn golden_query() -> Message {
        Message {
            questions: vec![Question {
                name: "_services._dns-sd._udp.micro".to_owned(),
                qtype: TYPE_PTR,
                unicast_response: false,
            }],
            ..Message::default()
        }
    }

    fn golden_response() -> Message {
        Message {
            id: 0x1234,
            flags: FLAG_RESPONSE | FLAG_AUTHORITATIVE,
            answers: vec![
                Record::new(
                    "_greeter._tcp.micro",
                    TYPE_PTR,
                    120,
                    RData::Ptr("greeter-1._greeter._tcp.micro".to_owned()),
                ),
                Record::new(
                    "greeter-1._greeter._tcp.micro",
                    TYPE_SRV,
                    120,
                    RData::Srv {
                        priority: 0,
                        weight: 0,
                        port: 9001,
                        target: "rust-micro-host.micro".to_owned(),
                    },
                ),
                Record::new(
                    "rust-micro-host.micro",
                    TYPE_A,
                    120,
                    RData::A(Ipv4Addr::new(127, 0, 0, 1)),
                ),
                Record::new(
                    "greeter-1._greeter._tcp.micro",
                    TYPE_TXT,
                    120,
                    RData::Txt(vec![b"abc".to_vec(), b"def".to_vec()]),
                ),
            ],
            additionals: vec![Record::new(
                "extra.local",
                TYPE_AAAA,
                60,
                RData::Aaaa(Ipv6Addr::LOCALHOST),
            )],
            ..Message::default()
        }
    }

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
        let bytes = message.encode().expect("encode");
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

        let bytes = message.encode().expect("encode");
        let decoded = Message::decode(&bytes).expect("decode");
        assert_eq!(decoded.answers, message.answers);
    }

    #[test]
    fn rejects_truncated_packets() {
        assert!(Message::decode(&[0, 1, 2]).is_err());
    }

    #[test]
    fn preserves_header_flags_and_unicast_response() {
        let flags = FLAG_RESPONSE
            | FLAG_AUTHORITATIVE
            | 0x2800
            | 0x0200
            | 0x0100
            | 0x0080
            | 0x0020
            | 0x0010
            | 0x0003;
        let message = Message {
            id: 0x4321,
            flags,
            questions: vec![Question {
                name: "_greeter._tcp.local".to_owned(),
                qtype: TYPE_PTR,
                unicast_response: true,
            }],
            ..Message::default()
        };

        let decoded = Message::decode(&message.encode().expect("encode")).expect("decode");
        assert_eq!(decoded.id, message.id);
        assert_eq!(decoded.flags, flags);
        assert_eq!(decoded.questions, message.questions);
    }

    #[test]
    fn empty_and_oversized_txt_entries_keep_wire_behavior() {
        let message = Message {
            answers: vec![
                Record::new("empty.local", TYPE_TXT, 60, RData::Txt(Vec::new())),
                Record::new(
                    "long.local",
                    TYPE_TXT,
                    60,
                    RData::Txt(vec![vec![b'a'; 300]]),
                ),
            ],
            ..Message::default()
        };

        let decoded = Message::decode(&message.encode().expect("encode")).expect("decode");
        assert_eq!(decoded.answers[0].data, RData::Txt(vec![Vec::new()]));
        assert_eq!(decoded.answers[1].data, RData::Txt(vec![vec![b'a'; 255]]));
    }

    #[test]
    fn unknown_record_types_stay_raw() {
        let message = Message {
            answers: vec![Record::new("x.local", 99, 60, RData::Raw(vec![1, 2, 3]))],
            ..Message::default()
        };

        let decoded = Message::decode(&message.encode().expect("encode")).expect("decode");
        assert_eq!(decoded.answers, message.answers);
    }

    #[test]
    fn record_type_wins_over_mismatched_payload() {
        let message = Message {
            answers: vec![Record::new(
                "x.local",
                99,
                60,
                RData::A(Ipv4Addr::LOCALHOST),
            )],
            ..Message::default()
        };

        let decoded = Message::decode(&message.encode().expect("encode")).expect("decode");
        assert_eq!(decoded.answers[0].rtype, 99);
        assert_eq!(decoded.answers[0].data, RData::Raw(vec![127, 0, 0, 1]));
    }

    #[test]
    fn decodes_compressed_names() {
        let mut bytes = vec![
            0, 0, // id
            0x84, 0x00, // response + authoritative
            0, 1, // questions
            0, 1, // answers
            0, 0, // authorities
            0, 0, // additionals
        ];
        for (len, label) in [
            (8_u8, b"_greeter".as_slice()),
            (4, b"_tcp".as_slice()),
            (5, b"local".as_slice()),
        ] {
            bytes.push(len);
            bytes.extend_from_slice(label);
        }
        bytes.push(0);
        bytes.extend_from_slice(&TYPE_PTR.to_be_bytes());
        bytes.extend_from_slice(&CLASS_IN.to_be_bytes());

        bytes.extend_from_slice(&[0xC0, 0x0C]); // owner name pointer to offset 12
        bytes.extend_from_slice(&TYPE_PTR.to_be_bytes());
        bytes.extend_from_slice(&CLASS_IN.to_be_bytes());
        bytes.extend_from_slice(&120_u32.to_be_bytes());
        bytes.extend_from_slice(&6_u16.to_be_bytes()); // "svc" + pointer
        bytes.push(3);
        bytes.extend_from_slice(b"svc");
        bytes.extend_from_slice(&[0xC0, 0x0C]);

        let decoded = Message::decode(&bytes).expect("decode");
        assert_eq!(decoded.questions[0].name, "_greeter._tcp.local");
        assert_eq!(decoded.answers[0].name, "_greeter._tcp.local");
        assert_eq!(
            decoded.answers[0].data,
            RData::Ptr("svc._greeter._tcp.local".to_owned())
        );
    }

    #[test]
    fn query_matches_pinned_wire_bytes() {
        let message = golden_query();
        let golden = hex_bytes(
            "000000000001000000000000095f7365727669636573075f646e732d7364045f756470056d6963726f00000c0001",
        );

        assert_eq!(message.encode().expect("encode"), golden);
        assert_eq!(Message::decode(&golden).expect("decode"), message);
    }

    #[test]
    fn response_matches_pinned_wire_bytes() {
        let message = golden_response();
        let golden = hex_bytes(
            "123484000000000400000001085f67726565746572045f746370056d6963726f00000c000100000078001f09677265657465722d31085f67726565746572045f746370056d6963726f0009677265657465722d31085f67726565746572045f746370056d6963726f000021000100000078001d0000000023290f727573742d6d6963726f2d686f7374056d6963726f000f727573742d6d6963726f2d686f7374056d6963726f00000100010000007800047f00000109677265657465722d31085f67726565746572045f746370056d6963726f00001000010000007800080361626303646566056578747261056c6f63616c00001c00010000003c001000000000000000000000000000000001",
        );

        assert_eq!(message.encode().expect("encode"), golden);
        assert_eq!(Message::decode(&golden).expect("decode"), message);
    }
}
