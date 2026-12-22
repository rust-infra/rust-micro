//! Merging and grouping registry service records.
//!
//! Registry drivers receive overlapping [`Service`] records for the same
//! logical service and must combine nodes, endpoints, and metadata. This
//! module owns that contract so every backend resolves duplicates the same
//! way, while [`MergePolicy`] keeps the deliberate differences explicit.

use std::collections::{BTreeMap, btree_map::Entry};

use super::{Endpoint, Node, Service};

/// How metadata keys present in both records are resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataConflict {
    /// Keep the value already in the target record.
    Keep,
    /// Overwrite it with the incoming value.
    Replace,
}

/// How duplicate endpoints or nodes are combined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DuplicatePolicy {
    /// Keep the entry already in the target record.
    Keep,
    /// Replace it with the incoming entry in place.
    Replace,
    /// Append the incoming entry even when it matches an existing one.
    Append,
}

/// Which node fields identify the same node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeIdentity {
    /// Nodes with the same id are duplicates.
    Id,
    /// Nodes are duplicates only when both id and address match.
    IdAndAddress,
}

/// Rules for merging one service record into another.
///
/// [`Service::merge_from`] leaves the target's `name` and `version` untouched
/// and applies these rules to metadata, endpoints, and nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MergePolicy {
    /// Resolution for metadata keys present in both records.
    pub metadata: MetadataConflict,
    /// Rule for endpoints sharing a name.
    pub endpoints: DuplicatePolicy,
    /// Rule for nodes sharing an identity.
    pub nodes: DuplicatePolicy,
    /// Fields that identify a duplicate node.
    pub node_identity: NodeIdentity,
}

impl MergePolicy {
    /// Keep the first metadata value, endpoint, and node.
    ///
    /// This is the base for policies that preserve existing endpoints and
    /// nodes, such as etcd reads (which override the metadata conflict).
    pub const KEEP_EXISTING: Self = Self {
        metadata: MetadataConflict::Keep,
        endpoints: DuplicatePolicy::Keep,
        nodes: DuplicatePolicy::Keep,
        node_identity: NodeIdentity::Id,
    };

    /// Let incoming metadata, endpoints, and nodes replace existing entries.
    ///
    /// Matches NATS registration and query aggregation.
    pub const REPLACE_EXISTING: Self = Self {
        metadata: MetadataConflict::Replace,
        endpoints: DuplicatePolicy::Replace,
        nodes: DuplicatePolicy::Replace,
        node_identity: NodeIdentity::Id,
    };

    /// Keep the first metadata and endpoints, and append every node.
    ///
    /// Matches Consul health entries, where each entry contributes one node.
    pub const APPEND_NODES: Self = Self {
        metadata: MetadataConflict::Keep,
        endpoints: DuplicatePolicy::Keep,
        nodes: DuplicatePolicy::Append,
        node_identity: NodeIdentity::Id,
    };

    /// Merge records across service versions for node selection.
    ///
    /// Keeps the first metadata and endpoint, and only treats nodes with the
    /// same id and address as duplicates so instances from different versions
    /// remain selectable.
    pub const CROSS_VERSION: Self = Self {
        metadata: MetadataConflict::Keep,
        endpoints: DuplicatePolicy::Keep,
        nodes: DuplicatePolicy::Keep,
        node_identity: NodeIdentity::IdAndAddress,
    };
}

impl Service {
    /// Merges another record's metadata, endpoints, and nodes into this one.
    ///
    /// `name` and `version` are not changed; see [`group_records`] for
    /// grouping records by those fields.
    pub fn merge_from(&mut self, incoming: Self, policy: MergePolicy) {
        merge_metadata(&mut self.metadata, incoming.metadata, policy.metadata);
        merge_endpoints(&mut self.endpoints, incoming.endpoints, policy.endpoints);
        merge_nodes(
            &mut self.nodes,
            incoming.nodes,
            policy.nodes,
            policy.node_identity,
        );
    }
}

fn merge_metadata(
    target: &mut BTreeMap<String, String>,
    incoming: BTreeMap<String, String>,
    conflict: MetadataConflict,
) {
    match conflict {
        MetadataConflict::Keep => {
            for (key, value) in incoming {
                target.entry(key).or_insert(value);
            }
        }
        MetadataConflict::Replace => target.extend(incoming),
    }
}

fn merge_endpoints(target: &mut Vec<Endpoint>, incoming: Vec<Endpoint>, policy: DuplicatePolicy) {
    for endpoint in incoming {
        match policy {
            DuplicatePolicy::Append => target.push(endpoint),
            DuplicatePolicy::Keep => {
                if target.iter().all(|known| known.name != endpoint.name) {
                    target.push(endpoint);
                }
            }
            DuplicatePolicy::Replace => {
                if let Some(current) = target.iter_mut().find(|known| known.name == endpoint.name) {
                    *current = endpoint;
                } else {
                    target.push(endpoint);
                }
            }
        }
    }
}

fn merge_nodes(
    target: &mut Vec<Node>,
    incoming: Vec<Node>,
    policy: DuplicatePolicy,
    identity: NodeIdentity,
) {
    for node in incoming {
        match policy {
            DuplicatePolicy::Append => target.push(node),
            DuplicatePolicy::Keep => {
                if !target.iter().any(|known| same_node(known, &node, identity)) {
                    target.push(node);
                }
            }
            DuplicatePolicy::Replace => {
                if let Some(current) = target
                    .iter_mut()
                    .find(|known| same_node(known, &node, identity))
                {
                    *current = node;
                } else {
                    target.push(node);
                }
            }
        }
    }
}

fn same_node(left: &Node, right: &Node, identity: NodeIdentity) -> bool {
    match identity {
        NodeIdentity::Id => left.id == right.id,
        NodeIdentity::IdAndAddress => left.id == right.id && left.address == right.address,
    }
}

/// Groups records by `key` and merges records that share a key.
///
/// The first record for each key seeds the group unchanged; later records are
/// merged into it with `policy`. The map is ordered by key.
pub fn group_records<I, K, F>(records: I, key: F, policy: MergePolicy) -> BTreeMap<K, Service>
where
    I: IntoIterator<Item = Service>,
    K: Ord,
    F: Fn(&Service) -> K,
{
    let mut groups: BTreeMap<K, Service> = BTreeMap::new();
    for service in records {
        let group = key(&service);
        match groups.entry(group) {
            Entry::Vacant(slot) => {
                slot.insert(service);
            }
            Entry::Occupied(mut slot) => slot.get_mut().merge_from(service, policy),
        }
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, address: &str) -> Node {
        Node {
            id: id.to_owned(),
            address: address.to_owned(),
            ..Node::default()
        }
    }

    fn endpoint(name: &str, request: &str) -> Endpoint {
        Endpoint {
            name: name.to_owned(),
            request: Some(super::super::Value::new(request, "Request")),
            ..Endpoint::default()
        }
    }

    #[test]
    fn keep_existing_keeps_first_metadata_endpoints_and_nodes() {
        let mut target = Service {
            name: "greeter".to_owned(),
            version: "v1".to_owned(),
            metadata: BTreeMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), "2".to_owned()),
            ]),
            endpoints: vec![endpoint("A", "OldRequest"), endpoint("B", "BRequest")],
            nodes: vec![
                node("node-1", "127.0.0.1:1001"),
                node("node-2", "127.0.0.1:1002"),
            ],
        };
        let incoming = Service {
            name: "ignored".to_owned(),
            version: "v2".to_owned(),
            metadata: BTreeMap::from([
                ("a".to_owned(), "override".to_owned()),
                ("c".to_owned(), "3".to_owned()),
            ]),
            endpoints: vec![endpoint("A", "NewRequest"), endpoint("C", "CRequest")],
            nodes: vec![
                node("node-1", "127.0.0.1:9999"),
                node("node-3", "127.0.0.1:1003"),
            ],
        };

        target.merge_from(incoming, MergePolicy::KEEP_EXISTING);

        assert_eq!(target.name, "greeter");
        assert_eq!(target.version, "v1");
        assert_eq!(target.metadata["a"], "1");
        assert_eq!(target.metadata["b"], "2");
        assert_eq!(target.metadata["c"], "3");
        assert_eq!(
            target.endpoint("A").unwrap().request.as_ref().unwrap().name,
            "OldRequest"
        );
        assert!(target.endpoint("C").is_some());
        assert_eq!(target.nodes[0].address, "127.0.0.1:1001");
        assert_eq!(
            target
                .nodes
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["node-1", "node-2", "node-3"]
        );
    }

    #[test]
    fn replace_existing_resolves_duplicates_in_place() {
        let mut target = Service {
            metadata: BTreeMap::from([("a".to_owned(), "1".to_owned())]),
            endpoints: vec![endpoint("A", "OldRequest"), endpoint("B", "BRequest")],
            nodes: vec![
                node("node-1", "127.0.0.1:1001"),
                node("node-2", "127.0.0.1:1002"),
            ],
            ..Service::default()
        };
        let incoming = Service {
            metadata: BTreeMap::from([("a".to_owned(), "2".to_owned())]),
            endpoints: vec![endpoint("C", "CRequest"), endpoint("A", "NewRequest")],
            nodes: vec![
                node("node-3", "127.0.0.1:1003"),
                node("node-1", "127.0.0.1:2001"),
            ],
            ..Service::default()
        };

        target.merge_from(incoming, MergePolicy::REPLACE_EXISTING);

        assert_eq!(target.metadata["a"], "2");
        assert_eq!(
            target
                .endpoints
                .iter()
                .map(|endpoint| endpoint.name.as_str())
                .collect::<Vec<_>>(),
            ["A", "B", "C"]
        );
        assert_eq!(
            target.endpoint("A").unwrap().request.as_ref().unwrap().name,
            "NewRequest"
        );
        assert_eq!(target.nodes[0].id, "node-1");
        assert_eq!(target.nodes[0].address, "127.0.0.1:2001");
        assert_eq!(
            target
                .nodes
                .iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            ["node-1", "node-2", "node-3"]
        );
    }

    #[test]
    fn cross_version_keeps_the_same_node_id_at_different_addresses() {
        let mut target = Service {
            name: "greeter".to_owned(),
            nodes: vec![node("node-1", "127.0.0.1:1001")],
            metadata: BTreeMap::from([("a".to_owned(), "first".to_owned())]),
            endpoints: vec![endpoint("A", "FirstRequest")],
            ..Service::default()
        };
        let incoming = Service {
            name: "greeter".to_owned(),
            version: "v2".to_owned(),
            nodes: vec![
                node("node-1", "127.0.0.1:2001"),
                node("node-1", "127.0.0.1:1001"),
                node("node-2", "127.0.0.1:2002"),
            ],
            metadata: BTreeMap::from([("a".to_owned(), "second".to_owned())]),
            endpoints: vec![endpoint("A", "SecondRequest")],
        };

        target.merge_from(incoming, MergePolicy::CROSS_VERSION);

        assert_eq!(target.version, "");
        assert_eq!(target.metadata["a"], "first");
        assert_eq!(
            target.endpoint("A").unwrap().request.as_ref().unwrap().name,
            "FirstRequest"
        );
        assert_eq!(
            target
                .nodes
                .iter()
                .map(|node| (node.id.as_str(), node.address.as_str()))
                .collect::<Vec<_>>(),
            [
                ("node-1", "127.0.0.1:1001"),
                ("node-1", "127.0.0.1:2001"),
                ("node-2", "127.0.0.1:2002"),
            ]
        );
    }

    #[test]
    fn append_nodes_keeps_first_service_fields_and_all_nodes() {
        let mut target = Service {
            name: "greeter".to_owned(),
            version: "v1".to_owned(),
            metadata: BTreeMap::from([("a".to_owned(), "1".to_owned())]),
            endpoints: vec![endpoint("A", "FirstRequest")],
            nodes: vec![node("node-1", "127.0.0.1:1001")],
        };
        let incoming = Service {
            name: "other".to_owned(),
            version: "v2".to_owned(),
            metadata: BTreeMap::from([("a".to_owned(), "2".to_owned())]),
            endpoints: vec![endpoint("A", "SecondRequest")],
            nodes: vec![
                node("node-1", "127.0.0.1:1001"),
                node("node-2", "127.0.0.1:1002"),
            ],
        };

        target.merge_from(incoming, MergePolicy::APPEND_NODES);

        assert_eq!(target.name, "greeter");
        assert_eq!(target.version, "v1");
        assert_eq!(target.metadata["a"], "1");
        assert_eq!(
            target.endpoint("A").unwrap().request.as_ref().unwrap().name,
            "FirstRequest"
        );
        assert_eq!(target.nodes.len(), 3);
    }

    #[test]
    fn group_records_groups_versions_without_mixing_nodes() {
        let groups = group_records(
            [
                Service {
                    name: "greeter".to_owned(),
                    version: "v1".to_owned(),
                    metadata: BTreeMap::from([("region".to_owned(), "eu".to_owned())]),
                    nodes: vec![node("v1-node", "127.0.0.1:1001")],
                    ..Service::default()
                },
                Service {
                    name: "greeter".to_owned(),
                    version: "v1".to_owned(),
                    metadata: BTreeMap::from([("region".to_owned(), "us".to_owned())]),
                    nodes: vec![node("v1-node-2", "127.0.0.1:1002")],
                    ..Service::default()
                },
                Service {
                    name: "greeter".to_owned(),
                    version: "v2".to_owned(),
                    nodes: vec![node("v2-node", "127.0.0.1:2001")],
                    ..Service::default()
                },
            ],
            |service| service.version.clone(),
            MergePolicy {
                metadata: MetadataConflict::Replace,
                ..MergePolicy::KEEP_EXISTING
            },
        );

        assert_eq!(groups.len(), 2);
        assert_eq!(groups["v1"].metadata["region"], "us");
        assert_eq!(groups["v1"].nodes.len(), 2);
        assert_eq!(groups["v2"].nodes[0].address, "127.0.0.1:2001");
    }

    #[test]
    fn group_records_by_name_and_version_keeps_services_separate() {
        let groups = group_records(
            [
                Service {
                    name: "greeter".to_owned(),
                    version: "latest".to_owned(),
                    nodes: vec![node("a", "127.0.0.1:1001")],
                    ..Service::default()
                },
                Service {
                    name: "echo".to_owned(),
                    version: "latest".to_owned(),
                    nodes: vec![node("b", "127.0.0.1:2001")],
                    ..Service::default()
                },
            ],
            |service| (service.name.clone(), service.version.clone()),
            MergePolicy::KEEP_EXISTING,
        );

        assert_eq!(groups.len(), 2);
        assert_eq!(
            groups[&("echo".to_owned(), "latest".to_owned())].nodes[0].id,
            "b"
        );
        assert_eq!(
            groups[&("greeter".to_owned(), "latest".to_owned())].nodes[0].id,
            "a"
        );
    }
}
