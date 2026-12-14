//! Shared multi-version registry watcher diffing.

use std::collections::BTreeMap;

use micro_core::{
    registry::{Event, EventType, Node, Service},
    util::{unique_id, unix_seconds},
};

pub(crate) fn diff_services(
    prefix: &str,
    last: &BTreeMap<String, Service>,
    current: Vec<Service>,
) -> (Vec<Event>, BTreeMap<String, Service>) {
    let current: BTreeMap<String, Service> = current
        .into_iter()
        .map(|service| (service.version.clone(), service))
        .collect();
    let mut events = Vec::new();

    for (version, service) in &current {
        match last.get(version) {
            None => events.push(event(prefix, EventType::Create, service.clone())),
            Some(previous) if previous != service => {
                let removed: Vec<Node> = previous
                    .nodes
                    .iter()
                    .filter(|old| !service.nodes.iter().any(|new| new.id == old.id))
                    .cloned()
                    .collect();
                if !removed.is_empty() {
                    let mut deleted = previous.clone();
                    deleted.nodes = removed;
                    events.push(event(prefix, EventType::Delete, deleted));
                }
                events.push(event(prefix, EventType::Update, service.clone()));
            }
            Some(_) => {}
        }
    }

    for (version, service) in last {
        if !current.contains_key(version) {
            events.push(event(prefix, EventType::Delete, service.clone()));
        }
    }

    (events, current)
}

fn event(prefix: &str, kind: EventType, service: Service) -> Event {
    Event {
        id: unique_id(prefix),
        kind,
        timestamp: unix_seconds(),
        service: Some(service),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(version: &str, address: &str) -> Service {
        Service {
            name: "greeter".to_owned(),
            version: version.to_owned(),
            nodes: vec![Node {
                id: format!("{version}-node"),
                address: address.to_owned(),
                ..Node::default()
            }],
            ..Service::default()
        }
    }

    #[test]
    fn initial_snapshot_emits_create_per_version() {
        let (events, snapshot) = diff_services(
            "watch",
            &BTreeMap::new(),
            vec![service("v1", "a"), service("v2", "b")],
        );
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|event| event.kind == EventType::Create));
        assert_eq!(snapshot.len(), 2);
    }

    #[test]
    fn changed_address_emits_update_only() {
        let last = BTreeMap::from([("v1".to_owned(), service("v1", "old"))]);
        let (events, _) = diff_services("watch", &last, vec![service("v1", "new")]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventType::Update);
        assert_eq!(events[0].service.as_ref().unwrap().nodes[0].address, "new");
    }

    #[test]
    fn removed_node_emits_delete_then_update() {
        let mut previous = service("v1", "a");
        previous.nodes.push(Node {
            id: "v1-node-2".to_owned(),
            address: "b".to_owned(),
            ..Node::default()
        });
        let mut current = service("v1", "a");
        current.nodes[0].address = "changed".to_owned();
        let (events, _) = diff_services(
            "watch",
            &BTreeMap::from([("v1".to_owned(), previous)]),
            vec![current],
        );
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, EventType::Delete);
        assert_eq!(events[0].service.as_ref().unwrap().nodes[0].id, "v1-node-2");
        assert_eq!(events[1].kind, EventType::Update);
    }

    #[test]
    fn removed_version_emits_delete() {
        let last = BTreeMap::from([
            ("v1".to_owned(), service("v1", "a")),
            ("v2".to_owned(), service("v2", "b")),
        ]);
        let (events, _) = diff_services("watch", &last, vec![service("v1", "a")]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventType::Delete);
        assert_eq!(events[0].service.as_ref().unwrap().version, "v2");
    }
}
