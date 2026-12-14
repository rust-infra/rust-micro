//! Client-side load balancing over registry nodes.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;

use crate::{
    errors::{Error, Result},
    registry::{Node, Service},
};

/// Picks a node for a request.
#[async_trait]
pub trait Selector: Send + Sync + 'static {
    /// Chooses a node from the service's healthy set.
    async fn select(&self, service: &Service) -> Result<Node>;
    /// Reports the outcome of a call so the selector can update its view.
    async fn mark(&self, node: &Node, ok: bool);
    /// Driver name.
    fn string(&self) -> String;
}

/// Uniformly random selection.
#[derive(Clone, Copy, Debug, Default)]
pub struct RandomSelector;

#[async_trait]
impl Selector for RandomSelector {
    async fn select(&self, service: &Service) -> Result<Node> {
        use rand::seq::IndexedRandom;
        let node = service
            .nodes
            .choose(&mut rand::rng())
            .cloned()
            .ok_or_else(|| {
                Error::not_found(
                    "go.micro.selector",
                    format!("service {} has no nodes", service.name),
                )
            })?;
        tracing::debug!(
            micro.service = %service.name,
            micro.node = %node.address,
            "node selected"
        );
        Ok(node)
    }

    async fn mark(&self, _node: &Node, _ok: bool) {}

    fn string(&self) -> String {
        "random".to_owned()
    }
}

/// Round-robin selection.
#[derive(Clone, Debug, Default)]
pub struct RoundRobinSelector {
    cursor: Arc<Mutex<BTreeMap<String, usize>>>,
}

#[async_trait]
impl Selector for RoundRobinSelector {
    async fn select(&self, service: &Service) -> Result<Node> {
        if service.nodes.is_empty() {
            return Err(Error::not_found(
                "go.micro.selector",
                format!("service {} has no nodes", service.name),
            ));
        }
        let mut cursors = self.cursor.lock();
        let cursor = cursors.entry(service.name.clone()).or_insert_with(|| {
            use rand::Rng as _;
            rand::rng().random_range(0..usize::MAX)
        });
        let index = *cursor % service.nodes.len();
        let chosen = service.nodes[index].clone();
        *cursor = cursor.wrapping_add(1);
        tracing::debug!(
            micro.service = %service.name,
            micro.node = %chosen.address,
            "node selected"
        );
        Ok(chosen)
    }

    async fn mark(&self, _node: &Node, _ok: bool) {}

    fn string(&self) -> String {
        "roundrobin".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service() -> Service {
        Service {
            name: "greeter".to_owned(),
            nodes: vec![
                Node {
                    id: "1".to_owned(),
                    address: "127.0.0.1:1".to_owned(),
                    ..Node::default()
                },
                Node {
                    id: "2".to_owned(),
                    address: "127.0.0.1:2".to_owned(),
                    ..Node::default()
                },
            ],
            ..Service::default()
        }
    }

    #[tokio::test]
    async fn round_robin_cycles() {
        let selector = RoundRobinSelector::default();
        let first = selector.select(&service()).await.expect("select");
        let second = selector.select(&service()).await.expect("select");
        assert_ne!(first.address, second.address);
    }

    #[tokio::test]
    async fn empty_service_is_not_found() {
        let err = RandomSelector
            .select(&Service::default())
            .await
            .expect_err("empty");
        assert_eq!(err.code, 404);

        let err = RoundRobinSelector::default()
            .select(&Service::default())
            .await
            .expect_err("empty round robin");
        assert_eq!(err.code, 404);
    }
}
