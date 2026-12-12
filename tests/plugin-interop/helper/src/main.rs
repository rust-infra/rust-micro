//! Helper process used by the Go <-> Rust plugin interoperability matrix.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use micro_core::{
    broker::{Broker, Message, SubscribeOptions, handler},
    errors::{Error, Result},
    registry::{Endpoint, Node, RegisterOptions, Registry, Service, WatchOptions},
};
use micro_plugins::{
    consul::ConsulRegistry, etcd::EtcdRegistry, kafka::KafkaBroker, nats::NatsBroker,
    rabbitmq::RabbitBroker, redis::RedisBroker,
};
use tokio::sync::mpsc;

fn arg(args: &[String], name: &str) -> Result<String> {
    args.iter()
        .position(|value| value == name)
        .and_then(|index| args.get(index + 1))
        .cloned()
        .ok_or_else(|| Error::bad_request("plugin.interop", format!("missing {name}")))
}

fn optional_arg(args: &[String], name: &str, default: &str) -> String {
    args.iter()
        .position(|value| value == name)
        .and_then(|index| args.get(index + 1))
        .cloned()
        .unwrap_or_else(|| default.to_owned())
}

fn broker(args: &[String]) -> Result<Arc<dyn Broker>> {
    let kind = arg(args, "--broker")?;
    let address = arg(args, "--address")?;
    match kind.as_str() {
        "nats" => Ok(Arc::new(NatsBroker::new(address))),
        "redis" => Ok(Arc::new(RedisBroker::new(address))),
        "rabbitmq" => Ok(Arc::new(RabbitBroker::new(address))),
        "kafka" => Ok(Arc::new(KafkaBroker::new(&[address]))),
        other => Err(Error::bad_request(
            "plugin.interop",
            format!("unknown broker {other}"),
        )),
    }
}

fn registry(args: &[String]) -> Result<Arc<dyn Registry>> {
    let kind = arg(args, "--registry")?;
    let address = arg(args, "--address")?;
    match kind.as_str() {
        "consul" => Ok(Arc::new(ConsulRegistry::new(&[address]))),
        "etcd" => Ok(Arc::new(EtcdRegistry::new(&[address]))),
        other => Err(Error::bad_request(
            "plugin.interop",
            format!("unknown registry {other}"),
        )),
    }
}

fn service(args: &[String]) -> Result<Service> {
    let name = arg(args, "--service")?;
    let node_id = arg(args, "--node-id")?;
    let node_address = arg(args, "--node-address")?;
    let mut metadata = BTreeMap::new();
    if let Some(value) = args
        .iter()
        .position(|value| value == "--metadata")
        .and_then(|index| args.get(index + 1))
        && let Some((key, value)) = value.split_once('=')
    {
        metadata.insert(key.to_owned(), value.to_owned());
    }
    let mut nodes = vec![Node {
        id: node_id,
        address: node_address,
        metadata,
        ..Node::default()
    }];
    let second_id = optional_arg(args, "--second-node-id", "");
    let second_address = optional_arg(args, "--second-node-address", "");
    if !second_id.is_empty() && !second_address.is_empty() {
        nodes.push(Node {
            id: second_id,
            address: second_address,
            ..Node::default()
        });
    }
    Ok(Service {
        name: name.clone(),
        version: optional_arg(args, "--version", "latest"),
        endpoints: vec![Endpoint {
            name: format!("{name}.Plugin"),
            ..Endpoint::default()
        }],
        nodes,
        ..Service::default()
    })
}

async fn broker_subscribe(args: &[String]) -> Result<()> {
    let broker = broker(args)?;
    let topic = arg(args, "--topic")?;
    let queue = args
        .iter()
        .position(|value| value == "--queue")
        .and_then(|index| args.get(index + 1))
        .cloned();
    let durable = args.iter().any(|value| value == "--durable");
    let count = optional_arg(args, "--count", "1")
        .parse::<usize>()
        .map_err(|err| Error::bad_request("plugin.interop", err.to_string()))?;
    broker.connect().await?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe_with(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event);
                }
            }),
            SubscribeOptions { queue, durable },
        )
        .await?;
    println!("READY");
    for _ in 0..count {
        let event = tokio::time::timeout(Duration::from_secs(15), rx.recv())
            .await
            .map_err(|_| Error::timeout("plugin.interop", "timed out waiting for broker event"))?
            .ok_or_else(|| Error::service_unavailable("plugin.interop", "subscription closed"))?;
        println!("TOPIC:{}", event.topic);
        println!(
            "MICRO_TOPIC:{}",
            event.message.header_get("Micro-Topic").unwrap_or("")
        );
        println!(
            "HEADER:{}",
            event.message.header_get("X-Interop").unwrap_or("")
        );
        println!("BODY:{}", String::from_utf8_lossy(&event.message.body));
    }
    Ok(())
}

async fn broker_publish(args: &[String]) -> Result<()> {
    let broker = broker(args)?;
    broker.connect().await?;
    let topic = arg(args, "--topic")?;
    let body = arg(args, "--body")?;
    let mut header = BTreeMap::new();
    if let Some(value) = args
        .iter()
        .position(|value| value == "--header")
        .and_then(|index| args.get(index + 1))
        && let Some((key, value)) = value.split_once('=')
    {
        header.insert(key.to_owned(), value.to_owned());
    }
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from(body),
                header,
                ..Message::default()
            },
        )
        .await?;
    Ok(())
}

async fn registry_register(args: &[String]) -> Result<()> {
    let registry = registry(args)?;
    let ttl = optional_arg(args, "--ttl", "0")
        .parse::<u64>()
        .map_err(|err| Error::bad_request("plugin.interop", err.to_string()))?;
    registry
        .register(
            service(args)?,
            RegisterOptions {
                ttl,
                ..RegisterOptions::default()
            },
        )
        .await?;
    println!("OK");
    Ok(())
}

async fn registry_get(args: &[String]) -> Result<()> {
    let registry = registry(args)?;
    let name = arg(args, "--service")?;
    let service = registry.get_service(&name).await?;
    println!(
        "{}",
        serde_json::to_string(&service)
            .map_err(|err| Error::internal_server_error("plugin.interop", err.to_string()))?
    );
    Ok(())
}

async fn registry_get_all(args: &[String]) -> Result<()> {
    let registry = registry(args)?;
    let name = arg(args, "--service")?;
    let services = registry.get_services(&name).await?;
    println!(
        "{}",
        serde_json::to_string(&services)
            .map_err(|err| Error::internal_server_error("plugin.interop", err.to_string()))?
    );
    Ok(())
}

async fn registry_list(args: &[String]) -> Result<()> {
    let registry = registry(args)?;
    let services = registry.list_services().await?;
    println!(
        "{}",
        serde_json::to_string(&services)
            .map_err(|err| Error::internal_server_error("plugin.interop", err.to_string()))?
    );
    Ok(())
}

async fn registry_watch(args: &[String]) -> Result<()> {
    let registry = registry(args)?;
    let service = optional_arg(args, "--service", "");
    let count = optional_arg(args, "--count", "1")
        .parse::<usize>()
        .map_err(|err| Error::bad_request("plugin.interop", err.to_string()))?;
    let mut watcher = registry
        .watch(WatchOptions {
            service,
            ..WatchOptions::default()
        })
        .await?;
    println!("READY");
    for _ in 0..count {
        let event = tokio::time::timeout(Duration::from_secs(15), watcher.next())
            .await
            .map_err(|_| Error::timeout("plugin.interop", "timed out waiting for registry event"))??
            .ok_or_else(|| Error::service_unavailable("plugin.interop", "watcher closed"))?;
        println!(
            "EVENT:{}",
            serde_json::to_string(&event)
                .map_err(|err| Error::internal_server_error("plugin.interop", err.to_string()))?
        );
    }
    Ok(())
}

async fn registry_deregister(args: &[String]) -> Result<()> {
    let registry = registry(args)?;
    registry.deregister(service(args)?).await?;
    println!("OK");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = args.first().cloned().ok_or_else(|| {
        Error::bad_request(
            "plugin.interop",
            "usage: plugin-interop <broker-subscribe|broker-publish|registry-register|registry-get|registry-get-all|registry-list|registry-watch|registry-deregister> ...",
        )
    })?;
    match command.as_str() {
        "broker-subscribe" => broker_subscribe(&args).await,
        "broker-publish" => broker_publish(&args).await,
        "registry-register" => registry_register(&args).await,
        "registry-get" => registry_get(&args).await,
        "registry-get-all" => registry_get_all(&args).await,
        "registry-list" => registry_list(&args).await,
        "registry-watch" => registry_watch(&args).await,
        "registry-deregister" => registry_deregister(&args).await,
        other => Err(Error::bad_request(
            "plugin.interop",
            format!("unknown command {other}"),
        )),
    }
}
