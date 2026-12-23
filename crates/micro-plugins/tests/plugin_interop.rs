//! M5 infrastructure interoperability tests.
//!
//! Tests that need an external service are enabled by
//! `MICRO_PLUGIN_INTEROP=1` and the URLs documented in
//! `tests/plugin-interop/run.sh`. SQLite and the in-process gRPC transport run
//! without infrastructure.

#![cfg(any(
    feature = "consul",
    feature = "etcd",
    feature = "grpc",
    feature = "kafka",
    feature = "nats",
    feature = "rabbitmq",
    feature = "redis",
    feature = "sql"
))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

#[allow(dead_code)]
fn enabled() -> bool {
    std::env::var("MICRO_PLUGIN_INTEROP").is_ok()
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

#[allow(dead_code)]
fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    format!("plugin-{prefix}-{}-{nanos}", std::process::id())
}

#[allow(dead_code)]
async fn receive<T>(receiver: &mut tokio::sync::mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .expect("timed out waiting for message")
        .expect("subscription closed")
}

#[cfg(any(
    feature = "consul",
    feature = "etcd",
    feature = "nats",
    feature = "rabbitmq"
))]
struct TcpProxy {
    addr: std::net::SocketAddr,
    disconnect: tokio::sync::watch::Sender<u64>,
    paused: tokio::sync::watch::Sender<bool>,
    _paused_rx: tokio::sync::watch::Receiver<bool>,
    listener: tokio::task::JoinHandle<()>,
}

#[cfg(any(
    feature = "consul",
    feature = "etcd",
    feature = "nats",
    feature = "rabbitmq"
))]
impl TcpProxy {
    async fn start(target: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let addr = listener.local_addr().expect("proxy address");
        let (disconnect, _) = tokio::sync::watch::channel(0_u64);
        let (paused, paused_rx) = tokio::sync::watch::channel(false);
        let sender = disconnect.clone();
        let paused_flag = paused.clone();
        let listener_task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                if *paused_flag.borrow() {
                    drop(inbound);
                    continue;
                }
                let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await else {
                    continue;
                };
                let mut generation = sender.subscribe();
                let current = *generation.borrow();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = wait_generation(&mut generation, current) => {}
                    }
                });
            }
        });
        Self {
            addr,
            disconnect,
            paused,
            _paused_rx: paused_rx,
            listener: listener_task,
        }
    }

    fn pause(&self) {
        let _ = self.paused.send(true);
        self.disconnect_all();
    }

    fn disconnect_all(&self) {
        self.disconnect.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }
}

#[cfg(any(
    feature = "consul",
    feature = "etcd",
    feature = "nats",
    feature = "rabbitmq"
))]
impl Drop for TcpProxy {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

#[cfg(any(
    feature = "consul",
    feature = "etcd",
    feature = "nats",
    feature = "rabbitmq"
))]
async fn wait_generation(generation: &mut tokio::sync::watch::Receiver<u64>, current: u64) {
    loop {
        if *generation.borrow() != current {
            return;
        }
        if generation.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(any(
    feature = "consul",
    feature = "etcd",
    feature = "nats",
    feature = "rabbitmq"
))]
fn tcp_target(url: &str, default_port: u16) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split('/').next().unwrap_or(rest);
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    if host_port.contains(':') {
        host_port.to_owned()
    } else {
        format!("{host_port}:{default_port}")
    }
}

#[cfg(feature = "consul")]
fn http_url_via_proxy(url: &str, addr: std::net::SocketAddr) -> String {
    let (scheme, rest) = url.split_once("://").expect("http scheme");
    let path = rest
        .split_once('/')
        .map(|(_, path)| format!("/{path}"))
        .unwrap_or_default();
    format!("{scheme}://{addr}{path}")
}

#[cfg(feature = "rabbitmq")]
fn amqp_url_via_proxy(url: &str, addr: std::net::SocketAddr) -> String {
    let (scheme, rest) = url.split_once("://").expect("amqp scheme");
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, Some(path)),
        None => (rest, None),
    };
    let userinfo = authority.rsplit_once('@').map(|(userinfo, _)| userinfo);
    let mut proxied = format!("{scheme}://");
    if let Some(userinfo) = userinfo {
        proxied.push_str(userinfo);
        proxied.push('@');
    }
    proxied.push_str(&addr.to_string());
    if let Some(path) = path {
        proxied.push('/');
        proxied.push_str(path);
    }
    proxied
}

#[cfg(feature = "consul")]
#[tokio::test]
async fn consul_registry_roundtrip() {
    if !enabled() {
        return;
    }
    use micro_core::registry::{Endpoint, Node, RegisterOptions, Registry, Service};
    use micro_plugins::consul::ConsulRegistry;

    let registry = ConsulRegistry::new(&[env_or("MICRO_CONSUL_URL", "http://127.0.0.1:8500")]);
    let service = Service {
        name: "plugin-consul".to_owned(),
        version: "v1".to_owned(),
        endpoints: vec![Endpoint {
            name: "Plugin.Check".to_owned(),
            ..Endpoint::default()
        }],
        nodes: vec![Node {
            id: format!("plugin-consul-{}", std::process::id()),
            address: "127.0.0.1:19001".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    registry
        .register(service.clone(), RegisterOptions::default())
        .await
        .expect("register");
    let found = registry.get_service("plugin-consul").await.expect("get");
    assert_eq!(found.nodes[0].address, "127.0.0.1:19001");
    registry.deregister(service).await.expect("deregister");
}

#[cfg(feature = "consul")]
#[tokio::test]
async fn consul_warning_nodes_are_discovered() {
    if !enabled() {
        return;
    }
    use micro_core::registry::Registry;
    use micro_plugins::consul::ConsulRegistry;

    let registry = ConsulRegistry::new(&[env_or("MICRO_CONSUL_URL", "http://127.0.0.1:8500")]);
    let base = registry.base().to_owned();
    let name = format!("plugin-consul-health-{}", std::process::id());
    let id = format!("{name}-node");
    let client = reqwest::Client::new();
    client
        .put(format!("{base}/v1/agent/service/register"))
        .json(&serde_json::json!({
            "Name": name,
            "ID": id,
            "Address": "127.0.0.1",
            "Port": 19003,
            "Check": {"TTL": "60s", "Status": "passing"},
        }))
        .send()
        .await
        .expect("register")
        .error_for_status()
        .expect("register status");

    client
        .put(format!("{base}/v1/agent/check/warn/service:{id}"))
        .send()
        .await
        .expect("warn")
        .error_for_status()
        .expect("warn status");
    let mut visible = false;
    for _ in 0..20 {
        if registry.get_service(&name).await.is_ok() {
            visible = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(visible, "warning node must remain discoverable like Go");

    client
        .put(format!("{base}/v1/agent/check/fail/service:{id}"))
        .send()
        .await
        .expect("fail")
        .error_for_status()
        .expect("fail status");
    let mut removed = false;
    for _ in 0..20 {
        match registry.get_service(&name).await {
            Err(err) if err.code == 404 => {
                removed = true;
                break;
            }
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    assert!(removed, "critical node must be hidden like Go");

    client
        .put(format!("{base}/v1/agent/service/deregister/{id}"))
        .send()
        .await
        .expect("deregister")
        .error_for_status()
        .expect("deregister status");
}

#[cfg(feature = "consul")]
#[tokio::test]
async fn consul_empty_service_address_uses_node_address() {
    if !enabled() {
        return;
    }
    use micro_core::registry::Registry;
    use micro_plugins::consul::ConsulRegistry;

    let registry = ConsulRegistry::new(&[env_or("MICRO_CONSUL_URL", "http://127.0.0.1:8500")]);
    let base = registry.base().to_owned();
    let name = format!("plugin-consul-node-{}", std::process::id());
    let id = format!("{name}-node");
    let client = reqwest::Client::new();
    client
        .put(format!("{base}/v1/agent/service/register"))
        .json(&serde_json::json!({
            "Name": name,
            "ID": id,
            "Port": 19004,
        }))
        .send()
        .await
        .expect("register")
        .error_for_status()
        .expect("register status");

    let mut found = None;
    for _ in 0..20 {
        if let Ok(service) = registry.get_service(&name).await {
            found = Some(service);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let service = found.expect("service with empty address");
    let address = &service.nodes[0].address;
    let (host, port) = address.rsplit_once(':').expect("host:port");
    assert!(
        !host.is_empty(),
        "node address fallback must supply a host: {address}"
    );
    assert_eq!(port, "19004");

    client
        .put(format!("{base}/v1/agent/service/deregister/{id}"))
        .send()
        .await
        .expect("deregister")
        .error_for_status()
        .expect("deregister status");
}

#[cfg(feature = "consul")]
#[tokio::test]
async fn consul_service_watcher_retries_transient_errors() {
    if !enabled() {
        return;
    }
    use std::sync::Arc;

    use micro_core::registry::{Node, RegisterOptions, Registry, Service, WatchOptions};
    use micro_plugins::consul::ConsulRegistry;

    let url = env_or("MICRO_CONSUL_URL", "http://127.0.0.1:8500");
    let proxy = TcpProxy::start(tcp_target(&url, 8500)).await;
    let registry = Arc::new(ConsulRegistry::new(&[http_url_via_proxy(&url, proxy.addr)]));
    let name = unique("consul-watch-retry");
    let service = Service {
        name: name.clone(),
        version: "v1".to_owned(),
        nodes: vec![Node {
            id: format!("{name}-node"),
            address: "127.0.0.1:19020".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    registry
        .register(service.clone(), RegisterOptions::default())
        .await
        .expect("register");
    let mut watcher = registry
        .watch(WatchOptions {
            service: name.clone(),
            ..WatchOptions::default()
        })
        .await
        .expect("watch");

    proxy.pause();
    let paused = proxy.paused.clone();
    let update_registry = Arc::clone(&registry);
    let mut updated = service.clone();
    updated.nodes[0].address = "127.0.0.1:19021".to_owned();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = paused.send(false);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = update_registry
            .register(updated, RegisterOptions::default())
            .await;
    });

    let event = tokio::time::timeout(Duration::from_secs(10), watcher.next())
        .await
        .expect("timed out waiting for consul watch retry")
        .expect("consul watch returned transient error")
        .expect("consul watch event");
    let event_service = event.service.expect("event service");
    assert_eq!(event_service.name, name);
    assert_eq!(event_service.nodes[0].address, "127.0.0.1:19021");

    registry.deregister(service).await.expect("deregister");
    watcher.stop().await.expect("stop");
}

#[cfg(feature = "consul")]
#[tokio::test]
async fn consul_watch_all_retries_without_surfacing_errors() {
    if !enabled() {
        return;
    }
    use std::sync::Arc;

    use micro_core::registry::{EventType, Node, RegisterOptions, Registry, Service, WatchOptions};
    use micro_plugins::consul::ConsulRegistry;

    let url = env_or("MICRO_CONSUL_URL", "http://127.0.0.1:8500");
    let proxy = TcpProxy::start(tcp_target(&url, 8500)).await;
    let registry = Arc::new(ConsulRegistry::new(&[http_url_via_proxy(&url, proxy.addr)]));
    let mut watcher = registry
        .watch(WatchOptions::default())
        .await
        .expect("watch");
    let name = unique("consul-watch-all-retry");
    let service = Service {
        name: name.clone(),
        version: "v1".to_owned(),
        nodes: vec![Node {
            id: format!("{name}-node"),
            address: "127.0.0.1:19022".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    let cleanup = service.clone();

    proxy.pause();
    let paused = proxy.paused.clone();
    let update_registry = Arc::clone(&registry);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = paused.send(false);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = update_registry
            .register(service, RegisterOptions::default())
            .await;
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), watcher.next())
            .await
            .expect("timed out waiting for consul watch-all")
            .expect("consul watch-all returned transient error")
            .expect("consul watch-all event");
        if event
            .service
            .as_ref()
            .is_some_and(|service| service.name == name)
        {
            assert_eq!(event.kind, EventType::Create);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "did not observe the new service"
        );
    }

    registry.deregister(cleanup).await.expect("deregister");
    watcher.stop().await.expect("stop");
}

#[cfg(feature = "etcd")]
#[tokio::test]
async fn etcd_registry_roundtrip() {
    if !enabled() {
        return;
    }
    use micro_core::registry::{Node, RegisterOptions, Registry, Service};
    use micro_plugins::etcd::EtcdRegistry;

    let registry = EtcdRegistry::new(&[env_or("MICRO_ETCD_URL", "http://127.0.0.1:2379")]);
    let service = Service {
        name: "plugin-etcd".to_owned(),
        version: "v1".to_owned(),
        nodes: vec![Node {
            id: format!("plugin-etcd-{}", std::process::id()),
            address: "127.0.0.1:19002".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    registry
        .register(service.clone(), RegisterOptions::default())
        .await
        .expect("register");
    let found = registry.get_service("plugin-etcd").await.expect("get");
    assert_eq!(found.nodes[0].address, "127.0.0.1:19002");
    registry.deregister(service).await.expect("deregister");
}

#[cfg(feature = "etcd")]
#[tokio::test]
async fn etcd_watcher_reconnects_and_resumes_after_disconnect() {
    if !enabled() {
        return;
    }
    use micro_core::registry::{EventType, Node, RegisterOptions, Registry, Service, WatchOptions};
    use micro_plugins::etcd::EtcdRegistry;

    let url = env_or("MICRO_ETCD_URL", "http://127.0.0.1:2379");
    let proxy = TcpProxy::start(tcp_target(&url, 2379)).await;
    let registry = EtcdRegistry::new(&[proxy.addr.to_string()]);
    let name = unique("etcd-watch-reconnect");
    let mut service = Service {
        name: name.clone(),
        version: "v1".to_owned(),
        nodes: vec![Node {
            id: format!("{name}-node"),
            address: "127.0.0.1:19010".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    registry
        .register(service.clone(), RegisterOptions::default())
        .await
        .expect("register");
    let mut watcher = registry
        .watch(WatchOptions {
            service: name.clone(),
            ..WatchOptions::default()
        })
        .await
        .expect("watch");

    service.nodes[0].address = "127.0.0.1:19011".to_owned();
    registry
        .register(service.clone(), RegisterOptions::default())
        .await
        .expect("update before disconnect");
    let event = tokio::time::timeout(Duration::from_secs(5), watcher.next())
        .await
        .expect("watch event before disconnect")
        .expect("watch before disconnect")
        .expect("event before disconnect");
    assert_eq!(event.kind, EventType::Update);

    proxy.disconnect_all();
    tokio::time::sleep(Duration::from_millis(200)).await;

    service.nodes[0].address = "127.0.0.1:19012".to_owned();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match registry
            .register(service.clone(), RegisterOptions::default())
            .await
        {
            Ok(()) => break,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("register during disconnect failed: {err}"),
        }
    }

    loop {
        match tokio::time::timeout(Duration::from_secs(2), watcher.next()).await {
            Ok(Ok(Some(event))) if event.kind == EventType::Update => {
                assert_eq!(
                    event.service.expect("event service").nodes[0].address,
                    "127.0.0.1:19012"
                );
                break;
            }
            Ok(Ok(Some(_))) => {}
            Ok(Ok(None)) => panic!("etcd watch stopped instead of reconnecting"),
            Ok(Err(err)) => panic!("etcd watch failed instead of reconnecting: {err}"),
            Err(_) if tokio::time::Instant::now() < deadline => {}
            Err(_) => panic!("timed out waiting for etcd watch reconnect"),
        }
    }

    registry.deregister(service).await.expect("deregister");
    watcher.stop().await.expect("stop");
}

#[cfg(feature = "redis")]
static REDIS_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(feature = "redis")]
#[tokio::test]
async fn redis_broker_roundtrip() {
    if !enabled() {
        return;
    }
    let _guard = REDIS_TEST_LOCK.lock().await;
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::redis::RedisBroker;

    let broker = RedisBroker::new(env_or("MICRO_REDIS_URL", "redis://127.0.0.1:6379"));
    broker.connect().await.expect("connect");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe(
            "plugin-redis",
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");
    broker
        .publish(
            "plugin-redis",
            Message {
                body: bytes::Bytes::from_static(b"redis"),
                ..Message::default()
            },
        )
        .await
        .expect("publish");
    assert_eq!(receive(&mut rx).await.body, "redis");
}

#[cfg(feature = "redis")]
#[tokio::test]
async fn redis_subscription_reconnects_after_disconnect() {
    if !enabled() {
        return;
    }
    let _guard = REDIS_TEST_LOCK.lock().await;
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::redis::RedisBroker;

    let url = env_or("MICRO_REDIS_URL", "redis://127.0.0.1:6379");
    let broker = RedisBroker::new(url.clone());
    broker.connect().await.expect("connect");
    let topic = unique("plugin-redis-reconnect");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscription = broker
        .subscribe(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"before"),
                ..Message::default()
            },
        )
        .await
        .expect("publish before");
    assert_eq!(receive(&mut rx).await.body, "before");

    let client = redis::Client::open(url.as_str()).expect("redis client");
    let mut connection = client
        .get_multiplexed_async_connection()
        .await
        .expect("admin connection");
    let killed: i64 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("TYPE")
        .arg("pubsub")
        .query_async(&mut connection)
        .await
        .expect("kill pubsub clients");
    assert!(killed >= 1, "expected to kill the subscriber connection");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from_static(b"after"),
                    ..Message::default()
                },
            )
            .await
            .expect("publish after");
        if let Ok(Some(message)) = tokio::time::timeout(Duration::from_millis(250), rx.recv()).await
        {
            assert_eq!(message.body, "after");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "redis subscription did not reconnect"
        );
    }
    subscription.unsubscribe().await.expect("unsubscribe");
}

#[cfg(feature = "redis")]
#[tokio::test]
async fn redis_publish_reconnects_after_disconnect() {
    if !enabled() {
        return;
    }
    let _guard = REDIS_TEST_LOCK.lock().await;
    use micro_core::broker::{Broker, Message};
    use micro_plugins::redis::RedisBroker;

    let url = env_or("MICRO_REDIS_URL", "redis://127.0.0.1:6379");
    let broker = RedisBroker::new(url.clone());
    broker.connect().await.expect("connect");
    let topic = unique("plugin-redis-publish-reconnect");
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"before"),
                ..Message::default()
            },
        )
        .await
        .expect("publish before");

    let client = redis::Client::open(url.as_str()).expect("redis client");
    let mut connection = client
        .get_multiplexed_async_connection()
        .await
        .expect("admin connection");
    let killed: i64 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("TYPE")
        .arg("normal")
        .arg("SKIPME")
        .arg("yes")
        .query_async(&mut connection)
        .await
        .expect("kill normal clients");
    assert!(killed >= 1, "expected to kill the publish connection");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from_static(b"after"),
                    ..Message::default()
                },
            )
            .await
        {
            Ok(()) => break,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("redis publish did not reconnect: {err}"),
        }
    }
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_watch_skips_malformed_payloads() {
    if !enabled() {
        return;
    }
    use micro_core::registry::{EventType, Registry, WatchOptions};
    use micro_plugins::nats::NatsRegistry;

    let url = env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222");
    let registry =
        NatsRegistry::new(std::slice::from_ref(&url)).with_timeout(Duration::from_secs(1));
    let name = unique("nats-watch-malformed");
    let mut watcher = registry
        .watch(WatchOptions {
            service: name.clone(),
            ..WatchOptions::default()
        })
        .await
        .expect("watch");
    let direct = async_nats::connect(url).await.expect("direct");
    direct
        .publish(
            "micro.registry.nats.watch",
            bytes::Bytes::from_static(b"not-json"),
        )
        .await
        .expect("publish malformed");
    let event = serde_json::json!({
        "Service": {"name": name, "version": "v1"},
        "Action": "update"
    });
    direct
        .publish(
            "micro.registry.nats.watch",
            bytes::Bytes::from(serde_json::to_vec(&event).expect("json")),
        )
        .await
        .expect("publish event");
    direct.flush().await.expect("flush events");
    let received = tokio::time::timeout(Duration::from_secs(5), watcher.next())
        .await
        .expect("watch timeout")
        .expect("watch event")
        .expect("watch result");
    assert_eq!(received.kind, EventType::Update);
    assert_eq!(
        received
            .service
            .as_ref()
            .map(|service| service.name.as_str()),
        Some(name.as_str())
    );
    watcher.stop().await.expect("stop watcher");
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_broker_subscribe_after_disconnect_is_rejected() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, handler};
    use micro_plugins::nats::NatsBroker;

    let broker = NatsBroker::new(env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222"));
    broker.connect().await.expect("connect");
    broker.disconnect().await.expect("disconnect");
    let error = match broker
        .subscribe("plugin-nats-disconnected", handler(|_event| async {}))
        .await
    {
        Ok(_) => panic!("subscribe after disconnect should fail"),
        Err(error) => error,
    };
    assert_eq!(error.id, "go.micro.broker.nats");
    assert_eq!(error.code, 503);
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_broker_publish_times_out_while_disconnected() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message};
    use micro_plugins::nats::NatsBroker;

    let url = env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222");
    let proxy = TcpProxy::start(tcp_target(&url, 4222)).await;
    let broker = NatsBroker::new(format!("nats://{}", proxy.addr));
    broker.connect().await.expect("connect");
    let topic = unique("nats-publish-timeout");
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"before"),
                ..Message::default()
            },
        )
        .await
        .expect("publish before");
    proxy.pause();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        broker.publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"blocked"),
                ..Message::default()
            },
        ),
    )
    .await
    .expect("publish should time out instead of hanging");
    let error = result.expect_err("publish while disconnected should fail");
    assert_eq!(error.code, 408);
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_registry_roundtrip_and_watch() {
    if !enabled() {
        return;
    }
    use micro_core::registry::{
        Endpoint, EventType, Node, RegisterOptions, Registry, Service, WatchOptions,
    };
    use micro_plugins::nats::NatsRegistry;

    let registry = NatsRegistry::new(&[env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222")])
        .with_timeout(Duration::from_secs(1));
    let name = unique("nats-registry");
    let mut watcher = registry
        .watch(WatchOptions {
            service: name.clone(),
            ..WatchOptions::default()
        })
        .await
        .expect("watch");
    let v1 = Service {
        name: name.clone(),
        version: "v1".to_owned(),
        endpoints: vec![Endpoint {
            name: format!("{name}.V1"),
            ..Endpoint::default()
        }],
        nodes: vec![Node {
            id: format!("{name}-v1"),
            address: "127.0.0.1:19005".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    let v2 = Service {
        name: name.clone(),
        version: "v2".to_owned(),
        endpoints: vec![Endpoint {
            name: format!("{name}.V2"),
            ..Endpoint::default()
        }],
        nodes: vec![Node {
            id: format!("{name}-v2"),
            address: "127.0.0.1:19006".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    registry
        .register(v1.clone(), RegisterOptions::default())
        .await
        .expect("register v1");
    registry
        .register(v2.clone(), RegisterOptions::default())
        .await
        .expect("register v2");

    let versions = registry.get_services(&name).await.expect("get versions");
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0].version, "v1");
    assert_eq!(versions[1].version, "v2");
    let mut created_versions = Vec::new();
    for _ in 0..2 {
        let created = tokio::time::timeout(Duration::from_secs(2), watcher.next())
            .await
            .expect("watch timeout")
            .expect("watch event")
            .expect("watch result");
        assert_eq!(created.kind, EventType::Create);
        let service = created.service.expect("service");
        assert_eq!(service.name, name);
        created_versions.push(service.version);
    }
    created_versions.sort();
    assert_eq!(created_versions, ["v1", "v2"]);

    let put_registry = NatsRegistry::new(&[env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222")])
        .with_timeout(Duration::from_secs(1))
        .with_register_action("put");
    let v3 = Service {
        name: name.clone(),
        version: "v3".to_owned(),
        endpoints: vec![Endpoint {
            name: format!("{name}.V3"),
            ..Endpoint::default()
        }],
        nodes: vec![Node {
            id: format!("{name}-v3"),
            address: "127.0.0.1:19007".to_owned(),
            ..Node::default()
        }],
        ..Service::default()
    };
    put_registry
        .register(v3, RegisterOptions::default())
        .await
        .expect("register v3 with put action");
    let put = tokio::time::timeout(Duration::from_secs(2), watcher.next())
        .await
        .expect("watch timeout")
        .expect("watch event")
        .expect("watch result");
    assert_eq!(put.kind, EventType::Update);
    assert_eq!(
        put.service.as_ref().map(|service| service.version.as_str()),
        Some("v3")
    );

    registry.deregister(v1).await.expect("deregister v1");
    registry.deregister(v2).await.expect("deregister v2");
    let deleted = tokio::time::timeout(Duration::from_secs(2), watcher.next())
        .await
        .expect("watch timeout")
        .expect("watch event")
        .expect("watch result");
    assert_eq!(deleted.kind, EventType::Delete);
    watcher.stop().await.expect("stop watcher");
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_broker_roundtrip() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::nats::NatsBroker;

    let broker = NatsBroker::new(env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222"));
    broker.connect().await.expect("connect");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe(
            "plugin-nats",
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");
    broker
        .publish(
            "plugin-nats",
            Message {
                body: bytes::Bytes::from_static(b"nats"),
                ..Message::default()
            },
        )
        .await
        .expect("publish");
    assert_eq!(receive(&mut rx).await.body, "nats");
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_wildcard_reports_published_subject() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::nats::NatsBroker;

    let broker = NatsBroker::new(env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222"));
    broker.connect().await.expect("connect");
    let prefix = format!("plugin.nats.wild.{}", std::process::id());
    let pattern = format!("{prefix}.*");
    let published = format!("{prefix}.created");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscription = broker
        .subscribe(
            &pattern,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event);
                }
            }),
        )
        .await
        .expect("subscribe");
    assert_eq!(subscription.topic(), pattern);
    broker
        .publish(
            &published,
            Message {
                body: bytes::Bytes::from_static(b"nats-wildcard"),
                ..Message::default()
            },
        )
        .await
        .expect("publish");
    let event = receive(&mut rx).await;
    assert_eq!(event.topic, published);
    assert_eq!(event.message.body, "nats-wildcard");
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn nats_queue_group_delivers_each_message_once() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, SubscribeOptions, handler};
    use micro_plugins::nats::NatsBroker;

    let broker = NatsBroker::new(env_or("MICRO_NATS_URL", "nats://127.0.0.1:4222"));
    broker.connect().await.expect("connect");
    let topic = unique("nats-queue");
    let queue = unique("nats-group");
    let bodies = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut subscriptions = Vec::new();
    for _ in 0..2 {
        let bodies = std::sync::Arc::clone(&bodies);
        let subscription = broker
            .subscribe_with(
                &topic,
                handler(move |event| {
                    let bodies = std::sync::Arc::clone(&bodies);
                    async move {
                        bodies
                            .lock()
                            .await
                            .push(String::from_utf8_lossy(&event.message.body).into_owned());
                    }
                }),
                SubscribeOptions {
                    queue: Some(queue.clone()),
                    durable: false,
                },
            )
            .await
            .expect("subscribe");
        subscriptions.push(subscription);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    for index in 0..12 {
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from(index.to_string()),
                    ..Message::default()
                },
            )
            .await
            .expect("publish");
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let received = bodies.lock().await.clone();
    assert_eq!(received.len(), 12, "queue group delivered {received:?}");
    let delivered: std::collections::BTreeSet<_> = received.into_iter().collect();
    assert_eq!(delivered.len(), 12);
    for index in 0..12 {
        assert!(delivered.contains(&index.to_string()));
    }
    for subscription in subscriptions {
        subscription.unsubscribe().await.expect("unsubscribe");
    }
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_broker_roundtrip() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::rabbitmq::RabbitBroker;

    let broker = RabbitBroker::new(env_or(
        "MICRO_RABBIT_URL",
        "amqp://guest:guest@127.0.0.1:5672/%2f",
    ));
    broker.connect().await.expect("connect");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe(
            "plugin-rabbit",
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");
    broker
        .publish(
            "plugin-rabbit",
            Message {
                body: bytes::Bytes::from_static(b"rabbit"),
                ..Message::default()
            },
        )
        .await
        .expect("publish");
    assert_eq!(receive(&mut rx).await.body, "rabbit");
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_broker_recovers_after_disconnect() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::rabbitmq::RabbitBroker;

    let url = env_or("MICRO_RABBIT_URL", "amqp://guest:guest@127.0.0.1:5672/%2f");
    let proxy = TcpProxy::start(tcp_target(&url, 5672)).await;
    let broker = RabbitBroker::new(amqp_url_via_proxy(&url, proxy.addr));
    broker.connect().await.expect("connect");
    let topic = unique("rabbit-reconnect");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscription = broker
        .subscribe(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"before"),
                ..Message::default()
            },
        )
        .await
        .expect("publish before");
    assert_eq!(receive(&mut rx).await.body, "before");

    proxy.disconnect_all();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match tokio::time::timeout(
            Duration::from_secs(2),
            broker.publish(
                &topic,
                Message {
                    body: bytes::Bytes::from_static(b"after"),
                    ..Message::default()
                },
            ),
        )
        .await
        {
            Ok(Ok(())) => break,
            Ok(Err(_)) | Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok(Err(err)) => panic!("rabbitmq publish did not reconnect: {err}"),
            Err(_) => panic!("rabbitmq publish timed out while reconnecting"),
        }
    }

    loop {
        let _ = broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from_static(b"after"),
                    ..Message::default()
                },
            )
            .await;
        if let Ok(Some(message)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await
        {
            assert_eq!(message.body, "after");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "rabbitmq subscription did not reconnect"
        );
    }
    subscription.unsubscribe().await.expect("unsubscribe");
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_wildcard_reports_routing_key_and_headers() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::rabbitmq::RabbitBroker;

    let broker = RabbitBroker::new(env_or(
        "MICRO_RABBIT_URL",
        "amqp://guest:guest@127.0.0.1:5672/%2f",
    ));
    broker.connect().await.expect("connect");
    let prefix = format!("plugin.rabbit.wild.{}", std::process::id());
    let pattern = format!("{prefix}.*");
    let published = format!("{prefix}.created");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscription = broker
        .subscribe(
            &pattern,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event);
                }
            }),
        )
        .await
        .expect("subscribe");
    assert_eq!(subscription.topic(), pattern);
    let mut message = Message {
        body: bytes::Bytes::from_static(b"rabbit-wildcard"),
        ..Message::default()
    };
    message.header_set("Micro-Topic", "");
    broker.publish(&published, message).await.expect("publish");
    let event = receive(&mut rx).await;
    assert_eq!(event.topic, published);
    assert_eq!(
        event.message.header_get("Micro-Topic"),
        Some(published.as_str())
    );
    assert_eq!(event.message.body, "rabbit-wildcard");
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_queue_group_delivers_each_message_once() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, SubscribeOptions, handler};
    use micro_plugins::rabbitmq::RabbitBroker;

    let broker = RabbitBroker::new(env_or(
        "MICRO_RABBIT_URL",
        "amqp://guest:guest@127.0.0.1:5672/%2f",
    ));
    broker.connect().await.expect("connect");
    let topic = unique("rabbit-queue");
    let queue = unique("rabbit-group");
    let bodies = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut subscriptions = Vec::new();
    for _ in 0..2 {
        let bodies = std::sync::Arc::clone(&bodies);
        let subscription = broker
            .subscribe_with(
                &topic,
                handler(move |event| {
                    let bodies = std::sync::Arc::clone(&bodies);
                    async move {
                        bodies
                            .lock()
                            .await
                            .push(String::from_utf8_lossy(&event.message.body).into_owned());
                    }
                }),
                SubscribeOptions {
                    queue: Some(queue.clone()),
                    durable: true,
                },
            )
            .await
            .expect("subscribe");
        subscriptions.push(subscription);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    for index in 0..8 {
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from(index.to_string()),
                    ..Message::default()
                },
            )
            .await
            .expect("publish");
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let received = bodies.lock().await.clone();
    assert_eq!(received.len(), 8, "queue group delivered {received:?}");
    let delivered: std::collections::BTreeSet<_> = received.into_iter().collect();
    assert_eq!(delivered.len(), 8);
    for index in 0..8 {
        assert!(delivered.contains(&index.to_string()));
    }
    for subscription in subscriptions {
        subscription.unsubscribe().await.expect("unsubscribe");
    }
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_durable_queue_keeps_messages_across_subscriptions() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, SubscribeOptions, handler};
    use micro_plugins::rabbitmq::RabbitBroker;

    let broker = RabbitBroker::new(env_or(
        "MICRO_RABBIT_URL",
        "amqp://guest:guest@127.0.0.1:5672/%2f",
    ));
    broker.connect().await.expect("connect");
    let topic = unique("rabbit-durable");
    let options = SubscribeOptions {
        queue: Some(unique("rabbit-durable-queue")),
        durable: true,
    };

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = broker
        .subscribe_with(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
            options.clone(),
        )
        .await
        .expect("subscribe");
    tokio::time::sleep(Duration::from_millis(300)).await;
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"first"),
                ..Message::default()
            },
        )
        .await
        .expect("publish first");
    assert_eq!(receive(&mut rx).await.body, "first");
    subscriber.unsubscribe().await.expect("unsubscribe");
    tokio::time::sleep(Duration::from_millis(300)).await;

    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"second"),
                ..Message::default()
            },
        )
        .await
        .expect("publish second");
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = broker
        .subscribe_with(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
            options,
        )
        .await
        .expect("resubscribe");
    assert_eq!(receive(&mut rx).await.body, "second");
    subscriber.unsubscribe().await.expect("unsubscribe");
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn kafka_topic_cache_recovers_after_topic_deleted() {
    if !enabled() {
        return;
    }
    use krafka::{
        Kafka,
        admin::{DeleteTopicsOptions, DescribeTopicsOptions},
    };
    use micro_core::broker::{Broker, Message};
    use micro_plugins::kafka::KafkaBroker;

    let address = env_or("MICRO_KAFKA_URL", "127.0.0.1:9092");
    let broker = KafkaBroker::new(std::slice::from_ref(&address));
    broker.connect().await.expect("connect");
    let topic = unique("kafka-topic-recreate");
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"before"),
                ..Message::default()
            },
        )
        .await
        .expect("publish before");

    let kafka = Kafka::builder(address).connect().await.expect("admin");
    let deleted = kafka
        .admin()
        .delete_topics([topic.as_str()], DeleteTopicsOptions::default())
        .await
        .expect("delete topic");
    assert!(
        deleted.get(&topic).is_some_and(|result| result.is_ok()),
        "delete topic: {deleted:?}"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let described = kafka
            .admin()
            .describe_topics([topic.as_str()], DescribeTopicsOptions::default())
            .await
            .expect("describe deleted topic");
        if described.get(&topic).is_some_and(|result| result.is_err()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "topic deletion did not propagate"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tokio::time::timeout(
        Duration::from_secs(20),
        broker.publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"after"),
                ..Message::default()
            },
        ),
    )
    .await
    .expect("publish after topic deletion timed out")
    .expect("publish after topic deletion");
    let described = kafka
        .admin()
        .describe_topics([topic.as_str()], DescribeTopicsOptions::default())
        .await
        .expect("describe recreated topic");
    assert!(
        described.get(&topic).is_some_and(|result| result.is_ok()),
        "topic was not recreated: {described:?}"
    );
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn kafka_broker_roundtrip() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, handler};
    use micro_plugins::kafka::KafkaBroker;

    let broker = KafkaBroker::new(&[env_or("MICRO_KAFKA_URL", "127.0.0.1:9092")]);
    broker.connect().await.expect("connect");
    let topic = format!("plugin-kafka-{}", std::process::id());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");
    tokio::time::sleep(Duration::from_millis(500)).await;
    broker
        .publish(
            &topic,
            Message {
                body: bytes::Bytes::from_static(b"kafka"),
                ..Message::default()
            },
        )
        .await
        .expect("publish");
    assert_eq!(receive(&mut rx).await.body, "kafka");
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn kafka_multi_partition_subscribe() {
    if !enabled() {
        return;
    }
    use base64::Engine as _;
    use krafka::{
        Kafka, Record,
        admin::{CreateTopicsOptions, NewTopic},
    };
    use micro_core::broker::{Broker, handler};
    use micro_plugins::kafka::KafkaBroker;

    let address = env_or("MICRO_KAFKA_URL", "127.0.0.1:9092");
    let topic = unique("kafka-multi");
    let kafka = Kafka::builder(address.clone())
        .connect()
        .await
        .expect("kafka client");
    kafka
        .admin()
        .create_topics(
            [NewTopic::new(topic.clone(), 2, 1).expect("new topic")],
            CreateTopicsOptions::default(),
        )
        .await
        .expect("create two-partition topic");

    let broker = KafkaBroker::new(&[address]);
    broker.connect().await.expect("connect");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _subscription = broker
        .subscribe(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
        )
        .await
        .expect("subscribe");

    let producer = kafka.producer().build().await.expect("producer");
    let payload = serde_json::json!({
        "Header": {"X-Envelope": "yes"},
        "Body": base64::engine::general_purpose::STANDARD.encode(b"partition-1"),
    });
    for _ in 0..5 {
        let mut record = Record::new(topic.clone(), bytes::Bytes::from(payload.to_string()));
        record.partition = Some(1);
        record.headers = vec![
            (
                "X-Record".to_owned(),
                Some(bytes::Bytes::from_static(b"record")),
            ),
            (
                "Micro-Topic".to_owned(),
                Some(bytes::Bytes::from_static(b"ignored")),
            ),
        ];
        let _ = producer.send(record).await.expect("produce to partition 1");
        if let Ok(Some(message)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
            assert_eq!(message.body, "partition-1");
            assert_eq!(message.header_get("X-Envelope"), Some("yes"));
            assert_eq!(message.header_get("X-Record"), Some("record"));
            assert_eq!(message.header_get("Micro-Topic"), Some(topic.as_str()));
            assert_eq!(message.header_get("Content-Type"), Some("application/json"));
            return;
        }
    }
    panic!("partition 1 message was not received");
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn kafka_consumer_group_splits_messages() {
    if !enabled() {
        return;
    }
    use krafka::{Kafka, admin::DescribeConsumerGroupsOptions};
    use micro_core::broker::{Broker, Message, SubscribeOptions, handler};
    use micro_plugins::kafka::KafkaBroker;

    let address = env_or("MICRO_KAFKA_URL", "127.0.0.1:9092");
    let broker = KafkaBroker::new(std::slice::from_ref(&address));
    broker.connect().await.expect("connect");
    let topic = unique("kafka-group");
    let group = unique("kafka-group-id");
    let bodies = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut subscriptions = Vec::new();
    for _ in 0..2 {
        let bodies = std::sync::Arc::clone(&bodies);
        let subscription = broker
            .subscribe_with(
                &topic,
                handler(move |event| {
                    let bodies = std::sync::Arc::clone(&bodies);
                    async move {
                        bodies
                            .lock()
                            .await
                            .push(String::from_utf8_lossy(&event.message.body).into_owned());
                    }
                }),
                SubscribeOptions {
                    queue: Some(group.clone()),
                    durable: false,
                },
            )
            .await
            .expect("subscribe");
        subscriptions.push(subscription);
    }
    let kafka = Kafka::builder(address)
        .connect()
        .await
        .expect("kafka admin client");
    let mut stable = false;
    for _ in 0..50 {
        let described = kafka
            .admin()
            .describe_consumer_groups([group.as_str()], DescribeConsumerGroupsOptions::default())
            .await
            .expect("describe group");
        stable = described
            .get(&group)
            .and_then(|result| result.as_ref().ok())
            .is_some_and(|description| {
                description.state == "Stable" && description.members.len() == 2
            });
        if stable {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(stable, "consumer group did not stabilize");
    tokio::time::sleep(Duration::from_secs(2)).await;
    for index in 0..8 {
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from(index.to_string()),
                    ..Message::default()
                },
            )
            .await
            .expect("publish");
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    let received = bodies.lock().await.clone();
    assert_eq!(received.len(), 8, "consumer group delivered {received:?}");
    let delivered: std::collections::BTreeSet<_> = received.into_iter().collect();
    assert_eq!(delivered.len(), 8);
    for index in 0..8 {
        assert!(delivered.contains(&index.to_string()));
    }
    for subscription in subscriptions {
        subscription.unsubscribe().await.expect("unsubscribe");
    }
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn kafka_group_resumes_from_committed_offsets() {
    if !enabled() {
        return;
    }
    use micro_core::broker::{Broker, Message, SubscribeOptions, handler};
    use micro_plugins::kafka::KafkaBroker;

    let broker = KafkaBroker::new(&[env_or("MICRO_KAFKA_URL", "127.0.0.1:9092")]);
    broker.connect().await.expect("connect");
    let topic = unique("kafka-offsets");
    let group = unique("kafka-offsets-group");
    let options = SubscribeOptions {
        queue: Some(group),
        durable: false,
    };

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = broker
        .subscribe_with(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
            options.clone(),
        )
        .await
        .expect("subscribe");
    tokio::time::sleep(Duration::from_secs(1)).await;
    for index in 0..3 {
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from(format!("first-{index}")),
                    ..Message::default()
                },
            )
            .await
            .expect("publish first");
    }
    let mut first = std::collections::BTreeSet::new();
    for _ in 0..3 {
        first.insert(String::from_utf8_lossy(&receive(&mut rx).await.body).into_owned());
    }
    assert_eq!(
        first,
        (0..3).map(|index| format!("first-{index}")).collect()
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    subscriber.unsubscribe().await.expect("unsubscribe first");

    for index in 0..3 {
        broker
            .publish(
                &topic,
                Message {
                    body: bytes::Bytes::from(format!("second-{index}")),
                    ..Message::default()
                },
            )
            .await
            .expect("publish second");
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = broker
        .subscribe_with(
            &topic,
            handler(move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.message);
                }
            }),
            options,
        )
        .await
        .expect("resubscribe");
    let mut second = std::collections::BTreeSet::new();
    for _ in 0..3 {
        second.insert(String::from_utf8_lossy(&receive(&mut rx).await.body).into_owned());
    }
    assert_eq!(
        second,
        (0..3).map(|index| format!("second-{index}")).collect()
    );
    subscriber.unsubscribe().await.expect("unsubscribe second");
}

#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_store_roundtrip() {
    use micro_core::store::{Record, Store, WriteOptions};
    use micro_plugins::sql::SqlStore;

    let urls = vec![
        "sqlite::memory:".to_owned(),
        env_or("MICRO_POSTGRES_URL", ""),
        env_or("MICRO_MYSQL_URL", ""),
    ];
    for url in urls.into_iter().filter(|url| !url.is_empty()) {
        let store = SqlStore::new(&url);
        store.init().await.expect("init");
        store
            .write(
                Record {
                    key: "plugin/sql".to_owned(),
                    value: b"sql".to_vec(),
                    expiry: 0,
                },
                WriteOptions::default(),
            )
            .await
            .expect("write");
        assert_eq!(
            store
                .read("plugin/sql")
                .await
                .expect("read")
                .expect("record")
                .value,
            b"sql"
        );
        store.delete("plugin/sql").await.expect("delete");
    }
}

#[cfg(feature = "grpc")]
#[tokio::test]
async fn grpc_transport_roundtrip() {
    use micro_core::transport::{Message, Transport};
    use micro_plugins::grpc::GrpcTransport;

    let transport = GrpcTransport::new();
    let mut listener = transport.listen("127.0.0.1:0").await.expect("listen");
    let address = listener.addr().to_string();
    let mut client = transport.dial(&address).await.expect("dial");
    let mut request = Message {
        body: bytes::Bytes::from_static(b"grpc"),
        ..Message::default()
    };
    request.header_set("X-Test", "1");
    client.send(request.clone()).await.expect("send");

    let mut server = listener.accept().await.expect("accept");
    let received = server.recv().await.expect("recv");
    assert_eq!(received, request);
    server.send(received).await.expect("send back");
    assert_eq!(client.recv().await.expect("client recv"), request);
    client.close().await.expect("close");
    listener.close().await.expect("listener close");
}
