//! API gateway modes.
//!
//! The gateway exposes four path families:
//!
//! | path | mode |
//! | :--- | :--- |
//! | `POST /rpc/{service}/{endpoint}` | call an RPC endpoint |
//! | `POST /api` | JSON envelope for JSON requests or raw bytes for non-JSON requests (including protobuf); routing comes from `Micro-Service` and `Micro-Endpoint` headers |
//! | `POST /api/{service}/{endpoint}` | path-based compatibility form of the API mode |
//! | `POST /event/{topic}` | publish a broker event |
//! | `ANY /proxy/{service}/{*path}` | HTTP proxy to a discovered node |
//!
//! Service names are resolved through the same [`Registry`] used by the client,
//! so gateway routes follow discovery updates without a static config.

use std::sync::Arc;

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header::CONTENT_TYPE},
    response::Response,
    routing::{any, post},
};
use serde_json::{Value, json};

use crate::{
    broker::{Broker, Message},
    client::Client,
    codec::CONTENT_TYPE_JSON,
    errors::Error,
    registry::Registry,
};

/// API gateway configuration and dependencies.
#[derive(Clone)]
pub struct Gateway {
    name: String,
    registry: Arc<dyn Registry>,
    client: Client,
    broker: Arc<dyn Broker>,
    http: reqwest::Client,
}

impl std::fmt::Debug for Gateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("api::Gateway")
            .field("name", &self.name)
            .field("registry", &self.registry.string())
            .field("broker", &self.broker.string())
            .finish_non_exhaustive()
    }
}

impl Gateway {
    /// Creates a gateway.
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        registry: Arc<dyn Registry>,
        client: Client,
        broker: Arc<dyn Broker>,
    ) -> Self {
        Self {
            name: name.into(),
            registry,
            client,
            broker,
            http: reqwest::Client::new(),
        }
    }

    /// Gateway name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Builds the axum router.
    pub fn router(&self) -> Router {
        Router::new()
            .route("/rpc/{service}/{endpoint}", post(rpc))
            .route("/api", post(api_from_headers))
            .route("/api/{service}/{endpoint}", post(api))
            .route("/event/{topic}", post(event))
            .route("/proxy/{service}/{*path}", any(proxy))
            .with_state(self.clone())
    }
}

async fn rpc(
    State(gateway): State<Gateway>,
    Path((service, endpoint)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    forward_rpc(&gateway, &service, &endpoint, &headers, body).await
}

async fn api(
    State(gateway): State<Gateway>,
    Path((service, endpoint)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    api_call(&gateway, &service, &endpoint, &headers, body).await
}

async fn api_from_headers(
    State(gateway): State<Gateway>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(service) = route_header(&headers, "Micro-Service", "X-Micro-Service") else {
        return api_error(
            "",
            "",
            &Error::bad_request("go.micro.api", "Micro-Service header is required"),
        );
    };
    let Some(endpoint) = route_header(&headers, "Micro-Endpoint", "X-Micro-Endpoint")
        .or_else(|| route_header(&headers, "Micro-Method", "X-Micro-Method"))
    else {
        return api_error(
            service,
            "",
            &Error::bad_request(
                "go.micro.api",
                "Micro-Endpoint or Micro-Method header is required",
            ),
        );
    };
    api_call(&gateway, service, endpoint, &headers, body).await
}

async fn api_call(
    gateway: &Gateway,
    service: &str,
    endpoint: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let content_type_header = headers
        .get(CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static(CONTENT_TYPE_JSON));
    let content_type = content_type_header.to_str().unwrap_or(CONTENT_TYPE_JSON);
    let json = crate::codec::is_json_content_type(content_type);
    if json && !body.is_empty() && serde_json::from_slice::<Value>(&body).is_err() {
        return api_error(
            service,
            endpoint,
            &Error::bad_request("go.micro.api", "request body must be JSON"),
        );
    }
    let ctx = crate::context::from_headers(headers);
    match gateway
        .client
        .call_raw(&ctx, service, endpoint, body, content_type)
        .await
    {
        Ok(body) if json => {
            let payload = serde_json::from_slice::<Value>(&body)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&body).into_owned()));
            json_response(
                StatusCode::OK,
                &json!({
                    "service": service,
                    "endpoint": endpoint,
                    "body": payload,
                }),
            )
        }
        Ok(body) => {
            let mut response = response(StatusCode::OK, body);
            response
                .headers_mut()
                .insert(CONTENT_TYPE, content_type_header);
            response
        }
        Err(err) => api_error(service, endpoint, &err),
    }
}

fn route_header<'a>(headers: &'a HeaderMap, name: &str, legacy: &str) -> Option<&'a str> {
    headers
        .get(name)
        .or_else(|| headers.get(legacy))
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
}

async fn forward_rpc(
    gateway: &Gateway,
    service: &str,
    endpoint: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let ctx = crate::context::from_headers(headers);
    let content_type = headers
        .get("Content-Type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or(CONTENT_TYPE_JSON);
    match gateway
        .client
        .call_raw(&ctx, service, endpoint, body, content_type)
        .await
    {
        Ok(body) => response(StatusCode::OK, body),
        Err(err) => error_response(&err),
    }
}

fn api_error(service: &str, endpoint: &str, error: &Error) -> Response {
    let status = status_for(error);
    let detail = serde_json::from_str::<Value>(&error.to_json())
        .unwrap_or_else(|_| Value::String(error.detail.clone()));
    json_response(
        status,
        &json!({
            "service": service,
            "endpoint": endpoint,
            "error": detail,
        }),
    )
}

fn json_response(status: StatusCode, value: &Value) -> Response {
    let body = serde_json::to_vec(value).unwrap_or_default();
    let mut response = response(status, Bytes::from(body));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

async fn event(
    State(gateway): State<Gateway>,
    Path(topic): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut message = Message {
        body,
        ..Message::default()
    };
    for (name, value) in &headers {
        if let Ok(value) = value.to_str() {
            message.header_set(name.as_str(), value);
        }
    }
    match gateway.broker.publish(&topic, message).await {
        Ok(()) => response(StatusCode::ACCEPTED, Bytes::new()),
        Err(err) => error_response(&err),
    }
}

async fn proxy(
    State(gateway): State<Gateway>,
    Path((service, path)): Path<(String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let node = match gateway.client.select_node(&service).await {
        Ok(node) => node,
        Err(err) => return error_response(&err),
    };
    let address = node.address.as_str();
    let base = if address.starts_with("http://") || address.starts_with("https://") {
        address.to_owned()
    } else {
        format!("http://{address}")
    };
    let mut url = format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    if let Some(query) = uri.query() {
        url.push('?');
        url.push_str(query);
    }
    let method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(method) => method,
        Err(err) => return error_response(&Error::bad_request("go.micro.api", err.to_string())),
    };
    let mut request = gateway.http.request(method, url).body(body);
    for (name, value) in &headers {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        if let Ok(value) = value.to_str() {
            request = request.header(name.as_str(), value);
        }
    }
    match request.send().await {
        Ok(response) => {
            let status = response.status();
            let headers = response.headers().clone();
            match response.bytes().await {
                Ok(body) => {
                    gateway.client.mark_node(&node, true).await;
                    let mut reply = response_with_status(status, body);
                    copy_proxy_response_headers(reply.headers_mut(), &headers);
                    reply
                }
                Err(err) => {
                    gateway.client.mark_node(&node, false).await;
                    error_response(&Error::service_unavailable("go.micro.api", err.to_string()))
                }
            }
        }
        Err(err) => {
            gateway.client.mark_node(&node, false).await;
            error_response(&Error::service_unavailable("go.micro.api", err.to_string()))
        }
    }
}

fn is_hop_by_hop_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
    )
}

fn copy_proxy_response_headers(dst: &mut HeaderMap, src: &HeaderMap) {
    for (name, value) in src {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        dst.insert(name.clone(), value.clone());
    }
}

fn response(status: StatusCode, body: Bytes) -> Response {
    response_with_status(status, body)
}

fn response_with_status(status: StatusCode, body: Bytes) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response
}

fn error_response(error: &Error) -> Response {
    let status = status_for(error);
    let mut response = response(status, Bytes::from(error.to_json()));
    response
        .headers_mut()
        .insert("Content-Type", HeaderValue::from_static("application/json"));
    response
}

fn status_for(error: &Error) -> StatusCode {
    u16::try_from(error.code)
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

#[cfg(test)]
mod tests {
    use axum::{body::to_bytes, http::Request};
    use tower::ServiceExt as _;

    use super::*;
    use crate::{
        broker::memory::MemoryBroker,
        registry::{Node, Service as ServiceRecord, memory::MemoryRegistry},
        selector::RandomSelector,
        server::{HandlerFunc, Options as ServerOptions, Server},
        transport::memory::MemoryTransport,
    };

    #[derive(Clone, PartialEq, prost::Message)]
    struct EchoMessage {
        #[prost(string, tag = "1")]
        name: String,
    }

    #[derive(Clone, Copy)]
    struct LastNodeSelector;

    #[async_trait::async_trait]
    impl crate::selector::Selector for LastNodeSelector {
        async fn select(&self, service: &ServiceRecord) -> crate::errors::Result<Node> {
            service
                .nodes
                .last()
                .cloned()
                .ok_or_else(|| Error::not_found("test.selector", "service has no nodes"))
        }

        async fn mark(&self, _node: &Node, _ok: bool) {}

        fn string(&self) -> String {
            "last-node-test".to_owned()
        }
    }

    fn gateway() -> Gateway {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let client = Client::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            transport,
        );
        Gateway::new(
            "api",
            Arc::clone(&registry) as Arc<dyn Registry>,
            client,
            Arc::new(MemoryBroker::new()),
        )
    }

    async fn echo_gateway() -> (Server, Gateway) {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn crate::transport::Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("echo")
        });
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            Arc::clone(&transport) as Arc<dyn crate::transport::Transport>,
        );
        let gateway = Gateway::new(
            "api",
            Arc::clone(&registry) as Arc<dyn Registry>,
            client,
            Arc::new(MemoryBroker::new()),
        );
        (server, gateway)
    }

    #[tokio::test]
    async fn rpc_mode_forwards_to_the_client() {
        let registry = Arc::new(MemoryRegistry::new());
        let transport = Arc::new(MemoryTransport::new());
        let server = Server::new(ServerOptions {
            address: "127.0.0.1:0".to_owned(),
            transport: Arc::clone(&transport) as Arc<dyn crate::transport::Transport>,
            registry: Arc::clone(&registry) as Arc<dyn Registry>,
            ..ServerOptions::new("echo")
        });
        server
            .handle(Arc::new(HandlerFunc::new(
                "Echo.Call",
                |_ctx, body| async move { Ok(body) },
            )))
            .expect("handler");
        server.start().await.expect("start");
        server.register().await.expect("register");

        let client = Client::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(RandomSelector),
            Arc::clone(&transport) as Arc<dyn crate::transport::Transport>,
        );
        let gateway = Gateway::new(
            "api",
            Arc::clone(&registry) as Arc<dyn Registry>,
            client,
            Arc::new(MemoryBroker::new()),
        );
        let response = gateway
            .router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rpc/echo/Echo.Call")
                    .body(Body::from("hello"))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
            Bytes::from("hello")
        );
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn api_mode_returns_a_json_envelope() {
        let (server, gateway) = echo_gateway().await;
        let response = gateway
            .router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/echo/Echo.Call")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"hello":"world"}"#))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("content-type"),
            Some(&HeaderValue::from_static("application/json"))
        );
        let body: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
        )
        .expect("json");
        assert_eq!(body["service"], "echo");
        assert_eq!(body["endpoint"], "Echo.Call");
        assert_eq!(body["body"]["hello"], "world");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn api_mode_reads_service_and_endpoint_from_headers() {
        let (server, gateway) = echo_gateway().await;
        let response = gateway
            .router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api")
                    .header("micro-service", "echo")
                    .header("micro-endpoint", "Echo.Call")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"hello":"world"}"#))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
        )
        .expect("json");
        assert_eq!(body["service"], "echo");
        assert_eq!(body["endpoint"], "Echo.Call");
        assert_eq!(body["body"]["hello"], "world");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn api_mode_forwards_protobuf_without_json_validation() {
        let (server, gateway) = echo_gateway().await;
        let body = crate::codec::proto::encode(&EchoMessage {
            name: "rust".to_owned(),
        })
        .expect("encode protobuf");
        let response = gateway
            .router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api")
                    .header("micro-service", "echo")
                    .header("micro-endpoint", "Echo.Call")
                    .header("content-type", "application/protobuf")
                    .body(Body::from(body))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("content-type"),
            Some(&HeaderValue::from_static("application/protobuf"))
        );
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let decoded = crate::codec::proto::decode::<EchoMessage>(&body).expect("decode protobuf");
        assert_eq!(decoded.name, "rust");
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn api_mode_rejects_non_json_requests() {
        let (server, gateway) = echo_gateway().await;
        let response = gateway
            .router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/echo/Echo.Call")
                    .body(Body::from("not json"))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
        )
        .expect("json");
        assert_eq!(body["error"]["code"], 400);
        server.stop().await.expect("stop");
    }

    #[tokio::test]
    async fn event_mode_publishes() {
        let gateway = gateway();
        let app = gateway.router();
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/event/orders")
                    .body(Body::from("hello"))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn proxy_reports_a_missing_service() {
        let gateway = gateway();
        let app = gateway.router();
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/proxy/missing/path")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn proxy_mode_forwards_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let address = listener.local_addr().expect("address");
        let target = Router::new().route(
            "/hello",
            axum::routing::get(|uri: Uri| async move { uri.to_string() }),
        );
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let _ = axum::serve(listener, target).await;
            },
            tracing::Span::current(),
        ));

        let registry = Arc::new(MemoryRegistry::new());
        registry
            .register(
                ServiceRecord {
                    name: "web-target".to_owned(),
                    nodes: vec![
                        Node {
                            id: "web-target-unselected".to_owned(),
                            address: "127.0.0.1:1".to_owned(),
                            ..Node::default()
                        },
                        Node {
                            id: "web-target-selected".to_owned(),
                            address: address.to_string(),
                            ..Node::default()
                        },
                    ],
                    ..ServiceRecord::default()
                },
                micro_core::registry::RegisterOptions::default(),
            )
            .await
            .expect("register");
        let transport = Arc::new(MemoryTransport::new());
        let client = Client::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(LastNodeSelector),
            transport,
        );
        let gateway = Gateway::new(
            "api",
            Arc::clone(&registry) as Arc<dyn Registry>,
            client,
            Arc::new(MemoryBroker::new()),
        );
        let response = gateway
            .router()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/proxy/web-target/hello?name=rust")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
            Bytes::from("/hello?name=rust")
        );
        task.abort();
    }

    #[test]
    fn service_record_helper_is_available() {
        let record = ServiceRecord {
            name: "echo".to_owned(),
            nodes: vec![Node {
                address: "127.0.0.1:1".to_owned(),
                ..Node::default()
            }],
            ..ServiceRecord::default()
        };
        assert_eq!(record.address(), Some("127.0.0.1:1"));
    }

    #[test]
    fn proxy_filters_hop_by_hop_headers() {
        for name in [
            "Connection",
            "Keep-Alive",
            "Proxy-Authenticate",
            "Proxy-Authorization",
            "TE",
            "Trailers",
            "Transfer-Encoding",
            "Upgrade",
            "Host",
            "Content-Length",
        ] {
            assert!(is_hop_by_hop_header(name), "{name} should be filtered");
        }
        for name in ["Content-Type", "X-Request-Id", "Authorization"] {
            assert!(!is_hop_by_hop_header(name), "{name} should pass through");
        }
    }
}
