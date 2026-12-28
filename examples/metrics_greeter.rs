//! RPC metrics example with a Prometheus exposition endpoint.
//!
//! Start the example, call the service, then scrape `/metrics`:
//!
//! ```bash
//! cargo run --example metrics_greeter
//! cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'
//! curl -sS http://127.0.0.1:9100/metrics
//! ```
//!
//! The metrics HTTP listener defaults to `0.0.0.0:9100` so a Prometheus
//! container can scrape it. Override it with `MICRO_METRICS_ADDRESS`.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use axum::{Router, extract::State, routing::get};
use rust_micro::{bytes::Bytes, cmd::Config, prelude::*, server::HandlerWrapper, web};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct HelloRequest {
    name: String,
}

#[derive(Serialize, Deserialize)]
struct HelloResponse {
    greeting: String,
}

#[derive(Default)]
struct Greeter;

#[rust_micro::service(name = "greeter")]
impl Greeter {
    pub async fn hello(&self, request: HelloRequest) -> Result<HelloResponse> {
        Ok(HelloResponse {
            greeting: format!("hello {} from rust metrics", request.name),
        })
    }
}

#[derive(Default)]
struct Metrics {
    requests_total: AtomicU64,
    errors_total: AtomicU64,
}

impl Metrics {
    fn render(&self) -> String {
        let requests = self.requests_total.load(Ordering::Relaxed);
        let errors = self.errors_total.load(Ordering::Relaxed);
        format!(
            "# HELP micro_rpc_requests_total Total RPC handler calls.\n\
             # TYPE micro_rpc_requests_total counter\n\
             micro_rpc_requests_total {requests}\n\
             # HELP micro_rpc_errors_total Total RPC handler calls that returned an error.\n\
             # TYPE micro_rpc_errors_total counter\n\
             micro_rpc_errors_total {errors}\n"
        )
    }
}

fn metrics_wrapper(metrics: Arc<Metrics>) -> HandlerWrapper {
    Arc::new(move |inner: Arc<dyn Handler>| {
        Arc::new(MetricsHandler {
            inner,
            metrics: Arc::clone(&metrics),
        }) as Arc<dyn Handler>
    })
}

struct MetricsHandler {
    inner: Arc<dyn Handler>,
    metrics: Arc<Metrics>,
}

#[rust_micro::async_trait]
impl Handler for MetricsHandler {
    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    async fn handle(&self, ctx: Context, body: Bytes) -> Result<Bytes> {
        self.metrics.requests_total.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.handle(ctx, body).await;
        if result.is_err() {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
}

async fn render_metrics(State(metrics): State<Arc<Metrics>>) -> impl axum::response::IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        metrics.render(),
    )
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let config = Config::from_env_and_args()?;
    let registry = config.build_registry()?;
    let transport = config.build_transport()?;
    let broker = config.build_broker_with_registry(Arc::clone(&registry))?;
    let metrics = Arc::new(Metrics::default());

    let service = Greeter::service_builder()
        .registry(Arc::clone(&registry))
        .transport(Arc::clone(&transport))
        .broker(Arc::clone(&broker))
        .wrap_handler(metrics_wrapper(Arc::clone(&metrics)))
        .from_config(config)
        .build()?;

    let metrics_address =
        std::env::var("MICRO_METRICS_ADDRESS").unwrap_or_else(|_| "0.0.0.0:9100".to_owned());
    let metrics_service = web::Service::new(
        "metrics-greeter",
        Router::new()
            .route("/metrics", get(render_metrics))
            .with_state(metrics),
    )
    .with_registry(registry)
    .with_address(metrics_address);

    metrics_service.start().await?;
    let service_result = service.run().await;
    let metrics_result = metrics_service.stop().await;
    service_result?;
    metrics_result
}
