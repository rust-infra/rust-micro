//! Protobuf-capable `greeter` backend example.
//!
//! This example uses the bindings generated from `proto/greeter.proto` and
//! registers the same `greeter` service and `Greeter.Hello` endpoint as
//! `examples/greeter.rs`. The generated handlers accept both JSON
//! (`application/json`) and protobuf (`application/protobuf`) requests, so
//! this backend can be used with `examples/http_gateway.rs`.
//!
//! ```bash
//! cargo run --example proto_greeter
//! cargo run --example http_gateway
//!
//! curl -sS -X POST http://127.0.0.1:8080/api \
//!   -H 'Micro-Service: greeter' \
//!   -H 'Micro-Endpoint: Greeter.Hello' \
//!   -H 'Content-Type: application/json' \
//!   -d '{"name":"rust"}'
//!
//! printf '\x0a\x04rust' > /tmp/hello.pb
//! curl -sS -X POST http://127.0.0.1:8080/api \
//!   -H 'Micro-Service: greeter' \
//!   -H 'Micro-Endpoint: Greeter.Hello' \
//!   -H 'Content-Type: application/protobuf' \
//!   --data-binary @/tmp/hello.pb \
//!   --output /tmp/hello-response.pb
//! ```

#[allow(dead_code, missing_docs, clippy::all)]
mod generated_proto {
    include!(concat!(env!("OUT_DIR"), "/rust_micro.rs"));
}

use rust_micro::prelude::*;

#[derive(Default)]
struct ProtoGreeter;

#[rust_micro::async_trait]
impl generated_proto::services::GreeterService for ProtoGreeter {
    async fn hello(
        &self,
        _ctx: Context,
        request: generated_proto::rust_micro::fixture::HelloRequest,
    ) -> Result<generated_proto::rust_micro::fixture::HelloResponse> {
        Ok(generated_proto::rust_micro::fixture::HelloResponse {
            greeting: format!("hello {} from rust pb", request.name),
        })
    }

    async fn ping(
        &self,
        _ctx: Context,
        request: generated_proto::rust_micro::shared::SharedRequest,
    ) -> Result<generated_proto::rust_micro::shared::SharedResponse> {
        Ok(generated_proto::rust_micro::shared::SharedResponse {
            value: request.value,
        })
    }

    async fn watch(
        &self,
        _ctx: Context,
        request: generated_proto::rust_micro::fixture::HelloRequest,
        stream: &mut ServerStream,
    ) -> Result<()> {
        stream
            .send_proto(&generated_proto::rust_micro::fixture::HelloResponse {
                greeting: format!("watch {}", request.name),
            })
            .await?;
        stream.close().await
    }

    async fn upload(
        &self,
        _ctx: Context,
        stream: &mut ServerStream,
    ) -> Result<generated_proto::rust_micro::fixture::HelloResponse> {
        let request = stream
            .request_proto::<generated_proto::rust_micro::fixture::HelloRequest>()?
            .ok_or_else(|| Error::bad_request("go.micro.example", "upload request is missing"))?;
        Ok(generated_proto::rust_micro::fixture::HelloResponse {
            greeting: format!("upload {}", request.name),
        })
    }

    async fn chat(&self, _ctx: Context, stream: &mut ServerStream) -> Result<()> {
        while let Some(request) = stream
            .recv_proto::<generated_proto::rust_micro::fixture::HelloRequest>()
            .await?
        {
            stream
                .send_proto(&generated_proto::rust_micro::fixture::HelloResponse {
                    greeting: format!("chat {}", request.name),
                })
                .await?;
        }
        stream.close().await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    rust_micro::register_plugins();

    let config = rust_micro::cmd::Config::from_env_and_args()?;
    let service = Service::builder()
        .name("greeter")
        .version("1.0.0")
        .from_config(config)
        .build()?;
    generated_proto::services::register_greeter(service.server(), Arc::new(ProtoGreeter))?;
    service.run().await
}
