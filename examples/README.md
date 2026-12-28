# Runnable Examples

Run every command from the repository root. A service or gateway command blocks
its terminal, so start dependent commands in separate terminals.

| Example | Purpose |
| --- | --- |
| [`greeter.rs`](greeter.rs) | Reference JSON RPC service using mDNS + HTTP |
| [`call.rs`](call.rs) | Raw client that calls any service endpoint |
| [`http_gateway.rs`](http_gateway.rs) | HTTP gateway exposing `POST /api` |
| [`proto_greeter.rs`](proto_greeter.rs) | Protobuf-capable greeter using generated `.proto` bindings |
| [`otel_greeter.rs`](otel_greeter.rs) | Greeter exporting spans to an OTLP collector |
| [`metrics_greeter.rs`](metrics_greeter.rs) | Greeter exposing Prometheus metrics at `/metrics` |
| [`etcd_registry.rs`](etcd_registry.rs) | Greeter registered in etcd |
| [`consul_registry.rs`](consul_registry.rs) | Greeter registered in Consul |

## greeter and call

```bash
# terminal 1: start the reference service
cargo run --example greeter
```

```bash
# terminal 2: call the service
cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'

# or use the raw example client
cargo run --example call -- greeter Greeter.Hello '{"name":"rust"}'
```

`greeter` uses mDNS and the HTTP transport by default and binds an ephemeral
port.

## HTTP gateway

```bash
# terminal 1: start a JSON backend
cargo run --example greeter
```

```bash
# terminal 2: start the gateway on 127.0.0.1:8080
cargo run --example http_gateway
```

```bash
# terminal 3: call through the gateway
curl -sS -X POST http://127.0.0.1:8080/api \
  -H 'Micro-Service: greeter' \
  -H 'Micro-Endpoint: Greeter.Hello' \
  -H 'Content-Type: application/json' \
  -d '{"name":"rust"}'
```

`http_gateway` accepts `Micro-Service` and `Micro-Endpoint` headers and defaults
to `127.0.0.1:8080`; override it with `--server_address` or
`MICRO_SERVER_ADDRESS`.

### Protobuf backend

Use `proto_greeter` in place of `greeter`. It registers the same service and
endpoint, and its generated handlers accept both JSON and protobuf:

```bash
# terminal 1
cargo run --example proto_greeter
```

```bash
# terminal 2
cargo run --example http_gateway
```

```bash
# terminal 3: protobuf request and response
printf '\x0a\x04rust' > /tmp/hello.pb
curl -sS -X POST http://127.0.0.1:8080/api \
  -H 'Micro-Service: greeter' \
  -H 'Micro-Endpoint: Greeter.Hello' \
  -H 'Content-Type: application/protobuf' \
  --data-binary @/tmp/hello.pb \
  --output /tmp/hello-response.pb
```

JSON requests return the gateway envelope; non-JSON requests (including
protobuf) are forwarded raw and keep their content type.

## OpenTelemetry collection

Start the local OTLP/gRPC collector, then run the `otel` feature-gated service:

```bash
docker compose up -d otel-collector
```

```bash
# terminal 1: start the traced service
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
  cargo run --features otel --example otel_greeter
```

```bash
# terminal 2: generate a client and server span
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
  cargo run --features otel --example call -- \
  greeter Greeter.Hello '{"name":"rust"}'
```

```bash
# terminal 3: inspect exported spans
docker compose logs -f otel-collector
```

`logger::init_from_env()` installs the OTLP/gRPC exporter when the `otel`
feature is enabled and `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The collector uses
the `debug` exporter, so exported `rpc.call` spans are printed in its logs.
Override the collector image or ports with `MICRO_OTEL_COLLECTOR_IMAGE`,
`MICRO_OTEL_GRPC_PORT`, and `MICRO_OTEL_HTTP_PORT`.

## etcd registry

The `etcd` feature builds `etcd-client`'s protobuf bindings and needs `protoc`.
If it is not installed, use the vendored `PROTOC` command in the root README.

```bash
docker compose up -d etcd
```

```bash
# terminal 1: defaults to etcd at 127.0.0.1:2379
cargo run --features etcd --example etcd_registry
```

```bash
# terminal 2: caller must use the same registry and address
MICRO_REGISTRY=etcd \
MICRO_REGISTRY_ADDRESS=127.0.0.1:2379 \
cargo run --features etcd --example call -- \
  greeter Greeter.Hello '{"name":"rust"}'
```

Override the endpoint with `--registry_address 127.0.0.1:2379` or
`MICRO_REGISTRY_ADDRESS`. The gateway can use the same settings:

```bash
MICRO_REGISTRY=etcd \
MICRO_REGISTRY_ADDRESS=127.0.0.1:2379 \
cargo run --features etcd --example http_gateway
```

## Consul registry

```bash
docker compose up -d consul
```

```bash
# terminal 1: defaults to Consul at 127.0.0.1:8500
cargo run --features consul --example consul_registry
```

```bash
# terminal 2: caller must use the same registry and address
MICRO_REGISTRY=consul \
MICRO_REGISTRY_ADDRESS=127.0.0.1:8500 \
cargo run --features consul --example call -- \
  greeter Greeter.Hello '{"name":"rust"}'
```

Override the endpoint with `--registry_address 127.0.0.1:8500` or
`MICRO_REGISTRY_ADDRESS`. The gateway can use the same settings:

```bash
MICRO_REGISTRY=consul \
MICRO_REGISTRY_ADDRESS=127.0.0.1:8500 \
cargo run --features consul --example http_gateway
```

Stop the temporary registries when finished:

```bash
docker compose stop etcd consul
```

Stop the collector when finished:

```bash
docker compose stop otel-collector
```

## Metrics and Prometheus

The metrics example wraps every RPC handler with a request/error counter and
exposes the Prometheus text exposition format on `GET /metrics`:

```bash
docker compose up -d prometheus
```

```bash
# terminal 1: start the metrics-enabled service on 0.0.0.0:9100
cargo run --example metrics_greeter
```

```bash
# terminal 2: generate a request and inspect the metrics endpoint
cargo run -p micro-cli -- call greeter Greeter.Hello '{"name":"rust"}'
curl -sS http://127.0.0.1:9100/metrics
```

Open `http://127.0.0.1:9090` for the Prometheus UI, or query the counter
directly:

```bash
curl -sS 'http://127.0.0.1:9090/api/v1/query?query=micro_rpc_requests_total'
```

The compose Prometheus service scrapes `host.docker.internal:9100`. Override
the metrics listener with `MICRO_METRICS_ADDRESS`, the Prometheus image with
`MICRO_PROMETHEUS_IMAGE`, and the Prometheus port with
`MICRO_PROMETHEUS_PORT`. Stop it with `docker compose stop prometheus`.
