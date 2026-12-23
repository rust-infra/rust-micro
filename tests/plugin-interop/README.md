# External plugin interoperability

Run the Docker-backed suite from the repository root:

```bash
./tests/plugin-interop/run.sh
```

The runner starts `docker-compose.yml`, executes Rust integration tests against
real services, builds the isolated helper in `helper/`, and runs the Go plugin
suite plus a separate Go-core NATS transport interoperability module. It is
fail-closed when a required service or assertion is missing.
`MICRO_KEEP_PLUGIN_INFRA=1` keeps the containers after the run.

## Go ↔ Rust coverage

The Go module uses the official go-micro plugins for NATS, Redis, RabbitMQ,
Kafka, Consul, and etcd. Broker tests exercise both publish directions and
assert event topic, body, and `X-Interop` header; NATS and RabbitMQ also test
wildcard (`*`) subscriptions in both directions so delivered `Event.Topic` (and
RabbitMQ's default `Micro-Topic` header) carries the concrete published
subject/routing key rather than the subscription pattern. NATS queue groups and
RabbitMQ named durable queues are covered by Rust integration tests, and by
cross-language queue-group cases where Go and Rust subscribers share one queue
and each published message must be delivered exactly once. A RabbitMQ durable
queue must retain a message published while no Rust consumer is connected.
Redis subscriptions reconnect and resubscribe after their connection is
killed, and the publish connection recovers after a disconnect.
RabbitMQ publish recovery and etcd watch resume are covered by Rust integration
tests that drop proxied broker connections.
NATS broker subscriptions, registry watchers/responders, and transport
listener/client subscriptions resubscribe after their subscription streams end,
malformed watch payloads are skipped, and publish/query paths clear stale
cached clients; the Rust NATS unit tests cover these recovery paths against a
live server.
Kafka topic recreation is covered after an externally deleted topic.
Consul service and watch-all watchers are covered across transient connection
failures.
Registry tests exercise both directions and assert node metadata and endpoint
names. The NATS registry case keeps a live Rust responder because go-micro
broadcasts queries and each registry instance answers only for its local
services. The Go suite does not cover SQL or gRPC; those drivers have Rust
integration tests in `micro-plugins`.

The Go baseline here is `go-micro.dev/v5` v5.2.0 with the pinned plugin modules
(`v1.0.2`); it is separate from the v5.30.1 core wire matrix. Registry tests
include a multi-version case: Go and Rust `get_services` must both see every
version with its own nodes. The single-version compatibility `get_service`
must select one version and must not mix nodes from another. Watcher cases
verify Rust emits create events for both versions and a delete event when one
version is removed; they exercise etcd's native watch and Consul's catalog plus
per-service blocking queries, and NATS's query/watch subjects. The Consul
watch-all case also checks catalog additions and multi-version health updates
without periodic full-catalog polling. NATS watcher tests cover both Go
observing Rust events and Rust observing Go events.

The Rust Kafka integration test also creates a two-partition topic and verifies
that a message produced to partition 1 is delivered by the multi-partition
subscriber. The produced record carries Kafka record headers, and the test
checks they are merged into the message headers with `Micro-Topic` and the
default `Content-Type`. Kafka subscribers join consumer groups: `queue` selects
the group, a unique group is generated otherwise, and committed offsets resume
without redelivering records already handled. A cross-language Kafka
queue-group case shares one group between Go and Rust.

Registry list coverage checks Go's driver-specific shape: Consul returns names
only, NATS returns names and versions without nodes or endpoints, while etcd
returns full service records. Consul health coverage sets a registered TTL
check to warning and then critical: warning nodes stay visible and critical
nodes disappear, matching the Go plugin. Another case registers a service
without an explicit address and checks discovery falls back to the Consul node
address.

The NATS transport test uses go-micro's core NATS transport from v5.30.1 in a
separate Go module, keeping the pinned v5.2.0 baseline for broker and registry
plugins unchanged. It verifies request/reply framing in both directions, header
and body encoding, and multiple requests over one client inbox.

## Service addresses and port overrides

The URL variables override addresses passed to the Rust and Go clients:

| Variable | Service | Default host port |
| :--- | :--- | ---: |
| `MICRO_CONSUL_URL` | Consul registry | 8500 |
| `MICRO_ETCD_URL` | etcd registry | 2379 |
| `MICRO_NATS_URL` | NATS registry, broker, and transport interoperability tests | 4222 |
| `MICRO_REDIS_URL` | Redis broker | 6379 |
| `MICRO_RABBIT_URL` | RabbitMQ broker | 5672 |
| `MICRO_KAFKA_URL` | Kafka broker | 9092 |
| `MICRO_POSTGRES_URL` | PostgreSQL store | 5432 |
| `MICRO_MYSQL_URL` | MySQL store | 3306 |

Set corresponding Compose host ports before running the script when defaults
are occupied: `MICRO_CONSUL_PORT`, `MICRO_ETCD_PORT`, `MICRO_NATS_PORT`,
`MICRO_REDIS_PORT`, `MICRO_RABBIT_PORT`, `MICRO_KAFKA_PORT`,
`MICRO_POSTGRES_PORT`, or `MICRO_MYSQL_PORT`. The monitor and management ports
are `MICRO_NATS_MONITOR_PORT` and `MICRO_RABBIT_MANAGEMENT_PORT`.

Compose image tags can also be pinned with `MICRO_*_IMAGE` variables; this is
useful for offline machines with a matching local image cache.
