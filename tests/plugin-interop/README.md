# M5 plugin interoperability

`run.sh` starts the infrastructure in `docker-compose.yml`, waits for
healthchecks, and runs the feature-gated integration tests:

```bash
./tests/plugin-interop/run.sh
```

The test binary uses these environment variables (defaults target the compose
ports):

| variable | backend |
| :--- | :--- |
| `MICRO_CONSUL_URL` | Consul registry |
| `MICRO_ETCD_URL` | etcd registry |
| `MICRO_NATS_URL` | NATS broker |
| `MICRO_REDIS_URL` | Redis broker |
| `MICRO_RABBIT_URL` | RabbitMQ broker |
| `MICRO_KAFKA_URL` | Kafka broker |
| `MICRO_POSTGRES_URL` | PostgreSQL SQL store |
| `MICRO_MYSQL_URL` | MySQL SQL store |

`MICRO_PLUGIN_INTEROP=1` enables the external-service tests. Without it, only
the in-process gRPC transport and SQLite store tests run. The runner sets the
variable and is fail-closed once the infrastructure is up.

The runner also builds the `plugin-interop` Rust helper and runs the Go module
in `go/`. Those tests use the official Go go-micro plugins for Consul, etcd,
NATS, Redis, RabbitMQ, and Kafka, and verify Go -> Rust and Rust -> Go traffic for
each broker and registry.
