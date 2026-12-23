#!/usr/bin/env bash
# Starts the M5 infrastructure and runs the plugin interoperability matrix.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

cleanup() {
  if [[ "${MICRO_KEEP_PLUGIN_INFRA:-0}" != "1" ]]; then
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

docker compose up -d --wait

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
if [[ -z "${PROTOC:-}" ]]; then
  export PROTOC="$(
    cargo run --quiet \
      --manifest-path "$root/tests/proto-interop/dumper/Cargo.toml" \
      -- --print-protoc
  )"
fi

for _ in {1..30}; do
  if nc -z 127.0.0.1 "${MICRO_NATS_PORT:-4222}" 2>/dev/null; then
    break
  fi
  sleep 1
done

export MICRO_PLUGIN_INTEROP=1
export MICRO_CONSUL_URL="${MICRO_CONSUL_URL:-http://127.0.0.1:${MICRO_CONSUL_PORT:-8500}}"
export MICRO_ETCD_URL="${MICRO_ETCD_URL:-http://127.0.0.1:${MICRO_ETCD_PORT:-2379}}"
export MICRO_NATS_URL="${MICRO_NATS_URL:-nats://127.0.0.1:${MICRO_NATS_PORT:-4222}}"
export MICRO_REDIS_URL="${MICRO_REDIS_URL:-redis://127.0.0.1:${MICRO_REDIS_PORT:-6379}}"
export MICRO_RABBIT_URL="${MICRO_RABBIT_URL:-amqp://guest:guest@127.0.0.1:${MICRO_RABBIT_PORT:-5672}/%2f}"
export MICRO_KAFKA_URL="${MICRO_KAFKA_URL:-127.0.0.1:${MICRO_KAFKA_PORT:-9092}}"
export MICRO_POSTGRES_URL="${MICRO_POSTGRES_URL:-postgres://micro:micro@127.0.0.1:${MICRO_POSTGRES_PORT:-5432}/micro}"
export MICRO_MYSQL_URL="${MICRO_MYSQL_URL:-mysql://micro:micro@127.0.0.1:${MICRO_MYSQL_PORT:-3306}/micro}"

cargo test -p micro-plugins --all-features --test plugin_interop -- --nocapture
cargo test -p micro-plugins --all-features --lib

cargo build --manifest-path "$root/tests/plugin-interop/helper/Cargo.toml"
export RUST_PLUGIN_HELPER="$CARGO_TARGET_DIR/debug/plugin-interop"

(
  cd "$root/tests/plugin-interop/go"
  go test -v -count=1 ./...
)

(
  cd "$root/tests/plugin-interop/nats-transport-go"
  go test -v -count=1 ./...
)
