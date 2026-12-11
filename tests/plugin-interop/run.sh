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

for _ in {1..30}; do
  if nc -z 127.0.0.1 4222 2>/dev/null; then
    break
  fi
  sleep 1
done

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) protoc_candidate=".vendor/protoc-bin-vendored-macos-aarch_64-3.3.0/bin/protoc" ;;
  Darwin-x86_64) protoc_candidate=".vendor/protoc-bin-vendored-macos-x86_64-3.3.0/bin/protoc" ;;
  Linux-aarch64) protoc_candidate=".vendor/protoc-bin-vendored-linux-aarch_64-3.3.0/bin/protoc" ;;
  Linux-x86_64) protoc_candidate=".vendor/protoc-bin-vendored-linux-x86_64-3.3.0/bin/protoc" ;;
  *) protoc_candidate="" ;;
esac
if [[ -x "$protoc_candidate" ]]; then
  export PROTOC="$root/$protoc_candidate"
fi

export MICRO_PLUGIN_INTEROP=1
export MICRO_CONSUL_URL="${MICRO_CONSUL_URL:-http://127.0.0.1:8500}"
export MICRO_ETCD_URL="${MICRO_ETCD_URL:-http://127.0.0.1:2379}"
export MICRO_NATS_URL="${MICRO_NATS_URL:-nats://127.0.0.1:4222}"
export MICRO_REDIS_URL="${MICRO_REDIS_URL:-redis://127.0.0.1:6379}"
export MICRO_RABBIT_URL="${MICRO_RABBIT_URL:-amqp://guest:guest@127.0.0.1:5672/%2f}"
export MICRO_KAFKA_URL="${MICRO_KAFKA_URL:-127.0.0.1:9092}"
export MICRO_POSTGRES_URL="${MICRO_POSTGRES_URL:-postgres://micro:micro@127.0.0.1:5432/micro}"
export MICRO_MYSQL_URL="${MICRO_MYSQL_URL:-mysql://micro:micro@127.0.0.1:3306/micro}"

cargo test -p micro-plugins --all-features --test plugin_interop -- --nocapture

cargo build -p micro-plugins --all-features --bin plugin-interop
export RUST_PLUGIN_HELPER="$root/target/debug/plugin-interop"

(
  cd "$root/tests/plugin-interop/go"
  go test -v -count=1 ./...
)
