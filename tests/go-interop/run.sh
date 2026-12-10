#!/usr/bin/env bash
# Cross-language interop harness: Go <-> Rust over the go-micro/http protocol.
#
# Usage:
#   ./run.sh            # run every scenario
#   ./run.sh rust-server
#
# Requires network access the first time, so `go mod download` can fetch
# go-micro.dev/v5.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
export MICRO_LOG_LEVEL="${MICRO_LOG_LEVEL:-info}"

run_rust_server() {
  echo "== Rust greeter server (mdns + http transport)"
  cargo run --manifest-path "$root/Cargo.toml" --example greeter
}

run_go_client() {
  local service="$1" endpoint="$2" payload="$3"
  echo "== Go client -> $service.$endpoint"
  (cd "$here" && go run ./client "$service" "$endpoint" "$payload")
}

run_go_server() {
  echo "== Go greeter server (mdns + http transport)"
  (cd "$here" && go run ./server)
}

run_rust_client() {
  local service="$1" endpoint="$2" payload="$3"
  echo "== Rust client -> $service.$endpoint"
  cargo run --manifest-path "$root/Cargo.toml" -p micro-cli -- call "$service" "$endpoint" "$payload"
}

case "${1:-all}" in
  rust-server)
    run_rust_server
    ;;
  rust-client)
    shift
    run_rust_client "$@"
    ;;
  go-server)
    run_go_server
    ;;
  go-client)
    shift
    run_go_client "$@"
    ;;
  all)
    cat <<'EOF'
Run these in separate terminals:

  1. ./run.sh rust-server            # Rust service on :8080 (mdns)
  2. ./run.sh go-client greeter Greeter.Hello '{"name":"go"}'
  3. ./run.sh go-server             # Go service on :8080 (mdns)
  4. ./run.sh rust-client greeter Greeter.Hello '{"name":"rust"}'

Expected: each client prints a greeting produced by the other language,
and the registry sees one `greeter` record with both nodes.
EOF
    ;;
  *)
    echo "unknown scenario: $1" >&2
    exit 2
    ;;
esac
