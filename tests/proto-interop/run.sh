#!/usr/bin/env bash
# Compares micro-build output with real Go protoc-gen-micro output.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

dumper_manifest="$root/tests/proto-interop/dumper/Cargo.toml"
protoc_path="${PROTOC:-$(command -v protoc || true)}"
if [[ -z "$protoc_path" ]]; then
  protoc_path="$(cargo run --quiet --manifest-path "$dumper_manifest" -- --print-protoc)"
fi
if [[ ! -x "$protoc_path" ]]; then
  echo "protoc is not executable: $protoc_path" >&2
  exit 1
fi

GOBIN="$tmp/bin" GOPROXY="${GOPROXY:-https://goproxy.cn,direct}" GOSUMDB=off \
  go install go-micro.dev/v5/cmd/protoc-gen-micro@v5.30.1

mkdir -p "$tmp/go" "$tmp/rust"
"$protoc_path" \
  --plugin=protoc-gen-micro="$tmp/bin/protoc-gen-micro" \
  --micro_out="$tmp/go" \
  --proto_path="$root/proto" \
  "$root/proto/greeter.proto"

PROTOC="$protoc_path" cargo run --quiet --manifest-path "$dumper_manifest" -- \
  --proto "$root/proto/greeter.proto" \
  --out "$tmp/rust"

python3 "$root/tests/proto-interop/compare.py" \
  "$tmp/rust/rust_micro.json" \
  "$tmp/go/example.com/rust_micro_fixture/greeter.pb.micro.go"
