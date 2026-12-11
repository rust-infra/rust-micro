#!/usr/bin/env bash
# Compares micro-build output with real Go protoc-gen-micro output.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) protoc_candidate=".vendor/protoc-bin-vendored-macos-aarch_64-3.3.0/bin/protoc" ;;
  Darwin-x86_64) protoc_candidate=".vendor/protoc-bin-vendored-macos-x86_64-3.3.0/bin/protoc" ;;
  Linux-aarch64) protoc_candidate=".vendor/protoc-bin-vendored-linux-aarch_64-3.3.0/bin/protoc" ;;
  Linux-x86_64) protoc_candidate=".vendor/protoc-bin-vendored-linux-x86_64-3.3.0/bin/protoc" ;;
  *) protoc_candidate="" ;;
esac
if [[ ! -x "$protoc_candidate" ]]; then
  echo "vendored protoc not found; run scripts/vendor.sh" >&2
  exit 1
fi

GOBIN="$tmp/bin" GOPROXY="${GOPROXY:-https://goproxy.cn,direct}" GOSUMDB=off \
  go install go-micro.dev/v5/cmd/protoc-gen-micro@v5.30.1

mkdir -p "$tmp/go" "$tmp/rust"
"$protoc_candidate" \
  --plugin=protoc-gen-micro="$tmp/bin/protoc-gen-micro" \
  --micro_out="$tmp/go" \
  --proto_path="$root" \
  "$root/proto/greeter.proto"

cargo run --quiet -p micro-build --bin proto_dump -- \
  --proto "$root/proto/greeter.proto" \
  --out "$tmp/rust"

python3 "$root/tests/proto-interop/compare.py" \
  "$tmp/rust/rust_micro.json" \
  "$tmp/go/example.com/rust_micro_fixture/greeter.pb.micro.go"
