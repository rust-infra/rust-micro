#!/usr/bin/env bash
# Strict M1 Go <-> Rust interoperability gate.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
interface="${INTEROP_MDNS_INTERFACE:-en0}"
report="${INTEROP_REPORT:-$here/interop-report.json}"

for command in cargo go; do
  if ! command -v "$command" >/dev/null 2>&1; then
    echo "interop gate: missing $command" >&2
    exit 1
  fi
done

if ! ipconfig getifaddr "$interface" >/dev/null 2>&1; then
  echo "interop gate: $interface has no IPv4 address" >&2
  exit 1
fi

echo "== building Rust interop peer"
cargo build \
  --manifest-path "$root/Cargo.toml" \
  --bin interop

echo "== running strict Go/Rust matrix on $interface"
(
  cd "$here"
  INTEROP_MDNS_INTERFACE="$interface" \
    go test -json -count=1 -timeout 10m . |
    tee "$report"
)

if grep -q '"Action":"skip"' "$report"; then
  echo "interop gate: skipped scenarios are not accepted" >&2
  exit 1
fi

echo "interop gate passed; report: $report"
