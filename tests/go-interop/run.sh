#!/usr/bin/env bash
# Strict M1 Go <-> Rust interoperability gate.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
report="${INTEROP_REPORT:-$here/interop-report.json}"

for command in cargo go; do
  if ! command -v "$command" >/dev/null 2>&1; then
    echo "interop gate: missing $command" >&2
    exit 1
  fi
done

echo "== running strict Go/Rust matrix"
(
  cd "$here"
  go test -json -count=1 -timeout 10m . |
    tee "$report"
)

if grep -q '"Action":"skip"' "$report"; then
  echo "interop gate: skipped scenarios are not accepted" >&2
  exit 1
fi

echo "interop gate passed; report: $report"
