#!/usr/bin/env bash
# Rebuilds .vendor from the local cargo registry cache, for offline builds.
#
# The vendor tree is symlinks (cheap, no duplication) plus a
# `.cargo-checksum.json` per crate so cargo accepts it as a directory source.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
src_root="${CARGO_REGISTRY_SRC:-$HOME/.cargo/registry/src}"

src="$(find "$src_root" -maxdepth 1 -type d -name 'index.crates.io-*' | head -1)"
if [ -z "$src" ]; then
  echo "no registry source directory under $src_root" >&2
  echo "run \`cargo fetch\` on a networked machine first" >&2
  exit 1
fi

rm -rf "$root/.vendor"
cp -as "$src/." "$root/.vendor/"
for dir in "$root"/.vendor/*/; do
  printf '{"files":{},"package":null}' > "$dir/.cargo-checksum.json"
done

echo "vendored $(find "$root/.vendor" -maxdepth 1 -type d | wc -l | tr -d ' ') crates from $src"
