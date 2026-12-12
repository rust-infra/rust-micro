#!/usr/bin/env bash
# Rebuilds .vendor from the local cargo registry cache, for offline builds.
#
# The vendor tree is symlinks (cheap, no duplication) plus a
# `.cargo-checksum.json` per crate so cargo accepts it as a directory source.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
src_root="${CARGO_REGISTRY_SRC:-$HOME/.cargo/registry/src}"
cache_root="${CARGO_REGISTRY_CACHE:-$HOME/.cargo/registry/cache}"

src="$(find "$src_root" -maxdepth 1 -type d -name 'index.crates.io-*' | head -1)"
if [ -z "$src" ]; then
  echo "no registry source directory under $src_root" >&2
  echo "run \`cargo fetch\` on a networked machine first" >&2
  exit 1
fi
cache="$(find "$cache_root" -maxdepth 1 -type d -name 'index.crates.io-*' | head -1)"

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

rm -rf "$root/.vendor"
cp -as "$src/." "$root/.vendor/"
for dir in "$root"/.vendor/*/; do
  name="$(basename "$dir")"
  checksum="null"
  if [ -n "$cache" ] && [ -f "$cache/$name.crate" ]; then
    checksum="\"$(sha256_file "$cache/$name.crate")\""
  fi
  printf '{"files":{},"package":%s}' "$checksum" > "$dir/.cargo-checksum.json"
done

echo "vendored $(find "$root/.vendor" -maxdepth 1 -type d | wc -l | tr -d ' ') crates from $src"
