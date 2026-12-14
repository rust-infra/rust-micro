#!/usr/bin/env bash
# Copies the canonical Agent Skill into the micro-cli crate for embedding.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source_file="$root/skills/rust-micro/SKILL.md"
target_dir="$root/crates/micro-cli/skills/rust-micro"

mkdir -p "$target_dir"
cp "$source_file" "$target_dir/SKILL.md"
echo "synced $source_file -> $target_dir/SKILL.md"
