#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
//! Keeps the canonical skill and the embedded crate copy identical.

use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("micro-cli must live under crates/micro-cli")
        .to_path_buf()
}

#[test]
fn embedded_skill_matches_the_canonical_copy() {
    let root = repo_root();
    let manifest = root.join("Cargo.toml");
    let in_workspace = manifest.is_file()
        && std::fs::read_to_string(&manifest).is_ok_and(|text| text.contains("[workspace]"));
    if !in_workspace {
        return; // Published crate: only the embedded copy ships.
    }
    let canonical = root.join("skills/rust-micro/SKILL.md");
    let embedded = Path::new(env!("CARGO_MANIFEST_DIR")).join("skills/rust-micro/SKILL.md");
    let canonical_contents = std::fs::read_to_string(&canonical)
        .unwrap_or_else(|err| panic!("missing canonical skill {}: {err}", canonical.display()));
    let embedded_contents = std::fs::read_to_string(&embedded)
        .unwrap_or_else(|err| panic!("missing embedded skill {}: {err}", embedded.display()));
    assert_eq!(
        canonical_contents, embedded_contents,
        "skill copies drifted; run scripts/sync-skill.sh"
    );
}
