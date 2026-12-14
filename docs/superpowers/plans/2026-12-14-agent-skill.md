# Agent Skill Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship a rust-micro Agent Skill, embed it in `micro new` scaffolds, and add `micro skill install`.

**Architecture:** A canonical Markdown skill at `skills/rust-micro/SKILL.md` is mirrored into the `micro-cli` crate for `include_str!` embedding. A new `micro_cli::skill` module owns the embedded content and idempotent installation; `micro new` and `micro skill install` both write it to `.claude/skills/rust-micro/SKILL.md`.

**Tech Stack:** Rust 2024, `micro-cli`, `micro-core::errors`, std filesystem; no new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-14-agent-skill-design.md`

## Global Constraints

- No `unwrap`, `expect`, `panic!`, `todo!`, `dbg!`, or `println!` in library code; the `micro` binary may print.
- Keep `# Errors` sections on every fallible public API.
- Use `micro_core::errors::Error`; the CLI error id is `go.micro.cli`.
- No new dependencies and no network access.
- Do not commit `target/`, `.vendor/`, `.cargo/config.toml`, or generated interop reports.
- Commits use conventional prefixes and end with:
  `Co-Authored-By: Claude Code <noreply@anthropic.com>`
- This change is not wire-level; the Go interop gate is not required.

## Review Focus

- Target path already exists as a directory: `install` returns an I/O error, never panics. Covered by Task 2.
- `--force` with identical content: no rewrite, reports `up to date`. Covered by Task 2.
- Missing nested `--dir`: parent directories are created. Covered by Task 2.
- Empty `--dir`: rejected as `bad_request` before touching the filesystem. Covered by Task 2.
- Skill frontmatter/length/copy drift: caught by the sync test and content test in Tasks 1 and 2.

---

### Task 1: Canonical skill, embedded mirror, sync script

**Files:**
- Create: `skills/rust-micro/SKILL.md`
- Create: `scripts/sync-skill.sh` (executable)
- Create: `crates/micro-cli/skills/rust-micro/SKILL.md` (generated copy)
- Test: `crates/micro-cli/tests/skill_sync.rs`

**Interfaces:**
- Produces: `skills/rust-micro/SKILL.md` and `crates/micro-cli/skills/rust-micro/SKILL.md`, byte-identical.
- Produces: `scripts/sync-skill.sh`, run whenever the canonical skill changes.

- [ ] **Step 1: Write the failing sync test**

`crates/micro-cli/tests/skill_sync.rs`:

```rust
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
```

- [ ] **Step 2: Run the test and confirm it fails**

Run: `cargo test -p micro-cli --test skill_sync`
Expected: FAIL with `missing canonical skill .../skills/rust-micro/SKILL.md`.

- [ ] **Step 3: Write the canonical skill**

`skills/rust-micro/SKILL.md`, English, at most 300 lines, no repo-relative links.
Frontmatter exactly:

```yaml
---
name: rust-micro
description: Build, test, and operate rust-micro services (an idiomatic Rust port of go-micro v5). Use when creating a rust-micro project, adding unary, stream, pub/sub, middleware, auth, or state endpoints, generating code from .proto files, hosting web or API gateways, enabling plugin drivers, or calling and inspecting services with the micro CLI.
---
```

Body sections and required content:

1. `# rust-micro` — one paragraph; link `https://docs.rs/rust-micro`.
2. `## Quick start` — `Cargo.toml` (`rust-micro = "0.1"`, `serde` with `derive`, `tokio` with `full`) and the minimal `#[rust_micro::service(name = "greeter")]` service from the README, including `rust_micro::logger::init_from_env()`.
3. `## Golden rules` — `#[rust_micro::service]` generates routing, JSON codec, schemas, and `service_builder()`; the receiver must implement `Default` and is recreated per request, so shared state belongs in a custom `server::Handler` with `Arc`; request and response types need `Serialize` + `Deserialize`; streams are registered with `Service::builder().handle_stream(...)`, not the macro; handlers return `rust_micro::Result`; never panic in handlers; use `tracing`; do not hold `std`/`parking_lot` guards across `.await`; plugin drivers need a crate feature plus `rust_micro::register_plugins()` before `cmd::Config`.
4. `## Task recipes` — table linking these absolute URLs:
   `https://github.com/rust-infra/rust-micro/blob/main/docs/recipes/unary.md`,
   `stream.md`, `pubsub.md`, `middleware.md`, `auth.md`, `state.md`,
   `testing.md`, `proto.md`, `library.md`, `plugins.md`, `web-api.md`.
5. `## micro CLI` — `micro new <name> [--dir <dir>]`, `micro generate <proto>... [--out-dir <dir>] [--service-dir <dir>] [--json]`, `micro skill install [--dir <dir>] [--force]`, `micro call`, `micro stream`, `micro describe --json`, `micro services`, `micro health`, `micro plugins`; note `--registry`/`--transport` flags and `MICRO_*` environment variables.
6. `## Common mistakes` — macro does not generate stream endpoints; state in the macro receiver is lost; response types that only derive `Serialize` fail schema generation; tests must not use mDNS; gateways must share the backend registry and broker; plugins must be registered before building config.
7. `## Verify` — `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, `cargo test`; tests use the `memory` registry, transport, and broker with `127.0.0.1:0`.
8. `## References` — `https://docs.rs/rust-micro`, `https://github.com/rust-infra/rust-micro/blob/main/docs/ARCHITECTURE.md`, `https://github.com/rust-infra/rust-micro/tree/main/examples`.

- [ ] **Step 4: Add the sync script and mirror the file**

`scripts/sync-skill.sh`:

```bash
#!/usr/bin/env bash
# Copies the canonical Agent Skill into the micro-cli crate for embedding.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source_file="$root/skills/rust-micro/SKILL.md"
target_dir="$root/crates/micro-cli/skills/rust-micro"

mkdir -p "$target_dir"
cp "$source_file" "$target_dir/SKILL.md"
echo "synced $source_file -> $target_dir/SKILL.md"
```

Run:

```bash
chmod +x scripts/sync-skill.sh
./scripts/sync-skill.sh
```

- [ ] **Step 5: Run the test and confirm it passes**

Run: `cargo test -p micro-cli --test skill_sync`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add skills/rust-micro/SKILL.md crates/micro-cli/skills/rust-micro/SKILL.md \
  scripts/sync-skill.sh crates/micro-cli/tests/skill_sync.rs
git commit -m "feat: add rust-micro agent skill

Co-Authored-By: Claude Code <noreply@anthropic.com>"
```

---

### Task 2: `micro_cli::skill` module

**Files:**
- Create: `crates/micro-cli/src/skill.rs`
- Modify: `crates/micro-cli/src/lib.rs:3-18`

**Interfaces:**
- Produces (Task 3, Task 4 rely on these exact items):

```rust
pub const PATH: &str = ".claude/skills/rust-micro/SKILL.md";
pub const CONTENTS: &str = include_str!("../skills/rust-micro/SKILL.md");
pub const USAGE: &str = "usage: micro skill install [--dir <dir>] [--force]";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    pub dir: PathBuf,
    pub force: bool,
}

impl Options {
    pub fn new() -> Self;                  // dir ".", force false
    pub fn with_dir(mut self, dir: impl Into<PathBuf>) -> Self;
    pub fn with_force(mut self) -> Self;
}

impl Default for Options;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Installed {
    pub path: PathBuf,
    pub written: bool,
}

pub fn install(options: &Options) -> Result<Installed>;
pub fn options_from_args(arguments: &[String]) -> Result<Options>;
```

- `options_from_args` accepts a leading `install` or only flags; `--dir <dir>`, `--dir=<dir>`, `--force`; any other argument is `bad_request(USAGE)`.
- `install` behavior: identical existing contents return `written: false`; different contents without `force` return `Error::conflict`; different contents with `force` return `written: true`; empty `dir` is `bad_request`; other filesystem errors are `internal_server_error`.

- [ ] **Step 1: Write the failing unit tests**

Create `crates/micro-cli/src/skill.rs` containing only `use super::*;`-style tests; add `pub mod skill;` to `crates/micro-cli/src/lib.rs` after `pub mod scaffold;`. Test module:

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use micro_core::util::unique_id;

    fn temp_dir(tag: &str) -> PathBuf {
        std::env::temp_dir().join(unique_id(tag))
    }

    #[test]
    fn install_writes_skill_and_creates_directories() -> Result<()> {
        let dir = temp_dir("micro-skill-install");
        let installed = install(&Options::new().with_dir(&dir))?;
        assert_eq!(installed.path, dir.join(PATH));
        assert!(installed.written);
        let contents = std::fs::read_to_string(&installed.path)
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        assert_eq!(contents, CONTENTS);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn install_is_idempotent_even_with_force() -> Result<()> {
        let dir = temp_dir("micro-skill-idempotent");
        install(&Options::new().with_dir(&dir))?;
        let again = install(&Options::new().with_dir(&dir).with_force())?;
        assert!(!again.written);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn install_conflicts_with_a_customized_skill() -> Result<()> {
        let dir = temp_dir("micro-skill-conflict");
        let installed = install(&Options::new().with_dir(&dir))?;
        std::fs::write(&installed.path, "custom")
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        let err = match install(&Options::new().with_dir(&dir)) {
            Ok(installed) => {
                return Err(Error::internal_server_error(
                    "go.micro.cli",
                    format!("expected a conflict, wrote {}", installed.path.display()),
                ));
            }
            Err(err) => err,
        };
        assert_eq!(err.code, 409);
        assert!(err.detail.contains("--force"));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn install_force_replaces_a_customized_skill() -> Result<()> {
        let dir = temp_dir("micro-skill-force");
        let installed = install(&Options::new().with_dir(&dir))?;
        std::fs::write(&installed.path, "custom")
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        let forced = install(&Options::new().with_dir(&dir).with_force())?;
        assert!(forced.written);
        let contents = std::fs::read_to_string(&forced.path)
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        assert_eq!(contents, CONTENTS);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn install_rejects_an_empty_directory() {
        assert!(install(&Options::new().with_dir("")).is_err());
    }

    #[test]
    fn install_reports_a_directory_at_the_target_path() -> Result<()> {
        let dir = temp_dir("micro-skill-directory");
        std::fs::create_dir_all(dir.join(PATH))
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        assert!(install(&Options::new().with_dir(&dir)).is_err());
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn options_parse_install_flags() -> Result<()> {
        let options = options_from_args(&[
            "install".to_owned(),
            "--dir".to_owned(),
            "project".to_owned(),
            "--force".to_owned(),
        ])?;
        assert_eq!(options.dir, PathBuf::from("project"));
        assert!(options.force);
        let options = options_from_args(&["--dir=other".to_owned()])?;
        assert_eq!(options.dir, PathBuf::from("other"));
        assert!(!options.force);
        assert!(options_from_args(&["show".to_owned()]).is_err());
        assert!(options_from_args(&["--dir".to_owned()]).is_err());
        Ok(())
    }

    #[test]
    fn contents_have_a_valid_frontmatter_and_length() {
        assert!(CONTENTS.starts_with("---\n"));
        assert!(CONTENTS.contains("\nname: rust-micro\n"));
        assert!(CONTENTS.contains("\ndescription: "));
        assert!(CONTENTS.lines().count() <= 300);
    }
}
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `cargo test -p micro-cli --lib skill`
Expected: FAIL to compile with unresolved `PATH`, `CONTENTS`, `Options`, `Installed`, `install`, `options_from_args`.

- [ ] **Step 3: Implement the module**

Add the constants, structs, and functions from the Interfaces block. `install`:

```rust
if options.dir.as_os_str().is_empty() {
    return Err(Error::bad_request("go.micro.cli", USAGE));
}
let path = options.dir.join(PATH);
match std::fs::read_to_string(&path) {
    Ok(existing) if existing == CONTENTS => return Ok(Installed { path, written: false }),
    Ok(_) if !options.force => {
        return Err(Error::conflict(
            "go.micro.cli",
            format!("skill already installed at {}; pass --force to update", path.display()),
        ));
    }
    Ok(_) => {}
    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
    Err(err) => return Err(io_error("read skill", &path, err)),
}
if let Some(parent) = path.parent() {
    std::fs::create_dir_all(parent).map_err(|err| io_error("create directory", parent, err))?;
}
std::fs::write(&path, CONTENTS).map_err(|err| io_error("write skill", &path, err))?;
Ok(Installed { path, written: true })
```

Add a private `io_error(action, path, err) -> Error` matching `scaffold::io_error`. Document `install` and `options_from_args` with `# Errors`.

Update the `lib.rs` module doc to mention `skill` and add `pub mod skill;`.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `cargo test -p micro-cli --lib skill`
Expected: PASS, 8 tests.

- [ ] **Step 5: Commit**

```bash
git add crates/micro-cli/src/skill.rs crates/micro-cli/src/lib.rs
git commit -m "feat: add skill installation to micro-cli

Co-Authored-By: Claude Code <noreply@anthropic.com>"
```

---

### Task 3: Scaffold includes the skill

**Files:**
- Modify: `crates/micro-cli/src/scaffold.rs:102-115` (`DefaultTemplate::files` output)
- Test: `crates/micro-cli/src/scaffold.rs` test module

**Interfaces:**
- Consumes: `crate::skill::PATH`, `crate::skill::CONTENTS` (Task 2).

- [ ] **Step 1: Write the failing scaffold test**

Add to `crates/micro-cli/src/scaffold.rs` tests:

```rust
#[test]
fn default_template_writes_agent_skill() -> Result<()> {
    let dir = std::env::temp_dir().join(micro_core::util::unique_id("rust-micro-skill-new"));
    let options = Options::new("greeter").with_dir(&dir);
    let written = run_default(&options)?;
    let path = dir.join(crate::skill::PATH);
    assert!(written.iter().any(|item| item == &path));
    let contents =
        std::fs::read_to_string(&path).map_err(|err| io_error("read", &path, err))?;
    assert_eq!(contents, crate::skill::CONTENTS);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
```

- [ ] **Step 2: Run the test and confirm it fails**

Run: `cargo test -p micro-cli --lib scaffold::tests::default_template_writes_agent_skill`
Expected: FAIL because the skill file is not written.

- [ ] **Step 3: Add the skill file to the default template**

Append to the `Ok(vec![...])` in `DefaultTemplate::files`:

```rust
File {
    path: PathBuf::from(crate::skill::PATH),
    contents: crate::skill::CONTENTS.to_owned(),
},
```

- [ ] **Step 4: Run the scaffold tests**

Run: `cargo test -p micro-cli --lib scaffold`
Expected: PASS, including the existing `default_template_writes_agents_guide`.

- [ ] **Step 5: Commit**

```bash
git add crates/micro-cli/src/scaffold.rs
git commit -m "feat: scaffold the agent skill with micro new

Co-Authored-By: Claude Code <noreply@anthropic.com>"
```

---

### Task 4: `micro skill install` command

**Files:**
- Modify: `crates/micro-cli/src/main.rs:6` (imports), `:36-68` (dispatch), after `new_command` (new function)
- Modify: `crates/micro-cli/src/lib.rs:27-46` (`USAGE`)
- Test: `crates/micro-cli/tests/cli_skill.rs`

**Interfaces:**
- Consumes: `skill::{install, options_from_args, Installed, Options, USAGE}` (Task 2).

- [ ] **Step 1: Write the failing CLI test**

`crates/micro-cli/tests/cli_skill.rs`:

```rust
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
//! Process-level coverage for `micro skill` and `micro new`.

use std::{fs, path::Path, process::Command};

use micro_cli::skill;
use micro_core::{
    errors::{Error, Result},
    util::unique_id,
};

fn io_error(action: &str, path: &Path, error: std::io::Error) -> Error {
    Error::internal_server_error(
        "go.micro.cli",
        format!("{action} {}: {error}", path.display()),
    )
}

fn micro() -> Command {
    Command::new(env!("CARGO_BIN_EXE_micro"))
}

#[test]
fn skill_install_is_idempotent_and_forceable() -> Result<()> {
    let dir = std::env::temp_dir().join(unique_id("micro-skill-cli"));
    let output = micro()
        .args(["skill", "install", "--dir"])
        .arg(&dir)
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("installed"));
    let path = dir.join(skill::PATH);
    assert_eq!(
        fs::read_to_string(&path).map_err(|err| io_error("read", &path, err))?,
        skill::CONTENTS
    );

    let again = micro()
        .args(["skill", "install", "--dir"])
        .arg(&dir)
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(again.status.success());
    assert!(String::from_utf8_lossy(&again.stdout).contains("up to date"));

    fs::write(&path, "custom").map_err(|err| io_error("write", &path, err))?;
    let conflict = micro()
        .args(["skill", "install", "--dir"])
        .arg(&dir)
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("--force"));

    let forced = micro()
        .args(["skill", "install", "--dir"])
        .arg(&dir)
        .arg("--force")
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(forced.status.success());
    assert_eq!(
        fs::read_to_string(&path).map_err(|err| io_error("read", &path, err))?,
        skill::CONTENTS
    );
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn micro_new_writes_the_agent_skill() -> Result<()> {
    let dir = std::env::temp_dir().join(unique_id("micro-skill-new"));
    let output = micro()
        .args(["new", "greeter", "--dir"])
        .arg(&dir)
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(output.status.success());
    let path = dir.join(skill::PATH);
    assert_eq!(
        fs::read_to_string(&path).map_err(|err| io_error("read", &path, err))?,
        skill::CONTENTS
    );
    assert!(dir.join("AGENTS.md").is_file());
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn bare_skill_command_prints_usage() -> Result<()> {
    let output = micro()
        .arg("skill")
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("micro skill install"));
    Ok(())
}

#[test]
fn unknown_skill_subcommand_fails() -> Result<()> {
    let output = micro()
        .args(["skill", "show"])
        .output()
        .map_err(|err| io_error("run", Path::new("micro"), err))?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("micro skill"));
    Ok(())
}
```

- [ ] **Step 2: Run the test and confirm it fails**

Run: `cargo test -p micro-cli --test cli_skill`
Expected: FAIL with `unknown command skill`.

- [ ] **Step 3: Wire the command**

In `main.rs`:

- Add `skill` to the `use micro_cli::{...}` import.
- Add `"skill" => skill_command(arguments),` after `"new"`.
- Add:

```rust
fn skill_command(arguments: &[String]) -> Result<()> {
    if arguments.len() == 1 || wants_help(arguments) {
        println!("{}", skill::USAGE);
        return Ok(());
    }
    if arguments
        .get(1)
        .is_none_or(|argument| argument.as_str() != "install")
    {
        return Err(Error::bad_request(
            "go.micro.cli",
            "unknown skill subcommand; run `micro skill --help`",
        ));
    }
    let options = skill::options_from_args(&arguments[1..])?;
    let installed = skill::install(&options)?;
    println!(
        "{} {}",
        if installed.written {
            "installed"
        } else {
            "up to date"
        },
        installed.path.display()
    );
    Ok(())
}
```

In `lib.rs` `USAGE`, add after the `new` line:

```text
    skill install [--dir <dir>] [--force]
                             Install or refresh the rust-micro Agent Skill
```

- [ ] **Step 4: Run the CLI tests**

Run: `cargo test -p micro-cli --test cli_skill`
Expected: PASS, 4 tests.

- [ ] **Step 5: Commit**

```bash
git add crates/micro-cli/src/main.rs crates/micro-cli/src/lib.rs \
  crates/micro-cli/tests/cli_skill.rs
git commit -m "feat: add micro skill install

Co-Authored-By: Claude Code <noreply@anthropic.com>"
```

---

### Task 5: Documentation

**Files:**
- Modify: `README.md:90-91`
- Modify: `docs/recipes/README.md:1-5`
- Modify: `docs/STATUS.md:143-153`
- Modify: `docs/IMPLEMENTATION_PLAN.md:319`
- Modify: `docs/superpowers/specs/2026-12-14-agent-skill-design.md` (status line)

- [ ] **Step 1: Update README**

Replace lines 90-91 with:

```markdown
If you are using Codex, Claude Code, or another coding agent, start with the
task recipes: [`docs/recipes/README.md`](docs/recipes/README.md). New projects
scaffolded with `micro new` also include an Agent Skill at
`.claude/skills/rust-micro/SKILL.md`. Install or refresh it in an existing
project with:

```bash
micro skill install            # current project
micro skill install --dir ~    # all projects (~/.claude/skills)
```
```

- [ ] **Step 2: Update the recipes README**

After the opening paragraph, add:

```markdown
The same guidance ships as an Agent Skill: `micro new` writes it into new
projects, and `micro skill install` adds it to existing ones. The canonical
copy lives at [`skills/rust-micro/SKILL.md`](../../skills/rust-micro/SKILL.md).
```

- [ ] **Step 3: Update STATUS**

In the M4 CLI bullet, change the command list to include `skill install`, and
extend the `micro new` sentence to say it writes
`.claude/skills/rust-micro/SKILL.md` and `AGENTS.md`. Add `skill` to the
list of reusable library modules.

- [ ] **Step 4: Update the implementation plan milestone**

In `docs/IMPLEMENTATION_PLAN.md:319`, add `micro skill install` to the
`micro-cli` command list.

- [ ] **Step 5: Mark the design approved**

Change the spec status line to:

```markdown
Status: approved 2026-12-14; implemented on `feat/agent-skill`.
```

- [ ] **Step 6: Commit**

```bash
git add README.md docs/recipes/README.md docs/STATUS.md \
  docs/IMPLEMENTATION_PLAN.md docs/superpowers/specs/2026-12-14-agent-skill-design.md
git commit -m "docs: document the rust-micro agent skill

Co-Authored-By: Claude Code <noreply@anthropic.com>"
```

---

### Task 6: Workspace verification

- [ ] **Step 1: Formatting**

Run: `cargo fmt --all -- --check`
Expected: no output, exit 0.

- [ ] **Step 2: Lints**

Run: `cargo clippy --workspace --all-targets -- -D warnings`
Expected: exit 0.

- [ ] **Step 3: Tests**

Run: `cargo test --workspace`
Expected: exit 0.

- [ ] **Step 4: Docs**

Run: `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
Expected: exit 0.

- [ ] **Step 5: Packaging includes the embedded skill**

Run: `cargo package -p micro-cli --list --allow-dirty | grep 'skills/rust-micro/SKILL.md'`
Expected: `skills/rust-micro/SKILL.md` (the crate copy). If packaging fails for
unrelated reasons, record the failure instead of changing the design.

- [ ] **Step 6: Confirm the diff is clean**

Run: `git status --short` and `git log --oneline -6`
Expected: only intended files, no `target/`, `.vendor/`, or
`.cargo/config.toml`. The Go interop gate is not required for this change.
