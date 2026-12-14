# Agent Skill for rust-micro — Design

Date: 2026-12-14
Status: approved 2026-12-14; implemented on `feat/agent-skill`.
Baseline: branch `feat/agent-skill`, fast-forwarded from
`feat/micro-generate-service-name` (dd4e36e). `main` predates the `micro-cli`
library (`lib.rs`, `scaffold`, `USAGE`) this feature extends, so it cannot be
the base until that branch merges.

## Intent

People build rust-micro services through coding agents (Claude Code, Codex, and
similar CLIs). The repository already carries task recipes (`docs/recipes/`)
and `micro new` writes an `AGENTS.md`, but nothing puts durable guidance where
an agent CLI discovers it automatically. An Agent Skill (`SKILL.md` in
`.claude/skills/<name>/`) is auto-loaded by Claude Code for a project, so a
user who scaffolds or installs the skill gets an agent that already knows the
framework's golden path.

## Goals

- Ship a distributable Agent Skill at `skills/rust-micro/SKILL.md` with valid
  frontmatter (`name: rust-micro`, a trigger-rich `description`) and a concise
  body covering build and operate workflows.
- `micro new` writes the skill to `.claude/skills/rust-micro/SKILL.md` in the
  generated project, next to `AGENTS.md`.
- Add `micro skill install [--dir <dir>] [--force]` so existing projects can
  install or refresh the skill. `--dir ~` installs for all projects
  (`~/.claude/skills/rust-micro/SKILL.md`).
- Keep documentation truthful: README, recipes README, STATUS, the
  implementation plan's M4 list, and `micro help`.
- Tests cover install semantics, scaffold output, and content sync.

## Non-goals

- No Rust `agent`, model, or MCP module. The skill is static Markdown guidance.
- No per-service generated skill text; one generic skill works for every
  rust-micro application.
- No install into `~/.claude/skills` by default; only when the user passes
  `--dir ~`.
- No support for other agent-specific layouts (Codex keeps `AGENTS.md`).
- No network access, fetching, or version checks at install time.
- No tracked `.claude/skills/` inside the rust-micro repository itself; the
  skill targets projects that consume the framework. The repository keeps only
  the canonical root skill and the crate mirror.

## Anti-goals

- A skill that copies all recipes and drifts from them; the body links to the
  canonical recipes for depth.
- Silently overwriting a skill the user customized.
- A CLI command that requires `git`, the network, or the rust-micro repository.

## Constraints

- Library code: no `unwrap`/`expect`/`panic!`/`todo!`, `# Errors` docs on
  fallible public APIs, `micro_core::errors::Error` for failures.
- The crate must stay packageable: embedded content must live under
  `crates/micro-cli/`.
- Content must be useful offline; repository links are supplementary.
- `micro new` keeps its current overwrite behavior.

## Approaches considered

1. Repo-only `.claude/skills/rust-micro/SKILL.md`. Rejected: helps agents
   working inside rust-micro's own checkout but never reaches users of the
   framework.
2. Canonical root skill plus scaffold and install commands (chosen). Users get
   the skill automatically in new projects and on demand in existing ones; the
   repository also carries a copy for manual installation.
3. Install command only. Rejected as the whole feature: new projects would
   still need a manual step, and the skill content would have no home.

Source-of-truth alternatives considered: `include_str!` from the repository
root (fails `cargo package` because files outside the crate are not packaged),
a symlink (not portable), and runtime file lookup (breaks the single-binary
story). Chosen: canonical `skills/rust-micro/SKILL.md`, mirrored into
`crates/micro-cli/skills/rust-micro/SKILL.md` for embedding, with
`scripts/sync-skill.sh` and a drift test.

## Design

### Skill content

`skills/rust-micro/SKILL.md`:

- Frontmatter: `name: rust-micro`; `description` names rust-micro, go-micro v5,
  service handlers, streams, pub/sub, proto generation, the `micro` CLI, and
  when to use them.
- Body (target at most 300 lines): when to use the skill; quick start
  (`Cargo.toml` plus a minimal `#[rust_micro::service]`); golden rules; task
  table; `micro` CLI commands for build and runtime operations; common agent
  mistakes; verification commands; links to docs.rs, the recipes, and the
  architecture document.
- English, matching the repository's documentation.

### `micro_cli::skill`

```rust
pub const PATH: &str = ".claude/skills/rust-micro/SKILL.md";
pub const CONTENTS: &str = include_str!("../skills/rust-micro/SKILL.md");

pub struct Options {
    pub dir: PathBuf,
    pub force: bool,
}

pub struct Installed {
    pub path: PathBuf,
    /// `true` when the file was created or replaced; `false` when current.
    pub written: bool,
}

pub fn install(options: &Options) -> Result<Installed>;
pub fn options_from_args(arguments: &[String]) -> Result<Options>;
```

`install`:

- Writes `dir.join(PATH)`, creating parent directories.
- Identical existing file: returns `written: false` without rewriting
  (idempotent); `force` does not rewrite an identical file.
- Different existing file: `Error::conflict` unless `force` is set; with
  `force`, replaces it and returns `written: true`.
- Empty directory: `bad_request` with usage.

### CLI

- `micro skill install [--dir <dir>] [--force]`; `micro skill --help` and a bare
  `micro skill` print usage; unknown subcommands are `bad_request`.
- Prints `installed <path>` when the file was written, `up to date <path>`
  otherwise; `--json` is out of scope.
- `micro help` and `micro_cli::USAGE` list the command.

### Scaffolding

`scaffold::DefaultTemplate` adds a file at `skill::PATH` with
`skill::CONTENTS`, so `micro new` writes the skill automatically.

### Sync and packaging

- `scripts/sync-skill.sh` copies the canonical root file into the crate.
- `crates/micro-cli/tests/skill_sync.rs` fails when the copies differ, telling
  the maintainer to run the script. It skips when the repository root file is
  absent (published crate).

### Tests

- Unit: install creates the file, re-install is idempotent, a modified file is a
  conflict, `--force` overwrites.
- Scaffold: the default template includes the skill and matches `CONTENTS`.
- Integration (`cli_skill.rs`): binary install, re-install, conflict, `--force`,
  and `micro new` output. Content sanity: frontmatter `name`/`description` and
  key commands are present.

### Documentation

README agent note, `docs/recipes/README.md`, `docs/STATUS.md` M4,
`docs/IMPLEMENTATION_PLAN.md` M4 CLI list, `micro_cli::USAGE`, and crate docs.

## What is left to the builder

- Exact skill prose and example snippets.
- Test names and file layout details.
- Minor wording in the documentation updates.
