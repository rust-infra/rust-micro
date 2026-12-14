//! Agent Skill installation for rust-micro projects.

use std::path::{Path, PathBuf};

use micro_core::errors::{Error, Result};

/// Path of the skill file, relative to a project root.
pub const PATH: &str = ".claude/skills/rust-micro/SKILL.md";

/// Embedded contents of the canonical skill.
pub const CONTENTS: &str = include_str!("../skills/rust-micro/SKILL.md");

/// Command usage text.
pub const USAGE: &str = "usage: micro skill install [--dir <dir>] [--force]";

/// Skill installation options.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// Project directory that receives the skill.
    pub dir: PathBuf,
    /// Replace a customized skill instead of reporting a conflict.
    pub force: bool,
}

impl Options {
    /// Creates options for the current directory without force.
    #[must_use]
    pub fn new() -> Self {
        Self {
            dir: PathBuf::from("."),
            force: false,
        }
    }

    /// Sets the project directory.
    #[must_use]
    pub fn with_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.dir = dir.into();
        self
    }

    /// Replaces a customized skill instead of reporting a conflict.
    #[must_use]
    pub fn with_force(mut self) -> Self {
        self.force = true;
        self
    }
}

impl Default for Options {
    fn default() -> Self {
        Self::new()
    }
}

/// Result of a successful skill installation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Installed {
    /// Path of the skill file.
    pub path: PathBuf,
    /// `true` when the file was created or replaced.
    pub written: bool,
}

/// Installs the skill under `options.dir`.
///
/// Identical existing contents are left untouched and report `written: false`.
/// Different contents are a conflict unless `options.force` is set.
///
/// # Errors
/// Fails with `bad_request` for an empty directory, `conflict` when a
/// customized skill exists without force, and `internal_server_error` for
/// filesystem failures.
pub fn install(options: &Options) -> Result<Installed> {
    if options.dir.as_os_str().is_empty() {
        return Err(Error::bad_request("go.micro.cli", USAGE));
    }
    let path = options.dir.join(PATH);
    match std::fs::read(&path) {
        Ok(existing) if existing == CONTENTS.as_bytes() => {
            return Ok(Installed {
                path,
                written: false,
            });
        }
        Ok(_) if !options.force => {
            return Err(Error::conflict(
                "go.micro.cli",
                format!(
                    "skill already installed at {}; pass --force to update",
                    path.display()
                ),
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
    Ok(Installed {
        path,
        written: true,
    })
}

/// Parses `micro skill install` arguments.
///
/// The `install` subcommand may be present at index 0 or omitted.
///
/// # Errors
/// Fails when an argument is not `install`, `--dir`, `--dir=<dir>`, or
/// `--force`, when `--dir` has no value, or when a `~` path is used and
/// `HOME` is unset.
pub fn options_from_args(arguments: &[String]) -> Result<Options> {
    let mut options = Options::new();
    let mut index = usize::from(
        arguments
            .first()
            .is_some_and(|argument| argument == "install"),
    );
    while index < arguments.len() {
        let argument = arguments[index].as_str();
        if argument == "--force" {
            options.force = true;
            index += 1;
        } else if let Some(dir) = argument.strip_prefix("--dir=") {
            options.dir = expand_home(dir)?;
            index += 1;
        } else if argument == "--dir" {
            let Some(dir) = arguments.get(index + 1) else {
                return Err(Error::bad_request("go.micro.cli", USAGE));
            };
            if dir.starts_with("--") {
                return Err(Error::bad_request("go.micro.cli", USAGE));
            }
            options.dir = expand_home(dir)?;
            index += 2;
        } else {
            return Err(Error::bad_request("go.micro.cli", USAGE));
        }
    }
    Ok(options)
}

fn expand_home(dir: &str) -> Result<PathBuf> {
    if dir != "~" && !dir.starts_with("~/") {
        return Ok(PathBuf::from(dir));
    }
    let Some(home) = std::env::var_os("HOME") else {
        return Err(Error::bad_request(
            "go.micro.cli",
            "cannot expand `~`: HOME is not set",
        ));
    };
    let mut path = PathBuf::from(home);
    if let Some(rest) = dir.strip_prefix("~/") {
        path.push(rest);
    }
    Ok(path)
}

fn io_error(action: &str, path: &Path, error: std::io::Error) -> Error {
    Error::internal_server_error(
        "go.micro.cli",
        format!("{action} {}: {error}", path.display()),
    )
}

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
    fn install_force_replaces_a_non_utf8_skill() -> Result<()> {
        let dir = temp_dir("micro-skill-non-utf8");
        let installed = install(&Options::new().with_dir(&dir))?;
        std::fs::write(&installed.path, [0xff_u8, 0xfe, 0x00])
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
        let forced = install(&Options::new().with_dir(&dir).with_force())?;
        assert!(forced.written);
        let contents = std::fs::read(&forced.path)
            .map_err(|err| Error::internal_server_error("go.micro.cli", err.to_string()))?;
        assert_eq!(contents, CONTENTS.as_bytes());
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
    fn options_expand_home_prefixes() -> Result<()> {
        let Some(home) = std::env::var_os("HOME") else {
            return Ok(());
        };
        let options = options_from_args(&["--dir=~".to_owned()])?;
        assert_eq!(options.dir, PathBuf::from(&home));
        let options = options_from_args(&["--dir".to_owned(), "~/project".to_owned()])?;
        assert_eq!(options.dir, PathBuf::from(&home).join("project"));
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
