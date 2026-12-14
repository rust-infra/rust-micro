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
