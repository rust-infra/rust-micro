//! `.proto` bindings and editable service implementation scaffolds.

use std::path::PathBuf;

use micro_core::errors::{Error, Result};

/// Command usage text.
pub const USAGE: &str = "usage: micro generate <proto>... [--include <dir>]... [--out-dir <dir>] [--service-dir <dir>] [--json]";
/// Default bindings output directory.
pub const DEFAULT_OUT_DIR: &str = "src/generated";
/// Default service scaffold directory.
pub const DEFAULT_SERVICE_DIR: &str = "src/services";

/// Code generation inputs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// `.proto` files to compile.
    pub protos: Vec<PathBuf>,
    /// Additional import directories.
    pub includes: Vec<PathBuf>,
    /// Generated bindings directory.
    pub out_dir: PathBuf,
    /// Editable service implementation directory.
    pub service_dir: PathBuf,
    /// Whether to emit `rust_micro.json`.
    pub emit_json: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            protos: Vec::new(),
            includes: Vec::new(),
            out_dir: PathBuf::from(DEFAULT_OUT_DIR),
            service_dir: PathBuf::from(DEFAULT_SERVICE_DIR),
            emit_json: false,
        }
    }
}

/// Paths produced by a successful generation run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// Generated `rust_micro.rs` bindings file.
    pub bindings: PathBuf,
    /// Generated JSON service descriptor, when requested.
    pub descriptor: Option<PathBuf>,
    /// Directory used for service implementation scaffolds.
    pub service_dir: PathBuf,
}

/// Parses `micro generate` arguments.
///
/// The command name may be present at index 0 or omitted.
///
/// # Errors
/// Fails for missing values, unknown flags, or missing proto inputs.
pub fn options_from_args(arguments: &[String]) -> Result<Options> {
    let mut options = Options::default();
    let mut index = usize::from(
        arguments
            .first()
            .is_some_and(|argument| argument == "generate"),
    );
    while index < arguments.len() {
        let argument = &arguments[index];
        if let Some(value) = argument
            .strip_prefix("--out-dir=")
            .or_else(|| argument.strip_prefix("--out_dir="))
        {
            options.out_dir = PathBuf::from(value);
        } else if let Some(value) = argument
            .strip_prefix("--service-dir=")
            .or_else(|| argument.strip_prefix("--service_dir="))
        {
            options.service_dir = PathBuf::from(value);
        } else if let Some(value) = argument.strip_prefix("--include=") {
            options.includes.push(PathBuf::from(value));
        } else {
            match argument.as_str() {
                "--out-dir" | "--out_dir" => {
                    options.out_dir = PathBuf::from(next_flag_value(arguments, index, argument)?);
                    index += 1;
                }
                "--service-dir" | "--service_dir" => {
                    options.service_dir =
                        PathBuf::from(next_flag_value(arguments, index, argument)?);
                    index += 1;
                }
                "--include" => {
                    options
                        .includes
                        .push(PathBuf::from(next_flag_value(arguments, index, argument)?));
                    index += 1;
                }
                "--json" => options.emit_json = true,
                other if other.starts_with("--") => {
                    return Err(Error::bad_request(
                        "go.micro.cli",
                        format!("unknown generate flag {other}; {USAGE}"),
                    ));
                }
                proto => options.protos.push(PathBuf::from(proto)),
            }
        }
        index += 1;
    }
    if options.protos.is_empty() {
        return Err(Error::bad_request(
            "go.micro.cli",
            format!("missing .proto input; {USAGE}"),
        ));
    }
    Ok(options)
}

/// Runs the code generator.
///
/// Existing service scaffolds and `services/mod.rs` are preserved.
///
/// # Errors
/// Fails when protoc cannot parse the inputs or generated files cannot be
/// written.
pub fn run(options: &Options) -> Result<Output> {
    let mut builder = micro_build::Builder::new()
        .out_dir(&options.out_dir)
        .relative_includes(true)
        .service_scaffolds(&options.service_dir)
        .emit_json(options.emit_json);
    for proto in &options.protos {
        builder = builder.compile_proto(proto.clone());
    }
    for include in &options.includes {
        builder = builder.include(include.clone());
    }
    builder.compile()?;
    Ok(Output {
        bindings: options.out_dir.join("rust_micro.rs"),
        descriptor: options
            .emit_json
            .then(|| options.out_dir.join("rust_micro.json")),
        service_dir: options.service_dir.clone(),
    })
}

fn next_flag_value<'a>(arguments: &'a [String], index: usize, flag: &str) -> Result<&'a str> {
    arguments
        .get(index + 1)
        .filter(|value| !value.starts_with("--"))
        .map(String::as_str)
        .ok_or_else(|| {
            Error::bad_request("go.micro.cli", format!("{flag} requires a value; {USAGE}"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_inputs_includes_and_output() -> Result<()> {
        let options = options_from_args(&[
            "generate".to_owned(),
            "proto/greeter.proto".to_owned(),
            "proto/common.proto".to_owned(),
            "--include".to_owned(),
            "proto".to_owned(),
            "--include=third_party".to_owned(),
            "--out-dir=generated".to_owned(),
            "--service-dir=services".to_owned(),
            "--json".to_owned(),
        ])?;
        assert_eq!(
            options.protos,
            vec![
                PathBuf::from("proto/greeter.proto"),
                PathBuf::from("proto/common.proto")
            ]
        );
        assert_eq!(
            options.includes,
            vec![PathBuf::from("proto"), PathBuf::from("third_party")]
        );
        assert_eq!(options.out_dir, PathBuf::from("generated"));
        assert_eq!(options.service_dir, PathBuf::from("services"));
        assert!(options.emit_json);
        Ok(())
    }

    #[test]
    fn accepts_command_less_arguments_and_defaults() -> Result<()> {
        let options = options_from_args(&["proto/greeter.proto".to_owned()])?;
        assert_eq!(options.out_dir, PathBuf::from(DEFAULT_OUT_DIR));
        assert_eq!(options.service_dir, PathBuf::from(DEFAULT_SERVICE_DIR));
        assert!(!options.emit_json);
        Ok(())
    }

    #[test]
    fn rejects_missing_values_and_inputs() {
        assert!(options_from_args(&["generate".to_owned(), "--out-dir".to_owned()]).is_err());
        assert!(options_from_args(&["generate".to_owned(), "--include".to_owned()]).is_err());
        assert!(options_from_args(&["generate".to_owned(), "--service-dir".to_owned()]).is_err());
        assert!(options_from_args(&["generate".to_owned(), "--json".to_owned()]).is_err());
        assert!(
            options_from_args(&[
                "generate".to_owned(),
                "proto/greeter.proto".to_owned(),
                "--unknown".to_owned()
            ])
            .is_err()
        );
    }
}
