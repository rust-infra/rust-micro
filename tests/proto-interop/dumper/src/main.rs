//! Dump the micro-build descriptor for a `.proto` file.

#![allow(clippy::print_stderr)]

use std::{path::PathBuf, process::ExitCode};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let first = args.next();
    if first.as_deref() == Some("--print-protoc") {
        match protoc_bin_vendored::protoc_bin_path() {
            Ok(path) => {
                println!("{}", path.display());
                return ExitCode::SUCCESS;
            }
            Err(error) => {
                eprintln!("vendored protoc unavailable: {error}");
                return ExitCode::FAILURE;
            }
        }
    }
    let mut proto = None;
    let mut out = None;
    let mut pending = first.into_iter().chain(args);
    while let Some(argument) = pending.next() {
        match argument.as_str() {
            "--proto" => proto = pending.next().map(PathBuf::from),
            "--out" => out = pending.next().map(PathBuf::from),
            other => {
                eprintln!("unknown argument {other}");
                return ExitCode::FAILURE;
            }
        }
    }
    let (Some(proto), Some(out)) = (proto, out) else {
        eprintln!("usage: proto_dump --proto <file> --out <dir>");
        return ExitCode::FAILURE;
    };
    match micro_build::Builder::new()
        .out_dir(out)
        .compile_proto(proto)
        .emit_json(true)
        .compile()
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
