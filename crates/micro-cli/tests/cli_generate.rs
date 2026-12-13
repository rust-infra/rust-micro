#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
//! Process-level coverage for `micro generate`.

use std::{fs, path::Path, process::Command};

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

#[test]
fn generate_writes_relative_bindings_and_descriptor() -> Result<()> {
    let root = std::env::temp_dir().join(unique_id("micro-generate"));
    let proto_dir = root.join("proto");
    fs::create_dir_all(&proto_dir).map_err(|err| io_error("create", &proto_dir, err))?;
    let proto = proto_dir.join("greeter.proto");
    fs::write(
        &proto,
        r#"syntax = "proto3";
package demo.v1;

message HelloRequest { string name = 1; }
message HelloResponse { string greeting = 1; }

service Greeter {
  rpc Hello(HelloRequest) returns (HelloResponse);
}
"#,
    )
    .map_err(|err| io_error("write", &proto, err))?;

    let out_dir = root.join("generated");
    let service_dir = root.join("services");
    let proto_arg = proto.to_string_lossy().into_owned();
    let out_arg = out_dir.to_string_lossy().into_owned();
    let service_arg = service_dir.to_string_lossy().into_owned();
    let output = Command::new(env!("CARGO_BIN_EXE_micro"))
        .args([
            "generate",
            proto_arg.as_str(),
            "--out-dir",
            out_arg.as_str(),
            "--service-dir",
            service_arg.as_str(),
            "--json",
        ])
        .output()
        .expect("run micro generate");
    if !output.status.success() {
        return Err(Error::internal_server_error(
            "go.micro.cli",
            format!(
                "micro generate failed: {}",
                String::from_utf8_lossy(&output.stderr)
            ),
        ));
    }

    let bindings = fs::read_to_string(out_dir.join("rust_micro.rs"))
        .map_err(|err| io_error("read", &out_dir.join("rust_micro.rs"), err))?;
    assert!(bindings.contains("include!(\"_prost.rs\")"));
    assert!(!bindings.contains("OUT_DIR"));
    assert!(bindings.contains("pub trait GreeterService"));
    assert!(bindings.contains("pub struct GreeterClient"));
    assert!(bindings.contains("const NAME: &'static str = \"greeter\";"));

    let includes = fs::read_to_string(out_dir.join("_prost.rs"))
        .map_err(|err| io_error("read", &out_dir.join("_prost.rs"), err))?;
    assert!(!includes.contains("OUT_DIR"));
    assert!(includes.contains("include!(\"demo.v1.rs\")"));
    assert!(out_dir.join("rust_micro.json").is_file());

    let service_path = service_dir.join("greeter_service.rs");
    let service =
        fs::read_to_string(&service_path).map_err(|err| io_error("read", &service_path, err))?;
    assert!(service.contains("pub struct Greeter"));
    assert!(service.contains("impl GreeterService for Greeter"));
    assert!(service.contains("pub const NAME: &'static str = <Self as GreeterService>::NAME;"));
    assert!(service.contains("crate::generated::demo::v1::HelloRequest"));
    assert!(service.contains("register_greeter"));
    let module = fs::read_to_string(service_dir.join("mod.rs"))
        .map_err(|err| io_error("read", &service_dir.join("mod.rs"), err))?;
    assert!(module.contains("pub mod greeter_service;"));
    assert!(module.contains("pub use greeter_service::Greeter;"));
    assert!(module.contains("pub use greeter_service::register as register_greeter;"));

    fs::write(&service_path, "// user implementation\n")
        .map_err(|err| io_error("write", &service_path, err))?;
    let rerun = Command::new(env!("CARGO_BIN_EXE_micro"))
        .args([
            "generate",
            proto_arg.as_str(),
            "--out-dir",
            out_arg.as_str(),
            "--service-dir",
            service_arg.as_str(),
        ])
        .output()
        .expect("rerun micro generate");
    assert!(rerun.status.success());
    assert_eq!(
        fs::read_to_string(&service_path).map_err(|err| io_error("read", &service_path, err))?,
        "// user implementation\n"
    );

    let _ = fs::remove_dir_all(&root);
    Ok(())
}
