#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
//! Library-level usage of `micro-cli` without spawning the binary.

use std::{
    fs,
    path::{Path, PathBuf},
};

use micro_cli::{
    generate,
    scaffold::{self, File, Options as ScaffoldOptions, Template},
};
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
fn custom_template_can_replace_the_default_scaffold() -> Result<()> {
    struct BusinessTemplate;

    impl Template for BusinessTemplate {
        fn files(&self, options: &ScaffoldOptions) -> Result<Vec<File>> {
            Ok(vec![
                File {
                    path: PathBuf::from("Cargo.toml"),
                    contents: "[package]\nname = \"business\"\n".to_owned(),
                },
                File {
                    path: PathBuf::from("src/business.rs"),
                    contents: format!("// business scaffold for {}\n", options.name),
                },
            ])
        }
    }

    let root = std::env::temp_dir().join(unique_id("micro-cli-library-template"));
    let options = ScaffoldOptions::new("orders").with_dir(&root);
    let written = scaffold::run(&options, &BusinessTemplate)?;
    assert_eq!(written.len(), 2);
    assert_eq!(
        fs::read_to_string(root.join("src/business.rs")).map_err(|err| io_error(
            "read",
            &root.join("src/business.rs"),
            err
        ))?,
        "// business scaffold for orders\n"
    );
    let _ = fs::remove_dir_all(&root);
    Ok(())
}

#[test]
fn generate_api_writes_bindings_and_scaffolds() -> Result<()> {
    let root = std::env::temp_dir().join(unique_id("micro-cli-library-generate"));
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

    let options = generate::Options {
        protos: vec![proto],
        out_dir: root.join("generated"),
        service_dir: root.join("services"),
        ..generate::Options::default()
    };
    let output = generate::run(&options)?;
    assert!(output.bindings.is_file());
    assert!(output.service_dir.join("greeter_service.rs").is_file());
    let service = fs::read_to_string(output.service_dir.join("greeter_service.rs"))
        .map_err(|err| io_error("read", &output.service_dir.join("greeter_service.rs"), err))?;
    assert!(service.contains("pub const NAME: &'static str = \"greeter\";"));

    let _ = fs::remove_dir_all(&root);
    Ok(())
}
