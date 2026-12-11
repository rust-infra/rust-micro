//! `.proto` code generation for `build.rs`.
//!
//! # Status
//!
//! The generator itself is written against `prost-build` + `protox` (a pure-Rust
//! `.proto` parser, so no system `protoc` is needed at build time). Neither crate
//! is available in this environment's offline crate cache, so [`Builder::compile`]
//! currently reports that clearly instead of silently emitting nothing.
//!
//! Until the toolchain is available, the supported path is `#[micro::handler]`,
//! which needs no `.proto` file at all:
//!
//! ```ignore
//! #[micro::handler]
//! impl Greeter {
//!     pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> { ... }
//! }
//! ```
//!
//! Both paths produce the same wire format (`application/protobuf` for proto
//! definitions, `application/json` for the macro), so a service can start with the
//! macro and migrate to generated stubs without changing its registry record.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::field_reassign_with_default
    )
)]

use std::path::{Path, PathBuf};

use micro_core::errors::{Error, Result};

/// Code generator configuration.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    out_dir: Option<PathBuf>,
    includes: Vec<PathBuf>,
    files: Vec<PathBuf>,
    emit_json: bool,
}

impl Builder {
    /// New builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Directory for generated files; defaults to `OUT_DIR`.
    #[must_use]
    pub fn out_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.out_dir = Some(dir.into());
        self
    }

    /// Adds an include path for `import` resolution.
    #[must_use]
    pub fn include(mut self, dir: impl Into<PathBuf>) -> Self {
        self.includes.push(dir.into());
        self
    }

    /// Compiles one `.proto` file.
    #[must_use]
    pub fn compile_proto(mut self, file: impl Into<PathBuf>) -> Self {
        self.files.push(file.into());
        self
    }

    /// Also emits the JSON descriptor, matching `protoc-gen-micro`'s output.
    #[must_use]
    pub fn emit_json(mut self, emit: bool) -> Self {
        self.emit_json = emit;
        self
    }

    /// Runs the generator.
    ///
    /// # Errors
    /// Always, while `prost-build`/`protox` are unavailable; see the module docs.
    pub fn compile(self) -> Result<()> {
        if self.files.is_empty() {
            return Err(Error::bad_request(
                "go.micro.build",
                "no .proto files given to micro_build::Builder::compile_proto",
            ));
        }
        let names: Vec<String> = self.files.iter().map(|path| display(path)).collect();
        Err(Error::service_unavailable(
            "go.micro.build",
            format!(
                "generating {names:?} requires the `prost-build` and `protox` crates, which are not in this \
                 environment's offline crate cache. Use #[micro::handler] for now, or run the generator on a \
                 networked machine with: prost-build + protox + protoc-gen-micro"
            ),
        ))
    }

    /// Generated output directory (`OUT_DIR` by default).
    #[must_use]
    pub fn output_directory(&self) -> Option<&Path> {
        self.out_dir.as_deref()
    }

    /// Whether JSON descriptors were requested.
    #[must_use]
    pub fn emits_json(&self) -> bool {
        self.emit_json
    }
}

fn display(path: &Path) -> String {
    path.display().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_input_is_rejected() {
        assert!(Builder::new().compile().is_err());
    }

    #[test]
    fn missing_toolchain_is_reported_clearly() {
        let err = Builder::new()
            .compile_proto("greeter.proto")
            .compile()
            .expect_err("unavailable");
        assert!(err.detail.contains("prost-build"));
        assert_eq!(err.code, 503);
    }

    #[test]
    fn records_configuration() {
        let builder = Builder::new()
            .out_dir("gen")
            .include("proto")
            .compile_proto("proto/greeter.proto")
            .emit_json(true);
        assert_eq!(builder.output_directory(), Some(Path::new("gen")));
        assert!(builder.emits_json());
    }
}
