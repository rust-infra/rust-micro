//! `.proto` code generation for `build.rs`.
//!
//! The generator uses `prost-build` for message types and the vendored `protoc`
//! binary from `protoc-bin-vendored`, so a build does not depend on a system
//! installation of the compiler. In addition to prost's output it emits
//! `rust_micro.rs`:
//!
//! * a server trait for every service (`GreeterService`),
//! * one `micro_core::server::Handler`/`StreamHandler` per RPC,
//! * a typed `GreeterClient`, and
//! * `register_greeter(server, Arc<MyGreeter>)`.
//!
//! A `build.rs` normally looks like this:
//!
//! ```ignore
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     micro_build::Builder::new()
//!         .include("proto")
//!         .compile_proto("proto/greeter.proto")
//!         .compile()?;
//!     Ok(())
//! }
//! ```
//!
//! and the crate includes the generated file at its root:
//!
//! ```ignore
//! include!(concat!(env!("OUT_DIR"), "/rust_micro.rs"));
//! ```
//!
//! Generated handlers accept both protobuf (`application/protobuf`, the
//! default) and JSON (`application/json`), selecting the codec from the
//! request `Content-Type` and using the embedded descriptor set for canonical
//! proto3 JSON. Generated clients use the client's configured content type
//! (JSON by default, matching go-micro). Streaming methods return the
//! framework's typed `client::Stream` so callers can use `send_proto` and
//! `recv_proto`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::field_reassign_with_default
    )
)]

use std::{
    collections::BTreeSet,
    fmt::Write as _,
    path::{Path, PathBuf},
};

use heck::{ToSnakeCase as _, ToUpperCamelCase as _};
use micro_core::errors::{Error, Result};
use prost::Message as _;
use prost_types::{
    FileDescriptorProto, FileDescriptorSet, MethodDescriptorProto, ServiceDescriptorProto,
};

/// Code generator configuration.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    out_dir: Option<PathBuf>,
    includes: Vec<PathBuf>,
    files: Vec<PathBuf>,
    emit_json: bool,
    relative_includes: bool,
    service_dir: Option<PathBuf>,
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

    /// Also emits a machine-readable service descriptor.
    #[must_use]
    pub fn emit_json(mut self, emit: bool) -> Self {
        self.emit_json = emit;
        self
    }

    /// Emits `include!` paths relative to the generated files instead of
    /// relying on Cargo's `OUT_DIR`.
    ///
    /// This makes checked-in CLI output usable outside `build.rs`.
    #[must_use]
    pub fn relative_includes(mut self, enabled: bool) -> Self {
        self.relative_includes = enabled;
        self
    }

    /// Writes one editable implementation scaffold per proto service into
    /// `dir`.
    ///
    /// Existing service files and `mod.rs` are never overwritten.
    #[must_use]
    pub fn service_scaffolds(mut self, dir: impl Into<PathBuf>) -> Self {
        self.service_dir = Some(dir.into());
        self
    }

    /// Runs the generator.
    ///
    /// # Errors
    /// Fails when no input is given, `OUT_DIR` is unavailable, `protoc` cannot
    /// parse the inputs, or an output file cannot be written.
    pub fn compile(self) -> Result<()> {
        if self.files.is_empty() {
            return Err(Error::bad_request(
                "go.micro.build",
                "no .proto files given to micro_build::Builder::compile_proto",
            ));
        }

        let out_dir = self
            .out_dir
            .clone()
            .or_else(|| std::env::var_os("OUT_DIR").map(PathBuf::from))
            .ok_or_else(|| {
                Error::bad_request(
                    "go.micro.build",
                    "OUT_DIR is not set; call Builder::out_dir or run from build.rs",
                )
            })?;
        std::fs::create_dir_all(&out_dir)
            .map_err(|err| io_error("create output directory", &out_dir, err))?;

        let descriptor_path = out_dir.join("rust_micro_descriptor.bin");
        let protoc = protoc_bin_vendored::protoc_bin_path().map_err(|err| {
            Error::service_unavailable(
                "go.micro.build",
                format!("vendored protoc is unavailable: {err}"),
            )
        })?;

        let mut config = prost_build::Config::new();
        config.out_dir(&out_dir);
        config.protoc_executable(protoc);
        config.file_descriptor_set_path(&descriptor_path);
        config.include_file("_prost.rs");

        let includes = self.includes_or_file_parents();
        config
            .compile_protos(&self.files, &includes)
            .map_err(|err| Error::bad_request("go.micro.build", format!("protoc: {err}")))?;

        if self.relative_includes {
            make_includes_relative(&out_dir.join("_prost.rs"))?;
        }

        let descriptor = std::fs::read(&descriptor_path)
            .map_err(|err| io_error("read descriptor set", &descriptor_path, err))?;
        let set = FileDescriptorSet::decode(descriptor.as_slice()).map_err(|err| {
            Error::internal_server_error("go.micro.build", format!("decode descriptor set: {err}"))
        })?;

        let source = generate(&set, self.relative_includes)?;
        if let Some(service_dir) = &self.service_dir {
            write_service_scaffolds(&set, service_dir)?;
        }
        let source_path = out_dir.join("rust_micro.rs");
        std::fs::write(&source_path, source)
            .map_err(|err| io_error("write generated bindings", &source_path, err))?;

        if self.emit_json {
            let json = service_descriptor(&set)?;
            let json_path = out_dir.join("rust_micro.json");
            std::fs::write(&json_path, json)
                .map_err(|err| io_error("write service descriptor", &json_path, err))?;
        }
        Ok(())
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

    fn includes_or_file_parents(&self) -> Vec<PathBuf> {
        if !self.includes.is_empty() {
            return self.includes.clone();
        }
        let mut parents = BTreeSet::new();
        for file in &self.files {
            if let Some(parent) = file.parent() {
                parents.insert(parent.to_path_buf());
            }
        }
        if parents.is_empty() {
            vec![PathBuf::from(".")]
        } else {
            parents.into_iter().collect()
        }
    }
}

fn io_error(action: &str, path: &Path, error: std::io::Error) -> Error {
    Error::internal_server_error(
        "go.micro.build",
        format!("{action} {}: {error}", path.display()),
    )
}

fn make_includes_relative(path: &Path) -> Result<()> {
    let source =
        std::fs::read_to_string(path).map_err(|err| io_error("read include file", path, err))?;
    std::fs::write(path, rewrite_includes(&source))
        .map_err(|err| io_error("write include file", path, err))
}

fn rewrite_includes(source: &str) -> String {
    const PREFIX: &str = "include!(concat!(env!(\"OUT_DIR\"), \"/";

    let mut rewritten = String::with_capacity(source.len());
    for line in source.lines() {
        let Some(start) = line.find(PREFIX) else {
            rewritten.push_str(line);
            rewritten.push('\n');
            continue;
        };
        let rest = &line[start + PREFIX.len()..];
        let Some(end) = rest.find("\"))") else {
            rewritten.push_str(line);
            rewritten.push('\n');
            continue;
        };
        rewritten.push_str(&line[..start]);
        rewritten.push_str("include!(\"");
        rewritten.push_str(&rest[..end]);
        rewritten.push_str("\");\n");
    }
    rewritten
}

fn write_line(out: &mut String, line: impl AsRef<str>) -> Result<()> {
    writeln!(out, "{}", line.as_ref())
        .map_err(|err| Error::internal_server_error("go.micro.build", err.to_string()))
}

fn write_service_scaffolds(set: &FileDescriptorSet, dir: &Path) -> Result<()> {
    let packages: Vec<String> = set
        .file
        .iter()
        .map(|file| file.package().to_owned())
        .collect();
    let services: Vec<_> = set
        .file
        .iter()
        .flat_map(|file| {
            file.service
                .iter()
                .map(move |service| (file.clone(), service.clone()))
        })
        .collect();
    if services.is_empty() {
        return Ok(());
    }

    std::fs::create_dir_all(dir).map_err(|err| io_error("create service directory", dir, err))?;
    let mut modules = Vec::with_capacity(services.len());
    let mut names = BTreeSet::new();
    for (file, service) in services {
        let service_name = service.name();
        if service_name.is_empty() {
            return Err(Error::bad_request(
                "go.micro.build",
                "service descriptor has an empty name",
            ));
        }
        if service.method.is_empty() {
            return Err(Error::bad_request(
                "go.micro.build",
                format!("service {service_name} has no methods"),
            ));
        }
        let module = format!("{}_service", service_name.to_snake_case());
        if !names.insert(module.clone()) {
            return Err(Error::bad_request(
                "go.micro.build",
                format!("duplicate service scaffold {module}"),
            ));
        }
        let path = dir.join(format!("{module}.rs"));
        if !path.exists() {
            let source = service_scaffold(&file, &service, &packages)?;
            std::fs::write(&path, source)
                .map_err(|err| io_error("write service scaffold", &path, err))?;
        }
        modules.push((module, service_name.to_owned()));
    }

    let mod_path = dir.join("mod.rs");
    if !mod_path.exists() {
        let mut source = String::from(
            "#![allow(dead_code, unused_imports)]\n\
             //! Service implementation scaffolds generated by `micro generate`.\n\n",
        );
        for (module, _) in &modules {
            write_line(&mut source, format!("pub mod {module};"))?;
        }
        source.push('\n');
        for (module, service) in &modules {
            write_line(&mut source, format!("pub use {module}::{service};"))?;
            write_line(
                &mut source,
                format!(
                    "pub use {module}::register as register_{};",
                    service.to_snake_case()
                ),
            )?;
        }
        std::fs::write(&mod_path, source)
            .map_err(|err| io_error("write service module", &mod_path, err))?;
    }
    Ok(())
}

fn service_scaffold(
    file: &FileDescriptorProto,
    service: &ServiceDescriptorProto,
    packages: &[String],
) -> Result<String> {
    let service_name = service.name();
    let qualified = if file.package().is_empty() {
        service_name.to_owned()
    } else {
        format!("{}.{service_name}", file.package())
    };
    let trait_name = format!("{service_name}Service");
    let register_name = format!("register_{}", service_name.to_snake_case());
    let mut source = String::new();
    write_line(
        &mut source,
        format!("//! Service implementation scaffold for `{qualified}`."),
    )?;
    write_line(&mut source, "")?;
    write_line(
        &mut source,
        format!("use crate::generated::services::{{{trait_name}, {register_name}}};"),
    )?;
    write_line(&mut source, "use rust_micro::prelude::*;")?;
    write_line(&mut source, "")?;
    write_line(&mut source, "#[derive(Default)]")?;
    write_line(&mut source, format!("pub struct {service_name};"))?;
    write_line(&mut source, "")?;
    write_line(&mut source, format!("impl {service_name} {{"))?;
    write_line(
        &mut source,
        "    /// Default registry name derived from the proto service.",
    )?;
    write_line(
        &mut source,
        format!(
            "    pub const NAME: &'static str = \"{}\";",
            service_name.to_snake_case()
        ),
    )?;
    write_line(&mut source, "}")?;
    write_line(&mut source, "")?;
    write_line(&mut source, "#[rust_micro::async_trait]")?;
    write_line(
        &mut source,
        format!("impl {trait_name} for {service_name} {{"),
    )?;
    for method in &service.method {
        let name = method.name().to_snake_case();
        let request = service_type_path(&rust_type(file, method.input_type(), packages)?);
        let response = service_type_path(&rust_type(file, method.output_type(), packages)?);
        let endpoint = format!("{service_name}.{}", method.name());
        let signature = match (method.client_streaming(), method.server_streaming()) {
            (false, false) => format!(
                "    async fn {name}(&self, _ctx: Context, _request: {request}) -> Result<{response}> {{"
            ),
            (false, true) => format!(
                "    async fn {name}(&self, _ctx: Context, _request: {request}, _stream: &mut ServerStream) -> Result<()> {{"
            ),
            (true, false) => format!(
                "    async fn {name}(&self, _ctx: Context, _stream: &mut ServerStream) -> Result<{response}> {{"
            ),
            (true, true) => format!(
                "    async fn {name}(&self, _ctx: Context, _stream: &mut ServerStream) -> Result<()> {{"
            ),
        };
        write_line(&mut source, signature)?;
        write_line(
            &mut source,
            format!(
                "        Err(Error::internal_server_error(\"go.micro.service\", \"{endpoint} is not implemented\"))"
            ),
        )?;
        write_line(&mut source, "    }")?;
        write_line(&mut source, "")?;
    }
    write_line(&mut source, "}")?;
    write_line(&mut source, "")?;
    write_line(
        &mut source,
        "/// Registers this implementation on `server`.",
    )?;
    write_line(
        &mut source,
        "pub fn register(server: &Server) -> Result<()> {",
    )?;
    write_line(
        &mut source,
        format!("    {register_name}(server, Arc::new({service_name}))"),
    )?;
    write_line(&mut source, "}")?;
    Ok(source)
}

fn service_type_path(path: &str) -> String {
    path.strip_prefix("super::").map_or_else(
        || path.to_owned(),
        |relative| format!("crate::generated::{relative}"),
    )
}

fn generate(set: &FileDescriptorSet, relative_includes: bool) -> Result<String> {
    let mut source = String::from("// @generated by micro-build; do not edit.\n");
    if relative_includes {
        source.push_str("include!(\"_prost.rs\");\n");
    } else {
        source.push_str("include!(concat!(env!(\"OUT_DIR\"), \"/_prost.rs\"));\n");
    }
    source.push_str(
        "\n/// Embedded protobuf descriptors used for canonical proto3 JSON codecs.\n\
         #[doc(hidden)]\n\
         pub fn proto_json_schema() -> ::rust_micro::Result<&'static ::rust_micro::codec::ProtoJson> {\n\
         \tstatic SCHEMA: ::std::sync::OnceLock<::std::result::Result<::rust_micro::codec::ProtoJson, ::std::string::String>> = ::std::sync::OnceLock::new();\n\
         \tSCHEMA\n\
         \t\t.get_or_init(|| {\n\
         \t\t\t::rust_micro::codec::ProtoJson::decode(include_bytes!(\"rust_micro_descriptor.bin\"))\n\
         \t\t\t\t.map_err(|err| err.to_string())\n\
         \t\t})\n\
         \t\t.as_ref()\n\
         \t\t.map_err(|err| ::rust_micro::Error::internal_server_error(\"go.micro.codec.json\", err.clone()))\n\
         }\n",
    );
    source.push_str("\n#[allow(dead_code)]\npub mod services {\n\tuse ::std::sync::Arc;\n");
    let packages: Vec<String> = set
        .file
        .iter()
        .map(|file| file.package().to_owned())
        .collect();

    for file in &set.file {
        for service in &file.service {
            emit_service(&mut source, file, service, &packages)?;
        }
    }

    source.push_str("}\n");
    Ok(source)
}

fn emit_service(
    out: &mut String,
    file: &FileDescriptorProto,
    service: &ServiceDescriptorProto,
    packages: &[String],
) -> Result<()> {
    let service_name = service.name();
    if service_name.is_empty() {
        return Err(Error::bad_request(
            "go.micro.build",
            "service descriptor has an empty name",
        ));
    }
    if service.method.is_empty() {
        return Err(Error::bad_request(
            "go.micro.build",
            format!("service {service_name} has no methods"),
        ));
    }

    let trait_name = format!("{service_name}Service");
    let client_name = format!("{service_name}Client");
    let register_name = format!("register_{}", service_name.to_snake_case());

    write_line(
        out,
        format!("\n\t/// Server trait generated for `{service_name}`."),
    )?;
    write_line(out, "\t#[::rust_micro::core::async_trait::async_trait]")?;
    write_line(
        out,
        format!("\tpub trait {trait_name}: Send + Sync + 'static {{"),
    )?;
    for method in &service.method {
        emit_trait_method(out, file, method, packages)?;
    }
    write_line(out, "\t}\n")?;

    for method in &service.method {
        emit_handler(out, file, service_name, &trait_name, method, packages)?;
    }

    write_line(
        out,
        format!("\t/// Registers every method of `{service_name}` on `server`."),
    )?;
    write_line(
        out,
        format!(
            "\tpub fn {register_name}<S: {trait_name}>(server: &::rust_micro::server::Server, service: Arc<S>) -> ::rust_micro::Result<()> {{"
        ),
    )?;
    for method in &service.method {
        let handler = handler_type(service_name, method.name());
        let register = if is_streaming(method) {
            "handle_stream"
        } else {
            "handle"
        };
        write_line(
            out,
            format!(
                "\t\tserver.{register}(Arc::new({handler} {{ service: Arc::clone(&service) }}))?;"
            ),
        )?;
    }
    write_line(out, "\t\tOk(())\n\t}\n")?;

    write_line(
        out,
        format!("\t/// Client stub generated for `{service_name}`."),
    )?;
    write_line(out, "\t#[derive(Clone)]")?;
    write_line(out, format!("\tpub struct {client_name} {{"))?;
    write_line(out, "\t\tclient: ::rust_micro::client::Client,")?;
    write_line(out, "\t\tservice: String,")?;
    write_line(out, "\t}\n")?;
    write_line(out, format!("\timpl {client_name} {{"))?;
    write_line(
        out,
        "\t\t/// Builds a stub for the configured service name.\n\t\t#[must_use]\n\t\tpub fn new(client: ::rust_micro::client::Client, service: impl Into<String>) -> Self { Self { client, service: service.into() } }",
    )?;
    for method in &service.method {
        emit_client_method(out, file, service_name, method, packages)?;
    }
    write_line(out, "\t}\n")?;
    Ok(())
}

fn emit_trait_method(
    out: &mut String,
    file: &FileDescriptorProto,
    method: &MethodDescriptorProto,
    packages: &[String],
) -> Result<()> {
    let name = method.name().to_snake_case();
    let request = rust_type(file, method.input_type(), packages)?;
    let response = rust_type(file, method.output_type(), packages)?;
    let signature = match (method.client_streaming(), method.server_streaming()) {
        (false, false) => format!(
            "async fn {name}(&self, ctx: ::rust_micro::Context, request: {request}) -> ::rust_micro::Result<{response}>;"
        ),
        (false, true) => format!(
            "async fn {name}(&self, ctx: ::rust_micro::Context, request: {request}, stream: &mut ::rust_micro::server::Stream) -> ::rust_micro::Result<()>;"
        ),
        (true, false) => format!(
            "async fn {name}(&self, ctx: ::rust_micro::Context, stream: &mut ::rust_micro::server::Stream) -> ::rust_micro::Result<{response}>;"
        ),
        (true, true) => format!(
            "async fn {name}(&self, ctx: ::rust_micro::Context, stream: &mut ::rust_micro::server::Stream) -> ::rust_micro::Result<()>;"
        ),
    };
    write_line(out, format!("\t\t{signature}"))
}

fn emit_handler(
    out: &mut String,
    file: &FileDescriptorProto,
    service_name: &str,
    trait_name: &str,
    method: &MethodDescriptorProto,
    packages: &[String],
) -> Result<()> {
    let handler = handler_type(service_name, method.name());
    let endpoint = format!("{service_name}.{}", method.name());
    let request = rust_type(file, method.input_type(), packages)?;
    let response = rust_type(file, method.output_type(), packages)?;
    let call = method.name().to_snake_case();

    write_line(out, format!("\t/// Generated handler for `{endpoint}`."))?;
    write_line(out, "\t#[doc(hidden)]")?;
    write_line(out, format!("\tpub struct {handler}<S> {{"))?;
    write_line(out, "\t\tservice: Arc<S>,")?;
    write_line(out, "\t}\n")?;

    if is_streaming(method) {
        write_line(out, "\t#[::rust_micro::core::async_trait::async_trait]")?;
        write_line(
            out,
            format!(
                "\timpl<S: {trait_name}> ::rust_micro::server::StreamHandler for {handler}<S> {{"
            ),
        )?;
        write_line(
            out,
            format!("\t\tfn endpoint(&self) -> &str {{ \"{endpoint}\" }}"),
        )?;
        write_line(
            out,
            "\t\tasync fn handle(&self, stream: &mut ::rust_micro::server::Stream) -> ::rust_micro::Result<()> {",
        )?;
        write_line(
            out,
            "\t\t\tstream.set_proto_json_schema(super::proto_json_schema()?);",
        )?;
        write_line(out, "\t\t\tlet ctx = stream.context().clone();")?;
        match (method.client_streaming(), method.server_streaming()) {
            (false, true) => {
                write_line(
                    out,
                    format!(
                        "\t\t\tlet request = stream.request_proto::<{request}>()?.ok_or_else(|| ::rust_micro::Error::bad_request(\"go.micro.build\", \"stream request body is missing\"))?;"
                    ),
                )?;
                write_line(
                    out,
                    format!("\t\t\tself.service.{call}(ctx, request, stream).await?;"),
                )?;
            }
            (true, false) => {
                write_line(
                    out,
                    format!("\t\t\tlet response = self.service.{call}(ctx, stream).await?;"),
                )?;
                write_line(out, "\t\t\tstream.send_proto(&response).await?;")?;
            }
            (true, true) => {
                write_line(
                    out,
                    format!("\t\t\tself.service.{call}(ctx, stream).await?;"),
                )?;
            }
            (false, false) => {}
        }
        write_line(out, "\t\t\tstream.close().await\n\t\t}\n\t}\n")?;
    } else {
        write_line(out, "\t#[::rust_micro::core::async_trait::async_trait]")?;
        write_line(
            out,
            format!("\timpl<S: {trait_name}> ::rust_micro::server::Handler for {handler}<S> {{"),
        )?;
        write_line(
            out,
            format!("\t\tfn endpoint(&self) -> &str {{ \"{endpoint}\" }}"),
        )?;
        write_line(
            out,
            "\t\tasync fn handle(&self, ctx: ::rust_micro::Context, body: ::rust_micro::bytes::Bytes) -> ::rust_micro::Result<::rust_micro::bytes::Bytes> {",
        )?;
        write_line(out, "\t\t\tlet schema = super::proto_json_schema()?;")?;
        write_line(
            out,
            "\t\t\tlet content_type = ::rust_micro::codec::request_content_type(&ctx).to_owned();",
        )?;
        write_line(
            out,
            format!(
                "\t\t\tlet request: {request} = schema.decode_request(&content_type, &body, \"{endpoint}\")?;"
            ),
        )?;
        write_line(
            out,
            format!("\t\t\tlet response: {response} = self.service.{call}(ctx, request).await?;"),
        )?;
        write_line(
            out,
            format!(
                "\t\t\tschema.encode_response(&content_type, &response, \"{endpoint}\")\n\t\t}}\n\t}}\n"
            ),
        )?;
    }
    Ok(())
}

fn emit_client_method(
    out: &mut String,
    file: &FileDescriptorProto,
    service_name: &str,
    method: &MethodDescriptorProto,
    packages: &[String],
) -> Result<()> {
    let name = method.name().to_snake_case();
    let endpoint = format!("{service_name}.{}", method.name());
    let request = rust_type(file, method.input_type(), packages)?;
    let response = rust_type(file, method.output_type(), packages)?;

    if !is_streaming(method) {
        write_line(
            out,
            format!(
                "\t\t/// Calls `{endpoint}`.\n\t\tpub async fn {name}(&self, ctx: &::rust_micro::Context, request: &{request}) -> ::rust_micro::Result<{response}> {{"
            ),
        )?;
        write_line(
            out,
            format!(
                "\t\t\tlet schema = super::proto_json_schema()?;\n\
                 \t\t\tlet content_type = self.client.options().content_type.as_str();\n\
                 \t\t\tlet body = schema.encode_request(content_type, request, \"{endpoint}\")?;\n\
                 \t\t\tlet response = self.client.call_raw(ctx, &self.service, \"{endpoint}\", body, content_type).await?;\n\
                 \t\t\tschema.decode_response(content_type, &response, \"{endpoint}\")\n\t\t}}\n"
            ),
        )?;
    } else {
        let request_arg = if method.client_streaming() {
            String::new()
        } else {
            format!(", request: &{request}")
        };
        write_line(
            out,
            format!(
                "\t\t/// Opens the `{endpoint}` stream.\n\t\tpub async fn {name}_stream(&self, ctx: &::rust_micro::Context{request_arg}) -> ::rust_micro::Result<::rust_micro::client::Stream> {{"
            ),
        )?;
        write_line(out, "\t\t\tlet schema = super::proto_json_schema()?;")?;
        write_line(
            out,
            "\t\t\tlet content_type = self.client.options().content_type.as_str();",
        )?;
        if method.client_streaming() {
            write_line(out, "\t\t\tlet body = ::rust_micro::bytes::Bytes::new();")?;
        } else {
            write_line(
                out,
                format!(
                    "\t\t\tlet body = schema.encode_request(content_type, request, \"{endpoint}\")?;"
                ),
            )?;
        }
        write_line(
            out,
            format!(
                "\t\t\tlet mut stream = self.client.stream_raw(ctx, &self.service, \"{endpoint}\", body, content_type).await?;\n\
                 \t\t\tstream.set_proto_json_schema(schema);\n\
                 \t\t\tOk(stream)\n\t\t}}\n"
            ),
        )?;
        let _ = response;
    }
    Ok(())
}

fn service_descriptor(set: &FileDescriptorSet) -> Result<String> {
    let mut services = Vec::new();
    for file in &set.file {
        for service in &file.service {
            let methods: Vec<_> = service
                .method
                .iter()
                .map(|method| {
                    serde_json::json!({
                        "name": method.name(),
                        "endpoint": format!("{}.{}", service.name(), method.name()),
                        "input": method.input_type(),
                        "output": method.output_type(),
                        "client_streaming": method.client_streaming(),
                        "server_streaming": method.server_streaming(),
                    })
                })
                .collect();
            services.push(serde_json::json!({
                "package": file.package(),
                "name": service.name(),
                "methods": methods,
            }));
        }
    }
    serde_json::to_string_pretty(&serde_json::json!({ "services": services }))
        .map_err(|err| Error::internal_server_error("go.micro.build", err.to_string()))
}

fn handler_type(service: &str, method: &str) -> String {
    format!("{service}{}Handler", method.to_upper_camel_case())
}

fn package_module_path(package: &str) -> String {
    package
        .split('.')
        .filter(|part| !part.is_empty())
        .map(|part| part.to_snake_case())
        .collect::<Vec<_>>()
        .join("::")
}

fn rust_type(file: &FileDescriptorProto, full_name: &str, packages: &[String]) -> Result<String> {
    let full_name = full_name.trim_start_matches('.');
    let package = packages
        .iter()
        .filter(|package| {
            !package.is_empty()
                && full_name
                    .strip_prefix(package.as_str())
                    .is_some_and(|suffix| suffix.starts_with('.'))
        })
        .max_by_key(|package| package.len())
        .map_or_else(|| file.package(), String::as_str);
    let relative = full_name
        .strip_prefix(package)
        .unwrap_or(full_name)
        .trim_start_matches('.');
    if relative.is_empty() {
        return Err(Error::bad_request(
            "go.micro.build",
            format!("cannot resolve protobuf type {full_name}"),
        ));
    }

    let mut components: Vec<&str> = relative
        .split('.')
        .filter(|part| !part.is_empty())
        .collect();
    let type_name = components.pop().ok_or_else(|| {
        Error::bad_request(
            "go.micro.build",
            format!("cannot resolve protobuf type {full_name}"),
        )
    })?;
    let mut path = String::from("super");
    let package_path = package_module_path(package);
    if !package_path.is_empty() {
        path.push_str("::");
        path.push_str(&package_path);
    }
    for module in components {
        path.push_str("::");
        path.push_str(&module.to_snake_case());
    }
    path.push_str("::");
    path.push_str(type_name);
    Ok(path)
}

fn is_streaming(method: &MethodDescriptorProto) -> bool {
    method.client_streaming() || method.server_streaming()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_input_is_rejected() {
        assert!(Builder::new().compile().is_err());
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

    #[test]
    fn generates_types_server_and_client() {
        let root = std::env::temp_dir().join(format!("rust-micro-build-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("root");
        let proto = root.join("greeter.proto");
        std::fs::write(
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
        .expect("proto");

        let out = root.join("out");
        Builder::new()
            .out_dir(&out)
            .compile_proto(&proto)
            .emit_json(true)
            .compile()
            .expect("compile");

        let source = std::fs::read_to_string(out.join("rust_micro.rs")).expect("source");
        assert!(source.contains("pub trait GreeterService"));
        assert!(source.contains("pub struct GreeterClient"));
        assert!(source.contains("Greeter.Hello"));
        assert!(source.contains("pub fn proto_json_schema()"));
        assert!(source.contains("include_bytes!(\"rust_micro_descriptor.bin\")"));
        assert!(source.contains("schema.decode_request(&content_type, &body, \"Greeter.Hello\")"));
        assert!(source.contains("schema.encode_request(content_type, request, \"Greeter.Hello\")"));
        assert!(!source.contains("codec::proto::decode(&body)"));
        assert!(!source.contains("codec::proto::encode(request)"));
        assert!(!source.contains("const NAME"));
        assert!(source.contains("register_greeter"));
        assert!(out.join("demo.v1.rs").is_file());
        assert!(out.join("rust_micro.json").is_file());

        let relative_out = root.join("relative");
        Builder::new()
            .out_dir(&relative_out)
            .compile_proto(&proto)
            .relative_includes(true)
            .compile()
            .expect("relative compile");
        let source =
            std::fs::read_to_string(relative_out.join("rust_micro.rs")).expect("relative source");
        assert!(source.contains("include!(\"_prost.rs\")"));
        assert!(!source.contains("OUT_DIR"));
        assert!(source.contains("include_bytes!(\"rust_micro_descriptor.bin\")"));
        assert!(relative_out.join("rust_micro_descriptor.bin").is_file());
        let includes = std::fs::read_to_string(relative_out.join("_prost.rs")).expect("includes");
        assert!(!includes.contains("OUT_DIR"));
        assert!(includes.contains("include!(\"demo.v1.rs\")"));

        let service_dir = root.join("services");
        Builder::new()
            .out_dir(&out)
            .compile_proto(&proto)
            .service_scaffolds(&service_dir)
            .compile()
            .expect("service scaffolds");
        let scaffold_path = service_dir.join("greeter_service.rs");
        let scaffold = std::fs::read_to_string(&scaffold_path).expect("scaffold");
        assert!(scaffold.contains("pub struct Greeter"));
        assert!(scaffold.contains("impl GreeterService for Greeter"));
        assert!(scaffold.contains("pub const NAME: &'static str = \"greeter\";"));
        assert!(scaffold.contains("crate::generated::demo::v1::HelloRequest"));
        assert!(scaffold.contains("register_greeter"));
        let module = std::fs::read_to_string(service_dir.join("mod.rs")).expect("module");
        assert!(module.contains("pub mod greeter_service;"));
        assert!(module.contains("pub use greeter_service::Greeter;"));
        assert!(module.contains("pub use greeter_service::register as register_greeter;"));

        std::fs::write(&scaffold_path, "// user edit\n").expect("edit scaffold");
        Builder::new()
            .out_dir(&out)
            .compile_proto(&proto)
            .service_scaffolds(&service_dir)
            .compile()
            .expect("rerun service scaffolds");
        assert_eq!(
            std::fs::read_to_string(&scaffold_path).expect("kept scaffold"),
            "// user edit\n"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn converts_names() {
        assert_eq!("GetURL".to_snake_case(), "get_url");
        assert_eq!("HelloWorld".to_snake_case(), "hello_world");
        assert_eq!("HTTPServer".to_snake_case(), "http_server");
        assert_eq!("already_snake".to_snake_case(), "already_snake");
        assert_eq!("demo.v1".to_snake_case(), "demo_v1");
        assert_eq!("hello_world".to_upper_camel_case(), "HelloWorld");
        assert_eq!("hello-world".to_upper_camel_case(), "HelloWorld");
        assert_eq!("demo.v1".to_upper_camel_case(), "DemoV1");
    }
}
