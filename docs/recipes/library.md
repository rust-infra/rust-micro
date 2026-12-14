# Build a Custom Tool with `micro-cli`

`micro-cli` exports the same implementation used by the `micro` binary:

- `generate`: `.proto` bindings and editable service scaffolds
- `scaffold`: default or custom project templates
- `describe`: registry inspection and version selection
- `runtime`: config parsing, service calls, health, and stream opening
- `plugins`: enabled driver discovery

Use this when a team needs its own CLI, code generator, or opinionated project
generator without shelling out to `micro`.

## Dependency

```toml
[dependencies]
micro-cli = "0.1"
```

## Generate Bindings

```rust
use micro_cli::generate;

let output = generate::run(&generate::Options {
    protos: vec!["proto/greeter.proto".into()],
    includes: vec!["proto".into()],
    out_dir: "src/generated".into(),
    service_dir: "src/services".into(),
    emit_json: true,
})?;

println!("bindings: {}", output.bindings.display());
if let Some(descriptor) = output.descriptor {
    println!("descriptor: {}", descriptor.display());
}
```

`generate::run` preserves existing service files and `services/mod.rs`.

## Custom Scaffolds

Implement `scaffold::Template` and return relative `File` paths. Paths that
escape the project root are rejected.

```rust
use micro_cli::scaffold::{self, File, Options, Template};

struct BusinessTemplate;

impl Template for BusinessTemplate {
    fn files(&self, options: &Options) -> micro_cli::Result<Vec<File>> {
        Ok(vec![
            File {
                path: "Cargo.toml".into(),
                contents: format!(
                    "[package]\nname = \"{}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
                    options.name
                ),
            },
            File {
                path: "src/main.rs".into(),
                contents: format!("fn main() {{ println!(\"{}\"); }}\n", options.name),
            },
        ])
    }
}

let options = Options::new("orders");
let written = scaffold::run(&options, &BusinessTemplate)?;
```

Use `scaffold::run_default(&options)` for the built-in `micro new` template.

## Runtime Calls

```rust
use micro_cli::{Config, runtime};

let args = vec!["services".to_owned()];
let env = Vec::new();
let config = Config::from_parts(&args, &env)?;
let services = runtime::services(&config).await?;
let response = runtime::call(
    &config,
    "greeter",
    "Greeter.Hello",
    r#"{"name":"rust"}"#,
).await?;
```

`runtime::open_stream` returns the normal `micro_core::client::Stream` for
applications that need custom stdin/stdout handling.

## Verify

```bash
cargo test -p micro-cli --test library_api
cargo test -p micro-cli
```

## Common Mistakes

- Do not put generated files in a directory outside the project and then use
  `crate::generated` imports without updating them.
- Do not return absolute paths or `..` components from a custom template.
- Do not expect `generate` to overwrite an existing service scaffold; edit the
  scaffold or generate into a clean directory when the template changes.
