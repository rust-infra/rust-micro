//! Generates the proto fixture used by the facade's compile-time tests.
#![allow(clippy::expect_used)]

fn main() {
    println!("cargo:rerun-if-changed=proto/greeter.proto");
    println!("cargo:rerun-if-changed=proto/shared.proto");
    micro_build::Builder::new()
        .include("proto")
        .compile_proto("proto/greeter.proto")
        .compile()
        .expect("generate proto bindings");
}
