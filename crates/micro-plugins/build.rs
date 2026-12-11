//! Generates the go-micro gRPC transport protocol.
#![allow(clippy::expect_used)]

fn main() {
    println!("cargo:rerun-if-changed=proto/transport.proto");
    if std::env::var_os("CARGO_FEATURE_GRPC").is_none() {
        return;
    }
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc");
    let out_dir = std::env::var_os("OUT_DIR").expect("OUT_DIR");
    let mut config = prost_build::Config::new();
    config.out_dir(out_dir);
    config.protoc_executable(protoc);
    tonic_prost_build::configure()
        .compile_with_config(config, &["proto/transport.proto"], &["proto"])
        .expect("generate gRPC transport");
}
