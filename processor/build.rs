// Runs before the crate compiles. It turns the telemetry schema
// (proto/vehicle_data.proto) into Rust structs, which src/pb.rs then includes.
fn main() {
    let proto = "../proto/vehicle_data.proto";
    println!("cargo:rerun-if-changed={proto}");

    // prost-build needs the `protoc` compiler. This crate bundles one, so the
    // project builds on a machine that never installed protobuf.
    std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path().unwrap());

    prost_build::compile_protos(&[proto], &["../proto"]).expect("compiling vehicle_data.proto");
}
