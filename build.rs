// Compiles labgrid's coordinator protocol definition (copied verbatim from
// labgrid/remote/proto/labgrid-coordinator.proto) with a pure-Rust protobuf
// compiler, so no system `protoc` is needed.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto = "proto/labgrid-coordinator.proto";
    println!("cargo:rerun-if-changed={proto}");
    let fds = protox::compile([proto], ["proto"])?;
    tonic_prost_build::configure()
        .build_server(true)
        .generate_default_stubs(true)
        .compile_fds(fds)?;
    Ok(())
}
