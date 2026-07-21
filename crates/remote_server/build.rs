fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/remote_server.proto");
    println!("cargo:rerun-if-changed=proto/diff_state.proto");
    prost_build::Config::new()
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(
            &["proto/remote_server.proto", "proto/diff_state.proto"],
            &["proto/"],
        )?;
    Ok(())
}
