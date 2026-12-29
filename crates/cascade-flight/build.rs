fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/Flight.proto");
    println!("cargo:rerun-if-changed=proto/FlightSql.proto");

    let mut prost_cfg = prost_build::Config::new();
    if std::env::var_os("PROTOC").is_none() {
        prost_cfg.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    }
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos_with_config(
            prost_cfg,
            &["proto/Flight.proto", "proto/FlightSql.proto"],
            &["proto"],
        )?;
    Ok(())
}
