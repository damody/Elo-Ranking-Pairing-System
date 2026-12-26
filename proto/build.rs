fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);
    let mut builder = tonic_build::configure()
        .build_server(true)
        .build_client(true);
    // These hold addresses, passwords, codes or tokens and must not be printable by accident.
    for secret in [
        "CodeRequest",
        "NewPasswordRequest",
        "LoginRequest",
        "LoginResponse",
        "ChangePasswordRequest",
        "LogoutRequest",
        "DeleteAccountRequest",
        "EmailChangeCodeRequest",
        "EmailChangeRequest",
        "ExportRequest",
        "NameRequest",
        "ExportResponse",
        "ConnectRequest",
        "ConnectResponse",
        "MutationMeta",
        "StateRequest",
        "WatchEventsRequest",
        "InviteResponse",
        "JoinPartyRequest",
        "PlayerAccess",
        "LaunchResult",
    ] {
        builder = builder.skip_debug(format!("erps.v1.{secret}"));
    }
    builder
        .compile_protos(&["proto/erps.proto"], &["proto"])?;
    println!("cargo:rerun-if-changed=proto/erps.proto");
    Ok(())
}
