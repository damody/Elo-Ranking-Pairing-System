#![forbid(unsafe_code)]

pub const API_MAJOR: u32 = 1;
pub const API_MINOR: u32 = 0;

pub mod v1 {
    tonic::include_proto!("erps.v1");
}

/// Prints only the name: these hold addresses, passwords, codes or login tokens, which must
/// not end up in a log by accident. `build.rs` leaves out the generated implementation.
macro_rules! secret {
    ($($message:ident)*) => {
        $(impl std::fmt::Debug for v1::$message {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($message)).finish_non_exhaustive()
            }
        })*
    };
}
secret! {
    CodeRequest NewPasswordRequest LoginRequest LoginResponse
    ChangePasswordRequest LogoutRequest DeleteAccountRequest
    EmailChangeCodeRequest EmailChangeRequest ExportRequest ExportResponse NameRequest
    ConnectRequest ConnectResponse MutationMeta StateRequest WatchEventsRequest
    InviteResponse JoinPartyRequest PlayerAccess LaunchResult
}
