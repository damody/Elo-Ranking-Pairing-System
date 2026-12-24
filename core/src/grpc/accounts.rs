//! Accounts with email address and password in front of the matchmaking.
use super::{CoreHandle, TokenValidator};
use crate::id::PlayerId;
use erps_accounts::{
    grpc::{Players, REASON},
    Accounts,
};
use std::time::Duration;
use tonic::Status;
use uuid::Uuid;

/// How long a deletion may wait for the disk.
const STORED_CHECKS: u32 = 200;
const STORED_CHECK: Duration = Duration::from_millis(50);

impl TokenValidator for Accounts {
    fn validate(&self, token: &str) -> Result<PlayerId, Status> {
        Ok(PlayerId::from_uuid(self.player(token)?))
    }
}
#[tonic::async_trait]
impl Players for CoreHandle {
    async fn end_sessions(&self, player: Uuid) {
        let player = PlayerId::from_uuid(player);
        // Waits for its turn even when the queue is full: giving up would leave a thief in.
        self.call_patiently(move |state| state.end_sessions(player))
            .await;
    }
    async fn forget(&self, player: Uuid) -> Result<(), Status> {
        let player = PlayerId::from_uuid(player);
        if !self.call(move |state| Ok(state.forget(player))).await? {
            let mut status = Status::failed_precondition("the player is in a match");
            let reason = tonic::metadata::MetadataValue::from_static("in-match");
            status.metadata_mut().insert(REASON, reason);
            return Err(status);
        }
        for _ in 0..STORED_CHECKS {
            if self.call(move |state| Ok(state.forgotten(player))).await? {
                return Ok(());
            }
            tokio::time::sleep(STORED_CHECK).await;
        }
        Err(Status::unavailable("the deletion could not be stored"))
    }
    async fn admit(&self, player: Uuid) {
        let player = PlayerId::from_uuid(player);
        self.call_patiently(move |state| {
            state.leaving.remove(&player);
        })
        .await;
    }
}
