//! Accounts with email address and password in front of the matchmaking.
use super::{CoreHandle, TokenValidator};
use crate::{components::QueueMode, id::PlayerId, profile::LastResult};
use erps_accounts::{
    export::{self, Play},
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
    fn age_needed(&self, player: PlayerId) -> bool {
        Accounts::age_needed(self, player.as_uuid())
    }
    fn name(&self, player: PlayerId) -> Option<String> {
        Accounts::name(self, player.as_uuid())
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
    async fn play(&self, player: Uuid) -> Result<Play, Status> {
        // Every step is stored before the next one, so this is up to date.
        let profile = self.profiles.load(PlayerId::from_uuid(player)).await;
        let profile = profile.map_err(|_| Status::unavailable("the profile could not be read"))?;
        let mode = |(mode, name)| export::Mode {
            name,
            rating: profile.ratings.get(&mode).copied().unwrap_or(1000),
            completed: profile.completed_matches.get(&mode).copied().unwrap_or(0),
        };
        let until = profile.credit_suspended_until_ms;
        Ok(Play {
            modes: [
                (QueueMode::OneVsOne, "1v1"),
                (QueueMode::FiveVsFive, "5v5"),
                (QueueMode::FreeForAll, "自由混戰"),
            ]
            .map(mode)
            .into(),
            credit: profile.credit,
            violations: profile.recent_credit_violations,
            completed_since_violation: profile.completed_since_credit_recovery,
            suspended_until: (until > 0).then(|| export::time(until)),
            blocked: profile
                .blocked
                .iter()
                .map(|blocked| export::Blocked {
                    player: blocked.player.to_string(),
                    label: blocked.label.clone(),
                })
                .collect(),
            last_match: profile.last_match.as_ref().map(|last| export::LastMatch {
                id: last.id.to_string(),
                ended: export::time(last.ended_at_ms),
                result: match last.result {
                    LastResult::Won { team } if team == last.own_team => "勝",
                    LastResult::Won { .. } => "敗",
                    LastResult::Draw => "平手",
                    LastResult::NoContest | LastResult::HostLost => "沒有結果",
                },
                left: last.left,
            }),
        })
    }
    async fn renamed(&self, player: Uuid) {
        let player = PlayerId::from_uuid(player);
        self.call_patiently(move |state| state.show_again(player))
            .await;
    }
    async fn admit(&self, player: Uuid) {
        let player = PlayerId::from_uuid(player);
        self.call_patiently(move |state| {
            state.leaving.remove(&player);
        })
        .await;
    }
}
