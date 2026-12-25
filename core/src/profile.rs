//! Rating and credit profile provider boundary.

use crate::{
    components::QueueMode,
    id::{MatchId, PartyId, PlayerId, ServerId, TicketId},
    matching::bot_fill::Bot,
};
use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use thiserror::Error;

/// Longest label of a blocked player, in characters.
const LABEL: usize = 60;

/// A player somebody does not want on their team.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StoredBlock")]
pub struct Blocked {
    pub player: PlayerId,
    /// What the one who blocks recognises them by: IDs say nothing and there are no names.
    pub label: String,
}
impl Blocked {
    pub fn new(player: PlayerId, label: &str) -> Self {
        // One line of plain text, also without the marks that turn the writing direction.
        let turns = |c: char| matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
        let plain = label.chars().filter(|c| !c.is_control() && !turns(*c));
        let label: String = plain.take(LABEL).collect();
        Self {
            player,
            label: label.trim().to_owned(),
        }
    }
}
#[derive(Deserialize)]
#[serde(untagged)]
enum StoredBlock {
    /// Written before there were labels.
    Id(PlayerId),
    Labelled {
        player: PlayerId,
        label: String,
    },
}
impl From<StoredBlock> for Blocked {
    fn from(stored: StoredBlock) -> Self {
        match stored {
            StoredBlock::Id(player) => Self::new(player, ""),
            StoredBlock::Labelled { player, label } => Self { player, label },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PlayerProfile {
    pub ratings: BTreeMap<QueueMode, i32>,
    pub completed_matches: BTreeMap<QueueMode, u32>,
    pub credit: u8,
    pub recent_credit_violations: u32,
    pub completed_since_credit_recovery: u32,
    pub credit_suspended_until_ms: u64,
    /// Players this one does not want on their team.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub blocked: Vec<Blocked>,
    /// Kept for [`LAST_MATCH_MS`] at most, or until the next one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_match: Option<LastMatch>,
}
/// How long a player can still be told how their last match ended.
pub const LAST_MATCH_MS: u64 = 24 * 60 * 60 * 1000;
/// How a match ended for one player.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastMatch {
    pub id: MatchId,
    pub mode: QueueMode,
    pub result: LastResult,
    pub own_team: u32,
    pub ended_at_ms: u64,
    pub rating_before: i32,
    pub rating_after: i32,
    pub credit_before: u8,
    pub credit_after: u8,
    /// Held to have left it.
    pub left: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LastResult {
    Won {
        team: u32,
    },
    Draw,
    NoContest,
    /// Its server never reported a result.
    HostLost,
}
impl LastMatch {
    pub fn recent(&self, now: u64) -> bool {
        now.saturating_sub(self.ended_at_ms) < LAST_MATCH_MS
    }
}
impl Default for PlayerProfile {
    fn default() -> Self {
        Self {
            ratings: BTreeMap::from([
                (QueueMode::OneVsOne, 1000),
                (QueueMode::FiveVsFive, 1000),
                (QueueMode::FreeForAll, 1000),
            ]),
            completed_matches: BTreeMap::new(),
            credit: 100,
            recent_credit_violations: 0,
            completed_since_credit_recovery: 0,
            credit_suspended_until_ms: 0,
            blocked: Vec::new(),
            last_match: None,
        }
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ProfileError {
    #[error("profile unavailable: {0}")]
    Unavailable(String),
    #[error("profile conflict")]
    Conflict,
}

/// A match its players can already join. Enough to settle it after a restart.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchRecord {
    pub id: MatchId,
    pub server: ServerId,
    pub mode: QueueMode,
    pub teams: Vec<Vec<PlayerId>>,
    pub bots: Vec<Vec<Bot>>,
    pub parties: BTreeMap<PlayerId, PartyId>,
    pub tickets: Vec<TicketId>,
    pub endpoint: String,
    pub shared_token: String,
    pub player_tokens: BTreeMap<PlayerId, String>,
    pub started_at_ms: u64,
}

/// Everything one step of the authority wants stored. It must be stored as a whole or not at
/// all: a match result closes the match and changes ratings together.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Changes {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<PlayerId, PlayerProfile>,
    /// Players who deleted their account. Nothing of them may stay in the store.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub deleted: Vec<PlayerId>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub opened: Vec<MatchRecord>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub closed: Vec<MatchId>,
}
impl Changes {
    pub fn is_empty(&self) -> bool {
        self.profiles.is_empty()
            && self.deleted.is_empty()
            && self.opened.is_empty()
            && self.closed.is_empty()
    }
}

#[async_trait]
pub trait PlayerProfileProvider: Send + Sync {
    async fn load(&self, player: PlayerId) -> Result<PlayerProfile, ProfileError>;
    async fn save(
        &self,
        player: PlayerId,
        expected: Option<PlayerProfile>,
        updated: PlayerProfile,
    ) -> Result<(), ProfileError>;
    /// Stores one step. Providers without match storage only keep the profiles, and have to
    /// override this to support deletion.
    async fn commit(&self, changes: &Changes) -> Result<(), ProfileError> {
        for (player, profile) in &changes.profiles {
            self.save(*player, None, profile.clone()).await?;
        }
        Ok(())
    }
    /// All profiles for a backup, without running matches. Nothing if they are not kept.
    fn copy(&self) -> std::io::Result<Vec<u8>> {
        Ok(Vec::new())
    }
    /// Matches that were running when the previous process stopped.
    fn open_matches(&self) -> Vec<MatchRecord> {
        Vec::new()
    }
}

#[derive(Clone, Default)]
pub struct MemoryProfileProvider {
    inner: Arc<RwLock<BTreeMap<PlayerId, PlayerProfile>>>,
}
#[async_trait]
impl PlayerProfileProvider for MemoryProfileProvider {
    async fn load(&self, player: PlayerId) -> Result<PlayerProfile, ProfileError> {
        Ok(self.inner.read().get(&player).cloned().unwrap_or_default())
    }
    async fn save(
        &self,
        player: PlayerId,
        expected: Option<PlayerProfile>,
        updated: PlayerProfile,
    ) -> Result<(), ProfileError> {
        let mut profiles = self.inner.write();
        if let Some(expected) = expected {
            if profiles.get(&player).cloned().unwrap_or_default() != expected {
                return Err(ProfileError::Conflict);
            }
        }
        profiles.insert(player, updated);
        Ok(())
    }
    async fn commit(&self, changes: &Changes) -> Result<(), ProfileError> {
        let mut profiles = self.inner.write();
        profiles.extend(changes.profiles.clone());
        profiles.retain(|player, _| !changes.deleted.contains(player));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn memory_provider_is_deterministic_and_conflict_safe() {
        let p = MemoryProfileProvider::default();
        let id = PlayerId::new();
        let initial = p.load(id).await.unwrap();
        assert_eq!(initial.credit, 100);
        let mut changed = initial.clone();
        changed.credit = 98;
        p.save(id, Some(initial.clone()), changed.clone())
            .await
            .unwrap();
        assert_eq!(p.load(id).await.unwrap(), changed);
        assert_eq!(
            p.save(id, Some(initial), PlayerProfile::default()).await,
            Err(ProfileError::Conflict)
        );
    }
}

#[cfg(test)]
mod block_tests {
    use super::*;
    #[test]
    fn labels_are_one_short_plain_line_and_old_files_still_open() {
        let player = PlayerId::new();
        let long = format!(" \u{202e}Hero\n{}", "長".repeat(100));
        let blocked = Blocked::new(player, &long);
        assert!(blocked.label.starts_with("Hero長") && blocked.label.chars().count() <= LABEL);
        let text = serde_json::to_string(&blocked).unwrap();
        assert_eq!(serde_json::from_str::<Blocked>(&text).unwrap(), blocked);
        let old = format!("{{\"blocked\":[\"{player}\"]}}");
        let old: PlayerProfile = serde_json::from_str(&old).unwrap();
        assert_eq!(old.blocked, [Blocked::new(player, "")]);
    }
}
