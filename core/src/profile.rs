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
    pub blocked: Vec<PlayerId>,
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
