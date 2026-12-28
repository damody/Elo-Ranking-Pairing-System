//! Tonic services backed by one bounded, authoritative command actor.

use crate::{
    components::{PartyState, QueueMode},
    config::ErpsConfig,
    id::{MatchId, PartyId, PlayerId, ProposalId, ServerGeneration, ServerId, TicketId},
    matching::{claim::Claims, PartyTicket},
    party::{InviteStore, Party, PartyError},
    profile::{MemoryProfileProvider, PlayerProfile, PlayerProfileProvider},
    proposal::{cancellation_decisions, Proposal, ProposalState},
    server::{GameServer, Health, Instance, InstanceState, Registry, ServerLimits},
};
use erps_proto::v1::{
    self as pb, admin_service_server::AdminService, game_server_service_server::GameServerService,
    matchmaking_service_server::MatchmakingService,
};
use specs::{Builder, Join, World, WorldExt};
#[cfg(test)]
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    str::FromStr,
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::{
    wrappers::{BroadcastStream, ReceiverStream},
    Stream,
};
use tonic::{Request, Response, Status};

mod authority;
use authority::*;

type Job = Box<dyn FnOnce(&mut AuthorityState) + Send>;
struct JobEnvelope {
    sequence: u64,
    apply: Job,
}
/// How often deadlines are checked and queues are matched.
const TICK: std::time::Duration = std::time::Duration::from_millis(100);
/// Requests handled before the clock is looked at again.
const BATCH_LIMIT: usize = 1024;
type RpcStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

struct DisconnectAwareEvents {
    first: VecDeque<pb::ClientEvent>,
    inner: BroadcastStream<Arc<pb::ClientEvent>>,
    core: CoreHandle,
    player: PlayerId,
    session_token: String,
}
impl Stream for DisconnectAwareEvents {
    type Item = Result<pb::ClientEvent, Status>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(event) = self.first.pop_front() {
            return Poll::Ready(Some(Ok(event)));
        }
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(event))) => Poll::Ready(Some(Ok(Arc::unwrap_or_clone(event)))),
            Poll::Ready(Some(Err(_))) => Poll::Ready(Some(Err(Status::resource_exhausted(
                "event consumer fell behind; call GetState before reconnecting",
            )))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
impl Drop for DisconnectAwareEvents {
    fn drop(&mut self) {
        self.core
            .disconnected(self.player, self.session_token.clone());
    }
}

#[derive(Clone)]
pub struct CoreHandle {
    tx: mpsc::Sender<JobEnvelope>,
    metrics: Arc<crate::metrics::Metrics>,
    sequence: Arc<AtomicU64>,
    profiles: Arc<dyn PlayerProfileProvider>,
}
impl CoreHandle {
    pub fn spawn(config: ErpsConfig) -> Self {
        Self::spawn_with_profile_provider(config, Arc::new(MemoryProfileProvider::default()))
    }
    pub fn spawn_with_profile_provider(
        config: ErpsConfig,
        profiles: Arc<dyn PlayerProfileProvider>,
    ) -> Self {
        Self::spawn_epoch(config, profiles, 0)
    }
    /// `id_epoch` must differ between processes that share stored state or game servers.
    fn spawn_epoch(
        config: ErpsConfig,
        profiles: Arc<dyn PlayerProfileProvider>,
        id_epoch: u64,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<JobEnvelope>(config.command_queue_capacity);
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let actor_metrics = metrics.clone();
        let sequence = Arc::new(AtomicU64::new(0));
        let actor_profiles = profiles.clone();
        tokio::spawn(async move {
            let batch_window = std::time::Duration::from_millis(config.batch_window_ms);
            let mut state = AuthorityState::new(config, actor_metrics);
            state.id_epoch = id_epoch;
            let mut running = actor_profiles.open_matches();
            if !state.config.resume_matches && !running.is_empty() {
                let closed: Vec<_> = running.drain(..).map(|record| record.id).collect();
                tracing::info!(matches = closed.len(), "matches of the last run are over");
                let over = crate::profile::Changes {
                    closed,
                    ..Default::default()
                };
                if let Err(error) = actor_profiles.commit(&over).await {
                    tracing::error!(%error, "matches of the last run could not be closed");
                }
            }
            let mut playing = BTreeMap::new();
            for player in running.iter().flat_map(|record| record.parties.keys()) {
                while !playing.contains_key(player) {
                    match actor_profiles.load(*player).await {
                        Ok(profile) => {
                            playing.insert(*player, profile);
                        }
                        Err(error) => {
                            // Going on without it would overwrite the stored rating later.
                            tracing::error!(%error, "waiting for a stored profile");
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        }
                    }
                }
            }
            state.restore(running, playing);
            let mut interval = tokio::time::interval(TICK);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                // Time comes first: a steady stream of requests must not delay deadlines.
                tokio::select! {
                    biased;
                    _ = interval.tick() => {
                        let now = state.now_ms();
                        state.tick(now);
                    }
                    job = rx.recv() => {
                        let Some(job) = job else {
                            break;
                        };
                        if !batch_window.is_zero() {
                            tokio::time::sleep(batch_window).await;
                        }
                        let mut batch = vec![job];
                        while batch.len() < BATCH_LIMIT {
                            let Ok(job) = rx.try_recv() else {
                                break;
                            };
                            batch.push(job);
                        }
                        batch.sort_by_key(|job| job.sequence);
                        for job in batch {
                            state.logical_clock = state.logical_clock.saturating_add(1);
                            (job.apply)(&mut state);
                        }
                    }
                }
                if state.has_unsaved() {
                    match actor_profiles.commit(&state.unsaved()).await {
                        Ok(()) => state.saved(),
                        Err(error) => {
                            // Kept in memory and tried again on the next step.
                            tracing::error!(%error, "state could not be stored");
                            state.metrics.invariant_failures.add(1);
                        }
                    }
                }
            }
        });
        Self {
            tx,
            metrics,
            sequence,
            profiles,
        }
    }
    pub fn metrics(&self) -> Arc<crate::metrics::Metrics> {
        self.metrics.clone()
    }
    async fn begin_drain(&self) {
        let _ = self
            .call(|state| {
                state.config.drain_mode = true;
                Ok(())
            })
            .await;
    }
    fn disconnected(&self, player: PlayerId, session_token: String) {
        let job = JobEnvelope {
            sequence: self.sequence.fetch_add(1, Ordering::Relaxed),
            apply: Box::new(move |state| state.unwatch(player, &session_token)),
        };
        // Losing this message would keep the player online forever.
        if let Err(mpsc::error::TrySendError::Full(job)) = self.tx.try_send(job) {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let tx = self.tx.clone();
                runtime.spawn(async move {
                    let _ = tx.send(job).await;
                });
            }
        }
    }
    /// For steps that must happen: waits while the queue is full instead of giving up.
    #[cfg(feature = "accounts")]
    async fn call_patiently(&self, f: impl FnOnce(&mut AuthorityState) + Send + 'static) {
        let (done, finished) = oneshot::channel();
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let job = JobEnvelope {
            sequence,
            apply: Box::new(move |state| {
                f(state);
                let _ = done.send(());
            }),
        };
        if self.tx.send(job).await.is_ok() {
            let _ = finished.await;
        }
    }
    async fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut AuthorityState) -> Result<R, Status> + Send + 'static,
    ) -> Result<R, Status> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.metrics.commands.add(1);
        self.metrics
            .command_queue_high
            .observe(self.tx.max_capacity().saturating_sub(self.tx.capacity()) as u64);
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        self.tx
            .try_send(JobEnvelope {
                sequence,
                apply: Box::new(move |state| {
                    let _ = reply_tx.send(f(state));
                }),
            })
            .map_err(|_| Status::resource_exhausted("ERPS command queue is full"))?;
        reply_rx
            .await
            .map_err(|_| Status::unavailable("ERPS authority stopped"))?
    }
}

#[cfg(test)]
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}
const UNSUPPORTED_API: &str = "unsupported API major version";
/// Why a party cannot queue, in the metadata `erps-reason` of the refusal: its game is older
/// (or newer) than every server's, or its members run different ones.
pub const GAME_VERSION: &str = "game-version";
pub const PARTY_GAME_VERSION: &str = "party-game-version";
/// Or the account is from before the age was asked: the player's own, or a party member's.
pub const AGE_NEEDED: &str = "age-needed";
pub const PARTY_AGE_NEEDED: &str = "party-age-needed";
/// Or a match is not over yet: the player's own, or a party member's.
pub const IN_MATCH: &str = "in-match";
pub const PARTY_IN_MATCH: &str = "party-in-match";
fn refusal(reason: &'static str, text: &str) -> Status {
    let mut status = Status::failed_precondition(text);
    let reason = tonic::metadata::MetadataValue::from_static(reason);
    status.metadata_mut().insert("erps-reason", reason);
    status
}
/// The game version a client or game server states as the capability `game:<version>`.
fn game_version(api: Option<&pb::ApiVersion>) -> Result<String, Status> {
    let stated = api.into_iter().flat_map(|api| &api.capabilities);
    let version = stated
        .into_iter()
        .find_map(|name| name.strip_prefix("game:"));
    let version = version.unwrap_or_default();
    if version.len() > 64 {
        return Err(Status::invalid_argument("the game version is too long"));
    }
    Ok(version.to_owned())
}
fn check_api(api: Option<&pb::ApiVersion>) -> Result<(), Status> {
    match api {
        Some(v) if v.major == 1 => Ok(()),
        _ => Err(Status::failed_precondition(UNSUPPORTED_API)),
    }
}

fn credit_suspension_active(
    score: u8,
    minimum: u8,
    suspended_until_ms: Option<u64>,
    now_ms: u64,
) -> bool {
    score < minimum && suspended_until_ms.is_some_and(|deadline| now_ms <= deadline)
}
fn ok(id: impl ToString, revision: u64) -> pb::OperationResult {
    pb::OperationResult {
        accepted: true,
        code: "OK".into(),
        message: String::new(),
        entity_id: id.to_string(),
        revision,
    }
}
fn mode(v: i32) -> Result<QueueMode, Status> {
    match pb::QueueMode::try_from(v).ok() {
        Some(pb::QueueMode::OneVOne) => Ok(QueueMode::OneVsOne),
        Some(pb::QueueMode::FiveVFive) => Ok(QueueMode::FiveVsFive),
        Some(pb::QueueMode::FreeForAll) => Ok(QueueMode::FreeForAll),
        _ => Err(Status::invalid_argument("queue mode is required")),
    }
}
fn pb_mode(v: QueueMode) -> i32 {
    match v {
        QueueMode::OneVsOne => pb::QueueMode::OneVOne as i32,
        QueueMode::FiveVsFive => pb::QueueMode::FiveVFive as i32,
        QueueMode::FreeForAll => pb::QueueMode::FreeForAll as i32,
    }
}
fn party_status(e: impl std::fmt::Display) -> Status {
    Status::failed_precondition(e.to_string())
}

pub trait TokenValidator: Send + Sync + 'static {
    fn validate(&self, token: &str) -> Result<PlayerId, Status>;
    /// Whether the player has to tell their age before they can queue.
    fn age_needed(&self, _player: PlayerId) -> bool {
        false
    }
    /// What other players see.
    fn name(&self, _player: PlayerId) -> Option<String> {
        None
    }
}
pub trait ServerTokenValidator: Send + Sync + 'static {
    fn validate(&self, token: &str, server: ServerId) -> Result<(), Status>;
}
#[derive(Default)]
pub struct DevelopmentTokenValidator;
impl TokenValidator for DevelopmentTokenValidator {
    fn validate(&self, token: &str) -> Result<PlayerId, Status> {
        if token.trim().is_empty() {
            return Err(Status::unauthenticated("auth token is required"));
        }
        let mut hash = 0xcbf29ce484222325u64;
        for byte in token.bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        Ok(PlayerId::from_uuid(uuid::Uuid::from_u128(
            ((hash as u128) << 64) | (!hash as u128),
        )))
    }
}
impl ServerTokenValidator for DevelopmentTokenValidator {
    fn validate(&self, token: &str, _: ServerId) -> Result<(), Status> {
        if token.trim().is_empty() {
            Err(Status::unauthenticated("server auth token is required"))
        } else {
            Ok(())
        }
    }
}
/// Accounts without sign-up: the game client creates a long random secret once and keeps it.
/// The player ID is derived from the secret, so knowing an ID does not reveal the secret.
pub struct DeviceTokenValidator;
impl TokenValidator for DeviceTokenValidator {
    fn validate(&self, token: &str) -> Result<PlayerId, Status> {
        let mut seen = [false; 256];
        token
            .bytes()
            .for_each(|byte| seen[usize::from(byte)] = true);
        let random = seen.iter().filter(|seen| **seen).count() >= 8;
        if !(32..=256).contains(&token.len()) || !random {
            return Err(Status::unauthenticated(
                "the device secret must be 32 to 256 random characters",
            ));
        }
        let digest = crate::sha256::digest(format!("erps-player-v1:{token}").as_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(&digest[..16]);
        Ok(PlayerId::from_uuid(
            uuid::Builder::from_random_bytes(id).into_uuid(),
        ))
    }
}
pub struct StaticTokenValidator {
    identities: BTreeMap<String, PlayerId>,
}
pub struct StaticServerTokenValidator {
    identities: BTreeMap<String, ServerId>,
}
impl StaticServerTokenValidator {
    pub fn from_json_file(path: impl AsRef<std::path::Path>) -> anyhow::Result<Self> {
        Self::from_json(&std::fs::read_to_string(path)?)
    }
    /// `{ "token": "UUID", ... }`
    pub fn from_json(text: &str) -> anyhow::Result<Self> {
        let encoded: BTreeMap<String, String> = serde_json::from_str(text)?;
        let identities = encoded
            .into_iter()
            .map(|(token, server)| Ok((token, ServerId::from_str(&server)?)))
            .collect::<Result<_, crate::id::ParseIdError>>()?;
        Ok(Self { identities })
    }
}
impl ServerTokenValidator for StaticServerTokenValidator {
    fn validate(&self, token: &str, server: ServerId) -> Result<(), Status> {
        match self.identities.get(token) {
            Some(expected) if *expected == server => Ok(()),
            _ => Err(Status::unauthenticated("invalid game server bearer token")),
        }
    }
}
impl StaticTokenValidator {
    pub fn from_json_file(path: impl AsRef<std::path::Path>) -> anyhow::Result<Self> {
        Self::from_json(&std::fs::read_to_string(path)?)
    }
    /// `{ "token": "UUID", ... }`
    pub fn from_json(text: &str) -> anyhow::Result<Self> {
        let encoded: BTreeMap<String, String> = serde_json::from_str(text)?;
        let identities = encoded
            .into_iter()
            .map(|(token, player)| Ok((token, PlayerId::from_str(&player)?)))
            .collect::<Result<_, crate::id::ParseIdError>>()?;
        Ok(Self { identities })
    }
}
impl TokenValidator for StaticTokenValidator {
    fn validate(&self, token: &str) -> Result<PlayerId, Status> {
        self.identities
            .get(token)
            .copied()
            .ok_or_else(|| Status::unauthenticated("invalid bearer token"))
    }
}
#[derive(Clone)]
pub struct MatchmakingGrpc {
    core: CoreHandle,
    validator: Arc<dyn TokenValidator>,
}
#[derive(Clone)]
pub struct GameServerGrpc {
    core: CoreHandle,
    validator: Arc<dyn ServerTokenValidator>,
}
#[derive(Clone)]
pub struct AdminGrpc {
    core: CoreHandle,
}
impl MatchmakingGrpc {
    pub fn new(core: CoreHandle) -> Self {
        Self {
            core,
            validator: Arc::new(DevelopmentTokenValidator),
        }
    }
    pub fn with_validator(core: CoreHandle, validator: Arc<dyn TokenValidator>) -> Self {
        Self { core, validator }
    }
}
impl GameServerGrpc {
    pub fn new(core: CoreHandle) -> Self {
        Self {
            core,
            validator: Arc::new(DevelopmentTokenValidator),
        }
    }
    pub fn with_validator(core: CoreHandle, validator: Arc<dyn ServerTokenValidator>) -> Self {
        Self { core, validator }
    }
}
impl AdminGrpc {
    pub fn new(core: CoreHandle) -> Self {
        Self { core }
    }
}

#[tonic::async_trait]
impl MatchmakingService for MatchmakingGrpc {
    async fn open_session(
        &self,
        request: Request<pb::ConnectRequest>,
    ) -> Result<Response<pb::ConnectResponse>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let version = game_version(req.api.as_ref())?;
        let validator = self.validator.clone();
        let player = validator.validate(&req.auth_token)?;
        let profile = self
            .core
            .profiles
            .load(player)
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let value = self
            .core
            .call(move |s| {
                // A logout meanwhile already closed this player's sessions; do not add one.
                validator.validate(&req.auth_token)?;
                if s.leaving.contains(&player) {
                    return Err(Status::unauthenticated("this account is being deleted"));
                }
                let token = s.open_session(player, profile);
                s.set_version(player, version);
                Ok(pb::ConnectResponse {
                    session_token: token,
                    player_id: player.to_string(),
                    api: Some(pb::ApiVersion {
                        major: 1,
                        minor: 0,
                        capabilities: vec!["ready-check".into(), "server-placement".into()],
                    }),
                })
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn create_party(
        &self,
        request: Request<pb::CreatePartyRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                if s.player_party.contains_key(&player) {
                    return Err(Status::already_exists("player already belongs to a party"));
                }
                let mut party = Party::new(player, &req.name).map_err(party_status)?;
                party.id = PartyId::from_uuid(s.next_uuid(1));
                let id = party.id;
                let rev = party.revision;
                s.parties.insert(id, party);
                s.player_party.insert(player, id);
                s.emit_party(id);
                Ok(s.remember(player, rid, ok(id, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn create_invite(
        &self,
        request: Request<pb::InviteRequest>,
    ) -> Result<Response<pb::InviteResponse>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, _) = s.meta(req.meta.as_ref())?;
                let id = parse_party(&req.party_id)?;
                let p = s
                    .parties
                    .get(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                if p.leader != player {
                    return Err(Status::permission_denied("leader required"));
                }
                if p.revision != req.revision {
                    return Err(Status::aborted("party revision conflict"));
                }
                p.joinable().map_err(party_status)?;
                let ttl = req.ttl_seconds.clamp(1, 3600) as u64 * 1000;
                let now = s.now_ms();
                let token = s.invites.create(id, now, ttl, req.uses.clamp(1, 100));
                Ok(pb::InviteResponse {
                    token,
                    expires_at_ms: (now + ttl) as i64,
                })
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn join_party(
        &self,
        request: Request<pb::JoinPartyRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                if s.player_party.contains_key(&player) {
                    return Err(Status::already_exists("player already belongs to a party"));
                }
                let now = s.now_ms();
                let id = s
                    .invites
                    .peek(&req.invite_token, now)
                    .ok_or_else(|| Status::not_found("invite expired or exhausted"))?;
                let p = s
                    .parties
                    .get_mut(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                p.join(player).map_err(party_status)?;
                let rev = p.revision;
                s.invites.consume(&req.invite_token, now);
                s.player_party.insert(player, id);
                s.emit_party(id);
                Ok(s.remember(player, rid, ok(id, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn leave_party(
        &self,
        request: Request<pb::PartyRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                let id = parse_party(&req.party_id)?;
                let p = s
                    .parties
                    .get(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                if s.player_party.get(&player) != Some(&id) {
                    return Err(party_status(PartyError::NotAMember));
                }
                if p.revision != req.revision {
                    return Err(Status::aborted("party revision conflict"));
                }
                let (_, rev) = s.leave_party(player).map_err(party_status)?;
                Ok(s.remember(player, rid, ok(id, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn kick_member(
        &self,
        request: Request<pb::MemberRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                let id = parse_party(&req.party_id)?;
                let target = PlayerId::from_str(&req.player_id)
                    .map_err(|_| Status::invalid_argument("invalid player_id"))?;
                let p = s
                    .parties
                    .get_mut(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                p.kick(player, req.revision, target).map_err(party_status)?;
                let rev = p.revision;
                s.player_party.remove(&target);
                s.emit_party(id);
                s.emit_state(target);
                Ok(s.remember(player, rid, ok(id, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn set_blocked(
        &self,
        request: Request<pb::BlockRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                let other = PlayerId::from_str(&req.player_id)
                    .map_err(|_| Status::invalid_argument("invalid player_id"))?;
                s.set_blocked(player, other, req.blocked.then_some(req.label.as_str()))?;
                Ok(s.remember(player, rid, ok(other, 0)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn rename_party(
        &self,
        request: Request<pb::RenamePartyRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                let id = parse_party(&req.party_id)?;
                let p = s
                    .parties
                    .get_mut(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                p.rename(player, req.revision, &req.name)
                    .map_err(party_status)?;
                let rev = p.revision;
                s.emit_party(id);
                Ok(s.remember(player, rid, ok(id, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn enqueue(
        &self,
        request: Request<pb::EnqueueRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let validator = self.validator.clone();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                let id = parse_party(&req.party_id)?;
                let m = mode(req.mode)?;
                let eligibility = s
                    .parties
                    .get(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                if validator.age_needed(player) {
                    return Err(refusal(AGE_NEEDED, "tell your age first"));
                }
                if eligibility.members.iter().any(|m| validator.age_needed(*m)) {
                    let text = "a party member has to tell their age first";
                    return Err(refusal(PARTY_AGE_NEEDED, text));
                }
                if eligibility.members.iter().any(|member| {
                    s.offline.contains(member) || !s.player_sessions.contains_key(member)
                }) {
                    return Err(Status::failed_precondition(
                        "all party members must be online",
                    ));
                }
                let busy = |player: &PlayerId| {
                    s.player_match.contains_key(player) || s.player_proposal.contains_key(player)
                };
                if busy(&player) {
                    return Err(refusal(IN_MATCH, "the player is still in a match"));
                }
                if eligibility.members.iter().any(busy) {
                    let text = "a party member is still in a match";
                    return Err(refusal(PARTY_IN_MATCH, text));
                }
                if eligibility
                    .members
                    .iter()
                    .any(|member| s.suspended(*member))
                {
                    return Err(Status::failed_precondition(
                        "party contains a credit-suspended player",
                    ));
                }
                let member_ratings: Vec<_> = eligibility
                    .members
                    .iter()
                    .map(|member| s.rating(*member, m))
                    .collect();
                if i64::from(*member_ratings.iter().max().unwrap_or(&1000))
                    - i64::from(*member_ratings.iter().min().unwrap_or(&1000))
                    > i64::from(s.config.max_party_rating_spread)
                {
                    return Err(Status::failed_precondition(
                        "party rating spread exceeds configured maximum",
                    ));
                }
                let mut regions = req.allowed_regions;
                regions.sort();
                regions.dedup();
                if !(1..=16).contains(&regions.len())
                    || regions
                        .iter()
                        .any(|region| region.trim().is_empty() || region.len() > 64)
                {
                    return Err(Status::invalid_argument(
                        "at least one valid allowed region is required",
                    ));
                }
                let version = s.queue_version(&eligibility.members, m, &regions)?;
                let p = s
                    .parties
                    .get_mut(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                if p.leader != player {
                    return Err(Status::permission_denied("leader required"));
                }
                if p.revision != req.revision {
                    return Err(Status::aborted("party revision conflict"));
                }
                p.validate_enqueue(m).map_err(party_status)?;
                p.state = PartyState::Queued;
                p.revision += 1;
                let rev = p.revision;
                let ticket = TicketRecord {
                    id: TicketId::from_uuid(s.next_uuid(2)),
                    mode: m,
                    regions,
                    enqueued_at: s.logical_clock,
                    queued_since_ms: s.now_ms(),
                    no_bots: req.no_bots,
                    version: version,
                };
                let tid = ticket.id;
                s.version_removals.remove(&id);
                s.tickets.insert(id, ticket);
                s.match_again = true;
                s.emit_party(id);
                Ok(s.remember(player, rid, ok(tid, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn cancel_queue(
        &self,
        request: Request<pb::PartyRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        let value = self
            .core
            .call(move |s| {
                let (player, rid) = s.meta(req.meta.as_ref())?;
                if let Some(v) = s.cached(player, &rid) {
                    return Ok(v);
                }
                let id = parse_party(&req.party_id)?;
                let p = s
                    .parties
                    .get(&id)
                    .ok_or_else(|| Status::not_found("party"))?;
                // Any member may stop the search; only the leader may start it.
                if !p.members.contains(&player) {
                    return Err(Status::permission_denied("party member required"));
                }
                if p.revision != req.revision {
                    return Err(Status::aborted("party revision conflict"));
                }
                if p.state != PartyState::Queued {
                    return Err(Status::failed_precondition("party is not queued"));
                }
                s.leave_queue(id);
                let rev = s.parties[&id].revision;
                Ok(s.remember(player, rid, ok(id, rev)))
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn accept_match(
        &self,
        request: Request<pb::ProposalResponseRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        proposal_response(&self.core, request.into_inner(), true)
            .await
            .map(Response::new)
    }
    async fn reject_match(
        &self,
        request: Request<pb::ProposalResponseRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        proposal_response(&self.core, request.into_inner(), false)
            .await
            .map(Response::new)
    }
    async fn get_state(
        &self,
        request: Request<pb::StateRequest>,
    ) -> Result<Response<pb::ClientState>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let value = self
            .core
            .call(move |s| {
                let player = s.player(&req.session_token)?;
                Ok(s.client_state(player))
            })
            .await?;
        Ok(Response::new(value))
    }
    type WatchEventsStream = RpcStream<pb::ClientEvent>;
    async fn watch_events(
        &self,
        request: Request<pb::WatchEventsRequest>,
    ) -> Result<Response<Self::WatchEventsStream>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let token = req.session_token.clone();
        let (player, (first, rx)) = self
            .core
            .call(move |s| {
                let player = s.player(&req.session_token)?;
                Ok((player, s.watch(player)))
            })
            .await?;
        let stream = DisconnectAwareEvents {
            first,
            inner: BroadcastStream::new(rx),
            core: self.core.clone(),
            player,
            session_token: token,
        };
        Ok(Response::new(Box::pin(stream)))
    }
}
async fn proposal_response(
    core: &CoreHandle,
    req: pb::ProposalResponseRequest,
    accepted: bool,
) -> Result<pb::OperationResult, Status> {
    core.call(move |s| {
        let (player, rid) = s.meta(req.meta.as_ref())?;
        if let Some(v) = s.cached(player, &rid) {
            return Ok(v);
        }
        let proposal_id = ProposalId::from_str(&req.proposal_id)
            .map_err(|_| Status::invalid_argument("proposal_id"))?;
        s.respond(player, proposal_id, accepted)?;
        let result = pb::OperationResult {
            accepted: true,
            code: if accepted { "ACCEPTED" } else { "REJECTED" }.into(),
            message: String::new(),
            entity_id: proposal_id.to_string(),
            revision: 0,
        };
        Ok(s.remember(player, rid, result))
    })
    .await
}

#[tonic::async_trait]
impl GameServerService for GameServerGrpc {
    async fn register(
        &self,
        request: Request<pb::RegisterServerRequest>,
    ) -> Result<Response<pb::RegisterServerResponse>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let server_id = ServerId::from_str(&req.server_id)
            .map_err(|_| Status::invalid_argument("invalid server_id"))?;
        self.validator.validate(&req.auth_token, server_id)?;
        let version = game_version(req.api.as_ref())?;
        let value = self
            .core
            .call(move |s| {
                let id = server_id;
                if s.config.tls_certificate_path.is_some() && req.server_class.is_empty() {
                    return Err(Status::permission_denied(
                        "production game servers require a trusted server class",
                    ));
                }
                let mut costs = BTreeMap::new();
                for c in req.mode_costs {
                    costs.insert(mode(c.mode)?, c.cost);
                }
                if let Some(policy) = s.config.server_classes.get(&req.server_class) {
                    let trusted_costs = policy
                        .mode_costs
                        .iter()
                        .map(|(name, cost)| {
                            let mode = match name.to_ascii_lowercase().as_str() {
                                "1v1" | "one_vs_one" => QueueMode::OneVsOne,
                                "5v5" | "five_vs_five" => QueueMode::FiveVsFive,
                                "ffa8" | "free_for_all" => QueueMode::FreeForAll,
                                _ => return Err(Status::invalid_argument("server class mode")),
                            };
                            Ok((mode, *cost))
                        })
                        .collect::<Result<BTreeMap<_, _>, Status>>()?;
                    if costs != trusted_costs {
                        return Err(Status::permission_denied(
                            "reported mode costs differ from trusted server class",
                        ));
                    }
                }
                let mut instances = BTreeMap::new();
                for reported in req.instances {
                    let match_id = MatchId::from_str(&reported.match_id)
                        .map_err(|_| Status::invalid_argument("instance match_id"))?;
                    if instances
                        .insert(
                            match_id,
                            Instance {
                                match_id,
                                cost: reported.reserved_cost,
                                state: parse_instance(&reported.state)?,
                                endpoint: (!reported.endpoint.is_empty())
                                    .then_some(reported.endpoint),
                                connection_token: (!reported.connection_token.is_empty())
                                    .then_some(reported.connection_token),
                            },
                        )
                        .is_some()
                    {
                        return Err(Status::invalid_argument("duplicate instance match_id"));
                    }
                }
                let capacity_used = instances
                    .values()
                    .filter(|instance| {
                        !matches!(
                            instance.state,
                            InstanceState::Finished | InstanceState::ServerLost
                        )
                    })
                    .try_fold(0_u32, |used, instance| used.checked_add(instance.cost))
                    .ok_or_else(|| Status::invalid_argument("instance capacity overflow"))?;
                let server = GameServer {
                    id,
                    generation: ServerGeneration(req.generation),
                    endpoint: req.endpoint,
                    region: req.region,
                    modes: costs.keys().copied().collect(),
                    capacity_total: req.capacity_total,
                    capacity_used,
                    max_instances: u16::try_from(req.max_instances)
                        .map_err(|_| Status::invalid_argument("max_instances"))?,
                    mode_costs: costs,
                    last_heartbeat: s.now_ms(),
                    health: Health::Healthy,
                    failures: 0,
                    instances,
                };
                s.registry
                    .register(
                        server,
                        req.server_class
                            .is_empty()
                            .then_some(ServerLimits {
                                max_capacity: u32::MAX,
                                max_instances: 100,
                            })
                            .or_else(|| {
                                s.config
                                    .server_classes
                                    .get(&req.server_class)
                                    .map(|policy| ServerLimits {
                                        max_capacity: policy.capacity_limit,
                                        max_instances: policy.max_instances,
                                    })
                            })
                            .ok_or_else(|| Status::permission_denied("unknown server class"))?,
                    )
                    .map_err(|e| Status::failed_precondition(e.to_string()))?;
                // Registration starts a new control-session handshake. Never leave the previous
                // generation's sender eligible to receive launches during this gap.
                s.registry.set_version(id, version);
                s.controls.remove(&id);
                s.recover_matches(id);
                s.match_again = true;
                Ok(pb::RegisterServerResponse {
                    accepted: true,
                    code: "OK".into(),
                })
            })
            .await?;
        Ok(Response::new(value))
    }
    type ControlStreamStream = RpcStream<pb::ErpsControl>;
    async fn control_stream(
        &self,
        request: Request<tonic::Streaming<pb::ServerControl>>,
    ) -> Result<Response<Self::ControlStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let core = self.core.clone();
        let validator = self.validator.clone();
        let (tx, rx) = mpsc::channel(32);
        let control_tx = tx.clone();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await {
                let reply_stream = control_tx.clone();
                let message_validator = validator.clone();
                let result = core
                    .call(move |s| {
                        check_api(msg.api.as_ref())?;
                        let id = ServerId::from_str(&msg.server_id)
                            .map_err(|_| Status::invalid_argument("server_id"))?;
                        message_validator.validate(&msg.auth_token, id)?;
                        s.apply_server_control(
                            id,
                            ServerGeneration(msg.generation),
                            reply_stream,
                            msg.message,
                        )
                    })
                    .await;
                let Err(error) = result else {
                    continue;
                };
                // One bad message about one match must not cut off a server that runs others.
                let about_one_match = matches!(
                    error.code(),
                    tonic::Code::NotFound | tonic::Code::InvalidArgument
                ) || error.code() == tonic::Code::FailedPrecondition
                    && error.message() != UNSUPPORTED_API;
                if about_one_match {
                    tracing::warn!(%error, "game server message ignored");
                    continue;
                }
                let _ = tx.send(Err(error)).await;
                break;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
    async fn reconcile_instances(
        &self,
        request: Request<pb::ReconcileRequest>,
    ) -> Result<Response<pb::RegisterServerResponse>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let id = ServerId::from_str(&req.server_id)
            .map_err(|_| Status::invalid_argument("server_id"))?;
        self.validator.validate(&req.auth_token, id)?;
        let value = self
            .core
            .call(move |s| {
                let id = id;
                let mut instances = BTreeMap::new();
                let mut recoverable = Vec::new();
                for i in req.instances {
                    let mid = crate::id::MatchId::from_str(&i.match_id)
                        .map_err(|_| Status::invalid_argument("match_id"))?;
                    let state = parse_instance(&i.state)?;
                    if matches!(state, InstanceState::Ready | InstanceState::Running)
                        && !i.endpoint.is_empty()
                        && !i.connection_token.is_empty()
                    {
                        recoverable.push(pb::LaunchResult {
                            match_id: i.match_id.clone(),
                            state: "ready".into(),
                            endpoint: i.endpoint.clone(),
                            connection_token: i.connection_token.clone(),
                            reason: String::new(),
                        });
                    }
                    if instances
                        .insert(
                            mid,
                            Instance {
                                match_id: mid,
                                cost: i.reserved_cost,
                                state,
                                endpoint: (!i.endpoint.is_empty()).then_some(i.endpoint),
                                connection_token: (!i.connection_token.is_empty())
                                    .then_some(i.connection_token),
                            },
                        )
                        .is_some()
                    {
                        return Err(Status::invalid_argument("duplicate instance match_id"));
                    }
                }
                let reported = instances.keys().copied().collect();
                s.registry
                    .reconcile(id, ServerGeneration(req.generation), instances)
                    .map_err(|e| Status::failed_precondition(e.to_string()))?;
                s.recover_matches(id);
                s.lose_unreported(id, &reported);
                for ready in recoverable {
                    let match_id = MatchId::from_str(&ready.match_id)
                        .map_err(|_| Status::invalid_argument("match_id"))?;
                    let already_published = s
                        .player_match
                        .values()
                        .any(|published| *published == match_id);
                    if s.launches.contains_key(&match_id) && !already_published {
                        s.launch_result(id, ready)?;
                    }
                }
                Ok(pb::RegisterServerResponse {
                    accepted: true,
                    code: "OK".into(),
                })
            })
            .await?;
        Ok(Response::new(value))
    }
    async fn publish_match(
        &self,
        request: Request<pb::PublishMatchRequest>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let server = parse_server(&req.server_id)?;
        self.validator.validate(&req.auth_token, server)?;
        let match_id =
            MatchId::from_str(&req.match_id).map_err(|_| Status::invalid_argument("match_id"))?;
        let mut tokens = BTreeMap::new();
        for access in req.players {
            let player = PlayerId::from_str(&access.player_id)
                .map_err(|_| Status::invalid_argument("player_id"))?;
            if tokens.insert(player, access.connection_token).is_some() {
                return Err(Status::invalid_argument("duplicate player_id"));
            }
        }
        self.core
            .call(move |s| {
                s.current_server(server, req.generation)?;
                s.publish_match(server, match_id, req.endpoint, tokens)?;
                Ok(ok(match_id, 0))
            })
            .await
            .map(Response::new)
    }
    async fn report_match(
        &self,
        request: Request<pb::MatchReport>,
    ) -> Result<Response<pb::OperationResult>, Status> {
        let req = request.into_inner();
        check_api(req.api.as_ref())?;
        let server = parse_server(&req.server_id)?;
        self.validator.validate(&req.auth_token, server)?;
        self.core
            .call(move |s| {
                s.current_server(server, req.generation)?;
                let mut result = ok(&req.match_id, 0);
                if !s.report_match(server, req)? {
                    result.code = "ALREADY_SETTLED".into();
                }
                Ok(result)
            })
            .await
            .map(Response::new)
    }
}
fn parse_party(id: &str) -> Result<PartyId, Status> {
    PartyId::from_str(id).map_err(|_| Status::invalid_argument("invalid party_id"))
}
fn parse_server(id: &str) -> Result<ServerId, Status> {
    ServerId::from_str(id).map_err(|_| Status::invalid_argument("server_id"))
}
fn parse_instance(v: &str) -> Result<InstanceState, Status> {
    match v.to_ascii_lowercase().as_str() {
        "reserved" => Ok(InstanceState::Reserved),
        "accepted" => Ok(InstanceState::Accepted),
        "ready" => Ok(InstanceState::Ready),
        "running" => Ok(InstanceState::Running),
        "finished" => Ok(InstanceState::Finished),
        "serverlost" | "server_lost" => Ok(InstanceState::ServerLost),
        _ => Err(Status::invalid_argument("instance state")),
    }
}

fn valid_reported_instance_transition(previous: InstanceState, next: InstanceState) -> bool {
    previous == next
        || matches!(
            (previous, next),
            (InstanceState::Reserved, InstanceState::Accepted)
                | (InstanceState::Accepted, InstanceState::Ready)
                | (InstanceState::Ready, InstanceState::Running)
                | (InstanceState::ServerLost, InstanceState::Running)
        )
}

fn latency_summary(stage: &str, histogram: &crate::metrics::Histogram) -> pb::LatencySummary {
    let summary = histogram.summary();
    pb::LatencySummary {
        stage: stage.to_owned(),
        samples: summary.samples,
        p50_us: summary.p50,
        p95_us: summary.p95,
        p99_us: summary.p99,
    }
}

fn admin_metrics(metrics: &crate::metrics::Metrics) -> pb::MetricSummary {
    let lifecycle = metrics.lifecycle.read();
    pb::MetricSummary {
        commands: metrics.commands.get(),
        proposals: metrics.matches.get(),
        ready_accepts: metrics.ready_accepts.get(),
        ready_rejects: metrics.ready_rejects.get(),
        ready_timeouts: metrics.ready_timeouts.get(),
        credit_penalties: metrics.credit_penalties.get(),
        launch_failures: metrics.launch_failures.get(),
        reconnects: metrics.reconnects.get(),
        invariant_failures: metrics.invariant_failures.get(),
        command_queue_high: metrics.command_queue_high.get(),
        event_queue_high: metrics.event_queue_high.get(),
        control_queue_high: metrics.control_queue_high.get(),
        elo_quality_sum: lifecycle.elo_quality_sum,
        party_structure_difference_sum: lifecycle.party_structure_difference_sum,
        latencies: [
            ("queue_wait", &metrics.queue_wait_us),
            ("candidate_compute", &metrics.candidate_compute_us),
            ("commit", &metrics.commit_us),
            ("ready_check", &metrics.ready_check_us),
            ("placement", &metrics.placement_us),
            ("launch", &metrics.launch_us),
        ]
        .into_iter()
        .map(|(stage, histogram)| latency_summary(stage, histogram))
        .collect(),
    }
}

/// The admin service has no secrets of its own, so only the machine itself may ask.
fn admin_origin(
    remote: Option<std::net::SocketAddr>,
    metadata: &tonic::metadata::MetadataMap,
) -> Result<(), Status> {
    // A proxy on this machine makes the whole world look local.
    let forwarded = ["x-forwarded-for", "x-real-ip", "forwarded", "via"]
        .iter()
        .any(|name| metadata.contains_key(*name));
    if forwarded || remote.is_some_and(|remote| !remote.ip().to_canonical().is_loopback()) {
        return Err(Status::permission_denied(
            "admin requests are only answered on the ERPS machine itself",
        ));
    }
    Ok(())
}

#[tonic::async_trait]
impl AdminService for AdminGrpc {
    async fn snapshot(
        &self,
        request: Request<pb::AdminSnapshotRequest>,
    ) -> Result<Response<pb::AdminSnapshot>, Status> {
        let remote = request.remote_addr();
        admin_origin(remote, request.metadata())?;
        check_api(request.into_inner().api.as_ref())?;
        let value = self
            .core
            .call(move |s| {
                let proxies = s.config.proxies().unwrap_or_default();
                if remote.is_some_and(|remote| proxies.contains(remote.ip())) {
                    return Err(Status::permission_denied("not through a proxy"));
                }
                let mut grouped: BTreeMap<(QueueMode, String), (u64, u64)> = BTreeMap::new();
                for (party_id, t) in &s.tickets {
                    let players = s
                        .parties
                        .get(party_id)
                        .map_or(0, |p| p.members.len() as u64);
                    for region in &t.regions {
                        let e = grouped.entry((t.mode, region.clone())).or_default();
                        e.0 += 1;
                        e.1 += players;
                    }
                }
                let queues = grouped
                    .into_iter()
                    .map(|((m, r), (tickets, players))| pb::QueueSummary {
                        mode: pb_mode(m),
                        region: r,
                        tickets,
                        players,
                    })
                    .collect();
                let servers = s
                    .registry
                    .servers
                    .values()
                    .map(|v| pb::ServerSummary {
                        server_id: v.id.to_string(),
                        health: format!("{:?}", v.health),
                        capacity_total: v.capacity_total,
                        capacity_used: v.capacity_used,
                        max_instances: v.max_instances as u32,
                        running_instances: v
                            .instances
                            .values()
                            .filter(|i| i.state == InstanceState::Running)
                            .count() as u32,
                    })
                    .collect();
                Ok(pb::AdminSnapshot {
                    queues,
                    servers: Some(pb::ServerList { servers }),
                    matches: s.launches.len() as u64,
                    reservations: s
                        .registry
                        .servers
                        .values()
                        .flat_map(|server| server.instances.values())
                        .filter(|instance| {
                            matches!(
                                instance.state,
                                InstanceState::Reserved | InstanceState::Accepted
                            )
                        })
                        .count() as u64,
                    metrics: Some(admin_metrics(&s.metrics)),
                })
            })
            .await?;
        Ok(Response::new(value))
    }
}

/// Where a server listens. With a socket that is already bound no other program can take the port
/// before the server has it, and the caller knows the port the system chose.
pub enum Listen {
    At(std::net::SocketAddr),
    On(std::net::TcpListener),
}
impl From<std::net::SocketAddr> for Listen {
    fn from(addr: std::net::SocketAddr) -> Self {
        Self::At(addr)
    }
}
impl From<std::net::TcpListener> for Listen {
    fn from(listener: std::net::TcpListener) -> Self {
        Self::On(listener)
    }
}
impl Listen {
    fn addr(&self) -> std::io::Result<std::net::SocketAddr> {
        match self {
            Self::At(addr) => Ok(*addr),
            Self::On(listener) => listener.local_addr(),
        }
    }
    fn bind(self) -> std::io::Result<tokio::net::TcpListener> {
        let listener = match self {
            Self::At(addr) => std::net::TcpListener::bind(addr)?,
            Self::On(listener) => listener,
        };
        listener.set_nonblocking(true)?;
        tokio::net::TcpListener::from_std(listener)
    }
}

pub async fn serve(
    listen: impl Into<Listen>,
    config: ErpsConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    if config.tls_certificate_path.is_some() {
        anyhow::bail!(
            "production TLS requires serve_with_validator and a trusted identity validator"
        );
    }
    serve_with_validator(
        listen,
        config,
        Arc::new(DevelopmentTokenValidator),
        shutdown,
    )
    .await
}

pub async fn serve_with_validator(
    listen: impl Into<Listen>,
    config: ErpsConfig,
    validator: Arc<dyn TokenValidator>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    if config.tls_certificate_path.is_some() {
        anyhow::bail!(
            "production TLS requires serve_with_validators and trusted client/server validators"
        );
    }
    serve_with_validators(
        listen,
        config,
        validator,
        Arc::new(DevelopmentTokenValidator),
        shutdown,
    )
    .await
}

pub async fn serve_with_validators(
    listen: impl Into<Listen>,
    config: ErpsConfig,
    validator: Arc<dyn TokenValidator>,
    server_validator: Arc<dyn ServerTokenValidator>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    serve_all(
        listen.into(),
        config,
        validator,
        server_validator,
        #[cfg(feature = "accounts")]
        None,
        shutdown,
    )
    .await
}
/// Players log in with email address and password; see [`erps_accounts`].
#[cfg(feature = "accounts")]
pub async fn serve_with_accounts(
    listen: impl Into<Listen>,
    config: ErpsConfig,
    accounts: Arc<erps_accounts::Accounts>,
    server_validator: Arc<dyn ServerTokenValidator>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let validator = accounts.clone();
    serve_all(
        listen.into(),
        config,
        validator,
        server_validator,
        Some(accounts),
        shutdown,
    )
    .await
}
async fn serve_all(
    listen: Listen,
    config: ErpsConfig,
    validator: Arc<dyn TokenValidator>,
    server_validator: Arc<dyn ServerTokenValidator>,
    #[cfg(feature = "accounts")] accounts: Option<Arc<erps_accounts::Accounts>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    config.validate()?;
    let addr = listen.addr()?;
    let tls_pair = config
        .tls_certificate_path
        .clone()
        .zip(config.tls_private_key_path.clone());
    if tls_pair.is_none() && !(addr.ip().is_loopback() && config.allow_development_plaintext) {
        anyhow::bail!(
            "plaintext ERPS is only allowed on loopback with allow_development_plaintext=true"
        );
    }
    let lan_test = config.lan_test;
    if lan_test && !crate::origin::is_near(addr.ip()) {
        anyhow::bail!("lan_test only listens on an address of this computer or its local network");
    }
    #[cfg(feature = "accounts")]
    let proxies = config.proxies()?;
    let drain_mode = config.drain_mode;
    let alive = std::time::Duration::from_secs(config.keepalive_seconds);
    let grace = std::time::Duration::from_secs(config.graceful_shutdown_seconds);
    let profiles: Arc<dyn PlayerProfileProvider> = match &config.state_path {
        Some(path) => Arc::new(crate::store::FileStore::open(path)?),
        None => Arc::new(MemoryProfileProvider::default()),
    };
    #[cfg(feature = "accounts")]
    let stored = Arc::downgrade(&profiles);
    let core = CoreHandle::spawn_epoch(config, profiles, crate::clock::Clock::system().now_ms());
    let names = validator.clone();
    core.call(move |state| {
        state.names = Some(names);
        Ok(())
    })
    .await?;
    let matchmaking = pb::matchmaking_service_server::MatchmakingServiceServer::new(
        MatchmakingGrpc::with_validator(core.clone(), validator),
    );
    let games = pb::game_server_service_server::GameServerServiceServer::new(
        GameServerGrpc::with_validator(core.clone(), server_validator),
    );
    let drain_core = core.clone();
    #[cfg(feature = "accounts")]
    let accounts = accounts.map(|accounts| {
        let weak = Arc::downgrade(&accounts);
        tokio::spawn(async move {
            loop {
                let (Some(accounts), Some(stored)) = (weak.upgrade(), stored.upgrade()) else {
                    return;
                };
                let work = move || {
                    accounts.flush();
                    accounts.back_up(|| Ok(stored.copy()?));
                };
                let _ = tokio::task::spawn_blocking(work).await;
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        });
        pb::account_service_server::AccountServiceServer::new(
            erps_accounts::grpc::AccountGrpc::new(
                accounts,
                Arc::new(core.clone()),
                Arc::new(move |peer, metadata| proxies.client(peer, metadata)),
            ),
        )
        // Nothing here is long; do not even read what is.
        .max_decoding_message_size(16 * 1024)
    });
    let admin = pb::admin_service_server::AdminServiceServer::new(AdminGrpc::new(core));
    let (mut reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_serving::<pb::matchmaking_service_server::MatchmakingServiceServer<MatchmakingGrpc>>()
        .await;
    reporter
        .set_serving::<pb::game_server_service_server::GameServerServiceServer<GameServerGrpc>>()
        .await;
    reporter
        .set_serving::<pb::admin_service_server::AdminServiceServer<AdminGrpc>>()
        .await;
    if drain_mode {
        reporter.set_not_serving::<pb::matchmaking_service_server::MatchmakingServiceServer<MatchmakingGrpc>>().await;
    }
    // A connection can die without a word. Its player must not be put into a match.
    let mut builder = tonic::transport::Server::builder()
        .http2_keepalive_interval(Some(alive))
        .http2_keepalive_timeout(Some(alive * 2));
    if let Some((certificate, key)) = tls_pair {
        let identity = tonic::transport::Identity::from_pem(
            tokio::fs::read(certificate).await?,
            tokio::fs::read(key).await?,
        );
        builder =
            builder.tls_config(tonic::transport::ServerTlsConfig::new().identity(identity))?;
    }
    let (drain_tx, drain_rx) = oneshot::channel();
    let wrapped_shutdown = async move {
        shutdown.await;
        drain_core.begin_drain().await;
        reporter.set_not_serving::<pb::matchmaking_service_server::MatchmakingServiceServer<MatchmakingGrpc>>().await;
        let _ = drain_tx.send(());
    };
    let server = builder
        .add_service(health)
        .add_service(matchmaking)
        .add_service(games)
        .add_service(admin);
    #[cfg(feature = "accounts")]
    let server = server.add_optional_service(accounts);
    let listener = listen.bind()?;
    let addr = listener.local_addr()?;
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .map_err(|error| anyhow::anyhow!(error))?;
    tracing::info!(%addr, "listening");
    // A router may lead strangers here. A connection that failed is for the server to handle.
    let incoming = tokio_stream::StreamExt::filter(incoming, move |connection| {
        let near = |stream: &tokio::net::TcpStream| {
            let peer = stream.peer_addr();
            peer.is_ok_and(|peer| crate::origin::is_near(peer.ip()))
        };
        !lan_test || connection.as_ref().map_or(true, near)
    });
    let server = server.serve_with_incoming_shutdown(incoming, wrapped_shutdown);
    tokio::select! {result=server=>result?,_=async{let _=drain_rx.await;tokio::time::sleep(grace).await;}=>anyhow::bail!("bounded graceful shutdown deadline exceeded")}
    Ok(())
}

#[cfg(feature = "accounts")]
mod accounts;
#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod paced_rating_test;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_the_machine_itself_may_ask_the_admin_service() {
        for local in ["127.0.0.1:5", "[::1]:5", "[::ffff:127.0.0.1]:5"] {
            let local = Some(local.parse().unwrap());
            let mut metadata = tonic::metadata::MetadataMap::new();
            assert!(admin_origin(local, &metadata).is_ok());
            metadata.insert("x-forwarded-for", "203.0.113.9".parse().unwrap());
            assert!(admin_origin(local, &metadata).is_err());
        }
        for remote in ["192.168.1.9:5", "[2001:db8::1]:5"] {
            let error =
                admin_origin(Some(remote.parse().unwrap()), &Default::default()).unwrap_err();
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
    }
    #[tokio::test]
    async fn bounded_actor_runs_commands() {
        let core = CoreHandle::spawn(ErpsConfig::default());
        assert_eq!(core.call(|s| Ok(s.parties.len())).await.unwrap(), 0)
    }
    #[tokio::test]
    async fn admin_snapshot_rejects_incompatible_api_major() {
        let admin = AdminGrpc::new(CoreHandle::spawn(ErpsConfig::default()));
        let error = admin
            .snapshot(Request::new(pb::AdminSnapshotRequest {
                api: Some(pb::ApiVersion {
                    major: 2,
                    minor: 0,
                    capabilities: vec![],
                }),
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
    #[tokio::test]
    async fn successful_server_reregistration_clears_previous_control_sender() {
        let core = CoreHandle::spawn(ErpsConfig::default());
        let server_id = ServerId::new();
        let (sender, _receiver) = mpsc::channel(1);
        core.call(move |state| {
            state
                .registry
                .register(
                    GameServer {
                        id: server_id,
                        generation: ServerGeneration(1),
                        endpoint: "game".into(),
                        region: "tw".into(),
                        modes: BTreeSet::from([QueueMode::OneVsOne]),
                        capacity_total: 10,
                        capacity_used: 0,
                        max_instances: 2,
                        mode_costs: BTreeMap::from([(QueueMode::OneVsOne, 1)]),
                        last_heartbeat: 1,
                        health: Health::Healthy,
                        failures: 0,
                        instances: BTreeMap::new(),
                    },
                    ServerLimits {
                        max_capacity: u32::MAX,
                        max_instances: 100,
                    },
                )
                .map_err(|error| Status::failed_precondition(error.to_string()))?;
            state.controls.insert(server_id, sender);
            Ok(())
        })
        .await
        .unwrap();
        let service = GameServerGrpc::new(core.clone());
        service
            .register(Request::new(pb::RegisterServerRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                auth_token: server_id.to_string(),
                server_id: server_id.to_string(),
                generation: 1,
                endpoint: "game".into(),
                region: "tw".into(),
                capacity_total: 10,
                max_instances: 2,
                mode_costs: vec![pb::ModeCost {
                    mode: pb::QueueMode::OneVOne as i32,
                    cost: 1,
                }],
                instances: vec![],
                server_class: String::new(),
            }))
            .await
            .unwrap();
        assert!(!core
            .call(move |state| Ok(state.controls.contains_key(&server_id)))
            .await
            .unwrap());
    }
    #[test]
    fn admin_metrics_exposes_counters_high_watermarks_and_latency() {
        let metrics = crate::metrics::Metrics::default();
        metrics.commands.add(3);
        metrics.ready_accepts.add(2);
        metrics.command_queue_high.observe(7);
        metrics.queue_wait_us.observe(11);
        metrics.queue_wait_us.observe(29);
        metrics.lifecycle.write().elo_quality_sum = 41;
        let snapshot = admin_metrics(&metrics);
        assert_eq!(snapshot.commands, 3);
        assert_eq!(snapshot.ready_accepts, 2);
        assert_eq!(snapshot.command_queue_high, 7);
        assert_eq!(snapshot.elo_quality_sum, 41);
        let queue_wait = snapshot
            .latencies
            .iter()
            .find(|latency| latency.stage == "queue_wait")
            .unwrap();
        assert_eq!(queue_wait.samples, 2);
        assert_eq!(queue_wait.p99_us, 29);
    }
    #[test]
    fn mode_round_trip() {
        for m in [
            QueueMode::OneVsOne,
            QueueMode::FiveVsFive,
            QueueMode::FreeForAll,
        ] {
            assert_eq!(mode(pb_mode(m)).unwrap(), m)
        }
    }
    #[test]
    fn api_major_is_rejected_and_minor_is_forward_compatible() {
        assert!(check_api(Some(&pb::ApiVersion {
            major: 2,
            minor: 0,
            capabilities: vec![]
        }))
        .is_err());
        assert!(check_api(Some(&pb::ApiVersion {
            major: 1,
            minor: 999,
            capabilities: vec!["future".into()]
        }))
        .is_ok());
    }
    #[test]
    fn credit_suspension_expires_at_a_defined_deadline() {
        assert!(credit_suspension_active(59, 60, Some(1_000), 999));
        assert!(credit_suspension_active(59, 60, Some(1_000), 1_000));
        assert!(!credit_suspension_active(59, 60, Some(1_000), 1_001));
        assert!(!credit_suspension_active(60, 60, Some(1_000), 999));
        assert!(!credit_suspension_active(59, 60, None, 999));
    }
    struct FixedValidator(PlayerId);
    impl TokenValidator for FixedValidator {
        fn validate(&self, token: &str) -> Result<PlayerId, Status> {
            if token == "signed" {
                Ok(self.0)
            } else {
                Err(Status::unauthenticated("bad signature"))
            }
        }
    }
    #[test]
    fn injectable_validator_controls_identity() {
        let id = PlayerId::new();
        let v = FixedValidator(id);
        assert_eq!(v.validate("signed").unwrap(), id);
        assert!(v.validate(&id.to_string()).is_err());
    }
    #[test]
    fn game_server_validator_binds_token_to_server_identity() {
        let server = ServerId::new();
        let validator = StaticServerTokenValidator {
            identities: BTreeMap::from([("signed-server".into(), server)]),
        };
        assert!(validator.validate("signed-server", server).is_ok());
        assert!(validator
            .validate("signed-server", ServerId::new())
            .is_err());
        assert!(validator.validate("server-id-as-token", server).is_err());
    }
    #[test]
    fn stale_control_generation_cannot_replace_sender_or_mutate_instance() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let server_id = ServerId::new();
        let match_id = MatchId::new();
        state
            .registry
            .register(
                GameServer {
                    id: server_id,
                    generation: ServerGeneration(2),
                    endpoint: "game".into(),
                    region: "tw".into(),
                    modes: BTreeSet::from([QueueMode::OneVsOne]),
                    capacity_total: 10,
                    capacity_used: 1,
                    max_instances: 2,
                    mode_costs: BTreeMap::from([(QueueMode::OneVsOne, 1)]),
                    last_heartbeat: 10,
                    health: Health::Healthy,
                    failures: 0,
                    instances: BTreeMap::from([(
                        match_id,
                        Instance {
                            match_id,
                            cost: 1,
                            state: InstanceState::Running,
                            endpoint: Some("game".into()),
                            connection_token: Some("secret".into()),
                        },
                    )]),
                },
                ServerLimits {
                    max_capacity: 10,
                    max_instances: 2,
                },
            )
            .unwrap();
        let (sender, _receiver) = mpsc::channel(1);

        state
            .apply_server_control(
                server_id,
                ServerGeneration(1),
                sender,
                Some(pb::server_control::Message::Instance(pb::InstanceState {
                    match_id: match_id.to_string(),
                    state: "finished".into(),
                    reserved_cost: 1,
                    endpoint: String::new(),
                    connection_token: String::new(),
                })),
            )
            .unwrap();

        assert!(!state.controls.contains_key(&server_id));
        assert_eq!(state.registry.servers[&server_id].capacity_used, 1);
        assert_eq!(
            state.registry.servers[&server_id].instances[&match_id].state,
            InstanceState::Running
        );

        let (sender, _receiver) = mpsc::channel(1);
        let cost_error = state
            .apply_server_control(
                server_id,
                ServerGeneration(2),
                sender,
                Some(pb::server_control::Message::Instance(pb::InstanceState {
                    match_id: match_id.to_string(),
                    state: "running".into(),
                    reserved_cost: 2,
                    endpoint: "game".into(),
                    connection_token: "secret".into(),
                })),
            )
            .unwrap_err();
        assert_eq!(cost_error.code(), tonic::Code::FailedPrecondition);

        let (sender, _receiver) = mpsc::channel(1);
        let unknown_error = state
            .apply_server_control(
                server_id,
                ServerGeneration(2),
                sender,
                Some(pb::server_control::Message::Instance(pb::InstanceState {
                    match_id: MatchId::new().to_string(),
                    state: "running".into(),
                    reserved_cost: 1,
                    endpoint: "game".into(),
                    connection_token: "secret".into(),
                })),
            )
            .unwrap_err();
        assert_eq!(unknown_error.code(), tonic::Code::NotFound);
    }
    #[test]
    fn completed_match_result_idempotency_cache_is_bounded() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let first = MatchId::new();
        state.remember_completed_match_result(first);
        for _ in 0..4096 {
            state.remember_completed_match_result(MatchId::new());
        }
        assert_eq!(state.completed_match_results.len(), 4096);
        assert_eq!(state.completed_match_result_order.len(), 4096);
        assert!(!state.completed_match_results.contains(&first));
    }
    #[tokio::test]
    async fn production_plaintext_is_rejected_and_graceful_shutdown_completes() {
        let result = serve(
            std::net::SocketAddr::from(([0, 0, 0, 0], 0)),
            ErpsConfig::default(),
            async {},
        )
        .await;
        assert!(result.unwrap_err().to_string().contains("plaintext ERPS"));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = ErpsConfig {
            allow_development_plaintext: true,
            ..Default::default()
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            serve(listener, config, async {}),
        )
        .await
        .unwrap()
        .unwrap();
    }
    #[tokio::test]
    async fn production_tls_handshake_and_token_identity_are_enforced() {
        use erps_proto::v1::game_server_service_client::GameServerServiceClient;
        use erps_proto::v1::matchmaking_service_client::MatchmakingServiceClient;
        use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

        let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let certificate_pem = certified.cert.pem();
        let key_pem = certified.key_pair.serialize_pem();
        let directory = tempfile::tempdir().unwrap();
        let certificate_path = directory.path().join("server.pem");
        let key_path = directory.path().join("server-key.pem");
        std::fs::write(&certificate_path, &certificate_pem).unwrap();
        std::fs::write(&key_path, key_pem).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let player = PlayerId::new();
        let server = ServerId::new();
        let config = ErpsConfig {
            tls_certificate_path: Some(certificate_path.to_string_lossy().into_owned()),
            tls_private_key_path: Some(key_path.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let (stop_tx, stop_rx) = oneshot::channel();
        let running = tokio::spawn(serve_with_validators(
            listener,
            config,
            Arc::new(StaticTokenValidator {
                identities: BTreeMap::from([("signed-player".into(), player)]),
            }),
            Arc::new(StaticServerTokenValidator {
                identities: BTreeMap::from([("signed-server".into(), server)]),
            }),
            async move {
                let _ = stop_rx.await;
            },
        ));
        let channel = Endpoint::from_shared(format!("https://localhost:{}", addr.port()))
            .unwrap()
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("localhost")
                    .ca_certificate(Certificate::from_pem(&certificate_pem)),
            )
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut game = GameServerServiceClient::new(channel.clone());
        let untrusted = game
            .register(pb::RegisterServerRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                auth_token: "signed-server".into(),
                server_id: server.to_string(),
                generation: 1,
                endpoint: "game".into(),
                region: "tw".into(),
                capacity_total: u32::MAX,
                max_instances: 100,
                mode_costs: vec![pb::ModeCost {
                    mode: pb::QueueMode::OneVOne as i32,
                    cost: 1,
                }],
                instances: vec![],
                server_class: String::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(untrusted.code(), tonic::Code::PermissionDenied);
        let mut client = MatchmakingServiceClient::new(channel);
        let bad = client
            .open_session(pb::ConnectRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                auth_token: "unsigned".into(),
            })
            .await
            .unwrap_err();
        assert_eq!(bad.code(), tonic::Code::Unauthenticated);
        let opened = client
            .open_session(pb::ConnectRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                auth_token: "signed-player".into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(opened.player_id, player.to_string());
        let sdk = erps_client::Client::connect(erps_client::ConnectOptions::tls_with_ca(
            format!("https://localhost:{}", addr.port()),
            "signed-player",
            "localhost",
            certificate_pem.as_bytes(),
        ))
        .await
        .unwrap();
        let expected_player = player.to_string();
        assert_eq!(sdk.player_id(), Some(expected_player.as_str()));
        let _ = stop_tx.send(());
        running.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn grpc_health_reports_every_public_service() {
        use tonic::server::NamedService;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel();
        let running = tokio::spawn(serve(
            listener,
            ErpsConfig {
                allow_development_plaintext: true,
                graceful_shutdown_seconds: 1,
                ..Default::default()
            },
            async move {
                let _ = stop_rx.await;
            },
        ));
        let endpoint = format!("http://{addr}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint).unwrap();
        let channel = channel.connect().await.unwrap();
        let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
        for service in [
            <pb::matchmaking_service_server::MatchmakingServiceServer<MatchmakingGrpc> as NamedService>::NAME,
            <pb::game_server_service_server::GameServerServiceServer<GameServerGrpc> as NamedService>::NAME,
            <pb::admin_service_server::AdminServiceServer<AdminGrpc> as NamedService>::NAME,
        ] {
            let response = health
                .check(tonic_health::pb::HealthCheckRequest {
                    service: service.into(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                response.status,
                tonic_health::pb::health_check_response::ServingStatus::Serving as i32,
                "{service} was not reported serving"
            );
        }
        let _ = stop_tx.send(());
        running.await.unwrap().unwrap();
    }
    #[tokio::test]
    async fn slow_consumer_is_terminated_and_get_state_recovers_latest_state() {
        use tokio_stream::StreamExt;

        let core = CoreHandle::spawn(ErpsConfig {
            event_queue_capacity: 2,
            ..Default::default()
        });
        let service = MatchmakingGrpc::new(core);
        let opened = service
            .open_session(Request::new(pb::ConnectRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                auth_token: "slow-consumer".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let meta = |request_id: &str| pb::MutationMeta {
            api: Some(pb::ApiVersion {
                major: 1,
                minor: 0,
                capabilities: vec![],
            }),
            request_id: request_id.into(),
            session_token: opened.session_token.clone(),
        };
        let created = service
            .create_party(Request::new(pb::CreatePartyRequest {
                meta: Some(meta("create")),
                name: "Slow1".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut stream = service
            .watch_events(Request::new(pb::WatchEventsRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                session_token: opened.session_token.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut revision = created.revision;
        for index in 0..6 {
            revision = service
                .rename_party(Request::new(pb::RenamePartyRequest {
                    meta: Some(meta(&format!("rename-{index}"))),
                    party_id: created.entity_id.clone(),
                    revision,
                    name: format!("Slow{index}"),
                }))
                .await
                .unwrap()
                .into_inner()
                .revision;
        }
        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        let state = service
            .get_state(Request::new(pb::StateRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                session_token: opened.session_token,
            }))
            .await
            .unwrap()
            .into_inner();
        let party = state.party.unwrap();
        assert_eq!(party.name, "Slow5");
        assert_eq!(party.revision, revision);
    }
    #[tokio::test]
    async fn repeated_enqueue_request_id_returns_same_ticket_without_duplicate() {
        let core = CoreHandle::spawn(ErpsConfig::default());
        let service = MatchmakingGrpc::new(core.clone());
        let opened = service
            .open_session(Request::new(pb::ConnectRequest {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                auth_token: "idempotent-player".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let meta = |request_id: &str| pb::MutationMeta {
            api: Some(pb::ApiVersion {
                major: 1,
                minor: 0,
                capabilities: vec![],
            }),
            request_id: request_id.into(),
            session_token: opened.session_token.clone(),
        };
        let party = service
            .create_party(Request::new(pb::CreatePartyRequest {
                meta: Some(meta("party")),
                name: "Idempotent1".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let request = pb::EnqueueRequest {
            meta: Some(meta("same-enqueue")),
            party_id: party.entity_id,
            revision: party.revision,
            mode: pb::QueueMode::OneVOne as i32,
            allowed_regions: vec!["tw".into()],
            no_bots: false,
        };
        let first = service
            .enqueue(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner();
        let second = service
            .enqueue(Request::new(request))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first.entity_id, second.entity_id);
        assert_eq!(first.revision, second.revision);
        assert_eq!(core.call(|state| Ok(state.tickets.len())).await.unwrap(), 1);
    }
    #[tokio::test]
    async fn identical_rpc_sequences_produce_identical_domain_ids() {
        async fn execute() -> (String, String) {
            let service = MatchmakingGrpc::new(CoreHandle::spawn(ErpsConfig {
                deterministic_seed: 77,
                ..Default::default()
            }));
            let opened = service
                .open_session(Request::new(pb::ConnectRequest {
                    api: Some(pb::ApiVersion {
                        major: 1,
                        minor: 0,
                        capabilities: vec![],
                    }),
                    auth_token: "deterministic-player".into(),
                }))
                .await
                .unwrap()
                .into_inner();
            let meta = |request_id: &str| pb::MutationMeta {
                api: Some(pb::ApiVersion {
                    major: 1,
                    minor: 0,
                    capabilities: vec![],
                }),
                request_id: request_id.into(),
                session_token: opened.session_token.clone(),
            };
            let party = service
                .create_party(Request::new(pb::CreatePartyRequest {
                    meta: Some(meta("party")),
                    name: "Deterministic1".into(),
                }))
                .await
                .unwrap()
                .into_inner();
            let ticket = service
                .enqueue(Request::new(pb::EnqueueRequest {
                    meta: Some(meta("enqueue")),
                    party_id: party.entity_id.clone(),
                    revision: party.revision,
                    mode: pb::QueueMode::OneVOne as i32,
                    allowed_regions: vec!["tw".into()],
                    no_bots: false,
                }))
                .await
                .unwrap()
                .into_inner();
            (party.entity_id, ticket.entity_id)
        }
        assert_eq!(execute().await, execute().await);
    }
    #[test]
    fn drain_mode_rejects_mutations() {
        let mut state = AuthorityState::new(
            ErpsConfig {
                drain_mode: true,
                ..Default::default()
            },
            Arc::new(crate::metrics::Metrics::default()),
        );
        assert_eq!(
            state.meta(None).unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }
    #[tokio::test]
    async fn graceful_shutdown_transition_dynamically_rejects_new_mutations() {
        let core = CoreHandle::spawn(ErpsConfig::default());
        core.begin_drain().await;
        let code = core
            .call(|state| Ok(state.meta(None).unwrap_err().code()))
            .await
            .unwrap();
        assert_eq!(code, tonic::Code::Unavailable);
    }
    #[test]
    fn runtime_timeout_penalizes_only_missing_player_and_requeues_innocent_at_original_age() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let server_id = ServerId::new();
        state
            .registry
            .register(
                GameServer {
                    id: server_id,
                    generation: ServerGeneration(1),
                    endpoint: "game".into(),
                    region: "tw".into(),
                    modes: BTreeSet::from([QueueMode::OneVsOne]),
                    capacity_total: 10,
                    capacity_used: 0,
                    max_instances: 2,
                    mode_costs: BTreeMap::from([(QueueMode::OneVsOne, 1)]),
                    last_heartbeat: 0,
                    health: Health::Healthy,
                    failures: 0,
                    instances: BTreeMap::new(),
                },
                ServerLimits {
                    max_capacity: 10,
                    max_instances: 2,
                },
            )
            .unwrap();
        let players = [PlayerId::new(), PlayerId::new()];
        for (index, player) in players.into_iter().enumerate() {
            state.sessions.insert(format!("s{index}"), player);
            state.credit.insert(player, 100);
            let mut party = Party::new(player, &format!("P{index}")).unwrap();
            party.state = PartyState::Queued;
            let party_id = party.id;
            state.player_party.insert(player, party_id);
            state.tickets.insert(
                party_id,
                TicketRecord {
                    id: TicketId::new(),
                    mode: QueueMode::OneVsOne,
                    regions: vec!["tw".into()],
                    enqueued_at: 7,
                    queued_since_ms: 7,
                    no_bots: false,
                    version: String::new(),
                },
            );
            state.parties.insert(party_id, party);
        }
        let mut receivers = Vec::new();
        for player in players {
            let (sender, receiver) = broadcast::channel(8);
            state.events.insert(player, sender);
            receivers.push(receiver);
        }
        state.attempt_match_batch(QueueMode::OneVsOne, "tw");
        let proposal_id = *state.proposals.keys().next().unwrap();
        let deadline = state.proposals[&proposal_id].deadline;
        let reconnected = state.client_state(players[0]);
        assert_eq!(reconnected.proposal_id, proposal_id.to_string());
        assert_eq!(reconnected.queue_mode, pb::QueueMode::OneVOne as i32);
        assert_eq!(reconnected.allowed_regions, vec!["tw"]);
        assert_eq!(reconnected.proposal_deadline_ms, deadline as i64);
        assert!(reconnected.profile.is_some());
        state
            .proposals
            .get_mut(&proposal_id)
            .unwrap()
            .respond(proposal_id, players[0], true)
            .unwrap();
        state.tick(deadline + 1);
        assert_eq!(state.credit[&players[0]], 100);
        assert_eq!(state.credit[&players[1]], 95);
        assert_eq!(state.recent_credit_violations[&players[1]], 1);
        let innocent_party = state.player_party[&players[0]];
        assert_eq!(state.tickets[&innocent_party].enqueued_at, 7);
        assert_eq!(state.parties[&innocent_party].state, PartyState::Queued);
        assert_eq!(
            state.parties[&state.player_party[&players[1]]].state,
            PartyState::NotReady
        );
        for (index, receiver) in receivers.iter_mut().enumerate() {
            assert!(matches!(
                receiver.try_recv().unwrap().event,
                Some(pb::client_event::Event::ProposalId(_))
            ));
            let cancelled = receiver.try_recv().unwrap();
            let Some(pb::client_event::Event::ProposalCancelled(cancelled)) =
                cancelled.event.clone()
            else {
                panic!("player must receive an explicit proposal cancellation");
            };
            assert_eq!(cancelled.credit, if index == 0 { 100 } else { 95 });
            assert!(cancelled.eligible);
            assert_eq!(
                cancelled.reason,
                if index == 0 {
                    "other_player_failed"
                } else {
                    "timed_out"
                }
            );
            let update = receiver.try_recv().unwrap();
            let Some(pb::client_event::Event::Party(party)) = update.event.clone() else {
                panic!("player must receive a party update after ready timeout");
            };
            assert_eq!(party.members[0].credit, if index == 0 { 100 } else { 95 });
            assert_eq!(party.state, if index == 0 { "Queued" } else { "NotReady" });
        }
    }
    #[test]
    fn reported_instance_state_requires_the_ordered_lifecycle() {
        assert!(valid_reported_instance_transition(
            InstanceState::Reserved,
            InstanceState::Accepted
        ));
        assert!(valid_reported_instance_transition(
            InstanceState::Accepted,
            InstanceState::Ready
        ));
        assert!(valid_reported_instance_transition(
            InstanceState::Ready,
            InstanceState::Running
        ));
        assert!(!valid_reported_instance_transition(
            InstanceState::Running,
            InstanceState::Finished
        ));
        assert!(valid_reported_instance_transition(
            InstanceState::Running,
            InstanceState::Running
        ));
        assert!(!valid_reported_instance_transition(
            InstanceState::Reserved,
            InstanceState::Ready
        ));
        assert!(!valid_reported_instance_transition(
            InstanceState::Finished,
            InstanceState::Running
        ));
        assert!(!valid_reported_instance_transition(
            InstanceState::Running,
            InstanceState::ServerLost
        ));
    }

    #[test]
    fn authority_domain_id_allocator_is_seeded_and_repeatable() {
        let config = ErpsConfig {
            deterministic_seed: 42,
            ..Default::default()
        };
        let mut first =
            AuthorityState::new(config.clone(), Arc::new(crate::metrics::Metrics::default()));
        let mut second = AuthorityState::new(config, Arc::new(crate::metrics::Metrics::default()));
        assert_eq!(first.next_uuid(1), second.next_uuid(1));
        assert_eq!(first.next_uuid(2), second.next_uuid(2));
        assert_ne!(first.next_uuid(3), first.next_uuid(4));
    }
    #[test]
    fn authoritative_match_result_updates_elo_and_releases_reservation() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let players = [PlayerId::new(), PlayerId::new()];
        let candidate = crate::matching::Candidate {
            tickets: vec![TicketId::new(), TicketId::new()],
            teams: vec![vec![players[0]], vec![players[1]]],
            oldest_enqueued_at: 0,
            quality_key: (0, 0, 0),
            owner_shard: 0,
        };
        let mut owners = BTreeMap::new();
        let mut player_events = Vec::new();
        for player in players {
            let mut party = Party::new(player, "ResultParty").unwrap();
            party.state = PartyState::Matched;
            owners.insert(player, party.id);
            state.player_party.insert(player, party.id);
            state.parties.insert(party.id, party);
            let (sender, receiver) = broadcast::channel(8);
            state.events.insert(player, sender);
            player_events.push(receiver);
        }
        let mut proposal = Proposal::from_candidate(&candidate, owners, 0, 15);
        proposal.state = ProposalState::AwaitingPlacement;
        let proposal_id = proposal.id;
        state.proposals.insert(proposal_id, proposal);
        let server_id = ServerId::new();
        state
            .registry
            .register(
                GameServer {
                    id: server_id,
                    generation: ServerGeneration(1),
                    endpoint: "game".into(),
                    region: "tw".into(),
                    modes: BTreeSet::from([QueueMode::OneVsOne]),
                    capacity_total: 10,
                    capacity_used: 0,
                    max_instances: 2,
                    mode_costs: BTreeMap::from([(QueueMode::OneVsOne, 1)]),
                    last_heartbeat: 0,
                    health: Health::Healthy,
                    failures: 0,
                    instances: BTreeMap::new(),
                },
                ServerLimits {
                    max_capacity: 10,
                    max_instances: 2,
                },
            )
            .unwrap();
        let match_id = MatchId::new();
        crate::placement::reserve(&mut state.registry, match_id, QueueMode::OneVsOne, "tw")
            .unwrap();
        state.launches.insert(match_id, (server_id, proposal_id));
        let foreign_launch = state
            .launch_result(
                ServerId::new(),
                pb::LaunchResult {
                    match_id: match_id.to_string(),
                    state: "ready".into(),
                    endpoint: "foreign-game".into(),
                    connection_token: "foreign-token".into(),
                    reason: String::new(),
                },
            )
            .unwrap_err();
        assert_eq!(foreign_launch.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            state.registry.servers[&server_id].instances[&match_id].state,
            InstanceState::Reserved
        );
        let premature_ready = state
            .launch_result(
                server_id,
                pb::LaunchResult {
                    match_id: match_id.to_string(),
                    state: "ready".into(),
                    endpoint: "game".into(),
                    connection_token: "token".into(),
                    reason: String::new(),
                },
            )
            .unwrap_err();
        assert_eq!(premature_ready.code(), tonic::Code::FailedPrecondition);
        state
            .launch_result(
                server_id,
                pb::LaunchResult {
                    match_id: match_id.to_string(),
                    state: "accepted".into(),
                    endpoint: String::new(),
                    connection_token: String::new(),
                    reason: String::new(),
                },
            )
            .unwrap();
        let premature_result = state
            .finish_match(
                server_id,
                pb::MatchResult {
                    match_id: match_id.to_string(),
                    placements: vec![
                        pb::PlayerPlacement {
                            player_id: players[0].to_string(),
                            rank: 1,
                        },
                        pb::PlayerPlacement {
                            player_id: players[1].to_string(),
                            rank: 2,
                        },
                    ],
                },
            )
            .unwrap_err();
        assert_eq!(premature_result.code(), tonic::Code::FailedPrecondition);
        assert!(state.ratings.is_empty());
        assert_eq!(state.registry.servers[&server_id].capacity_used, 1);
        let incomplete_ready = state
            .launch_result(
                server_id,
                pb::LaunchResult {
                    match_id: match_id.to_string(),
                    state: "ready".into(),
                    endpoint: "game".into(),
                    connection_token: String::new(),
                    reason: String::new(),
                },
            )
            .unwrap_err();
        assert_eq!(incomplete_ready.code(), tonic::Code::InvalidArgument);
        let ready = pb::LaunchResult {
            match_id: match_id.to_string(),
            state: "ready".into(),
            endpoint: "game".into(),
            connection_token: "token".into(),
            reason: String::new(),
        };
        state.launch_result(server_id, ready.clone()).unwrap();
        assert_eq!(
            state.registry.servers[&server_id].instances[&match_id].state,
            InstanceState::Running
        );
        state.launch_result(server_id, ready).unwrap();
        assert_eq!(state.player_match.len(), players.len());
        let duplicate_result = state
            .finish_match(
                server_id,
                pb::MatchResult {
                    match_id: match_id.to_string(),
                    placements: vec![
                        pb::PlayerPlacement {
                            player_id: players[0].to_string(),
                            rank: 1,
                        },
                        pb::PlayerPlacement {
                            player_id: players[0].to_string(),
                            rank: 1,
                        },
                        pb::PlayerPlacement {
                            player_id: players[1].to_string(),
                            rank: 2,
                        },
                    ],
                },
            )
            .unwrap_err();
        assert_eq!(duplicate_result.code(), tonic::Code::InvalidArgument);
        assert_eq!(state.registry.servers[&server_id].capacity_used, 1);
        state
            .finish_match(
                server_id,
                pb::MatchResult {
                    match_id: match_id.to_string(),
                    placements: vec![
                        pb::PlayerPlacement {
                            player_id: players[0].to_string(),
                            rank: 1,
                        },
                        pb::PlayerPlacement {
                            player_id: players[1].to_string(),
                            rank: 2,
                        },
                    ],
                },
            )
            .unwrap();
        assert!(state.ratings[&(players[0], QueueMode::OneVsOne)] > 1000);
        assert!(state.ratings[&(players[1], QueueMode::OneVsOne)] < 1000);
        assert_eq!(state.registry.servers[&server_id].capacity_used, 0);
        for (index, receiver) in player_events.iter_mut().enumerate() {
            assert!(matches!(
                receiver.try_recv().unwrap().event,
                Some(pb::client_event::Event::Matched(_))
            ));
            let update = receiver.try_recv().unwrap();
            let Some(pb::client_event::Event::Party(party)) = update.event.clone() else {
                panic!("match completion must publish updated Elo and credit");
            };
            assert_eq!(party.state, "Idle");
            let own = &party.members[0];
            assert_eq!(own.player_id, players[index].to_string());
            assert_eq!(
                own.rating_one_v_one,
                state.ratings[&(players[index], QueueMode::OneVsOne)]
            );
        }
    }
    #[test]
    fn launch_uses_common_ticket_region_and_never_cross_region_server() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let players = [PlayerId::new(), PlayerId::new()];
        let tickets = [TicketId::new(), TicketId::new()];
        let candidate = crate::matching::Candidate {
            tickets: tickets.to_vec(),
            teams: vec![vec![players[0]], vec![players[1]]],
            oldest_enqueued_at: 0,
            quality_key: (0, 0, 0),
            owner_shard: 0,
        };
        let mut proposal = Proposal::from_candidate(&candidate, BTreeMap::new(), 0, 15);
        proposal.state = ProposalState::AwaitingPlacement;
        let proposal_id = proposal.id;
        state.proposals.insert(proposal_id, proposal);
        state.proposal_tickets.insert(
            proposal_id,
            vec![
                (
                    PartyId::new(),
                    TicketRecord {
                        id: tickets[0],
                        mode: QueueMode::OneVsOne,
                        regions: vec!["tw".into(), "us".into()],
                        enqueued_at: 0,
                        queued_since_ms: 0,
                        no_bots: false,
                        version: String::new(),
                    },
                ),
                (
                    PartyId::new(),
                    TicketRecord {
                        id: tickets[1],
                        mode: QueueMode::OneVsOne,
                        regions: vec!["tw".into()],
                        enqueued_at: 0,
                        queued_since_ms: 0,
                        no_bots: false,
                        version: String::new(),
                    },
                ),
            ],
        );
        let mut ids = BTreeMap::new();
        let mut control_receivers = Vec::new();
        for region in ["us", "tw"] {
            let id = ServerId::new();
            ids.insert(region, id);
            state
                .registry
                .register(
                    GameServer {
                        id,
                        generation: ServerGeneration(1),
                        endpoint: region.into(),
                        region: region.into(),
                        modes: BTreeSet::from([QueueMode::OneVsOne]),
                        capacity_total: 10,
                        capacity_used: 0,
                        max_instances: 2,
                        mode_costs: BTreeMap::from([(QueueMode::OneVsOne, 1)]),
                        last_heartbeat: 0,
                        health: Health::Healthy,
                        failures: 0,
                        instances: BTreeMap::new(),
                    },
                    ServerLimits {
                        max_capacity: 10,
                        max_instances: 2,
                    },
                )
                .unwrap();
            let (tx, rx) = mpsc::channel(2);
            state.controls.insert(id, tx);
            control_receivers.push(rx);
        }
        let match_id = state.launch(proposal_id).unwrap();
        assert!(state.registry.servers[&ids["tw"]]
            .instances
            .contains_key(&match_id));
        assert!(!state.registry.servers[&ids["us"]]
            .instances
            .contains_key(&match_id));
    }
    #[test]
    fn one_ecs_snapshot_commits_many_disjoint_proposals() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let server_id = ServerId::new();
        state
            .registry
            .register(
                GameServer {
                    id: server_id,
                    generation: ServerGeneration(1),
                    endpoint: "game".into(),
                    region: "tw".into(),
                    modes: BTreeSet::from([QueueMode::OneVsOne]),
                    capacity_total: 100,
                    capacity_used: 0,
                    max_instances: 100,
                    mode_costs: BTreeMap::from([(QueueMode::OneVsOne, 1)]),
                    last_heartbeat: 0,
                    health: Health::Healthy,
                    failures: 0,
                    instances: BTreeMap::new(),
                },
                ServerLimits {
                    max_capacity: 100,
                    max_instances: 100,
                },
            )
            .unwrap();
        for index in 0..200 {
            let player = PlayerId::from_uuid(uuid::Uuid::from_u128(index + 1));
            let mut party = Party::new(player, &format!("Batch{index}")).unwrap();
            party.state = PartyState::Queued;
            let party_id = party.id;
            state.sessions.insert(format!("session-{index}"), player);
            state.player_party.insert(player, party_id);
            state.parties.insert(party_id, party);
            state.tickets.insert(
                party_id,
                TicketRecord {
                    id: TicketId::from_uuid(uuid::Uuid::from_u128(index + 10_000)),
                    mode: QueueMode::OneVsOne,
                    regions: vec!["tw".into()],
                    enqueued_at: 1,
                    queued_since_ms: 1,
                    no_bots: false,
                    version: String::new(),
                },
            );
        }
        assert_eq!(state.attempt_match_batch(QueueMode::OneVsOne, "tw"), 100);
        assert_eq!(state.proposals.len(), 100);
        assert!(state.tickets.is_empty());
    }
    #[test]
    fn runtime_disconnect_grace_preserves_then_cancels_queue() {
        let mut state = AuthorityState::new(
            ErpsConfig::default(),
            Arc::new(crate::metrics::Metrics::default()),
        );
        let player = PlayerId::new();
        let party = Party::new(player, "Grace1").unwrap();
        let party_id = party.id;
        state.parties.insert(party_id, party);
        state.player_party.insert(player, party_id);
        state.tickets.insert(
            party_id,
            TicketRecord {
                id: TicketId::new(),
                mode: QueueMode::OneVsOne,
                regions: vec!["tw".into()],
                enqueued_at: 1,
                queued_since_ms: 1,
                no_bots: false,
                version: String::new(),
            },
        );
        state.parties.get_mut(&party_id).unwrap().state = PartyState::Queued;
        state.offline.insert(player);
        state.disconnect_deadlines.insert(player, 31_000);
        state.tick(31_000);
        assert!(state.tickets.contains_key(&party_id));
        state.tick(31_001);
        assert!(!state.tickets.contains_key(&party_id));
        assert_eq!(state.parties[&party_id].state, PartyState::Idle);
    }
}
