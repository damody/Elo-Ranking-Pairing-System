//! The single owner of all matchmaking state. Requests reach it one at a time through
//! [`super::CoreHandle`]; nothing here blocks or awaits.
use super::*;
use crate::{
    clock::Clock,
    components as ecs,
    components::AcceptState,
    credit::{self, CreditCause, CreditPolicy},
    matching::{
        bot_fill::{self, Bot, BotFillPolicy},
        engine, Candidate, MatchPolicy,
    },
    profile::{Changes, LastMatch, LastResult, MatchRecord},
    rating::{self, RatingPolicy, Side},
};

const DEFAULT_RATING: i32 = 1000;
const DEFAULT_CREDIT: u8 = 100;
/// Answers kept per player so a repeated request does nothing twice.
const CACHED_REQUESTS: usize = 64;
/// Connections one player may keep using; the oldest one stops working beyond that.
const SESSIONS_PER_PLAYER: usize = 8;
/// Servers asked to run one match before its players return to the queue.
const LAUNCH_ATTEMPTS: u32 = 3;
/// How long a returned server may take to report a match that ended while it was away.
const LATE_RESULT_MS: u64 = 15_000;
const SWEEP_INTERVAL_MS: u64 = 10_000;

#[derive(Clone)]
pub(super) struct TicketRecord {
    pub(super) id: TicketId,
    pub(super) mode: QueueMode,
    pub(super) regions: Vec<String>,
    pub(super) enqueued_at: u64,
    pub(super) queued_since_ms: u64,
    pub(super) no_bots: bool,
    /// Of the game, the same for the whole party; empty when nobody said.
    pub(super) version: String,
}

/// How players reach their match.
#[derive(Clone)]
pub(super) struct MatchAccess {
    pub(super) endpoint: String,
    /// Given to players without a token of their own.
    pub(super) shared_token: String,
    pub(super) player_tokens: BTreeMap<PlayerId, String>,
    pub(super) started_at_ms: u64,
}

pub(super) enum Outcome {
    /// Rank per player, 1 is best; equal ranks are a draw.
    Ranks(BTreeMap<PlayerId, u8>),
    /// Two-team result, `None` for a draw, and the players who left for good.
    Teams {
        winner: Option<usize>,
        leavers: BTreeSet<PlayerId>,
    },
    /// No rating changes; only those who caused it, if anybody, lose credit.
    NoContest { leavers: BTreeSet<PlayerId> },
    /// The same, because nobody will ever report a result.
    HostLost,
}

impl Outcome {
    /// What to tell the players later.
    fn result(&self, proposal: &Proposal) -> LastResult {
        let won = |team: Option<usize>| {
            team.map_or(LastResult::Draw, |team| LastResult::Won {
                team: team as u32,
            })
        };
        match self {
            Self::Teams { winner, .. } => won(*winner),
            Self::NoContest { .. } => LastResult::NoContest,
            Self::HostLost => LastResult::HostLost,
            Self::Ranks(ranks) => {
                // A team of bots has nobody to rank, and so is the last.
                let rank = |team: &Vec<PlayerId>| {
                    let best = team.iter().filter_map(|player| ranks.get(player)).min();
                    best.copied().unwrap_or(u8::MAX)
                };
                let teams: Vec<_> = proposal.teams.iter().map(rank).collect();
                let best = teams.iter().min();
                let mut first = teams
                    .iter()
                    .enumerate()
                    .filter(|(_, rank)| Some(*rank) == best);
                let winner = first.next().map(|(team, _)| team);
                won(winner.filter(|_| first.next().is_none()))
            }
        }
    }
}

pub(super) struct AuthorityState {
    pub(super) config: ErpsConfig,
    pub(super) clock: Clock,
    pub(super) names: Option<Arc<dyn super::TokenValidator>>,
    /// Makes the IDs of this process differ from those of earlier ones.
    pub(super) id_epoch: u64,
    pub(super) next_domain_id: u64,
    pub(super) logical_clock: u64,
    pub(super) world: World,
    pub(super) ticket_entities: BTreeMap<PartyId, (TicketId, u64, specs::Entity)>,
    pub(super) metrics: Arc<crate::metrics::Metrics>,
    pub(super) sessions: BTreeMap<String, PlayerId>,
    pub(super) player_sessions: BTreeMap<PlayerId, VecDeque<String>>,
    pub(super) current_session: BTreeMap<PlayerId, String>,
    pub(super) live_streams: BTreeMap<PlayerId, u32>,
    pub(super) last_seen: BTreeMap<PlayerId, u64>,
    pub(super) disconnect_deadlines: BTreeMap<PlayerId, u64>,
    pub(super) offline: BTreeSet<PlayerId>,
    pub(super) parties: BTreeMap<PartyId, Party>,
    pub(super) player_party: BTreeMap<PlayerId, PartyId>,
    pub(super) invites: InviteStore,
    pub(super) tickets: BTreeMap<PartyId, TicketRecord>,
    pub(super) version_removals: BTreeMap<PartyId, (u64, TicketId)>,
    pub(super) request_cache: BTreeMap<PlayerId, VecDeque<(String, pb::OperationResult)>>,
    /// Shared, because every place in a queue is allocated ahead and an event is large.
    pub(super) events: BTreeMap<PlayerId, broadcast::Sender<Arc<pb::ClientEvent>>>,
    pub(super) registry: Registry,
    /// Servers that failed to start a match are left alone until this time.
    server_rest_until: BTreeMap<ServerId, u64>,
    pub(super) proposals: BTreeMap<ProposalId, Proposal>,
    pub(super) player_proposal: BTreeMap<PlayerId, ProposalId>,
    pub(super) controls: BTreeMap<ServerId, mpsc::Sender<Result<pb::ErpsControl, Status>>>,
    pub(super) launches: BTreeMap<MatchId, (ServerId, ProposalId)>,
    pub(super) launch_of: BTreeMap<ProposalId, MatchId>,
    pub(super) launch_attempts: BTreeMap<ProposalId, u32>,
    /// When a server was asked to open a match, and until when it may take.
    pub(super) launch_deadlines: BTreeMap<MatchId, (u64, u64)>,
    /// Accepted proposals that no server is working on.
    pub(super) placement_waiting: BTreeSet<ProposalId>,
    /// Until when accepted proposals may look for a server, over all tries.
    pub(super) placement_deadlines: BTreeMap<ProposalId, u64>,
    pub(super) proposal_tickets: BTreeMap<ProposalId, Vec<(PartyId, TicketRecord)>>,
    pub(super) match_access: BTreeMap<MatchId, MatchAccess>,
    /// Running matches whose server is gone, and when they end without a result.
    pub(super) lost_matches: BTreeMap<MatchId, u64>,
    /// Players somebody does not want on their own team.
    pub(super) blocked: BTreeMap<PlayerId, Vec<crate::profile::Blocked>>,
    pub(super) last_match: BTreeMap<PlayerId, LastMatch>,
    pub(super) credit: BTreeMap<PlayerId, u8>,
    pub(super) recent_credit_violations: BTreeMap<PlayerId, u32>,
    pub(super) credit_suspended_until: BTreeMap<PlayerId, u64>,
    pub(super) completed_since_credit_recovery: BTreeMap<PlayerId, u32>,
    pub(super) ratings: BTreeMap<(PlayerId, QueueMode), i32>,
    pub(super) completed_games: BTreeMap<(PlayerId, QueueMode), u32>,
    pub(super) pending_profile_saves: BTreeMap<PlayerId, PlayerProfile>,
    /// Which game each player runs, if their client said so.
    versions: BTreeMap<PlayerId, String>,
    pending_deleted: Vec<PlayerId>,
    /// Players whose account is being deleted; they cannot connect meanwhile.
    pub(super) leaving: BTreeSet<PlayerId>,
    pending_opened: Vec<MatchRecord>,
    pending_closed: Vec<MatchId>,
    pub(super) player_match: BTreeMap<PlayerId, MatchId>,
    pub(super) completed_match_results: BTreeSet<MatchId>,
    pub(super) completed_match_result_order: VecDeque<MatchId>,
    pub(super) claims: Claims,
    /// Something changed that may allow a new match.
    pub(super) match_again: bool,
    last_match_second: u64,
    next_sweep: u64,
}

impl AuthorityState {
    pub(super) fn new(config: ErpsConfig, metrics: Arc<crate::metrics::Metrics>) -> Self {
        Self::with_clock(config, metrics, Clock::system())
    }
    pub(super) fn with_clock(
        config: ErpsConfig,
        metrics: Arc<crate::metrics::Metrics>,
        clock: Clock,
    ) -> Self {
        let world = crate::world::build_world(&config);
        Self {
            config,
            clock,
            names: None,
            id_epoch: 0,
            next_domain_id: 0,
            logical_clock: 0,
            world,
            ticket_entities: BTreeMap::new(),
            metrics,
            sessions: BTreeMap::new(),
            player_sessions: BTreeMap::new(),
            current_session: BTreeMap::new(),
            live_streams: BTreeMap::new(),
            last_seen: BTreeMap::new(),
            disconnect_deadlines: BTreeMap::new(),
            offline: BTreeSet::new(),
            parties: BTreeMap::new(),
            player_party: BTreeMap::new(),
            invites: InviteStore::default(),
            tickets: BTreeMap::new(),
            version_removals: BTreeMap::new(),
            request_cache: BTreeMap::new(),
            events: BTreeMap::new(),
            registry: Registry::default(),
            server_rest_until: BTreeMap::new(),
            proposals: BTreeMap::new(),
            player_proposal: BTreeMap::new(),
            controls: BTreeMap::new(),
            launches: BTreeMap::new(),
            launch_of: BTreeMap::new(),
            launch_attempts: BTreeMap::new(),
            launch_deadlines: BTreeMap::new(),
            placement_waiting: BTreeSet::new(),
            placement_deadlines: BTreeMap::new(),
            proposal_tickets: BTreeMap::new(),
            match_access: BTreeMap::new(),
            lost_matches: BTreeMap::new(),
            blocked: BTreeMap::new(),
            last_match: BTreeMap::new(),
            credit: BTreeMap::new(),
            recent_credit_violations: BTreeMap::new(),
            credit_suspended_until: BTreeMap::new(),
            completed_since_credit_recovery: BTreeMap::new(),
            ratings: BTreeMap::new(),
            completed_games: BTreeMap::new(),
            pending_profile_saves: BTreeMap::new(),
            versions: BTreeMap::new(),
            pending_deleted: Vec::new(),
            leaving: BTreeSet::new(),
            pending_opened: Vec::new(),
            pending_closed: Vec::new(),
            player_match: BTreeMap::new(),
            completed_match_results: BTreeSet::new(),
            completed_match_result_order: VecDeque::new(),
            claims: Claims::default(),
            match_again: false,
            last_match_second: 0,
            next_sweep: 0,
        }
    }
    pub(super) fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }
    pub(super) fn next_uuid(&mut self, kind: u8) -> uuid::Uuid {
        self.next_domain_id = self.next_domain_id.saturating_add(1);
        uuid::Uuid::from_u128(
            (u128::from(self.config.deterministic_seed ^ self.id_epoch) << 64)
                | (u128::from(kind) << 56)
                | u128::from(self.next_domain_id),
        )
    }

    // ---- stored state -------------------------------------------------------------------

    /// Continues matches that were running when the previous process stopped.
    /// Continues matches of the previous process. `profiles` must hold all their players: a
    /// result may arrive before a player reconnects, and saving it needs their old values.
    pub(super) fn restore(
        &mut self,
        records: Vec<MatchRecord>,
        profiles: BTreeMap<PlayerId, PlayerProfile>,
    ) {
        let now = self.now_ms();
        for (player, profile) in profiles {
            self.know(player, profile);
            // The idle sweep forgets those who never come back.
            self.last_seen.insert(player, now);
            self.offline.insert(player);
        }
        for record in records {
            let candidate = Candidate {
                tickets: record.tickets,
                teams: record.teams,
                oldest_enqueued_at: 0,
                quality_key: (0, 0, 0),
                owner_shard: 0,
            };
            self.claims.commit(&candidate, |_| true);
            let mut proposal = Proposal::from_owned_candidate(candidate, record.parties, now, 0);
            proposal.id = ProposalId::from_uuid(self.next_uuid(3));
            proposal.state = ProposalState::AwaitingPlacement;
            proposal.mode = record.mode;
            proposal.bots = record.bots;
            for response in proposal.responses.values_mut() {
                *response = AcceptState::Accepted;
            }
            for player in proposal.responses.keys() {
                self.player_match.insert(*player, record.id);
            }
            self.launches
                .insert(record.id, (record.server, proposal.id));
            self.launch_of.insert(proposal.id, record.id);
            self.proposals.insert(proposal.id, proposal);
            self.match_access.insert(
                record.id,
                MatchAccess {
                    endpoint: record.endpoint,
                    shared_token: record.shared_token,
                    player_tokens: record.player_tokens,
                    started_at_ms: record.started_at_ms,
                },
            );
            // Its server has to come back and claim it.
            self.lose_match(record.id, now);
        }
    }
    /// What has to be stored next. Stays pending until [`Self::saved`].
    pub(super) fn unsaved(&self) -> Changes {
        Changes {
            profiles: self.pending_profile_saves.clone(),
            deleted: self.pending_deleted.clone(),
            opened: self.pending_opened.clone(),
            closed: self.pending_closed.clone(),
        }
    }
    pub(super) fn has_unsaved(&self) -> bool {
        !(self.pending_profile_saves.is_empty()
            && self.pending_deleted.is_empty()
            && self.pending_opened.is_empty()
            && self.pending_closed.is_empty())
    }
    pub(super) fn saved(&mut self) {
        self.pending_profile_saves.clear();
        self.pending_deleted.clear();
        self.pending_opened.clear();
        self.pending_closed.clear();
    }
    pub(super) fn remember_completed_match_result(&mut self, match_id: MatchId) {
        if self.completed_match_results.insert(match_id) {
            self.completed_match_result_order.push_back(match_id);
        }
        if self.completed_match_result_order.len() > 4096 {
            if let Some(expired) = self.completed_match_result_order.pop_front() {
                self.completed_match_results.remove(&expired);
            }
        }
    }

    // ---- players ------------------------------------------------------------------------

    pub(super) fn rating(&self, player: PlayerId, mode: QueueMode) -> i32 {
        self.ratings
            .get(&(player, mode))
            .copied()
            .unwrap_or(DEFAULT_RATING)
    }
    fn credit(&self, player: PlayerId) -> u8 {
        self.credit.get(&player).copied().unwrap_or(DEFAULT_CREDIT)
    }
    fn completed(&self, player: PlayerId, mode: QueueMode) -> u32 {
        self.completed_games
            .get(&(player, mode))
            .copied()
            .unwrap_or(0)
    }
    /// End of an active suspension.
    fn suspended_until(&self, player: PlayerId) -> Option<u64> {
        let until = self.credit_suspended_until.get(&player).copied();
        credit_suspension_active(
            self.credit(player),
            self.config.minimum_credit,
            until,
            self.now_ms(),
        )
        .then_some(until)
        .flatten()
    }
    pub(super) fn suspended(&self, player: PlayerId) -> bool {
        self.suspended_until(player).is_some()
    }
    pub(super) fn open_session(&mut self, player: PlayerId, profile: PlayerProfile) -> String {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let now = self.now_ms();
        self.sessions.insert(token.clone(), player);
        let tokens = self.player_sessions.entry(player).or_default();
        tokens.push_back(token.clone());
        if tokens.len() > SESSIONS_PER_PLAYER {
            if let Some(oldest) = tokens.pop_front() {
                self.sessions.remove(&oldest);
            }
        }
        if self.offline.remove(&player) || self.disconnect_deadlines.remove(&player).is_some() {
            self.metrics.reconnects.add(1);
        }
        self.match_again = true;
        self.last_seen.insert(player, now);
        self.current_session.insert(player, token.clone());
        // Streams of the previous connection end when their sender goes away.
        self.events.remove(&player);
        self.live_streams.remove(&player);
        self.know(player, profile);
        token
    }
    /// What the player's client runs now. After an update they have to queue again.
    pub(super) fn set_version(&mut self, player: PlayerId, version: String) {
        let party = self.player_party.get(&player).copied();
        let queued = party.filter(|party| {
            let ticket = self.tickets.get(party);
            ticket.is_some_and(|ticket| ticket.version != version)
        });
        if let Some(party) = queued {
            self.remove_outdated_ticket(party);
        }
        self.versions.insert(player, version);
    }
    /// The game version of a party that wants to queue, or why it cannot.
    pub(super) fn queue_version(
        &self,
        members: &[PlayerId],
        mode: QueueMode,
        regions: &[String],
    ) -> Result<String, Status> {
        let of = |player| self.versions.get(player).map_or("", String::as_str);
        let version = members.first().map_or("", of);
        if members.iter().any(|player| of(player) != version) {
            return Err(refusal(
                PARTY_GAME_VERSION,
                "the party runs different versions of the game",
            ));
        }
        if self.outdated(version, mode, regions) {
            return Err(refusal(
                GAME_VERSION,
                "no server runs this version of the game",
            ));
        }
        Ok(version.to_owned())
    }
    /// Whether there are servers for this queue but every one runs another version.
    fn outdated(&self, version: &str, mode: QueueMode, regions: &[String]) -> bool {
        let mut servers = self
            .registry
            .servers
            .values()
            .filter(|server| {
                server.health != Health::Lost
                    && server.modes.contains(&mode)
                    && regions.contains(&server.region)
            })
            .peekable();
        servers.peek().is_some() && !servers.any(|s| self.registry.plays(s.id, version))
    }
    /// Takes over a stored profile. What is in memory is newer than what was loaded before
    /// this request got its turn.
    fn know(&mut self, player: PlayerId, profile: PlayerProfile) {
        if !self.credit.contains_key(&player) {
            self.credit.insert(player, profile.credit);
            self.recent_credit_violations
                .insert(player, profile.recent_credit_violations);
            self.completed_since_credit_recovery
                .insert(player, profile.completed_since_credit_recovery);
            if profile.credit_suspended_until_ms > 0 {
                self.credit_suspended_until
                    .insert(player, profile.credit_suspended_until_ms);
            }
            for (mode, rating) in profile.ratings {
                self.ratings.insert((player, mode), rating);
            }
            for (mode, completed) in profile.completed_matches {
                self.completed_games.insert((player, mode), completed);
            }
            if !profile.blocked.is_empty() {
                self.blocked.insert(player, profile.blocked);
            }
            if let Some(last) = profile.last_match {
                self.last_match.insert(player, last);
            }
        }
    }
    /// The player behind a session token; also notes that they are still around.
    pub(super) fn player(&mut self, token: &str) -> Result<PlayerId, Status> {
        let player = self
            .sessions
            .get(token)
            .copied()
            .ok_or_else(|| Status::unauthenticated("invalid session token"))?;
        self.last_seen.insert(player, self.clock.now_ms());
        Ok(player)
    }
    pub(super) fn meta(
        &mut self,
        meta: Option<&pb::MutationMeta>,
    ) -> Result<(PlayerId, String), Status> {
        if self.config.drain_mode {
            return Err(Status::unavailable("ERPS is draining"));
        }
        let meta = meta.ok_or_else(|| Status::invalid_argument("mutation meta is required"))?;
        check_api(meta.api.as_ref())?;
        if meta.request_id.is_empty() || meta.request_id.len() > 128 {
            return Err(Status::invalid_argument(
                "request_id must have 1 to 128 bytes",
            ));
        }
        Ok((self.player(&meta.session_token)?, meta.request_id.clone()))
    }
    /// Starts an event stream: what the player must not miss, then everything new.
    pub(super) fn watch(
        &mut self,
        player: PlayerId,
    ) -> (
        VecDeque<pb::ClientEvent>,
        broadcast::Receiver<Arc<pb::ClientEvent>>,
    ) {
        *self.live_streams.entry(player).or_default() += 1;
        self.offline.remove(&player);
        self.disconnect_deadlines.remove(&player);
        self.match_again = true;
        let capacity = self.config.event_queue_capacity;
        let events = self
            .events
            .entry(player)
            .or_insert_with(|| broadcast::channel(capacity).0)
            .subscribe();
        let mut first = VecDeque::new();
        if let Some(proposal) = self
            .player_proposal
            .get(&player)
            .and_then(|id| self.proposals.get(id))
            .filter(|proposal| proposal.responses.get(&player) == Some(&AcceptState::Pending))
        {
            first.push_back(proposal_event(proposal));
        }
        if let Some(matched) = self.current_match(player) {
            first.push_back(event(pb::client_event::Event::Matched(matched)));
        }
        (first, events)
    }
    pub(super) fn unwatch(&mut self, player: PlayerId, session_token: &str) {
        if self.current_session.get(&player).map(String::as_str) != Some(session_token) {
            return;
        }
        let Some(streams) = self.live_streams.get_mut(&player) else {
            return;
        };
        *streams = streams.saturating_sub(1);
        if *streams == 0 {
            self.live_streams.remove(&player);
            self.offline.insert(player);
            self.disconnect_deadlines.insert(
                player,
                self.now_ms()
                    .saturating_add(self.config.disconnect_grace_seconds.saturating_mul(1000)),
            );
        }
    }
    /// Handles a player who did not come back in time.
    fn give_up_on(&mut self, player: PlayerId) {
        self.disconnect_deadlines.remove(&player);
        if let Some(proposal_id) = self.player_proposal.get(&player).copied() {
            // Once everybody accepted, the match starts and the player can still rejoin it.
            if let Some(proposal) = self
                .proposals
                .get_mut(&proposal_id)
                .filter(|proposal| proposal.state == ProposalState::AwaitingAccept)
            {
                proposal.responses.insert(player, AcceptState::TimedOut);
                proposal.state = ProposalState::Cancelled;
                self.cancel_proposal(proposal_id, false);
            }
        } else if let Some(party_id) = self.player_party.get(&player).copied() {
            self.leave_queue(party_id);
        }
    }
    fn remove_outdated_ticket(&mut self, party_id: PartyId) {
        let Some(ticket) = self.tickets.get(&party_id).map(|t| t.id) else { return };
        self.leave_queue(party_id);
        if let Some(party) = self.parties.get(&party_id) {
            self.version_removals.insert(party_id, (party.revision, ticket));
        }
    }
    /// Takes a waiting party out of the queue; does nothing for any other party.
    pub(super) fn leave_queue(&mut self, party_id: PartyId) {
        if self.tickets.remove(&party_id).is_none() {
            return;
        }
        if let Some(party) = self.parties.get_mut(&party_id) {
            party.state = PartyState::Idle;
            party.revision = party.revision.saturating_add(1);
        }
        self.emit_party(party_id);
    }
    pub(super) fn leave_party(&mut self, player: PlayerId) -> Result<(PartyId, u64), PartyError> {
        let party_id = *self
            .player_party
            .get(&player)
            .ok_or(PartyError::NotAMember)?;
        let party = self
            .parties
            .get_mut(&party_id)
            .ok_or(PartyError::NotAMember)?;
        let empty = party.leave(player)?;
        let revision = party.revision;
        self.player_party.remove(&player);
        if empty {
            self.parties.remove(&party_id);
            self.version_removals.remove(&party_id);
        } else {
            self.emit_party(party_id);
        }
        Ok((party_id, revision))
    }
    /// Removes a player from memory. They must not be in a party, a proposal or a match.
    fn drop_player(&mut self, player: PlayerId) {
        for token in self.player_sessions.remove(&player).unwrap_or_default() {
            self.sessions.remove(&token);
        }
        self.current_session.remove(&player);
        self.last_seen.remove(&player);
        self.offline.remove(&player);
        self.events.remove(&player);
        self.request_cache.remove(&player);
        self.credit.remove(&player);
        self.blocked.remove(&player);
        self.last_match.remove(&player);
        self.versions.remove(&player);
        self.recent_credit_violations.remove(&player);
        self.credit_suspended_until.remove(&player);
        self.completed_since_credit_recovery.remove(&player);
        for mode in MODES {
            self.ratings.remove(&(player, mode));
            self.completed_games.remove(&(player, mode));
        }
        self.disconnect_deadlines.remove(&player);
    }
    /// Closes every connection of a player whose login ended. Party and queue get the usual
    /// time to come back; a running match goes on.
    #[cfg(any(feature = "accounts", test))]
    pub(super) fn end_sessions(&mut self, player: PlayerId) {
        for token in self.player_sessions.remove(&player).unwrap_or_default() {
            self.sessions.remove(&token);
        }
        // The streams end with their sender.
        self.events.remove(&player);
        self.live_streams.remove(&player);
        if self.current_session.remove(&player).is_some() {
            self.offline.insert(player);
            self.disconnect_deadlines.insert(
                player,
                self.now_ms()
                    .saturating_add(self.config.disconnect_grace_seconds.saturating_mul(1000)),
            );
        }
    }
    /// Deletes a player for good. Does nothing and returns `false` while others depend on
    /// them in a match.
    #[cfg(any(feature = "accounts", test))]
    pub(super) fn forget(&mut self, player: PlayerId) -> bool {
        if self.player_match.contains_key(&player) || self.player_proposal.contains_key(&player) {
            return false;
        }
        if let Some(party_id) = self.player_party.get(&player).copied() {
            self.leave_queue(party_id);
        }
        let _ = self.leave_party(player);
        self.end_sessions(player);
        self.drop_player(player);
        self.pending_profile_saves.remove(&player);
        self.pending_deleted.push(player);
        self.leaving.insert(player);
        // Nobody can meet them again; free the places they take in block lists.
        let mut changed = Vec::new();
        for (owner, list) in &mut self.blocked {
            if list.iter().any(|other| other.player == player) {
                list.retain(|other| other.player != player);
                changed.push(*owner);
            }
        }
        self.blocked.retain(|_, list| !list.is_empty());
        for owner in changed {
            self.save_profile(owner);
        }
        true
    }
    /// Whether a deletion has been stored.
    #[cfg(any(feature = "accounts", test))]
    pub(super) fn forgotten(&self, player: PlayerId) -> bool {
        !self.pending_deleted.contains(&player)
    }
    /// Forgets players nobody has heard from, and leftovers nothing refers to.
    fn sweep(&mut self, now: u64) {
        let idle_ms = self.config.session_idle_seconds.saturating_mul(1000);
        let idle: Vec<_> = self
            .last_seen
            .iter()
            .filter(|(player, seen)| {
                now.saturating_sub(**seen) > idle_ms
                    && !self.live_streams.contains_key(player)
                    && !self.player_proposal.contains_key(player)
                    && !self.player_match.contains_key(player)
            })
            .map(|(player, _)| *player)
            .collect();
        for player in idle {
            self.give_up_on(player);
            let _ = self.leave_party(player);
            if self.player_party.contains_key(&player)
                || self.pending_profile_saves.contains_key(&player)
            {
                continue;
            }
            self.drop_player(player);
        }
        let parties = &self.parties;
        self.invites
            .purge(now, |party| parties.contains_key(&party));
        self.server_rest_until.retain(|_, until| *until > now);
        let longest = self.config.maximum_match_seconds.saturating_mul(1000);
        let endless: Vec<_> = self
            .match_access
            .iter()
            .filter(|(_, access)| now.saturating_sub(access.started_at_ms) > longest)
            .map(|(id, _)| *id)
            .collect();
        for match_id in endless {
            tracing::warn!(%match_id, "match ended without a result: too long");
            self.abandon(match_id);
        }
    }
    pub(super) fn cached(&self, player: PlayerId, request: &str) -> Option<pb::OperationResult> {
        self.request_cache
            .get(&player)?
            .iter()
            .find(|(id, _)| id == request)
            .map(|(_, result)| result.clone())
    }
    pub(super) fn remember(
        &mut self,
        player: PlayerId,
        request: String,
        result: pb::OperationResult,
    ) -> pb::OperationResult {
        let cache = self.request_cache.entry(player).or_default();
        if cache.len() == CACHED_REQUESTS {
            cache.pop_front();
        }
        cache.push_back((request, result.clone()));
        result
    }
    pub(super) fn current_profile(&self, player: PlayerId) -> PlayerProfile {
        let count = |values: &BTreeMap<PlayerId, u32>| values.get(&player).copied().unwrap_or(0);
        PlayerProfile {
            ratings: MODES.map(|mode| (mode, self.rating(player, mode))).into(),
            completed_matches: MODES
                .map(|mode| (mode, self.completed(player, mode)))
                .into(),
            credit: self.credit(player),
            recent_credit_violations: count(&self.recent_credit_violations),
            completed_since_credit_recovery: count(&self.completed_since_credit_recovery),
            credit_suspended_until_ms: self
                .credit_suspended_until
                .get(&player)
                .copied()
                .unwrap_or(0),
            blocked: self.blocked.get(&player).cloned().unwrap_or_default(),
            last_match: self.last_match.get(&player).cloned(),
        }
    }
    /// Adds or removes a player nobody else learns about; matching keeps the two on
    /// different teams unless they queue in the same party. No label takes them off the list.
    pub(super) fn set_blocked(
        &mut self,
        player: PlayerId,
        other: PlayerId,
        label: Option<&str>,
    ) -> Result<(), Status> {
        if player == other {
            return Err(Status::invalid_argument("nobody can block themselves"));
        }
        let list = self.blocked.entry(player).or_default();
        let known = list.iter().position(|entry| entry.player == other);
        if label.is_some() && known.is_none() && list.len() >= self.config.maximum_blocked_players {
            return Err(Status::failed_precondition("the block list is full"));
        }
        let changed = match (
            label.map(|label| crate::profile::Blocked::new(other, label)),
            known,
        ) {
            (Some(entry), Some(at)) => {
                let changed = list[at] != entry;
                list[at] = entry;
                changed
            }
            (Some(entry), None) => {
                list.push(entry);
                true
            }
            (None, Some(at)) => {
                list.remove(at);
                true
            }
            (None, None) => false,
        };
        if list.is_empty() {
            self.blocked.remove(&player);
        }
        if changed {
            self.save_profile(player);
            self.match_again = true;
        }
        Ok(())
    }
    fn save_profile(&mut self, player: PlayerId) {
        let profile = self.current_profile(player);
        self.pending_profile_saves.insert(player, profile);
    }
    fn credit_policy(&self) -> CreditPolicy {
        CreditPolicy {
            reject_penalty: self.config.reject_credit_penalty,
            timeout_penalty: self.config.timeout_credit_penalty,
            leave_penalty: self.config.leave_credit_penalty,
            minimum: self.config.minimum_credit,
            ..Default::default()
        }
    }
    /// Applies a credit penalty, and a suspension when the score falls too low.
    fn penalize(&mut self, player: PlayerId, cause: CreditCause) {
        let violations = self.recent_credit_violations.entry(player).or_default();
        let violations_before = *violations;
        let outcome = credit::apply(
            self.credit(player),
            violations_before,
            0,
            cause,
            self.credit_policy(),
        );
        self.recent_credit_violations
            .insert(player, outcome.suspension_steps);
        self.credit.insert(player, outcome.score);
        self.completed_since_credit_recovery.insert(player, 0);
        if !outcome.eligible {
            let length = self
                .config
                .credit_suspension_base_seconds
                .saturating_mul(u64::from(outcome.suspension_steps))
                .saturating_mul(1000);
            self.credit_suspended_until
                .insert(player, self.now_ms().saturating_add(length));
        }
        self.metrics.credit_penalties.add(1);
    }
    /// Lets credit recover and old violations fade with completed matches.
    fn reward(&mut self, player: PlayerId) {
        let before = self.credit(player);
        let completed = self
            .completed_since_credit_recovery
            .get(&player)
            .copied()
            .unwrap_or(0);
        let policy = self.credit_policy();
        let outcome = credit::apply(before, 0, completed, CreditCause::CompletedMatch, policy);
        self.credit.insert(player, outcome.score);
        let recovered = completed + 1 >= policy.recovery_matches;
        self.completed_since_credit_recovery
            .insert(player, if recovered { 0 } else { completed + 1 });
        if recovered {
            if let Some(violations) = self.recent_credit_violations.get_mut(&player) {
                *violations = violations.saturating_sub(1);
            }
        }
    }

    // ---- views and events ---------------------------------------------------------------

    pub(super) fn send(&self, player: PlayerId, event: impl Into<Arc<pb::ClientEvent>>) {
        if let Some(events) = self.events.get(&player) {
            self.metrics.event_queue_high.observe(events.len() as u64);
            let _ = events.send(event.into());
        }
    }
    pub(super) fn emit_party(&self, party_id: PartyId) {
        let Some(party) = self.parties.get(&party_id) else {
            return;
        };
        let update = Arc::new(event(pb::client_event::Event::Party(
            self.party_view(party),
        )));
        for player in &party.members {
            self.send(*player, update.clone());
        }
    }
    pub(super) fn emit_state(&self, player: PlayerId) {
        if self.events.contains_key(&player) {
            let state = self.client_state(player);
            self.send(player, event(pb::client_event::Event::State(state)));
        }
    }
    pub(super) fn party_view(&self, party: &Party) -> pb::PartyView {
        pb::PartyView {
            party_id: party.id.to_string(),
            name: party.name.clone(),
            leader_id: party.leader.to_string(),
            members: party
                .members
                .iter()
                .map(|id| self.player_view(*id))
                .collect(),
            revision: party.revision,
            state: format!("{:?}", party.state),
        }
    }
    pub(super) fn player_view(&self, player: PlayerId) -> pb::PlayerView {
        pb::PlayerView {
            player_id: player.to_string(),
            rating: self.rating(player, QueueMode::OneVsOne),
            credit: u32::from(self.credit(player)),
            rating_one_v_one: self.rating(player, QueueMode::OneVsOne),
            rating_five_v_five: self.rating(player, QueueMode::FiveVsFive),
            rating_free_for_all: self.rating(player, QueueMode::FreeForAll),
            name: self.name(player),
        }
    }
    fn name(&self, player: PlayerId) -> String {
        let names = self.names.as_ref();
        names.and_then(|names| names.name(player)).unwrap_or_default()
    }
    /// Sends out what holds the player's name.
    pub(super) fn show_again(&self, player: PlayerId) {
        self.emit_state(player);
        if let Some(party) = self.player_party.get(&player) {
            self.emit_party(*party);
        }
    }
    fn teams_view(&self, proposal: &Proposal) -> Vec<pb::Team> {
        proposal
            .teams
            .iter()
            .enumerate()
            .map(|(index, players)| pb::Team {
                team_index: index as u32,
                player_ids: players.iter().map(ToString::to_string).collect(),
                player_names: players.iter().map(|player| self.name(*player)).collect(),
                bots: proposal
                    .bots
                    .get(index)
                    .into_iter()
                    .flatten()
                    .map(|bot| pb::Bot {
                        level: bot.level,
                        rating: bot.rating,
                    })
                    .collect(),
            })
            .collect()
    }
    /// The match a player can join now, with that player's own token.
    pub(super) fn current_match(&self, player: PlayerId) -> Option<pb::MatchEvent> {
        let match_id = self.player_match.get(&player)?;
        let access = self.match_access.get(match_id)?;
        let (_, proposal_id) = self.launches.get(match_id)?;
        let proposal = self.proposals.get(proposal_id)?;
        Some(pb::MatchEvent {
            match_id: match_id.to_string(),
            mode: pb_mode(proposal.mode),
            teams: self.teams_view(proposal),
            endpoint: access.endpoint.clone(),
            connection_token: access
                .player_tokens
                .get(&player)
                .unwrap_or(&access.shared_token)
                .clone(),
        })
    }
    pub(super) fn client_state(&self, player: PlayerId) -> pb::ClientState {
        let party = self
            .player_party
            .get(&player)
            .and_then(|id| self.parties.get(id));
        let ticket = party.and_then(|p| self.tickets.get(&p.id));
        let proposal_id = self.player_proposal.get(&player).copied();
        let proposal = proposal_id.and_then(|id| self.proposals.get(&id));
        let text = |id: Option<String>| id.unwrap_or_default();
        pb::ClientState {
            player_id: player.to_string(),
            party: party.map(|party| self.party_view(party)),
            ticket_id: text(ticket.map(|t| t.id.to_string())),
            proposal_id: text(proposal_id.map(|id| id.to_string())),
            match_id: text(self.player_match.get(&player).map(ToString::to_string)),
            profile: Some(self.player_view(player)),
            credit_suspended_until_ms: self.suspended_until(player).unwrap_or(0) as i64,
            queue_mode: ticket
                .map(|ticket| ticket.mode)
                .or(proposal.map(|proposal| proposal.mode))
                .map_or(pb::QueueMode::Unspecified as i32, pb_mode),
            allowed_regions: match (ticket, proposal_id) {
                (Some(ticket), _) => ticket.regions.clone(),
                (None, Some(id)) => self.proposal_regions(id).into_iter().collect(),
                (None, None) => Vec::new(),
            },
            proposal_deadline_ms: proposal
                .filter(|proposal| proposal.state == ProposalState::AwaitingAccept)
                .map_or(0, |proposal| proposal.deadline as i64),
            current_match: self.current_match(player),
            queued_since_ms: ticket.map_or(0, |ticket| ticket.queued_since_ms as i64),
            blocked_players: self
                .blocked
                .get(&player)
                .into_iter()
                .flatten()
                .map(|entry| pb::BlockedPlayer {
                    player_id: entry.player.to_string(),
                    label: entry.label.clone(),
                })
                .collect(),
            last_match: self.last_match_view(player),
            version_removed_ticket_id: text(party.and_then(|p| {
                let (revision, ticket) = self.version_removals.get(&p.id)?;
                (*revision == p.revision && p.state == PartyState::Idle).then(|| ticket.to_string())
            })),
        }
    }
    fn last_match_view(&self, player: PlayerId) -> Option<pb::MatchEnded> {
        let last = self.last_match.get(&player)?;
        if !last.recent(self.now_ms()) {
            return None;
        }
        let (outcome, winning_team) = match last.result {
            LastResult::Won { team } => (pb::MatchOutcome::TeamWon, team),
            LastResult::Draw => (pb::MatchOutcome::Draw, 0),
            LastResult::NoContest | LastResult::HostLost => (pb::MatchOutcome::NoContest, 0),
        };
        Some(pb::MatchEnded {
            match_id: last.id.to_string(),
            outcome: outcome as i32,
            winning_team,
            ended_ms: last.ended_at_ms as i64,
            rating_before: Some(last.rating_before),
            rating_after: Some(last.rating_after),
            credit_before: Some(last.credit_before.into()),
            credit_after: Some(last.credit_after.into()),
            left: last.left,
            host_lost: last.result == LastResult::HostLost,
            own_team: last.own_team,
        })
    }

    // ---- matching -----------------------------------------------------------------------

    /// Brings the ticket entities in line with the queue. Only parties that joined, left or
    /// changed since the last call cost anything beyond a lookup.
    pub(super) fn rebuild_ecs(&mut self) {
        let current = |party_id: &PartyId, ticket: TicketId, revision: u64| {
            self.tickets.get(party_id).is_some_and(|t| t.id == ticket)
                && self
                    .parties
                    .get(party_id)
                    .is_some_and(|party| party.revision == revision)
        };
        let stale: Vec<_> = self
            .ticket_entities
            .iter()
            .filter(|(party, (ticket, revision, _))| !current(party, *ticket, *revision))
            .map(|(party, (_, _, entity))| (*party, *entity))
            .collect();
        for (party, entity) in stale {
            self.ticket_entities.remove(&party);
            let _ = self.world.delete_entity(entity);
        }
        for (party_id, ticket) in &self.tickets {
            if self.ticket_entities.contains_key(party_id) {
                continue;
            }
            let Some(party) = self.parties.get(party_id) else {
                continue;
            };
            let ratings: Vec<_> = party
                .members
                .iter()
                .map(|player| self.rating(*player, ticket.mode))
                .collect();
            let Some(rating) = crate::matching::effective_rating_for_mode(
                ticket.mode,
                &ratings,
                self.config.party_size_rating_adjustment,
                self.config.party_spread_rating_adjustment,
                self.config.max_party_rating_spread,
            ) else {
                continue;
            };
            let entity = self
                .world
                .create_entity()
                .with(ecs::TicketIdentity(ticket.id))
                .with(ecs::PartyIdentity(*party_id))
                .with(ecs::TicketMode(ticket.mode))
                .with(ecs::TicketRegions(ticket.regions.clone()))
                .with(ecs::EnqueuedAt(ticket.enqueued_at))
                .with(ecs::SearchRange {
                    minimum: rating,
                    maximum: rating,
                })
                .with(ecs::BucketOwner {
                    region: ticket.regions.first().cloned().unwrap_or_default(),
                    bucket: rating.div_euclid(100),
                })
                .with(ecs::TicketState::Queued)
                .with(ecs::TicketRoster {
                    members: party.members.as_slice().into(),
                    ratings: ratings.into(),
                    effective_rating: rating,
                    revision: party.revision,
                })
                .build();
            self.ticket_entities
                .insert(*party_id, (ticket.id, party.revision, entity));
        }
        self.world.maintain();
        let now = self.now_ms();
        let parties = self.world.read_storage::<ecs::PartyIdentity>();
        let rosters = self.world.read_storage::<ecs::TicketRoster>();
        let mut ranges = self.world.write_storage::<ecs::SearchRange>();
        for (party, roster, range) in (&parties, &rosters, &mut ranges).join() {
            if let Some(ticket) = self.tickets.get(&party.0) {
                let delta = self.search_delta(now.saturating_sub(ticket.queued_since_ms) / 1000);
                range.minimum = roster.effective_rating.saturating_sub(delta);
                range.maximum = roster.effective_rating.saturating_add(delta);
            }
        }
    }
    fn search_delta(&self, wait_seconds: u64) -> i32 {
        crate::matching::bucket::search_delta(
            self.config.initial_elo_delta,
            self.config.elo_step,
            self.config.elo_step_seconds,
            self.config.maximum_elo_delta,
            0,
            wait_seconds,
        )
    }
    /// Parties that can be matched right now. A party with an absent member keeps its place
    /// in the queue but must not hold up the others.
    #[cfg(test)]
    pub(super) fn ecs_tickets(&self, mode: QueueMode, region: &str) -> Vec<PartyTicket> {
        self.ecs_tickets_where(mode, region, |_| true)
    }
    fn ecs_tickets_where(
        &self,
        mode: QueueMode,
        region: &str,
        wanted: impl Fn(&TicketRecord) -> bool,
    ) -> Vec<PartyTicket> {
        let now = self.now_ms();
        let shared_region: Arc<str> = region.into();
        let ids = self.world.read_storage::<ecs::TicketIdentity>();
        let parties = self.world.read_storage::<ecs::PartyIdentity>();
        let modes = self.world.read_storage::<ecs::TicketMode>();
        let regions = self.world.read_storage::<ecs::TicketRegions>();
        let enqueued = self.world.read_storage::<ecs::EnqueuedAt>();
        let rosters = self.world.read_storage::<ecs::TicketRoster>();
        (&ids, &parties, &modes, &regions, &enqueued, &rosters)
            .join()
            .filter(|(_, _, ticket_mode, regions, _, roster)| {
                ticket_mode.0 == mode
                    && regions.0.iter().any(|name| name == region)
                    && !roster.members.iter().any(|player| {
                        self.offline.contains(player)
                            || self.player_proposal.contains_key(player)
                            || self.player_match.contains_key(player)
                    })
            })
            .filter_map(|(id, party, _, _, enqueued, roster)| {
                let ticket = self.tickets.get(&party.0).filter(|ticket| wanted(ticket))?;
                let wait_seconds = now.saturating_sub(ticket.queued_since_ms) / 1000;
                Some(PartyTicket {
                    id: id.0,
                    party: party.0,
                    members: roster.members.clone(),
                    ratings: roster.ratings.clone(),
                    effective_rating: roster.effective_rating,
                    enqueued_at: enqueued.0,
                    revision: roster.revision,
                    region: shared_region.clone(),
                    mode,
                    search_delta: self.search_delta(wait_seconds),
                    wait_seconds,
                    blocked: roster
                        .members
                        .iter()
                        .filter_map(|player| self.blocked.get(player))
                        .flatten()
                        .map(|entry| entry.player)
                        .collect(),
                })
            })
            .collect()
    }
    /// Matches every queue once. Without any change the answer can only differ after search
    /// ranges grew, so an unchanged queue is looked at once per second.
    pub(super) fn attempt_all_matches(&mut self) {
        let second = self.now_ms() / 1000;
        if !std::mem::take(&mut self.match_again) && second == self.last_match_second {
            return;
        }
        self.last_match_second = second;
        // The servers were updated while these waited; queueing again tells them why.
        let outdated: Vec<PartyId> = self
            .tickets
            .iter()
            .filter(|(_, ticket)| {
                !ticket.version.is_empty()
                    && self.outdated(&ticket.version, ticket.mode, &ticket.regions)
            })
            .map(|(party, _)| *party)
            .collect();
        for party in outdated {
            self.remove_outdated_ticket(party);
        }
        let queues: BTreeSet<_> = self
            .tickets
            .values()
            .flat_map(|ticket| {
                ticket
                    .regions
                    .iter()
                    .map(move |region| (ticket.mode, region.as_str()))
            })
            .collect();
        // Few queues hold many tickets, so only the queues are copied.
        let queues: Vec<_> = queues
            .into_iter()
            .map(|(mode, region)| (mode, region.to_owned()))
            .collect();
        for (mode, region) in queues {
            self.attempt_match_batch(mode, &region);
        }
        self.observe_load();
    }
    fn observe_load(&self) {
        let mut queue_players = BTreeMap::<_, u64>::new();
        for (party_id, ticket) in &self.tickets {
            let players = self.parties.get(party_id).map_or(0, |p| p.members.len());
            for region in &ticket.regions {
                *queue_players
                    .entry((ticket.mode, region.as_str()))
                    .or_default() += players as u64;
            }
        }
        let queue_players = queue_players.into_iter().map(|((mode, region), players)| {
            let region = region.to_owned();
            (crate::metrics::QueueLabel { mode, region }, players)
        });
        let mut snapshot = self.metrics.lifecycle.write();
        snapshot.queue_players = queue_players.collect();
        let servers = || self.registry.servers.values();
        let instances = |state| {
            servers()
                .flat_map(|server| server.instances.values())
                .filter(|instance| instance.state == state)
                .count() as u64
        };
        snapshot.capacity_total = servers().map(|s| u64::from(s.capacity_total)).sum();
        snapshot.capacity_used = servers().map(|s| u64::from(s.capacity_used)).sum();
        snapshot.reservations = instances(InstanceState::Reserved);
        snapshot.running_instances = instances(InstanceState::Running);
    }
    /// More matches the servers of a region could start, after those already promised.
    fn free_slots(&self, mode: QueueMode, region: &str, version: &str) -> usize {
        let free: usize = self
            .registry
            .servers
            .values()
            .filter(|server| {
                server.region == region
                    && self.accepting(server)
                    && self.registry.plays(server.id, version)
            })
            .filter_map(|server| {
                let cost = *server.mode_costs.get(&mode)?;
                let capacity = server.capacity_total.saturating_sub(server.capacity_used) / cost;
                let instances = usize::from(server.max_instances)
                    .saturating_sub(crate::placement::active_instances(server));
                let free = self.registry.free_matches(server.id);
                Some(instances.min(capacity as usize).min(free))
            })
            .sum();
        let promised = self
            .proposals
            .values()
            .filter(|proposal| proposal.mode == mode && !self.launch_of.contains_key(&proposal.id))
            .count();
        free.saturating_sub(promised)
    }
    fn accepting(&self, server: &GameServer) -> bool {
        server.health == Health::Healthy
            && self
                .server_rest_until
                .get(&server.id)
                .is_none_or(|until| self.now_ms() >= *until)
    }
    /// Matches one queue, players of different game versions apart from each other.
    pub(super) fn attempt_match_batch(&mut self, mode: QueueMode, region: &str) -> usize {
        let queued = |ticket: &&TicketRecord| {
            ticket.mode == mode && ticket.regions.iter().any(|name| name == region)
        };
        let versions: BTreeSet<&str> = self
            .tickets
            .values()
            .filter(queued)
            .map(|ticket| ticket.version.as_str())
            .collect();
        let versions: Vec<String> = versions.into_iter().map(str::to_owned).collect();
        versions
            .iter()
            .map(|version| self.match_version(mode, region, version))
            .sum()
    }
    fn match_version(&mut self, mode: QueueMode, region: &str, version: &str) -> usize {
        let slots = self.free_slots(mode, region, version);
        if slots == 0 {
            return 0;
        }
        let started = std::time::Instant::now();
        self.rebuild_ecs();
        let tickets = self.ecs_tickets_where(mode, region, |ticket| ticket.version == version);
        let policy = MatchPolicy {
            mirror_seconds: crate::matching::FIVE_V_FIVE_MIRROR_SECONDS,
            relax_seconds: match self.config.five_v_five_relax_seconds {
                0 => None,
                seconds => Some(seconds),
            },
        };
        let mut found: Vec<(Candidate, Vec<Vec<Bot>>)> =
            engine::round(&tickets, mode, policy, slots)
                .into_iter()
                .map(|candidate| (candidate, Vec::new()))
                .collect();
        if mode == QueueMode::FiveVsFive && self.config.bot_fill.enabled {
            found.extend(self.fill_with_bots(&tickets, &found, slots));
        }
        self.metrics
            .candidate_compute_us
            .observe(started.elapsed().as_micros() as u64);
        if found.is_empty() {
            return 0;
        }
        let parties: BTreeMap<TicketId, PartyId> = tickets
            .iter()
            .map(|ticket| (ticket.id, ticket.party))
            .collect();
        let mut committed = 0;
        for (candidate, bots) in found {
            let started = std::time::Instant::now();
            let waiting = |ticket: TicketId| {
                parties
                    .get(&ticket)
                    .and_then(|party| self.parties.get(party))
                    .is_some_and(|party| {
                        party.state == PartyState::Queued && self.tickets.contains_key(&party.id)
                    })
            };
            if !self.claims.commit(&candidate, waiting) {
                self.metrics.invariant_failures.add(1);
                continue;
            }
            self.commit_candidate(candidate, bots, &parties, mode, region);
            self.metrics
                .commit_us
                .observe(started.elapsed().as_micros() as u64);
            committed += 1;
        }
        committed
    }
    fn fill_with_bots(
        &self,
        tickets: &[PartyTicket],
        found: &[(Candidate, Vec<Vec<Bot>>)],
        slots: usize,
    ) -> Vec<(Candidate, Vec<Vec<Bot>>)> {
        let policy: &BotFillPolicy = &self.config.bot_fill;
        let taken: BTreeSet<_> = found
            .iter()
            .flat_map(|(candidate, _)| candidate.tickets.iter().copied())
            .collect();
        let left: Vec<PartyTicket> = tickets
            .iter()
            .filter(|ticket| {
                ticket.wait_seconds >= policy.join_after_seconds
                    && !taken.contains(&ticket.id)
                    && self
                        .tickets
                        .get(&ticket.party)
                        .is_some_and(|record| !record.no_bots)
            })
            .cloned()
            .collect();
        let online = self.last_seen.len().saturating_sub(self.offline.len());
        bot_fill::fill(&left, policy, online, slots - found.len())
            .into_iter()
            .map(|game| (game.candidate, game.bots))
            .collect()
    }
    fn commit_candidate(
        &mut self,
        candidate: Candidate,
        bots: Vec<Vec<Bot>>,
        parties: &BTreeMap<TicketId, PartyId>,
        mode: QueueMode,
        region: &str,
    ) {
        let now = self.now_ms();
        let selected: Vec<PartyId> = candidate.tickets.iter().map(|id| parties[id]).collect();
        let owners: BTreeMap<PlayerId, PartyId> = selected
            .iter()
            .filter_map(|id| self.parties.get(id))
            .flat_map(|party| party.members.iter().map(move |player| (*player, party.id)))
            .collect();
        let (gap, dispersion, structure) = candidate.quality_key;
        let mut proposal = Proposal::from_owned_candidate(
            candidate,
            owners,
            now,
            self.config.ready_timeout_seconds * 1000,
        );
        proposal.id = ProposalId::from_uuid(self.next_uuid(3));
        proposal.mode = mode;
        proposal.bots = bots;
        let proposal_id = proposal.id;
        let mut saved_tickets = Vec::new();
        for party_id in selected {
            if let Some(ticket) = self.tickets.remove(&party_id) {
                saved_tickets.push((party_id, ticket));
            }
            if let Some(party) = self.parties.get_mut(&party_id) {
                party.state = PartyState::AwaitingAccept;
                party.revision += 1;
            }
        }
        let longest = saved_tickets
            .iter()
            .map(|(_, ticket)| now.saturating_sub(ticket.queued_since_ms))
            .max()
            .unwrap_or(0);
        self.metrics
            .queue_wait_us
            .observe(longest.saturating_mul(1000));
        {
            let mut lifecycle = self.metrics.lifecycle.write();
            lifecycle.party_structure_difference_sum += u64::from(structure.unsigned_abs());
            lifecycle.elo_quality_sum +=
                u64::from(gap.unsigned_abs()) + u64::from(dispersion.unsigned_abs());
        }
        self.proposal_tickets.insert(proposal_id, saved_tickets);
        let update = Arc::new(proposal_event(&proposal));
        for player in proposal.responses.keys() {
            self.player_proposal.insert(*player, proposal_id);
            self.send(*player, update.clone());
        }
        self.proposals.insert(proposal_id, proposal);
        self.metrics.matches.add(1);
        tracing::info!(%proposal_id, ?mode, region, "match proposal created");
    }

    // ---- ready check --------------------------------------------------------------------

    pub(super) fn respond(
        &mut self,
        player: PlayerId,
        proposal_id: ProposalId,
        accepted: bool,
    ) -> Result<(), Status> {
        if self.player_proposal.get(&player) != Some(&proposal_id) {
            return Err(Status::failed_precondition("stale proposal"));
        }
        let state = self
            .proposals
            .get_mut(&proposal_id)
            .ok_or_else(|| Status::not_found("proposal"))?
            .respond(proposal_id, player, accepted)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        if accepted {
            self.metrics.ready_accepts.add(1);
        }
        match state {
            ProposalState::AwaitingAccept => {}
            ProposalState::Cancelled => self.cancel_proposal(proposal_id, false),
            ProposalState::AwaitingPlacement => {
                let created_at = self.proposals[&proposal_id]
                    .deadline
                    .saturating_sub(self.config.ready_timeout_seconds * 1000);
                self.metrics.ready_check_us.observe(
                    self.now_ms()
                        .saturating_sub(created_at)
                        .saturating_mul(1000),
                );
                let started = std::time::Instant::now();
                if self.launch(proposal_id).is_err() {
                    self.wait_for_server(proposal_id);
                }
                self.emit_proposal_state(proposal_id);
                self.metrics
                    .placement_us
                    .observe(started.elapsed().as_micros() as u64);
            }
        }
        Ok(())
    }
    /// Ends a proposal before its match opened. Parties without fault return to the queue
    /// with the waiting time they already had.
    pub(super) fn cancel_proposal(&mut self, proposal_id: ProposalId, infrastructure: bool) {
        let Some(proposal) = self.proposals.remove(&proposal_id) else {
            return;
        };
        if let Some(match_id) = self.launch_of.get(&proposal_id).copied() {
            self.withdraw_launch(match_id);
        }
        self.launch_attempts.remove(&proposal_id);
        self.placement_deadlines.remove(&proposal_id);
        self.placement_waiting.remove(&proposal_id);
        self.claims.release(&proposal.tickets);
        self.match_again = true;
        let saved = self
            .proposal_tickets
            .remove(&proposal_id)
            .unwrap_or_default();
        let decisions = cancellation_decisions(&proposal, infrastructure);
        for decision in &decisions {
            let player = decision.player;
            self.player_proposal.remove(&player);
            let reason = match decision.credit_cause {
                Some(CreditCause::Rejected) => "rejected",
                Some(CreditCause::TimedOut) => "timed_out",
                Some(CreditCause::InfrastructureFailure) => "infrastructure_failure",
                Some(CreditCause::CompletedMatch | CreditCause::Left) => "completed",
                None if decision.party_not_ready => "party_member_failed",
                None => "other_player_failed",
            };
            if let Some(cause @ (CreditCause::Rejected | CreditCause::TimedOut)) =
                decision.credit_cause
            {
                self.penalize(player, cause);
                if cause == CreditCause::Rejected {
                    self.metrics.ready_rejects.add(1);
                } else {
                    self.metrics.ready_timeouts.add(1);
                }
                self.save_profile(player);
            }
            let suspended = self.suspended_until(player);
            self.send(
                player,
                event(pb::client_event::Event::ProposalCancelled(
                    pb::ProposalCancelledEvent {
                        proposal_id: proposal_id.to_string(),
                        reason: reason.into(),
                        credit: u32::from(self.credit(player)),
                        eligible: suspended.is_none(),
                        credit_suspended_until_ms: suspended.unwrap_or(0) as i64,
                    },
                )),
            );
        }
        let not_ready: BTreeSet<_> = decisions
            .iter()
            .filter(|decision| decision.party_not_ready && !infrastructure)
            .filter_map(|decision| proposal.parties.get(&decision.player).copied())
            .collect();
        for (party_id, ticket) in saved {
            if let Some(party) = self.parties.get_mut(&party_id) {
                if not_ready.contains(&party_id) {
                    party.state = PartyState::NotReady;
                } else {
                    party.state = PartyState::Queued;
                    self.tickets.insert(party_id, ticket);
                }
                party.revision = party.revision.saturating_add(1);
                self.emit_party(party_id);
            }
        }
    }

    // ---- game servers -------------------------------------------------------------------

    /// Regions every party of a proposal accepts.
    fn proposal_regions(&self, proposal_id: ProposalId) -> BTreeSet<String> {
        self.proposal_tickets
            .get(&proposal_id)
            .into_iter()
            .flatten()
            .map(|(_, ticket)| ticket.regions.iter().cloned().collect::<BTreeSet<_>>())
            .reduce(|left, right| left.intersection(&right).cloned().collect())
            .unwrap_or_default()
    }
    fn proposal_version(&self, proposal_id: ProposalId) -> &str {
        let saved = self.proposal_tickets.get(&proposal_id);
        let first = saved.into_iter().flatten().next();
        first.map_or("", |(_, ticket)| &ticket.version)
    }
    fn tell(&self, server: ServerId, message: pb::ErpsControl) -> bool {
        let Some(control) = self.controls.get(&server) else {
            return false;
        };
        self.metrics
            .control_queue_high
            .observe(control.max_capacity().saturating_sub(control.capacity()) as u64);
        control.try_send(Ok(message)).is_ok()
    }
    fn tell_cancelled(&self, server: ServerId, match_id: MatchId) {
        self.tell(
            server,
            pb::ErpsControl {
                message: None,
                cancel_match_id: match_id.to_string(),
            },
        );
    }
    /// Asks the best free server to run a fully accepted proposal.
    pub(super) fn launch(&mut self, proposal_id: ProposalId) -> Result<MatchId, Status> {
        let proposal = self
            .proposals
            .get(&proposal_id)
            .ok_or_else(|| Status::not_found("proposal"))?;
        let mode = proposal.mode;
        let regions = self.proposal_regions(proposal_id);
        let version = self.proposal_version(proposal_id);
        let (server_id, cost) = self
            .registry
            .servers
            .values()
            .filter(|s| {
                self.accepting(s)
                    && regions.contains(&s.region)
                    && self.controls.contains_key(&s.id)
                    && crate::placement::active_instances(s) < usize::from(s.max_instances)
                    && self.registry.free_matches(s.id) > 0
                    && self.registry.plays(s.id, version)
            })
            .filter_map(|s| {
                let cost = s.mode_costs.get(&mode).copied()?;
                let required = s.capacity_used.checked_add(cost)?;
                let remaining = s.capacity_total.checked_sub(required)?;
                let load_ppm =
                    u64::from(s.capacity_used) * 1_000_000 / u64::from(s.capacity_total.max(1));
                Some((
                    remaining,
                    load_ppm,
                    s.failures,
                    s.instances.len(),
                    s.id,
                    cost,
                ))
            })
            .min()
            .map(|choice| (choice.4, choice.5))
            .ok_or_else(|| Status::unavailable("no feasible game server"))?;
        let players = proposal
            .teams
            .iter()
            .flatten()
            .map(|player| self.player_view(*player))
            .collect();
        let teams = self.teams_view(proposal);
        let match_id = MatchId::from_uuid(self.next_uuid(4));
        let sent = self.tell(
            server_id,
            pb::ErpsControl {
                message: Some(pb::erps_control::Message::Launch(pb::LaunchMatch {
                    match_id: match_id.to_string(),
                    mode: pb_mode(mode),
                    teams,
                    reserved_cost: cost,
                    players,
                })),
                cancel_match_id: String::new(),
            },
        );
        if !sent {
            return Err(Status::unavailable("server control stream unavailable"));
        }
        self.registry.use_free_match(server_id);
        if let Some(server) = self.registry.servers.get_mut(&server_id) {
            server.capacity_used += cost;
            server.instances.insert(
                match_id,
                Instance {
                    match_id,
                    cost,
                    state: InstanceState::Reserved,
                    endpoint: None,
                    connection_token: None,
                },
            );
        }
        let now = self.now_ms();
        let usual = now.saturating_add(self.config.placement_timeout_seconds * 1000);
        let last = self.placement_deadline(proposal_id);
        let attempts = self.launch_attempts.entry(proposal_id).or_default();
        *attempts += 1;
        // A server that does not answer at first is given up soon. If the others are no faster
        // they are just busy, and starting all over would only take longer.
        let deadline = if *attempts == 1 {
            usual
        } else {
            usual.max(last)
        };
        self.launches.insert(match_id, (server_id, proposal_id));
        self.launch_of.insert(proposal_id, match_id);
        self.launch_deadlines.insert(match_id, (now, deadline));
        Ok(match_id)
    }
    /// Takes back a match that no player has joined yet.
    fn withdraw_launch(&mut self, match_id: MatchId) {
        self.launch_deadlines.remove(&match_id);
        if let Some((server_id, proposal_id)) = self.launches.remove(&match_id) {
            self.launch_of.remove(&proposal_id);
            let _ = crate::placement::release(&mut self.registry, server_id, match_id);
            self.tell_cancelled(server_id, match_id);
        }
    }
    /// The server could not start the match: try another one, or this one again later.
    fn launch_failed(&mut self, match_id: MatchId) {
        let Some((server_id, proposal_id)) = self.launches.get(&match_id).copied() else {
            return;
        };
        self.metrics.launch_failures.add(1);
        self.withdraw_launch(match_id);
        if let Some(server) = self.registry.servers.get_mut(&server_id) {
            server.failures = server.failures.saturating_add(1);
            let rest = 5_000u64 << server.failures.min(4);
            let until = self.clock.now_ms().saturating_add(rest);
            self.server_rest_until.insert(server_id, until);
        }
        self.wait_for_server(proposal_id);
        self.emit_proposal_state(proposal_id);
    }
    fn placement_deadline(&mut self, proposal_id: ProposalId) -> u64 {
        let until = self
            .now_ms()
            .saturating_add(self.config.placement_total_seconds * 1000);
        *self.placement_deadlines.entry(proposal_id).or_insert(until)
    }
    /// Tells the players that everybody accepted and a server is being looked for.
    fn emit_proposal_state(&self, proposal_id: ProposalId) {
        if let Some(proposal) = self.proposals.get(&proposal_id) {
            for player in proposal.responses.keys() {
                self.emit_state(*player);
            }
        }
    }
    /// Starts the match as soon as a server is free, or cancels it after a while.
    fn wait_for_server(&mut self, proposal_id: ProposalId) {
        let attempts = self.launch_attempts.get(&proposal_id).copied().unwrap_or(0);
        if attempts >= LAUNCH_ATTEMPTS || self.now_ms() >= self.placement_deadline(proposal_id) {
            return self.cancel_proposal(proposal_id, true);
        }
        self.placement_waiting.insert(proposal_id);
        if attempts > 0 && self.launch(proposal_id).is_ok() {
            self.placement_waiting.remove(&proposal_id);
        }
    }
    pub(super) fn launch_result(
        &mut self,
        server_id: ServerId,
        result: pb::LaunchResult,
    ) -> Result<(), Status> {
        let match_id = MatchId::from_str(&result.match_id)
            .map_err(|_| Status::invalid_argument("match_id"))?;
        let instance = self.owned_instance(server_id, match_id)?;
        match result.state.to_ascii_lowercase().as_str() {
            "accepted" => match instance.state {
                InstanceState::Reserved => instance.state = InstanceState::Accepted,
                InstanceState::Accepted => {}
                _ => {
                    return Err(Status::failed_precondition(
                        "launch acceptance is only valid for a reserved instance",
                    ));
                }
            },
            "ready" => {
                if result.endpoint.trim().is_empty() || result.connection_token.trim().is_empty() {
                    return Err(Status::invalid_argument(
                        "ready launch requires endpoint and connection_token",
                    ));
                }
                if !matches!(
                    instance.state,
                    InstanceState::Accepted | InstanceState::Ready | InstanceState::Running
                ) {
                    return Err(Status::failed_precondition(
                        "launch readiness requires an accepted instance",
                    ));
                }
                self.publish(
                    match_id,
                    result.endpoint,
                    result.connection_token,
                    BTreeMap::new(),
                );
            }
            "rejected" | "failed" => {
                if !matches!(
                    instance.state,
                    InstanceState::Reserved | InstanceState::Accepted
                ) {
                    return Err(Status::failed_precondition(
                        "launch rejection is only valid before an instance is ready",
                    ));
                }
                tracing::warn!(%match_id, %server_id, reason = result.reason, "launch failed");
                self.launch_failed(match_id);
            }
            _ => return Err(Status::invalid_argument("unknown launch result state")),
        }
        Ok(())
    }
    fn owned_instance(
        &mut self,
        server_id: ServerId,
        match_id: MatchId,
    ) -> Result<&mut Instance, Status> {
        let (owner, _) = self
            .launches
            .get(&match_id)
            .ok_or_else(|| Status::not_found("launch"))?;
        if *owner != server_id {
            return Err(Status::permission_denied(
                "launch belongs to another server",
            ));
        }
        self.registry
            .servers
            .get_mut(&server_id)
            .and_then(|server| server.instances.get_mut(&match_id))
            .ok_or_else(|| Status::not_found("instance"))
    }
    /// `PublishMatch`: like a ready launch, but every player gets a token of their own.
    pub(super) fn publish_match(
        &mut self,
        server_id: ServerId,
        match_id: MatchId,
        endpoint: String,
        tokens: BTreeMap<PlayerId, String>,
    ) -> Result<(), Status> {
        self.owned_instance(server_id, match_id)?;
        if endpoint.trim().is_empty() || tokens.values().any(|token| token.trim().is_empty()) {
            return Err(Status::invalid_argument(
                "publishing requires an endpoint and connection tokens",
            ));
        }
        let (_, proposal_id) = self.launches[&match_id];
        let roster = self.proposals[&proposal_id].responses.keys();
        if !roster.eq(tokens.keys()) {
            return Err(Status::invalid_argument(
                "every player of the match needs exactly one token",
            ));
        }
        self.publish(match_id, endpoint, String::new(), tokens);
        Ok(())
    }
    /// Opens a match to its players, or updates how they reach it.
    fn publish(
        &mut self,
        match_id: MatchId,
        endpoint: String,
        shared_token: String,
        player_tokens: BTreeMap<PlayerId, String>,
    ) {
        let now = self.now_ms();
        let (server_id, proposal_id) = self.launches[&match_id];
        if let Some((started_at, _)) = self.launch_deadlines.remove(&match_id) {
            self.metrics
                .launch_us
                .observe(now.saturating_sub(started_at).saturating_mul(1000));
        }
        let server = self.registry.servers.get_mut(&server_id);
        if let Some(instance) = server.and_then(|server| {
            // It works again: old failures must not lengthen the rest after a new one.
            server.failures = 0;
            server.instances.get_mut(&match_id)
        }) {
            // From here on the match must never move to another server.
            instance.state = InstanceState::Running;
            instance.endpoint = Some(endpoint.clone());
            instance.connection_token = Some(if shared_token.is_empty() {
                "per-player".into()
            } else {
                shared_token.clone()
            });
        }
        let old = self.match_access.get(&match_id);
        if old.is_some_and(|old| {
            old.endpoint == endpoint
                && old.shared_token == shared_token
                && old.player_tokens == player_tokens
        }) {
            return; // A repeated message; the players already know.
        }
        let access = MatchAccess {
            endpoint,
            shared_token,
            player_tokens,
            started_at_ms: old.map_or(now, |old| old.started_at_ms),
        };
        let first_time = old.is_none();
        let proposal = &self.proposals[&proposal_id];
        self.pending_opened.push(MatchRecord {
            id: match_id,
            server: server_id,
            mode: proposal.mode,
            teams: proposal.teams.clone(),
            bots: proposal.bots.clone(),
            parties: proposal.parties.clone(),
            tickets: proposal.tickets.clone(),
            endpoint: access.endpoint.clone(),
            shared_token: access.shared_token.clone(),
            player_tokens: access.player_tokens.clone(),
            started_at_ms: access.started_at_ms,
        });
        let players: Vec<_> = proposal.responses.keys().copied().collect();
        let parties: BTreeSet<_> = proposal.parties.values().copied().collect();
        self.match_access.insert(match_id, access);
        for player in players {
            self.player_match.insert(player, match_id);
            self.player_proposal.remove(&player);
            if self.last_match.remove(&player).is_some() {
                self.save_profile(player);
            }
            if let Some(matched) = self.current_match(player) {
                self.send(player, event(pb::client_event::Event::Matched(matched)));
            }
        }
        if !first_time {
            return;
        }
        tracing::info!(%match_id, %server_id, "match open to its players");
        for party_id in parties {
            if self
                .proposal_tickets
                .get(&proposal_id)
                .is_some_and(|tickets| tickets.iter().any(|(party, _)| *party == party_id))
            {
                if let Some(party) = self.parties.get_mut(&party_id) {
                    party.state = PartyState::Matched;
                    self.emit_party(party_id);
                }
            }
        }
    }
    /// A running match lost its server. It goes on if the server returns in time.
    fn lose_match(&mut self, match_id: MatchId, now: u64) {
        let deadline = now.saturating_add(self.config.lost_match_seconds.saturating_mul(1000));
        self.lost_matches.entry(match_id).or_insert(deadline);
    }
    /// The server is back: its matches that still run are no longer lost. The others can only
    /// have ended, and it has little time left to say how.
    pub(super) fn recover_matches(&mut self, server_id: ServerId) {
        let soon = self.now_ms().saturating_add(LATE_RESULT_MS);
        let instances = self.registry.servers.get(&server_id).map(|s| &s.instances);
        let launches = &self.launches;
        self.lost_matches.retain(|match_id, deadline| {
            if launches.get(match_id).map(|launch| launch.0) != Some(server_id) {
                return true;
            }
            *deadline = soon.min(*deadline);
            !instances
                .and_then(|instances| instances.get(match_id))
                .is_some_and(|instance| instance.state == InstanceState::Running)
        });
    }
    /// After a full report from a server: running matches it no longer knows are lost.
    pub(super) fn lose_unreported(&mut self, server_id: ServerId, reported: &BTreeSet<MatchId>) {
        let now = self.now_ms();
        let missing: Vec<_> = self
            .launches
            .iter()
            .filter(|(id, (server, _))| {
                *server == server_id && !reported.contains(id) && self.match_access.contains_key(id)
            })
            .map(|(id, _)| *id)
            .collect();
        for match_id in missing {
            self.lose_match(match_id, now);
        }
    }
    pub(super) fn current_server(&self, id: ServerId, generation: u64) -> Result<(), Status> {
        if self
            .registry
            .is_current_generation(id, ServerGeneration(generation))
        {
            Ok(())
        } else {
            Err(Status::failed_precondition(
                "server is not registered with this generation",
            ))
        }
    }
    pub(super) fn apply_server_control(
        &mut self,
        id: ServerId,
        generation: ServerGeneration,
        reply_stream: mpsc::Sender<Result<pb::ErpsControl, Status>>,
        message: Option<pb::server_control::Message>,
    ) -> Result<(), Status> {
        if !self.registry.is_current_generation(id, generation) {
            // A replaced process may keep its old stream alive briefly. Every control message
            // from it is ignored before it can replace the current sender or mutate the new
            // generation's ledger.
            return Ok(());
        }
        self.controls.insert(id, reply_stream.clone());
        match message {
            Some(pb::server_control::Message::Heartbeat(_)) => {
                let now = self.now_ms();
                if let Some(server) = self.registry.servers.get_mut(&id) {
                    if server.health != Health::Healthy {
                        self.match_again = true;
                    }
                    // The same process was only out of reach, so its matches kept running.
                    for instance in server.instances.values_mut() {
                        if instance.state == InstanceState::ServerLost
                            && self.match_access.contains_key(&instance.match_id)
                        {
                            instance.state = InstanceState::Running;
                        }
                    }
                }
                self.registry
                    .heartbeat(id, generation, now)
                    .map_err(|error| Status::failed_precondition(error.to_string()))?;
                self.recover_matches(id);
            }
            Some(pb::server_control::Message::FreeMatches(free)) => {
                if self.registry.set_free_matches(id, free.matches) {
                    self.match_again = true;
                }
            }
            Some(pb::server_control::Message::LaunchResult(result)) => {
                let match_id = MatchId::from_str(&result.match_id)
                    .map_err(|_| Status::invalid_argument("match_id"))?;
                if self.launches.get(&match_id).map(|launch| launch.0) != Some(id) {
                    // Too late: the match was given up or moved to another server.
                    self.tell_cancelled(id, match_id);
                    return Ok(());
                }
                self.launch_result(id, result)?
            }
            Some(pb::server_control::Message::Instance(value)) => {
                self.report_instance(id, value)?;
                self.recover_matches(id);
            }
            Some(pb::server_control::Message::MatchResult(result)) => {
                let match_id = MatchId::from_str(&result.match_id)
                    .map_err(|_| Status::invalid_argument("match_id"))?;
                if !self.completed_match_results.contains(&match_id) {
                    if self.launches.contains_key(&match_id) {
                        self.finish_match(id, result)?;
                    } else {
                        // Nobody waits for this result; stop the server from repeating it.
                        tracing::warn!(%match_id, server_id = %id, "result of an unknown match");
                        let _ = crate::placement::release(&mut self.registry, id, match_id);
                    }
                }
                reply_stream
                    .try_send(Ok(pb::ErpsControl {
                        message: Some(pb::erps_control::Message::MatchResultAck(
                            match_id.to_string(),
                        )),
                        cancel_match_id: String::new(),
                    }))
                    .map_err(|_| Status::unavailable("match result acknowledgement queue full"))?;
            }
            None => {}
        }
        Ok(())
    }
    fn report_instance(&mut self, id: ServerId, value: pb::InstanceState) -> Result<(), Status> {
        let match_id =
            MatchId::from_str(&value.match_id).map_err(|_| Status::invalid_argument("match_id"))?;
        let instance = self
            .registry
            .servers
            .get_mut(&id)
            .ok_or_else(|| Status::not_found("server"))?
            .instances
            .get_mut(&match_id)
            .ok_or_else(|| Status::not_found("instance"))?;
        if instance.cost != value.reserved_cost {
            return Err(Status::failed_precondition(
                "reported instance cost differs from reservation",
            ));
        }
        let next = parse_instance(&value.state)?;
        if !valid_reported_instance_transition(instance.state, next) {
            return Err(Status::failed_precondition(
                "invalid game instance lifecycle transition",
            ));
        }
        if matches!(next, InstanceState::Ready | InstanceState::Running) {
            if value.endpoint.trim().is_empty() || value.connection_token.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "ready or running instance requires endpoint and connection_token",
                ));
            }
            instance.endpoint = Some(value.endpoint);
            instance.connection_token = Some(value.connection_token);
        }
        instance.state = next;
        Ok(())
    }

    // ---- results ------------------------------------------------------------------------

    /// `MatchResult` from the control stream: a rank for every player.
    pub(super) fn finish_match(
        &mut self,
        server_id: ServerId,
        result: pb::MatchResult,
    ) -> Result<(), Status> {
        let match_id = MatchId::from_str(&result.match_id)
            .map_err(|_| Status::invalid_argument("match_id"))?;
        let proposal = self.finishing(server_id, match_id)?;
        let mut ranks = BTreeMap::new();
        for placement in result.placements {
            let player = PlayerId::from_str(&placement.player_id)
                .map_err(|_| Status::invalid_argument("placement player_id"))?;
            let rank = u8::try_from(placement.rank)
                .ok()
                .filter(|rank| *rank > 0)
                .ok_or_else(|| Status::invalid_argument("placement rank"))?;
            if ranks.insert(player, rank).is_some() {
                return Err(Status::invalid_argument("duplicate placement player"));
            }
        }
        if !ranks.keys().eq(proposal.responses.keys()) {
            return Err(Status::invalid_argument(
                "placements must cover the exact roster",
            ));
        }
        if ranks.values().any(|rank| usize::from(*rank) > ranks.len()) {
            return Err(Status::invalid_argument("placement rank exceeds roster"));
        }
        if proposal.mode == QueueMode::FiveVsFive
            && proposal
                .teams
                .iter()
                .any(|team| team.iter().any(|player| ranks[player] != ranks[&team[0]]))
        {
            return Err(Status::invalid_argument(
                "5v5 placements require one consistent rank per team",
            ));
        }
        self.settle(match_id, Outcome::Ranks(ranks));
        Ok(())
    }
    /// `ReportMatch`: result of a two-team match with leavers, draws and aborted matches.
    pub(super) fn report_match(
        &mut self,
        server_id: ServerId,
        report: pb::MatchReport,
    ) -> Result<bool, Status> {
        let match_id = MatchId::from_str(&report.match_id)
            .map_err(|_| Status::invalid_argument("match_id"))?;
        if self.completed_match_results.contains(&match_id) {
            return Ok(false);
        }
        let proposal = self.finishing(server_id, match_id)?;
        if proposal.mode == QueueMode::FreeForAll {
            return Err(Status::invalid_argument(
                "free-for-all results need a rank per player",
            ));
        }
        let mut leavers = BTreeSet::new();
        for player in &report.leaver_ids {
            let player = PlayerId::from_str(player)
                .ok()
                .filter(|player| proposal.responses.contains_key(player))
                .ok_or_else(|| Status::invalid_argument("leaver is not in this match"))?;
            leavers.insert(player);
        }
        let outcome = match pb::MatchOutcome::try_from(report.outcome) {
            Ok(pb::MatchOutcome::TeamWon) if report.winning_team < 2 => Outcome::Teams {
                winner: Some(report.winning_team as usize),
                leavers,
            },
            Ok(pb::MatchOutcome::TeamWon) => {
                return Err(Status::invalid_argument("winning_team must be 0 or 1"));
            }
            Ok(pb::MatchOutcome::Draw) => Outcome::Teams {
                winner: None,
                leavers,
            },
            Ok(pb::MatchOutcome::NoContest) => Outcome::NoContest { leavers },
            _ => return Err(Status::invalid_argument("match outcome is required")),
        };
        self.settle(match_id, outcome);
        Ok(true)
    }
    /// The proposal of a match this server may report a result for.
    fn finishing(&self, server_id: ServerId, match_id: MatchId) -> Result<&Proposal, Status> {
        let (owner, proposal_id) = self
            .launches
            .get(&match_id)
            .ok_or_else(|| Status::not_found("match"))?;
        if *owner != server_id {
            return Err(Status::permission_denied("match belongs to another server"));
        }
        let running = self
            .registry
            .servers
            .get(&server_id)
            .and_then(|server| server.instances.get(&match_id))
            .map_or_else(
                // Finished while ERPS restarted, so the server no longer listed it.
                || self.match_access.contains_key(&match_id),
                |instance| {
                    instance.state == InstanceState::Running
                        || instance.state == InstanceState::ServerLost
                            && self.match_access.contains_key(&match_id)
                },
            );
        if !running {
            return Err(Status::failed_precondition(
                "match result requires a running instance",
            ));
        }
        self.proposals
            .get(proposal_id)
            .ok_or_else(|| Status::not_found("proposal"))
    }
    /// Ends a match nobody will report a result for.
    fn abandon(&mut self, match_id: MatchId) {
        let Some((server_id, _)) = self.launches.get(&match_id).copied() else {
            self.lost_matches.remove(&match_id);
            return;
        };
        self.settle(match_id, Outcome::HostLost);
        self.tell_cancelled(server_id, match_id);
    }
    /// Parties to put back into the queue because somebody else let the match fall through.
    /// The waiting time goes on from where it stopped when the match was found. A party with
    /// a missing or disconnected member has to queue again by itself.
    fn requeue_after_no_show(
        &self,
        outcome: &Outcome,
        proposal: &Proposal,
        leavers: &BTreeSet<PlayerId>,
    ) -> BTreeMap<PartyId, TicketRecord> {
        if !matches!(outcome, Outcome::NoContest { .. }) || leavers.is_empty() {
            return BTreeMap::new();
        }
        let found_at = proposal
            .deadline
            .saturating_sub(self.config.ready_timeout_seconds * 1000);
        let since_then = self.now_ms().saturating_sub(found_at);
        self.proposal_tickets
            .get(&proposal.id)
            .into_iter()
            .flatten()
            .filter(|(party_id, _)| {
                self.parties.get(party_id).is_some_and(|party| {
                    party.members.iter().all(|player| {
                        !leavers.contains(player)
                            && self.live_streams.contains_key(player)
                            && !self.suspended(*player)
                    })
                })
            })
            .map(|(party_id, ticket)| {
                let mut ticket = ticket.clone();
                ticket.queued_since_ms += since_then;
                (*party_id, ticket)
            })
            .collect()
    }
    /// Applies a result and frees the players and the server. The only way a match ends.
    fn settle(&mut self, match_id: MatchId, outcome: Outcome) {
        let Some((server_id, proposal_id)) = self.launches.remove(&match_id) else {
            return;
        };
        let Some(proposal) = self.proposals.remove(&proposal_id) else {
            return;
        };
        let leavers = match &outcome {
            Outcome::Teams { leavers, .. } | Outcome::NoContest { leavers } => leavers.clone(),
            Outcome::Ranks(_) | Outcome::HostLost => BTreeSet::new(),
        };
        let (mode, result) = (proposal.mode, outcome.result(&proposal));
        let before: Vec<_> = proposal
            .responses
            .keys()
            .map(|player| (*player, self.rating(*player, mode), self.credit(*player)))
            .collect();
        if matches!(outcome, Outcome::NoContest { .. } | Outcome::HostLost) {
            for player in &leavers {
                self.penalize(*player, CreditCause::Left);
                self.save_profile(*player);
            }
        } else {
            let rated = self.update_ratings(&proposal, &outcome);
            for player in proposal.responses.keys() {
                if rated {
                    *self
                        .completed_games
                        .entry((*player, proposal.mode))
                        .or_default() += 1;
                }
                if leavers.contains(player) {
                    self.penalize(*player, CreditCause::Left);
                } else {
                    self.reward(*player);
                }
                self.save_profile(*player);
            }
        }
        for (player, rating_before, credit_before) in before {
            let team = proposal
                .teams
                .iter()
                .position(|team| team.contains(&player));
            let last = LastMatch {
                id: match_id,
                mode,
                result,
                own_team: team.unwrap_or_default() as u32,
                ended_at_ms: self.now_ms(),
                rating_before,
                rating_after: self.rating(player, mode),
                credit_before,
                credit_after: self.credit(player),
                left: leavers.contains(&player),
            };
            self.last_match.insert(player, last);
            self.save_profile(player);
        }
        for player in proposal.responses.keys() {
            self.player_match.remove(player);
            self.player_proposal.remove(player);
        }
        let mut again = self.requeue_after_no_show(&outcome, &proposal, &leavers);
        for party_id in proposal.parties.values().copied().collect::<BTreeSet<_>>() {
            if let Some(party) = self.parties.get_mut(&party_id) {
                party.state = match again.remove(&party_id) {
                    Some(ticket) => {
                        self.tickets.insert(party_id, ticket);
                        PartyState::Queued
                    }
                    None => PartyState::Idle,
                };
                party.revision = party.revision.saturating_add(1);
                self.emit_party(party_id);
            }
        }
        // Parties were told above. After a restart there are none, and players may have left
        // theirs during the match.
        for player in proposal.responses.keys() {
            let party = self.player_party.get(player);
            if !party.is_some_and(|party| proposal.parties.values().any(|p| p == party)) {
                self.emit_state(*player);
            }
        }
        let _ = crate::placement::release(&mut self.registry, server_id, match_id);
        self.claims.release(&proposal.tickets);
        self.launch_of.remove(&proposal_id);
        self.launch_attempts.remove(&proposal_id);
        self.placement_deadlines.remove(&proposal_id);
        self.launch_deadlines.remove(&match_id);
        self.proposal_tickets.remove(&proposal_id);
        self.match_access.remove(&match_id);
        self.lost_matches.remove(&match_id);
        self.pending_closed.push(match_id);
        self.remember_completed_match_result(match_id);
        self.match_again = true;
        tracing::info!(%match_id, %server_id, mode = ?proposal.mode, "match result committed");
    }
    /// Returns whether the match counted; see [`rating::two_team_deltas`].
    fn update_ratings(&mut self, proposal: &Proposal, outcome: &Outcome) -> bool {
        let mode = proposal.mode;
        let policy = RatingPolicy {
            established_k: self.config.elo_established_k,
            provisional_k: self.config.elo_provisional_k,
            provisional_matches: self.config.elo_provisional_matches,
            maximum_delta: self.config.elo_maximum_match_delta,
        };
        if mode == QueueMode::FreeForAll {
            let Outcome::Ranks(ranks) = outcome else {
                return false;
            };
            let players: Vec<_> = proposal.teams.iter().flatten().copied().collect();
            let current: Vec<_> = players.iter().map(|p| self.rating(*p, mode)).collect();
            let ranks: Vec<_> = players.iter().map(|p| ranks[p]).collect();
            let next = rating::free_for_all(&current, &ranks, policy);
            for (player, rating) in players.into_iter().zip(next) {
                self.ratings.insert((player, mode), rating);
            }
            return true;
        }
        let no_leavers = BTreeSet::new();
        let (winner, leavers) = match outcome {
            Outcome::Ranks(ranks) => {
                // A team of bots has nobody to rank; such a match does not count anyway.
                let rank = |team: usize| {
                    let first = proposal.teams[team].first();
                    first.map_or(u8::MAX, |player| ranks[player])
                };
                let winner = match rank(0).cmp(&rank(1)) {
                    std::cmp::Ordering::Less => Some(0),
                    std::cmp::Ordering::Equal => None,
                    std::cmp::Ordering::Greater => Some(1),
                };
                (winner, &no_leavers)
            }
            Outcome::Teams { winner, leavers } => (*winner, leavers),
            Outcome::NoContest { .. } | Outcome::HostLost => return false,
        };
        let basis = match mode {
            QueueMode::FiveVsFive => self.config.five_v_five_rating_basis,
            _ => rating::RatingBasis::Player,
        };
        let ratings = [0, 1].map(|team: usize| -> Vec<i32> {
            let players = &proposal.teams[team];
            players.iter().map(|p| self.rating(*p, mode)).collect()
        });
        let completed = [0, 1].map(|team: usize| -> Vec<u32> {
            let players = &proposal.teams[team];
            players.iter().map(|p| self.completed(*p, mode)).collect()
        });
        let bots = [0, 1].map(|team| -> Vec<i32> {
            let bots = proposal.bots.get(team).into_iter().flatten();
            bots.map(|bot| bot.rating).collect()
        });
        let side = |team: usize| Side {
            ratings: &ratings[team],
            completed: &completed[team],
            bots: &bots[team],
        };
        let left = [0, 1].map(|team: usize| -> Vec<bool> {
            let players = &proposal.teams[team];
            players.iter().map(|p| leavers.contains(p)).collect()
        });
        let Some(changes) = rating::two_team_deltas(
            [side(0), side(1)],
            [&left[0], &left[1]],
            winner,
            self.config.leaver_team_loss_scale,
            f64::from(self.config.bot_fill.rating_percent) / 100.0,
            basis,
            policy,
        ) else {
            return false;
        };
        for team in 0..2 {
            for (index, player) in proposal.teams[team].iter().enumerate() {
                self.ratings.insert(
                    (*player, mode),
                    ratings[team][index].saturating_add(changes[team][index]),
                );
            }
        }
        true
    }

    // ---- time ---------------------------------------------------------------------------

    /// Everything that happens because time passed. Runs about ten times per second.
    pub(super) fn tick(&mut self, now: u64) {
        let due = |deadlines: &BTreeMap<_, u64>| -> Vec<_> {
            deadlines
                .iter()
                .filter(|(_, deadline)| now > **deadline)
                .map(|(id, _)| *id)
                .collect()
        };
        for player in due(&self.disconnect_deadlines) {
            self.give_up_on(player);
        }
        let expired: Vec<_> = self
            .proposals
            .iter_mut()
            .filter_map(|(id, proposal)| proposal.expire(now).then_some(*id))
            .collect();
        for id in expired {
            self.cancel_proposal(id, false);
        }
        let waiting: Vec<_> = self
            .placement_waiting
            .iter()
            .map(|id| {
                let deadline = self.placement_deadlines.get(id);
                (*id, deadline.is_none_or(|deadline| now > *deadline))
            })
            .collect();
        for (proposal_id, overdue) in waiting {
            if self.launch(proposal_id).is_ok() {
                self.placement_waiting.remove(&proposal_id);
            } else if overdue {
                self.cancel_proposal(proposal_id, true);
            }
        }
        let unhealthy_after = self
            .config
            .heartbeat_interval_seconds
            .saturating_mul(self.config.unhealthy_after_missed as u64)
            .saturating_mul(1000);
        let lost = self.registry.update_health(
            now,
            unhealthy_after,
            self.config.lost_after_seconds.saturating_mul(1000),
        );
        for (match_id, was_running) in lost {
            let Some((_, proposal_id)) = self.launches.get(&match_id).copied() else {
                continue;
            };
            if !was_running {
                self.launch_failed(match_id);
                continue;
            }
            self.lose_match(match_id, now);
            if let Some(proposal) = self.proposals.get(&proposal_id) {
                let update = Arc::new(event(pb::client_event::Event::ServerLostMatchId(
                    match_id.to_string(),
                )));
                for player in proposal.responses.keys() {
                    self.send(*player, update.clone());
                }
            }
        }
        let overdue: Vec<_> = self
            .launch_deadlines
            .iter()
            .filter(|(_, (_, deadline))| now > *deadline)
            .map(|(id, _)| *id)
            .collect();
        for match_id in overdue {
            self.launch_failed(match_id);
        }
        let given_up: Vec<_> = self
            .lost_matches
            .iter()
            .filter(|(_, deadline)| now > **deadline)
            .map(|(id, _)| *id)
            .collect();
        for match_id in given_up {
            tracing::warn!(%match_id, "match ended without a result: server lost");
            self.abandon(match_id);
        }
        if now >= self.next_sweep {
            self.next_sweep = now.saturating_add(SWEEP_INTERVAL_MS);
            self.sweep(now);
        }
        self.attempt_all_matches();
    }
}

const MODES: [QueueMode; 3] = [
    QueueMode::OneVsOne,
    QueueMode::FiveVsFive,
    QueueMode::FreeForAll,
];
fn event(event: pb::client_event::Event) -> pb::ClientEvent {
    pb::ClientEvent {
        event: Some(event),
        deadline_ms: 0,
    }
}
fn proposal_event(proposal: &Proposal) -> pb::ClientEvent {
    pb::ClientEvent {
        event: Some(pb::client_event::Event::ProposalId(proposal.id.to_string())),
        deadline_ms: proposal.deadline as i64,
    }
}
