//! The whole life of players, parties and matches on a manual clock, driven through the same
//! entry points the services use.
use super::*;
use crate::{
    clock::Clock,
    matching::bot_fill::{Bot, BotFillPolicy},
    profile::{Blocked, Changes},
    rating::RatingBasis,
};
use proptest::prelude::*;

const START: u64 = 1_000_000_000;

struct Game {
    state: AuthorityState,
    clock: Clock,
    controls: BTreeMap<ServerId, mpsc::Receiver<Result<pb::ErpsControl, Status>>>,
    events: BTreeMap<PlayerId, broadcast::Receiver<Arc<pb::ClientEvent>>>,
}
fn id(value: u128) -> uuid::Uuid {
    uuid::Uuid::from_u128(value)
}
fn player(number: usize) -> PlayerId {
    PlayerId::from_uuid(id(number as u128 + 1))
}
impl Game {
    fn new(config: ErpsConfig) -> Self {
        let clock = Clock::manual(START);
        let metrics = Arc::new(crate::metrics::Metrics::default());
        Self {
            state: AuthorityState::with_clock(config, metrics, clock.clone()),
            clock,
            controls: BTreeMap::new(),
            events: BTreeMap::new(),
        }
    }
    fn with_server(config: ErpsConfig, instances: u16) -> (Self, ServerId) {
        let mut game = Self::new(config);
        let server = game.server(1, instances);
        (game, server)
    }
    fn server(&mut self, number: u128, instances: u16) -> ServerId {
        let server = ServerId::from_uuid(id(900_000 + number));
        let costs = BTreeMap::from([
            (QueueMode::OneVsOne, 1),
            (QueueMode::FiveVsFive, 1),
            (QueueMode::FreeForAll, 1),
        ]);
        self.state
            .registry
            .register(
                GameServer {
                    id: server,
                    generation: ServerGeneration(1),
                    endpoint: "game".into(),
                    region: "tw".into(),
                    modes: costs.keys().copied().collect(),
                    capacity_total: u32::from(instances),
                    capacity_used: 0,
                    max_instances: instances,
                    mode_costs: costs,
                    last_heartbeat: self.clock.now_ms(),
                    health: Health::Healthy,
                    failures: 0,
                    instances: BTreeMap::new(),
                },
                ServerLimits {
                    max_capacity: 1000,
                    max_instances: 100,
                },
            )
            .unwrap();
        let (tx, rx) = mpsc::channel(256);
        self.state.controls.insert(server, tx);
        self.controls.insert(server, rx);
        server
    }
    /// Players `first..first+size` as one party in the 5v5 queue.
    fn party(&mut self, first: usize, size: usize) -> PartyId {
        let members: Vec<_> = (first..first + size).map(player).collect();
        for member in &members {
            if !self.state.player_sessions.contains_key(member) {
                self.state.open_session(*member, PlayerProfile::default());
                let (_, events) = self.state.watch(*member);
                self.events.insert(*member, events);
            }
        }
        let mut party = Party::new(members[0], &format!("P{first}")).unwrap();
        party.id = PartyId::from_uuid(id(500_000 + first as u128));
        for member in &members[1..] {
            party.join(*member).unwrap();
        }
        let party_id = party.id;
        for member in &members {
            self.state.player_party.insert(*member, party_id);
        }
        self.state.parties.insert(party_id, party);
        party_id
    }
    fn queue(&mut self, party: PartyId, mode: QueueMode) {
        let ticket = TicketRecord {
            id: TicketId::from_uuid(self.state.next_uuid(2)),
            mode,
            regions: vec!["tw".into()],
            enqueued_at: self.state.logical_clock,
            queued_since_ms: self.clock.now_ms(),
            no_bots: false,
            version: String::new(),
        };
        self.state.logical_clock += 1;
        let value = self.state.parties.get_mut(&party).unwrap();
        value.validate_enqueue(mode).unwrap();
        value.state = PartyState::Queued;
        value.revision += 1;
        self.state.tickets.insert(party, ticket);
        self.state.match_again = true;
    }
    fn solos(&mut self, count: usize, mode: QueueMode) {
        for number in 0..count {
            let party = self.party(number, 1);
            self.queue(party, mode);
        }
    }
    /// Lets time pass in steps of one tick, with the servers still sending heartbeats.
    fn wait(&mut self, milliseconds: u64) {
        for _ in 0..milliseconds.div_ceil(100) {
            self.clock.advance(100);
            for server in self.controls.keys().copied().collect::<Vec<_>>() {
                self.beat(server);
            }
            self.tick();
        }
    }
    fn wait_without_heartbeats(&mut self, milliseconds: u64) {
        for _ in 0..milliseconds.div_ceil(100) {
            self.clock.advance(100);
            self.tick();
        }
    }
    fn tick(&mut self) {
        let now = self.clock.now_ms();
        self.state.tick(now);
    }
    fn control(&mut self, server: ServerId, message: pb::server_control::Message) {
        let reply = self.state.controls[&server].clone();
        self.state
            .apply_server_control(server, ServerGeneration(1), reply, Some(message))
            .unwrap();
    }
    fn beat(&mut self, server: ServerId) {
        self.control(
            server,
            pb::server_control::Message::Heartbeat(pb::Heartbeat::default()),
        );
    }
    fn sent(&mut self, server: ServerId) -> Vec<pb::ErpsControl> {
        let mut out = Vec::new();
        while let Ok(message) = self.controls.get_mut(&server).unwrap().try_recv() {
            out.push(message.unwrap());
        }
        out
    }
    fn launches(&mut self, server: ServerId) -> Vec<pb::LaunchMatch> {
        self.sent(server)
            .into_iter()
            .filter_map(|control| match control.message {
                Some(pb::erps_control::Message::Launch(launch)) => Some(launch),
                _ => None,
            })
            .collect()
    }
    fn received(&mut self, number: usize) -> Vec<pb::client_event::Event> {
        let mut out = Vec::new();
        while let Ok(event) = self.events.get_mut(&player(number)).unwrap().try_recv() {
            out.extend(event.event.clone());
        }
        out
    }
    fn accept_all(&mut self) {
        let open: Vec<_> = self
            .state
            .proposals
            .values()
            .filter(|proposal| proposal.state == ProposalState::AwaitingAccept)
            .map(|proposal| (proposal.id, proposal.responses.keys().copied().collect()))
            .collect::<Vec<(ProposalId, Vec<PlayerId>)>>();
        for (proposal, players) in open {
            for player in players {
                self.state.respond(player, proposal, true).unwrap();
            }
        }
    }
    fn publish(&mut self, server: ServerId, launch: &pb::LaunchMatch) -> MatchId {
        let match_id = MatchId::from_str(&launch.match_id).unwrap();
        let tokens = launch
            .teams
            .iter()
            .flat_map(|team| &team.player_ids)
            .map(|id| (PlayerId::from_str(id).unwrap(), format!("token-{id}")))
            .collect();
        self.state
            .publish_match(server, match_id, "game:1".into(), tokens)
            .unwrap();
        match_id
    }
    /// From the queue into a running match.
    fn start(&mut self, server: ServerId) -> (MatchId, pb::LaunchMatch) {
        self.tick();
        self.accept_all();
        let launch = self.launches(server).remove(0);
        (self.publish(server, &launch), launch)
    }
    fn report(
        &mut self,
        server: ServerId,
        match_id: MatchId,
        outcome: pb::MatchOutcome,
        winning_team: u32,
        leavers: &[&str],
    ) -> Result<bool, Status> {
        self.state.report_match(
            server,
            pb::MatchReport {
                match_id: match_id.to_string(),
                outcome: outcome as i32,
                winning_team,
                leaver_ids: leavers.iter().map(ToString::to_string).collect(),
                ..Default::default()
            },
        )
    }
    fn rating(&self, id: &str) -> i32 {
        self.state
            .rating(PlayerId::from_str(id).unwrap(), QueueMode::FiveVsFive)
    }
    /// What must hold after every step, whatever happened before.
    fn check(&self) {
        let s = &self.state;
        for (party_id, party) in &s.parties {
            assert!((1..=5).contains(&party.members.len()));
            assert!(party.members.contains(&party.leader));
            for member in &party.members {
                assert_eq!(s.player_party.get(member), Some(party_id));
            }
            assert_eq!(
                party.state == PartyState::Queued,
                s.tickets.contains_key(party_id),
                "queue state and ticket disagree"
            );
        }
        for (player, party) in &s.player_party {
            assert!(s.parties[party].members.contains(player));
        }
        let mut busy = BTreeSet::new();
        for proposal in s.proposals.values() {
            let match_id = s
                .launches
                .iter()
                .find(|(_, (_, id))| *id == proposal.id)
                .map(|(id, _)| *id);
            let running = match_id.is_some_and(|id| s.match_access.contains_key(&id));
            for player in proposal.responses.keys() {
                assert!(busy.insert(*player), "a player is in two matches");
                assert_eq!(
                    s.player_match.get(player).copied(),
                    match_id.filter(|_| running)
                );
                assert_eq!(
                    s.player_proposal.get(player).copied(),
                    (!running).then_some(proposal.id)
                );
            }
            if proposal.mode == QueueMode::FiveVsFive {
                let bots = |team: usize| proposal.bots.get(team).map_or(0, Vec::len);
                assert_eq!(proposal.teams.len(), 2);
                for team in 0..2 {
                    assert_eq!(proposal.teams[team].len() + bots(team), 5);
                }
            }
            for (player, party) in &proposal.parties {
                let team = |p: &PlayerId| proposal.teams.iter().position(|t| t.contains(p));
                let mates = proposal.parties.iter().filter(|(_, other)| *other == party);
                assert!(
                    proposal.mode == QueueMode::FreeForAll
                        || mates.clone().all(|(mate, _)| team(mate) == team(player)),
                    "a party was split"
                );
            }
        }
        for player in s.player_match.keys().chain(s.player_proposal.keys()) {
            assert!(busy.contains(player), "a player is stuck without a match");
        }
        for party in s.tickets.keys() {
            assert!(s.parties[party].members.iter().all(|m| !busy.contains(m)));
        }
        for server in s.registry.servers.values() {
            let used: u32 = server
                .instances
                .values()
                .filter(|i| !matches!(i.state, InstanceState::Finished | InstanceState::ServerLost))
                .map(|i| i.cost)
                .sum();
            assert_eq!(server.capacity_used, used, "capacity leaked");
            assert!(used <= server.capacity_total);
            for id in server.instances.keys() {
                assert_eq!(s.launches.get(id).map(|l| l.0), Some(server.id));
            }
        }
        let claimed: usize = s.proposals.values().map(|p| p.tickets.len()).sum();
        assert_eq!(s.claims.len(), claimed, "claims leaked");
        assert_eq!(s.metrics.invariant_failures.get(), 0);
    }
}
fn bots() -> ErpsConfig {
    ErpsConfig {
        bot_fill: BotFillPolicy {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn invite_everyone(game: &Game) -> usize {
    game.state
        .proposals
        .values()
        .map(|p| p.responses.len())
        .sum()
}

#[test]
fn more_solos_than_one_match_needs_still_get_matched() {
    let (mut game, _) = Game::with_server(ErpsConfig::default(), 50);
    game.solos(200, QueueMode::FiveVsFive);
    game.tick();
    game.check();
    assert_eq!(game.state.proposals.len(), 20);
}
#[test]
fn proposals_never_exceed_the_free_places() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 2);
    game.solos(50, QueueMode::FiveVsFive);
    game.wait(1000);
    assert_eq!(game.state.proposals.len(), 2);
    game.accept_all();
    let launch = game.launches(server).remove(0);
    let first = game.publish(server, &launch);
    game.wait(1000);
    assert_eq!(game.state.proposals.len(), 2);
    game.report(server, first, pb::MatchOutcome::TeamWon, 0, &[])
        .unwrap();
    game.tick();
    assert_eq!(
        game.state.proposals.len(),
        2,
        "the free place is used again"
    );
    game.check();
}
#[test]
fn absent_player_does_not_hold_up_the_queue() {
    let (mut game, _) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(11, QueueMode::FiveVsFive);
    let token = game.state.current_session[&player(0)].clone();
    game.state.unwatch(player(0), &token);
    game.tick();
    assert_eq!(invite_everyone(&game), 10);
    assert!(!game.state.player_proposal.contains_key(&player(0)));
    // Back within the grace period: still queued, with the original waiting time.
    game.wait(20_000);
    let ticket = &game.state.tickets[&game.state.player_party[&player(0)]];
    assert_eq!(ticket.queued_since_ms, START);
    game.state.watch(player(0));
    game.wait(20_000);
    assert!(!game.state.tickets.is_empty());
    game.check();
}
#[test]
fn old_stream_ending_after_a_reconnect_changes_nothing() {
    let (mut game, _) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(1, QueueMode::FiveVsFive);
    let token = game.state.current_session[&player(0)].clone();
    // The same session opens a second stream before the first one is noticed as gone.
    game.state.watch(player(0));
    game.state.unwatch(player(0), &token);
    // A new session replaces the old one, whose stream ends late.
    game.state.open_session(player(0), PlayerProfile::default());
    game.state.watch(player(0));
    game.state.unwatch(player(0), &token);
    game.wait(60_000);
    assert_eq!(game.state.tickets.len(), 1);
}
#[test]
fn players_of_a_lost_server_can_play_again_without_rating_changes() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.start(server);
    game.check();
    game.wait_without_heartbeats(11_000);
    assert!(game
        .received(0)
        .iter()
        .any(|e| matches!(e, pb::client_event::Event::ServerLostMatchId(_))));
    assert_eq!(
        game.state.player_match.len(),
        10,
        "the server may come back"
    );
    game.wait_without_heartbeats(121_000);
    assert!(game.state.player_match.is_empty());
    game.check();
    for number in 0..10 {
        assert_eq!(
            game.state.rating(player(number), QueueMode::FiveVsFive),
            1000
        );
        let party = game.state.player_party[&player(number)];
        assert_eq!(game.state.parties[&party].state, PartyState::Idle);
    }
}
#[test]
fn a_server_that_returns_in_time_keeps_its_match() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    game.wait_without_heartbeats(60_000);
    game.wait(300_000);
    game.check();
    assert_eq!(game.state.player_match.len(), 10);
    assert!(game
        .report(server, match_id, pb::MatchOutcome::TeamWon, 1, &[])
        .unwrap());
    game.check();
    assert_ne!(game.state.rating(player(0), QueueMode::FiveVsFive), 1000);
}
#[test]
fn a_match_its_server_forgot_ends_without_a_result() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.start(server);
    game.state.lose_unreported(server, &BTreeSet::new());
    game.wait_without_heartbeats(1000);
    assert_eq!(game.state.player_match.len(), 10);
    game.wait_without_heartbeats(120_000);
    assert!(game.state.player_match.is_empty());
}
#[test]
fn an_endless_match_is_ended() {
    let (mut game, server) = Game::with_server(
        ErpsConfig {
            maximum_match_seconds: 600,
            ..Default::default()
        },
        5,
    );
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    game.wait(599_000);
    assert_eq!(game.state.player_match.len(), 10);
    game.sent(server);
    game.wait(12_000);
    assert!(game.state.player_match.is_empty());
    assert!(game
        .sent(server)
        .iter()
        .any(|c| c.cancel_match_id == match_id.to_string()));
    game.check();
}
/// The only machine never answers: nobody is punished, and after a minute everybody is back in
/// the queue with the time they had already waited.
#[test]
fn players_are_not_held_longer_than_a_minute_by_a_machine_that_does_not_answer() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let party = *game.state.tickets.keys().next().unwrap();
    let player = game.state.parties[&party].leader;
    let since = game.state.tickets[&party].enqueued_at;
    let (sender, mut events) = tokio::sync::broadcast::channel(64);
    game.state.events.insert(player, sender);
    game.tick();
    assert!(game.state.client_state(player).proposal_deadline_ms > 0);
    while events.try_recv().is_ok() {}
    game.accept_all();
    let mut opening = || {
        let mut told = 0;
        while let Ok(sent) = events.try_recv() {
            if let Some(pb::client_event::Event::State(state)) = &sent.event {
                assert!(!state.proposal_id.is_empty() && state.proposal_deadline_ms == 0);
                told += 1;
            }
        }
        told
    };
    assert_eq!(opening(), 1, "everybody accepted");
    game.wait(21_000);
    assert_eq!(opening(), 1, "another try");
    assert_eq!(game.launches(server).len(), 1);
    game.wait(37_000);
    assert_eq!(game.launches(server).len(), 1);
    assert!(!game.state.proposals.is_empty());
    game.wait(3_000);
    assert!(game.state.proposals.is_empty(), "61 seconds");
    let ticket = &game.state.tickets[&party];
    assert_eq!(ticket.enqueued_at, since);
    assert_eq!(game.state.client_state(player).profile.unwrap().credit, 100);
    game.check();
}
/// Seen once on a fully loaded machine. Trying again and again would never open the match.
#[test]
fn a_machine_that_needs_28_seconds_opens_the_match_at_the_second_try() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    game.wait(20_000);
    game.launches(server);
    game.wait(11_000);
    let second = game.launches(server).remove(0);
    game.wait(28_000);
    let id = game.publish(server, &second);
    assert!(game.state.match_access.contains_key(&id));
    game.check();
}
#[test]
fn a_late_ready_after_giving_up_is_answered_with_a_cancellation() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    let first = game.launches(server).remove(0);
    // The server never answers; every attempt times out and the parties are queued again.
    game.wait(46_000);
    game.check();
    game.sent(server);
    game.control(
        server,
        pb::server_control::Message::LaunchResult(pb::LaunchResult {
            match_id: first.match_id.clone(),
            state: "ready".into(),
            endpoint: "late".into(),
            connection_token: "late".into(),
            reason: String::new(),
        }),
    );
    assert_eq!(game.sent(server)[0].cancel_match_id, first.match_id);
    assert!(game.state.player_match.is_empty());
    game.check();
}
#[test]
fn a_rejecting_server_is_avoided_and_nobody_is_punished() {
    let (mut game, bad) = Game::with_server(ErpsConfig::default(), 1);
    let good = game.server(2, 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    // The fuller server is preferred, which is the bad one here.
    let launch = game.launches(bad).remove(0);
    let reject = |launch: &pb::LaunchMatch| {
        pb::server_control::Message::LaunchResult(pb::LaunchResult {
            match_id: launch.match_id.clone(),
            state: "rejected".into(),
            reason: "no".into(),
            ..Default::default()
        })
    };
    game.control(bad, reject(&launch));
    game.check();
    let retry = game.launches(good).remove(0);
    assert_ne!(retry.match_id, launch.match_id);
    game.publish(good, &retry);
    game.check();
    assert_eq!(game.state.player_match.len(), 10);

    // With only the bad server left, players go back to the queue after a while.
    let (mut game, bad) = Game::with_server(ErpsConfig::default(), 1);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    let launch = game.launches(bad).remove(0);
    game.control(bad, reject(&launch));
    game.wait_without_heartbeats(100);
    assert!(game.launches(bad).is_empty(), "the server gets a rest");
    game.wait(16_000);
    game.check();
    assert_eq!(game.state.credit[&player(0)], 100);
}
#[test]
fn disconnecting_after_everybody_accepted_does_not_break_the_match() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    let token = game.state.current_session[&player(3)].clone();
    game.state.unwatch(player(3), &token);
    game.state.disconnect_deadlines.insert(player(3), START);
    game.tick();
    let launch = game.launches(server).remove(0);
    game.publish(server, &launch);
    game.check();
    assert_eq!(game.state.credit[&player(3)], 100);
    // Coming back shows the way into the running match.
    game.state.open_session(player(3), PlayerProfile::default());
    let (first, _) = game.state.watch(player(3));
    let Some(pb::client_event::Event::Matched(matched)) = &first[0].event else {
        panic!("a returning player must learn about the running match");
    };
    assert_eq!(matched.connection_token, format!("token-{}", player(3)));
    let state = game.state.client_state(player(3));
    assert_eq!(state.current_match.unwrap().endpoint, "game:1");
}
#[test]
fn every_player_only_sees_their_own_token() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, launch) = game.start(server);
    for number in 0..10 {
        let tokens: Vec<_> = game
            .received(number)
            .into_iter()
            .filter_map(|event| match event {
                pb::client_event::Event::Matched(m) => Some(m.connection_token),
                _ => None,
            })
            .collect();
        assert_eq!(tokens, [format!("token-{}", player(number))]);
    }
    // A repeated publish is silent, a changed one reaches everybody.
    game.publish(server, &launch);
    assert!(game.received(0).is_empty());
    let tokens = (0..10).map(|n| (player(n), format!("new-{n}"))).collect();
    game.state
        .publish_match(server, match_id, "game:2".into(), tokens)
        .unwrap();
    assert!(matches!(
        &game.received(4)[..],
        [pb::client_event::Event::Matched(m)]
            if m.connection_token == "new-4" && m.endpoint == "game:2"
    ));
    let missing = (0..9).map(|n| (player(n), "x".into())).collect();
    let error = game
        .state
        .publish_match(server, match_id, "game:3".into(), missing)
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}
#[test]
fn results_with_wins_draws_leavers_and_no_contest() {
    let play = |outcome, winner, leaver_teams: &[usize]| {
        let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
        game.solos(10, QueueMode::FiveVsFive);
        let (match_id, launch) = game.start(server);
        let teams = [0, 1].map(|t: usize| launch.teams[t].player_ids.clone());
        let leavers: Vec<_> = leaver_teams.iter().map(|t| teams[*t][0].as_str()).collect();
        assert!(game
            .report(server, match_id, outcome, winner, &leavers)
            .unwrap());
        assert!(
            !game
                .report(server, match_id, outcome, winner, &leavers)
                .unwrap(),
            "a repeated report must not count twice"
        );
        game.check();
        let ratings = teams.map(|team| team.iter().map(|p| game.rating(p)).collect::<Vec<_>>());
        (ratings, game)
    };
    use pb::MatchOutcome::*;
    assert_eq!(play(TeamWon, 1, &[]).0, [vec![980; 5], vec![1020; 5]]);
    assert_eq!(play(Draw, 0, &[]).0, [vec![1000; 5], vec![1000; 5]]);
    let (ratings, game) = play(NoContest, 0, &[]);
    assert_eq!(ratings, [vec![1000; 5], vec![1000; 5]]);
    assert!(game.state.credit.values().all(|credit| *credit == 100));
    assert!(game.state.completed_games.values().all(|games| *games == 0));
    // Whoever caused the abort loses credit, nobody loses rating or gets a counted match.
    let (ratings, game) = play(NoContest, 0, &[0, 1]);
    assert_eq!(ratings, [vec![1000; 5], vec![1000; 5]]);
    assert_eq!(game.state.credit.values().filter(|c| **c == 90).count(), 2);
    assert_eq!(game.state.credit.values().filter(|c| **c == 100).count(), 8);
    assert!(game.state.completed_games.values().all(|games| *games == 0));
    // The losing team was one short: they lose half, the leaver loses in full plus credit.
    let (ratings, game) = play(TeamWon, 1, &[0]);
    assert_eq!(ratings, [vec![980, 990, 990, 990, 990], vec![1020; 5]]);
    assert_eq!(game.state.credit.values().filter(|c| **c == 90).count(), 1);
    // Leaving never pays, even when the team wins without the leaver.
    let (ratings, _) = play(TeamWon, 0, &[0]);
    assert_eq!(ratings, [vec![980, 1020, 1020, 1020, 1020], vec![980; 5]]);
}
#[test]
fn malformed_reports_change_nothing() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    let other = game.server(2, 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    let (server, launch) = [server, other]
        .into_iter()
        .find_map(|s| Some((s, game.launches(s).into_iter().next()?)))
        .unwrap();
    let wrong = if server == other {
        ServerId::from_uuid(id(900_001))
    } else {
        other
    };
    let match_id = MatchId::from_str(&launch.match_id).unwrap();
    let code = |game: &mut Game, server, match_id, outcome, team, leavers: &[&str]| {
        game.report(server, match_id, outcome, team, leavers)
            .unwrap_err()
            .code()
    };
    use pb::MatchOutcome::*;
    use tonic::Code;
    assert_eq!(
        code(&mut game, server, match_id, TeamWon, 0, &[]),
        Code::FailedPrecondition,
        "nobody has joined yet"
    );
    game.publish(server, &launch);
    let stranger = player(77).to_string();
    for (server, id, outcome, team, leavers, expected) in [
        (wrong, match_id, TeamWon, 0, vec![], Code::PermissionDenied),
        (server, MatchId::new(), TeamWon, 0, vec![], Code::NotFound),
        (server, match_id, TeamWon, 2, vec![], Code::InvalidArgument),
        (
            server,
            match_id,
            Unspecified,
            0,
            vec![],
            Code::InvalidArgument,
        ),
        (
            server,
            match_id,
            TeamWon,
            0,
            vec!["x"],
            Code::InvalidArgument,
        ),
        (
            server,
            match_id,
            TeamWon,
            0,
            vec![stranger.as_str()],
            Code::InvalidArgument,
        ),
    ] {
        assert_eq!(
            code(&mut game, server, id, outcome, team, &leavers),
            expected
        );
    }
    assert_eq!(game.state.player_match.len(), 10);
    assert!(!game.state.has_unsaved() || game.state.unsaved().profiles.is_empty());
    game.check();
}
#[test]
fn bots_fill_the_match_after_the_wait_and_only_mixed_matches_count() {
    for (people, seats, counts) in [(1, [1, 0], false), (4, [2, 2], true), (9, [5, 4], true)] {
        let (mut game, server) = Game::with_server(bots(), 5);
        game.solos(people, QueueMode::FiveVsFive);
        game.wait(59_000);
        assert!(game.state.proposals.is_empty(), "people come first");
        game.wait(1_100);
        game.check();
        game.accept_all();
        let launch = game.launches(server).remove(0);
        let match_id = game.publish(server, &launch);
        let mut sizes = [0, 1].map(|t: usize| launch.teams[t].player_ids.len());
        sizes.sort_by(|a, b| b.cmp(a));
        assert_eq!(sizes, seats);
        for team in &launch.teams {
            assert_eq!(team.player_ids.len() + team.bots.len(), 5);
            assert!(team.bots.iter().all(|bot| bot.level == 1));
        }
        game.report(server, match_id, pb::MatchOutcome::TeamWon, 0, &[])
            .unwrap();
        game.check();
        let change = game.rating(
            &launch.teams[0]
                .player_ids
                .first()
                .cloned()
                .unwrap_or_else(|| launch.teams[1].player_ids[0].clone()),
        ) - 1000;
        let games = game
            .state
            .completed_games
            .get(&(player(0), QueueMode::FiveVsFive))
            .copied()
            .unwrap_or(0);
        if counts {
            // A normal first win is worth 20, one with bots half of that.
            assert_eq!(change, 10);
            assert_eq!(games, 1);
        } else {
            assert_eq!((change, games), (0, 0));
        }
    }
}
#[test]
fn bots_can_come_sooner_while_few_people_are_online() {
    let mut config = bots();
    config.bot_fill.few_online = 4;
    let (mut game, _) = Game::with_server(config.clone(), 5);
    game.solos(3, QueueMode::FiveVsFive);
    game.wait(31_000);
    assert_eq!(invite_everyone(&game), 3);

    let (mut game, _) = Game::with_server(config, 5);
    game.solos(3, QueueMode::FiveVsFive);
    for number in 3..20 {
        game.party(number, 1);
    }
    game.wait(59_000);
    assert!(game.state.proposals.is_empty());
    game.wait(1_100);
    assert_eq!(invite_everyone(&game), 3);
}
#[test]
fn a_party_can_refuse_bots() {
    let (mut game, _) = Game::with_server(bots(), 5);
    game.solos(3, QueueMode::FiveVsFive);
    let party = game.state.player_party[&player(1)];
    game.state.tickets.get_mut(&party).unwrap().no_bots = true;
    game.wait(61_000);
    game.check();
    assert_eq!(invite_everyone(&game), 2);
    assert!(game.state.tickets.contains_key(&party));
}
#[test]
fn a_restart_keeps_ratings_and_running_matches() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, launch) = game.start(server);
    let Changes { opened, .. } = game.state.unsaved();
    assert_eq!(opened.len(), 1);

    let mut next = Game::new(ErpsConfig::default());
    next.state.restore(opened, BTreeMap::new());
    next.check();
    let state = next.state.client_state(player(2));
    assert_eq!(
        state.current_match.unwrap().connection_token,
        format!("token-{}", player(2))
    );
    // The match ended while ERPS was away, so the server registers without listing it.
    let server_again = next.server(1, 5);
    assert_eq!(server_again, server);
    next.state.lose_unreported(server, &BTreeSet::new());
    next.wait(5_000);
    assert!(next
        .report(server, match_id, pb::MatchOutcome::TeamWon, 0, &[])
        .unwrap());
    next.check();
    assert_eq!(next.rating(&launch.teams[0].player_ids[0]), 1020);
    let stored = next.state.unsaved();
    assert_eq!(stored.closed, [match_id]);
    assert_eq!(stored.profiles.len(), 10);
}
/// A result can arrive before anybody reconnected; it must build on the stored ratings.
#[test]
fn a_restart_does_not_reset_players_who_stay_away() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, launch) = game.start(server);
    let stored = |id: &PlayerId| {
        let mut profile = PlayerProfile::default();
        profile.ratings.insert(QueueMode::FiveVsFive, 1500);
        profile.completed_matches.insert(QueueMode::FiveVsFive, 30);
        profile.blocked = vec![Blocked::new(player(77), "")];
        (*id, profile)
    };
    let players = (0..10).map(|n| stored(&player(n))).collect();
    let mut next = Game::new(ErpsConfig::default());
    next.state.restore(game.state.unsaved().opened, players);
    next.server(1, 5);
    next.report(server, match_id, pb::MatchOutcome::TeamWon, 0, &[])
        .unwrap();
    let saved = next.state.unsaved().profiles;
    let winner = &saved[&PlayerId::from_str(&launch.teams[0].player_ids[0]).unwrap()];
    assert_eq!(winner.ratings[&QueueMode::FiveVsFive], 1510);
    assert_eq!(winner.completed_matches[&QueueMode::FiveVsFive], 31);
    assert_eq!(winner.blocked, [Blocked::new(player(77), "")]);
    next.state.saved();
    // Nobody ever comes back: they are forgotten, not kept forever.
    next.wait(901_000);
    assert!(next.state.credit.is_empty() && next.state.blocked.is_empty());
}
#[test]
fn a_no_show_sends_the_others_back_with_their_waiting_time() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    let duo = game.party(0, 2);
    let trio = game.party(2, 3);
    let (other_duo, other_trio) = (game.party(5, 2), game.party(7, 3));
    for party in [duo, trio, other_duo] {
        game.queue(party, QueueMode::FiveVsFive);
    }
    game.wait(40_000);
    game.queue(other_trio, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    game.wait(300_000);
    // Player 3 never locked a hero; player 5 lost the connection meanwhile.
    let token = game.state.current_session[&player(5)].clone();
    game.state.unwatch(player(5), &token);
    let absent = player(3).to_string();
    game.report(server, match_id, pb::MatchOutcome::NoContest, 0, &[&absent])
        .unwrap();
    game.check();
    let state = |game: &Game, party| game.state.parties[&party].state;
    assert_eq!(state(&game, duo), PartyState::Queued);
    assert_eq!(state(&game, other_trio), PartyState::Queued);
    assert_eq!(
        state(&game, trio),
        PartyState::Idle,
        "one of them was missing"
    );
    assert_eq!(state(&game, other_duo), PartyState::Idle, "nobody to ask");
    let waited = |party| {
        let ticket = &game.state.tickets[&party];
        (game.clock.now_ms() - ticket.queued_since_ms) / 1000
    };
    assert_eq!((waited(duo), waited(other_trio)), (40, 0));
    assert_eq!(game.state.credit[&player(3)], 90);
    // They can still leave the queue like anybody else.
    game.state.leave_queue(duo);
    game.check();

    // A crash of the match server is nobody's fault and nobody is queued without asking.
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    game.report(server, match_id, pb::MatchOutcome::NoContest, 0, &[])
        .unwrap();
    assert!(game.state.tickets.is_empty());
    game.check();
}
#[test]
fn block_lists_are_short_private_and_kept() {
    let (mut game, server) = Game::with_server(bots(), 5);
    game.solos(4, QueueMode::FiveVsFive);
    let state = &mut game.state;
    assert!(state.set_blocked(player(0), player(0), Some("")).is_err());
    for other in [1, 2, 2, 3] {
        state
            .set_blocked(player(0), player(other), Some("seen"))
            .unwrap();
    }
    assert!(state.set_blocked(player(0), player(4), Some("")).is_err());
    state.set_blocked(player(0), player(3), None).unwrap();
    state.set_blocked(player(0), player(3), None).unwrap();
    assert_eq!(
        state
            .client_state(player(0))
            .blocked_players
            .iter()
            .map(|entry| (entry.player_id.clone(), entry.label.as_str()))
            .collect::<Vec<_>>(),
        [
            (player(1).to_string(), "seen"),
            (player(2).to_string(), "seen")
        ]
    );
    assert!(state.client_state(player(1)).blocked_players.is_empty());
    assert_eq!(
        state.unsaved().profiles[&player(0)].blocked,
        [
            Blocked::new(player(1), "seen"),
            Blocked::new(player(2), "seen")
        ]
    );
    game.wait(61_000);
    game.accept_all();
    let launch = game.launches(server).remove(0);
    let side = |n: usize| {
        let id = player(n).to_string();
        launch.teams[0].player_ids.contains(&id)
    };
    assert_ne!(side(0), side(1));
    assert_ne!(side(0), side(2));
}
#[test]
fn ids_of_two_processes_differ() {
    let mut first = Game::new(ErpsConfig::default());
    let mut second = Game::new(ErpsConfig::default());
    first.state.id_epoch = START;
    second.state.id_epoch = START + 1;
    assert_ne!(first.state.next_uuid(4), second.state.next_uuid(4));
}
#[test]
fn team_basis_moves_the_whole_team_equally() {
    for (basis, expected) in [
        (RatingBasis::Team, [10, 10, 10, 10, 10]),
        (RatingBasis::Player, [15, 10, 10, 10, 5]),
    ] {
        let own = crate::rating::Side {
            ratings: &[800, 1000, 1000, 1000, 1200],
            completed: &[20; 5],
            bots: &[],
        };
        let other = crate::rating::Side {
            ratings: &[1000; 4],
            completed: &[20; 4],
            bots: &[1000],
        };
        let deltas = crate::rating::team_deltas(own, other, 1.0, basis, Default::default());
        assert_eq!(deltas, expected, "{basis:?}");
    }
}
#[test]
fn idle_players_are_forgotten_but_never_while_playing() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(12, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    for number in 0..12 {
        let token = game.state.current_session[&player(number)].clone();
        game.state.unwatch(player(number), &token);
    }
    game.state.saved();
    game.wait(1_000_000);
    game.check();
    assert_eq!(game.state.player_match.len(), 10);
    assert_eq!(
        game.state.last_seen.len(),
        10,
        "the two queued players are gone"
    );
    game.report(server, match_id, pb::MatchOutcome::TeamWon, 0, &[])
        .unwrap();
    game.wait(20_000);
    assert_eq!(game.state.last_seen.len(), 10, "unsaved ratings are kept");
    game.state.saved();
    game.wait(20_000);
    game.check();
    let s = &game.state;
    assert!(s.last_seen.is_empty() && s.sessions.is_empty() && s.parties.is_empty());
    assert!(s.ratings.is_empty() && s.credit.is_empty() && s.events.is_empty());
}
#[test]
fn credit_violations_fade_with_completed_matches() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    let proposal = *game.state.proposals.keys().next().unwrap();
    game.state.respond(player(0), proposal, false).unwrap();
    assert_eq!(game.state.credit[&player(0)], 98);
    assert_eq!(game.state.recent_credit_violations[&player(0)], 1);
    let party = game.state.player_party[&player(0)];
    game.queue(party, QueueMode::FiveVsFive);
    for _ in 0..3 {
        let (match_id, _) = game.start(server);
        game.report(server, match_id, pb::MatchOutcome::TeamWon, 0, &[])
            .unwrap();
        for party in game.state.parties.keys().copied().collect::<Vec<_>>() {
            game.queue(party, QueueMode::FiveVsFive);
        }
    }
    assert_eq!(game.state.credit[&player(0)], 99);
    assert_eq!(game.state.recent_credit_violations[&player(0)], 0);
}

#[derive(Clone, Debug)]
enum Step {
    Queue(usize, usize),
    QueueAll(usize),
    Cancel(usize),
    Answer(usize, bool),
    AcceptAll,
    Disconnect(usize),
    Reconnect(usize),
    Leave(usize),
    Reject(usize),
    Publish(usize),
    Report(usize, u32, bool),
    Lose(usize),
    Wait(u64),
    WaitSilent(u64),
}
fn step() -> impl Strategy<Value = Step> {
    let number = 0usize..1000;
    prop_oneof![
        8 => (0usize..20, 0usize..3).prop_map(|(p, m)| Step::Queue(p, m)),
        6 => (0usize..3).prop_map(Step::QueueAll),
        2 => (0usize..20).prop_map(Step::Cancel),
        4 => ((0usize..30), prop::bool::weighted(0.5)).prop_map(|(p, a)| Step::Answer(p, a)),
        12 => Just(Step::AcceptAll),
        2 => (0usize..30).prop_map(Step::Disconnect),
        3 => (0usize..30).prop_map(Step::Reconnect),
        1 => (0usize..30).prop_map(Step::Leave),
        2 => number.clone().prop_map(Step::Reject),
        12 => number.clone().prop_map(Step::Publish),
        12 => (number.clone(), 0u32..4, any::<bool>()).prop_map(|(m, o, l)| Step::Report(m, o, l)),
        1 => number.prop_map(Step::Lose),
        12 => prop::sample::select(vec![100u64, 200, 1_000, 6_000]).prop_map(Step::Wait),
        2 => prop::sample::select(vec![20_000u64, 65_000]).prop_map(Step::Wait),
        1 => prop::sample::select(vec![5_000u64, 12_000, 140_000]).prop_map(Step::WaitSilent),
    ]
}
/// Parties of the random test: 20 parties with 30 players, sizes 1, 2, 1, 2, ...
fn seat(party: usize) -> (usize, usize) {
    (party / 2 * 3 + party % 2, 1 + party % 2)
}
/// `PROPTEST_CASES` asks for longer runs.
fn cases(usual: u32) -> proptest::prelude::ProptestConfig {
    let mut config = proptest::prelude::ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = usual;
    }
    config
}
proptest! {
    #![proptest_config(cases(200))]
    /// Any mix of queueing, answering, disconnecting, server trouble and results keeps the
    /// books straight, and once everything calms down nobody is left hanging.
    #[test]
    fn random_histories_keep_the_books_straight(steps in prop::collection::vec(step(), 1..120)) {
        let (mut game, _) = Game::with_server(bots(), 2);
        game.server(2, 2);
        for party in 0..20 {
            let (first, size) = seat(party);
            game.party(first, size);
        }
        let mut seen = BTreeSet::new();
        for step in steps {
            run(&mut game, step, &mut seen);
            game.check();
        }
        game.wait(200_000);
        game.check();
        prop_assert!(game.state.player_proposal.is_empty() || !game.state.tickets.is_empty()
            || game.state.proposals.values().all(|p| p.state == ProposalState::AwaitingAccept
                || p.state == ProposalState::AwaitingPlacement));
        // Give up on what still runs: every trace must disappear.
        game.wait_without_heartbeats(400_000);
        game.check();
        prop_assert!(game.state.launches.is_empty());
        prop_assert!(game.state.match_access.is_empty());
        prop_assert!(game.state.lost_matches.is_empty());
        prop_assert!(game.state.placement_waiting.is_empty());
        prop_assert!(game.state.launch_deadlines.is_empty());
        prop_assert!(game.state.player_match.is_empty());
    }
}
fn run(game: &mut Game, step: Step, seen: &mut BTreeSet<MatchId>) {
    let pick = |ids: Vec<MatchId>, at: usize| (!ids.is_empty()).then(|| ids[at % ids.len()]);
    let pending = |game: &Game| -> Vec<MatchId> {
        let open = |id: &&MatchId| !game.state.match_access.contains_key(id);
        game.state.launches.keys().filter(open).copied().collect()
    };
    let result = |id: MatchId, state: &str| {
        pb::server_control::Message::LaunchResult(pb::LaunchResult {
            match_id: id.to_string(),
            state: state.into(),
            ..Default::default()
        })
    };
    match step {
        Step::Queue(party, mode) => {
            let party = PartyId::from_uuid(id(500_000 + seat(party).0 as u128));
            let mode = [
                QueueMode::FiveVsFive,
                QueueMode::FiveVsFive,
                QueueMode::FreeForAll,
            ][mode];
            let free = game.state.parties.get(&party).is_some_and(|p| {
                p.validate_enqueue(mode).is_ok()
                    && p.members.iter().all(|m| {
                        !game.state.offline.contains(m) && !game.state.player_match.contains_key(m)
                    })
            });
            if free {
                game.queue(party, mode);
            }
        }
        Step::QueueAll(mode) => {
            for party in 0..20 {
                run(game, Step::Queue(party, mode), seen);
            }
        }
        Step::Cancel(party) => {
            game.state
                .leave_queue(PartyId::from_uuid(id(500_000 + seat(party).0 as u128)));
        }
        Step::Answer(number, accept) => {
            if let Some(proposal) = game.state.player_proposal.get(&player(number)).copied() {
                let _ = game.state.respond(player(number), proposal, accept);
            }
        }
        Step::AcceptAll => {
            for (player, proposal) in game.state.player_proposal.clone() {
                let _ = game.state.respond(player, proposal, true);
            }
        }
        Step::Disconnect(number) => {
            if let Some(token) = game.state.current_session.get(&player(number)).cloned() {
                game.state.unwatch(player(number), &token);
            }
        }
        Step::Reconnect(number) => {
            game.state
                .open_session(player(number), PlayerProfile::default());
            game.state.watch(player(number));
        }
        Step::Leave(number) => {
            let _ = game.state.leave_party(player(number));
        }
        Step::Reject(at) => {
            if let Some(match_id) = pick(pending(game), at) {
                let server = game.state.launches[&match_id].0;
                game.control(server, result(match_id, "rejected"));
            }
        }
        Step::Publish(at) => {
            if let Some(match_id) = pick(pending(game), at) {
                let (server, proposal) = game.state.launches[&match_id];
                let players = game.state.proposals[&proposal].responses.keys();
                let tokens = players.map(|p| (*p, p.to_string())).collect();
                let _ = game
                    .state
                    .publish_match(server, match_id, "game".into(), tokens);
            }
        }
        Step::Report(at, outcome, leaver) => {
            let running = game.state.match_access.keys().copied().collect();
            let Some(match_id) = pick(running, at) else {
                return;
            };
            let (server, proposal) = game.state.launches[&match_id];
            let proposal = game.state.proposals[&proposal].clone();
            if proposal.mode == QueueMode::FreeForAll {
                let placements = proposal
                    .responses
                    .keys()
                    .enumerate()
                    .map(|(rank, player)| pb::PlayerPlacement {
                        player_id: player.to_string(),
                        rank: rank as u32 + 1,
                    })
                    .collect();
                game.control(
                    server,
                    pb::server_control::Message::MatchResult(pb::MatchResult {
                        match_id: match_id.to_string(),
                        placements,
                    }),
                );
            } else {
                let someone = proposal.responses.keys().next().unwrap().to_string();
                let leavers: &[&str] = if leaver { &[&someone] } else { &[] };
                let kind = [
                    pb::MatchOutcome::TeamWon,
                    pb::MatchOutcome::TeamWon,
                    pb::MatchOutcome::Draw,
                    pb::MatchOutcome::NoContest,
                ][outcome as usize];
                assert!(game
                    .report(server, match_id, kind, outcome % 2, leavers)
                    .unwrap());
            }
            assert!(seen.insert(match_id), "a match was settled twice");
        }
        Step::Lose(at) => {
            let servers: Vec<_> = game.controls.keys().copied().collect();
            game.state
                .lose_unreported(servers[at % servers.len()], &BTreeSet::new());
        }
        Step::Wait(time) => game.wait(time),
        Step::WaitSilent(time) => game.wait_without_heartbeats(time),
    }
}

/// The random histories are only worth something if matches start, end and fail in them.
#[test]
fn random_histories_reach_every_kind_of_ending() {
    use proptest::{strategy::ValueTree, test_runner::TestRunner};
    let mut runner = TestRunner::deterministic();
    let (mut settled, mut failed, mut rejected, mut timeouts, mut with_bots) = (0, 0, 0, 0, 0);
    for _ in 0..60 {
        let steps = prop::collection::vec(step(), 60..120)
            .new_tree(&mut runner)
            .unwrap()
            .current();
        let (mut game, _) = Game::with_server(bots(), 2);
        for party in 0..20 {
            let (first, size) = seat(party);
            game.party(first, size);
        }
        let mut seen = BTreeSet::new();
        for step in steps {
            run(&mut game, step, &mut seen);
            with_bots += game
                .state
                .proposals
                .values()
                .filter(|p| !p.bots.is_empty())
                .count();
        }
        settled += seen.len();
        failed += game.state.metrics.launch_failures.get();
        rejected += game.state.metrics.ready_rejects.get();
        timeouts += game.state.metrics.ready_timeouts.get();
    }
    println!("settled={settled} failed={failed} rejected={rejected} timeouts={timeouts} bot_steps={with_bots}");
    assert!(settled > 60 && failed > 30 && rejected > 8 && timeouts > 50 && with_bots > 60);
}

/// The bots of a proposal are part of what a restart restores.
#[test]
fn restored_matches_keep_their_bots() {
    let (mut game, server) = Game::with_server(bots(), 5);
    game.solos(3, QueueMode::FiveVsFive);
    game.wait(61_000);
    game.accept_all();
    let launch = game.launches(server).remove(0);
    game.publish(server, &launch);
    let mut next = Game::new(bots());
    next.state
        .restore(game.state.unsaved().opened, BTreeMap::new());
    next.check();
    let proposal = next.state.proposals.values().next().unwrap();
    assert_eq!(proposal.mode, QueueMode::FiveVsFive);
    let all: Vec<Bot> = proposal.bots.iter().flatten().copied().collect();
    assert_eq!(
        all,
        [Bot {
            level: 1,
            rating: 1000
        }; 7]
    );
}

#[test]
fn a_machine_that_works_again_is_forgiven() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 2);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    let launch = game.launches(server).remove(0);
    game.control(
        server,
        pb::server_control::Message::LaunchResult(pb::LaunchResult {
            match_id: launch.match_id,
            state: "rejected".into(),
            ..Default::default()
        }),
    );
    assert_eq!(game.state.registry.servers[&server].failures, 1);
    game.wait(11_000);
    let launch = game.launches(server).remove(0);
    game.publish(server, &launch);
    assert_eq!(game.state.registry.servers[&server].failures, 0);
}
/// A heartbeat that was on its way while the launch went out does not know the new match yet.
#[test]
fn a_heartbeat_that_crosses_a_launch_is_no_failure() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 2);
    game.solos(10, QueueMode::FiveVsFive);
    game.tick();
    game.accept_all();
    let launch = game.launches(server).remove(0);
    let beat = pb::Heartbeat::default();
    game.control(server, pb::server_control::Message::Heartbeat(beat));
    let reject = pb::LaunchResult {
        match_id: launch.match_id,
        state: "rejected".into(),
        ..Default::default()
    };
    game.control(server, pb::server_control::Message::LaunchResult(reject));
    assert!(game.launches(server).is_empty());
    game.wait(11_000);
    assert_eq!(game.launches(server).len(), 1, "it rests only ten seconds");
}
/// The same people playing again and again must not leave anything behind.
#[test]
fn a_thousand_matches_leave_nothing_behind() {
    let (mut game, server) = Game::with_server(bots(), 5);
    game.solos(20, QueueMode::FiveVsFive);
    let mut sizes = Vec::new();
    for round in 0..1_000 {
        game.tick();
        // Every tenth proposal is refused, every tenth launch fails, the others are played.
        if round % 10 == 3 {
            let refused = game.state.player_proposal.iter().next();
            if let Some((player, proposal)) = refused.map(|(a, b)| (*a, *b)) {
                game.state.respond(player, proposal, false).unwrap();
            }
        }
        game.accept_all();
        for (number, launch) in game.launches(server).into_iter().enumerate() {
            if round % 10 == 7 && number == 0 {
                game.control(
                    server,
                    pb::server_control::Message::LaunchResult(pb::LaunchResult {
                        match_id: launch.match_id,
                        state: "rejected".into(),
                        ..Default::default()
                    }),
                );
                game.wait(11_000);
                continue;
            }
            let match_id = game.publish(server, &launch);
            game.report(server, match_id, pb::MatchOutcome::Draw, 0, &[])
                .unwrap();
        }
        game.wait(1_000);
        for number in 0..20 {
            game.received(number);
            // Whoever is idle queues again; the credit rules are not the subject here.
            game.state.credit.insert(player(number), 100);
            game.state.credit_suspended_until.remove(&player(number));
            let party = game.state.player_party[&player(number)];
            let state = game.state.parties[&party].state;
            if matches!(state, PartyState::Idle | PartyState::NotReady) {
                game.queue(party, QueueMode::FiveVsFive);
            }
        }
        // What the service writes to the state file every step.
        game.state.saved();
        game.check();
        let s = &game.state;
        sizes.push(
            s.proposals.len()
                + s.player_proposal.len()
                + s.launches.len()
                + s.launch_of.len()
                + s.launch_attempts.len()
                + s.launch_deadlines.len()
                + s.placement_waiting.len()
                + s.placement_deadlines.len()
                + s.proposal_tickets.len()
                + s.match_access.len()
                + s.lost_matches.len()
                + s.player_match.len()
                + s.tickets.len()
                + s.ticket_entities.len()
                + s.claims.len()
                + s.sessions.len()
                + s.disconnect_deadlines.len()
                + s.registry.servers[&server].instances.len(),
        );
    }
    let played = game.state.completed_match_results.len();
    assert!(played > 500, "only {played} matches were played");
    let most = |part: &[usize]| part.iter().copied().max().unwrap();
    let (early, late) = (most(&sizes[..200]), most(&sizes[800..]));
    assert!(late <= early + 20, "grew from {early} to {late} entries");
}

#[test]
fn deleting_an_account_leaves_queue_and_party_but_waits_for_a_match() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    let party = game.party(50, 3);
    game.queue(party, QueueMode::FiveVsFive);
    // Queued: the others stay together and can queue again without them.
    assert!(game.state.forget(player(50)));
    assert!(!game.state.tickets.contains_key(&party));
    let left = &game.state.parties[&party];
    assert_eq!(left.members.len(), 2);
    assert_eq!(left.state, PartyState::Idle);
    assert!(!game.state.player_party.contains_key(&player(50)));
    assert!(!game.state.player_sessions.contains_key(&player(50)));

    // Found a match or playing: the others depend on them.
    game.solos(2, QueueMode::OneVsOne);
    game.tick();
    assert!(game.state.player_proposal.contains_key(&player(0)));
    assert!(!game.state.forget(player(0)));
    let _ = game.start(server);
    assert!(game.state.player_match.contains_key(&player(0)));
    assert!(!game.state.forget(player(0)));
    assert!(game.state.player_sessions.contains_key(&player(0)));
}

#[test]
fn nobody_is_matched_for_a_machine_without_room() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    let room = |matches| pb::server_control::Message::FreeMatches(pb::FreeMatches { matches });
    game.control(server, room(0));
    game.solos(4, QueueMode::OneVsOne);
    game.tick();
    assert!(game.state.proposals.is_empty(), "they just keep waiting");
    // Room for one of the two matches, and the promise counts before the machine says so.
    game.control(server, room(1));
    game.tick();
    assert_eq!(game.state.proposals.len(), 1);
    game.accept_all();
    assert_eq!(game.launches(server).len(), 1);
    game.tick();
    assert_eq!(game.state.registry.free_matches(server), 0);
    assert_eq!(game.state.tickets.len(), 2);
    // A heartbeat alone changes nothing; the next word of the machine does.
    game.wait(1000);
    assert_eq!(game.state.tickets.len(), 2);
    game.control(server, room(3));
    game.tick();
    game.accept_all();
    assert_eq!(game.launches(server).len(), 1);
    game.check();
}

fn versioned(game: &mut Game, players: std::ops::Range<usize>, version: &str) {
    for number in players {
        let party = game.party(number, 1);
        game.state.set_version(player(number), version.into());
        game.queue(party, QueueMode::OneVsOne);
        game.state.tickets.get_mut(&party).unwrap().version = version.into();
    }
}
#[test]
fn players_only_meet_their_own_game_version() {
    let mut game = Game::new(ErpsConfig::default());
    let (old, new) = (game.server(1, 5), game.server(2, 5));
    game.state.registry.set_version(old, "9:a".into());
    game.state.registry.set_version(new, "10:b".into());
    // One too many of each, who must not be matched with each other.
    versioned(&mut game, 0..3, "9:a");
    versioned(&mut game, 3..6, "10:b");
    game.tick();
    assert_eq!(game.state.proposals.len(), 2);
    game.accept_all();
    for (server, own) in [(old, 0..3), (new, 3..6)] {
        let launch = game.launches(server).remove(0);
        let ids: Vec<_> = own.map(|n| player(n).to_string()).collect();
        let seated = launch.teams.iter().flat_map(|team| &team.player_ids);
        assert!(seated.into_iter().all(|id| ids.contains(id)));
    }
    assert_eq!(game.state.tickets.len(), 2);
    game.check();
}
#[test]
fn an_outdated_game_cannot_queue_and_is_not_left_waiting() {
    let mut game = Game::new(ErpsConfig::default());
    let regions = ["tw".to_owned()];
    let ask = |game: &Game, members: &[PlayerId]| {
        let answer = game
            .state
            .queue_version(members, QueueMode::OneVsOne, &regions);
        answer.map_err(|status| {
            status
                .metadata()
                .get("erps-reason")
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned()
        })
    };
    versioned(&mut game, 0..1, "9:a");
    versioned(&mut game, 1..2, "10:b");
    let party = game.party(2, 1);
    game.queue(party, QueueMode::OneVsOne);
    // Nobody to compare with yet: they may wait for a server.
    assert_eq!(ask(&game, &[player(0)]), Ok("9:a".into()));
    assert_eq!(
        ask(&game, &[player(0), player(1)]),
        Err(PARTY_GAME_VERSION.into())
    );
    assert_eq!(
        ask(&game, &[player(0), player(2)]),
        Err(PARTY_GAME_VERSION.into())
    );
    let server = game.server(1, 5);
    // A server that says nothing takes everybody.
    game.wait(1000);
    assert_eq!(game.state.tickets.len(), 3);
    game.state.registry.set_version(server, "10:b".into());
    assert_eq!(ask(&game, &[player(0)]), Err(GAME_VERSION.into()));
    assert_eq!(ask(&game, &[player(1)]), Ok("10:b".into()));
    assert_eq!(ask(&game, &[player(2)]), Ok(String::new()));
    game.wait(1000);
    let gone = &game.state.player_party[&player(0)];
    assert_eq!(game.state.parties[gone].state, PartyState::Idle);
    assert_eq!(
        game.state.tickets.len(),
        2,
        "only the outdated one left the queue"
    );
    // Updating while queued means queueing again.
    game.state.set_version(player(1), "11:c".into());
    assert_eq!(game.state.tickets.len(), 1);
}
#[test]
fn everyone_is_told_how_their_own_last_match_ended() {
    let last = |game: &Game, number| game.state.client_state(player(number)).last_match;
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    game.party(10, 1);
    let (match_id, launch) = game.start(server);
    assert!((0..=10).all(|number| last(&game, number).is_none()));
    for number in 0..10 {
        game.received(number);
    }
    let leaver = launch.teams[1].player_ids[0].clone();
    game.report(server, match_id, pb::MatchOutcome::TeamWon, 0, &[&leaver])
        .unwrap();
    game.tick();
    game.check();
    let ended = game.clock.now_ms();
    for number in 0..10 {
        let own_team = u32::from(
            !launch.teams[0]
                .player_ids
                .contains(&player(number).to_string()),
        );
        let left = player(number).to_string() == leaver;
        let told = last(&game, number).unwrap();
        assert_eq!(told.match_id, match_id.to_string());
        assert_eq!(told.outcome, pb::MatchOutcome::TeamWon as i32);
        assert_eq!((told.winning_team, told.own_team), (0, own_team));
        assert!(told.ended_ms > 0 && told.ended_ms <= ended as i64);
        assert_eq!((told.left, told.host_lost), (left, false));
        let (rating, credit) = (told.rating_after.unwrap(), told.credit_after.unwrap());
        assert_eq!(
            (told.rating_before, told.credit_before),
            (Some(1000), Some(100))
        );
        assert_eq!(rating > 1000, own_team == 0);
        assert_eq!(credit, if left { 90 } else { 100 });
        let profile = game.state.client_state(player(number)).profile.unwrap();
        assert_eq!(profile.credit, credit);
        // The event makes the client ask for its state: over and with the result at once.
        assert!(!game.received(number).is_empty());
        assert!(game.state.client_state(player(number)).match_id.is_empty());
    }
    assert!(last(&game, 10).is_none(), "somebody who was not there");

    // It is stored with the ratings, so a restart keeps it, for a day.
    let stored = game.state.unsaved().profiles;
    let mut next = Game::new(ErpsConfig::default());
    next.clock.advance(ended - START);
    next.state
        .open_session(player(4), stored[&player(4)].clone());
    assert_eq!(last(&next, 4), last(&game, 4));
    next.clock.advance(crate::profile::LAST_MATCH_MS);
    assert!(last(&next, 4).is_none());

    // The next match replaces it as soon as it opens.
    for number in 0..10 {
        let party = game.state.player_party[&player(number)];
        if !game.state.tickets.contains_key(&party) {
            game.queue(party, QueueMode::FiveVsFive);
        }
    }
    assert!(last(&game, 0).is_some());
    game.start(server);
    assert!((0..10).all(|number| last(&game, number).is_none()));
    assert!(game.state.unsaved().profiles[&player(0)]
        .last_match
        .is_none());
}
#[test]
fn a_match_lost_with_its_server_has_no_result() {
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    // The server is gone: no heartbeat until the match is given up.
    game.wait_without_heartbeats(ErpsConfig::default().lost_match_seconds * 1000 + 60_000);
    game.check();
    let told = game.state.client_state(player(0)).last_match.unwrap();
    assert_eq!(told.match_id, match_id.to_string());
    assert_eq!(told.outcome, pb::MatchOutcome::NoContest as i32);
    assert!(told.host_lost && !told.left);
    assert_eq!(told.rating_before, told.rating_after);
    assert_eq!(told.credit_before, told.credit_after);

    // One its server called off itself is not held against that server.
    let (mut game, server) = Game::with_server(ErpsConfig::default(), 5);
    game.solos(10, QueueMode::FiveVsFive);
    let (match_id, _) = game.start(server);
    game.report(server, match_id, pb::MatchOutcome::NoContest, 0, &[])
        .unwrap();
    let told = game.state.client_state(player(0)).last_match.unwrap();
    assert_eq!(told.outcome, pb::MatchOutcome::NoContest as i32);
    assert!(!told.host_lost);
}
