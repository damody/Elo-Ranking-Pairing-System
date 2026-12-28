//! The matching round against an exhaustive reference and against the 5v5 rules.
use erps::{
    components::QueueMode,
    id::*,
    matching::{
        self,
        bot_fill::{self, BotFillPolicy},
        engine, five_v_five, free_for_all, one_v_one, Candidate, MatchPolicy, PartyTicket,
    },
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

/// `(size, rating, search range, waited seconds)`
type Spec = (usize, i32, i32, u64);

fn tickets(specs: &[Spec], mode: QueueMode) -> Vec<PartyTicket> {
    let mut next = 1u128;
    let mut id = || {
        next += 1;
        uuid::Uuid::from_u128(next)
    };
    specs
        .iter()
        .enumerate()
        .map(|(index, &(size, rating, search_delta, wait_seconds))| {
            let ratings = vec![rating; size];
            PartyTicket {
                id: TicketId::from_uuid(id()),
                party: PartyId::from_uuid(id()),
                members: (0..size).map(|_| PlayerId::from_uuid(id())).collect(),
                effective_rating: matching::effective_rating_for_mode(mode, &ratings, 10, 1, 600)
                    .unwrap(),
                ratings: ratings.into(),
                enqueued_at: 10_000 - wait_seconds * 10 + index as u64 % 10,
                revision: 0,
                region: "tw".into(),
                mode,
                search_delta,
                wait_seconds,
                blocked: Vec::new(),
            }
        })
        .collect()
}
fn solos(count: usize, rating: impl Fn(usize) -> i32) -> Vec<Spec> {
    (0..count).map(|i| (1, rating(i), 100, 0)).collect()
}

/// Checks a round's matches against the rules without using the code under test.
fn check(matches: &[Candidate], tickets: &[PartyTicket], mode: QueueMode, policy: MatchPolicy) {
    let by_id: BTreeMap<_, _> = tickets.iter().map(|t| (t.id, t)).collect();
    let mut used = BTreeSet::new();
    for found in matches {
        let group: Vec<_> = found.tickets.iter().map(|id| by_id[id]).collect();
        for ticket in &group {
            assert!(used.insert(ticket.id), "a party is in two matches");
        }
        let seated: BTreeSet<_> = found.teams.iter().flatten().collect();
        let members: BTreeSet<_> = group.iter().flat_map(|t| t.members.iter()).collect();
        assert_eq!(seated, members, "roster differs from the parties");
        let sizes: Vec<_> = found.teams.iter().map(Vec::len).collect();
        assert_eq!(
            sizes,
            match mode {
                QueueMode::OneVsOne => vec![1; 2],
                QueueMode::FiveVsFive => vec![5; 2],
                QueueMode::FreeForAll => vec![1; 8],
            }
        );
        let ratings: Vec<_> = group.iter().map(|t| t.effective_rating).collect();
        let spread = ratings.iter().max().unwrap() - ratings.iter().min().unwrap();
        assert!(spread <= group.iter().map(|t| t.search_delta).min().unwrap());
        if mode != QueueMode::FiveVsFive {
            continue;
        }
        let (mut shape, mut raw, mut bonus) = ([[0; 5]; 2], [0i64; 2], [0i64; 2]);
        for ticket in &group {
            let side = usize::from(!found.teams[0].contains(&ticket.members[0]));
            assert!(
                ticket.members.iter().all(|m| found.teams[side].contains(m)),
                "a party was split"
            );
            let size = ticket.members.len();
            shape[side][size - 1] += 1;
            raw[side] += ticket.ratings.iter().map(|r| i64::from(*r)).sum::<i64>();
            bonus[side] += [0, 5, 10, 20, 30][size - 1] * size as i64;
        }
        if shape[0] != shape[1] {
            let waited = group.iter().map(|t| t.wait_seconds).max().unwrap();
            assert!(waited >= policy.mirror_seconds, "uneven shapes too early");
            let (strong, weak) = if bonus[0] > bonus[1] { (0, 1) } else { (1, 0) };
            assert!(
                raw[weak] - raw[strong] >= bonus[strong] - bonus[weak]
                    || policy.relax_seconds.is_some_and(|after| waited >= after)
            );
        }
    }
}
fn run(specs: &[Spec], mode: QueueMode) -> usize {
    let tickets = tickets(specs, mode);
    let found = engine::round(&tickets, mode, MatchPolicy::default(), usize::MAX);
    check(&found, &tickets, mode, MatchPolicy::default());
    found.len()
}

#[test]
fn equally_rated_solo_crowds_all_get_a_match() {
    for players in [10, 20, 50, 100, 500, 5000] {
        assert_eq!(
            run(&solos(players, |_| 1000), QueueMode::FiveVsFive),
            players / 10,
            "{players} solo players"
        );
    }
    assert_eq!(run(&solos(800, |_| 1000), QueueMode::FreeForAll), 100);
    assert_eq!(run(&solos(501, |_| 1000), QueueMode::OneVsOne), 250);
}
#[test]
fn a_crowd_that_cannot_fill_the_last_seat_ends_quickly() {
    // 3,000 trios can never make a team of five.
    let trios = vec![(3, 1000, 600, 300); 3000];
    assert_eq!(run(&trios, QueueMode::FiveVsFive), 0);
    let mut with_duos = trios;
    with_duos.extend([(2, 1000, 100, 0); 2]);
    assert_eq!(run(&with_duos, QueueMode::FiveVsFive), 1);
}
#[test]
fn outliers_do_not_block_everyone_else() {
    let mut specs = vec![(1, 100, 600, 500); 3];
    specs.extend(solos(40, |i| 1000 + i as i32));
    assert_eq!(run(&specs, QueueMode::FiveVsFive), 4);
}
#[test]
fn the_longest_waiting_player_is_served_first() {
    let mut specs = solos(30, |i| 1000 + (i % 3) as i32);
    specs[17].3 = 30;
    specs[17].2 = 400;
    let tickets = tickets(&specs, QueueMode::FiveVsFive);
    let found = engine::round(&tickets, QueueMode::FiveVsFive, MatchPolicy::default(), 1);
    assert!(found[0].tickets.contains(&tickets[17].id));
}
#[test]
fn a_premade_five_meets_solos_only_after_the_relax_wait() {
    let mut specs = vec![(5, 1000, 600, 179)];
    specs.extend(vec![(1, 1000, 600, 60); 5]);
    let policy = MatchPolicy {
        relax_seconds: Some(180),
        ..Default::default()
    };
    for (waited, expected) in [(179, 0), (180, 1)] {
        specs[0].3 = waited;
        let tickets = tickets(&specs, QueueMode::FiveVsFive);
        let found = engine::round(&tickets, QueueMode::FiveVsFive, policy, 9);
        check(&found, &tickets, QueueMode::FiveVsFive, policy);
        assert_eq!(found.len(), expected, "after {waited} seconds");
    }
}

fn specs(sizes: std::ops::RangeInclusive<usize>, waits: u64) -> impl Strategy<Value = Vec<Spec>> {
    // Few rating values and narrow ranges make most tickets matter for the answer.
    let near = prop::sample::select(vec![900, 960, 1000, 1000, 1040, 1100]);
    let party = (
        prop_oneof![2 => Just(1usize), 3 => sizes].prop_map(|size| size),
        prop_oneof![5 => near, 1 => 300..1700i32],
        prop::sample::select(vec![100, 100, 150, 200, 600]),
        0..=waits,
    );
    prop::collection::vec(party, 1..13)
}
/// The generator must produce plenty of queues with and without a match.
#[test]
fn generated_queues_exercise_both_outcomes() {
    use proptest::{strategy::ValueTree, test_runner::TestRunner};
    let mut runner = TestRunner::deterministic();
    let matched = (0..400)
        .filter(|_| {
            let specs = specs(1..=5, 59).new_tree(&mut runner).unwrap().current();
            run(&specs, QueueMode::FiveVsFive) > 0
        })
        .count();
    assert!(
        (80..320).contains(&matched),
        "{matched} of 400 queues match"
    );
}
/// Lets parties keep each other off their team; pairs index into the queue.
fn block(tickets: &mut [PartyTicket], pairs: &[(usize, usize)]) {
    for (one, other) in pairs {
        let (one, other) = (one % tickets.len(), other % tickets.len());
        if one != other {
            let player = tickets[other].members[0];
            tickets[one].blocked.push(player);
        }
    }
}
fn rivals_on_one_team(teams: &[Vec<PlayerId>], tickets: &[PartyTicket]) -> bool {
    tickets.iter().any(|ticket| {
        ticket.blocked.iter().any(|player| {
            teams
                .iter()
                .any(|team| team.contains(&ticket.members[0]) && team.contains(player))
        })
    })
}
#[test]
fn blocked_players_only_meet_as_opponents() {
    let mut ten = tickets(&solos(10, |_| 1000), QueueMode::FiveVsFive);
    let round =
        |t: &[PartyTicket]| engine::round(t, QueueMode::FiveVsFive, MatchPolicy::default(), 99);
    block(&mut ten, &[(0, 1), (0, 2), (3, 0)]);
    let found = round(&ten);
    assert_eq!(found.len(), 1);
    assert!(!rivals_on_one_team(&found[0].teams, &ten));
    // Three who all avoid each other cannot be spread over two teams.
    let mut three = tickets(&solos(10, |_| 1000), QueueMode::FiveVsFive);
    block(&mut three, &[(0, 1), (1, 2), (2, 0)]);
    assert!(round(&three).is_empty());
    // One more player is enough: one of the three waits.
    let mut eleven = tickets(&solos(11, |_| 1000), QueueMode::FiveVsFive);
    block(&mut eleven, &[(0, 1), (1, 2), (2, 0)]);
    assert_eq!(round(&eleven).len(), 1);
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
    #![proptest_config(cases(1500))]
    /// Blocked players never share a team, and no possible match is missed because of them.
    #[test]
    fn blocks_are_respected_and_miss_nothing(
        specs in specs(1..=5, 120),
        pairs in prop::collection::vec((0usize..12, 0usize..12), 0..8),
    ) {
        let mut tickets = tickets(&specs, QueueMode::FiveVsFive);
        block(&mut tickets, &pairs);
        let found = engine::round(&tickets, QueueMode::FiveVsFive, MatchPolicy::default(), 99);
        check(&found, &tickets, QueueMode::FiveVsFive, MatchPolicy::default());
        for game in &found {
            prop_assert!(!rivals_on_one_team(&game.teams, &tickets));
        }
        let possible = !five_v_five::build(&tickets, 1_000_000).is_empty();
        prop_assert_eq!(possible, !found.is_empty());
        let policy = BotFillPolicy { enabled: true, ..Default::default() };
        for game in bot_fill::fill(&tickets, &policy, 100, usize::MAX) {
            prop_assert!(!rivals_on_one_team(&game.candidate.teams, &tickets));
        }
    }
    /// Whenever the exhaustive builder finds a match, the round finds one too, and all of
    /// the round's matches are legal and disjoint.
    #[test]
    fn five_v_five_round_misses_nothing(specs in specs(1..=5, 59)) {
        let tickets = tickets(&specs, QueueMode::FiveVsFive);
        let found = engine::round(&tickets, QueueMode::FiveVsFive, MatchPolicy::default(), 99);
        check(&found, &tickets, QueueMode::FiveVsFive, MatchPolicy::default());
        let possible = !five_v_five::build(&tickets, 1_000_000).is_empty();
        prop_assert_eq!(possible, !found.is_empty());
    }
    /// The same with parties that waited long enough for uneven shapes.
    #[test]
    fn uneven_five_v_five_round_misses_nothing(specs in specs(1..=5, 120)) {
        let tickets = tickets(&specs, QueueMode::FiveVsFive);
        let found = engine::round(&tickets, QueueMode::FiveVsFive, MatchPolicy::default(), 99);
        check(&found, &tickets, QueueMode::FiveVsFive, MatchPolicy::default());
        let possible = !five_v_five::build(&tickets, 1_000_000).is_empty();
        prop_assert_eq!(possible, !found.is_empty());
    }
    #[test]
    fn free_for_all_round_misses_nothing(specs in specs(1..=4, 59)) {
        let tickets = tickets(&specs, QueueMode::FreeForAll);
        let found = engine::round(&tickets, QueueMode::FreeForAll, MatchPolicy::default(), 99);
        check(&found, &tickets, QueueMode::FreeForAll, MatchPolicy::default());
        let possible = !free_for_all::build(&tickets, 1_000_000).is_empty();
        prop_assert_eq!(possible, !found.is_empty());
    }
    #[test]
    fn duel_round_misses_nothing(specs in specs(1..=1, 59)) {
        let tickets = tickets(&specs, QueueMode::OneVsOne);
        let found = engine::round(&tickets, QueueMode::OneVsOne, MatchPolicy::default(), 99);
        check(&found, &tickets, QueueMode::OneVsOne, MatchPolicy::default());
        // The old builder only looked at rating neighbours, so it is a lower bound.
        prop_assert!(!found.is_empty() || one_v_one::build(&tickets).is_empty());
    }
    #[test]
    fn ticket_order_does_not_matter(specs in specs(1..=5, 120), rotate in 0usize..14) {
        let tickets = tickets(&specs, QueueMode::FiveVsFive);
        let mut shuffled = tickets.clone();
        shuffled.rotate_left(rotate % tickets.len());
        let round = |t: &[PartyTicket]| {
            engine::round(t, QueueMode::FiveVsFive, MatchPolicy::default(), 99)
        };
        prop_assert_eq!(round(&tickets), round(&shuffled));
    }
    /// Bots: everyone who waited long enough plays, no party is split or used twice, teams
    /// have five members and nobody leaves their rating range.
    #[test]
    fn bot_matches_are_complete_and_legal(specs in specs(1..=5, 120)) {
        let tickets = tickets(&specs, QueueMode::FiveVsFive);
        let policy = BotFillPolicy { enabled: true, ..Default::default() };
        let found = bot_fill::fill(&tickets, &policy, 100, usize::MAX);
        let by_id: BTreeMap<_, _> = tickets.iter().map(|t| (t.id, t)).collect();
        let mut used = BTreeSet::new();
        for game in &found {
            let group: Vec<_> = game.candidate.tickets.iter().map(|id| by_id[id]).collect();
            for ticket in &group {
                prop_assert!(used.insert(ticket.id));
                prop_assert!(ticket.wait_seconds >= policy.join_after_seconds);
                prop_assert!(game
                    .candidate
                    .teams
                    .iter()
                    .any(|team| ticket.members.iter().all(|m| team.contains(m))));
            }
            let people: usize = group.iter().map(|t| t.members.len()).sum();
            prop_assert_eq!(game.candidate.teams.iter().map(Vec::len).sum::<usize>(), people);
            for side in 0..2 {
                prop_assert_eq!(game.candidate.teams[side].len() + game.bots[side].len(), 5);
            }
            let ratings: Vec<_> = group.iter().map(|t| t.effective_rating).collect();
            let spread = ratings.iter().max().unwrap() - ratings.iter().min().unwrap();
            prop_assert!(spread <= group.iter().map(|t| t.search_delta).min().unwrap());
        }
        for ticket in &tickets {
            let due = ticket.wait_seconds >= policy.after_seconds;
            prop_assert!(used.contains(&ticket.id) || !due);
        }
    }
}
#[test]
fn bots_are_off_by_default_and_spread_people_over_both_teams() {
    let four = tickets(&[(1, 1000, 600, 60); 4], QueueMode::FiveVsFive);
    assert!(bot_fill::fill(&four, &BotFillPolicy::default(), 1, 9).is_empty());
    let policy = BotFillPolicy {
        enabled: true,
        ..Default::default()
    };
    let game = bot_fill::fill(&four, &policy, 1, 9).remove(0);
    assert_eq!(
        game.candidate
            .teams
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>(),
        [2, 2]
    );
    assert!(game
        .bots
        .iter()
        .flatten()
        .all(|bot| bot.level == 1 && bot.rating == 1000));
    let alone = tickets(&[(1, 1290, 600, 60)], QueueMode::FiveVsFive);
    // One difficulty of unknown strength never moves the teams apart.
    let game = bot_fill::fill(&alone, &policy, 1, 9).remove(0);
    assert!(game
        .bots
        .iter()
        .flatten()
        .all(|bot| bot.level == 1 && bot.rating == 1290));
    let policy = BotFillPolicy {
        level_ratings: vec![800, 1000, 1200],
        ..policy
    };
    let game = bot_fill::fill(&alone, &policy, 1, 9).remove(0);
    assert_eq!(game.bots.iter().map(Vec::len).collect::<Vec<_>>(), [4, 5]);
    assert!(game.bots.iter().flatten().all(|bot| bot.level == 3));
}
