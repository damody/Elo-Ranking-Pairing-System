//! Reproducible simulation of a 5v5 player base.
//!
//! A fixed number of people is online. Each keeps queueing, playing and taking a short break.
//! Matching, bots and ratings are the code the server runs; only the people are made up:
//! everybody has a true skill the matchmaker cannot see, and the better team wins with the
//! probability the Elo formula gives for the difference of the true team averages.
use crate::{
    components::QueueMode,
    config::ErpsConfig,
    id::{PartyId, PlayerId, TicketId},
    matching::{
        bot_fill, bucket::search_delta, effective_rating_for_mode, engine, MatchPolicy,
        PartyTicket, FIVE_V_FIVE_MIRROR_SECONDS,
    },
    rating::{self, RatingPolicy, Side},
};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    sync::Arc,
};

#[derive(Clone, Debug)]
pub struct Scenario {
    pub seed: u64,
    pub online: usize,
    pub hours: f64,
    /// Results before this time are not measured.
    pub warmup_hours: f64,
    pub skill_mean: f64,
    pub skill_spread: f64,
    /// Share of players who always queue in a party of two to five.
    pub premade_share: f64,
    /// Everybody starts at 1000 instead of close to their true skill.
    pub fresh_ratings: bool,
    pub match_minutes: (f64, f64),
    pub break_minutes: f64,
    /// Chance that one player misses or refuses a ready check.
    pub refusal: f64,
    /// Chance that one player accepts but never enters the match. It is called off after a
    /// minute; the others go back to the queue with their waiting time.
    pub no_show: f64,
    /// Share of the way back to 1000 every rating goes per match. For comparison only; the
    /// server has no such rule.
    pub pull: f64,
    /// True strength of every bot; `None` lets them play exactly as the matchmaker assumes.
    pub bot_skill: Option<f64>,
    /// How many others every player keeps off their team.
    pub blocked_players: usize,
    /// Share of the players those are picked from: small when a few are blocked by many.
    pub blocked_from: f64,
    pub config: ErpsConfig,
}
impl Default for Scenario {
    fn default() -> Self {
        Self {
            seed: 1,
            online: 500,
            hours: 12.0,
            warmup_hours: 1.0,
            skill_mean: 1000.0,
            skill_spread: 200.0,
            premade_share: 0.4,
            fresh_ratings: false,
            match_minutes: (20.0, 35.0),
            break_minutes: 3.0,
            refusal: 0.01,
            no_show: 0.0,
            pull: 0.0,
            bot_skill: None,
            blocked_players: 0,
            blocked_from: 1.0,
            config: ErpsConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Quality {
    pub matches: usize,
    pub bot_matches: usize,
    /// Called off because somebody did not show up.
    pub voided: usize,
    /// People per match with bots.
    pub people_in_bot_matches: f64,
    /// Seconds from queueing to a match that is played, per player.
    pub wait_median: u64,
    pub wait_p95: u64,
    pub wait_longest: u64,
    /// Players still in the queue at the end who waited longer than ten minutes.
    pub stuck: usize,
    /// Difference of the team average ratings the matchmaker saw.
    pub rating_gap: f64,
    /// Difference between the best and the worst person of a match, by true skill.
    pub skill_range: f64,
    /// Mean and 95th percentile of the true chance of the better team, minus one half.
    pub win_bias: f64,
    pub win_bias_p95: f64,
    /// How ratings relate to true skill at the end.
    pub correlation: f64,
    pub rating_error: f64,
    /// Standard deviation of all ratings; of true skill it is `skill_spread`.
    pub rating_spread: f64,
    pub games_per_player: f64,
    pub rounds: usize,
    pub slowest_round_us: u64,
}

/// Seconds a match waits for everybody.
const LOADING: u64 = 60;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn normal(&mut self) -> f64 {
        let radius = (-2.0 * (1.0 - self.unit()).ln()).sqrt();
        radius * (std::f64::consts::TAU * self.unit()).cos()
    }
    fn between(&mut self, low: f64, high: f64) -> f64 {
        low + (high - low) * self.unit()
    }
}

struct Player {
    skill: f64,
    rating: i32,
    games: u32,
    blocked: Vec<PlayerId>,
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Waiting {
    group: usize,
    /// Later than `asked` by the time spent in matches that were called off.
    since: u64,
    asked: u64,
    order: u64,
}
struct Playing {
    teams: [Vec<usize>; 2],
    bots: [Vec<i32>; 2],
    groups: Vec<usize>,
}
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum What {
    Queue(usize),
    Return(Waiting),
    End(usize),
}

pub fn run(scenario: &Scenario) -> Quality {
    let mut rng = Rng(scenario.seed);
    let config = &scenario.config;
    let mut players: Vec<Player> = (0..scenario.online)
        .map(|_| {
            let skill = scenario.skill_mean + scenario.skill_spread * rng.normal();
            let rating = if scenario.fresh_ratings {
                1000
            } else {
                (skill + 60.0 * rng.normal()).round() as i32
            };
            Player {
                skill,
                rating,
                games: if scenario.fresh_ratings { 0 } else { 50 },
                blocked: Vec::new(),
            }
        })
        .collect();
    let groups = premades(scenario, &players, &mut rng);
    if scenario.blocked_players > 0 {
        let few = (players.len() as f64 * scenario.blocked_from).ceil() as u64;
        for index in 0..players.len() {
            let mut blocked = std::collections::BTreeSet::new();
            for _ in 0..scenario.blocked_players * 4 {
                let other = (rng.next() % few.max(1)) as usize;
                if other != index && blocked.len() < scenario.blocked_players {
                    blocked.insert(other);
                }
            }
            let id = |other| PlayerId::from_uuid(uuid::Uuid::from_u128(other as u128 + 1));
            players[index].blocked = blocked.into_iter().map(id).collect();
        }
    }
    let warmup = (scenario.warmup_hours * 3600.0) as u64;
    let end = (scenario.hours * 3600.0) as u64;
    let mut agenda = BinaryHeap::new();
    for group in 0..groups.len() {
        // People do not all arrive at once.
        let at = rng.between(0.0, 1800.0) as u64;
        agenda.push(Reverse((at, What::Queue(group))));
    }
    let mut queue: Vec<Waiting> = Vec::new();
    let mut playing: BTreeMap<usize, Playing> = BTreeMap::new();
    let (mut started, mut order) = (0usize, 0u64);
    let (mut waits, mut gaps, mut ranges, mut biases) = (vec![], vec![], vec![], vec![]);
    let mut result = Quality::default();
    let mut people_with_bots = 0;
    let ready_check = 8;

    for now in 0..end {
        while agenda.peek().is_some_and(|Reverse((at, _))| *at <= now) {
            let Some(Reverse((_, what))) = agenda.pop() else {
                break;
            };
            match what {
                What::Queue(group) => {
                    order += 1;
                    queue.push(Waiting {
                        group,
                        since: now,
                        asked: now,
                        order,
                    });
                }
                What::Return(waiting) => queue.push(waiting),
                What::End(id) => {
                    let Some(game) = playing.remove(&id) else {
                        continue;
                    };
                    settle(&game, &mut players, scenario, &mut rng);
                    for group in game.groups {
                        let pause = -(1.0 - rng.unit()).ln() * scenario.break_minutes * 60.0;
                        agenda.push(Reverse((now + 1 + pause as u64, What::Queue(group))));
                    }
                }
            }
        }
        if queue.is_empty() {
            continue;
        }
        let tickets: Vec<PartyTicket> = queue
            .iter()
            .enumerate()
            .filter_map(|(index, waiting)| ticket(index, waiting, &groups, &players, config, now))
            .collect();
        let clock = std::time::Instant::now();
        let mut found: Vec<([Vec<usize>; 2], [Vec<i32>; 2], Vec<usize>, i32)> = Vec::new();
        let team = |ids: &[PlayerId]| -> Vec<usize> {
            ids.iter()
                .map(|id| id.as_uuid().as_u128() as usize - 1)
                .collect()
        };
        let place = |ids: &[TicketId]| -> Vec<usize> {
            ids.iter()
                .map(|id| id.as_uuid().as_u128() as usize - 1)
                .collect()
        };
        let policy = MatchPolicy {
            mirror_seconds: FIVE_V_FIVE_MIRROR_SECONDS,
            relax_seconds: Some(config.five_v_five_relax_seconds).filter(|s| *s > 0),
        };
        for game in engine::round(&tickets, QueueMode::FiveVsFive, policy, usize::MAX) {
            let teams = [team(&game.teams[0]), team(&game.teams[1])];
            found.push((
                teams,
                Default::default(),
                place(&game.tickets),
                game.quality_key.0,
            ));
        }
        if config.bot_fill.enabled {
            let left: Vec<PartyTicket> = tickets
                .iter()
                .filter(|ticket| {
                    let index = ticket.id.as_uuid().as_u128() as usize - 1;
                    ticket.wait_seconds >= config.bot_fill.join_after_seconds
                        && !found.iter().any(|(_, _, used, _)| used.contains(&index))
                })
                .cloned()
                .collect();
            for game in bot_fill::fill(&left, &config.bot_fill, scenario.online, usize::MAX) {
                let teams = &game.candidate.teams;
                let bots = [0, 1].map(|side| game.bots[side].iter().map(|b| b.rating).collect());
                found.push((
                    [team(&teams[0]), team(&teams[1])],
                    bots,
                    place(&game.candidate.tickets),
                    game.candidate.quality_key.0,
                ));
            }
        }
        result.rounds += 1;
        result.slowest_round_us = result
            .slowest_round_us
            .max(clock.elapsed().as_micros() as u64);
        let mut gone = vec![false; queue.len()];
        for (teams, bots, places, gap) in found {
            let refused: Vec<bool> = places
                .iter()
                .map(|place| {
                    let size = groups[queue[*place].group].len() as i32;
                    rng.unit() > (1.0 - scenario.refusal).powi(size)
                })
                .collect();
            if refused.contains(&true) {
                for (place, refused) in places.iter().zip(refused) {
                    if refused {
                        gone[*place] = true;
                        agenda.push(Reverse((now + 60, What::Queue(queue[*place].group))));
                    }
                }
                continue; // The others keep their place in the queue.
            }
            for place in &places {
                gone[*place] = true;
            }
            if scenario.no_show > 0.0 {
                let absent: Vec<bool> = places
                    .iter()
                    .map(|place| {
                        let size = groups[queue[*place].group].len() as i32;
                        rng.unit() > (1.0 - scenario.no_show).powi(size)
                    })
                    .collect();
                if absent.contains(&true) {
                    result.voided += usize::from(now >= warmup);
                    let lost = ready_check + LOADING;
                    for (place, absent) in places.iter().zip(absent) {
                        let mut waiting = queue[*place].clone();
                        waiting.since += lost;
                        agenda.push(Reverse(if absent {
                            (now + lost + 600, What::Queue(waiting.group))
                        } else {
                            (now + lost, What::Return(waiting))
                        }));
                    }
                    continue;
                }
            }
            started += 1;
            let minutes = rng.between(scenario.match_minutes.0, scenario.match_minutes.1);
            let over = now + ready_check + (minutes * 60.0) as u64;
            agenda.push(Reverse((over, What::End(started))));
            if now >= warmup {
                for place in &places {
                    let waiting = &queue[*place];
                    waits.extend(vec![now - waiting.asked; groups[waiting.group].len()]);
                }
                let people = teams[0].len() + teams[1].len();
                let skills = || teams.iter().flatten().map(|p| players[*p].skill);
                result.matches += 1;
                if people < 10 {
                    result.bot_matches += 1;
                    people_with_bots += people;
                }
                gaps.push(f64::from(gap));
                ranges.push(skills().fold(f64::MIN, f64::max) - skills().fold(f64::MAX, f64::min));
                biases.push((chance(&teams, &bots, &players, scenario.bot_skill) - 0.5).abs());
            }
            playing.insert(
                started,
                Playing {
                    groups: places.iter().map(|place| queue[*place].group).collect(),
                    teams,
                    bots,
                },
            );
        }
        let mut index = 0;
        queue.retain(|_| {
            index += 1;
            !gone[index - 1]
        });
    }
    for waiting in &queue {
        if end - waiting.asked > 600 {
            result.stuck += groups[waiting.group].len();
            waits.extend(vec![end - waiting.asked; groups[waiting.group].len()]);
        }
    }
    waits.sort_unstable();
    biases.sort_by(f64::total_cmp);
    let at = |share: f64| {
        waits
            .get(((waits.len().max(1) - 1) as f64 * share) as usize)
            .copied()
    };
    result.wait_median = at(0.5).unwrap_or(0);
    result.wait_p95 = at(0.95).unwrap_or(0);
    result.wait_longest = at(1.0).unwrap_or(0);
    result.people_in_bot_matches = people_with_bots as f64 / result.bot_matches.max(1) as f64;
    result.rating_gap = mean(&gaps);
    result.skill_range = mean(&ranges);
    result.win_bias = mean(&biases);
    let tail = ((biases.len().max(1) - 1) as f64 * 0.95) as usize;
    result.win_bias_p95 = biases.get(tail).copied().unwrap_or(0.0);
    (result.correlation, result.rating_error) = accuracy(&players);
    let ratings: Vec<f64> = players.iter().map(|p| f64::from(p.rating)).collect();
    let centre = mean(&ratings);
    let squares: Vec<f64> = ratings.iter().map(|r| (r - centre).powi(2)).collect();
    result.rating_spread = mean(&squares).sqrt();
    result.games_per_player =
        players.iter().map(|p| f64::from(p.games)).sum::<f64>() / players.len().max(1) as f64;
    result
}

/// Splits everybody into solo players and lasting parties of people with similar skill.
fn premades(scenario: &Scenario, players: &[Player], rng: &mut Rng) -> Vec<Vec<usize>> {
    let mut order: Vec<usize> = (0..players.len()).collect();
    order.sort_by(|a, b| players[*a].skill.total_cmp(&players[*b].skill));
    // Friends are roughly, not exactly, equally good: shuffle within a neighbourhood.
    let reach = (players.len() / 10).max(1);
    for index in 0..order.len() {
        let other = (index + rng.next() as usize % reach).min(order.len() - 1);
        order.swap(index, other);
    }
    let mut groups = Vec::new();
    let mut at = 0;
    while at < order.len() {
        let size = if rng.unit() < scenario.premade_share / 2.4 {
            // Pairs are the most common; about 2.4 players per started party on average.
            [2, 2, 2, 3, 3, 4, 5][rng.next() as usize % 7]
        } else {
            1
        };
        let group = &order[at..(at + size).min(order.len())];
        let ratings = || group.iter().map(|p| players[*p].rating);
        let spread = ratings().max().unwrap_or(0) - ratings().min().unwrap_or(0);
        if spread > scenario.config.max_party_rating_spread / 2 {
            groups.extend(group.iter().map(|player| vec![*player]));
        } else {
            groups.push(group.to_vec());
        }
        at += size;
    }
    groups
}
fn ticket(
    index: usize,
    waiting: &Waiting,
    groups: &[Vec<usize>],
    players: &[Player],
    config: &ErpsConfig,
    now: u64,
) -> Option<PartyTicket> {
    let id = |value: usize| uuid::Uuid::from_u128(value as u128 + 1);
    let members = &groups[waiting.group];
    let ratings: Arc<[i32]> = members.iter().map(|p| players[*p].rating).collect();
    let wait_seconds = now - waiting.since;
    Some(PartyTicket {
        id: TicketId::from_uuid(id(index)),
        party: PartyId::from_uuid(id(waiting.group)),
        members: members
            .iter()
            .map(|p| PlayerId::from_uuid(id(*p)))
            .collect(),
        effective_rating: effective_rating_for_mode(
            QueueMode::FiveVsFive,
            &ratings,
            config.party_size_rating_adjustment,
            config.party_spread_rating_adjustment,
            // Ratings may drift apart later; the simulated friends keep playing together.
            i32::MAX,
        )?,
        ratings,
        enqueued_at: waiting.order,
        revision: 0,
        region: Arc::default(),
        mode: QueueMode::FiveVsFive,
        search_delta: search_delta(
            config.initial_elo_delta,
            config.elo_step,
            config.elo_step_seconds,
            config.maximum_elo_delta,
            0,
            wait_seconds,
        ),
        wait_seconds,
        blocked: members
            .iter()
            .flat_map(|p| players[*p].blocked.iter().copied())
            .collect(),
    })
}
/// True chance of the first team.
fn chance(
    teams: &[Vec<usize>; 2],
    bots: &[Vec<i32>; 2],
    players: &[Player],
    bot_skill: Option<f64>,
) -> f64 {
    let strength = [0, 1].map(|side: usize| {
        let people: f64 = teams[side].iter().map(|p| players[*p].skill).sum();
        (people
            + bots[side]
                .iter()
                .map(|r| bot_skill.unwrap_or(f64::from(*r)))
                .sum::<f64>())
            / 5.0
    });
    1.0 / (1.0 + 10f64.powf((strength[1] - strength[0]) / 400.0))
}
fn settle(game: &Playing, players: &mut [Player], scenario: &Scenario, rng: &mut Rng) {
    let config = &scenario.config;
    let winner =
        usize::from(rng.unit() >= chance(&game.teams, &game.bots, players, scenario.bot_skill));
    let of = |side: usize| -> (Vec<i32>, Vec<u32>) {
        let team = game.teams[side].iter().map(|p| &players[*p]);
        team.map(|p| (p.rating, p.games)).unzip()
    };
    let known = [of(0), of(1)];
    let side = |team: usize| Side {
        ratings: &known[team].0,
        completed: &known[team].1,
        bots: &game.bots[team],
    };
    let policy = RatingPolicy {
        established_k: config.elo_established_k,
        provisional_k: config.elo_provisional_k,
        provisional_matches: config.elo_provisional_matches,
        maximum_delta: config.elo_maximum_match_delta,
    };
    let nobody = [false; 5];
    let changes = rating::two_team_deltas(
        [side(0), side(1)],
        [&nobody[..known[0].0.len()], &nobody[..known[1].0.len()]],
        Some(winner),
        config.leaver_team_loss_scale,
        f64::from(config.bot_fill.rating_percent) / 100.0,
        config.five_v_five_rating_basis,
        policy,
    );
    for (team, changes) in game.teams.iter().zip(changes.into_iter().flatten()) {
        for (player, change) in team.iter().zip(changes) {
            players[*player].rating += change;
            if scenario.pull > 0.0 {
                // Rounded by chance, or small pulls would never happen.
                let back = f64::from(1000 - players[*player].rating) * scenario.pull;
                players[*player].rating += (back + rng.unit()).floor() as i32;
            }
            players[*player].games += 1;
        }
    }
}
fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len().max(1) as f64
}
/// Correlation of rating and skill, and the typical error after removing the common offset.
fn accuracy(players: &[Player]) -> (f64, f64) {
    let ratings: Vec<f64> = players.iter().map(|p| f64::from(p.rating)).collect();
    let skills: Vec<f64> = players.iter().map(|p| p.skill).collect();
    let (rating, skill) = (mean(&ratings), mean(&skills));
    let (mut both, mut own, mut other, mut error) = (0.0, 0.0, 0.0, 0.0);
    for (r, s) in ratings.iter().zip(&skills) {
        let (r, s) = (r - rating, s - skill);
        both += r * s;
        own += r * r;
        other += s * s;
        error += (r - s) * (r - s);
    }
    let scale = (own * other).sqrt();
    (
        if scale > 0.0 { both / scale } else { 0.0 },
        (error / players.len().max(1) as f64).sqrt(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn small(online: usize, bots: bool) -> Scenario {
        let mut scenario = Scenario {
            online,
            hours: 6.0,
            ..Default::default()
        };
        scenario.config.bot_fill.enabled = bots;
        scenario
    }
    #[test]
    fn the_same_seed_gives_the_same_world() {
        let run = |seed| {
            let mut result = run(&Scenario {
                seed,
                ..small(60, true)
            });
            result.slowest_round_us = 0;
            result
        };
        assert_eq!(run(5), run(5));
        assert_ne!(run(5), run(6));
    }
    /// Floors for the quality players see. Tightening is welcome, loosening needs a reason.
    #[test]
    fn quality_does_not_get_worse() {
        let crowd = run(&small(500, false));
        assert!(
            crowd.wait_median <= 60 && crowd.wait_p95 <= 300,
            "{crowd:?}"
        );
        assert!(crowd.win_bias <= 0.08 && crowd.stuck <= 5, "{crowd:?}");
        let few = run(&small(6, true));
        assert!(few.wait_longest <= 61 && few.stuck == 0, "{few:?}");
        assert!(few.bot_matches == few.matches && few.matches > 0, "{few:?}");
    }
    #[test]
    fn people_who_do_not_show_up_cost_the_others_some_time_only() {
        let all_there = run(&small(200, true));
        let some_missing = run(&Scenario {
            no_show: 0.02,
            ..small(200, true)
        });
        assert_eq!(all_there.voided, 0);
        assert!(some_missing.voided > 10, "{some_missing:?}");
        assert!(some_missing.stuck == 0, "{some_missing:?}");
        assert!(some_missing.wait_p95 >= all_there.wait_p95);
        assert!(
            some_missing.wait_p95 < all_there.wait_p95 + 180,
            "{some_missing:?}"
        );
    }
    #[test]
    fn ratings_find_the_true_skill() {
        let result = run(&Scenario {
            fresh_ratings: true,
            hours: 60.0,
            ..small(300, false)
        });
        assert!(result.correlation > 0.75, "{result:?}");
    }
}
