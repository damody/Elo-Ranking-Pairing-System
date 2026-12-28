//! Completes 5v5 matches with bots when too few people are queueing.
//!
//! Only tickets that waited long enough start such a match, so bots never replace a
//! human match that was possible. Everyone nearby who already waited a little joins in, people
//! are spread over both teams, and bots of a fitting strength take the empty seats.
use super::{Candidate, PartyTicket};
use serde::{Deserialize, Serialize};

const TEAM: usize = 5;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct BotFillPolicy {
    pub enabled: bool,
    /// A party that waited this long starts a match with bots.
    pub after_seconds: u64,
    /// With fewer people online than this, bots step in after `few_online_after_seconds`
    /// instead. 0 turns this off.
    pub few_online: usize,
    pub few_online_after_seconds: u64,
    /// A nearby party joins that match once it waited this long.
    pub join_after_seconds: u64,
    /// How much a match with bots counts for the ratings, in percent of a match without.
    /// Matches with people on one side only never count.
    pub rating_percent: u32,
    /// Rating each bot difficulty plays at: the first entry is level 1. Leave it empty while
    /// that is unknown: every bot then is level 1 and counts as the average person of its
    /// match, so only people decide the rating changes.
    pub level_ratings: Vec<i32>,
}
impl Default for BotFillPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            after_seconds: 60,
            few_online: 0,
            few_online_after_seconds: 30,
            join_after_seconds: 10,
            rating_percent: 50,
            level_ratings: Vec::new(),
        }
    }
}

impl BotFillPolicy {
    /// The wait before bots step in with this many people online.
    pub fn wait_seconds(&self, online: usize) -> u64 {
        if online < self.few_online {
            self.few_online_after_seconds
        } else {
            self.after_seconds
        }
    }
}

/// One bot seat. `level` starts at 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bot {
    pub level: u32,
    pub rating: i32,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BotMatch {
    /// The human part of both teams; a team may be empty.
    pub candidate: Candidate,
    /// Bots per team; each team has five members in total.
    pub bots: Vec<Vec<Bot>>,
}

/// Up to `limit` disjoint matches with bots. `tickets` are the parties left over by the human
/// round that accept bots.
pub fn fill(
    tickets: &[PartyTicket],
    policy: &BotFillPolicy,
    online: usize,
    limit: usize,
) -> Vec<BotMatch> {
    let after_seconds = policy.wait_seconds(online);
    let mut out = Vec::new();
    if !policy.enabled {
        return out;
    }
    let mut waiting: Vec<&PartyTicket> = tickets
        .iter()
        .filter(|ticket| (1..=TEAM).contains(&ticket.members.len()))
        .collect();
    waiting.sort_unstable_by_key(|ticket| (ticket.enqueued_at, ticket.id));
    let mut near = Vec::new();
    while out.len() < limit {
        let Some(first) = waiting
            .iter()
            .position(|ticket| ticket.wait_seconds >= after_seconds)
        else {
            break;
        };
        let group = gather(waiting[first], &waiting, &mut near, policy);
        waiting.retain(|ticket| !group.iter().any(|chosen| chosen.id == ticket.id));
        out.push(assemble(&group, policy));
    }
    out
}

/// The anchor plus the nearest parties that still leave everyone inside their own range.
/// `near` is only memory to work in.
fn gather<'a>(
    anchor: &'a PartyTicket,
    waiting: &[&'a PartyTicket],
    near: &mut Vec<&'a PartyTicket>,
    policy: &BotFillPolicy,
) -> Vec<&'a PartyTicket> {
    let distance = |ticket: &PartyTicket| {
        (i64::from(ticket.effective_rating) - i64::from(anchor.effective_rating)).abs()
    };
    near.clear();
    near.extend(waiting.iter().copied().filter(|ticket| {
        ticket.id != anchor.id && ticket.wait_seconds >= policy.join_after_seconds
    }));
    near.sort_unstable_by_key(|ticket| (distance(ticket), ticket.enqueued_at, ticket.id));
    let mut group = Vec::with_capacity(2 * TEAM);
    group.push(anchor);
    let (mut low, mut high) = (anchor.effective_rating, anchor.effective_rating);
    let mut accepted = anchor.search_delta;
    for ticket in near.iter().copied() {
        if distance(ticket) > i64::from(anchor.search_delta) {
            break;
        }
        let next = (
            low.min(ticket.effective_rating),
            high.max(ticket.effective_rating),
            accepted.min(ticket.search_delta),
        );
        if i64::from(next.1) - i64::from(next.0) > i64::from(next.2) {
            continue;
        }
        group.push(ticket);
        if split(&group).is_some() {
            (low, high, accepted) = next;
        } else {
            group.pop();
        }
        if group.iter().map(|t| t.members.len()).sum::<usize>() == 2 * TEAM {
            break;
        }
    }
    group
}

/// Membership bits of the first team: both teams at most five people, as even as possible in
/// head count and then in rating.
fn split(group: &[&PartyTicket]) -> Option<u16> {
    let people: usize = group.iter().map(|t| t.members.len()).sum();
    let total: i64 = group.iter().map(|t| weight(t)).sum();
    let apart = rivals(group.len(), |at| group[at]);
    (1u16..1 << group.len())
        .step_by(2)
        .filter_map(|chosen| {
            let side = || {
                group
                    .iter()
                    .enumerate()
                    .filter(move |(bit, _)| chosen >> bit & 1 == 1)
                    .map(|(_, ticket)| ticket)
            };
            let first: usize = side().map(|t| t.members.len()).sum();
            let second = people - first;
            if first > TEAM || second > TEAM || apart.iter().any(|pair| together(chosen, *pair)) {
                return None;
            }
            // Compare average ratings, scaled to integers; an empty side counts as equal.
            let sum: i64 = side().map(|t| weight(t)).sum();
            let gap = if second == 0 {
                0
            } else {
                (sum * second as i64 - (total - sum) * first as i64).abs()
            };
            Some((first.abs_diff(second), gap, chosen))
        })
        .min()
        .map(|(_, _, chosen)| chosen)
}
/// Pairs of parties that must not share a team, as membership bits.
pub(super) fn rivals<'t>(count: usize, party: impl Fn(usize) -> &'t PartyTicket) -> Vec<u16> {
    let mut pairs = Vec::new();
    for one in 0..count {
        for other in one + 1..count {
            if party(one).avoids(party(other)) {
                pairs.push(1 << one | 1 << other);
            }
        }
    }
    pairs
}
/// Whether a split puts both parties of a pair on the same side.
pub(super) fn together(chosen: u16, pair: u16) -> bool {
    chosen & pair == pair || chosen & pair == 0
}
fn weight(ticket: &PartyTicket) -> i64 {
    i64::from(ticket.effective_rating) * ticket.members.len() as i64
}

fn assemble(group: &[&PartyTicket], policy: &BotFillPolicy) -> BotMatch {
    let chosen = split(group).unwrap_or(1);
    let mut sides: [Vec<&PartyTicket>; 2] = Default::default();
    for (bit, ticket) in group.iter().enumerate() {
        sides[usize::from(chosen >> bit & 1 == 0)].push(ticket);
    }
    let people = |side: &[&PartyTicket]| side.iter().map(|t| t.members.len()).sum::<usize>();
    let sum = |side: &[&PartyTicket]| side.iter().map(|t| weight(t)).sum::<i64>();
    let everyone = (people(&sides[0]) + people(&sides[1])) as i64;
    let target = (sum(&sides[0]) + sum(&sides[1])) / everyone;
    let bots = sides
        .iter()
        .map(|side| {
            let seats = TEAM - people(side);
            if seats == 0 {
                return Vec::new();
            }
            // The rating the bots need for this team to average the same as everybody.
            let wanted = (target * TEAM as i64 - sum(side)) / seats as i64;
            let (level, rating) = policy
                .level_ratings
                .iter()
                .enumerate()
                .min_by_key(|(_, rating)| (i64::from(**rating) - wanted).abs())
                .map_or((0, target as i32), |(level, rating)| (level, *rating));
            vec![
                Bot {
                    level: level as u32 + 1,
                    rating
                };
                seats
            ]
        })
        .collect::<Vec<Vec<Bot>>>();
    let averages = [0, 1].map(|team: usize| {
        let bots = bots[team].iter().map(|b| i64::from(b.rating)).sum::<i64>();
        (sum(&sides[team]) + bots) / TEAM as i64
    });
    let ratings = || group.iter().map(|t| t.effective_rating);
    BotMatch {
        candidate: Candidate {
            tickets: sides.iter().flatten().map(|t| t.id).collect(),
            teams: sides
                .iter()
                .map(|side| {
                    side.iter()
                        .flat_map(|t| t.members.iter().copied())
                        .collect()
                })
                .collect(),
            oldest_enqueued_at: group.iter().map(|t| t.enqueued_at).min().unwrap_or(0),
            quality_key: (
                (averages[0] - averages[1]).abs().min(i64::from(i32::MAX)) as i32,
                ratings().max().unwrap_or(0) - ratings().min().unwrap_or(0),
                0,
            ),
            owner_shard: 0,
        },
        bots,
    }
}
