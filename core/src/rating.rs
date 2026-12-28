use crate::components::QueueMode;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug)]
pub struct RatingPolicy {
    pub established_k: f64,
    pub provisional_k: f64,
    pub provisional_matches: u32,
    pub maximum_delta: i32,
}
impl Default for RatingPolicy {
    fn default() -> Self {
        Self {
            established_k: 20.0,
            provisional_k: 40.0,
            provisional_matches: 10,
            maximum_delta: 40,
        }
    }
}
pub fn expected(a: i32, b: i32) -> f64 {
    1.0 / (1.0 + 10f64.powf((b - a) as f64 / 400.0))
}
pub fn delta(
    current: i32,
    opponent: i32,
    actual: f64,
    completed: u32,
    policy: RatingPolicy,
) -> i32 {
    let k = if completed < policy.provisional_matches {
        policy.provisional_k
    } else {
        policy.established_k
    };
    (k * (actual - expected(current, opponent)))
        .round()
        .clamp(-(policy.maximum_delta as f64), policy.maximum_delta as f64) as i32
}
pub fn one_vs_one(
    a: i32,
    b: i32,
    a_score: f64,
    a_completed: u32,
    b_completed: u32,
    p: RatingPolicy,
) -> (i32, i32) {
    (
        a + delta(a, b, a_score, a_completed, p),
        b + delta(b, a, 1.0 - a_score, b_completed, p),
    )
}
/// Updates teams under the established K factor. Use `team_update_with_completed`
/// when each player's match history is available.
pub fn team_update(winners: &[i32], losers: &[i32], p: RatingPolicy) -> (Vec<i32>, Vec<i32>) {
    let (wa, la) = (mean(winners), mean(losers));
    let update = |ratings: &[i32], opponent: i32, actual: f64| {
        ratings
            .iter()
            .map(|rating| *rating + delta(*rating, opponent, actual, p.provisional_matches, p))
            .collect()
    };
    (update(winners, la, 1.0), update(losers, wa, 0.0))
}

pub fn team_update_with_completed(
    winners: &[i32],
    losers: &[i32],
    winner_completed: &[u32],
    loser_completed: &[u32],
    p: RatingPolicy,
) -> (Vec<i32>, Vec<i32>) {
    assert_eq!(winners.len(), winner_completed.len());
    assert_eq!(losers.len(), loser_completed.len());
    let wa = mean(winners);
    let la = mean(losers);
    (
        winners
            .iter()
            .zip(winner_completed)
            .map(|(rating, completed)| *rating + delta(*rating, la, 1.0, *completed, p))
            .collect(),
        losers
            .iter()
            .zip(loser_completed)
            .map(|(rating, completed)| *rating + delta(*rating, wa, 0.0, *completed, p))
            .collect(),
    )
}
/// Whose rating decides how surprising a team result was for one player.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RatingBasis {
    /// The player's own rating against the other team's average. The strongest player of a
    /// mixed team loses rating even when the team performs as expected, so ratings drift
    /// together over many matches (see `erps-sim ratings`).
    Player,
    /// The player's team average against the other team's average, bots included.
    #[default]
    Team,
}
/// One team of a finished match.
#[derive(Clone, Copy, Debug)]
pub struct Side<'a> {
    pub ratings: &'a [i32],
    pub completed: &'a [u32],
    pub bots: &'a [i32],
}
impl Side<'_> {
    fn mean(&self) -> i32 {
        mean(self.ratings.iter().chain(self.bots))
    }
}
/// Rating changes of `side` for a result of `score` (1 win, 0.5 draw, 0 loss).
pub fn team_deltas(
    side: Side,
    other: Side,
    score: f64,
    basis: RatingBasis,
    p: RatingPolicy,
) -> Vec<i32> {
    deltas(side, other, basis, p)
        .map(|delta| delta(score))
        .collect()
}
/// The rating change of each player of `side`, for a score still to be given.
fn deltas<'a>(
    side: Side<'a>,
    other: Side,
    basis: RatingBasis,
    p: RatingPolicy,
) -> impl Iterator<Item = impl Fn(f64) -> i32 + 'a> + 'a {
    let (own, opponent) = (side.mean(), other.mean());
    side.ratings
        .iter()
        .zip(side.completed)
        .map(move |(rating, completed)| {
            let strength = match basis {
                RatingBasis::Player => *rating,
                RatingBasis::Team => own,
            };
            move |score| delta(strength, opponent, score, *completed, p)
        })
}
/// Rating changes of a two-team match, or `None` when only one side had people: beating bots
/// alone says nothing about a player.
///
/// `winner` is `None` for a draw. A leaver always takes a full loss, their teammates only
/// `leaver_team_loss_scale` of theirs. With any bot in the match all changes are
/// multiplied by `bot_match_scale`.
pub fn two_team_deltas(
    sides: [Side; 2],
    left: [&[bool]; 2],
    winner: Option<usize>,
    leaver_team_loss_scale: f64,
    bot_match_scale: f64,
    basis: RatingBasis,
    p: RatingPolicy,
) -> Option<[Vec<i32>; 2]> {
    if sides.iter().any(|side| side.ratings.is_empty()) {
        return None;
    }
    let with_bots = sides.iter().any(|side| !side.bots.is_empty());
    let weight = if with_bots { bot_match_scale } else { 1.0 };
    Some([0, 1].map(|team| {
        let (own, other) = (sides[team], sides[1 - team]);
        let score = match winner {
            Some(winner) if winner == team => 1.0,
            Some(_) => 0.0,
            None => 0.5,
        };
        let short_handed = left[team].contains(&true);
        deltas(own, other, basis, p)
            .zip(left[team])
            .map(|(delta, left)| {
                let normal = delta(score);
                let change = match (*left, short_handed && normal < 0) {
                    (true, _) => f64::from(delta(0.0)),
                    (false, true) => f64::from(normal) * leaver_team_loss_scale,
                    (false, false) => f64::from(normal),
                };
                (change * weight).round() as i32
            })
            .collect()
    }))
}
pub fn free_for_all(ratings: &[i32], ranks: &[u8], p: RatingPolicy) -> Vec<i32> {
    assert_eq!(ratings.len(), ranks.len());
    ratings
        .iter()
        .enumerate()
        .map(|(i, rating)| {
            let mut sum = 0.0;
            for (j, opponent) in ratings.iter().enumerate() {
                if i == j {
                    continue;
                }
                let actual = if ranks[i] < ranks[j] {
                    1.0
                } else if ranks[i] == ranks[j] {
                    0.5
                } else {
                    0.0
                };
                sum += actual - expected(*rating, *opponent);
            }
            let raw = (p.established_k * sum / ((ratings.len() - 1).max(1) as f64)).round() as i32;
            rating + raw.clamp(-p.maximum_delta, p.maximum_delta)
        })
        .collect()
}
pub fn default_rating(_: QueueMode) -> i32 {
    1000
}
fn mean<'a>(values: impl IntoIterator<Item = &'a i32>) -> i32 {
    let (sum, count) = values.into_iter().fold((0i64, 0i64), |(sum, count), x| {
        (sum + i64::from(*x), count + 1)
    });
    if count == 0 {
        0
    } else {
        (sum / count) as i32
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn equal_1v1_moves_symmetrically() {
        let p = RatingPolicy {
            provisional_matches: 0,
            ..Default::default()
        };
        assert_eq!(one_vs_one(1000, 1000, 1.0, 20, 20, p), (1010, 990));
    }
    #[test]
    fn team_winners_gain_and_losers_drop() {
        let (w, l) = team_update(&[1000; 5], &[1000; 5], Default::default());
        assert!(w.iter().all(|r| *r > 1000));
        assert!(l.iter().all(|r| *r < 1000));
    }
    #[test]
    fn team_provisional_k_uses_each_players_completed_games() {
        let (w, l) = team_update_with_completed(
            &[1000; 5],
            &[1000; 5],
            &[0, 9, 10, 11, 20],
            &[0, 9, 10, 11, 20],
            Default::default(),
        );
        assert_eq!(w, [1020, 1020, 1010, 1010, 1010]);
        assert_eq!(l, [980, 980, 990, 990, 990]);
    }
    #[test]
    fn ffa_ties_are_draws_and_clamped() {
        let p = RatingPolicy {
            maximum_delta: 8,
            ..Default::default()
        };
        let result = free_for_all(&[1000; 8], &[1, 1, 3, 4, 5, 6, 7, 8], p);
        assert_eq!(result[0], result[1]);
        assert!(result.iter().all(|r| (r - 1000).abs() <= 8));
    }
}
