use super::{five_v_five_party_bonus, Candidate, MatchPolicy, PartyTicket};

fn structure(group: &[usize], tickets: &[PartyTicket]) -> [u8; 5] {
    let mut counts = [0; 5];
    for index in group {
        counts[tickets[*index].members.len() - 1] += 1;
    }
    counts
}

fn raw_rating_total(group: &[usize], tickets: &[PartyTicket]) -> i64 {
    group
        .iter()
        .flat_map(|index| tickets[*index].ratings.iter())
        .map(|rating| i64::from(*rating))
        .sum()
}

fn advantage_total(group: &[usize], tickets: &[PartyTicket]) -> i64 {
    group
        .iter()
        .map(|index| {
            let size = tickets[*index].members.len();
            i64::from(five_v_five_party_bonus(size)) * size as i64
        })
        .sum()
}
fn subsets(t: &[PartyTicket], target: usize, budget: usize) -> Vec<Vec<usize>> {
    fn go(
        t: &[PartyTicket],
        at: usize,
        left: usize,
        c: &mut Vec<usize>,
        out: &mut Vec<Vec<usize>>,
        budget: usize,
    ) {
        if out.len() >= budget {
            return;
        }
        if left == 0 {
            out.push(c.clone());
            return;
        }
        for i in at..t.len() {
            let n = t[i].members.len();
            if (1..=5).contains(&n) && n <= left {
                c.push(i);
                go(t, i + 1, left - n, c, out, budget);
                c.pop();
            }
        }
    }
    let mut out = Vec::new();
    go(t, 0, target, &mut Vec::new(), &mut out, budget);
    out
}
/// Whether two parties of this team do not want to play together.
pub(super) fn at_odds(team: &[usize], t: &[PartyTicket]) -> bool {
    let pairs = team.iter().enumerate();
    pairs
        .flat_map(|(at, one)| team[at + 1..].iter().map(move |other| (one, other)))
        .any(|(one, other)| t[*one].avoids(&t[*other]))
}
/// How good teams `a` and `b` (ticket indices, five players each) fit, or `None` when the
/// 5v5 rules forbid the pairing. Every 5v5 match goes through this check.
pub(super) fn quality(
    a: &[usize],
    b: &[usize],
    t: &[PartyTicket],
    policy: &MatchPolicy,
) -> Option<(i32, i32, i32)> {
    let selected = || a.iter().chain(b).map(|index| &t[*index]);
    if at_odds(a, t) || at_odds(b, t) {
        return None;
    }
    let left_structure = structure(a, t);
    let right_structure = structure(b, t);
    if left_structure != right_structure {
        let longest = selected().map(|ticket| ticket.wait_seconds).max()?;
        if longest < policy.mirror_seconds {
            return None;
        }
        let raw_difference = raw_rating_total(a, t) - raw_rating_total(b, t);
        let advantage_difference = advantage_total(a, t) - advantage_total(b, t);
        let uncompensated = advantage_difference > 0 && -raw_difference < advantage_difference
            || advantage_difference < 0 && raw_difference < -advantage_difference;
        if uncompensated && !policy.relax_seconds.is_some_and(|after| longest >= after) {
            return None;
        }
    }
    let minimum = selected().map(|ticket| ticket.effective_rating).min()?;
    let maximum = selected().map(|ticket| ticket.effective_rating).max()?;
    let allowed = selected().map(|ticket| ticket.search_delta).min()?;
    if i64::from(maximum) - i64::from(minimum) > i64::from(allowed) {
        return None;
    }
    let mean = |group: &[usize]| {
        group
            .iter()
            .map(|index| i64::from(t[*index].effective_rating) * t[*index].members.len() as i64)
            .sum::<i64>()
            / 5
    };
    let dispersion = selected()
        .flat_map(|party| {
            party
                .ratings
                .iter()
                .map(|rating| (i64::from(*rating) - i64::from(party.effective_rating)).abs())
        })
        .sum::<i64>()
        .min(i64::from(i32::MAX)) as i32;
    Some((
        (mean(a) - mean(b)).abs().min(i64::from(i32::MAX)) as i32,
        dispersion,
        left_structure
            .iter()
            .zip(right_structure)
            .map(|(left, right)| (i32::from(*left) - i32::from(right)).abs())
            .sum(),
    ))
}
/// The match of two teams given as ticket indices.
pub(super) fn assemble(
    a: &[usize],
    b: &[usize],
    t: &[PartyTicket],
    quality_key: (i32, i32, i32),
) -> Candidate {
    let selected = || a.iter().chain(b).map(|index| &t[*index]);
    let team = |group: &[usize]| {
        let size = group.iter().map(|index| t[*index].members.len()).sum();
        let mut team = Vec::with_capacity(size);
        for index in group {
            team.extend_from_slice(&t[*index].members);
        }
        team
    };
    let mut tickets = Vec::with_capacity(a.len() + b.len());
    tickets.extend(selected().map(|ticket| ticket.id));
    Candidate {
        tickets,
        teams: vec![team(a), team(b)],
        oldest_enqueued_at: selected().map(|t| t.enqueued_at).min().unwrap_or(0),
        quality_key,
        owner_shard: 0,
    }
}

/// Exhaustive reference builder: every legal pairing, up to `budget` groups. It degrades to
/// nothing on large queues (the first `budget` groups share the same tickets), so the
/// authority uses [`super::engine`]; tests use this one to check the engine misses nothing.
pub fn build(t: &[PartyTicket], budget: usize) -> Vec<Candidate> {
    let groups = subsets(t, 5, budget);
    let policy = MatchPolicy::default();
    let mut out = Vec::new();
    for a in &groups {
        for b in &groups {
            if a.iter().any(|i| b.contains(i)) {
                continue;
            }
            out.extend(quality(a, b, t, &policy).map(|quality| assemble(a, b, t, quality)));
            if out.len() >= budget {
                return out;
            }
        }
    }
    out
}
