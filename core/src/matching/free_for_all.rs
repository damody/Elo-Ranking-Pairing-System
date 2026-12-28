use super::{Candidate, PartyTicket};
/// How well the tickets in `group` (indices, eight players) fit, or `None` when their
/// ratings are further apart than one of them accepts.
pub(super) fn quality(group: &[usize], t: &[PartyTicket]) -> Option<(i32, i32, i32)> {
    let selected = || group.iter().map(|index| &t[*index]);
    let min = selected().map(|ticket| ticket.effective_rating).min()?;
    let max = selected().map(|ticket| ticket.effective_rating).max()?;
    let allowed = selected().map(|ticket| ticket.search_delta).min()?;
    if i64::from(max) - i64::from(min) > i64::from(allowed) {
        return None;
    }
    let mean = selected()
        .map(|ticket| i64::from(ticket.effective_rating) * ticket.members.len() as i64)
        .sum::<i64>()
        / 8;
    let dispersion = selected()
        .map(|ticket| {
            (i64::from(ticket.effective_rating) - mean).unsigned_abs() * ticket.members.len() as u64
        })
        .sum::<u64>()
        .min(i32::MAX as u64) as i32;
    Some((max - min, dispersion, 0))
}
/// Eight single-player teams from the ticket indices in `group`.
pub(super) fn assemble(
    group: &[usize],
    t: &[PartyTicket],
    quality_key: (i32, i32, i32),
) -> Candidate {
    let selected = || group.iter().map(|index| &t[*index]);
    let mut teams = Vec::with_capacity(8);
    teams.extend(selected().flat_map(|ticket| ticket.members.iter().map(|player| vec![*player])));
    Candidate {
        tickets: selected().map(|ticket| ticket.id).collect(),
        teams,
        oldest_enqueued_at: selected().map(|t| t.enqueued_at).min().unwrap_or(0),
        quality_key,
        owner_shard: 0,
    }
}

/// Exhaustive reference builder, for small inputs; see [`super::five_v_five::build`].
pub fn build(t: &[PartyTicket], budget: usize) -> Vec<Candidate> {
    fn go(
        t: &[PartyTicket],
        at: usize,
        left: usize,
        c: &mut Vec<usize>,
        out: &mut Vec<Candidate>,
        budget: usize,
    ) {
        if out.len() >= budget {
            return;
        }
        if left == 0 {
            out.extend(quality(c, t).map(|quality| assemble(c, t, quality)));
            return;
        }
        for i in at..t.len() {
            let n = t[i].members.len();
            if n <= left && n <= 4 {
                c.push(i);
                go(t, i + 1, left - n, c, out, budget);
                c.pop();
            }
        }
    }
    let mut out = Vec::new();
    go(t, 0, 8, &mut Vec::new(), &mut out, budget);
    out
}
