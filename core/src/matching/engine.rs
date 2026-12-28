//! The matching round used by the authority.
//!
//! Tickets are served oldest first. For the ticket being served (the anchor) the round looks
//! for the narrowest rating window around it that holds a full match. Every member must accept
//! the window's width, so the search goes through the distinct accepted widths from narrow to
//! wide and, per width, only needs the few nearest tickets of each party size: a farther one
//! can always be swapped for a nearer unused one of the same size. That keeps the cost per
//! ticket independent of the queue length and never misses a legal same-shape match.
use super::{
    bot_fill::{rivals, together},
    few::Few,
    five_v_five, five_v_five_party_bonus, free_for_all, Candidate, MatchPolicy, PartyTicket,
};
use crate::components::QueueMode;

type Sizes = [u8; 5];
/// Ticket indices of one match; ten solo players are the most.
type Group = Few<usize, 10>;
/// Ticket indices of one team, or of all eight players of a free-for-all.
type Team = Few<usize, 8>;

/// The ways to split five players into parties, as counts per party size.
const TEAM_SHAPES: [Sizes; 7] = [
    [0, 0, 0, 0, 1],
    [1, 0, 0, 1, 0],
    [0, 1, 1, 0, 0],
    [2, 0, 1, 0, 0],
    [1, 2, 0, 0, 0],
    [3, 1, 0, 0, 0],
    [5, 0, 0, 0, 0],
];
/// Pairings tried for one anchor when the two teams have different party sizes.
const UNEVEN_BUDGET: usize = 4096;
/// Parties left out one after another when blocked players rule out every split.
const RIVAL_BUDGET: usize = 64;
/// Extra neighbours per size and side to consider for such pairings.
const UNEVEN_EXTRA: usize = 8;

const FIVE_V_FIVE_SHAPES: [Sizes; TEAM_SHAPES.len()] = {
    let mut shapes = TEAM_SHAPES;
    let mut at = 0;
    while at < shapes.len() {
        let mut size = 0;
        while size < 5 {
            shapes[at][size] *= 2;
            size += 1;
        }
        at += 1;
    }
    shapes
};
/// The ways to split eight players into parties of up to four.
const FREE_FOR_ALL_SHAPES: [Sizes; 15] = {
    let mut shapes = [[0; 5]; 15];
    let mut at = 0;
    let mut fours = 0;
    while fours <= 2 {
        let mut threes = 0;
        while threes <= (8 - fours * 4) / 3 {
            let mut twos = 0;
            while twos <= (8 - fours * 4 - threes * 3) / 2 {
                let ones = 8 - fours * 4 - threes * 3 - twos * 2;
                shapes[at] = [ones, twos, threes, fours, 0];
                at += 1;
                twos += 1;
            }
            threes += 1;
        }
        fours += 1;
    }
    assert!(at == shapes.len());
    shapes
};

/// Party sizes of one mode's full matches.
fn match_shapes(mode: QueueMode) -> &'static [Sizes] {
    match mode {
        QueueMode::OneVsOne => &[[2, 0, 0, 0, 0]],
        QueueMode::FiveVsFive => &FIVE_V_FIVE_SHAPES,
        QueueMode::FreeForAll => &FREE_FOR_ALL_SHAPES,
    }
}

/// Tickets of one party size by rating; taken ones are skipped in near-constant time.
struct SizeClass {
    /// `(rating, ticket index)`, ascending; equal ratings keep the older ticket first.
    items: Vec<(i32, usize)>,
    /// Union-find: nearest free position at or after this one (`items.len()` = none).
    after: Vec<usize>,
    /// Union-find: one past the nearest free position before this one (0 = none).
    before: Vec<usize>,
}
fn find(links: &mut [usize], mut at: usize) -> usize {
    while links[at] != at {
        links[at] = links[links[at]];
        at = links[at];
    }
    at
}
impl SizeClass {
    fn new(mut items: Vec<(i32, usize)>, tickets: &[PartyTicket]) -> Self {
        items.sort_unstable_by_key(|(rating, index)| {
            (*rating, tickets[*index].enqueued_at, tickets[*index].id)
        });
        let links: Vec<usize> = (0..=items.len()).collect();
        Self {
            items,
            after: links.clone(),
            before: links,
        }
    }
    fn take(&mut self, position: usize) {
        self.after[position] = position + 1;
        self.before[position + 1] = position;
    }
    /// Adds the `need` free tickets nearest to `rating` on each side that accept `width`.
    fn nearest(
        &mut self,
        tickets: &[PartyTicket],
        anchor: usize,
        width: i32,
        need: usize,
        left_out: &[usize],
        out: &mut Vec<usize>,
    ) {
        let rating = tickets[anchor].effective_rating;
        let start = self.items.partition_point(|(value, _)| *value < rating);
        let usable = |index: usize| {
            index != anchor && tickets[index].search_delta >= width && !left_out.contains(&index)
        };
        let mut found = 0;
        let mut at = find(&mut self.after, start);
        while found < need && at < self.items.len() {
            let (value, index) = self.items[at];
            if i64::from(value) - i64::from(rating) > i64::from(width) {
                break;
            }
            if usable(index) {
                out.push(index);
                found += 1;
            }
            at = find(&mut self.after, at + 1);
        }
        found = 0;
        let mut end = find(&mut self.before, start);
        while found < need && end > 0 {
            let (value, index) = self.items[end - 1];
            if i64::from(rating) - i64::from(value) > i64::from(width) {
                break;
            }
            if usable(index) {
                out.push(index);
                found += 1;
            }
            end = find(&mut self.before, end - 1);
        }
    }
}

struct Round<'a> {
    tickets: &'a [PartyTicket],
    mode: QueueMode,
    policy: MatchPolicy,
    shapes: &'static [Sizes],
    /// Most tickets of each size any match can use.
    needs: [usize; 5],
    classes: [SizeClass; 5],
    /// Position of each ticket inside its size class.
    positions: Vec<usize>,
    taken: Vec<bool>,
    widths: Vec<i32>,
    /// Whether anybody keeps anybody off their team.
    blocks: bool,
    /// Memory of [`Self::pool`], [`Self::even`] and [`Self::uneven`], kept between anchors.
    spare_pool: Vec<usize>,
    spare_waiting: Vec<usize>,
    spare_lists: Lists,
}
/// A window's tickets per party size.
#[derive(Default)]
struct Lists {
    /// The anchor first, then the nearest.
    by_distance: [Vec<usize>; 5],
    /// Ascending; only filled in once needed.
    by_rating: [Vec<usize>; 5],
}
/// A match that was found. Most are dropped for a better one, so this holds only indices.
#[derive(Clone, Copy)]
struct Plan {
    quality_key: (i32, i32, i32),
    /// A free-for-all has everybody in the first one.
    teams: [Team; 2],
}

/// Up to `limit` disjoint matches among `tickets`, which all queue for the same mode and
/// region. The result does not depend on the order of `tickets`.
pub fn round(
    tickets: &[PartyTicket],
    mode: QueueMode,
    policy: MatchPolicy,
    limit: usize,
) -> Vec<Candidate> {
    let mut order = Vec::with_capacity(tickets.len());
    order.extend(
        (0..tickets.len()).filter(|index| (1..=5).contains(&tickets[*index].members.len())),
    );
    let players: usize = order.iter().map(|i| tickets[*i].members.len()).sum();
    let shapes = match_shapes(mode);
    let full: usize = (1..=5).map(|n| n * usize::from(shapes[0][n - 1])).sum();
    if players < full || limit == 0 {
        return Vec::new();
    }
    let mut round = Round::new(tickets, mode, policy, shapes, &order);
    order.sort_unstable_by_key(|index| (tickets[*index].enqueued_at, tickets[*index].id));
    let mut out = Vec::new();
    for anchor in order {
        if round.taken[anchor] {
            continue;
        }
        let Some(plan) = round.serve(anchor) else {
            continue;
        };
        for index in plan.teams.iter().flat_map(|team| team.iter()) {
            round.take(*index);
        }
        out.push(round.candidate(&plan));
        if out.len() == limit {
            break;
        }
    }
    out
}

impl<'a> Round<'a> {
    fn new(
        tickets: &'a [PartyTicket],
        mode: QueueMode,
        policy: MatchPolicy,
        shapes: &'static [Sizes],
        usable: &[usize],
    ) -> Self {
        let mut counts = [0; 5];
        for index in usable {
            counts[tickets[*index].members.len() - 1] += 1;
        }
        let mut items = counts.map(Vec::with_capacity);
        for index in usable {
            let ticket = &tickets[*index];
            items[ticket.members.len() - 1].push((ticket.effective_rating, *index));
        }
        let classes = items.map(|items| SizeClass::new(items, tickets));
        let mut positions = vec![0; tickets.len()];
        for class in &classes {
            for (position, (_, index)) in class.items.iter().enumerate() {
                positions[*index] = position;
            }
        }
        let mut widths: Vec<i32> = usable.iter().map(|i| tickets[*i].search_delta).collect();
        widths.sort_unstable();
        widths.dedup();
        Self {
            needs: std::array::from_fn(|size| {
                shapes
                    .iter()
                    .map(|s| usize::from(s[size]))
                    .max()
                    .unwrap_or(0)
            }),
            tickets,
            mode,
            policy,
            shapes,
            classes,
            positions,
            taken: vec![false; tickets.len()],
            blocks: usable
                .iter()
                .any(|index| !tickets[*index].blocked.is_empty()),
            widths,
            spare_pool: Vec::new(),
            spare_waiting: Vec::new(),
            spare_lists: Lists::default(),
        }
    }
    fn size(&self, index: usize) -> usize {
        self.tickets[index].members.len() - 1
    }
    fn rating(&self, index: usize) -> i64 {
        i64::from(self.tickets[index].effective_rating)
    }
    fn take(&mut self, index: usize) {
        self.taken[index] = true;
        let size = self.size(index);
        self.classes[size].take(self.positions[index]);
    }
    /// The match for this anchor, if one exists right now.
    fn serve(&mut self, anchor: usize) -> Option<Plan> {
        let accepted = self.tickets[anchor].search_delta;
        let levels = self.widths.partition_point(|width| *width <= accepted);
        for level in 0..levels {
            let mut budget = RIVAL_BUDGET;
            let width = self.widths[level];
            if let Some(found) = self.even_apart(anchor, width, &mut Vec::new(), &mut budget) {
                return Some(found);
            }
        }
        let waited = self.tickets[anchor].wait_seconds;
        if self.mode == QueueMode::FiveVsFive && waited >= self.policy.mirror_seconds {
            let mut budget = UNEVEN_BUDGET;
            for level in 0..levels {
                let width = self.widths[level];
                let pool = self.pool(anchor, width, UNEVEN_EXTRA, &[]);
                let mut lists = std::mem::take(&mut self.spare_lists);
                let found = self.uneven(anchor, &pool, width, &mut lists, &mut budget);
                self.spare_lists = lists;
                self.spare_pool = pool;
                if found.is_some() {
                    return found;
                }
            }
        }
        None
    }
    /// [`Self::even`], leaving out parties while blocked players rule out every split of what
    /// it found. A legal match has to do without one of the parties at odds in that group.
    fn even_apart(
        &mut self,
        anchor: usize,
        width: i32,
        left_out: &mut Vec<usize>,
        budget: &mut usize,
    ) -> Option<Plan> {
        let pool = self.pool(anchor, width, 0, left_out);
        let even = self.even(anchor, &pool);
        self.spare_pool = pool;
        let group = match even {
            Even::Found(plan) => return Some(plan),
            Even::Rivals(group) => group,
            Even::Nothing => return None,
        };
        let mut at_odds: Few<(usize, usize), 10> = group
            .iter()
            .filter(|index| **index != anchor)
            .map(|one| {
                let rivals = |other: &&usize| self.tickets[*one].avoids(&self.tickets[**other]);
                (group.iter().filter(rivals).count(), *one)
            })
            .filter(|(rivals, _)| *rivals > 0)
            .collect();
        // Whoever is at odds with most of the others goes first.
        at_odds.sort_by_key(|(rivals, index)| {
            let ticket = &self.tickets[*index];
            (
                std::cmp::Reverse(*rivals),
                std::cmp::Reverse(ticket.enqueued_at),
                ticket.id,
            )
        });
        for &(_, index) in at_odds.iter() {
            if *budget == 0 {
                return None;
            }
            *budget -= 1;
            left_out.push(index);
            let found = self.even_apart(anchor, width, left_out, budget);
            left_out.pop();
            if found.is_some() {
                return found;
            }
        }
        None
    }
    /// The anchor and its nearest usable neighbours at this width, by rating. Whoever is done
    /// with the list hands it back as `spare_pool`.
    fn pool(&mut self, anchor: usize, width: i32, extra: usize, left_out: &[usize]) -> Vec<usize> {
        let mut pool = std::mem::take(&mut self.spare_pool);
        pool.clear();
        pool.push(anchor);
        for size in 0..5 {
            let need = self.needs[size];
            if need > 0 {
                self.classes[size].nearest(
                    self.tickets,
                    anchor,
                    width,
                    need + extra,
                    left_out,
                    &mut pool,
                );
            }
        }
        pool.sort_unstable_by_key(|index| {
            let ticket = &self.tickets[*index];
            (ticket.effective_rating, ticket.enqueued_at, ticket.id)
        });
        pool
    }
    /// Narrowest window of `pool` around the anchor holding a match whose teams have equal
    /// party sizes. The pool already respects the width in question.
    fn even(&mut self, anchor: usize, pool: &[usize]) -> Even {
        let Some(middle) = pool.iter().position(|index| *index == anchor) else {
            return Even::Nothing;
        };
        let widths = pool.iter().map(|i| self.tickets[*i].search_delta);
        let width = i64::from(widths.min().unwrap_or(0));
        let anchor_size = self.size(anchor);
        let fits = |shape: &Sizes, counts: &Sizes| {
            shape[anchor_size] > 0 && shape.iter().zip(counts).all(|(need, have)| need <= have)
        };
        let mut best: Option<(i64, usize, usize)> = None;
        let mut below = [0u8; 5];
        for low in (0..=middle).rev() {
            below[self.size(pool[low])] += 1;
            let floor = self.rating(pool[low]);
            let limit = best.map_or(width + 1, |(spread, _, _)| spread);
            let mut counts = below;
            for high in middle..pool.len() {
                if high > middle {
                    counts[self.size(pool[high])] += 1;
                }
                let spread = self.rating(pool[high]) - floor;
                if spread >= limit {
                    break;
                }
                if self.shapes.iter().any(|shape| fits(shape, &counts)) {
                    best = Some((spread, low, high));
                    break;
                }
            }
        }
        let Some((_, low, high)) = best else {
            return Even::Nothing;
        };
        let window = &pool[low..=high];
        let mut counts = [0u8; 5];
        for index in window {
            counts[self.size(*index)] += 1;
        }
        let mut waiting = std::mem::take(&mut self.spare_waiting);
        waiting.clear();
        waiting.extend_from_slice(window);
        waiting.sort_unstable_by_key(|index| {
            let ticket = &self.tickets[*index];
            (*index != anchor, ticket.enqueued_at, ticket.id)
        });
        let mut found: Option<Plan> = None;
        let mut failed = Group::default();
        for shape in self.shapes.iter().filter(|shape| fits(shape, &counts)) {
            let group = self.oldest(&waiting, shape);
            match self.plan(&group, shape) {
                Some(plan)
                    if found
                        .as_ref()
                        .is_none_or(|best| plan.quality_key < best.quality_key) =>
                {
                    found = Some(plan);
                }
                Some(_) => {}
                None => failed = group,
            }
        }
        self.spare_waiting = waiting;
        match found {
            Some(plan) => Even::Found(plan),
            None if self.blocks => Even::Rivals(failed),
            None => Even::Nothing,
        }
    }
    /// `shape` filled with the first tickets of `waiting`: the anchor, then the longest waiting.
    fn oldest(&self, waiting: &[usize], shape: &Sizes) -> Group {
        let mut left = *shape;
        let chosen = waiting.iter().copied().filter(|index| {
            let free = &mut left[self.size(*index)];
            let chosen = *free > 0;
            *free -= u8::from(chosen);
            chosen
        });
        chosen.collect()
    }
    /// The best teams for a group, or `None` when the rules of the mode forbid the match.
    fn plan(&self, group: &[usize], shape: &Sizes) -> Option<Plan> {
        let (quality_key, teams) = match self.mode {
            QueueMode::OneVsOne => {
                let gap = self.tickets[group[0]].effective_rating
                    - self.tickets[group[1]].effective_rating;
                let teams = [group[0], group[1]].map(|index| [index].into_iter().collect());
                ((gap.abs(), 0, 0), teams)
            }
            QueueMode::FreeForAll => {
                let everybody = group.iter().copied().collect();
                let quality_key = free_for_all::quality(group, self.tickets)?;
                (quality_key, [everybody, Team::default()])
            }
            QueueMode::FiveVsFive => {
                let teams = self.fairest_split(group, &shape.map(|n| n / 2))?;
                let [a, b] = &teams;
                let quality_key = five_v_five::quality(a, b, self.tickets, &self.policy)?;
                (quality_key, teams)
            }
        };
        Some(Plan { quality_key, teams })
    }
    fn candidate(&self, plan: &Plan) -> Candidate {
        let [a, b] = &plan.teams;
        match self.mode {
            QueueMode::FreeForAll => free_for_all::assemble(a, self.tickets, plan.quality_key),
            QueueMode::OneVsOne | QueueMode::FiveVsFive => {
                five_v_five::assemble(a, b, self.tickets, plan.quality_key)
            }
        }
    }
    /// Splits a group into two teams of the given party sizes with the closest totals.
    /// At most 126 splits exist (ten solo players).
    fn fairest_split(&self, group: &[usize], team: &Sizes) -> Option<[Team; 2]> {
        let weight = |i: usize| self.rating(i) * self.tickets[i].members.len() as i64;
        let total: i64 = group.iter().map(|i| weight(*i)).sum();
        let weights: Few<(usize, i64), 10> =
            group.iter().map(|i| (self.size(*i), weight(*i))).collect();
        let apart = if self.blocks {
            rivals(group.len(), |at| &self.tickets[group[at]])
        } else {
            Vec::new()
        };
        let mut best = (i64::MAX, 0u16);
        // The first ticket always goes to the first team; swapping teams changes nothing.
        'subsets: for chosen in (1u16..1 << group.len()).step_by(2) {
            if chosen.count_ones() as usize * 2 != group.len()
                || apart.iter().any(|pair| together(chosen, *pair))
            {
                continue;
            }
            let mut left = *team;
            let mut sum = 0;
            for (bit, (size, weight)) in weights.iter().enumerate() {
                if chosen >> bit & 1 == 1 {
                    if left[*size] == 0 {
                        continue 'subsets;
                    }
                    left[*size] -= 1;
                    sum += weight;
                }
            }
            best = best.min(((2 * sum - total).abs(), chosen));
        }
        if best.1 == 0 {
            return None;
        }
        let mut teams = [Team::default(); 2];
        for (bit, index) in group.iter().enumerate() {
            teams[usize::from(best.1 >> bit & 1 == 0)].push(*index);
        }
        Some(teams)
    }
    /// The most balanced match around the anchor whose teams differ in party sizes.
    fn uneven(
        &self,
        anchor: usize,
        pool: &[usize],
        width: i32,
        lists: &mut Lists,
        budget: &mut usize,
    ) -> Option<Plan> {
        let Lists {
            by_distance: by_size,
            by_rating,
        } = lists;
        let middle = pool.iter().position(|index| *index == anchor)?;
        let waited = self.tickets[anchor].wait_seconds;
        let relaxed = self
            .policy
            .relax_seconds
            .is_some_and(|after| waited >= after);
        let mut search = Uneven {
            round: self,
            relaxed,
            best: None,
            teams: Default::default(),
        };
        let mut last_high = usize::MAX;
        let mut rival_budget = RIVAL_BUDGET;
        for low in 0..=middle {
            let reach = self.rating(pool[low]) + i64::from(width);
            if reach < self.rating(anchor) {
                continue;
            }
            let high = pool.partition_point(|index| self.rating(*index) <= reach);
            if high == last_high {
                continue; // a subset of the previous window
            }
            last_high = high;
            for list in by_size.iter_mut().chain(by_rating.iter_mut()) {
                list.clear();
            }
            for index in &pool[low..high] {
                by_size[self.size(*index)].push(*index);
            }
            for list in by_size.iter_mut() {
                list.sort_unstable_by_key(|index| {
                    let ticket = &self.tickets[*index];
                    let distance = (self.rating(*index) - self.rating(anchor)).abs();
                    (*index != anchor, distance, ticket.enqueued_at, ticket.id)
                });
            }
            for (at, first) in TEAM_SHAPES.iter().enumerate() {
                for second in &TEAM_SHAPES[at + 1..] {
                    let need: Sizes = std::array::from_fn(|size| first[size] + second[size]);
                    let enough = by_size
                        .iter()
                        .zip(need)
                        .all(|(list, need)| list.len() >= usize::from(need));
                    if need[self.size(anchor)] == 0 || !enough {
                        continue;
                    }
                    // Nobody is missing from a list once it is filled.
                    if by_rating.iter().all(Vec::is_empty) {
                        for (sorted, list) in by_rating.iter_mut().zip(by_size.iter()) {
                            sorted.extend_from_slice(list);
                            sorted.sort_unstable_by_key(|index| {
                                let ticket = &self.tickets[*index];
                                (
                                    ticket.effective_rating,
                                    *index != anchor,
                                    ticket.enqueued_at,
                                    ticket.id,
                                )
                            });
                        }
                    }
                    search.extremes(anchor, by_rating, [*first, *second], &mut rival_budget);
                    let lists: [&[usize]; 5] = std::array::from_fn(|size| {
                        let list = &by_size[size];
                        &list[..list.len().min(usize::from(need[size]) + 2)]
                    });
                    search.fill(anchor, &lists, [*first, *second], 0, 0, budget);
                }
            }
        }
        let (_, teams) = search.best?;
        let quality_key = five_v_five::quality(&teams[0], &teams[1], self.tickets, &self.policy)?;
        Some(Plan { quality_key, teams })
    }
}

enum Even {
    Found(Plan),
    /// Enough people, but blocked players rule out every split of this group.
    Rivals(Group),
    Nothing,
}

struct Uneven<'r, 'a> {
    round: &'r Round<'a>,
    relaxed: bool,
    best: Option<(i64, [Team; 2])>,
    teams: [Team; 2],
}
impl Uneven<'_, '_> {
    /// Tries the lowest rated tickets for the team with more premades against the highest
    /// rated for the other: if even that does not make up for the premades, nothing here does.
    /// `by_size` is sorted by rating.
    fn extremes(
        &mut self,
        anchor: usize,
        by_size: &[Vec<usize>; 5],
        shapes: [Sizes; 2],
        budget: &mut usize,
    ) {
        let advantage = |shape: &Sizes| -> i32 {
            (1..=5)
                .map(|size| {
                    five_v_five_party_bonus(size) * size as i32 * i32::from(shape[size - 1])
                })
                .sum()
        };
        let strong = usize::from(advantage(&shapes[1]) > advantage(&shapes[0]));
        for home in 0..2 {
            if shapes[home][self.round.size(anchor)] > 0 {
                let left_out = &mut [Vec::new(), Vec::new()];
                self.extreme((anchor, home), strong, by_size, shapes, left_out, budget);
            }
        }
        self.teams = Default::default();
    }
    /// One such pairing without the tickets left out of each team. While blocked players
    /// share a team, one of them has to go, so it tries again without the one and the other.
    fn extreme(
        &mut self,
        (anchor, home): (usize, usize),
        strong: usize,
        by_size: &[Vec<usize>; 5],
        shapes: [Sizes; 2],
        left_out: &mut [Vec<usize>; 2],
        budget: &mut usize,
    ) {
        let mut teams = [Team::default(); 2];
        teams[home].push(anchor);
        for (size, list) in by_size.iter().enumerate() {
            let mut open = [usize::from(shapes[0][size]), usize::from(shapes[1][size])];
            if size == self.round.size(anchor) {
                open[home] -= 1;
            }
            let free = |team: usize, other: &[usize], index: usize| {
                index != anchor && !other.contains(&index) && !left_out[team].contains(&index)
            };
            let weak = 1 - strong;
            let lowest = list.iter().copied();
            let lowest: Few<usize, 5> = lowest
                .filter(|index| free(strong, &[], *index))
                .take(open[strong])
                .collect();
            let highest = list.iter().rev().copied();
            let highest: Few<usize, 5> = highest
                .filter(|index| free(weak, &lowest, *index))
                .take(open[weak])
                .collect();
            if lowest.len() < open[strong] || highest.len() < open[weak] {
                return;
            }
            teams[strong].extend(lowest.iter().copied());
            teams[weak].extend(highest.iter().rev().copied());
        }
        let tickets = self.round.tickets;
        let at_odds = (0..if self.round.blocks { 2 } else { 0 }).find_map(|team| {
            let group: &[usize] = &teams[team];
            group.iter().enumerate().find_map(|(at, one)| {
                let avoided = |other: &&usize| tickets[*one].avoids(&tickets[**other]);
                let other = group[at + 1..].iter().find(avoided)?;
                Some((team, [*one, *other]))
            })
        });
        let Some((team, pair)) = at_odds else {
            self.teams = teams;
            return self.score();
        };
        for index in pair {
            if index == anchor || *budget == 0 {
                continue;
            }
            *budget -= 1;
            left_out[team].push(index);
            self.extreme((anchor, home), strong, by_size, shapes, left_out, budget);
            left_out[team].pop();
        }
    }
    /// Assigns the tickets of each size list to the first team, the second team or neither.
    fn fill(
        &mut self,
        anchor: usize,
        lists: &[&[usize]; 5],
        open: [Sizes; 2],
        size: usize,
        at: usize,
        budget: &mut usize,
    ) {
        if *budget == 0 {
            return;
        }
        if size == 5 {
            *budget -= 1;
            self.score();
            return;
        }
        let missing = usize::from(open[0][size] + open[1][size]);
        if missing == 0 {
            return self.fill(anchor, lists, open, size + 1, 0, budget);
        }
        if lists[size].len() - at < missing {
            return;
        }
        let index = lists[size][at];
        for team in 0..2 {
            if open[team][size] > 0 {
                let mut next = open;
                next[team][size] -= 1;
                self.teams[team].push(index);
                self.fill(anchor, lists, next, size, at + 1, budget);
                self.teams[team].pop();
            }
        }
        if index != anchor {
            self.fill(anchor, lists, open, size, at + 1, budget);
        }
    }
    fn score(&mut self) {
        let tickets = self.round.tickets;
        if self.round.blocks
            && self
                .teams
                .iter()
                .any(|team| five_v_five::at_odds(team, tickets))
        {
            return;
        }
        let raw = |team: &[usize]| -> i64 {
            team.iter()
                .flat_map(|index| tickets[*index].ratings.iter())
                .map(|rating| i64::from(*rating))
                .sum()
        };
        let advantage = |team: &[usize]| -> i64 {
            team.iter()
                .map(|index| {
                    let size = tickets[*index].members.len();
                    i64::from(five_v_five_party_bonus(size)) * size as i64
                })
                .sum()
        };
        let raw = raw(&self.teams[0]) - raw(&self.teams[1]);
        let advantage = advantage(&self.teams[0]) - advantage(&self.teams[1]);
        let compensated = advantage == 0
            || advantage > 0 && -raw >= advantage
            || advantage < 0 && raw >= -advantage;
        let gap = (raw + advantage).abs();
        if (compensated || self.relaxed) && self.best.as_ref().is_none_or(|(best, _)| gap < *best) {
            self.best = Some((gap, self.teams));
        }
    }
}
