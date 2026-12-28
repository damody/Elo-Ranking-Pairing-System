use super::PartyTicket;
#[derive(Clone, Debug, Default)]
pub struct CandidateSnapshot {
    pub tickets: Vec<PartyTicket>,
}
impl CandidateSnapshot {
    pub fn new(mut tickets: Vec<PartyTicket>) -> Self {
        fn key(t: &PartyTicket) -> impl Ord + '_ {
            (&t.region, t.mode, t.effective_rating, t.enqueued_at, t.id)
        }
        tickets.sort_unstable_by(|a, b| key(a).cmp(&key(b)));
        Self { tickets }
    }
}
