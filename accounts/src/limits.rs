//! How often something may be tried. Kept in memory: a restart forgives everybody.
use crate::Error;
use std::{collections::HashMap, net::IpAddr};

/// Entries kept per rule at most, whatever an attacker sends.
const ENTRIES: usize = 50_000;

#[derive(Clone, Copy)]
pub struct Rule {
    name: &'static str,
    times: u32,
    window_ms: u64,
}
impl Rule {
    pub const fn new(name: &'static str, times: u32, window_ms: u64) -> Self {
        Self {
            name,
            times,
            window_ms,
        }
    }
}
#[derive(Default)]
pub struct Limits {
    /// One table per rule: a flood of new names in one must not disturb the others.
    tables: HashMap<&'static str, HashMap<String, Entry>>,
}
struct Entry {
    used: u32,
    ends_ms: u64,
}
impl Limits {
    fn entry(&self, rule: Rule, about: &[&str]) -> Option<&Entry> {
        self.tables.get(rule.name)?.get(&about.join("|"))
    }
    pub fn check(&self, rule: Rule, about: &[&str], now: u64) -> Result<(), Error> {
        match self.entry(rule, about) {
            Some(entry) if entry.ends_ms > now && entry.used >= rule.times => Err(Error::TooMany {
                retry_after_seconds: (entry.ends_ms - now).div_ceil(1000),
            }),
            _ => Ok(()),
        }
    }
    /// Uses up one try. A refused try costs nothing, so waiting always helps.
    pub fn take(&mut self, rule: Rule, about: &[&str], now: u64) -> Result<(), Error> {
        self.check(rule, about, now)?;
        let table = self.tables.entry(rule.name).or_default();
        if table.len() >= ENTRIES {
            make_room(table, now);
        }
        let entry = table.entry(about.join("|")).or_insert(Entry {
            used: 0,
            ends_ms: 0,
        });
        if entry.ends_ms <= now {
            *entry = Entry {
                used: 0,
                ends_ms: now + rule.window_ms,
            };
        }
        entry.used += 1;
        Ok(())
    }
    pub fn give_back(&mut self, rule: Rule, about: &[&str]) {
        let table = self.tables.get_mut(rule.name);
        if let Some(entry) = table.and_then(|table| table.get_mut(&about.join("|"))) {
            entry.used = entry.used.saturating_sub(1);
        }
    }
    pub fn forget(&mut self, rule: Rule, about: &[&str]) {
        if let Some(table) = self.tables.get_mut(rule.name) {
            table.remove(&about.join("|"));
        }
    }
    /// Remembers something for the rule's time, starting now.
    pub fn note(&mut self, rule: Rule, about: &[&str], now: u64) {
        self.forget(rule, about);
        // A new entry always has room for one.
        let _ = self.take(rule, about, now);
    }
    pub fn noted(&self, rule: Rule, about: &[&str], now: u64) -> bool {
        self.entry(rule, about)
            .is_some_and(|entry| entry.ends_ms > now)
    }
}
/// Drops what is over, and otherwise the tenth that ends first: refusing everybody new would
/// give an attacker what they want.
fn make_room(table: &mut HashMap<String, Entry>, now: u64) {
    table.retain(|_, entry| entry.ends_ms > now);
    if table.len() < ENTRIES * 9 / 10 {
        return;
    }
    let mut ends: Vec<u64> = table.values().map(|entry| entry.ends_ms).collect();
    let (_, limit, _) = ends.select_nth_unstable(ENTRIES / 10);
    let limit = *limit;
    let mut surplus = ENTRIES / 10;
    table.retain(|_, entry| {
        let drop = entry.ends_ms <= limit && surplus > 0;
        surplus -= usize::from(drop);
        !drop
    });
}
/// Who is asking. One household or attacker often has a whole /56 of IPv6 addresses.
pub fn source(address: Option<IpAddr>) -> String {
    match address.map(|address| address.to_canonical()) {
        Some(IpAddr::V4(address)) => address.to_string(),
        Some(IpAddr::V6(address)) => {
            let [a, b, c, d, ..] = address.segments();
            format!("{a:x}:{b:x}:{c:x}:{:x}", d & 0xff00)
        }
        None => "unknown".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_window_allows_its_number_and_then_ends() {
        let rule = Rule::new("r", 2, 1000);
        let mut limits = Limits::default();
        limits.take(rule, &["a"], 0).unwrap();
        limits.take(rule, &["a"], 900).unwrap();
        assert_eq!(
            limits.take(rule, &["a"], 999),
            Err(Error::TooMany {
                retry_after_seconds: 1
            })
        );
        limits.take(rule, &["b"], 999).unwrap();
        limits.take(rule, &["a"], 1000).unwrap();
        limits.give_back(rule, &["a"]);
        limits.take(rule, &["a"], 1001).unwrap();
        limits.take(rule, &["a"], 1002).unwrap();
        assert!(limits.take(rule, &["a"], 1003).is_err());
        limits.forget(rule, &["a"]);
        limits.take(rule, &["a"], 1003).unwrap();
    }
    #[test]
    fn neighbours_in_one_network_share_a_limit() {
        let source = |text: &str| source(Some(text.parse().unwrap()));
        assert_eq!(source("2001:db8:1:2:3::4"), source("2001:db8:1:ff::"));
        assert_ne!(source("2001:db8:1:2::"), source("2001:db8:1:102::"));
        assert_eq!(source("::ffff:192.0.2.1"), source("192.0.2.1"));
    }
    #[test]
    fn a_flood_of_sources_does_not_fill_the_memory() {
        let rule = Rule::new("r", 2, 1000);
        let mut limits = Limits::default();
        let other = Rule::new("other", 1, 1000);
        limits.take(other, &["a"], 0).unwrap();
        for number in 0..3 * ENTRIES {
            let now = number as u64 / 1000;
            limits.take(rule, &[&number.to_string()], now).unwrap();
        }
        assert!(limits.tables["r"].len() <= ENTRIES);
        // The latest ones are still counted, and other rules are not touched.
        let last = (3 * ENTRIES - 1).to_string();
        limits.take(rule, &[&last], 150).unwrap();
        assert!(limits.take(rule, &[&last], 150).is_err());
        assert!(limits.take(other, &["a"], 150).is_err());
    }
}
