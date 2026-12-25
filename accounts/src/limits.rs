//! How often something may be tried.
//!
//! Kept in memory and written to a file in the background, so that a restart forgives nobody.
//! The file is for one server; several would have to share a database behind this interface.
//! It holds no network addresses, only keyed fingerprints of them.
use crate::{
    keys::{self, Secret},
    Error,
};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    net::IpAddr,
    path::{Path, PathBuf},
    sync::mpsc,
    thread::JoinHandle,
};

/// Entries kept per rule at most, whatever an attacker sends.
const ENTRIES: usize = 50_000;
/// Superseded lines kept before the file is rewritten.
const HISTORY_LINES: usize = 10_000;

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
    tables: HashMap<String, HashMap<String, Entry>>,
    key: Secret,
    journal: Option<Journal>,
}
#[derive(Clone, Copy)]
struct Entry {
    used: u32,
    ends_ms: u64,
}
impl Limits {
    pub fn open(path: &Path, key: Secret, now: u64) -> anyhow::Result<Self> {
        let mut limits = Self {
            key,
            ..Self::default()
        };
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let mut damaged = 0;
        for line in bytes.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            match serde_json::from_slice::<(String, String, u32, u64)>(line) {
                Ok((rule, name, used, ends_ms)) => {
                    let table = limits.tables.entry(rule).or_default();
                    table.insert(name, Entry { used, ends_ms });
                }
                // One lost line is no reason to keep everybody out.
                Err(_) => damaged += 1,
            }
        }
        if damaged > 0 {
            tracing::warn!(
                damaged,
                "lines of the attempts file were damaged and skipped"
            );
        }
        for table in limits.tables.values_mut() {
            table.retain(|_, entry| entry.ends_ms > now);
        }
        let mut file = LimitsFile::new(path);
        file.replace(&limits.snapshot())?;
        limits.journal = Some(Journal::start(file)?);
        Ok(limits)
    }
    fn snapshot(&self) -> String {
        let lines = self.tables.iter().flat_map(|(rule, table)| {
            let line = move |(name, entry): (&String, &Entry)| line(rule, name, *entry);
            table.iter().map(line)
        });
        lines.collect()
    }
    /// Drops what is over, also from the file.
    pub fn tidy(&mut self, now: u64) {
        for table in self.tables.values_mut() {
            table.retain(|_, entry| entry.ends_ms > now);
        }
        let snapshot = self.snapshot();
        let entries = self.tables.values().map(HashMap::len).sum();
        if let Some(journal) = &mut self.journal {
            journal.lines = entries;
            journal.send(Step::Replace(snapshot));
        }
    }
    fn name(&self, about: &[&str]) -> String {
        keys::hex(&keys::mac(&*self.key, about.join("|").as_bytes())[..16])
    }
    /// Writes down what is now known; an entry that is gone counts as over.
    fn record(&mut self, rule: Rule, name: &str) {
        if self.journal.is_none() {
            return;
        }
        let entry = self.tables.get(rule.name).and_then(|table| table.get(name));
        let over = Entry {
            used: 0,
            ends_ms: 0,
        };
        let line = line(rule.name, name, entry.copied().unwrap_or(over));
        let entries: usize = self.tables.values().map(HashMap::len).sum();
        let full = |journal: &Journal| journal.lines > HISTORY_LINES + 3 * entries;
        let snapshot = self
            .journal
            .as_ref()
            .is_some_and(full)
            .then(|| self.snapshot());
        if let Some(journal) = &mut self.journal {
            journal.lines += 1;
            journal.send(Step::Append(line));
            if let Some(snapshot) = snapshot {
                journal.lines = entries;
                journal.send(Step::Replace(snapshot));
            }
        }
    }
    fn entry(&self, rule: Rule, about: &[&str]) -> Option<&Entry> {
        self.tables.get(rule.name)?.get(&self.name(about))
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
        let name = self.name(about);
        let table = self.tables.entry(rule.name.into()).or_default();
        if table.len() >= ENTRIES {
            make_room(table, now);
        }
        let entry = table.entry(name.clone()).or_insert(Entry {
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
        self.record(rule, &name);
        Ok(())
    }
    pub fn give_back(&mut self, rule: Rule, about: &[&str]) {
        let name = self.name(about);
        let table = self.tables.get_mut(rule.name);
        if let Some(entry) = table.and_then(|table| table.get_mut(&name)) {
            entry.used = entry.used.saturating_sub(1);
            self.record(rule, &name);
        }
    }
    pub fn forget(&mut self, rule: Rule, about: &[&str]) {
        let name = self.name(about);
        let table = self.tables.get_mut(rule.name);
        if table.and_then(|table| table.remove(&name)).is_some() {
            self.record(rule, &name);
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
fn line(rule: &str, name: &str, entry: Entry) -> String {
    // Rule names and hexadecimal digits need no escaping.
    format!("[\"{rule}\",\"{name}\",{},{}]\n", entry.used, entry.ends_ms)
}
enum Step {
    Append(String),
    Replace(String),
}
/// Writes in its own thread, because attempts are counted on the network threads.
struct Journal {
    steps: Option<mpsc::Sender<Step>>,
    writer: Option<JoinHandle<()>>,
    lines: usize,
}
impl Journal {
    fn start(mut file: LimitsFile) -> io::Result<Self> {
        let (steps, incoming) = mpsc::channel();
        let writer = std::thread::Builder::new()
            .name("erps-attempts".into())
            .spawn(move || {
                while let Ok(first) = incoming.recv() {
                    // Everything that came in meanwhile needs only one wait for the disk.
                    let mut text = String::new();
                    let mut result = Ok(());
                    for step in std::iter::once(first).chain(incoming.try_iter()) {
                        match step {
                            Step::Append(line) => text.push_str(&line),
                            Step::Replace(all) => {
                                text.clear();
                                result = file.replace(&all);
                            }
                        }
                    }
                    if let Err(error) = result.and_then(|()| file.append(&text)) {
                        tracing::error!(kind = ?error.kind(), "attempts could not be written; a restart would forget them");
                    }
                }
            })?;
        Ok(Self {
            steps: Some(steps),
            writer: Some(writer),
            lines: 0,
        })
    }
    fn send(&self, step: Step) {
        if let Some(steps) = &self.steps {
            let _ = steps.send(step);
        }
    }
}
impl Drop for Journal {
    fn drop(&mut self) {
        self.steps = None;
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}
struct LimitsFile {
    path: PathBuf,
    file: Option<File>,
}
impl LimitsFile {
    fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            file: None,
        }
    }
    fn replace(&mut self, text: &str) -> io::Result<()> {
        let temporary = self.path.with_extension("limits-new");
        let mut file = File::create(&temporary)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        drop(file);
        self.file = None; // Windows cannot replace a file that is open.
        fs::rename(&temporary, &self.path)
    }
    fn append(&mut self, text: &str) -> io::Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        let written: io::Result<File> = (|| {
            let mut file = match self.file.take() {
                Some(file) => file,
                None => {
                    let mut options = OpenOptions::new();
                    let mut file = options.append(true).create(true).open(&self.path)?;
                    // A failed write may have left half a line.
                    file.write_all(b"\n")?;
                    file
                }
            };
            file.write_all(text.as_bytes())?;
            file.sync_data()?;
            Ok(file)
        })();
        self.file = Some(written?);
        Ok(())
    }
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
    fn a_restart_forgives_nobody_and_shows_no_address() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("limits");
        let open = |now| Limits::open(&path, Secret::new([7; 32]), now).unwrap();
        let rule = Rule::new("r", 2, 1000);
        let mut limits = open(0);
        limits.take(rule, &["192.0.2.1"], 0).unwrap();
        limits.take(rule, &["192.0.2.1"], 0).unwrap();
        limits.take(rule, &["b"], 0).unwrap();
        limits.take(rule, &["b"], 0).unwrap();
        limits.give_back(rule, &["b"]);
        limits.take(rule, &["c"], 0).unwrap();
        limits.take(rule, &["c"], 0).unwrap();
        limits.forget(rule, &["c"]);
        drop(limits);
        assert!(!fs::read_to_string(&path).unwrap().contains("192.0.2.1"));
        // Damage costs one line, not the start and not the others.
        let mut bytes = fs::read(&path).unwrap();
        bytes.extend(b"[\"r\",\"half");
        fs::write(&path, bytes).unwrap();
        let mut limits = open(1);
        assert!(limits.take(rule, &["192.0.2.1"], 1).is_err());
        limits.take(rule, &["b"], 1).unwrap();
        assert!(limits.take(rule, &["b"], 1).is_err());
        limits.take(rule, &["c"], 1).unwrap();
        drop(limits);
        open(1000).take(rule, &["192.0.2.1"], 1000).unwrap();
    }
    #[test]
    fn the_file_does_not_grow_with_every_attempt() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("limits");
        let rule = Rule::new("r", u32::MAX, 1000);
        let mut limits = Limits::open(&path, Secret::default(), 0).unwrap();
        for _ in 0..5 * HISTORY_LINES {
            limits.take(rule, &["a"], 0).unwrap();
        }
        drop(limits);
        let lines = fs::read_to_string(&path).unwrap().lines().count();
        assert!(lines <= HISTORY_LINES + 10, "{lines}");
        let limits = Limits::open(&path, Secret::default(), 0).unwrap();
        assert_eq!(
            limits.entry(rule, &["a"]).unwrap().used as usize,
            5 * HISTORY_LINES
        );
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
