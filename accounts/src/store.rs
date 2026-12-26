//! The accounts file: one JSON line per change, applied in order.
//!
//! A line cut off by a crash is dropped at the next start; any other damage stops the start.
use crate::{names, Account, Error};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;
use zeroize::Zeroizing;

/// How long replaced lines and logins that are over stay in the file at most.
const TIDY_MS: u64 = 24 * 60 * 60 * 1000;
/// Superseded lines kept before the file is rewritten.
const HISTORY_LINES: usize = 1_000;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Line {
    Put(Account),
    Delete(Uuid),
}
pub struct Store {
    path: PathBuf,
    /// Held as long as this process uses the file.
    _lock: File,
    file: Option<File>,
    lines: usize,
    damaged: bool,
    tidy_at: u64,
    accounts: HashMap<Uuid, Account>,
    by_email: HashMap<String, Uuid>,
    /// By [`names::key`]. More than one player only if the rules became stricter: nobody loses
    /// a name for that.
    by_name: HashMap<String, HashSet<Uuid>>,
}
impl Store {
    pub fn open(path: &Path, now: u64) -> anyhow::Result<Self> {
        let mut store = Self {
            _lock: only_user(path)?,
            path: path.to_path_buf(),
            file: None,
            lines: 0,
            damaged: false,
            tidy_at: now + TIDY_MS,
            accounts: HashMap::new(),
            by_email: HashMap::new(),
            by_name: HashMap::new(),
        };
        if path.exists() {
            let bytes = fs::read(path)?;
            let complete = bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |at| at + 1);
            for (index, line) in bytes[..complete].split(|b| *b == b'\n').enumerate() {
                if line.is_empty() {
                    continue;
                }
                // The parser's own message could quote the content.
                let line = serde_json::from_slice(line)
                    .map_err(|_| anyhow::anyhow!("accounts file: line {} is damaged", index + 1))?;
                match line {
                    Line::Put(account) => store.apply(account),
                    Line::Delete(player) => store.remove(player),
                }
            }
        }
        store.end_logins(now);
        store.rewrite()?;
        Ok(store)
    }
    /// Writes a file that is not there yet.
    pub fn create(path: &Path, accounts: Vec<Account>) -> anyhow::Result<()> {
        let lock = only_user(path)?;
        anyhow::ensure!(!path.exists(), "there is an accounts file already");
        let mut store = Self {
            _lock: lock,
            path: path.to_path_buf(),
            file: None,
            lines: 0,
            damaged: false,
            tidy_at: 0,
            accounts: HashMap::new(),
            by_email: HashMap::new(),
            by_name: HashMap::new(),
        };
        for account in accounts {
            store.apply(account);
        }
        Ok(store.rewrite()?)
    }
    /// The accounts as in the file, but without their logins.
    pub fn copy(&self) -> serde_json::Result<Zeroizing<Vec<u8>>> {
        let mut out = Zeroizing::new(Vec::new());
        for account in self.accounts.values() {
            let mut account = account.clone();
            account.logins.clear();
            serde_json::to_writer(&mut *out, &account)?;
            out.push(b'\n');
        }
        Ok(out)
    }
    fn end_logins(&mut self, now: u64) {
        for account in self.accounts.values_mut() {
            account.logins.retain(|login| login.alive(now));
        }
    }
    /// Once a day: rewrites the file without what is over or was replaced. Tells whether it
    /// did; after a failure it is tried again next time.
    pub fn tidy(&mut self, now: u64) -> bool {
        if now < self.tidy_at {
            return false;
        }
        self.end_logins(now);
        let done = self.rewrite().map_err(failed).is_ok();
        if done {
            self.tidy_at = now + TIDY_MS;
        }
        done
    }
    /// Finds an account by the fingerprints of its address under all keys.
    pub fn by_email(&self, emails: &[String]) -> Option<&Account> {
        let mut found = emails.iter().filter_map(|email| self.by_email.get(email));
        self.accounts.get(found.next()?)
    }
    pub fn name_taken(&self, key: &str, by_other_than: Uuid) -> bool {
        let mut players = self.by_name.get(key).into_iter().flatten();
        players.any(|player| *player != by_other_than)
    }
    pub fn accounts(&self) -> impl Iterator<Item = &Account> {
        self.accounts.values()
    }
    pub fn by_player(&self, player: Uuid) -> Option<&Account> {
        self.accounts.get(&player)
    }
    /// Stores an account; with `sync` it is on the disk before this returns.
    pub fn put(&mut self, account: Account, sync: bool) -> Result<(), Error> {
        self.write(&Line::Put(account.clone()), sync)?;
        self.apply(account);
        if self.lines > HISTORY_LINES + 3 * self.accounts.len() {
            // Already stored; tidying up is tried again next time.
            if let Err(error) = self.rewrite() {
                tracing::error!(kind = ?error.kind(), "the accounts file could not be compacted");
            }
        }
        Ok(())
    }
    /// Rewrites the file, so that nothing of the account is left in its history.
    pub fn delete(&mut self, player: Uuid) -> Result<(), Error> {
        if !self.accounts.contains_key(&player) {
            return Ok(());
        }
        self.write(&Line::Delete(player), true)?;
        self.remove(player);
        self.damaged = true; // Written again before anything else if this fails.
        self.rewrite().map_err(failed)
    }
    /// Takes what was replaced out of the file now instead of some day. The accounts
    /// themselves are already stored, so a failure is only tried again with the next change.
    pub fn drop_history(&mut self) {
        self.damaged = true;
        let _ = self.rewrite().map_err(failed);
    }
    fn apply(&mut self, account: Account) {
        self.remove(account.player);
        let player = account.player;
        self.by_email.insert(account.email.clone(), player);
        if let Some(name) = &account.name {
            let players = self.by_name.entry(names::key(&name.text)).or_default();
            players.insert(player);
        }
        self.accounts.insert(player, account);
    }
    fn remove(&mut self, player: Uuid) {
        if let Some(account) = self.accounts.remove(&player) {
            self.by_email.remove(&account.email);
            if let Some(key) = account.name.map(|name| names::key(&name.text)) {
                if let Some(players) = self.by_name.get_mut(&key) {
                    players.remove(&player);
                    if players.is_empty() {
                        self.by_name.remove(&key);
                    }
                }
            }
        }
    }
    fn write(&mut self, line: &Line, sync: bool) -> Result<(), Error> {
        if self.damaged || self.file.is_none() {
            self.rewrite().map_err(failed)?;
        }
        let mut text = serde_json::to_vec(line).map_err(|_| Error::Storage)?;
        text.push(b'\n');
        let Some(file) = &mut self.file else {
            return Err(Error::Storage);
        };
        let written = file.write_all(&text).and_then(|()| match sync {
            true => file.sync_data(),
            false => Ok(()),
        });
        if let Err(error) = written {
            // The line may be there or not: write the known state again before anything else.
            self.damaged = true;
            return Err(failed(error));
        }
        self.lines += 1;
        Ok(())
    }
    /// Replaces the file by the current accounts. The old one stays until the new one is safe.
    fn rewrite(&mut self) -> io::Result<()> {
        if let Some(folder) = self.path.parent().filter(|f| !f.as_os_str().is_empty()) {
            fs::create_dir_all(folder)?;
        }
        let temporary = self.path.with_extension("new");
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut out = io::BufWriter::new(options.open(&temporary)?);
        for account in self.accounts.values() {
            serde_json::to_writer(&mut out, &Line::Put(account.clone()))?;
            out.write_all(b"\n")?;
        }
        out.into_inner()
            .map_err(|error| error.into_error())?
            .sync_all()?;
        self.file = None; // Windows cannot replace a file that is open.
        let replaced = fs::rename(&temporary, &self.path);
        self.file = Some(OpenOptions::new().append(true).open(&self.path)?);
        replaced?;
        self.lines = self.accounts.len();
        self.damaged = false;
        Ok(())
    }
}
/// Keeps a second server away from the file: both would overwrite each other's changes. Waits
/// a moment for a predecessor that is just stopping.
fn only_user(path: &Path) -> anyhow::Result<File> {
    if let Some(folder) = path.parent().filter(|f| !f.as_os_str().is_empty()) {
        fs::create_dir_all(folder)?;
    }
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(name)?;
    for _ in 0..50 {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(fs::TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(100)),
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        }
    }
    anyhow::bail!("another server is using the accounts file")
}
fn failed(error: io::Error) -> Error {
    tracing::error!(kind = ?error.kind(), "the accounts file could not be written");
    Error::Storage
}
