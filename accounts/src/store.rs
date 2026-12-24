//! The accounts file: one JSON line per change, applied in order.
//!
//! A line cut off by a crash is dropped at the next start; any other damage stops the start.
use crate::{Account, Error};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

/// Superseded lines kept before the file is rewritten.
const HISTORY_LINES: usize = 1_000;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Line {
    /// Belongs to the key file the accounts were made with.
    Key(String),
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
    key: String,
    accounts: HashMap<Uuid, Account>,
    by_email: HashMap<String, Uuid>,
}
impl Store {
    pub fn open(path: &Path, key: &str, now: u64) -> anyhow::Result<Self> {
        let mut store = Self {
            _lock: only_user(path)?,
            path: path.to_path_buf(),
            file: None,
            lines: 0,
            damaged: false,
            key: key.to_owned(),
            accounts: HashMap::new(),
            by_email: HashMap::new(),
        };
        if path.exists() {
            let bytes = fs::read(path)?;
            let complete = bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |at| at + 1);
            let mut found = None;
            for (index, line) in bytes[..complete].split(|b| *b == b'\n').enumerate() {
                if line.is_empty() {
                    continue;
                }
                // The parser's own message could quote the content.
                let line = serde_json::from_slice(line)
                    .map_err(|_| anyhow::anyhow!("accounts file: line {} is damaged", index + 1))?;
                match line {
                    Line::Key(key) => found = Some(key),
                    Line::Put(account) => store.apply(account),
                    Line::Delete(player) => store.remove(player),
                }
            }
            anyhow::ensure!(
                found.as_deref() == Some(key) || (found.is_none() && store.accounts.is_empty()),
                "the accounts file belongs to another key file"
            );
        }
        for account in store.accounts.values_mut() {
            account.logins.retain(|login| login.alive(now));
        }
        store.rewrite()?;
        Ok(store)
    }
    pub fn by_email(&self, email: &str) -> Option<&Account> {
        self.accounts.get(self.by_email.get(email)?)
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
    fn apply(&mut self, account: Account) {
        self.remove(account.player);
        let player = account.player;
        self.by_email.insert(account.email.clone(), player);
        self.accounts.insert(player, account);
    }
    fn remove(&mut self, player: Uuid) {
        if let Some(account) = self.accounts.remove(&player) {
            self.by_email.remove(&account.email);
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
        let key = Line::Key(self.key.clone());
        let accounts = self.accounts.values().cloned().map(Line::Put);
        for line in std::iter::once(key).chain(accounts) {
            serde_json::to_writer(&mut out, &line)?;
            out.write_all(b"\n")?;
        }
        out.into_inner()
            .map_err(|error| error.into_error())?
            .sync_all()?;
        self.file = None; // Windows cannot replace a file that is open.
        let replaced = fs::rename(&temporary, &self.path);
        self.file = Some(OpenOptions::new().append(true).open(&self.path)?);
        replaced?;
        self.lines = self.accounts.len() + 1;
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
