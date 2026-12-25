//! Encrypted copies of everything stored about the players: one a day, each deleted after some
//! time.
//!
//! The key is in a file of its own, never in the folder of the copies. Next to the copies is a
//! list of the accounts deleted meanwhile, so that restoring one does not bring them back. No
//! copy holds logins: after restoring everybody has to log in again.
use crate::{keys, keys::Keys, store::Store, Account};
use anyhow::Context;
use ring::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305, NONCE_LEN};
use std::{
    collections::HashSet,
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use uuid::Uuid;
use zeroize::Zeroizing;

const DAY: u64 = 24 * 60 * 60 * 1000;
/// After a failure it is tried again this much later.
const AGAIN: u64 = 10 * 60 * 1000;
const MAGIC: &[u8] = b"erps-backup-1\n";
/// Magic, time and the name of the key; readable, but bound to the rest.
const HEAD: usize = MAGIC.len() + 8 + 4;
const DELETED: &str = "deleted-accounts.txt";

struct Key {
    id: [u8; 4],
    secret: keys::Secret,
}
impl Key {
    fn sealing(&self) -> LessSafeKey {
        let key = UnboundKey::new(&CHACHA20_POLY1305, &*self.secret);
        LessSafeKey::new(key.expect("the key has 32 bytes"))
    }
}
/// The key file: one key per line, the first one is used for new copies.
fn read_keys(path: &Path) -> anyhow::Result<Vec<Key>> {
    let text = Zeroizing::new(fs::read_to_string(path).context("backup key file")?);
    let lines = text.lines().map(str::trim).enumerate();
    let mut out = Vec::new();
    for (index, line) in lines.filter(|(_, line)| !line.is_empty() && !line.starts_with('#')) {
        let digits = line.strip_prefix("backup ").map(str::trim);
        let digits = digits.filter(|d| d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit()));
        // Never quote the line: it may be a key.
        let digits =
            digits.with_context(|| format!("backup key file: line {} is damaged", index + 1))?;
        let derive = |what: &[u8]| keys::mac(digits.as_bytes(), what);
        let mut id = [0; 4];
        id.copy_from_slice(&derive(b"erps-backup-id-v1")[..4]);
        out.push(Key {
            id,
            secret: derive(b"erps-backup-key-v1"),
        });
    }
    anyhow::ensure!(!out.is_empty(), "the backup key file has no key");
    Ok(out)
}
/// Puts a new key above the others, or makes the file.
pub fn new_key(path: &Path) -> anyhow::Result<()> {
    let mut text = Zeroizing::new(format!("backup {}\n", *Zeroizing::new(keys::token()?)));
    if path.exists() {
        read_keys(path)?;
        text.push_str(&Zeroizing::new(fs::read_to_string(path)?));
    }
    keys::write(path, &text).context("backup key file")
}

/// Like `erps-2026-12-25T0705Z.backup`, in UTC.
fn name(ms: u64) -> String {
    let minutes = ms / 60_000 % (24 * 60);
    let date = crate::export::date(ms / DAY);
    format!("erps-{date}T{:02}{:02}Z.backup", minutes / 60, minutes % 60)
}
/// When a copy was made, from its first bytes. Nothing for other files.
fn made(path: &Path) -> Option<u64> {
    let mut head = [0; HEAD];
    std::io::Read::read_exact(&mut fs::File::open(path).ok()?, &mut head).ok()?;
    let time = head.strip_prefix(MAGIC)?.first_chunk()?;
    Some(u64::from_be_bytes(*time))
}
/// The copies in the folder; without a time those whose beginning is damaged.
fn copies(folder: &Path) -> anyhow::Result<Vec<(Option<u64>, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "backup") {
            out.push((made(&path), path));
        }
    }
    out.sort();
    Ok(out)
}

pub struct Backups {
    folder: PathBuf,
    keys: Vec<Key>,
    keep: u64,
    next: u64,
}
impl Backups {
    pub fn open(folder: &Path, key: &Path, keep_days: u32) -> anyhow::Result<Self> {
        fs::create_dir_all(folder).context("backup folder")?;
        let parent = key.parent().filter(|p| !p.as_os_str().is_empty());
        let parent = parent.unwrap_or(Path::new("."));
        fs::create_dir_all(parent).context("folder of the backup key")?;
        // Whoever copies the backups must not get the key with them.
        anyhow::ensure!(
            !parent.canonicalize()?.starts_with(folder.canonicalize()?),
            "the backup key must not be in the folder of the backups"
        );
        let copies = copies(folder)?;
        if !key.exists() {
            anyhow::ensure!(
                copies.is_empty(),
                "the backup key file is missing, and there are backups made with it"
            );
            new_key(key)?;
            tracing::warn!("a new backup key was made; keep a copy of it somewhere else");
        }
        let list = folder.join(DELETED);
        if !list.exists() {
            fs::write(list, "")?;
        }
        Ok(Self {
            folder: folder.to_owned(),
            keys: read_keys(key)?,
            keep: u64::from(keep_days) * DAY,
            next: copies
                .last()
                .and_then(|(time, _)| *time)
                .map_or(0, |time| time + DAY),
        })
    }
    pub(crate) fn due(&self, now: u64) -> bool {
        // Much too far away only if the clock was wrong when the last one was made.
        now >= self.next || self.next > now + DAY
    }
    /// Deletes what is too old, whether or not newer copies could be made.
    pub(crate) fn expire(&mut self, now: u64) -> anyhow::Result<()> {
        for (time, path) in copies(&self.folder)? {
            let time = match time {
                Some(time) => time,
                None => {
                    let changed = fs::metadata(&path)?.modified()?;
                    let changed = changed.duration_since(std::time::UNIX_EPOCH)?;
                    changed.as_millis() as u64
                }
            };
            if now.saturating_sub(time) >= self.keep {
                fs::remove_file(path)?;
            }
        }
        let list = self.folder.join(DELETED);
        let text = fs::read_to_string(&list)?;
        let kept: String = text
            .lines()
            .filter(|line| {
                let time = line
                    .split(' ')
                    .next()
                    .and_then(|time| time.parse::<u64>().ok());
                // One day more, or the oldest copy could outlive its entry.
                time.is_some_and(|time| now.saturating_sub(time) < self.keep + DAY)
            })
            .map(|line| format!("{line}\n"))
            .collect();
        if kept != text {
            replace(&list, kept.as_bytes())?;
        }
        Ok(())
    }
    /// Has to be on the disk before the account is deleted.
    pub(crate) fn note_deleted(&self, player: Uuid, now: u64) -> std::io::Result<()> {
        let path = self.folder.join(DELETED);
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        file.write_all(format!("{now} {player}\n").as_bytes())?;
        file.sync_all()
    }
    pub(crate) fn write(&mut self, now: u64, accounts: &[u8], play: &[u8]) -> anyhow::Result<()> {
        self.next = now + AGAIN;
        let key = &self.keys[0];
        let mut head = MAGIC.to_vec();
        head.extend(now.to_be_bytes());
        head.extend(key.id);
        let mut nonce = [0; NONCE_LEN];
        keys::random(&mut nonce)?;
        let size = 8 + accounts.len() + play.len() + aead::MAX_TAG_LEN;
        let mut text = Zeroizing::new(Vec::with_capacity(size));
        text.extend((accounts.len() as u64).to_be_bytes());
        text.extend(accounts);
        text.extend(play);
        key.sealing()
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&head),
                &mut *text,
            )
            .map_err(|_| anyhow::anyhow!("the backup could not be encrypted"))?;
        let path = self.folder.join(name(now));
        replace(&path, &[&head[..], &nonce, &text].concat())?;
        // What cannot be read back is no backup.
        let read = open(&path, &self.keys)?;
        anyhow::ensure!(
            *read.accounts == *accounts && *read.play == *play,
            "the backup reads back differently"
        );
        self.next = now + DAY;
        Ok(())
    }
}
fn replace(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    // Always the same name, so that a crash leaves no more than one behind.
    let temporary = path.with_file_name("unfinished.new");
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, path)
}
struct Content {
    made: u64,
    accounts: Zeroizing<Vec<u8>>,
    play: Zeroizing<Vec<u8>>,
}
fn open(path: &Path, keys: &[Key]) -> anyhow::Result<Content> {
    let bytes = fs::read(path).context("backup file")?;
    let made = made(path).context("this is not a backup of this server")?;
    let (head, rest) = bytes.split_at(HEAD);
    let key = keys.iter().find(|key| head.ends_with(&key.id));
    let key = key.context("the backup was made with a key that is not in the key file")?;
    let damaged = "the backup is damaged";
    let (nonce, text) = rest.split_at_checked(NONCE_LEN).context(damaged)?;
    let mut text = Zeroizing::new(text.to_vec());
    let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| anyhow::anyhow!(damaged))?;
    let opened = key
        .sealing()
        .open_in_place(nonce, Aad::from(head), &mut text);
    let opened = opened.map_err(|_| anyhow::anyhow!(damaged))?;
    let (size, rest) = opened.split_first_chunk().context(damaged)?;
    let size = usize::try_from(u64::from_be_bytes(*size))?;
    let (accounts, play) = rest.split_at_checked(size).context(damaged)?;
    Ok(Content {
        made,
        accounts: Zeroizing::new(accounts.to_vec()),
        play: Zeroizing::new(play.to_vec()),
    })
}

/// A copy that was read and checked completely; nothing is written yet.
pub struct Restore {
    pub made_ms: u64,
    accounts: Vec<Account>,
    /// What the matchmaking had stored.
    pub play: Zeroizing<Vec<u8>>,
    /// Accounts deleted since then or shortly before.
    pub deleted: HashSet<Uuid>,
}
impl Restore {
    pub fn read(file: &Path, key: &Path, accounts_key: &Path) -> anyhow::Result<Self> {
        let content = open(file, &read_keys(key)?)?;
        let list = file.with_file_name(DELETED);
        let list = fs::read_to_string(list).with_context(|| {
            format!("{DELETED} has to be next to the backup, or deleted accounts would come back")
        })?;
        let mut deleted = HashSet::new();
        for line in list.lines() {
            let player = line
                .split_once(' ')
                .and_then(|(_, id)| Uuid::parse_str(id).ok());
            deleted.insert(player.with_context(|| format!("{DELETED} is damaged"))?);
        }
        let mut accounts = Vec::new();
        for line in content
            .accounts
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
        {
            // The parser's own message could quote the content.
            let account = serde_json::from_slice::<Account>(line);
            accounts
                .push(account.map_err(|_| anyhow::anyhow!("an account in the backup is damaged"))?);
        }
        accounts.retain(|account| !deleted.contains(&account.player));
        let keys = Keys::open(accounts_key, false)?;
        anyhow::ensure!(
            accounts.iter().all(|a| keys.knows_email(&a.email)),
            "the accounts key file is not the one these accounts were made with"
        );
        Ok(Self {
            made_ms: content.made,
            accounts,
            play: content.play,
            deleted,
        })
    }
    pub fn accounts(&self) -> usize {
        self.accounts.len()
    }
    /// Writes the accounts file. Never replaces one.
    pub fn write(self, path: &Path) -> anyhow::Result<()> {
        Store::create(path, self.accounts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_changed_copy_or_another_key_opens_nothing() {
        let folder = tempfile::tempdir().unwrap();
        let (copies_in, key) = (folder.path().join("b"), folder.path().join("k/key"));
        let mut backups = Backups::open(&copies_in, &key, 30).unwrap();
        backups.write(425 * 60_000, b"accounts", b"play").unwrap();
        let file = copies_in.join("erps-1970-01-01T0705Z.backup");
        let whole = fs::read(&file).unwrap();
        assert!(!whole.windows(8).any(|w| w == b"accounts"));
        let keys = read_keys(&key).unwrap();
        let content = open(&file, &keys).unwrap();
        assert_eq!(
            (content.made, &content.accounts[..], &content.play[..]),
            (425 * 60_000, &b"accounts"[..], &b"play"[..])
        );
        for at in 0..whole.len() {
            let mut changed = whole.clone();
            changed[at] ^= 1;
            fs::write(&file, &changed).unwrap();
            assert!(open(&file, &keys).is_err(), "byte {at}");
            fs::write(&file, &whole[..at]).unwrap();
            assert!(open(&file, &keys).is_err(), "cut at {at}");
        }
        fs::write(&file, &whole).unwrap();
        let other = folder.path().join("other");
        new_key(&other).unwrap();
        assert!(open(&file, &read_keys(&other).unwrap()).is_err());
        // An added key takes over, the old one still opens the older copies.
        new_key(&key).unwrap();
        let keys = read_keys(&key).unwrap();
        assert_eq!(keys.len(), 2);
        assert!(open(&file, &keys).is_ok());
    }
    #[test]
    fn the_key_stays_away_from_the_copies() {
        let folder = tempfile::tempdir().unwrap();
        let at = |name: &str| folder.path().join(name);
        for key in ["b/key", "b/deep/key", "x/../b/key"] {
            fs::create_dir_all(at("x")).unwrap();
            assert!(Backups::open(&at("b"), &at(key), 30).is_err(), "{key}");
            assert!(!at(key).exists());
        }
        Backups::open(&at("b"), &at("key"), 30)
            .unwrap()
            .write(1, b"", b"")
            .unwrap();
        // The clock was wrong: do not wait until then for the next one.
        let mut backups = Backups::open(&at("b"), &at("key"), 30).unwrap();
        backups.write(900 * DAY, b"", b"").unwrap();
        assert!(!backups.due(900 * DAY) && backups.due(5 * DAY));
        // A damaged one goes by the date of the file.
        fs::write(at("b/x.backup"), "?").unwrap();
        let today = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
        backups.expire(today + 29 * DAY).unwrap();
        assert!(at("b/x.backup").exists());
        backups.expire(today + 31 * DAY).unwrap();
        assert!(!at("b/x.backup").exists());
        backups.write(today, b"", b"").unwrap();
        fs::remove_file(at("key")).unwrap();
        let error = Backups::open(&at("b"), &at("key"), 30).err().unwrap();
        assert!(error.to_string().contains("missing"));
    }
}
