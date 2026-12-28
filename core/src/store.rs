//! Keeps ratings, credit and running matches in one append-only file.
//!
//! Every line is one JSON step that is applied as a whole. A line cut off by a crash is
//! dropped on the next start; damage anywhere else stops the start instead of losing data.
//! The file is rewritten without history on start and whenever history outgrows the content.
use crate::{
    id::{MatchId, PlayerId},
    profile::{Changes, MatchRecord, PlayerProfile, PlayerProfileProvider, ProfileError},
};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

/// History lines kept beyond the current content before the file is rewritten.
const HISTORY_LINES: usize = 10_000;
/// Longest time a finished match may live only in the operating system's file cache.
const SYNC_INTERVAL: Duration = Duration::from_secs(1);
/// How long replaced lines stay in the file at most.
const TIDY_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

pub struct FileStore {
    inner: Arc<Inner>,
}
struct Inner {
    /// Held as long as this process uses the file.
    _lock: File,
    path: PathBuf,
    data: Mutex<Data>,
    unsynced: AtomicBool,
}
struct Data {
    /// `None` only while the file is being replaced.
    file: Option<File>,
    lines: usize,
    /// Set after a failed write: the file may end in half a line, so it is rewritten first.
    damaged: bool,
    profiles: BTreeMap<PlayerId, PlayerProfile>,
    matches: BTreeMap<MatchId, MatchRecord>,
}

impl FileStore {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let lock = only_user(&path)?;
        let mut data = Data {
            file: None,
            lines: 0,
            damaged: false,
            profiles: BTreeMap::new(),
            matches: BTreeMap::new(),
        };
        match fs::read(&path) {
            Ok(bytes) => data.replay(&bytes).map_err(|(line, error)| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{} line {line}: {error}", path.display()),
                )
            })?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        data.rewrite(&path)?;
        let inner = Arc::new(Inner {
            _lock: lock,
            path,
            data: Mutex::new(data),
            unsynced: AtomicBool::new(false),
        });
        let weak = Arc::downgrade(&inner);
        std::thread::Builder::new()
            .name("erps-store-sync".into())
            .spawn(move || {
                let mut tidied = std::time::Instant::now();
                loop {
                    std::thread::sleep(SYNC_INTERVAL);
                    let Some(inner) = weak.upgrade() else {
                        return;
                    };
                    if let Err(error) = inner.sync() {
                        tracing::error!(%error, "state file could not be flushed to disk");
                    }
                    if tidied.elapsed() >= TIDY_INTERVAL {
                        tidied = std::time::Instant::now();
                        if let Err(error) = inner.data.lock().rewrite(&inner.path) {
                            tracing::error!(%error, "state file could not be tidied");
                        }
                    }
                }
            })?;
        Ok(Self { inner })
    }
    /// Forces everything written so far onto the disk.
    pub fn sync(&self) -> io::Result<()> {
        self.inner.sync()
    }
    /// Checks what [`PlayerProfileProvider::copy`] gave for a backup, and writes it without the
    /// deleted players into a file that is not there yet. Without a path it only checks.
    pub fn restore(copy: &[u8], deleted: Vec<PlayerId>, path: Option<&Path>) -> io::Result<usize> {
        let mut data = Data {
            file: None,
            lines: 0,
            damaged: false,
            profiles: BTreeMap::new(),
            matches: BTreeMap::new(),
        };
        let damaged = |_| io::Error::new(io::ErrorKind::InvalidData, "a profile is damaged");
        data.replay(copy).map_err(damaged)?;
        data.apply(Changes {
            deleted,
            ..Default::default()
        });
        if let Some(path) = path {
            let _lock = only_user(path)?;
            if path.exists() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "there is a state file already",
                ));
            }
            data.rewrite(path)?;
        }
        Ok(data.profiles.len())
    }
    pub fn players(&self) -> usize {
        self.inner.data.lock().profiles.len()
    }
}
/// Keeps a second server away from the file: both would overwrite each other's changes. Waits
/// a moment for a predecessor that is just stopping.
fn only_user(path: &Path) -> io::Result<File> {
    if let Some(folder) = path
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
    {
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
            Err(fs::TryLockError::Error(error)) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::ResourceBusy,
        "another server is using the state file",
    ))
}
impl Drop for FileStore {
    fn drop(&mut self) {
        let _ = self.inner.sync();
    }
}
impl Inner {
    fn sync(&self) -> io::Result<()> {
        if !self.unsynced.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        // Flushing a second handle does not hold up the authority's writes.
        let file = match &self.data.lock().file {
            Some(file) => file.try_clone(),
            None => return Ok(()),
        };
        file.and_then(|file| file.sync_data()).inspect_err(|_| {
            self.unsynced.store(true, Ordering::Release);
        })
    }
    fn commit(&self, changes: &Changes) -> io::Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut line = serde_json::to_vec(changes)?;
        line.push(b'\n');
        let mut data = self.data.lock();
        if data.damaged || data.file.is_none() {
            data.rewrite(&self.path)?;
        }
        let written = match &mut data.file {
            Some(file) => file.write_all(&line),
            None => Err(io::Error::other("state file is closed")),
        };
        if let Err(error) = written {
            data.damaged = true;
            return Err(error);
        }
        data.apply(changes.clone());
        data.lines += 1;
        self.unsynced.store(true, Ordering::Release);
        if !changes.deleted.is_empty() {
            // Their old lines have to go now, not some day. Tried again if it fails.
            data.damaged = true;
            data.rewrite(&self.path)?;
        }
        if data.lines > HISTORY_LINES + 4 * (data.profiles.len() + data.matches.len()) {
            // The step is already stored; a failed clean-up is retried on the next one.
            if let Err(error) = data.rewrite(&self.path) {
                tracing::error!(%error, "state file could not be compacted");
            }
        }
        Ok(())
    }
}
/// [`Changes`] with a single entry, borrowed: the whole content passes through here every time
/// the file is tidied. Reads back as `Changes`.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Line<'a> {
    Profiles(BTreeMap<&'a PlayerId, &'a PlayerProfile>),
    Opened([&'a MatchRecord; 1]),
}
fn write_line(out: &mut impl Write, line: &Line) -> io::Result<()> {
    serde_json::to_writer(&mut *out, line)?;
    out.write_all(b"\n")
}
impl Data {
    fn apply(&mut self, changes: Changes) {
        self.profiles.extend(changes.profiles);
        if !changes.deleted.is_empty() {
            for player in &changes.deleted {
                self.profiles.remove(player);
            }
            for profile in self.profiles.values_mut() {
                profile
                    .blocked
                    .retain(|other| !changes.deleted.contains(&other.player));
            }
        }
        self.matches
            .extend(changes.opened.into_iter().map(|record| (record.id, record)));
        for id in changes.closed {
            self.matches.remove(&id);
        }
    }
    fn replay(&mut self, bytes: &[u8]) -> Result<(), (usize, serde_json::Error)> {
        let complete = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1);
        for (index, line) in bytes[..complete].split(|byte| *byte == b'\n').enumerate() {
            if !line.is_empty() {
                self.apply(serde_json::from_slice(line).map_err(|error| (index + 1, error))?);
            }
        }
        Ok(())
    }
    /// Replaces the file with the current content only. The old file stays until the new one
    /// is safely on disk.
    fn rewrite(&mut self, path: &Path) -> io::Result<()> {
        if let Some(folder) = path
            .parent()
            .filter(|folder| !folder.as_os_str().is_empty())
        {
            fs::create_dir_all(folder)?;
        }
        let temporary = path.with_extension("new");
        let mut out = io::BufWriter::new(File::create(&temporary)?);
        let mut lines = 0;
        let now = crate::clock::Clock::system().now_ms();
        for profile in self.profiles.values_mut() {
            profile.last_match.take_if(|last| !last.recent(now));
        }
        for (player, profile) in &self.profiles {
            write_line(
                &mut out,
                &Line::Profiles(BTreeMap::from([(player, profile)])),
            )?;
            lines += 1;
        }
        for record in self.matches.values() {
            write_line(&mut out, &Line::Opened([record]))?;
            lines += 1;
        }
        out.into_inner()
            .map_err(|error| error.into_error())?
            .sync_all()?;
        self.file = None; // Windows cannot replace a file that is open.
        let replaced = fs::rename(&temporary, path);
        self.file = Some(OpenOptions::new().append(true).create(true).open(path)?);
        replaced?;
        self.lines = lines;
        self.damaged = false;
        Ok(())
    }
}
#[async_trait]
impl PlayerProfileProvider for FileStore {
    async fn load(&self, player: PlayerId) -> Result<PlayerProfile, ProfileError> {
        let data = self.inner.data.lock();
        Ok(data.profiles.get(&player).cloned().unwrap_or_default())
    }
    async fn save(
        &self,
        player: PlayerId,
        expected: Option<PlayerProfile>,
        updated: PlayerProfile,
    ) -> Result<(), ProfileError> {
        if let Some(expected) = expected {
            if self.load(player).await? != expected {
                return Err(ProfileError::Conflict);
            }
        }
        self.commit(&Changes {
            profiles: BTreeMap::from([(player, updated)]),
            ..Default::default()
        })
        .await
    }
    async fn commit(&self, changes: &Changes) -> Result<(), ProfileError> {
        self.inner
            .commit(changes)
            .map_err(|error| ProfileError::Unavailable(error.to_string()))
    }
    fn copy(&self) -> io::Result<Vec<u8>> {
        // Written down outside of the lock, the authority waits for it.
        let profiles = self.inner.data.lock().profiles.clone();
        let mut out = Vec::new();
        for (player, mut profile) in profiles {
            profile.last_match = None;
            write_line(
                &mut out,
                &Line::Profiles(BTreeMap::from([(&player, &profile)])),
            )?;
        }
        Ok(out)
    }
    fn open_matches(&self) -> Vec<MatchRecord> {
        self.inner.data.lock().matches.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{components::QueueMode, id::ServerId};

    fn profile(rating: i32) -> PlayerProfile {
        let mut profile = PlayerProfile::default();
        profile.ratings.insert(QueueMode::FiveVsFive, rating);
        profile
    }
    fn record() -> MatchRecord {
        MatchRecord {
            id: MatchId::new(),
            server: ServerId::new(),
            mode: QueueMode::OneVsOne,
            teams: vec![vec![PlayerId::new()], vec![PlayerId::new()]],
            bots: vec![],
            parties: BTreeMap::new(),
            tickets: vec![],
            endpoint: "game".into(),
            shared_token: "t".into(),
            player_tokens: BTreeMap::new(),
            started_at_ms: 7,
        }
    }
    fn changes(player: PlayerId, rating: i32) -> Changes {
        Changes {
            profiles: BTreeMap::from([(player, profile(rating))]),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn content_survives_reopening() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("deep/state.jsonl");
        let (player, running, finished) = (PlayerId::new(), record(), record());
        {
            let store = FileStore::open(&path).unwrap();
            store
                .commit(&Changes {
                    opened: vec![running.clone(), finished.clone()],
                    ..Default::default()
                })
                .await
                .unwrap();
            let mut step = changes(player, 1234);
            step.closed.push(finished.id);
            store.commit(&step).await.unwrap();
        }
        let store = FileStore::open(&path).unwrap();
        assert_eq!(store.load(player).await.unwrap(), profile(1234));
        assert_eq!(store.open_matches(), [running]);
        assert_eq!(
            store.load(PlayerId::new()).await.unwrap(),
            PlayerProfile::default()
        );
    }
    #[tokio::test]
    async fn half_a_last_line_is_dropped_and_other_damage_is_refused() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("state.jsonl");
        let player = PlayerId::new();
        {
            let store = FileStore::open(&path).unwrap();
            store.commit(&changes(player, 1100)).await.unwrap();
            store.commit(&changes(player, 1200)).await.unwrap();
        }
        let whole = fs::read(&path).unwrap();
        for cut in 1..whole.len() / 2 {
            fs::write(&path, &whole[..whole.len() - cut]).unwrap();
            let rating = FileStore::open(&path)
                .unwrap()
                .load(player)
                .await
                .unwrap()
                .ratings[&QueueMode::FiveVsFive];
            assert!([1000, 1100].contains(&rating), "cut {cut} gave {rating}");
        }
        let mut damaged = b"{\"profiles\": oops}\n".to_vec();
        damaged.extend(&whole);
        fs::write(&path, &damaged).unwrap();
        assert!(FileStore::open(&path).is_err());
        assert_eq!(
            fs::read(&path).unwrap(),
            damaged,
            "refusing must not touch the file"
        );
    }
    #[tokio::test]
    async fn history_is_compacted() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("state.jsonl");
        let store = FileStore::open(&path).unwrap();
        let player = PlayerId::new();
        for rating in 0..(HISTORY_LINES as i32 + 50) {
            store.commit(&changes(player, rating)).await.unwrap();
        }
        assert!(fs::metadata(&path).unwrap().len() < 50_000);
        drop(store);
        let last = FileStore::open(&path).unwrap().load(player).await.unwrap();
        assert_eq!(last, profile(HISTORY_LINES as i32 + 49));
    }
}
