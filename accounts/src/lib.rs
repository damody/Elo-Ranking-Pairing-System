//! Accounts with an email address and a password for the matchmaking server.
//!
//! Neither is stored: the address only as a keyed fingerprint, the password only as an
//! Argon2id hash that also needs the server key. The design and what it does not protect
//! against is in `docs/plans/2026-12-25-matchmaking/accounts-security.md` of the game.
#![forbid(unsafe_code)]

pub mod backup;
pub mod email;
pub mod export;
pub mod grpc;
pub mod keys;
pub mod limits;
pub mod mail;
pub mod names;
pub mod password;
mod store;

use backup::Backups;
use email::Email;
use keys::Keys;
use limits::{Limits, Rule};
use mail::{Mail, Mailer, Purpose};
use password::{Cost, Hasher};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    path::Path,
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
    time::Duration,
};
use store::Store;
use thiserror::Error;
use uuid::Uuid;
use zeroize::Zeroizing;

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
/// A login nobody used for this long is over.
pub const LOGIN_IDLE_MS: u64 = 30 * DAY;
/// No login lasts longer than this.
pub const LOGIN_LONGEST_MS: u64 = 180 * DAY;
/// Devices logged in at a time; the oldest one is logged out.
pub const LOGINS_PER_ACCOUNT: usize = 10;
pub const CODE_LIFETIME_MS: u64 = 15 * MINUTE;
/// Wrong guesses a code survives, over all sources. With eight digits that is one chance in a
/// million; a low number would let anybody spoil somebody else's code.
const CODE_ATTEMPTS: u32 = 100;
const CODE_DIGITS: usize = 8;
/// A name stays at least this long.
pub const NAME_KEPT_MS: u64 = 30 * DAY;
/// Codes waiting at a time; more would only come from an attack.
const CODES: usize = 100_000;

/// "Here" is one address from one source. A try is given back when it was no wrong guess.
mod rules {
    use super::*;
    pub const LOGIN_HERE: Rule = Rule::new("login-here", 5, 15 * MINUTE);
    pub const LOGIN_SOURCE: Rule = Rule::new("login-source", 30, 15 * MINUTE);
    /// Not for sources where the player logged in lately, or anybody could lock them out.
    pub const LOGIN_ACCOUNT: Rule = Rule::new("login-account", 50, HOUR);
    pub const NAME_PLAYER: Rule = Rule::new("name-player", 20, 10 * MINUTE);
    pub const LOGGED_IN_HERE: Rule = Rule::new("logged-in-here", 1, 30 * DAY);
    pub const PASSWORD_AGAIN: Rule = Rule::new("password-again", 5, 15 * MINUTE);
    pub const CODE_HERE: Rule = Rule::new("code-here", 5, 15 * MINUTE);
    pub const CODE_SOURCE: Rule = Rule::new("code-source", 30, 15 * MINUTE);
    /// Password hashing is expensive, so right answers count here too.
    pub const WORK_SOURCE: Rule = Rule::new("work-source", 60, MINUTE);
    pub const WORK_PLAYER: Rule = Rule::new("work-player", 10, MINUTE);
    /// Per mailbox and purpose, so that sign-up requests cannot use up the resets.
    pub const MAIL_MINUTE: Rule = Rule::new("mail-minute", 1, MINUTE);
    pub const MAIL_HERE: Rule = Rule::new("mail-here", 5, DAY);
    pub const MAIL_DAY: Rule = Rule::new("mail-day", 10, DAY);
    pub const MAIL_SOURCE: Rule = Rule::new("mail-source", 20, HOUR);
}

/// None of these messages contains an address, a password, a code or a token.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("this is not an email address")]
    Email,
    #[error("{0}")]
    WeakPassword(&'static str),
    /// Also for an address without an account, so that nobody can find out who plays.
    #[error("players under 13 cannot sign up")]
    TooYoung,
    #[error("players from 13 to 17 need the consent of a guardian")]
    GuardianNeeded,
    #[error("the email address or the password is wrong")]
    WrongLogin,
    #[error("the password is wrong")]
    WrongPassword,
    #[error("the code is wrong or has expired")]
    WrongCode,
    #[error("the login has expired")]
    LoginExpired,
    #[error("too many attempts")]
    TooMany { retry_after_seconds: u64 },
    #[error("the name is too short or too long")]
    NameLength,
    #[error("the name holds characters that are not allowed")]
    NameCharacters,
    #[error("the name is not allowed")]
    NameBlocked,
    #[error("another player has this name or one that looks the same")]
    NameTaken,
    #[error("the name was changed less than 30 days ago")]
    NameTooSoon { retry_after_seconds: u64 },
    #[error("the server is busy")]
    Busy,
    #[error("sign-up is not open: the server cannot send mail")]
    NoMail,
    #[error("accounts are unavailable")]
    Storage,
}

/// What is known of a player's age: how it was when they were asked, never a date of birth.
/// There is nothing for younger players, because nothing is stored of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Age {
    /// From 13 to 17; the player says that a guardian agreed. Nobody has checked it.
    TeenGuardianAgreed,
    Adult,
}
impl From<names::Problem> for Error {
    fn from(problem: names::Problem) -> Self {
        match problem {
            names::Problem::Length => Self::NameLength,
            names::Problem::Characters => Self::NameCharacters,
            names::Problem::Blocked => Self::NameBlocked,
        }
    }
}
/// Hashes, dates and an encrypted address; `Debug` is still not implemented.
#[derive(Clone, Serialize, Deserialize)]
struct Account {
    player: Uuid,
    /// Keyed fingerprint of the address.
    email: String,
    /// The address itself, encrypted. Accounts from before it was kept get it at their next
    /// login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    address: Option<String>,
    password: String,
    /// Nothing for accounts from before it was asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    age: Option<Age>,
    /// Nothing until the player chooses one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<Name>,
    created_day: u64,
    #[serde(default)]
    logins: Vec<LoginRecord>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Name {
    text: String,
    since_ms: u64,
}
/// What a player is called, and from when on that can be changed (0: now).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NameState {
    pub name: Option<String>,
    pub next_change_ms: u64,
}
impl NameState {
    fn of(account: &Account) -> Self {
        let name = account.name.as_ref();
        Self {
            name: name.map(|name| name.text.clone()),
            next_change_ms: name.map_or(0, |name| name.since_ms + NAME_KEPT_MS),
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct LoginRecord {
    /// SHA-256 of the token.
    token: String,
    created_ms: u64,
    used_ms: u64,
}
impl LoginRecord {
    fn alive(&self, now: u64) -> bool {
        now.saturating_sub(self.used_ms) < LOGIN_IDLE_MS
            && now.saturating_sub(self.created_ms) < LOGIN_LONGEST_MS
    }
}
struct Code {
    code: Zeroizing<String>,
    expires_ms: u64,
    attempts: u32,
}

/// What a player gets for a correct password. The token is a secret.
pub struct Login {
    pub player: Uuid,
    pub token: String,
    pub expires_ms: u64,
    /// The account is from before the age was asked.
    pub age_needed: bool,
}

/// The live logins by token fingerprint. Checked for every new connection, so it never waits
/// for the disk.
#[derive(Default)]
struct Index {
    logins: HashMap<String, (Uuid, LoginRecord)>,
    /// Players whose logins were used on a new day; written with the next [`Accounts::flush`].
    used: HashSet<Uuid>,
    /// Players whose age was never asked. They cannot queue.
    ageless: HashSet<Uuid>,
    names: HashMap<Uuid, String>,
}
/// Everything that is stored. Only touched on threads that may wait for the disk.
struct Vault {
    store: Store,
    index: Arc<RwLock<Index>>,
}
impl Vault {
    fn put(&mut self, mut account: Account, sync: bool) -> Result<(), Error> {
        {
            let index = self.index.read().unwrap_or_else(PoisonError::into_inner);
            for login in &mut account.logins {
                if let Some((_, known)) = index.logins.get(&login.token) {
                    login.used_ms = login.used_ms.max(known.used_ms);
                }
            }
        }
        self.store.put(account.clone(), sync)?;
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        index
            .logins
            .retain(|_, (player, _)| *player != account.player);
        if account.age.is_none() {
            index.ageless.insert(account.player);
        } else {
            index.ageless.remove(&account.player);
        }
        if let Some(name) = account.name {
            index.names.insert(account.player, name.text);
        }
        for login in account.logins {
            index
                .logins
                .insert(login.token.clone(), (account.player, login));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// Per purpose, over all players; protects the mail bill and the sender's reputation.
    pub mails_per_day: u32,
    pub cost: Cost,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            mails_per_day: 500,
            cost: Cost::default(),
        }
    }
}
/// What one password check should take: long enough to make guessing expensive, short enough
/// for the player.
pub const CHECK_TIME: std::ops::RangeInclusive<Duration> =
    Duration::from_millis(100)..=Duration::from_millis(300);

pub struct Accounts {
    vault: Arc<Mutex<Vault>>,
    index: Arc<RwLock<Index>>,
    backups: Arc<Mutex<Option<Backups>>>,
    limits: Mutex<Limits>,
    /// By address fingerprint and purpose. Lost in a restart; players ask for a new one, which
    /// the stored limits count as usual.
    codes: Mutex<HashMap<(String, Purpose), Code>>,
    blocked_names: Arc<Mutex<names::Blocklist>>,
    keys: Keys,
    hasher: Hasher,
    mailer: Option<Arc<dyn Mailer>>,
    mails_per_day: u32,
    check_time: Duration,
    clock: Box<dyn Fn() -> u64 + Send + Sync>,
}
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
fn for_player(id: &str, player: Uuid) -> String {
    format!("{id}|{player}")
}
fn about(purpose: Purpose) -> &'static str {
    match purpose {
        Purpose::Register => "register",
        Purpose::ResetPassword => "reset",
        Purpose::ChangeEmail => "change",
    }
}

impl Accounts {
    /// Opens or creates the accounts file and its key file. Without a mailer nobody can sign
    /// up or reset a password, but everybody can log in.
    pub fn open(
        path: &Path,
        key_path: &Path,
        mailer: Option<Arc<dyn Mailer>>,
        settings: Settings,
    ) -> anyhow::Result<Self> {
        let clock = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64
        };
        Self::with_clock(path, key_path, mailer, settings, Box::new(clock))
    }
    pub fn with_clock(
        path: &Path,
        key_path: &Path,
        mailer: Option<Arc<dyn Mailer>>,
        settings: Settings,
        clock: Box<dyn Fn() -> u64 + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let keys = Keys::open(key_path, !path.exists())?;
        let store = Store::open(path, clock())?;
        anyhow::ensure!(
            store.accounts().all(|a| keys.knows_email(&a.email)),
            "the accounts file belongs to another key file, or an email key still in use is missing"
        );
        let old = |a: &&Account| keys.outdated(&a.email, &a.password);
        let lost = |a: &&Account| !keys.knows_password(&a.password);
        let (old, lost) = (
            store.accounts().filter(old).count(),
            store.accounts().filter(lost).count(),
        );
        if old > 0 {
            tracing::warn!(
                old,
                "accounts still need an older key; keep it in the key file"
            );
        }
        if lost > 0 {
            tracing::warn!(
                lost,
                "accounts lost their password key and need a reset by mail"
            );
        }
        // Next to the accounts and under the same lock.
        let limits = Limits::open(&path.with_extension("limits"), keys.limits(), clock())?;
        let hasher = Hasher::new(keys.password(), settings.cost)?;
        let check_time = hasher.measure()?;
        let ms = check_time.as_millis() as u64;
        tracing::info!(ms, cost = ?settings.cost, "time of one password check");
        if check_time < *CHECK_TIME.start() {
            tracing::warn!(
                ms,
                "password checks are too cheap; raise password_memory_kib"
            );
        } else if check_time > *CHECK_TIME.end() {
            tracing::warn!(ms, "password checks are slow on this machine");
        }
        let logins = store
            .accounts()
            .flat_map(|account| account.logins.iter().map(|login| (account.player, login)))
            .map(|(player, login)| (login.token.clone(), (player, login.clone())))
            .collect();
        let ageless = |a: &&Account| a.age.is_none();
        let index = Arc::new(RwLock::new(Index {
            logins,
            used: HashSet::new(),
            ageless: store.accounts().filter(ageless).map(|a| a.player).collect(),
            names: store
                .accounts()
                .filter_map(|a| Some((a.player, a.name.as_ref()?.text.clone())))
                .collect(),
        }));
        Ok(Self {
            hasher,
            check_time,
            keys,
            vault: Arc::new(Mutex::new(Vault {
                store,
                index: index.clone(),
            })),
            index,
            backups: Arc::default(),
            blocked_names: Arc::default(),
            limits: Mutex::new(limits),
            codes: Mutex::default(),
            mailer,
            mails_per_day: settings.mails_per_day,
            clock,
        })
    }
    /// Words that are refused in new names. Names chosen before stay.
    pub fn set_blocked_names(&self, list: names::Blocklist) {
        *lock(&self.blocked_names) = list;
    }
    pub fn set_backups(&self, backups: Backups) {
        *lock(&self.backups) = Some(backups);
    }
    /// Makes the backup of the day if it is due, and deletes those that are too old. Call it
    /// about once a minute; `play` gives what the matchmaking has stored.
    pub fn back_up(&self, play: impl FnOnce() -> anyhow::Result<Vec<u8>>) {
        let now = self.now();
        let mut backups = lock(&self.backups);
        let Some(backups) = backups.as_mut() else {
            return;
        };
        if let Err(error) = backups.expire(now) {
            tracing::error!(%error, "old backups could not be deleted");
        }
        if !backups.due(now) {
            return;
        }
        let made = || {
            let accounts = lock(&self.vault).store.copy()?;
            backups.write(now, &accounts, &Zeroizing::new(play()?))
        };
        match { made }() {
            Ok(()) => tracing::info!("the accounts were backed up"),
            Err(error) => tracing::error!(%error, "THE ACCOUNTS COULD NOT BE BACKED UP"),
        }
    }
    /// How long one password check takes on this machine; should be within [`CHECK_TIME`].
    pub fn check_time(&self) -> Duration {
        self.check_time
    }
    fn now(&self) -> u64 {
        (self.clock)()
    }
    /// Runs a step on the stored accounts away from the network threads. Once started it is
    /// finished even if the caller goes away.
    async fn stored<T: Send + 'static>(
        &self,
        step: impl FnOnce(&mut Vault) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let vault = self.vault.clone();
        tokio::task::spawn_blocking(move || step(&mut lock(&vault)))
            .await
            .map_err(|_| Error::Storage)?
    }
    /// Uses up one try of every rule, or none of any.
    fn take(&self, tries: &[(Rule, &[&str])]) -> Result<(), Error> {
        let now = self.now();
        let mut limits = lock(&self.limits);
        for (rule, about) in tries {
            limits.check(*rule, about, now)?;
        }
        for (rule, about) in tries {
            limits.take(*rule, about, now)?;
        }
        Ok(())
    }
    fn give_back(&self, tries: &[(Rule, &[&str])]) {
        let mut limits = lock(&self.limits);
        for (rule, about) in tries {
            limits.give_back(*rule, about);
        }
    }

    /// Sends a code to the address. The answer is the same whether or not it has an account.
    pub async fn request_code(
        &self,
        email: &str,
        purpose: Purpose,
        source: Option<IpAddr>,
    ) -> Result<(), Error> {
        let email = Email::parse(email).ok_or(Error::Email)?;
        self.send_code(email, purpose, None, source).await
    }
    /// With a player, the code is only good for them.
    async fn send_code(
        &self,
        email: Email,
        purpose: Purpose,
        player: Option<Uuid>,
        source: Option<IpAddr>,
    ) -> Result<(), Error> {
        let mailer = self.mailer.clone().ok_or(Error::NoMail)?;
        let id = self.keys.email(&email);
        // Aliases of one mailbox share its allowance.
        let mailbox = self.keys.email(&email.mailbox());
        let source = limits::source(source);
        let kind = about(purpose);
        self.take(&[
            (rules::MAIL_SOURCE, &[&source]),
            (rules::MAIL_MINUTE, &[&mailbox, kind]),
            (rules::MAIL_HERE, &[&mailbox, kind, &source]),
            (rules::MAIL_DAY, &[&mailbox, kind]),
        ])?;
        let known = {
            let ids = self.keys.emails(&email);
            self.stored(move |vault| Ok(vault.store.by_email(&ids).map(|a| a.player)))
                .await?
        };
        let taken = known.is_some() && known != player;
        if purpose == Purpose::ResetPassword && !taken {
            // Nothing to tell a stranger whose address somebody typed.
            return Ok(());
        }
        // Counted only for mails that are sent, or unknown addresses would use it up.
        let everybody = Rule::new("mail-everybody", self.mails_per_day, DAY);
        self.take(&[(everybody, &[kind])])?;
        let id = player.map_or(id.clone(), |player| for_player(&id, player));
        let mail = if purpose != Purpose::ResetPassword && taken {
            Mail::AlreadyRegistered
        } else {
            Mail::code(purpose, self.code(id, purpose)?)
        };
        // Queued by the mailer, so the time taken does not tell the cases apart.
        mailer.send(email, mail);
        Ok(())
    }
    /// The code to send. One that is still good is sent again: a stranger's request must not
    /// make the owner's mail worthless.
    fn code(&self, id: String, purpose: Purpose) -> Result<String, Error> {
        let now = self.now();
        let mut codes = lock(&self.codes);
        if let Some(code) = codes.get_mut(&(id.clone(), purpose)) {
            if code.expires_ms > now {
                code.expires_ms = now + CODE_LIFETIME_MS;
                return Ok(code.code.to_string());
            }
        }
        if codes.len() >= CODES {
            codes.retain(|_, code| code.expires_ms > now);
            if codes.len() >= CODES {
                return Err(Error::Busy);
            }
        }
        let digits = keys::digits(CODE_DIGITS).map_err(|_| Error::Storage)?;
        let code = Code {
            code: Zeroizing::new(digits.clone()),
            expires_ms: now + CODE_LIFETIME_MS,
            attempts: 0,
        };
        codes.insert((id, purpose), code);
        Ok(digits)
    }
    /// Uses up a code. Wrong guesses count against the code and against the source.
    fn redeem(&self, id: &str, purpose: Purpose, code: &str, source: &str) -> Result<(), Error> {
        let tries: [(Rule, &[&str]); 2] = [
            (rules::CODE_SOURCE, &[source]),
            (rules::CODE_HERE, &[id, source]),
        ];
        self.take(&tries)?;
        let now = self.now();
        let mut codes = lock(&self.codes);
        let key = (id.to_owned(), purpose);
        let known = codes.get_mut(&key).ok_or(Error::WrongCode)?;
        known.attempts += 1;
        let digits: Zeroizing<String> =
            Zeroizing::new(code.chars().filter(|c| !c.is_whitespace()).collect());
        let right = known.expires_ms > now
            && known.attempts <= CODE_ATTEMPTS
            && self.keys.same(known.code.as_bytes(), digits.as_bytes());
        if right || known.attempts >= CODE_ATTEMPTS || known.expires_ms <= now {
            codes.remove(&key);
        }
        drop(codes);
        if !right {
            return Err(Error::WrongCode);
        }
        self.give_back(&tries);
        Ok(())
    }
    pub async fn register(
        &self,
        email: &str,
        code: &str,
        password: &str,
        age: Age,
        source: Option<IpAddr>,
    ) -> Result<Login, Error> {
        let email = Email::parse(email).ok_or(Error::Email)?;
        password::check(password, &email)?;
        let id = self.keys.email(&email);
        let source = limits::source(source);
        self.take(&[(rules::WORK_SOURCE, &[&source])])?;
        // A place first: a busy server must not cost the player their code.
        let place = self.hasher.place()?;
        self.redeem(&id, Purpose::Register, code, &source)?;
        let password = self.hasher.hash(place, password).await?;
        let now = self.now();
        let ids = self.keys.emails(&email);
        let address = Some(self.sealed(&email)?);
        self.stored(move |vault| {
            if vault.store.by_email(&ids).is_some() {
                return Err(Error::WrongCode);
            }
            let mut account = Account {
                player: Uuid::new_v4(),
                email: id,
                address,
                password,
                age: Some(age),
                name: None,
                created_day: now / DAY,
                logins: Vec::new(),
            };
            let login = add_login(&mut account, now)?;
            vault.put(account, true)?;
            Ok(login)
        })
        .await
    }
    /// Sets a new password and logs every device out, then this one in.
    pub async fn reset_password(
        &self,
        email: &str,
        code: &str,
        password: &str,
        source: Option<IpAddr>,
    ) -> Result<Login, Error> {
        let email = Email::parse(email).ok_or(Error::Email)?;
        password::check(password, &email)?;
        let id = self.keys.email(&email);
        let source = limits::source(source);
        self.take(&[(rules::WORK_SOURCE, &[&source])])?;
        let place = self.hasher.place()?;
        self.redeem(&id, Purpose::ResetPassword, code, &source)?;
        let password = self.hasher.hash(place, password).await?;
        let now = self.now();
        let (ids, current) = (self.keys.emails(&email), id.clone());
        let address = Some(self.sealed(&email)?);
        let login = self
            .stored(move |vault| {
                let account = vault.store.by_email(&ids).cloned();
                let mut account = account.ok_or(Error::WrongCode)?;
                account.email = current;
                account.address = address;
                account.password = password;
                account.logins.clear();
                let login = add_login(&mut account, now)?;
                vault.put(account, true)?;
                Ok(login)
            })
            .await?;
        let mut limits = lock(&self.limits);
        limits.forget(rules::LOGIN_HERE, &[&id, &source]);
        limits.note(rules::LOGGED_IN_HERE, &[&id, &source], now);
        Ok(login)
    }
    pub async fn login(
        &self,
        email: &str,
        password: &str,
        source: Option<IpAddr>,
    ) -> Result<Login, Error> {
        let email = Email::parse(email).ok_or(Error::Email)?;
        let id = self.keys.email(&email);
        let source = limits::source(source);
        let here: &[&str] = &[&id, &source];
        let known_here = lock(&self.limits).noted(rules::LOGGED_IN_HERE, here, self.now());
        let by_source: &[&str] = &[&source];
        let by_account: &[&str] = &[&id];
        let mut tries = vec![(rules::LOGIN_HERE, here), (rules::LOGIN_SOURCE, by_source)];
        if !known_here {
            tries.push((rules::LOGIN_ACCOUNT, by_account));
        }
        // Counted before the slow check, or many guesses at once would all get through.
        self.take(&tries)?;
        let result = match self.take(&[(rules::WORK_SOURCE, by_source)]) {
            Ok(()) => self.log_in(&email, password).await,
            Err(error) => Err(error),
        };
        if !matches!(result, Err(Error::WrongLogin)) {
            self.give_back(&tries);
        }
        if result.is_ok() {
            lock(&self.limits).note(rules::LOGGED_IN_HERE, here, self.now());
        }
        result
    }
    async fn log_in(&self, email: &Email, password: &str) -> Result<Login, Error> {
        let place = self.hasher.place()?;
        let ids = self.keys.emails(email);
        let known = self
            .stored(move |vault| Ok(vault.store.by_email(&ids).map(|a| a.password.clone())))
            .await?;
        let right = self.hasher.verify(place, password, known.clone()).await?;
        let known = known.filter(|_| right).ok_or(Error::WrongLogin)?;
        let renewed = if self.hasher.outdated(&known) {
            Some(self.hasher.hash(self.hasher.place()?, password).await?)
        } else {
            None
        };
        let now = self.now();
        let (ids, current) = (self.keys.emails(email), self.keys.email(email));
        let address = Some(self.sealed(email)?);
        self.stored(move |vault| {
            // The password may have been changed or the account deleted meanwhile.
            let account = vault.store.by_email(&ids).cloned();
            let mut account = account
                .filter(|account| account.password == known)
                .ok_or(Error::WrongLogin)?;
            account.password = renewed.unwrap_or(known);
            account.email = current;
            account.address = address;
            let login = add_login(&mut account, now)?;
            vault.put(account, true)?;
            Ok(login)
        })
        .await
    }
    fn sealed(&self, email: &Email) -> Result<String, Error> {
        self.keys.seal(email).map_err(|_| Error::Storage)
    }
    /// Where to write to a player, for the server's own letters only: no request returns it.
    /// Nothing for an unknown player, or one who has not logged in since addresses are kept.
    pub async fn address(&self, player: Uuid) -> Result<Option<Email>, Error> {
        let account = self
            .stored(move |vault| Ok(vault.store.by_player(player).cloned()))
            .await?;
        let Some((sealed, id)) = account.and_then(|a| Some((a.address?, a.email))) else {
            return Ok(None);
        };
        let email = self.keys.unseal(&sealed, &id);
        if email.is_none() {
            tracing::error!(%player, "the stored address of an account is damaged");
        }
        Ok(email)
    }
    /// The player behind a login token. Never waits for the disk.
    pub fn player(&self, token: &str) -> Result<Uuid, Error> {
        let now = self.now();
        let token = keys::fingerprint(token);
        let (player, used_ms) = {
            let index = self.index.read().unwrap_or_else(PoisonError::into_inner);
            let (player, login) = index.logins.get(&token).ok_or(Error::LoginExpired)?;
            if !login.alive(now) {
                return Err(Error::LoginExpired);
            }
            (*player, login.used_ms)
        };
        if now.saturating_sub(used_ms) >= DAY {
            let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
            if let Some((_, login)) = index.logins.get_mut(&token) {
                login.used_ms = now;
                index.used.insert(player);
            }
        }
        Ok(player)
    }
    /// Whether the account is from before the age was asked. Never waits for the disk.
    pub fn age_needed(&self, player: Uuid) -> bool {
        let index = self.index.read().unwrap_or_else(PoisonError::into_inner);
        index.ageless.contains(&player)
    }
    /// Stores the age of an account that has none. What was once told stays.
    pub async fn tell_age(&self, token: &str, age: Age) -> Result<(), Error> {
        let player = self.player(token)?;
        if !self.age_needed(player) {
            return Ok(());
        }
        self.stored(move |vault| {
            let account = vault.store.by_player(player).cloned();
            let mut account = account.ok_or(Error::LoginExpired)?;
            if account.age.is_none() {
                account.age = Some(age);
                vault.put(account, true)?;
            }
            Ok(())
        })
        .await
    }
    pub fn name(&self, player: Uuid) -> Option<String> {
        let index = self.index.read().unwrap_or_else(PoisonError::into_inner);
        index.names.get(&player).cloned()
    }
    pub async fn name_state(&self, token: &str) -> Result<NameState, Error> {
        let player = self.player(token)?;
        self.stored(move |vault| {
            let account = vault.store.by_player(player);
            account.map(NameState::of).ok_or(Error::LoginExpired)
        })
        .await
    }
    /// Gives a player the name, unless somebody else has it or one that looks the same. The
    /// first one is chosen at any time, the next after [`NAME_KEPT_MS`]. The old one is free
    /// for others at once.
    pub async fn rename(&self, token: &str, text: &str) -> Result<NameState, Error> {
        let player = self.player(token)?;
        self.take(&[(rules::NAME_PLAYER, &[&player.to_string()])])?;
        let text = names::parse(text)?;
        let (blocked, now) = (self.blocked_names.clone(), self.now());
        self.stored(move |vault| {
            let account = vault.store.by_player(player).cloned();
            let mut account = account.ok_or(Error::LoginExpired)?;
            if account.name.as_ref().is_some_and(|name| name.text == text) {
                return Ok(NameState::of(&account));
            }
            let wait = NameState::of(&account).next_change_ms.saturating_sub(now);
            if wait > 0 {
                return Err(Error::NameTooSoon {
                    retry_after_seconds: wait.div_ceil(1000),
                });
            }
            {
                let mut blocked = lock(&blocked);
                blocked.refresh();
                blocked.check(&text)?;
            }
            if vault.store.name_taken(&names::key(&text), player) {
                return Err(Error::NameTaken);
            }
            account.name = Some(Name {
                text,
                since_ms: now,
            });
            let state = NameState::of(&account);
            vault.put(account, true)?;
            Ok(state)
        })
        .await
    }
    /// Stores which logins were used lately, and once a day takes out of the files what is over
    /// or was replaced: logins, old passwords, attempts. Call it about once a minute; a crash
    /// before it only makes a login end up to a day early.
    pub fn flush(&self) {
        if let Some(mailer) = &self.mailer {
            mailer.tidy();
        }
        let mut vault = lock(&self.vault);
        let used = {
            let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut index.used)
        };
        for player in used {
            if let Some(account) = vault.store.by_player(player).cloned() {
                // A failure is logged where it happens, and tomorrow is another day.
                let _ = vault.put(account, false);
            }
        }
        let now = self.now();
        if vault.store.tidy(now) {
            let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
            index.logins.retain(|_, (_, login)| login.alive(now));
            lock(&self.limits).tidy(now);
        }
    }
    /// Checks token and password of a sensitive request; returns the account it was for.
    async fn confirm(
        &self,
        token: &str,
        password: &str,
        source: Option<IpAddr>,
    ) -> Result<Account, Error> {
        let player = self.player(token)?;
        let (id, source) = (player.to_string(), limits::source(source));
        self.take(&[
            (rules::WORK_SOURCE, &[&source]),
            (rules::WORK_PLAYER, &[&id]),
        ])?;
        let tries: [(Rule, &[&str]); 1] = [(rules::PASSWORD_AGAIN, &[&id])];
        self.take(&tries)?;
        let result = async {
            let place = self.hasher.place()?;
            let account = self
                .stored(move |vault| {
                    let account = vault.store.by_player(player).cloned();
                    account.ok_or(Error::LoginExpired)
                })
                .await?;
            let known = Some(account.password.clone());
            if self.hasher.verify(place, password, known).await? {
                Ok(account)
            } else {
                Err(Error::WrongPassword)
            }
        }
        .await;
        if !matches!(result, Err(Error::WrongPassword)) {
            self.give_back(&tries);
        }
        result
    }
    /// Logs every device out and returns a new login for this one.
    pub async fn change_password(
        &self,
        token: &str,
        old: &str,
        new: &str,
        source: Option<IpAddr>,
    ) -> Result<Login, Error> {
        password::check_alone(new)?;
        let before = self.confirm(token, old, source).await?;
        // The fingerprint is enough to recognise the address itself.
        if Email::parse(new).is_some_and(|email| self.keys.emails(&email).contains(&before.email)) {
            return Err(password::LIKE_THE_ADDRESS);
        }
        let password = self.hasher.hash(self.hasher.place()?, new).await?;
        let now = self.now();
        self.stored(move |vault| {
            let account = vault.store.by_player(before.player).cloned();
            let mut account = account
                .filter(|account| account.password == before.password)
                .ok_or(Error::WrongPassword)?;
            account.password = password;
            account.logins.clear();
            let login = add_login(&mut account, now)?;
            vault.put(account, true)?;
            Ok(login)
        })
        .await
    }
    /// Sends a code to an address the player wants to use from now on. The answer does not tell
    /// whether that already has an account.
    pub async fn request_email_change(
        &self,
        token: &str,
        password: &str,
        new: &str,
        source: Option<IpAddr>,
    ) -> Result<(), Error> {
        let email = Email::parse(new).ok_or(Error::Email)?;
        let player = self.confirm(token, password, source).await?.player;
        password::check(password, &email)?;
        self.send_code(email, Purpose::ChangeEmail, Some(player), source)
            .await
    }
    /// Player, password and logins stay the same. The old address gets a letter.
    pub async fn change_email(
        &self,
        token: &str,
        new: &str,
        code: &str,
        source: Option<IpAddr>,
    ) -> Result<(), Error> {
        let email = Email::parse(new).ok_or(Error::Email)?;
        let player = self.player(token)?;
        let (id, source) = (self.keys.email(&email), limits::source(source));
        self.redeem(
            &for_player(&id, player),
            Purpose::ChangeEmail,
            code,
            &source,
        )?;
        let (ids, current) = (self.keys.emails(&email), id.clone());
        let address = Some(self.sealed(&email)?);
        let before = self
            .stored(move |vault| {
                if vault
                    .store
                    .by_email(&ids)
                    .is_some_and(|a| a.player != player)
                {
                    return Err(Error::WrongCode);
                }
                let before = vault.store.by_player(player).cloned();
                let before = before.ok_or(Error::LoginExpired)?;
                let mut account = before.clone();
                account.email = current;
                account.address = address;
                vault.put(account, true)?;
                vault.store.drop_history();
                Ok(before)
            })
            .await?;
        // They logged in from here before, only under the other address.
        lock(&self.limits).note(rules::LOGGED_IN_HERE, &[&id, &source], self.now());
        let old = before
            .address
            .and_then(|sealed| self.keys.unseal(&sealed, &before.email));
        if let (Some(mailer), Some(old)) = (&self.mailer, old) {
            if old.as_str() != email.as_str() {
                mailer.send(old, mail::Mail::EmailChanged);
            }
        }
        Ok(())
    }
    /// Everything stored about a player, as a document for them. `play` gets what the
    /// matchmaking knows.
    pub async fn export<E: From<Error>>(
        &self,
        token: &str,
        password: &str,
        source: Option<IpAddr>,
        play: impl AsyncFnOnce(Uuid) -> Result<export::Play, E>,
    ) -> Result<String, E> {
        let account = self.confirm(token, password, source).await?;
        let sealed = account.address.as_deref();
        let email = sealed.and_then(|sealed| self.keys.unseal(sealed, &account.email));
        let now = self.now();
        let document = export::Document {
            notes: export::NOTES,
            made: export::time(now),
            player: account.player.to_string(),
            email: email.map(|email| email.as_str().to_owned()),
            created: export::date(account.created_day),
            age: export::age(account.age),
            name: account.name.as_ref().map(|name| name.text.clone()),
            logins: account
                .logins
                .iter()
                .filter(|login| login.alive(now))
                .map(|login| export::Device {
                    since: export::time(login.created_ms),
                    used: export::time(login.used_ms),
                })
                .collect(),
            play: play(account.player).await?,
        };
        let text = serde_json::to_string_pretty(&document).map_err(|_| Error::Storage)?;
        Ok(text + "\n")
    }
    /// Ends this login or all of the account's. An unknown token is already logged out.
    pub async fn logout(&self, token: &str, everywhere: bool) -> Result<Option<Uuid>, Error> {
        let token = keys::fingerprint(token);
        let player = {
            let index = self.index.read().unwrap_or_else(PoisonError::into_inner);
            index.logins.get(&token).map(|(player, _)| *player)
        };
        let Some(player) = player else {
            return Ok(None);
        };
        self.stored(move |vault| {
            if let Some(mut account) = vault.store.by_player(player).cloned() {
                account
                    .logins
                    .retain(|login| !everywhere && login.token != token);
                vault.put(account, true)?;
            }
            Ok(Some(player))
        })
        .await
    }
    /// Checks a request to delete the account and returns the player to be deleted.
    pub async fn confirm_deletion(
        &self,
        token: &str,
        password: &str,
        source: Option<IpAddr>,
    ) -> Result<Uuid, Error> {
        Ok(self.confirm(token, password, source).await?.player)
    }
    /// Removes the account for good, also from the history in the file and from copies of
    /// mails.
    pub async fn delete(&self, player: Uuid) -> Result<(), Error> {
        let email = self.address(player).await?;
        // First, or a backup could bring the account back. Not within `stored`: `back_up` takes
        // the two locks the other way round.
        let (backups, now) = (self.backups.clone(), self.now());
        tokio::task::spawn_blocking(move || match lock(&backups).as_ref() {
            Some(backups) => backups.note_deleted(player, now),
            None => Ok(()),
        })
        .await
        .map_err(|_| Error::Storage)?
        .map_err(|error| {
            tracing::error!(kind = ?error.kind(), "a deletion could not be noted for the backups");
            Error::Storage
        })?;
        self.stored(move |vault| {
            let mut index = vault.index.write().unwrap_or_else(PoisonError::into_inner);
            index.logins.retain(|_, (owner, _)| *owner != player);
            index.ageless.remove(&player);
            index.names.remove(&player);
            drop(index);
            vault.store.delete(player)
        })
        .await?;
        if let (Some(mailer), Some(email)) = (&self.mailer, email) {
            mailer.forget(&email);
        }
        Ok(())
    }
}
impl Drop for Accounts {
    fn drop(&mut self) {
        self.flush();
    }
}

fn add_login(account: &mut Account, now: u64) -> Result<Login, Error> {
    account.logins.retain(|login| login.alive(now));
    account.logins.sort_by_key(|login| login.used_ms);
    while account.logins.len() >= LOGINS_PER_ACCOUNT {
        account.logins.remove(0);
    }
    let token = keys::token().map_err(|_| Error::Storage)?;
    account.logins.push(LoginRecord {
        token: keys::fingerprint(&token),
        created_ms: now,
        used_ms: now,
    });
    Ok(Login {
        player: account.player,
        token,
        expires_ms: now + LOGIN_LONGEST_MS,
        age_needed: account.age.is_none(),
    })
}

#[cfg(test)]
mod tests;
