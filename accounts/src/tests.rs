use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

const START: u64 = 2_000_000 * HOUR;
const EMAIL: &str = "player@example.com";
const GOOD: &str = "correct horse battery";
const NEW: &str = "another fine sentence";

/// Most tests are not about the cost of a hash.
const CHEAP: Settings = Settings {
    mails_per_day: 100,
    cost: Cost {
        memory_kib: 64,
        passes: 1,
    },
};

#[derive(Default)]
struct Letters(Mutex<Vec<(String, Mail)>>);
impl Mailer for Letters {
    fn send(&self, to: Email, mail: Mail) {
        self.0.lock().unwrap().push((to.as_str().to_owned(), mail));
    }
}
struct World {
    folder: tempfile::TempDir,
    clock: Arc<AtomicU64>,
    letters: Arc<Letters>,
    accounts: Accounts,
    elsewhere: Option<tempfile::TempDir>,
}
impl World {
    fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let clock = Arc::new(AtomicU64::new(START));
        let letters = Arc::new(Letters::default());
        let accounts = Self::open(&folder, &clock, &letters).unwrap();
        Self {
            folder,
            clock,
            letters,
            accounts,
            elsewhere: None,
        }
    }
    fn open(
        folder: &tempfile::TempDir,
        clock: &Arc<AtomicU64>,
        letters: &Arc<Letters>,
    ) -> anyhow::Result<Accounts> {
        let now = clock.clone();
        Accounts::with_clock(
            &folder.path().join("accounts.jsonl"),
            &folder.path().join("accounts.key"),
            Some(letters.clone()),
            CHEAP,
            Box::new(move || now.load(Ordering::Relaxed)),
        )
    }
    fn restart(&mut self) {
        self.close();
        self.accounts = Self::open(&self.folder, &self.clock, &self.letters).unwrap();
    }
    /// Lets go of the file like a server that stops; what remains is good for nothing.
    fn close(&mut self) {
        let other = tempfile::tempdir().unwrap();
        self.accounts = Self::open(&other, &self.clock, &self.letters).unwrap();
        self.elsewhere = Some(other);
    }
    fn file(&self) -> String {
        std::fs::read_to_string(self.folder.path().join("accounts.jsonl")).unwrap()
    }
    fn wait(&self, time: u64) {
        self.clock.fetch_add(time, Ordering::Relaxed);
    }
    /// The code in the last letter.
    fn code(&self) -> String {
        match self.letters.0.lock().unwrap().last() {
            Some((_, Mail::RegisterCode(code) | Mail::ResetCode(code) | Mail::ChangeCode(code))) => code.clone(),
            _ => panic!("no code was sent"),
        }
    }
    async fn ask(&self, email: &str, purpose: Purpose) -> Result<(), Error> {
        self.wait(MINUTE);
        self.accounts.request_code(email, purpose, from(1)).await
    }
    async fn enter(&self, email: &str) -> Login {
        self.accounts.login(email, GOOD, from(2)).await.ok().unwrap()
    }
    async fn join(&self, email: &str) -> Login {
        self.ask(email, Purpose::Register).await.unwrap();
        let code = self.code();
        let login = self.accounts.register(email, &code, GOOD, Age::Adult, from(1)).await;
        login.ok().unwrap()
    }
}
fn from(number: u8) -> Option<IpAddr> {
    Some(IpAddr::from([192, 0, 2, number]))
}
fn error<T>(result: Result<T, Error>) -> Error {
    result.err().expect("this must be refused")
}

#[tokio::test]
async fn sign_up_log_in_and_play_on_two_computers() {
    let mut world = World::new();
    let first = world.join(EMAIL).await;
    assert_eq!(world.accounts.player(&first.token), Ok(first.player));
    let second = world
        .accounts
        .login(" PLAYER@example.com", GOOD, from(2))
        .await;
    let second = second.ok().unwrap();
    assert_eq!(second.player, first.player);
    assert_ne!(second.token, first.token);
    world.restart();
    assert_eq!(world.accounts.player(&first.token), Ok(first.player));

    world.accounts.logout(&first.token, false).await.unwrap();
    assert_eq!(
        error(world.accounts.player(&first.token)),
        Error::LoginExpired
    );
    assert_eq!(world.accounts.player(&second.token), Ok(first.player));
    assert_eq!(world.accounts.logout(&first.token, false).await, Ok(None));
    world.accounts.logout(&second.token, true).await.unwrap();
    assert!(world.accounts.player(&second.token).is_err());
    world.restart();
    assert!(world.accounts.player(&second.token).is_err());
}
#[tokio::test]
async fn the_file_shows_no_address_password_code_or_token() {
    let world = World::new();
    let login = world.join(EMAIL).await;
    let code = world.code();
    let file = world.file();
    for secret in [EMAIL, "player@", "example.com", GOOD, &code, &login.token] {
        assert!(!file.contains(secret));
    }
    assert!(file.contains("$argon2id$"));
    assert!(file.contains("\"address\":"), "kept, but encrypted");
    // The fingerprint needs the key: a plain hash of the address is not in there either.
    assert!(!file.contains(&keys::fingerprint(EMAIL)));
}
#[tokio::test]
async fn the_address_is_kept_for_letters_and_follows_the_keys() {
    let mut world = World::new();
    let login = world.join(" Player@Example.com ").await;
    async fn address(world: &World, player: Uuid) -> Option<String> {
        let email = world.accounts.address(player).await.unwrap();
        email.map(|email| email.as_str().to_owned())
    }
    assert_eq!(address(&world, login.player).await.unwrap(), EMAIL);
    assert_eq!(address(&world, Uuid::new_v4()).await, None);
    let key = world.folder.path().join("accounts.key");
    Keys::renew(&key, keys::Kind::Email).unwrap();
    world.restart();
    assert_eq!(address(&world, login.player).await.unwrap(), EMAIL);
    let again = world.accounts.login(EMAIL, GOOD, from(1)).await;
    assert!(again.is_ok());
    // The old key is not needed any more.
    world.close();
    let all = std::fs::read_to_string(&key).unwrap();
    let mut lines: Vec<_> = all.lines().collect();
    let old = lines.iter().rposition(|line| line.starts_with("email"));
    lines.remove(old.unwrap());
    std::fs::write(&key, lines.join("\n")).unwrap();
    world.restart();
    assert_eq!(address(&world, login.player).await.unwrap(), EMAIL);

    // A file from before addresses were kept.
    let path = world.folder.path().join("accounts.jsonl");
    let file = world.file();
    world.close();
    let (before, rest) = file.split_once("\"address\":\"").unwrap();
    let (_, after) = rest.split_once("\",").unwrap();
    std::fs::write(&path, format!("{before}{after}")).unwrap();
    world.restart();
    assert_eq!(address(&world, login.player).await, None);
    let again = world.accounts.login(EMAIL, GOOD, from(1)).await;
    assert!(again.is_ok());
    assert_eq!(address(&world, login.player).await.unwrap(), EMAIL);
    world.accounts.delete(login.player).await.unwrap();
    assert_eq!(address(&world, login.player).await, None);
}
#[tokio::test]
async fn nobody_learns_who_has_an_account() {
    let world = World::new();
    world.join(EMAIL).await;
    let letters = || world.letters.0.lock().unwrap().len();
    let before = letters();
    // Signing up again: the same answer, but the letter only tells its owner.
    world.ask(EMAIL, Purpose::Register).await.unwrap();
    assert!(matches!(
        world.letters.0.lock().unwrap().last(),
        Some((_, Mail::AlreadyRegistered))
    ));
    // A reset for a stranger: the same answer, no letter.
    world
        .ask("nobody@example.com", Purpose::ResetPassword)
        .await
        .unwrap();
    assert_eq!(letters(), before + 1);
    let wrong = world.accounts.login(EMAIL, NEW, from(1)).await;
    let nobody = world
        .accounts
        .login("nobody@example.com", NEW, from(1))
        .await;
    assert_eq!(error(wrong), Error::WrongLogin);
    assert_eq!(error(nobody), Error::WrongLogin);
    let code = world
        .accounts
        .register(EMAIL, "12345678", NEW, Age::Adult, from(1))
        .await;
    let other = world
        .accounts
        .reset_password("nobody@example.com", "12345678", NEW, from(1))
        .await;
    assert_eq!(error(code), Error::WrongCode);
    assert_eq!(error(other), Error::WrongCode);
}
#[tokio::test]
async fn codes_are_for_one_use_one_purpose_and_a_short_time() {
    let world = World::new();
    world.ask(EMAIL, Purpose::Register).await.unwrap();
    let code = world.code();
    let accounts = &world.accounts;
    // Not for a reset, not for somebody else, and typed with a space it still works.
    assert!(accounts
        .reset_password(EMAIL, &code, GOOD, from(1))
        .await
        .is_err());
    assert!(accounts
        .register("x@example.com", &code, GOOD, Age::Adult, from(1))
        .await
        .is_err());
    let spaced = format!("{} {}", &code[..4], &code[4..]);
    accounts
        .register(EMAIL, &spaced, GOOD, Age::Adult, from(1))
        .await
        .ok()
        .unwrap();
    assert_eq!(
        error(accounts.register(EMAIL, &code, GOOD, Age::Adult, from(1)).await),
        Error::WrongCode
    );
    // Too late.
    world
        .ask("late@example.com", Purpose::Register)
        .await
        .unwrap();
    let code = world.code();
    world.wait(CODE_LIFETIME_MS);
    assert!(accounts
        .register("late@example.com", &code, GOOD, Age::Adult, from(1))
        .await
        .is_err());
    // Five guesses from one place, then even the right one is refused there.
    world
        .ask("guess@example.com", Purpose::Register)
        .await
        .unwrap();
    let code = world.code();
    let wrong = if code == "00000000" {
        "00000001"
    } else {
        "00000000"
    };
    for _ in 0..5 {
        let guess = accounts
            .register("guess@example.com", wrong, GOOD, Age::Adult, from(1))
            .await;
        assert_eq!(error(guess), Error::WrongCode);
    }
    assert!(accounts
        .register("guess@example.com", &code, GOOD, Age::Adult, from(1))
        .await
        .is_err());
}
#[tokio::test]
async fn guessing_passwords_stops_but_the_owner_still_gets_in() {
    let world = World::new();
    world.join(EMAIL).await;
    let attacker = from(66);
    for _ in 0..5 {
        let guess = world
            .accounts
            .login(EMAIL, "wrong password", attacker)
            .await;
        assert_eq!(error(guess), Error::WrongLogin);
    }
    // Now even the right password is refused there, without telling anything new.
    let Error::TooMany {
        retry_after_seconds,
    } = error(world.accounts.login(EMAIL, GOOD, attacker).await)
    else {
        panic!("a sixth guess in a quarter of an hour");
    };
    assert!((1..=900).contains(&retry_after_seconds));
    world
        .accounts
        .login(EMAIL, GOOD, from(1))
        .await
        .ok()
        .unwrap();
    world.wait(retry_after_seconds * 1000);
    world
        .accounts
        .login(EMAIL, GOOD, attacker)
        .await
        .ok()
        .unwrap();
    // One source trying many addresses.
    for number in 0..30 {
        let email = format!("p{number}@example.com");
        assert_eq!(
            error(world.accounts.login(&email, GOOD, from(77)).await),
            Error::WrongLogin
        );
    }
    let last = world
        .accounts
        .login("p31@example.com", GOOD, from(77))
        .await;
    assert!(matches!(error(last), Error::TooMany { .. }));
    // Many correct logins are nobody's attack.
    for _ in 0..60 {
        world
            .accounts
            .login(EMAIL, GOOD, from(5))
            .await
            .ok()
            .unwrap();
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn guesses_at_the_same_moment_count_one_by_one() {
    let world = Arc::new(World::new());
    world.join(EMAIL).await;
    let guesses: Vec<_> = (0..40)
        .map(|_| {
            let world = world.clone();
            tokio::spawn(async move {
                error(world.accounts.login(EMAIL, "wrong password", from(9)).await)
            })
        })
        .collect();
    let mut checked = 0;
    for guess in guesses {
        checked += usize::from(guess.await.unwrap() == Error::WrongLogin);
    }
    assert_eq!(checked, 5);
}
#[tokio::test]
async fn mail_cannot_be_used_to_flood_somebody() {
    let world = World::new();
    let ask = |email: &str, who| {
        let (email, accounts) = (email.to_owned(), &world.accounts);
        async move {
            accounts
                .request_code(&email, Purpose::Register, from(who))
                .await
        }
    };
    ask("a.b@gmail.com", 1).await.unwrap();
    // Another source, and the same mailbox under another name.
    for email in ["a.b@gmail.com", "ab+1@gmail.com"] {
        assert!(matches!(error(ask(email, 2).await), Error::TooMany { .. }));
    }
    let mut sent = 1;
    for who in 1..60 {
        world.wait(MINUTE);
        sent += usize::from(ask("a.b@gmail.com", who).await.is_ok());
    }
    assert_eq!(sent, 10, "on one day");
    world.wait(DAY);
    ask("a.b@gmail.com", 8).await.unwrap();
    // One source, many addresses.
    let mut sent = 0;
    for number in 0..40 {
        sent += usize::from(ask(&format!("n{number}@example.com"), 9).await.is_ok());
    }
    assert_eq!(sent, 20);
    // Everybody together, whatever the number of sources.
    let mut sent = 0;
    for number in 0..200 {
        let who = 10 + (number % 100) as u8;
        sent += usize::from(ask(&format!("m{number}@example.com"), who).await.is_ok());
    }
    assert_eq!(sent, 100 - 21);
    // Password resets have their own allowance, and unknown addresses do not use it up.
    let reset = |email: String, who| {
        let accounts = &world.accounts;
        async move {
            accounts
                .request_code(&email, Purpose::ResetPassword, from(who))
                .await
        }
    };
    for number in 0..150 {
        let who = 100 + (number % 100) as u8;
        reset(format!("m{number}@example.com"), who).await.unwrap();
    }
}
#[tokio::test]
async fn strangers_cannot_lock_the_owner_out() {
    let world = World::new();
    world.join(EMAIL).await;
    let accounts = &world.accounts;
    accounts.login(EMAIL, GOOD, from(1)).await.ok().unwrap();
    // From many places at once.
    for who in 100..120 {
        for _ in 0..5 {
            assert!(accounts
                .login(EMAIL, "wrong password", from(who))
                .await
                .is_err());
        }
    }
    let elsewhere = accounts.login(EMAIL, GOOD, from(2)).await;
    assert!(matches!(error(elsewhere), Error::TooMany { .. }));
    accounts.login(EMAIL, GOOD, from(1)).await.ok().unwrap();
    // They cannot spoil the owner's code by guessing or by asking again.
    world.ask(EMAIL, Purpose::ResetPassword).await.unwrap();
    let code = world.code();
    for who in 100..110 {
        for _ in 0..6 {
            let guess = accounts
                .reset_password(EMAIL, "00000000", GOOD, from(who))
                .await;
            assert!(guess.is_err());
        }
    }
    world.wait(MINUTE);
    let again = accounts
        .request_code(EMAIL, Purpose::ResetPassword, from(100))
        .await;
    again.unwrap();
    assert_eq!(world.code(), code);
    accounts
        .reset_password(EMAIL, &code, NEW, from(3))
        .await
        .ok()
        .unwrap();
}
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_server_punishes_nobody() {
    let world = Arc::new(World::new());
    world.join(EMAIL).await;
    world
        .ask("new@example.com", Purpose::Register)
        .await
        .unwrap();
    let code = world.code();
    let mut places = Vec::new();
    while let Ok(place) = world.accounts.hasher.place() {
        places.push(place);
    }
    for _ in 0..10 {
        let login = world.accounts.login(EMAIL, GOOD, from(1)).await;
        assert_eq!(error(login), Error::Busy);
        let join = world
            .accounts
            .register("new@example.com", &code, GOOD, Age::Adult, from(2))
            .await;
        assert_eq!(error(join), Error::Busy);
    }
    drop(places);
    world
        .accounts
        .login(EMAIL, GOOD, from(1))
        .await
        .ok()
        .unwrap();
    let join = world
        .accounts
        .register("new@example.com", &code, GOOD, Age::Adult, from(2))
        .await;
    join.ok().unwrap();
}
#[tokio::test]
async fn right_passwords_cannot_keep_the_server_busy_either() {
    let world = World::new();
    let login = world.join(EMAIL).await;
    let mut checked = 0;
    for _ in 0..30 {
        let confirmed = world
            .accounts
            .confirm_deletion(&login.token, GOOD, from(1))
            .await;
        checked += usize::from(confirmed.is_ok());
    }
    assert_eq!(checked, 10);
}
#[test]
fn a_second_server_stays_away_from_the_file() {
    let world = World::new();
    let second = World::open(&world.folder, &world.clock, &world.letters);
    assert!(second.err().unwrap().to_string().contains("another server"));
}
#[tokio::test]
async fn a_new_password_ends_every_other_login() {
    let world = World::new();
    let accounts = &world.accounts;
    let first = world.join(EMAIL).await;
    let second = accounts.login(EMAIL, GOOD, from(1)).await.ok().unwrap();
    assert_eq!(
        error(
            accounts
                .change_password(&second.token, NEW, NEW, from(1))
                .await
        ),
        Error::WrongPassword
    );
    assert!(matches!(
        error(
            accounts
                .change_password(&second.token, GOOD, "short", from(1))
                .await
        ),
        Error::WeakPassword(_)
    ));
    assert!(matches!(
        error(
            accounts
                .change_password(&second.token, GOOD, "Player@Example.com", from(1))
                .await
        ),
        Error::WeakPassword(_)
    ));
    let third = accounts
        .change_password(&second.token, GOOD, NEW, from(1))
        .await
        .ok()
        .unwrap();
    assert!(accounts.player(&first.token).is_err() && accounts.player(&second.token).is_err());
    assert_eq!(accounts.player(&third.token), Ok(first.player));
    assert!(accounts.login(EMAIL, GOOD, from(1)).await.is_err());

    world.ask(EMAIL, Purpose::ResetPassword).await.unwrap();
    let code = world.code();
    let fourth = accounts
        .reset_password(EMAIL, &code, GOOD, from(1))
        .await
        .ok()
        .unwrap();
    assert_eq!(fourth.player, first.player, "still the same player");
    assert!(accounts.player(&third.token).is_err());
    accounts.login(EMAIL, GOOD, from(1)).await.ok().unwrap();
    // Whoever holds a stolen token cannot guess the password with it either.
    // One wrong guess above counts as well.
    for _ in 0..4 {
        let guess = accounts.confirm_deletion(&fourth.token, NEW, from(1)).await;
        assert_eq!(error(guess), Error::WrongPassword);
    }
    let last = accounts
        .confirm_deletion(&fourth.token, GOOD, from(1))
        .await;
    assert!(matches!(error(last), Error::TooMany { .. }));
}
#[tokio::test]
async fn what_is_over_leaves_the_files_within_a_day() {
    let world = World::new();
    let login = world.join(EMAIL).await;
    let idle = world.join("idle@example.com").await;
    let secrets = |file: &str| {
        let line = file.lines().find(|line| line.contains(&login.player.to_string()));
        let hash = line.unwrap().split_once("\"password\":\"").unwrap().1;
        hash.split('"').next().unwrap().to_owned()
    };
    let old = secrets(&world.file());
    let changed = world.accounts.change_password(&login.token, GOOD, NEW, from(1));
    let login = changed.await.ok().unwrap();
    let limits = || {
        // Written in the background.
        std::thread::sleep(std::time::Duration::from_millis(200));
        let path = world.folder.path().join("accounts.limits");
        std::fs::read_to_string(path).unwrap()
    };
    assert!(limits().contains("login") || limits().contains("mail-minute"));
    world.wait(DAY - 5 * MINUTE);
    world.accounts.flush();
    assert!(world.file().contains(&old), "not every minute");
    world.wait(5 * MINUTE);
    world.accounts.flush();
    assert!(!world.file().contains(&old));
    assert!(!limits().contains("mail-minute") && !limits().contains("work-source"));
    // The server is not restarted and the idle player does not come back.
    let token = keys::fingerprint(&idle.token);
    assert!(world.file().contains(&token));
    for _ in 0..30 {
        world.wait(DAY);
        assert!(world.accounts.player(&login.token).is_ok());
        world.accounts.flush();
    }
    assert!(!world.file().contains(&token));
    assert!(world.file().contains(&idle.player.to_string()), "the account stays");
    assert!(world.accounts.player(&login.token).is_ok());
    let back = world.accounts.login("idle@example.com", GOOD, from(1)).await;
    assert_eq!(back.ok().unwrap().player, idle.player);
}
#[tokio::test]
async fn a_new_address_is_proven_and_replaces_the_old_one() {
    const LATER: &str = "later@example.com";
    let mut world = World::new();
    let login = world.join(EMAIL).await;
    let other = world.join("other@example.com").await;
    let first_file = world.file();
    let sealed = first_file.split_once("\"address\":\"").unwrap().1;
    let sealed = sealed.split('"').next().unwrap().to_owned();
    let ask = async |world: &World, token: &str, password: &str, new: &str| {
        world.wait(MINUTE);
        let accounts = &world.accounts;
        accounts
            .request_email_change(token, password, new, from(1))
            .await
    };
    let change = async |world: &World, token: &str, new: &str, code: &str| {
        world.accounts.change_email(token, new, code, from(1)).await
    };
    // A stolen login alone is not enough.
    let guess = ask(&world, &login.token, NEW, LATER).await;
    assert_eq!(error(guess), Error::WrongPassword);
    let nonsense = ask(&world, &login.token, GOOD, "nonsense").await;
    assert_eq!(error(nonsense), Error::Email);

    ask(&world, &login.token, GOOD, LATER).await.unwrap();
    let code = world.code();
    assert_eq!(world.letters.0.lock().unwrap().last().unwrap().0, LATER);
    // The code belongs to this player, this address and this purpose.
    for (token, new) in [(&other.token, LATER), (&login.token, "else@example.com")] {
        let wrong = change(&world, token, new, &code).await;
        assert_eq!(error(wrong), Error::WrongCode);
    }
    let wrong = world.accounts.register(LATER, &code, GOOD, Age::Adult, from(1)).await;
    assert_eq!(error(wrong), Error::WrongCode);
    change(&world, &login.token, LATER, &code).await.unwrap();
    assert_eq!(world.accounts.player(&login.token), Ok(login.player));
    {
        let letters = world.letters.0.lock().unwrap();
        let (to, mail) = letters.last().unwrap();
        assert!(to == EMAIL && matches!(mail, Mail::EmailChanged));
    }
    // Nothing of the old address stays in the file.
    assert!(!world.file().contains(&sealed));
    let again = change(&world, &login.token, LATER, &code).await;
    assert_eq!(error(again), Error::WrongCode, "a code is for one use");
    world.restart();
    let old = world.accounts.login(EMAIL, GOOD, from(1)).await;
    assert_eq!(error(old), Error::WrongLogin);
    let new = world.accounts.login(LATER, GOOD, from(1)).await;
    assert_eq!(new.ok().unwrap().player, login.player);
    let address = world.accounts.address(login.player).await.unwrap();
    assert_eq!(address.unwrap().as_str(), LATER);
    assert_ne!(world.join(EMAIL).await.player, login.player, "free again");

    // An address with an account: the answer is the same, only the letter tells.
    ask(&world, &login.token, GOOD, "other@example.com")
        .await
        .unwrap();
    assert!(matches!(
        world.letters.0.lock().unwrap().last(),
        Some((_, Mail::AlreadyRegistered))
    ));
    // Somebody signs up with the address while the code is on its way.
    ask(&world, &login.token, GOOD, "third@example.com")
        .await
        .unwrap();
    let code = world.code();
    world.join("third@example.com").await;
    let late = change(&world, &login.token, "third@example.com", &code).await;
    assert_eq!(error(late), Error::WrongCode);
}
#[tokio::test]
async fn logins_end_by_themselves() {
    let mut world = World::new();
    let login = world.join(EMAIL).await;
    // Used every 20 days it lives for 180.
    for _ in 0..8 {
        world.wait(20 * DAY);
        assert!(world.accounts.player(&login.token).is_ok());
        world.restart();
    }
    world.wait(20 * DAY);
    assert!(world.accounts.player(&login.token).is_err());
    let login = world
        .accounts
        .login(EMAIL, GOOD, from(1))
        .await
        .ok()
        .unwrap();
    world.wait(LOGIN_IDLE_MS);
    assert!(world.accounts.player(&login.token).is_err());
    // An old device makes room.
    let mut tokens = Vec::new();
    for _ in 0..=LOGINS_PER_ACCOUNT {
        world.wait(1);
        tokens.push(
            world
                .accounts
                .login(EMAIL, GOOD, from(1))
                .await
                .ok()
                .unwrap()
                .token,
        );
    }
    assert!(world.accounts.player(&tokens[0]).is_err());
    assert!(tokens[1..]
        .iter()
        .all(|token| world.accounts.player(token).is_ok()));
}
#[tokio::test]
async fn a_deleted_account_leaves_nothing_behind() {
    let mut world = World::new();
    let login = world.join(EMAIL).await;
    let other = world.join("other@example.com").await;
    let player = world
        .accounts
        .confirm_deletion(&login.token, GOOD, from(1))
        .await
        .unwrap();
    world.accounts.delete(player).await.unwrap();
    let file = world.file();
    assert!(!file.contains(&player.to_string()));
    assert_eq!(file.lines().count(), 1, "only the other account");
    world.restart();
    assert!(world.accounts.player(&login.token).is_err());
    assert_eq!(world.accounts.player(&other.token), Ok(other.player));
    // The address is free again, for a new player without the old history.
    let again = world.join(EMAIL).await;
    assert_ne!(again.player, player);
}
fn backups(folder: &Path) -> Vec<String> {
    let names = std::fs::read_dir(folder).unwrap();
    let names = names.map(|e| e.unwrap().file_name().into_string().unwrap());
    let mut names: Vec<_> = names.filter(|n| n.ends_with(".backup")).collect();
    names.sort();
    names
}
#[tokio::test]
async fn one_backup_a_day_for_thirty_days_and_deleted_accounts_stay_deleted() {
    use backup::{Backups, Restore};
    let mut world = World::new();
    let path = |name: &str| world.folder.path().join(name);
    let (copies, key, accounts_key) = (path("copies"), path("backup.key"), path("accounts.key"));
    let (accounts, restored) = (path("accounts.jsonl"), path("restored.jsonl"));
    world.accounts.set_backups(Backups::open(&copies, &key, 30).unwrap());
    let stays = world.join(EMAIL).await;
    let goes = world.join("goes@example.com").await;
    let back_up = |world: &World| world.accounts.back_up(|| Ok(b"play".to_vec()));
    // Called every minute, and after a failure soon again.
    world.accounts.back_up(|| anyhow::bail!("no disk"));
    assert_eq!(backups(&copies), [""; 0]);
    world.wait(10 * MINUTE);
    for _ in 0..3 {
        back_up(&world);
        world.wait(MINUTE);
    }
    let first = backups(&copies);
    assert_eq!(first.len(), 1);
    let whole = std::fs::read(copies.join(&first[0])).unwrap();
    let shown = String::from_utf8_lossy(&whole).into_owned();
    assert!(!shown.contains(&stays.player.to_string()) && !shown.contains("argon2"));

    world.accounts.delete(goes.player).await.unwrap();
    let read = |file: &str| Restore::read(&copies.join(file), &key, &accounts_key);
    let backup = read(&first[0]).unwrap();
    assert_eq!((backup.accounts(), &backup.play[..]), (1, &b"play"[..]));
    assert!(backup.deleted.contains(&goes.player));
    assert!(read(&first[0]).unwrap().write(&accounts).is_err(), "never over a file");
    backup.write(&restored).unwrap();
    let text = std::fs::read_to_string(&restored).unwrap();
    assert!(text.contains(&stays.player.to_string()) && !text.contains(&goes.player.to_string()));
    assert!(text.contains(r#""logins":[]"#), "stolen logins must not come back");
    // Without the list nobody could tell who was deleted.
    let list = copies.join("deleted-accounts.txt");
    let noted = std::fs::read(&list).unwrap();
    std::fs::remove_file(&list).unwrap();
    assert!(read(&first[0]).is_err());
    std::fs::write(&list, noted).unwrap();

    for day in 1..=40 {
        world.wait(DAY);
        back_up(&world);
        assert_eq!(backups(&copies).len(), day.min(29) + 1, "day {day}");
    }
    assert!(!backups(&copies).contains(&first[0]));
    assert_eq!(std::fs::read_to_string(&list).unwrap(), "", "no copy knows them any more");
    // A restart does not start over, and what is too old goes even if nothing new can be made.
    world.restart();
    world.accounts.set_backups(Backups::open(&copies, &key, 30).unwrap());
    back_up(&world);
    assert_eq!(backups(&copies).len(), 30);
    world.wait(31 * DAY);
    world.accounts.back_up(|| anyhow::bail!("no disk"));
    assert_eq!(backups(&copies), [""; 0]);
}
#[tokio::test]
async fn the_file_survives_crashes_but_not_a_wrong_key() {
    let mut world = World::new();
    let login = world.join(EMAIL).await;
    let path = world.folder.path().join("accounts.jsonl");
    let key = world.folder.path().join("accounts.key");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend(b"{\"put\":{\"player\":\"half a li");
    std::fs::write(&path, &bytes).unwrap();
    world.restart();
    assert!(world.accounts.player(&login.token).is_ok());

    world.close();
    let open = || World::open(&world.folder, &world.clock, &world.letters);
    let good = std::fs::read(&path).unwrap();
    std::fs::write(&path, [b"nonsense\n", &good[..]].concat()).unwrap();
    let message = open().err().unwrap().to_string();
    assert!(message.contains("line 1") && !message.contains("nonsense"));
    std::fs::write(&path, &good).unwrap();
    let saved = std::fs::read(&key).unwrap();
    let other = tempfile::tempdir().unwrap();
    Keys::open(&other.path().join("k"), true).unwrap();
    std::fs::copy(other.path().join("k"), &key).unwrap();
    assert!(open().is_err(), "another key");
    std::fs::remove_file(&key).unwrap();
    assert!(open().is_err(), "a lost key must not be replaced silently");
    assert!(!key.exists());
    std::fs::write(&key, saved).unwrap();
    assert!(open().unwrap().player(&login.token).is_ok());
}
#[tokio::test]
async fn without_mail_people_can_still_log_in() {
    let mut world = World::new();
    world.join(EMAIL).await;
    let clock = world.clock.clone();
    world.close();
    world.accounts = Accounts::with_clock(
        &world.folder.path().join("accounts.jsonl"),
        &world.folder.path().join("accounts.key"),
        None,
        CHEAP,
        Box::new(move || clock.load(Ordering::Relaxed)),
    )
    .unwrap();
    assert_eq!(
        error(
            world
                .accounts
                .request_code(EMAIL, Purpose::ResetPassword, None)
                .await
        ),
        Error::NoMail
    );
    assert!(world.accounts.login(EMAIL, GOOD, None).await.is_ok());
}
#[test]
fn error_texts_and_names_reach_the_client() {
    let status = tonic::Status::from(Error::TooMany {
        retry_after_seconds: 42,
    });
    assert_eq!(status.metadata().get(grpc::REASON).unwrap(), "too-many");
    assert_eq!(status.metadata().get(grpc::RETRY_AFTER).unwrap(), "42");
}
#[test]
fn requests_print_without_their_content() {
    let request = erps_proto::v1::LoginRequest {
        api: None,
        email: EMAIL.into(),
        password: GOOD.into(),
    };
    assert_eq!(format!("{request:?}"), "LoginRequest { .. }");
}

#[tokio::test]
async fn a_restart_does_not_give_new_attempts() {
    let mut world = World::new();
    world.join(EMAIL).await;
    for _ in 0..5 {
        let guess = world
            .accounts
            .login(EMAIL, "wrong password", from(66))
            .await;
        assert_eq!(error(guess), Error::WrongLogin);
    }
    world
        .ask("new@example.com", Purpose::Register)
        .await
        .unwrap();
    let old = world.code();
    world.restart();
    let guess = world.accounts.login(EMAIL, GOOD, from(66)).await;
    assert!(matches!(error(guess), Error::TooMany { .. }));
    let mail = world
        .accounts
        .request_code("new@example.com", Purpose::Register, from(1))
        .await;
    assert!(matches!(error(mail), Error::TooMany { .. }));
    // Waiting codes are gone, which nobody can use to guess longer.
    let late = world
        .accounts
        .register("new@example.com", &old, GOOD, Age::Adult, from(1))
        .await;
    assert_eq!(error(late), Error::WrongCode);
    let file = world.folder.path().join("accounts.limits");
    let file = std::fs::read_to_string(file).unwrap();
    assert!(!file.contains("192.0.2.") && !file.contains("example.com"));
}
#[tokio::test]
async fn new_keys_take_over_at_the_next_login() {
    let mut world = World::new();
    let first = world.join(EMAIL).await;
    let other = world.join("other@example.com").await;
    let key = world.folder.path().join("accounts.key");
    let before = std::fs::read_to_string(&key).unwrap();
    Keys::renew(&key, keys::Kind::Email).unwrap();
    Keys::renew(&key, keys::Kind::Password).unwrap();
    assert!(std::fs::read_to_string(&key).unwrap().ends_with(&before));
    world.restart();
    // Everything goes on, also for those who do not type anything.
    assert_eq!(world.accounts.player(&first.token), Ok(first.player));
    world.ask(EMAIL, Purpose::Register).await.unwrap();
    assert!(matches!(
        world.letters.0.lock().unwrap().last(),
        Some((_, Mail::AlreadyRegistered))
    ));
    let again = world
        .accounts
        .login(EMAIL, GOOD, from(1))
        .await
        .ok()
        .unwrap();
    assert_eq!(again.player, first.player);
    {
        let vault = lock(&world.accounts.vault);
        let old = |player| {
            let account = vault.store.by_player(player).unwrap();
            world
                .accounts
                .keys
                .outdated(&account.email, &account.password)
        };
        assert!(!old(first.player));
        assert!(old(other.player));
    }
    // Without the old password key only a reset helps; the address is still known.
    world.close();
    let all = std::fs::read_to_string(&key).unwrap();
    let new: String = all
        .lines()
        .enumerate()
        .filter(|(index, line)| *index < 2 || line.starts_with("email"))
        .map(|(_, line)| format!("{line}\n"))
        .collect();
    std::fs::write(&key, new).unwrap();
    world.restart();
    let lost = world
        .accounts
        .login("other@example.com", GOOD, from(1))
        .await;
    assert_eq!(error(lost), Error::WrongLogin);
    world
        .ask("other@example.com", Purpose::ResetPassword)
        .await
        .unwrap();
    let code = world.code();
    let reset = world
        .accounts
        .reset_password("other@example.com", &code, NEW, from(1))
        .await;
    assert_eq!(reset.ok().unwrap().player, other.player);
    // Now nobody needs the old keys. An address key still in use cannot be dropped.
    let third = world.join("third@example.com").await;
    world.close();
    std::fs::write(
        &key,
        all.lines()
            .take(2)
            .map(|l| format!("{l}\n"))
            .collect::<String>(),
    )
    .unwrap();
    world.restart();
    assert_eq!(world.accounts.player(&third.token), Ok(third.player));
    world.close();
    std::fs::write(&key, before).unwrap();
    let refused = World::open(&world.folder, &world.clock, &world.letters);
    assert!(refused.err().unwrap().to_string().contains("key"));
}
#[tokio::test]
async fn a_new_cost_applies_from_the_next_login() {
    let mut world = World::new();
    world.join(EMAIL).await;
    world.close();
    let clock = world.clock.clone();
    world.accounts = Accounts::with_clock(
        &world.folder.path().join("accounts.jsonl"),
        &world.folder.path().join("accounts.key"),
        None,
        Settings {
            cost: Cost {
                memory_kib: 128,
                passes: 2,
            },
            ..CHEAP
        },
        Box::new(move || clock.load(Ordering::Relaxed)),
    )
    .unwrap();
    assert!(world.file().contains("m=64,t=1"));
    world
        .accounts
        .login(EMAIL, GOOD, from(1))
        .await
        .ok()
        .unwrap();
    assert!(world.file().contains("m=128,t=2"));
    world
        .accounts
        .login(EMAIL, GOOD, from(1))
        .await
        .ok()
        .unwrap();
}
/// Compares pairs of logins right after each other, so that other work on the machine hits
/// both alike.
#[tokio::test]
async fn the_time_taken_does_not_tell_who_has_an_account() {
    // On a busy machine one series can differ by chance. A real difference does every time.
    for _ in 0..3 {
        let (known, difference) = wrong_login_times().await;
        println!(
            "{:.2} ms, differing by {:.3} ms",
            known * 1e3,
            difference * 1e3
        );
        if difference.abs() < 0.1 * known {
            return;
        }
    }
    panic!("the time tells who has an account");
}
/// Median seconds of a wrong login with an account, and how much longer than without one.
async fn wrong_login_times() -> (f64, f64) {
    let folder = tempfile::tempdir().unwrap();
    let letters = Arc::new(Letters::default());
    let settings = Settings {
        cost: Cost {
            memory_kib: password::LEAST_MEMORY_KIB,
            passes: 2,
        },
        ..CHEAP
    };
    let accounts = Accounts::with_clock(
        &folder.path().join("a"),
        &folder.path().join("k"),
        Some(letters.clone()),
        settings,
        Box::new(|| START),
    )
    .unwrap();
    accounts
        .request_code(EMAIL, Purpose::Register, from(1))
        .await
        .unwrap();
    let Some((_, Mail::RegisterCode(code))) = letters.0.lock().unwrap().pop() else {
        panic!("no code");
    };
    accounts
        .register(EMAIL, &code, GOOD, Age::Adult, from(1))
        .await
        .ok()
        .unwrap();
    let (mut known, mut differences) = (Vec::new(), Vec::new());
    for round in 0..40u8 {
        let mut seconds = [0.0; 2];
        // Taking turns: the second one may find a warmer cache.
        for step in 0..2 {
            let which = usize::from((round + step) % 2);
            let email = [EMAIL, "nobody@example.com"][which];
            let start = std::time::Instant::now();
            let result = accounts
                .login(email, "wrong password", from(100 + round))
                .await;
            seconds[which] = start.elapsed().as_secs_f64();
            assert_eq!(error(result), Error::WrongLogin);
        }
        known.push(seconds[0]);
        differences.push(seconds[0] - seconds[1]);
    }
    let median = |values: &mut Vec<f64>| {
        values.sort_by(f64::total_cmp);
        values[values.len() / 2]
    };
    (median(&mut known), median(&mut differences))
}
/// `PROPTEST_CASES` asks for longer runs.
fn cases(usual: u32) -> proptest::prelude::ProptestConfig {
    let mut config = proptest::prelude::ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = usual;
    }
    config
}
proptest::proptest! {
    #![proptest_config(cases(64))]
    #[test]
    fn a_damaged_file_is_refused_or_read_but_never_guessed_at(
        at in 0usize..1000, byte: u8, cut in 0usize..200
    ) {
        let world = World::new();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let login = runtime.block_on(world.join(EMAIL));
        let path = world.folder.path().join("accounts.jsonl");
        let mut world = world;
        world.close();
        let mut bytes = std::fs::read(&path).unwrap();
        let at = at % bytes.len();
        bytes[at] = byte;
        bytes.truncate(bytes.len() - cut % bytes.len());
        std::fs::write(&path, &bytes).unwrap();
        if let Ok(accounts) = World::open(&world.folder, &world.clock, &world.letters) {
            // Whatever is left, a token opens its own account or none.
            let found = accounts.player(&login.token);
            let own = lock(&accounts.vault).store.accounts().next().map(|account| account.player);
            proptest::prop_assert!(found.is_err() || found.ok() == own);
        }
    }
    #[test]
    fn any_text_is_answered(email in "\\PC{0,40}(@\\PC{0,20})?", text in proptest::arbitrary::any::<String>()) {
        let world = World::new();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let accounts = &world.accounts;
            let _ = accounts.request_code(&email, Purpose::Register, None).await;
            assert!(accounts.register(&email, &text, &text, Age::Adult, None).await.is_err());
            assert!(accounts.login(&email, &text, None).await.is_err());
            assert!(accounts.change_password(&text, &text, &text, None).await.is_err());
            assert!(accounts.confirm_deletion(&text, &text, None).await.is_err());
            assert_eq!(accounts.logout(&text, true).await, Ok(None));
        });
    }
}
#[tokio::test]
async fn a_name_belongs_to_whoever_was_first() {
    let mut world = World::new();
    let first = world.join(EMAIL).await;
    let second = world.join("second@example.com").await;
    assert_eq!(world.accounts.name_state(&first.token).await, Ok(NameState::default()));
    let state = world.accounts.rename(&first.token, "  Ｔａｍａｋｏ ").await.unwrap();
    assert_eq!(state.name.as_deref(), Some("Tamako"));
    for same in ["Tamako", "TAMAKO", "ｔａｍａｋｏ", "Tama ko", "Tamak0"] {
        assert_eq!(world.accounts.rename(&second.token, same).await, Err(Error::NameTaken), "{same}");
    }
    world.restart();
    assert_eq!(world.accounts.name(first.player).as_deref(), Some("Tamako"));
    assert_eq!(world.accounts.rename(&second.token, "tamako").await, Err(Error::NameTaken));
    world.accounts.rename(&second.token, "玉子").await.unwrap();

    // Thirty days, counted from the last change; the same name again is no change.
    world.wait(NAME_KEPT_MS - DAY);
    assert_eq!(world.accounts.rename(&first.token, "Tamako").await.unwrap(), state);
    let day = DAY / 1000;
    let early = world.accounts.rename(&first.token, "Tamago").await;
    assert_eq!(early, Err(Error::NameTooSoon { retry_after_seconds: day }));
    world.wait(DAY);
    let first = world.enter(EMAIL).await;
    // Another spelling of the own name is allowed, and counts.
    world.accounts.rename(&first.token, "TAMAKO").await.unwrap();
    assert!(world.accounts.rename(&first.token, "Tamago").await.is_err());
    world.wait(NAME_KEPT_MS);
    let (first, second) = (world.enter(EMAIL).await, world.enter("second@example.com").await);
    world.accounts.rename(&first.token, "Tamago").await.unwrap();
    // What somebody gave up is free, also after they left for good.
    world.accounts.rename(&second.token, "Tamako").await.unwrap();
    world.accounts.delete(first.player).await.unwrap();
    assert_eq!(world.accounts.name(first.player), None);
    let third = world.join("third@example.com").await;
    world.accounts.rename(&third.token, "tamago").await.unwrap();
}
#[tokio::test]
async fn of_many_who_want_a_name_at_once_one_gets_it() {
    let world = World::new();
    let mut players = Vec::new();
    for number in 0..8 {
        players.push(world.join(&format!("p{number}@example.com")).await);
        world.wait(HOUR);
    }
    let accounts = &world.accounts;
    let tries = players.iter().map(|login| accounts.rename(&login.token, "玉子"));
    let mut waiting: Vec<_> = tries.map(Box::pin).collect();
    let mut results = Vec::new();
    std::future::poll_fn(|cx| {
        waiting.retain_mut(|one| match std::future::Future::poll(one.as_mut(), cx) {
            std::task::Poll::Ready(result) => {
                results.push(result);
                false
            }
            std::task::Poll::Pending => true,
        });
        if waiting.is_empty() { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
    })
    .await;
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(results.iter().filter(|result| **result == Err(Error::NameTaken)).count(), 7);
}
#[tokio::test]
async fn names_nobody_wants_and_names_from_before_the_rules() {
    let mut world = World::new();
    let first = world.join(EMAIL).await;
    let second = world.join("second@example.com").await;
    world.accounts.rename(&first.token, "大頭菜").await.unwrap();
    let list = world.folder.path().join("blocked.txt");
    std::fs::write(&list, "大頭菜\n").unwrap();
    world.accounts.set_blocked_names(names::Blocklist::open(&list).unwrap());
    let refused = world.accounts.rename(&second.token, "我是大頭菜").await;
    assert_eq!(refused, Err(Error::NameBlocked));
    assert_eq!(world.accounts.name(first.player).as_deref(), Some("大頭菜"), "it stays");
    // The limit is on tries, not on names, or somebody could ask through who is there.
    let mut last = Ok(NameState::default());
    for number in 0..30 {
        last = world.accounts.rename(&second.token, &format!("我是大頭菜{number}")).await;
    }
    assert!(matches!(last, Err(Error::TooMany { .. })));
    world.wait(HOUR);
    world.accounts.rename(&second.token, "Turnip").await.unwrap();

    // Two with one name, as stricter rules could leave behind: both keep it, no third gets it,
    // and whoever leaves it does not get it back.
    let path = world.folder.path().join("accounts.jsonl");
    world.close();
    let file = std::fs::read_to_string(&path).unwrap().replace("Turnip", "大頭菜");
    std::fs::write(&path, file).unwrap();
    world.accounts = World::open(&world.folder, &world.clock, &world.letters).unwrap();
    for player in [first.player, second.player] {
        assert_eq!(world.accounts.name(player).as_deref(), Some("大頭菜"));
    }
    world.wait(NAME_KEPT_MS);
    let login = world.enter("second@example.com").await;
    world.accounts.rename(&login.token, "Radish").await.unwrap();
    world.wait(NAME_KEPT_MS);
    let login = world.enter("second@example.com").await;
    assert_eq!(world.accounts.rename(&login.token, "大頭菜").await, Err(Error::NameTaken));
}
