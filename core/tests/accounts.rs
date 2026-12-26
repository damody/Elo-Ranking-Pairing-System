//! Accounts and matchmaking together, over real connections.
use erps::{config::PlayerAuth, grpc::DevelopmentTokenValidator, ErpsConfig};
use erps_accounts::{mail::Outbox, Accounts};
use erps_client::{
    account::{AccountClient, Age, CodeFor, Login, NameRefusal, Refusal},
    host::{Host, HostEvent, HostOptions, Outcome},
    Client, ConnectOptions, Error, Event, QueueMode,
};
use erps_proto::v1::{self as pb, account_service_client::AccountServiceClient};
use std::{
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Once},
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tokio_stream::StreamExt;

const LONG: Duration = Duration::from_secs(20);
const GOOD: &str = "correct horse battery";
const NEW: &str = "another fine sentence";

/// Everything any test here makes the server, its libraries and the client log, at the most
/// talkative level.
struct Log(Mutex<Vec<u8>>, Once);
static LOG: Log = Log(Mutex::new(Vec::new()), Once::new());
impl Log {
    fn start(&'static self) {
        self.1.call_once(|| {
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .with_writer(|| &LOG)
                .init();
        });
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}
impl std::io::Write for &Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Server {
    addr: SocketAddr,
    runtime: Option<tokio::runtime::Runtime>,
}
impl Drop for Server {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
fn start(folder: &Path) -> Server {
    start_behind(folder, &[])
}
fn start_behind(folder: &Path, proxies: &[&str]) -> Server {
    LOG.start();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let path = |name: &str| folder.join(name).display().to_string();
    let config = ErpsConfig {
        allow_development_plaintext: true,
        player_auth: PlayerAuth::Account,
        accounts_path: Some(path("accounts.jsonl")),
        accounts_key_path: Some(path("accounts.key")),
        mail_outbox_path: Some(path("mail.txt")),
        state_path: Some(path("state.jsonl")),
        trusted_proxies: proxies.iter().map(|p| (*p).to_owned()).collect(),
        ..Default::default()
    };
    let accounts = Accounts::open(
        &folder.join("accounts.jsonl"),
        &folder.join("accounts.key"),
        Some(Arc::new(Outbox::new(folder.join("mail.txt")))),
        erps_accounts::Settings {
            cost: erps_accounts::password::Cost {
                memory_kib: 19 * 1024,
                passes: 2,
            },
            ..Default::default()
        },
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.spawn(erps::grpc::serve_with_accounts(
        listener,
        config,
        Arc::new(accounts),
        Arc::new(DevelopmentTokenValidator),
        std::future::pending(),
    ));
    Server {
        addr,
        runtime: Some(runtime),
    }
}
impl Server {
    fn options(&self, token: &str) -> ConnectOptions {
        ConnectOptions::plaintext_loopback(format!("http://{}", self.addr), token)
    }
    async fn accounts(&self) -> AccountClient {
        AccountClient::connect(&self.options("")).await.unwrap()
    }
}
/// The newest code written to the outbox for an address.
fn code(folder: &Path, email: &str) -> String {
    let text = std::fs::read_to_string(folder.join("mail.txt")).unwrap();
    let mail = text.rsplit("To: ").find(|m| m.starts_with(email)).unwrap();
    let digits = mail.split(|c: char| !c.is_ascii_digit());
    digits
        .into_iter()
        .find(|d| d.len() == 8)
        .unwrap()
        .to_owned()
}
async fn join(server: &Server, folder: &Path, email: &str) -> Login {
    let mut accounts = server.accounts().await;
    let seconds = accounts.request_code(email, CodeFor::Register).await;
    assert_eq!(seconds.unwrap(), 900);
    let code = code(folder, email);
    accounts
        .register(email, &code, GOOD, Age::Adult)
        .await
        .unwrap()
}
fn version() -> pb::ApiVersion {
    pb::ApiVersion {
        major: 1,
        ..Default::default()
    }
}
fn refusal<T>(result: Result<T, Error>) -> Refusal {
    Refusal::of(&result.err().expect("this must be refused"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn from_sign_up_to_a_rated_match_and_a_deleted_account() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let left = join(&server, folder.path(), "left@example.com").await;
    let right = join(&server, folder.path(), "right@example.com").await;
    assert!(!format!("{left:?}").contains(&left.token));
    assert!(!format!("{:?}", server.options(&left.token)).contains(&left.token));
    // A made-up name is no longer a player.
    let stranger = Client::connect(server.options("left@example.com")).await;
    assert_eq!(refusal(stranger), Refusal::LoginExpired);

    let mut accounts = server.accounts().await;
    assert_eq!(accounts.name(&left.token).await.unwrap().name, None);
    let chosen = accounts.rename(&left.token, " Ｔａｍａｋｏ ").await.unwrap();
    assert_eq!(chosen.name.as_deref(), Some("Tamako"));
    assert!(chosen.next_change_ms > 0);
    assert_eq!(accounts.name(&left.token).await.unwrap(), chosen);
    let why = |result: Result<_, Error>| NameRefusal::of(&result.err().unwrap());
    let days = 30 * 24 * 60 * 60;
    let again = why(accounts.rename(&left.token, "Tamago").await);
    let NameRefusal::TooSoon { retry_after_seconds } = again else {
        panic!("{again:?}")
    };
    assert!((days - 60..=days).contains(&retry_after_seconds));
    for (name, refusal) in [
        ("tamak0", NameRefusal::Taken),
        ("a", NameRefusal::Length),
        ("玉子😀", NameRefusal::Characters),
    ] {
        assert_eq!(why(accounts.rename(&right.token, name).await), refusal);
    }
    let stranger = why(accounts.rename("made up", "Stranger").await);
    assert_eq!(stranger, NameRefusal::Other(Refusal::LoginExpired));

    let mut options = HostOptions::five_v_five(
        server.options("host"),
        uuid::Uuid::from_u128(7).to_string(),
        "tw",
        "game",
        1,
    );
    options.mode_costs.push((QueueMode::OneVsOne, 1));
    let (host, mut launches) = Host::connect(options).await.unwrap();
    let mut playing = Vec::new();
    for login in [&left, &right] {
        let mut client = Client::connect(server.options(&login.token)).await.unwrap();
        assert_eq!(client.player_id(), Some(login.player_id.as_str()));
        let mut events = client.events().await.unwrap();
        let party = client.create_party("Solo").await.unwrap();
        let regions = ["tw".to_owned()];
        client
            .enqueue(
                party.entity_id,
                party.revision,
                QueueMode::OneVsOne,
                regions,
            )
            .await
            .unwrap();
        playing.push(tokio::spawn(async move {
            while let Some(event) = events.next().await {
                match event {
                    Ok(Event::Proposal { proposal_id, .. }) => {
                        client.accept_match(proposal_id).await.unwrap();
                    }
                    Ok(Event::Matched { .. }) => return (client, events),
                    _ => {}
                }
            }
            panic!("no match")
        }));
    }
    let launch = loop {
        if let HostEvent::Launch(launch) = timeout(LONG, launches.recv()).await.unwrap().unwrap() {
            break launch;
        }
    };
    let tokens = [&left, &right].map(|l| (l.player_id.clone(), "t".to_owned()));
    host.publish(&launch.match_id, "game", tokens)
        .await
        .unwrap();
    let mut clients = Vec::new();
    for task in playing {
        clients.push(timeout(LONG, task).await.unwrap().unwrap());
    }

    // Everybody in the match and its host see the names.
    let called = |id: &str| (id == left.player_id).then(|| "Tamako".to_owned());
    let players = launch.teams.iter().flat_map(|team| &team.players);
    assert!(players.clone().all(|player| player.name == called(&player.id)));
    assert!(players.clone().any(|player| player.name.is_some()));
    for (client, _) in &mut clients {
        let state = client.get_state().await.unwrap();
        let playing = state.current_match.unwrap();
        for (ids, names) in playing.teams.iter().zip(&playing.names) {
            assert!(ids.iter().map(|id| called(id)).eq(names.iter().cloned()));
        }
        assert_eq!(playing.names.iter().flatten().flatten().count(), 1);
    }
    // A name chosen while connected reaches the lobby by itself.
    let (client, events) = &mut clients[1];
    client.create_party("Later").await.ok();
    accounts.rename(&right.token, "玉子").await.unwrap();
    let told = async {
        loop {
            if let Event::State(state) = events.next().await.unwrap().unwrap() {
                if state.profile.unwrap().name.as_deref() == Some("玉子") {
                    return;
                }
            }
        }
    };
    timeout(LONG, told).await.unwrap();

    // Others depend on this player now.
    let early = accounts.delete_account(&left.token, GOOD).await;
    assert_eq!(refusal(early), Refusal::InMatch);
    let team = usize::from(launch.teams[1].players[0].id == left.player_id);
    host.report(&launch.match_id, Outcome::Won(team as u32), [])
        .await
        .unwrap();
    let rating = |login: &Login| {
        let options = server.options(&login.token);
        async move {
            let mut client = Client::connect(options).await.unwrap();
            let state = client.get_state().await.unwrap();
            state.profile.unwrap().rating_one_v_one
        }
    };
    assert_eq!((rating(&left).await, rating(&right).await), (1020, 980));

    let wrong = accounts.delete_account(&left.token, NEW).await;
    assert_eq!(refusal(wrong), Refusal::WrongPassword);
    // The other one keeps the deleted player off their team; that must not outlive them.
    let mut friend = Client::connect(server.options(&right.token)).await.unwrap();
    friend.block_player(&left.player_id, "Left").await.unwrap();
    accounts.delete_account(&left.token, GOOD).await.unwrap();
    assert!(friend.blocked_players().await.unwrap().is_empty());
    let gone = Client::connect(server.options(&left.token)).await;
    assert_eq!(refusal(gone), Refusal::LoginExpired);
    let gone = accounts.login("left@example.com", GOOD).await;
    assert_eq!(refusal(gone), Refusal::WrongLogin);
    for name in ["accounts.jsonl", "state.jsonl"] {
        let text = std::fs::read_to_string(folder.path().join(name)).unwrap();
        assert!(
            !text.contains(&left.player_id),
            "{name} still knows the player"
        );
        assert!(text.contains(&right.player_id));
    }
    drop((clients, host, server));

    // After a restart the other one is still logged in with the same rating.
    let server = start(folder.path());
    let mut client = Client::connect(server.options(&right.token)).await.unwrap();
    let profile = client.get_state().await.unwrap().profile.unwrap();
    assert_eq!(profile.rating_one_v_one, 980);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_password_or_logout_closes_open_connections() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let first = join(&server, folder.path(), "player@example.com").await;
    let mut accounts = server.accounts().await;
    let mut thief = Client::connect(server.options(&first.token)).await.unwrap();
    let mut seen = thief.events().await.unwrap();
    thief.create_party("Mine").await.unwrap();
    let second = accounts
        .change_password(&first.token, GOOD, NEW)
        .await
        .unwrap();
    assert_eq!(second.player_id, first.player_id);
    assert!(thief.get_state().await.is_err());
    // The stream of the old login ends, and trying again does not help.
    let refused = timeout(LONG, async {
        loop {
            if let Err(error) = seen.next().await.unwrap() {
                return Refusal::of(&error);
            }
        }
    });
    assert_eq!(refused.await.unwrap(), Refusal::LoginExpired);
    let mut owner = Client::connect(server.options(&second.token))
        .await
        .unwrap();
    let party = owner.get_state().await.unwrap().party;
    assert_eq!(party.unwrap().name, "Mine", "the party waits for its owner");

    accounts.logout(&second.token, false).await.unwrap();
    assert!(owner.get_state().await.is_err());
    accounts.logout(&second.token, true).await.unwrap();

    let email = "player@example.com";
    let weak = accounts
        .register(email, "12345678", "password123", Age::Adult)
        .await;
    assert_eq!(refusal(weak), Refusal::WeakPassword);
    let code_wrong = accounts.register(email, "12345678", GOOD, Age::Adult).await;
    assert_eq!(refusal(code_wrong), Refusal::WrongCode);
    let nonsense = accounts.request_code("nonsense", CodeFor::Register).await;
    assert_eq!(refusal(nonsense), Refusal::Email);
    for _ in 0..5 {
        let guess = accounts.login(email, "wrong password").await;
        assert_eq!(refusal(guess), Refusal::WrongLogin);
    }
    assert!(matches!(
        refusal(accounts.login(email, NEW).await),
        Refusal::TooManyAttempts { retry_after_seconds } if retry_after_seconds > 0
    ));
    let long = "x".repeat(100_000);
    assert!(accounts.login(email, &long).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logs_and_files_never_show_an_address_password_code_or_token() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let email = "scanned.player@example.com";
    let (password, new, wrong) = (
        "scanned first pass",
        "scanned second pass",
        "scanned wrong pass",
    );
    let mut accounts = server.accounts().await;
    accounts
        .request_code(email, CodeFor::Register)
        .await
        .unwrap();
    let code = code(folder.path(), email);
    let first = accounts
        .register(email, &code, password, Age::Adult)
        .await
        .unwrap();
    assert!(accounts.login(email, wrong).await.is_err());
    let second = accounts.login(email, password).await.unwrap();
    let mut client = Client::connect(server.options(&second.token))
        .await
        .unwrap();
    client.create_party("Mine").await.unwrap();
    assert!(accounts
        .change_password(&first.token, wrong, new)
        .await
        .is_err());
    let third = accounts
        .change_password(&first.token, password, new)
        .await
        .unwrap();
    assert!(accounts.delete_account(&third.token, wrong).await.is_err());
    accounts
        .request_email_change(&third.token, new, "scanned.third@example.com")
        .await
        .unwrap();
    let changed = self::code(folder.path(), "scanned.third@example.com");
    accounts
        .change_email(&third.token, "scanned.third@example.com", &changed)
        .await
        .unwrap();
    accounts.export_data(&third.token, new).await.unwrap();
    accounts.logout(&third.token, true).await.unwrap();
    // A disk that fails is what gets logged most.
    std::fs::remove_file(folder.path().join("mail.txt")).unwrap();
    std::fs::create_dir(folder.path().join("mail.txt")).unwrap();
    accounts
        .request_code("scanned.other@example.com", CodeFor::Register)
        .await
        .unwrap();
    drop(server);
    let mut texts = vec![("log".to_owned(), LOG.text())];
    for entry in std::fs::read_dir(folder.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            // The lock files cannot be read while they are held.
            let bytes = std::fs::read(&path).unwrap_or_default();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            texts.push((path.display().to_string(), text));
        }
    }
    assert!(texts[0].1.contains("mail outbox could not be written"));
    assert!(texts.len() >= 4, "accounts, attempts, key and state");
    let secrets = [
        "scanned.player",
        "scanned.other",
        "scanned.third",
        password,
        new,
        wrong,
        &code,
        &changed,
        &first.token,
        &second.token,
        &third.token,
    ];
    for (name, text) in &texts {
        for (index, secret) in secrets.iter().enumerate() {
            assert!(!text.contains(secret), "{name} shows secret number {index}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn children_cannot_sign_up_and_leave_no_trace() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let mut accounts = server.accounts().await;
    let email = "young@example.com";
    let asked = accounts.request_code(email, CodeFor::Register).await;
    asked.unwrap();
    let code = code(folder.path(), email);
    // The files of attempts are written in the background.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let files = || {
        let read = |name: &str| std::fs::read(folder.path().join(name)).unwrap();
        ["accounts.jsonl", "accounts.limits", "state.jsonl"].map(read)
    };
    let before = files();
    for (age, why) in [
        (Age::Under13, Refusal::TooYoung),
        (
            Age::Teen {
                guardian_agreed: false,
            },
            Refusal::GuardianNeeded,
        ),
    ] {
        // As often as they like: a refusal is not even counted.
        for _ in 0..100 {
            let refused = accounts.register(email, &code, GOOD, age).await;
            assert_eq!(refusal(refused), why);
        }
    }
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", server.addr));
    let mut rpc = AccountServiceClient::new(channel.unwrap().connect().await.unwrap());
    let unasked = pb::NewPasswordRequest {
        api: Some(version()),
        email: email.into(),
        code: code.clone(),
        password: GOOD.into(),
        guardian_agreed: true,
        ..Default::default()
    };
    let refused = rpc.register(unasked).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(files() == before);

    let teen = Age::Teen {
        guardian_agreed: true,
    };
    let login = accounts.register(email, &code, GOOD, teen).await.unwrap();
    let text = accounts.export_data(&login.token, GOOD).await.unwrap();
    assert!(text.contains("填寫時 13 到 17 歲，並表示監護人同意"));
    let adult = join(&server, folder.path(), "player@example.com").await;
    let text = accounts.export_data(&adult.token, GOOD).await.unwrap();
    assert!(text.contains("填寫時已滿 18 歲"));
}

/// Accounts from before the age was asked, with new and with stored logins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_account_tells_its_age_before_it_can_queue() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let known = join(&server, folder.path(), "known@example.com").await;
    let old = join(&server, folder.path(), "old@example.com").await;
    assert!(!known.age_needed && !old.age_needed);
    drop(server);
    let path = folder.path().join("accounts.jsonl");
    let read = || std::fs::read_to_string(&path).unwrap();
    let forget = |line: &str| match line.contains(&old.player_id) {
        true => line.replace(r#""age":"adult","#, "") + "\n",
        false => line.to_owned() + "\n",
    };
    let text: String = read().lines().map(forget).collect();
    assert_eq!(text.matches(r#""age":"#).count(), 1);
    std::fs::write(&path, text).unwrap();

    let server = start(folder.path());
    let mut accounts = server.accounts().await;
    let login = accounts.login("old@example.com", GOOD).await.unwrap();
    assert!(login.age_needed);
    assert!(accounts.age_needed(&old.token).await.unwrap());
    assert!(!accounts.age_needed(&known.token).await.unwrap());
    let stranger = accounts.tell_age("made up", Age::Adult).await;
    assert_eq!(refusal(stranger), Refusal::LoginExpired);

    let reason = |result: Result<erps_client::Operation, Error>| {
        let error = result.err().expect("this must be refused");
        error.reason().unwrap().to_owned()
    };
    let regions = || ["tw".to_owned()];
    let mode = QueueMode::OneVsOne;
    let mut client = Client::connect(server.options(&old.token)).await.unwrap();
    let mut friend = Client::connect(server.options(&known.token)).await.unwrap();
    let party = client.create_party("Two").await.unwrap();
    let alone = client.enqueue(&party.entity_id, party.revision, mode, regions());
    assert_eq!(reason(alone.await), erps_client::AGE_NEEDED);
    // Nor may a friend take them along.
    let theirs = friend.create_party("Two").await.unwrap();
    client
        .leave_party(&party.entity_id, party.revision)
        .await
        .unwrap();
    let invite = friend
        .create_invite(&theirs.entity_id, theirs.revision, 60, 1)
        .await
        .unwrap();
    let both = client.join_party(invite).await.unwrap();
    let led = friend.enqueue(&theirs.entity_id, both.revision, mode, regions());
    assert_eq!(reason(led.await), erps_client::PARTY_AGE_NEEDED);

    let before = read();
    let refused = [
        (Age::Under13, Refusal::TooYoung),
        (
            Age::Teen {
                guardian_agreed: false,
            },
            Refusal::GuardianNeeded,
        ),
    ];
    for (age, why) in refused {
        assert_eq!(refusal(accounts.tell_age(&old.token, age).await), why);
    }
    assert_eq!(read(), before, "a refusal leaves no trace");
    assert!(accounts.age_needed(&old.token).await.unwrap());

    let teen = Age::Teen {
        guardian_agreed: true,
    };
    accounts.tell_age(&old.token, teen).await.unwrap();
    // Told once: later answers change nothing, and the open connection goes on.
    accounts.tell_age(&old.token, Age::Adult).await.unwrap();
    assert_eq!(
        read()
            .lines()
            .last()
            .unwrap()
            .matches("teen_guardian_agreed")
            .count(),
        1
    );
    client
        .leave_party(&theirs.entity_id, both.revision)
        .await
        .unwrap();
    let party = client.create_party("Solo").await.unwrap();
    let queued = client.enqueue(
        party.entity_id,
        party.revision,
        QueueMode::FiveVsFive,
        regions(),
    );
    queued.await.unwrap();
    drop(server);
    let server = start(folder.path());
    let login = server.accounts().await.login("old@example.com", GOOD).await;
    assert!(!login.unwrap().age_needed);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_player_gets_everything_stored_about_them_and_nobody_else_does() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let login = join(&server, folder.path(), "player@example.com").await;
    let other = join(&server, folder.path(), "other@example.com").await;
    let mut client = Client::connect(server.options(&login.token)).await.unwrap();
    Client::connect(server.options(&other.token)).await.unwrap();
    client
        .block_player(&other.player_id, "昨天那場")
        .await
        .unwrap();
    let mut accounts = server.accounts().await;
    let guess = accounts.export_data(&login.token, "wrong password").await;
    assert_eq!(refusal(guess), Refusal::WrongPassword);
    let guess = accounts.export_data("no login", GOOD).await;
    assert_eq!(refusal(guess), Refusal::LoginExpired);
    let text = accounts.export_data(&login.token, GOOD).await.unwrap();
    let all: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(all["信箱"], "player@example.com");
    assert_eq!(all["玩家編號"], login.player_id.as_str());
    assert_eq!(all["登入中的裝置"].as_array().unwrap().len(), 1);
    assert_eq!(all["評分"][1]["模式"], "5v5");
    assert_eq!(all["評分"][1]["分數"], 1000);
    assert_eq!(all["信用分"], 100);
    let blocked = &all["封鎖名單"][0];
    assert_eq!(blocked["玩家編號"], other.player_id.as_str());
    assert_eq!(blocked["你寫的說明"], "昨天那場");
    let today = all["帳號建立日期"].as_str().unwrap();
    assert!(all["產生時間"].as_str().unwrap().starts_with(today));
    for secret in [login.token.as_str(), "argon2", "other@example.com"] {
        assert!(!text.contains(secret));
    }
    // Deleting the account also clears the letters to it.
    let letters = || std::fs::read_to_string(folder.path().join("mail.txt")).unwrap_or_default();
    assert!(letters().contains("player@example.com"));
    accounts.delete_account(&login.token, GOOD).await.unwrap();
    assert!(!letters().contains("player@example.com"));
    assert!(letters().contains("other@example.com"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nonsense_does_not_stop_the_server() {
    use std::io::Write;
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    // A fixed sequence, so that a failure can be repeated.
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut random = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for round in 0..100 {
        let mut stream = std::net::TcpStream::connect(server.addr).unwrap();
        // Half of it gets past the greeting.
        if round % 2 == 0 {
            let _ = stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        }
        let junk: Vec<u8> = (0..random() % 2000).map(|_| random() as u8).collect();
        let _ = stream.write_all(&junk);
    }
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", server.addr));
    let channel = channel.unwrap().connect().await.unwrap();
    let mut rpc = AccountServiceClient::new(channel);
    let pieces = [
        "",
        "\0",
        "a@b.c",
        "@",
        "\u{202e}",
        "𝕒",
        "'; DROP",
        "{\"put\":",
        "%s",
        "\n",
    ];
    for _ in 0..200 {
        let mut text = || -> String {
            let count = random() % 6;
            (0..count)
                .map(|_| pieces[(random() % 10) as usize])
                .collect()
        };
        let api = Some(version());
        let (email, code, password) = (text(), text(), text());
        let purpose = (email.len() % 5) as i32 - 1;
        let _ = rpc
            .request_code(pb::CodeRequest {
                api: api.clone(),
                email: email.clone(),
                purpose,
            })
            .await;
        let new = pb::NewPasswordRequest {
            api: api.clone(),
            email: email.clone(),
            code,
            password: password.clone(),
            age: pb::AgeBand::Adult as i32,
            ..Default::default()
        };
        assert!(rpc.register(new.clone()).await.is_err());
        assert!(rpc.reset_password(new).await.is_err());
        let login = pb::LoginRequest {
            api: api.clone(),
            email,
            password: password.clone(),
        };
        assert!(rpc.login(login).await.is_err());
        let delete = pb::DeleteAccountRequest {
            api: api.clone(),
            login_token: text(),
            password,
        };
        assert!(rpc.delete_account(delete).await.is_err());
    }
    assert!(rpc.login(pb::LoginRequest::default()).await.is_err());
    // Refused by a limit or as unknown, but answered.
    let mut accounts = server.accounts().await;
    let late = refusal(accounts.login("late@example.com", GOOD).await);
    assert_ne!(late, Refusal::Unavailable);
    drop(server);
    let server = start(folder.path());
    assert!(server.accounts().await.logout("x", false).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flood_of_logins_does_not_hold_up_the_matchmaking() {
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let login = join(&server, folder.path(), "player@example.com").await;
    let mut client = Client::connect(server.options(&login.token)).await.unwrap();
    let flood: Vec<_> = (0..200)
        .map(|number| {
            let options = server.options("");
            tokio::spawn(async move {
                let mut accounts = AccountClient::connect(&options).await.unwrap();
                let email = format!("p{number}@example.com");
                Refusal::of(&accounts.login(&email, GOOD).await.unwrap_err())
            })
        })
        .collect();
    let mut slowest = Duration::ZERO;
    while !flood.iter().all(|login| login.is_finished()) {
        let start = Instant::now();
        client.get_state().await.unwrap();
        slowest = slowest.max(start.elapsed());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let mut refused = 0;
    for login in flood {
        refused += usize::from(login.await.unwrap() != Refusal::WrongLogin);
    }
    println!("slowest answer {slowest:?}, {refused} of 200 refused unchecked");
    assert!(refused >= 170, "only 30 may be checked for one source");
    assert!(slowest < Duration::from_secs(1), "{slowest:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_trusted_proxy_can_name_the_source() {
    for (trusted, elsewhere_is_free) in [(&[][..], false), (&["127.0.0.1"][..], true)] {
        let folder = tempfile::tempdir().unwrap();
        let server = start_behind(folder.path(), trusted);
        join(&server, folder.path(), "player@example.com").await;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", server.addr));
        let mut rpc = AccountServiceClient::new(channel.unwrap().connect().await.unwrap());
        let mut login = async |source: &str, password: &str| {
            let mut request = tonic::Request::new(pb::LoginRequest {
                api: Some(version()),
                email: "player@example.com".into(),
                password: password.into(),
            });
            let header = request.metadata_mut();
            header.insert("x-forwarded-for", source.parse().unwrap());
            rpc.login(request).await
        };
        for _ in 0..5 {
            assert!(login("203.0.113.1", "wrong password").await.is_err());
        }
        assert!(login("203.0.113.1", GOOD).await.is_err());
        assert_eq!(login("203.0.113.2", GOOD).await.is_ok(), elsewhere_is_free);
        // What the client itself wrote in front changes nothing.
        assert!(login("203.0.113.2, 203.0.113.1", GOOD).await.is_err());
    }
}

#[tokio::test]
async fn passwords_never_travel_in_the_open() {
    let folder = tempfile::tempdir().unwrap();
    let accounts = Accounts::open(
        &folder.path().join("a"),
        &folder.path().join("k"),
        None,
        Default::default(),
    );
    let config = ErpsConfig {
        allow_development_plaintext: true,
        player_auth: PlayerAuth::Account,
        accounts_path: Some("a".into()),
        accounts_key_path: Some("k".into()),
        ..Default::default()
    };
    let served = erps::grpc::serve_with_accounts(
        SocketAddr::from(([0, 0, 0, 0], 0)),
        config,
        Arc::new(accounts.unwrap()),
        Arc::new(DevelopmentTokenValidator),
        std::future::ready(()),
    );
    assert!(served.await.unwrap_err().to_string().contains("plaintext"));
}
