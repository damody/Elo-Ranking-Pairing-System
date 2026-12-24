//! Accounts and matchmaking together, over real connections.
use erps::{config::PlayerAuth, grpc::DevelopmentTokenValidator, ErpsConfig};
use erps_accounts::{mail::Outbox, Accounts};
use erps_client::{
    account::{AccountClient, CodeFor, Login, Refusal},
    host::{Host, HostEvent, HostOptions, Outcome},
    Client, ConnectOptions, Error, Event, QueueMode,
};
use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::time::timeout;
use tokio_stream::StreamExt;

const LONG: Duration = Duration::from_secs(20);
const GOOD: &str = "correct horse battery";
const NEW: &str = "another fine sentence";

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
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let path = |name: &str| folder.join(name).display().to_string();
    let config = ErpsConfig {
        allow_development_plaintext: true,
        player_auth: PlayerAuth::Account,
        accounts_path: Some(path("accounts.jsonl")),
        accounts_key_path: Some(path("accounts.key")),
        mail_outbox_path: Some(path("mail.txt")),
        state_path: Some(path("state.jsonl")),
        ..Default::default()
    };
    let accounts = Accounts::open(
        &folder.join("accounts.jsonl"),
        &folder.join("accounts.key"),
        Some(Arc::new(Outbox::new(folder.join("mail.txt")))),
        config.mails_per_day,
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.spawn(erps::grpc::serve_with_accounts(
        addr,
        config,
        Arc::new(accounts),
        Arc::new(DevelopmentTokenValidator),
        std::future::pending(),
    ));
    for _ in 0..200 {
        if std::net::TcpStream::connect(addr).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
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
    accounts.register(email, &code, GOOD).await.unwrap()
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

    let mut accounts = server.accounts().await;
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
    friend.set_blocked(&left.player_id, true).await.unwrap();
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
    let weak = accounts.register(email, "12345678", "password123").await;
    assert_eq!(refusal(weak), Refusal::WeakPassword);
    let code_wrong = accounts.register(email, "12345678", GOOD).await;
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
