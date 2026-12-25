#![cfg(feature = "accounts")]
//! The server program loses its files and gets them back from a backup.
use erps_client::{
    account::{AccountClient, Age, CodeFor, Login, Refusal},
    Client, ConnectOptions,
};
use std::{
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
};

const GOOD: &str = "a long enough phrase";

struct Server(Child, u16);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn program(arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_erps-server"));
    command.args(arguments).env("ERPS_LISTEN", "127.0.0.1:0");
    command
}
fn start(config: &str) -> Server {
    let mut server = program(&[config]).stderr(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(server.stderr.take().unwrap()).lines();
    let listening = lines.find_map(|line| {
        let line = line.unwrap();
        line.contains("listening").then_some(line)
    });
    let line = listening.expect("the server did not start");
    // Read on, or a full pipe stops the server.
    std::thread::spawn(move || lines.for_each(drop));
    Server(
        server,
        line.rsplit(':').next().unwrap().trim().parse().unwrap(),
    )
}
fn run(arguments: &[&str]) -> (bool, String) {
    let done = program(arguments).output().unwrap();
    let text = [done.stdout, done.stderr].concat();
    (done.status.success(), String::from_utf8(text).unwrap())
}
impl Server {
    fn options(&self, token: &str) -> ConnectOptions {
        ConnectOptions::plaintext_loopback(format!("http://127.0.0.1:{}", self.1), token)
    }
    async fn accounts(&self) -> AccountClient {
        AccountClient::connect(&self.options("")).await.unwrap()
    }
    async fn join(&self, folder: &Path, email: &str) -> Login {
        let mut accounts = self.accounts().await;
        accounts
            .request_code(email, CodeFor::Register)
            .await
            .unwrap();
        let text = std::fs::read_to_string(folder.join("mail.txt")).unwrap();
        let mail = text.rsplit("To: ").find(|m| m.starts_with(email)).unwrap();
        let mut digits = mail.split(|c: char| !c.is_ascii_digit());
        let code = digits.find(|d| d.len() == 8).unwrap();
        accounts
            .register(email, code, GOOD, Age::Adult)
            .await
            .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_accounts_and_ratings_come_back_from_a_backup() {
    let folder = tempfile::tempdir().unwrap();
    let at = |name: &str| folder.path().join(name);
    let text = |name: &str| at(name).display().to_string().replace('\\', "/");
    let config = text("erps.toml");
    let mut lines = "allow_development_plaintext = true\nplayer_auth = \"account\"\npassword_memory_kib = 19456\npassword_passes = 2\n".to_owned();
    for (setting, name) in [
        ("accounts_path", "data/accounts.jsonl"),
        ("state_path", "data/state.jsonl"),
        ("accounts_key_path", "keys/accounts.key"),
        ("mail_outbox_path", "mail.txt"),
        ("backup_path", "copies"),
        ("backup_key_path", "keys/backup.key"),
    ] {
        lines += &format!("{setting} = \"{}\"\n", text(name));
    }
    std::fs::write(&config, lines).unwrap();
    let newest = || {
        let copies = std::fs::read_dir(at("copies")).unwrap();
        let copies = copies.map(|entry| entry.unwrap().path());
        copies
            .filter(|p| p.extension().is_some_and(|e| e == "backup"))
            .max()
    };
    let soon = |done: &dyn Fn() -> bool| {
        for _ in 0..200 {
            if done() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("it never happened");
    };

    let server = start(&config);
    let stays = server.join(folder.path(), "stays@example.com").await;
    let goes = server.join(folder.path(), "goes@example.com").await;
    let mut client = Client::connect(server.options(&stays.token)).await.unwrap();
    let stranger = uuid::Uuid::from_u128(9).to_string();
    for (player, label) in [(&goes.player_id, "Goes"), (&stranger, "Stranger")] {
        client.block_player(player, label).await.unwrap();
    }
    // The first one was made at the start, without anybody in it. Pretend a day has passed.
    soon(&|| newest().is_some());
    drop((client, server));
    std::fs::remove_file(newest().unwrap()).unwrap();
    let server = start(&config);
    soon(&|| newest().is_some());
    let backup = newest().unwrap().display().to_string();
    let mut accounts = server.accounts().await;
    accounts.delete_account(&goes.token, GOOD).await.unwrap();
    drop(server);

    let (good, said) = run(&["--check-backup", &backup, &config]);
    assert!(good && said.contains("1 accounts"), "{said}");
    let (done, said) = run(&["--restore-backup", &backup, &config]);
    assert!(
        !done && said.contains("move the present files away"),
        "{said}"
    );
    std::fs::remove_dir_all(at("data")).unwrap();
    let (good, _) = run(&["--check-backup", &backup, &config]);
    assert!(
        good && !at("data").join("accounts.jsonl").exists(),
        "checking writes nothing"
    );
    let (done, said) = run(&["--restore-backup", &backup, &config]);
    assert!(done && said.contains("Restored 1 accounts"), "{said}");
    assert!(!said.contains(&stays.player_id) && !said.contains("example.com"));

    let server = start(&config);
    let old = Client::connect(server.options(&stays.token)).await;
    assert_eq!(Refusal::of(&old.err().unwrap()), Refusal::LoginExpired);
    let mut accounts = server.accounts().await;
    let login = accounts.login("stays@example.com", GOOD).await.unwrap();
    assert_eq!(login.player_id, stays.player_id);
    let mut client = Client::connect(server.options(&login.token)).await.unwrap();
    let blocked = client.blocked_players().await.unwrap();
    let blocked: Vec<_> = blocked.into_iter().map(|b| b.player_id).collect();
    assert_eq!(
        blocked,
        [stranger],
        "the deleted player is forgotten here too"
    );
    let gone = accounts.login("goes@example.com", GOOD).await;
    assert_eq!(Refusal::of(&gone.err().unwrap()), Refusal::WrongLogin);
}
