//! `erps-server --lan-test` as its own process, met by clients that know no system certificates,
//! like the game on Android.
use erps_client::{
    account::{AccountClient, Age, CodeFor},
    host::{Host, HostOptions},
    Client, ConnectOptions, Event, QueueMode,
};
use tokio_stream::StreamExt;
use std::{
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, ChildStdout, Command, Stdio},
};

/// The process, where it listens, and its output: closed, printing would end the server.
struct Server(Child, u16, BufReader<ChildStdout>);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn start(folder: &Path) -> Server {
    start_with(folder, &[])
}
fn start_with(folder: &Path, more: &[&str]) -> Server {
    let mut server = Command::new(env!("CARGO_BIN_EXE_erps-server"))
        .arg("--lan-test")
        .arg(folder)
        .arg("127.0.0.1:0")
        .args(more)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(server.stdout.take().unwrap());
    // Printed once the port and the certificates are there; empty if the server gave up.
    let mut line = String::new();
    output.read_line(&mut line).unwrap();
    let port = line.trim().rsplit(':').next().unwrap().parse();
    Server(server, port.expect("the server did not start"), output)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_phone_signs_up_and_a_host_registers() {
    let nothing = tempfile::tempdir().unwrap();
    std::env::remove_var("SSL_CERT_FILE");
    std::env::set_var("SSL_CERT_DIR", nothing.path());
    let folder = tempfile::tempdir().unwrap();
    let server = start(folder.path());
    let port = server.1;
    let root = std::fs::read(folder.path().join("root.pem")).unwrap();
    let options = |port: u16, host: &str, token: &str| {
        ConnectOptions::tls_with_ca(format!("https://{host}:{port}"), token, host, root.clone())
    };
    let private = |name: &str| std::fs::read_to_string(folder.path().join("private").join(name));

    let email = "phone@example.com";
    let mut accounts = AccountClient::connect(&options(port, "127.0.0.1", ""))
        .await
        .unwrap();
    accounts
        .request_code(email, CodeFor::Register)
        .await
        .unwrap();
    let mail = private("mail.txt").unwrap();
    let code = mail.split(|c: char| !c.is_ascii_digit());
    let code = code.into_iter().find(|digits| digits.len() == 8).unwrap();
    let password = "correct horse battery";
    let login = accounts
        .register(email, code, password, Age::Adult)
        .await
        .unwrap();
    // By name as well, and with the login as the identity.
    let player = Client::connect(options(port, "localhost", &login.token)).await;
    player.unwrap();

    let secret = private("host.secret").unwrap();
    let host = |secret: &str| {
        let id = "0192f0c1-2222-7000-8000-000000000001";
        let mut host = HostOptions::five_v_five(
            options(port, "127.0.0.1", secret),
            id,
            "tw",
            "127.0.0.1:1",
            1,
        );
        host.server_class = "match_agent".into();
        host
    };
    assert!(Host::connect(host("something else")).await.is_err());
    Host::connect(host(secret.trim())).await.unwrap();

    // Without our root certificate nobody is talked into trusting the server.
    let unknown = ConnectOptions::tls(format!("https://127.0.0.1:{port}"), "", "127.0.0.1");
    assert!(AccountClient::connect(&unknown).await.is_err());
    let plain = ConnectOptions::plaintext_loopback(format!("http://127.0.0.1:{port}"), "");
    if let Ok(mut plain) = AccountClient::connect(&plain).await {
        assert!(plain.login(email, password).await.is_err());
    }

    // The next start keeps the accounts and what the clients already have.
    drop(server);
    let server = start_with(folder.path(), &["--practice", "--bots-after", "2"]);
    assert_eq!(std::fs::read(folder.path().join("root.pem")).unwrap(), root);
    let mut accounts = AccountClient::connect(&options(server.1, "127.0.0.1", ""))
        .await
        .unwrap();
    let again = accounts.login(email, password).await.unwrap();
    assert_eq!(again.player_id, login.player_id);

    // For a demonstration one person alone gets a match with bots right away.
    let (_host, _launches) = Host::connect(HostOptions {
        connection: options(server.1, "127.0.0.1", secret.trim()),
        ..host(secret.trim())
    })
    .await
    .unwrap();
    let mut player = Client::connect(options(server.1, "127.0.0.1", &again.token))
        .await
        .unwrap();
    let mut events = player.events().await.unwrap();
    let party = player.create_party("Demo").await.unwrap();
    let regions = ["tw".to_owned()];
    let queued = std::time::Instant::now();
    player
        .enqueue(
            party.entity_id,
            party.revision,
            QueueMode::FiveVsFive,
            regions,
        )
        .await
        .unwrap();
    let found = async {
        while !matches!(
            events.next().await.unwrap().unwrap(),
            Event::Proposal { .. }
        ) {}
    };
    let limit = std::time::Duration::from_secs(8);
    tokio::time::timeout(limit, found).await.unwrap();
    assert!(queued.elapsed().as_secs() >= 2);
}
#[test]
fn an_address_outside_of_the_local_network_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    for address in ["0.0.0.0", "203.0.113.9"] {
        let output = Command::new(env!("CARGO_BIN_EXE_erps-server"))
            .arg("--lan-test")
            .arg(folder.path())
            .arg(address)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{address}");
        assert!(std::fs::read_dir(folder.path()).unwrap().next().is_none());
    }
}
