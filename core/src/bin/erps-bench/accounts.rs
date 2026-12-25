//! Honest players, attackers and nonsense all at once against the account service, with the
//! real cost of a password check. Fails when a limit let more through than it promises.
use super::{percentiles, rss_mb};
use erps::{
    config::PlayerAuth,
    grpc::{serve_with_accounts, DevelopmentTokenValidator},
    ErpsConfig,
};
use erps_accounts::{
    email::Email,
    grpc::REASON,
    mail::{Mail, Mailer},
    Accounts, Settings,
};
use erps_proto::v1::{self as pb, account_service_client::AccountServiceClient};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    io::Write,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tonic::{transport::Channel, Status};

const PLAYERS: usize = 300;
const PASSWORD: &str = "correct horse battery";
const QUARTER: u64 = 15 * 60;

/// Keeps mails instead of sending them.
#[derive(Default)]
struct Letters {
    codes: Mutex<HashMap<String, String>>,
    sent: Mutex<HashMap<String, usize>>,
}
impl Mailer for Letters {
    fn send(&self, to: Email, mail: Mail) {
        let to = to.as_str().to_owned();
        *self.sent.lock().unwrap().entry(to.clone()).or_default() += 1;
        if let Mail::RegisterCode(code) | Mail::ResetCode(code) = mail {
            self.codes.lock().unwrap().insert(to, code);
        }
    }
}
struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, limit: u64) -> u64 {
        (self.next() >> 20) % limit
    }
    fn text(&mut self) -> String {
        const PIECES: [&str; 16] = [
            "",
            "\0",
            "a@b.co",
            "@",
            "\u{202e}",
            "𝕒",
            "'; DROP",
            "{\"put\":",
            "%s%n",
            "\n",
            ".",
            "+",
            "example.com",
            "12345678",
            "é",
            "\u{1f1f9}\u{1f1fc}",
        ];
        match self.below(40) {
            0 => "x".repeat(self.below(40_000) as usize),
            1 => char::from_u32(self.below(0x11_0000) as u32).map_or(String::new(), String::from),
            2..=9 => format!("fuzz{}@example.com", self.below(500)),
            _ => {
                let count = self.below(6);
                let mut piece = || PIECES[self.below(16) as usize];
                (0..count).map(|_| piece()).collect()
            }
        }
    }
}
fn api() -> Option<pb::ApiVersion> {
    Some(pb::ApiVersion {
        major: 1,
        ..Default::default()
    })
}
fn reason(status: &Status) -> String {
    let named = status.metadata().get(REASON).and_then(|r| r.to_str().ok());
    named.map_or(format!("{:?}", status.code()), str::to_owned)
}
type Rpc = AccountServiceClient<Channel>;

struct World {
    addr: SocketAddr,
    letters: Arc<Letters>,
    until: Instant,
    /// What each kind of visitor was answered, and how often.
    answers: Mutex<BTreeMap<(&'static str, String), u64>>,
    /// Guesses the server really looked at.
    checked: Mutex<HashMap<String, u64>>,
    honest: Mutex<Vec<f64>>,
    matchmaking: Mutex<Vec<f64>>,
}
impl World {
    async fn rpc(&self) -> Rpc {
        Rpc::connect(format!("http://{}", self.addr)).await.unwrap()
    }
    fn goes_on(&self) -> bool {
        Instant::now() < self.until
    }
    fn answered<T>(&self, who: &'static str, result: &Result<T, Status>) -> String {
        let text = match result {
            Ok(_) => "ok".into(),
            Err(status) => reason(status),
        };
        *self
            .answers
            .lock()
            .unwrap()
            .entry((who, text.clone()))
            .or_default() += 1;
        text
    }
    fn looked_at(&self, limit: String) {
        *self.checked.lock().unwrap().entry(limit).or_default() += 1;
    }
}
/// A request from an address of one's own choice: the server trusts this machine as a proxy.
fn from<T>(source: u64, message: T) -> tonic::Request<T> {
    let [_, a, b, c] = (source as u32).to_be_bytes();
    let mut request = tonic::Request::new(message);
    let address = format!("10.{a}.{b}.{c}").parse().unwrap();
    request.metadata_mut().insert("x-forwarded-for", address);
    request
}
fn login(email: &str, password: &str) -> pb::LoginRequest {
    pb::LoginRequest {
        api: api(),
        email: email.into(),
        password: password.into(),
    }
}
fn code(email: &str, purpose: pb::CodePurpose) -> pb::CodeRequest {
    pb::CodeRequest {
        api: api(),
        email: email.into(),
        purpose: purpose as i32,
    }
}
fn new_password(email: &str, code: &str, password: &str) -> pb::NewPasswordRequest {
    pb::NewPasswordRequest {
        api: api(),
        email: email.into(),
        code: code.into(),
        password: password.into(),
        age: pb::AgeBand::Adult as i32,
        guardian_agreed: false,
    }
}
fn player(number: usize) -> String {
    format!("player{number}@example.com")
}
/// Every honest player has an address of their own.
fn home(number: usize) -> u64 {
    1_000 + number as u64
}

async fn join(world: &World, rpc: &mut Rpc, number: usize) -> String {
    let email = player(number);
    let ask = from(home(number), code(&email, pb::CodePurpose::Register));
    rpc.request_code(ask).await.unwrap();
    let sent = world.letters.codes.lock().unwrap()[&email].clone();
    loop {
        let request = from(home(number), new_password(&email, &sent, PASSWORD));
        match rpc.register(request).await {
            Ok(login) => return login.into_inner().login_token,
            Err(status) if reason(&status) == "busy" => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(status) => panic!("sign-up failed: {status:?}"),
        }
    }
}
/// Logs in again and again from home; nothing the others do may stop that.
async fn honest(world: Arc<World>, worker: usize, workers: usize) {
    let mut rpc = world.rpc().await;
    while world.goes_on() {
        for number in (worker..PLAYERS).step_by(workers) {
            let time = Instant::now();
            loop {
                let result = rpc.login(from(home(number), login(&player(number), PASSWORD)));
                if world.answered("honest", &result.await) != "busy" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            let sample = time.elapsed().as_secs_f64() * 1e3;
            world.honest.lock().unwrap().push(sample);
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
    }
}
async fn guess(
    world: &World,
    rpc: &mut Rpc,
    who: &'static str,
    source: u64,
    email: &str,
) -> String {
    let result = rpc
        .login(from(source, login(email, "wrong password")))
        .await;
    let answer = world.answered(who, &result);
    if answer == "wrong-login" {
        world.looked_at(format!("{who}: address"));
        world.looked_at(format!("{who}: source {source}"));
    }
    answer
}
async fn one_source_one_victim(world: Arc<World>) {
    let mut rpc = world.rpc().await;
    while world.goes_on() {
        guess(&world, &mut rpc, "one source", 1, &player(0)).await;
    }
}
async fn many_sources_one_victim(world: Arc<World>, seed: u64) {
    let (mut rpc, mut random) = (world.rpc().await, Random(seed));
    while world.goes_on() {
        let source = 100_000 + random.below(5_000);
        guess(&world, &mut rpc, "many sources", source, &player(1)).await;
    }
}
async fn one_source_many_victims(world: Arc<World>) {
    let (mut rpc, mut random) = (world.rpc().await, Random(5));
    while world.goes_on() {
        let victim = player(random.below(100_000) as usize);
        guess(&world, &mut rpc, "one source, many victims", 2, &victim).await;
    }
}
async fn codes(world: Arc<World>, seed: u64) {
    let (mut rpc, mut random) = (world.rpc().await, Random(seed));
    let victim = player(2);
    while world.goes_on() {
        let source = 200_000 + random.below(2_000);
        let purpose = pb::CodePurpose::ResetPassword;
        let asked = rpc.request_code(from(source, code(&victim, purpose))).await;
        world.answered("mail flood", &asked);
        let alias = format!("flooded+{}@example.com", random.below(1_000_000));
        let asked = rpc.request_code(from(source, code(&alias, pb::CodePurpose::Register)));
        world.answered("mail flood", &asked.await);
        let digits = format!("{:08}", random.below(100_000_000));
        let guess = new_password(&victim, &digits, "stolen by guessing");
        let result = rpc.reset_password(from(source, guess)).await;
        if world.answered("code guesses", &result) == "wrong-code" {
            world.looked_at(format!("codes: source {source}"));
        }
    }
}
async fn nonsense(world: Arc<World>, seed: u64) {
    let (mut rpc, mut random) = (world.rpc().await, Random(seed));
    while world.goes_on() {
        let source = 300_000 + random.below(1_000_000);
        let (a, b, c) = (random.text(), random.text(), random.text());
        let kind = random.below(7);
        let result = match kind {
            0 => {
                let mut request = code(&a, pb::CodePurpose::Register);
                request.purpose = random.below(6) as i32 - 2;
                rpc.request_code(from(source, request)).await.map(drop)
            }
            1 => rpc
                .register(from(source, new_password(&a, &b, &c)))
                .await
                .map(drop),
            2 => rpc
                .reset_password(from(source, new_password(&a, &b, &c)))
                .await
                .map(drop),
            3 => rpc.login(from(source, login(&a, &b))).await.map(drop),
            4 => {
                let request = pb::ChangePasswordRequest {
                    api: api(),
                    login_token: a,
                    old_password: b,
                    new_password: c,
                };
                rpc.change_password(from(source, request)).await.map(drop)
            }
            5 => {
                let request = pb::DeleteAccountRequest {
                    api: api(),
                    login_token: a,
                    password: b,
                };
                rpc.delete_account(from(source, request)).await.map(drop)
            }
            _ => {
                let request = pb::LogoutRequest {
                    api: api().filter(|_| random.below(2) == 0),
                    login_token: a,
                    everywhere: true,
                };
                rpc.logout(from(source, request)).await.map(drop)
            }
        };
        world.answered("nonsense", &result);
        if random.below(20) == 0 {
            let addr = world.addr;
            let greeting = random.below(2) == 0;
            let junk: Vec<u8> = (0..random.below(4000))
                .map(|_| random.next() as u8)
                .collect();
            let sent = tokio::task::spawn_blocking(move || {
                let mut stream = std::net::TcpStream::connect(addr)?;
                if greeting {
                    stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")?;
                }
                stream.write_all(&junk)
            });
            // The server may hang up in the middle.
            let _ = sent.await;
        }
    }
}
/// Someone who is just looking for a match meanwhile.
async fn matchmaking(world: Arc<World>, token: String) {
    let options =
        erps_client::ConnectOptions::plaintext_loopback(format!("http://{}", world.addr), token);
    let mut client = erps_client::Client::connect(options).await.unwrap();
    while world.goes_on() {
        let time = Instant::now();
        client.get_state().await.unwrap();
        let sample = time.elapsed().as_secs_f64() * 1e3;
        world.matchmaking.lock().unwrap().push(sample);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub async fn run(seconds: u64) -> anyhow::Result<()> {
    static PANICS: AtomicU64 = AtomicU64::new(0);
    let usual = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        PANICS.fetch_add(1, Relaxed);
        usual(info);
    }));
    let folder = std::env::temp_dir().join(format!("erps-accounts-{}", std::process::id()));
    let path = |name: &str| folder.join(name);
    let letters = Arc::new(Letters::default());
    let settings = Settings {
        mails_per_day: 1_000_000,
        ..Default::default()
    };
    let accounts = Accounts::open(
        &path("accounts.jsonl"),
        &path("accounts.key"),
        Some(letters.clone()),
        settings,
    )?;
    println!("one password check: {:?}", accounts.check_time());
    let addr = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let config = ErpsConfig {
        allow_development_plaintext: true,
        player_auth: PlayerAuth::Account,
        accounts_path: Some(path("accounts.jsonl").display().to_string()),
        accounts_key_path: Some(path("accounts.key").display().to_string()),
        state_path: Some(path("state.jsonl").display().to_string()),
        trusted_proxies: vec!["127.0.0.1".into()],
        ..Default::default()
    };
    let served = serve_with_accounts(
        addr,
        config,
        Arc::new(accounts),
        Arc::new(DevelopmentTokenValidator),
        std::future::pending(),
    );
    tokio::spawn(async move { served.await.expect("the server runs") });
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut world = World {
        addr,
        letters,
        until: Instant::now(),
        answers: Mutex::default(),
        checked: Mutex::default(),
        honest: Mutex::default(),
        matchmaking: Mutex::default(),
    };
    let started = Instant::now();
    let mut token = String::new();
    let mut rpc = world.rpc().await;
    for number in 0..PLAYERS {
        token = join(&world, &mut rpc, number).await;
    }
    println!(
        "{PLAYERS} sign-ups one after another in {:?}",
        started.elapsed()
    );

    world.until = Instant::now() + Duration::from_secs(seconds);
    let world = Arc::new(world);
    type Visitor = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;
    let mut visitors: Vec<Visitor> = vec![
        Box::pin(one_source_one_victim(world.clone())),
        Box::pin(one_source_many_victims(world.clone())),
        Box::pin(matchmaking(world.clone(), token)),
    ];
    for worker in 0..32 {
        visitors.push(Box::pin(honest(world.clone(), worker, 32)));
    }
    for seed in 1..=4 {
        visitors.push(Box::pin(many_sources_one_victim(world.clone(), seed)));
        visitors.push(Box::pin(codes(world.clone(), 10 + seed)));
        visitors.push(Box::pin(nonsense(world.clone(), 20 + seed)));
    }
    let started = Instant::now();
    let visitors: Vec<_> = visitors.into_iter().map(tokio::spawn).collect();
    while world.goes_on() {
        tokio::time::sleep(Duration::from_secs((seconds / 10).clamp(1, 300))).await;
        let honest = std::mem::take(&mut *world.honest.lock().unwrap());
        let other = std::mem::take(&mut *world.matchmaking.lock().unwrap());
        if honest.is_empty() || other.is_empty() {
            continue;
        }
        let size = |name| std::fs::metadata(path(name)).map_or(0, |m| m.len() / 1000);
        println!(
            "accounts {:>5}s memory={:.1}MB accounts={}KB attempts={}KB\n  honest logins: {} {}\n  matchmaking:   {}",
            started.elapsed().as_secs(),
            rss_mb(),
            size("accounts.jsonl"),
            size("accounts.limits"),
            honest.len(),
            percentiles(honest),
            percentiles(other),
        );
    }
    for visitor in visitors {
        visitor.await?;
    }
    let mut wrong = Vec::new();
    let answers = world.answers.lock().unwrap();
    for ((who, answer), count) in answers.iter() {
        println!("  {who:<26}{answer:<18}{count}");
        // Those are not answers but failures. OutOfRange: longer than the service reads.
        let failure = [
            "Internal",
            "Unknown",
            "Unavailable",
            "unavailable",
            "Cancelled",
        ];
        if failure.contains(&answer.as_str()) {
            wrong.push(format!("{who} was answered {answer}"));
        }
        if *who == "honest" && !["ok", "busy"].contains(&answer.as_str()) {
            wrong.push(format!("an honest player was answered {answer}"));
        }
        if answer == "ok" && ["one source", "many sources", "code guesses"].contains(who) {
            wrong.push(format!("{who} got in"));
        }
    }
    let run = started.elapsed().as_secs();
    let windows = |length: u64| run / length + 1;
    let mut most: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for (name, count) in world.checked.lock().unwrap().iter() {
        let (name, allowed) = match name.as_str() {
            "one source: address" => ("one source and one address", 5 * windows(QUARTER)),
            "many sources: address" => ("one address", 50 * windows(3600)),
            name if name.starts_with("many sources: source") => {
                ("one of many sources and one address", 5 * windows(QUARTER))
            }
            name if name.starts_with("one source, many victims: source") => {
                ("one source, any address", 30 * windows(QUARTER))
            }
            name if name.starts_with("codes") => {
                ("codes for one address, one source", 5 * windows(QUARTER))
            }
            _ => continue,
        };
        let entry = most.entry(name).or_insert((0, allowed));
        entry.0 = entry.0.max(*count);
    }
    for (name, (count, allowed)) in most {
        println!("  guesses looked at, {name}: {count} of at most {allowed}");
        if count > allowed {
            wrong.push(format!("too many guesses: {name}"));
        }
    }
    let sent = world.letters.sent.lock().unwrap();
    let flooded = sent.iter().filter(|(to, _)| to.starts_with("flooded+"));
    let flooded: usize = flooded.map(|(_, count)| count).sum();
    // One mail came with the sign-up, which has an allowance of its own.
    let resets = sent[&player(2)] - 1;
    println!("  mails to one mailbox under many names: {flooded}, reset mails to one player: {resets} (at most 10 each)");
    if flooded > 10 || resets > 10 {
        wrong.push("too many mails".into());
    }
    println!("  panics: {}", PANICS.load(Relaxed));
    if PANICS.load(Relaxed) > 0 {
        wrong.push("something panicked".into());
    }
    let _ = std::fs::remove_dir_all(&folder);
    anyhow::ensure!(wrong.is_empty(), "FAILED: {wrong:#?}");
    println!("all limits held");
    Ok(())
}
