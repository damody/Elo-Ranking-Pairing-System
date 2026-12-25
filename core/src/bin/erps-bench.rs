//! Performance probe for the authority: matching rounds, command throughput,
//! request latency and memory. Uses only public service APIs, so the same probe
//! measures any version of the core.
#[cfg(feature = "accounts")]
#[path = "erps-bench/accounts.rs"]
mod accounts;

use erps::{
    components::QueueMode,
    grpc::{AdminGrpc, CoreHandle, GameServerGrpc, MatchmakingGrpc},
    ErpsConfig,
};
use erps_proto::v1::{
    self as pb, admin_service_server::AdminService, game_server_service_server::GameServerService,
    matchmaking_service_client::MatchmakingServiceClient,
    matchmaking_service_server::MatchmakingService,
};
use std::time::{Duration, Instant};
use tonic::Request;

fn api() -> Option<pb::ApiVersion> {
    Some(pb::ApiVersion {
        major: 1,
        minor: 0,
        capabilities: vec![],
    })
}
fn meta(session: &str, request: u64) -> Option<pb::MutationMeta> {
    Some(pb::MutationMeta {
        api: api(),
        request_id: format!("r{request}"),
        session_token: session.to_owned(),
    })
}
fn rss_mb() -> f64 {
    let pid = sysinfo::get_current_pid().expect("pid");
    let mut system = sysinfo::System::new();
    system.refresh_processes_specifics(
        sysinfo::ProcessesToUpdate::Some(&[pid]),
        true,
        sysinfo::ProcessRefreshKind::nothing().with_memory(),
    );
    system.process(pid).map_or(0.0, |p| p.memory() as f64 / 1e6)
}
fn percentiles(mut samples: Vec<f64>) -> String {
    if samples.is_empty() {
        return "no samples".into();
    }
    samples.sort_by(f64::total_cmp);
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q) as usize];
    format!(
        "p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms",
        at(0.5),
        at(0.95),
        at(0.99),
        at(1.0)
    )
}
fn register(server: &str) -> pb::RegisterServerRequest {
    pb::RegisterServerRequest {
        api: api(),
        auth_token: "bench-server".into(),
        server_id: server.into(),
        generation: 1,
        endpoint: "127.0.0.1:7000".into(),
        region: "tw".into(),
        capacity_total: 1_000_000,
        max_instances: 100,
        mode_costs: vec![
            pb::ModeCost {
                mode: pb::QueueMode::OneVOne as i32,
                cost: 1,
            },
            pb::ModeCost {
                mode: pb::QueueMode::FiveVFive as i32,
                cost: 1,
            },
        ],
        instances: vec![],
        server_class: String::new(),
    }
}

/// Queues `players` solo players with no game server, then registers servers and
/// times how long the authority needs until its proposals stop growing.
async fn burst(players: usize, mode: QueueMode, limit: Duration) {
    let core = CoreHandle::spawn(ErpsConfig {
        lost_after_seconds: 3600,
        ready_timeout_seconds: 3600,
        ..Default::default()
    });
    let service = MatchmakingGrpc::new(core.clone());
    let wire = match mode {
        QueueMode::OneVsOne => pb::QueueMode::OneVOne,
        QueueMode::FiveVsFive => pb::QueueMode::FiveVFive,
        QueueMode::FreeForAll => pb::QueueMode::FreeForAll,
    } as i32;
    let before = rss_mb();
    let started = Instant::now();
    let mut tasks = Vec::new();
    for worker in 0..16usize {
        let service = service.clone();
        tasks.push(tokio::spawn(async move {
            let mut latencies = Vec::new();
            for index in (worker..players).step_by(16) {
                let time = Instant::now();
                let session = service
                    .open_session(Request::new(pb::ConnectRequest {
                        api: api(),
                        auth_token: format!("bench-{index}"),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .session_token;
                latencies.push(time.elapsed().as_secs_f64() * 1e3);
                let time = Instant::now();
                let party = service
                    .create_party(Request::new(pb::CreatePartyRequest {
                        meta: meta(&session, 1),
                        name: format!("B{index}"),
                    }))
                    .await
                    .unwrap()
                    .into_inner();
                latencies.push(time.elapsed().as_secs_f64() * 1e3);
                let time = Instant::now();
                service
                    .enqueue(Request::new(pb::EnqueueRequest {
                        meta: meta(&session, 2),
                        party_id: party.entity_id,
                        revision: party.revision,
                        mode: wire,
                        allowed_regions: vec!["tw".into()],
                        ..Default::default()
                    }))
                    .await
                    .unwrap();
                latencies.push(time.elapsed().as_secs_f64() * 1e3);
            }
            latencies
        }));
    }
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(task.await.unwrap());
    }
    let enqueue = started.elapsed().as_secs_f64();
    let count = latencies.len();
    let after = rss_mb();
    println!(
        "enqueue players={players} mode={mode:?} requests/s={:.0} {} memory_per_player={:.1}KB",
        count as f64 / enqueue,
        percentiles(latencies),
        (after - before) * 1e3 / players as f64,
    );
    let games = GameServerGrpc::new(core.clone());
    let admin = AdminGrpc::new(core.clone());
    let started = Instant::now();
    let fleet = (players / 200 + 1).min(400);
    for index in 0..fleet {
        games
            .register(Request::new(register(
                &uuid::Uuid::from_u128(index as u128 + 1).to_string(),
            )))
            .await
            .unwrap();
    }
    let group = match mode {
        QueueMode::OneVsOne => 2,
        QueueMode::FiveVsFive => 10,
        QueueMode::FreeForAll => 8,
    };
    let mut last = (0, Instant::now());
    loop {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let probe = tokio::time::timeout(
            limit,
            admin.snapshot(Request::new(pb::AdminSnapshotRequest { api: api() })),
        )
        .await;
        let Ok(snapshot) = probe else {
            println!("round players={players} mode={mode:?} STUCK >{limit:?}");
            return;
        };
        let metrics = snapshot.unwrap().into_inner().metrics.unwrap();
        if metrics.proposals != last.0 {
            last = (metrics.proposals, Instant::now());
        }
        let done = last.0 as usize >= players / group;
        if done || last.1.elapsed() > Duration::from_secs(3) || started.elapsed() > limit {
            let compute = metrics
                .latencies
                .iter()
                .find(|l| l.stage == "candidate_compute")
                .cloned()
                .unwrap_or_default();
            println!(
                "round players={players} mode={mode:?} matched={}/{} total={:.1}ms candidate_compute_max~p99={:.1}ms",
                last.0 as usize * group,
                players,
                last.1.duration_since(started).as_secs_f64() * 1e3,
                compute.p99_us as f64 / 1e3
            );
            return;
        }
    }
}

/// Where the probe finds its server. With `ERPS_BENCH_TLS=<folder>` connections are encrypted,
/// using cert.pem, key.pem and ca.pem from there; the certificate must be for `localhost`.
#[derive(Clone)]
struct Target {
    addr: std::net::SocketAddr,
    ca: Option<Vec<u8>>,
}
impl Target {
    async fn serve(mut config: ErpsConfig) -> Self {
        use erps::grpc::DevelopmentTokenValidator;
        use std::sync::Arc;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let folder = std::env::var("ERPS_BENCH_TLS").ok();
        let file = |name: &str| folder.as_ref().map(|folder| format!("{folder}/{name}"));
        config.allow_development_plaintext = folder.is_none();
        config.tls_certificate_path = file("cert.pem");
        config.tls_private_key_path = file("key.pem");
        // Without plaintext the server only takes machines of a class it knows.
        let class = erps::config::ServerClassPolicy {
            capacity_limit: 100,
            max_instances: 100,
            mode_costs: [("5v5".to_owned(), 1)].into(),
        };
        config.server_classes.insert("bench".into(), class);
        let anybody = Arc::new(DevelopmentTokenValidator);
        let served = erps::grpc::serve_with_validators(
            addr,
            config,
            anybody.clone(),
            anybody,
            std::future::pending(),
        );
        tokio::spawn(async move { served.await.expect("the server runs") });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let ca = file("ca.pem").map(|path| std::fs::read(path).expect("ca.pem"));
        Self { addr, ca }
    }
    fn options(&self, token: String) -> erps_client::ConnectOptions {
        use erps_client::ConnectOptions;
        let port = self.addr.port();
        match &self.ca {
            Some(ca) => ConnectOptions::tls_with_ca(
                format!("https://127.0.0.1:{port}"),
                token,
                "localhost",
                ca.clone(),
            ),
            None => ConnectOptions::plaintext_loopback(format!("http://{}", self.addr), token),
        }
    }
    async fn rpc(&self) -> MatchmakingServiceClient<tonic::transport::Channel> {
        use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
        let scheme = if self.ca.is_some() { "https" } else { "http" };
        let mut endpoint = Endpoint::from_shared(format!("{scheme}://{}", self.addr)).unwrap();
        if let Some(ca) = &self.ca {
            let tls = ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(Certificate::from_pem(ca));
            endpoint = endpoint.tls_config(tls).unwrap();
        }
        MatchmakingServiceClient::new(endpoint.connect().await.unwrap())
    }
    fn kind(&self) -> &'static str {
        if self.ca.is_some() {
            "encrypted"
        } else {
            "plaintext"
        }
    }
}

/// How many new connections per second the server takes, and how long one needs.
async fn connects(clients: usize, each: usize) {
    let target = Target::serve(ErpsConfig::default()).await;
    let started = Instant::now();
    let tasks: Vec<_> = (0..clients)
        .map(|_| {
            let target = target.clone();
            tokio::spawn(async move {
                let mut samples = Vec::new();
                for _ in 0..each {
                    let time = Instant::now();
                    drop(target.rpc().await);
                    samples.push(time.elapsed().as_secs_f64() * 1e3);
                }
                samples
            })
        })
        .collect();
    let mut samples = Vec::new();
    for task in tasks {
        samples.extend(task.await.unwrap());
    }
    println!(
        "connects {} clients={clients} per_second={:.0} {}",
        target.kind(),
        samples.len() as f64 / started.elapsed().as_secs_f64(),
        percentiles(samples)
    );
}

/// Opens and closes connections at a steady pace, each for one login of the same few players.
/// Prints the memory every minute: what grows is what a closed connection leaves behind.
/// Windows keeps a closed port for two minutes, so stay well below 100 per second.
async fn churn(per_second: usize, seconds: u64) {
    let target = Target::serve(ErpsConfig::default()).await;
    let started = Instant::now();
    let mut pace = tokio::time::interval(Duration::from_secs(1) / per_second as u32);
    let mut open = tokio::task::JoinSet::new();
    let (mut done, mut minute) = (0, 1);
    while started.elapsed() < Duration::from_secs(seconds) {
        pace.tick().await;
        let (to, player) = (target.clone(), done % 100);
        open.spawn(async move {
            let request = pb::ConnectRequest {
                api: api(),
                auth_token: format!("churn-{player}"),
            };
            to.rpc().await.open_session(request).await.unwrap();
        });
        done += 1;
        while let Some(result) = open.try_join_next() {
            result.unwrap();
        }
        if started.elapsed() >= Duration::from_secs(60 * minute) {
            println!(
                "churn {} {:>3}min connections={done} open={} memory={:.1}MB",
                target.kind(),
                minute,
                open.len(),
                rss_mb()
            );
            minute += 1;
        }
    }
}

/// Lets `total` new players come in ten waves, queue, block somebody and leave for good.
/// Prints the memory with a wave online and after the server forgot it: what stays is what an
/// account costs. A hundred players share a connection, or the ports of the machine run out.
async fn newcomers(total: usize) {
    let path = std::env::temp_dir().join(format!("erps-newcomers-{}.jsonl", std::process::id()));
    let target = Target::serve(ErpsConfig {
        state_path: Some(path.display().to_string()),
        session_idle_seconds: 5,
        disconnect_grace_seconds: 2,
        ..Default::default()
    })
    .await;
    const SHARE: usize = 100;
    let wave = total / 10;
    let empty = rss_mb();
    let mut first = None;
    for part in 0..10 {
        let mut groups = Vec::new();
        for group in 0..wave / SHARE {
            let target = target.clone();
            groups.push(tokio::spawn(async move {
                let mut rpc = target.rpc().await;
                let (mut last, mut streams) = (None::<String>, Vec::new());
                for index in 0..SHARE {
                    let session = rpc
                        .open_session(pb::ConnectRequest {
                            api: api(),
                            auth_token: format!("new-{part}-{group}-{index}"),
                        })
                        .await
                        .unwrap()
                        .into_inner();
                    let token = session.session_token;
                    let meta = |request: &str| {
                        Some(pb::MutationMeta {
                            session_token: token.clone(),
                            request_id: request.to_owned(),
                            api: api(),
                        })
                    };
                    let watch = pb::WatchEventsRequest {
                        session_token: token.clone(),
                        api: api(),
                    };
                    streams.push(rpc.watch_events(watch).await.unwrap().into_inner());
                    let party = pb::CreatePartyRequest {
                        meta: meta("party"),
                        name: "New".into(),
                    };
                    let party = rpc.create_party(party).await.unwrap().into_inner();
                    if let Some(other) = last.replace(session.player_id) {
                        let block = pb::BlockRequest {
                            meta: meta("block"),
                            player_id: other,
                            label: "somebody".into(),
                            blocked: true,
                            ..Default::default()
                        };
                        rpc.set_blocked(block).await.unwrap();
                    }
                    let queue = pb::EnqueueRequest {
                        meta: meta("queue"),
                        party_id: party.entity_id,
                        revision: party.revision,
                        mode: pb::QueueMode::FiveVFive as i32,
                        allowed_regions: vec!["tw".into()],
                        ..Default::default()
                    };
                    rpc.enqueue(queue).await.unwrap();
                }
                (rpc, streams)
            }));
        }
        let mut online = Vec::new();
        for group in groups {
            online.push(group.await.unwrap());
        }
        let full = rss_mb();
        drop(online);
        tokio::time::sleep(Duration::from_secs(40)).await;
        let (memory, players) = (rss_mb(), (part + 1) * wave);
        let (before, then) = *first.get_or_insert((memory, players));
        println!(
            "newcomers {} accounts={players} empty={empty:.1}MB online={full:.1}MB gone={memory:.1}MB each_account={:.2}KB",
            target.kind(),
            (memory - before) * 1e3 / (players - then).max(1) as f64,
        );
    }
    let _ = std::fs::remove_file(path);
}

/// Request latency over a real loopback gRPC connection while `queued` players wait.
async fn loopback(queued: usize, clients: usize, requests: usize) {
    let target = Target::serve(ErpsConfig::default()).await;
    let begun = Instant::now();
    let mut tasks = Vec::new();
    for client in 0..clients {
        let target = target.clone();
        tasks.push(tokio::spawn(async move {
            let mut rpc = target.rpc().await;
            for index in (client..queued).step_by(clients) {
                let session = rpc
                    .open_session(pb::ConnectRequest {
                        api: api(),
                        auth_token: format!("queued-{index}"),
                    })
                    .await
                    .unwrap()
                    .into_inner()
                    .session_token;
                let party = rpc
                    .create_party(pb::CreatePartyRequest {
                        meta: meta(&session, 1),
                        name: format!("Q{index}"),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                rpc.enqueue(pb::EnqueueRequest {
                    meta: meta(&session, 2),
                    party_id: party.entity_id,
                    revision: party.revision,
                    mode: pb::QueueMode::FiveVFive as i32,
                    allowed_regions: vec!["tw".into()],
                    ..Default::default()
                })
                .await
                .unwrap();
            }
            let session = rpc
                .open_session(pb::ConnectRequest {
                    api: api(),
                    auth_token: format!("probe-{client}"),
                })
                .await
                .unwrap()
                .into_inner()
                .session_token;
            let party = rpc
                .create_party(pb::CreatePartyRequest {
                    meta: meta(&session, 1),
                    name: format!("P{client}"),
                })
                .await
                .unwrap()
                .into_inner();
            let (mut revision, mut samples) = (party.revision, Vec::new());
            for step in 0..requests as u64 {
                let time = Instant::now();
                revision = if step % 2 == 0 {
                    rpc.enqueue(pb::EnqueueRequest {
                        meta: meta(&session, 10 + step),
                        party_id: party.entity_id.clone(),
                        revision,
                        mode: pb::QueueMode::FiveVFive as i32,
                        allowed_regions: vec!["tw".into()],
                        ..Default::default()
                    })
                    .await
                } else {
                    rpc.cancel_queue(pb::PartyRequest {
                        meta: meta(&session, 10 + step),
                        party_id: party.entity_id.clone(),
                        revision,
                    })
                    .await
                }
                .unwrap()
                .into_inner()
                .revision;
                samples.push(time.elapsed().as_secs_f64() * 1e3);
            }
            samples
        }));
    }
    let mut samples = Vec::new();
    for task in tasks {
        samples.extend(task.await.unwrap());
    }
    println!(
        "loopback {} queued={queued} clients={clients} requests={} seconds={:.1} {}",
        target.kind(),
        samples.len(),
        begun.elapsed().as_secs_f64(),
        percentiles(samples)
    );
}

/// Time of single matching rounds over difficult queues.
fn rounds(players: usize) {
    use erps::{
        id::{PartyId, PlayerId, TicketId},
        matching::{effective_rating_for_mode, engine, MatchPolicy, PartyTicket},
    };
    let mut state = 7u64;
    let mut random = move |below: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) % below
    };
    let mut queue = |sizes: &[usize], wait: u64, spread: u64| -> Vec<PartyTicket> {
        let mut next = 0;
        let mut tickets = Vec::new();
        while next < players as u128 {
            let size = sizes[random(sizes.len() as u64) as usize];
            // The sum of three uniform values is close enough to a bell curve.
            let rating = 1000 - spread as i32 * 3 / 2
                + (random(spread + 1) + random(spread + 1) + random(spread + 1)) as i32;
            let ratings = vec![rating; size];
            let wait_seconds = if wait == 0 { 0 } else { random(wait) };
            tickets.push(PartyTicket {
                id: TicketId::from_uuid(uuid::Uuid::from_u128(next + 1)),
                party: PartyId::from_uuid(uuid::Uuid::from_u128(next + 1)),
                members: (0..size as u128)
                    .map(|i| PlayerId::from_uuid(uuid::Uuid::from_u128(next + i + 1)))
                    .collect(),
                effective_rating: effective_rating_for_mode(
                    QueueMode::FiveVsFive,
                    &ratings,
                    0,
                    0,
                    600,
                )
                .unwrap_or(rating),
                ratings,
                enqueued_at: 1_000_000 - wait_seconds,
                revision: 0,
                region: "tw".into(),
                mode: QueueMode::FiveVsFive,
                search_delta: erps::matching::bucket::search_delta(
                    100,
                    50,
                    5,
                    600,
                    0,
                    wait_seconds,
                ),
                wait_seconds,
                blocked: Vec::new(),
            });
            next += size as u128;
        }
        tickets
    };
    let cases = [
        ("solo players, just queued", queue(&[1], 0, 400)),
        (
            "mixed parties, up to 5 min",
            queue(&[1, 1, 1, 2, 3, 4, 5], 300, 400),
        ),
        ("only trios (no match possible)", queue(&[3], 300, 400)),
        ("fives and fours, long wait", queue(&[4, 5], 300, 1200)),
        (
            "everybody far apart",
            queue(&[1, 2, 3], 300, players as u64 * 40),
        ),
    ];
    for (name, tickets) in cases {
        let mut samples = Vec::new();
        let mut matches = 0;
        for _ in 0..20 {
            let time = Instant::now();
            matches = engine::round(
                &tickets,
                QueueMode::FiveVsFive,
                MatchPolicy::default(),
                usize::MAX,
            )
            .len();
            samples.push(time.elapsed().as_secs_f64() * 1e3);
        }
        println!(
            "{name}: players={players} matches={matches} {}",
            percentiles(samples)
        );
    }
}

/// Connections before a simulated player leaves for good.
const LIVES: usize = 10;

/// How good a simulated player really is. Results have to follow from something like this:
/// with coin flips the ratings say nothing.
fn skill(player: &str) -> f64 {
    let mut state = player
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
    let sum: u64 = (0..12)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) % 1000
        })
        .sum();
    // Twelve uniform values make a normal one.
    1000.0 + (sum as f64 / 1000.0 - 6.0) * 200.0
}
/// Keeps players queueing, cancelling, playing, not showing up, blocking each other and
/// reconnecting over real connections. Prints the memory of the whole process, clients
/// included, and how long requests took, ten times or every five minutes.
async fn soak(players: usize, seconds: u64) {
    use erps_client::{
        host::{Host, HostEvent, HostOptions, Outcome},
        Client, QueueMode as Mode,
    };
    use std::sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc, Mutex,
    };
    #[derive(Default)]
    struct Seen {
        played: AtomicUsize,
        called_off: AtomicUsize,
        refused: AtomicUsize,
        /// Matches taken back by the server before they had a result.
        withdrawn: AtomicUsize,
        reported: Mutex<std::collections::VecDeque<String>>,
        ratings: Mutex<std::collections::BTreeMap<usize, i32>>,
        connects: AtomicUsize,
        ids: Mutex<Vec<String>>,
        /// One request in 16.
        samples: Mutex<Vec<f64>>,
    }
    let path = std::env::temp_dir().join(format!("erps-soak-{}.jsonl", std::process::id()));
    let target = Target::serve(ErpsConfig {
        state_path: Some(path.display().to_string()),
        ..Default::default()
    })
    .await;
    let mut options = HostOptions::five_v_five(
        target.options("host".into()),
        uuid::Uuid::from_u128(1).to_string(),
        "tw",
        "game",
        100,
    );
    options.server_class = "bench".into();
    let (host, mut launches) = Host::connect(options).await.unwrap();
    let seen = Arc::new(Seen::default());
    let counted = seen.clone();
    tokio::spawn(async move {
        let mut number = 0u64;
        while let Some(event) = launches.recv().await {
            let launch = match event {
                HostEvent::Launch(launch) => launch,
                HostEvent::Cancel { match_id } => {
                    let over = counted.reported.lock().unwrap().contains(&match_id);
                    counted.withdrawn.fetch_add(usize::from(!over), Relaxed);
                    continue;
                }
                HostEvent::Refused(error) => panic!("the host was refused: {error}"),
            };
            number += 1;
            let absent = number % 20 == 0;
            let (host, seen) = (host.clone(), counted.clone());
            tokio::spawn(async move {
                let strength = |team: usize| -> f64 {
                    let people = &launch.teams[team].players;
                    people.iter().map(|p| skill(&p.id)).sum::<f64>() / people.len() as f64
                };
                let chance = 1.0 / (1.0 + 10f64.powf((strength(1) - strength(0)) / 400.0));
                // Any even spread over 0..1 will do as luck.
                let luck = (number as f64 * 0.618_033_988_75).fract();
                let winner = u32::from(luck >= chance);
                let people = launch.teams.iter().flat_map(|team| &team.players);
                let tokens: Vec<_> = people.map(|p| (p.id.clone(), "t".to_owned())).collect();
                let one = tokens[number as usize % tokens.len()].0.clone();
                if host
                    .publish(&launch.match_id, "game", tokens)
                    .await
                    .is_err()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                {
                    let mut reported = seen.reported.lock().unwrap();
                    reported.push_back(launch.match_id.clone());
                    if reported.len() > 1000 {
                        reported.pop_front();
                    }
                }
                let (outcome, leavers, count) = match absent {
                    true => (Outcome::NoContest, vec![one], &seen.called_off),
                    false => (Outcome::Won(winner), vec![], &seen.played),
                };
                if host
                    .report(&launch.match_id, outcome, leavers)
                    .await
                    .is_ok()
                {
                    count.fetch_add(1, Relaxed);
                }
            });
        }
    });
    for number in 0..players {
        let (target, seen) = (target.clone(), seen.clone());
        tokio::spawn(async move {
            let mut round = number as u64;
            let mut blocked = false;
            let mut life = 0;
            loop {
                life += 1;
                // Nobody plays forever: a new person takes the place now and then. Besides,
                // ratings drift apart with thousands of matches each (see `erps-sim years`).
                blocked &= life % LIVES != 0;
                // A new connection now and then, as after a crash of the game.
                let options = target.options(format!("soak-{number}-{}", life / LIVES));
                let Ok(mut client) = Client::connect(options).await else {
                    seen.refused.fetch_add(1, Relaxed);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                };
                seen.connects.fetch_add(1, Relaxed);
                if let (false, Some(id)) = (blocked, client.player_id().map(str::to_owned)) {
                    blocked = true;
                    let others: Vec<String> = {
                        let mut ids = seen.ids.lock().unwrap();
                        ids.push(id);
                        if ids.len() > 1000 {
                            ids.drain(..500);
                        }
                        ids.iter()
                            .rev()
                            .skip(1)
                            .step_by(7)
                            .take(3)
                            .cloned()
                            .collect()
                    };
                    for other in others {
                        client.block_player(other, "soak").await.unwrap();
                    }
                }
                let _events = client.events().await.unwrap();
                let _ = client.create_party("Soak").await;
                for _ in 0..500 {
                    round += 1;
                    let time = Instant::now();
                    let Ok(state) = client.get_state().await else {
                        break;
                    };
                    if let Some(profile) = &state.profile {
                        let rating = profile.rating_five_v_five;
                        seen.ratings.lock().unwrap().insert(number, rating);
                    }
                    let mut worked = Ok(());
                    if let Some(proposal) = state.proposal_id {
                        let _ = client.accept_match(proposal).await;
                    } else if let (None, Some(party)) = (state.match_id, state.party) {
                        if party.state != "Queued" {
                            let regions = ["tw".to_owned()];
                            let queue = client
                                .enqueue(party.id, party.revision, Mode::FiveVsFive, regions)
                                .await;
                            worked = queue.map(drop);
                        } else if round % 11 == 0 {
                            let _ = client.cancel_queue(party.id, party.revision).await;
                        }
                    }
                    if worked.is_err() {
                        // Suspended for not showing up, or somebody was faster.
                        seen.refused.fetch_add(1, Relaxed);
                    }
                    if round % 16 == 0 {
                        let sample = time.elapsed().as_secs_f64() * 1e3;
                        seen.samples.lock().unwrap().push(sample);
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        });
    }
    let started = Instant::now();
    let mut before = 0;
    while started.elapsed().as_secs() < seconds {
        tokio::time::sleep(Duration::from_secs((seconds / 10).clamp(1, 300))).await;
        let played = seen.played.load(Relaxed);
        let lately = played - before;
        before = played;
        let ratings: Vec<f64> = {
            let ratings = seen.ratings.lock().unwrap();
            ratings.values().map(|rating| f64::from(*rating)).collect()
        };
        let mean = ratings.iter().sum::<f64>() / ratings.len().max(1) as f64;
        let square = ratings.iter().map(|r| (r - mean).powi(2)).sum::<f64>();
        let spread = (square / ratings.len().max(1) as f64).sqrt();
        let samples = std::mem::take(&mut *seen.samples.lock().unwrap());
        println!(
            "soak {} {:>5}s matches={played} lately={lately} rating_spread={spread:.0} withdrawn={} called_off={} connects={} refused={} memory={:.1}MB journal={:.0}KB steps: {}",
            target.kind(),
            started.elapsed().as_secs(),
            seen.withdrawn.load(Relaxed),
            seen.called_off.load(Relaxed),
            seen.connects.load(Relaxed),
            seen.refused.load(Relaxed),
            rss_mb(),
            std::fs::metadata(&path).map_or(0.0, |m| m.len() as f64 / 1e3),
            percentiles(samples),
        );
        assert!(lately > 0, "nobody was matched any more");
    }
    let _ = std::fs::remove_file(path);
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let limit = Duration::from_secs(60);
    let threads = std::env::var("ERPS_BENCH_THREADS");
    let threads = threads.map_or(Ok(8), |text| text.parse())?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    let number = |index: usize| -> anyhow::Result<usize> {
        args.get(index)
            .ok_or_else(|| anyhow::anyhow!("missing argument {index}"))?
            .parse()
            .map_err(Into::into)
    };
    runtime.block_on(async {
        match args.first().map(String::as_str) {
            Some("burst5") => burst(number(1)?, QueueMode::FiveVsFive, limit).await,
            Some("burst1") => burst(number(1)?, QueueMode::OneVsOne, limit).await,
            Some("loopback") => loopback(number(1)?, number(2)?, number(3)?).await,
            Some("connects") => connects(number(1)?, number(2)?).await,
            Some("churn") => churn(number(1)?, number(2)? as u64).await,
            #[cfg(feature = "accounts")]
            Some("accounts") => accounts::run(number(1)? as u64).await?,
            Some("newcomers") => newcomers(number(1)?).await,
            Some("rounds") => rounds(number(1)?),
            Some("soak") => soak(number(1)?, number(2)? as u64).await,
            _ => anyhow::bail!(
                "Usage: erps-bench burst5 <players> | burst1 <players> | loopback <queued> <clients> <requests> | connects <clients> <each> | churn <per second> <seconds> | newcomers <players> | rounds <players> | accounts <seconds> (with --features accounts) | soak <players> <seconds>"
            ),
        }
        Ok(())
    })?;
    // Do not wait for a stuck matching round.
    runtime.shutdown_background();
    std::process::exit(0)
}
