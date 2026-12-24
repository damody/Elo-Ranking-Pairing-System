//! Performance probe for the authority: matching rounds, command throughput,
//! request latency and memory. Uses only public service APIs, so the same probe
//! measures any version of the core.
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

/// Request latency over a real loopback gRPC connection while `queued` players wait.
async fn loopback(queued: usize, clients: usize, requests: usize) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let config = ErpsConfig {
        allow_development_plaintext: true,
        ..Default::default()
    };
    tokio::spawn(erps::grpc::serve(addr, config, std::future::pending()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut tasks = Vec::new();
    for client in 0..clients {
        tasks.push(tokio::spawn(async move {
            let mut rpc = MatchmakingServiceClient::connect(format!("http://{addr}"))
                .await
                .unwrap();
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
        "loopback queued={queued} clients={clients} requests={} {}",
        samples.len(),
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

/// Keeps players queueing, playing and reconnecting over real connections and prints the
/// memory of the whole process, clients included.
async fn soak(players: usize, seconds: u64) {
    use erps_client::{
        host::{Host, HostEvent, HostOptions, Outcome},
        Client, ConnectOptions, QueueMode as Mode,
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let path = std::env::temp_dir().join(format!("erps-soak-{}.jsonl", std::process::id()));
    let config = ErpsConfig {
        allow_development_plaintext: true,
        state_path: Some(path.display().to_string()),
        ..Default::default()
    };
    tokio::spawn(erps::grpc::serve(addr, config, std::future::pending()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let options =
        move |name: String| ConnectOptions::plaintext_loopback(format!("http://{addr}"), name);
    let (host, mut launches) = Host::connect(HostOptions::five_v_five(
        options("host".into()),
        uuid::Uuid::from_u128(1).to_string(),
        "tw",
        "game",
        100,
    ))
    .await
    .unwrap();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let finished = done.clone();
    tokio::spawn(async move {
        while let Some(event) = launches.recv().await {
            let HostEvent::Launch(launch) = event else {
                continue;
            };
            let (host, finished) = (host.clone(), finished.clone());
            tokio::spawn(async move {
                let people = launch.teams.iter().flat_map(|team| &team.players);
                let tokens: Vec<_> = people.map(|p| (p.id.clone(), "t".to_owned())).collect();
                if host.publish(&launch.match_id, "game", tokens).await.is_ok() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let _ = host.report(&launch.match_id, Outcome::Won(0), []).await;
                    finished.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    });
    for number in 0..players {
        tokio::spawn(async move {
            let mut round = 0u64;
            loop {
                // A new connection now and then, as after a crash of the game.
                let mut client = Client::connect(options(format!("soak-{number}")))
                    .await
                    .unwrap();
                let _events = client.events().await.unwrap();
                let _ = client.create_party("Soak").await;
                for _ in 0..500 {
                    round += 1;
                    let Ok(state) = client.get_state().await else {
                        break;
                    };
                    if let Some(proposal) = state.proposal_id {
                        let _ = client.accept_match(proposal).await;
                    } else if let (None, Some(party)) = (state.match_id, state.party) {
                        if party.state != "Queued" {
                            let regions = ["tw".to_owned()];
                            let _ = client
                                .enqueue(party.id, party.revision, Mode::FiveVsFive, regions)
                                .await;
                        } else if round % 11 == 0 {
                            let _ = client.cancel_queue(party.id, party.revision).await;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        });
    }
    let started = Instant::now();
    while started.elapsed().as_secs() < seconds {
        tokio::time::sleep(Duration::from_secs((seconds / 10).max(1))).await;
        println!(
            "soak {:>4}s matches={} memory={:.1}MB journal={:.0}KB",
            started.elapsed().as_secs(),
            done.load(std::sync::atomic::Ordering::Relaxed),
            rss_mb(),
            std::fs::metadata(&path).map_or(0.0, |m| m.len() as f64 / 1e3),
        );
    }
    let _ = std::fs::remove_file(path);
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let limit = Duration::from_secs(60);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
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
            Some("rounds") => rounds(number(1)?),
            Some("soak") => soak(number(1)?, number(2)? as u64).await,
            _ => anyhow::bail!(
                "Usage: erps-bench burst5 <players> | burst1 <players> | loopback <queued> <clients> <requests> | rounds <players> | soak <players> <seconds>"
            ),
        }
        Ok(())
    })?;
    // Do not wait for a stuck matching round.
    runtime.shutdown_background();
    std::process::exit(0)
}
