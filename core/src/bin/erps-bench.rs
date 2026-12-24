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
            _ => anyhow::bail!(
                "Usage: erps-bench burst5 <players> | burst1 <players> | loopback <queued> <clients> <requests>"
            ),
        }
        Ok(())
    })?;
    // Do not wait for a stuck matching round.
    runtime.shutdown_background();
    std::process::exit(0)
}
