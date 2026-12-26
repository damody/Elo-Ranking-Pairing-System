//! ERPS as its users see it: real sockets, the public client and host SDKs, many players at
//! once, restarts, and wrong or repeated requests.
use erps::{matching::bot_fill::BotFillPolicy, ErpsConfig};
use erps_client::{
    host::{Host, HostEvent, HostOptions, Launch, Outcome},
    Client, ConnectOptions, Error, Event, QueueMode,
};
use erps_proto::v1::{
    self as pb, admin_service_client::AdminServiceClient,
    matchmaking_service_client::MatchmakingServiceClient,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{SocketAddr, TcpListener},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::oneshot, time::timeout};
use tokio_stream::StreamExt;
use tonic::Code;

const LONG: Duration = Duration::from_secs(20);

/// Runs in a runtime of its own, so stopping it ends every connection like a real exit.
struct Server {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    done: Option<oneshot::Receiver<()>>,
    runtime: Option<tokio::runtime::Runtime>,
}
impl Drop for Server {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
impl Server {
    async fn start(config: ErpsConfig) -> Self {
        Self::start_at(Self::bind(0), config).await
    }
    fn bind(port: u16) -> TcpListener {
        TcpListener::bind(("127.0.0.1", port)).unwrap()
    }
    /// For a server that comes back where it was: a port the system gives to nobody else while
    /// it is away. The ones it chooses itself are above these.
    fn bind_lasting() -> TcpListener {
        (0..100)
            .find_map(|_| {
                let port = 20_000 + (uuid::Uuid::new_v4().as_u128() % 10_000) as u16;
                TcpListener::bind(("127.0.0.1", port)).ok()
            })
            .expect("no free port")
    }
    async fn start_at(listener: TcpListener, config: ErpsConfig) -> Self {
        let addr = listener.local_addr().unwrap();
        let config = ErpsConfig {
            allow_development_plaintext: true,
            graceful_shutdown_seconds: 1,
            ..config
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let (finished, done) = oneshot::channel();
        runtime.spawn(async move {
            // Open streams outlive the grace period in some tests; that is not an error here.
            let _ = erps::grpc::serve(listener, config, async {
                let _ = stopped.await;
            })
            .await;
            let _ = finished.send(());
        });
        Self {
            addr,
            stop: Some(stop),
            done: Some(done),
            runtime: Some(runtime),
        }
    }
    fn options(&self, token: impl Into<String>) -> ConnectOptions {
        ConnectOptions::plaintext_loopback(format!("http://{}", self.addr), token)
    }
    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        timeout(LONG, self.done.take().unwrap())
            .await
            .unwrap()
            .unwrap();
    }
    async fn host(&self, matches: u32) -> (Host, tokio::sync::mpsc::Receiver<HostEvent>) {
        let mut options = HostOptions::five_v_five(
            self.options("host-secret"),
            uuid::Uuid::from_u128(7).to_string(),
            "tw",
            "127.0.0.1:7000",
            matches,
        );
        options.mode_costs.push((QueueMode::OneVsOne, 1));
        options.heartbeat = Duration::from_millis(100);
        Host::connect(options).await.unwrap()
    }
}
async fn queued(
    server: &Server,
    name: &str,
    mode: QueueMode,
) -> (Client, erps_client::EventStream) {
    let mut client = Client::connect(server.options(name)).await.unwrap();
    let events = client.events().await.unwrap();
    let party = client.create_party("Solo").await.unwrap();
    client
        .enqueue(party.entity_id, party.revision, mode, ["tw".to_owned()])
        .await
        .unwrap();
    (client, events)
}
fn tokens(launch: &Launch) -> Vec<(String, String)> {
    let players = launch.teams.iter().flat_map(|team| &team.players);
    players
        .map(|p| (p.id.clone(), format!("for-{}", p.id)))
        .collect()
}
async fn next_launch(events: &mut tokio::sync::mpsc::Receiver<HostEvent>) -> Launch {
    loop {
        match timeout(LONG, events.recv()).await.unwrap().unwrap() {
            HostEvent::Launch(launch) => return launch,
            HostEvent::Cancel { .. } => {}
            HostEvent::Refused(error) => panic!("host refused: {error}"),
        }
    }
}
/// Accepts whatever is proposed until the player can join a match.
async fn into_match(
    client: &mut Client,
    events: &mut erps_client::EventStream,
) -> erps_client::Match {
    timeout(LONG, async {
        loop {
            match events.next().await.unwrap() {
                Ok(Event::Proposal { proposal_id, .. }) => {
                    let _ = client.accept_match(proposal_id).await;
                }
                Ok(Event::Matched {
                    match_id,
                    mode,
                    teams,
                    names,
                    bots,
                    endpoint,
                    connection_token,
                }) => {
                    return erps_client::Match {
                        match_id,
                        mode,
                        teams,
                        names,
                        bots,
                        endpoint,
                        connection_token,
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .expect("no match")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_players_play_and_are_rated() {
    let server = Server::start(ErpsConfig::default()).await;
    let (host, mut launches) = server.host(4).await;
    let mut players = Vec::new();
    for number in 0..10 {
        players.push(queued(&server, &format!("p{number}"), QueueMode::FiveVsFive).await);
    }
    let joining = players
        .into_iter()
        .map(|(mut client, mut events)| {
            tokio::spawn(async move {
                let found = into_match(&mut client, &mut events).await;
                (client, events, found)
            })
        })
        .collect::<Vec<_>>();
    let launch = next_launch(&mut launches).await;
    assert_eq!(launch.mode, QueueMode::FiveVsFive);
    assert!(launch
        .teams
        .iter()
        .all(|t| t.players.len() == 5 && t.bots.is_empty()));
    assert!(launch.teams[0]
        .players
        .iter()
        .all(|p| p.rating_five_v_five == 1000));
    host.publish(&launch.match_id, "127.0.0.1:7001", tokens(&launch))
        .await
        .unwrap();
    let mut clients = Vec::new();
    for task in joining {
        let (client, events, found) = task.await.unwrap();
        let id = client.player_id().unwrap().to_owned();
        assert_eq!(found.match_id, launch.match_id);
        assert_eq!(found.endpoint, "127.0.0.1:7001");
        assert_eq!(found.connection_token, format!("for-{id}"));
        assert!(
            !format!("{found:?}").contains("for-"),
            "tokens must not be logged"
        );
        clients.push((client, events));
    }
    // A player whose game crashed learns how to get back.
    let mut again = Client::connect(server.options("p3")).await.unwrap();
    let state = again.get_state().await.unwrap();
    assert_eq!(state.current_match.unwrap().endpoint, "127.0.0.1:7001");

    let leaver = launch.teams[1].players[0].id.clone();
    host.report(&launch.match_id, Outcome::Won(0), [leaver.clone()])
        .await
        .unwrap();
    host.report(&launch.match_id, Outcome::Won(1), [])
        .await
        .expect("a repeated report is accepted and ignored");
    let winners: BTreeSet<_> = launch.teams[0]
        .players
        .iter()
        .map(|p| p.id.clone())
        .collect();
    for (client, _) in &mut clients {
        let state = client.get_state().await.unwrap();
        let profile = state.profile.unwrap();
        let expected = match () {
            _ if winners.contains(&profile.id) => (1020, 100),
            _ if profile.id == leaver => (980, 90),
            _ => (990, 100),
        };
        assert_eq!((profile.rating_five_v_five, profile.credit), expected);
        assert!(state.current_match.is_none());
        assert_eq!(state.party.unwrap().state, "Idle");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_player_gets_a_match_with_bots() {
    let server = Server::start(ErpsConfig {
        bot_fill: BotFillPolicy {
            enabled: true,
            after_seconds: 1,
            join_after_seconds: 0,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let (host, mut launches) = server.host(1).await;
    let (mut client, mut events) = queued(&server, "alone", QueueMode::FiveVsFive).await;
    let joined = tokio::spawn(async move { into_match(&mut client, &mut events).await });
    let launch = next_launch(&mut launches).await;
    let bots: Vec<_> = launch.teams.iter().map(|team| team.bots.len()).collect();
    assert_eq!(bots, [4, 5]);
    host.publish(&launch.match_id, "game", tokens(&launch))
        .await
        .unwrap();
    let found = joined.await.unwrap();
    assert_eq!(found.bots.iter().map(Vec::len).collect::<Vec<_>>(), [4, 5]);
    assert_eq!(found.bots[1][0].level, 1);
}

/// ERPS stops in the middle of a match and starts again from its state file. The players keep
/// their match, the host delivers the result by itself, and the new ratings survive too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_in_the_middle_of_a_match_loses_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let config = |path: &Path| ErpsConfig {
        state_path: Some(path.display().to_string()),
        ..Default::default()
    };
    let path = folder.path().join("state.jsonl");
    let server = Server::start_at(Server::bind_lasting(), config(&path)).await;
    let port = server.addr.port();
    let (host, mut launches) = server.host(2).await;
    let mut joining = Vec::new();
    for name in ["left", "right"] {
        let (mut client, mut events) = queued(&server, name, QueueMode::OneVsOne).await;
        joining.push(tokio::spawn(async move {
            into_match(&mut client, &mut events).await;
            (client, events)
        }));
    }
    let launch = next_launch(&mut launches).await;
    host.publish(&launch.match_id, "game", tokens(&launch))
        .await
        .unwrap();
    let mut clients = Vec::new();
    for task in joining {
        clients.push(task.await.unwrap());
    }
    server.stop().await;

    // The match ends while ERPS is away.
    let reporting = {
        let (host, id) = (host.clone(), launch.match_id.clone());
        tokio::spawn(async move { host.report(&id, Outcome::Won(0), []).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let server = Server::start_at(Server::bind(port), config(&path)).await;
    timeout(LONG, reporting).await.unwrap().unwrap().unwrap();
    // The old clients reconnect by themselves, commands included.
    for (client, _) in &mut clients {
        let state = timeout(LONG, async {
            loop {
                match client.get_state().await {
                    Ok(state) => return state,
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("a client stays locked out after the restart");
        assert!(state.current_match.is_none());
    }
    server.stop().await;
    let server = Server::start_at(Server::bind(port), config(&path)).await;
    let mut ratings = Vec::new();
    for name in ["left", "right"] {
        let mut client = Client::connect(server.options(name)).await.unwrap();
        let state = client.get_state().await.unwrap();
        let rating = state.profile.unwrap().rating_one_v_one;
        ratings.push(rating);
        // Kept through the second restart, each with their own numbers.
        let last = state.last_match.expect("the result is gone");
        assert_eq!(last.match_id, launch.match_id);
        assert_eq!(last.outcome, Outcome::Won(0));
        assert_eq!(last.own_team == 0, rating > 1000);
        assert_eq!(last.rating, Some((1000, rating)));
        assert_eq!(last.credit, Some((100, 100)));
        assert!(!last.left && !last.host_lost);
    }
    ratings.sort();
    assert_eq!(ratings, [980, 1020]);
}

/// Players hammer the service from many connections while hosts run the matches. Nobody may
/// ever sit in two matches, everybody gets answers, and nothing deadlocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_players_at_once_never_meet_twice() {
    const PLAYERS: usize = 60;
    const GAMES: usize = 25;
    let server = Arc::new(Server::start(ErpsConfig::default()).await);
    let (host, mut launches) = server.host(50).await;
    let started = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let playing = Arc::new(std::sync::Mutex::new(BTreeMap::<String, String>::new()));
    let games = {
        let (playing, started, finished) = (playing.clone(), started.clone(), finished.clone());
        tokio::spawn(async move {
            loop {
                let launch = match launches.recv().await {
                    Some(HostEvent::Launch(launch)) => launch,
                    Some(HostEvent::Cancel { .. }) => continue,
                    _ => return,
                };
                let ids: Vec<_> = tokens(&launch).into_iter().map(|(id, _)| id).collect();
                assert_eq!(ids.len(), 10);
                for id in &ids {
                    let before = playing
                        .lock()
                        .unwrap()
                        .insert(id.clone(), launch.match_id.clone());
                    assert_eq!(before, None, "a player is in two matches");
                }
                started.fetch_add(1, Ordering::Relaxed);
                let (host, playing, finished) = (host.clone(), playing.clone(), finished.clone());
                tokio::spawn(async move {
                    host.publish(&launch.match_id, "game", tokens(&launch))
                        .await
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    for id in &ids {
                        playing.lock().unwrap().remove(id);
                    }
                    host.report(&launch.match_id, Outcome::Won(0), [])
                        .await
                        .unwrap();
                    finished.fetch_add(1, Ordering::Relaxed);
                });
            }
        })
    };
    let mut players = Vec::new();
    for number in 0..PLAYERS {
        let (server, finished) = (server.clone(), finished.clone());
        players.push(tokio::spawn(async move {
            let mut client = Client::connect(server.options(format!("busy{number}")))
                .await
                .unwrap();
            let mut events = client.events().await.unwrap();
            client.create_party("Busy").await.unwrap();
            let mut step = number;
            while finished.load(Ordering::Relaxed) < GAMES {
                step += 1;
                let state = client.get_state().await.unwrap();
                if let Some(proposal) = state.proposal_id {
                    let _ = client.accept_match(proposal).await;
                } else if state.match_id.is_none() {
                    let party = state.party.unwrap();
                    if party.state == "Queued" && step % 7 == 0 {
                        let _ = client.cancel_queue(party.id, party.revision).await;
                    } else if party.state != "Queued" {
                        let _ = client
                            .enqueue(
                                party.id,
                                party.revision,
                                QueueMode::FiveVsFive,
                                ["tw".to_owned()],
                            )
                            .await;
                    }
                }
                let _ = timeout(Duration::from_millis(20), events.next()).await;
            }
        }));
    }
    for task in players {
        timeout(Duration::from_secs(60), task)
            .await
            .expect("the service stopped answering")
            .unwrap();
    }
    assert!(started.load(Ordering::Relaxed) >= GAMES);
    assert!(!games.is_finished(), "a match broke a rule");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_and_repeated_requests_are_answered_without_side_effects() {
    let server = Server::start(ErpsConfig::default()).await;
    let url = format!("http://{}", server.addr);
    let mut rpc = MatchmakingServiceClient::connect(url).await.unwrap();
    let api = || {
        Some(pb::ApiVersion {
            major: 1,
            ..Default::default()
        })
    };
    let mut sessions = Vec::new();
    for name in ["a", "b", "c"] {
        let request = pb::ConnectRequest {
            api: api(),
            auth_token: name.into(),
        };
        sessions.push(rpc.open_session(request).await.unwrap().into_inner());
    }
    let meta = |who: usize, request: &str| {
        Some(pb::MutationMeta {
            api: api(),
            request_id: request.into(),
            session_token: sessions[who].session_token.clone(),
        })
    };
    let create = |who, request: &str| pb::CreatePartyRequest {
        meta: meta(who, request),
        name: "Team".into(),
    };
    let first = rpc
        .create_party(create(0, "r1"))
        .await
        .unwrap()
        .into_inner();
    let repeat = rpc
        .create_party(create(0, "r1"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first, repeat, "the same request gives the same answer");
    let second = rpc.create_party(create(0, "r2")).await.unwrap_err();
    assert_eq!(second.code(), Code::AlreadyExists);
    let other = rpc
        .create_party(create(1, "r1"))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(
        first.entity_id, other.entity_id,
        "request IDs belong to one player"
    );

    // A leader cannot remove somebody from another party, nor leave for them.
    let kick = pb::MemberRequest {
        meta: meta(0, "kick"),
        party_id: first.entity_id.clone(),
        revision: first.revision,
        player_id: sessions[1].player_id.clone(),
    };
    assert_eq!(
        rpc.kick_member(kick).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    let leave = pb::PartyRequest {
        meta: meta(2, "leave"),
        party_id: first.entity_id.clone(),
        revision: first.revision,
    };
    assert_eq!(
        rpc.leave_party(leave).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    let state = |who: usize| pb::StateRequest {
        session_token: sessions[who].session_token.clone(),
        api: api(),
    };
    let party = rpc
        .get_state(state(1))
        .await
        .unwrap()
        .into_inner()
        .party
        .unwrap();
    assert_eq!(party.party_id, other.entity_id);

    let enqueue = |request: &str, regions: &[&str], mode: i32| pb::EnqueueRequest {
        meta: meta(0, request),
        party_id: first.entity_id.clone(),
        revision: first.revision,
        mode,
        allowed_regions: regions.iter().map(ToString::to_string).collect(),
        no_bots: false,
    };
    for (request, regions, mode) in [
        ("e1", vec![], 2),
        ("e2", vec![" "], 2),
        ("e3", vec!["tw"], 0),
    ] {
        let error = rpc
            .enqueue(enqueue(request, &regions, mode))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{request}");
    }
    let cancel = |request: &str, revision| pb::PartyRequest {
        meta: meta(0, request),
        party_id: first.entity_id.clone(),
        revision,
    };
    let early = rpc
        .cancel_queue(cancel("c1", first.revision))
        .await
        .unwrap_err();
    assert_eq!(
        early.code(),
        Code::FailedPrecondition,
        "nothing to cancel yet"
    );
    let ticket = rpc
        .enqueue(enqueue("e4", &["tw", "tw"], 2))
        .await
        .unwrap()
        .into_inner();
    let same = rpc
        .enqueue(enqueue("e4", &["tw"], 2))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ticket, same);
    let stale = rpc
        .cancel_queue(cancel("c2", first.revision))
        .await
        .unwrap_err();
    assert_eq!(stale.code(), Code::Aborted);
    rpc.cancel_queue(cancel("c3", ticket.revision))
        .await
        .unwrap();

    // Invites: too many players, reuse, nonsense.
    let revision = ticket.revision + 1;
    let invite = pb::InviteRequest {
        meta: meta(0, "i1"),
        party_id: first.entity_id.clone(),
        revision,
        ttl_seconds: 60,
        uses: 1,
    };
    let token = rpc.create_invite(invite).await.unwrap().into_inner().token;
    let join = |who, request: &str, token: &str| pb::JoinPartyRequest {
        meta: meta(who, request),
        invite_token: token.into(),
    };
    let member = rpc.join_party(join(1, "j1", &token)).await.unwrap_err();
    assert_eq!(
        member.code(),
        Code::AlreadyExists,
        "already in another party"
    );
    rpc.join_party(join(2, "j2", &token))
        .await
        .expect("a failed join must not use the invite up");
    let used = rpc.join_party(join(2, "j3", "nonsense")).await.unwrap_err();
    assert_eq!(used.code(), Code::AlreadyExists);

    let mut wrong = create(1, "r9");
    wrong.meta.as_mut().unwrap().session_token = "nobody".into();
    assert_eq!(
        rpc.create_party(wrong).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    let mut old = create(1, "r9");
    old.meta.as_mut().unwrap().api = Some(pb::ApiVersion {
        major: 9,
        ..Default::default()
    });
    assert_eq!(
        rpc.create_party(old).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        rpc.create_party(pb::CreatePartyRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let huge = create(1, &"x".repeat(200));
    assert_eq!(
        rpc.create_party(huge).await.unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
async fn a_host_with_a_stale_generation_is_refused() {
    let server = Server::start(ErpsConfig::default()).await;
    let (_host, _events) = server.host(1).await;
    let mut old = HostOptions::five_v_five(
        server.options("host-secret"),
        uuid::Uuid::from_u128(7).to_string(),
        "tw",
        "x",
        1,
    );
    old.generation = 1;
    let Err(Error::Rpc(status)) = Host::connect(old).await else {
        panic!("an older process must not take over");
    };
    assert_eq!(status.code(), Code::FailedPrecondition);
}
#[tokio::test]
async fn a_rejected_match_moves_on_and_players_keep_their_place() {
    let server = Server::start(ErpsConfig::default()).await;
    let (host, mut launches) = server.host(1).await;
    let mut clients = Vec::new();
    for name in ["x", "y"] {
        clients.push(queued(&server, name, QueueMode::OneVsOne).await);
    }
    let accepting: Vec<_> = clients
        .into_iter()
        .map(|(mut client, mut events)| {
            tokio::spawn(async move { into_match(&mut client, &mut events).await })
        })
        .collect();
    let refused = next_launch(&mut launches).await;
    host.reject(&refused.match_id, "disk full").await.unwrap();
    // The only machine gets a rest of ten seconds, then the same players are offered again.
    let next = next_launch(&mut launches).await;
    assert_ne!(next.match_id, refused.match_id);
    host.publish(&next.match_id, "game", tokens(&next))
        .await
        .unwrap();
    for task in accepting {
        assert_eq!(task.await.unwrap().match_id, next.match_id);
    }
}
#[test]
fn device_secrets_make_stable_private_accounts() {
    use erps::grpc::{DeviceTokenValidator, TokenValidator};
    let secret = "k3J9xQ7mZ2pL8vT4nR6sW1yB5cD0fGhA";
    let id = DeviceTokenValidator.validate(secret).unwrap();
    assert_eq!(id, DeviceTokenValidator.validate(secret).unwrap());
    assert_ne!(
        id,
        DeviceTokenValidator
            .validate(&secret.replace('k', "K"))
            .unwrap()
    );
    for weak in ["", "short", &"a".repeat(64), &secret.repeat(9)] {
        assert!(DeviceTokenValidator.validate(weak).is_err());
    }
}
#[test]
fn token_maps_are_read_from_text() {
    use erps::grpc::{StaticTokenValidator, TokenValidator};
    let id = uuid::Uuid::from_u128(5);
    let map = StaticTokenValidator::from_json(&format!("{{\"secret\": \"{id}\"}}")).unwrap();
    assert_eq!(map.validate("secret").unwrap().as_uuid(), id);
    assert!(map.validate("other").is_err());
    assert!(StaticTokenValidator::from_json("C:/tokens.json").is_err());
}

async fn until<T>(
    events: &mut erps_client::EventStream,
    mut wanted: impl FnMut(Event) -> Option<T>,
) -> T {
    timeout(LONG, async {
        loop {
            if let Ok(event) = events.next().await.unwrap() {
                if let Some(found) = wanted(event) {
                    return found;
                }
            }
        }
    })
    .await
    .expect("the event never came")
}

/// Every party command over a real connection, seen by the other members too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn party_commands_reach_every_member() {
    let server = Server::start(ErpsConfig::default()).await;
    let mut leader = Client::connect(server.options("leader")).await.unwrap();
    let mut friend = Client::connect(server.options("friend")).await.unwrap();
    let mut third = Client::connect(server.options("third")).await.unwrap();
    let mut seen = friend.events().await.unwrap();
    let party = leader.create_party("Before").await.unwrap();
    let id = party.entity_id;
    let invite = leader
        .create_invite(&id, party.revision, 60, 2)
        .await
        .unwrap();
    friend.join_party(&invite).await.unwrap();
    let joined = third.join_party(&invite).await.unwrap();
    let Err(Error::Rpc(status)) = friend.rename_party(&id, joined.revision, "Mine").await else {
        panic!("only the leader may rename");
    };
    assert_eq!(status.code(), Code::FailedPrecondition);
    let renamed = leader
        .rename_party(&id, joined.revision, "After")
        .await
        .unwrap();
    let party = until(&mut seen, |event| match event {
        Event::Party(party) if party.name == "After" => Some(party),
        _ => None,
    })
    .await;
    assert_eq!(party.members.len(), 3);
    assert_eq!(party.revision, renamed.revision);
    assert_eq!(party.player_details.len(), 3);
    assert_eq!(party.leader_id, leader.player_id().unwrap());

    let kicked = third.player_id().unwrap().to_owned();
    leader.block_player(&kicked, "first").await.unwrap();
    leader.block_player(&kicked, "玉子 12-25\n").await.unwrap();
    let listed = leader.blocked_players().await.unwrap();
    assert_eq!((listed.len(), &listed[0].player_id), (1, &kicked));
    assert_eq!(listed[0].label, "玉子 12-25");
    assert!(third.blocked_players().await.unwrap().is_empty());
    assert!(leader.block_player("nonsense", "").await.is_err());
    leader.unblock_player(&kicked).await.unwrap();
    assert!(leader.blocked_players().await.unwrap().is_empty());
    let after = leader
        .kick_member(&id, renamed.revision, &kicked)
        .await
        .unwrap();
    assert!(third.get_state().await.unwrap().party.is_none());
    // The leader leaves: somebody else has to lead the party.
    leader.leave_party(&id, after.revision).await.unwrap();
    let party = until(&mut seen, |event| match event {
        Event::Party(party) if party.members.len() == 1 => Some(party),
        _ => None,
    })
    .await;
    assert_eq!(party.leader_id, friend.player_id().unwrap());
    assert!(leader.get_state().await.unwrap().party.is_none());
    leader.shutdown().await;
    assert!(matches!(leader.get_state().await, Err(Error::NotConnected)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusing_a_match_tells_both_sides_and_costs_only_one() {
    let server = Server::start(ErpsConfig::default()).await;
    let (_host, _launches) = server.host(1).await;
    let (mut no, mut no_events) = queued(&server, "no", QueueMode::OneVsOne).await;
    let (_yes, mut yes_events) = queued(&server, "yes", QueueMode::OneVsOne).await;
    let proposal = |event| match event {
        Event::Proposal {
            proposal_id,
            deadline_ms,
        } => Some((proposal_id, deadline_ms)),
        _ => None,
    };
    let (id, deadline) = until(&mut no_events, proposal).await;
    assert_eq!(
        until(&mut yes_events, proposal).await,
        (id.clone(), deadline)
    );
    let state = no.get_state().await.unwrap();
    assert_eq!(state.proposal_id.as_ref(), Some(&id));
    assert_eq!(state.proposal_deadline_ms, Some(deadline));
    no.reject_match(&id).await.unwrap();
    let cancelled = |event| match event {
        Event::ProposalCancelled {
            proposal_id,
            credit,
            eligible,
            ..
        } => Some((proposal_id, credit, eligible)),
        _ => None,
    };
    let (first, credit, _) = until(&mut no_events, cancelled).await;
    assert_eq!(first, id);
    assert!(credit < 100);
    let (second, credit, eligible) = until(&mut yes_events, cancelled).await;
    assert_eq!((second, credit, eligible), (id, 100, true));
}

/// The machine disappears during a match and comes back too late.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_machine_frees_the_players_and_the_admin_sees_it() {
    let server = Server::start(ErpsConfig {
        lost_match_seconds: 1,
        ..Default::default()
    })
    .await;
    let mut admin = AdminServiceClient::connect(format!("http://{}", server.addr))
        .await
        .unwrap();
    let ask = || pb::AdminSnapshotRequest {
        api: Some(pb::ApiVersion {
            major: 1,
            ..Default::default()
        }),
    };
    let (host, mut launches) = server.host(3).await;
    let mut joining = Vec::new();
    for name in ["left", "right"] {
        let (mut client, mut events) = queued(&server, name, QueueMode::OneVsOne).await;
        joining.push(tokio::spawn(async move {
            into_match(&mut client, &mut events).await;
            (client, events)
        }));
    }
    let launch = next_launch(&mut launches).await;
    host.publish(&launch.match_id, "game", tokens(&launch))
        .await
        .unwrap();
    let mut players = Vec::new();
    for task in joining {
        players.push(task.await.unwrap());
    }
    let (_waiting, _events) = queued(&server, "waiting", QueueMode::FiveVsFive).await;
    let snapshot = admin.snapshot(ask()).await.unwrap().into_inner();
    let servers = snapshot.servers.unwrap().servers;
    assert_eq!((servers.len(), servers[0].capacity_used), (1, 1));
    assert_eq!(servers[0].running_instances, 1);
    assert_eq!(snapshot.matches, 1);
    let queue = &snapshot.queues[0];
    assert_eq!(
        (queue.region.as_str(), queue.tickets, queue.players),
        ("tw", 1, 1)
    );
    assert!(snapshot.metrics.unwrap().commands > 0);

    drop((host, launches));
    for (client, events) in &mut players {
        let lost = until(events, |event| match event {
            Event::ServerLost { match_id } => Some(match_id),
            _ => None,
        })
        .await;
        assert_eq!(lost, launch.match_id);
        // The machine may still return for a moment; then the match ends without a result.
        let state = timeout(LONG, async {
            loop {
                let state = client.get_state().await.unwrap();
                if state.match_id.is_none() {
                    return state;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the players are never freed");
        assert!(state.current_match.is_none());
        assert_eq!(state.party.unwrap().state, "Idle");
        assert_eq!(state.profile.unwrap().rating_one_v_one, 1000);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_busy_with_other_work_gets_no_match_until_it_has_room() {
    let server = Server::start(ErpsConfig::default()).await;
    let (host, mut launches) = server.host(4).await;
    host.set_free(0);
    // Longer than a heartbeat.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (left, left_events) = queued(&server, "left", QueueMode::OneVsOne).await;
    let (right, right_events) = queued(&server, "right", QueueMode::OneVsOne).await;
    let mut players = Vec::new();
    for (mut client, mut events) in [(left, left_events), (right, right_events)] {
        let quiet = timeout(Duration::from_millis(700), async {
            while let Some(event) = events.next().await {
                if let Ok(Event::Proposal { .. }) = event {
                    return;
                }
            }
        });
        assert!(quiet.await.is_err(), "matched although nobody can host");
        let state = client.get_state().await.unwrap();
        assert!(state.ticket_id.is_some(), "still in the queue");
        players.push((client, events));
    }
    host.set_free(1);
    let accepting: Vec<_> = players
        .into_iter()
        .map(|(mut client, mut events)| {
            tokio::spawn(async move {
                while let Some(event) = events.next().await {
                    if let Ok(Event::Proposal { proposal_id, .. }) = event {
                        client.accept_match(proposal_id).await.unwrap();
                        return (client, events);
                    }
                }
                panic!("no match")
            })
        })
        .collect();
    let launch = next_launch(&mut launches).await;
    assert_eq!(launch.teams.len(), 2);
    drop(accepting);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_player_with_another_game_version_is_told_before_queueing() {
    let server = Server::start(ErpsConfig::default()).await;
    let mut options = HostOptions::five_v_five(
        server.options("host-secret").with_game_version("9:a"),
        uuid::Uuid::from_u128(7).to_string(),
        "tw",
        "127.0.0.1:7000",
        4,
    );
    options.mode_costs.push((QueueMode::OneVsOne, 1));
    let (_host, _launches) = Host::connect(options).await.unwrap();
    for (version, refused) in [("9:a", None), ("", None), ("10:b", Some("game-version"))] {
        let options = server
            .options(format!("player {version}"))
            .with_game_version(version);
        let mut client = Client::connect(options).await.unwrap();
        let party = client.create_party("Solo").await.unwrap();
        let regions = ["tw".to_owned()];
        let mode = QueueMode::OneVsOne;
        let queued = client
            .enqueue(party.entity_id, party.revision, mode, regions)
            .await;
        assert_eq!(
            queued.as_ref().err().and_then(|error| error.reason()),
            refused
        );
        assert_eq!(queued.is_ok(), refused.is_none());
    }
    let long = server.options("long").with_game_version("x".repeat(65));
    assert!(Client::connect(long).await.is_err());
}

/// Passes connections on to a server until they are silenced: then they stay open, but nothing
/// gets through any more, like a phone that lost its network.
struct Line {
    addr: SocketAddr,
    silenced: tokio::sync::watch::Sender<usize>,
}
impl Line {
    async fn to(server: SocketAddr) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (silenced, watch) = tokio::sync::watch::channel(0);
        tokio::spawn(async move {
            for number in 1.. {
                let (mut near, _) = listener.accept().await.unwrap();
                let mut watch = watch.clone();
                tokio::spawn(async move {
                    let mut far = tokio::net::TcpStream::connect(server).await.unwrap();
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut near, &mut far) => return,
                        _ = watch.wait_for(|silenced| *silenced >= number) => {}
                    }
                    std::future::pending::<()>().await
                });
            }
        });
        Self { addr, silenced }
    }
    fn options(&self, token: &str) -> ConnectOptions {
        ConnectOptions::plaintext_loopback(format!("http://{}", self.addr), token)
    }
    /// Silences the first connections; later ones work.
    fn silence(&self, connections: usize) {
        self.silenced.send(connections).unwrap();
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_player_whose_connection_died_silently_still_hears_of_the_match() {
    let server = Server::start(ErpsConfig {
        ready_timeout_seconds: 60,
        ..Default::default()
    })
    .await;
    let (_host, _launches) = server.host(1).await;
    let line = Line::to(server.addr).await;
    let mut phone = Client::connect(line.options("phone")).await.unwrap();
    let mut events = phone.events().await.unwrap();
    let mut other = Client::connect(server.options("other")).await.unwrap();
    let _others = other.events().await.unwrap();
    for (client, name) in [(&mut phone, "Phone"), (&mut other, "Other")] {
        let party = client.create_party(name).await.unwrap();
        if name == "Other" {
            line.silence(1);
        }
        let regions = ["tw".to_owned()];
        let mode = QueueMode::OneVsOne;
        let queued = client.enqueue(party.entity_id, party.revision, mode, regions);
        queued.await.unwrap();
    }
    let found = async {
        loop {
            if let Some(Ok(Event::Proposal { proposal_id, .. })) = events.next().await {
                return proposal_id;
            }
        }
    };
    // Noticed after 20 seconds at worst.
    let proposal = timeout(2 * LONG, found)
        .await
        .expect("the player heard nothing");
    phone.accept_match(proposal).await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_player_who_is_gone_without_a_word_is_not_put_into_a_match() {
    let server = Server::start(ErpsConfig {
        keepalive_seconds: 1,
        disconnect_grace_seconds: 60,
        ..Default::default()
    })
    .await;
    let (_host, _launches) = server.host(1).await;
    let line = Line::to(server.addr).await;
    let mut phone = Client::connect(line.options("phone")).await.unwrap();
    let _events = phone.events().await.unwrap();
    let party = phone.create_party("Phone").await.unwrap();
    let mode = QueueMode::OneVsOne;
    let regions = || ["tw".to_owned()];
    let queued = phone.enqueue(party.entity_id, party.revision, mode, regions());
    queued.await.unwrap();
    line.silence(usize::MAX);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let mut other = Client::connect(server.options("other")).await.unwrap();
    let mut events = other.events().await.unwrap();
    let party = other.create_party("Other").await.unwrap();
    let queued = other.enqueue(party.entity_id, party.revision, mode, regions());
    queued.await.unwrap();
    let found = async {
        while let Some(event) = events.next().await {
            if matches!(event, Ok(Event::Proposal { .. })) {
                return;
            }
        }
    };
    let found = timeout(Duration::from_secs(2), found).await;
    assert!(found.is_err(), "matched with somebody who is not there");
}

/// Everything was closed in the middle of a match and opened again, as on a computer that runs
/// server, matches and game.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_match_that_died_with_the_server_ends_soon_and_its_players_hear_of_it() {
    let folder = tempfile::tempdir().unwrap();
    let config = || ErpsConfig {
        state_path: Some(folder.path().join("state.jsonl").display().to_string()),
        ..Default::default()
    };
    let server = Server::start(config()).await;
    let (host, mut launches) = server.host(1).await;
    let mut joining = Vec::new();
    for name in ["left", "right"] {
        let (mut client, mut events) = queued(&server, name, QueueMode::OneVsOne).await;
        joining.push(tokio::spawn(async move {
            into_match(&mut client, &mut events).await;
        }));
    }
    let launch = next_launch(&mut launches).await;
    let tokens = tokens(&launch);
    host.publish(&launch.match_id, "game", tokens)
        .await
        .unwrap();
    for task in joining {
        task.await.unwrap();
    }
    drop((host, launches));
    server.stop().await;

    let server = Server::start(config()).await;
    let mut client = Client::connect(server.options("left")).await.unwrap();
    let mut events = client.events().await.unwrap();
    let before = client.get_state().await.unwrap();
    assert_eq!(before.match_id, Some(launch.match_id));
    let _host = server.host(1).await;
    let over = async {
        while let Some(event) = events.next().await {
            if matches!(event, Ok(Event::State(state)) if state.match_id.is_none()) {
                return;
            }
        }
        panic!("the events ended")
    };
    let over = timeout(Duration::from_secs(30), over).await;
    over.expect("the player still waits for a match that is gone");
    let profile = client.get_state().await.unwrap().profile.unwrap();
    assert_eq!((profile.rating_one_v_one, profile.credit), (1000, 100));
    let party = client.create_party("Again").await.unwrap();
    let regions = ["tw".to_owned()];
    let queued = client.enqueue(
        party.entity_id,
        party.revision,
        QueueMode::OneVsOne,
        regions,
    );
    queued.await.unwrap();
}
/// The same where matches are not meant to go on: nobody ever hears of the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn matches_of_the_last_run_can_be_over_at_once() {
    let folder = tempfile::tempdir().unwrap();
    let config = |resume_matches| ErpsConfig {
        state_path: Some(folder.path().join("state.jsonl").display().to_string()),
        resume_matches,
        ..Default::default()
    };
    for round in 0..3 {
        let server = Server::start(config(false)).await;
        let (_host, mut launches) = server.host(1).await;
        let mut joining = Vec::new();
        for name in ["left", "right"] {
            let (mut client, mut events) = queued(&server, name, QueueMode::OneVsOne).await;
            joining.push(tokio::spawn(async move {
                into_match(&mut client, &mut events).await;
            }));
        }
        let launch = next_launch(&mut launches).await;
        let tokens = tokens(&launch);
        _host
            .publish(&launch.match_id, "game", tokens)
            .await
            .unwrap();
        for task in joining {
            task.await
                .unwrap_or_else(|_| panic!("no match in round {round}"));
        }
        server.stop().await;
    }
    // Not even a server that resumes matches finds one now.
    let server = Server::start(config(false)).await;
    server.stop().await;
    let server = Server::start(config(true)).await;
    let mut client = Client::connect(server.options("left")).await.unwrap();
    let state = client.get_state().await.unwrap();
    assert!(state.match_id.is_none());
    let profile = state.profile.unwrap();
    assert_eq!((profile.rating_one_v_one, profile.credit), (1000, 100));
}
