//! Connection of a machine that runs matches for ERPS.
//!
//! [`Host::connect`] registers the machine and keeps it registered. Matches to run arrive as
//! [`HostEvent::Launch`]; answer with [`Host::publish`] once players can join (or
//! [`Host::reject`]) and finish with [`Host::report`].
use crate::{api, channel, Bot, ConnectOptions, Error, Player, QueueMode};
use erps_proto::v1::{self as pb, game_server_service_client::GameServerServiceClient};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::{mpsc, Notify};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Channel, Code, Status};

const FIRST_RETRY: Duration = Duration::from_millis(100);
const LONGEST_RETRY: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct HostOptions {
    /// ERPS address and this server's own secret.
    pub connection: ConnectOptions,
    /// UUID of this machine; keep it across restarts.
    pub server_id: String,
    /// Must grow with every start of the process, e.g. the start time.
    pub generation: u64,
    pub region: String,
    /// Class from the ERPS configuration; may be empty in development.
    pub server_class: String,
    /// Address shown for this machine; each match may publish its own.
    pub endpoint: String,
    pub capacity_total: u32,
    pub max_instances: u32,
    pub mode_costs: Vec<(QueueMode, u32)>,
    pub heartbeat: Duration,
}
impl HostOptions {
    /// A machine running at most `matches` 5v5 matches at a time.
    pub fn five_v_five(
        connection: ConnectOptions,
        server_id: impl Into<String>,
        region: impl Into<String>,
        endpoint: impl Into<String>,
        matches: u32,
    ) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Self {
            connection,
            server_id: server_id.into(),
            generation: now.as_millis() as u64,
            region: region.into(),
            server_class: String::new(),
            endpoint: endpoint.into(),
            capacity_total: matches,
            max_instances: matches,
            mode_costs: vec![(QueueMode::FiveVsFive, 1)],
            heartbeat: Duration::from_secs(2),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Launch {
    pub match_id: String,
    pub mode: QueueMode,
    pub teams: Vec<LaunchTeam>,
}
#[derive(Clone, Debug)]
pub struct LaunchTeam {
    pub players: Vec<Player>,
    /// Seats to fill with computer players.
    pub bots: Vec<Bot>,
}
#[derive(Debug)]
pub enum HostEvent {
    Launch(Launch),
    /// ERPS gave up on this match: stop it, or do not start it.
    Cancel {
        match_id: String,
    },
    /// ERPS refuses this machine; no more events follow.
    Refused(Error),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Index of the winning team.
    Won(u32),
    Draw,
    /// Aborted: nobody's rating changes. The leavers given with it caused the end, for example
    /// by not locking a hero, and lose credit; the other parties go back to the queue with the time they had already
    /// waited. Without leavers nothing happens to anybody.
    NoContest,
}

#[derive(Clone)]
struct Running {
    cost: u32,
    state: &'static str,
    endpoint: String,
}
struct Shared {
    options: HostOptions,
    running: Mutex<BTreeMap<String, Running>>,
    free: Mutex<Option<u32>>,
    free_changed: Notify,
}
impl Shared {
    fn running(&self) -> MutexGuard<'_, BTreeMap<String, Running>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn instances(&self) -> Vec<pb::InstanceState> {
        self.running()
            .iter()
            .map(|(id, running)| pb::InstanceState {
                match_id: id.clone(),
                state: running.state.into(),
                reserved_cost: running.cost,
                endpoint: running.endpoint.clone(),
                connection_token: "per-player".into(),
            })
            .collect()
    }
    fn control(&self, message: pb::server_control::Message) -> pb::ServerControl {
        pb::ServerControl {
            api: Some(api()),
            server_id: self.options.server_id.clone(),
            generation: self.options.generation,
            auth_token: self.options.connection.auth_token.clone(),
            message: Some(message),
        }
    }
    fn heartbeat(&self) -> pb::ServerControl {
        let running = self.running();
        let beat = pb::Heartbeat {
            capacity_used: running.values().map(|r| r.cost).sum(),
            running_instances: running.values().filter(|r| r.state == "running").count() as u32,
        };
        drop(running);
        self.control(pb::server_control::Message::Heartbeat(beat))
    }
    /// The heartbeat and, if the owner said so, the room left. Repeated every time because
    /// ERPS counts down what it gives us and forgets everything in a restart.
    fn regular(&self) -> impl Iterator<Item = pb::ServerControl> + '_ {
        let free = *self.free.lock().unwrap_or_else(PoisonError::into_inner);
        let free = free.map(|matches| {
            let message = pb::FreeMatches { matches };
            self.control(pb::server_control::Message::FreeMatches(message))
        });
        std::iter::once(self.heartbeat()).chain(free)
    }
    fn launch_result(&self, match_id: &str, state: &str, reason: &str) -> pb::ServerControl {
        self.control(pb::server_control::Message::LaunchResult(
            pb::LaunchResult {
                match_id: match_id.into(),
                state: state.into(),
                reason: reason.into(),
                ..Default::default()
            },
        ))
    }
}

/// Dropping every clone disconnects the machine.
#[derive(Clone)]
pub struct Host {
    shared: Arc<Shared>,
    rpc: GameServerServiceClient<Channel>,
    outgoing: mpsc::Sender<pb::ServerControl>,
}
impl Host {
    /// Fails right away when ERPS cannot be reached or refuses the machine. Later connection
    /// losses are repaired in the background.
    pub async fn connect(options: HostOptions) -> Result<(Self, mpsc::Receiver<HostEvent>), Error> {
        let rpc = GameServerServiceClient::new(channel(&options.connection).await?);
        let shared = Arc::new(Shared {
            options,
            running: Mutex::default(),
            free: Mutex::default(),
            free_changed: Notify::new(),
        });
        register(&shared, &mut rpc.clone()).await?;
        let (events, received) = mpsc::channel(64);
        let (outgoing, commands) = mpsc::channel(64);
        tokio::spawn(stay_connected(
            shared.clone(),
            rpc.clone(),
            commands,
            events,
        ));
        Ok((
            Self {
                shared,
                rpc,
                outgoing,
            },
            received,
        ))
    }
    /// Says how many more matches this machine could start now, besides those it was already
    /// given: for machines that also do other work. With 0 no players are matched for it, so
    /// raise it again when there is room. A change is sent at once. Never called, only the
    /// limits in [`HostOptions`] count.
    pub fn set_free(&self, matches: u32) {
        let mut free = self
            .shared
            .free
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if free.replace(matches) != Some(matches) {
            self.shared.free_changed.notify_one();
        }
    }
    /// Lets the players in. `tokens` holds one secret per player of the match. Calling it
    /// again replaces the address and tokens.
    pub async fn publish(
        &self,
        match_id: &str,
        endpoint: &str,
        tokens: impl IntoIterator<Item = (String, String)>,
    ) -> Result<(), Error> {
        let options = &self.shared.options;
        let request = pb::PublishMatchRequest {
            api: Some(api()),
            auth_token: options.connection.auth_token.clone(),
            server_id: options.server_id.clone(),
            generation: options.generation,
            match_id: match_id.into(),
            endpoint: endpoint.into(),
            players: tokens
                .into_iter()
                .map(|(player_id, connection_token)| pb::PlayerAccess {
                    player_id,
                    connection_token,
                })
                .collect(),
        };
        self.repeat(|mut rpc| {
            let request = request.clone();
            async move { rpc.publish_match(request).await.map(drop) }
        })
        .await?;
        if let Some(running) = self.shared.running().get_mut(match_id) {
            running.state = "running";
            running.endpoint = endpoint.into();
        }
        Ok(())
    }
    /// Reports that the match cannot start here; ERPS looks for another machine.
    pub async fn reject(&self, match_id: &str, reason: &str) -> Result<(), Error> {
        self.shared.running().remove(match_id);
        let message = self.shared.launch_result(match_id, "rejected", reason);
        self.outgoing
            .send(message)
            .await
            .map_err(|_| Error::NotConnected)
    }
    /// Delivers the result, trying again until ERPS has it. `leavers` are players who left
    /// for good before the end.
    pub async fn report(
        &self,
        match_id: &str,
        outcome: Outcome,
        leavers: impl IntoIterator<Item = String>,
    ) -> Result<(), Error> {
        let (kind, winning_team) = match outcome {
            Outcome::Won(team) => (pb::MatchOutcome::TeamWon, team),
            Outcome::Draw => (pb::MatchOutcome::Draw, 0),
            Outcome::NoContest => (pb::MatchOutcome::NoContest, 0),
        };
        let options = &self.shared.options;
        let report = pb::MatchReport {
            api: Some(api()),
            auth_token: options.connection.auth_token.clone(),
            server_id: options.server_id.clone(),
            generation: options.generation,
            match_id: match_id.into(),
            outcome: kind as i32,
            winning_team,
            leaver_ids: leavers.into_iter().collect(),
        };
        let result = self
            .repeat(|mut rpc| {
                let report = report.clone();
                async move { rpc.report_match(report).await.map(drop) }
            })
            .await;
        // A refused report will not get better either; the place is free again.
        self.shared.running().remove(match_id);
        result
    }
    /// Repeats a request while ERPS is away, for example during its restart.
    async fn repeat<F>(
        &self,
        request: impl Fn(GameServerServiceClient<Channel>) -> F,
    ) -> Result<(), Error>
    where
        F: std::future::Future<Output = Result<(), Status>>,
    {
        let mut wait = FIRST_RETRY;
        loop {
            match request(self.rpc.clone()).await {
                Ok(()) => return Ok(()),
                Err(status) if temporary(&status) => {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(LONGEST_RETRY);
                }
                Err(status) => return Err(status.into()),
            }
        }
    }
}
const UNREGISTERED: &str = "server is not registered with this generation";
fn temporary(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::Cancelled | Code::Unknown | Code::ResourceExhausted
    ) || status.message() == UNREGISTERED
}

async fn register(
    shared: &Shared,
    rpc: &mut GameServerServiceClient<Channel>,
) -> Result<(), Status> {
    let options = &shared.options;
    let instances = shared.instances();
    rpc.register(pb::RegisterServerRequest {
        api: Some(options.connection.api()),
        auth_token: options.connection.auth_token.clone(),
        server_id: options.server_id.clone(),
        generation: options.generation,
        endpoint: options.endpoint.clone(),
        region: options.region.clone(),
        capacity_total: options.capacity_total,
        max_instances: options.max_instances,
        mode_costs: options
            .mode_costs
            .iter()
            .map(|(mode, cost)| pb::ModeCost {
                mode: mode.wire(),
                cost: *cost,
            })
            .collect(),
        instances: instances.clone(),
        server_class: options.server_class.clone(),
    })
    .await?;
    rpc.reconcile_instances(pb::ReconcileRequest {
        api: Some(api()),
        server_id: options.server_id.clone(),
        generation: options.generation,
        instances,
        auth_token: options.connection.auth_token.clone(),
    })
    .await?;
    Ok(())
}

async fn stay_connected(
    shared: Arc<Shared>,
    mut rpc: GameServerServiceClient<Channel>,
    mut commands: mpsc::Receiver<pb::ServerControl>,
    events: mpsc::Sender<HostEvent>,
) {
    let mut wait = FIRST_RETRY;
    let mut registered = true;
    loop {
        let attempt = async {
            if !registered {
                register(&shared, &mut rpc).await?;
            }
            serve(&shared, &mut rpc, &mut commands, &events).await
        };
        match attempt.await {
            Ok(Ended::ByOwner) => return,
            Ok(Ended::ByServer) => wait = FIRST_RETRY,
            Err(status) if temporary(&status) => {}
            Err(status) => {
                let _ = events.send(HostEvent::Refused(status.into())).await;
                return;
            }
        }
        registered = false;
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(LONGEST_RETRY);
    }
}
enum Ended {
    ByOwner,
    ByServer,
}
/// Runs one control stream until it ends.
async fn serve(
    shared: &Shared,
    rpc: &mut GameServerServiceClient<Channel>,
    commands: &mut mpsc::Receiver<pb::ServerControl>,
    events: &mpsc::Sender<HostEvent>,
) -> Result<Ended, Status> {
    let (tx, rx) = mpsc::channel(64);
    let closed = |_| Status::unavailable("control stream closed");
    for message in shared.regular().collect::<Vec<_>>() {
        tx.send(message).await.map_err(closed)?;
    }
    let mut incoming = rpc
        .control_stream(ReceiverStream::new(rx))
        .await?
        .into_inner();
    let mut beat = tokio::time::interval(shared.options.heartbeat);
    let known: BTreeSet<_> = shared
        .options
        .mode_costs
        .iter()
        .map(|m| m.0.wire())
        .collect();
    loop {
        let control = tokio::select! {
            _ = beat.tick() => {
                for message in shared.regular().collect::<Vec<_>>() {
                    tx.send(message).await.map_err(closed)?;
                }
                continue;
            }
            () = shared.free_changed.notified() => {
                for message in shared.regular().collect::<Vec<_>>() {
                    tx.send(message).await.map_err(closed)?;
                }
                continue;
            }
            command = commands.recv() => {
                let Some(command) = command else {
                    return Ok(Ended::ByOwner);
                };
                tx.send(command).await.map_err(closed)?;
                continue;
            }
            control = incoming.message() => match control? {
                Some(control) => control,
                None => return Ok(Ended::ByServer),
            },
        };
        if !control.cancel_match_id.is_empty() {
            shared.running().remove(&control.cancel_match_id);
            let match_id = control.cancel_match_id;
            if events.send(HostEvent::Cancel { match_id }).await.is_err() {
                return Ok(Ended::ByOwner);
            }
        }
        let Some(pb::erps_control::Message::Launch(launch)) = control.message else {
            continue;
        };
        let id = launch.match_id.clone();
        let mode = QueueMode::from_wire(launch.mode).filter(|_| known.contains(&launch.mode));
        let Some(mode) = mode else {
            let refusal = shared.launch_result(&id, "rejected", "unsupported mode");
            tx.send(refusal).await.map_err(closed)?;
            continue;
        };
        shared.running().insert(
            id.clone(),
            Running {
                cost: launch.reserved_cost,
                state: "accepted",
                endpoint: String::new(),
            },
        );
        let accepted = shared.launch_result(&id, "accepted", "");
        tx.send(accepted).await.map_err(closed)?;
        let profiles: BTreeMap<_, _> = launch
            .players
            .into_iter()
            .map(|view| (view.player_id.clone(), crate::player(view)))
            .collect();
        let teams = launch
            .teams
            .into_iter()
            .map(|team| LaunchTeam {
                players: team
                    .player_ids
                    .iter()
                    .filter_map(|id| profiles.get(id).cloned())
                    .collect(),
                bots: team.bots.into_iter().map(Bot::from).collect(),
            })
            .collect();
        let launch = Launch {
            match_id: id,
            mode,
            teams,
        };
        if events.send(HostEvent::Launch(launch)).await.is_err() {
            return Ok(Ended::ByOwner);
        }
    }
}
