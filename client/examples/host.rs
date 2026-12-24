//! A machine that runs matches, reduced to its skeleton. Replace the parts marked GAME.
//!
//! ```text
//! cargo run -p erps --bin erps-server -- config/development.toml
//! cargo run -p erps-client --example host -- http://127.0.0.1:50051 host-secret 2
//! cargo run -p erps-client --example player -- http://127.0.0.1:50051 my-device-secret
//! ```
use erps_client::{
    host::{Host, HostEvent, HostOptions, Launch, Outcome},
    ConnectOptions,
};
use std::{collections::HashMap, time::Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(erps), Some(secret)) = (args.next(), args.next()) else {
        return Err("usage: host <erps address> <secret> [matches at a time]".into());
    };
    let matches = args.next().map_or(Ok(1), |text| text.parse())?;
    let options = HostOptions::five_v_five(
        ConnectOptions::plaintext_loopback(erps, secret),
        // The machine keeps this ID for life; ERPS recognises it after a restart.
        "0192f0c1-2222-7000-8000-000000000001",
        "tw",
        "127.0.0.1:42000",
        matches,
    );
    let (host, mut events) = Host::connect(options).await?;
    println!("waiting for matches");
    let mut running = HashMap::new();
    while let Some(event) = events.recv().await {
        match event {
            HostEvent::Launch(launch) => {
                let id = launch.match_id.clone();
                running.insert(id, tokio::spawn(play(host.clone(), launch)));
            }
            HostEvent::Cancel { match_id } => {
                // GAME: stop the processes of this match.
                if let Some(task) = running.remove(&match_id) {
                    task.abort();
                }
                println!("{match_id}: cancelled");
            }
            HostEvent::Refused(error) => return Err(error.into()),
        }
        running.retain(|_, task| !task.is_finished());
    }
    Ok(())
}

async fn play(host: Host, launch: Launch) {
    let id = launch.match_id.as_str();
    for (number, team) in launch.teams.iter().enumerate() {
        let bots: Vec<_> = team.bots.iter().map(|bot| bot.level).collect();
        println!(
            "{id}: team {number} has {} people and bots of level {bots:?}",
            team.players.len()
        );
    }
    // GAME: start the hero selection for these ten seats. It makes one invitation per person,
    // which must be hard to guess; the text here is only an example.
    let address = "127.0.0.1:42000";
    let invitations: Vec<_> = launch
        .teams
        .iter()
        .flat_map(|team| &team.players)
        .map(|player| (player.id.clone(), format!("invitation of {}", player.id)))
        .collect();
    if let Err(error) = host.publish(id, address, invitations).await {
        // GAME: ERPS no longer wants this match; stop it.
        println!("{id}: not started: {error}");
        return;
    }
    println!("{id}: players may come in");
    // GAME: selection, then the match itself. Report NoContest with the players who never
    // locked a hero as leavers, or with nobody if the match process dies.
    tokio::time::sleep(Duration::from_secs(5)).await;
    match host.report(id, Outcome::Won(0), []).await {
        Ok(()) => println!("{id}: result delivered"),
        Err(error) => println!("{id}: result refused: {error}"),
    }
}
