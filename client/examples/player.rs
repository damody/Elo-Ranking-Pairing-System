//! What the "find a match" button of a game does, from pressing it to the result.
//! See `host.rs` for how to start the other two programs.
use erps_client::{Client, ConnectOptions, Event, QueueMode};
use tokio_stream::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(erps), Some(secret)) = (args.next(), args.next()) else {
        return Err("usage: player <erps address> <device secret>".into());
    };
    let options = ConnectOptions::plaintext_loopback(erps, secret);
    let mut client = Client::connect(options).await?;
    let mut events = client.events().await?;

    // After a crash of the game the player may still be in a party, a queue or a match.
    let state = client.get_state().await?;
    if let Some(found) = state.current_match {
        println!("back into the match at {}", found.endpoint);
    } else if state.ticket_id.is_none() && state.proposal_id.is_none() {
        let (id, revision) = match state.party {
            Some(party) => (party.id, party.revision),
            None => {
                let party = client.create_party("Player").await?;
                (party.entity_id, party.revision)
            }
        };
        let regions = ["tw".to_owned()];
        client
            .enqueue(id, revision, QueueMode::FiveVsFive, regions)
            .await?;
        println!("looking for a match");
    }
    let before = state.profile.map_or(0, |me| me.rating_five_v_five);
    let mut joined = false;
    while let Some(event) = events.next().await {
        match event {
            Ok(Event::Proposal { proposal_id, .. }) => {
                // GAME: ask the player; the answer has to come before the deadline.
                println!("match found, accepting");
                client.accept_match(proposal_id).await?;
            }
            Ok(Event::ProposalCancelled { reason, .. }) => {
                println!("somebody did not accept ({reason}), still looking");
            }
            Ok(Event::Matched {
                endpoint,
                connection_token,
                bots,
                ..
            }) => {
                // GAME: open the hero selection with this address and invitation.
                let bots: usize = bots.iter().map(Vec::len).sum();
                println!("join {endpoint} with \"{connection_token}\", {bots} bots");
                joined = true;
            }
            Ok(Event::ServerLost { .. }) => println!("the match server is gone for now"),
            Ok(Event::Party(_) | Event::State(_)) if joined => {
                let state = client.get_state().await?;
                if state.match_id.is_none() {
                    let after = state.profile.map_or(0, |me| me.rating_five_v_five);
                    println!("match over, rating {before} -> {after}");
                    return Ok(());
                }
            }
            Ok(_) => {}
            // The stream repairs itself; this is only worth a small icon.
            Err(error) => println!("connection trouble: {error}"),
        }
    }
    Ok(())
}
