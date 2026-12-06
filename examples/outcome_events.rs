//! Stream HIP-4 market events (registrations and settlements, every venue)
//! from the `hip4MarketEvents` channel. The supervisor reconnects and asks
//! the server to replay from the last committed cursor. Stop with Ctrl-C.
//!
//! ```sh
//! HYDROMANCER_API_KEY=… cargo run --example outcome_events --features ws -- out
//! ```
//!
//! With a venue argument only that venue's events are printed.

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::network::{API_KEY_ENV, api_key_from_env};
use outcome_hydromancer_rs::ws::{Hip4Output, Hip4Supervisor};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = api_key_from_env().ok_or_else(|| format!("set {API_KEY_ENV}"))?;
    let venue = std::env::args().nth(1);

    let mut events = Hip4Supervisor::over_network(Network::Mainnet.ws_url(), key);
    loop {
        match events.next().await? {
            Hip4Output::Live {
                session_id,
                resumed,
            } => {
                println!("live on session {session_id} (resumed: {resumed})");
            }
            Hip4Output::Events {
                events: batch,
                replay,
                cursor,
            } => {
                let shown = batch
                    .iter()
                    .filter(|event| venue.as_deref().is_none_or(|venue| event.is_venue(venue)));
                for event in shown {
                    let id = event
                        .entity_id()
                        .map_or_else(|| "-".into(), |id| id.to_string());
                    let name = event.name.as_deref().unwrap_or("");
                    let source = if replay { "replay" } else { "live" };
                    println!(
                        "{} {source} {} {} {id} {name}",
                        event.time,
                        event.action,
                        event.entity.as_str()
                    );
                }
                // Printed is handled: let a reconnect resume after this batch.
                events.commit(cursor);
            }
            Hip4Output::Gap { reason } => eprintln!("events may be missing: {reason}"),
            Hip4Output::Disconnected { reason, retry_in } => {
                eprintln!("disconnected ({reason}); retrying in {retry_in:?}");
            }
            _ => {}
        }
    }
}
