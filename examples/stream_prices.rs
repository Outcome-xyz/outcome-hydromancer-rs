//! Stream accepted oracle rounds over the `perpPrices` WebSocket channel,
//! reconnecting and resuming the session on disconnect. Stop with Ctrl-C.
//!
//! ```sh
//! HYDROMANCER_API_KEY=… cargo run --example stream_prices --features ws -- BTC ETH
//! ```

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::ws::{Output, Supervisor};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("HYDROMANCER_API_KEY").map_err(|_| "set HYDROMANCER_API_KEY")?;
    let mut coins: Vec<String> = std::env::args().skip(1).collect();
    if coins.is_empty() {
        coins.push("BTC".into());
    }

    let mut prices = Supervisor::over_network(Network::Mainnet.ws_url(), key, coins)?;
    loop {
        match prices.next().await? {
            Output::Prices(frame) => {
                for row in frame.prices() {
                    println!("{} {} mark {}", row.time, row.coin, row.mark_px);
                }
            }
            Output::Replayed { rows, .. } | Output::GapFilled { rows, .. } => {
                println!("recovered {} rounds after a reconnect", rows.len());
            }
            Output::Gap { reason, .. } => eprintln!("gap not filled: {reason}"),
            Output::Disconnected { reason, retry_in } => {
                eprintln!("disconnected ({reason}); retrying in {retry_in:?}");
            }
            _ => {}
        }
    }
}
