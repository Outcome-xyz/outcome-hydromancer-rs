//! Print the last minute of accepted oracle rounds for one perp.
//!
//! ```sh
//! HYDROMANCER_API_KEY=… cargo run --example perp_prices --features client -- BTC
//! ```
//!
//! HIP-3 perps carry their dex prefix: `xyz:GOLD`.

use std::time::{SystemTime, UNIX_EPOCH};

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::client::Client;
use outcome_hydromancer_rs::types::PerpPriceHistoryRequest;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("HYDROMANCER_API_KEY").map_err(|_| "set HYDROMANCER_API_KEY")?;
    let coin = std::env::args().nth(1).unwrap_or_else(|| "BTC".into());

    let client = Client::new(Network::Mainnet, key)?;
    let end = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let request = PerpPriceHistoryRequest::new(coin, end - 60_000).end_time(end);
    let history = client.perp_price_history_with_height(&request).await?;

    for row in &history.rows {
        let oracle = row.oracle_px.as_deref().unwrap_or("-");
        println!(
            "{} block {} mark {} oracle {oracle}",
            row.time, row.block_number, row.mark_px
        );
    }
    match history.observed_through_ms {
        Some(ms) => println!("{} rounds; none missing through {ms}", history.rows.len()),
        None => println!("{} rounds", history.rows.len()),
    }
    Ok(())
}
