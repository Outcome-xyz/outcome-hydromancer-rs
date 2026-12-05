//! Live check of Hydromancer testnet. Ignored by default; `just live` runs it
//! when `HYDROMANCER_API_KEY_TESTNET` is set.
#![cfg(feature = "ws")]

mod common;

use std::time::{Duration, Instant};

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::ws::Output;

use common::ws::{assert_row_shape, probed_supervisor};

/// As of 2026-09-02 testnet answers `Unsupported subscription type:
/// perpPrices`. This test passes in either state and prints which one holds,
/// so a testnet rollout is noticed without breaking CI.
#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_TESTNET and network"]
async fn testnet_perp_prices_availability() {
    let key = common::key("HYDROMANCER_API_KEY_TESTNET");
    let (mut supervisor, _controls) = probed_supervisor(Network::Testnet, key, &["BTC"]);

    let deadline = Instant::now() + Duration::from_secs(45);
    let mut applied = false;
    let mut frames = 0u32;
    let mut rows = 0usize;
    let mut unsupported = false;
    while rows == 0 && !unsupported && Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let Ok(output) = tokio::time::timeout(remaining, supervisor.next()).await else {
            break;
        };
        match output.unwrap() {
            Output::CoinSetApplied { coins } => {
                assert_eq!(coins, ["BTC"]);
                applied = true;
            }
            Output::Prices(frame) => {
                frames += 1;
                for row in frame.prices() {
                    assert_row_shape(row);
                }
                rows += frame.prices().len();
            }
            Output::SubscriptionWarning(w) => println!("warning: {w:?}"),
            Output::ServerError(e) if e.message.contains("Unsupported subscription type") => {
                println!("testnet: {}", e.message);
                unsupported = true;
            }
            Output::ServerError(e) => panic!("{e:?}"),
            Output::Disconnected { reason, .. } => panic!("disconnected: {reason}"),
            _ => {}
        }
    }
    supervisor.close().await.unwrap();
    if unsupported {
        println!("testnet: perpPrices subscription unsupported");
        return;
    }
    println!("testnet: applied={applied} frames={frames} rows={rows}");
    assert!(applied, "testnet never acked perpPrices");
    assert!(frames > 0, "testnet sent no block frames");
    assert!(rows > 0, "testnet sent no BTC rounds in 45s");
}
