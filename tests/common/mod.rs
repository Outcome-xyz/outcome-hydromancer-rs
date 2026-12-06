//! Helpers shared by the live test programs (`mainnet`, `testnet`).
#![allow(dead_code)] // Each program uses a different subset.

use std::time::{SystemTime, UNIX_EPOCH};

/// The value of `var`, or a panic naming it.
pub fn key(var: &str) -> String {
    std::env::var(var).unwrap_or_else(|_| panic!("{var} is not set"))
}

/// The mainnet API key the live tests use.
pub fn mainnet_key() -> String {
    key(outcome_hydromancer_rs::network::API_KEY_ENV)
}

/// Wall-clock time, unix ms.
pub fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

pub mod fixtures;

/// A probed `perpPrices` supervisor over a real socket.
#[cfg(feature = "ws")]
pub mod ws;
