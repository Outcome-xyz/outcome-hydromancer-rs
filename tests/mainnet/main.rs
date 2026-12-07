//! Live checks against Hydromancer mainnet, one module per area. Ignored by
//! default; run them with `just live`, or
//! `HYDROMANCER_API_KEY=… cargo test --all-features --test mainnet -- --ignored`.
//! Every check only reads.

#[path = "../common/mod.rs"]
mod common;

#[cfg(feature = "ws")]
mod books;
#[cfg(all(feature = "client", feature = "ws"))]
mod l4;
#[cfg(all(feature = "client", feature = "hyperliquid-compat"))]
mod outcome_meta;
#[cfg(feature = "client")]
mod prices;
#[cfg(all(feature = "client", feature = "ws"))]
mod streams;
#[cfg(all(feature = "client", feature = "blocking"))]
mod typed_reads;
