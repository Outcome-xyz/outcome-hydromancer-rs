//! A typed Rust client for [Hydromancer](https://hydromancer.xyz), a hosted API
//! for [Hyperliquid](https://hyperliquid.xyz) data: price history, HIP-4
//! outcome markets, order books, executions, and WebSocket streams.
//!
//! The crate covers Hydromancer's protocol only: requests, response shapes,
//! endpoint URLs and the WebSocket session rules. What to do with the data is
//! left to the caller.
//!
//! | Feature | Adds |
//! |---|---|
//! | (none) | Wire types ([`prices`], [`outcomes`], [`candles`], [`books`], [`events`], [`executions`], [`messages`]) and the [`Network`] URL table |
//! | `client` | `Client`: async typed reads and raw `/info` receipts with rate-limit retry |
//! | `blocking` | `BlockingClient`: the same reads, blocking |
//! | `ws` | Resumable price and HIP-4 event supervisors, plus an L4 session with raw payload capture and explicit gaps |
//! | `hyperliquid-compat` | Hyperliquid-shaped `outcomeMeta` / `settledOutcome` rendered from Hydromancer rows |
//!
//! Every request needs a Hydromancer API key. Every networking feature connects
//! over TLS (rustls over aws-lc-rs, offering the post-quantum key exchange
//! `X25519MLKEM768`), so building it needs a C compiler.
//!
//! # Example
//!
//! The last minute of accepted BTC oracle rounds, with the `client` feature:
//!
//! ```no_run
//! # #[cfg(feature = "client")]
//! # async fn run() -> Result<(), outcome_hydromancer_rs::Error> {
//! use outcome_hydromancer_rs::prices::PerpPriceHistoryRequest;
//! use outcome_hydromancer_rs::{Client, Network};
//!
//! let client = Client::from_env(Network::Mainnet)?; // reads HYDROMANCER_API_KEY
//! let end = 1_767_225_600_000; // unix ms
//! let request = PerpPriceHistoryRequest::new("BTC", end - 60_000).end_time(end);
//! for row in client.perp_price_history(&request).await?.rows {
//!     println!("{} {}", row.time, row.mark_px);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Metrics and failure logs go through an [`Observer`], which does nothing
//! unless you supply one.

pub mod books;
pub mod candles;
#[cfg(feature = "hyperliquid-compat")]
pub mod compat;
mod de;
#[cfg(any(feature = "client", feature = "blocking"))]
pub mod error;
pub mod events;
pub mod executions;
#[cfg(any(feature = "client", feature = "blocking"))]
mod info;
pub mod messages;
pub mod network;
pub mod observe;
pub mod outcomes;
pub mod prices;
#[cfg(any(feature = "client", feature = "blocking", feature = "ws"))]
mod tls;
#[cfg(feature = "ws")]
pub mod ws;

#[cfg(test)]
#[path = "../tests/common/fixtures.rs"]
mod fixtures;

#[cfg(any(feature = "client", feature = "blocking"))]
pub use error::{Error, Result};
#[cfg(feature = "blocking")]
pub use info::BlockingClient;
#[cfg(feature = "client")]
pub use info::Client;
#[cfg(any(feature = "client", feature = "blocking"))]
pub use info::{ExecutionHistoryRequest, ExecutionPage, RateLimitRetry, RawResponse};
pub use network::Network;
pub use observe::{Call, CallResult, NoopObserver, Observer};
