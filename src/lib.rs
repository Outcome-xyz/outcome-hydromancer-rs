//! Rust client for the [Hydromancer](https://hydromancer.xyz) API: Hyperliquid
//! oracle price history, HIP-4 outcome markets, and WebSocket streams that
//! resume after a disconnect.
//!
//! The crate covers Hydromancer's protocol only: requests, response shapes,
//! endpoint URLs and the WebSocket session rules. What to do with the data is
//! left to the caller.
//!
//! | Feature | Adds |
//! |---|---|
//! | (none) | Response types, request payloads, the [`Network`] URL table |
//! | `client` | Async `/info` client with rate-limit retry |
//! | `blocking` | Blocking client for registrations and price history |
//! | `ws` | `perpPrices` and `hip4MarketEvents` streams with session resume |
//!
//! Every request needs a Hydromancer API key.
//!
//! # Example
//!
//! The last minute of accepted BTC oracle rounds, with the `client` feature:
//!
//! ```no_run
//! # #[cfg(feature = "client")]
//! # async fn run() -> Result<(), outcome_hydromancer_rs::Error> {
//! use outcome_hydromancer_rs::Network;
//! use outcome_hydromancer_rs::client::Client;
//! use outcome_hydromancer_rs::types::PerpPriceHistoryRequest;
//!
//! let client = Client::new(Network::Mainnet, std::env::var("HYDROMANCER_API_KEY").unwrap())?;
//! let end = 1_767_225_600_000; // unix ms
//! let request = PerpPriceHistoryRequest::new("BTC", end - 60_000).end_time(end);
//! for row in client.perp_price_history(&request).await? {
//!     println!("{} {}", row.time, row.mark_px);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Metrics and failure logs go through an [`Observer`], which does nothing
//! unless you supply one.

/// Hydromancer endpoints and WebSocket connect URLs.
pub mod net;
pub mod observe;
pub mod outcome_meta;
pub mod types;

#[cfg(feature = "blocking")]
pub mod blocking;
#[cfg(feature = "client")]
pub mod client;
#[cfg(any(feature = "client", feature = "blocking"))]
pub mod error;
#[cfg(feature = "client")]
mod retry;
#[cfg(feature = "ws")]
pub mod ws;

pub use net::Network;
pub use observe::{CallResult, NoopObserver, Observer};

#[cfg(any(feature = "client", feature = "blocking"))]
pub use error::{Error, Result};
