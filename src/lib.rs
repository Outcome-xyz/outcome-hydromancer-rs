//! Hydromancer protocol behaviour only: the info API, its response shapes,
//! the URL table, and the WebSocket session protocol. No application policy.
//! Enable the `client` feature for the async client, `blocking` for the
//! synchronous client with its bounded-subdivision history fetch and optional
//! SQLite cache, or `ws` for the `perpPrices` stream with reconnect.

pub mod net;
pub mod observe;
pub mod outcome_meta;
pub mod types;

#[cfg(feature = "blocking")]
pub mod blocking;
#[cfg(feature = "client")]
pub mod client;
#[cfg(feature = "client")]
pub mod error;
#[cfg(feature = "client")]
mod retry;
#[cfg(feature = "ws")]
pub mod ws;

pub use net::Network;
pub use observe::{CallResult, NoopObserver, Observer};

#[cfg(feature = "client")]
pub use error::{Error, Result};
