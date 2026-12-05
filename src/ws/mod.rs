//! Hydromancer WebSocket: the `perpPrices` and `hip4MarketEvents` channels
//! plus the session protocol around them (heartbeat, cursor, replay,
//! reconnect). `hip4MarketEvents` has its own supervisor in [`hip4`].
//!
//! Layers, lowest first:
//! - [`crate::types`]: wire shapes ([`ServerMessage`], [`PerpPricesFrame`], …).
//! - [`protocol::Tracker`]: pure per-connection state machine.
//! - [`stream::PerpPricesStream`]: one socket, heartbeats answered.
//! - [`Supervisor`]: reconnect loop, session resume, gap fill.
//!
//! Most callers want [`Supervisor`]; the lower layers are public for tests
//! and for callers with their own connection management.
//!
//! [`ServerMessage`]: crate::types::ServerMessage
//! [`PerpPricesFrame`]: crate::types::PerpPricesFrame

/// WebSocket errors.
pub mod error;
pub mod hip4;
pub mod protocol;
pub mod stream;
pub mod supervisor;

pub use error::{Error, Result};
pub use hip4::{Hip4Config, Hip4Output, Hip4Supervisor};
pub use protocol::{Event, ReplayChunk, Tracker};
pub use stream::{Connector, Incoming, PerpPricesStream, Transport, TungsteniteConnector};
pub use supervisor::{Config, GapFiller, NoGapFill, Output, Supervisor};
