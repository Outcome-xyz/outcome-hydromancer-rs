//! Hydromancer WebSocket: the `perpPrices` and `hip4MarketEvents` channels
//! with the session protocol around them (heartbeat, cursor, replay,
//! reconnect).
//!
//! [`Supervisor`] keeps a `perpPrices` subscription alive and recovers what
//! a disconnect missed; [`Hip4Supervisor`] does the same for
//! `hip4MarketEvents`. Call `next` in a loop on either. The wire messages are
//! in [`crate::messages`] and [`crate::events`].
//!
//! [`Connector`] and [`Transport`] abstract the socket, so a supervisor can
//! run over another WebSocket library or a scripted fake in tests.

mod error;
mod hip4;
mod protocol;
mod stream;
mod supervisor;

pub use error::{Error, Result};
pub use hip4::{Hip4Config, Hip4GapReason, Hip4Output, Hip4Supervisor};
pub use stream::{Connector, Incoming, Transport, TungsteniteConnector, TungsteniteTransport};
pub use supervisor::{Config, FillError, GapFiller, GapReason, NoGapFill, Output, Supervisor};
