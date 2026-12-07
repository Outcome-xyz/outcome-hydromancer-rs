//! Hydromancer WebSocket: the `perpPrices` and `hip4MarketEvents` channels
//! with the session protocol around them (heartbeat, cursor, replay,
//! reconnect).
//!
//! [`Supervisor`] keeps a `perpPrices` subscription alive and recovers what
//! a disconnect missed; [`Hip4Supervisor`] does the same for
//! `hip4MarketEvents`. Call `next` in a loop on either. The wire messages are
//! in [`crate::messages`] and [`crate::events`].
//! [`L4Session`] reads order updates and optional perp prices on one socket.
//! It exposes original application payloads and requires bootstrap after any gap.
//! [`L4Decoder`] decodes those application payloads synchronously for replay.
//!
//! [`Connector`] and [`Transport`] abstract the socket, so a supervisor can
//! run over another WebSocket library or a scripted fake in tests.

mod error;
mod hip4;
mod l4;
mod l4_decoder;
mod protocol;
mod stream;
mod supervisor;

pub use error::{Error, Result};
pub use hip4::{Hip4Config, Hip4GapReason, Hip4Output, Hip4Supervisor};
pub use l4::{L4Config, L4Session};
pub use l4_decoder::{L4Change, L4Channel, L4Decoder, L4Diff, L4Event, L4Gap, L4Side, L4Update};
pub use stream::{
    Connector, Incoming, RawIncoming, Transport, TungsteniteConnector, TungsteniteTransport,
};
pub use supervisor::{Config, FillError, GapFiller, GapReason, NoGapFill, Output, Supervisor};
