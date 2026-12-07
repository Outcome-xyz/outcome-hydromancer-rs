//! One live L4 session. Recovery requires a fresh subscription and HTTP
//! bootstrap because the L4 replay contract is unverified.

use std::time::Duration;

use serde_json::json;
use tokio_tungstenite::tungstenite::error::CapacityError;

use super::l4_decoder::{DEFAULT_MAX_MESSAGE_BYTES, L4, L4_REQUEST, PRICES_REQUEST};
use super::{Connector, Error, L4Decoder, L4Event, L4Gap, RawIncoming, Transport};
use crate::books::L4BookRequest;
use crate::messages::{PerpPricesSubscribe, pong_payload};
use crate::network::{echoes_key, ws_connect_url};

/// Bounds for one live L4 socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct L4Config {
    /// Maximum bytes in an application message and its constituent frames.
    pub max_message_bytes: usize,
    /// Timeout for connection, subscription, a read, or a heartbeat reply.
    pub io_timeout: Duration,
}

impl Default for L4Config {
    fn default() -> Self {
        Self {
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            io_timeout: Duration::from_secs(10),
        }
    }
}

/// Pull-based L4 and optional perp prices on one connection. The session
/// keeps wire sequencing per channel and never reconnects automatically.
pub struct L4Session<T: Transport> {
    transport: Option<T>,
    key: String,
    decoder: L4Decoder,
    config: L4Config,
}

impl<T: Transport> L4Session<T> {
    /// Open a fresh connection, send one unmerged L4 subscription for all
    /// requested book coins, and optionally subscribe to perp prices.
    /// Acknowledgements arrive through [`Self::next`].
    ///
    /// Take an independent HTTP snapshot and align it with the stream before
    /// using updates to reconstruct a book. Repeat this after any [`L4Gap`].
    ///
    /// # Errors
    ///
    /// Invalid configuration, handshake and send failures, or timeouts.
    /// Transport details are suppressed because the upgrade URL carries
    /// the API key. When using the default connector, keep the
    /// `tungstenite` log target below debug level for the whole session.
    pub async fn connect<C: Connector<Transport = T>>(
        connector: &mut C,
        ws_url: &str,
        key: String,
        books: &L4BookRequest,
        price_coins: Option<&[&str]>,
        config: L4Config,
    ) -> super::Result<Self> {
        if key.trim().is_empty() || config.max_message_bytes == 0 || config.io_timeout.is_zero() {
            return Err(Error::Protocol(
                "invalid L4 connection configuration".into(),
            ));
        }
        let decoder = L4Decoder::with_message_limit(books, price_coins, config.max_message_bytes)?;
        // L4 replay is unverified, so this URL carries no session or cursor.
        let url = ws_connect_url(ws_url, &key, None, None);
        let mut transport = tokio::time::timeout(
            config.io_timeout,
            connector.connect_bounded(&url, config.max_message_bytes),
        )
        .await
        .map_err(|_| Error::Timeout("L4 connection"))?
        .map_err(|error| match error {
            Error::Timeout(_) => Error::Timeout("L4 connection"),
            Error::WireLogging => Error::WireLogging,
            _ => Error::Protocol("L4 connection failed".into()),
        })?;

        let subscribe = json!({
            "method": "subscribe",
            "requestId": L4_REQUEST,
            "subscription": {"type": L4, "coins": books.coins(), "merge": false},
        });
        let price_subscribe = (!decoder.price_coins().is_empty()).then(|| PerpPricesSubscribe {
            coins: decoder.price_coins().to_vec(),
            cursor: None,
            request_id: Some(PRICES_REQUEST.into()),
        });
        let subscribed = async {
            transport.send(subscribe.to_string()).await?;
            match &price_subscribe {
                Some(request) => transport.send(request.payload().to_string()).await,
                None => Ok(()),
            }
        };
        tokio::time::timeout(config.io_timeout, subscribed)
            .await
            .map_err(|_| Error::Timeout("L4 subscriptions"))?
            .map_err(|_| Error::Protocol("L4 subscription send failed".into()))?;
        Ok(Self {
            transport: Some(transport),
            key,
            decoder,
            config,
        })
    }

    /// Read one event. The callback receives the original application
    /// payload after credential screening and before protocol decoding.
    /// Invalid JSON, subscription failures, and sequence gaps reach the
    /// callback too. Native WebSocket controls surface separately.
    ///
    /// Call the callback to stamp and journal the bytes. A slow callback or
    /// consumer stalls reads. The session has no background read queue.
    ///
    /// # Errors
    ///
    /// A terminal [`L4Gap`] ends this session. Polling it again returns
    /// [`L4Gap::BootstrapRequired`]. Cancelling a pending call also ends the
    /// session because a heartbeat write may have been in progress.
    pub async fn next(&mut self, on_frame: impl FnOnce(&[u8])) -> Result<L4Event, L4Gap> {
        let mut transport = self.transport.take().ok_or(L4Gap::BootstrapRequired)?;
        let incoming = tokio::time::timeout(self.config.io_timeout, transport.recv_raw())
            .await
            .map_err(|_| L4Gap::Timeout)?
            .map_err(|error| receive_error(&error))?;
        let event = match incoming {
            RawIncoming::Closed => return Err(L4Gap::Disconnected),
            RawIncoming::Heartbeat => L4Event::Heartbeat,
            RawIncoming::Data(bytes) => {
                if bytes.len() > self.config.max_message_bytes {
                    return Err(L4Gap::MessageTooLarge);
                }
                if echoes_key(&bytes, &self.key) {
                    return Err(L4Gap::InvalidMessage);
                }
                on_frame(&bytes);
                let message = self.decoder.decode_message(&bytes)?;
                if message.reply_to_ping {
                    tokio::time::timeout(
                        self.config.io_timeout,
                        transport.send(pong_payload().to_string()),
                    )
                    .await
                    .map_err(|_| L4Gap::Timeout)?
                    .map_err(|_| L4Gap::Disconnected)?;
                }
                message.event
            }
        };
        self.transport = Some(transport);
        Ok(event)
    }
}

fn receive_error(error: &Error) -> L4Gap {
    match error {
        Error::Transport(tokio_tungstenite::tungstenite::Error::Capacity(
            CapacityError::MessageTooLong { .. },
        )) => L4Gap::MessageTooLarge,
        Error::Timeout(_) => L4Gap::Timeout,
        Error::WireLogging => L4Gap::WireLogging,
        _ => L4Gap::Disconnected,
    }
}
