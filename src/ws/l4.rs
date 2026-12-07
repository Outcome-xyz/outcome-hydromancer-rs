//! One live L4 session. Recovery requires a fresh subscription and HTTP
//! bootstrap because the L4 replay contract is unverified.

use std::collections::HashSet;
use std::time::Duration;

use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::json;
use serde_json::value::RawValue;
use tokio_tungstenite::tungstenite::error::CapacityError;

use super::{Connector, Error, RawIncoming, Transport};
use crate::books::{L4BookRequest, valid_decimal, valid_user};
use crate::messages::{PerpPricesBlock, PerpPricesFrame, PerpPricesSubscribe, pong_payload};
use crate::network::{echoes_key, ws_connect_url};

const L4: &str = "l4BookUpdates";
const PRICES: &str = "perpPrices";
const L4_REQUEST: &str = "l4";
const PRICES_REQUEST: &str = "perp-prices";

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
            max_message_bytes: 4 * 1024 * 1024,
            io_timeout: Duration::from_secs(10),
        }
    }
}

/// A data channel on the L4 connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum L4Channel {
    /// Order-level diffs.
    BookUpdates,
    /// Accepted perp price rounds.
    PerpPrices,
}

/// An order side in an L4 diff.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub enum L4Side {
    /// Bid.
    #[serde(rename = "B")]
    Bid,
    /// Ask.
    #[serde(rename = "A")]
    Ask,
}

/// One order change, in the order sent by Hydromancer.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct L4Diff {
    /// Exact coin name.
    pub coin: String,
    /// Order identifier.
    pub oid: u64,
    /// The change to apply.
    #[serde(flatten)]
    pub change: L4Change,
}

/// Wire fields specific to one L4 diff.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum L4Change {
    /// Add a resting order.
    New {
        /// Account address.
        user: String,
        /// Side of the book.
        side: L4Side,
        /// Exact price text.
        px: String,
        /// Exact size text.
        sz: String,
        /// Order ahead of which this new order was inserted, when supplied.
        #[serde(rename = "insertBefore")]
        insert_before: Option<u64>,
    },
    /// Change the resting size.
    Update {
        /// Exact replacement size text. Zero can precede a remove.
        sz: String,
    },
    /// Remove an order.
    Remove,
}

/// One live `l4BookUpdates` block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L4Update {
    /// Exact declared coin scope in wire order.
    pub coins: Vec<String>,
    /// Sequence number within this channel on this connection.
    pub seq: u64,
    /// Opaque cursor supplied by the server.
    pub cursor: String,
    /// Block height.
    pub height: u64,
    /// Source timestamp in Unix milliseconds.
    pub timestamp_ms: u64,
    /// Diffs in wire order.
    pub diffs: Vec<L4Diff>,
}

/// A message received by the L4 session. Upstream control text is omitted.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum L4Event {
    /// Fresh-session greeting.
    Connected,
    /// Subscription acknowledged. The channel is present for matching IDs.
    Acknowledged(Option<L4Channel>),
    /// Native or application heartbeat.
    Heartbeat,
    /// An informational control such as an unsolicited socket snapshot.
    Control,
    /// One L4 block. An empty diff list is still a block.
    BookUpdates(L4Update),
    /// One perp-price block. An empty price list is still a block.
    PerpPrices {
        /// Subscription scope, including coins without a row in this block.
        coins: Vec<String>,
        /// The block and its cursor and sequence.
        frame: PerpPricesFrame,
    },
}

impl L4Event {
    /// The channel supplying the data or acknowledged subscription.
    #[must_use]
    pub fn channel(&self) -> Option<L4Channel> {
        match self {
            Self::BookUpdates(_) => Some(L4Channel::BookUpdates),
            Self::PerpPrices { .. } => Some(L4Channel::PerpPrices),
            Self::Acknowledged(channel) => *channel,
            _ => None,
        }
    }
}

/// A terminal continuity failure. Open a new connection and bootstrap from
/// an independent HTTP snapshot before using the new stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum L4Gap {
    /// Socket EOF, close, transport failure, or server disconnect control.
    #[error("L4 socket disconnected")]
    Disconnected,
    /// The read or heartbeat reply timed out.
    #[error("L4 socket timed out")]
    Timeout,
    /// Dependency wire logging was enabled during the session.
    #[error("tungstenite wire logging is enabled")]
    WireLogging,
    /// A message exceeded the configured read limit.
    #[error("L4 message exceeds the configured byte limit")]
    MessageTooLarge,
    /// Malformed data, wrong scope, or a credential-bearing server echo.
    #[error("invalid L4 session message")]
    InvalidMessage,
    /// One subscription was rejected or applied only in part.
    #[error("Hydromancer rejected an L4 session subscription")]
    SubscriptionRejected,
    /// The server indicated a replay gap or unavailable L4 recovery.
    #[error("Hydromancer L4 recovery is unavailable")]
    RecoveryUnavailable,
    /// A replay or reconnect arrived without verified continuity.
    #[error("L4 replay continuity is unverified")]
    UnverifiedReplay,
    /// A live sequence was missing, repeated, or out of order.
    #[error("{channel:?} sequence gap (expected {expected}, received {received})")]
    Sequence {
        /// Affected subscription.
        channel: L4Channel,
        /// Next expected sequence on that channel.
        expected: u64,
        /// Sequence actually received.
        received: u64,
    },
    /// This session already ended.
    #[error("L4 session ended; fresh bootstrap required")]
    BootstrapRequired,
}

/// Pull-based L4 and optional perp prices on one connection. The session
/// keeps wire sequencing per channel and never reconnects automatically.
pub struct L4Session<T: Transport> {
    transport: Option<T>,
    key: String,
    books: HashSet<String>,
    prices: Vec<String>,
    config: L4Config,
    book_seq: u64,
    price_seq: u64,
    greeted: bool,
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
        let prices = price_coins
            .map(|coins| PerpPricesSubscribe::new(coins.iter().copied()))
            .transpose()?;
        if prices.as_ref().is_some_and(|request| {
            request.coins.iter().collect::<HashSet<_>>().len() != request.coins.len()
        }) {
            return Err(Error::Protocol("duplicate perp price coin".into()));
        }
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
        let price_subscribe = prices.map(|request| request.request_id(PRICES_REQUEST));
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
            books: books.coins().iter().cloned().collect(),
            prices: price_subscribe.map_or_else(Vec::new, |request| request.coins),
            config,
            book_seq: 0,
            price_seq: 0,
            greeted: false,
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
                let mut wire: Wire<'_> = serde_json::from_slice(&bytes).map_err(invalid)?;
                if wire.has_gap {
                    return Err(L4Gap::RecoveryUnavailable);
                }
                if wire.kind() == "ping" {
                    tokio::time::timeout(
                        self.config.io_timeout,
                        transport.send(pong_payload().to_string()),
                    )
                    .await
                    .map_err(|_| L4Gap::Timeout)?
                    .map_err(|_| L4Gap::Disconnected)?;
                }
                self.event(&mut wire)?
            }
        };
        self.transport = Some(transport);
        Ok(event)
    }

    fn event(&mut self, wire: &mut Wire<'_>) -> Result<L4Event, L4Gap> {
        Ok(match wire.kind() {
            L4 => self.book_event(wire)?,
            PRICES => self.price_event(wire)?,
            "connected" if !self.greeted && self.book_seq == 0 && self.price_seq == 0 => {
                self.greeted = true;
                L4Event::Connected
            }
            "disconnecting" | "connected" => return Err(L4Gap::Disconnected),
            "reconnected" | "replay" => return Err(L4Gap::UnverifiedReplay),
            "l4BookRecoveryUnavailable" => return Err(L4Gap::RecoveryUnavailable),
            "error" => return Err(L4Gap::SubscriptionRejected),
            "subscriptionUpdate" | "subscriptionResponse" => self.acknowledge(wire)?,
            "ping" | "pong" => L4Event::Heartbeat,
            "l4BookSnapshot" => L4Event::Control,
            _ => return Err(L4Gap::InvalidMessage),
        })
    }

    fn acknowledge(&self, wire: &Wire<'_>) -> Result<L4Event, L4Gap> {
        #[derive(Deserialize, Default)]
        #[serde(rename_all = "camelCase")]
        struct Ack {
            request_id: Option<String>,
            subscription: Option<Subscription>,
            #[serde(default)]
            failed: Vec<IgnoredAny>,
        }
        #[derive(Deserialize)]
        struct Subscription {
            #[serde(rename = "type")]
            channel: Option<String>,
            coins: Option<Vec<String>>,
            merge: Option<bool>,
        }

        let details: Ack = wire
            .data
            .map(|data| serde_json::from_str(data.get()).map_err(invalid))
            .transpose()?
            .unwrap_or_default();
        if !wire.failed.is_empty() || !details.failed.is_empty() {
            return Err(L4Gap::SubscriptionRejected);
        }
        let root: Option<Subscription> = wire
            .subscription
            .map(|data| serde_json::from_str(data.get()).map_err(invalid))
            .transpose()?;
        let subscription = root.or(details.subscription);
        let id_channel = match wire.request_id.as_deref().or(details.request_id.as_deref()) {
            Some(L4_REQUEST) => Some(L4Channel::BookUpdates),
            Some(PRICES_REQUEST) => Some(L4Channel::PerpPrices),
            _ => None,
        };
        let echo_channel = match subscription.as_ref().and_then(|sub| sub.channel.as_deref()) {
            Some(L4) => Some(L4Channel::BookUpdates),
            Some(PRICES) => Some(L4Channel::PerpPrices),
            _ => None,
        };
        if id_channel.is_some() && echo_channel.is_some() && id_channel != echo_channel {
            return Err(L4Gap::SubscriptionRejected);
        }
        let channel = id_channel.or(echo_channel);
        if let Some(sub) = subscription {
            match channel {
                Some(L4Channel::BookUpdates)
                    if sub.merge == Some(true)
                        || sub
                            .coins
                            .as_ref()
                            .is_some_and(|coins| !exact_scope(coins, &self.books)) =>
                {
                    return Err(L4Gap::SubscriptionRejected);
                }
                Some(L4Channel::PerpPrices)
                    if self.prices.is_empty()
                        || sub
                            .coins
                            .as_ref()
                            .is_some_and(|coins| !same_prices(coins, &self.prices)) =>
                {
                    return Err(L4Gap::SubscriptionRejected);
                }
                _ => {}
            }
        }
        Ok(L4Event::Acknowledged(channel))
    }

    fn book_event(&mut self, wire: &mut Wire<'_>) -> Result<L4Event, L4Gap> {
        #[derive(Deserialize)]
        struct Block {
            height: u64,
            timestamp: u64,
            diffs: Vec<L4Diff>,
        }

        let coins = wire.coins.take().ok_or(L4Gap::InvalidMessage)?;
        if !exact_scope(&coins, &self.books) {
            return Err(L4Gap::InvalidMessage);
        }
        let (seq, cursor, block): (_, _, Block) = wire.block(L4)?;
        check_seq(&mut self.book_seq, seq, L4Channel::BookUpdates)?;
        if block.height == 0
            || block.timestamp == 0
            || !block.diffs.iter().all(|diff| diff.valid(&self.books))
        {
            return Err(L4Gap::InvalidMessage);
        }
        Ok(L4Event::BookUpdates(L4Update {
            coins,
            seq,
            cursor,
            height: block.height,
            timestamp_ms: block.timestamp,
            diffs: block.diffs,
        }))
    }

    fn price_event(&mut self, wire: &mut Wire<'_>) -> Result<L4Event, L4Gap> {
        let (seq, cursor, data): (_, _, PerpPricesBlock) = wire.block(PRICES)?;
        check_seq(&mut self.price_seq, seq, L4Channel::PerpPrices)?;
        let scope = self.prices.iter().collect::<HashSet<_>>();
        let rows_match = data.prices.iter().all(|row| {
            scope.contains(&row.coin)
                && row.block_number == data.height
                && row.time == data.timestamp
        });
        if scope.is_empty()
            || data.height == 0
            || data.timestamp <= 0
            || !rows_match
            || wire
                .coins
                .as_ref()
                .is_some_and(|coins| !same_prices(coins, &self.prices))
        {
            return Err(L4Gap::InvalidMessage);
        }
        Ok(L4Event::PerpPrices {
            coins: self.prices.clone(),
            frame: PerpPricesFrame { seq, cursor, data },
        })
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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire<'a> {
    #[serde(rename = "type")]
    message_type: Option<String>,
    channel: Option<String>,
    #[serde(default)]
    has_gap: bool,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    #[serde(borrow)]
    subscription: Option<&'a RawValue>,
    seq: Option<u64>,
    cursor: Option<String>,
    coins: Option<Vec<String>>,
    request_id: Option<String>,
    #[serde(default)]
    failed: Vec<IgnoredAny>,
}

impl Wire<'_> {
    fn kind(&self) -> &str {
        self.message_type
            .as_deref()
            .or(self.channel.as_deref())
            .unwrap_or_default()
    }

    fn block<T: serde::de::DeserializeOwned>(
        &mut self,
        channel: &str,
    ) -> Result<(u64, String, T), L4Gap> {
        if self.channel.as_deref() != Some(channel) || self.message_type.as_deref() != Some(channel)
        {
            return Err(L4Gap::InvalidMessage);
        }
        let seq = self.seq.ok_or(L4Gap::InvalidMessage)?;
        let cursor = self
            .cursor
            .take()
            .filter(|cursor| !cursor.is_empty())
            .ok_or(L4Gap::InvalidMessage)?;
        let data = self.data.ok_or(L4Gap::InvalidMessage)?;
        Ok((
            seq,
            cursor,
            serde_json::from_str(data.get()).map_err(invalid)?,
        ))
    }
}

fn same_prices(coins: &[String], expected: &[String]) -> bool {
    coins.len() == expected.len()
        && coins.iter().collect::<HashSet<_>>() == expected.iter().collect()
}

fn exact_scope(coins: &[String], expected: &HashSet<String>) -> bool {
    coins.len() == expected.len()
        && coins.iter().collect::<HashSet<_>>().len() == expected.len()
        && coins.iter().all(|coin| expected.contains(coin))
}

impl L4Diff {
    fn valid(&self, scope: &HashSet<String>) -> bool {
        self.oid != 0
            && scope.contains(&self.coin)
            && match &self.change {
                L4Change::New {
                    user,
                    px,
                    sz,
                    insert_before,
                    ..
                } => {
                    valid_user(user)
                        && valid_decimal(px, false)
                        && valid_decimal(sz, false)
                        && insert_before.is_none_or(|target| target != 0 && target != self.oid)
                }
                L4Change::Update { sz } => valid_decimal(sz, true),
                L4Change::Remove => true,
            }
    }
}

fn check_seq(previous: &mut u64, seq: u64, channel: L4Channel) -> Result<(), L4Gap> {
    let expected = previous.checked_add(1).ok_or(L4Gap::InvalidMessage)?;
    if seq != expected {
        return Err(L4Gap::Sequence {
            channel,
            expected,
            received: seq,
        });
    }
    *previous = seq;
    Ok(())
}

fn invalid(_: serde_json::Error) -> L4Gap {
    L4Gap::InvalidMessage
}
