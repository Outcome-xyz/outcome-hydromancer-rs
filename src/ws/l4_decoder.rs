//! Decode the application messages of a single L4 connection.

use std::collections::HashSet;

use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::value::RawValue;

use super::{Error, Result as WsResult};
use crate::books::{L4BookRequest, valid_decimal, valid_user};
use crate::messages::{PerpPricesBlock, PerpPricesFrame, PerpPricesSubscribe};

pub(super) const L4: &str = "l4BookUpdates";
const PRICES: &str = "perpPrices";
pub(super) const L4_REQUEST: &str = "l4";
pub(super) const PRICES_REQUEST: &str = "perp-prices";
pub(super) const DEFAULT_MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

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

/// A decoded L4 event. Upstream control text is omitted.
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
    /// Consecutive live L4 messages did not advance by exactly one block.
    #[error("L4 block height gap (previous {previous}, received {received})")]
    Height {
        /// Height of the last accepted L4 block.
        previous: u64,
        /// Height of the new L4 block.
        received: u64,
    },
    /// This session or decoder already ended.
    #[error("L4 session ended; fresh bootstrap required")]
    BootstrapRequired,
}

/// Synchronous decoder for the application payloads of one L4 connection.
///
/// Start a decoder with the connection's subscription scopes and feed its
/// saved payloads in receive order. Each data channel starts at sequence one
/// and advances independently. Live L4 heights must also be consecutive,
/// including blocks with empty diffs. Create a new decoder at each connection
/// boundary, even when the previous connection ended without a final
/// application message. A gap ends the decoder. Live recovery requires a
/// fresh subscription and an independent HTTP snapshot.
///
/// This works with the `ws` feature and needs no socket, API key, or async
/// runtime. The caller owns journal ordering and snapshot alignment.
///
/// # Example
///
/// ```
/// use outcome_hydromancer_rs::books::L4BookRequest;
/// use outcome_hydromancer_rs::ws::{L4Decoder, L4Event};
///
/// let books = L4BookRequest::new(["#459130", "#459131"])?;
/// let mut decoder = L4Decoder::new(&books, Some(&["BTC"]))?;
/// let saved_payload = br#"{"type":"connected"}"#;
/// assert_eq!(decoder.decode(saved_payload)?, L4Event::Connected);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct L4Decoder {
    books: HashSet<String>,
    prices: Vec<String>,
    max_message_bytes: usize,
    book_seq: u64,
    book_height: Option<u64>,
    price_seq: u64,
    greeted: bool,
    ended: bool,
}

impl L4Decoder {
    /// Start a decoder with the default 4 MiB limit per application payload.
    /// Pass `None` if the connection did not subscribe to perp prices.
    ///
    /// # Errors
    ///
    /// The perp price scope must contain distinct, valid coin names when given.
    pub fn new(books: &L4BookRequest, price_coins: Option<&[&str]>) -> WsResult<Self> {
        Self::with_message_limit(books, price_coins, DEFAULT_MAX_MESSAGE_BYTES)
    }

    /// Start a decoder with a custom payload limit. Use the same limit as the
    /// capture connection when replaying its journal.
    ///
    /// # Errors
    ///
    /// As in [`Self::new`]. A zero limit is also invalid.
    pub fn with_message_limit(
        books: &L4BookRequest,
        price_coins: Option<&[&str]>,
        max_message_bytes: usize,
    ) -> WsResult<Self> {
        if max_message_bytes == 0 {
            return Err(Error::Protocol("invalid L4 message byte limit".into()));
        }
        let prices = price_coins
            .map(|coins| PerpPricesSubscribe::new(coins.iter().copied()))
            .transpose()?
            .map_or_else(Vec::new, |request| request.coins);
        if prices.iter().collect::<HashSet<_>>().len() != prices.len() {
            return Err(Error::Protocol("duplicate perp price coin".into()));
        }
        Ok(Self {
            books: books.coins().iter().cloned().collect(),
            prices,
            max_message_bytes,
            book_seq: 0,
            book_height: None,
            price_seq: 0,
            greeted: false,
            ended: false,
        })
    }

    /// Decode one complete WebSocket application payload.
    ///
    /// # Errors
    ///
    /// Returns an [`L4Gap`] for invalid payloads or lost continuity. Any gap
    /// is terminal. Later inputs return [`L4Gap::BootstrapRequired`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<L4Event, L4Gap> {
        self.decode_message(payload).map(|message| message.event)
    }

    pub(super) fn price_coins(&self) -> &[String] {
        &self.prices
    }

    pub(super) fn decode_message(&mut self, payload: &[u8]) -> Result<DecodedMessage, L4Gap> {
        if self.ended {
            return Err(L4Gap::BootstrapRequired);
        }
        let decoded = self.parse_message(payload);
        self.ended = decoded.is_err();
        decoded
    }

    fn parse_message(&mut self, payload: &[u8]) -> Result<DecodedMessage, L4Gap> {
        if payload.len() > self.max_message_bytes {
            return Err(L4Gap::MessageTooLarge);
        }
        let mut wire: Wire<'_> = serde_json::from_slice(payload).map_err(invalid)?;
        if wire.has_gap {
            return Err(L4Gap::RecoveryUnavailable);
        }
        let reply_to_ping = wire.kind() == "ping";
        let event = self.event(&mut wire)?;
        Ok(DecodedMessage {
            event,
            reply_to_ping,
        })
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
        if let Some(previous) = self.book_height
            && previous.checked_add(1) != Some(block.height)
        {
            return Err(L4Gap::Height {
                previous,
                received: block.height,
            });
        }
        self.book_height = Some(block.height);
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

pub(super) struct DecodedMessage {
    pub(super) event: L4Event,
    pub(super) reply_to_ping: bool,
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
