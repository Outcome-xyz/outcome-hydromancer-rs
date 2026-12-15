//! Borrowed order and execution records (mainnet, 2026-12-15). Keep the original receipt or
//! application payload for fields outside these views. A fill describes one
//! account. A trade describes a print, which can be mirrored on another coin.
//! Neither identifies an economic match across outcome coins.
//!
//! Use `serde_json::from_slice` on an order history array, or
//! `Fill::deserialize(&row)` with `serde::Deserialize` on a decoded fill
//! page. For live messages use [`ExecutionFrame::decode`].

use serde::Deserialize;
use serde_json::{Value, json};

use crate::books::{valid_decimal, valid_user};
use crate::messages::{CoinSetError, validate_coins};

/// Side of an order, account fill or trade taker, depending on the record.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub enum Side {
    /// Wire value `B`.
    #[serde(rename = "B")]
    Buy,
    /// Wire value `A`.
    #[serde(rename = "A")]
    Sell,
}

/// A status transition from `historicalOrders` or the latest `orderStatusByOid`.
/// The latter is a lookup at read time, never an as-of snapshot.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OrderStatus<'a> {
    /// Order as reported on this transition.
    #[serde(borrow)]
    pub order: Order<'a>,
    /// Exact provider state, including rejection reasons and future states.
    pub status: &'a str,
    /// Transition time in Unix milliseconds.
    pub status_timestamp: u64,
    /// Order update index. Do not equate this with a fill index.
    pub tx_index: u64,
}

/// One account-scoped `userOrderUpdates` row, available only for watched users.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OrderUpdate<'a> {
    /// Watched account.
    pub user: &'a str,
    /// Provider transition time, including the original fractional precision.
    pub time: &'a str,
    /// Order transition index.
    pub tx_index: u64,
    /// Transaction hash when supplied.
    pub hash: Option<&'a str>,
    /// Exact provider state.
    pub status: &'a str,
    /// Order at this transition.
    #[serde(borrow)]
    pub order: Order<'a>,
}

/// Order fields from a status record. Unlike a projected L4 row these
/// describe the order on its reported asset.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Order<'a> {
    /// Order ID.
    pub oid: u64,
    /// Order coin. Resolve outcome assets against the registration.
    pub coin: &'a str,
    /// Order side on that coin.
    pub side: Side,
    /// Exact limit price, which may differ from a fill price.
    pub limit_px: &'a str,
    /// Original quantity.
    pub orig_sz: &'a str,
    /// Remaining quantity at this transition.
    pub sz: &'a str,
    /// Order time in Unix milliseconds.
    pub timestamp: u64,
}

/// One account's `fillsByTime` or unaggregated `allFills` row.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Fill<'a> {
    /// Account address.
    pub user: &'a str,
    /// Asset on this account's fill.
    pub coin: &'a str,
    /// Side of this account.
    pub side: Side,
    /// Provider direction. Outcomes can also have non-trade events.
    pub dir: &'a str,
    /// Execution price text.
    pub px: &'a str,
    /// Fill quantity text.
    pub sz: &'a str,
    /// Block time in Unix milliseconds.
    pub time: u64,
    /// Fill index as supplied by the provider.
    pub tx_index: u64,
    /// Transaction hash. A transaction can have several matches.
    pub hash: &'a str,
    /// This account's order ID.
    pub oid: u64,
    /// Trade ID on this coin.
    pub tid: u64,
    /// Whether this account crossed the spread on a trade.
    pub crossed: bool,
}

/// A single `trades` or `tradesByTime` print.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Trade<'a> {
    /// Printed coin, possibly the mirror.
    pub coin: &'a str,
    /// Taker side in this representation.
    pub side: Side,
    /// Price text on the printed coin.
    pub px: &'a str,
    /// Printed quantity text.
    pub sz: &'a str,
    /// Block time in Unix milliseconds.
    pub time: u64,
    /// Transaction hash.
    pub hash: &'a str,
    /// Print identifier scoped to coin and time.
    pub tid: u64,
    /// Buyer then seller in this representation.
    #[serde(borrow)]
    pub users: [&'a str; 2],
}

/// Per-coin execution stream. Subscription limits depend on the API plan.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ExecutionChannel {
    /// Unaggregated account fills.
    AllFills,
    /// Trade prints.
    Trades,
}

impl ExecutionChannel {
    /// Subscribe to a nonempty coin set. Use a separate connection from L4.
    ///
    /// # Errors
    ///
    /// Rejects empty, blank or oversized coin lists.
    pub fn subscribe(self, coins: &[String]) -> Result<Value, CoinSetError> {
        validate_coins(coins)?;
        let subscription = match self {
            Self::AllFills => json!({"type":"allFills","coins":coins,"aggregateByTime":false}),
            Self::Trades => json!({"type":"trades","coins":coins}),
        };
        Ok(json!({"method":"subscribe","subscription":subscription}))
    }
}

/// Ordered data in one live execution frame. Repeated rows remain visible.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionRows<'a> {
    /// Address and fill pairs, with matching addresses.
    Fills(Vec<(&'a str, Fill<'a>)>),
    /// Trade prints including complementary representations.
    Trades(Vec<Trade<'a>>),
}

/// One live data message. Track sequence continuity separately per channel
/// and connection. This decoder does not establish replay coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionFrame<'a> {
    /// Channel-local sequence.
    pub seq: u64,
    /// Opaque cursor. Preserve it verbatim.
    pub cursor: &'a str,
    /// Rows in delivery order.
    pub rows: ExecutionRows<'a>,
}

impl<'a> ExecutionFrame<'a> {
    /// Decode one bounded, unaggregated data message. Bound the transport
    /// too. Handle acknowledgements, heartbeats and recovery separately.
    ///
    /// # Errors
    ///
    /// Rejects oversize messages, gaps, contradictory routing, inconsistent
    /// account or trade direction, and malformed required fields.
    pub fn decode(payload: &'a [u8], max_bytes: usize) -> Result<Self, serde_json::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire<'a> {
            r#type: ExecutionChannel,
            channel: ExecutionChannel,
            seq: u64,
            cursor: &'a str,
            #[serde(default)]
            has_gap: bool,
            #[serde(borrow)]
            fills: Option<Vec<(&'a str, Fill<'a>)>>,
            #[serde(borrow)]
            trades: Option<Vec<Trade<'a>>>,
        }
        let invalid = || <serde_json::Error as serde::de::Error>::custom("invalid execution frame");
        if payload.len() > max_bytes {
            return Err(invalid());
        }
        let wire: Wire<'_> = serde_json::from_slice(payload).map_err(|_| invalid())?;
        if wire.r#type != wire.channel || wire.has_gap || wire.seq == 0 || wire.cursor.is_empty() {
            return Err(invalid());
        }
        let rows = match (wire.channel, wire.fills, wire.trades) {
            (ExecutionChannel::AllFills, Some(fills), None) => {
                if !fills.iter().all(|(user, f)| {
                    *user == f.user
                        && valid_user(user)
                        && !f.coin.is_empty()
                        && valid_decimal(f.px, true)
                        && valid_decimal(f.sz, false)
                        && !matches!((f.dir, f.side), ("Buy", Side::Sell) | ("Sell", Side::Buy))
                }) {
                    return Err(invalid());
                }
                ExecutionRows::Fills(fills)
            }
            (ExecutionChannel::Trades, None, Some(trades)) => {
                if !trades.iter().all(|t| {
                    !t.coin.is_empty()
                        && t.users.iter().all(|u| valid_user(u))
                        && valid_decimal(t.px, true)
                        && valid_decimal(t.sz, false)
                }) {
                    return Err(invalid());
                }
                ExecutionRows::Trades(trades)
            }
            _ => return Err(invalid()),
        };
        Ok(Self {
            seq: wire.seq,
            cursor: wire.cursor,
            rows,
        })
    }
}
