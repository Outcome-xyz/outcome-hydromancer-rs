//! Oracle and accepted perp prices: `perpPriceHistoryByTime` and
//! `oraclePriceHistoryByTime` rows and requests. Prices are decimal strings;
//! choose your own arithmetic.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Maximum rows one price-history response carries. A response of exactly
/// this many rows may be truncated, so the clients split the range.
pub const PRICE_HISTORY_ROW_LIMIT: usize = 2000;

/// One accepted oracle round from `perpPriceHistoryByTime` or the
/// `perpPrices` stream: what margining, liquidation and funding used.
/// `mark_px` is always present; the rest follow the documented optionality.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerpPriceRow {
    /// Round time, unix ms.
    pub time: i64,
    /// Block that carried the round.
    pub block_number: u64,
    /// Dex the coin trades on (`hyperliquid` for native perps).
    pub dex: String,
    /// Coin name; HIP-3 coins carry the dex prefix (`xyz:GOLD`).
    pub coin: String,
    /// Mark price the network accepted.
    pub mark_px: String,
    /// Oracle price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oracle_px: Option<String>,
    /// External perp price (HIP-3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext_perp_px: Option<String>,
    /// HIP-3 update class; absent on the native dex.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_class: Option<String>,
    /// Fields not typed above, kept verbatim.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One oracle update from `oraclePriceHistoryByTime`: every update the
/// oracle published, accepted or not.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OraclePriceRow {
    /// Update time, unix ms.
    pub time: i64,
    /// Coin name; HIP-3 coins carry the dex prefix.
    pub coin: String,
    /// Dex the coin trades on.
    pub dex: String,
    /// Oracle price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oracle_px: Option<String>,
    /// Mark price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark_px: Option<String>,
    /// Fields not typed above, kept verbatim.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Rows for a requested range, with how far they are proven complete.
#[derive(Debug, Clone, PartialEq)]
pub struct PriceHistory<R> {
    /// Rows in time order. Rows where split halves of the range overlap
    /// appear twice; deduplicate by time and block.
    pub rows: Vec<R>,
    /// No round exists between the last row and this time, unix ms.
    /// `None` when a page did not report Hydromancer's indexed tip.
    pub observed_through_ms: Option<i64>,
}

/// A `perpPriceHistoryByTime` read. Times are unix ms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerpPriceHistoryRequest {
    /// Coin name; HIP-3 coins carry the dex prefix (`xyz:AAOI`).
    pub coin: String,
    /// Dex to read from; `None` for the native dex.
    pub dex: Option<String>,
    /// Range start, inclusive.
    pub start_time: i64,
    /// Range end, inclusive; `None` reads up to the indexed tip.
    pub end_time: Option<i64>,
    /// Rows per page; `None` uses [`PRICE_HISTORY_ROW_LIMIT`].
    pub limit: Option<usize>,
}

impl PerpPriceHistoryRequest {
    /// Rounds of `coin` from `start_time` on.
    pub fn new(coin: impl Into<String>, start_time: i64) -> Self {
        Self {
            coin: coin.into(),
            dex: None,
            start_time,
            end_time: None,
            limit: None,
        }
    }

    /// Read from `dex` (HIP-3).
    #[must_use]
    pub fn dex(mut self, dex: impl Into<String>) -> Self {
        self.dex = Some(dex.into());
        self
    }

    /// Stop at `end_time`.
    #[must_use]
    pub fn end_time(mut self, end_time: i64) -> Self {
        self.end_time = Some(end_time);
        self
    }

    /// Rows per page, at most [`PRICE_HISTORY_ROW_LIMIT`]. A smaller page
    /// means more requests; it exists for tests and tight memory budgets.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    #[cfg(any(feature = "client", feature = "blocking", test))]
    /// The `/info` body. Optional fields are omitted, not sent as null.
    /// `includeHeight` asks for the indexed tip that proves completeness.
    pub(crate) fn payload(&self, include_height: bool) -> Value {
        let mut payload = serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": self.coin,
            "startTime": self.start_time,
        });
        if let Some(dex) = &self.dex {
            payload["dex"] = Value::from(dex.as_str());
        }
        if let Some(end_time) = self.end_time {
            payload["endTime"] = Value::from(end_time);
        }
        if let Some(limit) = self.limit {
            payload["limit"] = Value::from(limit);
        }
        if include_height {
            payload["includeHeight"] = Value::Bool(true);
        }
        payload
    }
}

/// An `oraclePriceHistoryByTime` read. Times are unix ms; both bounds are
/// required by the endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OraclePriceHistoryRequest {
    /// Coin name; HIP-3 coins carry the dex prefix.
    pub coin: String,
    /// Dex to read from; `None` for the native dex.
    pub dex: Option<String>,
    /// Range start, inclusive.
    pub start_time: i64,
    /// Range end, inclusive.
    pub end_time: i64,
}

impl OraclePriceHistoryRequest {
    /// Updates of `coin` between `start_time` and `end_time`.
    pub fn new(coin: impl Into<String>, start_time: i64, end_time: i64) -> Self {
        Self {
            coin: coin.into(),
            dex: None,
            start_time,
            end_time,
        }
    }

    /// Read from `dex` (HIP-3).
    #[must_use]
    pub fn dex(mut self, dex: impl Into<String>) -> Self {
        self.dex = Some(dex.into());
        self
    }

    #[cfg(any(feature = "client", feature = "blocking", test))]
    /// The `/info` body for `[start_time, end_time]`.
    pub(crate) fn payload(&self) -> Value {
        let mut payload = serde_json::json!({
            "type": "oraclePriceHistoryByTime",
            "coin": self.coin,
            "startTime": self.start_time,
            "endTime": self.end_time,
            "limit": PRICE_HISTORY_ROW_LIMIT,
        });
        if let Some(dex) = &self.dex {
            payload["dex"] = Value::from(dex.as_str());
        }
        payload
    }
}

#[cfg(any(feature = "client", feature = "blocking", test))]
/// One `perpPriceHistoryByTime` response: bare rows, or rows plus `height` /
/// `timestamp`. On a short page (fewer than `min(limit, 2000)` rows) those are
/// the latest block Hydromancer had indexed; on a full page they are the last
/// row's, a cursor (probed on mainnet 2026-11-02).
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(untagged)]
pub(crate) enum PerpPriceHistoryPage {
    WithHeight {
        #[allow(dead_code)] // On the wire; the timestamp is what proves the tip.
        height: u64,
        timestamp: i64,
        prices: Vec<PerpPriceRow>,
    },
    Rows(Vec<PerpPriceRow>),
}

#[cfg(any(feature = "client", feature = "blocking", test))]
impl PerpPriceHistoryPage {
    /// The rows, and the reported block time when the page carried one.
    pub(crate) fn into_parts(self) -> (Vec<PerpPriceRow>, Option<i64>) {
        match self {
            Self::WithHeight {
                timestamp, prices, ..
            } => (prices, Some(timestamp)),
            Self::Rows(rows) => (rows, None),
        }
    }
}

#[cfg(test)]
mod tests;
