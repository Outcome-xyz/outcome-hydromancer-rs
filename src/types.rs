//! Hydromancer API response shapes.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One row of an oraclePriceHistoryByTime response.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceRow {
    pub time: i64,
    pub coin: String,
    pub dex: String,
    #[serde(default)]
    pub mark_px: Option<String>,
    #[serde(default)]
    pub oracle_px: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One registration record from a registeredOutcomesById response.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Registration {
    #[serde(alias = "outcomeId")]
    pub outcome: u64,
    #[serde(alias = "deployerAddress")]
    pub deployer: String,
    #[serde(default)]
    pub block_time_ms: Option<i64>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    #[serde(default)]
    pub block_height: Option<u64>,
    #[serde(default)]
    pub explorer_evidence: Option<Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One row of a perpPriceHistoryByTime response: the oracle round the
/// network **accepted** (what margining, liquidation and funding used).
/// `mark_px` is always present; the rest follow the documented optionality.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerpPriceRow {
    pub time: i64,
    pub block_number: u64,
    pub dex: String,
    pub coin: String,
    pub mark_px: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oracle_px: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext_perp_px: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_class: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Maximum rows one perpPriceHistoryByTime response carries. A response of
/// exactly this many rows may be truncated.
pub const PERP_PRICE_HISTORY_ROW_LIMIT: usize = 2000;

/// Request parameters for perpPriceHistoryByTime. Times are ms unix.
/// `coin` carries the dex prefix for HIP-3 assets (e.g. `xyz:AAOI`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerpPriceHistoryRequest {
    pub coin: String,
    pub dex: Option<String>,
    pub start_time: i64,
    pub end_time: Option<i64>,
    pub limit: Option<usize>,
    pub include_height: bool,
}

impl PerpPriceHistoryRequest {
    pub fn new(coin: impl Into<String>, start_time: i64) -> Self {
        Self {
            coin: coin.into(),
            dex: None,
            start_time,
            end_time: None,
            limit: None,
            include_height: false,
        }
    }

    /// Wrap the rows with the latest block Hydromancer had processed, so a
    /// window can be proven complete without waiting for the next round.
    pub fn include_height(mut self) -> Self {
        self.include_height = true;
        self
    }

    pub fn dex(mut self, dex: impl Into<String>) -> Self {
        self.dex = Some(dex.into());
        self
    }

    pub fn end_time(mut self, end_time: i64) -> Self {
        self.end_time = Some(end_time);
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Info-endpoint payload. Optional fields are omitted, not sent as null.
    pub fn payload(&self) -> Value {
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
        if self.include_height {
            payload["includeHeight"] = Value::Bool(true);
        }
        payload
    }
}

/// One perpPriceHistoryByTime response: bare rows, or rows plus `height` /
/// `timestamp`. On a short page (fewer than `min(limit, 2000)` rows) those are
/// the latest block Hydromancer had indexed; on a full page they are the last
/// row's, a cursor (probed on mainnet 2026-11-02).
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum PerpPriceHistoryPage {
    WithHeight {
        height: u64,
        timestamp: i64,
        prices: Vec<PerpPriceRow>,
    },
    Rows(Vec<PerpPriceRow>),
}

impl PerpPriceHistoryPage {
    pub fn into_parts(self) -> (Vec<PerpPriceRow>, Option<i64>) {
        match self {
            Self::WithHeight {
                timestamp, prices, ..
            } => (prices, Some(timestamp)),
            Self::Rows(rows) => (rows, None),
        }
    }
}

/// Rows for a requested range. `observed_through_ms` is the oldest indexed tip
/// the kept (short) pages reported; no round exists in
/// `(last row, observed_through]`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PerpPriceHistory {
    pub rows: Vec<PerpPriceRow>,
    pub observed_through_ms: Option<i64>,
}

// ---------------------------------------------------------------------------
// WebSocket wire shapes: perpPrices channel and session control frames
// ---------------------------------------------------------------------------

/// Coins per subscribe/unsubscribe request, per the perpPrices docs.
pub const PERP_PRICES_MAX_COINS: usize = 200;

/// Reasons a coin set is rejected before it reaches the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoinSetError {
    Empty,
    TooMany(usize),
    BlankCoin,
}

impl std::fmt::Display for CoinSetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "perpPrices needs at least one coin"),
            Self::TooMany(n) => write!(
                f,
                "perpPrices accepts at most {PERP_PRICES_MAX_COINS} coins per request, got {n}"
            ),
            Self::BlankCoin => write!(f, "perpPrices coin must not be blank"),
        }
    }
}

impl std::error::Error for CoinSetError {}

fn validate_coins(coins: &[String]) -> Result<(), CoinSetError> {
    if coins.is_empty() {
        return Err(CoinSetError::Empty);
    }
    if coins.len() > PERP_PRICES_MAX_COINS {
        return Err(CoinSetError::TooMany(coins.len()));
    }
    if coins.iter().any(|c| c.trim().is_empty()) {
        return Err(CoinSetError::BlankCoin);
    }
    Ok(())
}

/// A perpPrices subscribe request. HIP-3 coins carry the dex prefix
/// (`xyz:GOLD`). `cursor` asks for replay from that position (≤30s cache).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerpPricesSubscribe {
    pub coins: Vec<String>,
    pub cursor: Option<String>,
    pub request_id: Option<String>,
}

impl PerpPricesSubscribe {
    pub fn new<I, S>(coins: I) -> Result<Self, CoinSetError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let coins: Vec<String> = coins.into_iter().map(Into::into).collect();
        validate_coins(&coins)?;
        Ok(Self {
            coins,
            cursor: None,
            request_id: None,
        })
    }

    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    pub fn payload(&self) -> Value {
        let mut subscription = serde_json::json!({
            "type": "perpPrices",
            "coins": self.coins,
        });
        if let Some(cursor) = &self.cursor {
            subscription["cursor"] = Value::from(cursor.as_str());
        }
        let mut payload = serde_json::json!({
            "method": "subscribe",
            "subscription": subscription,
        });
        if let Some(request_id) = &self.request_id {
            payload["requestId"] = Value::from(request_id.as_str());
        }
        payload
    }
}

/// A perpPrices unsubscribe. `coins: None` drops the whole subscription;
/// otherwise the named coins are subtracted and the rest keep streaming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerpPricesUnsubscribe {
    pub coins: Option<Vec<String>>,
    pub request_id: Option<String>,
}

impl PerpPricesUnsubscribe {
    pub fn all() -> Self {
        Self {
            coins: None,
            request_id: None,
        }
    }

    pub fn coins<I, S>(coins: I) -> Result<Self, CoinSetError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let coins: Vec<String> = coins.into_iter().map(Into::into).collect();
        validate_coins(&coins)?;
        Ok(Self {
            coins: Some(coins),
            request_id: None,
        })
    }

    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    pub fn payload(&self) -> Value {
        let mut subscription = serde_json::json!({ "type": "perpPrices" });
        if let Some(coins) = &self.coins {
            subscription["coins"] = Value::from(coins.clone());
        }
        let mut payload = serde_json::json!({
            "method": "unsubscribe",
            "subscription": subscription,
        });
        if let Some(request_id) = &self.request_id {
            payload["requestId"] = Value::from(request_id.as_str());
        }
        payload
    }
}

/// Heartbeat reply. The overview documents `{"type":"pong"}`; the perpPrices
/// example sends `{"method":"pong"}`. Both keys are sent so either parser
/// accepts it.
pub fn pong_payload() -> Value {
    serde_json::json!({ "type": "pong", "method": "pong" })
}

/// The `hip4MarketEvents` subscribe request: every HIP-4 outcome and question
/// register/settle across all venues, no filter (callers keep their venue).
pub fn hip4_market_events_subscribe(request_id: &str) -> Value {
    serde_json::json!({
        "method": "subscribe",
        "subscription": { "type": HIP4_MARKET_EVENTS },
        "requestId": request_id,
    })
}

pub const HIP4_MARKET_EVENTS: &str = "hip4MarketEvents";

/// One `hip4MarketEvents` item. Only the fields DRS reads are typed; `raw`
/// keeps the whole event. Live shape (mainnet 2026-10-15): `sideSpecs` is a
/// JSON string, `quoteToken` a token index (outcomeMeta says `"USDC"`), and
/// `deployerAddress` the signing subdeployer, not the venue master.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hip4MarketEvent {
    /// Kept verbatim: unknown actions pass through.
    pub action: String,
    pub entity: Hip4Entity,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub deployer_address: Option<String>,
    pub time: i64,
    pub block_number: u64,
    pub tx_index: u32,
    #[serde(default)]
    pub outcome_id: Option<u64>,
    #[serde(default)]
    pub question_id: Option<u64>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub side_specs: Option<String>,
    #[serde(default)]
    pub quote_token: Option<Value>,
    #[serde(default)]
    pub deployer_fee_scale: Option<String>,
    #[serde(default)]
    pub settle_fraction: Option<String>,
    #[serde(default)]
    pub settle_details: Option<Value>,
    #[serde(default)]
    pub fallback_outcome_id: Option<u64>,
    #[serde(default)]
    pub named_outcomes: Vec<Hip4NamedOutcome>,
    #[serde(default)]
    pub settle_winning_outcome_id: Option<u64>,
    /// Per-child resolution on a question settle; empty on register.
    #[serde(default)]
    pub child_settles: Vec<Hip4ChildSettle>,
    #[serde(skip)]
    pub raw: Value,
}

/// One live `hip4MarketEvents` message. Items stay raw so one odd event
/// cannot drop the rest of its frame.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hip4MarketEventsFrame {
    #[serde(default)]
    pub seq: Option<u64>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub events: Vec<Value>,
}

/// A `hip4MarketEvents` item's `entity`. Anything else (a template event)
/// is [`Hip4Entity::Other`]; `raw` keeps the original.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Hip4Entity {
    Outcome,
    Question,
    #[serde(other)]
    Other,
}

impl Hip4Entity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Outcome => "outcome",
            Self::Question => "question",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hip4NamedOutcome {
    pub outcome_id: u64,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hip4ChildSettle {
    pub outcome_id: u64,
    #[serde(default)]
    pub settle_fraction: Option<String>,
    #[serde(default)]
    pub details: Option<Value>,
}

impl Hip4MarketEvent {
    pub fn from_value(raw: Value) -> Result<Self, serde_json::Error> {
        let mut event: Self = serde_json::from_value(raw.clone())?;
        event.raw = raw;
        Ok(event)
    }

    /// The outcome or question id, by `entity`.
    pub fn entity_id(&self) -> Option<u64> {
        match self.entity {
            Hip4Entity::Outcome => self.outcome_id,
            Hip4Entity::Question => self.question_id,
            Hip4Entity::Other => None,
        }
    }

    /// Whether the event belongs to `venue`. An event without a venue does not.
    pub fn is_venue(&self, venue: &str) -> bool {
        self.venue.as_deref() == Some(venue)
    }

    /// Outcome ids a question settle resolves.
    pub fn child_settle_ids(&self) -> Vec<u64> {
        self.child_settles.iter().map(|c| c.outcome_id).collect()
    }
}

/// The block-level body of a perpPrices frame.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerpPricesBlock {
    pub height: u64,
    pub timestamp: i64,
    #[serde(default)]
    pub prices: Vec<PerpPriceRow>,
}

/// One live perpPrices frame: one per block, `prices` empty unless the block
/// carried an accepted round for a subscribed coin. `seq` is gap-free per
/// connection; `cursor` is `block:timestamp` and opaque to clients.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerpPricesFrame {
    pub seq: u64,
    pub cursor: String,
    pub data: PerpPricesBlock,
}

impl PerpPricesFrame {
    pub fn height(&self) -> u64 {
        self.data.height
    }

    pub fn timestamp(&self) -> i64 {
        self.data.timestamp
    }

    pub fn prices(&self) -> &[PerpPriceRow] {
        &self.data.prices
    }

    pub fn is_empty(&self) -> bool {
        self.data.prices.is_empty()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Connected {
    pub client_id: String,
    pub session_id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Reconnected {
    pub client_id: String,
    pub session_id: String,
    #[serde(default)]
    pub channels: Vec<String>,
    #[serde(default)]
    pub subscriptions: Vec<String>,
    #[serde(default)]
    pub last_seq: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionWarning {
    pub code: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub coins: Vec<String>,
}

/// Subscribe/unsubscribe acknowledgement. The ack is the boundary: every
/// frame after it reflects the new coin set.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionUpdate {
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default)]
    pub subscription: Option<Value>,
    #[serde(default)]
    pub subscribed: Vec<String>,
    #[serde(default)]
    pub unsubscribed: Vec<String>,
    #[serde(default)]
    pub failed: Vec<Value>,
    #[serde(default)]
    pub warnings: Vec<SubscriptionWarning>,
}

impl SubscriptionUpdate {
    /// Coins the server echoed for this request, if it echoed a coin list.
    pub fn echoed_coins(&self) -> Option<Vec<String>> {
        let coins = self.subscription.as_ref()?.get("coins")?.as_array()?;
        Some(
            coins
                .iter()
                .filter_map(|c| c.as_str().map(str::to_string))
                .collect(),
        )
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ServerError {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default)]
    pub subscription: Option<Value>,
    #[serde(default)]
    pub details: Option<Value>,
}

/// One replay chunk. `data` items stay raw here because the shape is
/// channel-specific; for perpPrices they are [`PerpPricesBlock`]s and the
/// `ws` module parses them.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Replay {
    #[serde(default)]
    pub channel: String,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub count: u64,
    #[serde(default = "one")]
    pub chunk: u64,
    #[serde(default = "one")]
    pub total_chunks: u64,
    #[serde(default)]
    pub has_gap: bool,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub data: Vec<Value>,
}

fn one() -> u64 {
    1
}

/// Every message the server can send on a perpPrices connection. Unknown
/// types decode to `Unknown` and unknown fields are ignored, as the docs
/// require of clients.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(tag = "type")]
pub enum ServerMessage {
    #[serde(rename = "connected")]
    Connected(Connected),
    #[serde(rename = "reconnected")]
    Reconnected(Reconnected),
    #[serde(rename = "subscriptionUpdate")]
    SubscriptionUpdate(SubscriptionUpdate),
    #[serde(rename = "ping")]
    Ping,
    #[serde(rename = "pong")]
    Pong,
    #[serde(rename = "error")]
    Error(ServerError),
    #[serde(rename = "replay")]
    Replay(Replay),
    #[serde(rename = "perpPrices")]
    PerpPrices(PerpPricesFrame),
    #[serde(rename = "hip4MarketEvents")]
    Hip4MarketEvents(Hip4MarketEventsFrame),
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;

    const HIP3_RESPONSE: &str = r#"[
      {
        "time": 1787528956211,
        "blockNumber": 1130393728,
        "dex": "xyz",
        "coin": "xyz:AAOI",
        "oraclePx": "106.88",
        "markPx": "106.97",
        "extPerpPx": "106.88",
        "updateClass": "Deployer"
      },
      {
        "time": 1787528959402,
        "blockNumber": 1130393772,
        "dex": "xyz",
        "coin": "xyz:AAOI",
        "oraclePx": "106.88",
        "markPx": "106.96",
        "extPerpPx": "106.88",
        "updateClass": "Deployer"
      }
    ]"#;

    const NATIVE_RESPONSE: &str = r#"[
      {
        "time": 1787528956211,
        "blockNumber": 1130393728,
        "dex": "hyperliquid",
        "coin": "BTC",
        "oraclePx": "108712.00",
        "markPx": "108708.40",
        "extPerpPx": "108709.50"
      },
      {
        "time": 1787528959402,
        "blockNumber": 1130393772,
        "dex": "hyperliquid",
        "coin": "BTC",
        "oraclePx": "108715.00",
        "markPx": "108711.10",
        "extPerpPx": "108712.00"
      }
    ]"#;

    #[test]
    fn parses_hip3_rows_with_update_class() {
        let rows: Vec<PerpPriceRow> = serde_json::from_str(HIP3_RESPONSE).unwrap();
        assert_eq!(rows.len(), 2);
        let first = &rows[0];
        assert_eq!(first.time, 1787528956211);
        assert_eq!(first.block_number, 1130393728);
        assert_eq!(first.dex, "xyz");
        assert_eq!(first.coin, "xyz:AAOI");
        assert_eq!(first.mark_px, "106.97");
        assert_eq!(first.oracle_px.as_deref(), Some("106.88"));
        assert_eq!(first.ext_perp_px.as_deref(), Some("106.88"));
        assert_eq!(first.update_class.as_deref(), Some("Deployer"));
        assert!(first.extra.is_empty());
        assert_eq!(rows[1].mark_px, "106.96");
    }

    #[test]
    fn parses_native_rows_without_update_class() {
        let rows: Vec<PerpPriceRow> = serde_json::from_str(NATIVE_RESPONSE).unwrap();
        assert_eq!(rows.len(), 2);
        let first = &rows[0];
        assert_eq!(first.dex, "hyperliquid");
        assert_eq!(first.coin, "BTC");
        assert_eq!(first.mark_px, "108708.40");
        assert_eq!(first.oracle_px.as_deref(), Some("108712.00"));
        assert_eq!(first.ext_perp_px.as_deref(), Some("108709.50"));
        assert_eq!(first.update_class, None);
        assert!(first.extra.is_empty());
        assert_eq!(rows[1].block_number, 1130393772);
    }

    #[test]
    fn native_row_without_oracle_slot_still_parses() {
        // HYPE/PURR miss the oracle slot ~2 rounds a day; markPx is mandatory.
        let row: PerpPriceRow = serde_json::from_str(
            r#"{"time":1,"blockNumber":2,"dex":"hyperliquid","coin":"HYPE","markPx":"40.1"}"#,
        )
        .unwrap();
        assert_eq!(row.oracle_px, None);
        assert_eq!(row.ext_perp_px, None);
        assert_eq!(row.mark_px, "40.1");
    }

    #[test]
    fn missing_mark_px_is_rejected() {
        let result: Result<PerpPriceRow, _> = serde_json::from_str(
            r#"{"time":1,"blockNumber":2,"dex":"hyperliquid","coin":"BTC","oraclePx":"1"}"#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn unknown_fields_are_kept_in_extra() {
        let row: PerpPriceRow = serde_json::from_str(
            r#"{"time":1,"blockNumber":2,"dex":"xyz","coin":"xyz:AAOI","markPx":"1","newField":true}"#,
        )
        .unwrap();
        assert_eq!(row.extra.get("newField"), Some(&Value::Bool(true)));
    }

    #[test]
    fn rows_round_trip_through_serde() {
        let rows: Vec<PerpPriceRow> = serde_json::from_str(HIP3_RESPONSE).unwrap();
        let again: Vec<PerpPriceRow> =
            serde_json::from_str(&serde_json::to_string(&rows).unwrap()).unwrap();
        assert_eq!(rows, again);
    }

    #[test]
    fn hip3_payload_matches_documented_curl() {
        let payload = PerpPriceHistoryRequest::new("xyz:AAOI", 1787528956000)
            .end_time(1787528966000)
            .payload();
        assert_eq!(
            payload,
            serde_json::json!({
                "type": "perpPriceHistoryByTime",
                "coin": "xyz:AAOI",
                "startTime": 1787528956000_i64,
                "endTime": 1787528966000_i64
            })
        );
    }

    #[test]
    fn native_payload_with_dex_and_limit() {
        let payload = PerpPriceHistoryRequest::new("BTC", 1787528956000)
            .dex("main_dex")
            .limit(100)
            .payload();
        assert_eq!(
            payload,
            serde_json::json!({
                "type": "perpPriceHistoryByTime",
                "coin": "BTC",
                "startTime": 1787528956000_i64,
                "dex": "main_dex",
                "limit": 100
            })
        );
    }

    #[test]
    fn minimal_payload_omits_optional_fields() {
        let payload = PerpPriceHistoryRequest::new("BTC", 5).payload();
        assert_eq!(payload.as_object().unwrap().len(), 3);
        assert!(payload.get("dex").is_none());
        assert!(payload.get("endTime").is_none());
        assert!(payload.get("limit").is_none());
        assert!(payload.get("includeHeight").is_none());
    }

    #[test]
    fn include_height_payload_matches_hydromancer_example() {
        let payload = PerpPriceHistoryRequest::new("BTC", 1787528956000)
            .end_time(1787528966000)
            .include_height()
            .payload();
        assert_eq!(
            payload,
            serde_json::json!({
                "type": "perpPriceHistoryByTime",
                "coin": "BTC",
                "startTime": 1787528956000_i64,
                "endTime": 1787528966000_i64,
                "includeHeight": true
            })
        );
    }

    /// Live mainnet response to `includeHeight: true` (2026-10-12).
    const WITH_HEIGHT_RESPONSE: &str = r#"{
        "height": 1180719553,
        "timestamp": 1791782276872,
        "prices": [
            {"time":1791782271971,"blockNumber":1180719485,"dex":"hyperliquid","coin":"BTC","oraclePx":"84209.00","markPx":"84169.00","extPerpPx":"84168.60"},
            {"time":1791782274993,"blockNumber":1180719525,"dex":"hyperliquid","coin":"BTC","oraclePx":"84209.00","markPx":"84169.00","extPerpPx":"84168.60"}
        ]
    }"#;

    #[test]
    fn page_with_height_exposes_processed_timestamp() {
        let page: PerpPriceHistoryPage = serde_json::from_str(WITH_HEIGHT_RESPONSE).unwrap();
        let (rows, observed) = page.into_parts();
        assert_eq!(observed, Some(1791782276872));
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].time, 1791782274993);
        assert!(rows[1].extra.is_empty());
    }

    #[test]
    fn bare_page_has_no_processed_timestamp() {
        let page: PerpPriceHistoryPage = serde_json::from_str(NATIVE_RESPONSE).unwrap();
        let (rows, observed) = page.into_parts();
        assert_eq!(observed, None);
        assert_eq!(rows.len(), 2);
    }

    // -- WebSocket wire shapes ------------------------------------------------

    /// Verbatim from docs.hydromancer.xyz/readme/websocket/perpprices.
    const WS_FRAME: &str = r#"{
        "type": "perpPrices",
        "channel": "perpPrices",
        "seq": 42,
        "cursor": "1131737186:1788273972577",
        "data": {
            "height": 1131737186,
            "timestamp": 1788273972577,
            "prices": [
                {
                    "time": 1788273972577,
                    "blockNumber": 1131737186,
                    "dex": "hyperliquid",
                    "coin": "BTC",
                    "oraclePx": "78356.00",
                    "markPx": "78340.00",
                    "extPerpPx": "78314.65"
                },
                {
                    "time": 1788273972577,
                    "blockNumber": 1131737186,
                    "dex": "xyz",
                    "coin": "xyz:GOLD",
                    "oraclePx": "4365.80",
                    "markPx": "4368.00",
                    "extPerpPx": "4365.80",
                    "updateClass": "Normal"
                }
            ]
        }
    }"#;

    #[test]
    fn ws_frame_parses_native_and_hip3_rows() {
        let message: ServerMessage = serde_json::from_str(WS_FRAME).unwrap();
        let ServerMessage::PerpPrices(frame) = message else {
            panic!("not a perpPrices frame");
        };
        assert_eq!(frame.seq, 42);
        assert_eq!(frame.cursor, "1131737186:1788273972577");
        assert_eq!(frame.height(), 1131737186);
        assert_eq!(frame.timestamp(), 1788273972577);
        assert!(!frame.is_empty());
        let [btc, gold] = frame.prices() else {
            panic!("expected two rows");
        };
        assert_eq!(btc.dex, "hyperliquid");
        assert_eq!(btc.update_class, None);
        assert_eq!(gold.coin, "xyz:GOLD");
        assert_eq!(gold.update_class.as_deref(), Some("Normal"));
        assert!(btc.extra.is_empty() && gold.extra.is_empty());
    }

    #[test]
    fn ws_empty_block_frame_parses() {
        let message: ServerMessage = serde_json::from_str(
            r#"{"type":"perpPrices","channel":"perpPrices","seq":1,"cursor":"5:6","data":{"height":5,"timestamp":6,"prices":[]}}"#,
        )
        .unwrap();
        let ServerMessage::PerpPrices(frame) = message else {
            panic!()
        };
        assert!(frame.is_empty());
    }

    #[test]
    fn ws_control_messages_parse() {
        let connected: ServerMessage =
            serde_json::from_str(r#"{"type":"connected","clientId":"abc","sessionId":"789"}"#)
                .unwrap();
        assert!(matches!(connected, ServerMessage::Connected(c) if c.session_id == "789"));

        let reconnected: ServerMessage = serde_json::from_str(
            r#"{"type":"reconnected","clientId":"n","sessionId":"789","subscriptions":["x"],"channels":["perpPrices"],"lastSeq":0}"#,
        )
        .unwrap();
        assert!(
            matches!(reconnected, ServerMessage::Reconnected(r) if r.channels == ["perpPrices"])
        );

        let ack: ServerMessage = serde_json::from_str(
            r#"{"type":"subscriptionUpdate","requestId":"r1","operation":"subscribe",
                "subscription":{"type":"perpPrices","coins":["BTC","BTCUSD"]},
                "subscribed":["perpPrices"],"failed":[],
                "warnings":[{"code":"inactive_coins","message":"no market","coins":["BTCUSD"]}]}"#,
        )
        .unwrap();
        let ServerMessage::SubscriptionUpdate(ack) = ack else {
            panic!()
        };
        assert_eq!(ack.request_id.as_deref(), Some("r1"));
        assert_eq!(ack.echoed_coins().unwrap(), ["BTC", "BTCUSD"]);
        assert_eq!(ack.warnings[0].code, "inactive_coins");

        assert_eq!(
            serde_json::from_str::<ServerMessage>(r#"{"type":"ping"}"#).unwrap(),
            ServerMessage::Ping
        );

        let error: ServerMessage = serde_json::from_str(
            r#"{"type":"error","message":"Too many coins","code":"too_many_coins","requestId":"r2"}"#,
        )
        .unwrap();
        assert!(
            matches!(error, ServerMessage::Error(e) if e.code.as_deref() == Some("too_many_coins"))
        );
    }

    #[test]
    fn ws_replay_parses_with_and_without_gap() {
        let replay: ServerMessage = serde_json::from_str(
            r#"{"type":"replay","channel":"perpPrices","replayTimeMs":"500:1","cursor":"500:1",
                "count":1,"chunk":1,"totalChunks":2,"data":[{"x":1}]}"#,
        )
        .unwrap();
        let ServerMessage::Replay(replay) = replay else {
            panic!()
        };
        assert!(!replay.has_gap);
        assert_eq!((replay.chunk, replay.total_chunks), (1, 2));
        assert_eq!(replay.data.len(), 1);

        let replay: ServerMessage = serde_json::from_str(
            r#"{"type":"replay","channel":"perpPrices","cursor":"500:1","count":0,"chunk":1,"totalChunks":1,"hasGap":true,"data":[]}"#,
        )
        .unwrap();
        assert!(matches!(replay, ServerMessage::Replay(r) if r.has_gap));
    }

    #[test]
    fn ws_unknown_type_and_fields_are_tolerated() {
        let message: ServerMessage =
            serde_json::from_str(r#"{"type":"brandNew","seq":9,"anything":[1]}"#).unwrap();
        assert_eq!(message, ServerMessage::Unknown);
        let message: ServerMessage = serde_json::from_str(
            r#"{"type":"connected","clientId":"a","sessionId":"b","futureField":1}"#,
        )
        .unwrap();
        assert!(matches!(message, ServerMessage::Connected(_)));
    }

    #[test]
    fn ws_subscribe_payload_matches_docs() {
        let request = PerpPricesSubscribe::new(["BTC", "xyz:GOLD"]).unwrap();
        assert_eq!(
            request.payload(),
            serde_json::json!({
                "method": "subscribe",
                "subscription": { "type": "perpPrices", "coins": ["BTC", "xyz:GOLD"] }
            })
        );
        let request = request.cursor("500:1").request_id("r1");
        let payload = request.payload();
        assert_eq!(payload["requestId"], "r1");
        assert_eq!(payload["subscription"]["cursor"], "500:1");
    }

    #[test]
    fn ws_unsubscribe_payloads() {
        assert_eq!(
            PerpPricesUnsubscribe::coins(["BTC"]).unwrap().payload(),
            serde_json::json!({
                "method": "unsubscribe",
                "subscription": { "type": "perpPrices", "coins": ["BTC"] }
            })
        );
        let all = PerpPricesUnsubscribe::all().payload();
        assert!(all["subscription"].get("coins").is_none());
    }

    #[test]
    fn ws_coin_set_bounds_fail_closed() {
        assert_eq!(
            PerpPricesSubscribe::new(Vec::<String>::new()).unwrap_err(),
            CoinSetError::Empty
        );
        let many: Vec<String> = (0..201).map(|i| format!("C{i}")).collect();
        assert_eq!(
            PerpPricesSubscribe::new(many).unwrap_err(),
            CoinSetError::TooMany(201)
        );
        let max: Vec<String> = (0..200).map(|i| format!("C{i}")).collect();
        assert!(PerpPricesSubscribe::new(max).is_ok());
        assert_eq!(
            PerpPricesSubscribe::new([" "]).unwrap_err(),
            CoinSetError::BlankCoin
        );
    }

    #[test]
    fn ws_pong_carries_both_documented_keys() {
        let pong = pong_payload();
        assert_eq!(pong["type"], "pong");
        assert_eq!(pong["method"], "pong");
    }
}

/// Orderbook trading totals for one outcome, both sides summed, from a
/// `registeredOutcomes` row. Zero-valued when the market never traded.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct OutcomeTradeStats {
    pub trades: u64,
    pub unique_traders: u64,
    pub volume_notional: f64,
    /// Latest YES-side fill price; `None` when YES never traded.
    pub yes_last_price: Option<f64>,
    /// Latest fill on either side, unix ms; `None` when never traded.
    pub last_trade_ms: Option<i64>,
}

/// `registeredOutcomes` rows keyed by outcome id. The endpoint returns at
/// most 100 rows (most recent first) and ignores venue filters, so this is a
/// window over recent registrations, not the whole chain.
pub fn parse_registered_outcome_stats(value: &Value) -> BTreeMap<u64, OutcomeTradeStats> {
    let mut out = BTreeMap::new();
    let rows = value
        .get("outcomes")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    for row in rows {
        let Some(id) = row.get("outcomeId").and_then(Value::as_u64) else {
            continue;
        };
        let yes = row.get("yesStats");
        let no = row.get("noStats");
        let yes_trades = stat_u64(yes, "trades");
        let yes_last = if yes_trades > 0 {
            yes.and_then(|s| s.get("lastPrice")).and_then(decimal_field)
        } else {
            None
        };
        let last_trade = [yes, no]
            .into_iter()
            .filter_map(|side| {
                side.and_then(|s| s.get("lastTrade"))
                    .and_then(Value::as_i64)
            })
            .filter(|ms| *ms > 0)
            .max();
        out.insert(
            id,
            OutcomeTradeStats {
                trades: yes_trades + stat_u64(no, "trades"),
                // A trader active on both sides is counted twice: upper bound.
                unique_traders: stat_u64(yes, "uniqueTraders") + stat_u64(no, "uniqueTraders"),
                volume_notional: stat_f64(yes, "volumeNotional") + stat_f64(no, "volumeNotional"),
                yes_last_price: yes_last,
                last_trade_ms: last_trade,
            },
        );
    }
    out
}

fn stat_u64(side: Option<&Value>, key: &str) -> u64 {
    side.and_then(|s| s.get(key))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

fn stat_f64(side: Option<&Value>, key: &str) -> f64 {
    side.and_then(|s| s.get(key))
        .and_then(decimal_field)
        .unwrap_or(0.0)
}

fn decimal_field(value: &Value) -> Option<f64> {
    value
        .as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| value.as_f64())
}

/// One venue from `outcomeVenuesOverview`. Extra wire fields are ignored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeVenueOverview {
    pub venue_name: String,
    pub deployer: String,
    pub is_active: bool,
    pub activated_at: Option<i64>,
}

/// Orderbook totals for one outcome side (`yesStats` / `noStats`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct OutcomeSideStats {
    pub trades: u64,
    pub unique_traders: u64,
    pub volume_notional: f64,
    pub first_trade_ms: Option<i64>,
    pub last_trade_ms: Option<i64>,
    pub volume_notional_24h: f64,
    pub volume_contracts_24h: f64,
    /// Outstanding shares on this side.
    pub open_interest_contracts: f64,
}

/// One row from `registeredOutcomes` / `settledOutcomes` (and the by-id variants).
#[derive(Debug, Clone, PartialEq)]
pub struct HydromancerOutcome {
    pub outcome_id: u64,
    pub name: String,
    pub description: String,
    pub deployer_venue: Option<String>,
    pub deployer_address: Option<String>,
    pub deployer_fee_scale: Option<String>,
    pub yes_asset_id: String,
    pub no_asset_id: String,
    pub yes_stats: OutcomeSideStats,
    pub no_stats: OutcomeSideStats,
    /// `true` when the wire object carries `settleFraction`.
    pub settled: bool,
    pub template_id: Option<String>,
    /// Block of the event that registered the outcome; `None` unless both
    /// `time` and `blockNumber` are present.
    pub registered_at: Option<ChainPosition>,
    /// Block of the event that settled the outcome (settled rows only).
    pub settled_at: Option<ChainPosition>,
}

/// `registeredAt` / `settledAt`: where on chain an outcome event landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainPosition {
    pub time_ms: i64,
    pub block_number: u64,
    pub tx_index: Option<u32>,
}

/// One `candleSnapshot` bucket. Wire names: `s`, `t`, `q`, `v`, `n`, `x`.
#[derive(Debug, Clone, PartialEq)]
pub struct Candle {
    pub coin: String,
    pub open_ms: i64,
    pub quote_volume: Option<f64>,
    pub base_volume: f64,
    pub trades: u64,
    pub closed: bool,
}

pub fn outcome_volume_notional(outcome: &HydromancerOutcome) -> f64 {
    outcome.yes_stats.volume_notional + outcome.no_stats.volume_notional
}

pub fn parse_outcome_venues_overview(value: &Value) -> Vec<OutcomeVenueOverview> {
    outcome_array(value, "venues")
        .iter()
        .filter_map(parse_outcome_venue)
        .collect()
}

pub fn parse_hydromancer_outcomes(value: &Value) -> Vec<HydromancerOutcome> {
    outcome_array(value, "outcomes")
        .iter()
        .filter_map(parse_hydromancer_outcome)
        .collect()
}

pub fn parse_candles(value: &Value) -> Vec<Candle> {
    value
        .as_array()
        .map(|rows| rows.iter().filter_map(parse_candle).collect())
        .unwrap_or_default()
}

/// The endpoint's maximum; the default of 20 dropped `sdn` on testnet.
pub(crate) const VENUES_OVERVIEW_LIMIT: usize = 100;

pub(crate) fn outcome_venues_overview_payload() -> Value {
    serde_json::json!({ "type": "outcomeVenuesOverview", "limit": VENUES_OVERVIEW_LIMIT })
}

pub(crate) fn outcomes_list_payload(type_name: &str, venue: Option<&str>, limit: usize) -> Value {
    let mut payload = serde_json::json!({
        "type": type_name,
        "limit": limit,
        "kind": "all",
    });
    if let Some(venue) = venue {
        payload["venue"] = Value::from(venue);
    }
    payload
}

pub(crate) fn outcomes_by_id_payload(type_name: &str, ids: &[u64]) -> Value {
    serde_json::json!({
        "type": type_name,
        "outcome_ids": ids,
    })
}

pub(crate) fn questions_by_id_payload(type_name: &str, ids: &[u64]) -> Value {
    serde_json::json!({
        "type": type_name,
        "question_ids": ids,
    })
}

/// The row of `question`'s first named member in a by-question-id body.
pub fn first_named_member(value: &Value, question: u64) -> Option<HydromancerOutcome> {
    let first = outcome_array(value, "questions")
        .iter()
        .find(|row| row.get("questionId").and_then(Value::as_u64) == Some(question))?
        .get("namedOutcomes")?
        .as_array()?
        .first()?;
    let member = first
        .as_u64()
        .or_else(|| first.get("outcomeId").and_then(Value::as_u64))?;
    parse_hydromancer_outcomes(value)
        .into_iter()
        .find(|row| row.outcome_id == member)
}

pub(crate) fn candle_snapshot_payload(
    coin: &str,
    interval: &str,
    start_ms: i64,
    end_ms: i64,
) -> Value {
    serde_json::json!({
        "type": "candleSnapshot",
        "req": {
            "coin": coin,
            "interval": interval,
            "startTime": start_ms,
            "endTime": end_ms,
        }
    })
}

fn outcome_array<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value
        .get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn parse_outcome_venue(row: &Value) -> Option<OutcomeVenueOverview> {
    Some(OutcomeVenueOverview {
        venue_name: string_field(row, "venueName")?,
        deployer: string_field(row, "deployer").unwrap_or_default(),
        is_active: row
            .get("isActive")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        activated_at: row.get("activatedAt").and_then(Value::as_i64),
    })
}

fn parse_hydromancer_outcome(row: &Value) -> Option<HydromancerOutcome> {
    Some(HydromancerOutcome {
        outcome_id: row.get("outcomeId").and_then(Value::as_u64)?,
        name: string_field(row, "name").unwrap_or_default(),
        description: string_field(row, "description").unwrap_or_default(),
        deployer_venue: string_field(row, "deployerVenue"),
        deployer_address: string_field(row, "deployerAddress"),
        deployer_fee_scale: string_field(row, "deployerFeeScale"),
        yes_asset_id: string_field(row, "yesAssetId").unwrap_or_default(),
        no_asset_id: string_field(row, "noAssetId").unwrap_or_default(),
        yes_stats: parse_side_stats(row.get("yesStats")),
        no_stats: parse_side_stats(row.get("noStats")),
        settled: row
            .get("settleFraction")
            .is_some_and(|value| !value.is_null()),
        template_id: string_field(row, "templateId"),
        registered_at: chain_position(row.get("registeredAt")),
        settled_at: chain_position(row.get("settledAt")),
    })
}

fn chain_position(at: Option<&Value>) -> Option<ChainPosition> {
    let at = at?;
    Some(ChainPosition {
        time_ms: at.get("time").and_then(Value::as_i64)?,
        block_number: at.get("blockNumber").and_then(Value::as_u64)?,
        tx_index: at
            .get("txIndex")
            .and_then(Value::as_u64)
            .and_then(|index| u32::try_from(index).ok()),
    })
}

fn parse_side_stats(side: Option<&Value>) -> OutcomeSideStats {
    OutcomeSideStats {
        trades: stat_u64(side, "trades"),
        unique_traders: stat_u64(side, "uniqueTraders"),
        volume_notional: stat_f64(side, "volumeNotional"),
        first_trade_ms: nonzero_ms(side, "firstTrade"),
        last_trade_ms: nonzero_ms(side, "lastTrade"),
        volume_notional_24h: stat_f64(side, "volumeNotional24h"),
        volume_contracts_24h: stat_f64(side, "volumeContracts24h"),
        open_interest_contracts: stat_f64(side, "openInterestContracts"),
    }
}

fn parse_candle(row: &Value) -> Option<Candle> {
    Some(Candle {
        coin: string_field(row, "s")?,
        open_ms: row.get("t").and_then(Value::as_i64)?,
        quote_volume: row.get("q").and_then(decimal_field),
        base_volume: row.get("v").and_then(decimal_field)?,
        trades: row.get("n").and_then(Value::as_u64).unwrap_or(0),
        closed: row.get("x").and_then(Value::as_bool).unwrap_or(false),
    })
}

fn string_field(row: &Value, key: &str) -> Option<String> {
    row.get(key).and_then(Value::as_str).map(str::to_string)
}

fn nonzero_ms(side: Option<&Value>, key: &str) -> Option<i64> {
    let ms = side.and_then(|s| s.get(key)).and_then(Value::as_i64)?;
    (ms > 0).then_some(ms)
}

#[cfg(test)]
mod registered_outcome_tests {
    use super::*;
    use serde_json::json;

    /// Live `registeredOutcomes` side, api.hydromancer.xyz, 2026-10-19.
    #[test]
    fn side_stats_carry_the_24h_volume_and_open_interest() {
        let value = json!({"outcomes": [{
            "outcomeId": 3600,
            "yesAssetId": "#36000",
            "noAssetId": "#36001",
            "yesStats": {"coin": "#36000", "trades": 9, "volumeNotional": "1000",
                "volumeNotional24h": "231837.19", "volumeContracts24h": "267798.00",
                "openInterestContracts": "61411.00", "lastPrice": "0.8719"},
            "noStats": {"coin": "#36001", "volumeNotional24h": "35960.81",
                "volumeContracts24h": "267798.00", "openInterestContracts": "32860.00"}
        }]});
        let row = &parse_hydromancer_outcomes(&value)[0];
        assert_eq!(row.yes_stats.volume_notional_24h, 231837.19);
        assert_eq!(row.yes_stats.volume_contracts_24h, 267798.0);
        assert_eq!(row.yes_stats.open_interest_contracts, 61411.0);
        assert_eq!(row.no_stats.volume_notional_24h, 35960.81);
        assert_eq!(row.no_stats.open_interest_contracts, 32860.0);
    }

    #[test]
    fn sums_both_sides_and_keeps_yes_last_price() {
        let value = json!({"outcomes": [
            {"outcomeId": 1718, "deployerVenue": null,
             "yesStats": {"coin": "#17180", "trades": 3, "uniqueTraders": 2, "volumeNotional": "91.52073", "lastPrice": "0.48993", "lastTrade": 1788000000000i64},
             "noStats": {"coin": "#17181", "trades": 4, "uniqueTraders": 1, "volumeNotional": "119.14778", "lastPrice": "0.51", "lastTrade": 1788000005000i64}},
            {"outcomeId": 1726, "deployerVenue": "out",
             "yesStats": {"coin": "#17260", "trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "lastPrice": "0", "lastTrade": 0},
             "noStats": {"coin": "#17261", "trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "lastPrice": "0", "lastTrade": 0}}
        ], "questions": []});
        let stats = parse_registered_outcome_stats(&value);
        let traded = stats[&1718];
        assert_eq!(traded.trades, 7);
        assert_eq!(traded.unique_traders, 3);
        assert!((traded.volume_notional - 210.66851).abs() < 1e-9);
        assert_eq!(traded.yes_last_price, Some(0.48993));
        assert_eq!(traded.last_trade_ms, Some(1788000005000));
        assert_eq!(stats[&1726], OutcomeTradeStats::default());
    }

    #[test]
    fn tolerates_a_missing_outcomes_list() {
        assert!(parse_registered_outcome_stats(&json!({"error": "x"})).is_empty());
    }

    /// Live `registeredOutcomesById` row (outcome 7186), api.hydromancer.xyz,
    /// 2026-10-21; stats trimmed.
    #[test]
    fn by_id_rows_carry_the_template_and_registration_position() {
        let value = json!({"outcomes": [{
            "outcomeId": 7186,
            "registeredAt": {"time": 1790814795921i64, "blockNumber": 1167199569u64, "txIndex": 0},
            "kind": "price",
            "name": "template:priceTouch",
            "description": "perp:HYPE|priceDescription:HYPE-USDC perp mark|seconds:3|target:75|time:20261101-0000",
            "templateId": "priceTouch",
            "deployerVenue": "out",
            "deployerAddress": "0xf1923927d7d2847191fb7ef8b1a16028aa5ae754",
            "yesAssetId": "#71860",
            "noAssetId": "#71861"
        }], "questions": [], "hasMore": false});
        let row = &parse_hydromancer_outcomes(&value)[0];
        assert_eq!(row.template_id.as_deref(), Some("priceTouch"));
        assert_eq!(
            row.registered_at,
            Some(ChainPosition {
                time_ms: 1790814795921,
                block_number: 1167199569,
                tx_index: Some(0),
            })
        );
        assert!(!row.settled);
        assert_eq!(row.settled_at, None);
    }

    /// Live `settledOutcomesById{question_ids:[580]}`, mainnet 2026-11-13,
    /// trimmed: the question row has only `time`; members carry both positions.
    #[test]
    fn first_named_member_carries_the_question_positions() {
        let at = |time: i64, block: u64, tx: u64| json!({"time": time, "blockNumber": block, "txIndex": tx});
        let member = |id: u64| {
            json!({"outcomeId": id, "settleFraction": "0",
            "registeredAt": at(1793606407413, 1206163301, 0),
            "settledAt": at(1793911407112, 1210464263, 1)})
        };
        let value = json!({
            "outcomes": [member(23298), member(23297), member(23296), member(23295)],
            "questions": [{"questionId": 580, "fallbackOutcome": 23295,
                "namedOutcomes": [23296, 23297, 23298], "time": 1793911407112i64}]
        });
        let row = first_named_member(&value, 580).unwrap();
        assert_eq!(row.outcome_id, 23296);
        assert_eq!(row.settled_at.unwrap().tx_index, Some(1));
        assert_eq!(row.registered_at.unwrap().block_number, 1206163301);
        assert!(first_named_member(&value, 581).is_none());
    }

    /// Shaped like the live `settledOutcomesById` row for outcome 34249
    /// (2026-11-13). Live `txIndex` is 0; 2 here pins a non-zero index.
    #[test]
    fn settled_rows_carry_the_settle_position() {
        let value = json!({"outcomes": [{
            "outcomeId": 34249,
            "settleFraction": "1",
            "registeredAt": {"time": 1794547803540i64, "blockNumber": 1219403536u64, "txIndex": 0},
            "settledAt": {"time": 1794548702004i64, "blockNumber": 1219416106u64, "txIndex": 2}
        }]});
        let row = &parse_hydromancer_outcomes(&value)[0];
        assert!(row.settled);
        assert_eq!(
            row.settled_at,
            Some(ChainPosition {
                time_ms: 1794548702004,
                block_number: 1219416106,
                tx_index: Some(2),
            })
        );
    }

    #[test]
    fn a_row_without_a_complete_registration_has_none() {
        let value = json!({"outcomes": [
            {"outcomeId": 1},
            {"outcomeId": 2, "registeredAt": {"time": 1790814795921i64}}
        ]});
        let rows = parse_hydromancer_outcomes(&value);
        assert_eq!(rows[0].registered_at, None);
        assert_eq!(rows[1].registered_at, None);
    }
}

#[cfg(test)]
mod analytics_info_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_venue_overview_and_ignores_extra_fields() {
        let value = json!({"venues": [{
            "venueName": "out",
            "deployer": "0x0c46eb73fae2816f219fcf11f50d6d3c59b5819e",
            "activatedAt": 1787992549143_i64,
            "deactivatedAt": null,
            "isActive": true,
            "subDeployers": [{"user": "0xabc", "variants": ["settleOutcome"]}]
        }, {
            "venueName": "old",
            "deployer": "0xdead",
            "activatedAt": null,
            "deactivatedAt": 1,
            "isActive": false,
            "subDeployers": []
        }]});
        let venues = parse_outcome_venues_overview(&value);
        assert_eq!(venues.len(), 2);
        assert_eq!(venues[0].venue_name, "out");
        assert_eq!(
            venues[0].deployer,
            "0x0c46eb73fae2816f219fcf11f50d6d3c59b5819e"
        );
        assert!(venues[0].is_active);
        assert_eq!(venues[0].activated_at, Some(1787992549143));
        assert!(!venues[1].is_active);
        assert_eq!(venues[1].activated_at, None);
    }

    #[test]
    fn venue_overview_payload() {
        assert_eq!(
            outcome_venues_overview_payload(),
            json!({"type": "outcomeVenuesOverview", "limit": 100})
        );
    }

    fn side_stats(volume: &str, first: i64, last: i64, extra: bool) -> Value {
        let mut stats = json!({
            "trades": 3,
            "uniqueTraders": 2,
            "volumeNotional": volume,
            "firstTrade": first,
            "lastTrade": last,
            "lastPrice": "0.5",
        });
        if extra {
            stats["settlementClosedPnl"] = json!("1.25");
        }
        stats
    }

    #[test]
    fn parses_registered_outcome_string_volume_and_zero_timestamps() {
        let value = json!({"outcomes": [{
            "outcomeId": 1718,
            "name": "Traded",
            "description": "desc",
            "deployerVenue": "out",
            "deployerAddress": "0xabc",
            "deployerFeeScale": "10",
            "yesAssetId": "#17180",
            "noAssetId": "#17181",
            "yesStats": side_stats("166.81", 1788000000000, 1788000005000, false),
            "noStats": side_stats("10.19", 0, 0, false),
            "kind": "canonical",
        }, {
            "outcomeId": 1726,
            "name": "Idle",
            "description": "",
            "deployerVenue": null,
            "deployerAddress": null,
            "yesAssetId": "#17260",
            "noAssetId": "#17261",
            "yesStats": {
                "trades": 0,
                "uniqueTraders": 0,
                "volumeNotional": "0",
                "firstTrade": 0,
                "lastTrade": 0
            },
            "noStats": {
                "trades": 0,
                "uniqueTraders": 0,
                "volumeNotional": "0",
                "firstTrade": 0,
                "lastTrade": 0
            },
        }], "questions": []});
        let rows = parse_hydromancer_outcomes(&value);
        assert_eq!(rows.len(), 2);
        let traded = &rows[0];
        assert_eq!(traded.outcome_id, 1718);
        assert_eq!(traded.deployer_venue.as_deref(), Some("out"));
        assert_eq!(traded.yes_stats.trades, 3);
        assert!((traded.yes_stats.volume_notional - 166.81).abs() < 1e-9);
        assert_eq!(traded.yes_stats.first_trade_ms, Some(1788000000000));
        assert_eq!(traded.no_stats.first_trade_ms, None);
        assert_eq!(traded.no_stats.last_trade_ms, None);
        assert!(!traded.settled);
        assert!((outcome_volume_notional(traded) - 177.0).abs() < 1e-9);
        let idle = &rows[1];
        assert_eq!(idle.deployer_venue, None);
        assert_eq!(idle.yes_stats, OutcomeSideStats::default());
        assert!(!idle.settled);
    }

    #[test]
    fn parses_settled_outcome_stats_and_marks_settled() {
        let value = json!({"outcomes": [{
            "outcomeId": 9,
            "name": "Settled",
            "description": "done",
            "yesAssetId": "#90",
            "noAssetId": "#91",
            "settleFraction": "1",
            "settleDetails": "73336",
            "yesStats": side_stats("50.5", 10, 20, true),
            "noStats": side_stats("1.5", 11, 21, true),
        }], "questions": []});
        let rows = parse_hydromancer_outcomes(&value);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].settled);
        assert!((outcome_volume_notional(&rows[0]) - 52.0).abs() < 1e-9);
        assert_eq!(rows[0].yes_stats.last_trade_ms, Some(20));
    }

    #[test]
    fn parses_settled_by_id_batch() {
        let value = json!({"outcomes": [
            {
                "outcomeId": 2,
                "name": "B",
                "yesAssetId": "#20",
                "noAssetId": "#21",
                "settleFraction": "0",
                "yesStats": {"trades": 1, "uniqueTraders": 1, "volumeNotional": "2", "firstTrade": 1, "lastTrade": 1},
                "noStats": {"trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "firstTrade": 0, "lastTrade": 0}
            },
            {
                "outcomeId": 1,
                "name": "A",
                "yesAssetId": "#10",
                "noAssetId": "#11",
                "settleFraction": "1",
                "yesStats": {"trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "firstTrade": 0, "lastTrade": 0},
                "noStats": {"trades": 4, "uniqueTraders": 2, "volumeNotional": "8.25", "firstTrade": 5, "lastTrade": 6}
            }
        ], "questions": []});
        let rows = parse_hydromancer_outcomes(&value);
        assert_eq!(
            rows.iter().map(|r| r.outcome_id).collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert!(rows.iter().all(|r| r.settled));
        assert_eq!(rows[1].no_stats.unique_traders, 2);
        assert!((rows[1].no_stats.volume_notional - 8.25).abs() < 1e-12);
        assert_eq!(
            outcomes_by_id_payload("settledOutcomesById", &[2, 1]),
            json!({"type": "settledOutcomesById", "outcome_ids": [2, 1]})
        );
    }

    #[test]
    fn list_payload_omits_venue_unless_set() {
        assert_eq!(
            outcomes_list_payload("registeredOutcomes", None, 100),
            json!({"type": "registeredOutcomes", "limit": 100, "kind": "all"})
        );
        assert_eq!(
            outcomes_list_payload("settledOutcomes", Some("out"), 100),
            json!({"type": "settledOutcomes", "limit": 100, "kind": "all", "venue": "out"})
        );
    }

    #[test]
    fn candle_parses_quote_volume_string_and_null() {
        let value = json!([
            {
                "s": "#28510",
                "i": "1d",
                "t": 1700000000000_i64,
                "T": 1700086399999_i64,
                "o": "0.5",
                "h": "0.6",
                "l": "0.4",
                "c": "0.55",
                "v": "10.5",
                "q": "5.25",
                "n": 12,
                "x": true
            },
            {
                "s": "#28510",
                "i": "1d",
                "t": 1700086400000_i64,
                "T": 1700172799999_i64,
                "o": "0.55",
                "h": "0.7",
                "l": "0.5",
                "c": "0.6",
                "v": "3",
                "q": null,
                "n": 2,
                "x": false
            }
        ]);
        let candles = parse_candles(&value);
        assert_eq!(candles.len(), 2);
        assert_eq!(candles[0].coin, "#28510");
        assert_eq!(candles[0].open_ms, 1700000000000);
        assert_eq!(candles[0].quote_volume, Some(5.25));
        assert_eq!(candles[0].base_volume, 10.5);
        assert_eq!(candles[0].trades, 12);
        assert!(candles[0].closed);
        assert_eq!(candles[1].quote_volume, None);
        assert_eq!(candles[1].base_volume, 3.0);
        assert!(!candles[1].closed);
        assert_eq!(
            candle_snapshot_payload("#28510", "1d", 1, 2),
            json!({
                "type": "candleSnapshot",
                "req": {
                    "coin": "#28510",
                    "interval": "1d",
                    "startTime": 1,
                    "endTime": 2
                }
            })
        );
    }
}

#[cfg(test)]
mod hip4_event_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn question_settle_carries_child_settles_and_winner() {
        let raw = json!({
            "entity": "question", "action": "settle", "venue": "out",
            "time": 1787992549143_i64, "blockNumber": 654090213, "txIndex": 4,
            "questionId": 450, "settleWinningOutcomeId": 12704, "namedOutcomes": [],
            "childSettles": [
                {"outcomeId": 12703, "settleFraction": "0.0", "details": "Forest"},
                {"outcomeId": 12704, "settleFraction": "1.0", "details": "Arsenal"},
                {"outcomeId": 12705, "settleFraction": "0.0"},
                {"outcomeId": 12702, "settleFraction": "0.0", "details": null}
            ]
        });
        let event = Hip4MarketEvent::from_value(raw.clone()).unwrap();
        assert_eq!(event.entity_id(), Some(450));
        assert_eq!(event.settle_winning_outcome_id, Some(12704));
        assert_eq!(event.child_settle_ids(), vec![12703, 12704, 12705, 12702]);
        assert_eq!(
            event.child_settles[1].settle_fraction.as_deref(),
            Some("1.0")
        );
        assert_eq!(event.child_settles[0].details, Some(json!("Forest")));
        assert_eq!(event.raw, raw);
    }

    /// Frames recorded live on mainnet (all venues) through a top-of-hour rollover.
    #[test]
    fn recorded_mainnet_frames_parse() {
        let frames: Vec<Value> = serde_json::from_str(include_str!(
            "../tests/fixtures/hip4_market_events_2026-11-19.json"
        ))
        .unwrap();
        assert!(!frames.is_empty());
        for frame in frames {
            let ServerMessage::Hip4MarketEvents(frame) = serde_json::from_value(frame).unwrap()
            else {
                panic!("not a hip4MarketEvents frame");
            };
            assert!(frame.seq.is_some() && frame.cursor.is_some());
            for raw in frame.events {
                let event = Hip4MarketEvent::from_value(raw).unwrap();
                assert!(event.entity_id().is_some(), "{:?}", event.raw);
                assert!(event.venue.is_some(), "{:?}", event.raw);
            }
        }
    }

    #[test]
    fn an_unknown_entity_parses_as_other_and_has_no_id() {
        let event = Hip4MarketEvent::from_value(json!({
            "entity": "template", "action": "registerTemplate",
            "time": 1, "blockNumber": 2, "txIndex": 0
        }))
        .unwrap();
        assert_eq!(event.entity, Hip4Entity::Other);
        assert_eq!(event.entity_id(), None);
        assert!(!event.is_venue("out"));
    }

    #[test]
    fn entity_wire_form_is_pinned() {
        for (wire, entity) in [
            ("outcome", Hip4Entity::Outcome),
            ("question", Hip4Entity::Question),
        ] {
            assert_eq!(
                serde_json::from_value::<Hip4Entity>(json!(wire)).unwrap(),
                entity
            );
            assert_eq!(entity.as_str(), wire);
        }
    }

    #[test]
    fn register_without_settle_fields_still_parses() {
        let event = Hip4MarketEvent::from_value(json!({
            "entity": "question", "action": "register",
            "time": 1, "blockNumber": 2, "txIndex": 0, "questionId": 483,
            "namedOutcomes": [{"namedIndex": 0, "outcomeId": 14198, "name": "A"}]
        }))
        .unwrap();
        assert!(event.child_settles.is_empty());
        assert_eq!(event.settle_winning_outcome_id, None);
        assert_eq!(event.named_outcomes[0].outcome_id, 14198);
    }
}
