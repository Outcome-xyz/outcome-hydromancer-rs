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
mod tests;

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
#[cfg(any(feature = "client", test))]
pub(crate) const VENUES_OVERVIEW_LIMIT: usize = 100;

#[cfg(any(feature = "client", test))]
pub(crate) fn outcome_venues_overview_payload() -> Value {
    serde_json::json!({ "type": "outcomeVenuesOverview", "limit": VENUES_OVERVIEW_LIMIT })
}

#[cfg(any(feature = "client", test))]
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

#[cfg(any(feature = "client", test))]
pub(crate) fn outcomes_by_id_payload(type_name: &str, ids: &[u64]) -> Value {
    serde_json::json!({
        "type": type_name,
        "outcome_ids": ids,
    })
}

#[cfg(feature = "client")]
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

#[cfg(any(feature = "client", test))]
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
mod registered_outcome_tests;

#[cfg(test)]
mod analytics_info_tests;

#[cfg(test)]
mod hip4_event_tests;
