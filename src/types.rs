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
}

impl PerpPriceHistoryRequest {
    pub fn new(coin: impl Into<String>, start_time: i64) -> Self {
        Self {
            coin: coin.into(),
            dex: None,
            start_time,
            end_time: None,
            limit: None,
        }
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
        payload
    }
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

#[cfg(test)]
mod registered_outcome_tests {
    use super::*;
    use serde_json::json;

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
}
