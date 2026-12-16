//! WebSocket wire messages: the session control frames every channel
//! shares, and the `perpPrices`, `l2Book` and `bbo` frames. HIP-4 market events are
//! in [`crate::events`]; order books in [`crate::books`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::books::{Bbo, L2Book};
use crate::events::Hip4MarketEventsFrame;
use crate::prices::PerpPriceRow;

// Upper bound for coin-list subscriptions. Individual plans can allow fewer.
const MAX_SUBSCRIPTION_COINS: usize = 200;

/// Coins per subscribe/unsubscribe request, per the perpPrices docs.
pub const PERP_PRICES_MAX_COINS: usize = MAX_SUBSCRIPTION_COINS;

/// Reasons a coin set is rejected before it reaches the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CoinSetError {
    /// No coins given.
    Empty,
    /// Too many coins in one subscription. Carries the count.
    TooMany(usize),
    /// A coin name is blank.
    BlankCoin,
}

impl std::fmt::Display for CoinSetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "a subscription needs at least one coin"),
            Self::TooMany(n) => write!(
                f,
                "a subscription accepts at most {MAX_SUBSCRIPTION_COINS} coins per request, got {n}"
            ),
            Self::BlankCoin => write!(f, "a coin name must not be blank"),
        }
    }
}

impl std::error::Error for CoinSetError {}

pub(crate) fn validate_coins(coins: &[String]) -> Result<(), CoinSetError> {
    if coins.is_empty() {
        return Err(CoinSetError::Empty);
    }
    if coins.len() > MAX_SUBSCRIPTION_COINS {
        return Err(CoinSetError::TooMany(coins.len()));
    }
    if coins.iter().any(|c| c.trim().is_empty()) {
        return Err(CoinSetError::BlankCoin);
    }
    Ok(())
}

#[cfg(feature = "ws")]
/// A perpPrices subscribe request. HIP-3 coins carry the dex prefix
/// (`xyz:GOLD`). `cursor` asks for replay from that position (≤30s cache).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PerpPricesSubscribe {
    /// Coins to subscribe to.
    pub(crate) coins: Vec<String>,
    /// Replay from this cursor.
    pub(crate) cursor: Option<String>,
    /// Echoed back in the ack.
    pub(crate) request_id: Option<String>,
}

#[cfg(feature = "ws")]
impl PerpPricesSubscribe {
    /// Subscribe to `coins`.
    ///
    /// # Errors
    ///
    /// [`CoinSetError`] when `coins` is empty, too long or holds a blank name.
    pub(crate) fn new<I, S>(coins: I) -> Result<Self, CoinSetError>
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

    #[cfg(test)]
    #[must_use]
    /// Replay from `cursor` (the server caches about 30 s).
    pub(crate) fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    #[must_use]
    /// Tag the request so its ack can be matched.
    pub(crate) fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    #[must_use]
    /// The JSON message to send.
    pub(crate) fn payload(&self) -> Value {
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

#[cfg(feature = "ws")]
/// A perpPrices unsubscribe. `coins: None` drops the whole subscription;
/// otherwise the named coins are subtracted and the rest keep streaming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PerpPricesUnsubscribe {
    /// Coins to drop; `None` drops the whole subscription.
    pub(crate) coins: Option<Vec<String>>,
    /// Echoed back in the ack.
    pub(crate) request_id: Option<String>,
}

#[cfg(feature = "ws")]
impl PerpPricesUnsubscribe {
    #[must_use]
    #[cfg(test)]
    /// Drop the whole subscription.
    pub(crate) fn all() -> Self {
        Self {
            coins: None,
            request_id: None,
        }
    }

    /// Drop `coins`; the rest keep streaming.
    ///
    /// # Errors
    ///
    /// [`CoinSetError`] when `coins` is empty, too long or holds a blank name.
    pub(crate) fn coins<I, S>(coins: I) -> Result<Self, CoinSetError>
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

    #[must_use]
    /// Tag the request so its ack can be matched.
    pub(crate) fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    #[must_use]
    /// The JSON message to send.
    pub(crate) fn payload(&self) -> Value {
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

/// Reply to a server `ping`, for callers that run their own channel. The
/// overview documents `{"type":"pong"}`; the perpPrices example sends
/// `{"method":"pong"}`. Both keys are sent so either parser accepts it.
#[must_use]
pub fn pong_payload() -> Value {
    serde_json::json!({ "type": "pong", "method": "pong" })
}

/// The block-level body of a perpPrices frame.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerpPricesBlock {
    /// Block height.
    pub height: u64,
    /// Block time, unix ms.
    pub timestamp: i64,
    #[serde(default)]
    /// Accepted rounds in this block for subscribed coins.
    pub prices: Vec<PerpPriceRow>,
}

/// One live perpPrices frame: one per block, `prices` empty unless the block
/// carried an accepted round for a subscribed coin. `seq` is gap-free per
/// connection; `cursor` is `block:timestamp` and opaque to clients.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerpPricesFrame {
    /// Per-connection sequence number, gap-free.
    pub seq: u64,
    /// Cursor to resume from after this frame.
    pub cursor: String,
    /// The block.
    pub data: PerpPricesBlock,
}

impl PerpPricesFrame {
    #[must_use]
    /// Block height.
    pub fn height(&self) -> u64 {
        self.data.height
    }

    #[must_use]
    /// Block time, unix ms.
    pub fn timestamp(&self) -> i64 {
        self.data.timestamp
    }

    #[must_use]
    /// Accepted rounds in this block.
    pub fn prices(&self) -> &[PerpPriceRow] {
        &self.data.prices
    }

    #[must_use]
    /// Whether the block carried no rounds.
    pub fn is_empty(&self) -> bool {
        self.data.prices.is_empty()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
/// Greeting on a new session.
pub struct Connected {
    /// Server-assigned client id.
    pub client_id: String,
    /// Session id; pass it back to resume.
    pub session_id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
/// Greeting when a session was resumed.
pub struct Reconnected {
    /// Server-assigned client id.
    pub client_id: String,
    /// The resumed session id.
    pub session_id: String,
    #[serde(default)]
    /// Channels the server restored.
    pub channels: Vec<String>,
    #[serde(default)]
    /// Subscriptions the server restored.
    pub subscriptions: Vec<String>,
    #[serde(default)]
    /// Last sequence number sent on the old connection.
    pub last_seq: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
/// A non-fatal problem with part of a subscription request.
pub struct SubscriptionWarning {
    /// Machine-readable warning code.
    pub code: String,
    #[serde(default)]
    /// Human-readable message.
    pub message: String,
    #[serde(default)]
    /// Coins the warning applies to.
    pub coins: Vec<String>,
}

/// Subscribe/unsubscribe acknowledgement. The ack is the boundary: every
/// frame after it reflects the new coin set.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionUpdate {
    #[serde(default)]
    /// The request's `requestId`, if it had one.
    pub request_id: Option<String>,
    #[serde(default)]
    /// `subscribe` or `unsubscribe`.
    pub operation: Option<String>,
    #[serde(default)]
    /// The subscription as the server applied it.
    pub subscription: Option<Value>,
    #[serde(default)]
    /// Coins now subscribed.
    pub subscribed: Vec<String>,
    #[serde(default)]
    /// Coins now unsubscribed.
    pub unsubscribed: Vec<String>,
    #[serde(default)]
    /// Items the server could not apply.
    pub failed: Vec<Value>,
    #[serde(default)]
    /// Non-fatal problems with the request.
    pub warnings: Vec<SubscriptionWarning>,
}

impl SubscriptionUpdate {
    /// Coins the server echoed for this request, if it echoed a coin list.
    #[must_use]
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
/// An `error` message from the server. The connection stays open.
pub struct ServerError {
    #[serde(default)]
    /// Human-readable message.
    pub message: String,
    #[serde(default)]
    /// Machine-readable error code.
    pub code: Option<String>,
    #[serde(default)]
    /// The failing request's `requestId`, if it had one.
    pub request_id: Option<String>,
    #[serde(default)]
    /// The failing operation.
    pub operation: Option<String>,
    #[serde(default)]
    /// The failing subscription.
    pub subscription: Option<Value>,
    #[serde(default)]
    /// Further detail.
    pub details: Option<Value>,
}

/// One replay chunk. `data` items stay raw here because the shape is
/// channel-specific; for perpPrices they are [`PerpPricesBlock`]s and the
/// `ws` module parses them.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Replay {
    #[serde(default)]
    /// Channel the replay belongs to.
    pub channel: String,
    #[serde(default)]
    /// Cursor to resume from after this chunk.
    pub cursor: Option<String>,
    #[serde(default)]
    /// Items in this chunk.
    pub count: u64,
    #[serde(default = "one")]
    /// Chunk number, from 1.
    pub chunk: u64,
    #[serde(default = "one")]
    /// Chunks in this replay.
    pub total_chunks: u64,
    #[serde(default)]
    /// The replay cannot cover the whole disconnect. Set on the first chunk,
    /// and on the last one when the replay stopped early: check every chunk.
    pub has_gap: bool,
    #[serde(default)]
    /// More replay follows.
    pub has_more: bool,
    #[serde(default)]
    /// Replayed items, channel-specific.
    pub data: Vec<Value>,
}

fn one() -> u64 {
    1
}

/// One `l2Book` frame: the books that changed since the previous frame, each
/// complete to the subscribed depth. The first frame after subscribing holds
/// every subscribed coin and may arrive before the acknowledgement.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct L2BookFrame {
    /// Per-connection sequence number, gap-free.
    pub seq: u64,
    /// `block:timestamp` on the first frame after subscribing; `0` after it.
    #[serde(default)]
    pub cursor: Option<String>,
    /// The books, one per coin. Sent as an array, or as one object.
    #[serde(deserialize_with = "crate::de::one_or_many")]
    pub data: Vec<L2Book>,
}

/// A `bbo` frame.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct BboFrame {
    /// Per-connection sequence number, gap-free.
    pub seq: u64,
    /// `block:timestamp` of this update. Unlike `l2Book`, every frame
    /// carries one (mainnet 2026-12-09; the docs show `"0"`).
    #[serde(default)]
    pub cursor: Option<String>,
    /// The tops of book, one per coin. A per-coin subscription sends one
    /// object; an array is accepted too.
    #[serde(deserialize_with = "crate::de::one_or_many")]
    pub data: Vec<Bbo>,
}

/// Every message the server can send on a perpPrices connection. Unknown
/// types decode to `Unknown` and unknown fields are ignored, as the docs
/// require of clients.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(tag = "type")]
#[non_exhaustive]
pub enum ServerMessage {
    #[serde(rename = "connected")]
    /// Greeting on a new session.
    Connected(Connected),
    #[serde(rename = "reconnected")]
    /// Greeting on a resumed session.
    Reconnected(Reconnected),
    #[serde(rename = "subscriptionUpdate")]
    /// Subscribe/unsubscribe ack.
    SubscriptionUpdate(SubscriptionUpdate),
    #[serde(rename = "ping")]
    /// Server heartbeat; the `ws` supervisors answer it.
    Ping,
    #[serde(rename = "pong")]
    /// Reply to a client heartbeat.
    Pong,
    #[serde(rename = "error")]
    /// Server-reported error.
    Error(ServerError),
    #[serde(rename = "replay")]
    /// Replay after a resume.
    Replay(Replay),
    #[serde(rename = "perpPrices")]
    /// Live `perpPrices` block.
    PerpPrices(PerpPricesFrame),
    #[serde(rename = "hip4MarketEvents")]
    /// Live `hip4MarketEvents` batch.
    Hip4MarketEvents(Hip4MarketEventsFrame),
    #[serde(rename = "l2Book")]
    /// Live `l2Book` order books.
    L2Book(L2BookFrame),
    #[serde(rename = "bbo")]
    /// Best bid and ask of one coin.
    Bbo(BboFrame),
    #[serde(other)]
    /// Any message type this crate does not know.
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[cfg(feature = "ws")]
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

    #[cfg(feature = "ws")]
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

    #[cfg(feature = "ws")]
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
