//! L4 snapshot requests, and L2 book and best bid/offer messages.
//!
//! The `l2Book` channel carries the top levels of each
//! coin's book, bids and asks. Every frame carries whole books, not diffs,
//! so the latest frame for a coin is its current book. The `bbo` channel
//! carries only the best bid and ask, and only when either changes.
//!
//! The crate has no supervisor for these channels: a reconnect needs no
//! replay, since the next frame is complete. Run them over a `ws::Connector` with
//! [`network::ws_connect_url`](crate::network::ws_connect_url), send
//! [`L2BookSubscription::subscribe`] or [`BboSubscription::subscribe`], decode incoming text as
//! [`ServerMessage`](crate::messages::ServerMessage) and answer pings with
//! [`pong_payload`](crate::messages::pong_payload).
//!
//! With either HTTP feature, fetch and decode independent binary L4 snapshots
//! with `l4_book` and `L4Snapshot::decode`. The `ws` feature streams ordered L4
//! diffs over `ws::L4Session`.

mod l4;

#[cfg(any(feature = "client", feature = "blocking"))]
pub(crate) use l4::snapshot_payload;
pub use l4::{L4BookRequest, L4ScopeError};
#[cfg(any(feature = "client", feature = "blocking"))]
pub use l4::{L4Market, L4Order, L4Snapshot, L4SnapshotError, L4SnapshotLimits};
#[cfg(feature = "ws")]
pub(crate) use l4::{valid_decimal, valid_user};

use serde::Deserialize;
use serde_json::{Value, json};

use crate::messages::CoinSetError;

/// The `l2Book` channel name.
pub const L2_BOOK: &str = "l2Book";

/// How many levels per side a subscription delivers. Hydromancer accepts
/// only these depths and rejects any other with an `error` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BookDepth {
    /// The best bid and ask.
    One,
    /// Ten levels per side.
    Ten,
    /// Twenty levels per side.
    Twenty,
    /// Fifty levels per side.
    Fifty,
}

impl BookDepth {
    /// Levels per side, as sent in `nLevels`.
    #[must_use]
    pub const fn levels(self) -> u8 {
        match self {
            Self::One => 1,
            Self::Ten => 10,
            Self::Twenty => 20,
            Self::Fifty => 50,
        }
    }

    /// The depth with `levels` per side, if Hydromancer accepts it.
    #[must_use]
    pub const fn from_levels(levels: u8) -> Option<Self> {
        match levels {
            1 => Some(Self::One),
            10 => Some(Self::Ten),
            20 => Some(Self::Twenty),
            50 => Some(Self::Fifty),
            _ => None,
        }
    }
}

/// An `l2Book` subscription: a set of coins at one depth. It builds both the
/// subscribe and the matching unsubscribe, because Hydromancer matches an
/// unsubscribe on its depth too: one without `nLevels` is read as depth 20
/// and removes nothing from a subscription at another depth (mainnet
/// 2026-12-06).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct L2BookSubscription {
    coins: Vec<String>,
    depth: BookDepth,
}

impl L2BookSubscription {
    /// Books of `coins` at `depth`. HIP-3 coins carry their dex prefix
    /// (`xyz:GOLD`). How many coins one connection may follow depends on the
    /// Hydromancer plan, so it is not checked here.
    ///
    /// # Errors
    ///
    /// [`CoinSetError`] when `coins` is empty or holds a blank name.
    pub fn new<I, S>(coins: I, depth: BookDepth) -> Result<Self, CoinSetError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let coins: Vec<String> = coins.into_iter().map(Into::into).collect();
        if coins.is_empty() {
            return Err(CoinSetError::Empty);
        }
        if coins.iter().any(|coin| coin.trim().is_empty()) {
            return Err(CoinSetError::BlankCoin);
        }
        Ok(Self { coins, depth })
    }

    /// The coins.
    #[must_use]
    pub fn coins(&self) -> &[String] {
        &self.coins
    }

    /// The depth.
    #[must_use]
    pub fn depth(&self) -> BookDepth {
        self.depth
    }

    /// The subscribe message. Hydromancer echoes `request_id` in its
    /// acknowledgement or error. It rejects a whole request when any coin in
    /// it is invalid, so subscribing coin by coin keeps one bad name from
    /// failing the others.
    #[must_use]
    pub fn subscribe(&self, request_id: Option<&str>) -> Value {
        self.message("subscribe", request_id)
    }

    /// The unsubscribe message for this subscription, depth included.
    #[must_use]
    pub fn unsubscribe(&self, request_id: Option<&str>) -> Value {
        self.message("unsubscribe", request_id)
    }

    fn message(&self, method: &str, request_id: Option<&str>) -> Value {
        let mut message = json!({
            "method": method,
            "subscription": {
                "type": L2_BOOK,
                "coins": self.coins,
                "nLevels": self.depth.levels(),
            },
        });
        if let Some(request_id) = request_id {
            message["requestId"] = Value::from(request_id);
        }
        message
    }
}

/// One coin's book in an `l2Book` frame.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "WireBook")]
pub struct L2Book {
    /// Coin; HIP-3 coins carry the dex prefix.
    pub coin: String,
    /// Book time, unix ms.
    pub time: i64,
    /// Bid levels, best (highest price) first.
    pub bids: Vec<BookLevel>,
    /// Ask levels, best (lowest price) first.
    pub asks: Vec<BookLevel>,
    /// Block height; on the first frame after subscribing only.
    pub height: Option<u64>,
    /// Hydromancer's per-book sequence number; on the first frame only.
    pub seq: Option<u64>,
    /// Fields not typed above, such as `epoch`, kept verbatim.
    pub extra: serde_json::Map<String, Value>,
}

/// One price level.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BookLevel {
    /// Price.
    pub px: String,
    /// Total size at this price.
    pub sz: String,
    /// Resting orders at this price.
    pub n: u32,
}

#[derive(Deserialize)]
struct WireBook {
    coin: String,
    time: i64,
    levels: (Vec<BookLevel>, Vec<BookLevel>),
    #[serde(default)]
    height: Option<u64>,
    #[serde(default)]
    seq: Option<u64>,
    #[serde(flatten)]
    extra: serde_json::Map<String, Value>,
}

impl From<WireBook> for L2Book {
    fn from(wire: WireBook) -> Self {
        let (bids, asks) = wire.levels;
        Self {
            coin: wire.coin,
            time: wire.time,
            bids,
            asks,
            height: wire.height,
            seq: wire.seq,
            extra: wire.extra,
        }
    }
}

/// The `bbo` channel name.
pub const BBO: &str = "bbo";

/// A market type the all-coins `bbo` subscription can filter on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MarketType {
    /// Perpetuals, HIP-3 included.
    Perp,
    /// Spot pairs.
    Spot,
    /// HIP-4 outcome sides.
    Outcome,
}

impl MarketType {
    /// The name sent in `marketTypes`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
            Self::Outcome => "outcome",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BboScope {
    Coin(String),
    MarketTypes(Vec<MarketType>),
    EveryMarketType,
}

/// A `bbo` subscription: one coin, or every coin of some market types.
///
/// The per-coin form takes a single `coin`; a `coins` list is read as the
/// all-coins form. The all-coins form needs the `bboAll` add-on on the API
/// key, and without it Hydromancer answers with an `error` (mainnet
/// 2026-12-09). Hydromancer removes only an exact match, so build the
/// unsubscribe from the same value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BboSubscription {
    scope: BboScope,
}

impl BboSubscription {
    /// The top of `coin`'s book. HIP-3 coins carry their dex prefix
    /// (`xyz:GOLD`), outcome sides their `#` name (`#28510`).
    ///
    /// # Errors
    ///
    /// [`CoinSetError::BlankCoin`] when `coin` is blank.
    pub fn coin(coin: impl Into<String>) -> Result<Self, CoinSetError> {
        let coin = coin.into();
        if coin.trim().is_empty() {
            return Err(CoinSetError::BlankCoin);
        }
        Ok(Self {
            scope: BboScope::Coin(coin),
        })
    }

    /// Every coin of `market_types`. Needs the `bboAll` add-on.
    ///
    /// # Errors
    ///
    /// [`CoinSetError::Empty`] when `market_types` is empty: Hydromancer
    /// would read an omitted filter as perps only.
    pub fn market_types<I>(market_types: I) -> Result<Self, CoinSetError>
    where
        I: IntoIterator<Item = MarketType>,
    {
        let mut types: Vec<MarketType> = Vec::new();
        for market_type in market_types {
            if !types.contains(&market_type) {
                types.push(market_type);
            }
        }
        if types.is_empty() {
            return Err(CoinSetError::Empty);
        }
        Ok(Self {
            scope: BboScope::MarketTypes(types),
        })
    }

    /// Every coin of every market type Hydromancer tracks, future types
    /// included (`marketTypes: ["*"]`). Needs the `bboAll` add-on.
    #[must_use]
    pub fn every_market_type() -> Self {
        Self {
            scope: BboScope::EveryMarketType,
        }
    }

    /// The coin, for a per-coin subscription.
    #[must_use]
    pub fn coin_name(&self) -> Option<&str> {
        match &self.scope {
            BboScope::Coin(coin) => Some(coin),
            BboScope::MarketTypes(_) | BboScope::EveryMarketType => None,
        }
    }

    /// The subscribe message. Hydromancer echoes `request_id` in its
    /// acknowledgement or error.
    #[must_use]
    pub fn subscribe(&self, request_id: Option<&str>) -> Value {
        self.message("subscribe", request_id)
    }

    /// The unsubscribe message for this subscription.
    #[must_use]
    pub fn unsubscribe(&self, request_id: Option<&str>) -> Value {
        self.message("unsubscribe", request_id)
    }

    fn message(&self, method: &str, request_id: Option<&str>) -> Value {
        let subscription = match &self.scope {
            BboScope::Coin(coin) => json!({ "type": BBO, "coin": coin }),
            BboScope::MarketTypes(types) => {
                let names: Vec<&str> = types.iter().map(|t| t.as_str()).collect();
                json!({ "type": BBO, "marketTypes": names })
            }
            BboScope::EveryMarketType => json!({ "type": BBO, "marketTypes": ["*"] }),
        };
        let mut message = json!({ "method": method, "subscription": subscription });
        if let Some(request_id) = request_id {
            message["requestId"] = Value::from(request_id);
        }
        message
    }
}

/// One coin's best bid and ask in a `bbo` frame. Hydromancer sends one only
/// when either changes, and none on subscribing: a quiet coin may stay
/// silent (mainnet 2026-12-09).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "WireBbo")]
pub struct Bbo {
    /// Coin; HIP-3 coins carry the dex prefix.
    pub coin: String,
    /// Block time, unix ms.
    pub time: i64,
    /// Best bid; `None` when the book has no bids.
    pub bid: Option<BookLevel>,
    /// Best ask; `None` when the book has no asks.
    pub ask: Option<BookLevel>,
    /// Fields not typed above, kept verbatim.
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Deserialize)]
struct WireBbo {
    coin: String,
    time: i64,
    bbo: (Option<BookLevel>, Option<BookLevel>),
    #[serde(flatten)]
    extra: serde_json::Map<String, Value>,
}

impl From<WireBbo> for Bbo {
    fn from(wire: WireBbo) -> Self {
        let (bid, ask) = wire.bbo;
        Self {
            coin: wire.coin,
            time: wire.time,
            bid,
            ask,
            extra: wire.extra,
        }
    }
}
