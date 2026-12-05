//! `candleSnapshot` buckets. Prices and volumes are decimal strings.

use serde::Deserialize;

/// One candle bucket. Wire names follow Hyperliquid: `s`, `i`, `t`, `T`,
/// `o`, `h`, `l`, `c`, `v`, `q`, `n`, `x`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Candle {
    /// Coin or outcome asset, such as `BTC` or `#28510`.
    #[serde(rename = "s")]
    pub coin: String,
    /// Bucket interval, such as `1h`.
    #[serde(rename = "i")]
    pub interval: String,
    /// Bucket open time, unix ms.
    #[serde(rename = "t")]
    pub open_ms: i64,
    /// Bucket close time, unix ms.
    #[serde(rename = "T")]
    pub close_ms: i64,
    /// Open price.
    #[serde(rename = "o", deserialize_with = "crate::de::decimal")]
    pub open: String,
    /// High price.
    #[serde(rename = "h", deserialize_with = "crate::de::decimal")]
    pub high: String,
    /// Low price.
    #[serde(rename = "l", deserialize_with = "crate::de::decimal")]
    pub low: String,
    /// Close price.
    #[serde(rename = "c", deserialize_with = "crate::de::decimal")]
    pub close: String,
    /// Base volume.
    #[serde(rename = "v", deserialize_with = "crate::de::decimal")]
    pub base_volume: String,
    /// Quote volume, when reported.
    #[serde(rename = "q", default, deserialize_with = "crate::de::opt_decimal")]
    pub quote_volume: Option<String>,
    /// Trades in the bucket.
    #[serde(rename = "n")]
    pub trades: u64,
    /// Whether the bucket is closed, when reported.
    #[serde(rename = "x", default)]
    pub closed: Option<bool>,
}

/// The `candleSnapshot` body for `coin` at `interval` between `start_ms` and
/// `end_ms`.
#[cfg(any(feature = "client", feature = "blocking", test))]
pub(crate) fn snapshot_payload(
    coin: &str,
    interval: &str,
    start_ms: i64,
    end_ms: i64,
) -> serde_json::Value {
    serde_json::json!({
        "type": "candleSnapshot",
        "req": {"coin": coin, "interval": interval, "startTime": start_ms, "endTime": end_ms}
    })
}

#[cfg(test)]
mod tests;
