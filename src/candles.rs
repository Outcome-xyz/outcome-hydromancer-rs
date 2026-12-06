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
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn candles_keep_decimal_text_and_optional_fields() {
        let candles: Vec<Candle> = serde_json::from_value(json!([
            {"s": "#28510", "i": "1d", "t": 1700000000000_i64, "T": 1700086399999_i64,
             "o": "0.5", "h": "0.6", "l": "0.4", "c": "0.55", "v": "10.5", "q": "5.25",
             "n": 12, "x": true},
            {"s": "#28510", "i": "1d", "t": 1700086400000_i64, "T": 1700172799999_i64,
             "o": "0.55", "h": "0.7", "l": "0.5", "c": "0.6", "v": 3, "q": null, "n": 2}
        ]))
        .unwrap();
        assert_eq!(candles[0].coin, "#28510");
        assert_eq!(candles[0].open_ms, 1700000000000);
        assert_eq!(candles[0].close, "0.55");
        assert_eq!(candles[0].quote_volume.as_deref(), Some("5.25"));
        assert_eq!(candles[0].closed, Some(true));
        assert_eq!(candles[1].base_volume, "3");
        assert_eq!(candles[1].quote_volume, None);
        assert_eq!(candles[1].closed, None);
    }

    #[test]
    fn a_candle_without_prices_fails() {
        let result = serde_json::from_value::<Candle>(json!({"s": "BTC", "t": 1, "v": "1"}));
        assert!(result.is_err());
    }

    #[test]
    fn snapshot_payload_nests_the_request() {
        assert_eq!(
            snapshot_payload("#28510", "1d", 1, 2),
            json!({"type": "candleSnapshot",
               "req": {"coin": "#28510", "interval": "1d", "startTime": 1, "endTime": 2}})
        );
    }
}
