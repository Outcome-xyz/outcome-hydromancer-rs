//! Async Hydromancer info client (bearer-key auth). Routing decisions — such
//! as falling back to another data source when no key is configured — are
//! application policy and belong to the caller.

use std::time::Duration;

use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::net::Network;
use crate::types::{
    parse_registered_outcome_stats, OutcomeTradeStats, PerpPriceHistoryRequest, PerpPriceRow,
    PERP_PRICE_HISTORY_ROW_LIMIT,
};

/// Documented maximum for `registeredOutcomes`.
pub const REGISTERED_OUTCOMES_LIMIT: usize = 100;

pub struct Client {
    http: reqwest::Client,
    info_url: String,
    key: String,
}

impl Client {
    pub fn new(network: Network, key: String) -> Result<Self> {
        Self::with_base(network.api_base().to_string(), key)
    }

    pub fn with_base(api_base: String, key: String) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .build()?,
            info_url: format!("{api_base}/info"),
            key,
        })
    }

    pub async fn info(&self, payload: Value) -> Result<Value> {
        let started = std::time::Instant::now();
        let response = match self
            .http
            .post(&self.info_url)
            .bearer_auth(&self.key)
            .json(&payload)
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                let result = if error.is_timeout() {
                    "timeout"
                } else {
                    "error"
                };
                outcome_observability::external(
                    "hydromancer",
                    "info",
                    result,
                    started.elapsed().as_secs_f64(),
                );
                return Err(error.into());
            }
        };
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            outcome_observability::external(
                "hydromancer",
                "info",
                "error",
                started.elapsed().as_secs_f64(),
            );
            return Err(Error::fail(format!(
                "Hydromancer info HTTP {status}: {}",
                body.chars().take(300).collect::<String>()
            )));
        }
        outcome_observability::external(
            "hydromancer",
            "info",
            "success",
            started.elapsed().as_secs_f64(),
        );
        Ok(serde_json::from_str(&body)?)
    }

    /// Trading totals for the most recent registered outcomes, all venues.
    /// The endpoint caps at 100 rows and has no venue filter.
    pub async fn registered_outcome_stats(
        &self,
    ) -> Result<std::collections::BTreeMap<u64, OutcomeTradeStats>> {
        let value = self
            .info(json!({"type": "registeredOutcomes", "limit": REGISTERED_OUTCOMES_LIMIT}))
            .await?;
        if value.get("outcomes").and_then(Value::as_array).is_none() {
            return Err(Error::fail(
                "registeredOutcomes did not return an outcomes list",
            ));
        }
        Ok(parse_registered_outcome_stats(&value))
    }

    /// Accepted oracle rounds (mark/oracle/ext-perp) for one coin. Fails
    /// closed when the response hits the row limit: the range may be
    /// truncated, so the caller must narrow it rather than trust a prefix.
    pub async fn perp_price_history(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<Vec<PerpPriceRow>> {
        let value = self.info(request.payload()).await?;
        perp_price_rows(value, request)
    }
}

fn perp_price_rows(value: Value, request: &PerpPriceHistoryRequest) -> Result<Vec<PerpPriceRow>> {
    let rows: Vec<PerpPriceRow> = serde_json::from_value(value)?;
    let limit = request.limit.unwrap_or(PERP_PRICE_HISTORY_ROW_LIMIT);
    if rows.len() >= limit {
        return Err(Error::fail(format!(
            "perpPriceHistoryByTime for {} returned {} rows (limit {limit}); range may be truncated",
            request.coin,
            rows.len()
        )));
    }
    if let Some(row) = rows.iter().find(|row| row.coin != request.coin) {
        return Err(Error::fail(format!(
            "perpPriceHistoryByTime coin mismatch: requested {}, got {}",
            request.coin, row.coin
        )));
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(coin: &str, dex: &str, time: i64) -> Value {
        json!({
            "time": time,
            "blockNumber": 1130393728_u64 + time as u64,
            "dex": dex,
            "coin": coin,
            "markPx": "1.0"
        })
    }

    #[test]
    fn native_rows_pass_through() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let rows = perp_price_rows(json!([row("BTC", "hyperliquid", 1)]), &request).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].dex, "hyperliquid");
    }

    #[test]
    fn hip3_rows_pass_through() {
        let request = PerpPriceHistoryRequest::new("xyz:AAOI", 0).dex("xyz");
        let rows = perp_price_rows(json!([row("xyz:AAOI", "xyz", 1)]), &request).unwrap();
        assert_eq!(rows[0].coin, "xyz:AAOI");
    }

    #[test]
    fn row_limit_fails_closed() {
        let request = PerpPriceHistoryRequest::new("BTC", 0).limit(2);
        let value = json!([row("BTC", "hyperliquid", 1), row("BTC", "hyperliquid", 2)]);
        let error = perp_price_rows(value, &request).unwrap_err();
        assert!(matches!(error, Error::FailClosed(_)), "{error}");
        assert!(error.to_string().contains("truncated"));
    }

    #[test]
    fn default_row_limit_is_2000() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let rows: Vec<Value> = (0..2000).map(|t| row("BTC", "hyperliquid", t)).collect();
        assert!(perp_price_rows(Value::Array(rows), &request).is_err());
        let rows: Vec<Value> = (0..1999).map(|t| row("BTC", "hyperliquid", t)).collect();
        assert_eq!(
            perp_price_rows(Value::Array(rows), &request).unwrap().len(),
            1999
        );
    }

    #[test]
    fn coin_mismatch_fails_closed() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let error = perp_price_rows(json!([row("ETH", "hyperliquid", 1)]), &request).unwrap_err();
        assert!(error.to_string().contains("coin mismatch"));
    }

    #[test]
    fn empty_response_is_ok() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        assert!(perp_price_rows(json!([]), &request).unwrap().is_empty());
    }

    #[test]
    fn non_array_response_is_json_error() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let error = perp_price_rows(json!({"error": "nope"}), &request).unwrap_err();
        assert!(matches!(error, Error::Json(_)));
    }
}
