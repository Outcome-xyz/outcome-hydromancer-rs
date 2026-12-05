//! Blocking Hydromancer client for two reads: an outcome's registration
//! record and oracle price history. The history fetch subdivides a range
//! until every page is short, so a returned history is provably complete or
//! the call fails.

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::blocking::Client;
use serde_json::{Value, json};

use crate::error::{Error, Result};
use crate::net::Network;
use crate::observe::{CallResult, NoopObserver, Observer};
use crate::types::{PriceRow, Registration};

/// Blocking client for registration records and oracle price history.
pub struct BlockingClient {
    http: Client,
    key: String,
    network: Network,
    info_url: String,
    observer: Arc<dyn Observer>,
}

impl BlockingClient {
    /// Client for `network`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when `key` is empty, [`Error::Http`] when the
    /// HTTP client cannot be built.
    pub fn new(network: Network, key: String) -> Result<Self> {
        if key.trim().is_empty() {
            return Err(Error::InvalidRequest("API key is empty".into()));
        }
        Ok(Self {
            http: Client::builder().timeout(Duration::from_secs(30)).build()?,
            key,
            network,
            info_url: network.info_url(),
            observer: Arc::new(NoopObserver),
        })
    }

    #[must_use]
    /// Report calls and failures to `observer`.
    pub fn with_observer(mut self, observer: Arc<dyn Observer>) -> Self {
        self.observer = observer;
        self
    }

    #[cfg(test)]
    fn with_info_url(mut self, info_url: String) -> Self {
        self.info_url = info_url;
        self
    }

    #[must_use]
    /// The network this client reads.
    pub fn network(&self) -> Network {
        self.network
    }

    fn post(&self, payload: &Value) -> Result<Value> {
        let operation = payload
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        self.send(payload)
            .inspect_err(|error| self.observer.failure(&operation, error))
    }

    fn send(&self, payload: &Value) -> Result<Value> {
        let kind = payload
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(kind, "registeredOutcomesById" | "oraclePriceHistoryByTime") {
            return Err(Error::InvalidRequest(format!(
                "the blocking client does not send {kind:?} requests"
            )));
        }
        let operation = match kind {
            "registeredOutcomesById" => "registered_outcomes",
            _ => "price_history",
        };
        let started = Instant::now();
        let observe = |result: CallResult| self.observer.call(operation, result, started.elapsed());
        let response = match self
            .http
            .post(&self.info_url)
            .bearer_auth(&self.key)
            .json(payload)
            .send()
        {
            Ok(response) => response,
            Err(error) => {
                observe(if error.is_timeout() {
                    CallResult::Timeout
                } else {
                    CallResult::Error
                });
                return Err(error.into());
            }
        };
        let response = match response.error_for_status() {
            Ok(response) => response,
            Err(error) => {
                observe(CallResult::Error);
                return Err(error.into());
            }
        };
        observe(CallResult::Success);
        Ok(response.json()?)
    }

    /// The registration record of outcome `id`.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] when the request fails or returns non-2xx,
    /// [`Error::UnexpectedResponse`] when the body holds no record for `id`,
    /// [`Error::Json`] when the record does not parse.
    pub fn registration(&self, id: u64) -> Result<Registration> {
        let value = self.post(&json!({"type":"registeredOutcomesById","outcome_ids":[id]}))?;
        extract_registration(&value, id)
    }

    /// Oracle price rows of `coin` (on `dex`, for HIP-3) between `start` and
    /// `end`, unix ms. A range that fills a page is split in two and each half
    /// fetched, so the result is complete or the call fails.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] when a request fails or returns non-2xx, [`Error::Json`]
    /// when a page does not parse, [`Error::Incomplete`] when the range cannot
    /// be proven complete within 64 requests.
    pub fn history(
        &self,
        coin: &str,
        dex: Option<&str>,
        start: i64,
        end: i64,
    ) -> Result<Vec<PriceRow>> {
        let mut budget = 64;
        self.history_range(coin, dex, start, end, 0, &mut budget)
    }

    fn history_range(
        &self,
        coin: &str,
        dex: Option<&str>,
        start: i64,
        end: i64,
        depth: usize,
        budget: &mut usize,
    ) -> Result<Vec<PriceRow>> {
        if end <= start || depth > 24 || *budget == 0 {
            return Err(Error::Incomplete(
                "history completeness could not be proven within bounded subdivision".into(),
            ));
        }
        *budget -= 1;
        let mut payload = json!({"type":"oraclePriceHistoryByTime","coin":coin,"startTime":start,"endTime":end,"limit":2000});
        if let Some(dex) = dex {
            payload["dex"] = json!(dex);
        }
        let value = self.post(&payload)?;
        let rows: Vec<PriceRow> = serde_json::from_value(value)?;
        if rows.len() < 2000 {
            return Ok(rows);
        }
        let midpoint = start + (end - start) / 2;
        if midpoint <= start || midpoint >= end {
            return Err(Error::Incomplete(
                "history row limit reached in an indivisible interval".into(),
            ));
        }
        // The overlap protects against undocumented endpoint inclusivity. The
        // validation layer safely handles resulting exact duplicates.
        let mut left = self.history_range(coin, dex, start, midpoint + 1, depth + 1, budget)?;
        left.extend(self.history_range(coin, dex, midpoint - 1, end, depth + 1, budget)?);
        Ok(left)
    }
}

fn extract_registration(value: &Value, id: u64) -> Result<Registration> {
    fn walk(value: &Value, id: u64) -> Option<Value> {
        match value {
            Value::Array(items) => items.iter().find_map(|v| walk(v, id)),
            Value::Object(map) => {
                let outcome = map
                    .get("outcome")
                    .or_else(|| map.get("outcomeId"))
                    .and_then(Value::as_u64);
                if outcome == Some(id)
                    && (map.contains_key("deployer") || map.contains_key("deployerAddress"))
                {
                    return Some(value.clone());
                }
                map.values().find_map(|v| walk(v, id))
            }
            _ => None,
        }
    }
    let record = walk(value, id).ok_or_else(|| {
        Error::UnexpectedResponse(format!("no registration record for outcome {id}"))
    })?;
    Ok(serde_json::from_value(record)?)
}

#[cfg(test)]
mod tests;
