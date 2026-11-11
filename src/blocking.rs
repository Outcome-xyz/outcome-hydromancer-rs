//! Blocking Hydromancer client with an allowlisted request surface and a
//! bounded-subdivision history fetch that proves completeness. Moved verbatim
//! from the resolver; behaviour is load-bearing for settlement evidence.

use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use outcome_observability::Upstream;
use reqwest::blocking::Client;
use serde_json::{json, Value};

use crate::net::Network;
use crate::types::{PriceRow, Registration};

pub struct BlockingClient {
    http: Client,
    key: String,
    network: Network,
}

impl BlockingClient {
    pub fn new(network: Network, key: String) -> Result<Self> {
        if key.trim().is_empty() {
            bail!("HYDROMANCER_API_KEY is empty")
        }
        Ok(Self {
            http: Client::builder().timeout(Duration::from_secs(30)).build()?,
            key,
            network,
        })
    }

    pub fn network(&self) -> Network {
        self.network
    }

    fn post(&self, payload: Value) -> Result<Value> {
        let operation = payload
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        self.send(payload).inspect_err(|error| {
            outcome_observability::upstream_error(Upstream::Hydromancer, &operation, error.as_ref())
        })
    }

    fn send(&self, payload: Value) -> Result<Value> {
        let kind = payload
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(kind, "registeredOutcomesById" | "oraclePriceHistoryByTime") {
            bail!("refused non-allowlisted Hydromancer request")
        }
        let operation = match kind {
            "registeredOutcomesById" => "registered_outcomes",
            _ => "price_history",
        };
        let started = Instant::now();
        let observe = |result: &'static str| {
            outcome_observability::external(
                "hydromancer",
                operation,
                result,
                started.elapsed().as_secs_f64(),
            );
        };
        let response = match self
            .http
            .post(self.network.info_url())
            .bearer_auth(&self.key)
            .json(&payload)
            .send()
        {
            Ok(response) => response,
            Err(error) => {
                observe(if error.is_timeout() {
                    "timeout"
                } else {
                    "error"
                });
                return Err(error.into());
            }
        };
        let response = match response.error_for_status() {
            Ok(response) => response,
            Err(error) => {
                observe("error");
                return Err(error.into());
            }
        };
        observe("success");
        response.json().context("invalid Hydromancer JSON")
    }

    pub fn registration(&self, id: u64) -> Result<Registration> {
        let value = self.post(json!({"type":"registeredOutcomesById","outcome_ids":[id]}))?;
        extract_registration(value, id)
    }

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
            bail!("history completeness could not be proven within bounded subdivision")
        }
        *budget -= 1;
        let mut payload = json!({"type":"oraclePriceHistoryByTime","coin":coin,"startTime":start,"endTime":end,"limit":2000});
        if let Some(dex) = dex {
            payload["dex"] = json!(dex);
        }
        let value = self.post(payload)?;
        let rows: Vec<PriceRow> =
            serde_json::from_value(value).context("invalid oraclePriceHistoryByTime payload")?;
        if rows.len() < 2000 {
            return Ok(rows);
        }
        let midpoint = start + (end - start) / 2;
        if midpoint <= start || midpoint >= end {
            bail!("history row limit reached in an indivisible interval")
        }
        // The overlap protects against undocumented endpoint inclusivity. The
        // validation layer safely handles resulting exact duplicates.
        let mut left = self.history_range(coin, dex, start, midpoint + 1, depth + 1, budget)?;
        left.extend(self.history_range(coin, dex, midpoint - 1, end, depth + 1, budget)?);
        Ok(left)
    }
}

fn extract_registration(value: Value, id: u64) -> Result<Registration> {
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
    serde_json::from_value(walk(&value, id).context("registration record not found")?)
        .context("invalid registration record")
}
