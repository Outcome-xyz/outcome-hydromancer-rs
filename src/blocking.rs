//! Blocking Hydromancer client with an allowlisted request surface, a
//! bounded-subdivision history fetch that proves completeness, and an
//! optional SQLite cache. Moved verbatim from the resolver; behaviour is
//! load-bearing for settlement evidence.

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use outcome_observability::Upstream;
use reqwest::blocking::Client;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use crate::net::Network;
use crate::types::{PriceRow, Registration};

pub struct BlockingClient {
    http: Client,
    key: String,
    network: Network,
    history_cache: Option<Connection>,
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
            history_cache: None,
        })
    }

    pub fn enable_history_cache(&mut self, path: &Path) -> Result<()> {
        let connection = Connection::open(path)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS price_samples(
               network TEXT NOT NULL,coin TEXT NOT NULL,dex TEXT NOT NULL,time_ms INTEGER NOT NULL,
               row_json TEXT NOT NULL,PRIMARY KEY(network,coin,dex,time_ms,row_json));
             CREATE TABLE IF NOT EXISTS price_coverage(
               network TEXT NOT NULL,coin TEXT NOT NULL,dex TEXT NOT NULL,start_ms INTEGER NOT NULL,
               end_ms INTEGER NOT NULL,PRIMARY KEY(network,coin,dex,start_ms,end_ms));
             CREATE TABLE IF NOT EXISTS registration_cache(
               network TEXT NOT NULL,outcome_id INTEGER NOT NULL,row_json TEXT NOT NULL,
               PRIMARY KEY(network,outcome_id));",
        )?;
        self.history_cache = Some(connection);
        Ok(())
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
        if let Some(cache) = &self.history_cache {
            let cached: Option<String> = cache
                .query_row(
                    "SELECT row_json FROM registration_cache WHERE network=? AND outcome_id=?",
                    params![self.network.name(), id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(cached) = cached {
                return serde_json::from_str(&cached).context("invalid cached registration");
            }
        }
        let value = self.post(json!({"type":"registeredOutcomesById","outcome_ids":[id]}))?;
        let registration = extract_registration(value, id)?;
        if let Some(cache) = &self.history_cache {
            cache.execute(
                "INSERT OR REPLACE INTO registration_cache VALUES(?,?,?)",
                params![
                    self.network.name(),
                    id,
                    serde_json::to_string(&registration)?
                ],
            )?;
        }
        Ok(registration)
    }

    pub fn history(
        &self,
        coin: &str,
        dex: Option<&str>,
        start: i64,
        end: i64,
    ) -> Result<Vec<PriceRow>> {
        if let Some(cache) = &self.history_cache {
            return self.cached_history(cache, coin, dex, start, end);
        }
        let mut budget = 64;
        self.history_range(coin, dex, start, end, 0, &mut budget)
    }

    fn cached_history(
        &self,
        cache: &Connection,
        coin: &str,
        dex: Option<&str>,
        start: i64,
        end: i64,
    ) -> Result<Vec<PriceRow>> {
        let cache_dex = dex.unwrap_or("hyperliquid");
        let mut cursor = start;
        let mut statement = cache.prepare(
            "SELECT start_ms,end_ms FROM price_coverage
             WHERE network=? AND coin=? AND dex=? AND end_ms>=? AND start_ms<=?
             ORDER BY start_ms,end_ms",
        )?;
        let ranges = statement.query_map(
            params![self.network.name(), coin, cache_dex, start, end],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )?;
        for range in ranges {
            let (covered_start, covered_end) = range?;
            if covered_start > cursor {
                break;
            }
            cursor = cursor.max(covered_end);
            if cursor >= end {
                break;
            }
        }
        drop(statement);

        if cursor < end {
            let mut budget = 64;
            let fetched = self.history_range(coin, dex, cursor, end, 0, &mut budget)?;
            for row in &fetched {
                cache.execute(
                    "INSERT OR IGNORE INTO price_samples VALUES(?,?,?,?,?)",
                    params![
                        self.network.name(),
                        coin,
                        cache_dex,
                        row.time,
                        serde_json::to_string(row)?
                    ],
                )?;
            }
            cache.execute(
                "INSERT OR IGNORE INTO price_coverage VALUES(?,?,?,?,?)",
                params![self.network.name(), coin, cache_dex, cursor, end],
            )?;
        }

        let mut statement = cache.prepare(
            "SELECT row_json FROM price_samples WHERE network=? AND coin=? AND dex=?
             AND time_ms>=? AND time_ms<=? ORDER BY time_ms,row_json",
        )?;
        let rows = statement.query_map(
            params![self.network.name(), coin, cache_dex, start, end],
            |row| row.get::<_, String>(0),
        )?;
        rows.map(|row| serde_json::from_str(&row?).context("invalid cached Hydromancer price row"))
            .collect()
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
