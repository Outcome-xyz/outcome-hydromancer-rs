//! Async Hydromancer info client (bearer-key auth). Routing decisions — such
//! as falling back to another data source when no key is configured — are
//! application policy and belong to the caller.

use std::time::Duration;

use outcome_observability::Upstream;
use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::net::Network;
use crate::outcome_meta::{
    complete_outcome_meta, identity_meta, render_outcome_meta, render_settled_outcome,
};
use crate::retry::HttpFailure;
pub use crate::retry::RateLimitRetry;
use crate::types::{
    candle_snapshot_payload, first_named_member, outcome_venues_overview_payload,
    outcomes_by_id_payload, outcomes_list_payload, parse_candles, parse_hydromancer_outcomes,
    parse_outcome_venues_overview, parse_registered_outcome_stats, questions_by_id_payload, Candle,
    HydromancerOutcome, OutcomeTradeStats, OutcomeVenueOverview, PerpPriceHistory,
    PerpPriceHistoryPage, PerpPriceHistoryRequest, PerpPriceRow, PERP_PRICE_HISTORY_ROW_LIMIT,
};

/// Documented maximum for `registeredOutcomes`.
pub const REGISTERED_OUTCOMES_LIMIT: usize = 100;
/// Bounds a cursor walk of `registeredOutcomes` (100 rows a page).
const MAX_REGISTERED_OUTCOME_PAGES: usize = 50;

/// Combined ids per `settledOutcomesById` call. The docs give both 100 and 50
/// (mainnet accepts 100); 50 is the lower one.
pub const SETTLED_BY_ID_BATCH: usize = 50;

const HISTORY_MAX_DEPTH: usize = 24;
const HISTORY_REQUEST_BUDGET: usize = 64;

pub struct Client {
    http: reqwest::Client,
    info_url: String,
    key: String,
    retry: RateLimitRetry,
}

impl Client {
    pub fn new(network: Network, key: String) -> Result<Self> {
        Self::with_base(network.api_base().to_string(), key)
    }

    pub fn with_base(api_base: String, key: String) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .user_agent("outcome-hydromancer/1")
                .build()?,
            info_url: format!("{api_base}/info"),
            key,
            retry: RateLimitRetry::default(),
        })
    }

    pub fn with_retry(mut self, retry: RateLimitRetry) -> Self {
        self.retry = retry;
        self
    }

    pub async fn info(&self, payload: Value) -> Result<Value> {
        let operation = payload
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        self.send_info(&operation, payload)
            .await
            .inspect_err(|error| {
                outcome_observability::upstream_error(Upstream::Hydromancer, &operation, error)
            })
    }

    async fn send_info(&self, operation: &str, payload: Value) -> Result<Value> {
        let started = std::time::Instant::now();
        let mut retries = 0;
        loop {
            let failure = match self.post_info(&payload).await? {
                Ok(value) => return Ok(value),
                Err(failure) => failure,
            };
            let delay = self.retry.delay(&failure, retries, started.elapsed());
            failure.log(operation, retries + 1, delay);
            let Some(delay) = delay else {
                return Err(failure.into_error());
            };
            tokio::time::sleep(delay).await;
            retries += 1;
        }
    }

    /// One attempt: the decoded body, or the non-2xx response to judge.
    async fn post_info(&self, payload: &Value) -> Result<std::result::Result<Value, HttpFailure>> {
        let started = std::time::Instant::now();
        let response = match self
            .http
            .post(&self.info_url)
            .bearer_auth(&self.key)
            .json(payload)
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
        let headers = response.headers().clone();
        let body = response.text().await?;
        if !status.is_success() {
            let result = if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                "rate_limited"
            } else {
                "error"
            };
            outcome_observability::external(
                "hydromancer",
                "info",
                result,
                started.elapsed().as_secs_f64(),
            );
            return Ok(Err(HttpFailure::new(status, &headers, body)));
        }
        outcome_observability::external(
            "hydromancer",
            "info",
            "success",
            started.elapsed().as_secs_f64(),
        );
        Ok(Ok(serde_json::from_str(&body)?))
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

    pub async fn outcome_venues_overview(&self) -> Result<Vec<OutcomeVenueOverview>> {
        let value = self.info(outcome_venues_overview_payload()).await?;
        if value.get("venues").and_then(Value::as_array).is_none() {
            return Err(Error::fail(
                "outcomeVenuesOverview did not return a venues list",
            ));
        }
        Ok(parse_outcome_venues_overview(&value))
    }

    pub async fn registered_outcomes(
        &self,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_list("registeredOutcomes", venue, limit).await
    }

    pub async fn settled_outcomes(
        &self,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_list("settledOutcomes", venue, limit).await
    }

    /// Every `registeredOutcomes` page for one venue, raw rows unioned.
    pub async fn registered_outcomes_walk(&self, venue: &str) -> Result<RegisteredWalk> {
        let mut walk = RegisteredWalkState::new(venue);
        while let Some(payload) = walk.next_payload()? {
            walk.accept(self.info(payload).await?)?;
        }
        Ok(walk.finish())
    }

    pub async fn settled_outcomes_by_id(&self, ids: &[u64]) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_by_id("settledOutcomesById", ids).await
    }

    /// `settledOutcomesById` for both id kinds, batched under the id cap.
    pub async fn settled_by_id(
        &self,
        outcome_ids: &[i64],
        question_ids: &[i64],
    ) -> Result<SettledById> {
        let mut merged = SettledById::default();
        for payload in settled_by_id_payloads(outcome_ids, question_ids) {
            merged.accept(self.info(payload).await?)?;
        }
        Ok(merged)
    }

    /// Every registered (unsettled) outcome, all venues, walking the cursor.
    pub async fn all_registered_outcomes(&self) -> Result<Vec<HydromancerOutcome>> {
        Ok(self
            .registered_outcome_pages(None)
            .await?
            .iter()
            .flat_map(parse_hydromancer_outcomes)
            .collect())
    }

    /// Hyperliquid-shaped `outcomeMeta` for `venue`: every registered outcome
    /// and question of the venue, plus its `deployers[]` entry.
    pub async fn outcome_meta(&self, venue: &str) -> Result<Value> {
        let pages = self.registered_outcome_pages(Some(venue)).await?;
        let overview = self.info(outcome_venues_overview_payload()).await?;
        if overview.get("venues").and_then(Value::as_array).is_none() {
            return Err(Error::fail(
                "outcomeVenuesOverview did not return a venues list",
            ));
        }
        Ok(render_outcome_meta(venue, &pages, &overview))
    }

    /// `outcome_meta`, failing when a row was left out: for counts, which
    /// must hold every live outcome.
    pub async fn complete_outcome_meta(&self, venue: &str) -> Result<Value> {
        let pages = self.registered_outcome_pages(Some(venue)).await?;
        let overview = self.info(outcome_venues_overview_payload()).await?;
        complete_outcome_meta(venue, &pages, &overview)
            .ok_or_else(|| Error::fail("registeredOutcomes held a row outcomeMeta cannot hold"))
    }

    /// Deploy identity's narrowed view of `venue`
    /// (`outcome_meta::identity_meta`): the registered outcomes whose text
    /// contains `search`, registered at or after `registered_since` (chain
    /// ms) when given, plus the questions listing any of them with all their
    /// members. Hydromancer's `search` is a case-insensitive substring match,
    /// so every row whose description holds `search` is in the result.
    /// `None` when the read cannot prove that (one page cannot hold them
    /// all, a row was left out, or a row is undated): the caller must then
    /// read the whole venue elsewhere.
    pub async fn outcome_meta_matching(
        &self,
        venue: &str,
        search: &str,
        registered_since: Option<i64>,
    ) -> Result<Option<Value>> {
        let mut payload =
            outcomes_list_payload("registeredOutcomes", Some(venue), REGISTERED_OUTCOMES_LIMIT);
        payload["search"] = Value::from(search);
        let page = self.info(payload).await?;
        require_outcomes_list(&page, "registeredOutcomes")?;
        if page.get("hasMore").and_then(Value::as_bool) != Some(false) {
            return Ok(None);
        }
        let questions: Vec<u64> = page
            .get("questions")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| row.get("questionId").and_then(Value::as_u64))
                    .collect()
            })
            .unwrap_or_default();
        let mut pages = vec![page];
        for ids in questions.chunks(REGISTERED_OUTCOMES_LIMIT) {
            let members = self
                .info(questions_by_id_payload("registeredOutcomesById", ids))
                .await?;
            require_outcomes_list(&members, "registeredOutcomesById")?;
            pages.push(members);
        }
        Ok(identity_meta(venue, &pages, registered_since))
    }

    /// Hyperliquid-shaped `settledOutcome`: `null` while Hydromancer has no
    /// settled row for `outcome`.
    pub async fn settled_outcome(&self, outcome: u64) -> Result<Value> {
        let value = self
            .info(outcomes_by_id_payload("settledOutcomesById", &[outcome]))
            .await?;
        require_outcomes_list(&value, "settledOutcomesById")?;
        Ok(render_settled_outcome(outcome, &value))
    }

    /// First named member of an open question (its `registeredAt` is the
    /// question's: the question row itself carries none).
    pub async fn registered_question_member(
        &self,
        question: u64,
    ) -> Result<Option<HydromancerOutcome>> {
        self.question_member("registeredOutcomesById", question)
            .await
    }

    /// First named member of each settled question in `questions` (at most
    /// 100 ids), keyed by question; a question Hydromancer has no settled
    /// row for is absent.
    pub async fn settled_question_members(
        &self,
        questions: &[u64],
    ) -> Result<Vec<(u64, HydromancerOutcome)>> {
        require_outcome_ids(questions)?;
        let value = self
            .info(questions_by_id_payload("settledOutcomesById", questions))
            .await?;
        require_outcomes_list(&value, "settledOutcomesById")?;
        Ok(questions
            .iter()
            .filter_map(|&question| first_named_member(&value, question).map(|row| (question, row)))
            .collect())
    }

    /// First named member of a settled question (carries `settledAt`).
    pub async fn settled_question_member(
        &self,
        question: u64,
    ) -> Result<Option<HydromancerOutcome>> {
        self.question_member("settledOutcomesById", question).await
    }

    async fn question_member(
        &self,
        type_name: &str,
        question: u64,
    ) -> Result<Option<HydromancerOutcome>> {
        let value = self
            .info(questions_by_id_payload(type_name, &[question]))
            .await?;
        require_outcomes_list(&value, type_name)?;
        Ok(first_named_member(&value, question))
    }

    /// Raw `registeredOutcomes` pages, walking the cursor.
    async fn registered_outcome_pages(&self, venue: Option<&str>) -> Result<Vec<Value>> {
        let mut pages = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_REGISTERED_OUTCOME_PAGES {
            let mut payload =
                outcomes_list_payload("registeredOutcomes", venue, REGISTERED_OUTCOMES_LIMIT);
            if let Some(cursor) = &cursor {
                payload["cursor"] = Value::from(cursor.as_str());
            }
            let value = self.info(payload).await?;
            require_outcomes_list(&value, "registeredOutcomes")?;
            let next = match value.get("cursor").and_then(Value::as_str) {
                Some(next) if value.get("hasMore").and_then(Value::as_bool) != Some(false) => {
                    Some(next.to_string())
                }
                _ => None,
            };
            pages.push(value);
            match next {
                Some(next) => cursor = Some(next),
                None => return Ok(pages),
            }
        }
        Err(Error::fail(format!(
            "registeredOutcomes did not end within {MAX_REGISTERED_OUTCOME_PAGES} pages"
        )))
    }

    pub async fn registered_outcomes_by_id(&self, ids: &[u64]) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_by_id("registeredOutcomesById", ids).await
    }

    pub async fn candle_snapshot(
        &self,
        coin: &str,
        interval: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<Candle>> {
        let value = self
            .info(candle_snapshot_payload(coin, interval, start_ms, end_ms))
            .await?;
        if !value.is_array() {
            return Err(Error::fail("candleSnapshot did not return an array"));
        }
        Ok(parse_candles(&value))
    }

    async fn outcomes_list(
        &self,
        type_name: &str,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HydromancerOutcome>> {
        let value = self
            .info(outcomes_list_payload(type_name, venue, limit))
            .await?;
        require_outcomes_list(&value, type_name)?;
        Ok(parse_hydromancer_outcomes(&value))
    }

    async fn outcomes_by_id(
        &self,
        type_name: &str,
        ids: &[u64],
    ) -> Result<Vec<HydromancerOutcome>> {
        require_outcome_ids(ids)?;
        let value = self.info(outcomes_by_id_payload(type_name, ids)).await?;
        require_outcomes_list(&value, type_name)?;
        Ok(parse_hydromancer_outcomes(&value))
    }

    /// Accepted oracle rounds (mark/oracle/ext-perp) for one coin. A bounded
    /// request is subdivided when a response hits the row limit, with a small
    /// overlap so undocumented endpoint inclusivity cannot omit a round.
    /// Unbounded, unsplittable, or over-budget saturated ranges fail closed.
    pub async fn perp_price_history(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<Vec<PerpPriceRow>> {
        Ok(self.perp_price_history_with_height(request).await?.rows)
    }

    /// `perp_price_history` plus the processed-block time Hydromancer reported
    /// (`includeHeight`), the proof that no later round is missing.
    pub async fn perp_price_history_with_height(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<PerpPriceHistory> {
        self.perp_price_history_with_progress(request, &|_| {})
            .await
    }

    /// `perp_price_history_with_height`, reporting the percent of a bounded
    /// range fetched after every page.
    pub async fn perp_price_history_with_progress(
        &self,
        request: &PerpPriceHistoryRequest,
        progress: &(dyn Fn(u8) + Send + Sync),
    ) -> Result<PerpPriceHistory> {
        let mut history = HistorySubdivision::new(&request.clone().include_height());
        let local = |error: &Error| {
            outcome_observability::upstream_error(
                Upstream::Hydromancer,
                "perp_price_history",
                error,
            )
        };
        while let Some(range) = history.next_range().inspect_err(local)? {
            let value = self.info(range.request.payload()).await?;
            history.accept(range, value).inspect_err(local)?;
            if let Some(percent) = history.progress_percent() {
                progress(percent);
            }
        }
        Ok(history.finish())
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RegisteredWalk {
    pub outcomes: Vec<Value>,
    pub questions: Vec<Value>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SettledById {
    pub outcomes: Vec<Value>,
    pub questions: Vec<Value>,
}

impl SettledById {
    /// Outcome rows parsed as typed records.
    pub fn parsed_outcomes(&self) -> Vec<HydromancerOutcome> {
        parse_hydromancer_outcomes(&json!({ "outcomes": self.outcomes }))
    }

    fn accept(&mut self, value: Value) -> Result<()> {
        if value.get("hasMore").and_then(Value::as_bool) == Some(true) {
            return Err(Error::fail("settledOutcomesById reported hasMore"));
        }
        let (outcomes, questions) = outcome_and_question_rows(value, "settledOutcomesById")?;
        push_unique(&mut self.outcomes, outcomes, "outcomeId");
        push_unique(&mut self.questions, questions, "questionId");
        Ok(())
    }
}

struct RegisteredWalkState {
    base: Value,
    cursor: Option<String>,
    seen: std::collections::HashSet<String>,
    done: bool,
    pages: usize,
    walk: RegisteredWalk,
}

impl RegisteredWalkState {
    fn new(venue: &str) -> Self {
        Self {
            base: json!({"type": "registeredOutcomes", "venue": venue, "limit": REGISTERED_OUTCOMES_LIMIT}),
            cursor: None,
            seen: Default::default(),
            done: false,
            pages: 0,
            walk: RegisteredWalk::default(),
        }
    }

    fn next_payload(&mut self) -> Result<Option<Value>> {
        if self.done {
            return Ok(None);
        }
        if self.pages >= MAX_REGISTERED_OUTCOME_PAGES {
            return Err(Error::fail(format!(
                "registeredOutcomes did not end within {MAX_REGISTERED_OUTCOME_PAGES} pages"
            )));
        }
        let mut payload = self.base.clone();
        if let Some(cursor) = &self.cursor {
            payload["cursor"] = Value::from(cursor.as_str());
        }
        Ok(Some(payload))
    }

    fn accept(&mut self, value: Value) -> Result<()> {
        self.pages += 1;
        let next = value
            .get("cursor")
            .and_then(Value::as_str)
            .map(str::to_string);
        let (outcomes, questions) = outcome_and_question_rows(value, "registeredOutcomes")?;
        self.walk.outcomes.extend(outcomes);
        push_unique(&mut self.walk.questions, questions, "questionId");
        match next {
            Some(cursor) => {
                if !self.seen.insert(cursor.clone()) {
                    return Err(Error::fail(format!(
                        "registeredOutcomes repeated cursor {cursor}"
                    )));
                }
                self.cursor = Some(cursor);
            }
            None => self.done = true,
        }
        Ok(())
    }

    fn finish(self) -> RegisteredWalk {
        self.walk
    }
}

/// Unique ids, outcomes first, chunked so no request exceeds the cap.
fn settled_by_id_payloads(outcome_ids: &[i64], question_ids: &[i64]) -> Vec<Value> {
    let mut seen = std::collections::HashSet::new();
    let outcomes = outcome_ids
        .iter()
        .filter(|id| seen.insert(**id))
        .map(|id| (true, *id));
    let mut seen = std::collections::HashSet::new();
    let questions = question_ids
        .iter()
        .filter(|id| seen.insert(**id))
        .map(|id| (false, *id));
    let ids: Vec<(bool, i64)> = outcomes.chain(questions).collect();
    ids.chunks(SETTLED_BY_ID_BATCH)
        .map(|chunk| {
            let mut payload = json!({"type": "settledOutcomesById"});
            let (o, q): (Vec<_>, Vec<_>) = chunk.iter().partition(|(is_outcome, _)| *is_outcome);
            if !o.is_empty() {
                payload["outcome_ids"] = o.iter().map(|(_, id)| *id).collect::<Vec<_>>().into();
            }
            if !q.is_empty() {
                payload["question_ids"] = q.iter().map(|(_, id)| *id).collect::<Vec<_>>().into();
            }
            payload
        })
        .collect()
}

fn outcome_and_question_rows(value: Value, endpoint: &str) -> Result<(Vec<Value>, Vec<Value>)> {
    let Value::Object(mut map) = value else {
        return Err(Error::fail(format!("{endpoint} did not return an object")));
    };
    let mut take = |key: &str| match map.remove(key) {
        Some(Value::Array(rows)) => Ok(rows),
        _ => Err(Error::fail(format!(
            "{endpoint} did not return a {key} list"
        ))),
    };
    Ok((take("outcomes")?, take("questions")?))
}

fn push_unique(into: &mut Vec<Value>, rows: Vec<Value>, key: &str) {
    for row in rows {
        let id = row.get(key).and_then(Value::as_i64);
        if id.is_none()
            || !into
                .iter()
                .any(|r| r.get(key).and_then(Value::as_i64) == id)
        {
            into.push(row);
        }
    }
}

fn require_outcomes_list(value: &Value, endpoint: &str) -> Result<()> {
    if value.get("outcomes").and_then(Value::as_array).is_none() {
        return Err(Error::fail(format!(
            "{endpoint} did not return an outcomes list"
        )));
    }
    Ok(())
}

fn require_outcome_ids(ids: &[u64]) -> Result<()> {
    if ids.is_empty() {
        return Err(Error::fail("outcome_ids must not be empty"));
    }
    if ids.len() > REGISTERED_OUTCOMES_LIMIT {
        return Err(Error::fail(format!(
            "outcome_ids accepts at most {REGISTERED_OUTCOMES_LIMIT} ids, got {}",
            ids.len()
        )));
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct HistoryRange {
    request: PerpPriceHistoryRequest,
    depth: usize,
}

/// Iterative counterpart of the blocking client's bounded recursive history
/// fetch. Exact overlap duplicates are intentionally retained: settlement's
/// validation layer deterministically deduplicates equal prices and rejects
/// conflicting prices at one timestamp.
#[derive(Debug)]
struct HistorySubdivision {
    pending: Vec<HistoryRange>,
    rows: Vec<PerpPriceRow>,
    /// The indexed tip each kept (short) page reported.
    indexed_through: Vec<Option<i64>>,
    requests: usize,
    /// End of the newest complete page. Pages complete oldest first, so this
    /// is how far the range is fetched.
    fetched_through_ms: i64,
    start_ms: i64,
    end_ms: Option<i64>,
}

impl HistorySubdivision {
    fn new(request: &PerpPriceHistoryRequest) -> Self {
        Self {
            pending: vec![HistoryRange {
                request: request.clone(),
                depth: 0,
            }],
            rows: Vec::new(),
            indexed_through: Vec::new(),
            requests: 0,
            fetched_through_ms: request.start_time,
            start_ms: request.start_time,
            end_ms: request.end_time,
        }
    }

    /// `None` for an unbounded range, whose size is unknown.
    fn progress_percent(&self) -> Option<u8> {
        let end = self.end_ms?;
        let span = end.saturating_sub(self.start_ms).max(1);
        let done = self.fetched_through_ms.saturating_sub(self.start_ms);
        Some((done.saturating_mul(100) / span).clamp(0, 100) as u8)
    }

    fn next_range(&mut self) -> Result<Option<HistoryRange>> {
        let Some(range) = self.pending.pop() else {
            return Ok(None);
        };
        let limit = range.request.limit.unwrap_or(PERP_PRICE_HISTORY_ROW_LIMIT);
        if limit == 0 || limit > PERP_PRICE_HISTORY_ROW_LIMIT {
            return Err(Error::fail(format!(
                "perpPriceHistoryByTime limit must be between 1 and {PERP_PRICE_HISTORY_ROW_LIMIT}"
            )));
        }
        if range
            .request
            .end_time
            .is_some_and(|end| end <= range.request.start_time)
            || range.depth > HISTORY_MAX_DEPTH
            || self.requests >= HISTORY_REQUEST_BUDGET
        {
            return Err(Error::fail(
                "history completeness could not be proven within bounded subdivision",
            ));
        }
        self.requests += 1;
        Ok(Some(range))
    }

    fn accept(&mut self, range: HistoryRange, value: Value) -> Result<()> {
        let (rows, reported_ms) = decode_perp_price_page(value, &range.request)?;
        let limit = range.request.limit.unwrap_or(PERP_PRICE_HISTORY_ROW_LIMIT);
        if rows.len() >= limit {
            // A full page reports its last row, a cursor: it proves nothing
            // about how far Hydromancer has indexed.
            return self.subdivide(range, rows.len(), limit);
        }
        self.indexed_through.push(reported_ms);
        self.rows.extend(rows);
        if let Some(end) = range.request.end_time {
            self.fetched_through_ms = self.fetched_through_ms.max(end);
        }
        Ok(())
    }

    fn subdivide(&mut self, range: HistoryRange, rows: usize, limit: usize) -> Result<()> {
        let start = range.request.start_time;
        let end = range.request.end_time.ok_or_else(|| {
            Error::fail(format!(
                "perpPriceHistoryByTime for {} returned {rows} rows (limit {limit}); an unbounded range cannot be subdivided safely",
                range.request.coin,
            ))
        })?;
        let span = end.checked_sub(start).ok_or_else(|| {
            Error::fail("history interval overflows the supported timestamp range")
        })?;
        let midpoint = start + span / 2;
        if midpoint <= start || midpoint >= end {
            return Err(Error::fail(
                "history row limit reached in an indivisible interval",
            ));
        }

        let mut left = range.request.clone();
        left.start_time = start;
        left.end_time = Some(midpoint + 1);
        let mut right = range.request;
        right.start_time = midpoint - 1;
        right.end_time = Some(end);

        // LIFO ordering keeps the returned rows consistent with the blocking
        // recursive implementation: the complete left subtree precedes right.
        self.pending.push(HistoryRange {
            request: right,
            depth: range.depth + 1,
        });
        self.pending.push(HistoryRange {
            request: left,
            depth: range.depth + 1,
        });
        Ok(())
    }

    /// Proven only through the oldest kept page's indexed tip, and not at all
    /// if any kept page omitted it.
    fn finish(self) -> PerpPriceHistory {
        let observed_through_ms = self
            .indexed_through
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .and_then(|times| times.into_iter().min());
        PerpPriceHistory {
            rows: self.rows,
            observed_through_ms,
        }
    }
}

fn decode_perp_price_page(
    value: Value,
    request: &PerpPriceHistoryRequest,
) -> Result<(Vec<PerpPriceRow>, Option<i64>)> {
    let (rows, observed) = serde_json::from_value::<PerpPriceHistoryPage>(value)?.into_parts();
    if let Some(row) = rows.iter().find(|row| row.coin != request.coin) {
        return Err(Error::fail(format!(
            "perpPriceHistoryByTime coin mismatch: requested {}, got {}",
            request.coin, row.coin
        )));
    }
    Ok((rows, observed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(coin: &str, dex: &str, time: i64) -> Value {
        json!({
            "time": time,
            "blockNumber": (time.max(0) as u64).saturating_add(1_130_393_728),
            "dex": dex,
            "coin": coin,
            "markPx": "1.0"
        })
    }

    fn accept_one(request: &PerpPriceHistoryRequest, value: Value) -> Result<HistorySubdivision> {
        let mut history = HistorySubdivision::new(request);
        let range = history
            .next_range()?
            .ok_or_else(|| Error::fail("missing initial history range"))?;
        history.accept(range, value)?;
        Ok(history)
    }

    #[test]
    fn native_rows_pass_through() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let mut history = accept_one(&request, json!([row("BTC", "hyperliquid", 1)])).unwrap();
        assert!(history.next_range().unwrap().is_none());
        let rows = history.finish().rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].dex, "hyperliquid");
    }

    #[test]
    fn hip3_rows_pass_through() {
        let request = PerpPriceHistoryRequest::new("xyz:AAOI", 0).dex("xyz");
        let mut history = accept_one(&request, json!([row("xyz:AAOI", "xyz", 1)])).unwrap();
        assert!(history.next_range().unwrap().is_none());
        let rows = history.finish().rows;
        assert_eq!(rows[0].coin, "xyz:AAOI");
    }

    #[test]
    fn row_limit_fails_closed() {
        let request = PerpPriceHistoryRequest::new("BTC", 0).limit(2);
        let value = json!([row("BTC", "hyperliquid", 1), row("BTC", "hyperliquid", 2)]);
        let error = accept_one(&request, value).unwrap_err();
        assert!(matches!(error, Error::FailClosed(_)), "{error}");
        assert!(error.to_string().contains("unbounded range"));
    }

    #[test]
    fn default_row_limit_is_2000() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let rows: Vec<Value> = (0..2000).map(|t| row("BTC", "hyperliquid", t)).collect();
        assert!(accept_one(&request, Value::Array(rows)).is_err());
        let rows: Vec<Value> = (0..1999).map(|t| row("BTC", "hyperliquid", t)).collect();
        let mut history = accept_one(&request, Value::Array(rows)).unwrap();
        assert!(history.next_range().unwrap().is_none());
        assert_eq!(history.finish().rows.len(), 1999);
    }

    #[test]
    fn coin_mismatch_fails_closed() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let error = accept_one(&request, json!([row("ETH", "hyperliquid", 1)])).unwrap_err();
        assert!(error.to_string().contains("coin mismatch"));
    }

    #[test]
    fn empty_response_is_ok() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let mut history = accept_one(&request, json!([])).unwrap();
        assert!(history.next_range().unwrap().is_none());
        assert!(history.finish().rows.is_empty());
    }

    fn page(timestamp: i64, rows: Vec<Value>) -> Value {
        json!({"height": 1_180_719_553_u64, "timestamp": timestamp, "prices": rows})
    }

    #[test]
    fn height_page_reports_observed_through() {
        let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(100);
        let history = accept_one(&request, page(150, vec![row("BTC", "hyperliquid", 40)]))
            .unwrap()
            .finish();
        assert_eq!(history.observed_through_ms, Some(150));
        assert_eq!(history.rows.len(), 1);
    }

    #[test]
    fn bare_page_reports_no_observed_through() {
        let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(100);
        let history = accept_one(&request, json!([row("BTC", "hyperliquid", 40)]))
            .unwrap()
            .finish();
        assert_eq!(history.observed_through_ms, None);
    }

    #[test]
    fn height_page_still_checks_coin() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let error = accept_one(&request, page(1, vec![row("ETH", "hyperliquid", 1)])).unwrap_err();
        assert!(error.to_string().contains("coin mismatch"));
    }

    /// Hydromancer as probed on mainnet: a full page (`min(limit, 2000)`
    /// rows) reports its last row as `timestamp`, a cursor; a short page
    /// reports the indexed tip. Bounds are inclusive; nothing past the tip is
    /// served.
    fn hydromancer_page(times: &[i64], request: &PerpPriceHistoryRequest, tip: i64) -> Value {
        let limit = request
            .limit
            .unwrap_or(PERP_PRICE_HISTORY_ROW_LIMIT)
            .min(PERP_PRICE_HISTORY_ROW_LIMIT);
        let end = request.end_time.unwrap_or(i64::MAX).min(tip);
        let rows: Vec<i64> = times
            .iter()
            .copied()
            .filter(|t| *t >= request.start_time && *t <= end)
            .take(limit)
            .collect();
        let timestamp = match rows.last() {
            Some(last) if rows.len() == limit => *last,
            _ => tip,
        };
        page(
            timestamp,
            rows.iter().map(|t| row("BTC", "hyperliquid", *t)).collect(),
        )
    }

    /// Runs a subdivision against the fake; `tip` is the indexed tip each
    /// request sees.
    fn drive(
        request: &PerpPriceHistoryRequest,
        times: &[i64],
        tip: impl Fn(&PerpPriceHistoryRequest) -> i64,
    ) -> PerpPriceHistory {
        let mut history = HistorySubdivision::new(request);
        while let Some(range) = history.next_range().unwrap() {
            let value = hydromancer_page(times, &range.request, tip(&range.request));
            history.accept(range, value).unwrap();
        }
        history.finish()
    }

    #[test]
    fn a_full_pages_cursor_is_not_observed_through() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let history = drive(&request, &[0, 30, 60, 90], |_| 500);
        assert_eq!(history.observed_through_ms, Some(500));
    }

    #[test]
    fn data_ending_exactly_at_the_limit_is_observed_through_the_tip() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let history = drive(&request, &[0, 50, 100], |_| 500);
        assert_eq!(history.observed_through_ms, Some(500));
    }

    #[test]
    fn proven_only_through_the_oldest_tip_a_kept_page_reported() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let tip = |range: &PerpPriceHistoryRequest| if range.start_time == 0 { 200 } else { 250 };
        let history = drive(&request, &[0, 30, 60, 90], tip);
        assert_eq!(history.observed_through_ms, Some(200));
    }

    #[test]
    fn a_lagging_tip_is_reported_below_the_range_end() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let history = drive(&request, &[0, 30, 60, 90], |_| 80);
        assert_eq!(history.observed_through_ms, Some(80));
        assert_eq!(
            history.rows.iter().map(|row| row.time).collect::<Vec<_>>(),
            vec![0, 30, 60]
        );
    }

    #[test]
    fn a_twelve_hour_range_is_observed_through_its_end() {
        const TWELVE_HOURS: i64 = 12 * 60 * 60 * 1000;
        let start = 1_790_813_771_271;
        let end = start + TWELVE_HOURS;
        let tip = end + 30 * 24 * 60 * 60 * 1000;
        let times: Vec<i64> = (start..=end).step_by(3_000).collect();
        let request = PerpPriceHistoryRequest::new("BTC", start).end_time(end);
        let history = drive(&request, &times, |_| tip);
        assert!(
            matches!(history.observed_through_ms, Some(at) if at >= end),
            "observed through {:?}, needs {end}",
            history.observed_through_ms
        );
    }

    #[test]
    fn one_bare_page_voids_observed_through() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let rows = |times: &[i64]| -> Vec<Value> {
            times
                .iter()
                .map(|t| row("BTC", "hyperliquid", *t))
                .collect()
        };
        let mut history = HistorySubdivision::new(&request);
        let whole = history.next_range().unwrap().unwrap();
        history
            .accept(whole, page(300, rows(&[0, 50, 100])))
            .unwrap();
        let left = history.next_range().unwrap().unwrap();
        history.accept(left, page(200, rows(&[0, 50]))).unwrap();
        let right = history.next_range().unwrap().unwrap();
        history
            .accept(right, Value::Array(rows(&[50, 100])))
            .unwrap();
        assert_eq!(history.finish().observed_through_ms, None);
    }

    #[test]
    fn non_array_response_is_json_error() {
        let request = PerpPriceHistoryRequest::new("BTC", 0);
        let error = accept_one(&request, json!({"error": "nope"})).unwrap_err();
        assert!(matches!(error, Error::Json(_)));
    }

    #[test]
    fn saturated_bounded_range_subdivides_with_overlap_and_keeps_duplicates() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let mut history = HistorySubdivision::new(&request);

        let whole = history.next_range().unwrap().unwrap();
        assert_eq!(
            (whole.request.start_time, whole.request.end_time),
            (0, Some(100))
        );
        history
            .accept(
                whole,
                json!([
                    row("BTC", "hyperliquid", 0),
                    row("BTC", "hyperliquid", 50),
                    row("BTC", "hyperliquid", 100)
                ]),
            )
            .unwrap();

        let left = history.next_range().unwrap().unwrap();
        assert_eq!(
            (left.request.start_time, left.request.end_time),
            (0, Some(51))
        );
        history
            .accept(
                left,
                json!([row("BTC", "hyperliquid", 0), row("BTC", "hyperliquid", 50)]),
            )
            .unwrap();

        let right = history.next_range().unwrap().unwrap();
        assert_eq!(
            (right.request.start_time, right.request.end_time),
            (49, Some(100))
        );
        history
            .accept(
                right,
                json!([
                    row("BTC", "hyperliquid", 50),
                    row("BTC", "hyperliquid", 100)
                ]),
            )
            .unwrap();
        assert!(history.next_range().unwrap().is_none());
        assert_eq!(
            history
                .finish()
                .rows
                .into_iter()
                .map(|row| row.time)
                .collect::<Vec<_>>(),
            vec![0, 50, 50, 100]
        );
    }

    #[test]
    fn progress_follows_the_newest_complete_page_through_subdivision() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(100)
            .limit(3);
        let mut history = HistorySubdivision::new(&request);
        assert_eq!(history.progress_percent(), Some(0));

        let whole = history.next_range().unwrap().unwrap();
        let saturated = json!([
            row("BTC", "hyperliquid", 0),
            row("BTC", "hyperliquid", 50),
            row("BTC", "hyperliquid", 100)
        ]);
        history.accept(whole, saturated).unwrap();
        assert_eq!(history.progress_percent(), Some(0));

        let left = history.next_range().unwrap().unwrap();
        history
            .accept(left, json!([row("BTC", "hyperliquid", 0)]))
            .unwrap();
        assert_eq!(history.progress_percent(), Some(51));

        let right = history.next_range().unwrap().unwrap();
        history
            .accept(right, json!([row("BTC", "hyperliquid", 100)]))
            .unwrap();
        assert_eq!(history.progress_percent(), Some(100));
    }

    #[test]
    fn progress_is_unknown_for_an_unbounded_range() {
        let history = HistorySubdivision::new(&PerpPriceHistoryRequest::new("BTC", 0));
        assert_eq!(history.progress_percent(), None);
    }

    #[test]
    fn saturated_unbounded_or_indivisible_range_fails_closed() {
        let request = PerpPriceHistoryRequest::new("BTC", 0).limit(2);
        let mut history = HistorySubdivision::new(&request);
        let range = history.next_range().unwrap().unwrap();
        let error = history
            .accept(
                range,
                json!([row("BTC", "hyperliquid", 0), row("BTC", "hyperliquid", 1)]),
            )
            .unwrap_err();
        assert!(error.to_string().contains("unbounded range"));

        let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(1).limit(2);
        let mut history = HistorySubdivision::new(&request);
        let range = history.next_range().unwrap().unwrap();
        let error = history
            .accept(
                range,
                json!([row("BTC", "hyperliquid", 0), row("BTC", "hyperliquid", 1)]),
            )
            .unwrap_err();
        assert!(error.to_string().contains("indivisible interval"));
    }

    #[test]
    fn subdivision_request_budget_is_bounded() {
        let request = PerpPriceHistoryRequest::new("BTC", 0)
            .end_time(1_000_000)
            .limit(2);
        let mut history = HistorySubdivision::new(&request);
        loop {
            match history.next_range() {
                Ok(Some(range)) => {
                    let value = if range.depth < 6 {
                        json!([
                            row("BTC", "hyperliquid", range.request.start_time),
                            row(
                                "BTC",
                                "hyperliquid",
                                range.request.end_time.expect("bounded test range")
                            )
                        ])
                    } else {
                        json!([])
                    };
                    history.accept(range, value).unwrap();
                }
                Ok(None) => panic!("saturated subdivision unexpectedly completed"),
                Err(error) => {
                    assert!(error.to_string().contains("bounded subdivision"));
                    assert_eq!(history.requests, HISTORY_REQUEST_BUDGET);
                    break;
                }
            }
        }
    }

    #[test]
    fn invalid_range_limit_and_timestamp_overflow_fail_closed() {
        for request in [
            PerpPriceHistoryRequest::new("BTC", 10).end_time(10),
            PerpPriceHistoryRequest::new("BTC", 10).end_time(9),
            PerpPriceHistoryRequest::new("BTC", 0).end_time(10).limit(0),
            PerpPriceHistoryRequest::new("BTC", 0)
                .end_time(10)
                .limit(PERP_PRICE_HISTORY_ROW_LIMIT + 1),
        ] {
            assert!(HistorySubdivision::new(&request).next_range().is_err());
        }

        let request = PerpPriceHistoryRequest::new("BTC", i64::MIN)
            .end_time(i64::MAX)
            .limit(2);
        let error = accept_one(
            &request,
            json!([
                row("BTC", "hyperliquid", i64::MIN),
                row("BTC", "hyperliquid", i64::MAX)
            ]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("overflows"));
    }

    #[test]
    fn by_id_rejects_empty_and_over_cap() {
        assert!(require_outcome_ids(&[]).is_err());
        let too_many: Vec<u64> = (0..101).collect();
        let error = require_outcome_ids(&too_many).unwrap_err();
        assert!(error.to_string().contains("at most 100"));
        let max: Vec<u64> = (0..100).collect();
        assert!(require_outcome_ids(&max).is_ok());
        assert!(require_outcome_ids(&[1]).is_ok());
    }

    fn question(id: i64) -> Value {
        json!({"questionId": id, "namedOutcomes": [], "settledNamedOutcomes": []})
    }

    fn outcomes(ids: &[i64]) -> Vec<Value> {
        ids.iter().map(|id| json!({"outcomeId": id})).collect()
    }

    #[test]
    fn walk_unions_pages_and_dedups_questions() {
        let mut walk = RegisteredWalkState::new("out");
        let first = walk.next_payload().unwrap().unwrap();
        assert_eq!(
            first,
            json!({"type": "registeredOutcomes", "venue": "out", "limit": 100})
        );
        walk.accept(json!({
            "outcomes": outcomes(&[14813, 13930]),
            "questions": [question(483), question(463)],
            "hasMore": true, "cursor": "13932"
        }))
        .unwrap();
        let second = walk.next_payload().unwrap().unwrap();
        assert_eq!(
            second,
            json!({"type": "registeredOutcomes", "venue": "out", "limit": 100, "cursor": "13932"})
        );
        walk.accept(json!({
            "outcomes": outcomes(&[13929]),
            "questions": [question(463), question(200)],
            "hasMore": false
        }))
        .unwrap();
        assert!(walk.next_payload().unwrap().is_none());
        let walk = walk.finish();
        let ids = |rows: &[Value], key: &str| -> Vec<i64> {
            rows.iter().map(|r| r[key].as_i64().unwrap()).collect()
        };
        assert_eq!(ids(&walk.outcomes, "outcomeId"), vec![14813, 13930, 13929]);
        assert_eq!(ids(&walk.questions, "questionId"), vec![483, 463, 200]);
    }

    #[test]
    fn walk_repeated_cursor_fails_closed() {
        let mut walk = RegisteredWalkState::new("out");
        let page = || json!({"outcomes": [], "questions": [], "hasMore": true, "cursor": "7"});
        walk.next_payload().unwrap();
        walk.accept(page()).unwrap();
        walk.next_payload().unwrap();
        let error = walk.accept(page()).unwrap_err();
        assert!(error.to_string().contains("repeated cursor"));
    }

    #[test]
    fn walk_requires_questions_list() {
        let mut walk = RegisteredWalkState::new("out");
        walk.next_payload().unwrap();
        assert!(walk.accept(json!({"outcomes": []})).is_err());
    }

    #[test]
    fn by_id_batches_120_ids_into_three_requests() {
        let outcome_ids: Vec<i64> = (1..=100).collect();
        let question_ids: Vec<i64> = (401..=420).collect();
        let payloads = settled_by_id_payloads(&outcome_ids, &question_ids);
        assert_eq!(payloads.len(), 3);
        let count = |p: &Value, key: &str| p.get(key).and_then(Value::as_array).map_or(0, Vec::len);
        assert_eq!(count(&payloads[0], "outcome_ids"), 50);
        assert!(payloads[0].get("question_ids").is_none());
        assert_eq!(count(&payloads[1], "outcome_ids"), 50);
        assert!(payloads[2].get("outcome_ids").is_none());
        assert_eq!(count(&payloads[2], "question_ids"), 20);
        assert!(payloads.iter().all(|p| p["type"] == "settledOutcomesById"
            && count(p, "outcome_ids") + count(p, "question_ids") <= SETTLED_BY_ID_BATCH));
    }

    #[test]
    fn by_id_mixes_kinds_in_one_batch_dedups_and_skips_empty() {
        assert!(settled_by_id_payloads(&[], &[]).is_empty());
        assert_eq!(
            settled_by_id_payloads(&[7, 7, 8], &[450, 450]),
            vec![
                json!({"type": "settledOutcomesById", "outcome_ids": [7, 8], "question_ids": [450]})
            ]
        );
        assert_eq!(
            settled_by_id_payloads(&[], &[450, 400, 483]),
            vec![json!({"type": "settledOutcomesById", "question_ids": [450, 400, 483]})]
        );
    }

    #[test]
    fn by_id_merges_responses() {
        let mut merged = SettledById::default();
        merged
            .accept(json!({
                "outcomes": outcomes(&[12702, 12703]),
                "questions": [question(450)],
                "hasMore": false
            }))
            .unwrap();
        merged
            .accept(json!({"outcomes": outcomes(&[12703, 1]), "questions": [question(450)], "hasMore": false}))
            .unwrap();
        merged
            .accept(json!({"outcomes": [], "questions": [], "hasMore": false}))
            .unwrap();
        assert_eq!(merged.outcomes.len(), 3);
        assert_eq!(merged.questions.len(), 1);
        assert!(merged
            .accept(json!({"outcomes": [], "questions": [], "hasMore": true}))
            .is_err());
    }

    #[test]
    fn outcomes_list_requires_outcomes_key() {
        assert!(require_outcomes_list(&json!({"questions": []}), "settledOutcomes").is_err());
        assert!(require_outcomes_list(&json!({"outcomes": []}), "settledOutcomes").is_ok());
    }

    #[derive(Clone, Default)]
    struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    async fn serve_once(status_line: &'static str, body: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 {status_line}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        base
    }

    #[tokio::test]
    async fn failed_price_history_logs_the_upstream_cause() {
        let base = serve_once("503 Service Unavailable", "upstream unavailable").await;
        let client = Client::with_base(base, "key".into()).unwrap();
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let request = PerpPriceHistoryRequest::new("HYPE", 0).end_time(1_000);
        assert!(client
            .perp_price_history_with_height(&request)
            .await
            .is_err());

        let out = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        let line: Value = out
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|line| line["fields"]["message"] == "upstream.fail")
            .expect("upstream.fail logged");
        assert_eq!(line["level"], "WARN");
        assert_eq!(line["fields"]["upstream"], "hydromancer");
        assert_eq!(line["fields"]["operation"], "perpPriceHistoryByTime");
        let error = line["fields"]["error"].as_str().unwrap();
        assert!(error.contains("503"), "{error}");
        assert!(error.contains("upstream unavailable"), "{error}");
    }

    const NO_JITTER: RateLimitRetry = RateLimitRetry {
        max_retries: 3,
        budget: Duration::from_secs(90),
        max_jitter: Duration::ZERO,
    };

    const LIMITED: &str = "429 Too Many Requests\r\nretry-after: 0\r\nx-ratelimit-remaining: 0\r\n\r\n{\"code\":\"rate_limited\",\"correlationId\":\"AB12\"}";
    const OK: &str = "200 OK\r\ncontent-type: application/json\r\n\r\n{\"ok\":true}";

    /// Answers the n-th request with `script[n]` ("status\r\nheaders\r\n\r\nbody");
    /// counts requests.
    async fn serve_script(
        script: &'static [&'static str],
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let served = count.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let n = served.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 8192];
                let _ = socket.read(&mut buf).await;
                let (head, body) = script[n.min(script.len() - 1)]
                    .split_once("\r\n\r\n")
                    .unwrap();
                let response = format!(
                    "HTTP/1.1 {head}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (base, count)
    }

    fn requests(count: &std::sync::atomic::AtomicUsize) -> usize {
        count.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test]
    async fn a_rate_limited_call_is_retried_and_succeeds() {
        let (base, count) = serve_script(&[LIMITED, OK]).await;
        let client = Client::with_base(base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let value = client.info(json!({"type": "apiUsage"})).await.unwrap();
        assert_eq!(value, json!({"ok": true}));
        assert_eq!(requests(&count), 2);
    }

    #[tokio::test]
    async fn rate_limit_retries_stop_at_the_maximum() {
        let (base, count) = serve_script(&[LIMITED]).await;
        let client = Client::with_base(base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let error = client
            .info(json!({"type": "apiUsage"}))
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(requests(&count), 4);
        assert!(error.contains("429"), "{error}");
        assert!(error.contains("correlation AB12"), "{error}");
    }

    #[tokio::test]
    async fn a_wait_beyond_the_budget_fails_at_once() {
        const LONG: &str = "429 Too Many Requests\r\nretry-after: 120\r\n\r\n{}";
        let (base, count) = serve_script(&[LONG, OK]).await;
        let client = Client::with_base(base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            client.info(json!({"type": "apiUsage"})),
        )
        .await
        .expect("no 120s wait");
        assert!(result.is_err());
        assert_eq!(requests(&count), 1);
    }

    #[tokio::test]
    async fn a_server_error_is_not_retried_and_logs_an_error() {
        const DOWN: &str = "503 Service Unavailable\r\nx-ratelimit-limit: 20000\r\nx-ratelimit-remaining: 19990\r\nx-ratelimit-cost: 10\r\n\r\n{\"error\":\"down\",\"correlationId\":\"CD34\"}";
        let (base, count) = serve_script(&[DOWN, OK]).await;
        let client = Client::with_base(base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        assert!(client
            .info(json!({"type": "perpPriceHistoryByTime"}))
            .await
            .is_err());
        assert_eq!(requests(&count), 1);

        let out = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        let line: Value = out
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|line| line["fields"]["message"] == "hydromancer.http_error")
            .expect("hydromancer.http_error logged");
        assert_eq!(line["level"], "ERROR");
        let fields = &line["fields"];
        assert_eq!(fields["operation"], "perpPriceHistoryByTime");
        assert_eq!(fields["status"], 503);
        assert_eq!(fields["attempt"], 1);
        assert_eq!(fields["correlation_id"], "CD34");
        assert_eq!(fields["ratelimit_limit"], "20000");
        assert_eq!(fields["ratelimit_remaining"], "19990");
        assert_eq!(fields["ratelimit_cost"], "10");
        assert!(fields.get("retry_in_ms").is_none(), "{fields}");
    }

    type Seen = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;

    /// Answers every `/info` POST with `reply(body)`; records each body.
    async fn serve_info(reply: fn(&Value) -> Value) -> (String, Seen) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen = Seen::default();
        let log = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let log = log.clone();
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 8192];
                    let body = loop {
                        let n = socket.read(&mut buf).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).to_string();
                        let Some(split) = text.find("\r\n\r\n") else {
                            continue;
                        };
                        let length = text[..split]
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().ok())?
                            })
                            .unwrap_or(0);
                        if raw.len() >= split + 4 + length {
                            break serde_json::from_slice::<Value>(
                                &raw[split + 4..split + 4 + length],
                            )
                            .unwrap();
                        }
                    };
                    let response = reply(&body).to_string();
                    log.lock().unwrap().push(body);
                    let http = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                        response.len()
                    );
                    socket.write_all(http.as_bytes()).await.unwrap();
                });
            }
        });
        (base, seen)
    }

    fn outcome(id: u64, description: &str) -> Value {
        json!({"outcomeId": id, "deployerVenue": "out", "name": "template:sportsContestParticipant2",
               "description": description, "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
               "quoteToken": "0", "deployerFeeScale": "1"})
    }

    #[tokio::test]
    async fn matching_meta_sends_the_filters_and_fetches_question_members() {
        let (base, seen) = serve_info(|body| match body["type"].as_str().unwrap() {
            "registeredOutcomes" => json!({
                "outcomes": [outcome(33723, "participant:Belgium")],
                "questions": [{"questionId": 635, "deployerVenue": "out", "name": "template:sportsContestResult",
                    "description": "d", "fallbackOutcome": 33722, "namedOutcomes": [33723, 33724, 33725],
                    "settledNamedOutcomes": []}],
                "hasMore": false
            }),
            "registeredOutcomesById" => json!({
                "outcomes": [outcome(33722, "other"), outcome(33723, "participant:Belgium"),
                             outcome(33724, "participant:Italy"), outcome(33725, "participant:draw")],
                "questions": [], "hasMore": false
            }),
            other => panic!("unexpected {other}"),
        })
        .await;
        let client = Client::with_base(base, "key".into()).unwrap();
        let meta = client
            .outcome_meta_matching("out", "participant:Belgium", None)
            .await
            .unwrap()
            .unwrap();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen[0]["venue"], "out");
        assert!(seen[0].get("name").is_none());
        assert_eq!(seen[0]["search"], "participant:Belgium");
        assert_eq!(seen[0]["limit"], 100);
        assert_eq!(
            seen[1],
            json!({"type": "registeredOutcomesById", "question_ids": [635]})
        );
        let ids: Vec<u64> = meta["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["outcome"].as_u64().unwrap())
            .collect();
        assert_eq!(ids, vec![33722, 33723, 33724, 33725]);
        assert_eq!(
            meta["questions"][0]["namedOutcomes"],
            json!([33723, 33724, 33725])
        );
    }

    #[tokio::test]
    async fn matching_meta_without_questions_makes_one_call() {
        let (base, seen) = serve_info(|_| {
            json!({
                "outcomes": [outcome(1, "threshold:1932.4")], "questions": [], "hasMore": false
            })
        })
        .await;
        let client = Client::with_base(base, "key".into()).unwrap();
        let meta = client
            .outcome_meta_matching("out", "threshold:1932.4", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(meta["outcomes"].as_array().unwrap().len(), 1);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    /// A matched row Hyperliquid's shape cannot hold is a read identity
    /// cannot trust, not a row to drop.
    #[tokio::test]
    async fn matching_meta_is_none_when_a_hit_cannot_be_rendered() {
        let (base, _) = serve_info(|_| {
            let mut broken = outcome(2, "threshold:1932.4");
            broken.as_object_mut().unwrap().remove("quoteToken");
            json!({"outcomes": [outcome(1, "threshold:1932.4"), broken], "questions": [], "hasMore": false})
        })
        .await;
        let client = Client::with_base(base, "key".into()).unwrap();
        assert_eq!(
            client
                .outcome_meta_matching("out", "threshold:1932.4", None)
                .await
                .unwrap(),
            None
        );
    }

    /// A page that does not hold every hit cannot prove a match unique.
    #[tokio::test]
    async fn matching_meta_is_none_when_hits_overflow_one_page() {
        for has_more in [json!(true), Value::Null] {
            let (base, _) = if has_more == json!(true) {
                serve_info(
                    |_| json!({"outcomes": [], "questions": [], "hasMore": true, "cursor": "c"}),
                )
                .await
            } else {
                serve_info(|_| json!({"outcomes": [], "questions": []})).await
            };
            let client = Client::with_base(base, "key".into()).unwrap();
            assert_eq!(
                client
                    .outcome_meta_matching("out", "x:y", None)
                    .await
                    .unwrap(),
                None
            );
        }
    }
}
