//! Async Hydromancer info client (bearer-key auth). Routing decisions — such
//! as falling back to another data source when no key is configured — are
//! application policy and belong to the caller.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::error::{Error, Result};
use crate::net::Network;
use crate::observe::{CallResult, NoopObserver, Observer};
use crate::outcome_meta::{
    complete_outcome_meta, identity_meta, render_outcome_meta, render_settled_outcome,
};
use crate::retry::HttpFailure;
pub use crate::retry::RateLimitRetry;
use crate::types::{
    Candle, HydromancerOutcome, OutcomeTradeStats, OutcomeVenueOverview,
    PERP_PRICE_HISTORY_ROW_LIMIT, PerpPriceHistory, PerpPriceHistoryPage, PerpPriceHistoryRequest,
    PerpPriceRow, candle_snapshot_payload, first_named_member, outcome_venues_overview_payload,
    outcomes_by_id_payload, outcomes_list_payload, parse_candles, parse_hydromancer_outcomes,
    parse_outcome_venues_overview, parse_registered_outcome_stats, questions_by_id_payload,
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

/// Async client for Hydromancer's `/info` endpoint, authenticated with a
/// bearer API key. Rate-limited (429) requests are retried per
/// [`RateLimitRetry`]; nothing else is retried.
pub struct Client {
    http: reqwest::Client,
    info_url: String,
    key: String,
    retry: RateLimitRetry,
    observer: Arc<dyn Observer>,
}

impl Client {
    /// Client for `network`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when `key` is empty, [`Error::Http`] when the
    /// HTTP client cannot be built.
    pub fn new(network: Network, key: String) -> Result<Self> {
        Self::with_base(network.api_base(), key)
    }

    /// Client for another deployment of the API, such as a proxy or a mock
    /// server. `api_base` has no trailing `/info`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when `key` is empty, [`Error::Http`] when the
    /// HTTP client cannot be built.
    pub fn with_base(api_base: &str, key: String) -> Result<Self> {
        if key.trim().is_empty() {
            return Err(Error::InvalidRequest("API key is empty".into()));
        }
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .user_agent(concat!(
                    env!("CARGO_PKG_NAME"),
                    "/",
                    env!("CARGO_PKG_VERSION")
                ))
                .build()?,
            info_url: format!("{api_base}/info"),
            key,
            retry: RateLimitRetry::default(),
            observer: Arc::new(NoopObserver),
        })
    }

    #[must_use]
    /// Report calls and failures to `observer`.
    pub fn with_observer(mut self, observer: Arc<dyn Observer>) -> Self {
        self.observer = observer;
        self
    }

    #[must_use]
    /// Replace the rate-limit retry policy.
    pub fn with_retry(mut self, retry: RateLimitRetry) -> Self {
        self.retry = retry;
        self
    }

    /// Send any `/info` request and return the decoded body. The typed methods
    /// below are built on this.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON.
    pub async fn info(&self, payload: Value) -> Result<Value> {
        let operation = payload
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        self.send_info(&operation, payload)
            .await
            .inspect_err(|error| self.observer.failure(&operation, error))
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
                    CallResult::Timeout
                } else {
                    CallResult::Error
                };
                self.observer.call("info", result, started.elapsed());
                return Err(error.into());
            }
        };
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.text().await?;
        if !status.is_success() {
            let result = if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                CallResult::RateLimited
            } else {
                CallResult::Error
            };
            self.observer.call("info", result, started.elapsed());
            return Ok(Err(HttpFailure::new(status, &headers, &body)));
        }
        self.observer
            .call("info", CallResult::Success, started.elapsed());
        Ok(Ok(serde_json::from_str(&body)?))
    }

    /// Trading totals for the most recent registered outcomes, all venues.
    /// The endpoint caps at 100 rows and has no venue filter.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
    pub async fn registered_outcome_stats(
        &self,
    ) -> Result<std::collections::BTreeMap<u64, OutcomeTradeStats>> {
        let value = self
            .info(json!({"type": "registeredOutcomes", "limit": REGISTERED_OUTCOMES_LIMIT}))
            .await?;
        if value.get("outcomes").and_then(Value::as_array).is_none() {
            return Err(Error::UnexpectedResponse(
                "registeredOutcomes did not return an outcomes list".into(),
            ));
        }
        Ok(parse_registered_outcome_stats(&value))
    }

    /// Every venue from `outcomeVenuesOverview`.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
    pub async fn outcome_venues_overview(&self) -> Result<Vec<OutcomeVenueOverview>> {
        let value = self.info(outcome_venues_overview_payload()).await?;
        if value.get("venues").and_then(Value::as_array).is_none() {
            return Err(Error::UnexpectedResponse(
                "outcomeVenuesOverview did not return a venues list".into(),
            ));
        }
        Ok(parse_outcome_venues_overview(&value))
    }

    /// One page of registered (unsettled) outcomes, optionally for one venue.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
    pub async fn registered_outcomes(
        &self,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_list("registeredOutcomes", venue, limit).await
    }

    /// One page of settled outcomes, optionally for one venue.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
    pub async fn settled_outcomes(
        &self,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_list("settledOutcomes", venue, limit).await
    }

    /// Every `registeredOutcomes` page for one venue, raw rows unioned.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::Incomplete`] when the cursor walk runs past its page bound, or when the server repeats a cursor.
    pub async fn registered_outcomes_walk(&self, venue: &str) -> Result<RegisteredWalk> {
        let mut walk = RegisteredWalkState::new(venue);
        while let Some(payload) = walk.next_payload()? {
            walk.accept(self.info(payload).await?)?;
        }
        Ok(walk.finish())
    }

    /// Settled outcomes by id (at most 100).
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::InvalidRequest`] for an empty list or more than 100 ids.
    pub async fn settled_outcomes_by_id(&self, ids: &[u64]) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_by_id("settledOutcomesById", ids).await
    }

    /// `settledOutcomesById` for both id kinds, batched under the id cap.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::Incomplete`] when a batch reports `hasMore`.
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
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::Incomplete`] when the cursor walk runs past its page bound.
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
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::Incomplete`] when the cursor walk runs past its page bound.
    pub async fn outcome_meta(&self, venue: &str) -> Result<Value> {
        let pages = self.registered_outcome_pages(Some(venue)).await?;
        let overview = self.info(outcome_venues_overview_payload()).await?;
        if overview.get("venues").and_then(Value::as_array).is_none() {
            return Err(Error::UnexpectedResponse(
                "outcomeVenuesOverview did not return a venues list".into(),
            ));
        }
        Ok(render_outcome_meta(venue, &pages, &overview))
    }

    /// `outcome_meta`, failing when a row was left out: for counts, which
    /// must hold every live outcome.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::Incomplete`] when the cursor walk runs past its page bound, or when a row cannot be represented in the `outcomeMeta` shape.
    pub async fn complete_outcome_meta(&self, venue: &str) -> Result<Value> {
        let pages = self.registered_outcome_pages(Some(venue)).await?;
        let overview = self.info(outcome_venues_overview_payload()).await?;
        complete_outcome_meta(venue, &pages, &overview).ok_or_else(|| {
            Error::Incomplete("registeredOutcomes held a row outcomeMeta cannot hold".into())
        })
    }

    /// A narrowed `outcomeMeta` for `venue` (see
    /// [`identity_meta`]): the registered
    /// outcomes whose text contains `search`, registered at or after
    /// `registered_since` (chain ms) when given, plus the questions listing
    /// any of them with all their members. Hydromancer's `search` is a
    /// case-insensitive substring match, so every row whose text holds
    /// `search` is in the result. `None` when the read cannot prove that (one
    /// page cannot hold them all, a row was left out, or a row is undated):
    /// read the whole venue with [`outcome_meta`](Self::outcome_meta) instead.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when a request fails,
    /// [`Error::Json`] when a body is not JSON, [`Error::UnexpectedResponse`]
    /// when a body lacks the documented list.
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
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
    pub async fn settled_outcome(&self, outcome: u64) -> Result<Value> {
        let value = self
            .info(outcomes_by_id_payload("settledOutcomesById", &[outcome]))
            .await?;
        require_outcomes_list(&value, "settledOutcomesById")?;
        Ok(render_settled_outcome(outcome, &value))
    }

    /// First named member of an open question (its `registeredAt` is the
    /// question's: the question row itself carries none).
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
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
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::InvalidRequest`] for an empty list or more than 100 ids.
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
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list.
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
        Err(Error::Incomplete(format!(
            "registeredOutcomes did not end within {MAX_REGISTERED_OUTCOME_PAGES} pages"
        )))
    }

    /// Registered outcomes by id (at most 100).
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when it lacks the documented list, [`Error::InvalidRequest`] for an empty list or more than 100 ids.
    pub async fn registered_outcomes_by_id(&self, ids: &[u64]) -> Result<Vec<HydromancerOutcome>> {
        self.outcomes_by_id("registeredOutcomesById", ids).await
    }

    /// `candleSnapshot` buckets of `coin` at `interval` (such as `1m` or `1h`)
    /// between `start_ms` and `end_ms`.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::UnexpectedResponse`] when the body is not an array.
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
            return Err(Error::UnexpectedResponse(
                "candleSnapshot did not return an array".into(),
            ));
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
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::InvalidRequest`] for a limit outside 1..=2000, [`Error::Incomplete`] when the range cannot be proven complete within the subdivision bounds, [`Error::UnexpectedResponse`] when a row is for another coin.
    pub async fn perp_price_history(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<Vec<PerpPriceRow>> {
        Ok(self.perp_price_history_with_height(request).await?.rows)
    }

    /// `perp_price_history` plus the processed-block time Hydromancer reported
    /// (`includeHeight`), the proof that no later round is missing.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::InvalidRequest`] for a limit outside 1..=2000, [`Error::Incomplete`] when the range cannot be proven complete within the subdivision bounds, [`Error::UnexpectedResponse`] when a row is for another coin.
    pub async fn perp_price_history_with_height(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<PerpPriceHistory> {
        self.perp_price_history_with_progress(request, &|_| {})
            .await
    }

    /// `perp_price_history_with_height`, reporting the percent of a bounded
    /// range fetched after every page.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] or [`Error::Status`] when the request fails, [`Error::Json`] when the body is not JSON, [`Error::InvalidRequest`] for a limit outside 1..=2000, [`Error::Incomplete`] when the range cannot be proven complete within the subdivision bounds, [`Error::UnexpectedResponse`] when a row is for another coin.
    pub async fn perp_price_history_with_progress(
        &self,
        request: &PerpPriceHistoryRequest,
        progress: &(dyn Fn(u8) + Send + Sync),
    ) -> Result<PerpPriceHistory> {
        let mut history = HistorySubdivision::new(&request.clone().include_height());
        let local = |error: &Error| self.observer.failure("perp_price_history", error);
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
/// Raw `registeredOutcomes` rows for one venue across every page.
pub struct RegisteredWalk {
    /// Outcome rows as received.
    pub outcomes: Vec<Value>,
    /// Question rows, deduplicated by `questionId`.
    pub questions: Vec<Value>,
}

#[derive(Debug, Clone, Default, PartialEq)]
/// Raw `settledOutcomesById` rows across every batch.
pub struct SettledById {
    /// Outcome rows, deduplicated by `outcomeId`.
    pub outcomes: Vec<Value>,
    /// Question rows, deduplicated by `questionId`.
    pub questions: Vec<Value>,
}

impl SettledById {
    /// Outcome rows parsed as typed records.
    #[must_use]
    pub fn parsed_outcomes(&self) -> Vec<HydromancerOutcome> {
        parse_hydromancer_outcomes(&json!({ "outcomes": self.outcomes }))
    }

    fn accept(&mut self, value: Value) -> Result<()> {
        if value.get("hasMore").and_then(Value::as_bool) == Some(true) {
            return Err(Error::Incomplete(
                "settledOutcomesById reported hasMore".into(),
            ));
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
    seen: HashSet<String>,
    done: bool,
    pages: usize,
    walk: RegisteredWalk,
}

impl RegisteredWalkState {
    fn new(venue: &str) -> Self {
        Self {
            base: json!({"type": "registeredOutcomes", "venue": venue, "limit": REGISTERED_OUTCOMES_LIMIT}),
            cursor: None,
            seen: HashSet::default(),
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
            return Err(Error::Incomplete(format!(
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
                    return Err(Error::UnexpectedResponse(format!(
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
    let mut seen = HashSet::new();
    let outcomes = outcome_ids
        .iter()
        .filter(|id| seen.insert(**id))
        .map(|id| (true, *id));
    let mut seen = HashSet::new();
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
        return Err(Error::UnexpectedResponse(format!(
            "{endpoint} did not return an object"
        )));
    };
    let mut take = |key: &str| match map.remove(key) {
        Some(Value::Array(rows)) => Ok(rows),
        _ => Err(Error::UnexpectedResponse(format!(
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
        return Err(Error::UnexpectedResponse(format!(
            "{endpoint} did not return an outcomes list"
        )));
    }
    Ok(())
}

fn require_outcome_ids(ids: &[u64]) -> Result<()> {
    if ids.is_empty() {
        return Err(Error::InvalidRequest(
            "outcome_ids must not be empty".into(),
        ));
    }
    if ids.len() > REGISTERED_OUTCOMES_LIMIT {
        return Err(Error::InvalidRequest(format!(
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
/// fetch. Rows from the overlap between halves are kept, so a round can
/// appear twice; callers deduplicate (and can reject conflicting prices at
/// one timestamp).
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
        u8::try_from((done.saturating_mul(100) / span).clamp(0, 100)).ok()
    }

    fn next_range(&mut self) -> Result<Option<HistoryRange>> {
        let Some(range) = self.pending.pop() else {
            return Ok(None);
        };
        let limit = range.request.limit.unwrap_or(PERP_PRICE_HISTORY_ROW_LIMIT);
        if limit == 0 || limit > PERP_PRICE_HISTORY_ROW_LIMIT {
            return Err(Error::InvalidRequest(format!(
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
            return Err(Error::Incomplete(
                "history completeness could not be proven within bounded subdivision".into(),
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
            Error::Incomplete(format!(
                "perpPriceHistoryByTime for {} returned {rows} rows (limit {limit}); an unbounded range cannot be subdivided safely",
                range.request.coin,
            ))
        })?;
        let span = end.checked_sub(start).ok_or_else(|| {
            Error::InvalidRequest("history interval overflows the supported timestamp range".into())
        })?;
        let midpoint = start + span / 2;
        if midpoint <= start || midpoint >= end {
            return Err(Error::Incomplete(
                "history row limit reached in an indivisible interval".into(),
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
        return Err(Error::UnexpectedResponse(format!(
            "perpPriceHistoryByTime coin mismatch: requested {}, got {}",
            request.coin, row.coin
        )));
    }
    Ok((rows, observed))
}

#[cfg(test)]
mod tests;
