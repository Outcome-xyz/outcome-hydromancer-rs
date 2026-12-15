//! The async client.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::retry::RateLimitRetry;
use super::{
    ExecutionHistoryRequest, Plan, RawExchange, RawResponse, Settings, plans, request_kind,
};
use crate::books::{L4BookRequest, snapshot_payload};
use crate::candles::Candle;
use crate::error::{Error, Result};
use crate::network::Network;
use crate::observe::Observer;
use crate::outcomes::{Outcomes, OutcomesPage, Venue};
use crate::prices::{
    OraclePriceHistoryRequest, OraclePriceRow, PerpPriceHistoryRequest, PerpPriceRow, PriceHistory,
};

/// Async client for Hydromancer's `/info` endpoint, authenticated with a
/// bearer API key. Rate-limited (429) requests are retried per
/// [`RateLimitRetry`]; nothing else is retried. `BlockingClient` (the
/// `blocking` feature) has the same methods without `async`.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    settings: Settings,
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

    /// Client for `network`, with the key from the `HYDROMANCER_API_KEY`
    /// environment variable ([`API_KEY_ENV`](crate::network::API_KEY_ENV)).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when the variable is unset or blank,
    /// [`Error::Http`] when the HTTP client cannot be built.
    pub fn from_env(network: Network) -> Result<Self> {
        Self::new(network, super::key_from_env()?)
    }

    /// Client for another deployment of the API, such as a proxy or a mock
    /// server. `api_base` has no trailing `/info`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when `key` is empty, [`Error::Http`] when the
    /// HTTP client cannot be built.
    pub fn with_base(api_base: &str, key: String) -> Result<Self> {
        let settings = Settings::new(api_base, key)?;
        Ok(Self {
            http: build(settings.timeout)?,
            settings,
        })
    }

    /// Report each attempt and each failed read to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn Observer>) -> Self {
        self.settings.observer = observer;
        self
    }

    /// Replace the rate-limit retry policy.
    #[must_use]
    pub fn with_retry(mut self, retry: RateLimitRetry) -> Self {
        self.settings.retry = retry;
        self
    }

    /// Replace the default 20-second bound on one request, which covers
    /// connecting through reading the whole body. Retries get their own.
    ///
    /// # Errors
    ///
    /// [`Error::Http`] when the HTTP client cannot be rebuilt.
    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.http = build(timeout)?;
        self.settings.timeout = timeout;
        Ok(self)
    }

    /// Replace the default 8 MiB cap on one response body. A larger
    /// response fails with [`Error::ResponseTooLarge`].
    #[must_use]
    pub fn with_response_limit(mut self, max_bytes: u64) -> Self {
        self.settings.response_limit = max_bytes;
        self
    }

    /// Set an absolute deadline for requests and enabled retries on this client.
    /// Use a clone to apply a deadline to one operation.
    #[must_use]
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.settings.deadline = Some(deadline);
        self
    }

    /// Send one JSON request and return the final attempt's status, header,
    /// and exact bodies. The client's deadline, response limit, and 429
    /// retry policy apply. Use [`RateLimitRetry::none`] to retain every attempt.
    ///
    /// # Errors
    ///
    /// Returns an error when serialization, transport, or the configured
    /// deadline or response limit prevents a complete receipt. A response
    /// containing a credential echo is withheld.
    pub async fn info_raw(&self, payload: &Value) -> Result<RawResponse> {
        let kind = request_kind(payload);
        let request = serde_json::to_vec(payload)?;
        self.send(kind, &request)
            .await
            .and_then(|(raw, _)| raw.receipt(request, &self.settings.key))
            .map_err(|error| self.settings.failed(kind, error))
    }

    /// Send any `/info` body and return the decoded response. The typed
    /// methods below are built on this.
    ///
    /// # Errors
    ///
    /// [`Error::Status`] for a non-2xx response after any retries,
    /// [`Error::Timeout`], [`Error::ResponseTooLarge`], [`Error::Http`] when
    /// the request fails, [`Error::Json`] when the body is not JSON.
    pub async fn info(&self, payload: &Value) -> Result<Value> {
        let kind = request_kind(payload);
        let request = serde_json::to_vec(payload)?;
        self.send(kind, &request)
            .await
            .and_then(|(raw, failure)| match failure {
                Some(failure) => Err(failure.into_error()),
                None => Ok(serde_json::from_slice(&raw.body)?),
            })
            .map_err(|error| self.settings.failed(kind, error))
    }

    /// Every venue from `outcomeVenuesOverview`, active or not.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info); [`Error::Json`] when the body is not a venue list.
    pub async fn outcome_venues(&self) -> Result<Vec<Venue>> {
        self.run(plans::venues()).await
    }

    /// One page of registered (unsettled) outcomes, newest first, optionally
    /// for one venue. `limit` is at most 100; for every page use
    /// [`all_registered_outcomes`](Self::all_registered_outcomes).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for a `limit` outside 1..=100; otherwise as
    /// [`info`](Self::info), and [`Error::Json`] when the body is not an
    /// outcomes page.
    pub async fn registered_outcomes(
        &self,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<OutcomesPage> {
        self.run(plans::outcomes_page("registeredOutcomes", venue, limit)?)
            .await
    }

    /// One page of settled outcomes, newest first, optionally for one venue.
    ///
    /// # Errors
    ///
    /// As [`registered_outcomes`](Self::registered_outcomes).
    pub async fn settled_outcomes(
        &self,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<OutcomesPage> {
        self.run(plans::outcomes_page("settledOutcomes", venue, limit)?)
            .await
    }

    /// Every registered (unsettled) outcome and question, optionally for one
    /// venue, following the cursor through every page.
    ///
    /// # Errors
    ///
    /// As [`registered_outcomes`](Self::registered_outcomes), plus
    /// [`Error::Incomplete`] past 50 pages and [`Error::UnexpectedResponse`]
    /// when the server repeats a cursor.
    pub async fn all_registered_outcomes(&self, venue: Option<&str>) -> Result<Outcomes> {
        self.run(plans::all_registered(venue)).await
    }

    /// Registered outcomes by id, and the questions with their members by
    /// question id. Any number of ids; they are batched under the endpoint's
    /// cap of 100 and each row is returned once.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info), plus [`Error::Json`] when a body is not an
    /// outcomes page and [`Error::Incomplete`] when a batch reports `hasMore`.
    pub async fn registered_outcomes_by_id(
        &self,
        outcome_ids: &[u64],
        question_ids: &[u64],
    ) -> Result<Outcomes> {
        self.run(plans::registered_by_id(outcome_ids, question_ids))
            .await
    }

    /// Settled outcomes by id, and settled questions with their members by
    /// question id, batched 50 ids a request. Ids Hydromancer has no settled
    /// row for are absent from the result.
    ///
    /// # Errors
    ///
    /// As [`registered_outcomes_by_id`](Self::registered_outcomes_by_id).
    pub async fn settled_outcomes_by_id(
        &self,
        outcome_ids: &[u64],
        question_ids: &[u64],
    ) -> Result<Outcomes> {
        self.run(plans::settled_by_id(outcome_ids, question_ids))
            .await
    }

    /// Fetch an independent binary `l4Book` snapshot. Pass the successful
    /// receipt's body to [`L4Snapshot::decode`](crate::books::L4Snapshot::decode).
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`].
    pub async fn l4_book(&self, request: &L4BookRequest) -> Result<RawResponse> {
        self.info_raw(&snapshot_payload(request)).await
    }

    /// Latest order status by account and order ID. Retain the receipt
    /// and call [`RawResponse::order_status`] to check the returned ID.
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`], or an invalid account or order ID.
    pub async fn order_status_by_oid(&self, user: &str, oid: u64) -> Result<RawResponse> {
        self.info_raw(&super::executions::order_status_payload(user, oid)?)
            .await
    }

    /// One registered by-id request with `kind: "all"`, returned as a receipt.
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`], or [`Error::InvalidRequest`] for an empty or
    /// oversized batch.
    pub async fn registered_outcomes_by_id_raw(
        &self,
        outcome_ids: &[u64],
        question_ids: &[u64],
    ) -> Result<RawResponse> {
        self.info_raw(&super::by_id_raw_payload(
            "registeredOutcomesById",
            super::REGISTERED_BY_ID_BATCH,
            outcome_ids,
            question_ids,
        )?)
        .await
    }

    /// One settled by-id request with `kind: "all"`, returned as a receipt.
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`], or [`Error::InvalidRequest`] for an empty or
    /// oversized batch.
    pub async fn settled_outcomes_by_id_raw(
        &self,
        outcome_ids: &[u64],
        question_ids: &[u64],
    ) -> Result<RawResponse> {
        self.info_raw(&super::by_id_raw_payload(
            "settledOutcomesById",
            super::SETTLED_BY_ID_BATCH,
            outcome_ids,
            question_ids,
        )?)
        .await
    }

    /// One trade history page with its exact request and response bytes.
    /// Use [`ExecutionHistoryRequest::decode_trades`] to read the next token.
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`], or [`Error::InvalidRequest`] for invalid bounds.
    pub async fn trades_by_time(&self, request: &ExecutionHistoryRequest) -> Result<RawResponse> {
        self.info_raw(&request.payload("tradesByTime")?).await
    }

    /// One fill history page with its exact request and response bytes.
    /// Use [`ExecutionHistoryRequest::decode_fills`] to read the next token.
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`], or [`Error::InvalidRequest`] for invalid bounds.
    pub async fn fills_by_time(&self, request: &ExecutionHistoryRequest) -> Result<RawResponse> {
        self.info_raw(&request.payload("fillsByTime")?).await
    }

    /// One perp price history page as a receipt. The caller chooses the next
    /// time range and retains the original response.
    ///
    /// # Errors
    ///
    /// As [`Self::info_raw`], or [`Error::InvalidRequest`] for invalid bounds.
    pub async fn perp_price_history_raw(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<RawResponse> {
        self.info_raw(&super::history::perp_history_raw_payload(request)?)
            .await
    }

    /// `candleSnapshot` buckets of `coin` at `interval` (such as `1m` or
    /// `1h`) between `start_ms` and `end_ms`. Outcome sides are coins like
    /// `#28510`.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info); [`Error::Json`] when the body is not a candle list.
    pub async fn candle_snapshot(
        &self,
        coin: &str,
        interval: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<Candle>> {
        self.run(plans::candles(coin, interval, start_ms, end_ms))
            .await
    }

    /// Every accepted oracle round of one coin in the requested range. A
    /// range that fills a page is split until every page is short, so the
    /// rows are complete or the call fails.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info), plus [`Error::InvalidRequest`] for a limit
    /// outside 1..=2000 or an empty range, [`Error::Incomplete`] when the
    /// range cannot be proven complete within 64 requests, and
    /// [`Error::UnexpectedResponse`] when a row is for another coin.
    pub async fn perp_price_history(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<PriceHistory<PerpPriceRow>> {
        self.run(plans::perp_history(request)).await
    }

    /// [`perp_price_history`](Self::perp_price_history), reporting the
    /// percent of a bounded range fetched after every page.
    ///
    /// # Errors
    ///
    /// As [`perp_price_history`](Self::perp_price_history).
    pub async fn perp_price_history_with_progress(
        &self,
        request: &PerpPriceHistoryRequest,
        progress: &(dyn Fn(u8) + Send + Sync),
    ) -> Result<PriceHistory<PerpPriceRow>> {
        self.run_with_progress(plans::perp_history(request), progress)
            .await
    }

    /// Every oracle update of one coin between the request's bounds, split
    /// like [`perp_price_history`](Self::perp_price_history).
    ///
    /// # Errors
    ///
    /// As [`perp_price_history`](Self::perp_price_history).
    pub async fn oracle_price_history(
        &self,
        request: &OraclePriceHistoryRequest,
    ) -> Result<Vec<OraclePriceRow>> {
        Ok(self.run(plans::oracle_history(request)).await?.rows)
    }

    async fn run<P: Plan + Send>(&self, plan: P) -> Result<P::Output> {
        self.run_with_progress(plan, &|_| {}).await
    }

    async fn run_with_progress<P: Plan + Send>(
        &self,
        mut plan: P,
        progress: &(dyn Fn(u8) + Send + Sync),
    ) -> Result<P::Output> {
        let kind = plan.kind();
        let failed = |error| self.settings.failed(kind, error);
        while let Some(payload) = plan.next().map_err(failed)? {
            let response = self.info(&payload).await?;
            plan.accept(response).map_err(failed)?;
            if let Some(percent) = plan.progress() {
                progress(percent);
            }
        }
        plan.finish().map_err(failed)
    }

    async fn send(
        &self,
        kind: &str,
        request: &[u8],
    ) -> Result<(RawExchange, Option<super::HttpFailure>)> {
        let started = Instant::now();
        let mut retries = 0u32;
        loop {
            let attempt = Instant::now();
            let response = self.exchange(request).await;
            let (raw, failure) = self.settings.settle(kind, attempt, response)?;
            let Some(failure) = failure else {
                return Ok((raw, None));
            };
            let delay = self
                .settings
                .retry_delay(&failure, retries, started.elapsed());
            failure.log(kind, retries.saturating_add(1), delay);
            let Some(delay) = delay else {
                return Ok((raw, Some(failure)));
            };
            drop(raw);
            tokio::time::sleep(delay).await;
            retries += 1;
        }
    }

    async fn exchange(&self, request: &[u8]) -> Result<RawExchange> {
        let mut response = self
            .http
            .post(&self.settings.info_url)
            .bearer_auth(&self.settings.key)
            .timeout(self.settings.attempt_timeout()?)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(request.to_vec())
            .send()
            .await?;
        let limit = self.settings.response_limit;
        if response
            .content_length()
            .is_some_and(|length| length > limit)
        {
            return Err(Error::ResponseTooLarge { limit });
        }
        let status = response.status();
        let headers = response.headers().clone();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if u64::try_from(body.len().saturating_add(chunk.len())).unwrap_or(u64::MAX) > limit {
                return Err(Error::ResponseTooLarge { limit });
            }
            body.extend_from_slice(&chunk);
        }
        Ok(RawExchange {
            status,
            headers,
            body,
        })
    }
}

fn build(timeout: Duration) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .user_agent(concat!(
            env!("CARGO_PKG_NAME"),
            "/",
            env!("CARGO_PKG_VERSION")
        ))
        .use_preconfigured_tls(crate::tls::client_config())
        .build()?)
}

#[cfg(feature = "hyperliquid-compat")]
impl Client {
    /// Hyperliquid-shaped `outcomeMeta` for `venue`, rendered from every
    /// registered page plus the venue's `deployers[]` entry. Rows the shape
    /// cannot hold are left out; see [`crate::compat`].
    ///
    /// # Errors
    ///
    /// As [`all_registered_outcomes`](Self::all_registered_outcomes).
    pub async fn outcome_meta(&self, venue: &str) -> Result<Value> {
        self.run(plans::outcome_meta(venue, false)).await
    }

    /// [`outcome_meta`](Self::outcome_meta), failing instead of leaving a
    /// row out: for counts, which must include every live outcome.
    ///
    /// # Errors
    ///
    /// As [`outcome_meta`](Self::outcome_meta), plus [`Error::Incomplete`]
    /// when a row cannot be rendered.
    pub async fn complete_outcome_meta(&self, venue: &str) -> Result<Value> {
        self.run(plans::outcome_meta(venue, true)).await
    }

    /// A narrowed `outcomeMeta` for `venue` (see
    /// [`outcome_meta_since`](crate::compat::outcome_meta_since)): the
    /// registered outcomes whose text contains `search`, registered at or
    /// after `registered_since` (chain ms) when given, plus the questions
    /// listing any of them with all their members. Hydromancer's `search` is
    /// a case-insensitive substring match. `None` when the read cannot prove
    /// it holds every match (one page cannot hold them all, a row was left
    /// out, or a row is undated): read the whole venue with
    /// [`outcome_meta`](Self::outcome_meta) instead.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info), plus [`Error::UnexpectedResponse`] when a
    /// body lacks its outcomes list.
    pub async fn outcome_meta_matching(
        &self,
        venue: &str,
        search: &str,
        registered_since: Option<i64>,
    ) -> Result<Option<Value>> {
        self.run(plans::outcome_meta_since(venue, search, registered_since))
            .await
    }

    /// Hyperliquid-shaped `settledOutcome`: `null` while Hydromancer has no
    /// settled row for `outcome`.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info), plus [`Error::UnexpectedResponse`] when the
    /// body lacks its outcomes list.
    pub async fn settled_outcome(&self, outcome: u64) -> Result<Value> {
        self.run(plans::settled_outcome(outcome)).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;
    use crate::observe::CallResult;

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

    #[derive(Clone, Default)]
    struct Recorder {
        calls: Arc<Mutex<Vec<(String, CallResult)>>>,
        failures: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl Recorder {
        fn calls(&self) -> Vec<(String, CallResult)> {
            self.calls.lock().unwrap().clone()
        }
        fn failures(&self) -> Vec<(String, String)> {
            self.failures.lock().unwrap().clone()
        }
    }

    impl Observer for Recorder {
        fn on_call(&self, call: &crate::observe::Call<'_>) {
            self.calls
                .lock()
                .unwrap()
                .push((call.kind.to_string(), call.result));
        }
        fn on_failure(&self, operation: &str, error: &(dyn std::error::Error + 'static)) {
            let mut text = error.to_string();
            let mut source = error.source();
            while let Some(cause) = source {
                text.push_str(": ");
                text.push_str(&cause.to_string());
                source = cause.source();
            }
            self.failures
                .lock()
                .unwrap()
                .push((operation.to_string(), text));
        }
    }

    fn observed(base: &str, recorder: &Recorder) -> Client {
        Client::with_base(base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER)
            .with_observer(Arc::new(recorder.clone()))
    }

    #[tokio::test]
    async fn failed_price_history_reports_the_upstream_cause() {
        let base = serve_once("503 Service Unavailable", "upstream unavailable").await;
        let recorder = Recorder::default();
        let client = observed(&base, &recorder);

        let request = PerpPriceHistoryRequest::new("HYPE", 0).end_time(1_000);
        assert!(client.perp_price_history(&request).await.is_err());

        let failures = recorder.failures();
        let (operation, error) = failures.first().expect("failure observed");
        assert_eq!(operation, "perpPriceHistoryByTime");
        assert!(error.contains("503"), "{error}");
        assert!(error.contains("upstream unavailable"), "{error}");
    }

    #[tokio::test]
    async fn a_successful_call_is_observed_as_success() {
        let (base, _) = serve_script(&[OK]).await;
        let recorder = Recorder::default();
        observed(&base, &recorder)
            .info(&json!({"type": "apiUsage"}))
            .await
            .unwrap();
        assert_eq!(
            recorder.calls(),
            vec![("apiUsage".to_string(), CallResult::Success)]
        );
        assert_eq!(recorder.failures(), Vec::new());
    }

    #[tokio::test]
    async fn each_rate_limited_attempt_is_observed() {
        let (base, _) = serve_script(&[LIMITED, OK]).await;
        let recorder = Recorder::default();
        observed(&base, &recorder)
            .info(&json!({"type": "apiUsage"}))
            .await
            .unwrap();
        assert_eq!(
            recorder.calls(),
            vec![
                ("apiUsage".to_string(), CallResult::RateLimited),
                ("apiUsage".to_string(), CallResult::Success)
            ]
        );
    }

    #[tokio::test]
    async fn a_server_error_is_observed_as_failed_and_reported() {
        const DOWN: &str = "503 Service Unavailable\r\n\r\n{}";
        let (base, _) = serve_script(&[DOWN]).await;
        let recorder = Recorder::default();
        assert!(
            observed(&base, &recorder)
                .info(&json!({"type": "apiUsage"}))
                .await
                .is_err()
        );
        assert_eq!(
            recorder.calls(),
            vec![("apiUsage".to_string(), CallResult::Failed)]
        );
        assert_eq!(recorder.failures().len(), 1);
        assert_eq!(recorder.failures()[0].0, "apiUsage");
    }

    #[tokio::test]
    async fn a_refused_connection_is_observed_as_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let recorder = Recorder::default();
        assert!(
            observed(&base, &recorder)
                .info(&json!({"type": "apiUsage"}))
                .await
                .is_err()
        );
        assert_eq!(
            recorder.calls(),
            vec![("apiUsage".to_string(), CallResult::Failed)]
        );
        assert_eq!(recorder.failures().len(), 1);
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
        let client = Client::with_base(&base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let value = client.info(&json!({"type": "apiUsage"})).await.unwrap();
        assert_eq!(value, json!({"ok": true}));
        assert_eq!(requests(&count), 2);
    }

    #[tokio::test]
    async fn rate_limit_retries_stop_at_the_maximum() {
        let (base, count) = serve_script(&[LIMITED]).await;
        let client = Client::with_base(&base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let error = client
            .info(&json!({"type": "apiUsage"}))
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
        let client = Client::with_base(&base, "key".into())
            .unwrap()
            .with_retry(NO_JITTER);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            client.info(&json!({"type": "apiUsage"})),
        )
        .await
        .expect("no 120s wait");
        assert!(result.is_err());
        assert_eq!(requests(&count), 1);
    }

    type Seen = Arc<Mutex<Vec<Value>>>;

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

    #[cfg(feature = "hyperliquid-compat")]
    fn outcome(id: u64, description: &str) -> Value {
        json!({"outcomeId": id, "deployerVenue": "out", "name": "template:sportsContestParticipant2",
           "description": description, "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
           "quoteToken": "0", "deployerFeeScale": "1"})
    }

    #[cfg(feature = "hyperliquid-compat")]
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
        let client = Client::with_base(&base, "key".into()).unwrap();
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

    #[cfg(feature = "hyperliquid-compat")]
    #[tokio::test]
    async fn matching_meta_without_questions_makes_one_call() {
        let (base, seen) = serve_info(|_| {
            json!({
                "outcomes": [outcome(1, "threshold:1932.4")], "questions": [], "hasMore": false
            })
        })
        .await;
        let client = Client::with_base(&base, "key".into()).unwrap();
        let meta = client
            .outcome_meta_matching("out", "threshold:1932.4", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(meta["outcomes"].as_array().unwrap().len(), 1);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    /// A matched row Hyperliquid's shape cannot hold makes the match
    /// unprovable, not a row to drop.
    #[cfg(feature = "hyperliquid-compat")]
    #[tokio::test]
    async fn matching_meta_is_none_when_a_hit_cannot_be_rendered() {
        let (base, _) = serve_info(|_| {
        let mut broken = outcome(2, "threshold:1932.4");
        broken.as_object_mut().unwrap().remove("quoteToken");
        json!({"outcomes": [outcome(1, "threshold:1932.4"), broken], "questions": [], "hasMore": false})
    })
    .await;
        let client = Client::with_base(&base, "key".into()).unwrap();
        assert_eq!(
            client
                .outcome_meta_matching("out", "threshold:1932.4", None)
                .await
                .unwrap(),
            None
        );
    }

    /// A page that does not hold every hit cannot prove a match unique.
    #[cfg(feature = "hyperliquid-compat")]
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
            let client = Client::with_base(&base, "key".into()).unwrap();
            assert_eq!(
                client
                    .outcome_meta_matching("out", "x:y", None)
                    .await
                    .unwrap(),
                None
            );
        }
    }

    #[tokio::test]
    async fn typed_reads_decode_and_report_their_request_type() {
        let (base, seen) = serve_info(|body| match body["type"].as_str().unwrap() {
        "outcomeVenuesOverview" => json!({"venues": [{"venueName": "out", "deployer": "0x1", "isActive": true}]}),
        "settledOutcomesById" => json!({"outcomes": [{"outcomeId": 7, "settleFraction": "1"}], "questions": [], "hasMore": false}),
        "candleSnapshot" => json!([{"s": "#70", "i": "1h", "t": 1, "T": 2, "o": "0.5", "h": "0.6",
                                    "l": "0.4", "c": "0.55", "v": "3", "n": 2}]),
        other => panic!("unexpected {other}"),
    })
    .await;
        let recorder = Recorder::default();
        let client = observed(&base, &recorder);
        assert_eq!(client.outcome_venues().await.unwrap()[0].name, "out");
        let settled = client.settled_outcomes_by_id(&[7], &[]).await.unwrap();
        assert!(settled.outcomes[0].is_settled());
        assert_eq!(
            client.candle_snapshot("#70", "1h", 1, 2).await.unwrap()[0].close,
            "0.55"
        );
        let kinds: Vec<String> = recorder.calls().into_iter().map(|(kind, _)| kind).collect();
        assert_eq!(
            kinds,
            vec![
                "outcomeVenuesOverview",
                "settledOutcomesById",
                "candleSnapshot"
            ]
        );
        assert_eq!(
            seen.lock().unwrap()[1],
            json!({"type": "settledOutcomesById", "outcome_ids": [7]})
        );
    }

    #[tokio::test]
    async fn a_plan_error_is_reported_as_a_failure_of_its_request_type() {
        let (base, _) = serve_info(|_| {
            json!([{"time": 1, "blockNumber": 1, "dex": "hyperliquid",
                                           "coin": "ETH", "markPx": "1"}])
        })
        .await;
        let recorder = Recorder::default();
        let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(10);
        let error = observed(&base, &recorder)
            .perp_price_history(&request)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::UnexpectedResponse(_)), "{error}");
        assert_eq!(recorder.failures()[0].0, "perpPriceHistoryByTime");
    }

    #[tokio::test]
    async fn progress_is_reported_after_each_page_of_a_bounded_range() {
        let (base, _) = serve_info(|_| json!({"height": 1, "timestamp": 500, "prices": []})).await;
        let client = Client::with_base(&base, "key".into()).unwrap();
        let seen = Mutex::new(Vec::new());
        let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(100);
        let history = client
            .perp_price_history_with_progress(&request, &|percent| {
                seen.lock().unwrap().push(percent);
            })
            .await
            .unwrap();
        assert_eq!(history.observed_through_ms, Some(500));
        assert_eq!(*seen.lock().unwrap(), vec![100]);
    }

    #[tokio::test]
    async fn a_body_over_the_limit_fails_without_being_kept() {
        let (base, _) = serve_script(&[OK]).await;
        let recorder = Recorder::default();
        let error = observed(&base, &recorder)
            .with_response_limit(4)
            .info(&json!({"type": "apiUsage"}))
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::ResponseTooLarge { limit: 4 }),
            "{error}"
        );
        assert_eq!(
            recorder.calls(),
            vec![("apiUsage".to_string(), CallResult::Failed)]
        );
    }

    #[tokio::test]
    async fn a_slow_server_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let recorder = Recorder::default();
        let error = observed(&base, &recorder)
            .with_timeout(Duration::from_millis(100))
            .unwrap()
            .info(&json!({"type": "apiUsage"}))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Timeout), "{error}");
        assert_eq!(
            recorder.calls(),
            vec![("apiUsage".to_string(), CallResult::Timeout)]
        );
    }

    #[test]
    fn an_empty_key_is_rejected() {
        assert!(matches!(
            Client::new(crate::Network::Mainnet, String::new()),
            Err(Error::InvalidRequest(_))
        ));
    }
}
