//! The blocking client: the async `Client` methods without `async`.

use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::retry::RateLimitRetry;
use super::{Plan, RawResponse, Settings, plans, request_kind};
use crate::candles::Candle;
use crate::error::{Error, Result};
use crate::network::Network;
use crate::observe::Observer;
use crate::outcomes::{Outcomes, OutcomesPage, Venue};
use crate::prices::{
    OraclePriceHistoryRequest, OraclePriceRow, PerpPriceHistoryRequest, PerpPriceRow, PriceHistory,
};

/// Blocking client for Hydromancer's `/info` endpoint, with the same methods
/// and behaviour as the async `Client` (`client` feature). Call it from a
/// thread that may block; inside an async runtime use `Client` or a
/// blocking task.
#[derive(Clone)]
pub struct BlockingClient {
    http: reqwest::blocking::Client,
    settings: Settings,
}

impl BlockingClient {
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

    /// Send any `/info` body and return the decoded response. The typed
    /// methods below are built on this.
    ///
    /// # Errors
    ///
    /// [`Error::Status`] for a non-2xx response after any retries,
    /// [`Error::Timeout`], [`Error::ResponseTooLarge`], [`Error::Http`] when
    /// the request fails, [`Error::Json`] when the body is not JSON.
    pub fn info(&self, payload: &Value) -> Result<Value> {
        let kind = request_kind(payload);
        self.send(kind, payload)
            .map_err(|error| self.settings.failed(kind, error))
    }

    /// Every venue from `outcomeVenuesOverview`, active or not.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info); [`Error::Json`] when the body is not a venue list.
    pub fn outcome_venues(&self) -> Result<Vec<Venue>> {
        self.run(plans::venues())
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
    pub fn registered_outcomes(&self, venue: Option<&str>, limit: usize) -> Result<OutcomesPage> {
        self.run(plans::outcomes_page("registeredOutcomes", venue, limit)?)
    }

    /// One page of settled outcomes, newest first, optionally for one venue.
    ///
    /// # Errors
    ///
    /// As [`registered_outcomes`](Self::registered_outcomes).
    pub fn settled_outcomes(&self, venue: Option<&str>, limit: usize) -> Result<OutcomesPage> {
        self.run(plans::outcomes_page("settledOutcomes", venue, limit)?)
    }

    /// Every registered (unsettled) outcome and question, optionally for one
    /// venue, following the cursor through every page.
    ///
    /// # Errors
    ///
    /// As [`registered_outcomes`](Self::registered_outcomes), plus
    /// [`Error::Incomplete`] past 50 pages and [`Error::UnexpectedResponse`]
    /// when the server repeats a cursor.
    pub fn all_registered_outcomes(&self, venue: Option<&str>) -> Result<Outcomes> {
        self.run(plans::all_registered(venue))
    }

    /// Registered outcomes by id, and the questions with their members by
    /// question id. Any number of ids; they are batched under the endpoint's
    /// cap of 100 and each row is returned once.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info), plus [`Error::Json`] when a body is not an
    /// outcomes page and [`Error::Incomplete`] when a batch reports `hasMore`.
    pub fn registered_outcomes_by_id(
        &self,
        outcome_ids: &[u64],
        question_ids: &[u64],
    ) -> Result<Outcomes> {
        self.run(plans::registered_by_id(outcome_ids, question_ids))
    }

    /// Settled outcomes by id, and settled questions with their members by
    /// question id, batched 50 ids a request. Ids Hydromancer has no settled
    /// row for are absent from the result.
    ///
    /// # Errors
    ///
    /// As [`registered_outcomes_by_id`](Self::registered_outcomes_by_id).
    pub fn settled_outcomes_by_id(
        &self,
        outcome_ids: &[u64],
        question_ids: &[u64],
    ) -> Result<Outcomes> {
        self.run(plans::settled_by_id(outcome_ids, question_ids))
    }

    /// `candleSnapshot` buckets of `coin` at `interval` (such as `1m` or
    /// `1h`) between `start_ms` and `end_ms`. Outcome sides are coins like
    /// `#28510`.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info); [`Error::Json`] when the body is not a candle list.
    pub fn candle_snapshot(
        &self,
        coin: &str,
        interval: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<Candle>> {
        self.run(plans::candles(coin, interval, start_ms, end_ms))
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
    pub fn perp_price_history(
        &self,
        request: &PerpPriceHistoryRequest,
    ) -> Result<PriceHistory<PerpPriceRow>> {
        self.run(plans::perp_history(request))
    }

    /// [`perp_price_history`](Self::perp_price_history), reporting the
    /// percent of a bounded range fetched after every page.
    ///
    /// # Errors
    ///
    /// As [`perp_price_history`](Self::perp_price_history).
    pub fn perp_price_history_with_progress(
        &self,
        request: &PerpPriceHistoryRequest,
        progress: &(dyn Fn(u8) + Send + Sync),
    ) -> Result<PriceHistory<PerpPriceRow>> {
        self.run_with_progress(plans::perp_history(request), progress)
    }

    /// Every oracle update of one coin between the request's bounds, split
    /// like [`perp_price_history`](Self::perp_price_history).
    ///
    /// # Errors
    ///
    /// As [`perp_price_history`](Self::perp_price_history).
    pub fn oracle_price_history(
        &self,
        request: &OraclePriceHistoryRequest,
    ) -> Result<Vec<OraclePriceRow>> {
        Ok(self.run(plans::oracle_history(request))?.rows)
    }

    fn run<P: Plan>(&self, plan: P) -> Result<P::Output> {
        self.run_with_progress(plan, &|_| {})
    }

    fn run_with_progress<P: Plan>(
        &self,
        mut plan: P,
        progress: &(dyn Fn(u8) + Send + Sync),
    ) -> Result<P::Output> {
        let kind = plan.kind();
        let failed = |error| self.settings.failed(kind, error);
        while let Some(payload) = plan.next().map_err(failed)? {
            let response = self.info(&payload)?;
            plan.accept(response).map_err(failed)?;
            if let Some(percent) = plan.progress() {
                progress(percent);
            }
        }
        plan.finish().map_err(failed)
    }

    fn send(&self, kind: &str, payload: &Value) -> Result<Value> {
        let started = Instant::now();
        let mut retries = 0;
        loop {
            let attempt = Instant::now();
            let response = self.exchange(payload);
            let failure = match self.settings.settle(kind, attempt, response)? {
                Ok(value) => return Ok(value),
                Err(failure) => failure,
            };
            let delay = self
                .settings
                .retry
                .delay(&failure, retries, started.elapsed());
            failure.log(kind, retries + 1, delay);
            let Some(delay) = delay else {
                return Err(failure.into_error());
            };
            std::thread::sleep(delay);
            retries += 1;
        }
    }

    fn exchange(&self, payload: &Value) -> Result<RawResponse> {
        let response = self
            .http
            .post(&self.settings.info_url)
            .bearer_auth(&self.settings.key)
            .json(payload)
            .send()?;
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
        response
            .take(limit.saturating_add(1))
            .read_to_end(&mut body)
            .map_err(read_error)?;
        if u64::try_from(body.len()).unwrap_or(u64::MAX) > limit {
            return Err(Error::ResponseTooLarge { limit });
        }
        Ok(RawResponse {
            status,
            headers,
            body,
        })
    }
}

/// A body read failure, as the error reqwest would have returned.
fn read_error(error: std::io::Error) -> Error {
    if error.kind() == std::io::ErrorKind::TimedOut {
        return Error::Timeout;
    }
    match error
        .into_inner()
        .map(<dyn std::error::Error + Send + Sync>::downcast::<reqwest::Error>)
    {
        Some(Ok(error)) => Error::from(*error),
        Some(Err(other)) => {
            Error::UnexpectedResponse(format!("reading the response body failed: {other}"))
        }
        None => Error::UnexpectedResponse("reading the response body failed".into()),
    }
}

fn build(timeout: Duration) -> Result<reqwest::blocking::Client> {
    Ok(reqwest::blocking::Client::builder()
        .timeout(timeout)
        .user_agent(concat!(
            env!("CARGO_PKG_NAME"),
            "/",
            env!("CARGO_PKG_VERSION")
        ))
        .use_preconfigured_tls(crate::tls::client_config())
        .build()?)
}

#[cfg(feature = "hyperliquid-compat")]
impl BlockingClient {
    /// Hyperliquid-shaped `outcomeMeta` for `venue`, rendered from every
    /// registered page plus the venue's `deployers[]` entry. Rows the shape
    /// cannot hold are left out; see [`crate::compat`].
    ///
    /// # Errors
    ///
    /// As [`all_registered_outcomes`](Self::all_registered_outcomes).
    pub fn outcome_meta(&self, venue: &str) -> Result<Value> {
        self.run(plans::outcome_meta(venue, false))
    }

    /// [`outcome_meta`](Self::outcome_meta), failing instead of leaving a
    /// row out: for counts, which must include every live outcome.
    ///
    /// # Errors
    ///
    /// As [`outcome_meta`](Self::outcome_meta), plus [`Error::Incomplete`]
    /// when a row cannot be rendered.
    pub fn complete_outcome_meta(&self, venue: &str) -> Result<Value> {
        self.run(plans::outcome_meta(venue, true))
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
    pub fn outcome_meta_matching(
        &self,
        venue: &str,
        search: &str,
        registered_since: Option<i64>,
    ) -> Result<Option<Value>> {
        self.run(plans::outcome_meta_since(venue, search, registered_since))
    }

    /// Hyperliquid-shaped `settledOutcome`: `null` while Hydromancer has no
    /// settled row for `outcome`.
    ///
    /// # Errors
    ///
    /// As [`info`](Self::info), plus [`Error::UnexpectedResponse`] when the
    /// body lacks its outcomes list.
    pub fn settled_outcome(&self, outcome: u64) -> Result<Value> {
        self.run(plans::settled_outcome(outcome))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use serde_json::json;

    use super::*;
    use crate::observe::{Call, CallResult};

    #[derive(Clone, Default)]
    struct Recorder {
        calls: Arc<Mutex<Vec<(String, CallResult)>>>,
        failures: Arc<Mutex<Vec<String>>>,
    }

    impl Observer for Recorder {
        fn on_call(&self, call: &Call<'_>) {
            self.calls
                .lock()
                .unwrap()
                .push((call.kind.to_string(), call.result));
        }
        fn on_failure(&self, kind: &str, _error: &(dyn std::error::Error + 'static)) {
            self.failures.lock().unwrap().push(kind.to_string());
        }
    }

    /// Answers the n-th request with `script[n]` ("status\r\nheaders\r\n\r\nbody",
    /// the last entry repeating) and counts requests.
    fn serve(script: &'static [&'static str]) -> (String, Arc<AtomicUsize>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let count = Arc::new(AtomicUsize::new(0));
        let served = Arc::clone(&count);
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let mut socket = socket.unwrap();
                let n = served.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 8192];
                let _ = socket.read(&mut buf);
                let (head, body) = script[n.min(script.len() - 1)]
                    .split_once("\r\n\r\n")
                    .unwrap();
                let response = format!(
                    "HTTP/1.1 {head}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).unwrap();
            }
        });
        (base, count)
    }

    fn observed(base: &str, recorder: &Recorder) -> BlockingClient {
        BlockingClient::with_base(base, "key".into())
            .unwrap()
            .with_retry(RateLimitRetry {
                max_retries: 3,
                budget: Duration::from_secs(90),
                max_jitter: Duration::ZERO,
            })
            .with_observer(Arc::new(recorder.clone()))
    }

    const EMPTY_HISTORY: &str = "200 OK\r\ncontent-type: application/json\r\n\r\n[]";
    const LIMITED: &str =
        "429 Too Many Requests\r\nretry-after: 0\r\n\r\n{\"correlationId\":\"AB12\"}";
    const DOWN: &str = "503 Service Unavailable\r\n\r\n{\"correlationId\":\"CD34\"}";

    #[test]
    fn a_successful_history_read_is_observed_by_request_type() {
        let (base, _) = serve(&[EMPTY_HISTORY]);
        let recorder = Recorder::default();
        let rows = observed(&base, &recorder)
            .oracle_price_history(&OraclePriceHistoryRequest::new("BTC", 0, 1_000))
            .unwrap();
        assert_eq!(rows, Vec::new());
        assert_eq!(
            *recorder.calls.lock().unwrap(),
            vec![("oraclePriceHistoryByTime".to_string(), CallResult::Success)]
        );
        assert_eq!(*recorder.failures.lock().unwrap(), Vec::<String>::new());
    }

    #[test]
    fn a_server_error_is_a_status_error_with_its_correlation_id() {
        let (base, _) = serve(&[DOWN]);
        let recorder = Recorder::default();
        let error = observed(&base, &recorder)
            .registered_outcomes_by_id(&[7], &[])
            .unwrap_err();
        assert!(
            matches!(&error, Error::Status { correlation_id: Some(id), .. } if id == "CD34"),
            "{error}"
        );
        assert_eq!(
            *recorder.calls.lock().unwrap(),
            vec![("registeredOutcomesById".to_string(), CallResult::Failed)]
        );
        assert_eq!(
            *recorder.failures.lock().unwrap(),
            vec!["registeredOutcomesById".to_string()]
        );
    }

    #[test]
    fn a_rate_limited_read_is_retried_like_the_async_client() {
        let (base, count) = serve(&[LIMITED, EMPTY_HISTORY]);
        let recorder = Recorder::default();
        let history = observed(&base, &recorder)
            .perp_price_history(&PerpPriceHistoryRequest::new("BTC", 0).end_time(10))
            .unwrap();
        assert_eq!(history.rows, Vec::new());
        assert_eq!(count.load(Ordering::SeqCst), 2);
        let results: Vec<CallResult> = recorder
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(_, result)| *result)
            .collect();
        assert_eq!(results, vec![CallResult::RateLimited, CallResult::Success]);
    }

    #[test]
    fn a_body_over_the_limit_fails() {
        let (base, _) = serve(&[EMPTY_HISTORY]);
        let error = BlockingClient::with_base(&base, "key".into())
            .unwrap()
            .with_response_limit(1)
            .info(&json!({"type": "apiUsage"}))
            .unwrap_err();
        assert!(
            matches!(error, Error::ResponseTooLarge { limit: 1 }),
            "{error}"
        );
    }

    #[test]
    fn a_slow_server_times_out() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (_socket, _) = listener.accept().unwrap();
            std::thread::sleep(Duration::from_secs(5));
        });
        let error = BlockingClient::with_base(&base, "key".into())
            .unwrap()
            .with_timeout(Duration::from_millis(100))
            .unwrap()
            .info(&json!({"type": "apiUsage"}))
            .unwrap_err();
        assert!(matches!(error, Error::Timeout), "{error}");
    }

    #[test]
    fn an_empty_key_is_rejected() {
        assert!(matches!(
            BlockingClient::new(Network::Mainnet, " ".into()),
            Err(Error::InvalidRequest(_))
        ));
    }
}
