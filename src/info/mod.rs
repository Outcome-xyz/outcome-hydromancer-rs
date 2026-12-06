//! The `/info` read path shared by [`Client`] and [`BlockingClient`].
//!
//! Every typed read is a [`Plan`]: a state machine that names the next
//! request, accepts its response and finishes with the result. The clients
//! only send requests and feed responses back, so the async and blocking
//! clients run identical logic and differ only in how they wait.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::StatusCode;
use reqwest::header::HeaderMap;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::error::{Error, Result};
use crate::observe::{Call, CallResult, NoopObserver, Observer};
use crate::outcomes::{Outcomes, OutcomesPage};
use retry::HttpFailure;

#[cfg(feature = "blocking")]
mod blocking;
#[cfg(feature = "client")]
mod client;
#[cfg(feature = "hyperliquid-compat")]
mod compat;
mod history;
mod retry;

#[cfg(feature = "blocking")]
pub use blocking::BlockingClient;
#[cfg(feature = "client")]
pub use client::Client;
pub use retry::RateLimitRetry;

/// Default bound on one request, from connecting to the end of the body.
pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(20);
/// Default cap on one response body. The largest documented page, 2,000
/// price rows, is well under 1 MiB.
pub(crate) const DEFAULT_RESPONSE_LIMIT: u64 = 8 * 1024 * 1024;

/// Rows per `registeredOutcomes` / `settledOutcomes` page, the documented
/// maximum.
const OUTCOMES_PAGE_LIMIT: usize = 100;
/// Bounds a cursor walk: 50 pages of 100 rows.
const MAX_WALK_PAGES: usize = 50;
/// Ids per `registeredOutcomesById` request, the documented maximum.
const REGISTERED_BY_ID_BATCH: usize = 100;
/// Ids per `settledOutcomesById` request. The docs give both 100 and 50
/// (mainnet accepts 100); 50 is the lower one.
const SETTLED_BY_ID_BATCH: usize = 50;
/// The endpoint's maximum; its default of 20 dropped venues on testnet.
const VENUES_LIMIT: usize = 100;

/// What both clients hold besides their HTTP client.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) info_url: String,
    pub(crate) key: String,
    pub(crate) retry: RateLimitRetry,
    pub(crate) observer: Arc<dyn Observer>,
    pub(crate) timeout: Duration,
    pub(crate) response_limit: u64,
}

/// The key from [`network::API_KEY_ENV`](crate::network::API_KEY_ENV), for
/// the clients' `from_env`.
pub(crate) fn key_from_env() -> Result<String> {
    crate::network::api_key_from_env()
        .ok_or_else(|| Error::InvalidRequest(format!("{} is not set", crate::network::API_KEY_ENV)))
}

impl Settings {
    pub(crate) fn new(api_base: &str, key: String) -> Result<Self> {
        if key.trim().is_empty() {
            return Err(Error::InvalidRequest("API key is empty".into()));
        }
        Ok(Self {
            info_url: format!("{}/info", api_base.trim_end_matches('/')),
            key,
            retry: RateLimitRetry::default(),
            observer: Arc::new(NoopObserver),
            timeout: DEFAULT_TIMEOUT,
            response_limit: DEFAULT_RESPONSE_LIMIT,
        })
    }

    /// Report one attempt and turn its response into a value, or into the
    /// non-2xx failure the retry policy judges.
    pub(crate) fn settle(
        &self,
        kind: &str,
        started: Instant,
        response: Result<RawResponse>,
    ) -> Result<std::result::Result<Value, HttpFailure>> {
        let result = match &response {
            Err(Error::Timeout) => CallResult::Timeout,
            Err(_) => CallResult::Failed,
            Ok(raw) if raw.status == StatusCode::TOO_MANY_REQUESTS => CallResult::RateLimited,
            Ok(raw) if !raw.status.is_success() => CallResult::Failed,
            Ok(_) => CallResult::Success,
        };
        self.observer
            .on_call(&Call::new(kind, result, started.elapsed()));
        let raw = response?;
        if raw.status.is_success() {
            Ok(Ok(serde_json::from_slice(&raw.body)?))
        } else {
            let body = String::from_utf8_lossy(&raw.body);
            Ok(Err(HttpFailure::new(raw.status, &raw.headers, &body)))
        }
    }

    /// Report a failed read and hand the error back.
    pub(crate) fn failed(&self, kind: &str, error: Error) -> Error {
        self.observer.on_failure(kind, &error);
        error
    }
}

/// One HTTP response, body read within the size limit.
pub(crate) struct RawResponse {
    pub(crate) status: StatusCode,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Vec<u8>,
}

/// The `type` of an `/info` body, for metrics and failure reports.
pub(crate) fn request_kind(payload: &Value) -> &str {
    payload
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
}

/// A read as a sequence of requests.
pub(crate) trait Plan {
    type Output;
    /// The `/info` request type, for failure reports.
    fn kind(&self) -> &'static str;
    /// The next request body, or `None` when every response is in.
    fn next(&mut self) -> Result<Option<Value>>;
    /// The response to the request `next` returned last.
    fn accept(&mut self, response: Value) -> Result<()>;
    /// The result, once `next` has returned `None`.
    fn finish(self) -> Result<Self::Output>;
    /// Percent of a bounded range fetched so far, when known.
    fn progress(&self) -> Option<u8> {
        None
    }
}

/// One request, decoded with `decode`.
pub(crate) struct Single<T> {
    kind: &'static str,
    payload: Option<Value>,
    decode: Option<Decode<T>>,
    output: Option<T>,
}

type Decode<T> = Box<dyn FnOnce(Value) -> Result<T> + Send>;

impl<T> Single<T> {
    pub(crate) fn new(
        kind: &'static str,
        payload: Value,
        decode: impl FnOnce(Value) -> Result<T> + Send + 'static,
    ) -> Self {
        Self {
            kind,
            payload: Some(payload),
            decode: Some(Box::new(decode)),
            output: None,
        }
    }
}

impl<T> Plan for Single<T> {
    type Output = T;
    fn kind(&self) -> &'static str {
        self.kind
    }
    fn next(&mut self) -> Result<Option<Value>> {
        Ok(self.payload.take())
    }
    fn accept(&mut self, response: Value) -> Result<()> {
        let decode = self.decode.take().ok_or_else(|| {
            Error::UnexpectedResponse(format!("{} got a second response", self.kind))
        })?;
        self.output = Some(decode(response)?);
        Ok(())
    }
    fn finish(self) -> Result<T> {
        self.output
            .ok_or_else(|| Error::UnexpectedResponse(format!("{} got no response", self.kind)))
    }
}

/// A plan whose result is transformed once it finishes.
pub(crate) struct Mapped<P: Plan, T> {
    inner: P,
    map: fn(P::Output) -> Result<T>,
}

impl<P: Plan, T> Plan for Mapped<P, T> {
    type Output = T;
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }
    fn next(&mut self) -> Result<Option<Value>> {
        self.inner.next()
    }
    fn accept(&mut self, response: Value) -> Result<()> {
        self.inner.accept(response)
    }
    fn finish(self) -> Result<T> {
        (self.map)(self.inner.finish()?)
    }
    fn progress(&self) -> Option<u8> {
        self.inner.progress()
    }
}

/// Every `registeredOutcomes` page, following the cursor, as raw bodies.
/// Fails rather than return a partial walk.
pub(crate) struct Walk {
    base: Value,
    cursor: Option<String>,
    seen: HashSet<String>,
    pages: Vec<Value>,
    done: bool,
}

impl Walk {
    pub(crate) fn new(venue: Option<&str>) -> Self {
        Self {
            base: outcomes_list_payload("registeredOutcomes", venue, OUTCOMES_PAGE_LIMIT),
            cursor: None,
            seen: HashSet::new(),
            pages: Vec::new(),
            done: false,
        }
    }
}

impl Plan for Walk {
    type Output = Vec<Value>;
    fn kind(&self) -> &'static str {
        "registeredOutcomes"
    }
    fn next(&mut self) -> Result<Option<Value>> {
        if self.done {
            return Ok(None);
        }
        if self.pages.len() >= MAX_WALK_PAGES {
            return Err(Error::Incomplete(format!(
                "registeredOutcomes did not end within {MAX_WALK_PAGES} pages"
            )));
        }
        let mut payload = self.base.clone();
        if let Some(cursor) = &self.cursor {
            payload["cursor"] = Value::from(cursor.as_str());
        }
        Ok(Some(payload))
    }
    fn accept(&mut self, page: Value) -> Result<()> {
        if page.get("outcomes").and_then(Value::as_array).is_none() {
            return Err(Error::UnexpectedResponse(
                "registeredOutcomes did not return an outcomes list".into(),
            ));
        }
        let next = page
            .get("cursor")
            .and_then(Value::as_str)
            .filter(|_| page.get("hasMore").and_then(Value::as_bool) != Some(false))
            .map(str::to_string);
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
        self.pages.push(page);
        Ok(())
    }
    fn finish(self) -> Result<Vec<Value>> {
        Ok(self.pages)
    }
}

/// By-id reads, batched under the endpoint's id cap, rows unioned.
pub(crate) struct ById {
    kind: &'static str,
    batches: VecDeque<Value>,
    held: Outcomes,
}

impl ById {
    fn new(kind: &'static str, batch: usize, outcome_ids: &[u64], question_ids: &[u64]) -> Self {
        let mut seen = HashSet::new();
        let outcomes = outcome_ids
            .iter()
            .filter(|id| seen.insert(**id))
            .map(|id| ("outcome_ids", *id));
        let mut seen = HashSet::new();
        let questions = question_ids
            .iter()
            .filter(|id| seen.insert(**id))
            .map(|id| ("question_ids", *id));
        let ids: Vec<(&str, u64)> = outcomes.chain(questions).collect();
        let batches = ids
            .chunks(batch)
            .map(|chunk| {
                let mut payload = json!({"type": kind});
                for key in ["outcome_ids", "question_ids"] {
                    let of_key: Vec<u64> = chunk
                        .iter()
                        .filter(|(k, _)| *k == key)
                        .map(|(_, id)| *id)
                        .collect();
                    if !of_key.is_empty() {
                        payload[key] = of_key.into();
                    }
                }
                payload
            })
            .collect();
        Self {
            kind,
            batches,
            held: Outcomes::default(),
        }
    }
}

impl Plan for ById {
    type Output = Outcomes;
    fn kind(&self) -> &'static str {
        self.kind
    }
    fn next(&mut self) -> Result<Option<Value>> {
        Ok(self.batches.pop_front())
    }
    fn accept(&mut self, response: Value) -> Result<()> {
        let page: OutcomesPage = serde_json::from_value(response)?;
        if page.has_more == Some(true) {
            return Err(Error::Incomplete(format!("{} reported hasMore", self.kind)));
        }
        self.held.extend(page);
        Ok(())
    }
    fn finish(self) -> Result<Outcomes> {
        Ok(self.held)
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T> {
    Ok(serde_json::from_value(value)?)
}

fn outcomes_list_payload(kind: &str, venue: Option<&str>, limit: usize) -> Value {
    let mut payload = json!({"type": kind, "limit": limit, "kind": "all"});
    if let Some(venue) = venue {
        payload["venue"] = Value::from(venue);
    }
    payload
}

fn venues_payload() -> Value {
    json!({"type": "outcomeVenuesOverview", "limit": VENUES_LIMIT})
}

/// The plans behind each client method, so both clients build them alike.
pub(crate) mod plans {
    use super::{
        ById, Mapped, OUTCOMES_PAGE_LIMIT, REGISTERED_BY_ID_BATCH, SETTLED_BY_ID_BATCH, Single,
        Walk, decode, outcomes_list_payload, venues_payload,
    };
    use crate::candles::{Candle, snapshot_payload};
    use crate::error::{Error, Result};
    use crate::outcomes::{Outcomes, OutcomesPage, Venue, VenuesOverview};

    pub(crate) fn venues() -> Single<Vec<Venue>> {
        Single::new("outcomeVenuesOverview", venues_payload(), |value| {
            Ok(decode::<VenuesOverview>(value)?.venues)
        })
    }

    pub(crate) fn outcomes_page(
        kind: &'static str,
        venue: Option<&str>,
        limit: usize,
    ) -> Result<Single<OutcomesPage>> {
        if !(1..=OUTCOMES_PAGE_LIMIT).contains(&limit) {
            return Err(Error::InvalidRequest(format!(
                "{kind} limit must be between 1 and {OUTCOMES_PAGE_LIMIT}, got {limit}"
            )));
        }
        Ok(Single::new(
            kind,
            outcomes_list_payload(kind, venue, limit),
            decode,
        ))
    }

    pub(crate) fn all_registered(venue: Option<&str>) -> Mapped<Walk, Outcomes> {
        Mapped {
            inner: Walk::new(venue),
            map: |pages| {
                let mut held = Outcomes::default();
                for page in pages {
                    held.extend(decode(page)?);
                }
                Ok(held)
            },
        }
    }

    pub(crate) fn registered_by_id(outcome_ids: &[u64], question_ids: &[u64]) -> ById {
        ById::new(
            "registeredOutcomesById",
            REGISTERED_BY_ID_BATCH,
            outcome_ids,
            question_ids,
        )
    }

    pub(crate) fn settled_by_id(outcome_ids: &[u64], question_ids: &[u64]) -> ById {
        ById::new(
            "settledOutcomesById",
            SETTLED_BY_ID_BATCH,
            outcome_ids,
            question_ids,
        )
    }

    pub(crate) fn candles(
        coin: &str,
        interval: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Single<Vec<Candle>> {
        Single::new(
            "candleSnapshot",
            snapshot_payload(coin, interval, start_ms, end_ms),
            decode,
        )
    }

    #[cfg(feature = "hyperliquid-compat")]
    pub(crate) use super::compat::{outcome_meta, outcome_meta_since, settled_outcome};
    pub(crate) use super::history::{oracle_history, perp_history};
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn question(id: u64) -> Value {
        json!({"questionId": id, "namedOutcomes": [], "settledNamedOutcomes": []})
    }

    fn outcomes(ids: &[u64]) -> Vec<Value> {
        ids.iter().map(|id| json!({"outcomeId": id})).collect()
    }

    /// Feeds `responses` to `plan` in order and returns its result.
    fn drive<P: Plan>(mut plan: P, responses: Vec<Value>) -> (Vec<Value>, Result<P::Output>) {
        let mut sent = Vec::new();
        let mut responses = responses.into_iter();
        loop {
            match plan.next() {
                Ok(Some(payload)) => {
                    sent.push(payload);
                    let response = responses.next().expect("a scripted response");
                    if let Err(error) = plan.accept(response) {
                        return (sent, Err(error));
                    }
                }
                Ok(None) => return (sent, plan.finish()),
                Err(error) => return (sent, Err(error)),
            }
        }
    }

    #[test]
    fn walk_follows_the_cursor_and_keeps_each_row_once() {
        let (sent, result) = drive(
            plans::all_registered(Some("out")),
            vec![
                json!({"outcomes": outcomes(&[14813, 13930]), "questions": [question(483), question(463)],
                   "hasMore": true, "cursor": "13932"}),
                json!({"outcomes": outcomes(&[13929]), "questions": [question(463), question(200)],
                   "hasMore": false}),
            ],
        );
        assert_eq!(
            sent,
            vec![
                json!({"type": "registeredOutcomes", "venue": "out", "limit": 100, "kind": "all"}),
                json!({"type": "registeredOutcomes", "venue": "out", "limit": 100, "kind": "all", "cursor": "13932"}),
            ]
        );
        let held = result.unwrap();
        let ids: Vec<u64> = held.outcomes.iter().map(|o| o.outcome_id).collect();
        assert_eq!(ids, vec![14813, 13930, 13929]);
        let ids: Vec<u64> = held.questions.iter().map(|q| q.question_id).collect();
        assert_eq!(ids, vec![483, 463, 200]);
    }

    #[test]
    fn walk_stops_when_has_more_is_false_even_with_a_cursor() {
        let (sent, result) = drive(
            Walk::new(None),
            vec![json!({"outcomes": [], "questions": [], "hasMore": false, "cursor": "9"})],
        );
        assert_eq!(sent.len(), 1);
        assert!(sent[0].get("venue").is_none());
        assert_eq!(result.unwrap().len(), 1);
    }

    #[test]
    fn walk_fails_on_a_repeated_cursor() {
        let page = || json!({"outcomes": [], "questions": [], "hasMore": true, "cursor": "7"});
        let (_, result) = drive(Walk::new(Some("out")), vec![page(), page()]);
        let error = result.unwrap_err();
        assert!(error.to_string().contains("repeated cursor"), "{error}");
    }

    #[test]
    fn walk_fails_past_its_page_bound() {
        let pages = (0..=MAX_WALK_PAGES)
            .map(|n| json!({"outcomes": [], "hasMore": true, "cursor": n.to_string()}))
            .collect();
        let (sent, result) = drive(Walk::new(None), pages);
        assert_eq!(sent.len(), MAX_WALK_PAGES);
        assert!(matches!(result, Err(Error::Incomplete(_))));
    }

    #[test]
    fn walk_requires_an_outcomes_list() {
        let (_, result) = drive(Walk::new(None), vec![json!({"questions": []})]);
        assert!(matches!(result, Err(Error::UnexpectedResponse(_))));
    }

    #[test]
    fn by_id_batches_under_the_cap_outcomes_first() {
        let outcome_ids: Vec<u64> = (1..=100).collect();
        let question_ids: Vec<u64> = (401..=420).collect();
        let mut plan = plans::settled_by_id(&outcome_ids, &question_ids);
        let mut sent = Vec::new();
        while let Some(payload) = plan.next().unwrap() {
            sent.push(payload);
        }
        let count = |p: &Value, key: &str| p.get(key).and_then(Value::as_array).map_or(0, Vec::len);
        assert_eq!(sent.len(), 3);
        assert_eq!(count(&sent[0], "outcome_ids"), 50);
        assert!(sent[0].get("question_ids").is_none());
        assert_eq!(count(&sent[1], "outcome_ids"), 50);
        assert!(sent[2].get("outcome_ids").is_none());
        assert_eq!(count(&sent[2], "question_ids"), 20);
        assert!(sent.iter().all(|p| p["type"] == "settledOutcomesById"));

        let mut plan = plans::registered_by_id(&outcome_ids, &question_ids);
        let first = plan.next().unwrap().unwrap();
        assert_eq!(first["type"], "registeredOutcomesById");
        assert_eq!(count(&first, "outcome_ids"), 100);
    }

    #[test]
    fn by_id_dedups_ids_mixes_kinds_and_skips_an_empty_read() {
        let (sent, result) = drive(plans::settled_by_id(&[], &[]), vec![]);
        assert_eq!(sent, Vec::<Value>::new());
        assert_eq!(result.unwrap(), Outcomes::default());
        let mut plan = plans::settled_by_id(&[7, 7, 8], &[450, 450]);
        assert_eq!(
            plan.next().unwrap(),
            Some(
                json!({"type": "settledOutcomesById", "outcome_ids": [7, 8], "question_ids": [450]})
            )
        );
    }

    #[test]
    fn by_id_unions_batches_and_fails_on_has_more() {
        let ids: Vec<u64> = (1..=60).collect();
        let (_, result) = drive(
            plans::settled_by_id(&ids, &[]),
            vec![
                json!({"outcomes": outcomes(&[12702, 12703]), "questions": [question(450)], "hasMore": false}),
                json!({"outcomes": outcomes(&[12703, 1]), "questions": [question(450)], "hasMore": false}),
            ],
        );
        let held = result.unwrap();
        assert_eq!(held.outcomes.len(), 3);
        assert_eq!(held.questions.len(), 1);

        let (_, result) = drive(
            plans::settled_by_id(&[1], &[]),
            vec![json!({"outcomes": [], "questions": [], "hasMore": true})],
        );
        assert!(matches!(result, Err(Error::Incomplete(_))));
    }

    #[test]
    fn an_outcomes_page_limit_is_checked_before_sending() {
        for limit in [0, 101] {
            assert!(matches!(
                plans::outcomes_page("settledOutcomes", None, limit),
                Err(Error::InvalidRequest(_))
            ));
        }
        let (sent, result) = drive(
            plans::outcomes_page("settledOutcomes", Some("out"), 100).unwrap(),
            vec![json!({"outcomes": outcomes(&[1]), "hasMore": true, "cursor": "c"})],
        );
        assert_eq!(
            sent[0],
            json!({"type": "settledOutcomes", "limit": 100, "kind": "all", "venue": "out"})
        );
        let page = result.unwrap();
        assert_eq!(
            (page.has_more, page.cursor.as_deref()),
            (Some(true), Some("c"))
        );
    }

    #[test]
    fn a_single_read_decodes_its_one_response() {
        let (sent, result) = drive(
            plans::venues(),
            vec![json!({"venues": [{"venueName": "out", "deployer": "0x1", "isActive": true}]})],
        );
        assert_eq!(
            sent,
            vec![json!({"type": "outcomeVenuesOverview", "limit": 100})]
        );
        assert_eq!(result.unwrap()[0].name, "out");
        let (_, result) = drive(plans::venues(), vec![json!({"error": "x"})]);
        assert!(matches!(result, Err(Error::Json(_))));
    }

    #[test]
    fn settings_reject_an_empty_key_and_trim_the_base() {
        assert!(matches!(
            Settings::new("https://h", " ".into()),
            Err(Error::InvalidRequest(_))
        ));
        assert_eq!(
            Settings::new("https://h/", "k".into()).unwrap().info_url,
            "https://h/info"
        );
    }
}
