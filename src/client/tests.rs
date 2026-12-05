use super::*;
use serde_json::json;

fn row(coin: &str, dex: &str, time: i64) -> Value {
    json!({
        "time": time,
        "blockNumber": time.max(0).cast_unsigned().saturating_add(1_130_393_728),
        "dex": dex,
        "coin": coin,
        "markPx": "1.0"
    })
}

fn accept_one(request: &PerpPriceHistoryRequest, value: Value) -> Result<HistorySubdivision> {
    let mut history = HistorySubdivision::new(request);
    let range = history
        .next_range()?
        .ok_or_else(|| Error::Incomplete("missing initial history range".into()))?;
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
    assert!(matches!(error, Error::Incomplete(_)), "{error}");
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
    assert_eq!(history.finish().rows, Vec::new());
}

fn page(timestamp: i64, rows: Vec<Value>) -> Value {
    json!({"height": 1_180_719_553_u64, "timestamp": timestamp, "prices": Value::Array(rows)})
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
    assert_eq!(settled_by_id_payloads(&[], &[]), Vec::<Value>::new());
    assert_eq!(
        settled_by_id_payloads(&[7, 7, 8], &[450, 450]),
        vec![json!({"type": "settledOutcomesById", "outcome_ids": [7, 8], "question_ids": [450]})]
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
    assert!(
        merged
            .accept(json!({"outcomes": [], "questions": [], "hasMore": true}))
            .is_err()
    );
}

#[test]
fn outcomes_list_requires_outcomes_key() {
    assert!(require_outcomes_list(&json!({"questions": []}), "settledOutcomes").is_err());
    assert!(require_outcomes_list(&json!({"outcomes": []}), "settledOutcomes").is_ok());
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

#[derive(Clone, Default)]
struct Recorder {
    calls: std::sync::Arc<std::sync::Mutex<Vec<(&'static str, CallResult)>>>,
    failures: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

impl Recorder {
    fn calls(&self) -> Vec<(&'static str, CallResult)> {
        self.calls.lock().unwrap().clone()
    }
    fn failures(&self) -> Vec<(String, String)> {
        self.failures.lock().unwrap().clone()
    }
}

impl Observer for Recorder {
    fn call(&self, operation: &'static str, result: CallResult, _elapsed: Duration) {
        self.calls.lock().unwrap().push((operation, result));
    }
    fn failure(&self, operation: &str, error: &(dyn std::error::Error + 'static)) {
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
        .with_observer(std::sync::Arc::new(recorder.clone()))
}

#[tokio::test]
async fn failed_price_history_reports_the_upstream_cause() {
    let base = serve_once("503 Service Unavailable", "upstream unavailable").await;
    let recorder = Recorder::default();
    let client = observed(&base, &recorder);

    let request = PerpPriceHistoryRequest::new("HYPE", 0).end_time(1_000);
    assert!(
        client
            .perp_price_history_with_height(&request)
            .await
            .is_err()
    );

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
        .info(json!({"type": "apiUsage"}))
        .await
        .unwrap();
    assert_eq!(recorder.calls(), vec![("info", CallResult::Success)]);
    assert_eq!(recorder.failures(), Vec::new());
}

#[tokio::test]
async fn each_rate_limited_attempt_is_observed() {
    let (base, _) = serve_script(&[LIMITED, OK]).await;
    let recorder = Recorder::default();
    observed(&base, &recorder)
        .info(json!({"type": "apiUsage"}))
        .await
        .unwrap();
    assert_eq!(
        recorder.calls(),
        vec![
            ("info", CallResult::RateLimited),
            ("info", CallResult::Success)
        ]
    );
}

#[tokio::test]
async fn a_server_error_is_observed_as_error_and_failure() {
    const DOWN: &str = "503 Service Unavailable\r\n\r\n{}";
    let (base, _) = serve_script(&[DOWN]).await;
    let recorder = Recorder::default();
    assert!(
        observed(&base, &recorder)
            .info(json!({"type": "apiUsage"}))
            .await
            .is_err()
    );
    assert_eq!(recorder.calls(), vec![("info", CallResult::Error)]);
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
            .info(json!({"type": "apiUsage"}))
            .await
            .is_err()
    );
    assert_eq!(recorder.calls(), vec![("info", CallResult::Error)]);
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
    let value = client.info(json!({"type": "apiUsage"})).await.unwrap();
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
    let client = Client::with_base(&base, "key".into())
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
                        break serde_json::from_slice::<Value>(&raw[split + 4..split + 4 + length])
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
#[tokio::test]
async fn matching_meta_is_none_when_hits_overflow_one_page() {
    for has_more in [json!(true), Value::Null] {
        let (base, _) = if has_more == json!(true) {
            serve_info(|_| json!({"outcomes": [], "questions": [], "hasMore": true, "cursor": "c"}))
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
