use serde_json::{Value, json};

use super::*;

/// The range `next` just handed out, as the old engine exposed it.
fn next_range(
    history: &mut History<PerpPriceHistoryRequest>,
) -> Result<Option<Range<PerpPriceHistoryRequest>>> {
    Ok(history
        .next()?
        .map(|_| history.in_flight().cloned().expect("a range in flight")))
}

fn row(coin: &str, dex: &str, time: i64) -> Value {
    json!({
        "time": time,
        "blockNumber": time.max(0).cast_unsigned().saturating_add(1_130_393_728),
        "dex": dex,
        "coin": coin,
        "markPx": "1.0"
    })
}

fn accept_one(
    request: &PerpPriceHistoryRequest,
    value: Value,
) -> Result<History<PerpPriceHistoryRequest>> {
    let mut history = perp_history(request);
    history
        .next()?
        .ok_or_else(|| Error::Incomplete("missing initial history range".into()))?;
    history.accept(value)?;
    Ok(history)
}

#[test]
fn native_rows_pass_through() {
    let request = PerpPriceHistoryRequest::new("BTC", 0);
    let mut history = accept_one(&request, json!([row("BTC", "hyperliquid", 1)])).unwrap();
    assert!(next_range(&mut history).unwrap().is_none());
    let rows = history.finish().unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].dex, "hyperliquid");
}

#[test]
fn hip3_rows_pass_through() {
    let request = PerpPriceHistoryRequest::new("xyz:AAOI", 0).dex("xyz");
    let mut history = accept_one(&request, json!([row("xyz:AAOI", "xyz", 1)])).unwrap();
    assert!(next_range(&mut history).unwrap().is_none());
    let rows = history.finish().unwrap().rows;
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
    assert!(next_range(&mut history).unwrap().is_none());
    assert_eq!(history.finish().unwrap().rows.len(), 1999);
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
    assert!(next_range(&mut history).unwrap().is_none());
    assert_eq!(history.finish().unwrap().rows, Vec::new());
}

fn page(timestamp: i64, rows: Vec<Value>) -> Value {
    json!({"height": 1_180_719_553_u64, "timestamp": timestamp, "prices": Value::Array(rows)})
}

#[test]
fn height_page_reports_observed_through() {
    let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(100);
    let history = accept_one(&request, page(150, vec![row("BTC", "hyperliquid", 40)]))
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(history.observed_through_ms, Some(150));
    assert_eq!(history.rows.len(), 1);
}

#[test]
fn bare_page_reports_no_observed_through() {
    let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(100);
    let history = accept_one(&request, json!([row("BTC", "hyperliquid", 40)]))
        .unwrap()
        .finish()
        .unwrap();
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
        .unwrap_or(PRICE_HISTORY_ROW_LIMIT)
        .min(PRICE_HISTORY_ROW_LIMIT);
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
) -> PriceHistory<PerpPriceRow> {
    let mut history = perp_history(request);
    while let Some(range) = next_range(&mut history).unwrap() {
        let value = hydromancer_page(times, &range.request, tip(&range.request));
        history.accept(value).unwrap();
    }
    history.finish().unwrap()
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
    let mut history = perp_history(&request);
    next_range(&mut history).unwrap().unwrap();
    history.accept(page(300, rows(&[0, 50, 100]))).unwrap();
    next_range(&mut history).unwrap().unwrap();
    history.accept(page(200, rows(&[0, 50]))).unwrap();
    next_range(&mut history).unwrap().unwrap();
    history.accept(Value::Array(rows(&[50, 100]))).unwrap();
    assert_eq!(history.finish().unwrap().observed_through_ms, None);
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
    let mut history = perp_history(&request);

    let whole = next_range(&mut history).unwrap().unwrap();
    assert_eq!(
        (whole.request.start_time, whole.request.end_time),
        (0, Some(100))
    );
    history
        .accept(json!([
            row("BTC", "hyperliquid", 0),
            row("BTC", "hyperliquid", 50),
            row("BTC", "hyperliquid", 100)
        ]))
        .unwrap();

    let left = next_range(&mut history).unwrap().unwrap();
    assert_eq!(
        (left.request.start_time, left.request.end_time),
        (0, Some(51))
    );
    history
        .accept(json!([
            row("BTC", "hyperliquid", 0),
            row("BTC", "hyperliquid", 50)
        ]))
        .unwrap();

    let right = next_range(&mut history).unwrap().unwrap();
    assert_eq!(
        (right.request.start_time, right.request.end_time),
        (49, Some(100))
    );
    history
        .accept(json!([
            row("BTC", "hyperliquid", 50),
            row("BTC", "hyperliquid", 100)
        ]))
        .unwrap();
    assert!(next_range(&mut history).unwrap().is_none());
    assert_eq!(
        history
            .finish()
            .unwrap()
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
    let mut history = perp_history(&request);
    assert_eq!(history.progress(), Some(0));

    next_range(&mut history).unwrap().unwrap();
    let saturated = json!([
        row("BTC", "hyperliquid", 0),
        row("BTC", "hyperliquid", 50),
        row("BTC", "hyperliquid", 100)
    ]);
    history.accept(saturated).unwrap();
    assert_eq!(history.progress(), Some(0));

    next_range(&mut history).unwrap().unwrap();
    history
        .accept(json!([row("BTC", "hyperliquid", 0)]))
        .unwrap();
    assert_eq!(history.progress(), Some(51));

    next_range(&mut history).unwrap().unwrap();
    history
        .accept(json!([row("BTC", "hyperliquid", 100)]))
        .unwrap();
    assert_eq!(history.progress(), Some(100));
}

#[test]
fn progress_is_unknown_for_an_unbounded_range() {
    let history = perp_history(&PerpPriceHistoryRequest::new("BTC", 0));
    assert_eq!(history.progress(), None);
}

#[test]
fn saturated_unbounded_or_indivisible_range_fails_closed() {
    let request = PerpPriceHistoryRequest::new("BTC", 0).limit(2);
    let mut history = perp_history(&request);
    next_range(&mut history).unwrap().unwrap();
    let error = history
        .accept(json!([
            row("BTC", "hyperliquid", 0),
            row("BTC", "hyperliquid", 1)
        ]))
        .unwrap_err();
    assert!(error.to_string().contains("unbounded range"));

    let request = PerpPriceHistoryRequest::new("BTC", 0).end_time(1).limit(2);
    let mut history = perp_history(&request);
    next_range(&mut history).unwrap().unwrap();
    let error = history
        .accept(json!([
            row("BTC", "hyperliquid", 0),
            row("BTC", "hyperliquid", 1)
        ]))
        .unwrap_err();
    assert!(error.to_string().contains("indivisible interval"));
}

#[test]
fn subdivision_request_budget_is_bounded() {
    let request = PerpPriceHistoryRequest::new("BTC", 0)
        .end_time(1_000_000)
        .limit(2);
    let mut history = perp_history(&request);
    loop {
        match next_range(&mut history) {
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
                history.accept(value).unwrap();
            }
            Ok(None) => panic!("saturated subdivision unexpectedly completed"),
            Err(error) => {
                assert!(error.to_string().contains("bounded subdivision"));
                assert_eq!(history.requests, REQUEST_BUDGET);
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
            .limit(PRICE_HISTORY_ROW_LIMIT + 1),
    ] {
        assert!(perp_history(&request).next().is_err());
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
fn an_inverted_range_is_an_invalid_request() {
    let request = PerpPriceHistoryRequest::new("BTC", 10).end_time(9);
    assert!(matches!(
        perp_history(&request).next(),
        Err(Error::InvalidRequest(_))
    ));
}

fn oracle_row(time: i64) -> Value {
    json!({"time": time, "coin": "BTC", "dex": "hyperliquid", "oraclePx": "1"})
}

#[test]
fn oracle_history_splits_a_full_page_like_perp_history() {
    let mut history = oracle_history(&OraclePriceHistoryRequest::new("BTC", 0, 100));
    let first = history.next().unwrap().unwrap();
    assert_eq!(first["type"], "oraclePriceHistoryByTime");
    assert_eq!(first["limit"], 2000);
    let full: Vec<Value> = (0..2000).map(|_| oracle_row(50)).collect();
    history.accept(Value::Array(full)).unwrap();
    let left = history.next().unwrap().unwrap();
    assert_eq!(
        (left["startTime"].clone(), left["endTime"].clone()),
        (json!(0), json!(51))
    );
    history.accept(json!([oracle_row(10)])).unwrap();
    let right = history.next().unwrap().unwrap();
    assert_eq!(
        (right["startTime"].clone(), right["endTime"].clone()),
        (json!(49), json!(100))
    );
    history.accept(json!([oracle_row(90)])).unwrap();
    assert!(history.next().unwrap().is_none());
    let done = history.finish().unwrap();
    assert_eq!(
        done.rows.iter().map(|r| r.time).collect::<Vec<_>>(),
        vec![10, 90]
    );
    assert_eq!(done.observed_through_ms, None);
}

#[test]
fn oracle_history_rejects_rows_for_another_coin() {
    let mut history = oracle_history(&OraclePriceHistoryRequest::new("BTC", 0, 100));
    history.next().unwrap();
    let error = history
        .accept(json!([{"time": 1, "coin": "ETH", "dex": "hyperliquid"}]))
        .unwrap_err();
    assert!(matches!(error, Error::UnexpectedResponse(_)), "{error}");
}
