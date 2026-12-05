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
    fn call(&self, call: &crate::observe::Call<'_>) {
        self.calls
            .lock()
            .unwrap()
            .push((call.kind.to_string(), call.result));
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
async fn a_server_error_is_observed_as_error_and_failure() {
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
        vec![("apiUsage".to_string(), CallResult::Error)]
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
        vec![("apiUsage".to_string(), CallResult::Error)]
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
        .perp_price_history_with_progress(&request, &|percent| seen.lock().unwrap().push(percent))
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
        vec![("apiUsage".to_string(), CallResult::Error)]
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
