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
    fn call(&self, call: &Call<'_>) {
        self.calls
            .lock()
            .unwrap()
            .push((call.kind.to_string(), call.result));
    }
    fn failure(&self, kind: &str, _error: &(dyn std::error::Error + 'static)) {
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
const LIMITED: &str = "429 Too Many Requests\r\nretry-after: 0\r\n\r\n{\"correlationId\":\"AB12\"}";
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
        vec![("registeredOutcomesById".to_string(), CallResult::Error)]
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
