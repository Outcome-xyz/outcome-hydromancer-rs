//! Log capture lives in its own binary: tracing caches callsite interest
//! process-wide, so parallel tests hitting the same callsite without a
//! subscriber can disable it for this one.
#![cfg(feature = "client")]

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use outcome_hydromancer_rs::client::{Client, RateLimitRetry};
use serde_json::{Value, json};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Answers every request with `head` ("status\r\nheaders") and `body`; counts them.
fn serve(head: &'static str, body: &'static str) -> (String, Arc<Mutex<usize>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let count = Arc::new(Mutex::new(0));
    let served = count.clone();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.unwrap();
            *served.lock().unwrap() += 1;
            let mut buf = [0u8; 8192];
            let _ = socket.read(&mut buf);
            let response = format!(
                "HTTP/1.1 {head}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).unwrap();
        }
    });
    (base, count)
}

#[tokio::test]
async fn a_server_error_is_not_retried_and_logs_an_error() {
    let (base, count) = serve(
        "503 Service Unavailable\r\nx-ratelimit-limit: 20000\r\nx-ratelimit-remaining: 19990\r\nx-ratelimit-cost: 10",
        "{\"error\":\"down\",\"correlationId\":\"CD34\"}",
    );
    let client = Client::with_base(&base, "key".into())
        .unwrap()
        .with_retry(RateLimitRetry {
            max_retries: 3,
            budget: Duration::from_secs(90),
            max_jitter: Duration::ZERO,
        });
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    assert!(
        client
            .info(json!({"type": "perpPriceHistoryByTime"}))
            .await
            .is_err()
    );
    assert_eq!(*count.lock().unwrap(), 1);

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
