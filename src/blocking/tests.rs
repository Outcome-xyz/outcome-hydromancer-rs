use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

use super::*;
use crate::observe::CallResult;

type Calls = Arc<Mutex<Vec<(&'static str, CallResult)>>>;

#[derive(Clone, Default)]
struct Recorder {
    calls: Calls,
    failures: Arc<Mutex<Vec<String>>>,
}

impl Observer for Recorder {
    fn call(&self, operation: &'static str, result: CallResult, _elapsed: Duration) {
        self.calls.lock().unwrap().push((operation, result));
    }
    fn failure(&self, operation: &str, _error: &(dyn std::error::Error + 'static)) {
        self.failures.lock().unwrap().push(operation.to_string());
    }
}

fn serve_once(status_line: &'static str, body: &'static str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = socket.read(&mut buf);
        let response = format!(
            "HTTP/1.1 {status_line}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).unwrap();
    });
    url
}

fn observed(url: String, recorder: &Recorder) -> BlockingClient {
    BlockingClient::new(Network::Mainnet, "key".into())
        .unwrap()
        .with_info_url(url)
        .with_observer(Arc::new(recorder.clone()))
}

#[test]
fn a_successful_history_call_is_observed() {
    let recorder = Recorder::default();
    let rows = observed(serve_once("200 OK", "[]"), &recorder)
        .history("BTC", None, 0, 1_000)
        .unwrap();
    assert!(rows.is_empty());
    assert_eq!(
        *recorder.calls.lock().unwrap(),
        vec![("price_history", CallResult::Success)]
    );
    assert!(recorder.failures.lock().unwrap().is_empty());
}

#[test]
fn a_failed_registration_call_is_observed() {
    let recorder = Recorder::default();
    assert!(
        observed(serve_once("503 Service Unavailable", "{}"), &recorder)
            .registration(7)
            .is_err()
    );
    assert_eq!(
        *recorder.calls.lock().unwrap(),
        vec![("registered_outcomes", CallResult::Error)]
    );
    assert_eq!(
        *recorder.failures.lock().unwrap(),
        vec!["registeredOutcomesById".to_string()]
    );
}
