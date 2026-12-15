//! Bounded HTTP receipts and history paging over a local mock server.

#![cfg(any(feature = "client", feature = "blocking"))]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(feature = "blocking")]
use outcome_hydromancer_rs::ExecutionHistoryRequest;
use outcome_hydromancer_rs::{Error, RateLimitRetry};
use serde_json::{Value, json};

const KEY: &str = "mock-test-key";
#[cfg(feature = "client")]
const BOOK: &[u8] = include_bytes!("fixtures/l4/snapshot_mainnet_2026-11-07.bin");
#[cfg(feature = "blocking")]
const TRADES: &[u8] = include_bytes!("fixtures/trades_by_time_mainnet_2026-11-02.json");
const LIMITED: (&str, &[u8]) = (
    "429 Too Many Requests\r\nRetry-After: 0",
    b"{ \"error\": \"slow down\" }",
);

fn serve(responses: Vec<(&'static str, &'static [u8])>) -> (String, JoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = thread::spawn(move || {
        responses
            .into_iter()
            .map(|(status, response)| {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = BufReader::new(&mut socket);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(line, "POST /info HTTP/1.1\r\n");
                let mut bytes = None;
                let mut authenticated = false;
                loop {
                    line.clear();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.trim_end().split_once(": ") {
                        if name.eq_ignore_ascii_case("content-length") {
                            bytes = Some(value.parse::<usize>().unwrap());
                        }
                        if name.eq_ignore_ascii_case("authorization") {
                            authenticated = value == format!("Bearer {KEY}");
                        }
                    }
                }
                assert!(authenticated);
                let mut request = vec![0; bytes.unwrap()];
                reader.read_exact(&mut request).unwrap();
                if status.contains("Transfer-Encoding") {
                    write!(socket, "HTTP/1.1 {status}\r\nConnection: close\r\n\r\n").unwrap();
                } else {
                    write!(
                        socket,
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        response.len()
                    )
                    .unwrap();
                }
                // The client can finish as soon as the headers exceed its cap.
                let _ = socket.write_all(response);
                request
            })
            .collect()
    });
    (base, task)
}

const ONE_RETRY: RateLimitRetry = RateLimitRetry {
    max_retries: 1,
    budget: Duration::from_secs(2),
    max_jitter: Duration::ZERO,
};

#[cfg(feature = "client")]
#[tokio::test]
async fn async_snapshot_and_checkpoint_have_independent_receipts() {
    use outcome_hydromancer_rs::Client;
    use outcome_hydromancer_rs::books::{L4BookRequest, L4Snapshot, L4SnapshotLimits};

    let (base, task) = serve(vec![LIMITED, ("200 OK", BOOK), ("200 OK", BOOK)]);
    let client = Client::with_base(&base, KEY.into())
        .unwrap()
        .with_retry(ONE_RETRY)
        .with_deadline(Instant::now() + Duration::from_secs(3));
    let scope = L4BookRequest::new(["#283600"]).unwrap();
    let bootstrap = client.l4_book(&scope).await.unwrap();
    let checkpoint = client.l4_book(&scope).await.unwrap();
    assert_eq!(bootstrap.body, BOOK);
    assert_eq!(checkpoint.body, BOOK);
    assert_eq!(bootstrap.status.as_u16(), 200);
    assert_eq!(bootstrap.retry_after, None);
    assert_eq!(
        L4Snapshot::decode(
            bootstrap.success_body().unwrap(),
            &scope,
            L4SnapshotLimits::default()
        )
        .unwrap()
        .height,
        1212765496
    );
    let requests = task.join().unwrap();
    assert_eq!(
        requests,
        [
            bootstrap.request.clone(),
            bootstrap.request,
            checkpoint.request
        ]
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&requests[0]).unwrap(),
        json!({"type":"l4Book","coins":["#283600"]})
    );
}

#[cfg(feature = "client")]
#[tokio::test]
async fn async_raw_retry_exhaustion_and_chunked_response_limit() {
    use outcome_hydromancer_rs::Client;

    let (base, task) = serve(vec![
        LIMITED,
        LIMITED,
        (
            "200 OK\r\nTransfer-Encoding: chunked",
            b"3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n",
        ),
    ]);
    let client = Client::with_base(&base, KEY.into())
        .unwrap()
        .with_retry(ONE_RETRY);
    let payload = json!({"type":"l4Book","coins":["#1","#2"]});
    let receipt = client.info_raw(&payload).await.unwrap();
    assert_eq!(receipt.status.as_u16(), 429);
    assert_eq!(receipt.retry_after.as_deref(), Some(&b"0"[..]));
    assert_eq!(receipt.body, LIMITED.1);
    assert!(matches!(receipt.success_body(), Err(Error::Status { .. })));
    assert!(matches!(
        client.with_response_limit(5).info_raw(&payload).await,
        Err(Error::ResponseTooLarge { limit: 5 })
    ));
    assert_eq!(
        task.join().unwrap(),
        [
            receipt.request.clone(),
            receipt.request.clone(),
            receipt.request
        ]
    );
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_keeps_trade_and_fill_cursors_and_raw_bytes() {
    use outcome_hydromancer_rs::BlockingClient;

    const FILLS: &[u8] = b"[ {\"time\":50,\"txIndex\":7,\"sz\":\"1.00000\"} ]\n";
    const OPAQUE: &[u8] = br#"{"fills":[],"hasMore":true,"cursor":"opaque+/==:? _\u2603"}"#;
    let (base, task) = serve(vec![
        LIMITED,
        ("200 OK", TRADES),
        ("200 OK", FILLS),
        ("200 OK", OPAQUE),
        ("200 OK", b"[]"),
    ]);
    let client = BlockingClient::with_base(&base, KEY.into())
        .unwrap()
        .with_retry(ONE_RETRY)
        .with_deadline(Instant::now() + Duration::from_secs(3));
    let request = ExecutionHistoryRequest::new("#232500", 1793603700000, 1793604500000, 5);
    let trades = client.trades_by_time(&request).unwrap();
    assert_eq!(trades.body, TRADES);
    let decoded = request.decode_trades(&trades).unwrap();
    assert_eq!(decoded.rows.len(), 5);
    assert_eq!(decoded.rows[0]["px"], "0.58");
    assert_eq!(
        decoded.next_cursor.as_deref(),
        Some("1793603793596_1206126902_1")
    );

    let request = ExecutionHistoryRequest::new("#1", 10, 90, 1);
    let fills = client.fills_by_time(&request).unwrap();
    assert_eq!(fills.body, FILLS);
    let token = request.decode_fills(&fills).unwrap().next_cursor.unwrap();
    assert_eq!(token, "50_7");
    let request = request.cursor(token);
    let fills_next = client.fills_by_time(&request).unwrap();
    let token = request
        .decode_fills(&fills_next)
        .unwrap()
        .next_cursor
        .unwrap();
    assert_eq!(token, "opaque+/==:? _☃");
    let request = request.cursor(&token);
    let fills_last = client.fills_by_time(&request).unwrap();
    assert_eq!(request.decode_fills(&fills_last).unwrap().next_cursor, None);

    let requests = task.join().unwrap();
    assert_eq!(
        requests,
        [
            trades.request.clone(),
            trades.request,
            fills.request,
            fills_next.request,
            fills_last.request
        ]
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&requests[4]).unwrap(),
        json!({
            "type":"fillsByTime","coin":"#1","endTime":90,"limit":1,"cursor":token,
        })
    );
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_preserves_by_id_and_price_receipts_and_refuses_retry_after_budget() {
    use outcome_hydromancer_rs::BlockingClient;
    use outcome_hydromancer_rs::prices::PerpPriceHistoryRequest;

    const SLOW: (&str, &[u8]) = ("429 Too Many Requests\r\nRetry-After: 3", b"try later\n");
    const JSON: &[u8] = b" { \"outcomes\": [], \"questions\": [] }\n";
    let (base, task) = serve(vec![
        ("200 OK", JSON),
        ("200 OK", JSON),
        ("200 OK", b" []\n"),
        SLOW,
    ]);
    let client = BlockingClient::with_base(&base, KEY.into())
        .unwrap()
        .with_retry(ONE_RETRY);
    let registered = client.registered_outcomes_by_id_raw(&[12], &[]).unwrap();
    let settled = client.settled_outcomes_by_id_raw(&[], &[2]).unwrap();
    let prices = client
        .perp_price_history_raw(
            &PerpPriceHistoryRequest::new("BTC", 1)
                .end_time(100)
                .limit(10),
        )
        .unwrap();
    let limited = client.info_raw(&json!({"type": "apiUsage"})).unwrap();
    assert_eq!(limited.status.as_u16(), 429);
    assert_eq!(limited.retry_after, Some(b"3".to_vec()));
    assert_eq!(limited.body, SLOW.1);
    assert_eq!(registered.body, JSON);
    assert_eq!(settled.body, JSON);
    assert_eq!(prices.body, b" []\n");
    let requests = task.join().unwrap();
    assert_eq!(
        requests,
        [
            registered.request,
            settled.request,
            prices.request,
            limited.request
        ]
    );
    let json: Vec<Value> = requests
        .iter()
        .map(|body| serde_json::from_slice(body).unwrap())
        .collect();
    assert_eq!(
        json[0],
        json!({"type":"registeredOutcomesById","outcome_ids":[12],"kind":"all"})
    );
    assert_eq!(
        json[1],
        json!({"type":"settledOutcomesById","question_ids":[2],"kind":"all"})
    );
    assert_eq!(
        json[2],
        json!({"type":"perpPriceHistoryByTime","coin":"BTC","startTime":1,"endTime":100,"limit":10})
    );
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_bounds_chunked_reads_and_withholds_credential_echoes() {
    use outcome_hydromancer_rs::BlockingClient;

    let (base, task) = serve(vec![
        (
            "200 OK\r\nTransfer-Encoding: chunked",
            b"4\r\n0123\r\n2\r\n45\r\n0\r\n\r\n",
        ),
        (
            "403 Forbidden",
            br#"{"correlationId":"mock-test-key","error":"Bearer mock-test-k\u0065y"}"#,
        ),
    ]);
    let payload = json!({"type":"apiUsage"});
    let client = BlockingClient::with_base(&base, KEY.into()).unwrap();
    assert!(matches!(
        client.clone().with_response_limit(5).info_raw(&payload),
        Err(Error::ResponseTooLarge { limit: 5 })
    ));
    assert!(matches!(
        client.info_raw(&payload),
        Err(Error::CredentialEcho)
    ));
    assert_eq!(task.join().unwrap().len(), 2);

    let expired = client.with_deadline(Instant::now()).info_raw(&payload);
    assert!(matches!(expired, Err(Error::Timeout)));
}

const ACCOUNT: &str = "0x0000000000000000000000000000000000000002";
fn recorded_status() -> &'static [u8] {
    include_str!("fixtures/hip4/orders.jsonl")
        .lines()
        .next()
        .unwrap()
        .as_bytes()
}

#[cfg(feature = "client")]
#[tokio::test]
async fn async_status_checks_the_requested_order_and_preserves_a_miss() {
    let (base, task) = serve(vec![("200 OK", recorded_status()), ("200 OK", b"null")]);
    let client = outcome_hydromancer_rs::Client::with_base(&base, KEY.into()).unwrap();
    assert!(client.order_status_by_oid("bad", 1).await.is_err());
    let receipt = client
        .order_status_by_oid(ACCOUNT, 635103570092)
        .await
        .unwrap();
    assert_eq!(receipt.body, recorded_status());
    assert_eq!(
        receipt.order_status().unwrap().unwrap().order.limit_px,
        "0.29557"
    );
    assert_eq!(
        client
            .order_status_by_oid(ACCOUNT, 1)
            .await
            .unwrap()
            .order_status()
            .unwrap(),
        None
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&task.join().unwrap()[0]).unwrap(),
        json!({"type":"orderStatusByOid","user":ACCOUNT,"oid":635103570092_u64})
    );
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_status_rejects_the_wrong_order() {
    let (base, task) = serve(vec![("200 OK", recorded_status())]);
    let client = outcome_hydromancer_rs::BlockingClient::with_base(&base, KEY.into()).unwrap();
    assert!(client.order_status_by_oid(ACCOUNT, 0).is_err());
    let receipt = client.order_status_by_oid(ACCOUNT, 1).unwrap();
    assert!(matches!(
        receipt.order_status(),
        Err(Error::UnexpectedResponse(_))
    ));
    task.join().unwrap();
}
