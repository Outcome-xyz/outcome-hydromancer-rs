use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use super::*;
use crate::prices::PerpPriceRow;
use crate::ws::stream::{Incoming, Transport};

type Script = VecDeque<Incoming>;

struct FakeTransport {
    script: Script,
    sent: Arc<Mutex<Vec<Value>>>,
}

impl Transport for FakeTransport {
    fn send(&mut self, text: String) -> impl Future<Output = Result<()>> + Send {
        self.sent
            .lock()
            .unwrap()
            .push(serde_json::from_str(&text).unwrap());
        std::future::ready(Ok(()))
    }

    async fn recv(&mut self) -> Result<Incoming> {
        match self.script.pop_front() {
            Some(incoming) => Ok(incoming),
            // An exhausted script hangs, so ack/hello timeouts can fire.
            None => std::future::pending().await,
        }
    }

    fn close(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

#[derive(Default)]
struct FakeConnector {
    connections: VecDeque<Script>,
    urls: Arc<Mutex<Vec<String>>>,
    sent: Arc<Mutex<Vec<Value>>>,
}

impl Connector for FakeConnector {
    type Transport = FakeTransport;

    fn connect(&mut self, url: &str) -> impl Future<Output = Result<FakeTransport>> + Send {
        self.urls.lock().unwrap().push(url.to_string());
        let transport = self
            .connections
            .pop_front()
            .ok_or_else(|| Error::Protocol("no scripted connection left".into()))
            .map(|script| FakeTransport {
                script,
                sent: Arc::clone(&self.sent),
            });
        std::future::ready(transport)
    }
}

struct FakeFiller {
    calls: Arc<Mutex<Vec<(String, i64, i64)>>>,
    result: std::result::Result<Vec<PerpPriceRow>, String>,
}

impl GapFiller for FakeFiller {
    fn fill(
        &self,
        coin: &str,
        from_ms: i64,
        until_ms: i64,
    ) -> impl Future<Output = std::result::Result<Vec<PerpPriceRow>, FillError>> + Send {
        self.calls
            .lock()
            .unwrap()
            .push((coin.to_string(), from_ms, until_ms));
        std::future::ready(self.result.clone().map_err(Into::into))
    }
}

fn text(value: &Value) -> Incoming {
    Incoming::Text(value.to_string())
}

fn connected(session: &str) -> Incoming {
    text(&json!({"type": "connected", "clientId": "c", "sessionId": session}))
}

fn reconnected(session: &str) -> Incoming {
    text(
        &json!({"type": "reconnected", "clientId": "c", "sessionId": session, "channels": ["perpPrices"]}),
    )
}

fn ack(request_id: &str, coins: &[&str]) -> Incoming {
    text(&json!({
        "type": "subscriptionUpdate", "requestId": request_id, "operation": "subscribe",
        "subscription": {"type": "perpPrices", "coins": coins},
        "subscribed": ["perpPrices"], "failed": []
    }))
}

const T0: i64 = 1_788_000_000_000;

fn row_value(coin: &str, block: u64) -> Value {
    json!({
        "time": T0 + block.cast_signed(),
        "blockNumber": block,
        "dex": if coin.contains(':') { "xyz" } else { "hyperliquid" },
        "coin": coin,
        "markPx": "1.0"
    })
}

fn row(coin: &str, block: u64) -> PerpPriceRow {
    serde_json::from_value(row_value(coin, block)).unwrap()
}

fn frame(seq: u64, block: u64, rows: Vec<Value>) -> Incoming {
    text(&json!({
        "type": "perpPrices", "channel": "perpPrices", "seq": seq,
        "cursor": format!("{block}:{}", T0 + block.cast_signed()),
        "data": {"height": block, "timestamp": T0 + block.cast_signed(), "prices": Value::Array(rows)}
    }))
}

fn replay(has_gap: bool, rows: Vec<Value>) -> Incoming {
    let mut value = json!({
        "type": "replay", "channel": "perpPrices", "cursor": "900:1788000000900",
        "count": rows.len(), "chunk": 1, "totalChunks": 1, "data": Value::Array(rows)
    });
    if has_gap {
        value["hasGap"] = json!(true);
    }
    text(&value)
}

fn config() -> Config {
    Config {
        connect_timeout: Duration::from_secs(1),
        ack_timeout: Duration::from_millis(100),
        backoff_initial: Duration::from_millis(1),
        backoff_max: Duration::from_millis(1),
        gap_fill_window: Duration::from_secs(300),
    }
}

type Fixture = (
    Supervisor<FakeConnector>,
    Arc<Mutex<Vec<String>>>,
    Arc<Mutex<Vec<Value>>>,
);

fn supervisor(scripts: Vec<Vec<Incoming>>, coins: &[&str]) -> Fixture {
    let connector = FakeConnector {
        connections: scripts.into_iter().map(VecDeque::from).collect(),
        ..Default::default()
    };
    let urls = Arc::clone(&connector.urls);
    let sent = Arc::clone(&connector.sent);
    let supervisor =
        Supervisor::new(connector, "wss://h/ws", "key", coins.to_vec(), config()).unwrap();
    (supervisor, urls, sent)
}

async fn take<C: Connector, G: GapFiller>(s: &mut Supervisor<C, G>, n: usize) -> Vec<Output> {
    let mut out = Vec::new();
    for _ in 0..n {
        out.push(s.next().await.unwrap());
    }
    out
}

fn coins_of(payload: &Value) -> Vec<String> {
    payload["subscription"]["coins"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn fresh_session_subscribes_then_streams() {
    let (mut s, urls, sent) = supervisor(
        vec![vec![
            connected("s1"),
            ack("perpPrices-1", &["BTC", "xyz:GOLD"]),
            frame(1, 10, vec![row_value("BTC", 10)]),
            Incoming::Closed(Some("1000 bye".into())),
        ]],
        &["xyz:GOLD", "BTC"],
    );
    let out = take(&mut s, 4).await;
    assert_eq!(
        out[0],
        Output::Connected {
            session_id: "s1".into()
        }
    );
    assert_eq!(
        out[1],
        Output::CoinSetApplied {
            coins: vec!["BTC".into(), "xyz:GOLD".into()]
        }
    );
    assert!(matches!(&out[2], Output::Prices(f) if f.prices().len() == 1));
    assert!(matches!(&out[3], Output::Disconnected { reason, .. } if reason.contains("1000 bye")));

    assert_eq!(urls.lock().unwrap()[0], "wss://h/ws?token=key");
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["method"], "subscribe");
    assert_eq!(sent[0]["requestId"], "perpPrices-1");
    assert_eq!(coins_of(&sent[0]), ["BTC", "xyz:GOLD"]);
    assert_eq!(s.last_cursor(), Some("10:1788000000010"));
    assert_eq!(s.session_id(), Some("s1"));
}

#[tokio::test]
async fn resume_sends_session_and_cursor_and_skips_resubscribe() {
    let (mut s, urls, sent) = supervisor(
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC"]),
                frame(1, 10, vec![row_value("BTC", 10)]),
                Incoming::Closed(None),
            ],
            vec![
                reconnected("s1"),
                replay(false, vec![row_value("BTC", 20)]),
                frame(1, 20, vec![row_value("BTC", 20)]),
                frame(2, 21, vec![row_value("BTC", 21)]),
                Incoming::Closed(None),
            ],
        ],
        &["BTC"],
    );
    let out = take(&mut s, 9).await;
    assert!(matches!(out[3], Output::Disconnected { .. }));
    assert_eq!(
        out[4],
        Output::Reconnected {
            session_id: "s1".into()
        }
    );
    assert!(matches!(&out[5], Output::Replayed { rows, .. } if rows.len() == 1));
    assert!(matches!(&out[6], Output::Prices(f) if f.is_empty() && f.height() == 20));
    assert!(matches!(&out[7], Output::Prices(f) if f.prices().len() == 1));
    assert!(matches!(out[8], Output::Disconnected { .. }));

    let urls = urls.lock().unwrap();
    assert_eq!(
        urls[1],
        "wss://h/ws?token=key&sessionId=s1&cursor=10%3A1788000000010"
    );
    assert_eq!(sent.lock().unwrap().len(), 1, "no re-subscribe on resume");
    assert_eq!(s.last_cursor(), Some("21:1788000000021"));
}

#[tokio::test]
async fn session_lost_resubscribes_and_reports() {
    let (mut s, _, sent) = supervisor(
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC"]),
                Incoming::Closed(None),
            ],
            vec![
                connected("s2"),
                ack("perpPrices-2", &["BTC"]),
                Incoming::Closed(None),
            ],
        ],
        &["BTC"],
    );
    let out = take(&mut s, 7).await;
    assert_eq!(
        out[3],
        Output::SessionLost {
            previous_session_id: "s1".into()
        }
    );
    assert_eq!(
        out[4],
        Output::Connected {
            session_id: "s2".into()
        }
    );
    assert!(matches!(out[5], Output::CoinSetApplied { .. }));
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1]["requestId"], "perpPrices-2");
    assert_eq!(coins_of(&sent[1]), ["BTC"]);
}

#[tokio::test]
async fn gap_is_filled_from_rest_inside_window() {
    let (s, _, _) = supervisor(
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC", "ETH"]),
                frame(1, 10, vec![row_value("BTC", 10)]),
                Incoming::Closed(None),
            ],
            vec![
                reconnected("s1"),
                replay(true, vec![row_value("BTC", 50)]),
                Incoming::Closed(None),
            ],
        ],
        &["BTC", "ETH"],
    );
    let calls = Arc::new(Mutex::new(Vec::new()));
    let filler = FakeFiller {
        calls: Arc::clone(&calls),
        // Boundaries excluded, interior kept.
        result: Ok(vec![row("BTC", 10), row("BTC", 30), row("BTC", 50)]),
    };
    let mut s = s.with_gap_filler(filler);
    let out = take(&mut s, 7).await;
    assert_eq!(
        out[4],
        Output::Reconnected {
            session_id: "s1".into()
        }
    );
    let Output::GapFilled {
        from_ms,
        until_ms,
        rows,
    } = &out[5]
    else {
        panic!("expected GapFilled, got {:?}", out[5]);
    };
    assert_eq!((*from_ms, *until_ms), (T0 + 10, T0 + 50));
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|r| r.block_number == 30));
    assert!(matches!(&out[6], Output::Replayed { rows, .. } if rows.len() == 1));

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], ("BTC".into(), T0 + 10, T0 + 50));
    assert_eq!(calls[1].0, "ETH");
}

#[tokio::test]
async fn gap_without_filler_or_beyond_window_is_reported() {
    let scripts = || {
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC"]),
                frame(1, 10, vec![row_value("BTC", 10)]),
                Incoming::Closed(None),
            ],
            vec![
                reconnected("s1"),
                replay(true, vec![row_value("BTC", 50)]),
                Incoming::Closed(None),
            ],
        ]
    };
    let (mut s, _, _) = supervisor(scripts(), &["BTC"]);
    let out = take(&mut s, 6).await;
    assert!(
        matches!(&out[5], Output::Gap { after_cursor: Some(c), until_ms: Some(u), reason }
            if c == "10:1788000000010" && *u == T0 + 50 && *reason == GapReason::NoFiller)
    );

    let (s, _, _) = supervisor(scripts(), &["BTC"]);
    let filler = FakeFiller {
        calls: Arc::default(),
        result: Ok(vec![]),
    };
    let mut s = s.with_gap_filler(filler);
    s.config.gap_fill_window = Duration::from_millis(1);
    let out = take(&mut s, 6).await;
    assert!(matches!(
        &out[5],
        Output::Gap {
            reason: GapReason::TooWide { window_ms: 1, .. },
            ..
        }
    ));
}

#[tokio::test]
async fn rest_failure_during_fill_is_a_gap_not_silence() {
    let (s, _, _) = supervisor(
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC"]),
                frame(1, 10, vec![]),
                Incoming::Closed(None),
            ],
            vec![
                reconnected("s1"),
                replay(true, vec![]),
                Incoming::Closed(None),
            ],
        ],
        &["BTC"],
    );
    let filler = FakeFiller {
        calls: Arc::default(),
        result: Err("HTTP 500".into()),
    };
    let mut s = s.with_gap_filler(filler);
    let out = take(&mut s, 6).await;
    assert!(matches!(
        &out[5],
        Output::Gap { reason: GapReason::FillFailed { coin, error }, .. } if coin == "BTC" && error == "HTTP 500"
    ));
}

#[tokio::test]
async fn missing_ack_and_missing_greeting_time_out() {
    let (mut s, _, _) = supervisor(vec![vec![connected("s1")], vec![]], &["BTC"]);
    let out = take(&mut s, 3).await;
    assert!(matches!(out[0], Output::Connected { .. }));
    assert!(
        matches!(&out[1], Output::Disconnected { reason, .. } if reason.contains("subscription ack"))
    );
    assert!(
        matches!(&out[2], Output::Disconnected { reason, .. } if reason.contains("server greeting"))
    );
}

#[tokio::test]
async fn server_error_clears_pending_ack() {
    let (mut s, _, _) = supervisor(
        vec![vec![
            connected("s1"),
            text(
                &json!({"type": "error", "requestId": "perpPrices-1", "message": "Too many coins", "code": "too_many_coins"}),
            ),
            frame(1, 10, vec![]),
            Incoming::Closed(None),
        ]],
        &["BTC"],
    );
    let out = take(&mut s, 4).await;
    assert!(matches!(&out[1], Output::ServerError(e) if e.message == "Too many coins"));
    assert!(
        matches!(out[2], Output::Prices(_)),
        "no ack timeout after error"
    );
    assert!(matches!(&out[3], Output::Disconnected { reason, .. } if !reason.contains("ack")));
    assert!(s.applied_coins().is_empty());
}

#[tokio::test]
async fn coin_set_changes_apply_on_ack_and_survive_session_loss() {
    let (mut s, _, sent) = supervisor(
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC"]),
                ack("perpPrices-2", &["ETH"]),
                text(
                    &json!({"type": "subscriptionUpdate", "requestId": "perpPrices-3", "operation": "unsubscribe", "unsubscribed": ["perpPrices"]}),
                ),
                Incoming::Closed(None),
            ],
            vec![
                connected("s2"),
                ack("perpPrices-4", &["ETH"]),
                Incoming::Closed(None),
            ],
        ],
        &["BTC"],
    );
    let out = take(&mut s, 2).await;
    assert!(matches!(&out[1], Output::CoinSetApplied { coins } if coins == &["BTC"]));

    s.add_coins(["ETH"]).await.unwrap();
    assert_eq!(s.applied_coins().len(), 1, "not applied before ack");
    let out = take(&mut s, 1).await;
    assert!(matches!(&out[0], Output::CoinSetApplied { coins } if coins == &["BTC", "ETH"]));

    s.remove_coins(["BTC"]).await.unwrap();
    let out = take(&mut s, 1).await;
    assert!(matches!(&out[0], Output::CoinSetApplied { coins } if coins == &["ETH"]));

    let out = take(&mut s, 4).await;
    assert!(matches!(out[0], Output::Disconnected { .. }));
    assert!(matches!(out[1], Output::SessionLost { .. }));
    assert!(matches!(out[2], Output::Connected { .. }));
    assert!(matches!(&out[3], Output::CoinSetApplied { coins } if coins == &["ETH"]));

    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 4);
    assert_eq!(coins_of(&sent[1]), ["ETH"]);
    assert_eq!(sent[2]["method"], "unsubscribe");
    assert_eq!(coins_of(&sent[2]), ["BTC"]);
    assert_eq!(
        coins_of(&sent[3]),
        ["ETH"],
        "re-subscribe uses current desired set"
    );
}

#[tokio::test]
async fn resume_reconciles_coins_changed_while_disconnected() {
    let (mut s, _, sent) = supervisor(
        vec![
            vec![
                connected("s1"),
                ack("perpPrices-1", &["BTC"]),
                Incoming::Closed(None),
            ],
            vec![
                reconnected("s1"),
                ack("perpPrices-2", &["ETH"]),
                Incoming::Closed(None),
            ],
        ],
        &["BTC"],
    );
    take(&mut s, 3).await;
    s.add_coins(["ETH"]).await.unwrap();
    let out = take(&mut s, 2).await;
    assert!(matches!(out[0], Output::Reconnected { .. }));
    assert!(matches!(&out[1], Output::CoinSetApplied { coins } if coins == &["BTC", "ETH"]));
    let sent = sent.lock().unwrap();
    assert_eq!(
        coins_of(&sent[1]),
        ["ETH"],
        "only the delta is sent on resume"
    );
}

#[test]
fn backoff_grows_and_is_capped() {
    let initial = Duration::from_millis(100);
    let max = Duration::from_millis(450);
    let expected = [100u64, 200, 400, 450, 450, 450];
    for (attempt, expected) in (1u32..).zip(expected) {
        let got =
            u64::try_from(backoff_with_jitter(initial, max, attempt, 1.0).as_millis()).unwrap();
        assert_eq!(got, expected, "attempt {attempt}");
    }
}

#[test]
fn backoff_jitter_scales_the_base_and_respects_the_cap() {
    let initial = Duration::from_millis(100);
    let max = Duration::from_millis(450);
    assert_eq!(backoff_with_jitter(initial, max, 1, 0.75).as_millis(), 75);
    assert_eq!(backoff_with_jitter(initial, max, 1, 1.25).as_millis(), 125);
    // Jitter above 1.0 never pushes past the cap.
    assert_eq!(backoff_with_jitter(initial, max, 3, 1.25).as_millis(), 450);
    assert_eq!(backoff_with_jitter(initial, max, 10, 1.25).as_millis(), 450);
    // A huge attempt count saturates instead of overflowing.
    assert_eq!(backoff_with_jitter(initial, max, u32::MAX, 1.0), max);
}

#[tokio::test]
async fn supervisor_backoff_stays_within_jitter_band() {
    let (mut s, _, _) = supervisor(vec![], &["BTC"]);
    s.config.backoff_initial = Duration::from_millis(100);
    s.config.backoff_max = Duration::from_millis(450);
    for _ in 0..50 {
        let got = s.backoff(1).as_millis();
        assert!((75..125).contains(&got), "attempt 1: {got}ms");
        assert!(s.backoff(9) <= s.config.backoff_max);
    }
}

#[tokio::test]
async fn close_stops_the_loop() {
    let (mut s, _, _) = supervisor(vec![vec![connected("s1")]], &["BTC"]);
    take(&mut s, 1).await;
    s.close().await.unwrap();
    assert!(matches!(s.next().await, Err(Error::Closed(_))));
}

#[tokio::test]
async fn empty_coin_set_is_rejected() {
    let err = Supervisor::<FakeConnector>::new(
        FakeConnector::default(),
        "wss://h/ws",
        "key",
        Vec::<String>::new(),
        config(),
    )
    .err()
    .unwrap();
    assert!(matches!(err, Error::Coins(CoinSetError::Empty)));
}
