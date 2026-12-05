use std::sync::{Arc, Mutex};

use serde_json::json;

use super::*;

struct FakeTransport {
    script: Arc<Mutex<VecDeque<Incoming>>>,
    sent: Arc<Mutex<Vec<Value>>>,
    pings: Arc<Mutex<u32>>,
    answer_pings: bool,
    stuck_writes: bool,
}

impl Transport for FakeTransport {
    async fn send(&mut self, text: String) -> Result<()> {
        if self.stuck_writes {
            std::future::pending::<()>().await;
        }
        self.sent
            .lock()
            .unwrap()
            .push(serde_json::from_str(&text).unwrap());
        Ok(())
    }

    async fn recv(&mut self) -> Result<Incoming> {
        let next = self.script.lock().unwrap().pop_front();
        match next {
            Some(incoming) => Ok(incoming),
            None => std::future::pending().await,
        }
    }

    fn close(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }

    async fn ping(&mut self) -> Result<()> {
        *self.pings.lock().unwrap() += 1;
        if self.stuck_writes {
            std::future::pending::<()>().await;
        }
        if self.answer_pings {
            self.script.lock().unwrap().push_back(Incoming::Pong);
        }
        Ok(())
    }
}

#[derive(Default)]
struct FakeConnector {
    connections: VecDeque<Vec<Incoming>>,
    urls: Arc<Mutex<Vec<String>>>,
    sent: Arc<Mutex<Vec<Value>>>,
    pings: Arc<Mutex<u32>>,
    answer_pings: bool,
    stuck_writes: bool,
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
                script: Arc::new(Mutex::new(script.into())),
                sent: Arc::clone(&self.sent),
                pings: Arc::clone(&self.pings),
                answer_pings: self.answer_pings,
                stuck_writes: self.stuck_writes,
            });
        std::future::ready(transport)
    }
}

fn text(value: &Value) -> Incoming {
    Incoming::Text(value.to_string())
}

fn connected(session: &str) -> Incoming {
    text(&json!({"type": "connected", "clientId": "c", "sessionId": session}))
}

fn reconnected(session: &str) -> Incoming {
    text(&json!({
        "type": "reconnected", "clientId": "c", "sessionId": session,
        "subscriptions": ["hip4MarketEvents"], "channels": ["hip4MarketEvents"], "lastSeq": 0
    }))
}

fn ack() -> Incoming {
    text(&json!({
        "type": "subscriptionUpdate", "requestId": "hip4MarketEvents-1",
        "operation": "subscribe", "subscription": {"type": "hip4MarketEvents"},
        "subscribed": ["hip4MarketEvents"], "failed": []
    }))
}

fn event(id: u64, block: u64) -> Value {
    json!({
        "action": "register", "venue": "out", "deployerAddress": "0xe5",
        "time": 1_792_161_061_401_i64, "blockNumber": block, "txIndex": 0,
        "entity": "outcome", "outcomeId": id, "name": "template:binaryPrice",
        "description": "perp:BTC|seconds:60|threshold:81054|time:20261015-1030",
        "sideSpecs": "[{\"name\":\"template:Yes\"},{\"name\":\"template:No\"}]",
        "quoteToken": 0, "settleFraction": null
    })
}

/// Live envelope as observed on mainnet 2026-10-16.
fn frame(seq: u64, events: Vec<Value>) -> Incoming {
    let block = events
        .first()
        .and_then(|e| e["blockNumber"].as_u64())
        .unwrap_or(0);
    text(&json!({
        "type": "hip4MarketEvents", "channel": "hip4MarketEvents", "seq": seq,
        "cursor": format!("{block}:1792161061401:0:2:13228"),
        "events": Value::Array(events), "chunk": 1, "totalChunks": 1, "batchId": 28247777
    }))
}

fn config() -> Hip4Config {
    Hip4Config {
        connect_timeout: Duration::from_secs(1),
        ack_timeout: Duration::from_millis(100),
        ping_interval: Duration::from_millis(20),
        pong_timeout: Duration::from_millis(20),
        write_timeout: Duration::from_millis(20),
        backoff_initial: Duration::from_millis(1),
        backoff_max: Duration::from_millis(1),
    }
}

struct Fixture {
    supervisor: Hip4Supervisor<FakeConnector>,
    urls: Arc<Mutex<Vec<String>>>,
    sent: Arc<Mutex<Vec<Value>>>,
    pings: Arc<Mutex<u32>>,
}

fn fixture(scripts: Vec<Vec<Incoming>>, answer_pings: bool, config: Hip4Config) -> Fixture {
    let connector = FakeConnector {
        connections: scripts.into(),
        answer_pings,
        ..Default::default()
    };
    let urls = Arc::clone(&connector.urls);
    let sent = Arc::clone(&connector.sent);
    let pings = Arc::clone(&connector.pings);
    Fixture {
        supervisor: Hip4Supervisor::new(connector, "wss://h/ws", "key", config),
        urls,
        sent,
        pings,
    }
}

async fn take(s: &mut Hip4Supervisor<FakeConnector>, n: usize) -> Vec<Hip4Output> {
    let mut out = Vec::new();
    for _ in 0..n {
        out.push(s.next().await.unwrap());
    }
    out
}

fn ids(output: &Hip4Output) -> Vec<u64> {
    match output {
        Hip4Output::Events { events, .. } => events.iter().filter_map(|e| e.outcome_id).collect(),
        other => panic!("expected events, got {other:?}"),
    }
}

fn commit(s: &mut Hip4Supervisor<FakeConnector>, output: &Hip4Output) {
    let Hip4Output::Events { cursor, .. } = output else {
        panic!("expected events, got {output:?}");
    };
    s.commit(cursor.clone());
}

#[tokio::test]
async fn an_uncommitted_frame_is_replayed_after_a_forced_reconnect() {
    let mut f = fixture(
        vec![
            vec![
                connected("s1"),
                ack(),
                frame(1, vec![event(1, 10)]),
                frame(2, vec![event(2, 11)]),
            ],
            vec![reconnected("s1")],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 3).await;
    commit(&mut f.supervisor, &out[1]);
    f.supervisor.reconnect("write failed");
    let out = take(&mut f.supervisor, 2).await;
    assert!(matches!(&out[0], Hip4Output::Disconnected { reason, .. } if reason == "write failed"));
    assert!(matches!(out[1], Hip4Output::Live { resumed: true, .. }));
    assert!(
        f.urls.lock().unwrap()[1].ends_with("cursor=10%3A1792161061401%3A0%3A2%3A13228"),
        "resumes after the last stored frame, not the failed one"
    );
}

#[tokio::test]
async fn repeated_failed_writes_back_off_until_a_commit() {
    let mut f = fixture(
        vec![
            vec![connected("s1"), ack(), frame(1, vec![event(1, 10)])],
            vec![reconnected("s1"), frame(2, vec![event(2, 11)])],
            vec![reconnected("s1"), frame(3, vec![event(3, 12)])],
            vec![reconnected("s1")],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            backoff_initial: Duration::from_millis(10),
            backoff_max: Duration::from_secs(1),
            ..config()
        },
    );
    let retry_in = |output: &Hip4Output| match output {
        Hip4Output::Disconnected { retry_in, .. } => *retry_in,
        other => panic!("expected disconnected, got {other:?}"),
    };
    take(&mut f.supervisor, 2).await;
    f.supervisor.reconnect("write failed");
    let first = take(&mut f.supervisor, 3).await;
    f.supervisor.reconnect("write failed");
    let second = take(&mut f.supervisor, 3).await;
    assert!(
        retry_in(&second[0]) > retry_in(&first[0]),
        "a resumed session does not reset the backoff while writes fail"
    );
    commit(&mut f.supervisor, &second[2]);
    f.supervisor.reconnect("write failed");
    let third = take(&mut f.supervisor, 1).await;
    assert!(retry_in(&third[0]) <= retry_in(&first[0]) * 2);
}

#[tokio::test]
async fn a_live_frame_during_an_unfinished_replay_does_not_move_the_cursor() {
    let mut f = fixture(
        vec![
            vec![connected("s1"), ack(), Incoming::Closed(None)],
            vec![
                reconnected("s1"),
                text(&json!({
                    "type": "replay", "channel": "hip4MarketEvents",
                    "cursor": "11:1:0:2:5", "chunk": 1, "totalChunks": 2,
                    "data": [event(5, 11)]
                })),
                frame(9, vec![event(9, 20)]),
                text(&json!({
                    "type": "replay", "channel": "hip4MarketEvents",
                    "cursor": "12:1:0:2:6", "chunk": 2, "totalChunks": 2,
                    "data": [event(6, 12)]
                })),
                frame(10, vec![event(10, 21)]),
            ],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 7).await;
    commit(&mut f.supervisor, &out[3]);
    assert_eq!(ids(&out[4]), vec![9]);
    commit(&mut f.supervisor, &out[4]);
    assert_eq!(
        f.supervisor.cursor(),
        Some("11:1:0:2:5"),
        "a live cursor past an unstored replay chunk is not committed"
    );
    commit(&mut f.supervisor, &out[5]);
    assert_eq!(f.supervisor.cursor(), Some("12:1:0:2:6"));
    commit(&mut f.supervisor, &out[6]);
    assert_eq!(
        f.supervisor.cursor(),
        Some("21:1792161061401:0:2:13228"),
        "live commits again once the replay is done"
    );
}

#[tokio::test]
async fn subscribes_then_hands_out_events_and_tracks_the_cursor() {
    let mut f = fixture(
        vec![vec![
            connected("s1"),
            ack(),
            frame(1, vec![event(12737, 10)]),
        ]],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 2).await;
    assert_eq!(
        out[0],
        Hip4Output::Live {
            session_id: "s1".into(),
            resumed: false
        }
    );
    assert_eq!(ids(&out[1]), vec![12737]);
    assert_eq!(f.supervisor.cursor(), None, "not committed yet");
    commit(&mut f.supervisor, &out[1]);
    assert_eq!(f.supervisor.cursor(), Some("10:1792161061401:0:2:13228"));
    let sent = f.sent.lock().unwrap();
    assert_eq!(sent[0]["method"], "subscribe");
    assert_eq!(sent[0]["subscription"]["type"], "hip4MarketEvents");
    assert_eq!(f.urls.lock().unwrap()[0], "wss://h/ws?token=key");
}

#[tokio::test]
async fn resumes_with_session_and_cursor_and_keeps_the_subscription() {
    let mut f = fixture(
        vec![
            vec![
                connected("s1"),
                ack(),
                frame(1, vec![event(1, 10)]),
                Incoming::Closed(None),
            ],
            vec![reconnected("s1")],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 2).await;
    commit(&mut f.supervisor, &out[1]);
    let out = take(&mut f.supervisor, 2).await;
    assert!(matches!(out[0], Hip4Output::Disconnected { .. }));
    assert_eq!(
        out[1],
        Hip4Output::Live {
            session_id: "s1".into(),
            resumed: true
        }
    );
    assert_eq!(
        f.urls.lock().unwrap()[1],
        "wss://h/ws?token=key&sessionId=s1&cursor=10%3A1792161061401%3A0%3A2%3A13228"
    );
    assert_eq!(f.sent.lock().unwrap().len(), 1, "no second subscribe");
}

#[tokio::test]
async fn a_resume_without_the_channel_resubscribes_before_going_live() {
    let without = || {
        text(&json!({
            "type": "reconnected", "clientId": "c", "sessionId": "s1",
            "subscriptions": [], "channels": [], "lastSeq": 0
        }))
    };
    let mut f = fixture(
        vec![
            vec![connected("s1"), ack(), Incoming::Closed(None)],
            vec![without()],
            vec![without(), ack()],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 4).await;
    assert!(
        matches!(&out[2], Hip4Output::Disconnected { reason, .. } if reason == "timed out waiting for subscription ack"),
        "not live without an ack: {out:?}"
    );
    assert_eq!(
        out[3],
        Hip4Output::Live {
            session_id: "s1".into(),
            resumed: false
        }
    );
    let sent = f.sent.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert!(sent.iter().all(|s| s["method"] == "subscribe"));
}

#[tokio::test]
async fn an_unsubscribe_after_the_ack_drops_the_connection() {
    let mut f = fixture(
        vec![
            vec![
                connected("s1"),
                ack(),
                text(&json!({
                    "type": "subscriptionUpdate", "requestId": "hip4MarketEvents-9",
                    "operation": "unsubscribe", "unsubscribed": ["hip4MarketEvents"]
                })),
            ],
            vec![reconnected("s1")],
        ],
        true,
        config(),
    );
    let out = take(&mut f.supervisor, 3).await;
    assert!(
        matches!(&out[1], Hip4Output::Disconnected { reason, .. } if reason.contains("unsubscribed")),
        "{out:?}"
    );
    assert!(matches!(out[2], Hip4Output::Live { resumed: true, .. }));
}

#[tokio::test]
async fn a_subscribe_error_after_the_ack_drops_the_connection() {
    let mut f = fixture(
        vec![
            vec![
                connected("s1"),
                ack(),
                text(&json!({
                    "type": "error", "requestId": "hip4MarketEvents-1",
                    "message": "subscription failed", "code": "internal"
                })),
            ],
            vec![reconnected("s1")],
        ],
        true,
        config(),
    );
    let out = take(&mut f.supervisor, 4).await;
    assert!(matches!(&out[1], Hip4Output::ServerError(_)), "{out:?}");
    assert!(
        matches!(&out[2], Hip4Output::Disconnected { reason, .. } if reason == "subscribe refused"),
        "{out:?}"
    );
    assert!(matches!(out[3], Hip4Output::Live { resumed: true, .. }));
}

#[tokio::test]
async fn a_new_session_after_a_drop_reports_a_gap_and_resubscribes() {
    let mut f = fixture(
        vec![
            vec![connected("s1"), ack(), Incoming::Closed(None)],
            vec![connected("s2"), ack()],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 4).await;
    assert!(matches!(out[1], Hip4Output::Disconnected { .. }));
    assert_eq!(
        out[2],
        Hip4Output::Gap {
            reason: Hip4GapReason::SessionLost
        }
    );
    assert_eq!(
        out[3],
        Hip4Output::Live {
            session_id: "s2".into(),
            resumed: false
        }
    );
    assert_eq!(f.sent.lock().unwrap().len(), 2);
}

/// A restart resumes the stored session and replays after the stored cursor.
#[tokio::test]
async fn a_stored_position_resumes_on_the_first_connect() {
    let f = fixture(
        vec![vec![reconnected("s1")]],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let mut supervisor = f.supervisor.resuming("s1".into(), "10:1:0:2:7".into());
    let out = take(&mut supervisor, 1).await;
    assert!(matches!(out[0], Hip4Output::Live { resumed: true, .. }));
    assert_eq!(
        f.urls.lock().unwrap()[0],
        "wss://h/ws?token=key&sessionId=s1&cursor=10%3A1%3A0%3A2%3A7"
    );
    assert_eq!(supervisor.cursor(), Some("10:1:0:2:7"));
    assert!(
        f.sent.lock().unwrap().is_empty(),
        "the session kept its subscription"
    );
}

/// The server dropped the stored session: report the gap, then subscribe.
#[tokio::test]
async fn a_stored_session_the_server_lost_is_a_gap() {
    let f = fixture(
        vec![vec![connected("s2"), ack()]],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let mut supervisor = f.supervisor.resuming("s1".into(), "10:1:0:2:7".into());
    let out = take(&mut supervisor, 2).await;
    assert_eq!(
        out[0],
        Hip4Output::Gap {
            reason: Hip4GapReason::SessionLost
        }
    );
    assert!(matches!(out[1], Hip4Output::Live { resumed: false, .. }));
}

#[tokio::test]
async fn a_seq_jump_is_a_gap() {
    let mut f = fixture(
        vec![vec![
            connected("s1"),
            ack(),
            frame(1, vec![event(1, 10)]),
            frame(3, vec![event(2, 12)]),
        ]],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 4).await;
    assert_eq!(
        out[2],
        Hip4Output::Gap {
            reason: Hip4GapReason::SeqJump {
                expected: 2,
                got: 3
            }
        }
    );
    assert_eq!(ids(&out[3]), vec![2]);
}

#[tokio::test]
async fn an_unreadable_event_does_not_drop_its_frame() {
    let mut f = fixture(
        vec![vec![
            connected("s1"),
            ack(),
            frame(1, vec![event(1, 10), json!({"foo": 1})]),
        ]],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 3).await;
    assert!(matches!(out[1], Hip4Output::Unusable { .. }));
    assert_eq!(ids(&out[2]), vec![1]);
}

#[tokio::test]
async fn replay_chunks_are_events_and_has_gap_is_reported() {
    let mut f = fixture(
        vec![
            vec![connected("s1"), ack(), Incoming::Closed(None)],
            vec![
                reconnected("s1"),
                text(&json!({
                    "type": "replay", "channel": "hip4MarketEvents", "hasGap": true,
                    "cursor": "11:1:0:2:5", "chunk": 1, "totalChunks": 1,
                    "data": [event(5, 11)]
                })),
            ],
        ],
        false,
        Hip4Config {
            ping_interval: Duration::from_secs(60),
            ..config()
        },
    );
    let out = take(&mut f.supervisor, 5).await;
    assert_eq!(
        out[3],
        Hip4Output::Gap {
            reason: Hip4GapReason::ReplayGap
        }
    );
    assert!(matches!(&out[4], Hip4Output::Events { replay: true, .. }));
    assert_eq!(ids(&out[4]), vec![5]);
    commit(&mut f.supervisor, &out[4]);
    assert_eq!(f.supervisor.cursor(), Some("11:1:0:2:5"));
}

#[tokio::test]
async fn pongs_keep_a_quiet_socket_alive() {
    let mut f = fixture(vec![vec![connected("s1"), ack()]], true, config());
    let out = take(&mut f.supervisor, 3).await;
    assert!(matches!(out[0], Hip4Output::Live { .. }));
    assert_eq!(out[1..], [Hip4Output::Alive, Hip4Output::Alive]);
    assert!(*f.pings.lock().unwrap() >= 2);
}

#[tokio::test]
async fn no_pong_drops_the_connection() {
    let mut f = fixture(vec![vec![connected("s1"), ack()], vec![]], false, config());
    let out = take(&mut f.supervisor, 2).await;
    assert!(
        matches!(&out[1], Hip4Output::Disconnected { reason, .. } if reason.starts_with("no frame within")),
        "{out:?}"
    );
    assert_eq!(*f.pings.lock().unwrap(), 1);
}

fn stuck_writes_supervisor(scripts: Vec<Vec<Incoming>>) -> Hip4Supervisor<FakeConnector> {
    let connector = FakeConnector {
        connections: scripts.into(),
        stuck_writes: true,
        ..Default::default()
    };
    Hip4Supervisor::new(connector, "wss://h/ws", "key", config())
}

#[tokio::test]
async fn a_stuck_subscribe_drops_the_connection() {
    let mut s = stuck_writes_supervisor(vec![vec![connected("s1")], vec![]]);
    let out = take(&mut s, 1).await;
    assert!(
        matches!(&out[0], Hip4Output::Disconnected { reason, .. } if reason == "write timed out"),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_stuck_ping_drops_the_connection() {
    let mut s = stuck_writes_supervisor(vec![vec![reconnected("s1")], vec![]]);
    let out = take(&mut s, 2).await;
    assert!(matches!(out[0], Hip4Output::Live { .. }), "{out:?}");
    assert!(
        matches!(&out[1], Hip4Output::Disconnected { reason, .. } if reason == "write timed out"),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_silent_server_times_out_the_greeting() {
    let mut f = fixture(vec![vec![]], false, config());
    let out = take(&mut f.supervisor, 1).await;
    assert!(
        matches!(&out[0], Hip4Output::Disconnected { reason, .. } if reason == "timed out waiting for server greeting"),
        "{out:?}"
    );
}
