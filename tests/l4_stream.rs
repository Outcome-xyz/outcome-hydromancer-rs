//! L4 streaming over scripted transports and a local WebSocket server.

#![cfg(feature = "ws")]

use std::collections::VecDeque;
use std::future::{Future, ready};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use outcome_hydromancer_rs::books::L4BookRequest;
use outcome_hydromancer_rs::ws::{
    Connector, Error, Incoming, L4Change, L4Channel, L4Config, L4Diff, L4Event, L4Gap, L4Session,
    RawIncoming, Result as WsResult, Transport, TungsteniteConnector,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::{
    Message,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

const KEY: &str = "mock+key/secret";
const REAL_L4: &str = include_str!("fixtures/l4_ws_mainnet_2026-11-26.jsonl");
const COINS: [&str; 2] = ["#459130", "#459131"];

fn scope() -> L4BookRequest {
    L4BookRequest::new(COINS).unwrap()
}

fn book() -> &'static str {
    REAL_L4.lines().nth(2).unwrap()
}

fn price(seq: u64) -> String {
    json!({
        "type":"perpPrices","channel":"perpPrices","seq":seq,"cursor":"price:opaque+/==",
        "data":{"height":42,"timestamp":1795704813099u64,"prices":[{
            "time":1795704813099u64,"blockNumber":42,"dex":"hyperliquid","coin":"BTC","markPx":"78340.00"
        }]}
    }).to_string()
}

async fn serve_both_channels(listener: TcpListener) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
    let mut subscriptions = Vec::new();
    for _ in 0..2 {
        let frame = ws.next().await.unwrap().unwrap();
        subscriptions.push(serde_json::from_slice::<Value>(&frame.into_data()).unwrap());
    }
    let [l4, prices] = subscriptions.as_slice() else {
        unreachable!()
    };
    assert_eq!(l4["method"], "subscribe");
    assert_eq!(
        l4["subscription"],
        json!({"type": "l4BookUpdates", "coins": COINS, "merge": false})
    );
    assert_eq!(prices["method"], "subscribe");
    assert_eq!(
        prices["subscription"],
        json!({"type": "perpPrices", "coins": ["BTC"]})
    );

    let mut tape = REAL_L4.lines();
    for raw in tape.by_ref().take(2) {
        ws.send(Message::text(raw)).await.unwrap();
    }
    let price_ack = json!({
        "channel":"subscriptionResponse",
        "data":{"requestId":prices["requestId"],"subscription":{"type":"perpPrices","coins":["BTC"]}}
    });
    ws.send(Message::text(price_ack.to_string())).await.unwrap();
    // Keep the whitespace and newline, including over a binary message.
    ws.send(Message::binary(format!("  {}\n", book()).into_bytes()))
        .await
        .unwrap();
    ws.send(Message::text(price(1))).await.unwrap();
    ws.send(Message::text(" { \"type\": \"ping\" } "))
        .await
        .unwrap();
    let pong: Value =
        serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(pong["method"], "pong");
    ws.send(Message::Ping(b"native-heartbeat".to_vec().into()))
        .await
        .unwrap();
    let pong = ws.next().await.unwrap().unwrap();
    assert_eq!(pong, Message::Pong(b"native-heartbeat".to_vec().into()));
    ws.close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: KEY.into(),
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn one_socket_subscribes_to_both_channels_and_journals_before_dispatch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_both_channels(listener));

    let mut session = L4Session::connect(
        &mut TungsteniteConnector::default(),
        &url,
        KEY.into(),
        &scope(),
        Some(&["BTC"]),
        L4Config::default(),
    )
    .await
    .unwrap();
    let mut receipts = Vec::new();
    let mut record = |bytes: &[u8]| receipts.push(bytes.to_vec());
    assert_eq!(session.next(&mut record).await.unwrap(), L4Event::Connected);
    assert_eq!(
        session.next(&mut record).await.unwrap().channel(),
        Some(L4Channel::BookUpdates)
    );
    assert_eq!(
        session.next(&mut record).await.unwrap().channel(),
        Some(L4Channel::PerpPrices)
    );
    let L4Event::BookUpdates(l4) = session.next(&mut record).await.unwrap() else {
        panic!("expected L4 block")
    };
    assert_eq!(l4.seq, 1);
    assert_eq!(l4.coins, COINS);
    assert_eq!(l4.height, 1235579701);
    assert_eq!(l4.timestamp_ms, 1795704813099);
    assert_eq!(l4.cursor, "1235579701:1795704813099");
    assert_eq!(l4.diffs, [] as [L4Diff; 0]);
    let L4Event::PerpPrices { coins, frame } = session.next(&mut record).await.unwrap() else {
        panic!("expected price block")
    };
    assert_eq!(coins, ["BTC"]);
    assert_eq!(frame.seq, 1);
    assert_eq!(frame.cursor, "price:opaque+/==");
    assert_eq!(frame.prices()[0].mark_px, "78340.00");
    assert_eq!(session.next(&mut record).await.unwrap(), L4Event::Heartbeat);
    assert_eq!(session.next(&mut record).await.unwrap(), L4Event::Heartbeat);
    assert_eq!(session.next(&mut record).await, Err(L4Gap::Disconnected));
    assert_eq!(
        session.next(&mut record).await,
        Err(L4Gap::BootstrapRequired)
    );
    assert_eq!(receipts.len(), 6);
    assert_eq!(receipts[3], format!("  {}\n", book()).as_bytes());
    assert_eq!(receipts[4], price(1).as_bytes());
    assert_eq!(receipts[5], br#" { "type": "ping" } "#);
    server.await.unwrap();
}

struct Script(VecDeque<WsResult<RawIncoming>>);

impl Transport for Script {
    fn send(&mut self, _: String) -> impl Future<Output = WsResult<()>> {
        ready(Ok(()))
    }

    fn recv(&mut self) -> impl Future<Output = WsResult<Incoming>> {
        ready(Err(Error::Protocol(
            "raw receive must precede text decoding".into(),
        )))
    }

    fn recv_raw(&mut self) -> impl Future<Output = WsResult<RawIncoming>> {
        ready(self.0.pop_front().unwrap_or(Ok(RawIncoming::Closed)))
    }

    fn close(&mut self) -> impl Future<Output = WsResult<()>> {
        ready(Ok(()))
    }
}

struct Fresh(Option<Script>);

impl Connector for Fresh {
    type Transport = Script;
    fn connect(&mut self, url: &str) -> impl Future<Output = WsResult<Self::Transport>> {
        assert_eq!(url, "ws://localhost/ws?token=mock%2Bkey%2Fsecret");
        ready(Ok(self.0.take().unwrap()))
    }
}

async fn session(frames: &[&[u8]]) -> L4Session<Script> {
    let frames = frames
        .iter()
        .map(|bytes| Ok(RawIncoming::Data(bytes.to_vec().into())))
        .collect();
    L4Session::connect(
        &mut Fresh(Some(Script(frames))),
        "ws://localhost/ws",
        KEY.into(),
        &scope(),
        Some(&["BTC"]),
        L4Config::default(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn recorded_diff_variants_preserve_order_and_exact_fields() {
    let mut data = Vec::new();
    for (index, line) in REAL_L4.lines().skip(3).enumerate() {
        let mut frame: Value = serde_json::from_str(line).unwrap();
        // The fixture omits intervening heartbeat and data messages.
        frame["seq"] = json!(index + 1);
        data.push(serde_json::to_vec(&frame).unwrap());
    }
    let frames: Vec<_> = data.iter().map(Vec::as_slice).collect();
    let mut session = session(&frames).await;
    for (index, bytes) in frames.iter().enumerate() {
        let L4Event::BookUpdates(update) =
            session.next(|raw| assert_eq!(&raw, bytes)).await.unwrap()
        else {
            panic!("expected L4 block")
        };
        let observed: Value = serde_json::from_slice(bytes).unwrap();
        let diffs = observed["data"]["diffs"].as_array().unwrap();
        assert_eq!(update.diffs.len(), diffs.len());
        for (parsed, raw) in update.diffs.iter().zip(diffs) {
            assert_eq!(parsed.oid, raw["oid"].as_u64().unwrap());
            assert_eq!(parsed.coin, raw["coin"].as_str().unwrap());
        }
        match (&update.diffs[0].change, index) {
            (L4Change::Remove, 0) => {}
            (L4Change::New { px, sz, .. }, 1) => {
                assert_eq!(*px, diffs[0]["px"].as_str().unwrap());
                assert_eq!(*sz, diffs[0]["sz"].as_str().unwrap());
            }
            (L4Change::Update { sz }, 2) => assert_eq!(*sz, diffs[0]["sz"].as_str().unwrap()),
            (diff, _) => panic!("unexpected diff {diff:?}"),
        }
    }
}

#[tokio::test]
async fn disconnect_and_replay_require_fresh_bootstrap() {
    let mut first = session(&[book().as_bytes()]).await;
    assert!(matches!(
        first.next(|_| {}).await,
        Ok(L4Event::BookUpdates(_))
    ));
    assert_eq!(first.next(|_| {}).await, Err(L4Gap::Disconnected));
    assert_eq!(first.next(|_| {}).await, Err(L4Gap::BootstrapRequired));
    let mut fresh = session(&[book().as_bytes()]).await;
    // The new connection resubscribes and starts from sequence one.
    assert!(matches!(
        fresh.next(|_| {}).await,
        Ok(L4Event::BookUpdates(_))
    ));

    for (raw, gap) in [
        (
            r#"{"type":"replay","channel":"l4BookUpdates","hasGap":false,"data":[]}"#,
            L4Gap::UnverifiedReplay,
        ),
        (
            r#"{"type":"replay","channel":"l4BookUpdates","hasGap":true,"data":[]}"#,
            L4Gap::RecoveryUnavailable,
        ),
        (
            r#"{"type":"l4BookRecoveryUnavailable","channel":"l4BookUpdates"}"#,
            L4Gap::RecoveryUnavailable,
        ),
        (r#"{"type":"reconnected"}"#, L4Gap::UnverifiedReplay),
        (r#"{"type":"disconnecting"}"#, L4Gap::Disconnected),
        (
            r#"{"type":"subscriptionUpdate","failed":["l4BookUpdates"]}"#,
            L4Gap::SubscriptionRejected,
        ),
        (
            r#"{"type":"subscriptionUpdate","subscription":{"type":"l4BookUpdates","merge":true}}"#,
            L4Gap::SubscriptionRejected,
        ),
        (
            r#"{"channel":"subscriptionResponse","data":{"failed":["perpPrices"]}}"#,
            L4Gap::SubscriptionRejected,
        ),
    ] {
        let mut session = session(&[raw.as_bytes()]).await;
        let mut stamped = false;
        assert_eq!(
            session
                .next(|bytes| {
                    stamped = true;
                    assert_eq!(bytes, raw.as_bytes());
                })
                .await,
            Err(gap)
        );
        assert!(stamped);
        assert_eq!(
            session.next(|_| panic!("gap already reported")).await,
            Err(L4Gap::BootstrapRequired)
        );
    }
}

#[tokio::test]
async fn gaps_wrong_scope_and_invalid_bytes_reach_the_receipt_callback() {
    let mut wrong_scope: Value = serde_json::from_str(book()).unwrap();
    wrong_scope["coins"] = json!([COINS[0], COINS[0]]);
    let wrong_scope = serde_json::to_vec(&wrong_scope).unwrap();
    let gapped = price(3);
    for (raw, gap) in [
        (
            gapped.as_bytes(),
            L4Gap::Sequence {
                channel: L4Channel::PerpPrices,
                expected: 1,
                received: 3,
            },
        ),
        (wrong_scope.as_slice(), L4Gap::InvalidMessage),
        (&[0xff, 0x00][..], L4Gap::InvalidMessage),
    ] {
        let mut session = session(&[raw]).await;
        let mut received = Vec::new();
        assert_eq!(
            session
                .next(|bytes| {
                    received.extend_from_slice(bytes);
                })
                .await,
            Err(gap)
        );
        assert_eq!(received, raw);
    }
}

struct FailedUpgrade;
impl Connector for FailedUpgrade {
    type Transport = Script;
    fn connect(&mut self, url: &str) -> impl Future<Output = WsResult<Self::Transport>> {
        ready(Err(Error::Protocol(url.to_owned())))
    }
}

#[tokio::test]
async fn an_echo_never_reaches_the_callback_or_the_error() {
    for echo in [
        br#"{"type":"error","message":"Bearer mock+key/secret"}"#.as_slice(),
        br#"{"type":"error","message":"url?token=mock%2bkey%2fsecret"}"#,
        br#"{"type":"error","message":"mock\u002Bkey\/secret"}"#,
    ] {
        let mut session = session(&[echo]).await;
        let gap = session
            .next(|_| panic!("the credential echo escaped"))
            .await
            .unwrap_err();
        assert_eq!(gap, L4Gap::InvalidMessage);
        assert!(!format!("{gap:?} {gap}").contains(KEY));
    }
    let result = L4Session::connect(
        &mut FailedUpgrade,
        "ws://localhost/ws",
        KEY.into(),
        &scope(),
        None,
        L4Config::default(),
    )
    .await;
    let Err(error) = result else {
        panic!("upgrade should fail")
    };
    assert_eq!(error.to_string(), "protocol: L4 connection failed");
}

#[tokio::test]
async fn bounds_messages_at_the_websocket_and_reports_abrupt_socket_loss() {
    for (send_oversize, gap) in [(true, L4Gap::MessageTooLarge), (false, L4Gap::Disconnected)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            assert!(ws.next().await.unwrap().is_ok());
            if send_oversize {
                ws.send(Message::binary(vec![0; 257])).await.unwrap();
            }
            // Drop TCP without a WebSocket close.
        });
        let config = L4Config {
            max_message_bytes: 256,
            io_timeout: Duration::from_secs(2),
        };
        let mut session = L4Session::connect(
            &mut TungsteniteConnector::default(),
            &url,
            KEY.into(),
            &scope(),
            None,
            config,
        )
        .await
        .unwrap();
        assert_eq!(
            session.next(|_| panic!("unexpected raw payload")).await,
            Err(gap)
        );
        server.await.unwrap();
    }
}
