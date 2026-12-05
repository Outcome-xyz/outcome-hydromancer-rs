use super::*;

// -- WebSocket wire shapes ------------------------------------------------

/// Verbatim from docs.hydromancer.xyz/readme/websocket/perpprices.
const WS_FRAME: &str = r#"{
        "type": "perpPrices",
        "channel": "perpPrices",
        "seq": 42,
        "cursor": "1131737186:1788273972577",
        "data": {
            "height": 1131737186,
            "timestamp": 1788273972577,
            "prices": [
                {
                    "time": 1788273972577,
                    "blockNumber": 1131737186,
                    "dex": "hyperliquid",
                    "coin": "BTC",
                    "oraclePx": "78356.00",
                    "markPx": "78340.00",
                    "extPerpPx": "78314.65"
                },
                {
                    "time": 1788273972577,
                    "blockNumber": 1131737186,
                    "dex": "xyz",
                    "coin": "xyz:GOLD",
                    "oraclePx": "4365.80",
                    "markPx": "4368.00",
                    "extPerpPx": "4365.80",
                    "updateClass": "Normal"
                }
            ]
        }
    }"#;

#[test]
fn ws_frame_parses_native_and_hip3_rows() {
    let message: ServerMessage = serde_json::from_str(WS_FRAME).unwrap();
    let ServerMessage::PerpPrices(frame) = message else {
        panic!("not a perpPrices frame");
    };
    assert_eq!(frame.seq, 42);
    assert_eq!(frame.cursor, "1131737186:1788273972577");
    assert_eq!(frame.height(), 1131737186);
    assert_eq!(frame.timestamp(), 1788273972577);
    assert!(!frame.is_empty());
    let [btc, gold] = frame.prices() else {
        panic!("expected two rows");
    };
    assert_eq!(btc.dex, "hyperliquid");
    assert_eq!(btc.update_class, None);
    assert_eq!(gold.coin, "xyz:GOLD");
    assert_eq!(gold.update_class.as_deref(), Some("Normal"));
    assert!(btc.extra.is_empty() && gold.extra.is_empty());
}

#[test]
fn ws_empty_block_frame_parses() {
    let message: ServerMessage = serde_json::from_str(
        r#"{"type":"perpPrices","channel":"perpPrices","seq":1,"cursor":"5:6","data":{"height":5,"timestamp":6,"prices":[]}}"#,
    )
    .unwrap();
    let ServerMessage::PerpPrices(frame) = message else {
        panic!()
    };
    assert!(frame.is_empty());
}

#[test]
fn ws_control_messages_parse() {
    let connected: ServerMessage =
        serde_json::from_str(r#"{"type":"connected","clientId":"abc","sessionId":"789"}"#).unwrap();
    assert!(matches!(connected, ServerMessage::Connected(c) if c.session_id == "789"));

    let reconnected: ServerMessage = serde_json::from_str(
        r#"{"type":"reconnected","clientId":"n","sessionId":"789","subscriptions":["x"],"channels":["perpPrices"],"lastSeq":0}"#,
    )
    .unwrap();
    assert!(matches!(reconnected, ServerMessage::Reconnected(r) if r.channels == ["perpPrices"]));

    let ack: ServerMessage = serde_json::from_str(
        r#"{"type":"subscriptionUpdate","requestId":"r1","operation":"subscribe",
                "subscription":{"type":"perpPrices","coins":["BTC","BTCUSD"]},
                "subscribed":["perpPrices"],"failed":[],
                "warnings":[{"code":"inactive_coins","message":"no market","coins":["BTCUSD"]}]}"#,
    )
    .unwrap();
    let ServerMessage::SubscriptionUpdate(ack) = ack else {
        panic!()
    };
    assert_eq!(ack.request_id.as_deref(), Some("r1"));
    assert_eq!(ack.echoed_coins().unwrap(), ["BTC", "BTCUSD"]);
    assert_eq!(ack.warnings[0].code, "inactive_coins");

    assert_eq!(
        serde_json::from_str::<ServerMessage>(r#"{"type":"ping"}"#).unwrap(),
        ServerMessage::Ping
    );

    let error: ServerMessage = serde_json::from_str(
        r#"{"type":"error","message":"Too many coins","code":"too_many_coins","requestId":"r2"}"#,
    )
    .unwrap();
    assert!(
        matches!(error, ServerMessage::Error(e) if e.code.as_deref() == Some("too_many_coins"))
    );
}

#[test]
fn ws_replay_parses_with_and_without_gap() {
    let replay: ServerMessage = serde_json::from_str(
        r#"{"type":"replay","channel":"perpPrices","replayTimeMs":"500:1","cursor":"500:1",
                "count":1,"chunk":1,"totalChunks":2,"data":[{"x":1}]}"#,
    )
    .unwrap();
    let ServerMessage::Replay(replay) = replay else {
        panic!()
    };
    assert!(!replay.has_gap);
    assert_eq!((replay.chunk, replay.total_chunks), (1, 2));
    assert_eq!(replay.data.len(), 1);

    let replay: ServerMessage = serde_json::from_str(
        r#"{"type":"replay","channel":"perpPrices","cursor":"500:1","count":0,"chunk":1,"totalChunks":1,"hasGap":true,"data":[]}"#,
    )
    .unwrap();
    assert!(matches!(replay, ServerMessage::Replay(r) if r.has_gap));
}

#[test]
fn ws_unknown_type_and_fields_are_tolerated() {
    let message: ServerMessage =
        serde_json::from_str(r#"{"type":"brandNew","seq":9,"anything":[1]}"#).unwrap();
    assert_eq!(message, ServerMessage::Unknown);
    let message: ServerMessage = serde_json::from_str(
        r#"{"type":"connected","clientId":"a","sessionId":"b","futureField":1}"#,
    )
    .unwrap();
    assert!(matches!(message, ServerMessage::Connected(_)));
}

#[cfg(feature = "ws")]
#[test]
fn ws_subscribe_payload_matches_docs() {
    let request = PerpPricesSubscribe::new(["BTC", "xyz:GOLD"]).unwrap();
    assert_eq!(
        request.payload(),
        serde_json::json!({
            "method": "subscribe",
            "subscription": { "type": "perpPrices", "coins": ["BTC", "xyz:GOLD"] }
        })
    );
    let request = request.cursor("500:1").request_id("r1");
    let payload = request.payload();
    assert_eq!(payload["requestId"], "r1");
    assert_eq!(payload["subscription"]["cursor"], "500:1");
}

#[cfg(feature = "ws")]
#[test]
fn ws_unsubscribe_payloads() {
    assert_eq!(
        PerpPricesUnsubscribe::coins(["BTC"]).unwrap().payload(),
        serde_json::json!({
            "method": "unsubscribe",
            "subscription": { "type": "perpPrices", "coins": ["BTC"] }
        })
    );
    let all = PerpPricesUnsubscribe::all().payload();
    assert!(all["subscription"].get("coins").is_none());
}

#[cfg(feature = "ws")]
#[test]
fn ws_coin_set_bounds_fail_closed() {
    assert_eq!(
        PerpPricesSubscribe::new(Vec::<String>::new()).unwrap_err(),
        CoinSetError::Empty
    );
    let many: Vec<String> = (0..201).map(|i| format!("C{i}")).collect();
    assert_eq!(
        PerpPricesSubscribe::new(many).unwrap_err(),
        CoinSetError::TooMany(201)
    );
    let max: Vec<String> = (0..200).map(|i| format!("C{i}")).collect();
    assert!(PerpPricesSubscribe::new(max).is_ok());
    assert_eq!(
        PerpPricesSubscribe::new([" "]).unwrap_err(),
        CoinSetError::BlankCoin
    );
}

#[cfg(feature = "ws")]
#[test]
fn ws_pong_carries_both_documented_keys() {
    let pong = pong_payload();
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["method"], "pong");
}
