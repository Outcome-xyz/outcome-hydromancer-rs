use super::*;

const HIP3_RESPONSE: &str = r#"[
      {
        "time": 1787528956211,
        "blockNumber": 1130393728,
        "dex": "xyz",
        "coin": "xyz:AAOI",
        "oraclePx": "106.88",
        "markPx": "106.97",
        "extPerpPx": "106.88",
        "updateClass": "Deployer"
      },
      {
        "time": 1787528959402,
        "blockNumber": 1130393772,
        "dex": "xyz",
        "coin": "xyz:AAOI",
        "oraclePx": "106.88",
        "markPx": "106.96",
        "extPerpPx": "106.88",
        "updateClass": "Deployer"
      }
    ]"#;

const NATIVE_RESPONSE: &str = r#"[
      {
        "time": 1787528956211,
        "blockNumber": 1130393728,
        "dex": "hyperliquid",
        "coin": "BTC",
        "oraclePx": "108712.00",
        "markPx": "108708.40",
        "extPerpPx": "108709.50"
      },
      {
        "time": 1787528959402,
        "blockNumber": 1130393772,
        "dex": "hyperliquid",
        "coin": "BTC",
        "oraclePx": "108715.00",
        "markPx": "108711.10",
        "extPerpPx": "108712.00"
      }
    ]"#;

#[test]
fn parses_hip3_rows_with_update_class() {
    let rows: Vec<PerpPriceRow> = serde_json::from_str(HIP3_RESPONSE).unwrap();
    assert_eq!(rows.len(), 2);
    let first = &rows[0];
    assert_eq!(first.time, 1787528956211);
    assert_eq!(first.block_number, 1130393728);
    assert_eq!(first.dex, "xyz");
    assert_eq!(first.coin, "xyz:AAOI");
    assert_eq!(first.mark_px, "106.97");
    assert_eq!(first.oracle_px.as_deref(), Some("106.88"));
    assert_eq!(first.ext_perp_px.as_deref(), Some("106.88"));
    assert_eq!(first.update_class.as_deref(), Some("Deployer"));
    assert!(first.extra.is_empty());
    assert_eq!(rows[1].mark_px, "106.96");
}

#[test]
fn parses_native_rows_without_update_class() {
    let rows: Vec<PerpPriceRow> = serde_json::from_str(NATIVE_RESPONSE).unwrap();
    assert_eq!(rows.len(), 2);
    let first = &rows[0];
    assert_eq!(first.dex, "hyperliquid");
    assert_eq!(first.coin, "BTC");
    assert_eq!(first.mark_px, "108708.40");
    assert_eq!(first.oracle_px.as_deref(), Some("108712.00"));
    assert_eq!(first.ext_perp_px.as_deref(), Some("108709.50"));
    assert_eq!(first.update_class, None);
    assert!(first.extra.is_empty());
    assert_eq!(rows[1].block_number, 1130393772);
}

#[test]
fn native_row_without_oracle_slot_still_parses() {
    // HYPE/PURR miss the oracle slot ~2 rounds a day; markPx is mandatory.
    let row: PerpPriceRow = serde_json::from_str(
        r#"{"time":1,"blockNumber":2,"dex":"hyperliquid","coin":"HYPE","markPx":"40.1"}"#,
    )
    .unwrap();
    assert_eq!(row.oracle_px, None);
    assert_eq!(row.ext_perp_px, None);
    assert_eq!(row.mark_px, "40.1");
}

#[test]
fn missing_mark_px_is_rejected() {
    let result: Result<PerpPriceRow, _> = serde_json::from_str(
        r#"{"time":1,"blockNumber":2,"dex":"hyperliquid","coin":"BTC","oraclePx":"1"}"#,
    );
    assert!(result.is_err());
}

#[test]
fn unknown_fields_are_kept_in_extra() {
    let row: PerpPriceRow = serde_json::from_str(
        r#"{"time":1,"blockNumber":2,"dex":"xyz","coin":"xyz:AAOI","markPx":"1","newField":true}"#,
    )
    .unwrap();
    assert_eq!(row.extra.get("newField"), Some(&Value::Bool(true)));
}

#[test]
fn rows_round_trip_through_serde() {
    let rows: Vec<PerpPriceRow> = serde_json::from_str(HIP3_RESPONSE).unwrap();
    let again: Vec<PerpPriceRow> =
        serde_json::from_str(&serde_json::to_string(&rows).unwrap()).unwrap();
    assert_eq!(rows, again);
}

#[test]
fn hip3_payload_matches_documented_curl() {
    let payload = PerpPriceHistoryRequest::new("xyz:AAOI", 1787528956000)
        .end_time(1787528966000)
        .payload();
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": "xyz:AAOI",
            "startTime": 1787528956000_i64,
            "endTime": 1787528966000_i64
        })
    );
}

#[test]
fn native_payload_with_dex_and_limit() {
    let payload = PerpPriceHistoryRequest::new("BTC", 1787528956000)
        .dex("main_dex")
        .limit(100)
        .payload();
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": "BTC",
            "startTime": 1787528956000_i64,
            "dex": "main_dex",
            "limit": 100
        })
    );
}

#[test]
fn minimal_payload_omits_optional_fields() {
    let payload = PerpPriceHistoryRequest::new("BTC", 5).payload();
    assert_eq!(payload.as_object().unwrap().len(), 3);
    assert!(payload.get("dex").is_none());
    assert!(payload.get("endTime").is_none());
    assert!(payload.get("limit").is_none());
    assert!(payload.get("includeHeight").is_none());
}

#[test]
fn include_height_payload_matches_hydromancer_example() {
    let payload = PerpPriceHistoryRequest::new("BTC", 1787528956000)
        .end_time(1787528966000)
        .include_height()
        .payload();
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": "BTC",
            "startTime": 1787528956000_i64,
            "endTime": 1787528966000_i64,
            "includeHeight": true
        })
    );
}

/// Live mainnet response to `includeHeight: true` (2026-10-12).
const WITH_HEIGHT_RESPONSE: &str = r#"{
        "height": 1180719553,
        "timestamp": 1791782276872,
        "prices": [
            {"time":1791782271971,"blockNumber":1180719485,"dex":"hyperliquid","coin":"BTC","oraclePx":"84209.00","markPx":"84169.00","extPerpPx":"84168.60"},
            {"time":1791782274993,"blockNumber":1180719525,"dex":"hyperliquid","coin":"BTC","oraclePx":"84209.00","markPx":"84169.00","extPerpPx":"84168.60"}
        ]
    }"#;

#[test]
fn page_with_height_exposes_processed_timestamp() {
    let page: PerpPriceHistoryPage = serde_json::from_str(WITH_HEIGHT_RESPONSE).unwrap();
    let (rows, observed) = page.into_parts();
    assert_eq!(observed, Some(1791782276872));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].time, 1791782274993);
    assert!(rows[1].extra.is_empty());
}

#[test]
fn bare_page_has_no_processed_timestamp() {
    let page: PerpPriceHistoryPage = serde_json::from_str(NATIVE_RESPONSE).unwrap();
    let (rows, observed) = page.into_parts();
    assert_eq!(observed, None);
    assert_eq!(rows.len(), 2);
}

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

#[test]
fn ws_pong_carries_both_documented_keys() {
    let pong = pong_payload();
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["method"], "pong");
}
