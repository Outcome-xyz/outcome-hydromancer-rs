use super::*;
use serde_json::json;

fn msg(value: Value) -> ServerMessage {
    serde_json::from_value(value).unwrap()
}

fn row(coin: &str, block: u64) -> Value {
    let dex = coin.split(':').next().filter(|_| coin.contains(':'));
    let mut row = json!({
        "time": 1_788_000_000_000_i64 + block.cast_signed(),
        "blockNumber": block,
        "dex": dex.unwrap_or("hyperliquid"),
        "coin": coin,
        "markPx": "1.0",
    });
    if dex.is_some() {
        row["updateClass"] = json!("Normal");
    }
    row
}

fn frame(seq: u64, block: u64, rows: Vec<Value>) -> ServerMessage {
    msg(json!({
        "type": "perpPrices",
        "channel": "perpPrices",
        "seq": seq,
        "cursor": format!("{block}:{}", 1_788_000_000_000_i64 + block.cast_signed()),
        "data": { "height": block, "timestamp": 1_788_000_000_000_i64 + block.cast_signed(), "prices": Value::Array(rows) }
    }))
}

fn connected(session: &str) -> ServerMessage {
    msg(json!({"type": "connected", "clientId": "c", "sessionId": session}))
}

fn replay(chunk: u64, total: u64, has_gap: bool, rows: Vec<Value>) -> ServerMessage {
    let mut value = json!({
        "type": "replay",
        "channel": "perpPrices",
        "cursor": "900:1788000000900",
        "count": rows.len(),
        "chunk": chunk,
        "totalChunks": total,
        "data": Value::Array(rows),
    });
    if has_gap {
        value["hasGap"] = json!(true);
    }
    msg(value)
}

#[test]
fn live_frames_advance_cursor_and_pass_rows() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    let events = t
        .observe(frame(1, 10, vec![row("BTC", 10), row("xyz:GOLD", 10)]))
        .unwrap();
    assert!(matches!(&events[..], [Event::Prices(f)] if f.prices().len() == 2));
    assert_eq!(t.last_cursor(), Some("10:1788000000010"));
    assert_eq!(t.session_id(), Some("s1"));
}

#[test]
fn empty_frames_pass_through() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    let events = t.observe(frame(1, 10, vec![])).unwrap();
    assert!(matches!(&events[..], [Event::Prices(f)] if f.is_empty()));
}

#[test]
fn seq_gap_is_reported_and_resets_per_connection() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    t.observe(frame(1, 1, vec![])).unwrap();
    let events = t.observe(frame(3, 3, vec![])).unwrap();
    assert_eq!(
        events[0],
        Event::SeqGap {
            expected: 2,
            got: 3
        }
    );
    // Missing first frame after a fresh connection is also a gap.
    t.observe(connected("s2")).unwrap();
    let events = t.observe(frame(2, 5, vec![])).unwrap();
    assert!(matches!(
        events[0],
        Event::SeqGap {
            expected: 1,
            got: 2
        }
    ));
    // Reconnected also resets.
    t.observe(msg(
        json!({"type": "reconnected", "clientId": "c", "sessionId": "s2"}),
    ))
    .unwrap();
    let events = t.observe(frame(1, 6, vec![])).unwrap();
    assert!(matches!(&events[..], [Event::Prices(_)]));
}

#[test]
fn overlap_rows_are_deduped_per_coin_and_block() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    t.observe(frame(1, 10, vec![row("BTC", 10)])).unwrap();
    // Same block, different coin: legitimate, must survive.
    let events = t
        .observe(frame(2, 10, vec![row("BTC", 10), row("xyz:GOLD", 10)]))
        .unwrap();
    let Event::Prices(f) = &events[0] else {
        panic!()
    };
    assert_eq!(f.prices().len(), 1);
    assert_eq!(f.prices()[0].coin, "xyz:GOLD");
}

#[test]
fn live_is_buffered_until_replay_completes() {
    let mut t = Tracker::new();
    t.observe(msg(
        json!({"type": "reconnected", "clientId": "c", "sessionId": "s1"}),
    ))
    .unwrap();
    let events = t
        .observe(replay(1, 2, false, vec![row("BTC", 20)]))
        .unwrap();
    assert!(matches!(&events[..], [Event::Replay(c)] if c.rows.len() == 1));
    // Live frame arrives mid-replay: held back.
    let events = t.observe(frame(1, 30, vec![row("BTC", 30)])).unwrap();
    assert_eq!(events, Vec::new());
    assert_eq!(t.last_cursor(), Some("900:1788000000900"));
    // Final chunk overlaps the buffered live frame; the live copy is dropped.
    let events = t
        .observe(replay(2, 2, false, vec![row("BTC", 30)]))
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(&events[0], Event::Replay(c) if c.rows.len() == 1));
    assert!(matches!(&events[1], Event::Prices(f) if f.is_empty() && f.height() == 30));
    assert_eq!(t.last_cursor(), Some("30:1788000000030"));
}

#[test]
fn has_gap_emits_gap_before_chunk_with_bounds() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    t.observe(frame(1, 10, vec![row("BTC", 10)])).unwrap();
    t.observe(msg(
        json!({"type": "reconnected", "clientId": "c", "sessionId": "s1"}),
    ))
    .unwrap();
    let events = t.observe(replay(1, 1, true, vec![row("BTC", 50)])).unwrap();
    assert_eq!(
        events[0],
        Event::Gap {
            after_cursor: Some("10:1788000000010".into()),
            until_ms: Some(1_788_000_000_050),
        }
    );
    assert!(matches!(&events[1], Event::Replay(c) if c.has_gap));
}

#[test]
fn empty_gap_replay_uses_chunk_cursor_for_until() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    let events = t.observe(replay(1, 1, true, vec![])).unwrap();
    assert_eq!(
        events[0],
        Event::Gap {
            after_cursor: None,
            until_ms: Some(1_788_000_000_900),
        }
    );
}

#[test]
fn replay_accepts_block_shaped_items() {
    let mut t = Tracker::new();
    t.observe(connected("s1")).unwrap();
    let block = json!({"height": 7, "timestamp": 1, "prices": [row("BTC", 7), row("ETH", 7)]});
    let events = t
        .observe(msg(json!({"type": "replay", "channel": "perpPrices", "chunk": 1, "totalChunks": 1, "data": [block]})))
        .unwrap();
    assert!(matches!(&events[..], [Event::Replay(c)] if c.rows.len() == 2));
}

#[test]
fn replay_rejects_unknown_items() {
    let mut t = Tracker::new();
    let err = t
        .observe(msg(
            json!({"type": "replay", "channel": "perpPrices", "data": [{"foo": 1}]}),
        ))
        .unwrap_err();
    assert!(matches!(err, Error::Protocol(_)), "{err}");
}

#[test]
fn other_channel_replay_is_ignored() {
    let mut t = Tracker::new();
    let events = t
        .observe(msg(
            json!({"type": "replay", "channel": "allFills", "data": [["0x", {}]]}),
        ))
        .unwrap();
    assert_eq!(events, Vec::new());
}

#[test]
fn control_frames_produce_no_events() {
    let mut t = Tracker::new();
    assert_eq!(t.observe(msg(json!({"type": "ping"}))).unwrap(), Vec::new());
    assert_eq!(
        t.observe(msg(json!({"type": "somethingNew", "x": 1})))
            .unwrap(),
        Vec::new()
    );
}

#[test]
fn cursor_timestamp_parsing() {
    assert_eq!(
        cursor_timestamp_ms("500:1706123456789"),
        Some(1706123456789)
    );
    assert_eq!(
        cursor_timestamp_ms("500:1706123456789:3"),
        Some(1706123456789)
    );
    assert_eq!(cursor_timestamp_ms("garbage"), None);
}
