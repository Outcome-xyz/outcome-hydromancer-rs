//! Pure session state for one perpPrices connection: no I/O. Feed it every
//! decoded [`ServerMessage`]; it applies the documented rules (seq gaps,
//! cursor advancement, replay buffering, replay/live overlap dedup) and
//! emits [`Event`]s for the caller.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::messages::{
    PerpPricesBlock, PerpPricesFrame, Replay, ServerError, ServerMessage, SubscriptionUpdate,
};
use crate::prices::PerpPriceRow;
use crate::ws::error::{Error, Result};

/// The channel name this tracker follows. Replay chunks for other channels
/// are ignored rather than misparsed.
pub const CHANNEL: &str = "perpPrices";

#[derive(Debug, Clone, PartialEq)]
/// What the [`Tracker`] reports for each server message.
pub enum Event {
    /// New session. The caller must (re)subscribe.
    Connected {
        /// The new session id.
        session_id: String,
    },
    /// Session resumed; the server restored subscriptions itself.
    Reconnected {
        /// The resumed session id.
        session_id: String,
        /// Channels the server restored.
        channels: Vec<String>,
    },
    /// Subscribe/unsubscribe ack. Every frame after it covers the new set.
    SubscriptionUpdate(SubscriptionUpdate),
    /// The server reported an error; the connection stays open.
    ServerError(ServerError),
    /// A live block. Rows already delivered by replay are removed.
    Prices(PerpPricesFrame),
    /// One replay chunk, rows deduplicated against what was already seen.
    Replay(ReplayChunk),
    /// Replay could not cover the whole disconnect. `after_cursor` is the
    /// last cursor processed before the reconnect; `until_ms` is the first
    /// replayed row's time when known.
    Gap {
        /// Last cursor before the disconnect.
        after_cursor: Option<String>,
        /// First replayed row's time, when known, unix ms.
        until_ms: Option<i64>,
    },
    /// A live frame was missed on this connection.
    SeqGap {
        /// The sequence number expected next.
        expected: u64,
        /// The sequence number received.
        got: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
/// Rows from one replay chunk, deduplicated.
pub struct ReplayChunk {
    /// Chunk number, from 1.
    pub chunk: u64,
    /// Chunks in this replay.
    pub total_chunks: u64,
    /// The replay cannot cover the whole disconnect.
    pub has_gap: bool,
    /// Cursor after this chunk.
    pub cursor: Option<String>,
    /// Rows not delivered before.
    pub rows: Vec<PerpPriceRow>,
}

#[derive(Debug, Default)]
/// Per-connection `perpPrices` session state. Carry it across reconnects so
/// the cursor and deduplication survive.
pub struct Tracker {
    session_id: Option<String>,
    last_cursor: Option<String>,
    last_height: BTreeMap<String, u64>,
    next_seq: Option<u64>,
    replay_pending: bool,
    buffered: Vec<PerpPricesFrame>,
}

impl Tracker {
    #[must_use]
    /// Fresh state, before any connection.
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    #[cfg(test)]
    /// The current session id.
    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// Cursor of the last frame or replay chunk handed to the caller. Pass it
    /// back on reconnect.
    #[must_use]
    pub fn last_cursor(&self) -> Option<&str> {
        self.last_cursor.as_deref()
    }

    /// Drop rows at or below the last height seen for their coin. Used for
    /// replay/live overlap and for REST gap fills.
    pub fn accept_rows(&mut self, rows: Vec<PerpPriceRow>) -> Vec<PerpPriceRow> {
        rows.into_iter()
            .filter(|row| self.accept_row(row))
            .collect()
    }

    fn accept_row(&mut self, row: &PerpPriceRow) -> bool {
        match self.last_height.get(&row.coin) {
            Some(&seen) if row.block_number <= seen => false,
            _ => {
                self.last_height.insert(row.coin.clone(), row.block_number);
                true
            }
        }
    }

    /// Apply one server message.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] when a replay item is neither a price row nor a
    /// block.
    pub fn observe(&mut self, message: ServerMessage) -> Result<Vec<Event>> {
        match message {
            ServerMessage::Connected(c) => {
                self.start_connection(c.session_id.clone());
                Ok(vec![Event::Connected {
                    session_id: c.session_id,
                }])
            }
            ServerMessage::Reconnected(r) => {
                self.start_connection(r.session_id.clone());
                Ok(vec![Event::Reconnected {
                    session_id: r.session_id,
                    channels: r.channels,
                }])
            }
            ServerMessage::SubscriptionUpdate(u) => Ok(vec![Event::SubscriptionUpdate(u)]),
            ServerMessage::Error(e) => Ok(vec![Event::ServerError(e)]),
            ServerMessage::Replay(r) => self.observe_replay(r),
            ServerMessage::PerpPrices(f) => Ok(self.observe_frame(f)),
            ServerMessage::Ping
            | ServerMessage::Pong
            | ServerMessage::Hip4MarketEvents(_)
            | ServerMessage::L2Book(_)
            | ServerMessage::Bbo(_)
            | ServerMessage::Unknown => Ok(Vec::new()),
        }
    }

    fn start_connection(&mut self, session_id: String) {
        self.session_id = Some(session_id);
        self.next_seq = Some(1);
        self.replay_pending = false;
        self.buffered.clear();
    }

    fn observe_frame(&mut self, mut frame: PerpPricesFrame) -> Vec<Event> {
        let mut events = Vec::new();
        if let Some(expected) = self.next_seq
            && frame.seq != expected
        {
            events.push(Event::SeqGap {
                expected,
                got: frame.seq,
            });
        }
        self.next_seq = Some(frame.seq + 1);

        if self.replay_pending {
            self.buffered.push(frame);
            return events;
        }
        frame.data.prices = self.accept_rows(std::mem::take(&mut frame.data.prices));
        self.last_cursor = Some(frame.cursor.clone());
        events.push(Event::Prices(frame));
        events
    }

    fn observe_replay(&mut self, replay: Replay) -> Result<Vec<Event>> {
        if !replay.channel.is_empty() && replay.channel != CHANNEL {
            return Ok(Vec::new());
        }
        let mut events = Vec::new();
        let rows = replay_rows(&replay.data)?;
        if replay.has_gap && replay.chunk == 1 {
            events.push(Event::Gap {
                after_cursor: self.last_cursor.clone(),
                until_ms: rows
                    .first()
                    .map(|row| row.time)
                    .or_else(|| replay.cursor.as_deref().and_then(cursor_timestamp_ms)),
            });
        }
        let rows = self.accept_rows(rows);
        if let Some(cursor) = &replay.cursor {
            self.last_cursor = Some(cursor.clone());
        }
        events.push(Event::Replay(ReplayChunk {
            chunk: replay.chunk,
            total_chunks: replay.total_chunks,
            has_gap: replay.has_gap,
            cursor: replay.cursor,
            rows,
        }));

        self.replay_pending = replay.chunk < replay.total_chunks;
        if !self.replay_pending {
            for frame in std::mem::take(&mut self.buffered) {
                events.extend(self.observe_buffered(frame));
            }
        }
        Ok(events)
    }

    fn observe_buffered(&mut self, mut frame: PerpPricesFrame) -> Vec<Event> {
        frame.data.prices = self.accept_rows(std::mem::take(&mut frame.data.prices));
        self.last_cursor = Some(frame.cursor.clone());
        vec![Event::Prices(frame)]
    }
}

/// Replay items for perpPrices are block objects (`{height,timestamp,prices}`,
/// no `seq`/`cursor`), observed live on mainnet 2026-09-02. Bare rows are
/// also accepted in case the server ever flattens them.
fn replay_rows(items: &[Value]) -> Result<Vec<PerpPriceRow>> {
    let mut rows = Vec::new();
    for item in items {
        if let Ok(row) = serde_json::from_value::<PerpPriceRow>(item.clone()) {
            rows.push(row);
            continue;
        }
        if let Ok(block) = serde_json::from_value::<PerpPricesBlock>(item.clone()) {
            rows.extend(block.prices);
            continue;
        }
        return Err(Error::Protocol(format!(
            "unrecognised perpPrices replay item: {}",
            item.to_string().chars().take(200).collect::<String>()
        )));
    }
    Ok(rows)
}

/// Second component of a `block:timestamp[:tx]` cursor.
#[must_use]
pub fn cursor_timestamp_ms(cursor: &str) -> Option<i64> {
    cursor.split(':').nth(1)?.parse().ok()
}

#[cfg(test)]
mod tests {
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
}
