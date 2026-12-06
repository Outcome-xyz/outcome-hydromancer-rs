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
mod tests;
