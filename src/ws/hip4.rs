//! Keeps a `hip4MarketEvents` subscription alive: resume with `sessionId` +
//! last cursor, re-subscribe when the session is gone, and prove the socket
//! is alive with a WebSocket ping every `ping_interval` (Hydromancer answers
//! ping frames; it does not answer an app-level `{"type":"ping"}`, mainnet
//! probe 2026-10-16). Events are handed out as received; deduplication and
//! catch-up belong to the caller.

use std::collections::VecDeque;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;
use tokio::time::error::Elapsed;

use crate::events::{HIP4_MARKET_EVENTS, Hip4MarketEvent, hip4_market_events_subscribe};
use crate::messages::{ServerError, ServerMessage, pong_payload};
use crate::network::ws_connect_url;
use crate::ws::error::{Error, Result};
use crate::ws::stream::{Connector, Incoming, Transport, TungsteniteConnector};
use crate::ws::supervisor::backoff_with_jitter;

#[derive(Debug, Clone)]
/// Timeouts and backoff for [`Hip4Supervisor`].
#[non_exhaustive]
pub struct Hip4Config {
    /// Bound on the TCP + TLS + upgrade handshake.
    pub connect_timeout: Duration,
    /// Wait for `connected`/`reconnected` and for the subscribe ack.
    pub ack_timeout: Duration,
    /// How often to ping the server once subscribed.
    pub ping_interval: Duration,
    /// No inbound frame this long after a ping means the socket is dead.
    pub pong_timeout: Duration,
    /// A ping or subscribe the socket cannot take this long means it is stuck.
    pub write_timeout: Duration,
    /// First reconnect delay.
    pub backoff_initial: Duration,
    /// Longest reconnect delay.
    pub backoff_max: Duration,
}

impl Default for Hip4Config {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            ack_timeout: Duration::from_secs(10),
            ping_interval: Duration::from_secs(30),
            pong_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(10),
            backoff_initial: Duration::from_millis(250),
            backoff_max: Duration::from_secs(8),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
/// What [`Hip4Supervisor::next`] hands out.
#[non_exhaustive]
pub enum Hip4Output {
    /// Subscribed: on a fresh session after the ack (`resumed: false`), or on
    /// a resumed one where the server kept the subscription.
    Live {
        /// The current session id; store it to resume later.
        session_id: String,
        /// Whether the server resumed the session.
        resumed: bool,
    },
    /// Events from one live frame or one replay chunk, in server order.
    /// Pass `cursor` to [`Hip4Supervisor::commit`] once they are stored, or
    /// call [`Hip4Supervisor::reconnect`] so the server replays them.
    Events {
        /// The events that parsed.
        events: Vec<Hip4MarketEvent>,
        /// Whether they came from replay rather than live.
        replay: bool,
        /// Cursor after these events.
        cursor: Option<String>,
    },
    /// Events may have been missed. Catch up from REST if they matter.
    Gap {
        /// Why events may be missing.
        reason: Hip4GapReason,
    },
    /// A pong (or any frame) arrived after a ping.
    Alive,
    /// An event the typed shape could not read; the rest of its frame is kept.
    Unusable {
        /// Why the event did not parse.
        error: String,
        /// The event as received.
        raw: Value,
    },
    /// The server reported an error; the connection stays open.
    ServerError(ServerError),
    /// Connection lost or a timeout fired. A reconnect follows after `retry_in`.
    Disconnected {
        /// Why the connection dropped.
        reason: String,
        /// Delay before the next connect attempt.
        retry_in: Duration,
    },
}

/// Why a [`Hip4Output::Gap`] was reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Hip4GapReason {
    /// The server did not resume the session, so nothing was replayed.
    SessionLost,
    /// The server's replay could not cover the whole disconnect.
    ReplayGap,
    /// A live frame's sequence number skipped ahead.
    SeqJump {
        /// The sequence number expected next.
        expected: u64,
        /// The sequence number received.
        got: u64,
    },
}

impl std::fmt::Display for Hip4GapReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SessionLost => write!(f, "session lost"),
            Self::ReplayGap => write!(f, "replay hasGap"),
            Self::SeqJump { expected, got } => write!(f, "seq {got}, expected {expected}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Waiting {
    Hello,
    Ack,
}

/// Keeps one `hip4MarketEvents` subscription alive across disconnects. Call
/// [`next`](Self::next) in a loop; it reconnects and resumes on its own.
pub struct Hip4Supervisor<C: Connector> {
    connector: C,
    ws_url: String,
    key: String,
    config: Hip4Config,
    session_id: Option<String>,
    cursor: Option<String>,
    next_seq: Option<u64>,
    stream: Option<C::Transport>,
    waiting: Option<(Waiting, Instant)>,
    next_ping: Instant,
    pong_deadline: Option<Instant>,
    queue: VecDeque<Hip4Output>,
    attempt: u32,
    /// A requested reconnect (a failed write) keeps backing off until a commit.
    failing: bool,
    /// A replay chunk is still to come; a live cursor would skip it.
    replay_open: bool,
    next_request: u64,
    closed: bool,
}

impl Hip4Supervisor<TungsteniteConnector> {
    /// Supervisor over a real socket with default timeouts. `ws_url` is
    /// [`Network::ws_url`](crate::Network::ws_url).
    pub fn over_network(ws_url: impl Into<String>, key: impl Into<String>) -> Self {
        let config = Hip4Config::default();
        let connector = TungsteniteConnector {
            connect_timeout: config.connect_timeout,
        };
        Self::new(connector, ws_url, key, config)
    }
}

impl<C: Connector> Hip4Supervisor<C> {
    /// Supervisor over `connector`, for tests or custom transports.
    pub fn new(
        connector: C,
        ws_url: impl Into<String>,
        key: impl Into<String>,
        config: Hip4Config,
    ) -> Self {
        Self {
            connector,
            ws_url: ws_url.into(),
            key: key.into(),
            next_ping: Instant::now() + config.ping_interval,
            config,
            session_id: None,
            cursor: None,
            next_seq: None,
            stream: None,
            waiting: None,
            pong_deadline: None,
            queue: VecDeque::new(),
            attempt: 0,
            failing: false,
            replay_open: false,
            next_request: 1,
            closed: false,
        }
    }

    /// Resume a stored session: the first connect asks the server to replay
    /// after `cursor`. A server that no longer has the session greets with
    /// `connected`, which surfaces as a [`Hip4Output::Gap`].
    #[must_use]
    pub fn resuming(mut self, session_id: String, cursor: String) -> Self {
        self.session_id = Some(session_id);
        self.cursor = Some(cursor);
        self
    }

    /// The current session id, once connected.
    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// The last committed cursor; a resume asks the server to replay after it.
    pub fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    /// The events up to `cursor` are stored.
    pub fn commit(&mut self, cursor: Option<String>) {
        if cursor.is_some() {
            self.cursor = cursor;
            self.failing = false;
            self.attempt = 0;
        }
    }

    /// Drop the socket and resume from the last committed cursor, e.g. after
    /// a failed write, so the server replays what was not stored.
    pub fn reconnect(&mut self, reason: impl Into<String>) {
        if self.stream.is_some() {
            self.failing = true;
            self.drop_connection(reason.into());
        }
    }

    /// Next output. Reconnects and backs off internally; returns
    /// `Err(Error::Closed)` only after [`close`](Self::close).
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] after [`close`](Self::close). Connection failures are
    /// reported as [`Hip4Output::Disconnected`], not as errors.
    pub async fn next(&mut self) -> Result<Hip4Output> {
        loop {
            if let Some(output) = self.queue.pop_front() {
                return Ok(output);
            }
            if self.closed {
                return Err(Error::Closed(Some("closed by caller".into())));
            }
            let deadline = self.deadline();
            let Some(stream) = self.stream.as_mut() else {
                self.open_connection().await;
                continue;
            };
            match tokio::time::timeout_at(deadline, stream.recv()).await {
                Ok(Ok(Incoming::Text(text))) => {
                    self.saw_frame();
                    self.handle_text(&text).await;
                }
                Ok(Ok(Incoming::Pong)) => {
                    self.saw_frame();
                    self.queue.push_back(Hip4Output::Alive);
                }
                Ok(Ok(Incoming::Closed(reason))) => {
                    self.drop_connection(Error::Closed(reason).to_string());
                }
                Ok(Err(error)) => self.drop_connection(error.to_string()),
                Err(_elapsed) => self.on_deadline().await,
            }
        }
    }

    /// Close the socket; later [`next`](Self::next) calls return
    /// [`Error::Closed`].
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the close frame cannot be sent.
    pub async fn close(&mut self) -> Result<()> {
        self.closed = true;
        if let Some(mut stream) = self.stream.take() {
            stream.close().await?;
        }
        Ok(())
    }

    /// Pings start once subscribed; until then only the greeting/ack wait runs.
    fn deadline(&self) -> Instant {
        if let Some((_, at)) = self.waiting {
            return at;
        }
        match self.pong_deadline {
            Some(pong) => pong.min(self.next_ping),
            None => self.next_ping,
        }
    }

    fn saw_frame(&mut self) {
        self.pong_deadline = None;
    }

    async fn on_deadline(&mut self) {
        let now = Instant::now();
        if let Some((what, at)) = self.waiting
            && now >= at
        {
            let what = match what {
                Waiting::Hello => "server greeting",
                Waiting::Ack => "subscription ack",
            };
            return self.drop_connection(format!("timed out waiting for {what}"));
        }
        if self.pong_deadline.is_some_and(|at| now >= at) {
            let after = self.config.pong_timeout.as_secs();
            return self.drop_connection(format!("no frame within {after}s of a ping"));
        }
        if self.waiting.is_none() && now >= self.next_ping {
            self.next_ping = now + self.config.ping_interval;
            self.pong_deadline = Some(now + self.config.pong_timeout);
            let write_timeout = self.config.write_timeout;
            if let Some(stream) = self.stream.as_mut() {
                let pinged = tokio::time::timeout(write_timeout, stream.ping()).await;
                self.check_write(pinged);
            }
        }
    }

    fn check_write(&mut self, written: std::result::Result<Result<()>, Elapsed>) {
        match written {
            Ok(Ok(())) => {}
            Ok(Err(error)) => self.drop_connection(error.to_string()),
            Err(_) => self.drop_connection("write timed out".into()),
        }
    }

    async fn open_connection(&mut self) {
        if self.attempt > 0 {
            tokio::time::sleep(self.backoff()).await;
        }
        let url = ws_connect_url(
            &self.ws_url,
            &self.key,
            self.session_id.as_deref(),
            self.cursor.as_deref(),
        );
        let connected =
            tokio::time::timeout(self.config.connect_timeout, self.connector.connect(&url)).await;
        match connected {
            Ok(Ok(transport)) => {
                let now = Instant::now();
                self.stream = Some(transport);
                self.waiting = Some((Waiting::Hello, now + self.config.ack_timeout));
                self.next_ping = now + self.config.ping_interval;
                self.pong_deadline = None;
            }
            Ok(Err(error)) => self.schedule_retry(error.to_string()),
            Err(_) => self.schedule_retry("connect timed out".into()),
        }
    }

    fn drop_connection(&mut self, reason: String) {
        self.stream = None;
        self.waiting = None;
        self.pong_deadline = None;
        self.replay_open = false;
        self.schedule_retry(reason);
    }

    fn schedule_retry(&mut self, reason: String) {
        self.attempt += 1;
        let retry_in = self.backoff();
        self.queue
            .push_back(Hip4Output::Disconnected { reason, retry_in });
    }

    fn backoff(&self) -> Duration {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let factor = 0.75 + f64::from(nanos % 1000) / 2000.0;
        backoff_with_jitter(
            self.config.backoff_initial,
            self.config.backoff_max,
            self.attempt,
            factor,
        )
    }

    async fn send(&mut self, payload: Value) {
        let write_timeout = self.config.write_timeout;
        let Some(stream) = self.stream.as_mut() else {
            return;
        };
        let sent = tokio::time::timeout(write_timeout, stream.send(payload.to_string())).await;
        self.check_write(sent);
    }

    async fn subscribe(&mut self) {
        let request_id = format!("{HIP4_MARKET_EVENTS}-{}", self.next_request);
        self.next_request += 1;
        self.waiting = Some((Waiting::Ack, Instant::now() + self.config.ack_timeout));
        self.send(hip4_market_events_subscribe(&request_id)).await;
    }

    fn live(&mut self, resumed: bool) {
        if !self.failing {
            self.attempt = 0;
        }
        self.waiting = None;
        self.next_ping = Instant::now() + self.config.ping_interval;
        let session_id = self.session_id.clone().unwrap_or_default();
        self.queue.push_back(Hip4Output::Live {
            session_id,
            resumed,
        });
    }

    async fn handle_text(&mut self, text: &str) {
        let message: ServerMessage = match serde_json::from_str(text) {
            Ok(message) => message,
            Err(error) => {
                return self.drop_connection(format!("undecodable frame: {error}"));
            }
        };
        match message {
            ServerMessage::Connected(connected) => {
                if self.session_id.is_some() {
                    self.queue.push_back(Hip4Output::Gap {
                        reason: Hip4GapReason::SessionLost,
                    });
                }
                self.session_id = Some(connected.session_id);
                self.next_seq = Some(1);
                self.subscribe().await;
            }
            ServerMessage::Reconnected(reconnected) => {
                self.session_id = Some(reconnected.session_id);
                self.next_seq = None;
                if reconnected.channels.iter().any(|c| c == HIP4_MARKET_EVENTS) {
                    self.live(true);
                } else {
                    self.subscribe().await;
                }
            }
            ServerMessage::SubscriptionUpdate(update) => {
                if self.waiting.is_some_and(|(what, _)| what == Waiting::Ack)
                    && update.subscribed.iter().any(|c| c == HIP4_MARKET_EVENTS)
                {
                    self.live(false);
                } else if update.unsubscribed.iter().any(|c| c == HIP4_MARKET_EVENTS) {
                    self.drop_connection(format!("{HIP4_MARKET_EVENTS} unsubscribed by server"));
                }
            }
            ServerMessage::Ping => self.send(pong_payload()).await,
            ServerMessage::Error(error) => {
                // Only subscribes carry a requestId, so the error refuses ours.
                let refused = error.request_id.is_some();
                self.queue.push_back(Hip4Output::ServerError(error));
                if refused {
                    self.drop_connection("subscribe refused".into());
                }
            }
            ServerMessage::Replay(replay) => {
                if replay.channel != HIP4_MARKET_EVENTS {
                    return;
                }
                if replay.has_gap && replay.chunk == 1 {
                    self.queue.push_back(Hip4Output::Gap {
                        reason: Hip4GapReason::ReplayGap,
                    });
                }
                self.replay_open = replay.chunk < replay.total_chunks || replay.has_more;
                let items = replay.data.into_iter().flat_map(frame_events).collect();
                self.push_events(items, true, replay.cursor);
            }
            ServerMessage::Hip4MarketEvents(frame) => {
                if let (Some(expected), Some(seq)) = (self.next_seq, frame.seq)
                    && seq != expected
                {
                    self.queue.push_back(Hip4Output::Gap {
                        reason: Hip4GapReason::SeqJump { expected, got: seq },
                    });
                }
                if let Some(seq) = frame.seq {
                    self.next_seq = Some(seq + 1);
                }
                let cursor = frame.cursor.filter(|_| !self.replay_open);
                self.push_events(frame.events, false, cursor);
            }
            ServerMessage::Pong
            | ServerMessage::PerpPrices(_)
            | ServerMessage::L2Book(_)
            | ServerMessage::Unknown => {}
        }
    }

    /// A frame whose events were all unusable still carries its cursor.
    fn push_events(&mut self, items: Vec<Value>, replay: bool, cursor: Option<String>) {
        let mut events = Vec::with_capacity(items.len());
        for raw in items {
            match Hip4MarketEvent::from_value(raw.clone()) {
                Ok(event) => events.push(event),
                Err(error) => self.queue.push_back(Hip4Output::Unusable {
                    error: error.to_string(),
                    raw,
                }),
            }
        }
        if !events.is_empty() || cursor.is_some() {
            self.queue.push_back(Hip4Output::Events {
                events,
                replay,
                cursor,
            });
        }
    }
}

/// Replay `data` is a flat list of events (mainnet 2026-10-16: a 16s resume
/// replayed all 6 missed events); a frame-like item carrying `events` is also
/// accepted. A fresh session given only a cursor replays nothing.
fn frame_events(item: Value) -> Vec<Value> {
    match item.get("events").and_then(Value::as_array) {
        Some(events) => events.clone(),
        None => vec![item],
    }
}

#[cfg(test)]
mod tests;
