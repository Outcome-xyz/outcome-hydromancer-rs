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
    /// The server's replay could not cover the whole disconnect: it starts
    /// too late (reported before its events) or stopped early (after them).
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
                let gap = || Hip4Output::Gap {
                    reason: Hip4GapReason::ReplayGap,
                };
                // Chunk 1: events before it are gone. The last chunk: the
                // replay stopped early, so events after it are missing.
                if replay.has_gap && replay.chunk == 1 {
                    self.queue.push_back(gap());
                }
                self.replay_open = replay.chunk < replay.total_chunks || replay.has_more;
                let items = replay.data.into_iter().flat_map(frame_events).collect();
                self.push_events(items, true, replay.cursor);
                if replay.has_gap && replay.chunk > 1 {
                    self.queue.push_back(gap());
                }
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
            | ServerMessage::Bbo(_)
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
mod tests {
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
            Hip4Output::Events { events, .. } => {
                events.iter().filter_map(|e| e.outcome_id).collect()
            }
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
        assert!(
            matches!(&out[0], Hip4Output::Disconnected { reason, .. } if reason == "write failed")
        );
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
    async fn a_replay_cut_short_is_a_gap_after_its_last_chunk() {
        let chunk = |chunk: u64, has_gap: bool| {
            let mut value = json!({
                "type": "replay", "channel": "hip4MarketEvents",
                "cursor": format!("{}:1:0:0:1", 10 + chunk), "count": 1,
                "chunk": chunk, "totalChunks": 2, "hasMore": chunk < 2,
                "data": [event(chunk, 10 + chunk)]
            });
            if has_gap {
                value["hasGap"] = json!(true);
            }
            text(&value)
        };
        let gap = Hip4Output::Gap {
            reason: Hip4GapReason::ReplayGap,
        };
        for first_has_gap in [false, true] {
            let mut f = fixture(
                vec![
                    vec![connected("s1"), ack(), Incoming::Closed(None)],
                    vec![
                        reconnected("s1"),
                        chunk(1, first_has_gap),
                        chunk(2, true),
                        frame(1, vec![event(3, 20)]),
                    ],
                ],
                false,
                Hip4Config {
                    ping_interval: Duration::from_secs(60),
                    ..config()
                },
            );
            let mut out = take(&mut f.supervisor, 7 + usize::from(first_has_gap)).await;
            if first_has_gap {
                assert_eq!(out.remove(3), gap);
            }
            assert_eq!(ids(&out[3]), vec![1]);
            assert_eq!(ids(&out[4]), vec![2]);
            assert_eq!(out[5], gap, "first chunk has a gap: {first_has_gap}");
            assert_eq!(ids(&out[6]), vec![3]);
        }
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
}
