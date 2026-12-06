//! Keeps a perpPrices subscription alive across disconnects the way the
//! Hydromancer session docs prescribe: resume with `sessionId` + last cursor,
//! back off exponentially inside the 30s grace window, re-subscribe when the
//! session is gone, and fill `hasGap` holes from REST when a filler is given.
//! Which coins to follow and what to do with prices stay with the caller.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use crate::messages::{
    CoinSetError, PerpPricesFrame, PerpPricesSubscribe, PerpPricesUnsubscribe, ServerError,
    SubscriptionWarning,
};
use crate::network::ws_connect_url;
use crate::prices::PerpPriceRow;
use crate::ws::error::{Error, Result};
use crate::ws::protocol::{Event, Tracker, cursor_timestamp_ms};
use crate::ws::stream::{Connector, PerpPricesStream, TungsteniteConnector};

#[derive(Debug, Clone)]
/// Timeouts, backoff and gap-fill bounds for [`Supervisor`].
#[non_exhaustive]
pub struct Config {
    /// Bound on the TCP+TLS+upgrade handshake.
    pub connect_timeout: Duration,
    /// How long to wait for `connected`/`reconnected` and for each
    /// subscribe/unsubscribe ack before treating the connection as dead.
    pub ack_timeout: Duration,
    /// First reconnect delay.
    pub backoff_initial: Duration,
    /// Kept well under the 30s session grace period so several attempts fit.
    pub backoff_max: Duration,
    /// Largest hole the REST filler is asked to cover; wider gaps are
    /// reported as [`Output::Gap`] for the caller to page manually.
    pub gap_fill_window: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            ack_timeout: Duration::from_secs(10),
            backoff_initial: Duration::from_millis(250),
            backoff_max: Duration::from_secs(8),
            gap_fill_window: Duration::from_secs(300),
        }
    }
}

/// Why a [`GapFiller`] failed.
pub type FillError = Box<dyn std::error::Error + Send + Sync>;

/// Fills a replay gap from the REST history endpoint. Rows outside
/// `(from_ms, until_ms)` are discarded by the supervisor.
pub trait GapFiller: Send {
    /// Accepted rounds of `coin` between `from_ms` and `until_ms`, unix ms.
    /// An `Err` is reported as [`Output::Gap`] with
    /// [`GapReason::FillFailed`].
    fn fill(
        &self,
        coin: &str,
        from_ms: i64,
        until_ms: i64,
    ) -> impl Future<Output = std::result::Result<Vec<PerpPriceRow>, FillError>> + Send;
}

/// The filler of a supervisor without REST access: every gap is reported as
/// [`GapReason::NoFiller`].
#[derive(Debug, Clone, Copy, Default)]
pub struct NoGapFill;

impl GapFiller for NoGapFill {
    fn fill(
        &self,
        _coin: &str,
        _from_ms: i64,
        _until_ms: i64,
    ) -> impl Future<Output = std::result::Result<Vec<PerpPriceRow>, FillError>> + Send {
        std::future::ready(Err("no gap filler configured".into()))
    }
}

#[cfg(feature = "client")]
impl GapFiller for crate::Client {
    async fn fill(
        &self,
        coin: &str,
        from_ms: i64,
        until_ms: i64,
    ) -> std::result::Result<Vec<PerpPriceRow>, FillError> {
        let request = crate::prices::PerpPriceHistoryRequest::new(coin, from_ms).end_time(until_ms);
        Ok(self.perp_price_history(&request).await?.rows)
    }
}

/// Why an [`Output::Gap`] was not filled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum GapReason {
    /// The supervisor has no [`GapFiller`].
    NoFiller,
    /// No cursor was delivered before the hole, so its start is unknown.
    NoCursor,
    /// The hole is wider than [`Config::gap_fill_window`].
    TooWide {
        /// The hole's width, ms.
        gap_ms: i64,
        /// The configured window, ms.
        window_ms: i64,
    },
    /// The filler failed for one coin.
    FillFailed {
        /// The coin that failed.
        coin: String,
        /// The filler's error message.
        error: String,
    },
}

impl std::fmt::Display for GapReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoFiller => write!(f, "no gap filler configured"),
            Self::NoCursor => write!(f, "no prior cursor to fill from"),
            Self::TooWide { gap_ms, window_ms } => {
                write!(f, "gap of {gap_ms}ms exceeds fill window of {window_ms}ms")
            }
            Self::FillFailed { coin, error } => write!(f, "REST fill failed for {coin}: {error}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
/// What [`Supervisor::next`] hands out.
#[non_exhaustive]
pub enum Output {
    /// Live block, replay duplicates removed.
    Prices(PerpPricesFrame),
    /// Rows recovered by server replay after a reconnect.
    Replayed {
        /// Chunk number, from 1.
        chunk: u64,
        /// Chunks in this replay.
        total_chunks: u64,
        /// Rows not delivered before.
        rows: Vec<PerpPriceRow>,
    },
    /// Rows recovered from REST for a hole replay could not cover.
    GapFilled {
        /// Start of the filled hole, unix ms.
        from_ms: i64,
        /// End of the filled hole, unix ms.
        until_ms: i64,
        /// Rows not delivered before.
        rows: Vec<PerpPriceRow>,
    },
    /// A hole that was not filled. The caller decides whether to page REST.
    Gap {
        /// Last cursor before the hole.
        after_cursor: Option<String>,
        /// End of the hole, when known, unix ms.
        until_ms: Option<i64>,
        /// Why it was not filled.
        reason: GapReason,
    },
    /// Fresh session; the supervisor has already sent the subscribe.
    Connected {
        /// The new session id.
        session_id: String,
    },
    /// Session resumed; server restored the subscription.
    Reconnected {
        /// The resumed session id.
        session_id: String,
    },
    /// Reconnect landed on a new session: replay is not coming, and the
    /// window between the last cursor and the next frame is unrecoverable
    /// except via REST.
    SessionLost {
        /// The session that was lost.
        previous_session_id: String,
    },
    /// The server acked a coin-set change; frames from here on cover `coins`.
    CoinSetApplied {
        /// The coin set now streaming.
        coins: Vec<String>,
    },
    /// The server could not apply part of a coin-set change.
    SubscriptionWarning(SubscriptionWarning),
    /// A live frame was missed on this connection.
    SeqGap {
        /// The sequence number expected next.
        expected: u64,
        /// The sequence number received.
        got: u64,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Subscribe,
    Unsubscribe,
}

#[derive(Debug)]
struct Pending {
    op: Op,
    coins: Vec<String>,
    deadline: Instant,
}

/// Keeps one `perpPrices` subscription alive across disconnects: resumes
/// the session, replays what was missed, and with a [`GapFiller`] fills the
/// rest from REST. Call [`next`](Self::next) in a loop.
pub struct Supervisor<C: Connector, G: GapFiller = NoGapFill> {
    connector: C,
    gap_filler: Option<G>,
    ws_url: String,
    key: String,
    config: Config,
    desired: BTreeSet<String>,
    applied: BTreeSet<String>,
    session_id: Option<String>,
    /// Session state while no connection is open; moved into the stream on
    /// connect and back on disconnect so cursor and dedup history persist.
    tracker: Tracker,
    stream: Option<PerpPricesStream<C::Transport>>,
    hello_deadline: Option<Instant>,
    pending: BTreeMap<String, Pending>,
    queue: VecDeque<Output>,
    attempt: u32,
    next_request: u64,
    closed: bool,
}

impl Supervisor<TungsteniteConnector, NoGapFill> {
    /// Real-network supervisor without REST gap fill. `ws_url` is
    /// [`Network::ws_url`](crate::Network::ws_url) or
    /// [`ws_url_from_api_base`](crate::network::ws_url_from_api_base).
    ///
    /// # Errors
    ///
    /// [`Error::Coins`] when `coins` is empty or holds a blank name.
    pub fn over_network<I, S>(
        ws_url: impl Into<String>,
        key: impl Into<String>,
        coins: I,
    ) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let config = Config::default();
        let connector = TungsteniteConnector {
            connect_timeout: config.connect_timeout,
        };
        Self::new(connector, ws_url, key, coins, config)
    }
}

impl<C: Connector, G: GapFiller> Supervisor<C, G> {
    /// Supervisor over `connector`, for tests or custom transports.
    ///
    /// # Errors
    ///
    /// [`Error::Coins`] when `coins` is empty or holds a blank name.
    pub fn new<I, S>(
        connector: C,
        ws_url: impl Into<String>,
        key: impl Into<String>,
        coins: I,
        config: Config,
    ) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let desired: BTreeSet<String> = coins.into_iter().map(Into::into).collect();
        if desired.is_empty() {
            return Err(CoinSetError::Empty.into());
        }
        if desired.iter().any(|c| c.trim().is_empty()) {
            return Err(CoinSetError::BlankCoin.into());
        }
        Ok(Self {
            connector,
            gap_filler: None,
            ws_url: ws_url.into(),
            key: key.into(),
            config,
            desired,
            applied: BTreeSet::new(),
            session_id: None,
            tracker: Tracker::new(),
            stream: None,
            hello_deadline: None,
            pending: BTreeMap::new(),
            queue: VecDeque::new(),
            attempt: 0,
            next_request: 1,
            closed: false,
        })
    }

    /// Fill replay gaps with `filler`, such as the async `Client` (`client` feature).
    pub fn with_gap_filler<G2: GapFiller>(self, filler: G2) -> Supervisor<C, G2> {
        Supervisor {
            connector: self.connector,
            gap_filler: Some(filler),
            ws_url: self.ws_url,
            key: self.key,
            config: self.config,
            desired: self.desired,
            applied: self.applied,
            session_id: self.session_id,
            tracker: match self.stream {
                Some(stream) => stream.into_tracker(),
                None => self.tracker,
            },
            stream: None,
            hello_deadline: None,
            pending: BTreeMap::new(),
            queue: self.queue,
            attempt: self.attempt,
            next_request: self.next_request,
            closed: self.closed,
        }
    }

    /// The current session id, once connected.
    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// Cursor of the last frame or replay chunk handed out; sent on reconnect.
    pub fn last_cursor(&self) -> Option<&str> {
        self.tracker_ref().last_cursor()
    }

    fn tracker_ref(&self) -> &Tracker {
        match &self.stream {
            Some(stream) => stream.tracker(),
            None => &self.tracker,
        }
    }

    /// Coins the caller asked for.
    pub fn desired_coins(&self) -> &BTreeSet<String> {
        &self.desired
    }

    /// Coins the server has acked on the current session.
    pub fn applied_coins(&self) -> &BTreeSet<String> {
        &self.applied
    }

    /// Union coins into the subscription. Takes effect on ack
    /// ([`Output::CoinSetApplied`]); survives reconnects.
    ///
    /// # Errors
    ///
    /// [`Error::Coins`] when `coins` is empty, too long or holds a blank
    /// name.
    pub async fn add_coins<I, S>(&mut self, coins: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let coins: Vec<String> = coins.into_iter().map(Into::into).collect();
        PerpPricesSubscribe::new(coins.clone())?;
        self.desired.extend(coins.iter().cloned());
        if self.stream.is_some() && self.hello_deadline.is_none() {
            let delta = self.subscribe_delta();
            self.send_subscribe(delta).await;
        }
        Ok(())
    }

    /// Subtract coins from the subscription; the rest keep streaming.
    ///
    /// # Errors
    ///
    /// [`Error::Coins`] when `coins` is empty, too long or holds a blank
    /// name.
    pub async fn remove_coins<I, S>(&mut self, coins: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let coins: Vec<String> = coins.into_iter().map(Into::into).collect();
        PerpPricesUnsubscribe::coins(coins.clone())?;
        for coin in &coins {
            self.desired.remove(coin);
        }
        if self.stream.is_some() && self.hello_deadline.is_none() {
            let held: Vec<String> = coins
                .into_iter()
                .filter(|c| self.applied.contains(c))
                .collect();
            self.send_unsubscribe(held).await;
        }
        Ok(())
    }

    /// Next output. Reconnects and backs off internally; returns
    /// `Err(Error::Closed)` only after [`close`](Self::close).
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] after [`close`](Self::close). Connection failures are
    /// reported as [`Output::Disconnected`], not as errors.
    pub async fn next(&mut self) -> Result<Output> {
        loop {
            if let Some(output) = self.queue.pop_front() {
                return Ok(output);
            }
            if self.closed {
                return Err(Error::Closed(Some("closed by caller".into())));
            }
            let deadline = self.earliest_deadline();
            let Some(stream) = self.stream.as_mut() else {
                self.open_connection().await;
                continue;
            };
            let result = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, stream.next()).await,
                None => Ok(stream.next().await),
            };
            match result {
                Ok(Ok(event)) => self.handle(event).await,
                Ok(Err(error)) => self.drop_connection(error.to_string()),
                Err(_elapsed) => {
                    let what = if self.hello_deadline.is_some() {
                        "server greeting"
                    } else {
                        "subscription ack"
                    };
                    self.drop_connection(format!("timed out waiting for {what}"));
                }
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
            let result = stream.close().await;
            self.tracker = stream.into_tracker();
            result?;
        }
        Ok(())
    }

    async fn open_connection(&mut self) {
        if self.attempt > 0 {
            tokio::time::sleep(self.backoff(self.attempt)).await;
        }
        let url = ws_connect_url(
            &self.ws_url,
            &self.key,
            self.session_id.as_deref(),
            self.tracker.last_cursor(),
        );
        let connected =
            tokio::time::timeout(self.config.connect_timeout, self.connector.connect(&url)).await;
        match connected {
            Ok(Ok(transport)) => {
                let tracker = std::mem::take(&mut self.tracker);
                self.stream = Some(PerpPricesStream::with_tracker(transport, tracker));
                self.hello_deadline = Some(Instant::now() + self.config.ack_timeout);
                self.pending.clear();
            }
            Ok(Err(error)) => self.schedule_retry(error.to_string()),
            Err(_) => self.schedule_retry("connect timed out".into()),
        }
    }

    fn drop_connection(&mut self, reason: String) {
        if let Some(stream) = self.stream.take() {
            self.tracker = stream.into_tracker();
        }
        self.hello_deadline = None;
        self.pending.clear();
        self.schedule_retry(reason);
    }

    fn schedule_retry(&mut self, reason: String) {
        self.attempt += 1;
        let retry_in = self.backoff(self.attempt);
        self.queue
            .push_back(Output::Disconnected { reason, retry_in });
    }

    fn backoff(&self, attempt: u32) -> Duration {
        // ±25% jitter without a rand dependency.
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let factor = 0.75 + f64::from(nanos % 1000) / 2000.0;
        backoff_with_jitter(
            self.config.backoff_initial,
            self.config.backoff_max,
            attempt,
            factor,
        )
    }

    fn earliest_deadline(&self) -> Option<Instant> {
        self.hello_deadline
            .into_iter()
            .chain(self.pending.values().map(|p| p.deadline))
            .min()
    }

    async fn handle(&mut self, event: Event) {
        match event {
            Event::Connected { session_id } => {
                if let Some(previous) = self.session_id.take() {
                    self.queue.push_back(Output::SessionLost {
                        previous_session_id: previous,
                    });
                }
                self.session_id = Some(session_id.clone());
                self.applied.clear();
                self.on_hello();
                self.queue.push_back(Output::Connected { session_id });
                let all: Vec<String> = self.desired.iter().cloned().collect();
                self.send_subscribe(all).await;
            }
            Event::Reconnected { session_id, .. } => {
                self.session_id = Some(session_id.clone());
                self.on_hello();
                self.queue.push_back(Output::Reconnected { session_id });
                let delta = self.subscribe_delta();
                self.send_subscribe(delta).await;
                let stale: Vec<String> = self.applied.difference(&self.desired).cloned().collect();
                self.send_unsubscribe(stale).await;
            }
            Event::SubscriptionUpdate(update) => {
                if let Some(pending) = update
                    .request_id
                    .as_deref()
                    .and_then(|id| self.pending.remove(id))
                {
                    match pending.op {
                        Op::Subscribe => self.applied.extend(pending.coins),
                        Op::Unsubscribe => {
                            for coin in &pending.coins {
                                self.applied.remove(coin);
                            }
                        }
                    }
                    self.queue.push_back(Output::CoinSetApplied {
                        coins: self.applied.iter().cloned().collect(),
                    });
                }
                for warning in update.warnings {
                    self.queue.push_back(Output::SubscriptionWarning(warning));
                }
            }
            Event::ServerError(error) => {
                if let Some(id) = error.request_id.as_deref() {
                    self.pending.remove(id);
                }
                self.queue.push_back(Output::ServerError(error));
            }
            Event::Prices(frame) => self.queue.push_back(Output::Prices(frame)),
            Event::Replay(chunk) => {
                self.queue.push_back(Output::Replayed {
                    chunk: chunk.chunk,
                    total_chunks: chunk.total_chunks,
                    rows: chunk.rows,
                });
            }
            Event::Gap {
                after_cursor,
                until_ms,
            } => self.fill_gap(after_cursor, until_ms).await,
            Event::SeqGap { expected, got } => {
                self.queue.push_back(Output::SeqGap { expected, got });
            }
        }
    }

    fn on_hello(&mut self) {
        self.attempt = 0;
        self.hello_deadline = None;
    }

    fn subscribe_delta(&self) -> Vec<String> {
        let in_flight: BTreeSet<&String> = self
            .pending
            .values()
            .filter(|p| p.op == Op::Subscribe)
            .flat_map(|p| p.coins.iter())
            .collect();
        self.desired
            .difference(&self.applied)
            .filter(|c| !in_flight.contains(c))
            .cloned()
            .collect()
    }

    fn request_id(&mut self) -> String {
        let id = format!("perpPrices-{}", self.next_request);
        self.next_request += 1;
        id
    }

    async fn send_subscribe(&mut self, coins: Vec<String>) {
        if coins.is_empty() {
            return;
        }
        let request_id = self.request_id();
        let request = match PerpPricesSubscribe::new(coins.clone()) {
            Ok(request) => request.request_id(request_id.clone()),
            Err(error) => {
                self.queue.push_back(Output::ServerError(ServerError {
                    message: error.to_string(),
                    code: Some("client_validation".into()),
                    request_id: None,
                    operation: Some("subscribe".into()),
                    subscription: None,
                    details: None,
                }));
                return;
            }
        };
        let Some(stream) = self.stream.as_mut() else {
            return;
        };
        match stream.subscribe(&request).await {
            Ok(()) => {
                self.pending.insert(
                    request_id,
                    Pending {
                        op: Op::Subscribe,
                        coins,
                        deadline: Instant::now() + self.config.ack_timeout,
                    },
                );
            }
            Err(error) => self.drop_connection(error.to_string()),
        }
    }

    async fn send_unsubscribe(&mut self, coins: Vec<String>) {
        if coins.is_empty() {
            return;
        }
        let request_id = self.request_id();
        let request = match PerpPricesUnsubscribe::coins(coins.clone()) {
            Ok(request) => request.request_id(request_id.clone()),
            Err(_) => return,
        };
        let Some(stream) = self.stream.as_mut() else {
            return;
        };
        match stream.unsubscribe(&request).await {
            Ok(()) => {
                self.pending.insert(
                    request_id,
                    Pending {
                        op: Op::Unsubscribe,
                        coins,
                        deadline: Instant::now() + self.config.ack_timeout,
                    },
                );
            }
            Err(error) => self.drop_connection(error.to_string()),
        }
    }

    async fn fill_gap(&mut self, after_cursor: Option<String>, until_ms: Option<i64>) {
        let Some(filler) = self.gap_filler.as_ref() else {
            self.queue.push_back(Output::Gap {
                after_cursor,
                until_ms,
                reason: GapReason::NoFiller,
            });
            return;
        };
        let Some(from_ms) = after_cursor.as_deref().and_then(cursor_timestamp_ms) else {
            self.queue.push_back(Output::Gap {
                after_cursor,
                until_ms,
                reason: GapReason::NoCursor,
            });
            return;
        };
        let until_ms = until_ms.unwrap_or_else(now_ms);
        let window_ms = i64::try_from(self.config.gap_fill_window.as_millis()).unwrap_or(i64::MAX);
        if until_ms - from_ms > window_ms {
            self.queue.push_back(Output::Gap {
                after_cursor,
                until_ms: Some(until_ms),
                reason: GapReason::TooWide {
                    gap_ms: until_ms - from_ms,
                    window_ms,
                },
            });
            return;
        }

        let mut rows = Vec::new();
        for coin in &self.desired {
            match filler.fill(coin, from_ms, until_ms).await {
                Ok(fetched) => rows.extend(
                    fetched
                        .into_iter()
                        .filter(|row| row.time > from_ms && row.time < until_ms),
                ),
                Err(error) => {
                    self.queue.push_back(Output::Gap {
                        after_cursor,
                        until_ms: Some(until_ms),
                        reason: GapReason::FillFailed {
                            coin: coin.clone(),
                            error: error.to_string(),
                        },
                    });
                    return;
                }
            }
        }
        // Rows strictly inside (from, until) postdate the last delivered
        // frame and predate the first replayed row, so the time filter above
        // is already a complete dedup.
        rows.sort_by_key(|row| (row.time, row.block_number, row.coin.clone()));
        self.queue.push_back(Output::GapFilled {
            from_ms,
            until_ms,
            rows,
        });
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Exponential backoff for reconnect `attempt` (1-based): `initial * 2^(attempt-1)`
/// scaled by `factor`, never above `max`. Pure so the schedule is testable
/// without a clock; `Supervisor::backoff` supplies the time-derived jitter.
pub(crate) fn backoff_with_jitter(
    initial: Duration,
    max: Duration,
    attempt: u32,
    factor: f64,
) -> Duration {
    let base = initial
        .checked_mul(1u32 << attempt.saturating_sub(1).min(20))
        .unwrap_or(max)
        .min(max);
    base.mul_f64(factor).min(max)
}

#[cfg(test)]
mod tests {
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
        ) -> impl Future<Output = std::result::Result<Vec<PerpPriceRow>, FillError>> + Send
        {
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
        assert!(
            matches!(&out[3], Output::Disconnected { reason, .. } if reason.contains("1000 bye"))
        );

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
}
