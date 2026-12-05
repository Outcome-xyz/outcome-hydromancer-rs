//! Live checks of the perpPrices WebSocket against Hydromancer. Ignored by
//! default; run with
//! `HYDROMANCER_API_KEY_MAINNET=… cargo test --features client,ws --test live_perp_prices_ws -- --ignored --nocapture`.
//!
//! The heartbeat test runs for `HYDROMANCER_WS_HEARTBEAT_SECS` (default 200)
//! so at least three server pings are observed.
#![cfg(all(feature = "client", feature = "ws"))]

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::client::Client;
use outcome_hydromancer_rs::types::{PerpPriceHistoryRequest, PerpPriceRow};
use outcome_hydromancer_rs::ws::{
    Config, Connector, Error, Incoming, Output, Supervisor, Transport, TungsteniteConnector,
};

fn key(var: &str) -> String {
    std::env::var(var).unwrap_or_else(|_| panic!("{var} is not set"))
}

/// Raw wire log plus a kill switch, so tests can see undocumented shapes and
/// force a disconnect.
#[derive(Default)]
struct Probe {
    received: Vec<String>,
    sent: Vec<String>,
}

#[derive(Clone, Default)]
struct Controls {
    probe: Arc<Mutex<Probe>>,
    kill: Arc<AtomicBool>,
    delay_next_connect: Arc<Mutex<Option<Duration>>>,
    connects: Arc<Mutex<Vec<String>>>,
}

struct ProbedTransport<T: Transport> {
    inner: T,
    controls: Controls,
}

impl<T: Transport> Transport for ProbedTransport<T> {
    fn send(
        &mut self,
        text: String,
    ) -> impl Future<Output = outcome_hydromancer_rs::ws::Result<()>> + Send {
        self.controls.probe.lock().unwrap().sent.push(text.clone());
        self.inner.send(text)
    }

    async fn recv(&mut self) -> outcome_hydromancer_rs::ws::Result<Incoming> {
        if self.controls.kill.swap(false, Ordering::SeqCst) {
            return Ok(Incoming::Closed(Some("killed by test".into())));
        }
        let incoming = self.inner.recv().await?;
        if let Incoming::Text(text) = &incoming {
            self.controls
                .probe
                .lock()
                .unwrap()
                .received
                .push(text.clone());
        }
        Ok(incoming)
    }

    fn close(&mut self) -> impl Future<Output = outcome_hydromancer_rs::ws::Result<()>> + Send {
        self.inner.close()
    }
}

struct ProbedConnector {
    inner: TungsteniteConnector,
    controls: Controls,
}

impl Connector for ProbedConnector {
    type Transport = ProbedTransport<<TungsteniteConnector as Connector>::Transport>;

    async fn connect(&mut self, url: &str) -> outcome_hydromancer_rs::ws::Result<Self::Transport> {
        self.controls.connects.lock().unwrap().push(url.to_string());
        let delay = self.controls.delay_next_connect.lock().unwrap().take();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let inner = self.inner.connect(url).await?;
        Ok(ProbedTransport {
            inner,
            controls: self.controls.clone(),
        })
    }
}

fn probed_supervisor(
    network: Network,
    key: String,
    coins: &[&str],
) -> (Supervisor<ProbedConnector>, Controls) {
    let controls = Controls::default();
    let connector = ProbedConnector {
        inner: TungsteniteConnector::default(),
        controls: controls.clone(),
    };
    let supervisor = Supervisor::new(
        connector,
        network.ws_url(),
        key,
        coins.to_vec(),
        Config::default(),
    )
    .unwrap();
    (supervisor, controls)
}

async fn next_within<C: Connector>(
    supervisor: &mut Supervisor<C>,
    deadline: Instant,
) -> Result<Output, Error> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    tokio::time::timeout(remaining, supervisor.next())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for next output"))
}

fn assert_row_shape(row: &PerpPriceRow) {
    assert!(row.mark_px.parse::<f64>().unwrap() > 0.0, "{row:?}");
    assert!(row.extra.is_empty(), "undocumented fields: {:?}", row.extra);
    if row.dex == "hyperliquid" {
        assert!(!row.coin.contains(':'));
        assert_eq!(row.update_class, None, "native dex has no updateClass");
    } else {
        assert!(row.coin.starts_with(&format!("{}:", row.dex)), "{row:?}");
        assert!(
            matches!(
                row.update_class.as_deref(),
                Some("Deployer" | "Fallback" | "Normal")
            ),
            "{row:?}"
        );
    }
}

async fn rest_row_for(rest: &Client, row: &PerpPriceRow) -> PerpPriceRow {
    // REST may lag the stream by a moment.
    for _ in 0..5 {
        let request = PerpPriceHistoryRequest::new(&row.coin, row.time - 1).end_time(row.time + 1);
        let rows = rest.perp_price_history(&request).await.unwrap();
        if let Some(found) = rows
            .into_iter()
            .find(|r| r.block_number == row.block_number)
        {
            return found;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!(
        "REST never returned block {} for {}",
        row.block_number, row.coin
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn mainnet_streams_native_and_hip3_rows_identical_to_rest() {
    let key = key("HYDROMANCER_API_KEY_MAINNET");
    let rest = Client::new(Network::Mainnet, key.clone()).unwrap();
    let (mut supervisor, controls) = probed_supervisor(Network::Mainnet, key, &["BTC", "xyz:AAOI"]);

    let deadline = Instant::now() + Duration::from_secs(45);
    let mut connected = false;
    let mut applied = false;
    let mut frames = 0u32;
    let mut btc: Option<PerpPriceRow> = None;
    let mut hip3: Option<PerpPriceRow> = None;

    while btc.is_none() || hip3.is_none() {
        match next_within(&mut supervisor, deadline).await.unwrap() {
            Output::Connected { session_id } => {
                assert_ne!(session_id, "");
                connected = true;
            }
            Output::CoinSetApplied { coins } => {
                assert_eq!(coins, ["BTC", "xyz:AAOI"]);
                applied = true;
            }
            Output::Prices(frame) => {
                assert!(applied, "frame before ack");
                frames += 1;
                for row in frame.prices() {
                    assert_row_shape(row);
                    assert_eq!(row.time, frame.timestamp());
                    assert_eq!(row.block_number, frame.height());
                    match row.coin.as_str() {
                        "BTC" => btc.get_or_insert_with(|| row.clone()),
                        "xyz:AAOI" => hip3.get_or_insert_with(|| row.clone()),
                        other => panic!("unsubscribed coin {other}"),
                    };
                }
            }
            Output::SubscriptionWarning(w) => println!("warning: {w:?}"),
            other @ (Output::ServerError(_)
            | Output::Disconnected { .. }
            | Output::SeqGap { .. }
            | Output::SessionLost { .. }) => panic!("unexpected {other:?}"),
            _ => {}
        }
    }
    assert!(connected);
    println!("frames until both coins seen: {frames}");

    let btc = btc.unwrap();
    let hip3 = hip3.unwrap();
    assert_eq!(btc.dex, "hyperliquid");
    assert_eq!(hip3.dex, "xyz");
    println!("ws BTC row: {btc:?}");
    println!("ws xyz:AAOI row: {hip3:?}");

    assert_eq!(rest_row_for(&rest, &btc).await, btc, "ws row != REST row");
    assert_eq!(rest_row_for(&rest, &hip3).await, hip3, "ws row != REST row");

    supervisor.close().await.unwrap();
    let probe = controls.probe.lock().unwrap();
    println!(
        "first raw ack: {:?}",
        probe
            .received
            .iter()
            .find(|t| t.contains("subscriptionUpdate"))
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network; ~7s"]
async fn mainnet_reconnect_resumes_session_with_replay() {
    let key = key("HYDROMANCER_API_KEY_MAINNET");
    let (mut supervisor, controls) = probed_supervisor(Network::Mainnet, key, &["BTC"]);

    let deadline = Instant::now() + Duration::from_secs(60);
    // Phase 1: one non-empty frame so we hold a cursor and a session.
    loop {
        match next_within(&mut supervisor, deadline).await.unwrap() {
            Output::Prices(frame) if !frame.is_empty() => break,
            Output::ServerError(e) => panic!("{e:?}"),
            _ => {}
        }
    }
    let session = supervisor.session_id().unwrap().to_string();
    let cursor = supervisor.last_cursor().unwrap().to_string();
    println!("session {session} cursor {cursor}");

    // Phase 2: kill the socket and hold the reconnect long enough for the
    // server to have new rounds to replay, but inside the 30s grace period.
    *controls.delay_next_connect.lock().unwrap() = Some(Duration::from_secs(6));
    controls.kill.store(true, Ordering::SeqCst);

    let mut disconnected = false;
    let mut resumed = false;
    let mut replayed_rows = 0usize;
    let mut live_after_resume = 0u32;
    while live_after_resume < 3 {
        match next_within(&mut supervisor, deadline).await.unwrap() {
            Output::Disconnected { reason, .. } => {
                assert!(reason.contains("killed by test"), "{reason}");
                disconnected = true;
            }
            Output::Reconnected { session_id } => {
                assert_eq!(session_id, session);
                resumed = true;
            }
            Output::SessionLost { .. } => panic!("session lost inside grace period"),
            Output::Replayed {
                rows,
                chunk,
                total_chunks,
            } => {
                println!("replay chunk {chunk}/{total_chunks}: {} rows", rows.len());
                for row in &rows {
                    assert_row_shape(row);
                    assert_eq!(row.coin, "BTC");
                }
                replayed_rows += rows.len();
            }
            Output::Gap { reason, .. } => panic!("unexpected gap: {reason}"),
            Output::GapFilled { .. } => panic!("no filler configured"),
            Output::Prices(frame) if resumed => {
                live_after_resume += 1;
                for row in frame.prices() {
                    assert_row_shape(row);
                }
            }
            Output::ServerError(e) => panic!("{e:?}"),
            _ => {}
        }
    }
    assert!(disconnected && resumed);

    let connects = controls.connects.lock().unwrap();
    assert_eq!(connects.len(), 2);
    assert!(
        connects[1].contains(&format!("sessionId={session}")),
        "{}",
        connects[1]
    );
    assert!(connects[1].contains("&cursor="), "{}", connects[1]);

    let probe = controls.probe.lock().unwrap();
    let raw_replays: Vec<&String> = probe
        .received
        .iter()
        .filter(|t| t.contains("\"replay\""))
        .collect();
    println!("raw replay messages: {}", raw_replays.len());
    for raw in &raw_replays {
        println!("{}", raw.chars().take(600).collect::<String>());
    }
    println!("replayed rows: {replayed_rows}");
    assert!(
        !raw_replays.is_empty(),
        "no replay after a 6s hole; expected BTC rounds every ~3s"
    );
    assert!(replayed_rows > 0, "replay carried no parseable rows");
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network; runs ~200s"]
async fn mainnet_heartbeat_keeps_connection_alive() {
    let key = key("HYDROMANCER_API_KEY_MAINNET");
    let secs: u64 = std::env::var("HYDROMANCER_WS_HEARTBEAT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let (mut supervisor, controls) = probed_supervisor(Network::Mainnet, key, &["BTC"]);

    let end = Instant::now() + Duration::from_secs(secs);
    let mut frames = 0u64;
    let mut last_frame_at = Instant::now();
    while Instant::now() < end {
        match next_within(&mut supervisor, end + Duration::from_secs(5))
            .await
            .unwrap()
        {
            Output::Prices(_) => {
                frames += 1;
                last_frame_at = Instant::now();
            }
            Output::Disconnected { reason, .. } => panic!("disconnected: {reason}"),
            Output::SessionLost { .. } | Output::Reconnected { .. } => panic!("reconnected"),
            Output::ServerError(e) => panic!("{e:?}"),
            _ => {}
        }
    }
    supervisor.close().await.unwrap();

    let probe = controls.probe.lock().unwrap();
    let pings_received = probe
        .received
        .iter()
        .filter(|t| t.contains("\"ping\""))
        .count();
    let pongs_sent = probe.sent.iter().filter(|t| t.contains("\"pong\"")).count();
    println!("{secs}s: frames={frames} pings={pings_received} pongs={pongs_sent}");
    println!(
        "last frame {}ms before end",
        last_frame_at.elapsed().as_millis()
    );
    assert!(
        pings_received >= 2,
        "expected a ping every ~60s, saw {pings_received}"
    );
    assert_eq!(pongs_sent, pings_received);
    assert!(
        last_frame_at.elapsed() < Duration::from_secs(5),
        "stream went quiet"
    );
}

/// As of 2026-09-02 testnet answers `Unsupported subscription type:
/// perpPrices`. This test passes in either state and prints which one holds,
/// so a testnet rollout is noticed without breaking CI.
#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_TESTNET and network"]
async fn testnet_perp_prices_availability() {
    let key = key("HYDROMANCER_API_KEY_TESTNET");
    let (mut supervisor, _controls) = probed_supervisor(Network::Testnet, key, &["BTC"]);

    let deadline = Instant::now() + Duration::from_secs(45);
    let mut applied = false;
    let mut frames = 0u32;
    let mut rows = 0usize;
    let mut unsupported = false;
    while rows == 0 && !unsupported && Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let Ok(output) = tokio::time::timeout(remaining, supervisor.next()).await else {
            break;
        };
        match output.unwrap() {
            Output::CoinSetApplied { coins } => {
                assert_eq!(coins, ["BTC"]);
                applied = true;
            }
            Output::Prices(frame) => {
                frames += 1;
                for row in frame.prices() {
                    assert_row_shape(row);
                }
                rows += frame.prices().len();
            }
            Output::SubscriptionWarning(w) => println!("warning: {w:?}"),
            Output::ServerError(e) if e.message.contains("Unsupported subscription type") => {
                println!("testnet: {}", e.message);
                unsupported = true;
            }
            Output::ServerError(e) => panic!("{e:?}"),
            Output::Disconnected { reason, .. } => panic!("disconnected: {reason}"),
            _ => {}
        }
    }
    supervisor.close().await.unwrap();
    if unsupported {
        println!("testnet: perpPrices subscription unsupported");
        return;
    }
    println!("testnet: applied={applied} frames={frames} rows={rows}");
    assert!(applied, "testnet never acked perpPrices");
    assert!(frames > 0, "testnet sent no block frames");
    assert!(rows > 0, "testnet sent no BTC rounds in 45s");
}
