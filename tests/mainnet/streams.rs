//! The `perpPrices` WebSocket: rows identical to REST, session resume with
//! replay, and heartbeats over several minutes. The heartbeat test runs for
//! `HYDROMANCER_WS_HEARTBEAT_SECS` (default 200) so at least three server
//! pings are observed.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use outcome_hydromancer_rs::prices::{PerpPriceHistoryRequest, PerpPriceRow};
use outcome_hydromancer_rs::ws::Output;
use outcome_hydromancer_rs::{Client, Network};

use crate::common::mainnet_key;
use crate::common::ws::{assert_row_shape, next_within, probed_supervisor};

async fn rest_row_for(rest: &Client, row: &PerpPriceRow) -> PerpPriceRow {
    // REST may lag the stream by a moment.
    for _ in 0..5 {
        let request = PerpPriceHistoryRequest::new(&row.coin, row.time - 1).end_time(row.time + 1);
        let rows = rest.perp_price_history(&request).await.unwrap().rows;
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
async fn streams_native_and_hip3_rows_identical_to_rest() {
    let key = mainnet_key();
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
async fn reconnect_resumes_session_with_replay() {
    let key = mainnet_key();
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
async fn heartbeat_keeps_connection_alive() {
    let key = mainnet_key();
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
