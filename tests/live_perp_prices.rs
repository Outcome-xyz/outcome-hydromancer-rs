//! Live checks against Hydromancer mainnet. Ignored by default; run with
//! `HYDROMANCER_API_KEY_MAINNET=… cargo test --features client -- --ignored`.
#![cfg(feature = "client")]

use std::time::{SystemTime, UNIX_EPOCH};

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::client::Client;
use outcome_hydromancer_rs::types::PerpPriceHistoryRequest;

fn client() -> Option<Client> {
    let key = std::env::var("HYDROMANCER_API_KEY_MAINNET").ok()?;
    Some(Client::new(Network::Mainnet, key).unwrap())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn native_btc_rounds_are_recent_and_complete() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let end = now_ms();
    let request = PerpPriceHistoryRequest::new("BTC", end - 30_000).end_time(end);
    let rows = client.perp_price_history(&request).await.unwrap();

    assert!(!rows.is_empty(), "no BTC rounds in the last 30s");
    for row in &rows {
        assert_eq!(row.coin, "BTC");
        assert_eq!(row.dex, "hyperliquid");
        assert!(row.mark_px.parse::<f64>().unwrap() > 0.0);
        assert!(row.oracle_px.is_some());
        assert_eq!(row.update_class, None, "native dex has no updateClass");
        assert!(row.extra.is_empty(), "undocumented fields: {:?}", row.extra);
        assert!(row.time >= end - 30_000 && row.time <= end);
    }
    assert!(
        rows.windows(2).all(|w| w[0].time < w[1].time),
        "not ascending"
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn hip3_xyz_aaoi_rounds_carry_update_class() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let end = now_ms();
    let request = PerpPriceHistoryRequest::new("xyz:AAOI", end - 30_000).end_time(end);
    let rows = client.perp_price_history(&request).await.unwrap();

    assert!(!rows.is_empty(), "no xyz:AAOI rounds in the last 30s");
    for row in &rows {
        assert_eq!(row.coin, "xyz:AAOI");
        assert_eq!(row.dex, "xyz");
        assert!(row.mark_px.parse::<f64>().unwrap() > 0.0);
        assert!(
            matches!(
                row.update_class.as_deref(),
                Some("Deployer" | "Fallback" | "Normal")
            ),
            "unexpected updateClass {:?}",
            row.update_class
        );
        assert!(row.extra.is_empty(), "undocumented fields: {:?}", row.extra);
    }
    assert!(
        rows.windows(2).all(|w| w[0].time < w[1].time),
        "not ascending"
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn explicit_dex_filter_matches_prefixed_coin() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let end = now_ms();
    let request = PerpPriceHistoryRequest::new("xyz:AAOI", end - 30_000)
        .end_time(end)
        .dex("xyz");
    let rows = client.perp_price_history(&request).await.unwrap();
    assert_ne!(rows, [] as [outcome_hydromancer_rs::types::PerpPriceRow; 0]);
    assert!(rows.iter().all(|row| row.dex == "xyz"));
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn include_height_proves_a_window_that_just_closed() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let end = now_ms();
    let request = PerpPriceHistoryRequest::new("BTC", end - 30_000).end_time(end);
    let history = client
        .perp_price_history_with_height(&request)
        .await
        .unwrap();

    let observed = history
        .observed_through_ms
        .expect("includeHeight response carries timestamp");
    assert!(!history.rows.is_empty(), "no BTC rounds in the last 30s");
    let last = history.rows.last().unwrap().time;
    assert!(last <= end, "row after endTime: {last} > {end}");
    assert!(
        observed >= last,
        "processed {observed} behind last row {last}"
    );
    assert!(
        (observed - end).abs() < 10_000,
        "processed {observed} far from now {end}"
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn include_height_covers_a_past_window_on_native_and_hip3() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let now = now_ms();
    let (start, end) = (now - 120_000, now - 60_000);
    for coin in ["BTC", "xyz:AAOI"] {
        let mut request = PerpPriceHistoryRequest::new(coin, start).end_time(end);
        if let Some((dex, _)) = coin.split_once(':') {
            request = request.dex(dex);
        }
        let history = client
            .perp_price_history_with_height(&request)
            .await
            .unwrap();
        let observed = history.observed_through_ms.expect("timestamp present");
        assert!(observed >= end, "{coin}: processed {observed} < end {end}");
        assert!(!history.rows.is_empty(), "{coin}: no rounds");
        assert!(
            history
                .rows
                .iter()
                .all(|row| row.coin == coin && row.time >= start && row.time <= end)
        );
    }
}

/// The vendor behaviour `observed_through_ms` relies on: a full page reports
/// its last row, a cursor; a short page reports the indexed tip.
#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn a_full_page_reports_its_last_row_and_a_short_page_the_tip() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let now = now_ms();
    let start = now - 86_400_000;
    let full = PerpPriceHistoryRequest::new("BTC", start)
        .end_time(start + 3_600_000)
        .limit(10)
        .include_height();
    let page = client.info(full.payload()).await.unwrap();
    let prices = page["prices"].as_array().unwrap();
    assert_eq!(prices.len(), 10);
    assert_eq!(page["timestamp"], prices[9]["time"], "full page: cursor");

    let short = PerpPriceHistoryRequest::new("BTC", start)
        .end_time(start + 30_000)
        .include_height();
    let page = client.info(short.payload()).await.unwrap();
    let prices = page["prices"].as_array().unwrap();
    assert!(prices.len() < 2000, "short page: {} rows", prices.len());
    let last = prices.last().and_then(|row| row["time"].as_i64()).unwrap();
    let tip = page["timestamp"].as_i64().unwrap();
    // The tip is the indexer's head, far past the window; how close to the
    // wall clock depends on indexing lag.
    assert!(
        tip > start + 3_600_000 && tip > last,
        "short page: tip {tip}, last row {last}"
    );
}

/// Outcome 7173's first full-life NO slice: 12 h, about 14k rows, split into
/// many pages. Must be proven through its end.
#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn a_subdivided_twelve_hour_range_is_observed_through_its_end() {
    let Some(client) = client() else {
        panic!("HYDROMANCER_API_KEY_MAINNET is not set");
    };
    let start = 1_790_813_771_271;
    let end = start + 12 * 3_600_000;
    let request = PerpPriceHistoryRequest::new("BTC", start).end_time(end);
    let history = client
        .perp_price_history_with_height(&request)
        .await
        .unwrap();
    let observed = history.observed_through_ms.expect("timestamp present");
    assert!(observed >= end, "processed {observed} < end {end}");
    assert!(history.rows.len() > 2000, "{} rows", history.rows.len());
}
