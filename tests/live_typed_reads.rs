//! Live checks that the typed models decode what Hydromancer mainnet sends
//! today, through both clients. Ignored by default; run with
//! `HYDROMANCER_API_KEY_MAINNET=… cargo test --features client,blocking --test live_typed_reads -- --ignored`.
#![cfg(all(feature = "client", feature = "blocking"))]

use std::time::{SystemTime, UNIX_EPOCH};

use outcome_hydromancer_rs::prices::{OraclePriceHistoryRequest, PerpPriceHistoryRequest};
use outcome_hydromancer_rs::{BlockingClient, Client, Network};

fn key() -> String {
    std::env::var("HYDROMANCER_API_KEY_MAINNET").expect("HYDROMANCER_API_KEY_MAINNET is not set")
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn venues_and_every_registered_outcome_decode() {
    let client = Client::new(Network::Mainnet, key()).unwrap();
    let venues = client.outcome_venues().await.unwrap();
    assert!(
        venues.iter().any(|venue| venue.is_active),
        "no active venue"
    );

    let all = client.all_registered_outcomes(None).await.unwrap();
    assert_ne!(all.outcomes.len(), 0, "no registered outcomes");
    assert!(all.outcomes.iter().all(|o| o.registered_at.is_some()));
    for question in &all.questions {
        assert!(
            all.first_named_member(question.question_id).is_some()
                || question.named_outcomes.is_empty(),
            "question {} lists members the walk did not return",
            question.question_id
        );
    }
    println!(
        "{} venues, {} registered outcomes, {} questions",
        venues.len(),
        all.outcomes.len(),
        all.questions.len()
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn settled_pages_by_id_reads_and_candles_decode() {
    let client = Client::new(Network::Mainnet, key()).unwrap();
    let page = client.settled_outcomes(None, 100).await.unwrap();
    assert_ne!(page.outcomes.len(), 0, "no settled outcomes");
    assert!(
        page.outcomes
            .iter()
            .all(outcome_hydromancer_rs::outcomes::Outcome::is_settled)
    );

    let ids: Vec<u64> = page.outcomes.iter().map(|o| o.outcome_id).collect();
    let by_id = client.settled_outcomes_by_id(&ids, &[]).await.unwrap();
    assert_eq!(
        by_id.outcomes.len(),
        ids.len(),
        "batched by-id read lost rows"
    );

    let registered = client.registered_outcomes(None, 5).await.unwrap();
    let ids: Vec<u64> = registered.outcomes.iter().map(|o| o.outcome_id).collect();
    let again = client.registered_outcomes_by_id(&ids, &[]).await.unwrap();
    assert_eq!(again.outcomes.len(), ids.len());

    let traded = page
        .outcomes
        .iter()
        .find(|o| {
            o.yes_stats
                .as_ref()
                .is_some_and(|s| s.trades.unwrap_or(0) > 0)
        })
        .and_then(|o| o.yes_asset_id.clone())
        .expect("a settled outcome whose YES side traded");
    let candles = client
        .candle_snapshot(&traded, "1h", 0, now_ms())
        .await
        .unwrap();
    assert_ne!(candles.len(), 0, "{traded} traded but has no candles");
    assert!(candles.iter().all(|c| c.coin == traded));
    println!("{traded}: {} hourly candles", candles.len());
}

#[test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
fn the_blocking_client_reads_the_same_shapes() {
    let client = BlockingClient::new(Network::Mainnet, key()).unwrap();
    assert_ne!(client.outcome_venues().unwrap().len(), 0);
    assert_ne!(
        client.registered_outcomes(None, 5).unwrap().outcomes.len(),
        0
    );

    let end = now_ms() - 60_000;
    let oracle = client
        .oracle_price_history(&OraclePriceHistoryRequest::new("BTC", end - 60_000, end))
        .unwrap();
    assert_ne!(oracle.len(), 0, "no BTC oracle updates in a minute");
    assert!(oracle.iter().all(|row| row.coin == "BTC"));

    let perp = client
        .perp_price_history(&PerpPriceHistoryRequest::new("BTC", end - 60_000).end_time(end))
        .unwrap();
    assert_ne!(perp.rows.len(), 0);
    assert!(perp.observed_through_ms.is_some_and(|tip| tip >= end));
}
