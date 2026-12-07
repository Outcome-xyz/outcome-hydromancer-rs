//! A fresh mainnet L4 subscription, shared with perp prices, and independent
//! binary HTTP snapshots for bootstrap and checkpoint.

use std::time::Duration;

use outcome_hydromancer_rs::books::{L4BookRequest, L4Snapshot, L4SnapshotLimits};
use outcome_hydromancer_rs::ws::{
    L4Channel, L4Config, L4Event, L4Session, Transport, TungsteniteConnector,
};
use outcome_hydromancer_rs::{Client, Network, RateLimitRetry};

use crate::common::mainnet_key;

async fn snapshot(client: &Client, scope: &L4BookRequest) -> L4Snapshot {
    let receipt = client.l4_book(scope).await.expect("read L4 snapshot");
    let body = receipt.success_body().expect("L4 snapshot HTTP status");
    L4Snapshot::decode(body, scope, L4SnapshotLimits::default()).expect("decode binary L4 snapshot")
}

async fn next_event<T: Transport>(session: &mut L4Session<T>) -> L4Event {
    let mut payload_bytes = 0;
    let event = session
        .next(|payload| payload_bytes = payload.len())
        .await
        .expect("continuous L4 session");
    if matches!(event, L4Event::BookUpdates(_) | L4Event::PerpPrices { .. }) {
        assert!(payload_bytes > 0, "data event without original payload");
    }
    event
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY and network"]
async fn l4_and_perp_prices_share_a_socket_with_independent_snapshots() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let network = Network::Mainnet;
        let key = mainnet_key();
        let client = Client::new(network, key.clone())
            .unwrap()
            .with_retry(RateLimitRetry::none());
        // Use a current outcome pair rather than a fixture's settled coins.
        let page = client.registered_outcomes(Some("out"), 20).await.unwrap();
        let scope = page
            .outcomes
            .iter()
            .filter(|outcome| !outcome.is_settled())
            .find_map(|outcome| {
                let yes = outcome
                    .yes_asset_id
                    .as_deref()
                    .filter(|coin| coin.starts_with('#'))?;
                let no = outcome
                    .no_asset_id
                    .as_deref()
                    .filter(|coin| coin.starts_with('#'))?;
                L4BookRequest::new([yes, no]).ok()
            })
            .expect("a registered mainnet outcome with both asset coins");

        let mut session = L4Session::connect(
            &mut TungsteniteConnector::default(),
            &network.ws_url(),
            key,
            &scope,
            Some(&["BTC"]),
            L4Config::default(),
        )
        .await
        .expect("subscribe to L4 and BTC perp prices on one connection");

        let (mut book_ack, mut price_ack, mut book_height, mut saw_btc) = (false, false, 0, false);
        while !book_ack || !price_ack || book_height == 0 || !saw_btc {
            match next_event(&mut session).await {
                L4Event::Acknowledged(Some(L4Channel::BookUpdates)) => book_ack = true,
                L4Event::Acknowledged(Some(L4Channel::PerpPrices)) => price_ack = true,
                L4Event::BookUpdates(frame) => book_height = frame.height,
                L4Event::PerpPrices { frame, .. } if !frame.is_empty() => {
                    assert!(frame.prices().iter().all(|row| row.coin == "BTC"));
                    saw_btc = true;
                }
                _ => {}
            }
        }

        let bootstrap = snapshot(&client, &scope).await;
        while book_height <= bootstrap.height {
            if let L4Event::BookUpdates(frame) = next_event(&mut session).await {
                book_height = frame.height;
            }
        }
        let checkpoint = snapshot(&client, &scope).await;
        assert!(
            checkpoint.height >= bootstrap.height,
            "snapshot height regressed"
        );
    })
    .await
    .expect("L4 mainnet check completes within 45 seconds");
}
