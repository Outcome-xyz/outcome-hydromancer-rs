//! The `l2Book` and `bbo` channels through the crate's types: subscribe,
//! decode frames, and unsubscribe with a matching request.

use std::time::Duration;

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::books::{BboSubscription, BookDepth, L2BookSubscription};
use outcome_hydromancer_rs::messages::{ServerMessage, pong_payload};
use outcome_hydromancer_rs::network::ws_connect_url;
use outcome_hydromancer_rs::ws::{Connector, Incoming, Transport, TungsteniteConnector};

use crate::common::mainnet_key;

async fn next_message<T: Transport>(socket: &mut T) -> ServerMessage {
    loop {
        let incoming = tokio::time::timeout(Duration::from_secs(15), socket.recv())
            .await
            .expect("a message within 15 s")
            .unwrap();
        let Incoming::Text(text) = incoming else {
            continue;
        };
        match serde_json::from_str(&text).unwrap() {
            ServerMessage::Ping => socket.send(pong_payload().to_string()).await.unwrap(),
            message => return message,
        }
    }
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY and network"]
async fn l2book_frames_decode_and_the_unsubscribe_matches() {
    let url = ws_connect_url(&Network::Mainnet.ws_url(), &mainnet_key(), None, None);
    let mut socket = TungsteniteConnector::default().connect(&url).await.unwrap();
    let books = L2BookSubscription::new(["BTC"], BookDepth::One).unwrap();
    socket
        .send(books.subscribe(Some("s:BTC")).to_string())
        .await
        .unwrap();

    let (mut acked, mut frames) = (false, 0);
    while !acked || frames < 2 {
        match next_message(&mut socket).await {
            ServerMessage::Connected(_) => {}
            ServerMessage::SubscriptionUpdate(ack) => {
                assert_eq!(ack.request_id.as_deref(), Some("s:BTC"));
                assert_eq!(ack.warnings, Vec::new());
                acked = true;
            }
            ServerMessage::L2Book(frame) => {
                for book in &frame.data {
                    assert_eq!(book.coin, "BTC");
                    assert_eq!((book.bids.len(), book.asks.len()), (1, 1));
                }
                frames += 1;
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    socket
        .send(books.unsubscribe(Some("u:BTC")).to_string())
        .await
        .unwrap();
    loop {
        match next_message(&mut socket).await {
            ServerMessage::L2Book(_) => {}
            ServerMessage::SubscriptionUpdate(ack) => {
                assert_eq!(ack.request_id.as_deref(), Some("u:BTC"));
                assert_eq!(ack.warnings, Vec::new(), "the unsubscribe matched");
                assert_eq!(ack.unsubscribed, ["l2Book"]);
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    socket.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY and network"]
async fn bbo_frames_decode_and_the_unsubscribe_matches() {
    let url = ws_connect_url(&Network::Mainnet.ws_url(), &mainnet_key(), None, None);
    let mut socket = TungsteniteConnector::default().connect(&url).await.unwrap();
    let btc = BboSubscription::coin("BTC").unwrap();
    socket
        .send(btc.subscribe(Some("s:BTC")).to_string())
        .await
        .unwrap();

    let (mut acked, mut frames) = (false, 0);
    while !acked || frames < 2 {
        match next_message(&mut socket).await {
            ServerMessage::Connected(_) => {}
            ServerMessage::SubscriptionUpdate(ack) => {
                assert_eq!(ack.request_id.as_deref(), Some("s:BTC"));
                assert_eq!(ack.warnings, Vec::new());
                acked = true;
            }
            ServerMessage::Bbo(frame) => {
                assert!(frame.cursor.is_some_and(|cursor| cursor.contains(':')));
                for top in &frame.data {
                    assert_eq!(top.coin, "BTC");
                    assert!(top.bid.is_some() && top.ask.is_some());
                }
                frames += 1;
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    socket
        .send(btc.unsubscribe(Some("u:BTC")).to_string())
        .await
        .unwrap();
    loop {
        match next_message(&mut socket).await {
            ServerMessage::Bbo(_) => {}
            ServerMessage::SubscriptionUpdate(ack) => {
                assert_eq!(ack.request_id.as_deref(), Some("u:BTC"));
                assert_eq!(ack.warnings, Vec::new(), "the unsubscribe matched");
                assert_eq!(ack.unsubscribed, ["bbo"]);
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    socket.close().await.unwrap();
}
