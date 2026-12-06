//! `l2Book` order books, decoded from a recorded mainnet session.

mod common;

use serde_json::json;

use outcome_hydromancer_rs::books::*;
use outcome_hydromancer_rs::messages::{CoinSetError, L2BookFrame, ServerMessage};

use common::fixtures::fixture_json;

/// A live session, mainnet 2026-12-06: a subscribe at an unsupported depth,
/// BTC and ETH at depth 10, then an unsubscribe of ETH without `nLevels`.
fn session() -> Vec<ServerMessage> {
    let recorded = fixture_json("l2book_2026-12-06.json");
    recorded
        .as_array()
        .unwrap()
        .iter()
        .map(|message| serde_json::from_value(message.clone()).unwrap())
        .collect()
}

fn frames() -> Vec<L2BookFrame> {
    session()
        .into_iter()
        .filter_map(|message| match message {
            ServerMessage::L2Book(frame) => Some(frame),
            _ => None,
        })
        .collect()
}

#[test]
fn recorded_frames_decode_as_complete_books() {
    let frames = frames();
    assert_eq!(frames.len(), 8);
    assert!(frames.windows(2).all(|pair| pair[1].seq == pair[0].seq + 1));
    for book in frames.iter().flat_map(|frame| &frame.data) {
        assert!(matches!(book.coin.as_str(), "BTC" | "ETH"));
        assert_eq!((book.bids.len(), book.asks.len()), (10, 10));
        let price = |level: &BookLevel| level.px.parse::<f64>().unwrap();
        assert!(
            book.bids.windows(2).all(|w| price(&w[0]) > price(&w[1])),
            "bids best first"
        );
        assert!(
            book.asks.windows(2).all(|w| price(&w[0]) < price(&w[1])),
            "asks best first"
        );
        assert!(
            price(&book.bids[0]) < price(&book.asks[0]),
            "book not crossed"
        );
        assert!(book.bids.iter().chain(&book.asks).all(|level| level.n > 0));
    }
}

#[test]
fn only_the_first_frame_carries_a_cursor_and_book_metadata() {
    let frames = frames();
    let first = &frames[0];
    assert_eq!(first.cursor.as_deref(), Some("1247399141:1796542317442"));
    assert_eq!(
        first.data.len(),
        2,
        "the first frame holds every subscribed coin"
    );
    assert!(
        first
            .data
            .iter()
            .all(|book| book.height == Some(1247399141))
    );
    assert!(
        first
            .data
            .iter()
            .all(|book| book.extra.contains_key("epoch"))
    );
    for frame in &frames[1..] {
        assert_eq!(frame.cursor.as_deref(), Some("0"));
        assert!(
            frame
                .data
                .iter()
                .all(|book| book.height.is_none() && book.seq.is_none())
        );
    }
    assert_eq!(
        frames[4].data.len(),
        1,
        "a frame holds only the books that changed"
    );
}

#[test]
fn an_unsupported_depth_is_a_server_error() {
    let ServerMessage::Error(error) = &session()[1] else {
        panic!("the depth-3 subscribe is rejected")
    };
    assert_eq!(error.message, "Invalid nLevels: must be 1, 10, 20, or 50");
    assert_eq!(error.request_id.as_deref(), Some("bad"));
}

/// Why `L2BookSubscription::unsubscribe` repeats the depth: the recorded
/// unsubscribe left `nLevels` out and matched nothing.
#[test]
fn an_unsubscribe_without_the_depth_removes_nothing() {
    let ServerMessage::SubscriptionUpdate(ack) = session().pop().unwrap() else {
        panic!("the session ends with the unsubscribe ack")
    };
    assert_eq!(ack.operation.as_deref(), Some("unsubscribe"));
    assert_eq!(ack.unsubscribed, Vec::<String>::new());
    assert_eq!(ack.warnings[0].code, "no_matching_subscription");
}

#[test]
fn subscribe_and_unsubscribe_carry_the_same_coins_and_depth() {
    let subscription = L2BookSubscription::new(["BTC", "xyz:GOLD"], BookDepth::Ten).unwrap();
    assert_eq!(
        subscription.subscribe(Some("s:books")),
        json!({"method": "subscribe", "requestId": "s:books",
               "subscription": {"type": "l2Book", "coins": ["BTC", "xyz:GOLD"], "nLevels": 10}})
    );
    assert_eq!(
        subscription.unsubscribe(None),
        json!({"method": "unsubscribe",
               "subscription": {"type": "l2Book", "coins": ["BTC", "xyz:GOLD"], "nLevels": 10}})
    );
}

#[test]
fn a_subscription_needs_named_coins() {
    let none: [&str; 0] = [];
    assert_eq!(
        L2BookSubscription::new(none, BookDepth::One),
        Err(CoinSetError::Empty)
    );
    assert_eq!(
        L2BookSubscription::new(["BTC", " "], BookDepth::One),
        Err(CoinSetError::BlankCoin)
    );
}

#[test]
fn depths_are_the_four_hydromancer_accepts() {
    for depth in [
        BookDepth::One,
        BookDepth::Ten,
        BookDepth::Twenty,
        BookDepth::Fifty,
    ] {
        assert_eq!(BookDepth::from_levels(depth.levels()), Some(depth));
    }
    assert_eq!(BookDepth::from_levels(3), None);
}

#[test]
fn a_frame_with_one_book_object_decodes() {
    let frame: L2BookFrame = serde_json::from_value(json!({
        "seq": 1,
        "data": {"coin": "BTC", "time": 1, "levels": [[{"px": "1", "sz": "2", "n": 3}], []]}
    }))
    .unwrap();
    assert_eq!(frame.data.len(), 1);
    assert_eq!(frame.data[0].bids[0].n, 3);
    assert_eq!(frame.data[0].asks, Vec::new());
    assert_eq!(frame.cursor, None);
}
