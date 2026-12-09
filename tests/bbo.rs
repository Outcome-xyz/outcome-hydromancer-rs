//! `bbo` tops of book, decoded from recorded mainnet sessions.

mod common;

use serde_json::json;

use outcome_hydromancer_rs::books::*;
use outcome_hydromancer_rs::messages::{BboFrame, CoinSetError, ServerMessage};

use common::fixtures::fixture_json;

fn session(name: &str) -> Vec<ServerMessage> {
    fixture_json(name)
        .as_array()
        .unwrap()
        .iter()
        .map(|message| serde_json::from_value(message.clone()).unwrap())
        .collect()
}

fn frames(name: &str) -> Vec<BboFrame> {
    session(name)
        .into_iter()
        .filter_map(|message| match message {
            ServerMessage::Bbo(frame) => Some(frame),
            _ => None,
        })
        .collect()
}

/// Mainnet 2026-12-09: BTC and ETH per coin, a `coins` list, an unknown
/// coin, then an unsubscribe of ETH.
const PERPS: &str = "bbo_2026-12-09.json";

#[test]
fn recorded_frames_decode_as_one_uncrossed_top_of_book() {
    let frames = frames(PERPS);
    assert_eq!(frames.len(), 79);
    assert!(frames.windows(2).all(|pair| pair[1].seq == pair[0].seq + 1));
    for frame in &frames {
        assert_eq!(frame.data.len(), 1, "a per-coin frame holds one coin");
        let top = &frame.data[0];
        assert!(matches!(top.coin.as_str(), "BTC" | "ETH"));
        let (bid, ask) = (top.bid.as_ref().unwrap(), top.ask.as_ref().unwrap());
        let price = |level: &BookLevel| level.px.parse::<f64>().unwrap();
        assert!(price(bid) < price(ask), "book not crossed");
        assert!(bid.n > 0 && ask.n > 0);
        assert!(top.extra.is_empty());
    }
}

#[test]
fn every_frame_carries_a_block_cursor() {
    for frame in frames(PERPS) {
        let cursor = frame.cursor.unwrap();
        let (block, time) = cursor.split_once(':').unwrap();
        assert!(block.parse::<u64>().is_ok());
        assert_eq!(time.parse::<i64>().unwrap(), frame.data[0].time);
    }
}

#[test]
fn a_coins_list_is_read_as_the_all_coins_add_on() {
    let error = session(PERPS)
        .into_iter()
        .find_map(|message| match message {
            ServerMessage::Error(error) if error.request_id.as_deref() == Some("list") => {
                Some(error)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        error.message,
        "Subscription bboAll requires permission: ws:bboAll"
    );
}

#[test]
fn an_unknown_coin_subscribes_with_a_warning() {
    let ack = session(PERPS)
        .into_iter()
        .find_map(|message| match message {
            ServerMessage::SubscriptionUpdate(ack) if ack.request_id.as_deref() == Some("bad") => {
                Some(ack)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(ack.subscribed, ["bbo"]);
    assert_eq!(ack.warnings[0].code, "inactive_coins");
}

#[test]
fn the_unsubscribe_built_from_the_subscription_matches() {
    let session = session(PERPS);
    let at = session
        .iter()
        .position(|message| {
            matches!(message, ServerMessage::SubscriptionUpdate(ack)
                if ack.request_id.as_deref() == Some("u:bbo:ETH"))
        })
        .unwrap();
    let ServerMessage::SubscriptionUpdate(ack) = &session[at] else {
        unreachable!()
    };
    assert_eq!(ack.unsubscribed, ["bbo"]);
    assert_eq!(ack.warnings, Vec::new());
    let after: Vec<&str> = session[at..]
        .iter()
        .filter_map(|message| match message {
            ServerMessage::Bbo(frame) => Some(frame.data[0].coin.as_str()),
            _ => None,
        })
        .collect();
    assert!(!after.is_empty() && after.iter().all(|coin| *coin == "BTC"));
    let eth = BboSubscription::coin("ETH").unwrap();
    assert_eq!(
        eth.unsubscribe(Some("u:bbo:ETH")),
        json!({"method": "unsubscribe", "requestId": "u:bbo:ETH",
               "subscription": {"type": "bbo", "coin": "ETH"}})
    );
}

/// Mainnet 2026-12-09: twelve outcome sides subscribed for eight seconds;
/// only the two that traded sent a frame.
#[test]
fn a_quiet_coin_sends_nothing_on_subscribing() {
    let session = session("bbo_outcomes_2026-12-09.json");
    let acked = session
        .iter()
        .filter(|message| matches!(message, ServerMessage::SubscriptionUpdate(_)))
        .count();
    let mut coins: Vec<String> = frames("bbo_outcomes_2026-12-09.json")
        .into_iter()
        .flat_map(|frame| frame.data)
        .map(|top| top.coin)
        .collect();
    coins.sort();
    coins.dedup();
    assert_eq!(acked, 12);
    assert_eq!(coins, ["#635570", "#635571"]);
}

/// Mainnet 2026-12-09, with a key that lacks the `bboAll` add-on.
#[test]
fn the_all_coins_form_needs_the_add_on() {
    let session = session("bbo_all_coins_2026-12-09.json");
    let ServerMessage::Error(error) = &session[1] else {
        panic!("the all-coins subscribe is rejected")
    };
    assert_eq!(
        error.message,
        "Subscription bboAll requires permission: ws:bboAll"
    );
}

#[test]
fn an_empty_side_decodes_as_none() {
    let frame: BboFrame = serde_json::from_value(json!({
        "seq": 1,
        "cursor": "1:2",
        "data": {"coin": "#28510", "time": 2, "bbo": [null, {"px": "0.5", "sz": "10", "n": 1}]}
    }))
    .unwrap();
    assert_eq!(frame.data[0].bid, None);
    assert_eq!(frame.data[0].ask.as_ref().unwrap().px, "0.5");
}

#[test]
fn subscriptions_build_the_documented_requests() {
    assert_eq!(
        BboSubscription::coin("xyz:GOLD")
            .unwrap()
            .subscribe(Some("s")),
        json!({"method": "subscribe", "requestId": "s",
               "subscription": {"type": "bbo", "coin": "xyz:GOLD"}})
    );
    assert_eq!(
        BboSubscription::market_types([MarketType::Outcome, MarketType::Perp, MarketType::Outcome])
            .unwrap()
            .subscribe(None),
        json!({"method": "subscribe",
               "subscription": {"type": "bbo", "marketTypes": ["outcome", "perp"]}})
    );
    assert_eq!(
        BboSubscription::every_market_type().unsubscribe(None),
        json!({"method": "unsubscribe",
               "subscription": {"type": "bbo", "marketTypes": ["*"]}})
    );
}

#[test]
fn a_subscription_needs_a_coin_or_a_market_type() {
    assert_eq!(BboSubscription::coin(" "), Err(CoinSetError::BlankCoin));
    let none: [MarketType; 0] = [];
    assert_eq!(
        BboSubscription::market_types(none),
        Err(CoinSetError::Empty)
    );
    assert_eq!(
        BboSubscription::coin("BTC").unwrap().coin_name(),
        Some("BTC")
    );
    assert_eq!(BboSubscription::every_market_type().coin_name(), None);
}
