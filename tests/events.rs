//! HIP-4 market events, decoded from recorded `hip4MarketEvents` frames.

mod common;

use outcome_hydromancer_rs::events::*;
use outcome_hydromancer_rs::messages::ServerMessage;
use serde_json::{Value, json};

use common::fixtures::fixture;

#[test]
fn question_settle_carries_child_settles_and_winner() {
    let raw = json!({
        "entity": "question", "action": "settle", "venue": "out",
        "time": 1787992549143_i64, "blockNumber": 654090213, "txIndex": 4,
        "questionId": 450, "settleWinningOutcomeId": 12704, "namedOutcomes": [],
        "childSettles": [
            {"outcomeId": 12703, "settleFraction": "0.0", "details": "Forest"},
            {"outcomeId": 12704, "settleFraction": "1.0", "details": "Arsenal"},
            {"outcomeId": 12705, "settleFraction": "0.0"},
            {"outcomeId": 12702, "settleFraction": "0.0", "details": null}
        ]
    });
    let event = Hip4MarketEvent::from_value(raw.clone()).unwrap();
    assert_eq!(event.entity_id(), Some(450));
    assert_eq!(event.settle_winning_outcome_id, Some(12704));
    assert_eq!(event.child_settle_ids(), vec![12703, 12704, 12705, 12702]);
    assert_eq!(
        event.child_settles[1].settle_fraction.as_deref(),
        Some("1.0")
    );
    assert_eq!(event.child_settles[0].details, Some(json!("Forest")));
    assert_eq!(event.raw, raw);
}

/// Frames recorded live on mainnet (all venues) through a top-of-hour rollover.
#[test]
fn recorded_mainnet_frames_parse() {
    let frames: Vec<Value> =
        serde_json::from_str(&fixture("hip4_market_events_2026-11-19.json")).unwrap();
    assert_ne!(frames.len(), 0, "fixture holds no frames");
    for frame in frames {
        let ServerMessage::Hip4MarketEvents(frame) = serde_json::from_value(frame).unwrap() else {
            panic!("not a hip4MarketEvents frame");
        };
        assert!(frame.seq.is_some() && frame.cursor.is_some());
        for raw in frame.events {
            let event = Hip4MarketEvent::from_value(raw).unwrap();
            assert!(event.entity_id().is_some(), "{:?}", event.raw);
            assert!(event.venue.is_some(), "{:?}", event.raw);
        }
    }
}

#[test]
fn an_unknown_entity_parses_as_other_and_has_no_id() {
    let event = Hip4MarketEvent::from_value(json!({
        "entity": "template", "action": "registerTemplate",
        "time": 1, "blockNumber": 2, "txIndex": 0
    }))
    .unwrap();
    assert_eq!(event.entity, Hip4Entity::Other);
    assert_eq!(event.entity_id(), None);
    assert!(!event.is_venue("out"));
}

#[test]
fn entity_wire_form_is_pinned() {
    for (wire, entity) in [
        ("outcome", Hip4Entity::Outcome),
        ("question", Hip4Entity::Question),
    ] {
        assert_eq!(
            serde_json::from_value::<Hip4Entity>(json!(wire)).unwrap(),
            entity
        );
        assert_eq!(entity.as_str(), wire);
    }
}

#[test]
fn register_without_settle_fields_still_parses() {
    let event = Hip4MarketEvent::from_value(json!({
        "entity": "question", "action": "register",
        "time": 1, "blockNumber": 2, "txIndex": 0, "questionId": 483,
        "namedOutcomes": [{"namedIndex": 0, "outcomeId": 14198, "name": "A"}]
    }))
    .unwrap();
    assert_eq!(event.child_settles, Vec::new());
    assert_eq!(event.settle_winning_outcome_id, None);
    assert_eq!(event.named_outcomes[0].outcome_id, 14198);
}
