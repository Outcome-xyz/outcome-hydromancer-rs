//! Decode saved L4 application payloads without an async runtime.

use outcome_hydromancer_rs::ws::{L4Change, L4Channel, L4Decoder, L4Event, L4Gap};
use serde_json::{Value, json};

use super::frames::{REAL_L4, book, price, recorded_excerpt, scope};

#[test]
fn recorded_connection_preserves_sequence_and_stops_at_missing_frames() {
    let mut decoder = L4Decoder::new(&scope(), None).unwrap();
    let mut frames = REAL_L4.lines().map(str::as_bytes);
    assert_eq!(
        decoder.decode(frames.next().unwrap()),
        Ok(L4Event::Connected)
    );
    assert_eq!(
        decoder.decode(frames.next().unwrap()),
        Ok(L4Event::Acknowledged(Some(L4Channel::BookUpdates)))
    );
    let L4Event::BookUpdates(block) = decoder.decode(frames.next().unwrap()).unwrap() else {
        panic!("expected recorded L4 block")
    };
    assert_eq!(block.seq, 1);
    assert_eq!(block.height, 1235579701);
    assert_eq!(block.timestamp_ms, 1795704813099);
    assert_eq!(block.cursor, "1235579701:1795704813099");
    // The next recorded excerpt skips sequences 2 through 4.
    assert_eq!(
        decoder.decode(frames.next().unwrap()),
        Err(L4Gap::Sequence {
            channel: L4Channel::BookUpdates,
            expected: 2,
            received: 5,
        })
    );
    assert_eq!(
        decoder.decode(book().as_bytes()),
        Err(L4Gap::BootstrapRequired)
    );
    let mut fresh = L4Decoder::new(&scope(), None).unwrap();
    assert_eq!(
        fresh.decode(book().as_bytes()),
        Ok(L4Event::BookUpdates(block))
    );
}

#[test]
fn recorded_diffs_keep_wire_order_order_ids_and_decimal_text() {
    let excerpt = recorded_excerpt();
    let mut decoder = L4Decoder::new(&scope(), None).unwrap();
    for (index, bytes) in excerpt.iter().enumerate() {
        let event = decoder.decode(bytes).unwrap();
        if index < 3 {
            continue;
        }
        let L4Event::BookUpdates(update) = event else {
            panic!("expected recorded diffs")
        };
        let observed: Value = serde_json::from_slice(bytes).unwrap();
        let diffs = observed["data"]["diffs"].as_array().unwrap();
        assert_eq!(update.diffs.len(), diffs.len());
        for (parsed, raw) in update.diffs.iter().zip(diffs) {
            assert_eq!(parsed.oid, raw["oid"].as_u64().unwrap());
            assert_eq!(parsed.coin, raw["coin"].as_str().unwrap());
            match &parsed.change {
                L4Change::New { px, sz, .. } => {
                    assert_eq!(raw["type"], "new");
                    assert_eq!(*px, raw["px"].as_str().unwrap());
                    assert_eq!(*sz, raw["sz"].as_str().unwrap());
                }
                L4Change::Update { sz } => {
                    assert_eq!(raw["type"], "update");
                    assert_eq!(*sz, raw["sz"].as_str().unwrap());
                }
                L4Change::Remove => assert_eq!(raw["type"], "remove"),
                _ => panic!("unexpected diff variant"),
            }
        }
    }
}

#[test]
fn channel_sequences_are_independent_and_repeats_are_terminal() {
    for channel in [L4Channel::BookUpdates, L4Channel::PerpPrices] {
        let mut decoder = L4Decoder::new(&scope(), Some(&["BTC"])).unwrap();
        let mut second: Value = serde_json::from_str(book()).unwrap();
        second["seq"] = json!(2);
        let second = serde_json::to_vec(&second).unwrap();
        let second_price = price(2);
        for (bytes, expected) in [
            (book().as_bytes(), L4Channel::BookUpdates),
            (price(1).as_bytes(), L4Channel::PerpPrices),
            (second.as_slice(), L4Channel::BookUpdates),
            (second_price.as_bytes(), L4Channel::PerpPrices),
        ] {
            assert_eq!(decoder.decode(bytes).unwrap().channel(), Some(expected));
        }
        let repeated = match channel {
            L4Channel::BookUpdates => second.as_slice(),
            L4Channel::PerpPrices => second_price.as_bytes(),
        };
        assert_eq!(
            decoder.decode(repeated),
            Err(L4Gap::Sequence {
                channel,
                expected: 3,
                received: 2,
            })
        );
        assert_eq!(decoder.decode(repeated), Err(L4Gap::BootstrapRequired));
    }

    let mut decoder = L4Decoder::new(&scope(), Some(&["BTC"])).unwrap();
    assert_eq!(
        decoder.decode(price(3).as_bytes()),
        Err(L4Gap::Sequence {
            channel: L4Channel::PerpPrices,
            expected: 1,
            received: 3,
        })
    );
}

#[test]
fn rejects_malformed_payloads_missing_fields_and_wrong_scope() {
    let mut foreign: Value = serde_json::from_str(book()).unwrap();
    foreign["coins"] = json!(["#1", "#2"]);
    let mut wrong_price: Value = serde_json::from_str(&price(1)).unwrap();
    wrong_price["data"]["prices"][0]["coin"] = json!("ETH");
    let mut no_sequence: Value = serde_json::from_str(book()).unwrap();
    no_sequence.as_object_mut().unwrap().remove("seq");

    for raw in [
        vec![0xff, 0x00],
        serde_json::to_vec(&foreign).unwrap(),
        serde_json::to_vec(&wrong_price).unwrap(),
        serde_json::to_vec(&no_sequence).unwrap(),
    ] {
        let mut decoder = L4Decoder::new(&scope(), Some(&["BTC"])).unwrap();
        assert_eq!(decoder.decode(&raw), Err(L4Gap::InvalidMessage));
        assert_eq!(
            decoder.decode(book().as_bytes()),
            Err(L4Gap::BootstrapRequired)
        );
    }

    let mut books_only = L4Decoder::new(&scope(), None).unwrap();
    assert_eq!(
        books_only.decode(price(1).as_bytes()),
        Err(L4Gap::InvalidMessage)
    );
}

#[test]
fn recovery_and_disconnect_controls_end_the_decoder() {
    for (payload, gap) in [
        (
            r#"{"type":"replay","channel":"l4BookUpdates","hasGap":false,"data":[]}"#,
            L4Gap::UnverifiedReplay,
        ),
        (
            r#"{"type":"replay","hasGap":true}"#,
            L4Gap::RecoveryUnavailable,
        ),
        (
            r#"{"type":"l4BookRecoveryUnavailable"}"#,
            L4Gap::RecoveryUnavailable,
        ),
        (r#"{"type":"reconnected"}"#, L4Gap::UnverifiedReplay),
        (r#"{"type":"disconnecting"}"#, L4Gap::Disconnected),
    ] {
        let mut decoder = L4Decoder::new(&scope(), None).unwrap();
        assert_eq!(
            decoder.decode(br#"{"type":"ping"}"#),
            Ok(L4Event::Heartbeat)
        );
        assert_eq!(decoder.decode(payload.as_bytes()), Err(gap));
        assert_eq!(
            decoder.decode(book().as_bytes()),
            Err(L4Gap::BootstrapRequired)
        );
    }
}

#[test]
fn validates_initial_scope_and_enforces_message_limit() {
    assert!(L4Decoder::new(&scope(), Some(&[])).is_err());
    assert!(L4Decoder::new(&scope(), Some(&["BTC", "BTC"])).is_err());
    assert!(L4Decoder::with_message_limit(&scope(), None, 0).is_err());
    let mut decoder = L4Decoder::with_message_limit(&scope(), None, book().len() - 1).unwrap();
    assert_eq!(
        decoder.decode(book().as_bytes()),
        Err(L4Gap::MessageTooLarge)
    );
    assert_eq!(
        decoder.decode(br#"{"type":"pong"}"#),
        Err(L4Gap::BootstrapRequired)
    );
}
