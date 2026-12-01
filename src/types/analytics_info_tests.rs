use super::*;
use serde_json::json;

#[test]
fn parses_venue_overview_and_ignores_extra_fields() {
    let value = json!({"venues": [{
        "venueName": "out",
        "deployer": "0x0c46eb73fae2816f219fcf11f50d6d3c59b5819e",
        "activatedAt": 1787992549143_i64,
        "deactivatedAt": null,
        "isActive": true,
        "subDeployers": [{"user": "0xabc", "variants": ["settleOutcome"]}]
    }, {
        "venueName": "old",
        "deployer": "0xdead",
        "activatedAt": null,
        "deactivatedAt": 1,
        "isActive": false,
        "subDeployers": []
    }]});
    let venues = parse_outcome_venues_overview(&value);
    assert_eq!(venues.len(), 2);
    assert_eq!(venues[0].venue_name, "out");
    assert_eq!(
        venues[0].deployer,
        "0x0c46eb73fae2816f219fcf11f50d6d3c59b5819e"
    );
    assert!(venues[0].is_active);
    assert_eq!(venues[0].activated_at, Some(1787992549143));
    assert!(!venues[1].is_active);
    assert_eq!(venues[1].activated_at, None);
}

#[test]
fn venue_overview_payload() {
    assert_eq!(
        outcome_venues_overview_payload(),
        json!({"type": "outcomeVenuesOverview", "limit": 100})
    );
}

fn side_stats(volume: &str, first: i64, last: i64, extra: bool) -> Value {
    let mut stats = json!({
        "trades": 3,
        "uniqueTraders": 2,
        "volumeNotional": volume,
        "firstTrade": first,
        "lastTrade": last,
        "lastPrice": "0.5",
    });
    if extra {
        stats["settlementClosedPnl"] = json!("1.25");
    }
    stats
}

#[test]
fn parses_registered_outcome_string_volume_and_zero_timestamps() {
    let value = json!({"outcomes": [{
        "outcomeId": 1718,
        "name": "Traded",
        "description": "desc",
        "deployerVenue": "out",
        "deployerAddress": "0xabc",
        "deployerFeeScale": "10",
        "yesAssetId": "#17180",
        "noAssetId": "#17181",
        "yesStats": side_stats("166.81", 1788000000000, 1788000005000, false),
        "noStats": side_stats("10.19", 0, 0, false),
        "kind": "canonical",
    }, {
        "outcomeId": 1726,
        "name": "Idle",
        "description": "",
        "deployerVenue": null,
        "deployerAddress": null,
        "yesAssetId": "#17260",
        "noAssetId": "#17261",
        "yesStats": {
            "trades": 0,
            "uniqueTraders": 0,
            "volumeNotional": "0",
            "firstTrade": 0,
            "lastTrade": 0
        },
        "noStats": {
            "trades": 0,
            "uniqueTraders": 0,
            "volumeNotional": "0",
            "firstTrade": 0,
            "lastTrade": 0
        },
    }], "questions": []});
    let rows = parse_hydromancer_outcomes(&value);
    assert_eq!(rows.len(), 2);
    let traded = &rows[0];
    assert_eq!(traded.outcome_id, 1718);
    assert_eq!(traded.deployer_venue.as_deref(), Some("out"));
    assert_eq!(traded.yes_stats.trades, 3);
    assert!((traded.yes_stats.volume_notional - 166.81).abs() < 1e-9);
    assert_eq!(traded.yes_stats.first_trade_ms, Some(1788000000000));
    assert_eq!(traded.no_stats.first_trade_ms, None);
    assert_eq!(traded.no_stats.last_trade_ms, None);
    assert!(!traded.settled);
    assert!((outcome_volume_notional(traded) - 177.0).abs() < 1e-9);
    let idle = &rows[1];
    assert_eq!(idle.deployer_venue, None);
    assert_eq!(idle.yes_stats, OutcomeSideStats::default());
    assert!(!idle.settled);
}

#[test]
fn parses_settled_outcome_stats_and_marks_settled() {
    let value = json!({"outcomes": [{
        "outcomeId": 9,
        "name": "Settled",
        "description": "done",
        "yesAssetId": "#90",
        "noAssetId": "#91",
        "settleFraction": "1",
        "settleDetails": "73336",
        "yesStats": side_stats("50.5", 10, 20, true),
        "noStats": side_stats("1.5", 11, 21, true),
    }], "questions": []});
    let rows = parse_hydromancer_outcomes(&value);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].settled);
    assert!((outcome_volume_notional(&rows[0]) - 52.0).abs() < 1e-9);
    assert_eq!(rows[0].yes_stats.last_trade_ms, Some(20));
}

#[test]
fn parses_settled_by_id_batch() {
    let value = json!({"outcomes": [
        {
            "outcomeId": 2,
            "name": "B",
            "yesAssetId": "#20",
            "noAssetId": "#21",
            "settleFraction": "0",
            "yesStats": {"trades": 1, "uniqueTraders": 1, "volumeNotional": "2", "firstTrade": 1, "lastTrade": 1},
            "noStats": {"trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "firstTrade": 0, "lastTrade": 0}
        },
        {
            "outcomeId": 1,
            "name": "A",
            "yesAssetId": "#10",
            "noAssetId": "#11",
            "settleFraction": "1",
            "yesStats": {"trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "firstTrade": 0, "lastTrade": 0},
            "noStats": {"trades": 4, "uniqueTraders": 2, "volumeNotional": "8.25", "firstTrade": 5, "lastTrade": 6}
        }
    ], "questions": []});
    let rows = parse_hydromancer_outcomes(&value);
    assert_eq!(
        rows.iter().map(|r| r.outcome_id).collect::<Vec<_>>(),
        vec![2, 1]
    );
    assert!(rows.iter().all(|r| r.settled));
    assert_eq!(rows[1].no_stats.unique_traders, 2);
    assert!((rows[1].no_stats.volume_notional - 8.25).abs() < 1e-12);
    assert_eq!(
        outcomes_by_id_payload("settledOutcomesById", &[2, 1]),
        json!({"type": "settledOutcomesById", "outcome_ids": [2, 1]})
    );
}

#[test]
fn list_payload_omits_venue_unless_set() {
    assert_eq!(
        outcomes_list_payload("registeredOutcomes", None, 100),
        json!({"type": "registeredOutcomes", "limit": 100, "kind": "all"})
    );
    assert_eq!(
        outcomes_list_payload("settledOutcomes", Some("out"), 100),
        json!({"type": "settledOutcomes", "limit": 100, "kind": "all", "venue": "out"})
    );
}

#[test]
fn candle_parses_quote_volume_string_and_null() {
    let value = json!([
        {
            "s": "#28510",
            "i": "1d",
            "t": 1700000000000_i64,
            "T": 1700086399999_i64,
            "o": "0.5",
            "h": "0.6",
            "l": "0.4",
            "c": "0.55",
            "v": "10.5",
            "q": "5.25",
            "n": 12,
            "x": true
        },
        {
            "s": "#28510",
            "i": "1d",
            "t": 1700086400000_i64,
            "T": 1700172799999_i64,
            "o": "0.55",
            "h": "0.7",
            "l": "0.5",
            "c": "0.6",
            "v": "3",
            "q": null,
            "n": 2,
            "x": false
        }
    ]);
    let candles = parse_candles(&value);
    assert_eq!(candles.len(), 2);
    assert_eq!(candles[0].coin, "#28510");
    assert_eq!(candles[0].open_ms, 1700000000000);
    assert_eq!(candles[0].quote_volume, Some(5.25));
    assert_eq!(candles[0].base_volume, 10.5);
    assert_eq!(candles[0].trades, 12);
    assert!(candles[0].closed);
    assert_eq!(candles[1].quote_volume, None);
    assert_eq!(candles[1].base_volume, 3.0);
    assert!(!candles[1].closed);
    assert_eq!(
        candle_snapshot_payload("#28510", "1d", 1, 2),
        json!({
            "type": "candleSnapshot",
            "req": {
                "coin": "#28510",
                "interval": "1d",
                "startTime": 1,
                "endTime": 2
            }
        })
    );
}
