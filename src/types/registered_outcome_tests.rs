use super::*;
use serde_json::json;

/// Live `registeredOutcomes` side, api.hydromancer.xyz, 2026-10-19.
#[test]
fn side_stats_carry_the_24h_volume_and_open_interest() {
    let value = json!({"outcomes": [{
        "outcomeId": 3600,
        "yesAssetId": "#36000",
        "noAssetId": "#36001",
        "yesStats": {"coin": "#36000", "trades": 9, "volumeNotional": "1000",
            "volumeNotional24h": "231837.19", "volumeContracts24h": "267798.00",
            "openInterestContracts": "61411.00", "lastPrice": "0.8719"},
        "noStats": {"coin": "#36001", "volumeNotional24h": "35960.81",
            "volumeContracts24h": "267798.00", "openInterestContracts": "32860.00"}
    }]});
    let row = &parse_hydromancer_outcomes(&value)[0];
    assert_eq!(row.yes_stats.volume_notional_24h, 231837.19);
    assert_eq!(row.yes_stats.volume_contracts_24h, 267798.0);
    assert_eq!(row.yes_stats.open_interest_contracts, 61411.0);
    assert_eq!(row.no_stats.volume_notional_24h, 35960.81);
    assert_eq!(row.no_stats.open_interest_contracts, 32860.0);
}

#[test]
fn sums_both_sides_and_keeps_yes_last_price() {
    let value = json!({"outcomes": [
        {"outcomeId": 1718, "deployerVenue": null,
         "yesStats": {"coin": "#17180", "trades": 3, "uniqueTraders": 2, "volumeNotional": "91.52073", "lastPrice": "0.48993", "lastTrade": 1788000000000i64},
         "noStats": {"coin": "#17181", "trades": 4, "uniqueTraders": 1, "volumeNotional": "119.14778", "lastPrice": "0.51", "lastTrade": 1788000005000i64}},
        {"outcomeId": 1726, "deployerVenue": "out",
         "yesStats": {"coin": "#17260", "trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "lastPrice": "0", "lastTrade": 0},
         "noStats": {"coin": "#17261", "trades": 0, "uniqueTraders": 0, "volumeNotional": "0", "lastPrice": "0", "lastTrade": 0}}
    ], "questions": []});
    let stats = parse_registered_outcome_stats(&value);
    let traded = stats[&1718];
    assert_eq!(traded.trades, 7);
    assert_eq!(traded.unique_traders, 3);
    assert!((traded.volume_notional - 210.66851).abs() < 1e-9);
    assert_eq!(traded.yes_last_price, Some(0.48993));
    assert_eq!(traded.last_trade_ms, Some(1788000005000));
    assert_eq!(stats[&1726], OutcomeTradeStats::default());
}

#[test]
fn tolerates_a_missing_outcomes_list() {
    assert!(parse_registered_outcome_stats(&json!({"error": "x"})).is_empty());
}

/// Live `registeredOutcomesById` row (outcome 7186), api.hydromancer.xyz,
/// 2026-10-21; stats trimmed.
#[test]
fn by_id_rows_carry_the_template_and_registration_position() {
    let value = json!({"outcomes": [{
        "outcomeId": 7186,
        "registeredAt": {"time": 1790814795921i64, "blockNumber": 1167199569u64, "txIndex": 0},
        "kind": "price",
        "name": "template:priceTouch",
        "description": "perp:HYPE|priceDescription:HYPE-USDC perp mark|seconds:3|target:75|time:20261101-0000",
        "templateId": "priceTouch",
        "deployerVenue": "out",
        "deployerAddress": "0xf1923927d7d2847191fb7ef8b1a16028aa5ae754",
        "yesAssetId": "#71860",
        "noAssetId": "#71861"
    }], "questions": [], "hasMore": false});
    let row = &parse_hydromancer_outcomes(&value)[0];
    assert_eq!(row.template_id.as_deref(), Some("priceTouch"));
    assert_eq!(
        row.registered_at,
        Some(ChainPosition {
            time_ms: 1790814795921,
            block_number: 1167199569,
            tx_index: Some(0),
        })
    );
    assert!(!row.settled);
    assert_eq!(row.settled_at, None);
}

/// Live `settledOutcomesById{question_ids:[580]}`, mainnet 2026-11-13,
/// trimmed: the question row has only `time`; members carry both positions.
#[test]
fn first_named_member_carries_the_question_positions() {
    let at =
        |time: i64, block: u64, tx: u64| json!({"time": time, "blockNumber": block, "txIndex": tx});
    let member = |id: u64| {
        json!({"outcomeId": id, "settleFraction": "0",
        "registeredAt": at(1793606407413, 1206163301, 0),
        "settledAt": at(1793911407112, 1210464263, 1)})
    };
    let value = json!({
        "outcomes": [member(23298), member(23297), member(23296), member(23295)],
        "questions": [{"questionId": 580, "fallbackOutcome": 23295,
            "namedOutcomes": [23296, 23297, 23298], "time": 1793911407112i64}]
    });
    let row = first_named_member(&value, 580).unwrap();
    assert_eq!(row.outcome_id, 23296);
    assert_eq!(row.settled_at.unwrap().tx_index, Some(1));
    assert_eq!(row.registered_at.unwrap().block_number, 1206163301);
    assert!(first_named_member(&value, 581).is_none());
}

/// Shaped like the live `settledOutcomesById` row for outcome 34249
/// (2026-11-13). Live `txIndex` is 0; 2 here pins a non-zero index.
#[test]
fn settled_rows_carry_the_settle_position() {
    let value = json!({"outcomes": [{
        "outcomeId": 34249,
        "settleFraction": "1",
        "registeredAt": {"time": 1794547803540i64, "blockNumber": 1219403536u64, "txIndex": 0},
        "settledAt": {"time": 1794548702004i64, "blockNumber": 1219416106u64, "txIndex": 2}
    }]});
    let row = &parse_hydromancer_outcomes(&value)[0];
    assert!(row.settled);
    assert_eq!(
        row.settled_at,
        Some(ChainPosition {
            time_ms: 1794548702004,
            block_number: 1219416106,
            tx_index: Some(2),
        })
    );
}

#[test]
fn a_row_without_a_complete_registration_has_none() {
    let value = json!({"outcomes": [
        {"outcomeId": 1},
        {"outcomeId": 2, "registeredAt": {"time": 1790814795921i64}}
    ]});
    let rows = parse_hydromancer_outcomes(&value);
    assert_eq!(rows[0].registered_at, None);
    assert_eq!(rows[1].registered_at, None);
}
