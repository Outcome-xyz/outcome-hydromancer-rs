use serde_json::json;

use super::*;

fn page(value: Value) -> OutcomesPage {
    serde_json::from_value(value).unwrap()
}

/// Recorded `registeredOutcomes{venue:out}` pages and `outcomeVenuesOverview`,
/// mainnet 2026-11-13.
#[test]
fn recorded_mainnet_pages_parse() {
    for body in [
        include_str!(
            "../../tests/fixtures/outcome_meta_2026-11-13/registered_outcomes_out_page0.json"
        ),
        include_str!(
            "../../tests/fixtures/outcome_meta_2026-11-13/registered_outcomes_out_page1.json"
        ),
    ] {
        let page: OutcomesPage = serde_json::from_str(body).unwrap();
        assert_ne!(page.outcomes.len(), 0);
        assert!(page.outcomes.iter().all(|o| o.registered_at.is_some()));
        assert!(page.questions.iter().all(|q| !q.named_outcomes.is_empty()));
    }
    let overview: VenuesOverview = serde_json::from_str(include_str!(
        "../../tests/fixtures/outcome_meta_2026-11-13/outcome_venues_overview.json"
    ))
    .unwrap();
    let out = overview.venues.iter().find(|v| v.name == "out").unwrap();
    assert!(out.is_active);
    assert_ne!(out.sub_deployers.len(), 0);
}

/// Live `registeredOutcomes` side, api.hydromancer.xyz, 2026-10-19.
#[test]
fn side_stats_keep_decimal_text_and_tolerate_missing_counts() {
    let row = &page(json!({"outcomes": [{
        "outcomeId": 3600,
        "yesAssetId": "#36000",
        "noAssetId": "#36001",
        "yesStats": {"coin": "#36000", "trades": 9, "volumeNotional": "1000",
            "volumeNotional24h": "231837.19", "volumeContracts24h": "267798.00",
            "openInterestContracts": "61411.00", "lastPrice": "0.8719"},
        "noStats": {"coin": "#36001", "volumeNotional24h": "35960.81",
            "volumeContracts24h": "267798.00", "openInterestContracts": "32860.00"}
    }]}))
    .outcomes[0];
    let yes = row.yes_stats.as_ref().unwrap();
    assert_eq!(yes.trades, Some(9));
    assert_eq!(yes.volume_notional_24h.as_deref(), Some("231837.19"));
    assert_eq!(yes.volume_contracts_24h.as_deref(), Some("267798.00"));
    assert_eq!(yes.open_interest_contracts.as_deref(), Some("61411.00"));
    assert_eq!(yes.last_price.as_deref(), Some("0.8719"));
    let no = row.no_stats.as_ref().unwrap();
    assert_eq!(no.trades, None);
    assert_eq!(no.volume_notional_24h.as_deref(), Some("35960.81"));
}

#[test]
fn zero_trade_times_mean_never_traded() {
    let row = &page(json!({"outcomes": [{
        "outcomeId": 1726, "deployerVenue": null,
        "yesStats": {"trades": 0, "volumeNotional": "0", "firstTrade": 0, "lastTrade": 0},
        "noStats": {"trades": 3, "volumeNotional": 10.19, "firstTrade": 1788000000000_i64,
            "lastTrade": 1788000005000_i64, "settlementClosedPnl": "1.25"}
    }]}))
    .outcomes[0];
    assert_eq!(row.deployer_venue, None);
    let yes = row.yes_stats.as_ref().unwrap();
    assert_eq!((yes.first_trade_ms, yes.last_trade_ms), (None, None));
    let no = row.no_stats.as_ref().unwrap();
    assert_eq!(no.volume_notional.as_deref(), Some("10.19"));
    assert_eq!(no.last_trade_ms, Some(1788000005000));
    assert_eq!(no.extra.get("settlementClosedPnl"), Some(&json!("1.25")));
}

/// Live `registeredOutcomesById` row (outcome 7186), api.hydromancer.xyz,
/// 2026-10-21; stats trimmed.
#[test]
fn by_id_rows_carry_the_template_and_registration_position() {
    let row = &page(json!({"outcomes": [{
        "outcomeId": 7186,
        "registeredAt": {"time": 1790814795921_i64, "blockNumber": 1167199569_u64, "txIndex": 0},
        "kind": "price",
        "name": "template:priceTouch",
        "description": "perp:HYPE|priceDescription:HYPE-USDC perp mark|seconds:3|target:75|time:20261101-0000",
        "templateId": "priceTouch",
        "deployerVenue": "out",
        "deployerAddress": "0xf1923927d7d2847191fb7ef8b1a16028aa5ae754",
        "yesAssetId": "#71860",
        "noAssetId": "#71861",
        "sideSpecs": [{"name": "Yes"}, {"name": "No"}]
    }], "questions": [], "hasMore": false}))
    .outcomes[0];
    assert_eq!(row.template_id.as_deref(), Some("priceTouch"));
    assert_eq!(
        row.registered_at,
        Some(ChainPosition {
            time_ms: 1790814795921,
            block_number: Some(1167199569),
            tx_index: Some(0),
        })
    );
    assert!(!row.is_settled());
    assert_eq!(row.settled_at, None);
    assert_eq!(
        row.extra["sideSpecs"],
        json!([{"name": "Yes"}, {"name": "No"}])
    );
}

/// Shaped like the live `settledOutcomesById` row for outcome 34249
/// (2026-11-13). Live `txIndex` is 0; 2 here pins a non-zero index.
#[test]
fn settled_rows_carry_the_fraction_and_settle_position() {
    let row = &page(json!({"outcomes": [{
        "outcomeId": 34249,
        "settleFraction": "1",
        "settleDetails": "73336",
        "registeredAt": {"time": 1794547803540_i64, "blockNumber": 1219403536_u64, "txIndex": 0},
        "settledAt": {"time": 1794548702004_i64, "blockNumber": 1219416106_u64, "txIndex": 2}
    }]}))
    .outcomes[0];
    assert!(row.is_settled());
    assert_eq!(row.settle_fraction.as_deref(), Some("1"));
    assert_eq!(row.settle_details, Some(json!("73336")));
    assert_eq!(row.settled_at.unwrap().tx_index, Some(2));
}

#[test]
fn a_registration_without_a_block_keeps_its_time() {
    let rows = page(json!({"outcomes": [
        {"outcomeId": 1},
        {"outcomeId": 2, "registeredAt": {"time": 1790814795921_i64}}
    ]}))
    .outcomes;
    assert_eq!(rows[0].registered_at, None);
    let at = rows[1].registered_at.unwrap();
    assert_eq!((at.time_ms, at.block_number), (1790814795921, None));
}

#[test]
fn a_row_without_an_id_fails_the_page() {
    assert!(serde_json::from_value::<OutcomesPage>(json!({"outcomes": [{"name": "x"}]})).is_err());
    assert!(serde_json::from_value::<OutcomesPage>(json!({"error": "x"})).is_err());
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
    let mut held = Outcomes::default();
    held.extend(page(json!({
        "outcomes": [member(23298), member(23297), member(23296), member(23295)],
        "questions": [{"questionId": 580, "fallbackOutcome": 23295,
            "namedOutcomes": [23296, {"outcomeId": 23297}, 23298], "time": 1793911407112_i64}]
    })));
    let question = &held.questions[0];
    assert_eq!(question.named_outcomes, vec![23296, 23297, 23298]);
    assert_eq!(question.time_ms, Some(1793911407112));
    let row = held.first_named_member(580).unwrap();
    assert_eq!(row.outcome_id, 23296);
    assert_eq!(row.registered_at.unwrap().block_number, Some(1206163301));
    assert!(held.first_named_member(581).is_none());
}

#[test]
fn extending_keeps_each_row_once_in_first_seen_order() {
    let outcomes =
        |ids: &[u64]| -> Vec<Value> { ids.iter().map(|id| json!({"outcomeId": id})).collect() };
    let question = |id: u64| json!({"questionId": id});
    let mut held = Outcomes::default();
    held.extend(page(
        json!({"outcomes": outcomes(&[12702, 12703]), "questions": [question(450)]}),
    ));
    held.extend(page(
        json!({"outcomes": outcomes(&[12703, 1]), "questions": [question(450), question(7)]}),
    ));
    let ids: Vec<u64> = held.outcomes.iter().map(|o| o.outcome_id).collect();
    assert_eq!(ids, vec![12702, 12703, 1]);
    let ids: Vec<u64> = held.questions.iter().map(|q| q.question_id).collect();
    assert_eq!(ids, vec![450, 7]);
}

#[test]
fn venues_keep_inactive_entries_and_unknown_fields() {
    let overview: VenuesOverview = serde_json::from_value(json!({"venues": [{
        "venueName": "out", "deployer": "0x0c46", "activatedAt": 1787992549143_i64,
        "deactivatedAt": null, "isActive": true,
        "subDeployers": [{"user": "0xabc", "variants": ["settleOutcome"]}]
    }, {
        "venueName": "old", "deployer": "0xdead", "activatedAt": null, "deactivatedAt": 1,
        "isActive": false, "subDeployers": [], "newField": 1
    }]}))
    .unwrap();
    let [out, old] = &overview.venues[..] else {
        panic!("two venues")
    };
    assert_eq!(out.activated_at, Some(1787992549143));
    assert_eq!(out.sub_deployers[0].variants, vec!["settleOutcome"]);
    assert!(!old.is_active);
    assert_eq!(old.deactivated_at, Some(1));
    assert_eq!(old.extra.get("newField"), Some(&json!(1)));
}
