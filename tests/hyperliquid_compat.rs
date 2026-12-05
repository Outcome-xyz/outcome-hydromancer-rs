//! The `hyperliquid-compat` renderers against the reader Hyperliquid clients
//! use: `outcome-hip4` must decode what is rendered from Hydromancer rows as
//! it decodes Hyperliquid's own responses. Captures from mainnet, 2026-11-13,
//! seconds apart.
#![cfg(feature = "hyperliquid-compat")]

mod common;

use std::collections::BTreeSet;

use outcome_hip4::read::SettledOutcome;
use outcome_hip4::{DeployerEntry, Outcome, OutcomeMeta, Question};
use outcome_hydromancer_rs::compat::{render_outcome_meta, render_settled_outcome};
use serde_json::{Value, json};

use common::fixtures::fixture_json;

const VENUE: &str = "out";

fn capture(name: &str) -> Value {
    fixture_json(&format!("outcome_meta_2026-11-13/{name}"))
}

fn sorted<T, K: Ord>(mut items: Vec<T>, key: impl Fn(&T) -> K) -> Vec<T> {
    items.sort_by_key(key);
    items
}

#[test]
fn hip4_reads_the_rendered_meta_as_it_reads_hyperliquids() {
    let pages = [
        capture("registered_outcomes_out_page0.json"),
        capture("registered_outcomes_out_page1.json"),
    ];
    let rendered: OutcomeMeta = serde_json::from_value(render_outcome_meta(
        VENUE,
        &pages,
        &capture("outcome_venues_overview.json"),
    ))
    .expect("outcome-hip4 decodes the rendered outcomeMeta");
    let hyperliquid: OutcomeMeta = serde_json::from_value(capture("hl_outcome_meta.json"))
        .expect("outcome-hip4 decodes Hyperliquid's outcomeMeta");

    let outcomes: Vec<Outcome> = hyperliquid
        .outcomes
        .iter()
        .filter(|outcome| outcome.venue.as_deref() == Some(VENUE))
        .cloned()
        .collect();
    assert_eq!(
        sorted(rendered.outcomes, |o| o.outcome),
        sorted(outcomes.clone(), |o| o.outcome)
    );

    // Hyperliquid questions carry no venue: the venue's are those whose
    // fallback outcome is on it.
    let ids: BTreeSet<u64> = outcomes.iter().map(|outcome| outcome.outcome).collect();
    let questions: Vec<Question> = hyperliquid
        .questions
        .iter()
        .filter(|question| {
            question
                .fallback_outcome
                .is_some_and(|id| ids.contains(&id))
        })
        .cloned()
        .collect();
    assert_ne!(questions.len(), 0, "the capture holds venue questions");
    assert_eq!(
        sorted(rendered.questions, |q| q.question),
        sorted(questions, |q| q.question)
    );

    let deployers: Vec<DeployerEntry> = hyperliquid
        .deployers
        .unwrap_or_default()
        .into_iter()
        .filter(|entry| entry.venue == VENUE)
        .collect();
    assert_eq!(rendered.deployers, Some(deployers));
}

/// Outcome 34249 from `settledOutcomesById` and Hyperliquid's `settledOutcome`.
#[test]
fn hip4_reads_the_rendered_settled_outcome_as_it_reads_hyperliquids() {
    let body = json!({"outcomes": [{
        "outcomeId": 34249, "kind": "canonical", "name": "template:binaryPrice",
        "description": "perp:ETH|priceDescription:ETH-USDC perp mark|seconds:60|threshold:1920.1|time:20261113-0545",
        "sideSpecs": [{"name": "template:Yes"}, {"name": "template:No"}],
        "quoteToken": "0", "deployerVenue": "out", "deployerFeeScale": "1",
        "settleFraction": "1", "settleDetails": null
    }], "questions": [], "hasMore": false});
    let hyperliquid: SettledOutcome = serde_json::from_value(json!({
        "spec": {"outcome": 34249, "name": "template:binaryPrice",
            "description": "perp:ETH|priceDescription:ETH-USDC perp mark|seconds:60|threshold:1920.1|time:20261113-0545",
            "sideSpecs": [{"name": "template:Yes"}, {"name": "template:No"}],
            "quoteToken": "USDC", "venue": "out", "deployerFeeScale": "1.0"},
        "settleFraction": "1.0", "details": "template"
    }))
    .expect("outcome-hip4 decodes Hyperliquid's settledOutcome");

    let rendered: SettledOutcome = serde_json::from_value(render_settled_outcome(34249, &body))
        .expect("outcome-hip4 decodes the rendered settledOutcome");
    assert_eq!(rendered.spec, hyperliquid.spec);
    assert_eq!(rendered.settle_fraction, hyperliquid.settle_fraction);
    // Hydromancer has no text where Hyperliquid writes the template marker.
    assert_eq!(rendered.details, "");
}
