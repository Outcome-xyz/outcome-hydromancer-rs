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

/// The renderers, field by field against the same captures.
mod rendering {
    use std::collections::BTreeMap;

    use outcome_hydromancer_rs::compat::*;

    use serde_json::{Value, json};

    use super::capture as fixture;

    fn by_id(items: &Value, key: &str) -> BTreeMap<u64, Value> {
        items
            .as_array()
            .unwrap()
            .iter()
            .map(|item| (item[key].as_u64().unwrap(), item.clone()))
            .collect()
    }

    /// Live captures, mainnet 2026-11-13: Hyperliquid `outcomeMeta` and
    /// Hydromancer `registeredOutcomes{venue:"out"}` (2 pages, stats trimmed)
    /// plus `outcomeVenuesOverview`, fetched seconds apart.
    #[test]
    fn rendered_meta_equals_hyperliquid_for_the_venue() {
        let pages = [
            fixture("registered_outcomes_out_page0.json"),
            fixture("registered_outcomes_out_page1.json"),
        ];
        let rendered = render_outcome_meta("out", &pages, &fixture("outcome_venues_overview.json"));
        let hl = fixture("hl_outcome_meta.json");

        let hl_outcomes: BTreeMap<u64, Value> = by_id(&hl["outcomes"], "outcome")
            .into_iter()
            .filter(|(_, outcome)| outcome["venue"] == "out")
            .collect();
        let ours = by_id(&rendered["outcomes"], "outcome");
        assert_eq!(ours.len(), 171);
        assert_eq!(ours, hl_outcomes);

        // Hyperliquid questions carry no venue: ours are those whose members
        // are all on the venue.
        let venue_ids: Vec<u64> = hl_outcomes.keys().copied().collect();
        let hl_questions: BTreeMap<u64, Value> = by_id(&hl["questions"], "question")
            .into_iter()
            .filter(|(_, q)| venue_ids.contains(&q["fallbackOutcome"].as_u64().unwrap()))
            .collect();
        let questions = by_id(&rendered["questions"], "question");
        assert_eq!(questions.len(), 21);
        assert_eq!(questions, hl_questions);

        let hl_deployers: Vec<&Value> = hl["deployers"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["venue"] == "out")
            .collect();
        assert_eq!(
            rendered["deployers"]
                .as_array()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            hl_deployers
        );
    }

    #[test]
    fn rows_of_another_venue_or_none_are_not_rendered() {
        let page = json!({
            "outcomes": [
                {"outcomeId": 1, "deployerVenue": "out", "name": "a", "description": "", "sideSpecs": [], "quoteToken": "0"},
                {"outcomeId": 2, "deployerVenue": "skew", "name": "b"},
                {"outcomeId": 3, "deployerVenue": null, "name": "c"}
            ],
            "questions": [
                {"questionId": 9, "deployerVenue": null, "namedOutcomes": [3]}
            ]
        });
        let rendered = render_outcome_meta("out", &[page], &json!({"venues": []}));
        let ids: Vec<u64> = rendered["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["outcome"].as_u64().unwrap())
            .collect();
        assert_eq!(ids, vec![1]);
        assert_eq!(rendered["questions"], json!([]));
        assert_eq!(rendered["deployers"], json!([]));
    }

    #[test]
    fn formats_follow_hyperliquid() {
        let page = json!({"outcomes": [
            {"outcomeId": 1, "deployerVenue": "out", "name": "n", "description": "d",
             "sideSpecs": "[{\"name\":\"Yes\"},{\"name\":\"No\"}]", "quoteToken": 0, "deployerFeeScale": "0"},
            {"outcomeId": 2, "deployerVenue": "out", "name": "n", "description": "d",
             "sideSpecs": [{"name": "Yes"}, {"name": "No"}], "quoteToken": "0", "deployerFeeScale": "0.01"}
        ], "questions": [
            {"questionId": 7, "deployerVenue": "out", "name": "q", "description": "d", "fallbackOutcome": 1,
             "namedOutcomes": [{"outcomeId": 2, "namedIndex": 0}], "settledNamedOutcomes": []}
        ]});
        let rendered = render_outcome_meta("out", &[page], &json!({}));
        assert_eq!(
            rendered["outcomes"][0],
            json!({"outcome": 1, "name": "n", "description": "d",
               "sideSpecs": [{"name": "Yes"}, {"name": "No"}], "quoteToken": "USDC", "venue": "out"})
        );
        assert_eq!(rendered["outcomes"][1]["deployerFeeScale"], "0.01");
        assert_eq!(rendered["questions"][0]["namedOutcomes"], json!([2]));
    }

    /// Live `settledOutcomesById{outcome_ids:[34249]}` row and Hyperliquid
    /// `settledOutcome{outcome:34249}`, mainnet 2026-11-13.
    #[test]
    fn settled_outcome_matches_hyperliquid() {
        let body = json!({"outcomes": [{
        "outcomeId": 34249, "kind": "canonical", "name": "template:binaryPrice",
        "description": "perp:ETH|priceDescription:ETH-USDC perp mark|seconds:60|threshold:1920.1|time:20261113-0545",
        "sideSpecs": [{"name": "template:Yes"}, {"name": "template:No"}],
        "quoteToken": "0", "deployerVenue": "out", "deployerFeeScale": "1",
        "settleFraction": "1", "settleDetails": null,
        "settledAt": {"time": 1794548702004i64, "blockNumber": 1219416106u64, "txIndex": 0}
    }], "questions": [], "hasMore": false});
        let hl = json!({"spec": {"outcome": 34249, "name": "template:binaryPrice",
        "description": "perp:ETH|priceDescription:ETH-USDC perp mark|seconds:60|threshold:1920.1|time:20261113-0545",
        "sideSpecs": [{"name": "template:Yes"}, {"name": "template:No"}],
        "quoteToken": "USDC", "venue": "out", "deployerFeeScale": "1.0"},
        "settleFraction": "1.0", "details": "template"});
        let rendered = render_settled_outcome(34249, &body);
        // Hydromancer has no text where Hyperliquid writes the template marker;
        // `details` is still sent, empty, because typed readers require it.
        let mut expected = hl;
        expected["details"] = json!("");
        assert_eq!(rendered, expected);
    }

    /// One malformed row must not cost the whole venue its body: typed
    /// readers (`Market.sideSpecs`, `quoteToken`, `Question.fallbackOutcome`)
    /// reject `null`.
    #[test]
    fn rows_hyperliquid_cannot_hold_are_left_out() {
        let good = json!({"outcomeId": 1, "deployerVenue": "out", "name": "n", "description": "d",
        "sideSpecs": [{"name": "Yes"}, {"name": "No"}], "quoteToken": "0"});
        let mut no_specs = good.clone();
        no_specs["outcomeId"] = json!(2);
        no_specs.as_object_mut().unwrap().remove("sideSpecs");
        let mut bad_specs = good.clone();
        bad_specs["outcomeId"] = json!(3);
        bad_specs["sideSpecs"] = json!("not json");
        let mut no_quote = good.clone();
        no_quote["outcomeId"] = json!(4);
        no_quote["quoteToken"] = Value::Null;
        let page = json!({
            "outcomes": [good, no_specs, bad_specs, no_quote],
            "questions": [
                {"questionId": 7, "deployerVenue": "out", "fallbackOutcome": 1, "namedOutcomes": [1]},
                {"questionId": 8, "deployerVenue": "out", "fallbackOutcome": null, "namedOutcomes": [1]}
            ]
        });
        let rendered = render_outcome_meta("out", std::slice::from_ref(&page), &json!({}));
        let ids: Vec<u64> = rendered["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["outcome"].as_u64().unwrap())
            .collect();
        assert_eq!(ids, vec![1]);
        assert_eq!(rendered["questions"].as_array().unwrap().len(), 1);
        assert_eq!(complete_outcome_meta("out", &[page], &json!({})), None);
    }

    /// A count must hold every row: complete only when none was left out.
    #[test]
    fn complete_meta_is_the_rendered_body_when_nothing_is_left_out() {
        let page = json!({"outcomes": [{"outcomeId": 1, "deployerVenue": "out", "name": "n",
        "description": "d", "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
        "quoteToken": "0"}], "questions": []});
        let overview = json!({});
        assert_eq!(
            complete_outcome_meta("out", std::slice::from_ref(&page), &overview),
            Some(render_outcome_meta("out", &[page], &overview))
        );
    }

    fn registered(id: u64, time: i64) -> Value {
        json!({"outcomeId": id, "deployerVenue": "out", "name": "template:binaryPrice",
           "description": "threshold:1", "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
           "quoteToken": "0", "registeredAt": {"time": time, "blockNumber": 1, "txIndex": 0}})
    }

    fn outcome_ids_of(meta: &Value) -> Vec<u64> {
        meta["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["outcome"].as_u64().unwrap())
            .collect()
    }

    /// Greptile on #276: a twin left out for a missing display field would
    /// make ours look unique. Identity refuses such a read instead.
    #[test]
    fn meta_since_refuses_a_read_that_left_a_row_out() {
        let mut twin = registered(2, 100);
        twin.as_object_mut().unwrap().remove("sideSpecs");
        let page = json!({"outcomes": [registered(1, 100), twin], "questions": []});
        assert_eq!(
            outcome_meta_since("out", std::slice::from_ref(&page), None),
            None
        );
        assert_eq!(outcome_meta_since("out", &[page], Some(0)), None);
        let question = json!({"outcomes": [registered(1, 100)],
        "questions": [{"questionId": 9, "deployerVenue": "out", "namedOutcomes": [1]}]});
        assert_eq!(outcome_meta_since("out", &[question], None), None);
    }

    #[test]
    fn meta_since_drops_rows_registered_earlier() {
        let page = json!({"outcomes": [registered(1, 99), registered(2, 100), registered(3, 101)],
        "questions": []});
        let meta = outcome_meta_since("out", std::slice::from_ref(&page), Some(100)).unwrap();
        assert_eq!(outcome_ids_of(&meta), vec![2, 3]);
        assert_eq!(
            outcome_ids_of(&outcome_meta_since("out", &[page], None).unwrap()),
            vec![1, 2, 3]
        );
    }

    /// An undated row cannot be ruled in or out: the read is refused.
    #[test]
    fn meta_since_refuses_an_undated_row_when_filtering() {
        let mut undated = registered(2, 0);
        undated.as_object_mut().unwrap().remove("registeredAt");
        let page = json!({"outcomes": [registered(1, 100), undated], "questions": []});
        assert_eq!(
            outcome_meta_since("out", std::slice::from_ref(&page), Some(50)),
            None
        );
        assert!(outcome_meta_since("out", &[page], None).is_some());
    }

    /// A question is dated by its first named member and leaves with all
    /// its members; the question row itself carries no time.
    #[test]
    fn meta_since_dates_a_question_by_its_first_named_member() {
        let question = |id: u64, fallback: u64, named: [u64; 2]| {
            json!({"questionId": id, "deployerVenue": "out", "name": "q", "description": "d",
               "fallbackOutcome": fallback, "namedOutcomes": named, "settledNamedOutcomes": []})
        };
        let page = json!({
            "outcomes": [registered(10, 50), registered(11, 50), registered(12, 50),
                         registered(20, 150), registered(21, 150), registered(22, 150)],
            "questions": [question(1, 10, [11, 12]), question(2, 20, [21, 22])]
        });
        let meta = outcome_meta_since("out", &[page], Some(100)).unwrap();
        assert_eq!(outcome_ids_of(&meta), vec![20, 21, 22]);
        let questions: Vec<u64> = meta["questions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|q| q["question"].as_u64().unwrap())
            .collect();
        assert_eq!(questions, vec![2]);
    }

    #[test]
    fn a_settled_row_without_a_spec_still_carries_its_fraction() {
        let body = json!({"outcomes": [{"outcomeId": 5, "settleFraction": "1"}]});
        assert_eq!(
            render_settled_outcome(5, &body),
            json!({"settleFraction": "1.0", "details": ""})
        );
    }

    #[test]
    fn settle_details_text_is_kept() {
        let body = json!({"outcomes": [{"outcomeId": 5, "settleFraction": "1", "settleDetails": "73336"}]});
        assert_eq!(render_settled_outcome(5, &body)["details"], "73336");
    }

    #[test]
    fn unsettled_or_missing_outcome_is_null() {
        let body = json!({"outcomes": [{"outcomeId": 5, "settleFraction": null}], "questions": []});
        assert_eq!(render_settled_outcome(5, &body), Value::Null);
        assert_eq!(render_settled_outcome(6, &body), Value::Null);
        assert_eq!(
            render_settled_outcome(6, &json!({"outcomes": []})),
            Value::Null
        );
    }

    #[test]
    fn zero_fraction_renders_as_hyperliquid_does() {
        let body = json!({"outcomes": [{"outcomeId": 34001, "settleFraction": "0"}]});
        assert_eq!(
            render_settled_outcome(34001, &body)["settleFraction"],
            "0.0"
        );
    }
}
