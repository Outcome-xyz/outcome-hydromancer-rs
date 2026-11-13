//! Hyperliquid-shaped bodies rendered from Hydromancer rows, so a caller of
//! `outcomeMeta` / `settledOutcome` can be served by Hydromancer unchanged.
//! Only rows of one venue are rendered: an outcome without a venue is never
//! ours. A row Hyperliquid's shape cannot hold (no side specs, quote token or
//! fallback) is left out rather than rendered with `null`s: one such row
//! must not fail every typed reader of the body.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

/// Hydromancer's `quoteToken` is the token index; Hyperliquid names it.
const USDC_TOKEN_INDEX: &str = "0";

/// `outcomeMeta` for `venue` from every `registeredOutcomes{venue}` page and
/// one `outcomeVenuesOverview` body. Outcomes and questions are sorted by id
/// (Hyperliquid's order carries no meaning); a question repeated across pages
/// is rendered once.
pub fn render_outcome_meta(venue: &str, pages: &[Value], venues_overview: &Value) -> Value {
    let mut outcomes = BTreeMap::new();
    let mut questions = BTreeMap::new();
    for page in pages {
        for row in rows(page, "outcomes") {
            if let (Some(id), true) = (
                row.get("outcomeId").and_then(Value::as_u64),
                in_venue(row, venue),
            ) {
                if let Some(outcome) = render_outcome(id, row) {
                    outcomes.insert(id, outcome);
                }
            }
        }
        for row in rows(page, "questions") {
            if let (Some(id), true) = (
                row.get("questionId").and_then(Value::as_u64),
                in_venue(row, venue),
            ) {
                if let Some(question) = render_question(id, row) {
                    questions.insert(id, question);
                }
            }
        }
    }
    json!({
        "outcomes": outcomes.into_values().collect::<Vec<_>>(),
        "questions": questions.into_values().collect::<Vec<_>>(),
        "deployers": render_deployers(venue, venues_overview),
    })
}

/// Hyperliquid `settledOutcome` for `outcome` from a `settledOutcomesById`
/// body: `null` when the body has no settled row for it. `spec` is left out
/// when the row cannot be rendered; the fraction is what callers read.
pub fn render_settled_outcome(outcome: u64, body: &Value) -> Value {
    let Some(row) = rows(body, "outcomes").iter().find(|row| {
        row.get("outcomeId").and_then(Value::as_u64) == Some(outcome)
            && row.get("settleFraction").is_some_and(|f| !f.is_null())
    }) else {
        return Value::Null;
    };
    let mut settled = Map::new();
    if let Some(spec) = render_outcome(outcome, row) {
        settled.insert("spec".into(), spec);
    }
    if let Some(fraction) = row.get("settleFraction").and_then(Value::as_str) {
        settled.insert("settleFraction".into(), Value::from(hl_decimal(fraction)));
    }
    if let Some(details) = row.get("settleDetails").and_then(Value::as_str) {
        settled.insert("details".into(), Value::from(details));
    }
    Value::Object(settled)
}

fn render_outcome(id: u64, row: &Value) -> Option<Value> {
    let mut out = Map::new();
    out.insert("outcome".into(), Value::from(id));
    out.insert("name".into(), text(row, "name"));
    out.insert("description".into(), text(row, "description"));
    out.insert("sideSpecs".into(), side_specs(row.get("sideSpecs"))?);
    out.insert("quoteToken".into(), quote_token(row.get("quoteToken"))?);
    if let Some(venue) = row.get("deployerVenue").and_then(Value::as_str) {
        out.insert("venue".into(), Value::from(venue));
    }
    // Hyperliquid omits a zero fee scale and writes the rest as decimals.
    if let Some(scale) = row
        .get("deployerFeeScale")
        .and_then(Value::as_str)
        .filter(|scale| *scale != "0")
    {
        out.insert("deployerFeeScale".into(), Value::from(hl_decimal(scale)));
    }
    Some(Value::Object(out))
}

fn render_question(id: u64, row: &Value) -> Option<Value> {
    let fallback = row.get("fallbackOutcome").and_then(Value::as_u64)?;
    Some(json!({
        "question": id,
        "name": text(row, "name"),
        "description": text(row, "description"),
        "fallbackOutcome": fallback,
        "namedOutcomes": outcome_ids(row.get("namedOutcomes")),
        "settledNamedOutcomes": outcome_ids(row.get("settledNamedOutcomes")),
    }))
}

/// Hyperliquid's `deployers[]` entry for `venue`: `[permission, [addresses]]`
/// pairs, both sorted. Empty when the venue is unknown or inactive.
fn render_deployers(venue: &str, overview: &Value) -> Value {
    let deployers: Vec<Value> = rows(overview, "venues")
        .iter()
        .filter(|row| {
            row.get("venueName").and_then(Value::as_str) == Some(venue)
                && row.get("isActive").and_then(Value::as_bool) == Some(true)
        })
        .map(|row| {
            let mut permissions: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
            for sub in rows(row, "subDeployers") {
                let Some(user) = sub.get("user").and_then(Value::as_str) else {
                    continue;
                };
                for variant in rows(sub, "variants").iter().filter_map(Value::as_str) {
                    permissions.entry(variant).or_default().push(user);
                }
            }
            let sub_deployers: Vec<Value> = permissions
                .into_iter()
                .map(|(variant, mut users)| {
                    users.sort_unstable();
                    json!([variant, users])
                })
                .collect();
            json!({
                "deployer": text(row, "deployer"),
                "venue": venue,
                "subDeployers": sub_deployers,
            })
        })
        .collect();
    Value::Array(deployers)
}

fn rows<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value
        .get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn in_venue(row: &Value, venue: &str) -> bool {
    row.get("deployerVenue").and_then(Value::as_str) == Some(venue)
}

fn text(row: &Value, key: &str) -> Value {
    Value::from(row.get(key).and_then(Value::as_str).unwrap_or_default())
}

/// `sideSpecs` as an array; it arrives as one, or (WS) JSON-encoded.
fn side_specs(value: Option<&Value>) -> Option<Value> {
    let specs = match value? {
        Value::String(encoded) => serde_json::from_str(encoded).ok()?,
        specs => specs.clone(),
    };
    specs.is_array().then_some(specs)
}

fn quote_token(value: Option<&Value>) -> Option<Value> {
    let token = match value? {
        Value::Number(index) => index.to_string(),
        Value::String(token) => token.clone(),
        _ => return None,
    };
    Some(Value::from(if token == USDC_TOKEN_INDEX {
        "USDC".into()
    } else {
        token
    }))
}

/// Bare ids, or `{outcomeId}` objects (both shapes seen on mainnet).
fn outcome_ids(value: Option<&Value>) -> Value {
    let ids: Vec<Value> = value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| match item {
                    Value::Number(_) => Some(item.clone()),
                    Value::Object(_) => item.get("outcomeId").cloned(),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    Value::Array(ids)
}

/// Hyperliquid writes whole decimals with one fractional digit: `1` → `1.0`.
fn hl_decimal(value: &str) -> String {
    if value.contains('.') {
        value.to_string()
    } else {
        format!("{value}.0")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURES: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/outcome_meta_2026-11-13"
    );

    fn fixture(name: &str) -> Value {
        let path = format!("{FIXTURES}/{name}");
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap()
    }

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
        // Hydromancer drops Hyperliquid's `details` text; nothing reads it.
        let mut expected = hl;
        expected.as_object_mut().unwrap().remove("details");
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
        let rendered = render_outcome_meta("out", &[page], &json!({}));
        let ids: Vec<u64> = rendered["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["outcome"].as_u64().unwrap())
            .collect();
        assert_eq!(ids, vec![1]);
        assert_eq!(rendered["questions"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn a_settled_row_without_a_spec_still_carries_its_fraction() {
        let body = json!({"outcomes": [{"outcomeId": 5, "settleFraction": "1"}]});
        assert_eq!(
            render_settled_outcome(5, &body),
            json!({"settleFraction": "1.0"})
        );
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
