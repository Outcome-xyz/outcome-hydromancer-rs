//! Hyperliquid-shaped bodies rendered from Hydromancer rows, so a caller of
//! `outcomeMeta` / `settledOutcome` can be served by Hydromancer unchanged.
//! Only rows of one venue are rendered: an outcome without a venue is never
//! ours. A row Hyperliquid's shape cannot hold (no side specs, quote token or
//! fallback) is left out rather than rendered with `null`s: one such row
//! must not fail every typed reader of the body.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

/// Hydromancer's `quoteToken` is the token index; Hyperliquid names it.
const USDC_TOKEN_INDEX: &str = "0";

/// `outcomeMeta` for `venue` from every `registeredOutcomes{venue}` page and
/// one `outcomeVenuesOverview` body. Outcomes and questions are sorted by id
/// (Hyperliquid's order carries no meaning); a question repeated across pages
/// is rendered once.
pub fn render_outcome_meta(venue: &str, pages: &[Value], venues_overview: &Value) -> Value {
    let (outcomes, questions, _) = render_rows(venue, pages);
    json!({
        "outcomes": outcomes.into_values().collect::<Vec<_>>(),
        "questions": questions.into_values().collect::<Vec<_>>(),
        "deployers": render_deployers(venue, venues_overview),
    })
}

/// `render_outcome_meta`, or `None` when a row Hyperliquid's shape cannot
/// hold was left out: a count read from it would be short.
pub fn complete_outcome_meta(
    venue: &str,
    pages: &[Value],
    venues_overview: &Value,
) -> Option<Value> {
    let (_, _, dropped) = render_rows(venue, pages);
    (dropped == 0).then(|| render_outcome_meta(venue, pages, venues_overview))
}

/// Deploy identity's view of `venue`: every row that can be the deploy, or
/// `None` when that cannot be proven, because a row Hyperliquid's shape
/// cannot hold was left out or a row has no registration time. With
/// `registered_since` (chain ms), rows registered earlier cannot be ours
/// and are not candidates; a question goes by its first named member's
/// time, and its members go with it. No `deployers`.
pub fn identity_meta(venue: &str, pages: &[Value], registered_since: Option<i64>) -> Option<Value> {
    let (mut outcomes, mut questions, dropped) = render_rows(venue, pages);
    if dropped > 0 {
        return None;
    }
    if let Some(since) = registered_since {
        let times = registration_times(venue, pages);
        let time = |id: u64| times.get(&id).copied().flatten();
        let mut earlier = BTreeSet::new();
        let mut members = BTreeSet::new();
        for (id, question) in &questions {
            let named = question_members(question);
            let first = named.first().copied()?;
            if time(first)? < since {
                earlier.insert(*id);
            }
            members.extend(named);
            members.extend(question["fallbackOutcome"].as_u64());
        }
        let mut gone = BTreeSet::new();
        for id in &earlier {
            gone.extend(question_members(&questions[id]));
            gone.extend(questions[id]["fallbackOutcome"].as_u64());
        }
        questions.retain(|id, _| !earlier.contains(id));
        for id in outcomes.keys() {
            if !members.contains(id) && time(*id)? < since {
                gone.insert(*id);
            }
        }
        outcomes.retain(|id, _| !gone.contains(id));
    }
    Some(json!({
        "outcomes": outcomes.into_values().collect::<Vec<_>>(),
        "questions": questions.into_values().collect::<Vec<_>>(),
    }))
}

type Rendered = (BTreeMap<u64, Value>, BTreeMap<u64, Value>, usize);

/// `venue`'s outcomes and questions by id, and how many were left out.
fn render_rows(venue: &str, pages: &[Value]) -> Rendered {
    let mut outcomes = BTreeMap::new();
    let mut questions = BTreeMap::new();
    let mut dropped = 0;
    for page in pages {
        for row in rows(page, "outcomes") {
            if let (Some(id), true) = (
                row.get("outcomeId").and_then(Value::as_u64),
                in_venue(row, venue),
            ) {
                match render_outcome(id, row) {
                    Some(outcome) => {
                        outcomes.insert(id, outcome);
                    }
                    None => dropped += 1,
                }
            }
        }
        for row in rows(page, "questions") {
            if let (Some(id), true) = (
                row.get("questionId").and_then(Value::as_u64),
                in_venue(row, venue),
            ) {
                match render_question(id, row) {
                    Some(question) => {
                        questions.insert(id, question);
                    }
                    None => dropped += 1,
                }
            }
        }
    }
    (outcomes, questions, dropped)
}

/// `registeredAt.time` of `venue`'s outcome rows (`None`: absent).
fn registration_times(venue: &str, pages: &[Value]) -> BTreeMap<u64, Option<i64>> {
    pages
        .iter()
        .flat_map(|page| rows(page, "outcomes"))
        .filter(|row| in_venue(row, venue))
        .filter_map(|row| {
            let id = row.get("outcomeId").and_then(Value::as_u64)?;
            Some((
                id,
                row.pointer("/registeredAt/time").and_then(Value::as_i64),
            ))
        })
        .collect()
}

fn question_members(question: &Value) -> Vec<u64> {
    question["namedOutcomes"]
        .as_array()
        .map(|ids| ids.iter().filter_map(Value::as_u64).collect())
        .unwrap_or_default()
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
    fn identity_meta_refuses_a_read_that_left_a_row_out() {
        let mut twin = registered(2, 100);
        twin.as_object_mut().unwrap().remove("sideSpecs");
        let page = json!({"outcomes": [registered(1, 100), twin], "questions": []});
        assert_eq!(
            identity_meta("out", std::slice::from_ref(&page), None),
            None
        );
        assert_eq!(identity_meta("out", &[page], Some(0)), None);
        let question = json!({"outcomes": [registered(1, 100)],
            "questions": [{"questionId": 9, "deployerVenue": "out", "namedOutcomes": [1]}]});
        assert_eq!(identity_meta("out", &[question], None), None);
    }

    #[test]
    fn identity_meta_drops_rows_registered_before_the_send() {
        let page = json!({"outcomes": [registered(1, 99), registered(2, 100), registered(3, 101)],
            "questions": []});
        let meta = identity_meta("out", std::slice::from_ref(&page), Some(100)).unwrap();
        assert_eq!(outcome_ids_of(&meta), vec![2, 3]);
        assert_eq!(
            outcome_ids_of(&identity_meta("out", &[page], None).unwrap()),
            vec![1, 2, 3]
        );
    }

    /// An undated row cannot be ruled in or out: the read is refused.
    #[test]
    fn identity_meta_refuses_an_undated_row_when_filtering() {
        let mut undated = registered(2, 0);
        undated.as_object_mut().unwrap().remove("registeredAt");
        let page = json!({"outcomes": [registered(1, 100), undated], "questions": []});
        assert_eq!(
            identity_meta("out", std::slice::from_ref(&page), Some(50)),
            None
        );
        assert!(identity_meta("out", &[page], None).is_some());
    }

    /// A question is dated by its first named member and leaves with all
    /// its members; the question row itself carries no time.
    #[test]
    fn identity_meta_dates_a_question_by_its_first_named_member() {
        let question = |id: u64, fallback: u64, named: [u64; 2]| {
            json!({"questionId": id, "deployerVenue": "out", "name": "q", "description": "d",
                   "fallbackOutcome": fallback, "namedOutcomes": named, "settledNamedOutcomes": []})
        };
        let page = json!({
            "outcomes": [registered(10, 50), registered(11, 50), registered(12, 50),
                         registered(20, 150), registered(21, 150), registered(22, 150)],
            "questions": [question(1, 10, [11, 12]), question(2, 20, [21, 22])]
        });
        let meta = identity_meta("out", &[page], Some(100)).unwrap();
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
