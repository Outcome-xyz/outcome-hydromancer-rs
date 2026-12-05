//! Hyperliquid-shaped bodies rendered from Hydromancer rows (the
//! `hyperliquid-compat` feature), so a caller of Hyperliquid's
//! `outcomeMeta` / `settledOutcome` can be served by Hydromancer unchanged.
//! The functions take raw response bodies; the clients' `outcome_meta`,
//! `outcome_meta_matching` and `settled_outcome` fetch and render them.
//! Only rows of the requested venue are rendered; an outcome without a venue
//! belongs to none. A row Hyperliquid's shape cannot hold (no side specs, quote token or
//! fallback) is left out rather than rendered with `null`s: one such row
//! must not fail every typed reader of the body.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

/// Hydromancer's `quoteToken` is the token index; Hyperliquid names it.
const USDC_TOKEN_INDEX: &str = "0";

/// `outcomeMeta` for `venue` from every `registeredOutcomes{venue}` page and
/// one `outcomeVenuesOverview` body. Outcomes and questions are sorted by id
/// (Hyperliquid's order carries no meaning); a question repeated across pages
/// is rendered once.
#[must_use]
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
#[must_use]
pub fn complete_outcome_meta(
    venue: &str,
    pages: &[Value],
    venues_overview: &Value,
) -> Option<Value> {
    let (_, _, dropped) = render_rows(venue, pages);
    (dropped == 0).then(|| render_outcome_meta(venue, pages, venues_overview))
}

/// `outcomeMeta` for `venue` narrowed to rows registered at or after
/// `registered_since` (chain ms), for finding a market just deployed. `None`
/// when completeness cannot be proven: a row Hyperliquid's shape cannot hold
/// was left out, or a row has no registration time. A question goes by its
/// first named member's time, and its members go with it. No `deployers`.
#[must_use]
pub fn outcome_meta_since(
    venue: &str,
    pages: &[Value],
    registered_since: Option<i64>,
) -> Option<Value> {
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
    // Hyperliquid always sends `details` and typed readers (outcome-hip4's
    // `SettledOutcome`) require it. Hydromancer has no text where Hyperliquid
    // writes a template marker, so that case renders as empty.
    let details = row
        .get("settleDetails")
        .and_then(Value::as_str)
        .unwrap_or_default();
    settled.insert("details".into(), Value::from(details));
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
        .map_or(&[][..], Vec::as_slice)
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
mod tests;
