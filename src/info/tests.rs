use serde_json::json;

use super::*;

fn question(id: u64) -> Value {
    json!({"questionId": id, "namedOutcomes": [], "settledNamedOutcomes": []})
}

fn outcomes(ids: &[u64]) -> Vec<Value> {
    ids.iter().map(|id| json!({"outcomeId": id})).collect()
}

/// Feeds `responses` to `plan` in order and returns its result.
fn drive<P: Plan>(mut plan: P, responses: Vec<Value>) -> (Vec<Value>, Result<P::Output>) {
    let mut sent = Vec::new();
    let mut responses = responses.into_iter();
    loop {
        match plan.next() {
            Ok(Some(payload)) => {
                sent.push(payload);
                let response = responses.next().expect("a scripted response");
                if let Err(error) = plan.accept(response) {
                    return (sent, Err(error));
                }
            }
            Ok(None) => return (sent, plan.finish()),
            Err(error) => return (sent, Err(error)),
        }
    }
}

#[test]
fn walk_follows_the_cursor_and_keeps_each_row_once() {
    let (sent, result) = drive(
        plans::all_registered(Some("out")),
        vec![
            json!({"outcomes": outcomes(&[14813, 13930]), "questions": [question(483), question(463)],
                   "hasMore": true, "cursor": "13932"}),
            json!({"outcomes": outcomes(&[13929]), "questions": [question(463), question(200)],
                   "hasMore": false}),
        ],
    );
    assert_eq!(
        sent,
        vec![
            json!({"type": "registeredOutcomes", "venue": "out", "limit": 100, "kind": "all"}),
            json!({"type": "registeredOutcomes", "venue": "out", "limit": 100, "kind": "all", "cursor": "13932"}),
        ]
    );
    let held = result.unwrap();
    let ids: Vec<u64> = held.outcomes.iter().map(|o| o.outcome_id).collect();
    assert_eq!(ids, vec![14813, 13930, 13929]);
    let ids: Vec<u64> = held.questions.iter().map(|q| q.question_id).collect();
    assert_eq!(ids, vec![483, 463, 200]);
}

#[test]
fn walk_stops_when_has_more_is_false_even_with_a_cursor() {
    let (sent, result) = drive(
        Walk::new(None),
        vec![json!({"outcomes": [], "questions": [], "hasMore": false, "cursor": "9"})],
    );
    assert_eq!(sent.len(), 1);
    assert!(sent[0].get("venue").is_none());
    assert_eq!(result.unwrap().len(), 1);
}

#[test]
fn walk_fails_on_a_repeated_cursor() {
    let page = || json!({"outcomes": [], "questions": [], "hasMore": true, "cursor": "7"});
    let (_, result) = drive(Walk::new(Some("out")), vec![page(), page()]);
    let error = result.unwrap_err();
    assert!(error.to_string().contains("repeated cursor"), "{error}");
}

#[test]
fn walk_fails_past_its_page_bound() {
    let pages = (0..=MAX_WALK_PAGES)
        .map(|n| json!({"outcomes": [], "hasMore": true, "cursor": n.to_string()}))
        .collect();
    let (sent, result) = drive(Walk::new(None), pages);
    assert_eq!(sent.len(), MAX_WALK_PAGES);
    assert!(matches!(result, Err(Error::Incomplete(_))));
}

#[test]
fn walk_requires_an_outcomes_list() {
    let (_, result) = drive(Walk::new(None), vec![json!({"questions": []})]);
    assert!(matches!(result, Err(Error::UnexpectedResponse(_))));
}

#[test]
fn by_id_batches_under_the_cap_outcomes_first() {
    let outcome_ids: Vec<u64> = (1..=100).collect();
    let question_ids: Vec<u64> = (401..=420).collect();
    let mut plan = plans::settled_by_id(&outcome_ids, &question_ids);
    let mut sent = Vec::new();
    while let Some(payload) = plan.next().unwrap() {
        sent.push(payload);
    }
    let count = |p: &Value, key: &str| p.get(key).and_then(Value::as_array).map_or(0, Vec::len);
    assert_eq!(sent.len(), 3);
    assert_eq!(count(&sent[0], "outcome_ids"), 50);
    assert!(sent[0].get("question_ids").is_none());
    assert_eq!(count(&sent[1], "outcome_ids"), 50);
    assert!(sent[2].get("outcome_ids").is_none());
    assert_eq!(count(&sent[2], "question_ids"), 20);
    assert!(sent.iter().all(|p| p["type"] == "settledOutcomesById"));

    let mut plan = plans::registered_by_id(&outcome_ids, &question_ids);
    let first = plan.next().unwrap().unwrap();
    assert_eq!(first["type"], "registeredOutcomesById");
    assert_eq!(count(&first, "outcome_ids"), 100);
}

#[test]
fn by_id_dedups_ids_mixes_kinds_and_skips_an_empty_read() {
    let (sent, result) = drive(plans::settled_by_id(&[], &[]), vec![]);
    assert_eq!(sent, Vec::<Value>::new());
    assert_eq!(result.unwrap(), Outcomes::default());
    let mut plan = plans::settled_by_id(&[7, 7, 8], &[450, 450]);
    assert_eq!(
        plan.next().unwrap(),
        Some(json!({"type": "settledOutcomesById", "outcome_ids": [7, 8], "question_ids": [450]}))
    );
}

#[test]
fn by_id_unions_batches_and_fails_on_has_more() {
    let ids: Vec<u64> = (1..=60).collect();
    let (_, result) = drive(
        plans::settled_by_id(&ids, &[]),
        vec![
            json!({"outcomes": outcomes(&[12702, 12703]), "questions": [question(450)], "hasMore": false}),
            json!({"outcomes": outcomes(&[12703, 1]), "questions": [question(450)], "hasMore": false}),
        ],
    );
    let held = result.unwrap();
    assert_eq!(held.outcomes.len(), 3);
    assert_eq!(held.questions.len(), 1);

    let (_, result) = drive(
        plans::settled_by_id(&[1], &[]),
        vec![json!({"outcomes": [], "questions": [], "hasMore": true})],
    );
    assert!(matches!(result, Err(Error::Incomplete(_))));
}

#[test]
fn an_outcomes_page_limit_is_checked_before_sending() {
    for limit in [0, 101] {
        assert!(matches!(
            plans::outcomes_page("settledOutcomes", None, limit),
            Err(Error::InvalidRequest(_))
        ));
    }
    let (sent, result) = drive(
        plans::outcomes_page("settledOutcomes", Some("out"), 100).unwrap(),
        vec![json!({"outcomes": outcomes(&[1]), "hasMore": true, "cursor": "c"})],
    );
    assert_eq!(
        sent[0],
        json!({"type": "settledOutcomes", "limit": 100, "kind": "all", "venue": "out"})
    );
    let page = result.unwrap();
    assert_eq!(
        (page.has_more, page.cursor.as_deref()),
        (Some(true), Some("c"))
    );
}

#[test]
fn a_single_read_decodes_its_one_response() {
    let (sent, result) = drive(
        plans::venues(),
        vec![json!({"venues": [{"venueName": "out", "deployer": "0x1", "isActive": true}]})],
    );
    assert_eq!(
        sent,
        vec![json!({"type": "outcomeVenuesOverview", "limit": 100})]
    );
    assert_eq!(result.unwrap()[0].name, "out");
    let (_, result) = drive(plans::venues(), vec![json!({"error": "x"})]);
    assert!(matches!(result, Err(Error::Json(_))));
}

#[test]
fn settings_reject_an_empty_key_and_trim_the_base() {
    assert!(matches!(
        Settings::new("https://h", " ".into()),
        Err(Error::InvalidRequest(_))
    ));
    assert_eq!(
        Settings::new("https://h/", "k".into()).unwrap().info_url,
        "https://h/info"
    );
}
