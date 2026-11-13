//! Live contract behind deploy identity: a narrowed `registeredOutcomes`
//! search returns every row the whole venue would match. Ignored by default;
//! run with `HYDROMANCER_API_KEY_MAINNET=… cargo test -p ext-hydromancer
//! --features client --test live_outcome_identity -- --ignored`.
#![cfg(feature = "client")]

use std::collections::BTreeSet;

use ext_hydromancer::client::Client;
use ext_hydromancer::Network;
use serde_json::{json, Value};

const VENUE: &str = "out";

fn client() -> Client {
    let key = std::env::var("HYDROMANCER_API_KEY_MAINNET").expect("HYDROMANCER_API_KEY_MAINNET");
    Client::new(Network::Mainnet, key).unwrap()
}

/// Every registered row of the venue, walking the cursor.
async fn whole_venue(client: &Client) -> (Vec<Value>, Vec<Value>) {
    let (mut outcomes, mut questions) = (Vec::new(), Vec::new());
    let mut cursor: Option<String> = None;
    loop {
        let mut payload = json!({"type": "registeredOutcomes", "venue": VENUE, "limit": 100});
        if let Some(cursor) = &cursor {
            payload["cursor"] = json!(cursor);
        }
        let page = client.info(payload).await.unwrap();
        outcomes.extend(page["outcomes"].as_array().unwrap().iter().cloned());
        questions.extend(page["questions"].as_array().unwrap().iter().cloned());
        if page["hasMore"] != json!(true) {
            return (outcomes, questions);
        }
        cursor = page["cursor"].as_str().map(str::to_string);
    }
}

fn pairs(description: &str) -> Vec<&str> {
    description
        .split('|')
        .filter(|pair| pair.contains(':'))
        .collect()
}

/// The pair deploy identity searches for: the longest (as
/// `coordinator::identity_search`, over the same sorted pairs).
fn longest(description: &str) -> Option<&str> {
    let mut all = pairs(description);
    all.sort_unstable();
    all.into_iter()
        .max_by(|a, b| a.len().cmp(&b.len()).then_with(|| b.cmp(a)))
}

/// One narrowed read, waiting out the per-minute rate limit once.
async fn matching(client: &Client, search: &str) -> Option<Value> {
    match client.outcome_meta_matching(VENUE, search).await {
        Ok(meta) => meta,
        Err(error) if error.to_string().contains("429") => {
            tokio::time::sleep(std::time::Duration::from_secs(61)).await;
            client.outcome_meta_matching(VENUE, search).await.unwrap()
        }
        Err(error) => panic!("{error}"),
    }
}

fn ids(meta: &Value, list: &str, key: &str) -> BTreeSet<u64> {
    meta[list]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row[key].as_u64())
        .collect()
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn the_identity_pair_search_holds_every_row_carrying_it() {
    let client = client();
    let (outcomes, _) = whole_venue(&client).await;
    assert!(!outcomes.is_empty());
    for row in &outcomes {
        let description = row["description"].as_str().unwrap();
        if let Some(pair) = longest(description) {
            let expected: BTreeSet<u64> = outcomes
                .iter()
                .filter(|other| pairs(other["description"].as_str().unwrap()).contains(&pair))
                .filter_map(|other| other["outcomeId"].as_u64())
                .collect();
            let Some(meta) = matching(&client, pair).await else {
                continue; // overflow: the caller reads the whole venue
            };
            let got = ids(&meta, "outcomes", "outcome");
            assert!(
                expected.is_subset(&got),
                "{pair:?}: missing {:?}",
                expected.difference(&got)
            );
        }
    }
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn a_child_identity_pair_search_returns_its_question_with_every_member() {
    let client = client();
    let (outcomes, questions) = whole_venue(&client).await;
    let description = |id: u64| {
        outcomes
            .iter()
            .find(|row| row["outcomeId"].as_u64() == Some(id))
            .map(|row| row["description"].as_str().unwrap().to_string())
    };
    let mut checked = 0;
    for question in questions {
        let id = question["questionId"].as_u64().unwrap();
        let named: Vec<u64> = question["namedOutcomes"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_u64)
            .collect();
        let Some(child_description) = named.first().and_then(|first| description(*first)) else {
            continue;
        };
        if let Some(pair) = longest(&child_description) {
            let Some(meta) = matching(&client, pair).await else {
                continue;
            };
            assert!(
                ids(&meta, "questions", "question").contains(&id),
                "question {id} absent for {pair:?}"
            );
            let members = ids(&meta, "outcomes", "outcome");
            for member in &named {
                assert!(
                    members.contains(member),
                    "question {id} member {member} absent for {pair:?}"
                );
            }
            checked += 1;
        }
    }
    assert!(checked > 0, "no question checked");
}
