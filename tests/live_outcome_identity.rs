//! Live contract behind deploy identity: a narrowed `registeredOutcomes`
//! search returns every row the whole venue would match. Ignored by default;
//! run with `HYDROMANCER_API_KEY_MAINNET=… cargo test -p outcome-hydromancer-rs
//! --features client --test live_outcome_identity -- --ignored`.
#![cfg(feature = "client")]

use std::collections::BTreeSet;

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::client::Client;
use serde_json::{Value, json};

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

/// The word question identity searches for: the longest whitespace-free
/// word of the child's values (as `coordinator::question_identity_search`).
fn longest_word(description: &str) -> Option<&str> {
    let mut words: Vec<&str> = pairs(description)
        .into_iter()
        .filter_map(|pair| pair.split_once(':').map(|(_, value)| value))
        .flat_map(str::split_whitespace)
        .collect();
    words.sort_unstable();
    words
        .into_iter()
        .max_by(|a, b| a.len().cmp(&b.len()).then_with(|| b.cmp(a)))
}

/// One narrowed read, waiting out the per-minute rate limit once.
async fn matching(client: &Client, search: &str) -> Option<Value> {
    match client.outcome_meta_matching(VENUE, search, None).await {
        Ok(meta) => meta,
        Err(error) if error.to_string().contains("429") => {
            tokio::time::sleep(std::time::Duration::from_secs(61)).await;
            client
                .outcome_meta_matching(VENUE, search, None)
                .await
                .unwrap()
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
    assert_ne!(outcomes, [] as [serde_json::Value; 0]);
    let mut checked = 0;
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
            checked += 1;
        }
    }
    assert!(
        checked > outcomes.len() / 2,
        "only {checked} of {} checked",
        outcomes.len()
    );
}

#[tokio::test]
#[ignore = "needs HYDROMANCER_API_KEY_MAINNET and network"]
async fn a_child_word_search_returns_every_question_holding_it_with_every_member() {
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
        if let Some(word) = longest_word(&child_description) {
            let Some(meta) = matching(&client, word).await else {
                continue;
            };
            assert!(
                ids(&meta, "questions", "question").contains(&id),
                "question {id} absent for {word:?}"
            );
            let members = ids(&meta, "outcomes", "outcome");
            let fallback = question["fallbackOutcome"].as_u64();
            for member in named.iter().chain(fallback.iter()) {
                assert!(
                    members.contains(member),
                    "question {id} member {member} absent for {word:?}"
                );
            }
            checked += 1;
        }
    }
    assert!(checked > 0, "no question checked");
}
