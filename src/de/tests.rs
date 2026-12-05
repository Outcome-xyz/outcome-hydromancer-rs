use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Row {
    #[serde(deserialize_with = "super::decimal")]
    price: String,
    #[serde(default, deserialize_with = "super::opt_decimal")]
    volume: Option<String>,
    #[serde(default, deserialize_with = "super::nonzero_ms")]
    last: Option<i64>,
    #[serde(default, deserialize_with = "super::outcome_ids")]
    ids: Vec<u64>,
}

fn row(value: serde_json::Value) -> Row {
    serde_json::from_value(value).unwrap()
}

#[test]
fn decimals_keep_their_text_from_strings_and_numbers() {
    let parsed = row(json!({"price": "0.48993", "volume": 12.5}));
    assert_eq!(parsed.price, "0.48993");
    assert_eq!(parsed.volume.as_deref(), Some("12.5"));
    assert_eq!(row(json!({"price": 3, "volume": null})).volume, None);
    assert!(serde_json::from_value::<Row>(json!({"price": true})).is_err());
}

#[test]
fn zero_times_mean_never() {
    assert_eq!(row(json!({"price": "1", "last": 0})).last, None);
    assert_eq!(row(json!({"price": "1", "last": 7})).last, Some(7));
    assert_eq!(row(json!({"price": "1"})).last, None);
}

#[test]
fn outcome_ids_accept_both_shapes() {
    let parsed = row(json!({"price": "1", "ids": [1, {"outcomeId": 2}]}));
    assert_eq!(parsed.ids, vec![1, 2]);
    assert_eq!(
        row(json!({"price": "1", "ids": null})).ids,
        Vec::<u64>::new()
    );
}
