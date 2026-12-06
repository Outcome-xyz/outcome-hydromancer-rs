//! Lenient field decoders for shapes Hydromancer sends more than one way.

use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// A decimal sent as a string or a JSON number, kept as its decimal text.
pub(crate) fn decimal<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    match Value::deserialize(deserializer)? {
        Value::String(text) => Ok(text),
        Value::Number(number) => Ok(number.to_string()),
        other => Err(serde::de::Error::custom(format!(
            "expected a decimal string or number, got {other}"
        ))),
    }
}

/// [`decimal`], with `null` or an absent field as `None`.
pub(crate) fn opt_decimal<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    match Value::deserialize(deserializer)? {
        Value::Null => Ok(None),
        Value::String(text) => Ok(Some(text)),
        Value::Number(number) => Ok(Some(number.to_string())),
        other => Err(serde::de::Error::custom(format!(
            "expected a decimal string or number, got {other}"
        ))),
    }
}

/// A unix-ms time where Hydromancer writes `0` for "never".
pub(crate) fn nonzero_ms<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<i64>, D::Error> {
    Ok(Option::<i64>::deserialize(deserializer)?.filter(|ms| *ms != 0))
}

/// Outcome ids sent as bare numbers or as `{"outcomeId": n}` objects; both
/// shapes were seen on mainnet. `null` is an empty list.
pub(crate) fn outcome_ids<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<u64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Id {
        Bare(u64),
        Object {
            #[serde(rename = "outcomeId")]
            outcome_id: u64,
        },
    }
    Ok(Option::<Vec<Id>>::deserialize(deserializer)?
        .unwrap_or_default()
        .into_iter()
        .map(|id| match id {
            Id::Bare(id) | Id::Object { outcome_id: id } => id,
        })
        .collect())
}

/// A list sent as an array, or as a single object when it has one item.
pub(crate) fn one_or_many<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany<T> {
        Many(Vec<T>),
        One(T),
    }
    Ok(match OneOrMany::deserialize(deserializer)? {
        OneOrMany::Many(items) => items,
        OneOrMany::One(item) => vec![item],
    })
}

#[cfg(test)]
mod tests;
