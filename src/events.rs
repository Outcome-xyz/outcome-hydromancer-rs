//! HIP-4 market events from the `hip4MarketEvents` WebSocket channel:
//! every outcome and question registration and settlement, across venues.

use serde::Deserialize;
use serde_json::Value;

/// The `hip4MarketEvents` subscribe request: every HIP-4 outcome and question
/// register/settle across all venues, no filter (callers keep their venue).
#[must_use]
#[cfg(feature = "ws")]
pub(crate) fn hip4_market_events_subscribe(request_id: &str) -> Value {
    serde_json::json!({
        "method": "subscribe",
        "subscription": { "type": HIP4_MARKET_EVENTS },
        "requestId": request_id,
    })
}

/// The `hip4MarketEvents` channel name.
pub const HIP4_MARKET_EVENTS: &str = "hip4MarketEvents";

/// One `hip4MarketEvents` item. The commonly read fields are typed; `raw`
/// keeps the whole event. Live shape (mainnet 2026-10-15): `sideSpecs` is a
/// JSON string, `quoteToken` a token index (outcomeMeta says `"USDC"`), and
/// `deployerAddress` the signing subdeployer, not the venue master.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hip4MarketEvent {
    /// Kept verbatim: unknown actions pass through.
    pub action: String,
    /// Whether the event concerns an outcome or a question.
    pub entity: Hip4Entity,
    #[serde(default)]
    /// Venue that deployed the market; absent on some events.
    pub venue: Option<String>,
    #[serde(default)]
    /// Signing deployer address (a sub-deployer, not the venue master).
    pub deployer_address: Option<String>,
    /// Event time, unix ms.
    pub time: i64,
    /// Block that carried the event.
    pub block_number: u64,
    /// Transaction index within the block.
    pub tx_index: u32,
    #[serde(default)]
    /// Outcome id, on outcome events.
    pub outcome_id: Option<u64>,
    #[serde(default)]
    /// Question id, on question events.
    pub question_id: Option<u64>,
    #[serde(default)]
    /// Market name.
    pub name: Option<String>,
    #[serde(default)]
    /// Market description.
    pub description: Option<String>,
    #[serde(default)]
    /// Side specs, JSON-encoded.
    pub side_specs: Option<String>,
    #[serde(default)]
    /// Quote token, as a token index.
    pub quote_token: Option<Value>,
    #[serde(default)]
    /// Deployer fee scale, as a decimal string.
    pub deployer_fee_scale: Option<String>,
    #[serde(default)]
    /// Settlement fraction, on settle events.
    pub settle_fraction: Option<String>,
    #[serde(default)]
    /// Settlement details, on settle events.
    pub settle_details: Option<Value>,
    #[serde(default)]
    /// A question's fallback outcome.
    pub fallback_outcome_id: Option<u64>,
    #[serde(default)]
    /// A question's named outcomes.
    pub named_outcomes: Vec<Hip4NamedOutcome>,
    #[serde(default)]
    /// The winning outcome of a question settle.
    pub settle_winning_outcome_id: Option<u64>,
    /// Per-child resolution on a question settle; empty on register.
    #[serde(default)]
    pub child_settles: Vec<Hip4ChildSettle>,
    #[serde(skip)]
    /// The whole event as received.
    pub raw: Value,
}

/// One live `hip4MarketEvents` message. Items stay raw so one odd event
/// cannot drop the rest of its frame.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hip4MarketEventsFrame {
    #[serde(default)]
    /// Per-connection sequence number.
    pub seq: Option<u64>,
    #[serde(default)]
    /// Cursor to resume from after this frame.
    pub cursor: Option<String>,
    #[serde(default)]
    /// The events, parsed one by one with [`Hip4MarketEvent::from_value`].
    pub events: Vec<Value>,
}

/// A `hip4MarketEvents` item's `entity`. Anything else (a template event)
/// is [`Hip4Entity::Other`]; `raw` keeps the original.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum Hip4Entity {
    /// An outcome.
    Outcome,
    /// A question grouping outcomes.
    Question,
    #[serde(other)]
    /// Any other entity, such as a template.
    Other,
}

impl Hip4Entity {
    #[must_use]
    /// The wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Outcome => "outcome",
            Self::Question => "question",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
/// One entry of a question's `namedOutcomes`.
pub struct Hip4NamedOutcome {
    /// The member outcome.
    pub outcome_id: u64,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
/// How one child outcome of a question settled.
pub struct Hip4ChildSettle {
    /// The child outcome.
    pub outcome_id: u64,
    #[serde(default)]
    /// Its settlement fraction.
    pub settle_fraction: Option<String>,
    #[serde(default)]
    /// Its settlement details.
    pub details: Option<Value>,
}

impl Hip4MarketEvent {
    /// Parse an event, keeping `raw` as [`Hip4MarketEvent::raw`].
    ///
    /// # Errors
    ///
    /// When `raw` lacks a required field or has one of the wrong type.
    pub fn from_value(raw: Value) -> Result<Self, serde_json::Error> {
        let mut event: Self = serde_json::from_value(raw.clone())?;
        event.raw = raw;
        Ok(event)
    }

    /// The outcome or question id, by `entity`.
    #[must_use]
    pub fn entity_id(&self) -> Option<u64> {
        match self.entity {
            Hip4Entity::Outcome => self.outcome_id,
            Hip4Entity::Question => self.question_id,
            Hip4Entity::Other => None,
        }
    }

    /// Whether the event belongs to `venue`. An event without a venue does not.
    #[must_use]
    pub fn is_venue(&self, venue: &str) -> bool {
        self.venue.as_deref() == Some(venue)
    }

    /// Outcome ids a question settle resolves.
    #[must_use]
    pub fn child_settle_ids(&self) -> Vec<u64> {
        self.child_settles.iter().map(|c| c.outcome_id).collect()
    }
}

#[cfg(test)]
mod tests;
