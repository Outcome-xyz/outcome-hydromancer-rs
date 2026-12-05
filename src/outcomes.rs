//! HIP-4 outcome markets: outcome and question rows from
//! `registeredOutcomes`, `settledOutcomes` and their by-id forms, and venues
//! from `outcomeVenuesOverview`. Decimals are strings; fields Hydromancer
//! omits on some endpoints are `Option`, and unknown fields are kept in
//! `extra`.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

/// One outcome row.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Outcome {
    /// Outcome id.
    pub outcome_id: u64,
    /// Row kind, such as `canonical`.
    #[serde(default)]
    pub kind: Option<String>,
    /// Market name.
    #[serde(default)]
    pub name: Option<String>,
    /// Market description.
    #[serde(default)]
    pub description: Option<String>,
    /// Quote token index, such as `0` for USDC.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub quote_token: Option<String>,
    /// Asset id of the first (YES) side.
    #[serde(default)]
    pub yes_asset_id: Option<String>,
    /// Asset id of the second (NO) side.
    #[serde(default)]
    pub no_asset_id: Option<String>,
    /// Address that signed the registration.
    #[serde(default)]
    pub deployer_address: Option<String>,
    /// Venue that deployed the market; `None` for markets outside any venue.
    #[serde(default)]
    pub deployer_venue: Option<String>,
    /// Deployer fee scale.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub deployer_fee_scale: Option<String>,
    /// Template the market was created from.
    #[serde(default)]
    pub template_id: Option<String>,
    /// Where the registration landed on chain.
    #[serde(default)]
    pub registered_at: Option<ChainPosition>,
    /// Where the settlement landed on chain; settled rows only.
    #[serde(default)]
    pub settled_at: Option<ChainPosition>,
    /// First-side payout fraction; settled rows only.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub settle_fraction: Option<String>,
    /// Settlement details; settled rows only.
    #[serde(default)]
    pub settle_details: Option<Value>,
    /// First (YES) side trading totals, when the endpoint reports them.
    #[serde(default)]
    pub yes_stats: Option<SideStats>,
    /// Second (NO) side trading totals, when the endpoint reports them.
    #[serde(default)]
    pub no_stats: Option<SideStats>,
    /// Fields not typed above, such as `sideSpecs`, kept verbatim.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl Outcome {
    /// Whether the row carries a settlement.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        self.settle_fraction.is_some()
    }
}

/// Where on chain an outcome event landed (`registeredAt` / `settledAt`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainPosition {
    /// Block time, unix ms.
    #[serde(rename = "time")]
    pub time_ms: i64,
    /// Block number.
    #[serde(default)]
    pub block_number: Option<u64>,
    /// Transaction index within the block.
    #[serde(default)]
    pub tx_index: Option<u32>,
}

/// Order-book totals for one side of an outcome (`yesStats` / `noStats`).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideStats {
    /// The side's asset coin, such as `#36000`.
    #[serde(default)]
    pub coin: Option<String>,
    /// Trades.
    #[serde(default)]
    pub trades: Option<u64>,
    /// Distinct traders.
    #[serde(default)]
    pub unique_traders: Option<u64>,
    /// Notional volume.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub volume_notional: Option<String>,
    /// Notional volume over the last 24 hours.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub volume_notional_24h: Option<String>,
    /// Contracts traded over the last 24 hours.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub volume_contracts_24h: Option<String>,
    /// Outstanding shares on this side.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub open_interest_contracts: Option<String>,
    /// Latest fill price.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub last_price: Option<String>,
    /// First trade, unix ms; `None` when never traded (Hydromancer sends 0).
    #[serde(
        default,
        rename = "firstTrade",
        deserialize_with = "crate::de::nonzero_ms"
    )]
    pub first_trade_ms: Option<i64>,
    /// Latest trade, unix ms; `None` when never traded (Hydromancer sends 0).
    #[serde(
        default,
        rename = "lastTrade",
        deserialize_with = "crate::de::nonzero_ms"
    )]
    pub last_trade_ms: Option<i64>,
    /// Fields not typed above, kept verbatim.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One question row: a group of named outcomes plus a fallback.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Question {
    /// Question id.
    pub question_id: u64,
    /// Row kind, such as `canonical`.
    #[serde(default)]
    pub kind: Option<String>,
    /// Question name.
    #[serde(default)]
    pub name: Option<String>,
    /// Question description.
    #[serde(default)]
    pub description: Option<String>,
    /// Quote token index.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub quote_token: Option<String>,
    /// The outcome that pays when no named outcome wins.
    #[serde(default)]
    pub fallback_outcome: Option<u64>,
    /// The named outcomes, in question order.
    #[serde(default, deserialize_with = "crate::de::outcome_ids")]
    pub named_outcomes: Vec<u64>,
    /// Named outcomes already settled.
    #[serde(default, deserialize_with = "crate::de::outcome_ids")]
    pub settled_named_outcomes: Vec<u64>,
    /// Address that signed the registration.
    #[serde(default)]
    pub deployer_address: Option<String>,
    /// Venue that deployed the question.
    #[serde(default)]
    pub deployer_venue: Option<String>,
    /// Deployer fee scale.
    #[serde(default, deserialize_with = "crate::de::opt_decimal")]
    pub deployer_fee_scale: Option<String>,
    /// Template the question was created from.
    #[serde(default)]
    pub template_id: Option<String>,
    /// Settlement time on settled question rows, unix ms. Question rows
    /// carry no registration time; read a member's `registered_at`.
    #[serde(default, rename = "time")]
    pub time_ms: Option<i64>,
    /// Fields not typed above, kept verbatim.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One page of `registeredOutcomes` or `settledOutcomes`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutcomesPage {
    /// Outcome rows.
    pub outcomes: Vec<Outcome>,
    /// Question rows; empty when the endpoint sends none.
    #[serde(default)]
    pub questions: Vec<Question>,
    /// Whether more pages follow. `None` when the endpoint did not say.
    #[serde(default)]
    pub has_more: Option<bool>,
    /// Cursor for the next page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Outcome and question rows gathered from several pages or batches, each
/// row once.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outcomes {
    /// Outcome rows, in the order first received.
    pub outcomes: Vec<Outcome>,
    /// Question rows, in the order first received.
    pub questions: Vec<Question>,
}

impl Outcomes {
    #[cfg(any(feature = "client", feature = "blocking", test))]
    /// Add a page's rows, skipping ids already held.
    pub(crate) fn extend(&mut self, page: OutcomesPage) {
        use std::collections::BTreeSet;
        let mut seen: BTreeSet<u64> = self.outcomes.iter().map(|o| o.outcome_id).collect();
        self.outcomes.extend(
            page.outcomes
                .into_iter()
                .filter(|o| seen.insert(o.outcome_id)),
        );
        let mut seen: BTreeSet<u64> = self.questions.iter().map(|q| q.question_id).collect();
        self.questions.extend(
            page.questions
                .into_iter()
                .filter(|q| seen.insert(q.question_id)),
        );
    }

    /// The first named member of `question`, when both rows are held. A
    /// question row carries no registration position, so this member's
    /// `registered_at` stands in for the question's.
    #[must_use]
    pub fn first_named_member(&self, question: u64) -> Option<&Outcome> {
        let first = *self
            .questions
            .iter()
            .find(|q| q.question_id == question)?
            .named_outcomes
            .first()?;
        self.outcomes.iter().find(|o| o.outcome_id == first)
    }
}

/// One venue from `outcomeVenuesOverview`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Venue {
    /// Venue name, such as `out`.
    #[serde(rename = "venueName")]
    pub name: String,
    /// Venue master deployer address.
    pub deployer: String,
    /// Whether the venue is active.
    pub is_active: bool,
    /// Activation time, unix ms.
    #[serde(default)]
    pub activated_at: Option<i64>,
    /// Deactivation time, unix ms.
    #[serde(default)]
    pub deactivated_at: Option<i64>,
    /// Addresses allowed to act for the venue, with their permissions.
    #[serde(default)]
    pub sub_deployers: Vec<SubDeployer>,
    /// Fields not typed above, kept verbatim.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// One sub-deployer of a [`Venue`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SubDeployer {
    /// Sub-deployer address.
    pub user: String,
    /// Actions it may take, such as `settleOutcome`.
    #[serde(default)]
    pub variants: Vec<String>,
}

#[cfg(any(feature = "client", feature = "blocking", test))]
/// The `outcomeVenuesOverview` body.
#[derive(Debug, Deserialize)]
pub(crate) struct VenuesOverview {
    pub(crate) venues: Vec<Venue>,
}

#[cfg(test)]
mod tests;
