//! Reads behind the `hyperliquid-compat` client methods: raw Hydromancer
//! pages rendered by [`crate::compat`].

use serde_json::{Value, json};

use super::{OUTCOMES_PAGE_LIMIT, Plan, Single, Walk, outcomes_list_payload, venues_payload};
use crate::compat::{
    complete_outcome_meta, outcome_meta_since as render_since, render_outcome_meta,
    render_settled_outcome,
};
use crate::error::{Error, Result};

/// Every registered page of a venue, then the venue overview.
pub(crate) struct OutcomeMeta {
    venue: String,
    complete: bool,
    walk: Walk,
    walking: bool,
    overview_sent: bool,
    overview: Option<Value>,
}

pub(crate) fn outcome_meta(venue: &str, complete: bool) -> OutcomeMeta {
    OutcomeMeta {
        venue: venue.to_string(),
        complete,
        walk: Walk::new(Some(venue)),
        walking: true,
        overview_sent: false,
        overview: None,
    }
}

impl Plan for OutcomeMeta {
    type Output = Value;
    fn kind(&self) -> &'static str {
        "registeredOutcomes"
    }
    fn next(&mut self) -> Result<Option<Value>> {
        if self.walking {
            if let Some(payload) = self.walk.next()? {
                return Ok(Some(payload));
            }
            self.walking = false;
        }
        if self.overview_sent {
            return Ok(None);
        }
        self.overview_sent = true;
        Ok(Some(venues_payload()))
    }
    fn accept(&mut self, response: Value) -> Result<()> {
        if self.walking {
            return self.walk.accept(response);
        }
        if response.get("venues").and_then(Value::as_array).is_none() {
            return Err(Error::UnexpectedResponse(
                "outcomeVenuesOverview did not return a venues list".into(),
            ));
        }
        self.overview = Some(response);
        Ok(())
    }
    fn finish(self) -> Result<Value> {
        let overview = self
            .overview
            .ok_or_else(|| Error::UnexpectedResponse("no outcomeVenuesOverview response".into()))?;
        let pages = self.walk.finish()?;
        if self.complete {
            complete_outcome_meta(&self.venue, &pages, &overview).ok_or_else(|| {
                Error::Incomplete("registeredOutcomes held a row outcomeMeta cannot hold".into())
            })
        } else {
            Ok(render_outcome_meta(&self.venue, &pages, &overview))
        }
    }
}

/// One `search` page, then the members of every question it lists.
pub(crate) struct OutcomeMetaSince {
    venue: String,
    since: Option<i64>,
    search: Option<Value>,
    members: Vec<Value>,
    pages: Vec<Value>,
    unprovable: bool,
}

pub(crate) fn outcome_meta_since(
    venue: &str,
    search: &str,
    registered_since: Option<i64>,
) -> OutcomeMetaSince {
    let mut payload = outcomes_list_payload("registeredOutcomes", Some(venue), OUTCOMES_PAGE_LIMIT);
    payload["search"] = Value::from(search);
    OutcomeMetaSince {
        venue: venue.to_string(),
        since: registered_since,
        search: Some(payload),
        members: Vec::new(),
        pages: Vec::new(),
        unprovable: false,
    }
}

impl Plan for OutcomeMetaSince {
    type Output = Option<Value>;
    fn kind(&self) -> &'static str {
        "registeredOutcomes"
    }
    fn next(&mut self) -> Result<Option<Value>> {
        if let Some(search) = self.search.take() {
            return Ok(Some(search));
        }
        Ok(self.members.pop())
    }
    fn accept(&mut self, page: Value) -> Result<()> {
        if page.get("outcomes").and_then(Value::as_array).is_none() {
            return Err(Error::UnexpectedResponse(
                "registeredOutcomes did not return an outcomes list".into(),
            ));
        }
        if self.pages.is_empty() {
            // Only a page that holds every hit proves the match.
            if page.get("hasMore").and_then(Value::as_bool) != Some(false) {
                self.unprovable = true;
                return Ok(());
            }
            let questions: Vec<u64> = page
                .get("questions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|row| row.get("questionId").and_then(Value::as_u64))
                .collect();
            self.members = questions
                .chunks(OUTCOMES_PAGE_LIMIT)
                .rev()
                .map(|ids| json!({"type": "registeredOutcomesById", "question_ids": ids}))
                .collect();
        }
        self.pages.push(page);
        Ok(())
    }
    fn finish(self) -> Result<Option<Value>> {
        if self.unprovable {
            return Ok(None);
        }
        Ok(render_since(&self.venue, &self.pages, self.since))
    }
}

pub(crate) fn settled_outcome(outcome: u64) -> Single<Value> {
    Single::new(
        "settledOutcomesById",
        json!({"type": "settledOutcomesById", "outcome_ids": [outcome]}),
        move |body| {
            if body.get("outcomes").and_then(Value::as_array).is_none() {
                return Err(Error::UnexpectedResponse(
                    "settledOutcomesById did not return an outcomes list".into(),
                ));
            }
            Ok(render_settled_outcome(outcome, &body))
        },
    )
}
