//! Price history that is complete or an error. A page that comes back full
//! may be truncated, so its range is split in two and each half fetched,
//! with a one-millisecond overlap so the endpoints' undocumented bound
//! inclusivity cannot drop a row. Splitting is bounded in depth and in
//! requests; past either bound the read fails.

use serde_json::Value;

use super::Plan;
use crate::error::{Error, Result};
use crate::prices::{
    OraclePriceHistoryRequest, OraclePriceRow, PRICE_HISTORY_ROW_LIMIT, PerpPriceHistoryPage,
    PerpPriceHistoryRequest, PerpPriceRow, PriceHistory,
};

const MAX_DEPTH: usize = 24;
const REQUEST_BUDGET: usize = 64;

/// What the splitting engine needs from a price-history request.
pub(crate) trait Ranged: Clone {
    type Row;
    const KIND: &'static str;
    fn coin(&self) -> &str;
    fn start(&self) -> i64;
    fn end(&self) -> Option<i64>;
    fn limit(&self) -> usize;
    /// The same request over `[start, end]`.
    fn with_range(&self, start: i64, end: i64) -> Self;
    fn payload(&self) -> Value;
    /// A page's rows and, when reported, Hydromancer's indexed tip.
    fn decode(value: Value) -> Result<(Vec<Self::Row>, Option<i64>)>;
    fn row_coin(row: &Self::Row) -> &str;
}

impl Ranged for PerpPriceHistoryRequest {
    type Row = PerpPriceRow;
    const KIND: &'static str = "perpPriceHistoryByTime";
    fn coin(&self) -> &str {
        &self.coin
    }
    fn start(&self) -> i64 {
        self.start_time
    }
    fn end(&self) -> Option<i64> {
        self.end_time
    }
    fn limit(&self) -> usize {
        self.limit.unwrap_or(PRICE_HISTORY_ROW_LIMIT)
    }
    fn with_range(&self, start: i64, end: i64) -> Self {
        let mut request = self.clone();
        request.start_time = start;
        request.end_time = Some(end);
        request
    }
    fn payload(&self) -> Value {
        PerpPriceHistoryRequest::payload(self, true)
    }
    fn decode(value: Value) -> Result<(Vec<PerpPriceRow>, Option<i64>)> {
        Ok(serde_json::from_value::<PerpPriceHistoryPage>(value)?.into_parts())
    }
    fn row_coin(row: &PerpPriceRow) -> &str {
        &row.coin
    }
}

impl Ranged for OraclePriceHistoryRequest {
    type Row = OraclePriceRow;
    const KIND: &'static str = "oraclePriceHistoryByTime";
    fn coin(&self) -> &str {
        &self.coin
    }
    fn start(&self) -> i64 {
        self.start_time
    }
    fn end(&self) -> Option<i64> {
        Some(self.end_time)
    }
    fn limit(&self) -> usize {
        PRICE_HISTORY_ROW_LIMIT
    }
    fn with_range(&self, start: i64, end: i64) -> Self {
        let mut request = self.clone();
        request.start_time = start;
        request.end_time = end;
        request
    }
    fn payload(&self) -> Value {
        OraclePriceHistoryRequest::payload(self)
    }
    fn decode(value: Value) -> Result<(Vec<OraclePriceRow>, Option<i64>)> {
        Ok((serde_json::from_value(value)?, None))
    }
    fn row_coin(row: &OraclePriceRow) -> &str {
        &row.coin
    }
}

pub(crate) fn perp_history(request: &PerpPriceHistoryRequest) -> History<PerpPriceHistoryRequest> {
    History::new(request)
}

pub(crate) fn oracle_history(
    request: &OraclePriceHistoryRequest,
) -> History<OraclePriceHistoryRequest> {
    History::new(request)
}

#[derive(Debug, Clone)]
pub(crate) struct Range<Q> {
    pub(crate) request: Q,
    pub(crate) depth: usize,
}

/// The splitting engine. Ranges are fetched depth first, left half before
/// right, so rows come out in time order.
#[derive(Debug)]
pub(crate) struct History<Q: Ranged> {
    pending: Vec<Range<Q>>,
    in_flight: Option<Range<Q>>,
    rows: Vec<Q::Row>,
    /// The indexed tip each kept (short) page reported.
    indexed_through: Vec<Option<i64>>,
    pub(crate) requests: usize,
    /// End of the newest complete page. Pages complete oldest first, so this
    /// is how far the range is fetched.
    fetched_through_ms: i64,
    start_ms: i64,
    end_ms: Option<i64>,
}

impl<Q: Ranged> History<Q> {
    fn new(request: &Q) -> Self {
        Self {
            pending: vec![Range {
                request: request.clone(),
                depth: 0,
            }],
            in_flight: None,
            rows: Vec::new(),
            indexed_through: Vec::new(),
            requests: 0,
            fetched_through_ms: request.start(),
            start_ms: request.start(),
            end_ms: request.end(),
        }
    }

    /// The range of the request `next` returned last.
    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> Option<&Range<Q>> {
        self.in_flight.as_ref()
    }

    fn subdivide(&mut self, range: Range<Q>, rows: usize, limit: usize) -> Result<()> {
        let request = range.request;
        let start = request.start();
        let end = request.end().ok_or_else(|| {
            Error::Incomplete(format!(
                "{} for {} returned {rows} rows (limit {limit}); an unbounded range cannot be split",
                Q::KIND,
                request.coin(),
            ))
        })?;
        let span = end.checked_sub(start).ok_or_else(|| {
            Error::InvalidRequest("history range overflows the supported timestamp range".into())
        })?;
        let midpoint = start + span / 2;
        if midpoint <= start || midpoint >= end {
            return Err(Error::Incomplete(
                "history row limit reached in an indivisible interval".into(),
            ));
        }
        // Pushed right first so the left half is fetched first.
        self.pending.push(Range {
            request: request.with_range(midpoint - 1, end),
            depth: range.depth + 1,
        });
        self.pending.push(Range {
            request: request.with_range(start, midpoint + 1),
            depth: range.depth + 1,
        });
        Ok(())
    }
}

impl<Q: Ranged> Plan for History<Q> {
    type Output = PriceHistory<Q::Row>;

    fn kind(&self) -> &'static str {
        Q::KIND
    }

    fn next(&mut self) -> Result<Option<Value>> {
        let Some(range) = self.pending.pop() else {
            return Ok(None);
        };
        let limit = range.request.limit();
        if limit == 0 || limit > PRICE_HISTORY_ROW_LIMIT {
            return Err(Error::InvalidRequest(format!(
                "{} limit must be between 1 and {PRICE_HISTORY_ROW_LIMIT}",
                Q::KIND
            )));
        }
        if range
            .request
            .end()
            .is_some_and(|end| end <= range.request.start())
        {
            return Err(Error::InvalidRequest(format!(
                "{} range ends at or before its start",
                Q::KIND
            )));
        }
        if range.depth > MAX_DEPTH || self.requests >= REQUEST_BUDGET {
            return Err(Error::Incomplete(
                "history completeness could not be proven within bounded subdivision".into(),
            ));
        }
        self.requests += 1;
        let payload = range.request.payload();
        self.in_flight = Some(range);
        Ok(Some(payload))
    }

    fn accept(&mut self, response: Value) -> Result<()> {
        let range = self.in_flight.take().ok_or_else(|| {
            Error::UnexpectedResponse("history response without a request".into())
        })?;
        let (rows, indexed_tip) = Q::decode(response)?;
        if let Some(row) = rows
            .iter()
            .find(|row| Q::row_coin(row) != range.request.coin())
        {
            return Err(Error::UnexpectedResponse(format!(
                "{} coin mismatch: requested {}, got {}",
                Q::KIND,
                range.request.coin(),
                Q::row_coin(row)
            )));
        }
        let limit = range.request.limit();
        if rows.len() >= limit {
            // A full page reports its last row, a cursor: it proves nothing
            // about how far Hydromancer has indexed.
            return self.subdivide(range, rows.len(), limit);
        }
        self.indexed_through.push(indexed_tip);
        self.rows.extend(rows);
        if let Some(end) = range.request.end() {
            self.fetched_through_ms = self.fetched_through_ms.max(end);
        }
        Ok(())
    }

    /// Proven only through the oldest kept page's indexed tip, and not at all
    /// if any kept page omitted it.
    fn finish(self) -> Result<PriceHistory<Q::Row>> {
        let observed_through_ms = self
            .indexed_through
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .and_then(|times| times.into_iter().min());
        Ok(PriceHistory {
            rows: self.rows,
            observed_through_ms,
        })
    }

    fn progress(&self) -> Option<u8> {
        let end = self.end_ms?;
        let span = end.saturating_sub(self.start_ms).max(1);
        let done = self.fetched_through_ms.saturating_sub(self.start_ms);
        u8::try_from((done.saturating_mul(100) / span).clamp(0, 100)).ok()
    }
}

#[cfg(test)]
mod tests;
