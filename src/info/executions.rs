//! Single-page time-range reads for executions.

use serde::Deserialize;
use serde_json::{Value, json};

use super::RawResponse;
use crate::error::{Error, Result};

/// One `tradesByTime` or `fillsByTime` request. Times are Unix milliseconds
/// and the end bound is inclusive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionHistoryRequest {
    /// Coin, including the `#` for an outcome side.
    pub coin: String,
    /// First page's starting time. Omitted on the wire when using a cursor.
    pub start_time: i64,
    /// Last time to include on any page.
    pub end_time: i64,
    /// Requested maximum rows in one page.
    pub limit: usize,
    /// Opaque continuation token from the previous page.
    pub cursor: Option<String>,
}

impl ExecutionHistoryRequest {
    /// Read the first page of a time range.
    #[must_use]
    pub fn new(coin: impl Into<String>, start_time: i64, end_time: i64, limit: usize) -> Self {
        Self {
            coin: coin.into(),
            start_time,
            end_time,
            limit,
            cursor: None,
        }
    }

    /// Read the next page, sending the token as supplied.
    #[must_use]
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    pub(super) fn payload(&self, kind: &str) -> Result<Value> {
        if self.coin.trim().is_empty()
            || self.start_time > self.end_time
            || self.limit == 0
            || self.cursor.as_deref() == Some("")
        {
            return Err(Error::InvalidRequest(
                "invalid execution history range, coin, limit, or cursor".into(),
            ));
        }
        let mut payload = json!({
            "type": kind, "coin": self.coin, "endTime": self.end_time, "limit": self.limit,
        });
        if let Some(cursor) = &self.cursor {
            payload["cursor"] = json!(cursor);
        } else {
            payload["startTime"] = json!(self.start_time);
        }
        Ok(payload)
    }

    /// Decode one trades receipt. The server supplies the next cursor.
    ///
    /// # Errors
    ///
    /// A non-success status, malformed page, limit overrun, or missing or
    /// repeated continuation token fails the decode.
    pub fn decode_trades(&self, receipt: &RawResponse) -> Result<ExecutionPage> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire {
            trades: Vec<Value>,
            has_more: bool,
            cursor: Option<String>,
        }
        let page: Wire = serde_json::from_slice(receipt.success_body()?)?;
        let cursor = if page.has_more {
            Some(page.cursor.ok_or_else(invalid_cursor)?)
        } else {
            None
        };
        self.page(page.trades, cursor)
    }

    /// Decode a fills receipt. For the bare-array response, a full page
    /// continues from the final row's `time_txIndex` token. Pass the
    /// resulting token back verbatim.
    ///
    /// # Errors
    ///
    /// As [`Self::decode_trades`]. A full array also fails when the boundary
    /// tuple is missing or shared by multiple rows.
    pub fn decode_fills(&self, receipt: &RawResponse) -> Result<ExecutionPage> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Bare(Vec<Value>),
            #[serde(rename_all = "camelCase")]
            Page {
                fills: Vec<Value>,
                has_more: bool,
                cursor: Option<String>,
            },
        }
        let (rows, cursor) = match serde_json::from_slice(receipt.success_body()?)? {
            Wire::Page {
                fills,
                has_more,
                cursor,
            } => (
                fills,
                if has_more {
                    Some(cursor.ok_or_else(invalid_cursor)?)
                } else {
                    None
                },
            ),
            Wire::Bare(rows) => {
                let cursor = if rows.len() == self.limit
                    && let Some(last) = rows.last()
                {
                    let (time, tx) = fill_position(last).ok_or_else(invalid_cursor)?;
                    if rows[..rows.len() - 1]
                        .iter()
                        .any(|row| fill_position(row) == Some((time, tx)))
                    {
                        return Err(Error::Incomplete(
                            "fillsByTime boundary has multiple rows with the same time and txIndex"
                                .into(),
                        ));
                    }
                    Some(format!("{time}_{tx}"))
                } else {
                    None
                };
                (rows, cursor)
            }
        };
        self.page(rows, cursor)
    }

    fn page(&self, rows: Vec<Value>, next_cursor: Option<String>) -> Result<ExecutionPage> {
        if rows.len() > self.limit {
            return Err(Error::UnexpectedResponse(
                "execution page exceeds requested row limit".into(),
            ));
        }
        if next_cursor
            .as_ref()
            .is_some_and(|next| next.is_empty() || Some(next) == self.cursor.as_ref())
        {
            return Err(invalid_cursor());
        }
        Ok(ExecutionPage { rows, next_cursor })
    }
}

/// One decoded execution page. Keep the receipt separately for exact bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionPage {
    /// Execution rows in wire order.
    pub rows: Vec<Value>,
    /// Token to request the next page, when the response indicates continuation.
    pub next_cursor: Option<String>,
}

fn invalid_cursor() -> Error {
    Error::UnexpectedResponse("missing, empty, or repeated execution cursor".into())
}

fn fill_position(row: &Value) -> Option<(i64, u64)> {
    Some((row.get("time")?.as_i64()?, row.get("txIndex")?.as_u64()?))
}

pub(super) fn order_status_payload(user: &str, oid: u64) -> Result<Value> {
    if !crate::books::valid_user(user) || oid == 0 {
        return Err(Error::InvalidRequest("invalid order lookup".into()));
    }
    Ok(json!({"type":"orderStatusByOid","user":user,"oid":oid}))
}

impl RawResponse {
    /// Decode an `orderStatusByOid` receipt. A null result means the index
    /// has no record. The response does not echo the requested user.
    ///
    /// # Errors
    ///
    /// Rejects unsuccessful receipts, malformed data or a different order ID.
    pub fn order_status(&self) -> Result<Option<crate::executions::OrderStatus<'_>>> {
        use crate::books::valid_decimal;
        let body = self.success_body()?;
        let request: Value = serde_json::from_slice(&self.request)?;
        if request["type"] != "orderStatusByOid" || request["oid"].as_u64().is_none_or(|id| id == 0)
        {
            return Err(Error::InvalidRequest(
                "expected orderStatusByOid by ID".into(),
            ));
        }
        let status: Option<crate::executions::OrderStatus<'_>> = serde_json::from_slice(body)?;
        if let Some(row) = &status {
            let order = &row.order;
            if order.oid != request["oid"]
                || order.coin.is_empty()
                || row.status.is_empty()
                || !valid_decimal(order.limit_px, true)
                || !valid_decimal(order.orig_sz, false)
                || !valid_decimal(order.sz, true)
            {
                return Err(Error::UnexpectedResponse(
                    "invalid order status or mismatched order ID".into(),
                ));
            }
        }
        Ok(status)
    }
}
