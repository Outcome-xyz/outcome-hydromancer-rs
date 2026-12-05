//! Non-2xx `/info` responses: what Hydromancer reported, how it is logged,
//! and the documented 429 retry rule
//! (docs.hydromancer.xyz/readme/rest-api/rate-limits-and-user-limits).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::StatusCode;
use reqwest::header::HeaderMap;
use serde_json::Value;

use crate::error::Error;

const BODY_LOG_CHARS: usize = 300;
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_CAP: Duration = Duration::from_secs(30);

/// Retry 429s only: honour `Retry-After`, else the body's `retryAfterSecs`,
/// else exponential backoff; a wait that does not fit the budget fails now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimitRetry {
    /// Retries after the first attempt.
    pub max_retries: u32,
    /// Total time, from the first attempt, that retries may wait for.
    pub budget: Duration,
    /// Upper bound of the positive jitter added to server guidance.
    pub max_jitter: Duration,
}

impl Default for RateLimitRetry {
    /// The Hydromancer SDK defaults.
    fn default() -> Self {
        Self {
            max_retries: 3,
            budget: Duration::from_secs(90),
            max_jitter: Duration::from_secs(1),
        }
    }
}

impl RateLimitRetry {
    /// No retries: for callers with their own fallback.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            max_retries: 0,
            budget: Duration::ZERO,
            max_jitter: Duration::ZERO,
        }
    }

    /// How long to wait before retry number `retries + 1`, or `None` when
    /// the failure is not retryable or the wait does not fit the budget.
    pub(crate) fn delay(
        &self,
        failure: &HttpFailure,
        retries: u32,
        elapsed: Duration,
    ) -> Option<Duration> {
        if failure.status != StatusCode::TOO_MANY_REQUESTS || retries >= self.max_retries {
            return None;
        }
        let delay = match failure.retry_after.or(failure.body_retry_after) {
            Some(secs) => Duration::from_secs(secs) + jitter(self.max_jitter),
            None => BACKOFF_START
                .saturating_mul(2u32.saturating_pow(retries))
                .min(BACKOFF_CAP),
        };
        (elapsed + delay <= self.budget).then_some(delay)
    }
}

fn jitter(max: Duration) -> Duration {
    let max_nanos = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
    if max_nanos == 0 {
        return Duration::ZERO;
    }
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |now| u64::from(now.subsec_nanos()));
    Duration::from_nanos(seed % max_nanos)
}

/// One non-2xx response with the rate-limit headers and body fields
/// Hydromancer documents.
#[derive(Debug)]
pub(crate) struct HttpFailure {
    pub status: StatusCode,
    pub retry_after: Option<u64>,
    pub body_retry_after: Option<u64>,
    pub correlation_id: Option<String>,
    pub limit: Option<String>,
    pub remaining: Option<String>,
    pub cost: Option<String>,
    pub reset: Option<String>,
    pub known_gap: Option<String>,
    pub body: String,
}

impl HttpFailure {
    pub fn new(status: StatusCode, headers: &HeaderMap, body: &str) -> Self {
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        let json = serde_json::from_str::<Value>(body).ok();
        Self {
            status,
            retry_after: header("retry-after").and_then(|value| value.trim().parse().ok()),
            body_retry_after: json
                .as_ref()
                .and_then(|json| json.get("retryAfterSecs"))
                .and_then(Value::as_u64),
            correlation_id: json
                .as_ref()
                .and_then(|json| json.get("correlationId"))
                .and_then(Value::as_str)
                .map(str::to_string),
            limit: header("x-ratelimit-limit"),
            remaining: header("x-ratelimit-remaining"),
            cost: header("x-ratelimit-cost"),
            reset: header("x-ratelimit-reset"),
            known_gap: header("x-hydromancer-known-gap"),
            body: body.chars().take(BODY_LOG_CHARS).collect(),
        }
    }

    pub fn log(&self, operation: &str, attempt: u32, retry_in: Option<Duration>) {
        tracing::error!(
            upstream = "hydromancer",
            operation,
            status = self.status.as_u16(),
            attempt,
            retry_in_ms = retry_in.map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
            retry_after = self.retry_after.or(self.body_retry_after),
            correlation_id = self.correlation_id.as_deref(),
            ratelimit_limit = self.limit.as_deref(),
            ratelimit_remaining = self.remaining.as_deref(),
            ratelimit_cost = self.cost.as_deref(),
            ratelimit_reset = self.reset.as_deref(),
            known_gap = self.known_gap.as_deref(),
            body = %self.body,
            "hydromancer.http_error"
        );
    }

    pub fn into_error(self) -> Error {
        Error::Status {
            status: self.status,
            correlation_id: self.correlation_id,
            body: self.body,
        }
    }
}

#[cfg(test)]
mod tests;
