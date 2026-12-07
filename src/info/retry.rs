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
            Some(wait) => wait.saturating_add(jitter(self.max_jitter)),
            None => BACKOFF_START
                .saturating_mul(2u32.saturating_pow(retries))
                .min(BACKOFF_CAP),
        };
        (elapsed.saturating_add(delay) <= self.budget).then_some(delay)
    }
}

fn retry_after_delay(header: &str) -> Option<Duration> {
    let header = header.trim();
    if let Ok(seconds) = header.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let deadline = httpdate::parse_http_date(header).ok()?;
    Some(
        deadline
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    )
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
    pub retry_after: Option<Duration>,
    pub body_retry_after: Option<Duration>,
    pub correlation_id: Option<String>,
    pub limit: Option<String>,
    pub remaining: Option<String>,
    pub cost: Option<String>,
    pub reset: Option<String>,
    pub known_gap: Option<String>,
    pub body: String,
}

impl HttpFailure {
    pub fn new(status: StatusCode, headers: &HeaderMap, body: &str, key: &str) -> Self {
        let safe = |text: &&str| !crate::network::echoes_key(text.as_bytes(), key);
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .filter(safe)
        };
        let json = serde_json::from_str::<Value>(body).ok();
        Self {
            status,
            retry_after: header("retry-after").and_then(retry_after_delay),
            body_retry_after: json
                .as_ref()
                .and_then(|json| json.get("retryAfterSecs"))
                .and_then(Value::as_u64)
                .map(Duration::from_secs),
            correlation_id: json
                .as_ref()
                .and_then(|json| json.get("correlationId"))
                .and_then(Value::as_str)
                .filter(safe)
                .map(str::to_owned),
            limit: header("x-ratelimit-limit").map(str::to_owned),
            remaining: header("x-ratelimit-remaining").map(str::to_owned),
            cost: header("x-ratelimit-cost").map(str::to_owned),
            reset: header("x-ratelimit-reset").map(str::to_owned),
            known_gap: header("x-hydromancer-known-gap").map(str::to_owned),
            body: if safe(&body) {
                body.chars().take(BODY_LOG_CHARS).collect()
            } else {
                "[REDACTED]".into()
            },
        }
    }

    pub fn log(&self, operation: &str, attempt: u32, retry_in: Option<Duration>) {
        tracing::error!(
            upstream = "hydromancer",
            operation,
            status = self.status.as_u16(),
            attempt,
            retry_in_ms = retry_in.map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
            retry_after = self.retry_after.or(self.body_retry_after).map(|wait| wait.as_secs()),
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
mod tests {
    use reqwest::header::HeaderValue;

    use super::*;

    const NO_JITTER: RateLimitRetry = RateLimitRetry {
        max_retries: 3,
        budget: Duration::from_secs(90),
        max_jitter: Duration::ZERO,
    };

    fn failure(status: u16, headers: &[(&'static str, &str)], body: &str) -> HttpFailure {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            map.insert(*name, HeaderValue::from_str(value).unwrap());
        }
        HttpFailure::new(StatusCode::from_u16(status).unwrap(), &map, body, "")
    }

    #[test]
    fn retry_after_header_wins_over_the_body() {
        let limited = failure(429, &[("retry-after", "7")], r#"{"retryAfterSecs":12}"#);
        assert_eq!(
            NO_JITTER.delay(&limited, 0, Duration::ZERO),
            Some(Duration::from_secs(7))
        );
    }

    #[test]
    fn retry_after_http_date_can_exceed_the_budget() {
        let after = SystemTime::now() + Duration::from_mins(30);
        let date = httpdate::fmt_http_date(after);
        let limited = failure(429, &[("retry-after", &date)], r#"{"retryAfterSecs":0}"#);
        assert_eq!(NO_JITTER.delay(&limited, 0, Duration::ZERO), None);
    }

    #[test]
    fn body_retry_after_is_used_without_the_header() {
        let limited = failure(429, &[], r#"{"retryAfterSecs":12,"correlationId":"AB12"}"#);
        assert_eq!(
            NO_JITTER.delay(&limited, 0, Duration::ZERO),
            Some(Duration::from_secs(12))
        );
        assert_eq!(limited.correlation_id.as_deref(), Some("AB12"));
    }

    #[test]
    fn without_guidance_backoff_doubles_from_one_second_to_thirty() {
        let limited = failure(429, &[], "rate limit exceeded");
        let wide = RateLimitRetry {
            max_retries: 10,
            ..NO_JITTER
        };
        let delays: Vec<_> = (0..7)
            .map(|retries| wide.delay(&limited, retries, Duration::ZERO).unwrap())
            .map(|delay| delay.as_secs())
            .collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30]);
    }

    #[test]
    fn jitter_is_positive_and_bounded() {
        let limited = failure(429, &[("retry-after", "2")], "");
        let delay = RateLimitRetry::default()
            .delay(&limited, 0, Duration::ZERO)
            .unwrap();
        assert!(delay >= Duration::from_secs(2) && delay < Duration::from_secs(3));
    }

    #[test]
    fn only_429_is_retried() {
        for status in [400, 401, 500, 502, 503] {
            let failed = failure(status, &[("retry-after", "1")], "");
            assert_eq!(
                NO_JITTER.delay(&failed, 0, Duration::ZERO),
                None,
                "{status}"
            );
        }
    }

    #[test]
    fn none_never_retries() {
        let limited = failure(429, &[("retry-after", "0")], "");
        assert_eq!(
            RateLimitRetry::none().delay(&limited, 0, Duration::ZERO),
            None
        );
    }

    #[test]
    fn retries_stop_at_the_maximum_and_the_budget() {
        let limited = failure(429, &[("retry-after", "10")], "");
        assert_eq!(NO_JITTER.delay(&limited, 3, Duration::ZERO), None);
        assert_eq!(NO_JITTER.delay(&limited, 0, Duration::from_secs(81)), None);
        assert!(
            NO_JITTER
                .delay(&limited, 0, Duration::from_secs(80))
                .is_some()
        );
    }

    #[test]
    fn error_names_status_correlation_and_body() {
        let limited = failure(
            429,
            &[],
            r#"{"error":"Rate limit exceeded","correlationId":"AB12"}"#,
        );
        let text = limited.into_error().to_string();
        assert!(text.contains("429"), "{text}");
        assert!(text.contains("correlation AB12"), "{text}");
        assert!(text.contains("Rate limit exceeded"), "{text}");
    }
}
