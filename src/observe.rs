//! Hooks for the caller's metrics and logs. The clients report each HTTP
//! attempt and each failed read; the caller decides where they go.

use std::time::Duration;

/// How one HTTP attempt ended, coarse enough for a metric label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CallResult {
    /// A 2xx response.
    Success,
    /// A non-2xx response other than 429, or a connection failure.
    Failed,
    /// The request timed out.
    Timeout,
    /// A 429 response.
    RateLimited,
}

impl CallResult {
    /// A stable lowercase label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Timeout => "timeout",
            Self::RateLimited => "rate_limited",
        }
    }
}

/// One finished HTTP attempt.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Call<'a> {
    /// The `/info` request type, such as `registeredOutcomes`.
    pub kind: &'a str,
    /// How the attempt ended.
    pub result: CallResult,
    /// Wall time from sending the request to reading the whole response.
    pub elapsed: Duration,
}

#[cfg(any(feature = "client", feature = "blocking", test))]
impl<'a> Call<'a> {
    pub(crate) fn new(kind: &'a str, result: CallResult, elapsed: Duration) -> Self {
        Self {
            kind,
            result,
            elapsed,
        }
    }
}

/// Receives the clients' metrics and failure reports. Both methods default to
/// doing nothing; implement the ones you need.
pub trait Observer: Send + Sync {
    /// One HTTP attempt finished. A rate-limited request that is retried
    /// reports each attempt.
    fn on_call(&self, _call: &Call<'_>) {}

    /// A read failed after any retries. `kind` is the `/info` request type.
    fn on_failure(&self, _kind: &str, _error: &(dyn std::error::Error + 'static)) {}
}

/// Reports nothing; the default for every client.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopObserver;

impl Observer for NoopObserver {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_result_labels_are_pinned() {
        let all = [
            (CallResult::Success, "success"),
            (CallResult::Failed, "failed"),
            (CallResult::Timeout, "timeout"),
            (CallResult::RateLimited, "rate_limited"),
        ];
        for (result, label) in all {
            assert_eq!(result.as_str(), label);
        }
    }

    #[test]
    fn the_default_observer_ignores_everything() {
        let observer = NoopObserver;
        observer.on_call(&Call::new(
            "outcomeVenuesOverview",
            CallResult::Success,
            Duration::ZERO,
        ));
        observer.on_failure("outcomeVenuesOverview", &std::io::Error::other("down"));
    }
}
