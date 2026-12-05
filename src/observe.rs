//! Hooks for the caller's metrics and logs. The crate reports each HTTP
//! attempt and each failed operation; the caller decides where they go.

use std::time::Duration;

/// Outcome of one HTTP attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallResult {
    /// A 2xx response.
    Success,
    /// A non-2xx response other than 429, or a connection failure.
    Error,
    /// The request timed out.
    Timeout,
    /// A 429 response.
    RateLimited,
}

impl CallResult {
    #[must_use]
    /// A stable label for metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Timeout => "timeout",
            Self::RateLimited => "rate_limited",
        }
    }

    #[must_use]
    /// The inverse of [`as_str`](Self::as_str).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "success" => Some(Self::Success),
            "error" => Some(Self::Error),
            "timeout" => Some(Self::Timeout),
            "rate_limited" => Some(Self::RateLimited),
            _ => None,
        }
    }
}

/// Receives the crate's metrics and failure reports. Both methods default to
/// doing nothing; implement the ones you need.
pub trait Observer: Send + Sync {
    /// One HTTP attempt finished.
    fn call(&self, _operation: &'static str, _result: CallResult, _elapsed: Duration) {}

    /// An operation failed after any retries.
    fn failure(&self, _operation: &str, _error: &(dyn std::error::Error + 'static)) {}
}

/// Reports nothing; the default for every client.
pub struct NoopObserver;

impl Observer for NoopObserver {}

#[cfg(test)]
mod tests;
