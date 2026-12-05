//! Errors from the HTTP clients (the `client` and `blocking` features).

/// Why an info request failed. Each variant is a distinct cause a caller can
/// branch on; the message carries the detail for logs.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The request was rejected before it was sent: an empty or oversized id
    /// list, an out-of-range limit, an empty API key.
    #[error("invalid request: {0}")]
    InvalidRequest(String),

    /// Hydromancer answered with a non-2xx status, after any rate-limit
    /// retries. `body` is truncated for logging.
    #[error("Hydromancer info HTTP {status}{}: {body}", correlation(.correlation_id.as_deref()))]
    Status {
        /// The HTTP status of the last attempt.
        status: reqwest::StatusCode,
        /// The `correlationId` from the error body, for Hydromancer support.
        correlation_id: Option<String>,
        /// The start of the response body.
        body: String,
    },

    /// A 2xx response that does not have the documented shape.
    #[error("unexpected response: {0}")]
    UnexpectedResponse(String),

    /// The result cannot be proven complete: pagination or history
    /// subdivision ran past its bounds, or a row could not be represented.
    /// Returned instead of a partial result.
    #[error("incomplete result: {0}")]
    Incomplete(String),

    /// A response body that is not the JSON the endpoint documents.
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),

    /// The request could not be sent or its response read.
    #[error("HTTP: {0}")]
    Http(#[from] reqwest::Error),
}

fn correlation(id: Option<&str>) -> String {
    id.map(|id| format!(" (correlation {id})"))
        .unwrap_or_default()
}

/// `Result` with this crate's HTTP [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
