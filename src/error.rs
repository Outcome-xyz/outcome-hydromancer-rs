//! Errors from the HTTP clients (the `client` and `blocking` features).

/// Why an info read failed. Each variant is a distinct cause a caller can
/// branch on; the message carries the detail for logs.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The request was rejected before it was sent: an empty API key, an
    /// out-of-range limit, an empty or inverted time range.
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

    /// The request did not finish within the client's timeout.
    #[error("request timed out")]
    Timeout,

    /// The response body was larger than the client's limit.
    #[error("response larger than {limit} bytes")]
    ResponseTooLarge {
        /// The limit, in bytes.
        limit: u64,
    },

    /// A 2xx response that contradicts the request, such as rows for another
    /// coin or a repeated pagination cursor.
    #[error("unexpected response: {0}")]
    UnexpectedResponse(String),

    /// The result cannot be proven complete: pagination or history
    /// subdivision ran past its bounds, or a row could not be represented.
    /// Returned instead of a partial result.
    #[error("incomplete result: {0}")]
    Incomplete(String),

    /// The upstream response echoed the API key and was withheld.
    #[error("Hydromancer credential echo omitted")]
    CredentialEcho,

    /// A response body that is not the JSON shape the endpoint documents.
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),

    /// The request could not be sent or its response read.
    #[error("HTTP: {0}")]
    Http(reqwest::Error),
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else {
            Self::Http(error.without_url())
        }
    }
}

fn correlation(id: Option<&str>) -> String {
    id.map(|id| format!(" (correlation {id})"))
        .unwrap_or_default()
}

/// `Result` with this crate's HTTP [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
