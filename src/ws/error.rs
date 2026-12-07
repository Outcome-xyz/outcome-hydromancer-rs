use crate::messages::CoinSetError;

/// Transport and protocol failures. Server-sent `error` messages are not
/// errors here; they surface as events so the stream keeps running.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("WebSocket: {0}")]
    /// The socket failed.
    Transport(#[from] tokio_tungstenite::tungstenite::Error),

    #[error("JSON: {0}")]
    /// A server message that is not valid JSON or not a known shape.
    Json(#[from] serde_json::Error),

    #[error("protocol: {0}")]
    /// The server broke the documented protocol.
    Protocol(String),

    #[error("connection closed{}", closed_reason(.0.as_deref()))]
    /// The connection closed, with the close frame's code and reason when sent.
    Closed(Option<String>),

    #[error("timed out waiting for {0}")]
    /// A wait timed out; names what was awaited.
    Timeout(&'static str),

    #[error("disable tungstenite wire logging before opening an authenticated L4 session")]
    /// The application logger enables dependency logs that can expose credentials.
    WireLogging,

    #[error("{0}")]
    /// A coin set was rejected before it was sent.
    Coins(#[from] CoinSetError),
}

fn closed_reason(reason: Option<&str>) -> String {
    match reason {
        Some(reason) => format!(": {reason}"),
        None => String::new(),
    }
}

/// `Result` with the WebSocket [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
