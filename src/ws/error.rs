use crate::types::CoinSetError;

/// Transport and protocol failures. Server-sent `error` messages are not
/// errors here; they surface as events so the stream keeps running.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("WebSocket: {0}")]
    Transport(#[from] tokio_tungstenite::tungstenite::Error),

    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("protocol: {0}")]
    Protocol(String),

    #[error("connection closed{}", closed_reason(.0))]
    Closed(Option<String>),

    #[error("timed out waiting for {0}")]
    Timeout(&'static str),

    #[error("{0}")]
    Coins(#[from] CoinSetError),
}

fn closed_reason(reason: &Option<String>) -> String {
    match reason {
        Some(reason) => format!(": {reason}"),
        None => String::new(),
    }
}

pub type Result<T> = std::result::Result<T, Error>;
