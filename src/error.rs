#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    FailClosed(String),

    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("HTTP: {0}")]
    Http(#[from] reqwest::Error),
}

impl Error {
    pub fn fail(msg: impl Into<String>) -> Self {
        Self::FailClosed(msg.into())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
