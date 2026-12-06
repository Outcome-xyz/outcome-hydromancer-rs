//! Hydromancer endpoint URLs.

/// Which Hydromancer deployment to read: the single source of endpoint URLs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Network {
    /// Hyperliquid mainnet data.
    Mainnet,
    /// Hyperliquid testnet data.
    Testnet,
}

impl Network {
    #[must_use]
    /// `mainnet` or `testnet`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
        }
    }

    #[must_use]
    /// HTTP API base URL, without a trailing slash.
    pub fn api_base(self) -> &'static str {
        match self {
            Self::Mainnet => "https://api.hydromancer.xyz",
            Self::Testnet => "https://api-testnet.hydromancer.xyz",
        }
    }

    #[must_use]
    /// The `/info` endpoint.
    pub fn info_url(self) -> String {
        format!("{}/info", self.api_base())
    }

    /// WebSocket endpoint without credentials; the `ws` supervisors add the key.
    #[must_use]
    pub fn ws_url(self) -> String {
        ws_url_from_api_base(self.api_base())
    }
}

/// The environment variable that holds the Hydromancer API key, by convention.
/// [`api_key_from_env`] reads it, and so does `from_env` on both clients.
pub const API_KEY_ENV: &str = "HYDROMANCER_API_KEY";

/// The API key in [`API_KEY_ENV`], or `None` when it is unset, blank or not
/// UTF-8.
#[must_use]
pub fn api_key_from_env() -> Option<String> {
    std::env::var(API_KEY_ENV)
        .ok()
        .filter(|key| !key.trim().is_empty())
}

/// Derive the WebSocket endpoint from an HTTP API base, so a deployment that
/// pins `hydromancer_url` needs no second setting.
#[must_use]
pub fn ws_url_from_api_base(api_base: &str) -> String {
    let base = api_base.trim_end_matches('/');
    let ws_base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        base.to_string()
    };
    format!("{ws_base}/ws")
}

/// Full connect URL: `token` always, `sessionId` and `cursor` when resuming.
/// The supervisors use it; it is public for callers that run their own
/// channel over a `ws::Connector` (the `ws` feature). The URL carries the
/// key: do not log it.
/// The cursor is opaque and passed through verbatim (percent-encoded).
#[must_use]
pub fn ws_connect_url(
    ws_url: &str,
    key: &str,
    session_id: Option<&str>,
    cursor: Option<&str>,
) -> String {
    let mut url = format!("{ws_url}?token={}", percent_encode(key));
    if let Some(session_id) = session_id {
        url.push_str("&sessionId=");
        url.push_str(&percent_encode(session_id));
    }
    if let Some(cursor) = cursor {
        url.push_str("&cursor=");
        url.push_str(&percent_encode(cursor));
    }
    url
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(byte));
            }
            _ => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(char::from(HEX[usize::from(byte >> 4)]));
                out.push(char::from(HEX[usize::from(byte & 0x0F)]));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;
