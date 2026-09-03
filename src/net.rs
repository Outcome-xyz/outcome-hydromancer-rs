/// The single source of Hydromancer endpoint URLs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Network {
    Mainnet,
    Testnet,
}

impl Network {
    pub fn name(self) -> &'static str {
        match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
        }
    }

    pub fn api_base(self) -> &'static str {
        match self {
            Self::Mainnet => "https://api.hydromancer.xyz",
            Self::Testnet => "https://api-testnet.hydromancer.xyz",
        }
    }

    pub fn info_url(self) -> String {
        format!("{}/info", self.api_base())
    }

    /// WebSocket endpoint without credentials; see [`ws_connect_url`].
    pub fn ws_url(self) -> String {
        ws_url_from_api_base(self.api_base())
    }
}

/// Derive the WebSocket endpoint from an HTTP API base, so a deployment that
/// pins `hydromancer_url` needs no second setting.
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
/// The cursor is opaque and passed through verbatim (percent-encoded).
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
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ws_urls_per_network() {
        assert_eq!(Network::Mainnet.ws_url(), "wss://api.hydromancer.xyz/ws");
        assert_eq!(
            Network::Testnet.ws_url(),
            "wss://api-testnet.hydromancer.xyz/ws"
        );
    }

    #[test]
    fn api_base_to_ws_url() {
        assert_eq!(
            ws_url_from_api_base("https://api.hydromancer.xyz/"),
            "wss://api.hydromancer.xyz/ws"
        );
        assert_eq!(
            ws_url_from_api_base("http://localhost:8080"),
            "ws://localhost:8080/ws"
        );
    }

    #[test]
    fn connect_url_encodes_resume_params() {
        let url = ws_connect_url("wss://h/ws", "k+y", None, None);
        assert_eq!(url, "wss://h/ws?token=k%2By");
        let url = ws_connect_url(
            "wss://h/ws",
            "key",
            Some("sess-1"),
            Some("500:1706123456789"),
        );
        assert_eq!(
            url,
            "wss://h/ws?token=key&sessionId=sess-1&cursor=500%3A1706123456789"
        );
    }
}
