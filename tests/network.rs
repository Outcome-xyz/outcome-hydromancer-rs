//! Endpoint URLs and the API key variable.

use outcome_hydromancer_rs::network::*;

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
