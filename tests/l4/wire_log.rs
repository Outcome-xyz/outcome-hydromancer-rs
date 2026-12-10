//! Check credential safety with a process-wide WebSocket dependency logger.

use outcome_hydromancer_rs::books::L4BookRequest;
use outcome_hydromancer_rs::network::ws_connect_url;
use outcome_hydromancer_rs::ws::{Connector, Error, L4Config, L4Session, TungsteniteConnector};
use tokio::net::TcpListener;

struct WireLogger;

impl log::Log for WireLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target().starts_with("tungstenite::")
    }

    fn log(&self, record: &log::Record<'_>) {
        assert!(
            !self.enabled(record.metadata()),
            "unsafe dependency wire log"
        );
    }

    fn flush(&self) {}
}

#[tokio::test]
async fn refuses_to_send_credentials_when_wire_logging_is_enabled() {
    log::set_logger(&WireLogger).unwrap();
    log::set_max_level(log::LevelFilter::Trace);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let key = "mock-socket-key";
    let mut connector = TungsteniteConnector::default();

    let result = L4Session::connect(
        &mut connector,
        &ws_url,
        key.into(),
        &L4BookRequest::new(["#1", "#2"]).unwrap(),
        None,
        L4Config::default(),
    )
    .await;
    assert!(matches!(result, Err(Error::WireLogging)));

    let url = ws_connect_url(&ws_url, key, None, None);
    let result = connector.connect(&url).await;
    assert!(matches!(result, Err(Error::WireLogging)));
}
