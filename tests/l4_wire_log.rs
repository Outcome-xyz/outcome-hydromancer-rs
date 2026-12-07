//! Check credential safety with a process-wide WebSocket dependency logger.

#![cfg(feature = "ws")]

use outcome_hydromancer_rs::books::L4BookRequest;
use outcome_hydromancer_rs::ws::{Error, L4Config, L4Session, TungsteniteConnector};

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
    let result = L4Session::connect(
        &mut TungsteniteConnector::default(),
        "ws://localhost:1/ws",
        "mock-socket-key".into(),
        &L4BookRequest::new(["#1", "#2"]).unwrap(),
        None,
        L4Config::default(),
    )
    .await;
    assert!(matches!(result, Err(Error::WireLogging)));
}
