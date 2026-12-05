#![allow(dead_code)] // Each test program uses a different subset.
//! Recorded Hydromancer and Hyperliquid responses under `tests/fixtures/`.
//! Shared by the unit tests (`src/`) and the integration tests.

use std::path::PathBuf;

/// The text of `tests/fixtures/<name>`.
pub fn fixture(name: &str) -> String {
    let path: PathBuf = [env!("CARGO_MANIFEST_DIR"), "tests", "fixtures", name]
        .iter()
        .collect();
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("fixture {}: {error}", path.display()))
}

/// `tests/fixtures/<name>`, parsed as JSON.
pub fn fixture_json(name: &str) -> serde_json::Value {
    serde_json::from_str(&fixture(name))
        .unwrap_or_else(|error| panic!("fixture {name} is not JSON: {error}"))
}
