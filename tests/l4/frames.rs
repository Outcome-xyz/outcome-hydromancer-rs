//! Shared recorded and synthetic application payloads for the L4 checks.

use outcome_hydromancer_rs::books::L4BookRequest;
use serde_json::{Value, json};

pub(super) const REAL_L4: &str = include_str!("../fixtures/l4/updates_mainnet_2026-11-26.jsonl");
pub(super) const COINS: [&str; 2] = ["#459130", "#459131"];

pub(super) fn scope() -> L4BookRequest {
    L4BookRequest::new(COINS).unwrap()
}

pub(super) fn book() -> &'static str {
    REAL_L4.lines().nth(2).unwrap()
}

pub(super) fn price(seq: u64) -> String {
    json!({
        "type":"perpPrices","channel":"perpPrices","seq":seq,"cursor":"price:opaque+/==",
        "data":{"height":42,"timestamp":1795704813099u64,"prices":[{
            "time":1795704813099u64,"blockNumber":42,"dex":"hyperliquid","coin":"BTC","markPx":"78340.00"
        }]}
    }).to_string()
}

// These excerpts omit blocks. Use synthetic sequences and heights only
// to test dispatch of the recorded diffs, never to establish continuity.
pub(super) fn synthetic_sequence() -> Vec<Vec<u8>> {
    REAL_L4
        .lines()
        .enumerate()
        .map(|(index, line)| {
            if index < 3 {
                return line.as_bytes().to_vec();
            }
            let mut frame: Value = serde_json::from_str(line).unwrap();
            frame["seq"] = json!(index - 1);
            frame["data"]["height"] = json!(1235579701 + index - 2);
            serde_json::to_vec(&frame).unwrap()
        })
        .collect()
}
