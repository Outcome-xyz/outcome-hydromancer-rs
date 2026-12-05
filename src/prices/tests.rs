use super::*;

const HIP3_RESPONSE: &str = r#"[
      {
        "time": 1787528956211,
        "blockNumber": 1130393728,
        "dex": "xyz",
        "coin": "xyz:AAOI",
        "oraclePx": "106.88",
        "markPx": "106.97",
        "extPerpPx": "106.88",
        "updateClass": "Deployer"
      },
      {
        "time": 1787528959402,
        "blockNumber": 1130393772,
        "dex": "xyz",
        "coin": "xyz:AAOI",
        "oraclePx": "106.88",
        "markPx": "106.96",
        "extPerpPx": "106.88",
        "updateClass": "Deployer"
      }
    ]"#;

const NATIVE_RESPONSE: &str = r#"[
      {
        "time": 1787528956211,
        "blockNumber": 1130393728,
        "dex": "hyperliquid",
        "coin": "BTC",
        "oraclePx": "108712.00",
        "markPx": "108708.40",
        "extPerpPx": "108709.50"
      },
      {
        "time": 1787528959402,
        "blockNumber": 1130393772,
        "dex": "hyperliquid",
        "coin": "BTC",
        "oraclePx": "108715.00",
        "markPx": "108711.10",
        "extPerpPx": "108712.00"
      }
    ]"#;

#[test]
fn parses_hip3_rows_with_update_class() {
    let rows: Vec<PerpPriceRow> = serde_json::from_str(HIP3_RESPONSE).unwrap();
    assert_eq!(rows.len(), 2);
    let first = &rows[0];
    assert_eq!(first.time, 1787528956211);
    assert_eq!(first.block_number, 1130393728);
    assert_eq!(first.dex, "xyz");
    assert_eq!(first.coin, "xyz:AAOI");
    assert_eq!(first.mark_px, "106.97");
    assert_eq!(first.oracle_px.as_deref(), Some("106.88"));
    assert_eq!(first.ext_perp_px.as_deref(), Some("106.88"));
    assert_eq!(first.update_class.as_deref(), Some("Deployer"));
    assert!(first.extra.is_empty());
    assert_eq!(rows[1].mark_px, "106.96");
}

#[test]
fn parses_native_rows_without_update_class() {
    let rows: Vec<PerpPriceRow> = serde_json::from_str(NATIVE_RESPONSE).unwrap();
    assert_eq!(rows.len(), 2);
    let first = &rows[0];
    assert_eq!(first.dex, "hyperliquid");
    assert_eq!(first.coin, "BTC");
    assert_eq!(first.mark_px, "108708.40");
    assert_eq!(first.oracle_px.as_deref(), Some("108712.00"));
    assert_eq!(first.ext_perp_px.as_deref(), Some("108709.50"));
    assert_eq!(first.update_class, None);
    assert!(first.extra.is_empty());
    assert_eq!(rows[1].block_number, 1130393772);
}

#[test]
fn native_row_without_oracle_slot_still_parses() {
    // HYPE/PURR miss the oracle slot ~2 rounds a day; markPx is mandatory.
    let row: PerpPriceRow = serde_json::from_str(
        r#"{"time":1,"blockNumber":2,"dex":"hyperliquid","coin":"HYPE","markPx":"40.1"}"#,
    )
    .unwrap();
    assert_eq!(row.oracle_px, None);
    assert_eq!(row.ext_perp_px, None);
    assert_eq!(row.mark_px, "40.1");
}

#[test]
fn missing_mark_px_is_rejected() {
    let result: Result<PerpPriceRow, _> = serde_json::from_str(
        r#"{"time":1,"blockNumber":2,"dex":"hyperliquid","coin":"BTC","oraclePx":"1"}"#,
    );
    assert!(result.is_err());
}

#[test]
fn unknown_fields_are_kept_in_extra() {
    let row: PerpPriceRow = serde_json::from_str(
        r#"{"time":1,"blockNumber":2,"dex":"xyz","coin":"xyz:AAOI","markPx":"1","newField":true}"#,
    )
    .unwrap();
    assert_eq!(row.extra.get("newField"), Some(&Value::Bool(true)));
}

#[test]
fn rows_round_trip_through_serde() {
    let rows: Vec<PerpPriceRow> = serde_json::from_str(HIP3_RESPONSE).unwrap();
    let again: Vec<PerpPriceRow> =
        serde_json::from_str(&serde_json::to_string(&rows).unwrap()).unwrap();
    assert_eq!(rows, again);
}

#[test]
fn hip3_payload_matches_documented_curl() {
    let payload = PerpPriceHistoryRequest::new("xyz:AAOI", 1787528956000)
        .end_time(1787528966000)
        .payload(false);
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": "xyz:AAOI",
            "startTime": 1787528956000_i64,
            "endTime": 1787528966000_i64
        })
    );
}

#[test]
fn native_payload_with_dex_and_limit() {
    let payload = PerpPriceHistoryRequest::new("BTC", 1787528956000)
        .dex("main_dex")
        .limit(100)
        .payload(false);
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": "BTC",
            "startTime": 1787528956000_i64,
            "dex": "main_dex",
            "limit": 100
        })
    );
}

#[test]
fn minimal_payload_omits_optional_fields() {
    let payload = PerpPriceHistoryRequest::new("BTC", 5).payload(false);
    assert_eq!(payload.as_object().unwrap().len(), 3);
    assert!(payload.get("dex").is_none());
    assert!(payload.get("endTime").is_none());
    assert!(payload.get("limit").is_none());
    assert!(payload.get("includeHeight").is_none());
}

#[test]
fn include_height_payload_matches_hydromancer_example() {
    let payload = PerpPriceHistoryRequest::new("BTC", 1787528956000)
        .end_time(1787528966000)
        .payload(true);
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "perpPriceHistoryByTime",
            "coin": "BTC",
            "startTime": 1787528956000_i64,
            "endTime": 1787528966000_i64,
            "includeHeight": true
        })
    );
}

/// Live mainnet response to `includeHeight: true` (2026-10-12).
const WITH_HEIGHT_RESPONSE: &str = r#"{
        "height": 1180719553,
        "timestamp": 1791782276872,
        "prices": [
            {"time":1791782271971,"blockNumber":1180719485,"dex":"hyperliquid","coin":"BTC","oraclePx":"84209.00","markPx":"84169.00","extPerpPx":"84168.60"},
            {"time":1791782274993,"blockNumber":1180719525,"dex":"hyperliquid","coin":"BTC","oraclePx":"84209.00","markPx":"84169.00","extPerpPx":"84168.60"}
        ]
    }"#;

#[test]
fn page_with_height_exposes_processed_timestamp() {
    let page: PerpPriceHistoryPage = serde_json::from_str(WITH_HEIGHT_RESPONSE).unwrap();
    let (rows, observed) = page.into_parts();
    assert_eq!(observed, Some(1791782276872));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].time, 1791782274993);
    assert!(rows[1].extra.is_empty());
}

#[test]
fn bare_page_has_no_processed_timestamp() {
    let page: PerpPriceHistoryPage = serde_json::from_str(NATIVE_RESPONSE).unwrap();
    let (rows, observed) = page.into_parts();
    assert_eq!(observed, None);
    assert_eq!(rows.len(), 2);
}

#[test]
fn oracle_payload_carries_both_bounds_and_the_row_limit() {
    let payload = OraclePriceHistoryRequest::new("xyz:XYZ100", 1, 2)
        .dex("xyz")
        .payload();
    assert_eq!(
        payload,
        serde_json::json!({
            "type": "oraclePriceHistoryByTime",
            "coin": "xyz:XYZ100",
            "startTime": 1,
            "endTime": 2,
            "limit": 2000,
            "dex": "xyz"
        })
    );
}

#[test]
fn oracle_rows_tolerate_missing_prices() {
    let row: OraclePriceRow =
        serde_json::from_str(r#"{"time":1,"coin":"BTC","dex":"hyperliquid","oraclePx":"1"}"#)
            .unwrap();
    assert_eq!(row.oracle_px.as_deref(), Some("1"));
    assert_eq!(row.mark_px, None);
}
