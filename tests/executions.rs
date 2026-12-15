//! Mainnet order status, unaggregated fills and complementary prints.
use outcome_hydromancer_rs::executions::{
    ExecutionChannel, ExecutionFrame, ExecutionRows, Fill, OrderStatus, Side, Trade,
};
use outcome_hydromancer_rs::outcomes::Outcome;
use serde_json::{Value, json};

#[derive(serde::Deserialize)]
struct Page<'a> {
    #[serde(borrow)]
    trades: Vec<Trade<'a>>,
}

const LIVE: &str = include_str!("fixtures/hip4/execution.jsonl");
const ORDERS: &str = include_str!("fixtures/hip4/orders.jsonl");

fn live(index: usize) -> ExecutionFrame<'static> {
    let line = LIVE.lines().nth(index + 2).unwrap();
    ExecutionFrame::decode(line.as_bytes(), line.len()).unwrap()
}

#[test]
fn status_and_fill_records_expose_all_four_actions() {
    let markets: Vec<Outcome> =
        serde_json::from_str(include_str!("fixtures/hip4/markets.json")).unwrap();
    let market = markets.iter().find(|o| o.outcome_id == 71486).unwrap();
    let (yes, no) = (
        market.yes_asset_id.as_deref().unwrap(),
        market.no_asset_id.as_deref().unwrap(),
    );
    assert_eq!((yes, no), ("#714860", "#714861"));
    let orders: Vec<OrderStatus<'_>> = ORDERS
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let fills_yes: Vec<Fill<'_>> =
        serde_json::from_str(include_str!("fixtures/hip4/fillsByTime-714860.json")).unwrap();
    let fills_no: Vec<Fill<'_>> =
        serde_json::from_str(include_str!("fixtures/hip4/fillsByTime-714861.json")).unwrap();
    for (status, (coin, side, fill)) in orders.iter().zip([
        (no, Side::Sell, &fills_no[0]),
        (yes, Side::Sell, &fills_yes[0]),
        (yes, Side::Buy, &fills_yes[3]),
        (no, Side::Buy, &fills_no[3]),
    ]) {
        assert_eq!((status.order.coin, status.order.side), (coin, side));
        assert_eq!(
            (fill.oid, fill.coin, fill.side),
            (status.order.oid, coin, side)
        );
        assert_ne!(status.tx_index, fill.tx_index);
    }
    assert_eq!(orders[0].order.limit_px, "0.29557");
    assert_eq!((fills_no[0].px, fills_no[0].sz), ("0.29558", "7.00"));
    assert_eq!(orders[8].status, "canceled");
    assert_eq!(
        (orders[8].order.orig_sz, orders[8].order.sz),
        ("53.00", "51.00")
    );
    let ExecutionRows::Fills(rows) = live(9).rows else {
        panic!()
    };
    let partial = rows
        .iter()
        .find(|(_, f)| f.oid == orders[8].order.oid)
        .unwrap();
    assert_eq!(
        (partial.1.sz, partial.1.px, partial.1.crossed),
        ("2", "0.70441", false)
    );
    let history: Vec<OrderStatus<'_>> =
        serde_json::from_str(include_str!("fixtures/hip4/history.json")).unwrap();
    assert_eq!(history[0].order.oid, history[1].order.oid);
    assert_eq!((history[0].status, history[1].status), ("filled", "open"));
}

#[test]
fn complementary_prints_can_share_or_differ_in_trade_id() {
    for index in 0..10 {
        assert_eq!(live(index).seq, u64::try_from(index / 2 + 1).unwrap());
    }
    let ExecutionRows::Trades(shared) = live(0).rows else {
        panic!()
    };
    assert_eq!(shared[0].tid, 392614089237218);
    assert_eq!(shared[0].tid, shared[1].tid);
    assert_ne!(shared[0].coin, shared[1].coin);
    let ExecutionRows::Fills(pair) = live(1).rows else {
        panic!()
    };
    assert_eq!((pair[0].1.oid, pair[1].1.oid), (635106049837, 635106284201));
    assert!(!pair[0].1.crossed && pair[1].1.crossed);
    let ExecutionRows::Trades(distinct) = live(2).rows else {
        panic!()
    };
    assert_eq!(
        (distinct[0].tid, distinct[1].tid),
        (103983472248143, 606813751009164)
    );
    assert_eq!(distinct[0].hash, distinct[1].hash);
    assert_eq!(
        distinct[0].users,
        [distinct[1].users[1], distinct[1].users[0]]
    );
    let yes: Page<'_> =
        serde_json::from_str(include_str!("fixtures/hip4/tradesByTime-714860.json")).unwrap();
    let no: Page<'_> =
        serde_json::from_str(include_str!("fixtures/hip4/tradesByTime-714861.json")).unwrap();
    assert_eq!(yes.trades.len(), 5);
    assert_eq!(no.trades.len(), 5);
    assert_eq!((yes.trades[0].px, no.trades[0].px), ("0.70442", "0.29558"));
    assert_ne!(yes.trades[0].tid, no.trades[0].tid);
    assert_eq!(yes.trades[0].hash, yes.trades[1].hash);
}

#[test]
fn execution_frames_are_bounded_and_keep_duplicates_and_unknown_extensions() {
    let line = LIVE.lines().nth(3).unwrap();
    assert!(ExecutionFrame::decode(line.as_bytes(), line.len() - 1).is_err());
    let mut raw: Value = serde_json::from_str(line).unwrap();
    raw["future"] = json!({"version":3});
    let duplicate = raw["fills"][0].clone();
    raw["fills"].as_array_mut().unwrap().push(duplicate);
    let bytes = serde_json::to_vec(&raw).unwrap();
    let ExecutionRows::Fills(rows) = ExecutionFrame::decode(&bytes, bytes.len()).unwrap().rows
    else {
        panic!()
    };
    assert_eq!(rows.len(), 7);
    assert_eq!(rows[0], rows[6]);
    for (path, value) in [
        ("/channel", json!("trades")),
        ("/fills/0/1/oid", Value::Null),
        ("/fills/0/1/dir", json!("Sell")),
        ("/fills/0/1/user", json!("bad")),
        ("/fills/0/1/px", json!(0.46504)),
    ] {
        let mut bad = raw.clone();
        *bad.pointer_mut(path).unwrap() = value;
        assert!(ExecutionFrame::decode(&serde_json::to_vec(&bad).unwrap(), 1 << 20).is_err());
    }
    let coins = ["#714860".into(), "#714861".into()];
    assert_eq!(
        ExecutionChannel::AllFills.subscribe(&coins).unwrap()["subscription"],
        json!({"type":"allFills","coins":coins,"aggregateByTime":false})
    );
    assert!(ExecutionChannel::Trades.subscribe(&[]).is_err());
}

#[test]
fn observed_open_order_reports_one_side_despite_two_l4_rows() {
    use outcome_hydromancer_rs::executions::OrderUpdate;
    #[derive(serde::Deserialize)]
    struct Updates<'a> {
        seq: u64,
        #[serde(borrow)]
        updates: Vec<OrderUpdate<'a>>,
    }
    let statuses: Vec<OrderStatus<'_>> = include_str!("fixtures/hip4/open.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut frames = include_str!("fixtures/hip4/observations.jsonl").lines();
    for status in &statuses {
        let block: Value = serde_json::from_str(frames.next().unwrap()).unwrap();
        let rows: Vec<_> = block["data"]["diffs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["oid"] == status.order.oid)
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["user"], rows[1]["user"]);
        assert_ne!(rows[0]["coin"], rows[1]["coin"]);
        assert_ne!(rows[0]["side"], rows[1]["side"]);
        assert_eq!(status.status, "open");
    }
    let live: Updates<'_> = serde_json::from_str(frames.next().unwrap()).unwrap();
    assert_eq!(live.seq, 97);
    let row = &live.updates[12];
    assert_eq!(row.time, "2026-12-15T07:55:58.511854202");
    assert_eq!(row.order.oid, 635145500123);
    assert_eq!(
        (row.order.coin, row.order.side, row.order.limit_px),
        ("#714860", Side::Sell, "0.70249")
    );
    assert_eq!(row.order.oid, statuses[2].order.oid);
    assert_eq!(row.tx_index, statuses[2].tx_index);
}
