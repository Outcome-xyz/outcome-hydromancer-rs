//! Replay an overlapping pair of independent HTTP snapshots and live diffs.
use outcome_hydromancer_rs::books::{L4BookRequest, L4Order, L4Snapshot, L4SnapshotLimits};
use outcome_hydromancer_rs::ws::{L4Change, L4Decoder, L4Event, L4Gap, L4Side};
use serde_json::Value;

fn journal(bytes: &[u8]) -> String {
    String::from_utf8(zstd::decode_all(bytes).unwrap()).unwrap()
}

fn scope(tape: &str) -> L4BookRequest {
    let ack: Value = serde_json::from_str(tape.lines().next().unwrap()).unwrap();
    L4BookRequest::new(
        serde_json::from_value::<Vec<String>>(ack["subscription"]["coins"].clone()).unwrap(),
    )
    .unwrap()
}

#[test]
fn checkpoint_preserves_order_contents_but_exposes_queue_disagreement() {
    let tape = journal(include_bytes!("../fixtures/hip4/l4-2.jsonl.zst"));
    let request = scope(&tape);
    let mut decoder = L4Decoder::new(&request, None).unwrap();
    let snapshot =
        |bytes: &[u8]| L4Snapshot::decode(bytes, &request, L4SnapshotLimits::default()).unwrap();
    let mut book = snapshot(include_bytes!("../fixtures/hip4/2-start.bin"));
    let end = snapshot(include_bytes!("../fixtures/hip4/2-end.bin"));
    let mut applied = 0;
    for line in tape.lines() {
        let L4Event::BookUpdates(block) = decoder.decode(line.as_bytes()).unwrap() else {
            continue;
        };
        if block.height <= book.height || block.height > end.height {
            continue;
        }
        assert_eq!(block.height, book.height + 1);
        book.height = block.height;
        book.timestamp_ms = block.timestamp_ms;
        for diff in block.diffs {
            applied += 1;
            let market = book
                .markets
                .iter_mut()
                .find(|m| m.coin == diff.coin)
                .unwrap();
            let oid = diff.oid;
            match diff.change {
                L4Change::New {
                    user,
                    side,
                    px,
                    sz,
                    insert_before,
                } => {
                    assert_eq!(insert_before, None);
                    let orders = match side {
                        L4Side::Bid => &mut market.bids,
                        L4Side::Ask => &mut market.asks,
                    };
                    assert!(!orders.iter().any(|o| o.oid == oid));
                    orders.push(L4Order { user, px, sz, oid });
                }
                L4Change::Update { sz } => {
                    market
                        .bids
                        .iter_mut()
                        .chain(&mut market.asks)
                        .find(|o| o.oid == oid)
                        .unwrap()
                        .sz = sz;
                }
                L4Change::Remove => {
                    let before = market.bids.len() + market.asks.len();
                    market.bids.retain(|o| o.oid != oid);
                    market.asks.retain(|o| o.oid != oid);
                    assert_eq!(market.bids.len() + market.asks.len() + 1, before);
                }
                _ => panic!("unknown operation"),
            }
        }
    }
    assert!(applied > 0);
    assert_eq!(
        (book.height, book.timestamp_ms),
        (end.height, end.timestamp_ms)
    );
    check_queues_and_orders(&mut book, &end);
}

fn check_queues_and_orders(book: &mut L4Snapshot, end: &L4Snapshot) {
    let mut differences = Vec::new();
    for market in &mut book.markets {
        let expected = end.markets.iter().find(|m| m.coin == market.coin).unwrap();
        for (orders, checkpoint) in [
            (&mut market.bids, &expected.bids),
            (&mut market.asks, &expected.asks),
        ] {
            // Align price groups only. Stable sorting preserves every same-price queue.
            orders.sort_by_key(|o| checkpoint.iter().position(|c| c.px == o.px));
            for (a, b) in orders.iter().zip(checkpoint) {
                if a.oid != b.oid {
                    differences.push((market.coin.as_str(), a.oid, b.oid));
                }
            }
            orders.sort_by_key(|o| o.oid);
            let mut reference = checkpoint.clone();
            reference.sort_by_key(|o| o.oid);
            assert_eq!(*orders, reference, "{}", market.coin);
        }
    }
    assert_eq!(differences.len(), 10);
    assert_eq!(
        &differences[..2],
        &[
            ("#714860", 635107247000, 635107250684),
            ("#714860", 635107250684, 635107247000),
        ]
    );
    assert!(
        differences[2..7]
            .iter()
            .all(|(coin, _, _)| *coin == "#714860")
    );
    assert!(
        differences[7..]
            .iter()
            .all(|(coin, _, _)| *coin == "#714861")
    );
}

#[test]
fn stale_bootstrap_and_mirrored_partial_fill() {
    let tape = journal(include_bytes!("../fixtures/hip4/l4-1.jsonl.zst"));
    let request = scope(&tape);
    let mut decoder = L4Decoder::new(&request, None).unwrap();
    let start = L4Snapshot::decode(
        include_bytes!("../fixtures/hip4/1-start.bin"),
        &request,
        L4SnapshotLimits::default(),
    )
    .unwrap();
    let end = L4Snapshot::decode(
        include_bytes!("../fixtures/hip4/1-end.bin"),
        &request,
        L4SnapshotLimits::default(),
    )
    .unwrap();
    let mut changes = Vec::new();
    let mut last = 0;
    for line in tape.lines() {
        if let L4Event::BookUpdates(b) = decoder.decode(line.as_bytes()).unwrap() {
            if b.seq == 1 {
                assert_eq!(b.height, start.height + 7);
            }
            last = b.height;
            for d in b.diffs.into_iter().filter(|d| d.oid == 635106317029) {
                changes.push((b.height, d.coin, d.change));
            }
        }
    }
    assert!(last > end.height);
    for coin in ["#714860", "#714861"] {
        let rows: Vec<_> = changes.iter().filter(|(_, c, _)| c == coin).collect();
        assert_eq!(rows.len(), 3);
        assert!(matches!(&rows[0].2,L4Change::New{sz,..} if sz=="53"));
        assert!(matches!(&rows[1].2,L4Change::Update{sz} if sz=="51"));
        assert_eq!(rows[1].0, 1258302821);
        assert_eq!(rows[2].2, L4Change::Remove);
    }
}

#[test]
fn cursor_probes_do_not_silently_splice_replay_onto_live() {
    let fresh = journal(include_bytes!("../fixtures/hip4/resume-0.jsonl.zst"));
    let scope = scope(&fresh);
    let mut decoder = L4Decoder::new(&scope, None).unwrap();
    for line in fresh.lines() {
        decoder.decode(line.as_bytes()).unwrap();
    }
    for (bytes, expected) in [
        (
            include_bytes!("../fixtures/hip4/resume-1.jsonl.zst").as_slice(),
            L4Gap::UnverifiedReplay,
        ),
        (
            include_bytes!("../fixtures/hip4/resume-2.jsonl.zst").as_slice(),
            L4Gap::RecoveryUnavailable,
        ),
    ] {
        let tape = journal(bytes);
        let mut decoder = L4Decoder::new(&scope, None).unwrap();
        let mut lines = tape.lines();
        assert_eq!(
            decoder.decode(lines.next().unwrap().as_bytes()),
            Err(expected)
        );
        assert_eq!(
            decoder.decode(lines.next().unwrap().as_bytes()),
            Err(L4Gap::BootstrapRequired)
        );
    }
}
