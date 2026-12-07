//! The recorded binary snapshot and decoder resource limits.

#![cfg(any(feature = "client", feature = "blocking"))]

use outcome_hydromancer_rs::books::{L4BookRequest, L4Snapshot, L4SnapshotError, L4SnapshotLimits};

const OBSERVED: &[u8] = include_bytes!("fixtures/l4_snapshot_mainnet_2026-11-07.bin");
const USER: &str = "0x0000000000000000000000000000000000000001";

fn order(data: &mut Vec<u8>, oid: u64, px: &str) {
    use rmp::encode::{write_array_len, write_str, write_u64};
    write_array_len(data, 4).unwrap();
    write_str(data, USER).unwrap();
    write_str(data, px).unwrap();
    write_str(data, "100000.0000000000000000123456789").unwrap();
    write_u64(data, oid).unwrap();
}

fn market(coin: &str, bids: &[u64], asks: &[u64]) -> Vec<u8> {
    use rmp::encode::{write_array_len, write_str};
    let mut data = Vec::new();
    write_array_len(&mut data, 3).unwrap();
    write_str(&mut data, coin).unwrap();
    for side in [bids, asks] {
        write_array_len(&mut data, u32::try_from(side.len()).unwrap()).unwrap();
        for &oid in side {
            order(&mut data, oid, "0.4200000000000000000000000901");
        }
    }
    data
}

fn snapshot(records: &[&[u8]]) -> Vec<u8> {
    let count = u32::try_from(records.len()).unwrap();
    let mut raw = count.to_le_bytes().to_vec();
    raw.extend(123u64.to_le_bytes());
    raw.extend(1794073576726u64.to_le_bytes());
    for record in records {
        let size = u32::try_from(record.len()).unwrap();
        raw.extend(size.to_le_bytes());
        raw.extend_from_slice(record);
    }
    raw
}

fn compress(data: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(data, 1).unwrap()
}

#[test]
fn pinned_mainnet_snapshot_decodes_with_original_order_ids_and_values() {
    let request = L4BookRequest::new(["#283600"]).unwrap();
    let book = L4Snapshot::decode(OBSERVED, &request, L4SnapshotLimits::default()).unwrap();
    assert_eq!(book.height, 1212765496);
    assert_eq!(book.timestamp_ms, 1794073576726);
    let market = &book.markets[0];
    assert_eq!(market.coin, "#283600");
    assert_eq!((market.bids.len(), market.asks.len()), (18, 18));
    assert_eq!(market.bids[0].oid, 598006476494);
    assert_eq!(market.bids[0].px, "0.501");
    assert_eq!(market.bids[0].sz, "64");
    assert_eq!(market.asks[0].oid, 598006479722);
    assert_eq!(market.asks[0].px, "0.538");
}

#[test]
fn paired_books_preserve_market_and_queue_order_and_exact_numbers() {
    let request = L4BookRequest::new(["#10", "#11"]).unwrap();
    let a = compress(&market("#10", &[5], &[]));
    let b = compress(&market("#11", &[u64::MAX, 10], &[5]));
    let book =
        L4Snapshot::decode(&snapshot(&[&b, &a]), &request, L4SnapshotLimits::default()).unwrap();
    assert_eq!(book.markets[0].coin, "#11");
    let orders = &book.markets[0].bids;
    assert_eq!(
        orders.iter().map(|order| order.oid).collect::<Vec<_>>(),
        [u64::MAX, 10]
    );
    assert_eq!(orders[0].px, "0.4200000000000000000000000901");
    assert_eq!(orders[0].sz, "100000.0000000000000000123456789");
    assert_eq!(book.markets[1].coin, "#10");
}

#[test]
fn rejects_wrong_scope_and_duplicates() {
    use L4SnapshotError::{DuplicateMarket, DuplicateOrder, Scope};

    assert!(L4BookRequest::new(["#10", "#10"]).is_err());
    let request = L4BookRequest::new(["#10", "#11"]).unwrap();
    let a = compress(&market("#10", &[1], &[]));
    let outside = compress(&market("#12", &[2], &[]));
    let repeated_order = compress(&market("#11", &[2], &[2]));
    let limits = L4SnapshotLimits::default();
    for (records, reason) in [
        (vec![a.as_slice()], Scope),
        (vec![&a, &outside], Scope),
        (vec![&a, &a], DuplicateMarket),
        (vec![&a, &repeated_order], DuplicateOrder),
    ] {
        assert_eq!(
            L4Snapshot::decode(&snapshot(&records), &request, limits),
            Err(reason)
        );
    }
}

#[test]
fn rejects_truncated_malformed_and_trailing_data() {
    let request = L4BookRequest::new(["#283600"]).unwrap();
    let limits = L4SnapshotLimits::default();
    for end in 0..OBSERVED.len() {
        assert!(L4Snapshot::decode(&OBSERVED[..end], &request, limits).is_err());
    }
    let mut extra = OBSERVED.to_vec();
    extra.push(0);
    assert_eq!(
        L4Snapshot::decode(&extra, &request, limits),
        Err(L4SnapshotError::Malformed)
    );

    let mut extra_msgpack = market("#283600", &[1], &[]);
    extra_msgpack.push(0);
    let compressed = compress(&market("#283600", &[1], &[]));
    let mut double_frame = compressed.clone();
    double_frame.extend(&compressed);
    let invalid_msgpack = compress(&[0x93, 0xa2, b'x']); // truncated string
    for invalid in [
        &[][..],
        &compressed[..compressed.len() - 1],
        &double_frame,
        &invalid_msgpack,
        &compress(&extra_msgpack),
    ] {
        assert_eq!(
            L4Snapshot::decode(&snapshot(&[invalid]), &request, limits),
            Err(L4SnapshotError::Malformed)
        );
    }
    // A forged array length cannot cause reserve of that many orders.
    let mut forged = vec![0x93, 0xa7];
    forged.extend(b"#283600");
    forged.extend([0xdd, 0xff, 0xff, 0xff, 0xff]);
    assert_eq!(
        L4Snapshot::decode(&snapshot(&[&compress(&forged)]), &request, limits),
        Err(L4SnapshotError::Malformed)
    );
}

#[test]
fn applies_input_record_and_cumulative_decompression_limits() {
    let request = L4BookRequest::new(["#10", "#11"]).unwrap();
    let row_a = market("#10", &[1], &[]);
    let row_b = market("#11", &[2], &[]);
    let wire = snapshot(&[&compress(&row_a), &compress(&row_b)]);
    let limits = L4SnapshotLimits {
        compressed_bytes: wire.len(),
        market_bytes: row_a.len().max(row_b.len()),
        total_decoded_bytes: row_a.len() + row_b.len(),
    };
    assert!(L4Snapshot::decode(&wire, &request, limits).is_ok());
    for (limits, expected) in [
        (
            L4SnapshotLimits {
                compressed_bytes: wire.len() - 1,
                ..limits
            },
            L4SnapshotError::CompressedLimit,
        ),
        (
            L4SnapshotLimits {
                market_bytes: row_a.len() - 1,
                ..limits
            },
            L4SnapshotError::DecodedLimit,
        ),
        (
            L4SnapshotLimits {
                total_decoded_bytes: limits.total_decoded_bytes - 1,
                ..limits
            },
            L4SnapshotError::DecodedLimit,
        ),
    ] {
        assert_eq!(L4Snapshot::decode(&wire, &request, limits), Err(expected));
    }
    let bomb = compress(&vec![0; 1024 * 1024]);
    assert_eq!(
        L4Snapshot::decode(
            &snapshot(&[&bomb, &bomb]),
            &request,
            L4SnapshotLimits {
                compressed_bytes: usize::MAX,
                ..limits
            }
        ),
        Err(L4SnapshotError::DecodedLimit)
    );
}
