use std::collections::HashSet;

/// Exact coin scope of an `l4Book` snapshot. The same scope can be used to
/// subscribe to `l4BookUpdates`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L4BookRequest {
    coins: Vec<String>,
}

/// The L4 scope is empty or contains an invalid or repeated coin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct L4ScopeError;

impl std::fmt::Display for L4ScopeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("L4 scope requires distinct, nonblank coin names")
    }
}

impl std::error::Error for L4ScopeError {}

impl L4BookRequest {
    /// Request books for exactly these coins. Case and order are preserved.
    ///
    /// # Errors
    ///
    /// [`L4ScopeError`] for an empty list, invalid name, or duplicate.
    pub fn new(coins: impl IntoIterator<Item = impl Into<String>>) -> Result<Self, L4ScopeError> {
        let coins: Vec<String> = coins.into_iter().map(Into::into).collect();
        let mut seen = HashSet::new();
        if coins.is_empty()
            || coins.iter().any(|coin| {
                coin.is_empty()
                    || !coin.bytes().all(|byte| byte.is_ascii_graphic())
                    || !seen.insert(coin)
            })
        {
            return Err(L4ScopeError);
        }
        Ok(Self { coins })
    }

    /// The requested coins in request order.
    #[must_use]
    pub fn coins(&self) -> &[String] {
        &self.coins
    }
}

#[cfg(any(feature = "client", feature = "blocking", feature = "ws"))]
pub(crate) fn valid_user(user: &str) -> bool {
    user.len() == 42
        && user
            .strip_prefix("0x")
            .is_some_and(|hex| hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

/// Check decimal text without rounding or converting it to a fixed precision.
#[cfg(any(feature = "client", feature = "blocking", feature = "ws"))]
pub(crate) fn valid_decimal(text: &str, allow_zero: bool) -> bool {
    let text = text.strip_prefix('+').unwrap_or(text);
    let mantissa = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) if exponent.parse::<i32>().is_ok() => mantissa,
        Some(_) => return false,
        None => text,
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    let valid = match mantissa.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(mantissa),
    };
    valid && (allow_zero || mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9')))
}

#[cfg(any(feature = "client", feature = "blocking"))]
pub(crate) fn snapshot_payload(request: &L4BookRequest) -> serde_json::Value {
    serde_json::json!({"type": "l4Book", "coins": request.coins()})
}

#[cfg(any(feature = "client", feature = "blocking"))]
mod snapshot {
    use std::collections::HashSet;
    use std::io::Read;

    use rmp::decode::{read_array_len, read_int, read_str_from_slice};

    use super::{L4BookRequest, valid_decimal, valid_user};

    /// Resource limits for decoding an L4 HTTP response.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct L4SnapshotLimits {
        /// Maximum bytes in the original response.
        pub compressed_bytes: usize,
        /// Maximum uncompressed `MessagePack` bytes in one market.
        pub market_bytes: usize,
        /// Maximum uncompressed `MessagePack` bytes across all markets.
        pub total_decoded_bytes: usize,
    }

    impl Default for L4SnapshotLimits {
        fn default() -> Self {
            Self {
                compressed_bytes: 16 * 1024 * 1024,
                market_bytes: 4 * 1024 * 1024,
                total_decoded_bytes: 8 * 1024 * 1024,
            }
        }
    }

    /// A binary `l4Book` snapshot (mainnet wire format observed 2026-11-07).
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct L4Snapshot {
        /// Block height shared by all markets.
        pub height: u64,
        /// Source timestamp in Unix milliseconds.
        pub timestamp_ms: u64,
        /// Markets in response order.
        pub markets: Vec<L4Market>,
    }

    /// One market in the snapshot.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct L4Market {
        /// Exact coin name.
        pub coin: String,
        /// Bid orders in wire order.
        pub bids: Vec<L4Order>,
        /// Ask orders in wire order.
        pub asks: Vec<L4Order>,
    }

    /// A resting order in the snapshot.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct L4Order {
        /// Account address.
        pub user: String,
        /// Exact price text.
        pub px: String,
        /// Exact size text.
        pub sz: String,
        /// Order identifier.
        pub oid: u64,
    }

    /// Why an L4 HTTP response could not be decoded.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
    #[non_exhaustive]
    pub enum L4SnapshotError {
        /// The outer framing, compressed record, or `MessagePack` is invalid.
        #[error("malformed L4 snapshot")]
        Malformed,
        /// The original body exceeds the input limit.
        #[error("L4 snapshot exceeds the compressed input limit")]
        CompressedLimit,
        /// A record or the cumulative payload exceeds a decoded byte limit.
        #[error("L4 snapshot exceeds a decoded byte limit")]
        DecodedLimit,
        /// The response includes a coin outside the request or omits one.
        #[error("L4 snapshot differs from the requested coin scope")]
        Scope,
        /// A market appears twice.
        #[error("duplicate L4 market")]
        DuplicateMarket,
        /// An order ID appears twice in the same market, across either side.
        #[error("duplicate L4 order")]
        DuplicateOrder,
    }

    impl L4Snapshot {
        /// Decode the original response bytes from a successful HTTP read.
        /// Each length-prefixed market is one zstd frame holding
        /// `[coin, bids, asks]`. Each order is `[user, px, sz, oid]`.
        /// The decoder also caps the zstd window at 8 MiB.
        ///
        /// # Errors
        ///
        /// Rejects invalid framing, zstd or `MessagePack`, unexpected coin scope,
        /// duplicate markets or orders, and input exceeding `limits`.
        pub fn decode(
            mut body: &[u8],
            request: &L4BookRequest,
            limits: L4SnapshotLimits,
        ) -> Result<Self, L4SnapshotError> {
            use L4SnapshotError::{CompressedLimit, DuplicateMarket, Malformed, Scope};

            if body.len() > limits.compressed_bytes {
                return Err(CompressedLimit);
            }
            let count = u32::from_le_bytes(take_array(&mut body)?) as usize;
            let height = u64::from_le_bytes(take_array(&mut body)?);
            let timestamp_ms = u64::from_le_bytes(take_array(&mut body)?);
            if count != request.coins().len() {
                return Err(Scope);
            }
            if height == 0 || timestamp_ms == 0 {
                return Err(Malformed);
            }

            let mut market_coins = HashSet::new();
            let scope = request
                .coins()
                .iter()
                .map(String::as_str)
                .collect::<HashSet<_>>();
            let mut markets = Vec::new();
            let mut remaining = limits.total_decoded_bytes;
            for _ in 0..count {
                let length = u32::from_le_bytes(take_array(&mut body)?) as usize;
                let (blob, tail) = body.split_at_checked(length).ok_or(Malformed)?;
                body = tail;
                let decoded = decompress(blob, limits.market_bytes.min(remaining))?;
                remaining -= decoded.len();
                let market = decode_market(&decoded, &scope)?;
                if !market_coins.insert(market.coin.clone()) {
                    return Err(DuplicateMarket);
                }
                markets.push(market);
            }
            if !body.is_empty() {
                return Err(Malformed);
            }
            Ok(Self {
                height,
                timestamp_ms,
                markets,
            })
        }
    }

    fn take_array<const N: usize>(body: &mut &[u8]) -> Result<[u8; N], L4SnapshotError> {
        let (head, tail) = body.split_first_chunk().ok_or(L4SnapshotError::Malformed)?;
        *body = tail;
        Ok(*head)
    }

    fn decompress(blob: &[u8], limit: usize) -> Result<Vec<u8>, L4SnapshotError> {
        use L4SnapshotError::{DecodedLimit, Malformed};

        // Reject skippable frames and reserve no memory from the wire's lengths.
        if !blob.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            return Err(Malformed);
        }
        let mut decoder = zstd::stream::read::Decoder::with_buffer(blob)
            .map_err(|_| Malformed)?
            .single_frame();
        decoder.window_log_max(23).map_err(|_| Malformed)?;
        let mut output = Vec::new();
        decoder
            .by_ref()
            .take(u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1))
            .read_to_end(&mut output)
            .map_err(|_| Malformed)?;
        if output.len() > limit {
            return Err(DecodedLimit);
        }
        if !decoder.finish().is_empty() {
            return Err(Malformed);
        }
        Ok(output)
    }

    fn decode_market(mut data: &[u8], scope: &HashSet<&str>) -> Result<L4Market, L4SnapshotError> {
        use L4SnapshotError::{Malformed, Scope};

        if array_len(&mut data)? != 3 {
            return Err(Malformed);
        }
        let coin = read_text(&mut data)?;
        if !scope.contains(coin) {
            return Err(Scope);
        }
        let mut ids = HashSet::new();
        let bids = decode_side(&mut data, &mut ids)?;
        let asks = decode_side(&mut data, &mut ids)?;
        if !data.is_empty() {
            return Err(Malformed);
        }
        Ok(L4Market {
            coin: coin.to_owned(),
            bids,
            asks,
        })
    }

    fn decode_side(
        data: &mut &[u8],
        ids: &mut HashSet<u64>,
    ) -> Result<Vec<L4Order>, L4SnapshotError> {
        use L4SnapshotError::{DuplicateOrder, Malformed};

        let count = array_len(data)?;
        let mut orders = Vec::new();
        for _ in 0..count {
            if array_len(data)? != 4 {
                return Err(Malformed);
            }
            let user = read_text(data)?;
            let px = read_text(data)?;
            let sz = read_text(data)?;
            let oid = read_int::<u64, _>(data).map_err(|_| Malformed)?;
            if oid == 0
                || !valid_user(user)
                || !valid_decimal(px, false)
                || !valid_decimal(sz, false)
            {
                return Err(Malformed);
            }
            if !ids.insert(oid) {
                return Err(DuplicateOrder);
            }
            orders.push(L4Order {
                user: user.to_owned(),
                px: px.to_owned(),
                sz: sz.to_owned(),
                oid,
            });
        }
        Ok(orders)
    }

    fn array_len(data: &mut &[u8]) -> Result<u32, L4SnapshotError> {
        read_array_len(data).map_err(|_| L4SnapshotError::Malformed)
    }

    fn read_text<'a>(data: &mut &'a [u8]) -> Result<&'a str, L4SnapshotError> {
        let (text, rest) = read_str_from_slice(*data).map_err(|_| L4SnapshotError::Malformed)?;
        *data = rest;
        Ok(text)
    }
}
#[cfg(any(feature = "client", feature = "blocking"))]
pub use snapshot::{L4Market, L4Order, L4Snapshot, L4SnapshotError, L4SnapshotLimits};
