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
mod snapshot;
#[cfg(any(feature = "client", feature = "blocking"))]
pub use snapshot::{L4Market, L4Order, L4Snapshot, L4SnapshotError, L4SnapshotLimits};
