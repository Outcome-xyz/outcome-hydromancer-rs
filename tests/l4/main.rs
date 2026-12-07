//! Offline L4 checks against recorded snapshots and mock WebSocket sessions.

#[cfg(any(feature = "client", feature = "blocking"))]
mod snapshot;
#[cfg(feature = "ws")]
mod stream;
