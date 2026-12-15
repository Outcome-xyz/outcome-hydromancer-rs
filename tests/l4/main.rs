//! Offline L4 checks against recorded snapshots and mock WebSocket sessions.

#[cfg(feature = "ws")]
mod decoder;
#[cfg(feature = "ws")]
mod frames;
#[cfg(any(feature = "client", feature = "blocking"))]
mod snapshot;
#[cfg(feature = "ws")]
mod stream;

#[cfg(all(feature = "ws", any(feature = "client", feature = "blocking")))]
mod checkpoint;
