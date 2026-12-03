# hydromancer-rs

Rust client for the Hydromancer API (crate `out-hydromancer-rs`).

## Features

| Feature | Gives |
|---|---|
| (none) | Response types, payload builders, `Network` URL table |
| `client` | Async info client with 429 retry |
| `blocking` | Blocking client with bounded-subdivision history fetch |
| `ws` | `perpPrices` / HIP-4 WebSocket streams with reconnect |

## Use

```toml
out-hydromancer-rs = { git = "ssh://git@github.com/Outcome-xyz/hydromancer-rs.git", tag = "v0.2.0", features = ["client"] }
```

Metrics and failure logs go through `out_hydromancer_rs::Observer` (no-op by default):

```rust
let client = Client::new(Network::Mainnet, key)?.with_observer(Arc::new(MyMetrics));
```

## Test

```sh
cargo test --all-features
HYDROMANCER_API_KEY_MAINNET=… cargo test --all-features -- --ignored   # live API
```
