# hydromancer-rs

Rust client for the Hydromancer API (crate `ext-hydromancer`).

## Features

| Feature | Gives |
|---|---|
| (none) | Response types, payload builders, `Network` URL table |
| `client` | Async info client with 429 retry |
| `blocking` | Blocking client with bounded-subdivision history fetch |
| `ws` | `perpPrices` / HIP-4 WebSocket streams with reconnect |

## Use

```toml
ext-hydromancer = { git = "ssh://git@github.com/Outcome-xyz/hydromancer-rs.git", tag = "v0.1.1", features = ["client"] }
```

Metrics and failure logs go through `ext_hydromancer::Observer` (no-op by default):

```rust
let client = Client::new(Network::Mainnet, key)?.with_observer(Arc::new(MyMetrics));
```

## Test

```sh
cargo test --all-features
HYDROMANCER_API_KEY_MAINNET=… cargo test --all-features -- --ignored   # live API
```
