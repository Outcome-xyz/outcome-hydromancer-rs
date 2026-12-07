set shell := ["zsh", "-cu"]

# Every recipe here reads Hydromancer mainnet and spends your API key's rate
# budget. Nothing is written or signed. The key comes from HYDROMANCER_API_KEY.

[private]
default:
    @just --list mainnet

# HTTP: the last minute of accepted oracle rounds for one perp (HIP-3: xyz:GOLD).
price-history coin="BTC": _key
    cargo run --locked --quiet --features client --example price_history -- {{quote(coin)}}

# WebSocket: live oracle rounds for the given perps, resuming after disconnects. Ctrl-C stops.
price-stream +coins="BTC": _key
    cargo run --locked --quiet --features ws --example price_stream -- {{coins}}

# HTTP: the open HIP-4 markets of one venue, or of every venue when none is given.
outcome-markets venue="": _key
    cargo run --locked --quiet --features client --example outcome_markets -- {{venue}}

# WebSocket: live HIP-4 registrations and settlements, for one venue or all. Ctrl-C stops.
outcome-events venue="": _key
    cargo run --locked --quiet --features ws --example outcome_events -- {{venue}}

# Read-only live check for binary L4 snapshots and same-socket L4 and BTC prices.
l4-check: _key
    cargo test --locked --features client,ws --test mainnet l4::l4_and_perp_prices_share_a_socket_with_independent_snapshots -- --ignored --exact

[private]
_key:
    @[[ -n "${HYDROMANCER_API_KEY:-}" ]] || { print -u2 "missing  HYDROMANCER_API_KEY"; exit 1; }
