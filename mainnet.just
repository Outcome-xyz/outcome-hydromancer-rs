set shell := ["zsh", "-cu"]

# Every recipe here reads Hydromancer mainnet and spends your API key's rate
# budget. Nothing is written or signed. The key comes from
# HYDROMANCER_API_KEY, or HYDROMANCER_API_KEY_MAINNET as `just live` uses.

export HYDROMANCER_API_KEY := env("HYDROMANCER_API_KEY", env("HYDROMANCER_API_KEY_MAINNET", ""))

[private]
default:
    @just --list mainnet

# Print the last minute of accepted oracle rounds for one perp (HIP-3: xyz:GOLD).
prices coin="BTC": _key
    cargo run --locked --quiet --features client --example perp_prices -- {{quote(coin)}}

# Stream accepted rounds for the given perps, resuming after disconnects. Ctrl-C stops.
stream +coins="BTC": _key
    cargo run --locked --quiet --features ws --example stream_prices -- {{coins}}

# List the open HIP-4 markets of one venue, or of every venue when none is given.
outcomes venue="": _key
    cargo run --locked --quiet --features client --example outcomes -- {{venue}}

# Stream HIP-4 registrations and settlements, for one venue or all. Ctrl-C stops.
events venue="": _key
    cargo run --locked --quiet --features ws --example hip4_events -- {{venue}}

[private]
_key:
    @[[ -n "$HYDROMANCER_API_KEY" ]] || { print -u2 "missing  HYDROMANCER_API_KEY (or HYDROMANCER_API_KEY_MAINNET)"; exit 1; }
