<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Outcome-xyz/hip4/2b08a86c1c84cedb609056e0a38925f46b2be0f5/assets/outcome-icon-light.svg">
  <img src="https://raw.githubusercontent.com/Outcome-xyz/hip4/2b08a86c1c84cedb609056e0a38925f46b2be0f5/assets/outcome-icon-dark.svg" alt="Outcome" width="32" height="32">
</picture>

# outcome-hydromancer-rs

[![CI status on main](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Line coverage](https://github.com/Outcome-xyz/outcome-hydromancer-rs/blob/coverage-badge/coverage.svg?raw=true)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Security scans on main](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml?query=branch%3Amain)
[![Minimum Rust version 1.94.1](https://img.shields.io/badge/MSRV-1.94.1-blue)](Cargo.toml)
[![MIT license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Rust client for [Hydromancer](https://hydromancer.xyz), developed by [Outcome Labs](https://outcome.xyz).\
Hydromancer is a hosted API for [Hyperliquid](https://hyperliquid.xyz) data. Every request needs a Hydromancer API key.\
Read perp price history and [HIP-4 outcome markets](https://hyperliquid.gitbook.io/hyperliquid-docs/hyperliquid-improvement-proposals-hips/hip-4-outcome-markets) over HTTP, and stream live prices and market events over WebSocket. The client is read-only.

The client handles the parts that are easy to get wrong: paging, splitting large history ranges, rate-limit retries, and resuming a stream after a disconnect.

## Features

The default build has no features: the response types and the `Network` endpoints, with no HTTP or async dependency.

| Feature | Adds |
| --- | --- |
| `client` | `Client`, async on Tokio |
| `blocking` | `BlockingClient`, the same methods without an async runtime |
| `ws` | `ws::Supervisor` for live prices and `ws::Hip4Supervisor` for HIP-4 market events, both resuming after a disconnect |
| `hyperliquid-compat` | `outcome_meta`, `settled_outcome` and the `compat` renderers, for HIP-4 markets in Hyperliquid's own `outcomeMeta` / `settledOutcome` shape |

## What you can read

| You want | Call |
| --- | --- |
| A perp's mark and oracle prices over a time range | `perp_price_history` |
| Every oracle price update of a coin over a time range | `oracle_price_history` |
| HIP-4 venues | `outcome_venues` |
| Open HIP-4 markets and their questions | `all_registered_outcomes`, `registered_outcomes` (one page), `registered_outcomes_by_id` |
| Settled HIP-4 markets | `settled_outcomes`, `settled_outcomes_by_id` |
| Candles of a coin, such as an outcome side (`#28510`) | `candle_snapshot` |
| Any other `/info` request, as JSON | `info` |
| Live perp prices | `ws::Supervisor` |
| Live HIP-4 registrations and settlements | `ws::Hip4Supervisor` |
| `l2Book` order books | Types in `books`; run the socket yourself with `ws::Connector` |

## Add to a Rust project

Use Rust 1.94.1 or later. The crate is not on crates.io yet, so add it from Git. For async HTTP reads, add this to your `Cargo.toml`:

```toml
[dependencies]
outcome-hydromancer-rs = { git = "https://github.com/Outcome-xyz/outcome-hydromancer-rs", features = ["client"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Use `features = ["blocking"]` instead for reads without Tokio, and add `ws` to stream. Every networking feature builds TLS with aws-lc-rs, which compiles C, so the build needs a C compiler.

## Quick start

From a checkout, set your API key and try either mainnet example:

```sh
export HYDROMANCER_API_KEY=…

# List the open HIP-4 markets on the out venue
cargo run --features client --example outcome_markets -- out

# Stream live BTC prices; stop with Ctrl-C
cargo run --features ws --example price_stream -- BTC
```

## Read outcome markets

To try this in a fresh project, create a binary and add the client:

```sh
cargo new hydromancer-quickstart
cd hydromancer-quickstart
cargo add outcome-hydromancer-rs --git https://github.com/Outcome-xyz/outcome-hydromancer-rs --features client
cargo add tokio --features macros,rt-multi-thread
```

Save this as `src/main.rs`, set `HYDROMANCER_API_KEY` and run `cargo run`. It lists the HIP-4 venues and the five newest open markets on the `out` venue.

```rust
use outcome_hydromancer_rs::{Client, Network};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::from_env(Network::Mainnet)?; // reads HYDROMANCER_API_KEY

    for venue in client.outcome_venues().await? {
        println!("venue {} (active: {})", venue.name, venue.is_active);
    }

    let page = client.registered_outcomes(Some("out"), 5).await?;
    for outcome in &page.outcomes {
        let description = outcome.description.as_deref().unwrap_or("");
        println!("outcome {}: {description}", outcome.outcome_id);
    }
    Ok(())
}
```

Prices and volumes are decimal strings. `BlockingClient` has the same methods without `.await`. Metrics and failure logs go through an `Observer` you supply with `with_observer`; without one, nothing is reported.

### Examples

Run these mainnet reads from the repository root with `HYDROMANCER_API_KEY` set. Stop a stream with Ctrl-C. `just mainnet` lists the same examples as recipes.

| Example | Command |
| --- | --- |
| [Read a minute of perp prices](examples/price_history.rs) | `cargo run --features client --example price_history -- xyz:GOLD` |
| [Stream live perp prices](examples/price_stream.rs) | `cargo run --features ws --example price_stream -- BTC ETH` |
| [List a venue's open markets](examples/outcome_markets.rs) | `cargo run --features client --example outcome_markets -- out` |
| [Stream market registrations and settlements](examples/outcome_events.rs) | `cargo run --features ws --example outcome_events -- out` |

HIP-3 perps carry their dex prefix (`xyz:GOLD`).

## Stream live prices

Enable `ws`. A supervisor owns the socket: it reconnects with backoff and resumes the session from the last cursor.

```rust
use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::network::api_key_from_env;
use outcome_hydromancer_rs::ws::{Output, Supervisor};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = api_key_from_env().ok_or("set HYDROMANCER_API_KEY")?;
    let mut prices = Supervisor::over_network(Network::Mainnet.ws_url(), key, ["BTC"])?;
    loop {
        match prices.next().await? {
            Output::Prices(frame) => {
                for row in frame.prices() {
                    println!("{} {} mark {}", row.time, row.coin, row.mark_px);
                }
            }
            Output::Gap { reason, .. } => eprintln!("gap not filled: {reason}"),
            _ => {} // reconnects, replayed rows and other outputs
        }
    }
}
```

When streaming:

- **Gaps are reported, never skipped.** Rows recovered after a reconnect arrive as `Replayed` or `GapFilled`. A hole the supervisor cannot fill arrives as `Gap` or `SessionLost`.
- **No duplicates.** The price stream drops rows that both the replay and the live frames deliver.
- **Match with a wildcard arm.** `Output` and `Hip4Output` are `#[non_exhaustive]`, so new outputs do not break your build.
- **The connect URL carries the key.** Do not log it.

`ws::Hip4Supervisor` works the same way for HIP-4 registrations and settlements. `l2Book` has types but no supervisor: each frame is a full book, so a reconnect needs no replay.

## What the client guarantees

- **Complete history or an error.** Price history is split until every page is short, within 64 requests and 24 levels of splitting. Past those bounds the call fails with `Error::Incomplete` instead of returning part of the range.
- **Only rate limits are retried.** HTTP 429 is retried up to 3 times within 90 seconds, following `Retry-After` when given. Every other failure returns at once.
- **Bounded requests.** Each request has a 20-second timeout and an 8 MiB body limit; `with_timeout` and `with_response_limit` change them.
- **Typed rows, checked against mainnet.** Unknown fields are kept in `extra`. A row that breaks the documented shape fails the read instead of being skipped. The types are tested against recorded mainnet responses in `tests/fixtures/`, and against live mainnet with `just live`.
- **Post-quantum TLS.** HTTP and WebSocket connections offer the hybrid key exchange `X25519MLKEM768` (rustls over aws-lc-rs), which Hydromancer negotiates, so recorded traffic stays protected against a future quantum attacker.
- **Read-only.** Nothing is signed or written. The API key is the only credential.

## Status

- Version 0.3.0, before 1.0: minor versions may change the API. See the [changelog](CHANGELOG.md).
- `Network::Testnet` exists, but Hydromancer testnet did not serve `perpPrices` when last checked, so the live checks cover mainnet only.

## Development

For setup, the test layout and pull requests, see the [contributing guide](CONTRIBUTING.md).

```sh
just test     # unit, integration and doc tests, offline
just coverage # line coverage and a local HTML report
just ci       # fmt, clippy, docs, feature combinations, MSRV, deny, package
just live     # read-only checks against mainnet; needs HYDROMANCER_API_KEY
just doctor   # check the tools the recipes need
```

## Security

CI checks Rust dependencies against RustSec advisories and scans commit history for secrets with Gitleaks on pull requests, pushes to `main` and a weekly schedule. Run `just security` locally to run both scans and check dependency policy. See the [security policy](SECURITY.md) for the checks and how to report a vulnerability.

## Licence

[MIT](LICENSE) © 2026 Outcome Labs.
