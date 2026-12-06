<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Outcome-xyz/hip4/2b08a86c1c84cedb609056e0a38925f46b2be0f5/assets/outcome-icon-light.svg">
  <img src="https://raw.githubusercontent.com/Outcome-xyz/hip4/2b08a86c1c84cedb609056e0a38925f46b2be0f5/assets/outcome-icon-dark.svg" alt="Outcome" width="32" height="32">
</picture>

# outcome-hydromancer-rs

[![CI status on main](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Security scans on main](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml?query=branch%3Amain)
[![Minimum Rust version 1.88](https://img.shields.io/badge/MSRV-1.88-blue)](Cargo.toml)
[![MIT license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Rust client for the [Hydromancer](https://hydromancer.xyz) API, developed by [Outcome Labs](https://outcome.xyz).\
Read Hyperliquid oracle price history and [HIP-4 outcome markets](https://hyperliquid.gitbook.io/hyperliquid-docs/hyperliquid-improvement-proposals-hips/hip-4-outcome-markets).\
Stream prices and market events over WebSockets that resume after a disconnect.

Example: ask for every accepted BTC oracle round in the last hour. If a response fills its 2,000-row page, the client splits the range and fetches each half. You get every round in the hour, or an error saying completeness could not be proven.

## What it promises

- **Complete history or an error.** Price history is split until every page is short, within at most 64 requests and 24 levels of splitting. Past those bounds the call fails with `Error::Incomplete` instead of returning a partial range.
- **Retries only rate limits.** Both clients retry HTTP 429 up to 3 times within 90 seconds, following `Retry-After` when given. Every other failure returns at once.
- **Bounded requests.** Each request has a 20-second timeout and an 8 MiB body limit; `with_timeout` and `with_response_limit` change them.
- **Typed rows, decimals as text.** Prices and volumes stay decimal strings, so you choose the arithmetic. Fields the crate does not know are kept in `extra`. A row that breaks the documented shape fails the read instead of being skipped.
- **Gaps are reported.** The `perpPrices` supervisor resumes the session from its last cursor and drops rows that replay and live frames both deliver. A hole it cannot fill surfaces as `Output::Gap` or `Output::SessionLost`.
- **Read-only.** Every request reads data; nothing is signed. A Hydromancer API key is the only credential.

## Features

The default build has the wire types and the `Network` URL table. Enable a feature for transport:

| Feature | Adds | Entry point |
| --- | --- | --- |
| `client` | Async `/info` reads with rate-limit retry | `Client` |
| `blocking` | The same reads, blocking | `BlockingClient` |
| `ws` | `perpPrices` and `hip4MarketEvents` streams with session resume | `ws::Supervisor`, `ws::Hip4Supervisor` |
| `hyperliquid-compat` | Hyperliquid-shaped `outcomeMeta` and `settledOutcome`, rendered from Hydromancer rows | `compat`, and `outcome_meta` on the clients |

Both clients have the same methods: price history (`perp_price_history`, `oracle_price_history`), outcomes and questions (`registered_outcomes`, `all_registered_outcomes`, `settled_outcomes`, `registered_outcomes_by_id`, `settled_outcomes_by_id`), venues (`outcome_venues`), candles (`candle_snapshot`), and `info` for any other `/info` request.

## Add to a Rust project

With Rust 1.88 or later, add the client from Git. The crate is not on crates.io yet.

```sh
cargo add outcome-hydromancer-rs --git https://github.com/Outcome-xyz/outcome-hydromancer-rs --features client
cargo add tokio --features macros,rt-multi-thread
```

## Read outcome markets

This lists the HIP-4 venues and the five newest open markets on the `out` venue. Set `HYDROMANCER_API_KEY` and `cargo run`.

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

Metrics and failure logs go through an `Observer` you supply with `with_observer`. Without one, nothing is reported.

### Examples

From a checkout, with `HYDROMANCER_API_KEY` set, each `just` command runs one example against mainnet. They only read. Stop a stream with Ctrl-C.

| Example | Command | What it shows |
| --- | --- | --- |
| [price_history](examples/price_history.rs) | `just mainnet::price-history xyz:GOLD` | The last minute of accepted oracle rounds for one perp |
| [price_stream](examples/price_stream.rs) | `just mainnet::price-stream BTC ETH` | Live rounds, resuming after disconnects |
| [outcome_markets](examples/outcome_markets.rs) | `just mainnet::outcome-markets out` | A venue's open markets and questions |
| [outcome_events](examples/outcome_events.rs) | `just mainnet::outcome-events out` | Live market registrations and settlements |

HIP-3 perps carry their dex prefix (`xyz:GOLD`).

## Code map

| Concern | Modules |
| --- | --- |
| Wire types | `prices`, `outcomes`, `candles`, `books` (`l2Book` order books), `events` (HIP-4 market events), `messages` (WebSocket frames) |
| Endpoints | `network` |
| HTTP reads | `Client`, `BlockingClient` over one shared read path; `RateLimitRetry`; `Error` |
| Metrics hooks | `observe` (`Observer`, `Call`) |
| WebSocket | `ws` (`Supervisor`, `Hip4Supervisor`, and the `Connector` / `Transport` traits for custom sockets) |
| Hyperliquid shapes | `compat` (`hyperliquid-compat` feature) |

## Status

- Version 0.3.0, before 1.0: minor versions may change the API. See the [changelog](CHANGELOG.md).
- The wire types are checked against recorded mainnet responses in `tests/fixtures/`, and against live mainnet with `just live` (run locally with your own key).
- `Network::Testnet` exists, but Hydromancer testnet did not serve `perpPrices` when last checked, so the live checks cover mainnet only.

## Development

For setup, the test layout and pull requests, see the [contributing guide](CONTRIBUTING.md).

```sh
just test     # unit, integration and doc tests, offline
just ci       # everything CI runs
just live     # read-only checks against mainnet; needs HYDROMANCER_API_KEY
just doctor   # check the tools the recipes need
```

## Security

CI checks dependencies against RustSec and scans the history for committed credentials on pull requests, pushes to `main` and weekly. See the [security policy](SECURITY.md) for the checks and how to report a vulnerability.

## Licence

[MIT](LICENSE) © 2026 Outcome Labs.
