<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Outcome-xyz/hip4/2b08a86c1c84cedb609056e0a38925f46b2be0f5/assets/outcome-icon-light.svg">
  <img src="https://raw.githubusercontent.com/Outcome-xyz/hip4/2b08a86c1c84cedb609056e0a38925f46b2be0f5/assets/outcome-icon-dark.svg" alt="Outcome" width="32" height="32">
</picture>

# outcome-hydromancer-rs

[![CI status on main](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Security scans on main](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml?query=branch%3Amain)
[![Minimum Rust version 1.88](https://img.shields.io/badge/MSRV-1.88-blue)](Cargo.toml)
[![MIT license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**A typed Rust client for [Hydromancer](https://hydromancer.xyz), a hosted API for Hyperliquid data: price history, [HIP-4 outcome markets](https://hyperliquid.gitbook.io/hyperliquid-docs/hyperliquid-improvement-proposals-hips/hip-4-outcome-markets), and live WebSocket streams.** Developed by [Outcome Labs](https://outcome.xyz).

Hydromancer serves Hyperliquid data over HTTP (`/info`) and WebSocket, behind an API key. This crate builds the requests, decodes the responses into Rust types, and handles the parts that are easy to get wrong: paging, splitting large history ranges, rate-limit retries, and resuming a stream after a disconnect.

For example, `perp_price_history` for BTC over the last hour returns every accepted oracle round in that hour. If a page comes back full, the client splits the range and fetches each half, so you get the whole hour or an error, never a silent gap.

## What you can read

| You want | Call | Feature |
| --- | --- | --- |
| A perp's mark and oracle prices over a time range | `perp_price_history` | `client` or `blocking` |
| Every oracle price update of a coin over a time range | `oracle_price_history` | `client` or `blocking` |
| HIP-4 venues | `outcome_venues` | `client` or `blocking` |
| Open HIP-4 markets and their questions | `all_registered_outcomes`, `registered_outcomes` (one page), `registered_outcomes_by_id` | `client` or `blocking` |
| Settled HIP-4 markets | `settled_outcomes`, `settled_outcomes_by_id` | `client` or `blocking` |
| Candles of a coin, such as an outcome side (`#28510`) | `candle_snapshot` | `client` or `blocking` |
| Any other `/info` request, as JSON | `info` | `client` or `blocking` |
| Live perp prices | `ws::Supervisor` | `ws` |
| Live HIP-4 registrations and settlements | `ws::Hip4Supervisor` | `ws` |
| `l2Book` order books | Types in `books`; run the socket yourself with `ws::Connector` | none (types), `ws` (socket) |
| HIP-4 markets in Hyperliquid's own `outcomeMeta` / `settledOutcome` shape | `outcome_meta`, `settled_outcome`, and the `compat` renderers | `hyperliquid-compat` |

`Client` (async, `client` feature) and `BlockingClient` (`blocking` feature) have the same methods. With no feature, the crate is just the response types and the `Network` endpoint table.

## What it promises

- **Complete history or an error.** Price history is split until every page is short, within 64 requests and 24 levels of splitting. Past those bounds the call fails with `Error::Incomplete` instead of returning part of the range.
- **Retries only rate limits.** HTTP 429 is retried up to 3 times within 90 seconds, following `Retry-After` when given. Every other failure returns at once.
- **Bounded requests.** Each request has a 20-second timeout and an 8 MiB body limit; `with_timeout` and `with_response_limit` change them.
- **Typed rows, decimals as text.** Prices and volumes stay decimal strings, so you choose the arithmetic. Unknown fields are kept in `extra`. A row that breaks the documented shape fails the read instead of being skipped.
- **Streams report gaps.** After a disconnect both stream supervisors resume the session from the last cursor; the price stream also drops rows that replay and live frames both deliver. A hole they cannot fill comes out as a `Gap` or `SessionLost` output, never as a silent skip.
- **Read-only.** Nothing is signed or written. The API key is the only credential.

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

The examples come in pairs, an HTTP read and a WebSocket stream, for prices and for outcome markets. All read mainnet. From a checkout, set `HYDROMANCER_API_KEY` and run the `just` command. Stop a stream with Ctrl-C.

| Example | Command | What it shows |
| --- | --- | --- |
| [price_history](examples/price_history.rs) | `just mainnet::price-history xyz:GOLD` | HTTP: the last minute of a perp's prices |
| [price_stream](examples/price_stream.rs) | `just mainnet::price-stream BTC ETH` | WebSocket: live prices, resuming after disconnects |
| [outcome_markets](examples/outcome_markets.rs) | `just mainnet::outcome-markets out` | HTTP: a venue's open markets and questions |
| [outcome_events](examples/outcome_events.rs) | `just mainnet::outcome-events out` | WebSocket: live market registrations and settlements |

HIP-3 perps carry their dex prefix (`xyz:GOLD`).

## Code map

| Concern | Modules |
| --- | --- |
| Response types | `prices`, `outcomes`, `candles`, `books` (`l2Book`), `events` (HIP-4 market events), `messages` (WebSocket frames) |
| Endpoints and the API key variable | `network` |
| HTTP reads | `Client`, `BlockingClient` over one shared read path; `RateLimitRetry`; `Error` |
| Metrics hooks | `observe` (`Observer`, `Call`) |
| WebSocket | `ws` (`Supervisor`, `Hip4Supervisor`, and the `Connector` / `Transport` traits for custom sockets) |
| Hyperliquid shapes | `compat` (`hyperliquid-compat` feature) |

## Status

- Version 0.3.0, before 1.0: minor versions may change the API. See the [changelog](CHANGELOG.md).
- The response types are checked against recorded mainnet responses in `tests/fixtures/`, and against live mainnet with `just live` (run locally with your own key).
- `Network::Testnet` exists, but Hydromancer testnet did not serve `perpPrices` when last checked, so the live checks cover mainnet only.
- `l2Book` has types but no supervisor: each frame is a full book, so a reconnect needs no replay.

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
