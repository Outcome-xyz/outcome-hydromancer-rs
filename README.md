# outcome-hydromancer-rs

[![CI](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Security scans](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/Outcome-xyz/outcome-hydromancer-rs/actions/workflows/security.yml?query=branch%3Amain)
[![MSRV 1.88](https://img.shields.io/badge/MSRV-1.88-blue)](Cargo.toml)
[![MIT license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**A Rust client for the [Hydromancer](https://hydromancer.xyz) API, developed by [Outcome Labs](https://outcome.xyz).**
It reads Hyperliquid oracle price history and HIP-4 outcome markets, and streams prices and market events over WebSockets that resume after a disconnect.

Example: ask for every accepted BTC oracle round in the last hour. If one response fills its 2,000-row page, the client splits the range and fetches each half. You get every round in the hour, or an error saying completeness could not be proven.

**What it promises:**

- **Complete history or an error.** Price history is split until every page is short, within at most 64 requests and 24 levels of splitting. Past those bounds the call fails with `Error::Incomplete` instead of returning a partial range.
- **Retries only rate limits.** Both clients retry HTTP 429 up to 3 times within 90 seconds, following `Retry-After` when given. Every other failure returns at once.
- **Bounded requests.** Each request has a 20-second timeout and an 8 MiB body limit; `with_timeout` and `with_response_limit` change them.
- **Typed rows, decimals as text.** Responses decode into typed rows. Prices and volumes stay decimal strings, so you choose the arithmetic, and fields the crate does not know are kept in `extra`. A row that breaks the documented shape fails the read instead of being skipped.
- **Gaps are reported.** The `perpPrices` supervisor resumes the session from its last cursor and drops rows that replay and live frames both deliver. A hole that cannot be filled surfaces as `Output::Gap` or `Output::SessionLost`.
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

```toml
[dependencies]
outcome-hydromancer-rs = { git = "https://github.com/Outcome-xyz/outcome-hydromancer-rs", tag = "v0.3.0", features = ["client"] }
```

The crate is not on crates.io yet.

## Quick start

Run the offline tests first. They use committed fixtures and local mock servers, so no API key is needed:

```sh
just test
```

Then, with a Hydromancer API key, try the read-only mainnet demos. Each runs an example from `examples/`:

```sh
export HYDROMANCER_API_KEY=…
```

| Command | What it shows |
| --- | --- |
| `just mainnet::prices xyz:GOLD` | The last minute of accepted oracle rounds for one perp |
| `just mainnet::stream BTC ETH` | Live rounds, resuming after disconnects (Ctrl-C stops) |
| `just mainnet::outcomes out` | A venue's open HIP-4 markets and questions |
| `just mainnet::events out` | Live HIP-4 registrations and settlements (Ctrl-C stops) |

HIP-3 perps carry their dex prefix (`xyz:GOLD`). Metrics and failure logs go through an `Observer` you supply with `with_observer`. Without one, nothing is reported.

## Code map

| Concern | Modules |
| --- | --- |
| Wire types | `prices`, `outcomes`, `candles`, `events` (HIP-4 market events), `messages` (WebSocket frames) |
| Endpoints | `network` |
| HTTP reads | `Client`, `BlockingClient` over one shared read path; `RateLimitRetry`; `Error` |
| Metrics hooks | `observe` (`Observer`, `Call`) |
| WebSocket | `ws` (`Supervisor`, `Hip4Supervisor`, and the `Connector` / `Transport` traits for custom sockets) |
| Hyperliquid shapes | `compat` (`hyperliquid-compat` feature) |

## Status

- Version 0.3.0, before 1.0: minor versions may change the API.
- The response shapes were checked against Hydromancer mainnet; the dates are in the source comments. `just live` reruns those checks with your keys.
- The typed outcome, question, venue and candle models are checked against recorded mainnet responses in `tests/fixtures/`. They are stricter than the old hand-written parsers: a row that breaks the documented shape now fails the read.
- Testnet has one live test. The other live checks run against mainnet only, weekly in CI ([live checks](.github/workflows/live.yml)) and on demand with `just live`.

## More

- [API documentation](https://docs.rs/outcome-hydromancer-rs) (once published), or `cargo doc --all-features --open`
- [Contributing](CONTRIBUTING.md): build, test and pull requests
- [Security](SECURITY.md): automated checks and reporting a vulnerability
- [MIT license](LICENSE) © 2026 Outcome Labs
