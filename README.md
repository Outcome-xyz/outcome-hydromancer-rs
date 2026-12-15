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
Read price history, executions, order books, and [HIP-4 outcome markets](https://hyperliquid.gitbook.io/hyperliquid-docs/hyperliquid-improvement-proposals-hips/hip-4-outcome-markets) over HTTP. Stream live prices, market events, and order-level updates over WebSocket. The client is read-only.

The client handles typed reads, bounded responses, rate-limit retries, and recovery for the price and market event supervisors.

## Features

The default build has no features: the response types and the `Network` endpoints, with no HTTP or async dependency.

| Feature | Adds |
| --- | --- |
| `client` | `Client`, async on Tokio |
| `blocking` | `BlockingClient`, the same methods without an async runtime |
| `ws` | `ws::Supervisor` for prices and `ws::Hip4Supervisor` for HIP-4 events, both with session resume. `ws::L4Session` streams order updates for one subscription and optional perp prices on one connection. |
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
| Any `/info` request, as JSON or exact bytes | `info`, `info_raw` |
| Latest order status by user and order ID | `order_status_by_oid`, then `RawResponse::order_status` |
| Live prints and unaggregated account fills | `executions::ExecutionChannel::subscribe`, `ExecutionFrame::decode` |
| Trade and fill history pages | `trades_by_time`, `fills_by_time` |
| By-ID outcomes and perp price history with exact bytes | `registered_outcomes_by_id_raw`, `settled_outcomes_by_id_raw`, `perp_price_history_raw` |
| Independent L4 snapshots | `l4_book`, `books::L4Snapshot::decode` |
| Live L4 and perp prices on one socket | `ws::L4Session` |
| Decode saved L4 and perp-price WebSocket payloads | `ws::L4Decoder` |
| Live perp prices | `ws::Supervisor` |
| Live HIP-4 registrations and settlements | `ws::Hip4Supervisor` |
| `l2Book` order books | Types in `books`; run the socket yourself with `ws::Connector` |
| `bbo` best bid and offer | `books::BboSubscription`, `messages::BboFrame`; run the socket yourself with `ws::Connector` |

## Add to a Rust project

Version 0.3.0 is a release candidate. Until published, use this checkout as a path dependency for the new APIs. The registry examples below target 0.2.0.

Use Rust 1.94.1 or later. For async HTTP reads, add this to your `Cargo.toml`:

```toml
[dependencies]
outcome-hydromancer-rs = { version = "0.2.0", features = ["client"] }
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
cargo add outcome-hydromancer-rs@0.2.0 --features client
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

`ws::Hip4Supervisor` works the same way for HIP-4 registrations and settlements. `l2Book` and `bbo` have types but no supervisor: each frame is complete, so a reconnect needs no replay. `bbo` sends nothing on subscribing, only when the best bid or ask changes.

## Keep exact HTTP receipts

Both HTTP clients return a `RawResponse` from `info_raw` and the raw endpoint methods. The receipt contains the exact request and response bodies, the final HTTP status, and the original `Retry-After` header bytes. Call `success_body()` to check the status before decoding. A detected API key echo fails with `Error::CredentialEcho`.

Set `with_response_limit` to cap each response and `with_timeout` to bound each attempt. Set `with_deadline` on a client clone to share an absolute deadline across attempts. The receipt holds the final attempt. Use `with_retry(RateLimitRetry::none())` when you need every 429 body or manage the retry budget yourself.

Build an `ExecutionHistoryRequest` for a single trade or fill page. Save the receipt and use `decode_trades` or `decode_fills` for its ordered rows and next cursor. Pass the token back with `request.cursor(token)`. Hydromancer supplies the trade cursor. A full bare-array fill page continues from the final row's `time_txIndex` token. The decoder rejects a full fill page with an ambiguous boundary. Track total pages, bytes, and durably committed cursors in your application.

The by-ID and perp-price receipt methods each issue a single page request. Use the existing typed methods for automatic batching or price range subdivision.

## HIP-4 order and execution evidence

The [mainnet capability matrix](tests/fixtures/hip4/README.md) shows where each field comes from. **L4 alone cannot identify the original order side or guarantee native queue priority.** A YES bid and a NO ask can share one order ID. Never count them as two independent orders.

- Both HTTP clients return an exact receipt from `order_status_by_oid(user, oid)`. Call `receipt.order_status()?` for a borrowed `Option<OrderStatus>`. A missing index entry stays unknown. Compare `order.coin` with the registration's `yes_asset_id` and `no_asset_id`. Use the reported side and limit price only from the moment you observed the lookup.
- For history, deserialize `executions::Fill` or `Trade` from each page row with `serde::Deserialize`. Keep the page alive while borrowing its strings. For watched accounts, `OrderUpdate` decodes individual `userOrderUpdates` rows, including the original timestamp text. A status reports a limit price. A fill reports an execution price.
- Subscribe with `ExecutionChannel::AllFills` and `ExecutionChannel::Trades` on a separate bounded transport. Pass the original data bytes and a byte cap to `ExecutionFrame::decode`. Handle control messages separately, verify the coin scope, and track each channel's sequence and each connection boundary. This decoder has no replay or deduplication state. Never log the connection URL or unscreened transport data.
- A fill gives one account's order ID, direction and crossing flag. Check the direction before treating it as a trade. Trade IDs can agree or differ on complementary coins. No verified cross-coin match key or complete maker/taker pairing is available.

## Stream and checkpoint L4 books

Enable `ws` and one HTTP feature. Use one `books::L4BookRequest` for the two outcome coins. Pass that scope to `ws::L4Session::connect` and pass `Some(&["BTC"])` to receive perp prices on the same connection. The L4 subscription uses `merge: false` to keep coin subscriptions separate. This does not change mirrored outcome orders.

1. Open a fresh session and start polling `next`. Stamp and journal the WebSocket application payload in its callback, which runs before protocol decoding. Check the returned acknowledgement, data event, or gap.
2. Fetch `client.l4_book(&scope)` independently. Pass the successful body's bytes to `L4Snapshot::decode` with your `L4SnapshotLimits`. The decoder preserves the original market and order sequence, IDs, and exact decimal strings.
3. Buffer live blocks while fetching the snapshot. Discard blocks through the snapshot height and require the next block to be exactly one higher. Fetch a newer snapshot if the buffer starts too late. Fetch another independent snapshot for each checkpoint comparison. Your application owns alignment, ordering across feeds, and comparisons.
4. On any `L4Gap`, end continuity for the session. Open a fresh subscription and bootstrap again before using updates. The SDK surfaces every socket loss, rejected subscription, sequence gap, live block height gap and recovery-unavailable control.

A short mainnet cursor replay reached the next live block. An older cursor returned an incomplete replay. Chunked recovery and sparse replay coverage remain unqualified. A replay or reconnect control ends the session with a gap.

Keep the `tungstenite` log target below debug level when using the built-in WebSocket connector. Wire logs can include upgrade URLs and server echoes. The connector checks the application logger before every connection, and the transport checks it again before L4 reads.

### Decode recorded payloads

With the `ws` feature, `L4Decoder::new(&scope, Some(&["BTC"]))` decodes saved application payloads synchronously without a socket, API key, or async runtime. Use the same coin scopes as the capture and call `decode(&payload)` in receive order. Use `L4Decoder::with_message_limit` when the capture used a custom byte limit.

Create a decoder at the start of each recorded connection and replace it at every connection boundary. Sequences start at one on each channel. A gap ends the decoder. Your application uses the journal's connection boundaries, aligns snapshots, and compares checkpoints.

## What the client guarantees

- **Complete history or an error.** Price history is split until every page is short, within 64 requests and 24 levels of splitting. Past those bounds the call fails with `Error::Incomplete` instead of returning part of the range.
- **Only rate limits are retried.** HTTP 429 is retried up to 3 times within 90 seconds, following `Retry-After` when given. Every other failure returns at once.
- **Bounded requests.** Each request has a 20-second attempt timeout and an 8 MiB body limit. Use `with_timeout`, `with_response_limit`, and `with_deadline` to set the bounds you need.
- **Typed rows, checked against mainnet.** Outcome metadata keeps unknown fields in `extra`. Execution views skip unknown fields, so retain the original bytes. A row that breaks the documented shape fails the read instead of being skipped. The types are tested against recorded mainnet responses in `tests/fixtures/`, and against live mainnet with `just live`.
- **Post-quantum TLS.** HTTP and WebSocket connections offer the hybrid key exchange `X25519MLKEM768` (rustls over aws-lc-rs), which Hydromancer negotiates, so recorded traffic stays protected against a future quantum attacker.
- **Read-only.** Nothing is signed or written. The API key is the only credential.

## Status

- Version 0.3.0 (unreleased). Before 1.0, minor versions may change the API. See the [changelog](CHANGELOG.md).
- `Network::Testnet` exists, but Hydromancer testnet did not serve `perpPrices` when last checked, so the live checks cover mainnet only.

## Development

For setup, the test layout and pull requests, see the [contributing guide](CONTRIBUTING.md).

```sh
just test     # unit, integration and doc tests, offline
just coverage # line coverage and a local HTML report
just ci       # fmt, clippy, docs, feature combinations, MSRV, deny, package
just live     # read-only checks against mainnet; needs HYDROMANCER_API_KEY
just mainnet::l4-check  # run only the L4 mainnet check
just doctor   # check the tools the recipes need
```

## Security

CI checks Rust dependencies against RustSec advisories and scans commit history for secrets with Gitleaks on pull requests, pushes to `main` and a weekly schedule. Run `just security` locally to run both scans and check dependency policy. See the [security policy](SECURITY.md) for the checks and how to report a vulnerability.

## Licence

[MIT](LICENSE) © 2026 Outcome Labs.
