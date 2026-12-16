# Changelog

Notable changes to `outcome-hydromancer-rs`. Before 1.0, a minor version may break the API; each breaking change below says how to migrate.

## Unreleased

## 0.3.1 (2026-12-16)

- `Hip4Supervisor` now reports `Hip4GapReason::ReplayGap` when a multi-chunk replay stops early. Hydromancer flags that with `hasGap` on the last chunk, which was ignored, so the missing events went unnoticed. A replay can now yield two gaps: one before its first chunk and one after its last.

## 0.3.0 (2026-12-15)

- Add borrowed `executions` views of order statuses, trades and account fills, coin-scoped subscriptions and bounded live frame decoding. Keep complementary prints distinct. No cross-coin match identity is assumed.
- Add `order_status_by_oid` to both clients and `RawResponse::order_status` for validated lookups.
- Live L4 now reports `L4Gap::Height` on skipped, repeated or reversed block heights even with consecutive sequence numbers. Rebootstrap on this gap. When replaying historical excerpts, keep full consecutive blocks or start a fresh decoder at each break.
- Record [HIP-4 mainnet evidence](tests/fixtures/hip4/README.md), including a queue disagreement and the limits of cursor recovery.
- Add the `bbo` channel: `books::BboSubscription` builds per-coin and all-coins (`marketTypes`) requests, and `ServerMessage::Bbo` decodes frames into `messages::BboFrame` and `books::Bbo`, with an empty side as `None`. Frames are pinned against recorded mainnet sessions. The all-coins form needs Hydromancer's `bboAll` add-on.
- Refuse all connections through the built-in WebSocket connector when tungstenite wire logging could expose API keys.

## 0.2.0 (2026-12-07)

- Both HTTP clients expose `RawResponse` with the exact request and response bodies, HTTP status, and `Retry-After`. Set an absolute deadline with `with_deadline`. Redirects and retries outside the SDK's 429 policy are disabled so each receipt corresponds to its recorded request.
- Add raw receipts for trades, fills, registered and settled outcomes by ID, and perp price history. Execution pages expose continuation tokens for caller-managed checkpoints.
- Add `L4BookRequest` and a bounded binary snapshot decoder with the `client` and `blocking` features.
- Add `ws::L4Session` for both outcome coins and optional perp prices on one connection. It exposes the original WebSocket application payloads before decoding and reports gaps explicitly. Recovery uses a new subscription and HTTP bootstrap while L4 cursor replay remains unverified.
- Add `ws::L4Decoder` for synchronous decoding of saved application payloads. It shares scope and sequence validation with `L4Session` and requires no socket, API key, or async runtime.
- Require `serde_json` 1.0.157 or later for the fixes to RUSTSEC-2026-0649 and RUSTSEC-2026-0650.

## 0.1.0 (2026-12-06)

The first version on crates.io, and the first under this name. It replaces the internal `ext-hydromancer` 0.1 and `out-hydromancer-rs` 0.2, which were never published; the changes below are against `out-hydromancer-rs` 0.2.

### Breaking changes

- **Crate name.** `outcome-hydromancer-rs`; import as `outcome_hydromancer_rs`. The repository is `Outcome-xyz/outcome-hydromancer-rs`.
- **Module paths.** `Client`, `BlockingClient`, `RateLimitRetry`, `Error` and `Result` are at the crate root. `types` is split into `prices`, `outcomes`, `candles`, `events` and `messages`; `net` is `network`. The `ws` types are re-exported as `ws::*`; its submodules are private.
- **Errors.** `Error::FailClosed(String)` and `anyhow` give way to typed variants: `InvalidRequest`, `Status`, `Timeout`, `ResponseTooLarge`, `UnexpectedResponse`, `Incomplete`, `Json`, `Http`. Both clients reject an empty API key.
- **Typed rows.** Responses decode into `Outcome`, `Question`, `Venue`, `SideStats`, `Candle` and the price rows. Decimals are strings, not `f64`; fields absent on some endpoints are `Option`; unknown fields are kept in `extra`. A row that breaks the documented shape fails the read instead of being skipped.
- **`hyperliquid-compat` feature.** `outcome_meta`, `complete_outcome_meta`, `outcome_meta_matching`, `settled_outcome` and the `compat` renderers (was `outcome_meta`) need it. `identity_meta` is `outcome_meta_since`.
- **Observer.** Named as in `outcome-hip`: `Observer::on_call` receives a `&Call { kind, result, elapsed }`, and failed reads go to `Observer::on_failure`. `CallResult::Failed` (label `failed`) covers a non-2xx other than 429 or a connection failure. Both clients report the `/info` request type as `kind` (was `"info"` or a client-specific name). `CallResult::parse` is removed.
- **WebSocket.** `GapFiller::fill` returns `Box<dyn Error + Send + Sync>`; `Output::Gap` and `Hip4Output::Gap` carry `GapReason` / `Hip4GapReason` instead of a string. `Tracker` and `PerpPricesStream` are no longer public. For a channel of your own, use `Connector` / `Transport` with `network::ws_connect_url` and `messages::pong_payload`.
- **`#[non_exhaustive]`** on public enums, `ws` outputs and configs: match with a wildcard arm, and build configs from `Default`.

| `out-hydromancer-rs` 0.2 | 0.1 |
| --- | --- |
| `client::Client`, `blocking::BlockingClient` | `Client`, `BlockingClient` |
| `Client::with_base(String, String)` | `Client::with_base(&str, String)` |
| `info(Value)` | `info(&Value)` |
| `outcome_venues_overview()` | `outcome_venues()` → `Vec<Venue>` |
| `registered_outcomes(venue, limit)`, `settled_outcomes(..)` | Same names → `OutcomesPage` (rows, questions, cursor) |
| `registered_outcomes_walk(venue)`, `all_registered_outcomes()` | `all_registered_outcomes(Option<&str>)` → `Outcomes` |
| `registered_outcomes_by_id(ids)`, `settled_outcomes_by_id(ids)`, `settled_by_id(outcomes, questions)` | `registered_outcomes_by_id(outcomes, questions)`, `settled_outcomes_by_id(outcomes, questions)`: any number of ids, batched → `Outcomes` |
| `registered_question_member`, `settled_question_member(s)` | `Outcomes::first_named_member(question)` after a by-id read |
| `perp_price_history` → rows, `perp_price_history_with_height` | `perp_price_history` → `PriceHistory { rows, observed_through_ms }` |
| `BlockingClient::history(coin, dex, start, end)` | `oracle_price_history(&OraclePriceHistoryRequest)` on both clients |
| `BlockingClient::registration(id)` | `registered_outcomes_by_id(&[id], &[])` |
| `BlockingClient::network()` | Keep the `Network` you passed to `new` |
| `registered_outcome_stats`, `OutcomeTradeStats`, `outcome_volume_notional` | Read `yes_stats` / `no_stats` on `Outcome` and sum with your own decimal type |
| `PerpPriceHistoryRequest::include_height()`, `payload()` | Removed: the client always asks for the indexed tip |
| `net::ws_connect_url`, `types::pong_payload` | `network::ws_connect_url`, `messages::pong_payload` |

### Added

- `BlockingClient` has every `Client` method and the same 429 retry.
- `oracle_price_history` for `oraclePriceHistoryByTime`, split like `perp_price_history`.
- `with_timeout` (default 20 s) and `with_response_limit` (default 8 MiB) on both clients.
- `network::API_KEY_ENV` (`HYDROMANCER_API_KEY`), `network::api_key_from_env`, and `from_env` on both clients.
- `candle_snapshot` returns open, high, low and close.
- `l2Book` order-book types: `books::{L2Book, BookLevel, BookDepth, L2BookSubscription}` and `ServerMessage::L2Book(L2BookFrame)`, checked against a recorded mainnet session. `L2BookSubscription::unsubscribe` repeats the subscribed depth, which Hydromancer needs to match it.

### Changed

- The registered-outcomes walk sends `"kind": "all"`, so it can return rows the `out-hydromancer-rs` 0.2 walk did not.
- An empty id list for a by-id read returns an empty result instead of an error.
- The rendered `settledOutcome` always carries `details`, empty when Hydromancer has no text, so `outcome-hip4` can read it.
- Edition 2024; the minimum Rust version is 1.94.1, as in `outcome-hyperliquid-rs`.
- **Post-quantum TLS.** HTTP and WebSocket share one rustls config over aws-lc-rs that offers the hybrid key exchange `X25519MLKEM768` first (was *ring*, classical only); Hydromancer mainnet and testnet negotiate it. Building needs a C compiler for `aws-lc-sys`.
- The live tests read `HYDROMANCER_API_KEY`, like the examples (was `HYDROMANCER_API_KEY_MAINNET`). The examples are renamed by data and transport: `price_history`, `price_stream`, `outcome_markets`, `outcome_events`.
