# Contributing to outcome-hydromancer-rs

Bug reports, documentation fixes and pull requests are welcome. In a bug report, include the crate version, the enabled features, and a minimal example with the expected and observed behavior. Keep API keys out of reports, logs and test fixtures.

For a suspected vulnerability, follow the [private reporting instructions](SECURITY.md#report-a-vulnerability).

## Build and test

Install `rustup`, [`just`](https://just.systems), `zsh` and a C compiler (`aws-lc-sys` builds the TLS crypto), then run `just doctor` to check the rest. The repository pins its toolchain in [rust-toolchain.toml](rust-toolchain.toml).

| Command | What it runs |
| --- | --- |
| `just test` | Unit, integration and doc tests. Offline: committed fixtures and local mock servers. |
| `just coverage` | Line coverage of the library and an HTML report in `target/coverage/html`. Needs `cargo-llvm-cov` 0.9.3, the `llvm-tools-preview` component and Python 3.9+. |
| `just ci` | Everything CI runs: formatting, Clippy, docs, each feature alone, the minimum Rust version, `cargo-deny` and a packaging dry run. |
| `just security` | `cargo-deny`, `cargo audit` and a Gitleaks scan of the history. |
| `just live` | The ignored live tests. Read-only, about 4 minutes; needs `HYDROMANCER_API_KEY`. The testnet test runs only when `HYDROMANCER_API_KEY_TESTNET` is set. Local only: CI holds no API key. |
| `just mainnet::…` | Read-only demos against mainnet (`price-history`, `price-stream`, `outcome-markets`, `outcome-events`); need `HYDROMANCER_API_KEY`. |
| `just mainnet::l4-check` | The focused L4 mainnet check. Reads two independent snapshots and streams L4 and BTC prices on one socket. Needs `HYDROMANCER_API_KEY`. |

`just publish-check` packages the crate, so it fails on uncommitted changes. Commit first, or run `cargo publish --dry-run --allow-dirty`.

## Changing response shapes

Hydromancer's documentation does not always match what the API returns. When you change a wire type, add or update a fixture under `tests/fixtures/` with the response you observed, and note the network and date beside the type. Unit and integration tests load fixtures by name with `fixture` / `fixture_json` from `tests/common/fixtures.rs`.

`tests/hyperliquid_compat.rs` decodes the rendered `outcomeMeta` and `settledOutcome` with [`outcome-hip4`](https://crates.io/crates/outcome-hip4), the reader Hyperliquid clients use, and compares them with Hyperliquid's own responses. Run it after any change to `compat`. `outcome-hip4` is a dev-dependency only.

## Test layout

| Path | What it holds |
| --- | --- |
| `#[cfg(test)] mod tests` in `src/` | Unit tests that need private items, at the bottom of the file they test |
| `tests/books.rs`, `tests/events.rs`, `tests/network.rs`, `tests/http_error_log.rs`, `tests/hyperliquid_compat.rs` | Offline tests through the public API: decoding recorded frames, URLs, error logs, and the `compat` renderers with their `outcome-hip4` parity |
| `tests/l4/` | Offline L4 snapshot and WebSocket tests. The wire logging check runs in its own test binary because it installs a process-wide logger. |
| `tests/mainnet/` | Live mainnet checks, one module per area (`prices`, `streams`, `books`, `l4`, `outcome_meta`, `typed_reads`); ignored by default, run by `just live` |
| `tests/testnet.rs` | The live testnet check |
| `tests/common/` | Helpers shared by the test programs |
| `tests/fixtures/` | Recorded responses |

The minimum Rust version (1.94.1, as in `outcome-hyperliquid-rs`) applies to the library. `just msrv` checks the library alone, since dev-dependencies may need a newer Rust.

The [December HIP-4 fixtures](tests/fixtures/hip4/README.md) came from read-only SDK probes. The following earlier fixtures came from Outcast's local captures.

- `tests/fixtures/l4/snapshot_mainnet_2026-11-07.bin` is the recorded public market response for `#283600`. It contains no HTTP headers or credentials.
- `tests/fixtures/l4/updates_mainnet_2026-11-26.jsonl` contains selected L4 messages from `sports-mainnet-45913-reviewed-20261126T145311Z.sqlite`. Session and client IDs were removed and account addresses were replaced with test addresses. This recording covers a fresh subscription.
- `trades_by_time_mainnet_2026-11-02.json` is a recorded `#232500` page from Outcast's `tests/fixtures/history/mainnet.json`, with addresses and hashes redacted.

The wrapped fills page and scripted transport failures use offline mocks. The December captures include bare fill pages and both recent and stale cursor probes.

## Open a pull request

Target `main` and keep the diff to one change. Describe the effect a caller will see and list the checks you ran. For a bug fix, add a regression test when practical. For a change to a public API or a feature flag, update its rustdoc and the README, and add an entry to the [changelog](CHANGELOG.md); for a breaking change, say how to migrate.
