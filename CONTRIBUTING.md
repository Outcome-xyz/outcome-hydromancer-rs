# Contributing

Bug reports, documentation fixes and pull requests are welcome. In a bug report, include the crate version, the enabled features, and a minimal example with the expected and observed behavior. Keep API keys out of reports, logs and test fixtures.

For a suspected vulnerability, follow the [private reporting instructions](SECURITY.md#report-a-vulnerability).

## Build and test

Install `rustup`, [`just`](https://just.systems) and `zsh`, then run `just doctor` to check the rest. The repository pins its toolchain in [rust-toolchain.toml](rust-toolchain.toml).

| Command | What it runs |
| --- | --- |
| `just test` | Unit, integration and doc tests. Offline: committed fixtures and local mock servers. |
| `just ci` | Everything CI runs: formatting, Clippy, docs, each feature alone, the minimum Rust version, `cargo-deny` and a packaging dry run. |
| `just security` | `cargo-deny`, `cargo audit` and a Gitleaks scan of the history. |
| `just live` | The ignored live tests. Read-only, about 4 minutes; needs `HYDROMANCER_API_KEY_MAINNET`. The testnet test runs only when `HYDROMANCER_API_KEY_TESTNET` is set. CI also runs it weekly. |
| `just mainnet::…` | Read-only demos against mainnet (`prices`, `stream`, `outcomes`, `events`); need `HYDROMANCER_API_KEY`. |

`just publish-check` packages the crate, so it fails on uncommitted changes. Commit first, or run `cargo publish --dry-run --allow-dirty`.

## Changing response shapes

Hydromancer's documentation does not always match what the API returns. When you change a wire type, add or update a fixture under `tests/fixtures/` with the response you observed, and note the network and date beside the type.

## Open a pull request

Target `main` and keep the diff to one change. Describe the effect a caller will see and list the checks you ran. For a bug fix, add a regression test when practical. For a change to a public API or a feature flag, update its rustdoc and the README.
