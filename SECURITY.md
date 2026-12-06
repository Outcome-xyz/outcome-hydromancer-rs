# Security

## Report a vulnerability

Use **Report a vulnerability** on the [repository security page](https://github.com/Outcome-xyz/outcome-hydromancer-rs/security). If the button is missing, open an issue asking Outcome Labs for a private security contact, and keep the details out of that issue.

Include the crate version, the enabled features, the expected and observed behavior, and the potential impact. Redact API keys.

## Automated checks

| Check | What it checks | When it runs |
| --- | --- | --- |
| `cargo audit` | `Cargo.lock` against RustSec. A vulnerability fails the job; informational advisories print as warnings. | Pull requests, pushes to `main`, weekly, and before a release |
| Gitleaks | The Git history for committed credentials, with matches redacted. | Same as `cargo audit` |
| `just deny` | Advisories (including unsound, unmaintained and yanked crates), licences, wildcard versions and dependency sources against [deny.toml](deny.toml). Each exception there states its reason and when to remove it. | Every CI run |

Run all three locally with `just security`; it needs `cargo-deny`, `cargo-audit` and `gitleaks` on your path, and `just doctor` reports which are missing. Dependabot proposes Cargo and GitHub Actions updates weekly. Workflows pin each action to a commit SHA and grant read-only permissions, except the release job, which can create the release and request a crates.io publishing token.

No Hydromancer API key is stored in the repository or in CI. The live checks (`just live`) and the `just mainnet::` demos run locally and read the key from your environment.

An application that depends on this crate resolves its own lockfile, so scan that lockfile as well.

## Using the crate safely

- Treat the Hydromancer API key as a secret. Load it from the environment or a secret store, never from source.
- The WebSocket connect URL carries the key as a query parameter (`token=`). Do not log connect URLs.
- Connections use rustls over aws-lc-rs with TLS 1.2 or 1.3, and offer the hybrid post-quantum key exchange `X25519MLKEM768` first; Hydromancer negotiates it. Servers are verified against the bundled Mozilla roots (`webpki-roots`), not the system certificate store, so a TLS-intercepting proxy is rejected. The crate names its TLS provider, so a provider installed by the host process does not change it.
- HTTP errors and observer reports include up to 300 characters of the response body. The crate does not add the API key to errors, reports or `Debug` output; the clients do not implement `Debug`.
