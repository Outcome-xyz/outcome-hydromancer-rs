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

The weekly [live checks](.github/workflows/live.yml) read the `HYDROMANCER_API_KEY_MAINNET` repository secret. Pull requests, including those from forks, never receive it. Anyone with write access can still run the workflow by hand on their own branch, and that branch's code then sees the key. To limit the key to `main`, store it in a GitHub environment that allows only `main` and name that environment in the workflow. Give the checks a dedicated key with its own rate budget.

An application that depends on this crate resolves its own lockfile, so scan that lockfile as well.

## Using the crate safely

- Treat the Hydromancer API key as a secret. Load it from the environment or a secret store, never from source.
- The WebSocket connect URL carries the key as a query parameter (`token=`). Do not log connect URLs.
- HTTP errors and observer reports include up to 300 characters of the response body. The crate does not add the API key to errors, reports or `Debug` output; the clients do not implement `Debug`.
