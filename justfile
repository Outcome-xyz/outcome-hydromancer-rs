set shell := ["zsh", "-cu"]

# Every recipe runs offline against committed fixtures and local mock
# servers, except `live` and the `mainnet` module, which read Hydromancer
# with your API keys. Nothing in this repository writes or signs.

# Read-only demos and focused checks against Hydromancer mainnet.
mod mainnet

# List the recipes.
default:
    @just --list --unsorted

# Run every non-test quality gate without modifying files.
check:
    cargo fmt --all -- --check
    cargo clippy --locked --all-targets --all-features -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --all-features

# Run the offline test suite, doctests included.
test:
    cargo test --locked --all-features

# Measure line coverage of the library (`src/`) and write an HTML report to target/coverage.
coverage:
    #!/usr/bin/env zsh
    set -euo pipefail
    report=target/coverage
    mkdir -p "$report"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --locked --all-features --lib --tests --examples --no-report
    exclude='/(tests|examples)/'
    cargo llvm-cov report --html --output-dir "$report" --ignore-filename-regex "$exclude"
    cargo llvm-cov report --json --summary-only --ignore-filename-regex "$exclude" | python3 scripts/coverage-summary.py "$report/percentage.txt" > "$report/summary.md"
    cat "$report/summary.md"

# Check each feature on its own, so feature unification cannot hide a missing gate.
features:
    #!/usr/bin/env zsh
    set -euo pipefail
    cargo clippy --locked --all-targets --no-default-features -- -D warnings
    cargo test --locked --no-default-features
    for feature in client blocking ws hyperliquid-compat client,hyperliquid-compat blocking,hyperliquid-compat; do
      cargo clippy --locked --all-targets --no-default-features --features "$feature" -- -D warnings
      RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --no-default-features --features "$feature"
    done

# Check the library builds on the minimum Rust version in Cargo.toml. Tests and
# examples are left out: their dev-dependencies may need a newer Rust.
msrv:
    #!/usr/bin/env zsh
    set -euo pipefail
    version=$(sed -n 's/^rust-version = "\(.*\)"/\1/p' Cargo.toml)
    if ! rustup toolchain list | grep -q "^${version}"; then
      print -u2 "missing  Rust ${version}; install with: rustup toolchain install ${version} --profile minimal"
      exit 1
    fi
    cargo "+${version}" check --locked --lib --all-features

# Check advisories, licences, duplicates, wildcards and sources (deny.toml).
deny:
    cargo deny --locked check

# Scan the lockfile against RustSec and the history for committed secrets.
security: deny
    cargo audit --file Cargo.lock
    gitleaks git --redact --log-opts=HEAD

# Package the crate as crates.io would, without uploading it.
publish-check:
    cargo publish --locked --dry-run

# Every gate CI runs.
ci: check test features msrv deny publish-check

# Format and apply clippy's machine-applicable fixes.
fix:
    cargo fmt --all
    cargo clippy --fix --allow-dirty --all-targets --all-features

# The testnet test runs only when HYDROMANCER_API_KEY_TESTNET is set.
# Run the live tests (read-only, about 4 minutes; needs HYDROMANCER_API_KEY).
live:
    #!/usr/bin/env zsh
    set -euo pipefail
    [[ -n "${HYDROMANCER_API_KEY:-}" ]] || { print -u2 "missing  HYDROMANCER_API_KEY"; exit 1; }
    cargo test --locked --all-features --test mainnet -- --ignored
    if [[ -n "${HYDROMANCER_API_KEY_TESTNET:-}" ]]; then
      cargo test --locked --all-features --test testnet -- --ignored
    else
      print "skipped  testnet (HYDROMANCER_API_KEY_TESTNET is not set)"
    fi

# Verify the tools the recipes above need.
doctor:
    #!/usr/bin/env zsh
    set -euo pipefail
    failed=0
    for tool in cargo rustup just; do
      if command -v "$tool" >/dev/null 2>&1; then print "ok       $tool"; else print "missing  $tool"; failed=1; fi
    done
    version=$(sed -n 's/^rust-version = "\(.*\)"/\1/p' Cargo.toml)
    if rustup toolchain list | grep -q "^${version}"; then
      print "ok       Rust ${version} (MSRV)"
    else
      print "missing  Rust ${version} (rustup toolchain install ${version} --profile minimal)"
      failed=1
    fi
    if deny_version=$(cargo deny --version 2>/dev/null); then
      print "ok       ${deny_version}"
    else
      print "missing  cargo-deny (cargo install --locked cargo-deny)"
      failed=1
    fi
    for tool in cargo-audit gitleaks; do
      if command -v "$tool" >/dev/null 2>&1; then print "ok       $tool"; else print "optional $tool (just security)"; fi
    done
    exit "$failed"
