#!/usr/bin/env bash
# What CI checks. The workflows of both forges (.github and .forgejo) call this
# script, so their steps cannot drift apart. By hand: `scripts/ci.sh lint unit`.
set -euo pipefail
cd "$(dirname "$0")/.."

# One set for every combination of the features the code has a `cfg` for.
SETS=("--no-default-features" "--no-default-features --features audit-core" "--all-features")

lint() {
  cargo fmt --all -- --check
  for set in "${SETS[@]}"; do
    # shellcheck disable=SC2086
    cargo clippy --all-targets $set -- -D warnings
  done
  # On its own: with --workspace its features would be added to every set above.
  cargo clippy -p api-client-integration --all-targets -- -D warnings
  RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
}

unit() {
  for set in "${SETS[@]}"; do
    # The library alone first: what only a dev-dependency turns on must not
    # hide a feature that is missing from [dependencies].
    # shellcheck disable=SC2086
    cargo check --lib $set
    # shellcheck disable=SC2086
    cargo test --lib $set
  done
  cargo test --all-features --test heap
  cargo test --all-features --doc
}

# Needs a container runtime.
integration() {
  cargo test -p api-client-integration
}

for step in "$@"; do
  "$step"
done
