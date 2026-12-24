#!/usr/bin/env bash
# Run CI's test job in the current checkout:
#   mise run verify
# Runs cargo fmt --check, cargo clippy --all-targets -- -D warnings,
# the size ratchet tests and check (tools/lint-ratchet), the find-tasks python tests,
# and cargo test.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

# rustup picks the toolchain from the checkout's rust-toolchain file.
if [[ -x "${CARGO_HOME:-$HOME/.cargo}/bin/cargo" ]] && ! cargo --version >/dev/null 2>&1; then
  export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"
fi

cargo fmt --check
cargo clippy --all-targets -- -D warnings
python3 tests/lint_ratchet_test.py
python3 tests/find_tasks_test.py
tools/lint-ratchet
# As in CI: no config.toml, so a test that needs governing must turn it on itself. The tests drop
# inherited NICELY* variables themselves (tests/support/scrubbed.rs).
XDG_CONFIG_HOME="$(mktemp -d)" cargo test
