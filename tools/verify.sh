#!/usr/bin/env bash
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

# Constraint: rustup's cargo picks the toolchain from the checkout's rust-toolchain file.
if [[ -x "${CARGO_HOME:-$HOME/.cargo}/bin/cargo" ]] && ! cargo --version >/dev/null 2>&1; then
  export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"
fi

review-workflow comment-ban
cargo fmt --check
cargo clippy --all-targets -- -D warnings
python3 tests/lint_ratchet_test.py
python3 tests/find_tasks_test.py
tools/lint-ratchet
empty_config_home="$(mktemp -d)"
XDG_CONFIG_HOME="$empty_config_home" cargo test
