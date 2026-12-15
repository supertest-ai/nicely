#!/usr/bin/env bash
# Build and test a commit in a clean checkout, once per tree.
#   mise run verify [-- <commit>]   (default HEAD)
# Runs CI's test job: cargo fmt --check, cargo clippy --all-targets -- -D warnings,
# the size ratchet (tools/lint-ratchet), cargo test. CI's otel recipe job is CI-only: it needs the otelcol-contrib build
# CI pins by sha256 (tests/otel/check.py), so a pass here does not cover it.
# A pass is recorded per tree (tools/lib.sh), so identical content is never
# verified twice. The checkout is a detached worktree reused across runs: tracked
# files match the commit exactly and untracked files are wiped except target/,
# keeping Cargo builds incremental.
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
source "$root/tools/lib.sh"
commit="$(git -C "$root" rev-parse --verify "${1:-HEAD}^{commit}")"
tree="$(git -C "$root" rev-parse "$commit^{tree}")"
pass="$(verify_pass_path "$tree")"

if [[ -f "$pass" ]]; then
  echo "verify: tree $tree already passed ($(head -1 "$pass"))"
  exit 0
fi

mkdir -p "$verify_cache/passed-v1"
# One run at a time per user. An flock on fd 9 belongs to this shell's open file
# description; children close fd 9 (9>&-) so no detached subprocess can inherit
# and retain the lock after verify.sh exits, even on SIGKILL. Python stands in
# for flock(1), which macOS lacks.
exec 9>>"$verify_cache/lock"
if ! python3 -I -c 'import fcntl; fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)' 2>/dev/null; then
  echo "verify: another verify run holds $verify_cache/lock" >&2
  exit 1
fi

co="$verify_cache/checkout"
if [[ ! -f "$co/.git" ]] || ! git -C "$co" rev-parse --git-dir >/dev/null 2>&1 9>&-; then
  rm -rf "$co" 9>&-
  git -C "$root" worktree prune 9>&-
  git -C "$root" worktree add -q --detach "$co" "$commit" 9>&-
fi
git -C "$co" checkout -q --detach --force "$commit" 9>&-
git -C "$co" clean -q -ffdx -e target 9>&-

log="$verify_cache/last.log"
echo "verify: building and testing $commit (tree $tree), log $log"
# rustup picks the toolchain from the checkout's rust-toolchain file.
if (
  cd "$co" &&
  cargo fmt --check &&
  cargo clippy --all-targets -- -D warnings &&
  python3 tests/lint_ratchet_test.py &&
  tools/lint-ratchet &&
  cargo test
) 9>&- >"$log" 2>&1; then
  echo "commit $commit $(date -u +%FT%TZ)" >"$pass"
  echo "verify: PASS tree $tree"
else
  tail -40 "$log" >&2
  echo "verify: FAIL tree $tree (full log $log)" >&2
  exit 1
fi
