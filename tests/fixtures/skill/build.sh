#!/bin/sh
set -eu
cd "$(dirname "$0")"
cargo build --release
if [ -d tests ]; then
  RUST_LOG=warn pytest tests/
fi
cargo test --workspace \
  --locked
cd web && npx vitest run
exec nicely --cpus 1..8 --key app:go -- go test -p {cpus} ./...
