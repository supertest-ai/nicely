# shellcheck shell=bash
# Shared by tools/verify.sh and tools/gate-evidence.sh; source it, don't run it.

# Run the pinned supertest-ai/review-workflow CLI (set in mise.toml) via uvx.
review_workflow() {
  local ref="${REVIEW_WORKFLOW_REF:?run through mise (mise run <task>), which sets REVIEW_WORKFLOW_REF}"
  uvx --from "git+https://github.com/supertest-ai/review-workflow.git@$ref" review-workflow "$@"
}

# Directory for clean-checkout verify runs and per-tree pass stamps.
# mise run verify writes a stamp under passed-v1/<tree-sha> after CI's test job
# (cargo fmt --check, clippy -D warnings, the find-tasks python tests, cargo test) succeeds; mise run
# gate-evidence reads it.
verify_cache="${XDG_CACHE_HOME:-$HOME/.cache}/nicely-verify"
verify_pass_path() { echo "$verify_cache/passed-v1/$1"; }
