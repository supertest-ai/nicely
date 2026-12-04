#!/usr/bin/env bash
# Merge-gate inputs for one PR, all checked against its exact current head.
#   mise run gate-evidence -- <pr-number>
# Prints one line per input and exits non-zero unless review, verify, and risk hold:
#   review  an approving, valid untracked local review (mise run review) of the
#           head's tree against its merge base, checked via review-workflow
#   verify  a clean-checkout build + test pass for the head's tree (mise run verify)
#   ci      informational: GitHub Actions check runs for the head commit
#   risk    a filled risk-profile:v1 block in the PR body; prints the tier
set -euo pipefail

pr="${1:?usage: mise run gate-evidence -- <pr-number>}"
root="$(git rev-parse --show-toplevel)"
cd "$root"
source tools/lib.sh

pr_info="$(gh pr view "$pr" --json headRefOid,baseRefName --jq '.headRefOid + " " + .baseRefName')"
read -r head base_ref <<<"$pr_info"
git fetch -q origin "$base_ref" "pull/$pr/head"
tree="$(git rev-parse "$head^{tree}")"
base="$(git merge-base "origin/$base_ref" "$head")"
echo "head    $head (tree $tree, base $base)"

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

# Evidence checks below report and carry on; setup failures above abort.
set +e
exit_code=0

review_err="$tmpdir/review.err"
if review_out="$(review_workflow local check-approval --pr "$pr" --head "$head" --tree "$tree" --base "$base" 2>"$review_err")"; then
  if [[ "$review_out" == "review: approve "* ]]; then
    echo "review  ${review_out#review: }"
  else
    echo "review  ERROR: unexpected output from review-workflow: ${review_out:-<empty>}"
    exit_code=1
  fi
else
  review_rc=$?
  if [[ -n "$review_out" ]]; then
    echo "review  ${review_out#review: }"
  else
    echo "review  ERROR: review-workflow check-approval exited $review_rc"
    cat "$review_err" >&2
  fi
  exit_code=1
fi

pass="$(verify_pass_path "$tree")"
if [[ -f "$pass" ]]; then
  echo "verify  pass ($(head -1 "$pass"))"
else
  echo "verify  MISSING: run: mise run verify -- $head"
  exit_code=1
fi

ci_summary="$(gh api "repos/{owner}/{repo}/commits/$head/check-runs" --jq '
  if (.check_runs | length) == 0 then "none"
  else (.check_runs | map("\(.name)=\(.conclusion // .status)") | join(", "))
  end
' 2>/dev/null || echo "unavailable")"
echo "ci      $ci_summary (informational)"

# The validator comes from the base branch, never the PR, so a PR cannot rewrite its own check.
# Its self-test reads the template beside it, so extract .github whole.
ghdir="$tmpdir/gh"
mkdir -p "$ghdir"
validator="$ghdir/.github/scripts/check_risk_profile.py"
if ! git archive "origin/$base_ref" .github 2>/dev/null | tar -x -C "$ghdir" 2>/dev/null ||
   [[ ! -f "$validator" ]] ||
   ! python3 -I "$validator" --self-test >/dev/null 2>&1; then
  echo "risk    INVALID: no working validator on origin/$base_ref"
  exit_code=1
elif validator_output="$(gh pr view "$pr" --json body --jq .body | python3 -I "$validator" - 2>&1)" &&
     [[ "$validator_output" == "risk-profile: tier="* ]]; then
  echo "risk    ${validator_output#risk-profile: }"
else
  echo "risk    INVALID: $validator_output"
  exit_code=1
fi

exit "$exit_code"
