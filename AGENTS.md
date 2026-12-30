## Change pipeline (coord)
1. Work on a branch from a pushed ref. Never commit to the default branch.
2. Before you push, run `coord attest verify`. It runs `mise run verify` on a clean tree and records the result.
3. Open the PR with its risk-profile block, then run `coord attest author --pr <n>`. Run it again after every push.
4. You never review or merge your own PR. Hand back the PR number and the head SHA, then stop.
5. A different thread reviews: `mise run review`, then `coord attest review --pr <n>`.
6. `coord gate <n>` must print READY before anyone records a verdict. If it does not, do what its fix line says.
7. The verdict is `coord verdict record <n> --head <sha> --json -`, judged against `~/.agents/skills/jamie-merge-gate/rules.md`.
8. Merge only with `pull_request_merge` or `gh pr merge <n> --squash --match-head-commit <sha>`. Never `--auto` or `--admin`.
9. `mise run verify` and `mise run review` are this repository's only evidence commands.
10. If coord says the store is unreachable, stop and report it. Do not work around it.

## Comments
Code has no comments or docstrings. Names, types and structure carry the meaning. The one exception starts with `Constraint:` and names a constraint outside this code that nothing here can enforce. Tool directives stay: lines a tool reads, such as `noqa`, `shellcheck disable` or `go:embed`. Text a program prints or publishes, such as `--help`, lives in code, never in a comment. `review-workflow comment-ban`, part of `mise run verify` and CI, fails on any other comment in a Python, Rust, shell, YAML or TOML file; HTML and Markdown are outside it.
