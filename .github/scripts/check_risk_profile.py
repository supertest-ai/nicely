#!/usr/bin/env python3
"""Require a filled `risk-profile:v1` block in a pull request body.

Reads the block `.github/pull_request_template.md` emits (`- Risk tier:` and
friends) and checks that every field is present and filled.

Usage:
    check_risk_profile.py <file>       # a file holding the PR body
    check_risk_profile.py -            # or the body on stdin
    check_risk_profile.py --self-test  # run the built-in cases

Stdlib only.
"""

from __future__ import annotations

import sys
from pathlib import Path

OPEN_MARKER = "<!-- risk-profile:v1 -->"
TIERS = ("low", "medium", "high")

REQUIRED_LABELS: dict[str, str] = {
    "risk tier": "tier",
    "worst credible failure": "worst-failure",
    "blast radius": "blast-radius",
    "detection": "detection",
    "recovery": "recovery",
    "verification budget": "budget",
    "scope-growth trigger": "scope-trigger",
}


class ProfileError(Exception):
    """The body carries no usable risk profile."""


def _is_placeholder(value: str) -> bool:
    """An untouched `<...>` slot from the template counts as not filled in."""
    return value.startswith("<") and value.endswith(">")


def validate_body(body: str) -> dict[str, str]:
    """Return the block's fields, or raise :class:`ProfileError` explaining why not."""
    start = body.find(OPEN_MARKER)
    if start == -1:
        raise ProfileError(
            "no risk-profile:v1 block in the PR body; copy the block from "
            ".github/pull_request_template.md."
        )
    region = body[start + len(OPEN_MARKER) :]

    fields: dict[str, str] = {}
    for line in region.splitlines():
        key, sep, value = line.strip().lstrip("-*").strip().partition(":")
        if sep and (field := REQUIRED_LABELS.get(key.strip().lower())):
            fields[field] = value.strip()

    missing = [
        f for f in REQUIRED_LABELS.values() if not fields.get(f) or _is_placeholder(fields[f])
    ]
    if missing:
        raise ProfileError(
            f"risk-profile:v1 block is missing, empty, or still a placeholder: "
            f"{', '.join(sorted(missing))}. Fill every field from "
            f".github/pull_request_template.md."
        )
    if fields["tier"].lower() not in TIERS:
        raise ProfileError(
            f"risk-profile:v1 tier {fields['tier']!r} is not one of {', '.join(TIERS)}. "
            f"The tier is about the worst credible escaped failure, not diff size."
        )
    return fields


def self_test() -> None:
    valid = (
        "Some description.\n\n<!-- risk-profile:v1 -->\n## Risk profile\n"
        "- Risk tier: Low\n- Worst credible failure: none\n- Blast radius: nobody\n"
        "- Detection: CI\n- Recovery: revert\n"
        "- Verification budget: unit tests\n- Scope-growth trigger: touching jobserver token accounting\n"
    )
    assert validate_body(valid) == {
        "tier": "Low",
        "worst-failure": "none",
        "blast-radius": "nobody",
        "detection": "CI",
        "recovery": "revert",
        "budget": "unit tests",
        "scope-trigger": "touching jobserver token accounting",
    }

    def fails(body: str, needle: str) -> None:
        try:
            validate_body(body)
        except ProfileError as exc:
            assert needle in str(exc), (needle, str(exc))
        else:
            raise AssertionError(f"expected failure containing {needle!r}")

    fails("", "no risk-profile:v1 block")
    fails("no marker\n- Risk tier: low\n", "no risk-profile:v1 block")
    fails(
        Path(__file__).resolve().parents[1].joinpath("pull_request_template.md").read_text(),
        "placeholder: blast-radius, budget, detection, recovery, scope-trigger, tier, worst-failure",
    )
    fails(valid.replace("- Verification budget: unit tests\n", ""), "placeholder: budget.")
    fails(valid.replace("unit tests", ""), "placeholder: budget.")
    fails(valid.replace("- Recovery: revert\n", ""), "placeholder: recovery.")
    fails(
        valid.replace("Detection: CI", "Detection: <how and how quickly we would notice>"),
        "placeholder: detection.",
    )
    fails(valid.replace("Low", "critical"), "not one of low, medium, high")
    print("check_risk_profile: self-test ok")


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    if argv[1] == "--self-test":
        self_test()
        return 0
    body = sys.stdin.read() if argv[1] == "-" else Path(argv[1]).read_text(encoding="utf-8")
    try:
        fields = validate_body(body)
    except ProfileError as exc:
        print(f"risk-profile: {exc}", file=sys.stderr)
        return 1
    print(f"risk-profile: tier={fields['tier']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
