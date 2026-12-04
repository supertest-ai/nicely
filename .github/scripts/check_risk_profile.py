#!/usr/bin/env python3
"""Require a filled `risk-profile:v1` block in a pull request body.

Reads the block `.github/pull_request_template.md` emits (`- Risk tier:` and
friends) and checks that every field is present, filled, and given once.

The block is the marker line, an optional heading, and the bullet list right
after them (blank lines between those are fine); it ends at the first line that
is neither a bullet nor an indented continuation of one. Fenced code (``` or ~~~) and HTML comments are ignored
everywhere, so a quoted copy of the block or its fields never counts.

Usage:
    check_risk_profile.py <file>       # a file holding the PR body
    check_risk_profile.py -            # or the body on stdin
    check_risk_profile.py --self-test  # run the built-in cases

Stdlib only.
"""

from __future__ import annotations

import re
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


def _visible_lines(body: str) -> list[str]:
    """The body's lines with fenced code and HTML comments removed.

    A comment that is exactly the open marker becomes the line ``OPEN_MARKER``,
    so a marker quoted inside another comment or a fence is not one.
    """
    lines: list[str] = []
    fence: re.Pattern[str] | None = None
    in_comment = False
    for line in body.splitlines():
        if fence:
            if fence.fullmatch(line):
                fence = None
            continue
        if not in_comment and (opening := re.match(r" {0,3}(`{3,}|~{3,})", line)):
            run = opening.group(1)
            fence = re.compile(rf" {{0,3}}{re.escape(run[0])}{{{len(run)},}}\s*")
            continue
        kept, rest = "", line
        while rest:
            if in_comment:
                end = rest.find("-->")
                if end == -1:
                    break
                rest, in_comment = rest[end + 3 :], False
            elif (start := rest.find("<!--")) == -1:
                kept, rest = kept + rest, ""
            else:
                kept += rest[:start]
                end = rest.find("-->", start + 4)
                if end == -1:
                    rest, in_comment = "", True
                else:
                    if rest[start : end + 3] == OPEN_MARKER:
                        kept += OPEN_MARKER
                    rest = rest[end + 3 :]
        # A line that held only a comment is dropped, like a fenced one; a blank line stays.
        if kept.strip() or not line.strip():
            lines.append(kept)
    return lines


def validate_body(body: str) -> dict[str, str]:
    """Return the block's fields, tier lowercased, or raise :class:`ProfileError` explaining why not."""
    lines = _visible_lines(body)
    markers = [i for i, line in enumerate(lines) if line.strip() == OPEN_MARKER]
    if not markers:
        raise ProfileError(
            "no risk-profile:v1 block in the PR body; copy the block from "
            ".github/pull_request_template.md."
        )
    if len(markers) > 1:
        raise ProfileError(
            "more than one risk-profile:v1 block in the PR body; keep one, and fence any quoted copy."
        )

    rest = iter(lines[markers[0] + 1 :])
    line = next((line for line in rest if line.strip()), "")
    if line.lstrip().startswith("#"):
        line = next((line for line in rest if line.strip()), "")

    fields: dict[str, str] = {}
    in_list = False
    while line.strip():
        if line.lstrip().startswith(("-", "*")):
            in_list = True
            key, sep, value = line.strip()[1:].partition(":")
            if sep and (field := REQUIRED_LABELS.get(key.strip().lower())):
                if field in fields:
                    raise ProfileError(
                        f"risk-profile:v1 block gives {key.strip()!r} more than once; keep one."
                    )
                fields[field] = value.strip()
        elif not (in_list and line[:1].isspace()):  # an indented line continues a bullet
            break
        line = next(rest, "")

    missing = [
        f for f in REQUIRED_LABELS.values() if not fields.get(f) or _is_placeholder(fields[f])
    ]
    if missing:
        raise ProfileError(
            f"risk-profile:v1 block is missing, empty, or still a placeholder: "
            f"{', '.join(sorted(missing))}. Fill every field from "
            f".github/pull_request_template.md."
        )
    fields["tier"] = fields["tier"].lower()
    if fields["tier"] not in TIERS:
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
        "tier": "low",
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

    high = valid.replace("Low", "High")
    fenced_low = "```\n- Risk tier: low\n```\n"
    # A later field outside the block, fenced, after a blank line or in a comment, never overrides.
    for later in (
        "\nMore text.\n- Risk tier: low\n",
        "\n" + fenced_low,
        "~~~md\n- Risk tier: low\n~~~\n",
        "<!--\n- Risk tier: low\n-->\n",
    ):
        assert validate_body(high + later)["tier"] == "high", later
    # A fenced line inside the list is ignored, and the list carries on after it.
    assert validate_body(high.replace("- Detection", fenced_low + "- Detection"))["tier"] == "high"
    # A fenced or commented copy of the whole block is not a block.
    assert validate_body("```\n" + valid.replace("Low", "high") + "```\n" + valid)["tier"] == "low"
    fails("```\n" + valid + "```\n", "no risk-profile:v1 block")
    fails("<!--\n" + valid + "-->\n", "no risk-profile:v1 block")
    fails(valid + "\n" + valid, "more than one risk-profile:v1 block")
    fails(valid.replace("## Risk profile\n", "## Risk profile\n  indented\n"), "placeholder")
    assert validate_body(
        valid.replace("- Blast radius: nobody\n", "- Blast radius: nobody,\n  really\n")
    )
    # A field given twice inside the block is rejected.
    fails(high + "- Risk tier: low\n", "gives 'Risk tier' more than once")
    # A placeholder in the block still fails when a filled copy follows it.
    fails(
        valid.replace("Detection: CI", "Detection: <how>") + "\n- Detection: CI\n",
        "placeholder: detection.",
    )
    fails(
        valid.replace("Detection: CI", "Detection: <how>")
        + fenced_low.replace("Risk tier: low", "Detection: CI"),
        "placeholder: detection.",
    )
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
