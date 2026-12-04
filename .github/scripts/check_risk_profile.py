#!/usr/bin/env python3
"""Require a filled `risk-profile:v1` block in a pull request body.

Reads the block `.github/pull_request_template.md` emits (`- Risk tier:` and
friends) and checks that every field is present, filled, and given once.

The block is the marker line, an optional heading, and the bullet list right
after them (blank lines between those are fine); it ends at the first line that
is neither a bullet nor an indented continuation of one. Fenced code (``` or ~~~)
and HTML comments are skipped while looking for the block.

That skipping only approximates how GitHub renders Markdown, so the body is also
checked in a folded form (NFKC, HTML entities decoded, zero-width characters and
`*`, `_`, backticks and backslashes removed, casefolded, whitespace collapsed):
- the marker, loosely matched (`risk profile v1` with any spaces, hyphens or
  colons), appears exactly once, counting commented, fenced and quoted copies;
- each of the seven labels, loosely matched, appears exactly once where a label
  can sit: at the start of a line after list, heading, table or quote markup, or
  after an HTML tag or comment boundary (a word like "recovery" mid-sentence
  doesn't count);
- every `Risk tier:` value in the raw body matches the block's tier.
So a PR body that quotes an example of the block fails on purpose, and a human
reviews it. Lookalike letters NFKC doesn't fold (Cyrillic U+0456 for `i`) can still disguise
a label; the check guards against mistakes, not a deliberately adversarial body.

Usage:
    check_risk_profile.py <file>       # a file holding the PR body
    check_risk_profile.py -            # or the body on stdin
    check_risk_profile.py --self-test  # run the built-in cases

Stdlib only.
"""

from __future__ import annotations

import html
import re
import sys
import unicodedata
from pathlib import Path

OPEN_MARKER = "<!-- risk-profile:v1 -->"
# Any `Risk tier:` label in a raw line, bold or not; group 1 is the rest of the line.
ANY_TIER = re.compile(r"risk tier\s*\**\s*:(.*)", re.IGNORECASE)
TIERS = ("low", "medium", "high")
MARKER_TOKEN = re.compile(r"risk[\s\-]*profile[\s\-:]*v1")
# Removed before counting: zero-width characters, and Markdown emphasis, code and escapes.
DROPPED = dict.fromkeys(map(ord, "\u200b\u200c\u200d\u2060\ufeff*_`\\"))

REQUIRED_LABELS: dict[str, str] = {
    "risk tier": "tier",
    "worst credible failure": "worst-failure",
    "blast radius": "blast-radius",
    "detection": "detection",
    "recovery": "recovery",
    "verification budget": "budget",
    "scope-growth trigger": "scope-trigger",
}
# Each label where a label can sit in the folded body; words may be split by spaces or hyphens.
LABEL_PATTERNS = {
    label: re.compile(r"^[ \-+>#|.)\d]*" + r"[\s\-]*".join(re.split(r"[ \-]", label)), re.MULTILINE)
    for label in REQUIRED_LABELS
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


def _folded(body: str) -> str:
    """The body as the counts read it: NFKC, entities decoded, :data:`DROPPED` removed,
    casefolded, and each line's whitespace collapsed (lines split as str.splitlines does)."""
    text = unicodedata.normalize("NFKC", html.unescape(unicodedata.normalize("NFKC", body)))
    text = text.translate(DROPPED).casefold()
    return "\n".join(" ".join(line.split()) for line in text.splitlines())


def validate_body(body: str) -> dict[str, str]:
    """Return the block's fields, tier lowercased, or raise :class:`ProfileError` explaining why not."""
    folded = _folded(body)
    if (count := len(MARKER_TOKEN.findall(folded))) > 1:
        raise ProfileError(
            f"more than one risk-profile:v1 block in the PR body ({count} markers, counting "
            f"mistyped, commented and quoted ones); keep exactly one and remove any quoted copy, "
            f"or have a human review the PR."
        )
    lines = _visible_lines(body)
    markers = [i for i, line in enumerate(lines) if line.strip() == OPEN_MARKER]
    if not markers:
        raise ProfileError(
            "no risk-profile:v1 block in the PR body; copy the block from "
            ".github/pull_request_template.md."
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
    # splitlines() also splits on U+2028, U+2029 and the other Unicode line separators.
    conflicts = sorted(
        {
            value
            for line in body.splitlines()
            if (match := ANY_TIER.search(line))
            and (value := " ".join(match.group(1).strip("*_` \t").split()).lower())
            and not _is_placeholder(value)
            and value != fields["tier"]
        }
    )
    if conflicts:
        raise ProfileError(
            f"risk-profile:v1 block says tier {fields['tier']!r}, but the body also gives "
            f"Risk tier: {', '.join(map(repr, conflicts))}. Every `Risk tier:` in the body, "
            f"quoted examples included, must match the block's; remove or reword the others."
        )
    # A tag or comment boundary can start a label as a line start can.
    labelled = re.sub(r"<!--|-->|</?[a-z][^<>\n]*>", "\n", folded)
    if wrong := {
        label: count
        for label, pattern in LABEL_PATTERNS.items()
        if (count := len(pattern.findall(labelled))) != 1
    }:
        raise ProfileError(
            "each risk-profile:v1 label must appear exactly once in the PR body, counting quoted, "
            "commented and reworded copies: "
            + ", ".join(f"{label!r} appears {count} times" for label, count in wrong.items())
            + ". Remove any quoted copy of the block, or have a human review the PR."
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

    template = Path(__file__).resolve().parents[1].joinpath("pull_request_template.md").read_text()
    fails("", "no risk-profile:v1 block")
    fails("no marker\n- Risk tier: low\n", "no risk-profile:v1 block")
    fails(
        template,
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
    # The template's own comment line, left in a filled body, must not trip the tier cross-check.
    assert validate_body(template.splitlines()[0] + "\n" + valid)["tier"] == "low"

    high = valid.replace("Low", "High")
    fenced_low = "```\n- Risk tier: low\n```\n"
    conflict = "but the body also gives Risk tier: 'low'"
    # Any other tier anywhere in the body fails closed: later, fenced, commented, bold, bulleted.
    for later in (
        "\nMore text.\n- Risk tier: low\n",
        "\n" + fenced_low,
        "~~~md\n- Risk tier: low\n~~~\n",
        "<!--\n- Risk tier: low\n-->\n",
        "\n**Risk tier:** low\n",
        "\n  + **Risk tier**: Low\n",
        "\nsee `Risk tier: low`\n",
    ):
        fails(high + later, conflict)
    fails(high.replace("- Detection", fenced_low + "- Detection"), conflict)
    fails("```\n" + valid.replace("Low", "high") + "```\n" + valid, "more than one risk-profile:v1")
    # A quoted copy of a label fails even when it agrees with the block (it used to pass).
    fails(
        high + "\n```\n- **Risk tier:**  HIGH \n- Risk tier: <low | high>\n```\n",
        "'risk tier' appears 3 times",
    )
    # Label words mid-sentence aren't labels, and a filled template keeps its comments.
    assert validate_body(
        "Adds crash recovery and leak detection; see the risk tier docs.\n" + valid
    )
    assert validate_body(re.sub(r": <[^>\n]*>", ": medium", template))["tier"] == "medium"

    def indent(text: str, n: int) -> str:
        return "".join(" " * n + line + "\n" for line in text.splitlines())

    # The round-3 gate's generator, case for case: a mistyped, hidden or missing marker beside a
    # complete low example block, which the block search may pick while GitHub shows the high one.
    rest = (
        "- Worst credible failure: w\n- Blast radius: b\n- Detection: d\n- Recovery: r\n"
        "- Verification budget: v\n- Scope-growth trigger: s\n"
    )
    ex_low = OPEN_MARKER + "\n## Risk profile\n- Risk tier: low\n" + rest

    def real(tier_line: str = "- Risk tier: high") -> str:
        return "## Risk profile\n" + tier_line + "\n" + rest

    def d1(tier_line: str = "- Risk tier: high") -> str:
        return (
            "<!-- risk-profile: v1 -->\n" + real(tier_line) + "\nExample:\n\n" + indent(ex_low, 4)
        )

    m = OPEN_MARKER + "\n"
    escaping = {
        "D1": d1(),
        "D2": real() + "\n- Example:\n\n" + indent("```\n" + ex_low + "```", 6),
        "D3": "Mentions `<!--` here.\n\n" + m + real() + "\nExample:\n\n" + indent(ex_low, 4),
        "D4": "An unclosed <!-- here.\n\n" + m + real() + "\nExample:\n\n" + indent(ex_low, 4),
        "D5": "Run:\n```sh`echo`\n\n" + m + real() + "\nExample:\n\n```\n" + ex_low + "```\n",
        "D6": real() + "\nSee:\u2028" + ex_low.replace("\n", "\u2028") + "\n",
    }
    variants = {
        "V01 hyphen": "- Risk-tier: high",
        "V02 two spaces": "- Risk  tier: high",
        "V03 NBSP": "- Risk\u00a0tier: high",
        "V04 Cyrillic i": "- R\u0456sk tier: high",
        "V05 full-width colon": "- Risk tier\uff1a high",
        "V06 Tier only": "- Tier: high",
        "V07 heading": "### Risk tier\n\nhigh\n",
        "V08 table": "| Field | Value |\n| --- | --- |\n| Risk tier | high |\n",
        "V09 equals": "- Risk tier = high",
        "V10 html li": "<ul><li>Risk tier: high</li></ul>\n",
        "V11 &nbsp; entity": "- Risk&nbsp;tier: high",
        "V12 underscore bold": "- __Risk tier__: high",
        "V13 backtick label": "- `Risk tier`: high",
        "V14 <b> label": "- <b>Risk tier</b>: high",
        "V15 escaped colon": "- Risk tier\\: high",
        "V16 bold first word": "- **Risk** tier: high",
        "V17 soft line break": "- Risk\n  tier: high",
        "V18 U+2028 after colon": "- Risk tier:\u2028high",
        "V19 &#58; entity": "- Risk tier&#58; high",
        "V20 zero-width space": "- Risk\u200btier: high",
        "V21 empty comment": "- Risk tier<!-- -->: high",
        "V22 em dash": "- Risk tier \u2014 high",
        "C01 space before colon": "- Risk tier : high",
        "C02 upper case": "- RISK TIER: HIGH",
        "C03 no space after colon": "- Risk tier:high",
        "C04 <strong> label": "- <strong>Risk tier:</strong> high",
        "C05 entity in value": "- Risk tier: h&#105;gh",
    }
    escaping |= {"D1+" + name: d1(tier_line) for name, tier_line in variants.items()}
    assert len(escaping) == 33, len(escaping)
    # The same labels with no visible marker (the D2 and D6 frames), where the label counts decide.
    for name, tier_line in variants.items():
        escaping["D2+" + name] = escaping["D2"].replace("- Risk tier: high", tier_line, 1)
        escaping["D6+" + name] = escaping["D6"].replace("- Risk tier: high", tier_line, 1)
    # The gate's other frames that a quoted example makes ambiguous.
    link_ref = "[x]: /u '\n" + ex_low.replace("## Risk profile\n", "") + "'\n\n"
    escaping |= {
        "M1 correct marker + V02": m + real("- Risk  tier: high"),
        "S2 prose Risk  tier: high": "Risk  tier: high in my view.\n\n"
        + m
        + real("- Risk tier: low"),
        "H1 link-ref title": link_ref + "<!-- risk-profile: v1 -->\n" + real(),
        "H2 link-ref title + V02": link_ref
        + "<!-- risk-profile: v1 -->\n"
        + real("- Risk  tier: high"),
    }
    for name, body in escaping.items():
        try:
            validate_body(body)
        except ProfileError:
            pass
        else:
            raise AssertionError(f"{name}: expected a failure")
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
