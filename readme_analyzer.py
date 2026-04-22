"""
readme_analyzer.py — Score a README against a professional OSS rubric.

Usage:
    python readme_analyzer.py path/to/README.md

Outputs per-criterion scores, category subtotals, and an overall score out
of 100. Criteria that require human judgment (e.g. "is the description
clear") are marked [manual] and excluded from the auto score — they are
listed at the bottom for reviewer follow-up.

Rubric synthesized from conventions observed in FastAPI, Polars, DuckDB,
httpx, Requests, Click, Pydantic, plus the standard-readme specification.

Python 3.11+, standard library only.
"""
from __future__ import annotations

import dataclasses
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class Result:
    score: int
    justification: str
    remediation: str = ""


@dataclass
class Criterion:
    name: str
    category: str
    weight: int
    must_have: bool
    check: Optional[Callable[[str], Result]]  # None = manual
    pass_condition: str


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_FENCE_RE = re.compile(r"^```(\S*)\n(.*?)^```", re.MULTILINE | re.DOTALL)


def headers(text: str) -> list[tuple[int, str]]:
    """ATX headers (level, title), skipping fenced code blocks."""
    out, in_fence = [], False
    for line in text.splitlines():
        if line.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = re.match(r"^(#{1,6})\s+(.*)", line)
        if m:
            out.append((len(m.group(1)), m.group(2).strip()))
    return out


def fences(text: str) -> list[tuple[str, str]]:
    """(lang, body) for every fenced code block."""
    return [(m.group(1), m.group(2)) for m in _FENCE_RE.finditer(text)]


def section_body(text: str, *patterns: str) -> Optional[str]:
    """Return the body of the first H2 section whose title matches any pattern.

    The title regex is anchored to a single line to avoid non-greedy DOTALL
    matching from spanning multiple sections.
    """
    combined = "|".join(patterns)
    m = re.search(
        rf"^##\s+[^\n]*(?:{combined})[^\n]*\n(.*?)(?=^##\s|\Z)",
        text,
        re.IGNORECASE | re.DOTALL | re.MULTILINE,
    )
    return m.group(1) if m else None


def has_section(text: str, *patterns: str) -> bool:
    return section_body(text, *patterns) is not None


def first_paragraph(text: str) -> str:
    """First non-header, non-badge paragraph after the title."""
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith("#") or s.startswith("[!["):
            continue
        return s
    return ""


def count_badges(text: str) -> int:
    head = "\n".join(text.splitlines()[:20])
    return len(re.findall(r"!\[.*?\]\(https?://img\.shields\.io[^)]*\)", head))


def has_toc(text: str) -> bool:
    if re.search(r"^#{1,3}\s*(table of contents|contents|toc)\b", text, re.IGNORECASE | re.MULTILINE):
        return True
    # A list of ≥3 anchor links outside code fences is a strong TOC signal.
    body_without_fences = _FENCE_RE.sub("", text)
    return len(re.findall(r"^\s*[-*]\s*\[.*?\]\(#", body_without_fences, re.MULTILINE)) >= 3


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

def check_title(text: str) -> Result:
    h1s = [t for lvl, t in headers(text) if lvl == 1]
    if len(h1s) == 1:
        return Result(4, "One H1 title.")
    if not h1s:
        return Result(0, "No H1 title.", "Add `# project-name` at the top.")
    return Result(2, f"{len(h1s)} H1 headers; only one expected.",
                  "Consolidate to a single H1; use H2 for sections.")


def check_short_description(text: str) -> Result:
    para = first_paragraph(text)
    if para and len(para) <= 120:
        return Result(5, f"{len(para)} chars — within 120.")
    if para and len(para) <= 200:
        return Result(3, f"{len(para)} chars — over the 120-char convention.",
                      "Trim the opening sentence to ≤120 characters.")
    return Result(0, "No short description or exceeds 200 chars.",
                  "Add a ≤120-char tagline immediately after the title.")


def check_toc(text: str) -> Result:
    lines = len(text.splitlines())
    if lines <= 100:
        return Result(5, f"{lines} lines — TOC not required.")
    if has_toc(text):
        return Result(5, "TOC present.")
    return Result(0, f"{lines} lines but no TOC.",
                  "Add `## Table of contents` with `- [Section](#section)` links to each H2.")


def check_badges(text: str) -> Result:
    n = count_badges(text)
    if 1 <= n <= 6:
        return Result(3, f"{n} badge(s) — within 1–6.")
    if n == 0:
        return Result(0, "No badges.", "Add at minimum a license badge.")
    return Result(2, f"{n} badges — trim to the most informative 4–6.",
                  "Keep CI, version, license, Python; drop the rest.")


def check_header_consistency(text: str) -> Result:
    h1s = sum(1 for lvl, _ in headers(text) if lvl == 1)
    if h1s <= 1:
        return Result(2, "One H1; sections use H2.")
    return Result(0, f"{h1s} H1 headers.", "Convert section headings below the title to H2.")


def check_install(text: str) -> Result:
    body = section_body(text, r"install")
    if body is None:
        return Result(0, "No Install section.",
                      "Add `## Installation` with a `\u0060\u0060\u0060bash` fence containing the install command.")
    if "```" not in body:
        return Result(4, "Install section lacks a code fence.",
                      "Put the install command in a fenced `\u0060\u0060\u0060bash` block.")
    return Result(8, "Install section with code fence.")


def check_quick_start(text: str) -> Result:
    body = section_body(text, r"quick.?start", r"^usage$", r"getting.?started")
    if body is None:
        return Result(0, "No Quick start / Usage section.",
                      "Add `## Quick start` with a minimal working example.")
    if "```" not in body:
        return Result(4, "Quick start section lacks a code fence.",
                      "Show a working code example in a fenced block.")
    return Result(8, "Quick start with code fence.")


def check_requirements(text: str) -> Result:
    if has_section(text, r"require", r"prerequisite", r"depend"):
        return Result(4, "Requirements section present.")
    if re.search(r"python-3\.\d+", text, re.IGNORECASE):
        return Result(4, "Python version indicated in header badge.")
    return Result(0, "No Requirements section or Python version badge.",
                  "Add `## Requirements` listing runtime versions.")


def check_fence_langs(text: str) -> Result:
    all_fences = fences(text)
    if not all_fences:
        return Result(0, "No fenced code blocks.",
                      "Add fenced code blocks with language tags for examples.")
    tagged = sum(1 for lang, _ in all_fences if lang)
    total = len(all_fences)
    if tagged == total:
        return Result(4, f"All {total} fences have language tags.")
    return Result(round(4 * tagged / total),
                  f"{tagged}/{total} fences tagged; {total - tagged} missing.",
                  "Add language specifiers (```bash, ```python, ```json, ```text).")


def check_command_reference(text: str) -> Result:
    if has_section(text, r"command", r"reference", r"\bapi\b", r"cli"):
        return Result(7, "Command reference / API section present.")
    return Result(0, "No command reference section.",
                  "Add `## Command reference` documenting each subcommand or public function.")


def check_output_format(text: str) -> Result:
    if has_section(text, r"output", r"schema", r"format"):
        return Result(5, "Output / schema section present.")
    return Result(0, "No output format section.",
                  "Add `## Output format` documenting the schema and key shapes.")


def check_external_links(text: str) -> Result:
    # Flag bare http(s) URLs outside code fences, outside autolink syntax <...>,
    # outside existing markdown links ...(url), and outside backtick spans.
    stripped = _FENCE_RE.sub("", text)
    stripped = re.sub(r"`[^`]*`", "", stripped)
    stripped = re.sub(r"\]\([^)]*\)", "", stripped)  # remove link URLs
    stripped = re.sub(r"<https?://[^>]+>", "", stripped)  # autolinks
    bare = re.findall(r"(?<![(\[<\"'])https?://\S+", stripped)
    if not bare:
        return Result(4, "No bare URLs outside code blocks.")
    return Result(2, f"{len(bare)} bare URL(s) outside code blocks.",
                  "Wrap bare URLs as `[text](url)` or use autolink `<url>` syntax.")


def check_related_docs(text: str) -> Result:
    if has_section(text, r"related", r"further", r"external reference", r"see also", r"documentation\b"):
        return Result(3, "Related documentation section present.")
    return Result(0, "No related documentation / further-reading section.",
                  "Link supplementary docs and external references in a `## Related documentation` section.")


def check_license_section(text: str) -> Result:
    body = section_body(text, r"license")
    if body is None:
        return Result(0, "No License section.",
                      "Add `## License` linking to the LICENSE file.")
    if re.search(r"\[[^\]]+\]\([^)]*LICENSE[^)]*\)", body, re.IGNORECASE):
        return Result(5, "License section with link to LICENSE file.")
    return Result(3, "License section lacks a link to the LICENSE file.",
                  "Link the license name to LICENSE: `[MIT License](LICENSE)`.")


def check_validation(text: str) -> Result:
    if has_section(text, r"validat", r"test", r"verif"):
        return Result(5, "Validation / test section present.")
    return Result(0, "No validation or test evidence cited.",
                  "Add `## Validation` with results, or link to a validation doc.")


def check_ci_badge(text: str) -> Result:
    head = "\n".join(text.splitlines()[:25])
    # Match either a direct github.com/.../actions/workflows badge, or any
    # shields.io badge whose URL path names a CI provider, or whose alt-text
    # identifies it as a CI/build badge paired with a shields.io host.
    ci_url = re.search(
        r"!\[[^\]]*(build|ci|test|workflow|actions|coverage|codecov)[^\]]*\]"
        r"\([^)]*(github\.com/[^/)]+/[^/)]+/actions|"
        r"travis-ci|circleci|codecov\.io|"
        r"shields\.io/github/(actions|workflow)|"
        r"shields\.io/[^)]*(build|ci|test|coverage))",
        head,
        re.IGNORECASE,
    )
    if ci_url:
        return Result(3, "CI / build-status badge present.")
    return Result(0, "No CI or build-status badge.",
                  "Add a GitHub Actions (or equivalent) status badge.")


def check_changelog_reference(text: str) -> Result:
    if has_section(text, r"changelog", r"^release", r"history"):
        return Result(3, "Changelog section / reference present.")
    if re.search(r"CHANGELOG\.md", text, re.IGNORECASE):
        return Result(3, "CHANGELOG.md linked in body.")
    return Result(0, "No changelog reference.",
                  "Link CHANGELOG.md or add a `## Changelog` section.")


def check_contributing(text: str) -> Result:
    if has_section(text, r"contribut"):
        return Result(4, "Contributing section present.")
    if re.search(r"CONTRIBUTING\.md", text, re.IGNORECASE):
        return Result(4, "CONTRIBUTING.md linked.")
    return Result(0, "No contributing guide.",
                  "Add `## Contributing` — even one sentence on PR/issue policy.")


def check_project_structure(text: str) -> Result:
    body = section_body(text, r"project.?structure", r"repository.?structure", r"layout", r"file.?structure")
    if body is None:
        return Result(0, "No project structure section.",
                      "Add `## Project structure` with a directory tree.")
    if "```" in body:
        return Result(3, "Project structure with tree.")
    return Result(2, "Project structure section lacks a code fence tree.",
                  "Put the directory tree in a `\u0060\u0060\u0060text` block.")


def check_performance(text: str) -> Result:
    if has_section(text, r"performance", r"benchmark", r"resource", r"throughput"):
        return Result(3, "Performance section present.")
    return Result(0, "No performance notes.",
                  "Add `## Performance` with concrete timing or memory numbers.")


# ---------------------------------------------------------------------------
# Rubric
# ---------------------------------------------------------------------------

RUBRIC: list[Criterion] = [
    # Orientation (24 pts; 5 manual)
    Criterion("Title", "Orientation", 4, True, check_title,
              "Exactly one H1 header"),
    Criterion("Short description", "Orientation", 5, True, check_short_description,
              "First non-badge paragraph ≤ 120 chars"),
    Criterion("Purpose / Why it exists", "Orientation", 5, True, None,
              "Section or paragraph explains what problem this solves"),
    Criterion("Table of contents", "Orientation", 5, False, check_toc,
              "TOC present for READMEs longer than 100 lines"),
    Criterion("Badges", "Orientation", 3, False, check_badges,
              "1–6 shields.io-style badges in the header"),
    Criterion("Section header consistency", "Orientation", 2, False, check_header_consistency,
              "One H1; all top-level sections use H2"),

    # Installation / Usage (28 pts; 4 manual)
    Criterion("Install section", "Installation / Usage", 8, True, check_install,
              "## Install section with a fenced code block"),
    Criterion("Quick start / basic usage", "Installation / Usage", 8, True, check_quick_start,
              "## Quick start section with a fenced code block"),
    Criterion("Requirements / prerequisites", "Installation / Usage", 4, True, check_requirements,
              "Requirements section or Python version badge"),
    Criterion("Code fence language tags", "Installation / Usage", 4, False, check_fence_langs,
              "Every ``` fence has a language tag"),
    Criterion("Correctness of examples", "Installation / Usage", 4, True, None,
              "Commands are runnable as shown; no bare placeholders"),

    # Reference (22 pts; 3 manual)
    Criterion("Command / API reference", "Reference", 7, True, check_command_reference,
              "Section listing every subcommand or public entry point"),
    Criterion("Output format documented", "Reference", 5, False, check_output_format,
              "Output schema or payload keys documented"),
    Criterion("External links well-formed", "Reference", 4, True, check_external_links,
              "No bare http(s) URLs outside code blocks or autolinks"),
    Criterion("Related docs / further reading", "Reference", 3, False, check_related_docs,
              "Section linking supplementary docs or external references"),
    Criterion("Glossary / domain terms", "Reference", 3, False, None,
              "Key domain-specific terms defined or linked"),

    # Trust signals (16 pts)
    Criterion("License section", "Trust signals", 5, True, check_license_section,
              "## License section linking to the LICENSE file"),
    Criterion("Validation / test evidence", "Trust signals", 5, False, check_validation,
              "Validation / test section with results"),
    Criterion("CI badge", "Trust signals", 3, False, check_ci_badge,
              "CI / build-status badge in the header"),
    Criterion("Changelog reference", "Trust signals", 3, False, check_changelog_reference,
              "Changelog section or CHANGELOG.md link"),

    # Maintenance (10 pts)
    Criterion("Contributing guide", "Maintenance", 4, False, check_contributing,
              "## Contributing section or CONTRIBUTING.md link"),
    Criterion("Project structure", "Maintenance", 3, False, check_project_structure,
              "## Project structure with a directory tree"),
    Criterion("Performance / resource notes", "Maintenance", 3, False, check_performance,
              "Performance section with at least one concrete metric"),
]


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def _tag(crit: Criterion) -> str:
    return "[MUST]" if crit.must_have else "[SHLD]"


def _status(score: int, weight: int) -> str:
    if score >= weight:
        return "PASS"
    if score > 0:
        return "PART"
    return "FAIL"


DEFAULT_MIN_SCORE_PCT = 90


def render(
    results: list[tuple[Criterion, Optional[Result]]],
    path: str,
    min_score_pct: int = DEFAULT_MIN_SCORE_PCT,
) -> int:
    by_cat: dict[str, list[tuple[Criterion, Optional[Result]]]] = {}
    for c, r in results:
        by_cat.setdefault(c.category, []).append((c, r))

    print("=" * 70)
    print(f"README analyser — {path}")
    print("=" * 70)

    auto_earned = auto_max = manual_pts = 0
    for cat, items in by_cat.items():
        auto = [(c, r) for c, r in items if r is not None]
        manual = [(c, _) for c, _ in items if c.check is None]
        earned = sum(r.score for _, r in auto)
        cmax = sum(c.weight for c, _ in auto)
        mpts = sum(c.weight for c, _ in manual)
        auto_earned += earned
        auto_max += cmax
        manual_pts += mpts
        print()
        print(f"  {cat.upper()}  [{earned}/{cmax} auto + {mpts} manual]")
        print("  " + "-" * 66)
        for c, r in items:
            if r is None:
                print(f"  {_tag(c)} {c.name:<34} MANUAL  {c.weight}pt")
                print(f"         {c.pass_condition}")
            else:
                print(f"  {_tag(c)} {c.name:<34} {_status(r.score, c.weight):>4}  "
                      f"{r.score}/{c.weight}pt")
                print(f"         {r.justification}")
                if r.remediation:
                    print(f"         → {r.remediation}")

    pct = round(100 * auto_earned / auto_max) if auto_max else 0
    passes = pct >= min_score_pct

    print()
    print("=" * 70)
    print(f"  Auto-scored:  {auto_earned} / {auto_max}")
    print(f"  Manual items: {manual_pts} pts pending human review")
    print(f"  Score:        {auto_earned}/{auto_max}  ({pct}% of auto-scored weight)")
    print(f"  Threshold:    {min_score_pct}% — {'PASS' if passes else 'FAIL'}")
    print("=" * 70)

    manual_items = [c for c, r in results if r is None]
    if manual_items:
        print()
        print("Manual-review items:")
        for c in manual_items:
            print(f"  {_tag(c)} {c.name} ({c.weight}pt) — {c.pass_condition}")

    return 0 if passes else 1


def main() -> None:
    args = sys.argv[1:]
    min_score = DEFAULT_MIN_SCORE_PCT

    # Minimal flag parsing (stdlib argparse would work but we keep this
    # tool dependency-free and want the positional README path to remain
    # the dominant argument).
    cleaned: list[str] = []
    i = 0
    while i < len(args):
        a = args[i]
        if a == "--min-score" and i + 1 < len(args):
            try:
                min_score = int(args[i + 1])
            except ValueError:
                print(f"invalid --min-score value: {args[i + 1]!r}", file=sys.stderr)
                sys.exit(2)
            i += 2
            continue
        if a.startswith("--min-score="):
            try:
                min_score = int(a.split("=", 1)[1])
            except ValueError:
                print(f"invalid --min-score value: {a!r}", file=sys.stderr)
                sys.exit(2)
            i += 1
            continue
        if a in ("-h", "--help"):
            print(
                f"usage: {sys.argv[0]} [--min-score N] path/to/README.md\n"
                f"\n"
                f"  --min-score N   Minimum auto-scored percentage required to pass.\n"
                f"                  Default: {DEFAULT_MIN_SCORE_PCT}. Exits 1 below this threshold."
            )
            sys.exit(0)
        cleaned.append(a)
        i += 1

    if len(cleaned) != 1:
        print(f"usage: {sys.argv[0]} [--min-score N] path/to/README.md",
              file=sys.stderr)
        sys.exit(2)
    path = Path(cleaned[0])
    if not path.exists():
        print(f"file not found: {path}", file=sys.stderr)
        sys.exit(2)
    text = path.read_text(encoding="utf-8")
    results = [(c, c.check(text) if c.check else None) for c in RUBRIC]
    sys.exit(render(results, str(path), min_score_pct=min_score))


if __name__ == "__main__":
    main()
