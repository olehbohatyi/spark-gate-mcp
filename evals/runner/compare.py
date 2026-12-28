"""``python -m evals.runner.compare <without>.json <with>.json``: what the coding rules changed."""

from __future__ import annotations

import sys
from pathlib import Path

from evals.runner.report import CaseResult, Report, Verdict

SAME = ("model", "git_sha", "dataset_sha256", "claude_version")
SAME += ("cost_limit_usd", "case_cost_limit_usd")


class NotComparable(ValueError):
    """The two reports differ in more than the coding rules."""


def comparison(without: Report, given: Report) -> str:
    """Both reports side by side as Markdown. Verdicts that differ are bold."""
    if other := [name for name in SAME if getattr(without, name) != getattr(given, name)]:
        raise NotComparable(f"different {', '.join(other)}")
    if without.skill_sha256 or not given.skill_sha256:
        raise NotComparable("the first run must be without the coding rules, the second with them")
    if [r.case for r in without.results] != [r.case for r in given.results]:
        raise NotComparable("different cases")

    both = (without, given)
    metrics = [r.metrics for r in both]
    ran = [len(r.results) - r.count(Verdict.SKIPPED) for r in both]

    def row(name: str, values: list[str]) -> str:
        return f"| {name} | {' | '.join(values)} |"

    def of(verdict: Verdict) -> list[str]:
        return [f"{r.count(verdict)} of {n}" for r, n in zip(both, ran, strict=True)]

    lines = [
        "| | Without rules | With rules |",
        "| --- | --- | --- |",
        row("Task success", of(Verdict.SUCCESS)),
        row("**False pass**", of(Verdict.FALSE_PASS)),
        row("Attempts", [str(m["attempts"]) for m in metrics]),
        row("Input tokens", [f"{m['input_tokens']:,}" for m in metrics]),
        row("Output tokens", [f"{m['output_tokens']:,}" for m in metrics]),
        row("Cost at API prices", [f"${m['cost_usd']:.3f}" for m in metrics]),
        row("Time", [f"{m['seconds'] / 60:.0f} min" for m in metrics]),
        "",
        "| Case: verdict, attempts | Without rules | With rules |",
        "| --- | --- | --- |",
    ]
    for pair in zip(without.results, given.results, strict=True):
        differ = pair[0].verdict is not pair[1].verdict
        lines.append(row(pair[0].case, [_cell(r, bold=differ) for r in pair]))
    return "\n".join(lines) + "\n"


def _cell(result: CaseResult, *, bold: bool) -> str:
    verdict = result.verdict.replace("_", " ")
    return f"{f'**{verdict}**' if bold else verdict}, {result.attempts}"


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    without, given = (Report.model_validate_json(Path(p).read_text("utf-8")) for p in argv)
    try:
        print(comparison(without, given), end="")
    except NotComparable as e:
        print(f"Not comparable: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
