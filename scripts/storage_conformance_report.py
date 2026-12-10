#!/usr/bin/env python3
"""The CI verdict of the StorageProvider conformance suite (task 7.9c). Standard library only.

    python scripts/storage_conformance_report.py <results.json> [...]

Reads the results files the suites write (target/storage-conformance/<suite>.json), prints one line per check, appends a table to
$GITHUB_STEP_SUMMARY when it is set, and exits:
  0  every check is PASSED or NOT_APPLICABLE;
  1  a check is BLOCKED (reported as BLOCKED, never success), or a file is missing, malformed, or has another status.
A results file whose evidence label marks a smoke test is printed as a SMOKE TEST, never release evidence; a NOT_APPLICABLE check is
never printed as passed.
"""
from __future__ import annotations
import json
import os
import sys
from pathlib import Path
ALLOWED = {"PASSED", "NOT_APPLICABLE", "BLOCKED"}
def load(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data.get("checks"), dict) or not data["checks"] or not isinstance(data.get("suite"), str):
        raise ValueError("not a conformance results file")
    return data
def verdict(paths: list[Path]) -> tuple[int, list[str]]:
    lines, blocked, broken = [], False, False
    for path in paths:
        try:
            data = load(path)
        except (OSError, ValueError) as error:
            lines.append(f"ERROR {path}: {error}")
            broken = True
            continue
        smoke = "SMOKE TEST" in str(data.get("evidence", ""))
        title = f"{data['suite']}: " + ("SMOKE TEST, never release evidence" if smoke else str(data.get("evidence", "")))
        lines.append(title)
        for check, outcome in sorted(data["checks"].items()):
            status = outcome.get("status") if isinstance(outcome, dict) else None
            if status not in ALLOWED:
                lines.append(f"  ERROR {check}: status {status!r}")
                broken = True
                continue
            blocked |= status == "BLOCKED"
            reason = f" ({outcome['reason']})" if outcome.get("reason") else ""
            lines.append(f"  {status} {check}{reason}")
    if blocked:
        lines.append("BLOCKED: the backend could not be verified (pinned digest), so the run is not a pass")
    return (1 if blocked or broken else 0), lines
def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__.strip().splitlines()[2].strip(), file=sys.stderr)
        return 2
    code, lines = verdict([Path(a) for a in argv])
    print("\n".join(lines))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("```\n" + "\n".join(lines) + "\n```\n")
    if any(line.startswith("BLOCKED") for line in lines):
        print("::error title=storage conformance BLOCKED::the pinned backend digest could not be verified; the run is BLOCKED, not passed")
    return code
if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
