#!/usr/bin/env python3
"""Pact pair registry check (task 2.5). Requires PyYAML.

    python contracts/tools/check_pact_pairs.py [--root .]

Reads contracts/pact-pairs.yaml and the task checkboxes of tasks.md. For every pair whose implementing task is
marked done (`- [x] N.M`), it requires at least one consumer test and one provider test matching the pair's globs,
and prints the pair and the missing side otherwise. Pairs whose task is still open are listed as pending.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
REGISTRY = "contracts/pact-pairs.yaml"
TASKS = ".kiro/specs/autoreliance-phase1-foundation-release-wedge/tasks.md"
SKIP = {"target", "node_modules", ".venv", "__pycache__"}


def done_tasks(text: str) -> set[str]:
    return set(re.findall(r"(?m)^\s*- \[x\] (\d+\.\d+) ", text))


def matches(root: Path, pattern: str) -> list[Path]:
    return [p for p in root.glob(pattern) if p.is_file() and not (set(p.relative_to(root).parts) & SKIP)]


def check(root: Path) -> tuple[list[str], list[str]]:
    registry = yaml.safe_load((root / REGISTRY).read_text(encoding="utf-8"))
    done = done_tasks((root / TASKS).read_text(encoding="utf-8"))
    problems, pending = [], []
    for pair in registry["pairs"]:
        if pair["task"] not in done:
            pending.append(f"{pair['name']} (task {pair['task']} open)")
            continue
        for side in ("consumer", "provider"):
            if not matches(root, pair[side]):
                problems.append(f"{REGISTRY}: {pair['name']}: task {pair['task']} is done but no {side} Pact test matches {pair[side]}")
    return problems, pending


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=REPO)
    args = parser.parse_args(argv)
    problems, pending = check(args.root.resolve())
    for p in pending:
        print(f"pending: {p}")
    for p in problems:
        print(f"MISSING {p}")
    print(f"check_pact_pairs: {'FAILED' if problems else 'OK'} ({len(problems)} missing, {len(pending)} pending)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
