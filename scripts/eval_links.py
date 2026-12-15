#!/usr/bin/env python3
"""Precision of paper -> repository links by rule (S4-7, docs/plans/wave2-s4-spec-part2.md, card K4).

    eval_links.py --labels evals/g1/links_labeled.csv --out docs/benchmarks/links-precision.md

The CSV has the header paper_key,repo_full_name,rule,label,note. label is 1 (correct link), 0 (wrong link)
or empty (not labeled yet). precision(rule) = rows with label=1 / rows with label in {0,1}; n/a when the
rule has no labeled rows. A CSV with only the header gives a report with n/a everywhere.

Exit codes: 0 - report written; 2 - the CSV cannot be used (file missing, header without a required
column, rule outside R1..R3, label other than 0, 1 or empty) or the report cannot be written.
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path
from typing import Dict, List, Optional, Tuple

RULES = ("R1", "R2", "R3")
COLUMNS = ("paper_key", "repo_full_name", "rule", "label", "note")


class LabelsError(ValueError):
    """The labeled CSV cannot be used."""


def read_labels(path: Path) -> List[dict]:
    try:
        with open(path, encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            header = reader.fieldnames or []
            missing = [c for c in COLUMNS if c not in header]
            if missing:
                raise LabelsError(f"{path}: missing columns {','.join(missing)}")
            rows = []
            for n, row in enumerate(reader, start=2):
                if None in row:
                    raise LabelsError(f"{path}:{n}: more fields than columns")
                rule = (row["rule"] or "").strip()
                label = (row["label"] or "").strip()
                if rule not in RULES:
                    raise LabelsError(f"{path}:{n}: unknown rule {rule!r}")
                if label not in ("0", "1", ""):
                    raise LabelsError(f"{path}:{n}: label must be 0, 1 or empty, got {label!r}")
                rows.append({"rule": rule, "label": label})
            return rows
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        raise LabelsError(f"{path}: {exc}") from exc


def precision_by_rule(rows: List[dict]) -> Dict[str, Tuple[int, int, int, Optional[float]]]:
    """rule -> (labeled, correct, unlabeled, precision or None). Rows of the CSV in, per-rule counts out."""
    out = {}
    for rule in RULES:
        mine = [r for r in rows if r["rule"] == rule]
        labeled = sum(r["label"] in ("0", "1") for r in mine)
        correct = sum(r["label"] == "1" for r in mine)
        out[rule] = (labeled, correct, len(mine) - labeled, correct / labeled if labeled else None)
    return out


def _fmt(p: Optional[float]) -> str:
    return "n/a" if p is None else f"{p:.2f}"


def render_report(stats: Dict[str, Tuple[int, int, int, Optional[float]]], labels_name: str) -> str:
    labeled = sum(s[0] for s in stats.values())
    correct = sum(s[1] for s in stats.values())
    unlabeled = sum(s[2] for s in stats.values())
    status = "ожидает разметки" if labeled == 0 else f"размечено пар: {labeled}"
    lines = [
        "# Точность связывания статья → репозиторий (G1)",
        "",
        f"Разметка: `{labels_name}`. Отчёт пишет `scripts/eval_links.py`; не правьте его вручную.",
        "Precision правила = строки с label=1 / строки с label ∈ {0, 1}; n/a, если размеченных строк нет.",
        "",
        f"Статус: {status}. Строк без метки: {unlabeled}.",
        "",
        "| Правило | Размечено | Верных | Precision |",
        "|---|---|---|---|",
    ]
    for rule in RULES:
        n, ok, _, p = stats[rule]
        lines.append(f"| {rule} | {n} | {ok} | {_fmt(p)} |")
    lines.append(f"| Всего | {labeled} | {correct} | {_fmt(correct / labeled if labeled else None)} |")
    return "\n".join(lines) + "\n"


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Precision of paper-repository links by rule")
    parser.add_argument("--labels", required=True, type=Path, help="CSV: paper_key,repo_full_name,rule,label,note")
    parser.add_argument("--out", required=True, type=Path, help="markdown report to write")
    args = parser.parse_args(argv)
    try:
        rows = read_labels(args.labels)
    except LabelsError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    stats = precision_by_rule(rows)
    report = render_report(stats, args.labels.as_posix())
    try:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(report, encoding="utf-8")
    except OSError as exc:
        print(f"error: cannot write {args.out}: {exc}", file=sys.stderr)
        return 2
    for rule in RULES:
        n, ok, _, p = stats[rule]
        print(f"{rule}: labeled={n} correct={ok} precision={_fmt(p)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
