"""scripts/eval_links.py (docs/plans/wave2-s4-spec-part2.md, карточка K4).

    eval_links.py --labels <csv> --out <md>
    precision по правилу = label=1 / (label ∈ {0,1}); n/a при 0 размеченных строк; код 2 при битом CSV.
Проверка на синтетическом CSV из tests/fixtures/links/, на CSV из одного заголовка и на разметке H3 в evals/g1/links_labeled.csv.
"""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "eval_links.py"
FIXTURES = ROOT / "tests" / "fixtures" / "links"
HEADER = "paper_key,repo_full_name,rule,label,note"


def run(labels, out):
    return subprocess.run([sys.executable, str(SCRIPT), "--labels", str(labels), "--out", str(out)],
                          capture_output=True, text=True, timeout=60, cwd=ROOT)


def table(md):
    rows = {}
    for line in md.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) == 4 and cells[0] in ("R1", "R2", "R3", "Всего"):
            rows[cells[0]] = cells[1:]
    return rows


def test_labels_csv_in_repo_is_labeled():
    """H3 (2026-12-15): разметка на стенде, метки 0/1 у каждой строки, правила R1..R3, пары без повторов."""
    import csv

    with open(ROOT / "evals" / "g1" / "links_labeled.csv", encoding="utf-8", newline="") as fh:
        lines = fh.read().splitlines()
        fh.seek(0)
        rows = list(csv.DictReader(fh))
    assert lines[0] == HEADER
    assert rows, "H3 labels must not be empty"
    assert {r["label"] for r in rows} <= {"0", "1"}
    assert {r["rule"] for r in rows} <= {"R1", "R2", "R3"}
    keys = [(r["paper_key"], r["repo_full_name"], r["rule"]) for r in rows]
    assert len(keys) == len(set(keys))
    assert all(r["note"].strip() for r in rows), "every label carries its reason"


def test_header_only_csv_gives_na_report(tmp_path):
    labels = tmp_path / "header_only.csv"
    labels.write_text(HEADER + "\n", encoding="utf-8")
    out = tmp_path / "r.md"
    res = run(labels, out)
    assert res.returncode == 0, res.stderr
    md = out.read_text(encoding="utf-8")
    assert "ожидает разметки" in md
    assert table(md) == {k: ["0", "0", "n/a"] for k in ("R1", "R2", "R3", "Всего")}


def test_report_in_docs_matches_repo_labels(tmp_path):
    out = tmp_path / "r.md"
    assert run("evals/g1/links_labeled.csv", out).returncode == 0  # путь как в шаблоне
    assert (ROOT / "docs" / "benchmarks" / "links-precision.md").read_text(encoding="utf-8") == out.read_text(
        encoding="utf-8")


def test_synthetic_csv_precision_by_rule(tmp_path):
    out = tmp_path / "nested" / "r.md"
    res = run(FIXTURES / "links_labeled_sample.csv", out)
    assert res.returncode == 0, res.stderr
    t = table(out.read_text(encoding="utf-8"))
    assert t["R1"] == ["3", "2", "0.67"]
    assert t["R2"] == ["1", "1", "1.00"]  # строка без метки не в знаменателе
    assert t["R3"] == ["1", "0", "0.00"]
    assert t["Всего"] == ["5", "3", "0.60"]


@pytest.mark.parametrize("content", [
    "paper_key,repo_full_name,label,note\nk,a/b,1,\n",  # нет колонки rule
    HEADER + "\nk,a/b,R9,1,\n",  # неизвестное правило
    HEADER + "\nk,a/b,R1,yes,\n",  # метка не 0/1/пусто
    HEADER + "\nk,a/b,R1,1,note,extra\n",  # лишнее поле
    "",  # пустой файл без заголовка
])
def test_broken_csv_exit_2(tmp_path, content):
    src = tmp_path / "bad.csv"
    src.write_text(content, encoding="utf-8")
    out = tmp_path / "r.md"
    res = run(src, out)
    assert res.returncode == 2
    assert res.stderr.strip()
    assert not out.exists()


def test_broken_fixture_and_missing_file_exit_2(tmp_path):
    assert run(FIXTURES / "links_labeled_broken.csv", tmp_path / "r.md").returncode == 2
    assert run(tmp_path / "missing.csv", tmp_path / "r.md").returncode == 2
