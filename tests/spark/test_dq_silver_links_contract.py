"""DQ-набор silver_links (docs/plans/wave2-s4-spec-part2.md, раздел 3 и раздел 7 «DQ silver_links»).

    silver_links: уровень error; таблицы silver_paper_repo_links, silver_paper_repo_links_review, silver_papers
    (load_table -> lake.silver.*). Для обеих таблиц связей, по всей таблице, с суффиксом @<table>:
    range:confidence[0,1]; in_set:rule (R1,R2,R3); fk:paper_key->silver_papers (NULL тоже нарушение);
    pattern:repo_full_name ^[a-z0-9_.-]+/[a-z0-9_.-]+$; unique:paper_key,repo_full_name,rule;
    range:confidence>=0.7 (links), range:confidence<0.7 (review); in_set:review_status (pending,accepted,rejected).
    Без проверки числа строк, prev_rows для этого набора не используется. thresholds.yaml: silver_links: {}.

Допущение тестера: имена проверок сверяются по префиксу (точный вид суффикса @<table> не фиксирован).
"""

from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
yaml = pytest.importorskip("yaml")

import dq_run  # noqa: E402

THRESHOLDS_FILE = Path(__file__).resolve().parents[2] / "platform" / "dq" / "thresholds.yaml"
TABLES = ("silver_paper_repo_links", "silver_paper_repo_links_review", "silver_papers")

LINKS = "paper_key string, repo_full_name string, rule string, confidence double, evidence string, linked_at timestamp"
REVIEW = LINKS + ", review_status string"
PAPERS = "paper_key string, title string, published_at timestamp"
TS = datetime(2026, 12, 1, 6)

CLEAN_LINKS = [("p1", "root-project/root", "R1", 0.9, "e", TS), ("p2", "scikit-hep/awkward", "R2", 0.7, "e", TS),
               ("p2", "root-project/root", "R2", 1.0, "e", TS)]
CLEAN_REVIEW = [("p1", "root-project/root", "R3", 0.5, "e", TS, "pending"),
                ("p3", "cms-sw/cmssw", "R3", 0.0, "e", TS, "accepted"),
                ("p3", "root-project/root", "R3", 0.69, "e", TS, "rejected")]


def _tables(spark, links=None, review=None):
    return {
        "silver_paper_repo_links": spark.createDataFrame(CLEAN_LINKS if links is None else links, LINKS),
        "silver_paper_repo_links_review": spark.createDataFrame(CLEAN_REVIEW if review is None else review, REVIEW),
        "silver_papers": spark.createDataFrame([("p1", "t", TS), ("p2", "t", TS), ("p3", "t", TS)], PAPERS),
    }


@pytest.fixture(scope="module")
def thresholds():
    return yaml.safe_load(THRESHOLDS_FILE.read_text(encoding="utf-8"))


def _run(spark, tables, thresholds, prev_rows=None):
    return dq_run.run_suite(spark, "silver_links", tables, thresholds, prev_rows or {})


def _failed(results):
    return sorted(r["expectation"] for r in results if not r["success"])


def test_suite_registered_error_level_with_three_tables():
    assert "silver_links" in dq_run.SUITES
    severity, tables, _ = dq_run.SUITES["silver_links"]
    assert severity == "error"
    assert set(tables) == set(TABLES)


def test_thresholds_has_silver_links_section(thresholds):
    assert "silver_links" in thresholds and not thresholds["silver_links"]


def test_clean_tables_are_green(spark, thresholds):
    results = _run(spark, _tables(spark), thresholds)
    assert results and all(r["severity"] == "error" for r in results)
    assert _failed(results) == [], results
    names = [r["expectation"] for r in results]
    for prefix in ("range:confidence[0,1]", "in_set:rule", "fk:paper_key", "pattern:repo_full_name",
                   "unique:paper_key,repo_full_name,rule"):
        assert sum(n.startswith(prefix) for n in names) >= 2, (prefix, names)  # обе таблицы связей
    assert any(n.startswith("range:confidence>=0.7") for n in names), names
    assert any(n.startswith("range:confidence<0.7") for n in names), names
    assert any(n.startswith("in_set:review_status") for n in names), names
    assert dq_run.ROW_COUNT_EXPECTATION not in names


def test_prev_rows_of_silver_papers_do_not_add_baseline_logic(spark, thresholds):
    results = _run(spark, _tables(spark), thresholds, prev_rows={"silver_papers": 100000})
    assert _failed(results) == []
    assert dq_run.ROW_COUNT_EXPECTATION not in {r["expectation"] for r in results}


def _one_failure(spark, thresholds, **kw):
    failed = _failed(_run(spark, _tables(spark, **kw), thresholds))
    assert len(failed) == 1, failed
    return failed[0]


def test_confidence_above_one_in_links(spark, thresholds):
    name = _one_failure(spark, thresholds, links=CLEAN_LINKS + [("p3", "a/b", "R1", 1.2, "e", TS)])
    assert name.startswith("range:confidence[0,1]") and "review" not in name


def test_unknown_rule(spark, thresholds):
    name = _one_failure(spark, thresholds, links=CLEAN_LINKS + [("p3", "a/b", "R9", 0.9, "e", TS)])
    assert name.startswith("in_set:rule") and "review" not in name


def test_orphan_paper_key(spark, thresholds):
    name = _one_failure(spark, thresholds, links=CLEAN_LINKS + [("p404", "a/b", "R1", 0.9, "e", TS)])
    assert name.startswith("fk:paper_key") and "review" not in name


def test_null_paper_key_is_fk_violation(spark, thresholds):
    name = _one_failure(spark, thresholds, review=CLEAN_REVIEW + [(None, "a/b", "R3", 0.5, "e", TS, "pending")])
    assert name.startswith("fk:paper_key") and "review" in name


def test_upper_case_repo_name(spark, thresholds):
    name = _one_failure(spark, thresholds, links=CLEAN_LINKS + [("p3", "Owner/Repo", "R1", 0.9, "e", TS)])
    assert name.startswith("pattern:repo_full_name") and "review" not in name


def test_duplicate_key_in_review(spark, thresholds):
    name = _one_failure(spark, thresholds, review=CLEAN_REVIEW + [("p1", "root-project/root", "R3", 0.4, "x", TS, "pending")])
    assert name.startswith("unique:paper_key,repo_full_name,rule") and "review" in name


def test_low_confidence_in_links(spark, thresholds):
    name = _one_failure(spark, thresholds, links=CLEAN_LINKS + [("p3", "a/b", "R3", 0.5, "e", TS)])
    assert name.startswith("range:confidence>=0.7")


def test_high_confidence_in_review(spark, thresholds):
    name = _one_failure(spark, thresholds, review=CLEAN_REVIEW + [("p2", "a/b", "R1", 0.7, "e", TS, "pending")])
    assert name.startswith("range:confidence<0.7")


def test_unknown_review_status(spark, thresholds):
    name = _one_failure(spark, thresholds, review=CLEAN_REVIEW + [("p2", "a/b", "R3", 0.5, "e", TS, "maybe")])
    assert name.startswith("in_set:review_status")


def test_four_spec_violations_together(spark, thresholds):
    bad = CLEAN_LINKS + [("p3", "a/b", "R1", 1.2, "e", TS), ("p3", "c/d", "R9", 0.9, "e", TS),
                         ("p404", "e/f", "R1", 0.9, "e", TS), ("p3", "Owner/Repo", "R1", 0.9, "e", TS)]
    failed = _failed(_run(spark, _tables(spark, links=bad), thresholds))
    for prefix in ("range:confidence[0,1]", "in_set:rule", "fk:paper_key", "pattern:repo_full_name"):
        assert sum(n.startswith(prefix) for n in failed) == 1, (prefix, failed)
    assert len(failed) == 4, failed


def test_load_table_maps_link_tables_to_lake_silver(spark):
    import common

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    common.ensure_tables(spark)
    for name, table in (("silver_paper_repo_links", "paper_repo_links"),
                        ("silver_paper_repo_links_review", "paper_repo_links_review")):
        assert dq_run.load_table(spark, name).columns == spark.table(f"lake.silver.{table}").columns


class _NoStopSpark:
    def __init__(self, real):
        self._real = real

    def stop(self):
        pass

    def __getattr__(self, name):
        return getattr(self._real, name)


@pytest.fixture
def cli(monkeypatch, spark):
    import common

    common.ensure_tables(spark)
    spark.sql("DELETE FROM lake.ops.dq_results WHERE suite = 'silver_links'")
    state = {}
    monkeypatch.setattr(dq_run, "get_spark", lambda *a, **k: _NoStopSpark(spark))
    monkeypatch.setattr(dq_run, "ch_insert_json", lambda _t, rows: None)
    monkeypatch.setattr(dq_run, "load_table", lambda _s, name: state["tables"][name])

    def run(tables, *args):
        state["tables"] = tables
        return dq_run.main(list(args))

    return run


def test_cli_clean_exit_0(cli, spark):
    assert cli(_tables(spark), "--suites", "silver_links", "--fail-on", "error", "--run-id", "l1", "--dag-run-id", "d1") == 0


def test_cli_broken_exit_1(cli, spark):
    bad = CLEAN_LINKS + [("p3", "Owner/Repo", "R1", 0.9, "e", TS)]
    rc = cli(_tables(spark, links=bad), "--suites", "silver_links", "--fail-on", "error", "--run-id", "l2",
             "--dag-run-id", "d2")
    assert rc == 1
