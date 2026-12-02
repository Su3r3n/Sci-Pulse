"""DQ suites on mini DataFrames: clean fixture passes, broken fixture gives exactly the three planted violations.

Pure check logic only (run_suite); no Iceberg and no ClickHouse. Uses the shared session from conftest.py.
"""

import sys
from datetime import date, datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import Row  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dq"))
import dq_run  # noqa: E402

TODAY = date(2026, 12, 2)
THRESHOLDS = dq_run.load_thresholds()
SILVER_SCHEMA = (
    "paper_key string, source_ids map<string,string>, doi string, title string, "
    "published_at timestamp, cited_by_count int, ingested_at timestamp, updated_at timestamp"
)
SILVER_COLS = ["paper_key", "source_ids", "doi", "title", "published_at", "cited_by_count", "ingested_at", "updated_at"]
OLD = datetime(2020, 1, 1)
RECENT = datetime(2026, 12, 1, 12, 0)


def _clean_rows():
    return [
        Row(paper_key="10.1000/a1", source_ids={"openalex": "s1"}, doi="10.1000/a1", title="A", published_at=_ts("2020-01-05"), cited_by_count=3),
        Row(paper_key="arxiv:2001.00001", source_ids={"openalex": "2001.00001"}, doi=None, title="B", published_at=_ts("2021-06-01"), cited_by_count=0),
        Row(paper_key="10.1000/c3", source_ids={"openalex": "s3"}, doi="10.1000/c3", title="C", published_at=_ts("2026-11-10"), cited_by_count=None),
    ]


def _ts(day):
    from datetime import datetime

    return datetime.fromisoformat(day)


def _silver(spark, rows):
    """Rows without ingested_at/updated_at get OLD (before any run in these tests)."""
    data = []
    for r in rows:
        d = r.asDict()
        d.setdefault("ingested_at", OLD)
        d.setdefault("updated_at", OLD)
        data.append(tuple(d[c] for c in SILVER_COLS))
    return spark.createDataFrame(data, schema=SILVER_SCHEMA)


def _dq_rows(spark, rows):
    """dq_results-like rows: (run_id, suite, expectation, severity, success, observed, ts)."""
    return spark.createDataFrame(
        rows,
        schema="run_id string, suite string, expectation string, severity string, success boolean, observed string, ts timestamp",
    )


def _broken_rows():
    rows = _clean_rows()
    rows.append(Row(paper_key="10.1000/a1", source_ids={"openalex": "s9"}, doi="10.1000/z9", title="dup", published_at=_ts("2020-02-02"), cited_by_count=1))  # duplicate key
    rows.append(Row(paper_key="10.1000/f4", source_ids={"openalex": "s4"}, doi="10.1000/f4", title="future", published_at=_ts("2099-01-01"), cited_by_count=0))  # future date
    rows.append(Row(paper_key="10.1000/n5", source_ids={"openalex": "s5"}, doi="10.1000/n5", title=None, published_at=_ts("2020-03-03"), cited_by_count=0))  # NULL title
    return rows


def _failed(results):
    return sorted(r["expectation"] for r in results if not r["success"])


def test_clean_silver_has_no_violations(spark):
    results = dq_run.run_suite(spark, "silver_papers", {"silver_papers": _silver(spark, _clean_rows())}, THRESHOLDS, {}, TODAY)
    assert results and all(r["success"] for r in results)
    assert all(r["severity"] == "error" for r in results)


def test_broken_silver_gives_exactly_three_violations(spark):
    results = dq_run.run_suite(spark, "silver_papers", {"silver_papers": _silver(spark, _broken_rows())}, THRESHOLDS, {}, TODAY)
    assert _failed(results) == ["not_null:title", "range:published_at", "unique:paper_key"]
    assert len([r for r in results if not r["success"]]) == 3


def test_row_count_change_against_previous_run(spark):
    tables = {"silver_papers": _silver(spark, _clean_rows())}  # 3 rows
    row = lambda res: next(r for r in res if r["expectation"] == dq_run.ROW_COUNT_EXPECTATION)
    within = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {"silver_papers": 5}, TODAY)  # 40 %
    assert row(within)["success"] is True
    at_limit = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {"silver_papers": 2}, TODAY)  # 50 %, threshold 50
    assert row(at_limit)["success"] is True
    too_far = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {"silver_papers": 1}, TODAY)  # 200 %
    assert row(too_far)["success"] is False
    no_baseline = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {}, TODAY)
    assert row(no_baseline)["success"] is True and "prev=none" in row(no_baseline)["observed"]


def test_gold_post_warn_on_mismatch(spark):
    silver = _silver(spark, _clean_rows())  # exactly one paper published in 2026-11
    gold_ok = spark.createDataFrame([Row(month=date(2026, 11, 1), papers=1)], schema="month date, papers int")
    gold_bad = spark.createDataFrame([Row(month=date(2026, 11, 1), papers=5)], schema="month date, papers int")
    ok = dq_run.run_suite(spark, "gold_post", {"silver_papers": silver, "dm_research_trends": gold_ok}, THRESHOLDS, {}, TODAY)
    bad = dq_run.run_suite(spark, "gold_post", {"silver_papers": silver, "dm_research_trends": gold_bad}, THRESHOLDS, {}, TODAY)
    assert all(r["success"] for r in ok)
    assert _failed(bad) == ["gold_sum_equals_silver:last_closed_month"]
    assert all(r["severity"] == "warn" for r in bad)


def test_unknown_suite_is_rejected(spark):
    with pytest.raises(ValueError):
        dq_run.run_suite(spark, "nope", {}, THRESHOLDS, {}, TODAY)


def test_row_checks_only_see_rows_after_since(spark):
    # Old future-dated row is outside the "since" scope; the new NULL title is inside it.
    rows = _clean_rows() + [
        Row(paper_key="10.1000/old", source_ids={"openalex": "o"}, doi="10.1000/old", title="old", published_at=_ts("2099-01-01"), cited_by_count=0),
        Row(paper_key="10.1000/new", source_ids={"openalex": "n"}, doi="10.1000/new", title=None, published_at=_ts("2020-01-01"), cited_by_count=0, ingested_at=RECENT, updated_at=RECENT),
    ]
    tables = {"silver_papers": _silver(spark, rows)}
    everything = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {}, TODAY)
    scoped = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {}, TODAY, since=datetime(2026, 11, 30))
    assert _failed(everything) == ["not_null:title", "range:published_at"]
    assert _failed(scoped) == ["not_null:title"]
    # Tabular checks still see the whole table: a duplicate of an old key is flagged even when it is old.
    dup = _silver(spark, _clean_rows() + [Row(paper_key="10.1000/a1", source_ids={"openalex": "x"}, doi="10.1000/a1", title="A2", published_at=_ts("2020-01-05"), cited_by_count=0)])
    assert "unique:paper_key" in _failed(dq_run.run_suite(spark, "silver_papers", {"silver_papers": dup}, THRESHOLDS, {}, TODAY, since=datetime(2026, 11, 30)))


def test_baseline_skips_runs_with_error_failures(spark):
    t1, t2, t3 = datetime(2026, 12, 1, 10), datetime(2026, 12, 1, 11), datetime(2026, 12, 1, 12)
    dq = _dq_rows(spark, [
        ("A", "silver_papers", dq_run.ROW_COUNT_EXPECTATION, "error", True, "rows=5 prev=none", t1),
        ("A", "silver_papers", "unique:paper_key", "error", True, "duplicated_keys=0", t1),
        # Run B: a retry-able failure; its row count must not become the baseline.
        ("B", "silver_papers", dq_run.ROW_COUNT_EXPECTATION, "error", False, "rows=1 prev=5 change_pct=80.00", t2),
        ("B", "silver_papers", "not_null:title", "error", False, "nulls=1 scope=all", t2),
        # Run C: row count is fine but another error-level check failed: still not a baseline.
        ("C", "silver_papers", dq_run.ROW_COUNT_EXPECTATION, "error", True, "rows=4 prev=5 change_pct=20.00", t3),
        ("C", "silver_papers", "unique:paper_key", "error", False, "duplicated_keys=2", t3),
        # Another suite must not leak in.
        ("G", "gold_post", "papers_positive:last_closed_month", "warn", True, "papers=1", t3),
    ])
    ts, rows = dq_run.successful_baseline(dq, "silver_papers")
    assert ts == t1 and rows == 5


def test_baseline_is_none_without_a_successful_run(spark):
    t1 = datetime(2026, 12, 1, 10)
    dq = _dq_rows(spark, [("B", "silver_papers", dq_run.ROW_COUNT_EXPECTATION, "error", False, "rows=1 prev=5", t1)])
    assert dq_run.successful_baseline(dq, "silver_papers") is None
    assert dq_run.successful_baseline(_dq_rows(spark, []), "silver_papers") is None
