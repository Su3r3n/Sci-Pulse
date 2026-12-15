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


def test_lookback_checks_rows_collected_before_since_but_merged_after(spark):
    # Collected 2 h before "since" (merged into silver after it): inside the 24 h lookback, so checked.
    # Collected 30 h before "since": outside the lookback, not checked (the lookback is the only reach back).
    since = datetime(2026, 12, 1, 12)
    rows = _clean_rows() + [
        Row(paper_key="10.1000/late", source_ids={"openalex": "l"}, doi="10.1000/late", title=None, published_at=_ts("2020-01-01"), cited_by_count=0,
            ingested_at=datetime(2026, 12, 1, 10), updated_at=datetime(2026, 12, 1, 10)),
        Row(paper_key="10.1000/older", source_ids={"openalex": "o"}, doi="10.1000/older", title=None, published_at=_ts("2020-01-01"), cited_by_count=0,
            ingested_at=datetime(2026, 11, 30, 6), updated_at=datetime(2026, 11, 30, 6)),
    ]
    tables = {"silver_papers": _silver(spark, rows)}
    with_lookback = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {}, TODAY, since=since)
    assert _failed(with_lookback) == ["not_null:title"]
    assert "lookback_h=24" in next(r for r in with_lookback if r["expectation"] == "not_null:title")["observed"]
    no_lookback = dq_run.run_suite(
        spark, "silver_papers", tables, {"silver_papers": {**THRESHOLDS["silver_papers"], "row_checks_lookback_hours": 0}}, {}, TODAY, since=since
    )
    assert _failed(no_lookback) == []


def test_lookback_is_read_from_thresholds():
    assert THRESHOLDS["silver_papers"]["row_checks_lookback_hours"] == 24


def test_accept_row_count_passes_and_becomes_the_baseline(spark):
    t1, t2 = datetime(2026, 12, 1, 10), datetime(2026, 12, 1, 11)
    tables = {"silver_papers": _silver(spark, _clean_rows())}  # 3 rows
    failing = dq_run.run_suite(spark, "silver_papers", tables, THRESHOLDS, {"silver_papers": 1}, TODAY)  # 200 %
    row = lambda res: next(r for r in res if r["expectation"] == dq_run.ROW_COUNT_EXPECTATION)
    assert row(failing)["success"] is False
    accepted = dq_run.accept_row_count(
        [{"suite": "silver_papers", "ts": t2, **r} for r in failing], "alice.ops"
    )
    assert row(accepted)["success"] is True
    assert row(accepted)["observed"].startswith("rows=3 prev=1") and "approved_by=alice.ops accepted=1" in row(accepted)["observed"]
    # The other expectations are untouched by the acceptance.
    assert [r["success"] for r in accepted if r["expectation"] != dq_run.ROW_COUNT_EXPECTATION] == [
        r["success"] for r in failing if r["expectation"] != dq_run.ROW_COUNT_EXPECTATION
    ]
    # Written as the run's results, the accepted run is the baseline for the next gate (rows=3), and the
    # earlier failed attempt is not used.
    dq = _dq_rows(spark, [
        ("B", "silver_papers", dq_run.ROW_COUNT_EXPECTATION, "error", True, "rows=9 prev=2", t1),
        ("B", "silver_papers", "not_null:title", "error", False, "nulls=1 scope=all", t1),  # failed attempt
        ("A", "silver_papers", dq_run.ROW_COUNT_EXPECTATION, "error", True, "rows=2 prev=none", t1),
    ] + [
        ("ACC", "silver_papers", r["expectation"], r["severity"], r["success"], r["observed"], t2)
        for r in accepted
    ])
    ts, rows_base = dq_run.successful_baseline(dq, "silver_papers")
    assert ts == t2 and rows_base == 3


def test_accept_row_count_does_not_touch_other_suites():
    results = [{"suite": "gold_post", "expectation": dq_run.ROW_COUNT_EXPECTATION, "severity": "warn", "success": False, "observed": "rows=1"}]
    assert dq_run.accept_row_count(results, "bob") == results


@pytest.mark.parametrize(
    "suites, extra",
    [
        ("silver_papers", ["--accept-row-count"]),  # flag without its approver
        ("silver_papers", ["--approved-by", "alice"]),  # approver without the flag
        ("silver_papers", ["--accept-row-count", "--approved-by", "a b"]),  # not a valid name
        ("gold_post", ["--accept-row-count", "--approved-by", "alice"]),  # not the silver baseline
    ],
)
def test_accept_flags_usage_errors_exit_with_two(suites, extra):
    argv = ["--suites", suites, "--run-id", "r1", "--dag-run-id", "d1", *extra]
    with pytest.raises(SystemExit) as exc:
        dq_run.main(argv)
    assert exc.value.code == 2
