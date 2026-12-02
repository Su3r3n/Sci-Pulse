"""DQ-гейты по контракту (docs/plans/wave2-plan.md, раздел 2 «DQ», раздел 5 «без Docker»).

    dq_run.py --suites s1,s2 --fail-on error|never --run-id --dag-run-id
    run_suite(spark, suite, tables: dict[str, DataFrame], thresholds, prev_rows)
        -> list[{expectation, severity, success, observed}]
    коды выхода: 0 — успех или только warn; 1 — нарушение уровня error; 2 — инфраструктурная ошибка.

Фикстуры тестера (независимы от фикстур coder-2): чистая silver.papers по полной схеме Iceberg и
испорченная, в которой ровно три разных дефекта (неверный DOI, отрицательные цитирования, дата до 1990).
Для проверки кодов выхода I/O модуля (Spark-сессия, Iceberg, ClickHouse) подменяется через monkeypatch;
логика проверок и разбор аргументов — настоящие.
"""

from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
yaml = pytest.importorskip("yaml")

import dq_run  # noqa: E402  (platform/dq на sys.path из conftest.py)

THRESHOLDS_FILE = Path(__file__).resolve().parents[2] / "platform" / "dq" / "thresholds.yaml"

SILVER_DDL = (
    "paper_key string, doi string, arxiv_id string, sources array<string>, source_ids map<string,string>, "
    "title string, abstract string, comments string, journal_ref string, "
    "authors array<struct<name:string,orcid:string,affiliations:array<string>>>, topics array<string>, "
    "topic_l1 string, topic_l2 string, published_at timestamp, updated_at timestamp, cited_by_count int, "
    "links array<struct<url:string,kind:string>>, ingested_at timestamp, project_slugs array<string>, "
    "repo_links array<string>"
)


def paper(key, doi, title, published, cited, arxiv=None, src=None):
    ts = datetime(2026, 11, 30, 12, 0)
    return (
        key, doi, arxiv, ["openalex"], src if src is not None else {"openalex": "W" + key[-4:]},
        title, "abstract", None, None, [("A. Author", None, ["CERN"])], ["hep-ex"], "physics", "hep-ex",
        published, ts, cited, [], ts, [], [],
    )


def clean_rows():
    return [
        paper("10.5555/clean-0001", "10.5555/clean-0001", "Clean one", datetime(1990, 1, 1), 0),
        paper("10.5555/clean-0002", "10.5555/clean-0002", "Clean two", datetime(2015, 6, 15, 8, 30), 12),
        paper("arxiv:2411.00003", None, "Clean three", datetime(2024, 11, 1), None, arxiv="2411.00003",
              src={"arxiv": "2411.00003"}),
        paper("10.5555/clean-0004", "10.5555/clean-0004", "Clean four", datetime(2026, 11, 20), 3),
    ]


def broken_rows():
    rows = clean_rows()
    rows.append(paper("bad-doi-0005", "doi:10.5555/x5", "Bad DOI", datetime(2020, 1, 1), 1))       # pattern:doi
    rows.append(paper("10.5555/neg-0006", "10.5555/neg-0006", "Negative", datetime(2021, 1, 1), -4))  # cited >= 0
    rows.append(paper("10.5555/old-0007", "10.5555/old-0007", "Too old", datetime(1985, 5, 5), 2))   # < 1990-01-01
    return rows


@pytest.fixture(scope="module")
def thresholds():
    with open(THRESHOLDS_FILE, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


@pytest.fixture(scope="module")
def clean_df(spark):
    return spark.createDataFrame(clean_rows(), schema=SILVER_DDL)


@pytest.fixture(scope="module")
def broken_df(spark):
    return spark.createDataFrame(broken_rows(), schema=SILVER_DDL)


def failures(results):
    return [r for r in results if not r["success"]]


# --- run_suite ---------------------------------------------------------------------------------

def test_result_format(spark, clean_df, thresholds):
    results = dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, thresholds, {})
    assert results
    for r in results:
        assert set(r) == {"expectation", "severity", "success", "observed"}
        assert isinstance(r["success"], bool)
        assert r["severity"] == "error"


def test_clean_fixture_has_zero_violations(spark, clean_df, thresholds):
    results = dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, thresholds, {})
    assert failures(results) == [], failures(results)


def test_broken_fixture_has_exactly_three_violations(spark, broken_df, thresholds):
    results = dq_run.run_suite(spark, "silver_papers", {"silver_papers": broken_df}, thresholds, {})
    bad = failures(results)
    assert len(bad) == 3, bad
    assert all(r["severity"] == "error" for r in bad)


def test_thresholds_file_has_silver_keys(thresholds):
    assert str(thresholds["silver_papers"]["published_at_min"]) == "1990-01-01"
    assert float(thresholds["silver_papers"]["row_count_max_change_pct"]) > 0


def test_published_at_min_comes_from_thresholds(spark, clean_df, thresholds):
    # Поднимаем нижнюю границу в порогах: строки 1990 и 2015 годов становятся нарушением.
    custom = {**thresholds, "silver_papers": {**thresholds["silver_papers"], "published_at_min": "2020-01-01"}}
    results = dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, custom, {})
    assert len(failures(results)) == 1, failures(results)


def test_row_count_change_threshold_from_thresholds(spark, clean_df, thresholds):
    pct = float(thresholds["silver_papers"]["row_count_max_change_pct"])
    rows = clean_df.count()  # 4
    # «Явно внутри» (prev == rows) и «явно за» границей; точная граница — отдельный тест ниже.
    inside = dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, thresholds,
                              {"silver_papers": rows})
    assert failures(inside) == []
    far = int(rows * (1 + pct / 100) * 3) + 10
    outside = dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, thresholds,
                               {"silver_papers": far})
    assert len(failures(outside)) == 1, failures(outside)
    # Тот же prev, но порог поднят до 10000% — снова зелёно: значение берётся из thresholds.
    loose = {**thresholds, "silver_papers": {**thresholds["silver_papers"], "row_count_max_change_pct": 10000}}
    assert failures(dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, loose,
                                     {"silver_papers": far})) == []


def test_row_count_boundary_is_inclusive(spark, clean_df, thresholds):
    # rows=4, prev=8: изменение 50%. Для порога 50% это граница — нарушения нет («не больше порога»).
    t = {**thresholds, "silver_papers": {**thresholds["silver_papers"], "row_count_max_change_pct": 50}}
    assert failures(dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, t,
                                     {"silver_papers": 8})) == []
    t49 = {**thresholds, "silver_papers": {**thresholds["silver_papers"], "row_count_max_change_pct": 49}}
    assert len(failures(dq_run.run_suite(spark, "silver_papers", {"silver_papers": clean_df}, t49,
                                         {"silver_papers": 8}))) == 1


def test_duplicate_key_and_null_title_detected(spark, thresholds):
    rows = clean_rows()
    rows.append(paper("10.5555/clean-0001", "10.5555/clean-0001", "dup", datetime(2001, 1, 1), 0))
    rows.append(paper("10.5555/nt-0009", "10.5555/nt-0009", None, datetime(2001, 1, 1), 0))
    df = spark.createDataFrame(rows, schema=SILVER_DDL)
    assert len(failures(dq_run.run_suite(spark, "silver_papers", {"silver_papers": df}, thresholds, {}))) == 2


def test_unknown_suite_rejected(spark, clean_df, thresholds):
    with pytest.raises(Exception):
        dq_run.run_suite(spark, "no_such_suite", {"silver_papers": clean_df}, thresholds, {})


# --- CLI: коды выхода --------------------------------------------------------------------------

class _NoStopSpark:
    """Вместо общей сессии: _run вызывает spark.stop(), а общую сессию останавливать нельзя."""

    def __init__(self, real):
        self._real = real

    def stop(self):
        pass

    def __getattr__(self, name):
        return getattr(self._real, name)


@pytest.fixture
def cli(monkeypatch, spark, thresholds):
    written = []
    state = {"tables": {}}

    monkeypatch.setattr(dq_run, "get_spark", lambda *a, **k: _NoStopSpark(spark))
    monkeypatch.setattr(dq_run, "ensure_tables", lambda *a, **k: None)
    monkeypatch.setattr(dq_run, "previous_rows", lambda *a, **k: None)
    monkeypatch.setattr(dq_run, "write_results", lambda _s, rows: written.extend(rows))
    monkeypatch.setattr(dq_run, "load_table", lambda _s, name: state["tables"][name])

    def run(tables, *args):
        state["tables"] = tables
        return dq_run.main(list(args))

    run.written = written
    return run


def test_cli_clean_exit_0(cli, clean_df):
    rc = cli({"silver_papers": clean_df}, "--suites", "silver_papers", "--fail-on", "error",
             "--run-id", "r1", "--dag-run-id", "d1")
    assert rc == 0
    assert cli.written and all(r["run_id"] == "r1" and r["dag_run_id"] == "d1" for r in cli.written)
    assert all(r["suite"] == "silver_papers" for r in cli.written)


def test_cli_broken_exit_1(cli, broken_df):
    rc = cli({"silver_papers": broken_df}, "--suites", "silver_papers", "--fail-on", "error",
             "--run-id", "r2", "--dag-run-id", "d2")
    assert rc == 1
    assert sum(1 for r in cli.written if not r["success"]) == 3
    # Результаты пишутся и при красном гейте (для ops_dq_results).


def test_cli_broken_fail_on_never_exit_0(cli, broken_df):
    rc = cli({"silver_papers": broken_df}, "--suites", "silver_papers", "--fail-on", "never",
             "--run-id", "r3", "--dag-run-id", "d3")
    assert rc == 0


def test_cli_warn_only_exit_0(cli, clean_df, spark):
    # gold_post — уровень warn: пустая витрина за последний закрытый месяц — нарушение, но код 0.
    gold = spark.createDataFrame([], schema="month date, papers long")
    rc = cli({"silver_papers": clean_df, "dm_research_trends": gold}, "--suites", "gold_post",
             "--fail-on", "error", "--run-id", "r4", "--dag-run-id", "d4")
    assert rc == 0
    bad = [r for r in cli.written if not r["success"]]
    assert bad and all(r["severity"] == "warn" for r in bad)


def test_cli_infrastructure_error_exit_2(cli, monkeypatch):
    def boom(_s, name):
        raise RuntimeError("Iceberg table not found")

    monkeypatch.setattr(dq_run, "load_table", boom)
    rc = dq_run.main(["--suites", "silver_papers", "--run-id", "r5", "--dag-run-id", "d5"])
    assert rc == 2


def test_cli_unknown_suite_is_usage_error(cli, clean_df):
    with pytest.raises(SystemExit) as exc:
        cli({"silver_papers": clean_df}, "--suites", "nope", "--run-id", "r6", "--dag-run-id", "d6")
    assert exc.value.code != 0


# --- запись результатов в Iceberg lake.ops.dq_results (ClickHouse подменён) ----------------------

def test_write_results_to_iceberg(spark, monkeypatch):
    import common

    common.ensure_tables(spark)
    sent = []
    monkeypatch.setattr(dq_run, "ch_insert_json", lambda table, rows: sent.append((table, rows)))
    ts = datetime(2026, 12, 2, 10, 0)
    rows = [
        {"run_id": "tester-w", "dag_run_id": "dag-w", "suite": "silver_papers", "expectation": "e1",
         "severity": "error", "success": False, "observed": "x=1", "ts": ts},
    ]
    dq_run.write_results(spark, rows)
    got = spark.table("lake.ops.dq_results").filter("run_id = 'tester-w'").collect()
    assert len(got) == 1 and got[0]["success"] is False and got[0]["severity"] == "error"
    assert sent and sent[0][0] == "ops_dq_results"
    assert sent[0][1][0]["success"] in (0, False)
