"""DQ-набор silver_code (docs/plans/wave2-s4-spec-part1.md, раздел 2 «DQ» и раздел 4 «DQ»).

    silver_code: уровень error; таблицы silver_repos, silver_releases, silver_code_events, silver_software_records
    (load_table -> lake.silver.*). Проверки: unique:repo_full_name,snapshot_date; unique:repo_full_name,tag;
    unique:event_id; unique:record_doi; not_null:repo_full_name (repos, releases); range:stars,forks,open_issues>=0.
    Без проверки числа строк. thresholds.yaml: silver_code: {}.
Сценарии: чистые таблицы кода зелёные; дубль (repo, snapshot_date) -> нарушение и код выхода 1.
"""

from datetime import date, datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
yaml = pytest.importorskip("yaml")

import dq_run  # noqa: E402

THRESHOLDS_FILE = Path(__file__).resolve().parents[2] / "platform" / "dq" / "thresholds.yaml"
TABLES = ("silver_repos", "silver_releases", "silver_code_events", "silver_software_records")

REPOS = ("repo_full_name string, project_slug string, stars int, forks int, open_issues int, archived boolean, "
         "pushed_at timestamp, snapshot_date date")
RELEASES = "repo_full_name string, tag string, name string, published_at timestamp, prerelease boolean, fetched_at timestamp"
EVENTS = ("event_id string, type string, repo_full_name string, actor_login string, created_at timestamp, "
          "replayed_at timestamp")
SOFTWARE = ("record_doi string, concept_doi string, version string, title string, published_at timestamp, "
            "related_identifiers array<struct<relation:string,scheme:string,identifier:string>>, repo_full_name string")

TS = datetime(2026, 12, 1, 6)


def _repo(name="scikit-hep/awkward", day=date(2026, 12, 1), stars=5, forks=1, issues=0):
    return (name, "awkward", stars, forks, issues, False, TS, day)


def _tables(spark, repos=None, releases=None, events=None, software=None):
    return {
        "silver_repos": spark.createDataFrame(repos if repos is not None else [
            _repo(), _repo(day=date(2026, 12, 2)), _repo("root-project/root")], REPOS),
        "silver_releases": spark.createDataFrame(releases if releases is not None else [
            ("scikit-hep/awkward", "v1", "One", TS, False, TS), ("scikit-hep/awkward", "v2", None, TS, True, TS)], RELEASES),
        "silver_code_events": spark.createDataFrame(events if events is not None else [
            ("e1", "Push", "scikit-hep/awkward", "a", TS, TS), ("e2", "Fork", "scikit-hep/awkward", None, TS, TS)], EVENTS),
        "silver_software_records": spark.createDataFrame(software if software is not None else [
            ("10.5281/zenodo.1", None, "1.0", "sw", TS, [], None),
            ("10.5281/zenodo.2", "10.5281/zenodo.1", "1.1", "sw", TS, [("isSupplementTo", "url", "https://github.com/a/b")], "a/b")],
            SOFTWARE),
    }


@pytest.fixture(scope="module")
def thresholds():
    return yaml.safe_load(THRESHOLDS_FILE.read_text(encoding="utf-8"))


def _run(spark, tables, thresholds):
    return dq_run.run_suite(spark, "silver_code", tables, thresholds, {})


def _failed(results):
    return {r["expectation"] for r in results if not r["success"]}


def test_suite_registered_error_level_with_four_tables():
    assert "silver_code" in dq_run.SUITES
    severity, tables, _ = dq_run.SUITES["silver_code"]
    assert severity == "error"
    assert set(tables) == set(TABLES)


def test_thresholds_has_silver_code_section(thresholds):
    assert "silver_code" in thresholds and not thresholds["silver_code"]


def test_clean_code_tables_are_green(spark, thresholds):
    results = _run(spark, _tables(spark), thresholds)
    assert results and all(r["severity"] == "error" for r in results)
    assert _failed(results) == set(), results
    names = {r["expectation"] for r in results}
    for want in ("unique:repo_full_name,snapshot_date", "unique:repo_full_name,tag", "unique:event_id", "unique:record_doi"):
        assert want in names, names
    assert any(n.startswith("not_null:repo_full_name") for n in names), names
    assert any(n.startswith("range:") and "stars" in n for n in names), names
    assert dq_run.ROW_COUNT_EXPECTATION not in names


def test_duplicate_repo_snapshot_date_fails(spark, thresholds):
    results = _run(spark, _tables(spark, repos=[_repo(), _repo(stars=6)]), thresholds)
    assert _failed(results) == {"unique:repo_full_name,snapshot_date"}, results


@pytest.mark.parametrize(
    "kw,expected",
    [
        ({"releases": [("o/r", "v1", None, TS, False, TS), ("o/r", "v1", None, TS, False, TS)]}, "unique:repo_full_name,tag"),
        ({"events": [("e1", "Push", "o/r", None, TS, TS), ("e1", "Push", "o/r", None, TS, TS)]}, "unique:event_id"),
        ({"software": [("10.5281/zenodo.1", None, None, "a", TS, [], None),
                       ("10.5281/zenodo.1", None, None, "b", TS, [], None)]}, "unique:record_doi"),
    ],
)
def test_other_unique_checks(spark, thresholds, kw, expected):
    assert _failed(_run(spark, _tables(spark, **kw), thresholds)) == {expected}


def test_null_repo_name_and_negative_metrics_fail(spark, thresholds):
    failed = _failed(_run(spark, _tables(spark, repos=[_repo(), _repo(name=None, day=date(2026, 12, 3))]), thresholds))
    assert any(n.startswith("not_null:repo_full_name") for n in failed), failed
    failed = _failed(_run(spark, _tables(spark, releases=[(None, "v1", None, TS, False, TS)]), thresholds))
    assert any(n.startswith("not_null:repo_full_name") for n in failed), failed
    for kw in ({"stars": -1}, {"forks": -1}, {"issues": -1}):
        failed = _failed(_run(spark, _tables(spark, repos=[_repo(**kw)]), thresholds))
        assert failed and all(n.startswith("range:") for n in failed), (kw, failed)


@pytest.mark.parametrize("tag", [None, "", "  "])
def test_release_without_tag_fails(spark, thresholds, tag):
    """ТЗ §8.3: у релиза есть tag."""
    tables = _tables(spark, releases=[("o/r", tag, None, TS, False, TS)])
    assert _failed(_run(spark, tables, thresholds)) == {"not_empty:tag@silver_releases"}


@pytest.mark.parametrize(
    "published,ok",
    [(datetime(2026, 12, 1, 23, 59), True), (datetime(2026, 12, 2), False), (None, True)],
)
def test_release_date_not_in_future(spark, thresholds, published, ok):
    """ТЗ §8.3: дата релиза не в будущем; черновик без даты не нарушение."""
    tables = _tables(spark, releases=[("o/r", "v1", None, published, False, TS)])
    results = dq_run.run_suite(spark, "silver_code", tables, thresholds, {}, today=date(2026, 12, 1))
    assert _failed(results) == (set() if ok else {"range:published_at<=today@silver_releases"})


def test_load_table_maps_code_tables_to_lake_silver(spark):
    import common

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    common.ensure_tables(spark)
    for name, table in zip(TABLES, ("repos", "releases", "code_events", "software_records")):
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
    spark.sql("DELETE FROM lake.ops.dq_results WHERE suite = 'silver_code'")
    state = {}
    monkeypatch.setattr(dq_run, "get_spark", lambda *a, **k: _NoStopSpark(spark))
    monkeypatch.setattr(dq_run, "ch_insert_json", lambda _t, rows: None)
    monkeypatch.setattr(dq_run, "load_table", lambda _s, name: state["tables"][name])

    def run(tables, *args):
        state["tables"] = tables
        return dq_run.main(list(args))

    return run


def test_cli_clean_exit_0(cli, spark):
    assert cli(_tables(spark), "--suites", "silver_code", "--fail-on", "error", "--run-id", "c1", "--dag-run-id", "d1") == 0


def test_cli_duplicate_snapshot_exit_1(cli, spark):
    rc = cli(_tables(spark, repos=[_repo(), _repo(stars=9)]), "--suites", "silver_code", "--fail-on", "error",
             "--run-id", "c2", "--dag-run-id", "d2")
    assert rc == 1
