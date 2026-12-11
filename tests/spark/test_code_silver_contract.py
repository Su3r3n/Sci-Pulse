"""P5: silver-таблицы кода, MERGE-идемпотентность, process_batch, MERGE без OR.

Контракт — docs/plans/wave2-s4-spec-part1.md, раздел 2 и раздел 4 «Spark»:
    code_silver.merge_repos(spark, df, repo_slugs), merge_releases(spark, df), merge_code_events(spark, df),
    merge_software(spark, df): дедуп батча (row_number по ключу), затем MERGE ... ON равенство ключей.
    bronze_to_silver.process_batch(spark, bronze_df, resolver, repo_slugs) -> dict[table, rows]
    paper_merge.attach_silver_keys(norm, silver) -> norm; dedup_batch(norm, resolve_keys=True)
Столбцы silver — wave2-plan.md, раздел 2 «Silver DDL». Нужны ICEBERG_JAR (и SPARK_AVRO_JAR для process_batch).
"""

import re
from datetime import date, datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from avro_wire import (  # noqa: E402
    CODE_EVENT, CODE_EVENT_DDL, PAPER_DDL, PAPER_V1, RELEASE, RELEASE_DDL, REPO, REPO_DDL, SOFTWARE, SOFTWARE_DDL,
    code_event, frames, paper, raw_frames, release, repo, software,
)
from conftest import HAS_AVRO, HAS_ICEBERG  # noqa: E402

pytestmark = pytest.mark.skipif(not HAS_ICEBERG, reason="Iceberg runtime jar not available")
need_avro = pytest.mark.skipif(not HAS_AVRO, reason="spark-avro jar not available (set SPARK_AVRO_JAR)")

SPARK_DIR = Path(__file__).resolve().parents[2] / "platform" / "spark"
TABLES = ("papers", "repos", "releases", "code_events", "software_records")

KAFKA_COLS = "topic string, partition int, offset bigint, kafka_ts timestamp"


def _import(name):
    try:
        return __import__(name)
    except ImportError as exc:  # до реализации тест красный, а не пропущенный
        pytest.fail(f"platform/spark/{name}.py is not importable: {exc}")


@pytest.fixture
def fresh(spark):
    common = _import("common")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    for t in TABLES:
        spark.sql(f"DROP TABLE IF EXISTS lake.silver.{t}")
    common.ensure_tables(spark)
    return spark


def _count(spark, table):
    return spark.table(f"lake.silver.{table}").count()


def _df(spark, ddl, rows, offset0=0, kafka_ts=None):
    """Decoded-record DataFrame as decode_records returns it: fields + topic, partition, offset, kafka_ts."""
    data = [tuple(r) + ("t", 0, offset0 + i, kafka_ts[i] if kafka_ts else datetime(2026, 12, 2, 3))
            for i, r in enumerate(rows)]
    return spark.createDataFrame(data, f"{ddl}, {KAFKA_COLS}")


def _slugs(spark, pairs):
    return spark.createDataFrame(pairs, "repo_full_name string, project_slug string")


# ---------------------------------------------------------------- DDL


def test_ddl_code_tables_columns_and_partitions(fresh):
    want = {
        "repos": {"repo_full_name", "project_slug", "stars", "forks", "open_issues", "archived", "pushed_at", "snapshot_date"},
        "releases": {"repo_full_name", "tag", "name", "published_at", "prerelease", "fetched_at"},
        "code_events": {"event_id", "type", "repo_full_name", "actor_login", "created_at", "replayed_at"},
        "software_records": {"record_doi", "concept_doi", "version", "title", "published_at", "related_identifiers",
                             "repo_full_name"},
    }
    for table, cols in want.items():
        got = set(fresh.table(f"lake.silver.{table}").columns)
        assert cols <= got, f"{table}: missing {cols - got}"
    ri = fresh.table("lake.silver.software_records").schema["related_identifiers"].dataType.simpleString()
    assert ri == "array<struct<relation:string,scheme:string,identifier:string>>"
    ddl = {t: fresh.sql(f"SHOW CREATE TABLE lake.silver.{t}").collect()[0][0].lower() for t in want}
    assert "months(snapshot_date)" in ddl["repos"]
    assert "days(created_at)" in ddl["code_events"]
    assert "partitioned by" not in ddl["releases"] and "partitioned by" not in ddl["software_records"]


# ---------------------------------------------------------------- code_silver


def test_merge_repos_dedups_day_and_is_idempotent(fresh):
    cs = _import("code_silver")
    slugs = _slugs(fresh, [("scikit-hep/awkward", "awkward")])
    batch = _df(fresh, REPO_DDL, [
        repo("Scikit-HEP/Awkward", 10, datetime(2026, 12, 1, 6)),
        repo(" scikit-hep/awkward ", 12, datetime(2026, 12, 1, 18)),
    ])
    cs.merge_repos(fresh, batch, slugs)
    rows = fresh.table("lake.silver.repos").collect()
    assert len(rows) == 1, rows
    r = rows[0]
    assert r["repo_full_name"] == "scikit-hep/awkward" and r["stars"] == 12
    assert r["snapshot_date"] == date(2026, 12, 1) and r["project_slug"] == "awkward"

    cs.merge_repos(fresh, batch, slugs)  # repeated batch
    assert _count(fresh, "repos") == 1

    # same day, no slug known now: metrics from s, project_slug kept from t
    cs.merge_repos(fresh, _df(fresh, REPO_DDL, [repo("scikit-hep/awkward", 13, datetime(2026, 12, 1, 20))]),
                   _slugs(fresh, []))
    r = fresh.table("lake.silver.repos").collect()[0]
    assert r["stars"] == 13 and r["project_slug"] == "awkward"

    cs.merge_repos(fresh, _df(fresh, REPO_DDL, [repo("scikit-hep/awkward", 14, datetime(2026, 12, 2, 6))]), slugs)
    assert _count(fresh, "repos") == 2  # next day = new snapshot row


def test_merge_releases_dedup_and_only_newer_fetch_updates(fresh):
    cs = _import("code_silver")
    cs.merge_releases(fresh, _df(fresh, RELEASE_DDL, [
        release("o/r", "v1", datetime(2026, 12, 1), title="first"),
        release("o/r", "v1", datetime(2026, 12, 2), title="second"),
        release("o/r", "v2", datetime(2026, 12, 2), title="other"),
    ]))
    rows = {r["tag"]: r for r in fresh.table("lake.silver.releases").collect()}
    assert set(rows) == {"v1", "v2"} and rows["v1"]["name"] == "second"

    cs.merge_releases(fresh, _df(fresh, RELEASE_DDL, [release("o/r", "v1", datetime(2026, 11, 30), title="stale")]))
    rows = {r["tag"]: r for r in fresh.table("lake.silver.releases").collect()}
    assert len(rows) == 2 and rows["v1"]["name"] == "second"

    cs.merge_releases(fresh, _df(fresh, RELEASE_DDL, [release("o/r", "v1", datetime(2026, 12, 3), title="third")]))
    rows = {r["tag"]: r for r in fresh.table("lake.silver.releases").collect()}
    assert len(rows) == 2 and rows["v1"]["name"] == "third"


def test_merge_code_events_insert_only(fresh):
    cs = _import("code_silver")
    first = code_event("e1", replayed_at=datetime(2026, 12, 2, 1))
    later = ("e1", "Push", "scikit-hep/awkward", "bob", datetime(2026, 12, 1, 5), datetime(2026, 12, 2, 2), "2026-12-01-5")
    cs.merge_code_events(fresh, _df(fresh, CODE_EVENT_DDL, [first, later, code_event("e2")]))
    assert _count(fresh, "code_events") == 2
    changed = ("e1", "Push", "scikit-hep/awkward", "mallory", datetime(2026, 12, 1, 5), datetime(2026, 12, 3), "2026-12-01-5")
    cs.merge_code_events(fresh, _df(fresh, CODE_EVENT_DDL, [changed]))
    rows = {r["event_id"]: r for r in fresh.table("lake.silver.code_events").collect()}
    assert len(rows) == 2 and rows["e1"]["actor_login"] != "mallory"


def test_merge_software_key_is_lower_doi(fresh):
    cs = _import("code_silver")
    cs.merge_software(fresh, _df(fresh, SOFTWARE_DDL, [
        software("10.5281/ZENODO.9", title="early"), software("10.5281/zenodo.9", title="late"),
    ], kafka_ts=[datetime(2026, 12, 2, 1), datetime(2026, 12, 2, 2)]))
    rows = fresh.table("lake.silver.software_records").collect()
    assert len(rows) == 1 and rows[0]["title"] == "late"
    cs.merge_software(fresh, _df(fresh, SOFTWARE_DDL, [software("10.5281/Zenodo.9", title="newer")]))
    rows = fresh.table("lake.silver.software_records").collect()
    assert len(rows) == 1 and rows[0]["title"] == "newer"
    assert rows[0]["related_identifiers"][0]["relation"] == "isSupplementTo"


# ---------------------------------------------------------------- paper_merge (MERGE OR)


def _norm(spark, rows):
    return spark.createDataFrame(rows, "paper_key string, doi_clean string, arxiv_clean string, title string")


def _silver_keys(spark, rows):
    return spark.createDataFrame(rows, "paper_key string, doi string, arxiv_id string")


def test_attach_silver_keys(spark):
    pm = _import("paper_merge")
    silver = _silver_keys(spark, [
        ("10.1/x", "10.1/x", None),
        ("2401.00001", None, "2401.00001"),
        ("10.2/y", "10.2/y", "2402.00002"),
        ("k2", "10.3/z", None),
        ("k1", "10.3/z", None),
    ])
    norm = _norm(spark, [
        ("10.1/x", "10.1/x", "2401.00001", "own key exists"),
        ("2402.00002", None, "2402.00002", "via arxiv"),
        ("10.3/z", "10.3/z", None, "via doi, min of duplicates"),
        ("10.9/new", "10.9/new", None, "no match"),
    ])
    out = {r["title"]: r["paper_key"] for r in pm.attach_silver_keys(norm, silver).collect()}
    assert out == {
        "own key exists": "10.1/x",
        "via arxiv": "10.2/y",
        "via doi, min of duplicates": "k1",
        "no match": "10.9/new",
    }


SILVER_MERGE_SCHEMA = (
    "paper_key string, source string, source_id string, doi_clean string, arxiv_clean string, title string, "
    "abstract string, comments string, journal_ref string, "
    "authors array<struct<name:string,orcid:string,affiliations:array<string>>>, topics array<string>, "
    "topic_l1 string, topic_l2 string, published_at timestamp, updated_at timestamp, cited_by_count int, "
    "links array<struct<url:string,kind:string>>, ingested_at timestamp"
)


def test_dedup_batch_resolve_keys_false_keeps_paper_key(spark):
    pm = _import("paper_merge")
    row = ("custom-key", "openalex", "W1", "10.1016/x", None, "T", None, None, None, [("A", None, [])], ["hep"],
           "Physics", "HEP", datetime(2024, 3, 15), datetime(2026, 1, 1), 1, [], datetime(2026, 12, 2))
    df = spark.createDataFrame([row], SILVER_MERGE_SCHEMA)
    assert [r["paper_key"] for r in pm.dedup_batch(df, resolve_keys=False).collect()] == ["custom-key"]
    assert [r["paper_key"] for r in pm.dedup_batch(df).collect()] == ["10.1016/x"]


def test_bronze_to_silver_has_single_paper_merge_without_or():
    code = (SPARK_DIR / "bronze_to_silver.py").read_text(encoding="utf-8")
    assert code.count("MERGE INTO lake.silver.papers") == 1
    merge = re.search(r"MERGE INTO lake\.silver\.papers.*?WHEN", code, re.S).group(0)
    assert re.search(r"\bOR\b", merge) is None, merge
    assert "PAPER_V1_SCHEMA_FALLBACK" not in code and "def load_paper_schema" not in code
    assert "def process_batch(" in code


# ---------------------------------------------------------------- process_batch end to end


def _bronze(spark):
    parts = [
        frames(spark, PAPER_V1, 1, PAPER_DDL,
               [paper("W1", "Paper one", doi="10.5555/one"), paper("W2", "Paper two", doi="10.5555/two")],
               "raw.papers.openalex"),
        frames(spark, REPO, 11, REPO_DDL, [repo("scikit-hep/awkward", 7, datetime(2026, 12, 1, 6))],
               "raw.code.github", first_offset=10),
        frames(spark, RELEASE, 12, RELEASE_DDL,
               [release("scikit-hep/awkward", "v1", datetime(2026, 12, 1, 6)),
                release("scikit-hep/awkward", "v2", datetime(2026, 12, 1, 6))],
               "raw.code.github", first_offset=20),
        frames(spark, CODE_EVENT, 14, CODE_EVENT_DDL, [code_event("ev-1")], "raw.code.events", first_offset=30),
        frames(spark, SOFTWARE, 13, SOFTWARE_DDL, [software("10.5281/zenodo.9")], "raw.code.zenodo", first_offset=40),
        # unrouted: a RepoSnapshot in the zenodo topic
        frames(spark, REPO, 11, REPO_DDL, [repo("x/y", 1, datetime(2026, 12, 1, 6))], "raw.code.zenodo", first_offset=50),
        # not a raw topic and too-short values: filtered out
        frames(spark, PAPER_V1, 1, PAPER_DDL, [paper("W9", "DLQ copy", doi="10.5555/dlq")], "dlq.papers", first_offset=60),
        raw_frames(spark, [b"\x00\x00\x00"], "raw.papers.openalex", first_offset=70),
    ]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


RESOLVER = {1: PAPER_V1, 11: REPO, 12: RELEASE, 13: SOFTWARE, 14: CODE_EVENT}.__getitem__


@need_avro
def test_process_batch_routes_and_rerun_is_idempotent(fresh, monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("TOPICS_MAP_PATH", str(tmp_path / "missing.csv"))
    b2s = _import("bronze_to_silver")
    bronze = _bronze(fresh)
    slugs = _slugs(fresh, [("scikit-hep/awkward", "awkward")])

    result = b2s.process_batch(fresh, bronze, RESOLVER, slugs)
    assert isinstance(result, dict)
    want = {"papers": 2, "repos": 1, "releases": 2, "code_events": 1, "software_records": 1}
    assert {t: _count(fresh, t) for t in TABLES} == want
    assert fresh.table("lake.silver.repos").collect()[0]["project_slug"] == "awkward"
    printed = capsys.readouterr().out
    assert re.search(r"skip: unrouted topic=raw\.code\.zenodo record=org\.scipulse\.v1\.RepoSnapshot rows=1", printed), printed

    b2s.process_batch(fresh, bronze, RESOLVER, slugs)  # same batch again / rerun after watermark reset
    assert {t: _count(fresh, t) for t in TABLES} == want


@need_avro
def test_process_batch_unknown_schema_id_raises(fresh, monkeypatch, tmp_path):
    monkeypatch.setenv("TOPICS_MAP_PATH", str(tmp_path / "missing.csv"))
    b2s = _import("bronze_to_silver")
    bronze = frames(fresh, REPO, 99, REPO_DDL, [repo("o/r", 1, datetime(2026, 12, 1, 6))], "raw.code.github")
    with pytest.raises(Exception):
        b2s.process_batch(fresh, bronze, RESOLVER, _slugs(fresh, []))


@need_avro
def test_merge_without_or_updates_exactly_one_of_two_matching_rows(fresh, monkeypatch, tmp_path):
    """silver has a DOI row and an arXiv row that both match one incoming paper: MERGE must not fail."""
    monkeypatch.setenv("TOPICS_MAP_PATH", str(tmp_path / "missing.csv"))
    b2s = _import("bronze_to_silver")
    cols = fresh.table("lake.silver.papers").schema

    def silver_row(key, doi, arxiv, title):
        base = {f.name: None for f in cols}
        base.update(paper_key=key, doi=doi, arxiv_id=arxiv, sources=["openalex"], source_ids={"openalex": key},
                    title=title, authors=[], topics=[], topic_l1="Other", topic_l2="General",
                    published_at=datetime(2026, 11, 1), updated_at=datetime(2026, 1, 1), links=[],
                    ingested_at=datetime(2026, 1, 1), project_slugs=[], repo_links=[])
        return tuple(base[f.name] for f in cols)

    fresh.createDataFrame([
        silver_row("10.5555/x", "10.5555/x", None, "old A"),
        silver_row("2401.00001", None, "2401.00001", "old B"),
    ], cols).writeTo("lake.silver.papers").append()

    bronze = frames(fresh, PAPER_V1, 1, PAPER_DDL,
                    [paper("W1", "NEW", doi="10.5555/x", arxiv="2401.00001", updated=datetime(2026, 12, 1))],
                    "raw.papers.openalex")
    b2s.process_batch(fresh, bronze, RESOLVER, _slugs(fresh, []))
    rows = fresh.table("lake.silver.papers").collect()
    assert len(rows) == 2
    assert sum(1 for r in rows if r["title"] == "NEW") == 1
    assert {r["paper_key"] for r in rows} == {"10.5555/x", "2401.00001"}
