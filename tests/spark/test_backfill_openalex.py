"""Бэкфилл OpenAlex из CC0-снапшота (P7: S4-6), тесты по docs/plans/wave2-s4-spec-part3.md, разделы 1–4, 6.

Тесты написаны до кода. Чистые функции проверяются без pyspark; Spark+Iceberg тесты используют локальную
сессию из conftest.py (без ICEBERG_JAR пропускаются).

Фикстура: tests/fixtures/backfill/updated_date=2026-11-02/part_000.jsonl (10 work):
  W1001 (DOI, T10001, updated 2026-11-10) и его дубль ниже в файле (updated 2026-11-05, «Old title»);
  W1002 (DOI + arXiv, T10002/T10001), W1003 (только arXiv, нет updated_date), W1009 (T10002, публикация 2025-06);
  вне фильтра: W1004 (T99999), W1005 (только concepts); невалидные: W1006 (нет авторов), W1007 (плохой DOI),
  W1008 (пустой title). gz-копия создаётся в tmp_path.
Golden: tests/fixtures/backfill/golden_mapopenalex.json — вывод Go mapOpenAlex + ValidatePaper на той же фикстуре.

Допущения тестера (в спеке не названы):
- CLI: `main(argv: list[str] | None = None) -> int` (как link_entities/reconcile); SparkSession берётся через
  common.get_spark (тест подменяет его локальной сессией); BACKFILL_ROOT и BACKFILL_MAX_BAD_RATIO читаются
  из окружения при вызове main, не при импорте.
- Строки для merge_backfill и из to_paper_row — dict с именами колонок silver / paper.v1; authors и links —
  списки dict {name, orcid, affiliations} / {url, kind} (тест принимает и Row/tuple); время — datetime (наивное = UTC).
- read_snapshot: stats содержит ключи files, lines, bad, filtered_out, invalid; DataFrame — строки до дедупа
  (15 колонок paper.v1); фильтр по месяцу считается в filtered_out.
"""

from __future__ import annotations

import copy
import gzip
import importlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES = REPO_ROOT / "tests" / "fixtures" / "backfill"
PARTITION = "updated_date=2026-11-02"
PART = FIXTURES / PARTITION / "part_000.jsonl"
GOLDEN = json.loads((FIXTURES / "golden_mapopenalex.json").read_text(encoding="utf-8"))["lines"]
FILTER = "topics.id:T10001|T10002"
ING = datetime(2026, 12, 11, tzinfo=timezone.utc)
UTC = timezone.utc

PAPER_COLUMNS = [
    "source", "source_id", "doi", "arxiv_id", "title", "abstract", "comments", "journal_ref", "authors",
    "topics", "published_at", "updated_at", "cited_by_count", "links", "ingested_at",
]
STATS_LINE = re.compile(
    r"^backfill: files=\d+ lines=\d+ bad=\d+ filtered_out=\d+ invalid=\d+ candidates=\d+ written=\d+$", re.M
)


def _works() -> list[dict]:
    return [json.loads(line) for line in PART.read_text(encoding="utf-8").splitlines()]


@pytest.fixture(scope="module")
def bo():
    return importlib.import_module("backfill_openalex")


def _utc(v):
    if isinstance(v, str):
        v = datetime.fromisoformat(v.replace("Z", "+00:00"))
    if isinstance(v, datetime) and v.tzinfo is None:
        v = v.replace(tzinfo=UTC)
    return v.astimezone(UTC) if isinstance(v, datetime) else v


def _plain(v, fields=None):
    """Row/tuple/dict -> dict (рекурсивно по authors/links)."""
    if hasattr(v, "asDict"):
        return v.asDict(recursive=True)
    if isinstance(v, tuple) and fields:
        return dict(zip(fields, v))
    return v


def _norm_row(row: dict) -> dict:
    out = dict(row)
    out["authors"] = [_plain(a, ("name", "orcid", "affiliations")) for a in (row.get("authors") or [])]
    out["authors"] = [{**a, "affiliations": list(a.get("affiliations") or [])} for a in out["authors"]]
    out["links"] = [_plain(lk, ("url", "kind")) for lk in (row.get("links") or [])]
    out["topics"] = list(row.get("topics") or [])
    for k in ("published_at", "updated_at", "ingested_at"):
        out[k] = _utc(row.get(k))
    return out


# =============================================================================== импорт без pyspark


def test_module_imports_without_pyspark():
    code = (
        "import sys\n"
        "class _Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name == 'pyspark' or name.startswith('pyspark.'):\n"
        "            raise ImportError('pyspark blocked')\n"
        "sys.meta_path.insert(0, _Block())\n"
        f"sys.path.insert(0, {str(REPO_ROOT / 'platform' / 'spark')!r})\n"
        "import backfill_openalex as m\n"
        "for f in ('parse_filter','matches_filter','in_month','parse_line','reconstruct_abstract','to_paper_row',"
        "'merge_backfill','list_snapshot_files','checksum_sql','read_snapshot','backfill'):\n"
        "    assert callable(getattr(m, f)), f\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr[-2000:]


# =============================================================================== фильтр, месяц, строки


def test_parse_filter_clauses_and_values(bo):
    flt = bo.parse_filter("topics.id:T10001|T10002,primary_topic.id:T10002")
    assert set(flt) == {"topics.id", "primary_topic.id"}
    assert all(isinstance(v, frozenset) for v in flt.values())
    assert len(flt["topics.id"]) == 2 and len(flt["primary_topic.id"]) == 1


@pytest.mark.parametrize("expr", ["", "foo.id:X", "topics.id", "topics.id:T1,bar:T2"])
def test_parse_filter_errors(bo, expr):
    with pytest.raises(ValueError):
        bo.parse_filter(expr)


def _by_id(sid: str) -> dict:
    return next(w for w in _works() if w["id"].endswith("/" + sid))


@pytest.mark.parametrize(
    "expr,sid,expected",
    [
        (FILTER, "W1001", True),
        (FILTER, "W1002", True),
        (FILTER, "W1009", True),
        (FILTER, "W1004", False),  # чужой topics.id
        (FILTER, "W1005", False),  # тем нет, только concepts
        ("topics.id:t10001", "W1001", True),  # id сравниваются после upper()
        ("primary_topic.id:T10002", "W1002", True),
        ("primary_topic.id:T10002", "W1001", False),
        ("primary_topic.id:T10002", "W1005", False),  # primary_topic = null
        ("topics.id:T10001,primary_topic.id:T10002", "W1002", True),  # И
        ("topics.id:T10001,primary_topic.id:T10002", "W1001", False),
        ("concepts.id:C121332964", "W1005", True),
        ("concepts.id:C121332964", "W1001", False),
    ],
)
def test_matches_filter(bo, expr, sid, expected):
    assert bo.matches_filter(_by_id(sid), bo.parse_filter(expr)) is expected


@pytest.mark.parametrize(
    "work,month,expected",
    [
        ({"publication_date": "2026-10-15"}, None, True),
        ({"publication_date": "2026-10-15"}, "2026-10", True),
        ({"publication_date": "2025-06-01"}, "2026-10", False),
        ({}, "2026-10", False),
        ({"publication_date": None}, "2026-10", False),
    ],
)
def test_in_month(bo, work, month, expected):
    assert bo.in_month(work, month) is expected


def test_parse_line(bo):
    line = PART.read_text(encoding="utf-8").splitlines()[0]
    assert bo.parse_line(line)["id"] == "https://openalex.org/W1001"
    assert bo.parse_line(line.encode("utf-8"))["id"] == "https://openalex.org/W1001"
    for bad in ("{not json", "[1, 2]", '"str"', "42", "", b"\xff\xfe{"):
        assert bo.parse_line(bad) is None, bad


def test_reconstruct_abstract(bo):
    assert bo.reconstruct_abstract({"Code": [0], "at": [1], "https://github.com/rucio/rucio.": [2]}) == (
        "Code at https://github.com/rucio/rucio."
    )
    assert bo.reconstruct_abstract({"b": [1, 3], "a": [0, 2]}) == "a b a b"
    assert bo.reconstruct_abstract({"y": [0], "x": [0]}) == "x y"  # равные позиции: по (pos, word)
    assert bo.reconstruct_abstract({}) == ""


# =============================================================================== маппинг: golden Go mapOpenAlex


@pytest.mark.parametrize("i", range(len(GOLDEN)), ids=[g.get("row", g).get("source_id") + f"#{n}" for n, g in enumerate(GOLDEN)])
def test_to_paper_row_matches_go_golden(bo, i):
    work = _works()[i]
    golden = GOLDEN[i]
    row = bo.to_paper_row(work, ING)
    if golden["go_reject_reason"]:
        assert row is None, f"Go ValidatePaper rejects it ({golden['go_reject_reason']})"
        return
    assert row is not None
    assert set(PAPER_COLUMNS) <= set(row), sorted(row)
    got = _norm_row(row)
    want = _norm_row(golden["row"])
    for col in PAPER_COLUMNS:
        assert got[col] == want[col], f"{col}: {got[col]!r} != {want[col]!r}"


def test_to_paper_row_doi_from_ids_when_doi_empty(bo):
    work = copy.deepcopy(_by_id("W1003"))
    work["ids"]["doi"] = "https://doi.org/10.1234/ABC.5"
    assert bo.to_paper_row(work, ING)["doi"] == "10.1234/abc.5"


def test_to_paper_row_dates_with_zone_and_fallback(bo):
    work = copy.deepcopy(_by_id("W1001"))
    work["updated_date"] = "2026-11-10T10:30:00+02:00"
    row = bo.to_paper_row(work, ING)
    assert _utc(row["updated_at"]) == datetime(2026, 11, 10, 8, 30, tzinfo=UTC)
    del work["updated_date"]
    row = bo.to_paper_row(work, ING)
    assert _utc(row["updated_at"]) == _utc(row["published_at"]) == datetime(2026, 10, 15, tzinfo=UTC)
    assert _utc(row["ingested_at"]) == ING


@pytest.mark.parametrize(
    "patch",
    [
        {"id": None},
        {"id": ""},
        {"publication_date": None},
        {"publication_date": "not a date"},
        {"publication_date": (datetime.now(UTC) + timedelta(days=3)).strftime("%Y-%m-%d")},
        {"title": None},
        {"authorships": [{"author": {"display_name": "  "}}]},
        {"doi": "https://doi.org/10.12/short"},
    ],
    ids=["no-id", "empty-id", "no-date", "bad-date", "future", "no-title", "blank-author", "bad-doi"],
)
def test_to_paper_row_invalid_returns_none(bo, patch):
    work = copy.deepcopy(_by_id("W1001"))
    work.update(patch)
    assert bo.to_paper_row(work, ING) is None


# =============================================================================== merge_backfill (таблица разд. 2)

A_API = {"name": "Alice Physicist", "orcid": None, "affiliations": ["CERN"]}
A_OA = {"name": "Alice Physicist", "orcid": "0000-0001-2345-6789", "affiliations": ["CERN"]}
KEY = "10.1016/j.nima.2026.01.001"


def _t(**kw) -> dict:
    row = dict(
        paper_key=KEY, doi=KEY, arxiv_id=None, sources=["arxiv"], source_ids={"arxiv": "2410.00001"},
        title="API title", abstract="API abstract", comments="12 pages", journal_ref="JINST 1",
        authors=[A_API], topics=["hep-ex"], topic_l1="Other", topic_l2="General",
        published_at=datetime(2026, 10, 1, tzinfo=UTC), updated_at=datetime(2026, 11, 20, tzinfo=UTC),
        cited_by_count=50, links=[{"url": "https://arxiv.org/abs/2410.00001", "kind": "landing"}],
        ingested_at=datetime(2026, 11, 21, tzinfo=UTC), project_slugs=["rucio"],
        repo_links=["https://github.com/rucio/rucio"],
    )
    row.update(kw)
    return row


def _s(**kw) -> dict:
    row = dict(
        paper_key=KEY, doi=KEY, arxiv_id="2410.00001", sources=["openalex"], source_ids={"openalex": "W1001"},
        title="Snapshot title", abstract=None, comments=None, journal_ref=None, authors=[A_OA],
        topics=["High Energy Physics"], topic_l1="Physics", topic_l2="HEP",
        published_at=datetime(2026, 10, 15, tzinfo=UTC), updated_at=datetime(2026, 11, 10, tzinfo=UTC),
        cited_by_count=42, links=[{"url": "https://example.org/paper", "kind": "landing"}],
        ingested_at=ING, project_slugs=[], repo_links=[],
    )
    row.update(kw)
    return row


def _merge(bo, t, s):
    t0, s0 = copy.deepcopy(t), copy.deepcopy(s)
    out = bo.merge_backfill(t, s)
    assert t == t0 and s == s0, "merge_backfill must not mutate its inputs"
    return out


def test_merge_insert_when_no_silver_row(bo):
    s = _s()
    assert _merge(bo, None, s) == s


@pytest.mark.parametrize("s_updated", [datetime(2026, 11, 10, tzinfo=UTC), datetime(2026, 11, 20, tzinfo=UTC)], ids=["older", "equal"])
def test_merge_silver_wins_when_snapshot_not_newer(bo, s_updated):
    t = _t()
    r = _merge(bo, t, _s(updated_at=s_updated))
    assert r is not None
    for col in ("title", "abstract", "authors", "links", "published_at", "comments", "journal_ref", "project_slugs", "repo_links"):
        assert r[col] == t[col], col
    assert r["doi"] == KEY
    assert r["arxiv_id"] == "2410.00001"  # coalesce(t, s)
    assert r["sources"] == ["arxiv", "openalex"]
    assert r["topics"] == ["hep-ex", "High Energy Physics"]
    assert r["source_ids"] == {"arxiv": "2410.00001", "openalex": "W1001"}
    assert (r["topic_l1"], r["topic_l2"]) == ("Physics", "HEP")  # Other/General заполняются
    assert r["cited_by_count"] == 50  # greatest
    assert _utc(r["updated_at"]) == datetime(2026, 11, 20, tzinfo=UTC)
    assert _utc(r["ingested_at"]) == ING


def test_merge_snapshot_newer_takes_content_keeps_published_at(bo):
    t = _t()
    s = _s(updated_at=datetime(2026, 12, 1, tzinfo=UTC), cited_by_count=80)
    r = _merge(bo, t, s)
    assert r["title"] == "Snapshot title"
    assert r["authors"] == [A_OA]
    assert r["links"] == s["links"]
    assert r["abstract"] == "API abstract"  # coalesce(s, t), у s abstract нет
    for col in ("published_at", "comments", "journal_ref", "project_slugs", "repo_links", "doi"):
        assert r[col] == t[col], col
    assert r["cited_by_count"] == 80
    assert _utc(r["updated_at"]) == datetime(2026, 12, 1, tzinfo=UTC)
    assert "openalex" in r["sources"]


def test_merge_snapshot_newer_empty_authors_links_keep_silver(bo):
    t = _t()
    r = _merge(bo, t, _s(updated_at=datetime(2026, 12, 1, tzinfo=UTC), authors=[], links=[], abstract="New abstract"))
    assert r["authors"] == t["authors"] and r["links"] == t["links"]
    assert r["abstract"] == "New abstract"


def test_merge_source_ids_priority(bo):
    t = _t(source_ids={"openalex": "W_OLD", "arxiv": "2410.00001"}, sources=["arxiv", "openalex"])
    not_newer = _merge(bo, t, _s())
    assert not_newer is None or not_newer["source_ids"] == {"openalex": "W_OLD", "arxiv": "2410.00001"}
    newer = _merge(bo, t, _s(updated_at=datetime(2026, 12, 1, tzinfo=UTC)))
    assert newer["source_ids"] == {"openalex": "W1001", "arxiv": "2410.00001"}


def test_merge_not_newer_source_ids_keep_silver_but_other_changes_written(bo):
    t = _t(source_ids={"openalex": "W_OLD", "arxiv": "2410.00001"}, sources=["arxiv", "openalex"])
    r = _merge(bo, t, _s(cited_by_count=99))
    assert r["source_ids"] == {"openalex": "W_OLD", "arxiv": "2410.00001"}
    assert r["cited_by_count"] == 99


def test_merge_topic_levels_kept_when_already_set(bo):
    r = _merge(bo, _t(topic_l1="Physics", topic_l2="Detectors"), _s(topic_l1="Computing", topic_l2="HPC"))
    assert (r["topic_l1"], r["topic_l2"]) == ("Physics", "Detectors")


@pytest.mark.parametrize("tc,sc,expected", [(None, 5, 5), (7, None, 7), (3, 9, 9)])
def test_merge_cited_by_count_greatest(bo, tc, sc, expected):
    r = _merge(bo, _t(cited_by_count=tc), _s(cited_by_count=sc))
    assert r["cited_by_count"] == expected


def test_merge_returns_none_when_nothing_changes(bo):
    t = _t(sources=["arxiv", "openalex"], source_ids={"arxiv": "2410.00001", "openalex": "W1001"},
           arxiv_id="2410.00001", topics=["hep-ex", "High Energy Physics"], topic_l1="Physics", topic_l2="HEP")
    assert _merge(bo, t, _s()) is None
    # ingested_at не считается изменением
    assert _merge(bo, t, _s(ingested_at=datetime(2027, 1, 1, tzinfo=UTC))) is None


@pytest.mark.parametrize(
    "s_kw",
    [{}, {"updated_at": datetime(2026, 11, 20, tzinfo=UTC)}, {"updated_at": datetime(2026, 12, 1, tzinfo=UTC), "cited_by_count": 80}],
    ids=["older", "equal", "newer"],
)
def test_merge_idempotent(bo, s_kw):
    t, s = _t(), _s(**s_kw)
    first = _merge(bo, t, s) or t
    assert _merge(bo, first, s) is None


# =============================================================================== файлы снапшота и checksum


def _make_root(tmp_path: Path, fmt: str = "jsonl", lines: list[str] | None = None) -> Path:
    root = tmp_path / "backfill"
    part = root / "works" / PARTITION
    part.mkdir(parents=True)
    data = ("\n".join(lines) + "\n") if lines is not None else PART.read_text(encoding="utf-8")
    if fmt == "gz":
        with gzip.open(part / "part_000.gz", "wt", encoding="utf-8") as f:
            f.write(data)
    else:
        (part / "part_000.jsonl").write_text(data, encoding="utf-8")
    (root / "works" / "manifest").write_text('{"entries": []}\n', encoding="utf-8")
    return root


def test_list_snapshot_files_recursive_gz_and_jsonl(bo, tmp_path):
    root = _make_root(tmp_path, "gz")
    extra = root / "works" / "updated_date=2026-11-03"
    extra.mkdir()
    (extra / "part_001.jsonl").write_text("{}\n")
    (extra / "notes.txt").write_text("x")
    files = bo.list_snapshot_files(root, "works")
    assert {p.name for p in files} == {"part_000.gz", "part_001.jsonl"}
    assert {p.name for p in bo.list_snapshot_files(root, str(root / "works" / PARTITION))} == {"part_000.gz"}


@pytest.mark.parametrize("snap", ["../outside", "works/../../outside", "/etc"])
def test_list_snapshot_files_outside_root(bo, tmp_path, snap):
    root = _make_root(tmp_path)
    (tmp_path / "outside").mkdir()
    (tmp_path / "outside" / "part_000.jsonl").write_text("{}\n")
    with pytest.raises(ValueError):
        bo.list_snapshot_files(root, snap)


@pytest.mark.parametrize("snap", ["", ".", "works/..", "./"])
def test_list_snapshot_files_rejects_root_itself(bo, tmp_path, snap):
    """P7-I1: пустой путь разрешался в сам BACKFILL_ROOT, и джоба обходила все срезы разом."""
    root = _make_root(tmp_path)
    with pytest.raises(ValueError, match="root itself"):
        bo.list_snapshot_files(root, snap)


def test_main_empty_snapshot_path_exits_2(bo, tmp_path, monkeypatch, capsys):
    root = _make_root(tmp_path)
    monkeypatch.setenv("BACKFILL_ROOT", str(root))
    assert bo.main(["--snapshot-path", "", "--filter", "topics.id:T1"]) == 2
    assert "root itself" in capsys.readouterr().err


def test_list_snapshot_files_symlink_escape(bo, tmp_path):
    root = _make_root(tmp_path)
    (tmp_path / "outside").mkdir()
    (tmp_path / "outside" / "part_000.jsonl").write_text("{}\n")
    (root / "link").symlink_to(tmp_path / "outside")
    with pytest.raises(ValueError):
        bo.list_snapshot_files(root, "link")


def test_checksum_sql(bo):
    sql = bo.checksum_sql()
    assert "lake.silver.papers" in sql
    assert re.search(r"count\(\*\)", sql, re.I)
    assert re.search(r"bit_xor\(\s*xxhash64\(", sql, re.I)
    assert "array_sort(map_entries(source_ids))" in sql
    for col in ("paper_key", "ingested_at", "project_slugs", "repo_links", "cited_by_count", "links"):
        assert col in sql
    assert "lake.other.t" in bo.checksum_sql("lake.other.t")


# =============================================================================== CLI


@pytest.fixture
def cli(bo, monkeypatch, request, capsys):
    """main(argv) с подменённым get_spark; возвращает (код, stdout)."""

    def _spark():
        try:
            s = request.getfixturevalue("spark")
        except pytest.skip.Exception:
            raise RuntimeError("Spark is not available in this test")
        monkeypatch.setattr(s, "stop", lambda *a, **k: None, raising=False)
        return s

    common = pytest.importorskip("common")  # common.py импортирует pyspark; без него CLI-тесты пропускаются

    monkeypatch.setattr(common, "get_spark", lambda *a, **k: _spark())
    if hasattr(bo, "get_spark"):
        monkeypatch.setattr(bo, "get_spark", lambda *a, **k: _spark())
    monkeypatch.delenv("BACKFILL_MAX_BAD_RATIO", raising=False)

    def run(root: Path, *argv: str):
        monkeypatch.setenv("BACKFILL_ROOT", str(root))
        capsys.readouterr()
        try:
            rc = bo.main(list(argv))
        except SystemExit as e:
            rc = e.code
        rc = 0 if rc is None else rc
        return rc, capsys.readouterr().out

    return run


def _last(out: str) -> str:
    lines = [ln for ln in out.splitlines() if ln.strip()]
    return lines[-1] if lines else ""


@pytest.mark.parametrize(
    "argv",
    [
        ["--snapshot-path", "works", "--filter", ""],
        ["--snapshot-path", "works", "--filter", "foo.id:X"],
        ["--snapshot-path", "works", "--filter", FILTER, "--month", "2026-13"],
        ["--snapshot-path", "works", "--filter", FILTER, "--month", "2026-1"],
        ["--snapshot-path", "../outside", "--filter", FILTER],
        ["--snapshot-path", "/etc", "--filter", FILTER],
        ["--snapshot-path", "works/no_such_partition", "--filter", FILTER],
        ["--snapshot-path", "empty", "--filter", FILTER],
        ["--filter", FILTER],
    ],
    ids=["empty-filter", "unknown-field", "bad-month", "short-month", "dotdot", "abs-foreign", "missing", "no-files", "no-path"],
)
def test_cli_bad_arguments_exit_2(cli, tmp_path, argv):
    root = _make_root(tmp_path)
    (tmp_path / "outside").mkdir()
    (tmp_path / "outside" / "part_000.jsonl").write_text(PART.read_text(encoding="utf-8"))
    (root / "empty").mkdir()
    (root / "empty" / "manifest").write_text("{}\n")
    rc, _ = cli(root, *argv)
    assert rc == 2


# =============================================================================== Spark + Iceberg


@pytest.fixture
def silver(spark, monkeypatch, tmp_path):
    """Чистая lake.silver.papers по DDL из common.py; TOPICS_MAP_PATH отсутствует -> Other/General."""
    monkeypatch.setenv("TOPICS_MAP_PATH", str(tmp_path / "missing.csv"))
    ddl = re.search(
        r"CREATE TABLE IF NOT EXISTS lake\.silver\.papers \(.*?PARTITIONED BY \(months\(published_at\)\)",
        (REPO_ROOT / "platform" / "spark" / "common.py").read_text(encoding="utf-8"), re.S,
    ).group(0)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("DROP TABLE IF EXISTS lake.silver.papers")
    spark.sql(ddl)
    return spark


def _to_spark_value(value, dtype):
    from pyspark.sql.types import ArrayType, StructType, TimestampType

    if value is None:
        return None
    if isinstance(dtype, StructType):
        value = _plain(value)
        return tuple(_to_spark_value(value.get(f.name), f.dataType) for f in dtype.fields)
    if isinstance(dtype, ArrayType):
        return [_to_spark_value(v, dtype.elementType) for v in value]
    if isinstance(dtype, TimestampType):
        return _utc(value)
    return value


def _df(spark, rows: list[dict], schema):
    return spark.createDataFrame([_to_spark_value(r, schema) for r in rows], schema)


def _snapshots(spark) -> int:
    return spark.sql("SELECT count(*) FROM lake.silver.papers.snapshots").collect()[0][0]


def _checksum(bo, spark):
    return tuple(spark.sql(bo.checksum_sql()).collect()[0])


def _silver(spark) -> dict:
    rows = spark.sql(
        "SELECT *, date_format(updated_at, 'yyyy-MM-dd HH:mm:ss') AS _upd, "
        "date_format(published_at, 'yyyy-MM-dd') AS _pub FROM lake.silver.papers"
    ).collect()
    return {r["paper_key"]: r.asDict(recursive=True) for r in rows}


def _read(bo, spark, root, month=None, ingested_at=ING, snap="works"):
    files = bo.list_snapshot_files(root, snap)
    return bo.read_snapshot(spark, files, bo.parse_filter(FILTER), month, ingested_at)


@pytest.mark.parametrize("fmt", ["jsonl", "gz"])
def test_read_snapshot_stats_and_rows(bo, silver, tmp_path, fmt):
    root = _make_root(tmp_path, fmt)
    df, stats = _read(bo, silver, root)
    assert set(PAPER_COLUMNS) == set(df.columns)
    assert (stats["files"], stats["lines"], stats["bad"], stats["filtered_out"], stats["invalid"]) == (1, 10, 0, 2, 3)
    ids = [r["source_id"] for r in df.select("source_id").collect()]
    assert set(ids) == {"W1001", "W1002", "W1003", "W1009"}
    assert {r["source"] for r in df.select("source").collect()} == {"openalex"}


def test_read_snapshot_month_filter(bo, silver, tmp_path):
    df, stats = _read(bo, silver, _make_root(tmp_path), month="2026-10")
    assert {r["source_id"] for r in df.select("source_id").collect()} == {"W1001", "W1002", "W1003"}
    assert stats["filtered_out"] == 3


def test_backfill_main_path_then_idempotent(bo, silver, tmp_path):
    """Сценарии 1, 4 (дубль work_id) и 7: 3 строки, затем повтор даёт 0 и ту же контрольную сумму."""
    root = _make_root(tmp_path)
    df, _ = _read(bo, silver, root, month="2026-10")
    assert bo.backfill(silver, df) == 3
    rows = _silver(silver)
    assert set(rows) == {KEY, "10.1103/physrevd.110.012001", "2410.00003"}
    w1 = rows[KEY]
    assert w1["title"] == "Fast Analysis with Rucio"  # поздний дубль work_id побеждает
    assert w1["cited_by_count"] == 42 and w1["_upd"] == "2026-11-10 08:30:00"
    assert w1["sources"] == ["openalex"] and w1["source_ids"] == {"openalex": "W1001"}
    assert w1["authors"][0]["orcid"] == "0000-0001-2345-6789"
    assert (w1["topic_l1"], w1["topic_l2"]) == ("Other", "General")
    assert w1["project_slugs"] == [] and w1["repo_links"] == []
    assert rows["10.1103/physrevd.110.012001"]["arxiv_id"] == "2410.00002"

    before, snaps = _checksum(bo, silver), _snapshots(silver)
    df2, _ = _read(bo, silver, root, month="2026-10", ingested_at=ING + timedelta(hours=1))
    assert bo.backfill(silver, df2) == 0
    assert _checksum(bo, silver) == before
    assert _snapshots(silver) == snaps, "second run must not create an Iceberg snapshot"


SILVER_EXTRA = dict(comments=None, journal_ref=None, project_slugs=["rucio"], repo_links=[], ingested_at=datetime(2026, 11, 30, tzinfo=UTC))


def _api_row(**kw) -> dict:
    row = dict(
        paper_key=KEY, doi=KEY, arxiv_id=None, sources=["openalex"], source_ids={"openalex": "W1001"},
        title="API title", abstract="API abstract", authors=[A_API], topics=["High Energy Physics"],
        topic_l1="Other", topic_l2="General", published_at=datetime(2026, 10, 1, tzinfo=UTC),
        updated_at=datetime(2026, 12, 1, tzinfo=UTC), cited_by_count=100,
        links=[{"url": "https://api.example/landing", "kind": "landing"}], **SILVER_EXTRA,
    )
    row.update(kw)
    return row


def test_backfill_respects_api_rows(bo, silver, tmp_path):
    """Сценарий 6 на Iceberg: silver новее — не перетирается; равный updated_at — контент API;
    silver старше — контент снапшота, published_at из silver; cited_by_count = greatest."""
    api = [
        _api_row(),  # W1001: silver 2026-12-01 > снапшот 2026-11-10
        _api_row(paper_key="10.1103/physrevd.110.012001", doi="10.1103/physrevd.110.012001", source_ids={"openalex": "W1002"},
                 title="API equal", updated_at=datetime(2026, 11, 1, tzinfo=UTC), cited_by_count=1),
        _api_row(paper_key="2410.00003", doi=None, arxiv_id="2410.00003", sources=["arxiv"], source_ids={"arxiv": "2410.00003"},
                 title="API old", updated_at=datetime(2026, 1, 1, tzinfo=UTC), published_at=datetime(2026, 9, 30, tzinfo=UTC),
                 cited_by_count=None),
    ]
    _df(silver, api, silver.table("lake.silver.papers").schema).writeTo("lake.silver.papers").append()
    df, _ = _read(bo, silver, _make_root(tmp_path), month="2026-10")
    bo.backfill(silver, df)
    rows = _silver(silver)
    assert len(rows) == 3, sorted(rows)

    newer = rows[KEY]
    assert newer["title"] == "API title" and newer["abstract"] == "API abstract"
    assert newer["authors"] == [A_API] and newer["links"] == api[0]["links"]
    assert newer["cited_by_count"] == 100 and newer["_upd"] == "2026-12-01 00:00:00"
    assert newer["project_slugs"] == ["rucio"]

    equal = rows["10.1103/physrevd.110.012001"]
    assert equal["title"] == "API equal" and equal["authors"] == [A_API]
    assert equal["cited_by_count"] == 3  # greatest(1, 3)

    older = rows["2410.00003"]
    assert older["title"] == "Search for dark photons"
    assert older["_pub"] == "2026-09-30"  # published_at из silver
    assert older["sources"] == ["arxiv", "openalex"]
    assert older["source_ids"] == {"arxiv": "2410.00003", "openalex": "W1003"}
    assert older["cited_by_count"] == 0  # greatest(coalesce(null,0), coalesce(null,0))


def test_paper_key_same_as_harvester_path(bo, silver, tmp_path):
    """paper_key из снапшота равен ключу, который получила бы запись Go mapOpenAlex (golden) через prepare_paper_updates."""
    import bronze_to_silver

    df, _ = _read(bo, silver, _make_root(tmp_path))
    wanted = {"W1001", "W1002", "W1003", "W1009"}  # прошли фильтр
    golden_rows = [g["row"] for g in GOLDEN if not g["go_reject_reason"] and g["row"]["source_id"] in wanted]
    gdf = _df(silver, golden_rows, df.schema)

    def keys(frame):
        out = bronze_to_silver.prepare_paper_updates(silver, frame).collect()
        return {r["source_ids"]["openalex"]: r["paper_key"] for r in out}

    k_snap, k_go = keys(df), keys(gdf)
    assert k_snap == k_go
    assert k_snap["W1001"] == KEY and k_snap["W1003"] == "2410.00003"


def test_same_doi_two_works_order_independent(bo, silver, tmp_path):
    """Сценарий 4: два work с одним DOI и равным updated_at — результат не зависит от порядка строк."""
    base = _by_id("W1009")
    a = dict(copy.deepcopy(base), id="https://openalex.org/W3001", title="Variant A", cited_by_count=1)
    b = dict(copy.deepcopy(base), id="https://openalex.org/W3002", title="Variant B", cited_by_count=2,
             authorships=[{"author": {"display_name": "Zed Other"}}])
    results = []
    for n, order in enumerate(([a, b], [b, a])):
        root = _make_root(tmp_path / f"r{n}", lines=[json.dumps(w) for w in order])
        df, _ = _read(bo, silver, root)
        rows = sorted((r.asDict(recursive=True) for r in bronze_to_silver_prepare(silver, df)), key=lambda d: d["paper_key"])
        results.append(rows)
    assert len(results[0]) == 1
    assert results[0] == results[1]


def bronze_to_silver_prepare(spark, df):
    import bronze_to_silver

    return bronze_to_silver.prepare_paper_updates(spark, df).collect()


def _bad_lines(n_good: int, n_bad: int) -> list[str]:
    base = _by_id("W1009")
    good = [json.dumps(dict(copy.deepcopy(base), id=f"https://openalex.org/W5{i:04d}", doi=f"https://doi.org/10.5555/bulk.{i}"))
            for i in range(n_good)]
    return good + ["{broken json" for _ in range(n_bad)]


def test_cli_bad_ratio_over_threshold_exit_1_without_merge(cli, silver, tmp_path, bo):
    """Сценарий 5: 5 битых из 10 -> exit 1, MERGE не было."""
    root = _make_root(tmp_path, lines=_bad_lines(5, 5))
    before, snaps = _checksum(bo, silver), _snapshots(silver)
    rc, _ = cli(root, "--snapshot-path", "works", "--filter", FILTER)
    assert rc == 1
    assert _checksum(bo, silver) == before and _snapshots(silver) == snaps


def test_cli_one_bad_line_in_200_is_skipped(cli, silver, tmp_path):
    root = _make_root(tmp_path, "gz", lines=_bad_lines(199, 1))
    rc, out = cli(root, "--snapshot-path", "works", "--filter", FILTER)
    assert rc == 0, out
    assert STATS_LINE.search(out), out
    assert "bad=1" in out and "lines=200" in out
    assert _last(out) == "rows_out=199"
    assert silver.table("lake.silver.papers").count() == 199


def test_cli_invalid_work_counted_as_invalid_not_bad(cli, silver, tmp_path):
    rc, out = cli(_make_root(tmp_path), "--snapshot-path", "works", "--filter", FILTER, "--month", "2026-10")
    assert rc == 0, out
    assert "bad=0" in out and "invalid=3" in out
    assert _last(out) == "rows_out=3"
    rc, out = cli(_make_root(tmp_path / "again"), "--snapshot-path", "works", "--filter", FILTER, "--month", "2026-10")
    assert rc == 0 and _last(out) == "rows_out=0"


def test_cli_empty_month_exit_0(cli, silver, tmp_path):
    """Сценарий 3: месяц без работ -> exit 0, rows_out=0."""
    rc, out = cli(_make_root(tmp_path), "--snapshot-path", "works", "--filter", FILTER, "--month", "2020-01")
    assert rc == 0, out
    assert _last(out) == "rows_out=0"
    assert silver.table("lake.silver.papers").count() == 0


def test_cli_checksum_only(cli, silver, tmp_path, bo):
    rc, out = cli(_make_root(tmp_path), "--snapshot-path", "works", "--filter", FILTER, "--checksum-only")
    assert rc == 0, out
    count, xor = _checksum(bo, silver)
    xor_rx = re.escape(str(xor)) if xor is not None else r"\S*"
    assert re.search(rf"^checksum={count}:{xor_rx}$", out, re.M), out
    assert _last(out) == "rows_out=0"
    assert silver.table("lake.silver.papers").count() == 0
