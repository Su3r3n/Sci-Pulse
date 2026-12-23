"""P6, правки после ревью (круг 2): защита от стирания данных при пустом результате, валидация --months, граница _GH_REGEX."""

import importlib

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402
from test_link_rules import INSTS, PAPERS, PROJECTS, REPOS, paper  # noqa: E402

T_LINKS = "lake.silver.paper_repo_links"
T_REVIEW = "lake.silver.paper_repo_links_review"
LINKS = "paper_key string, repo_full_name string, rule string, confidence double, evidence string"


@pytest.fixture
def common():
    return importlib.import_module("common")


@pytest.fixture
def ch(common, monkeypatch):
    """Подмена ClickHouse-вызовов: список выполненных ALTER-запросов."""
    calls = []
    monkeypatch.setattr(common, "ch_http_exec", lambda sql, *a, **k: calls.append(sql))
    monkeypatch.setattr(common, "ch_query_rows", lambda sql, *a, **k: [{"ym": 202609}, {"ym": 202610}])
    return calls


def _drops(calls):
    return [c for c in calls if "DROP PARTITION" in c]


def test_all_scope_empty_result_does_not_drop(common, ch, capsys):
    replaced, dropped = common.ch_replace_months("dm_x", "dm_x_stage", [], None)
    assert (replaced, dropped) == ([], [])
    assert ch == []
    assert "warn" in capsys.readouterr().out


def test_all_scope_nonempty_result_drops_vanished_months(common, ch):
    replaced, dropped = common.ch_replace_months("dm_x", "dm_x_stage", ["2026-09"], None)
    assert replaced == ["202609"] and dropped == ["202610"]
    assert len(_drops(ch)) == 1 and "'202610'" in _drops(ch)[0]


def test_all_scope_empty_result_with_input_drops(common, ch):
    _, dropped = common.ch_replace_months("dm_x", "dm_x_stage", [], None, has_input=True)
    assert dropped == ["202609", "202610"]


def test_explicit_months_drop_only_listed(common, ch):
    replaced, dropped = common.ch_replace_months("dm_x", "dm_x_stage", [], ["2026-09"])
    assert replaced == [] and dropped == ["202609"]
    drops = _drops(ch)
    assert len(drops) == 1 and "'202609'" in drops[0]


@pytest.mark.parametrize("bad", ["2026-9", "2026/09", "abc", "2026-09,x", "26-09", "2026-091"])
def test_parse_months_rejects_invalid(common, bad):
    import argparse

    with pytest.raises(argparse.ArgumentTypeError):
        common.parse_months(bad)


def test_parse_months_valid(common):
    assert common.parse_months("all") is None
    assert common.parse_months("2026-09, 2026-10") == ["2026-09", "2026-10"]


@pytest.mark.parametrize("module", ["silver_to_gold_trends", "silver_to_gold_impact", "link_entities"])
def test_invalid_months_exits_2_before_clickhouse(module, monkeypatch):
    mod = importlib.import_module(module)
    common = importlib.import_module("common")

    def boom(*a, **k):
        raise AssertionError("ClickHouse/Spark must not be touched")

    for name in ("get_spark", "ch_http_exec", "ch_query_rows"):
        monkeypatch.setattr(common, name, boom)
        if hasattr(mod, name):
            monkeypatch.setattr(mod, name, boom)
    monkeypatch.setattr("sys.argv", [module, "--months", "2026-9"])
    with pytest.raises(SystemExit) as e:
        mod.main(["--months", "2026-9"]) if module == "link_entities" else mod.main()
    assert e.value.code == 2


# ---------------------------------------------------------------------------
# link_entities.main: пустой реестр
# ---------------------------------------------------------------------------


class _SparkProxy:
    def __init__(self, spark, papers):
        self._s = spark
        self._papers = papers

    def table(self, name):
        return self._papers if name == "lake.silver.papers" else self._s.table(name)

    def __getattr__(self, name):
        return getattr(self._s, name)

    def stop(self):
        pass


@pytest.fixture
def le_env(spark, monkeypatch):
    import common

    le = importlib.import_module("link_entities")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    common.ensure_tables(spark)
    for t in (T_LINKS, T_REVIEW):
        spark.sql(f"DELETE FROM {t}")
    rows = [paper("p1", comments="see github.com/root-project/root")]
    papers = spark.createDataFrame(rows, PAPERS).withColumn("published_at", F.lit("2026-09-05").cast("timestamp"))
    empty = tuple(spark.createDataFrame([], schema) for schema in (REPOS, PROJECTS, INSTS))
    monkeypatch.setattr(le, "get_spark", lambda *_: _SparkProxy(spark, papers))
    monkeypatch.setattr(le, "_read_registry", lambda _s: empty)
    return le, spark


def _seed(spark, table, rule):
    spark.createDataFrame([("p1", "root-project/root", rule, 0.9, "x")], LINKS).createOrReplaceTempView("seed_v")
    cols = "paper_key, repo_full_name, rule, confidence, evidence"
    extra = ", 'pending'" if table == T_REVIEW else ""
    names = cols + ", linked_at" + (", review_status" if table == T_REVIEW else "")
    spark.sql(f"INSERT INTO {table} ({names}) SELECT {cols}, current_timestamp(){extra} FROM seed_v")


@pytest.mark.parametrize("table,rule", [(T_LINKS, "R1"), (T_REVIEW, "R3")])
def test_empty_registry_with_existing_auto_links_exits_1(le_env, table, rule, capsys):
    le, spark = le_env
    _seed(spark, table, rule)
    assert le.main([]) == 1
    assert "empty registry" in capsys.readouterr().err
    assert spark.table(table).count() == 1


def test_empty_registry_without_links_exits_0(le_env, capsys):
    le, spark = le_env
    assert le.main([]) == 0
    assert "warn: empty registry" in capsys.readouterr().out


def test_empty_registry_r2_only_exits_0(le_env):
    le, spark = le_env
    _seed(spark, T_LINKS, "R2")
    assert le.main([]) == 0


# ---------------------------------------------------------------------------
# _GH_REGEX: левая граница
# ---------------------------------------------------------------------------


def test_gh_regex_left_boundary(spark):
    lr = importlib.import_module("link_rules")
    df = spark.createDataFrame(
        [("mygithub.com/o/r",), ("see github.com/o/r.",), ("https://github.com/o/r",), ("x-github.com/o/r",), ("https://www.github.com/o/r",)], "t string"
    )
    got = {r["t"]: r["m"] for r in df.select("t", F.regexp_extract_all("t", F.lit(lr._GH_REGEX), F.lit(1)).alias("m")).collect()}
    assert got["mygithub.com/o/r"] == []
    assert got["x-github.com/o/r"] == []
    assert got["see github.com/o/r."] == ["o/r."]
    assert got["https://github.com/o/r"] == ["o/r"]
    assert got["https://www.github.com/o/r"] == ["o/r"]


# ---------------------------------------------------------------------------
# P6-I1: whole_word (Java regex) и keyword_in_text (Python) совпадают на не-ASCII
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "term,text",
    [
        ("Zürich", "Institute at ETH Zürich, Switzerland"),
        ("Zürich", "Zürichsee region"),  # продолжение слова: не совпадает
        ("zurich", "ETH Zürich"),
        ("München", "LMU München, Germany"),
        ("München", "Müncheners"),
        ("Москва", "Институт ядерной физики, Москва"),
        ("Москва", "Подмосква"),
        ("ЦЕРН", "лаборатория церн рядом"),
        ("Москва", "Москва-река"),  # дефис продолжает слово
    ],
)
def test_whole_word_matches_python_keyword_in_text_on_non_ascii(spark, term, text):
    lr = importlib.import_module("link_rules")
    pm = importlib.import_module("project_match")
    df = spark.createDataFrame([(text, term)], "t string, k string")
    got = df.select(lr.whole_word(F.col("t"), F.col("k")).alias("m")).collect()[0]["m"]
    assert got == pm.keyword_in_text(term, text)
