"""link_entities.py по контракту (docs/plans/wave2-s4-spec-part2.md, раздел 2 и раздел 7 «link_entities»).

    compute_links(papers, software, repos, projects, insts) -> (links_df, review_df)
        = split_by_threshold(unionByName(r1, r2, r3), THRESHOLD)
    apply_links(spark, links_df, review_df, scope_keys_df) -> dict(links=N, review=M, deleted=K)
        один MERGE на таблицу; пересчёт заменой по paper_key среза; в _review удаляются только pending;
        MATCHED обновляет confidence, evidence (linked_at и review_status не меняются); INSERT в _review с 'pending'.
    DDL (common.ensure_tables): lake.silver.paper_repo_links, lake.silver.paper_repo_links_review (+ review_status).

Допущения тестера: deleted = число удалённых строк обеих таблиц за вызов; links / review = число строк нового
результата после дедупликации по ключу. main() (JDBC к CH) здесь не проверяется.
"""

import importlib

import pytest

pytest.importorskip("pyspark")

from test_link_rules import INSTS, PAPERS, PROJECTS, REPOS, SOFTWARE, paper  # noqa: E402

LINKS = "paper_key string, repo_full_name string, rule string, confidence double, evidence string"
KEYS = "paper_key string"
T_LINKS = "lake.silver.paper_repo_links"
T_REVIEW = "lake.silver.paper_repo_links_review"


@pytest.fixture(scope="module")
def le():
    return importlib.import_module("link_entities")


# ---------------------------------------------------------------------------
# compute_links (pure)
# ---------------------------------------------------------------------------


def _registry(spark, empty=False):
    if empty:
        return (spark.createDataFrame([], REPOS), spark.createDataFrame([], PROJECTS), spark.createDataFrame([], INSTS))
    return (
        spark.createDataFrame([("root-project/root", "root"), ("scikit-hep/awkward", "awkward")], REPOS),
        spark.createDataFrame([(1, "root", "ROOT", "root-project/root")], PROJECTS),
        spark.createDataFrame([(1, "CERN")], INSTS),
    )


def _inputs(spark):
    papers = spark.createDataFrame([
        paper("p1", comments="code: https://github.com/root-project/root"),
        paper("p2", doi="10.1234/abc"),
        paper("p3", title="A ROOT study", affs=[["CERN"]]),
        paper("p4", title="nothing here", comments="github.com/unknown/repo"),
    ], PAPERS)
    software = spark.createDataFrame(
        [("10.5281/zenodo.1", None, "1", "sw", None, [("isSupplementTo", "doi", "10.1234/ABC")], "scikit-hep/awkward")],
        SOFTWARE)
    return papers, software


def _keys(df):
    return sorted((r["paper_key"], r["repo_full_name"], r["rule"]) for r in df.collect())


def test_compute_links_splits_rules_by_threshold(le, spark):
    papers, software = _inputs(spark)
    repos, projects, insts = _registry(spark)
    links, review = le.compute_links(papers, software, repos, projects, insts)
    assert _keys(links) == [("p1", "root-project/root", "R1"), ("p2", "scikit-hep/awkward", "R2")]
    assert _keys(review) == [("p3", "root-project/root", "R3")]
    assert all(r["confidence"] >= 0.7 for r in links.collect())
    assert all(r["confidence"] < 0.7 for r in review.collect())


def test_compute_links_empty_registry_keeps_r2(le, spark):
    papers, software = _inputs(spark)
    links, review = le.compute_links(papers, software, *_registry(spark, empty=True))
    assert _keys(links) == [("p2", "scikit-hep/awkward", "R2")]
    assert review.count() == 0


# ---------------------------------------------------------------------------
# apply_links (Iceberg)
# ---------------------------------------------------------------------------


@pytest.fixture
def tables(spark):
    import common

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    common.ensure_tables(spark)
    spark.sql(f"DELETE FROM {T_LINKS}")
    spark.sql(f"DELETE FROM {T_REVIEW}")
    return spark


def _df(spark, data, schema=LINKS):
    return spark.createDataFrame(data, schema)


def _scope(spark, *keys):
    return spark.createDataFrame([(k,) for k in keys], KEYS)


def _snapshot(spark, table):
    return sorted(tuple(r) for r in spark.table(table).collect())


def _content(spark, table, cols=("paper_key", "repo_full_name", "rule", "confidence", "evidence")):
    return sorted(tuple(r[c] for c in cols) for r in spark.table(table).collect())


L1 = ("p1", "root-project/root", "R1", 0.9, "comments:github.com/root-project/root")
L2 = ("p2", "scikit-hep/awkward", "R2", 0.95, "10.5281/zenodo.1:isSupplementTo:doi:10.1234/abc")
R3 = ("p3", "root-project/root", "R3", 0.5, "name=ROOT;inst=CERN")


def test_ddl_columns(tables):
    spark = tables
    base = ["paper_key", "repo_full_name", "rule", "confidence", "evidence", "linked_at"]
    assert spark.table(T_LINKS).columns == base
    assert spark.table(T_REVIEW).columns == base + ["review_status"]


def test_first_apply_inserts_with_pending(le, tables):
    spark = tables
    res = le.apply_links(spark, _df(spark, [L1, L2]), _df(spark, [R3]), _scope(spark, "p1", "p2", "p3"))
    assert res == {"links": 2, "review": 1, "deleted": 0}
    assert _content(spark, T_LINKS) == sorted([L1, L2])
    assert _content(spark, T_REVIEW) == [R3]
    assert all(r["linked_at"] is not None for r in spark.table(T_LINKS).collect())
    rev = spark.table(T_REVIEW).collect()
    assert [r["review_status"] for r in rev] == ["pending"] and rev[0]["linked_at"] is not None


def test_second_apply_same_input_changes_nothing(le, tables):
    spark = tables
    args = (_df(spark, [L1, L2]), _df(spark, [R3]), _scope(spark, "p1", "p2", "p3"))
    le.apply_links(spark, *args)
    before = (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW))
    res = le.apply_links(spark, *args)
    assert res["deleted"] == 0
    assert (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW)) == before


def test_vanished_link_is_deleted(le, tables):
    spark = tables
    le.apply_links(spark, _df(spark, [L1, L2]), _df(spark, []), _scope(spark, "p1", "p2"))
    res = le.apply_links(spark, _df(spark, [L1]), _df(spark, []), _scope(spark, "p1", "p2"))
    assert res["deleted"] == 1
    assert _content(spark, T_LINKS) == [L1]


def test_matched_updates_confidence_evidence_keeps_linked_at(le, tables):
    spark = tables
    le.apply_links(spark, _df(spark, [L1]), _df(spark, []), _scope(spark, "p1"))
    first = spark.table(T_LINKS).collect()[0]["linked_at"]
    changed = ("p1", "root-project/root", "R1", 0.9, "abstract:github.com/root-project/root")
    le.apply_links(spark, _df(spark, [changed]), _df(spark, []), _scope(spark, "p1"))
    rows = spark.table(T_LINKS).collect()
    assert len(rows) == 1
    assert rows[0]["evidence"] == changed[4]
    assert rows[0]["linked_at"] == first


def test_review_accepted_survives_pending_without_pair_is_deleted(le, tables):
    spark = tables
    r_other = ("p3", "scikit-hep/awkward", "R3", 0.5, "name=Awkward;inst=CERN")
    le.apply_links(spark, _df(spark, []), _df(spark, [R3, r_other]), _scope(spark, "p3"))
    spark.sql(f"UPDATE {T_REVIEW} SET review_status = 'accepted' WHERE repo_full_name = 'root-project/root'")
    res = le.apply_links(spark, _df(spark, []), _df(spark, []), _scope(spark, "p3"))
    assert res["deleted"] == 1
    rows = spark.table(T_REVIEW).collect()
    assert [(r["paper_key"], r["repo_full_name"], r["review_status"]) for r in rows] == [
        ("p3", "root-project/root", "accepted")]


def test_review_rejected_survives_and_status_not_overwritten(le, tables):
    spark = tables
    le.apply_links(spark, _df(spark, []), _df(spark, [R3]), _scope(spark, "p3"))
    spark.sql(f"UPDATE {T_REVIEW} SET review_status = 'rejected'")
    newer = ("p3", "root-project/root", "R3", 0.5, "name=ROOT;inst=CERN Geneva")
    le.apply_links(spark, _df(spark, []), _df(spark, [newer]), _scope(spark, "p3"))
    rows = spark.table(T_REVIEW).collect()
    assert len(rows) == 1
    assert rows[0]["review_status"] == "rejected"
    assert rows[0]["evidence"] == newer[4]


def test_paper_out_of_scope_is_untouched(le, tables):
    spark = tables
    out = ("p9", "cms-sw/cmssw", "R1", 0.9, "comments:github.com/cms-sw/cmssw")
    out_r = ("p9", "cms-sw/cmssw", "R3", 0.5, "name=CMSSW;inst=CERN")
    le.apply_links(spark, _df(spark, [L1, out]), _df(spark, [out_r]), _scope(spark, "p1", "p9"))
    before = (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW))
    res = le.apply_links(spark, _df(spark, []), _df(spark, []), _scope(spark, "p1"))
    assert res["deleted"] == 1
    assert _content(spark, T_LINKS) == [out]
    assert _content(spark, T_REVIEW) == [out_r]
    assert [r for r in before[0] if r[0] == "p9"] == _snapshot(spark, T_LINKS)
    assert before[1] == _snapshot(spark, T_REVIEW)


def test_duplicates_in_source_do_not_break_merge(le, tables):
    spark = tables
    dup_lo = ("p1", "root-project/root", "R1", 0.9, "links:github.com/root-project/root")
    dup_hi = ("p1", "root-project/root", "R1", 0.9, "comments:github.com/root-project/root")
    res = le.apply_links(spark, _df(spark, [dup_lo, dup_hi, dup_lo]), _df(spark, [R3, R3]), _scope(spark, "p1", "p3"))
    assert res["links"] == 1 and res["review"] == 1
    # порядок row_number: confidence desc, evidence asc
    assert _content(spark, T_LINKS) == [dup_hi]
    assert _content(spark, T_REVIEW) == [R3]
    # второй прогон с теми же дублями тоже проходит и ничего не меняет
    before = (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW))
    le.apply_links(spark, _df(spark, [dup_lo, dup_hi]), _df(spark, [R3, R3]), _scope(spark, "p1", "p3"))
    assert (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW)) == before


def test_full_recompute_from_compute_links_is_idempotent(le, tables):
    spark = tables
    papers, software = _inputs(spark)
    links, review = le.compute_links(papers, software, *_registry(spark))
    scope = papers.select("paper_key")
    le.apply_links(spark, links, review, scope)
    before = (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW))
    res = le.apply_links(spark, links, review, scope)
    assert res == {"links": 2, "review": 1, "deleted": 0}
    assert (_snapshot(spark, T_LINKS), _snapshot(spark, T_REVIEW)) == before
