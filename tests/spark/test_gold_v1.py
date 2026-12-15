"""Gold v1 (docs/plans/wave2-s4-spec-part2.md, раздел 4 и раздел 7 «gold v1»).

    silver_to_gold_impact.build_impact(papers, links, repo_slugs, releases, events, insts_all)
        -> [project_slug, month, linked_papers, cited_total, releases, activity_events, top_institutions]
    silver_to_gold_trends.build_trends(papers, links)
        -> [month, topic_l1, topic_l2, papers, avg_citations, papers_with_code]
    Только связи с confidence >= 0.7; проект через repo_slugs реестра; месяц статьи = месяц published_at;
    project_slugs и repo_links статьи в v1 не используются.

Допущения тестера: insts_all несёт название института в колонке name (v_institutions_current.name); для
устойчивости фикстура даёт ту же строку ещё и в institution_name. month сравнивается по 'YYYY-MM'.

Фикстура: проекты root (repos root-project/root, root-project/cling) и awkward (scikit-hep/awkward),
месяцы 2026-09, 2026-10, 2026-11. Ручной подсчёт пяти пар записан в EXPECTED_IMPACT.
"""

import importlib
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

PAPERS = (
    "paper_key string, published_at timestamp, cited_by_count int, "
    "authors array<struct<name:string,orcid:string,affiliations:array<string>>>, topic_l1 string, topic_l2 string, "
    "project_slugs array<string>, repo_links array<string>"
)
LINKS = "paper_key string, repo_full_name string, rule string, confidence double, evidence string, linked_at timestamp"
REPO_SLUGS = "repo_full_name string, project_slug string"
RELEASES = "repo_full_name string, tag string, name string, published_at timestamp, prerelease boolean, fetched_at timestamp"
EVENTS = "event_id string, type string, repo_full_name string, actor_login string, created_at timestamp, replayed_at timestamp"
INSTS_ALL = "name string, institution_name string"

T = datetime


def _p(key, ts, cited, affs, l1="HEP", l2="Exp", slugs=None, repo_links=None):
    return (key, ts, cited, [("X", None, list(a)) for a in affs], l1, l2, slugs, repo_links)


PAPER_ROWS = [
    _p("A1", T(2026, 9, 5), 10, [["CERN, Geneva"]]),
    _p("A2", T(2026, 9, 20), 5, [["Fermilab"], ["CERN"]]),
    _p("A3", T(2026, 9, 25), None, [["DESY"]]),  # только R3 0.5 -> не связана
    _p("A4", T(2026, 10, 3), 7, [["Princeton University", "CERN"]], l2="Theory"),
    _p("A5", T(2026, 10, 10), 3, [["Princeton University"], ["DESY, Hamburg"]], l2="Theory"),
    _p("A6", T(2026, 10, 15), 100, [["CERN"]], l2="Theory", slugs=["awkward"], repo_links=["scikit-hep/awkward"]),
    _p("A7", None, 50, [["CERN"]]),  # без published_at
    _p("A8", T(2026, 11, 2), 4, [["MIT"]]),
]
LINK_ROWS = [
    ("A1", "root-project/root", "R1", 0.9, "e", T(2026, 12, 1)),
    ("A1", "root-project/root", "R2", 0.95, "e", T(2026, 12, 1)),  # та же статья, второе правило
    ("A2", "root-project/cling", "R1", 0.9, "e", T(2026, 12, 1)),
    ("A2", "root-project/root", "R1", 0.9, "e", T(2026, 12, 1)),  # два репозитория одного проекта
    ("A3", "root-project/root", "R3", 0.5, "e", T(2026, 12, 1)),  # ниже порога
    ("A4", "scikit-hep/awkward", "R2", 0.95, "e", T(2026, 12, 1)),
    ("A5", "scikit-hep/awkward", "R1", 0.9, "e", T(2026, 12, 1)),
    ("A5", "foo/bar", "R1", 0.9, "e", T(2026, 12, 1)),  # не из реестра
    ("A7", "root-project/root", "R1", 0.9, "e", T(2026, 12, 1)),
    ("A8", "root-project/root", "R1", 0.7, "e", T(2026, 12, 1)),  # ровно порог
]
REPO_SLUG_ROWS = [("root-project/root", "root"), ("root-project/cling", "root"), ("scikit-hep/awkward", "awkward")]
RELEASE_ROWS = [
    ("root-project/root", "v6-32", None, T(2026, 9, 10), False, T(2026, 12, 1)),
    ("root-project/root", "v6-34", None, T(2026, 11, 15), False, T(2026, 12, 1)),
    ("root-project/cling", "v1.2rc1", None, T(2026, 11, 20), True, T(2026, 12, 1)),  # пререлиз считается
    ("scikit-hep/awkward", "v2.6.0", None, T(2026, 10, 1), False, T(2026, 12, 1)),
    ("scikit-hep/awkward", "v2.7.0rc1", None, T(2026, 10, 20), True, T(2026, 12, 1)),
    ("scikit-hep/awkward", "v2.7.0", None, T(2026, 11, 5), False, T(2026, 12, 1)),
    ("foo/bar", "v1", None, T(2026, 11, 5), False, T(2026, 12, 1)),  # не из реестра
]
EVENT_ROWS = [
    ("e1", "PushEvent", "root-project/root", "a", T(2026, 10, 2), None),
    ("e2", "ForkEvent", "root-project/root", "b", T(2026, 10, 30), None),
    ("e3", "PushEvent", "scikit-hep/awkward", "c", T(2026, 11, 7), None),
]
INST_NAMES = ["CERN", "Fermilab", "DESY", "Princeton University", "MIT", "Oxford"]

# Ручной подсчёт: (project_slug, month) -> (linked_papers, cited_total, releases, activity_events, top_institutions)
EXPECTED_IMPACT = {
    ("root", "2026-09"): (2, 15, 1, 0, ["CERN", "Fermilab"]),  # A1 (R1+R2), A2 (два репо); A3 ниже порога
    ("root", "2026-10"): (0, 0, 0, 2, []),  # только события
    ("root", "2026-11"): (1, 4, 2, 0, ["MIT"]),  # A8 с 0.7; релиз root + пререлиз cling
    ("awkward", "2026-10"): (2, 10, 2, 0, ["Princeton University", "CERN", "DESY"]),  # A6 без связей не считается
    ("awkward", "2026-11"): (0, 0, 1, 1, []),  # месяц только с релизами и событием
}


@pytest.fixture(scope="module")
def impact_mod():
    return importlib.import_module("silver_to_gold_impact")


@pytest.fixture(scope="module")
def trends_mod():
    return importlib.import_module("silver_to_gold_trends")


@pytest.fixture
def inputs(spark):
    return dict(
        papers=spark.createDataFrame(PAPER_ROWS, PAPERS),
        links=spark.createDataFrame(LINK_ROWS, LINKS),
        repo_slugs=spark.createDataFrame(REPO_SLUG_ROWS, REPO_SLUGS),
        releases=spark.createDataFrame(RELEASE_ROWS, RELEASES),
        events=spark.createDataFrame(EVENT_ROWS, EVENTS),
        insts_all=spark.createDataFrame([(n, n) for n in INST_NAMES], INSTS_ALL),
    )


def _impact(mod, i):
    return mod.build_impact(i["papers"], i["links"], i["repo_slugs"], i["releases"], i["events"], i["insts_all"])


def _impact_dict(df):
    return {
        (r["project_slug"], str(r["month"])[:7]): (
            int(r["linked_papers"]), int(r["cited_total"]), int(r["releases"]), int(r["activity_events"]),
            list(r["top_institutions"]),
        )
        for r in df.collect()
    }


def test_impact_columns(impact_mod, inputs):
    df = _impact(impact_mod, inputs)
    assert set(df.columns) == {"project_slug", "month", "linked_papers", "cited_total", "releases",
                               "activity_events", "top_institutions"}


def test_impact_five_pairs_match_manual_count(impact_mod, inputs):
    got = _impact_dict(_impact(impact_mod, inputs))
    assert set(got) == set(EXPECTED_IMPACT), got
    for key, want in EXPECTED_IMPACT.items():
        assert got[key] == want, (key, got[key], want)


def test_impact_ignores_project_slugs_of_papers(impact_mod, inputs):
    got = _impact_dict(_impact(impact_mod, inputs))
    assert ("awkward", "2026-09") not in got
    assert got[("awkward", "2026-10")][0] == 2  # A6 с project_slugs=['awkward'] без связей


def test_impact_top_institutions_capped_at_five_sorted(impact_mod, spark):
    names = ["Zeta Lab", "Alpha Inst", "Beta Inst", "Gamma Inst", "Delta Inst", "Epsilon Inst"]
    papers = spark.createDataFrame(
        [_p("B1", T(2026, 9, 1), 1, [names]), _p("B2", T(2026, 9, 2), 1, [["Zeta Lab"]])], PAPERS)
    links = spark.createDataFrame([("B1", "a/b", "R1", 0.9, "e", None), ("B2", "a/b", "R1", 0.9, "e", None)], LINKS)
    df = impact_mod.build_impact(
        papers, links, spark.createDataFrame([("a/b", "ab")], REPO_SLUGS), spark.createDataFrame([], RELEASES),
        spark.createDataFrame([], EVENTS), spark.createDataFrame([(n, n) for n in names], INSTS_ALL))
    got = _impact_dict(df)
    # Zeta Lab: 2 статьи; остальные по 1, по имени asc
    assert got[("ab", "2026-09")][4] == ["Zeta Lab", "Alpha Inst", "Beta Inst", "Delta Inst", "Epsilon Inst"]


def _rows_without_updated_at(df):
    cols = [c for c in df.columns if c != "updated_at"]
    return sorted((tuple(str(r[c]) for c in cols) for r in df.collect()))


def test_impact_deterministic(impact_mod, inputs):
    assert _rows_without_updated_at(_impact(impact_mod, inputs)) == _rows_without_updated_at(_impact(impact_mod, inputs))


# ---------------------------------------------------------------------------
# trends
# ---------------------------------------------------------------------------

# (month, topic_l1, topic_l2) -> (papers, papers_with_code)
EXPECTED_TRENDS = {
    ("2026-09", "HEP", "Exp"): (3, 2),  # A3 связана только с 0.5
    ("2026-10", "HEP", "Theory"): (3, 2),  # A6: repo_links есть, связей нет
    ("2026-11", "HEP", "Exp"): (1, 1),  # A8 с 0.7
}


def test_trends_papers_with_code_from_links(trends_mod, inputs):
    df = trends_mod.build_trends(inputs["papers"], inputs["links"])
    got = {(str(r["month"])[:7], r["topic_l1"], r["topic_l2"]): (int(r["papers"]), int(r["papers_with_code"]))
           for r in df.collect()}
    assert got == EXPECTED_TRENDS


def test_trends_avg_citations_unchanged(trends_mod, inputs):
    df = trends_mod.build_trends(inputs["papers"], inputs["links"])
    got = {str(r["month"])[:7]: float(r["avg_citations"]) for r in df.collect()}
    assert got["2026-09"] == pytest.approx(5.0)  # (10 + 5 + 0) / 3
    assert got["2026-10"] == pytest.approx(110 / 3, rel=1e-5)
    assert got["2026-11"] == pytest.approx(4.0)


def test_trends_deterministic(trends_mod, inputs):
    a = trends_mod.build_trends(inputs["papers"], inputs["links"])
    b = trends_mod.build_trends(inputs["papers"], inputs["links"])
    assert _rows_without_updated_at(a) == _rows_without_updated_at(b)


def test_marts_skip_months_before_1970(impact_mod, trends_mod, spark):
    """H4: month в ClickHouse типа Date (с 1970-01-01); статьи 1950-1969 есть в silver, в витрины не идут."""
    papers = spark.createDataFrame([
        _p("C1", T(1962, 3, 1), 9, [["CERN"]]),
        _p("C2", T(1969, 12, 31, 23, 59), 9, [["CERN"]]),
        _p("C3", T(1970, 1, 1), 2, [["CERN"]]),
    ], PAPERS)
    links = spark.createDataFrame([(k, "a/b", "R1", 0.9, "e", None) for k in ("C1", "C2", "C3")], LINKS)
    trends = {str(r["month"])[:7]: int(r["papers"]) for r in trends_mod.build_trends(papers, links).collect()}
    assert trends == {"1970-01": 1}
    impact = _impact_dict(impact_mod.build_impact(
        papers, links, spark.createDataFrame([("a/b", "ab")], REPO_SLUGS), spark.createDataFrame([], RELEASES),
        spark.createDataFrame([], EVENTS), spark.createDataFrame([("CERN", "CERN")], INSTS_ALL)))
    assert {k[1]: v[0] for k, v in impact.items()} == {"1970-01": 1}
